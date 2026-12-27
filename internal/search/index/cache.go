package index

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Cidan/ok/internal/blob"
	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/search/shard"
)

// ShardBlobKey returns the object key for an immutable shard.
func ShardBlobKey(repoID int64, shardID encoding.ID) string {
	return fmt.Sprintf("repos/%d/search/shards/%s", repoID, hex.EncodeToString(shardID[:]))
}

// TombstoneBlobKey returns the object key for a generation's tombstone blob.
func TombstoneBlobKey(repoID int64, tombID encoding.ID) string {
	return fmt.Sprintf("repos/%d/search/tombstones/%s", repoID, hex.EncodeToString(tombID[:]))
}

const maxCachedDeltaBytes = 64 << 20

// ShardCache retains local mmap'd copies of immutable shards and decoded tombstones downloaded from
// object storage, plus a bounded LRU cache of delta files read from ok scm.
type ShardCache struct {
	dir     string
	blobs   blob.Store
	baseCtx context.Context
	cancel  context.CancelFunc

	mu       sync.Mutex
	closed   bool
	shards   map[encoding.ID]*shard.Reader
	inflight map[encoding.ID]*shardLoad
	tombs    map[encoding.ID]shard.Tombstones

	deltaMu    sync.Mutex
	deltaMap   map[encoding.ID][]byte
	deltaOrder []encoding.ID
	deltaBytes int
}

type shardLoad struct {
	done chan struct{}
	r    *shard.Reader
	err  error
}

// NewShardCache creates a ShardCache storing mmap files under dir.
func NewShardCache(dir string, blobs blob.Store) (*ShardCache, error) {
	if err := os.MkdirAll(filepath.Join(dir, "shards"), 0o755); err != nil {
		return nil, err
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	return &ShardCache{
		dir:      dir,
		blobs:    blobs,
		baseCtx:  baseCtx,
		cancel:   cancel,
		shards:   make(map[encoding.ID]*shard.Reader),
		inflight: make(map[encoding.ID]*shardLoad),
		tombs:    make(map[encoding.ID]shard.Tombstones),
		deltaMap: make(map[encoding.ID][]byte),
	}, nil
}

// Dir returns the cache directory on local disk.
func (c *ShardCache) Dir() string { return c.dir }

// Close unmaps all open shard readers and cancels background downloads.
func (c *ShardCache) Close() error {
	c.cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var firstErr error
	for id, r := range c.shards {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(c.shards, id)
	}
	return firstErr
}

func (c *ShardCache) localPath(repoID int64, shardID encoding.ID) string {
	return filepath.Join(c.dir, "shards", fmt.Sprintf("%d-%s.shard", repoID, hex.EncodeToString(shardID[:])))
}

// PutLocal writes a freshly built shard into the local cache directory and opens it immediately,
// avoiding an object-storage round-trip on the replica that built the shard.
func (c *ShardCache) PutLocal(repoID int64, shardID encoding.ID, data []byte) (*shard.Reader, error) {
	p := c.localPath(repoID, shardID)
	if err := writeAtomic(p, data); err != nil {
		return nil, err
	}
	r, err := shard.Open(p)
	if err != nil {
		_ = os.Remove(p)
		return nil, err
	}
	if r.ID() != shardID {
		_ = r.Close()
		_ = os.Remove(p)
		return nil, fmt.Errorf("index: local shard digest mismatch for %x", shardID)
	}
	c.mu.Lock()
	if existing, ok := c.shards[shardID]; ok {
		c.mu.Unlock()
		_ = r.Close()
		return existing, nil
	}
	c.shards[shardID] = r
	c.mu.Unlock()
	return r, nil
}

// GetShard returns an mmap'd Reader for shardID, downloading it from object storage on first access
// and coalescing concurrent loads of the same shard.
func (c *ShardCache) GetShard(ctx context.Context, repoID int64, shardID encoding.ID) (*shard.Reader, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, context.Canceled
	}
	if r, ok := c.shards[shardID]; ok {
		c.mu.Unlock()
		return r, nil
	}
	if load, ok := c.inflight[shardID]; ok {
		c.mu.Unlock()
		select {
		case <-load.done:
			return load.r, load.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	load := &shardLoad{done: make(chan struct{})}
	c.inflight[shardID] = load
	c.mu.Unlock()

	go func() {
		dlCtx, cancel := context.WithTimeout(c.baseCtx, 2*time.Minute)
		defer cancel()
		r, err := c.loadShard(dlCtx, repoID, shardID)
		c.mu.Lock()
		if err == nil {
			if c.closed {
				_ = r.Close()
				r = nil
				err = context.Canceled
			} else {
				c.shards[shardID] = r
			}
		}
		delete(c.inflight, shardID)
		load.r = r
		load.err = err
		close(load.done)
		c.mu.Unlock()
	}()

	select {
	case <-load.done:
		return load.r, load.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *ShardCache) loadShard(ctx context.Context, repoID int64, shardID encoding.ID) (*shard.Reader, error) {
	p := c.localPath(repoID, shardID)
	if r, err := shard.Open(p); err == nil {
		if r.ID() == shardID {
			return r, nil
		}
		_ = r.Close()
		_ = os.Remove(p)
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".dl-*.tmp")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := c.blobs.Download(ctx, ShardBlobKey(repoID, shardID), tmp); err != nil {
		cleanup()
		return nil, fmt.Errorf("index: download shard %x: %w", shardID, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	if err := os.Rename(tmpName, p); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	r, err := shard.Open(p)
	if err != nil {
		_ = os.Remove(p)
		return nil, err
	}
	if r.ID() != shardID {
		_ = r.Close()
		_ = os.Remove(p)
		return nil, fmt.Errorf("index: downloaded shard %x has digest %x", shardID, r.ID())
	}
	return r, nil
}

// PutTombstones caches decoded tombstones locally under tombID.
func (c *ShardCache) PutTombstones(tombID encoding.ID, tombs shard.Tombstones) {
	if tombID == (encoding.ID{}) {
		return
	}
	c.mu.Lock()
	c.tombs[tombID] = tombs
	c.mu.Unlock()
}

// GetTombstones returns the decoded tombstones for tombID, downloading from S3 on miss.
func (c *ShardCache) GetTombstones(ctx context.Context, repoID int64, tombID encoding.ID) (shard.Tombstones, error) {
	if tombID == (encoding.ID{}) {
		return make(shard.Tombstones), nil
	}
	c.mu.Lock()
	if t, ok := c.tombs[tombID]; ok {
		c.mu.Unlock()
		return t, nil
	}
	c.mu.Unlock()

	var buf bytes.Buffer
	if _, err := c.blobs.Download(ctx, TombstoneBlobKey(repoID, tombID), &buf); err != nil {
		return nil, fmt.Errorf("index: download tombstones %x: %w", tombID, err)
	}
	if got := encoding.Hash(buf.Bytes()); got != tombID {
		return nil, fmt.Errorf("index: tombstone blob %x digest mismatch (%x)", tombID, got)
	}
	tombs, err := shard.DecodeTombstones(buf.Bytes())
	if err != nil {
		return nil, err
	}
	c.PutTombstones(tombID, tombs)
	return tombs, nil
}

// GetDeltaFile returns cached bytes for an unlanded/delta FileID, if present.
func (c *ShardCache) GetDeltaFile(id encoding.ID) ([]byte, bool) {
	c.deltaMu.Lock()
	defer c.deltaMu.Unlock()
	b, ok := c.deltaMap[id]
	return b, ok
}

// PutDeltaFile caches bytes for an unlanded/delta FileID within maxCachedDeltaBytes.
func (c *ShardCache) PutDeltaFile(id encoding.ID, data []byte) {
	if len(data) > maxCachedDeltaBytes/4 {
		return
	}
	c.deltaMu.Lock()
	defer c.deltaMu.Unlock()
	if _, exists := c.deltaMap[id]; exists {
		return
	}
	for c.deltaBytes+len(data) > maxCachedDeltaBytes && len(c.deltaOrder) > 0 {
		old := c.deltaOrder[0]
		c.deltaOrder = c.deltaOrder[1:]
		if b, ok := c.deltaMap[old]; ok {
			c.deltaBytes -= len(b)
			delete(c.deltaMap, old)
		}
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	c.deltaMap[id] = cp
	c.deltaOrder = append(c.deltaOrder, id)
	c.deltaBytes += len(cp)
}

func writeAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".wr-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

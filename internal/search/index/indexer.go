package index

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Cidan/ok/internal/blob"
	"github.com/Cidan/ok/internal/lock"
	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/search/shard"
	scmpb "github.com/Cidan/ok/proto/ok/scm/v1"
)

const (
	fetchBatchFiles      = 256
	fetchBatchBytes      = 8 << 20
	fetchConcurrency     = 8
	fetchAttemptTimeout  = 90 * time.Second
	fetchMaxAttempts     = 4
	headProbeBytes       = 8192
	headProbeBatch       = 64
	v1UpgradeBatch       = 4
	v1UpgradeConcurrency = 2
	l0CompactionLimit    = 4
	tombstoneRatioNum    = 3
	tombstoneRatioDen    = 10
	shardRetention       = 24 * time.Hour
	defaultPollEvery     = 2 * time.Second
)

// SCMClient is the minimal ok scm surface required by ok-search for indexing and delta
// reconciliation.
type SCMClient interface {
	ListRepositories(ctx context.Context) ([]*scmpb.Repository, error)
	GetRepository(ctx context.Context, repoID int64) (*scmpb.Repository, error)
	GetCommitRootTree(ctx context.Context, repoID int64, commitID encoding.ID) (encoding.ID, error)
	StreamDiffTrees(ctx context.Context, req *scmpb.DiffTreesRequest, fn func(*scmpb.PathChange) error) error
	ReadFiles(ctx context.Context, repoID int64, fileIDs []encoding.ID) (map[encoding.ID][]byte, error)
	ReadFileHeads(ctx context.Context, repoID int64, fileIDs []encoding.ID, maxBytes uint64) (map[encoding.ID][]byte, error)
}

// GRPCSCM implements SCMClient over ok scm gRPC connections, isolating Browse/Repositories
// streams from Store.ReadFiles connections to prevent HTTP/2 connection flow-control coupling.
type GRPCSCM struct {
	repos     scmpb.RepositoriesClient
	browse    scmpb.BrowseClient
	events    scmpb.EventsClient
	stores    []scmpb.StoreClient
	nextStore atomic.Uint64
}

// NewGRPCSCM creates an SCMClient backed by conn.
func NewGRPCSCM(conn grpc.ClientConnInterface) *GRPCSCM {
	return NewGRPCSCMWithStoreConns(conn, conn)
}

// NewGRPCSCMWithStoreConns creates an SCMClient using metaConn for Repositories/Browse/Events RPCs
// and round-robin storeConns for Store.ReadFiles RPCs.
func NewGRPCSCMWithStoreConns(metaConn grpc.ClientConnInterface, storeConns ...grpc.ClientConnInterface) *GRPCSCM {
	if len(storeConns) == 0 {
		storeConns = []grpc.ClientConnInterface{metaConn}
	}
	stores := make([]scmpb.StoreClient, len(storeConns))
	for i, c := range storeConns {
		stores[i] = scmpb.NewStoreClient(c)
	}
	return &GRPCSCM{
		repos:  scmpb.NewRepositoriesClient(metaConn),
		browse: scmpb.NewBrowseClient(metaConn),
		events: scmpb.NewEventsClient(metaConn),
		stores: stores,
	}
}

func (g *GRPCSCM) ListRepositories(ctx context.Context) ([]*scmpb.Repository, error) {
	var all []*scmpb.Repository
	var after int64
	const pageLimit = 1000
	for {
		resp, err := g.events.Heads(ctx, &scmpb.HeadsRequest{
			AfterRepositoryId: after,
			Limit:             pageLimit,
		})
		if err != nil {
			return nil, err
		}
		heads := resp.GetHeads()
		for _, h := range heads {
			id := h.GetRepositoryId()
			after = id
			repo, err := g.GetRepository(ctx, id)
			if err != nil {
				if status.Code(err) == codes.NotFound {
					continue
				}
				return nil, err
			}
			all = append(all, repo)
		}
		if len(heads) < pageLimit {
			return all, nil
		}
	}
}

func (g *GRPCSCM) GetRepository(ctx context.Context, repoID int64) (*scmpb.Repository, error) {
	return g.repos.GetRepository(ctx, &scmpb.GetRepositoryRequest{
		Key: &scmpb.GetRepositoryRequest_Id{Id: repoID},
	})
}

func (g *GRPCSCM) GetCommitRootTree(ctx context.Context, repoID int64, commitID encoding.ID) (encoding.ID, error) {
	if commitID == (encoding.ID{}) {
		return encoding.EmptyTreeID, nil
	}
	resp, err := g.browse.GetCommits(ctx, &scmpb.GetCommitsRequest{
		RepositoryId: repoID,
		CommitIds:    [][]byte{commitID[:]},
	})
	if err != nil {
		return encoding.ID{}, err
	}
	if len(resp.GetCommits()) == 0 {
		return encoding.ID{}, fmt.Errorf("index: commit %x not found", commitID)
	}
	terms := resp.GetCommits()[0].GetRootTree()
	if len(terms) == 0 || len(terms[0]) != 32 {
		return encoding.EmptyTreeID, nil
	}
	var tid encoding.ID
	copy(tid[:], terms[0])
	return tid, nil
}

func (g *GRPCSCM) StreamDiffTrees(ctx context.Context, req *scmpb.DiffTreesRequest, fn func(*scmpb.PathChange) error) error {
	stream, err := g.browse.StreamDiffTrees(ctx, req)
	if err != nil {
		return err
	}
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, ch := range resp.GetChanges() {
			if err := fn(ch); err != nil {
				return err
			}
		}
	}
}

func (g *GRPCSCM) ReadFiles(ctx context.Context, repoID int64, fileIDs []encoding.ID) (map[encoding.ID][]byte, error) {
	return g.readFileRanges(ctx, repoID, fileIDs, 0)
}

func (g *GRPCSCM) ReadFileHeads(ctx context.Context, repoID int64, fileIDs []encoding.ID, maxBytes uint64) (map[encoding.ID][]byte, error) {
	return g.readFileRanges(ctx, repoID, fileIDs, maxBytes)
}

func (g *GRPCSCM) readFileRanges(ctx context.Context, repoID int64, fileIDs []encoding.ID, maxBytes uint64) (map[encoding.ID][]byte, error) {
	if len(fileIDs) == 0 {
		return map[encoding.ID][]byte{}, nil
	}
	ranges := make([]*scmpb.FileRange, 0, len(fileIDs))
	seen := make(map[encoding.ID]struct{}, len(fileIDs))
	for _, id := range fileIDs {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		b := make([]byte, 32)
		copy(b, id[:])
		ranges = append(ranges, &scmpb.FileRange{FileId: b, Length: maxBytes})
	}
	store := g.stores[g.nextStore.Add(1)%uint64(len(g.stores))]
	stream, err := store.ReadFiles(ctx, &scmpb.ReadFilesRequest{
		RepositoryId: repoID,
		Files:        ranges,
	})
	if err != nil {
		return nil, err
	}
	out := make(map[encoding.ID][]byte, len(ranges))
	var curID encoding.ID
	var curBuf bytes.Buffer
	hasCur := false
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if frame.GetNotFound() {
			continue
		}
		rawID := frame.GetFileId()
		if len(rawID) != 32 {
			continue
		}
		var fid encoding.ID
		copy(fid[:], rawID)
		if !hasCur || curID != fid {
			curID = fid
			curBuf.Reset()
			sz := frame.GetSize()
			if maxBytes > 0 {
				if sz == 0 || sz > maxBytes {
					sz = maxBytes
				}
				curBuf.Grow(int(sz))
			} else if sz > 0 && sz <= shard.MaxIndexedFileBytes {
				curBuf.Grow(int(sz))
			}
			hasCur = true
		}
		if chunk := frame.GetData(); len(chunk) > 0 {
			if maxBytes == 0 {
				curBuf.Write(chunk)
			} else if uint64(curBuf.Len()) < maxBytes {
				rem := int(maxBytes) - curBuf.Len()
				if len(chunk) > rem {
					chunk = chunk[:rem]
				}
				curBuf.Write(chunk)
			}
		}
		if frame.GetLast() {
			data := make([]byte, curBuf.Len())
			copy(data, curBuf.Bytes())
			out[fid] = data
			hasCur = false
			curBuf.Reset()
		}
	}
	return out, nil
}

// Indexer maintains every repository's trigram search index in sync with main on ok scm and
// runs size-capped leveled compaction and format upgrades.
type Indexer struct {
	store       *Store
	blobs       blob.Store
	cache       *ShardCache
	scm         SCMClient
	locker      *lock.Lock
	pollEvery   time.Duration
	log         *slog.Logger
	upgradedGen map[int64]int64
}

// NewIndexer constructs an Indexer.
func NewIndexer(store *Store, blobs blob.Store, cache *ShardCache, scm SCMClient, log *slog.Logger) *Indexer {
	if log == nil {
		log = slog.Default()
	}
	return &Indexer{
		store:       store,
		blobs:       blobs,
		cache:       cache,
		scm:         scm,
		locker:      lock.New(store.Pool()),
		pollEvery:   defaultPollEvery,
		log:         log,
		upgradedGen: make(map[int64]int64),
	}
}

// Run acquires the leader lock and continuously indexes all repositories until ctx ends.
func (ix *Indexer) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := ix.locker.LockFn(ctx, "leaders", "ok-search-indexer", 10*time.Second, func(lctx context.Context) error {
			ix.log.Info("ok-search: acquired indexer leadership")
			lastSweep := time.Time{}
			for {
				if err := ix.IndexAll(lctx); err != nil && lctx.Err() == nil {
					ix.log.Warn("ok-search: index pass failed", slog.Any("err", err))
				}
				if time.Since(lastSweep) >= 10*time.Minute {
					if n, err := ix.store.SweepRetiredShards(lctx, ix.blobs, shardRetention); err != nil && lctx.Err() == nil {
						ix.log.Warn("ok-search: sweep retired shards failed", slog.Any("err", err))
					} else if n > 0 {
						ix.log.Info("ok-search: swept retired shards", slog.Int("count", n))
					}
					lastSweep = time.Now()
				}
				select {
				case <-lctx.Done():
					return context.Cause(lctx)
				case <-time.After(ix.pollEvery):
				}
			}
		})
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !errors.Is(err, lock.ErrNotAcquired) {
			ix.log.Warn("ok-search: indexer lock loop error", slog.Any("err", err))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// IndexAll checks every repository on ok scm and indexes any whose main head advanced.
func (ix *Indexer) IndexAll(ctx context.Context) error {
	repos, err := ix.scm.ListRepositories(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, repo := range repos {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := ix.IndexRepository(ctx, repo); err != nil {
			ix.log.Warn("ok-search: index repository failed",
				slog.Int64("repo_id", repo.GetId()),
				slog.String("repo", repo.GetName()),
				slog.Any("err", err))
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// IndexRepository brings repo's index up to repo.Head (bootstrap or incremental delta + compaction).
func (ix *Indexer) IndexRepository(ctx context.Context, repo *scmpb.Repository) error {
	repoID := repo.GetId()
	var headCommit encoding.ID
	if len(repo.GetHead()) == 32 {
		copy(headCommit[:], repo.GetHead())
	}
	if headCommit == (encoding.ID{}) {
		return nil // Empty repository with no commits yet.
	}

	latest, err := ix.store.LatestGeneration(ctx, repoID)
	if err != nil {
		return err
	}
	if latest != nil && latest.CommitID == headCommit {
		// Head unchanged; still run compaction if pending from a prior pass.
		return ix.maybeCompact(ctx, repoID, latest)
	}

	headTree, err := ix.scm.GetCommitRootTree(ctx, repoID, headCommit)
	if err != nil {
		return err
	}
	if latest != nil && latest.RootTreeID == headTree {
		// Tree unchanged (e.g., empty commit on main); advance generation pointer cheaply.
		nextGen := *latest
		nextGen.GenerationID = latest.GenerationID + 1
		nextGen.CommitID = headCommit
		nextGen.Checkpoint = nextGen.GenerationID%100 == 0
		return ix.store.CommitGeneration(ctx, nextGen, nil, nil)
	}

	if latest == nil {
		return ix.bootstrap(ctx, repoID, repo.GetName(), headCommit, headTree)
	}
	gen, err := ix.incremental(ctx, repoID, latest, headCommit, headTree)
	if err != nil {
		return err
	}
	return ix.maybeCompact(ctx, repoID, gen)
}

type fetchItem struct {
	path   string
	fileID encoding.ID
	size   uint64
}

type fetchedBatch struct {
	items []fetchItem
	data  map[encoding.ID][]byte
	err   error
}

func (ix *Indexer) bootstrap(ctx context.Context, repoID int64, repoName string, commitID, treeID encoding.ID) error {
	started := time.Now()
	ix.log.Info("ok-search: starting initial repository index",
		slog.Int64("repo_id", repoID),
		slog.String("repo", repoName))

	var newShards []ShardMeta
	var shardIDs []encoding.ID
	var totalDocs, totalBytes int64
	builder := shard.NewBuilder()

	flushShard := func() error {
		if builder.DocCount() == 0 {
			return nil
		}
		meta, err := ix.writeAndUploadShard(ctx, repoID, 1, builder)
		if err != nil {
			return err
		}
		newShards = append(newShards, meta)
		shardIDs = append(shardIDs, meta.ShardID)
		totalDocs += meta.DocCount
		totalBytes += meta.ByteSize
		builder = shard.NewBuilder()
		ix.log.Info("ok-search: flushed bootstrap shard",
			slog.Int64("repo_id", repoID),
			slog.Int("shards", len(shardIDs)),
			slog.Int64("docs", totalDocs),
			slog.Int64("bytes", totalBytes))
		return nil
	}

	err := ix.streamAndBuild(ctx, repoID, nil, treeID[:], nil, func(doc shard.InputDoc) error {
		builder.Add(doc)
		if builder.Full() {
			return flushShard()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flushShard(); err != nil {
		return err
	}

	gen := Generation{
		RepositoryID: repoID,
		GenerationID: 1,
		CommitID:     commitID,
		RootTreeID:   treeID,
		ShardIDs:     shardIDs,
		DocCount:     totalDocs,
		ShardBytes:   totalBytes,
		Checkpoint:   true,
	}
	if err := ix.store.CommitGeneration(ctx, gen, newShards, nil); err != nil {
		return err
	}
	ix.log.Info("ok-search: completed initial repository index",
		slog.Int64("repo_id", repoID),
		slog.String("repo", repoName),
		slog.Int("shards", len(shardIDs)),
		slog.Int64("docs", totalDocs),
		slog.Int64("bytes", totalBytes),
		slog.Duration("elapsed", time.Since(started)))
	return nil
}

func (ix *Indexer) incremental(ctx context.Context, repoID int64, prev *Generation, commitID, treeID encoding.ID) (*Generation, error) {
	// Load existing live shards and tombstones so replaced/deleted paths are marked dead.
	readers := make([]*shard.Reader, 0, len(prev.ShardIDs))
	for _, sid := range prev.ShardIDs {
		r, err := ix.cache.GetShard(ctx, repoID, sid)
		if err != nil {
			return nil, err
		}
		readers = append(readers, r)
	}
	tombs, err := ix.cache.GetTombstones(ctx, repoID, prev.TombstoneBlobID)
	if err != nil {
		return nil, err
	}
	tombs = tombs.Clone()

	var deletedOrReplaced []string
	var newShards []ShardMeta
	addedShardIDs := make([]encoding.ID, 0, 1)
	var addedDocs, addedBytes int64
	builder := shard.NewBuilder()

	flushShard := func() error {
		if builder.DocCount() == 0 {
			return nil
		}
		meta, err := ix.writeAndUploadShard(ctx, repoID, 0, builder)
		if err != nil {
			return err
		}
		newShards = append(newShards, meta)
		addedShardIDs = append(addedShardIDs, meta.ShardID)
		addedDocs += meta.DocCount
		addedBytes += meta.ByteSize
		builder = shard.NewBuilder()
		return nil
	}

	err = ix.streamAndBuild(ctx, repoID, prev.RootTreeID[:], treeID[:], func(p string) {
		deletedOrReplaced = append(deletedOrReplaced, p)
	}, func(doc shard.InputDoc) error {
		builder.Add(doc)
		if builder.Full() {
			return flushShard()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := flushShard(); err != nil {
		return nil, err
	}

	var deadAdded int64
	for _, p := range deletedOrReplaced {
		// Walk shards newest-to-oldest and tombstone every live occurrence of p.
		for i := len(readers) - 1; i >= 0; i-- {
			r := readers[i]
			if docID, ok := r.LookupPath(p); ok && !tombs[r.ID()].IsDead(docID) {
				tombs.Mark(r.ID(), docID)
				deadAdded++
			}
		}
	}

	tombBytes, tombID := shard.EncodeTombstones(tombs)
	if tombID != (encoding.ID{}) && tombID != prev.TombstoneBlobID {
		if err := ix.blobs.Put(ctx, TombstoneBlobKey(repoID, tombID), bytes.NewReader(tombBytes), int64(len(tombBytes))); err != nil {
			return nil, fmt.Errorf("index: upload tombstones %x: %w", tombID, err)
		}
		ix.cache.PutTombstones(tombID, tombs)
	}

	allShards := make([]encoding.ID, 0, len(prev.ShardIDs)+len(addedShardIDs))
	allShards = append(allShards, prev.ShardIDs...)
	allShards = append(allShards, addedShardIDs...)
	docCount := prev.DocCount + addedDocs - deadAdded
	if docCount < 0 {
		docCount = 0
	}
	gen := Generation{
		RepositoryID:    repoID,
		GenerationID:    prev.GenerationID + 1,
		CommitID:        commitID,
		RootTreeID:      treeID,
		ShardIDs:        allShards,
		TombstoneBlobID: tombID,
		DocCount:        docCount,
		ShardBytes:      prev.ShardBytes + addedBytes,
		Checkpoint:      (prev.GenerationID+1)%100 == 0 || time.Since(prev.CreatedAt) >= time.Hour,
	}
	if err := ix.store.CommitGeneration(ctx, gen, newShards, nil); err != nil {
		return nil, err
	}
	return &gen, nil
}

// streamAndBuild drains StreamDiffTrees into a local temporary spool file before fetching file
// contents in parallel batches. Finishing the diff stream before starting ReadFiles prevents
// HTTP/2 connection-level flow-control deadlocks and avoids holding a long-lived diff stream
// open across multi-million-file bootstraps.
func (ix *Indexer) streamAndBuild(
	ctx context.Context,
	repoID int64,
	fromTree, toTree []byte,
	onRemove func(path string),
	onDoc func(shard.InputDoc) error,
) error {
	spoolDir := ""
	if ix.cache != nil {
		spoolDir = ix.cache.Dir()
	}
	spool, err := os.CreateTemp(spoolDir, "diff-spool-*.bin")
	if err != nil {
		return fmt.Errorf("index: create diff spool: %w", err)
	}
	spoolPath := spool.Name()
	defer func() {
		_ = spool.Close()
		_ = os.Remove(spoolPath)
	}()

	bw := bufio.NewWriterSize(spool, 1<<20)
	var hdrBuf [4]byte
	var sizeBuf [8]byte
	var spooledCount int64
	var oversized []fetchItem
	diffStart := time.Now()

	err = ix.scm.StreamDiffTrees(ctx, &scmpb.DiffTreesRequest{
		RepositoryId:  repoID,
		FromTree:      fromTree,
		ToTree:        toTree,
		DetectRenames: false,
	}, func(ch *scmpb.PathChange) error {
		switch ch.GetKind() {
		case scmpb.PathChange_KIND_DELETED:
			if onRemove != nil {
				onRemove(ch.GetPath())
			}
			return nil
		case scmpb.PathChange_KIND_MODIFIED, scmpb.PathChange_KIND_TYPE_CHANGED:
			if onRemove != nil {
				onRemove(ch.GetPath())
			}
		}
		after := ch.GetAfter()
		if after == nil {
			return nil
		}
		switch after.GetType() {
		case scmpb.EntryType_ENTRY_TYPE_SYMLINK:
			return onDoc(shard.InputDoc{Path: ch.GetPath(), Flags: shard.FlagSymlink})
		case scmpb.EntryType_ENTRY_TYPE_FILE:
			var fid encoding.ID
			if len(after.GetId()) == 32 {
				copy(fid[:], after.GetId())
			}
			sz := after.GetSize()
			if sz > shard.MaxIndexedFileBytes {
				oversized = append(oversized, fetchItem{
					path:   ch.GetPath(),
					fileID: fid,
					size:   sz,
				})
				return nil
			}
			if sz == 0 {
				return onDoc(shard.InputDoc{
					Path:     ch.GetPath(),
					FileID:   fid,
					ByteSize: 0,
				})
			}
			p := ch.GetPath()
			binary.LittleEndian.PutUint32(hdrBuf[:], uint32(len(p)))
			binary.LittleEndian.PutUint64(sizeBuf[:], sz)
			if _, err := bw.Write(hdrBuf[:]); err != nil {
				return err
			}
			if _, err := bw.WriteString(p); err != nil {
				return err
			}
			if _, err := bw.Write(fid[:]); err != nil {
				return err
			}
			if _, err := bw.Write(sizeBuf[:]); err != nil {
				return err
			}
			spooledCount++
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("index: flush diff spool: %w", err)
	}
	if len(oversized) > 0 {
		for start := 0; start < len(oversized); start += headProbeBatch {
			end := start + headProbeBatch
			if end > len(oversized) {
				end = len(oversized)
			}
			chunk := oversized[start:end]
			ids := make([]encoding.ID, len(chunk))
			for i, it := range chunk {
				ids[i] = it.fileID
			}
			heads, err := ix.readFileHeadsWithRetry(ctx, repoID, ids, headProbeBytes)
			if err != nil {
				return fmt.Errorf("index: probe oversized file heads: %w", err)
			}
			for _, it := range chunk {
				flags := shard.FlagOversized
				if head, ok := heads[it.fileID]; ok && shard.LooksBinary(head) {
					flags = shard.FlagBinary
				}
				if err := onDoc(shard.InputDoc{
					Path:     it.path,
					FileID:   it.fileID,
					ByteSize: it.size,
					Flags:    flags,
				}); err != nil {
					return err
				}
			}
		}
	}
	if spooledCount == 0 {
		return nil
	}
	if spooledCount >= 10000 {
		ix.log.Info("ok-search: spooled tree diff",
			slog.Int64("repo_id", repoID),
			slog.Int64("files", spooledCount),
			slog.Duration("elapsed", time.Since(diffStart)))
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("index: rewind diff spool: %w", err)
	}

	fctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan []fetchItem, fetchConcurrency*2)
	results := make(chan fetchedBatch, fetchConcurrency*2)

	var wg sync.WaitGroup
	for range fetchConcurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				ids := make([]encoding.ID, len(batch))
				for i, it := range batch {
					ids[i] = it.fileID
				}
				data, err := ix.readFilesWithRetry(fctx, repoID, ids)
				select {
				case results <- fetchedBatch{items: batch, data: data, err: err}:
				case <-fctx.Done():
					return
				}
			}
		}()
	}

	var collectErr error
	collectorDone := make(chan struct{})
	go func() {
		defer close(collectorDone)
		for res := range results {
			if res.err != nil {
				if collectErr == nil {
					collectErr = res.err
				}
				cancel()
				continue
			}
			if collectErr == nil {
				for _, it := range res.items {
					content := res.data[it.fileID]
					if err := onDoc(shard.InputDoc{
						Path:     it.path,
						FileID:   it.fileID,
						ByteSize: it.size,
						Content:  content,
					}); err != nil {
						collectErr = err
						cancel()
						break
					}
				}
			}
		}
	}()

	var batch []fetchItem
	var batchBytes uint64
	dispatchBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		send := batch
		batch = nil
		batchBytes = 0
		select {
		case jobs <- send:
			return nil
		case <-fctx.Done():
			return fctx.Err()
		}
	}

	br := bufio.NewReaderSize(spool, 1<<20)
	var readErr error
	for i := int64(0); i < spooledCount; i++ {
		if _, err := io.ReadFull(br, hdrBuf[:]); err != nil {
			readErr = fmt.Errorf("index: read spool path length: %w", err)
			break
		}
		plen := binary.LittleEndian.Uint32(hdrBuf[:])
		pathBytes := make([]byte, plen)
		if _, err := io.ReadFull(br, pathBytes); err != nil {
			readErr = fmt.Errorf("index: read spool path: %w", err)
			break
		}
		var fid encoding.ID
		if _, err := io.ReadFull(br, fid[:]); err != nil {
			readErr = fmt.Errorf("index: read spool file id: %w", err)
			break
		}
		if _, err := io.ReadFull(br, sizeBuf[:]); err != nil {
			readErr = fmt.Errorf("index: read spool file size: %w", err)
			break
		}
		sz := binary.LittleEndian.Uint64(sizeBuf[:])
		batch = append(batch, fetchItem{path: string(pathBytes), fileID: fid, size: sz})
		batchBytes += sz
		if len(batch) >= fetchBatchFiles || batchBytes >= fetchBatchBytes {
			if err := dispatchBatch(); err != nil {
				readErr = err
				break
			}
		}
	}
	if readErr == nil {
		readErr = dispatchBatch()
	}
	close(jobs)
	wg.Wait()
	close(results)
	<-collectorDone

	if collectErr != nil {
		return collectErr
	}
	return readErr
}

func (ix *Indexer) readFilesWithRetry(ctx context.Context, repoID int64, ids []encoding.ID) (map[encoding.ID][]byte, error) {
	var lastErr error
	backoff := 500 * time.Millisecond
	for attempt := range fetchMaxAttempts {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rctx, rcancel := context.WithTimeout(ctx, fetchAttemptTimeout)
		data, err := ix.scm.ReadFiles(rctx, repoID, ids)
		rcancel()
		if err == nil {
			return data, nil
		}
		lastErr = err
		if ctx.Err() != nil || !isRetryableReadErr(err) || attempt+1 == fetchMaxAttempts {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
	}
	return nil, lastErr
}

func (ix *Indexer) readFileHeadsWithRetry(ctx context.Context, repoID int64, ids []encoding.ID, maxBytes uint64) (map[encoding.ID][]byte, error) {
	var lastErr error
	backoff := 500 * time.Millisecond
	for attempt := range fetchMaxAttempts {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rctx, rcancel := context.WithTimeout(ctx, fetchAttemptTimeout)
		data, err := ix.scm.ReadFileHeads(rctx, repoID, ids, maxBytes)
		rcancel()
		if err == nil {
			return data, nil
		}
		lastErr = err
		if ctx.Err() != nil || !isRetryableReadErr(err) || attempt+1 == fetchMaxAttempts {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
	}
	return nil, lastErr
}

func isRetryableReadErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal, codes.Aborted:
		return true
	default:
		return false
	}
}

// maybeCompact merges small L0 delta shards into level-1 shards (size-capped at MaxShardRawBytes),
// rewrites individual shards whose tombstone ratio exceeds 30%, and upgrades legacy v1 shards to
// v2 in bounded batches.
func (ix *Indexer) maybeCompact(ctx context.Context, repoID int64, gen *Generation) error {
	if len(gen.ShardIDs) == 0 {
		return nil
	}
	metas, err := ix.store.LiveShards(ctx, repoID, gen.ShardIDs)
	if err != nil {
		return err
	}
	tombs, err := ix.cache.GetTombstones(ctx, repoID, gen.TombstoneBlobID)
	if err != nil {
		return err
	}

	// Pick candidates: either >= l0CompactionLimit small L0 shards, or any single shard with >30% dead docs.
	var l0Group []encoding.ID
	var l0Raw, l0Docs int64
	var highTomb *encoding.ID
	for _, sid := range gen.ShardIDs {
		m, ok := metas[sid]
		if !ok {
			continue
		}
		dead := int64(tombs[sid].Count())
		if m.DocCount > 0 && dead*tombstoneRatioDen >= m.DocCount*tombstoneRatioNum {
			idCopy := sid
			highTomb = &idCopy
			break
		}
		if m.Level == 0 && m.RawBytes < shard.MaxShardRawBytes/2 {
			if l0Raw+m.RawBytes <= shard.MaxShardRawBytes && l0Docs+m.DocCount <= shard.MaxShardDocs {
				l0Group = append(l0Group, sid)
				l0Raw += m.RawBytes
				l0Docs += m.DocCount
			}
		}
	}

	var toCompact []encoding.ID
	var targetLevel int16 = 1
	switch {
	case highTomb != nil:
		toCompact = []encoding.ID{*highTomb}
		if m, ok := metas[*highTomb]; ok && m.Level > targetLevel {
			targetLevel = m.Level
		}
	case len(l0Group) >= l0CompactionLimit:
		toCompact = l0Group
	default:
		return ix.maybeUpgradeShards(ctx, repoID, gen, metas, tombs)
	}

	readers := make([]*shard.Reader, 0, len(toCompact))
	compactSet := make(map[encoding.ID]bool, len(toCompact))
	for _, sid := range toCompact {
		r, err := ix.cache.GetShard(ctx, repoID, sid)
		if err != nil {
			return err
		}
		readers = append(readers, r)
		compactSet[sid] = true
	}

	var buf bytes.Buffer
	newID, totalBytes, rawBytes, docCount, err := shard.Compact(readers, tombs, &buf)
	if err != nil {
		return err
	}

	var newShards []ShardMeta
	if docCount > 0 {
		if err := ix.blobs.Put(ctx, ShardBlobKey(repoID, newID), bytes.NewReader(buf.Bytes()), totalBytes); err != nil {
			return fmt.Errorf("index: upload compacted shard %x: %w", newID, err)
		}
		if _, err := ix.cache.PutLocal(repoID, newID, buf.Bytes()); err != nil {
			return err
		}
		newShards = append(newShards, ShardMeta{
			RepositoryID: repoID,
			ShardID:      newID,
			Level:        targetLevel,
			DocCount:     int64(docCount),
			ByteSize:     totalBytes,
			RawBytes:     rawBytes,
		})
	}

	nextTombs := tombs.Clone()
	for sid := range compactSet {
		delete(nextTombs, sid)
	}
	tombBytes, tombID := shard.EncodeTombstones(nextTombs)
	if tombID != (encoding.ID{}) && tombID != gen.TombstoneBlobID {
		if err := ix.blobs.Put(ctx, TombstoneBlobKey(repoID, tombID), bytes.NewReader(tombBytes), int64(len(tombBytes))); err != nil {
			return fmt.Errorf("index: upload compacted tombstones %x: %w", tombID, err)
		}
		ix.cache.PutTombstones(tombID, nextTombs)
	}

	nextShardIDs := make([]encoding.ID, 0, len(gen.ShardIDs)-len(toCompact)+len(newShards))
	var nextBytes int64
	for _, sid := range gen.ShardIDs {
		if compactSet[sid] {
			continue
		}
		nextShardIDs = append(nextShardIDs, sid)
		if m, ok := metas[sid]; ok {
			nextBytes += m.ByteSize
		}
	}
	if docCount > 0 {
		nextShardIDs = append(nextShardIDs, newID)
		nextBytes += totalBytes
	}

	nextGen := Generation{
		RepositoryID:    repoID,
		GenerationID:    gen.GenerationID + 1,
		CommitID:        gen.CommitID,
		RootTreeID:      gen.RootTreeID,
		ShardIDs:        nextShardIDs,
		TombstoneBlobID: tombID,
		DocCount:        gen.DocCount,
		ShardBytes:      nextBytes,
		Checkpoint:      gen.Checkpoint,
	}
	return ix.store.CommitGeneration(ctx, nextGen, newShards, toCompact)
}

func shardNeedsUpgrade(r *shard.Reader, dead *shard.DeadSet) bool {
	if r.Version() < shard.Version {
		return true
	}
	for _, docID := range r.OversizedDocs() {
		if dead.IsDead(docID) {
			continue
		}
		if r.Doc(docID).ByteSize <= shard.MaxIndexedFileBytes {
			return true
		}
	}
	return false
}

// maybeUpgradeShards rewrites legacy shards (format version < shard.Version) or shards carrying
// FlagOversized documents that now fit within MaxIndexedFileBytes in bounded batches without a
// full repository re-bootstrap.
func (ix *Indexer) maybeUpgradeShards(
	ctx context.Context,
	repoID int64,
	gen *Generation,
	metas map[encoding.ID]ShardMeta,
	tombs shard.Tombstones,
) error {
	if ix.upgradedGen[repoID] == gen.GenerationID {
		return nil
	}
	var batch []*shard.Reader
	hasMore := false
	for idx, sid := range gen.ShardIDs {
		r, err := ix.cache.GetShard(ctx, repoID, sid)
		if err != nil {
			return err
		}
		if shardNeedsUpgrade(r, tombs[sid]) {
			batch = append(batch, r)
			if len(batch) >= v1UpgradeBatch {
				hasMore = idx+1 < len(gen.ShardIDs)
				break
			}
		}
	}
	if len(batch) == 0 {
		ix.upgradedGen[repoID] = gen.GenerationID
		return nil
	}

	start := time.Now()
	type upgradeResult struct {
		oldID        encoding.ID
		replacement  *ShardMeta
		reclassified int
	}
	results := make([]upgradeResult, len(batch))
	workers := v1UpgradeConcurrency
	if workers > len(batch) {
		workers = len(batch)
	}
	jobs := make(chan int, len(batch))
	for i := range batch {
		jobs <- i
	}
	close(jobs)

	uctx, ucancel := context.WithCancel(ctx)
	defer ucancel()

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if uctx.Err() != nil {
					return
				}
				oldR := batch[idx]
				level := int16(0)
				if m, ok := metas[oldR.ID()]; ok {
					level = m.Level
				}
				sm, reclass, err := ix.upgradeOneShard(uctx, repoID, oldR, tombs[oldR.ID()], level)
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					ucancel()
					return
				}
				results[idx] = upgradeResult{
					oldID:        oldR.ID(),
					replacement:  sm,
					reclassified: reclass,
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	replacements := make(map[encoding.ID]*ShardMeta, len(results))
	retired := make([]encoding.ID, 0, len(results))
	newShards := make([]ShardMeta, 0, len(results))
	totalReclassified := 0
	for _, res := range results {
		replacements[res.oldID] = res.replacement
		retired = append(retired, res.oldID)
		totalReclassified += res.reclassified
		if res.replacement != nil {
			newShards = append(newShards, *res.replacement)
		}
	}

	nextTombs := tombs.Clone()
	for _, sid := range retired {
		delete(nextTombs, sid)
	}
	tombBytes, tombID := shard.EncodeTombstones(nextTombs)
	if tombID != (encoding.ID{}) && tombID != gen.TombstoneBlobID {
		if err := ix.blobs.Put(ctx, TombstoneBlobKey(repoID, tombID), bytes.NewReader(tombBytes), int64(len(tombBytes))); err != nil {
			return fmt.Errorf("index: upload upgraded tombstones %x: %w", tombID, err)
		}
		ix.cache.PutTombstones(tombID, nextTombs)
	}

	nextShardIDs := make([]encoding.ID, 0, len(gen.ShardIDs))
	var nextBytes int64
	for _, sid := range gen.ShardIDs {
		if rep, ok := replacements[sid]; ok {
			if rep != nil {
				nextShardIDs = append(nextShardIDs, rep.ShardID)
				nextBytes += rep.ByteSize
			}
			continue
		}
		nextShardIDs = append(nextShardIDs, sid)
		if m, ok := metas[sid]; ok {
			nextBytes += m.ByteSize
		}
	}

	nextGen := Generation{
		RepositoryID:    repoID,
		GenerationID:    gen.GenerationID + 1,
		CommitID:        gen.CommitID,
		RootTreeID:      gen.RootTreeID,
		ShardIDs:        nextShardIDs,
		TombstoneBlobID: tombID,
		DocCount:        gen.DocCount,
		ShardBytes:      nextBytes,
		Checkpoint:      gen.Checkpoint && !hasMore,
	}
	if err := ix.store.CommitGeneration(ctx, nextGen, newShards, retired); err != nil {
		return err
	}
	if !hasMore {
		ix.upgradedGen[repoID] = nextGen.GenerationID
	}
	ix.log.Info("ok-search: upgraded shards to v2",
		slog.Int64("repo_id", repoID),
		slog.Int64("generation_id", nextGen.GenerationID),
		slog.Int("upgraded", len(batch)),
		slog.Int("reclassified_oversized_binary", totalReclassified),
		slog.Bool("has_more", hasMore),
		slog.Duration("elapsed", time.Since(start)))
	return nil
}

func (ix *Indexer) upgradeOneShard(
	ctx context.Context,
	repoID int64,
	r *shard.Reader,
	dead *shard.DeadSet,
	level int16,
) (*ShardMeta, int, error) {
	n := r.DocCount()
	var indexableIDs []encoding.ID
	seenIndexable := make(map[encoding.ID]struct{})
	var probeIDs []encoding.ID
	for docID := uint32(0); docID < n; docID++ {
		if dead.IsDead(docID) {
			continue
		}
		flags := r.Flags(docID)
		if flags&shard.FlagOversized != 0 && flags&shard.FlagBinary == 0 && flags&shard.FlagSecretPointer == 0 {
			meta := r.Doc(docID)
			if meta.ByteSize <= shard.MaxIndexedFileBytes {
				if _, dup := seenIndexable[meta.FileID]; !dup {
					seenIndexable[meta.FileID] = struct{}{}
					indexableIDs = append(indexableIDs, meta.FileID)
				}
			} else {
				probeIDs = append(probeIDs, meta.FileID)
			}
		}
	}

	fetchedOversized := make(map[encoding.ID][]byte, len(indexableIDs))
	for _, fid := range indexableIDs {
		data, err := ix.readFilesWithRetry(ctx, repoID, []encoding.ID{fid})
		if err != nil {
			return nil, 0, fmt.Errorf("index: fetch oversized file %x for shard %x: %w", fid, r.ID(), err)
		}
		if raw, ok := data[fid]; ok {
			fetchedOversized[fid] = raw
		}
	}

	binaryOversized := make(map[encoding.ID]bool)
	for start := 0; start < len(probeIDs); start += headProbeBatch {
		end := start + headProbeBatch
		if end > len(probeIDs) {
			end = len(probeIDs)
		}
		heads, err := ix.readFileHeadsWithRetry(ctx, repoID, probeIDs[start:end], headProbeBytes)
		if err != nil {
			return nil, 0, fmt.Errorf("index: probe oversized shard %x heads: %w", r.ID(), err)
		}
		for fid, head := range heads {
			if shard.LooksBinary(head) {
				binaryOversized[fid] = true
			}
		}
	}

	b := shard.NewBuilder()
	reclassified := 0
	for docID := uint32(0); docID < n; docID++ {
		if dead.IsDead(docID) {
			continue
		}
		meta := r.Doc(docID)
		var content []byte
		if meta.FrameLen > 0 {
			raw, err := r.ReadContent(docID)
			if err != nil {
				return nil, 0, err
			}
			content = make([]byte, len(raw))
			copy(content, raw)
		}
		flags := meta.Flags
		if flags&shard.FlagOversized != 0 {
			if raw, ok := fetchedOversized[meta.FileID]; ok {
				content = raw
				flags &^= shard.FlagOversized | shard.FlagUnindexed
				reclassified++
			} else if binaryOversized[meta.FileID] {
				flags = (flags &^ shard.FlagOversized) | shard.FlagBinary
				reclassified++
			}
		}
		b.Add(shard.InputDoc{
			Path:     meta.Path,
			FileID:   meta.FileID,
			ByteSize: meta.ByteSize,
			Content:  content,
			Flags:    flags,
		})
	}
	if b.DocCount() == 0 {
		return nil, reclassified, nil
	}
	sm, err := ix.writeAndUploadShard(ctx, repoID, level, b)
	if err != nil {
		return nil, 0, err
	}
	return &sm, reclassified, nil
}

func (ix *Indexer) writeAndUploadShard(ctx context.Context, repoID int64, level int16, b *shard.Builder) (ShardMeta, error) {
	var buf bytes.Buffer
	id, totalBytes, rawBytes, err := b.Build(&buf)
	if err != nil {
		return ShardMeta{}, err
	}
	if err := ix.blobs.Put(ctx, ShardBlobKey(repoID, id), bytes.NewReader(buf.Bytes()), totalBytes); err != nil {
		return ShardMeta{}, fmt.Errorf("index: upload shard %x: %w", id, err)
	}
	if _, err := ix.cache.PutLocal(repoID, id, buf.Bytes()); err != nil {
		return ShardMeta{}, err
	}
	return ShardMeta{
		RepositoryID: repoID,
		ShardID:      id,
		Level:        level,
		DocCount:     int64(b.DocCount()),
		ByteSize:     totalBytes,
		RawBytes:     rawBytes,
	}, nil
}

package index

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Cidan/ok/internal/blob"
	"github.com/Cidan/ok/internal/lock"
	"github.com/Cidan/ok/internal/migrate"
	"github.com/Cidan/ok/internal/scm/encoding"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Migrations is ok search's PostgreSQL schema.
var Migrations = migrate.MustLoad(migrationsFS, "migrations")

// Schema is the PostgreSQL schema ok search keeps its tables in.
const Schema = "search"

// ShardMeta describes one immutable shard stored in search_shard.
type ShardMeta struct {
	RepositoryID int64
	ShardID      encoding.ID
	Level        int16
	DocCount     int64
	ByteSize     int64
	RawBytes     int64
	CreatedAt    time.Time
}

// Generation describes one committed index generation for a repository.
type Generation struct {
	RepositoryID    int64
	GenerationID    int64
	CommitID        encoding.ID
	RootTreeID      encoding.ID
	ShardIDs        []encoding.ID
	TombstoneBlobID encoding.ID
	DocCount        int64
	ShardBytes      int64
	Checkpoint      bool
	CreatedAt       time.Time
}

// Store persists shard inventory, generation pointers, and repository cursors in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore wraps a pgxpool targeting ok search's schema.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// OpenStore brings the database behind pool to ok search's schema (and leader lock table) and
// returns a Store over it.
func OpenStore(ctx context.Context, pool *pgxpool.Pool) (*Store, error) {
	if _, err := migrate.Apply(ctx, pool, Schema, Migrations); err != nil {
		return nil, err
	}
	if err := lock.Ensure(ctx, pool); err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Pool returns the underlying connection pool (used by leader locking).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// LatestGeneration returns the newest committed generation for repoID, or (nil, nil) if none.
func (s *Store) LatestGeneration(ctx context.Context, repoID int64) (*Generation, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT repository_id, generation_id, commit_id, root_tree_id, shard_ids,
		       tombstone_blob_id, doc_count, shard_bytes, checkpoint, created_at
		FROM search_generation
		WHERE repository_id = $1
		ORDER BY generation_id DESC
		LIMIT 1`, repoID)
	return scanGeneration(row)
}

// GenerationByTree returns the newest generation whose root_tree_id equals treeID, or (nil, nil).
func (s *Store) GenerationByTree(ctx context.Context, repoID int64, treeID encoding.ID) (*Generation, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT repository_id, generation_id, commit_id, root_tree_id, shard_ids,
		       tombstone_blob_id, doc_count, shard_bytes, checkpoint, created_at
		FROM search_generation
		WHERE repository_id = $1 AND root_tree_id = $2
		ORDER BY generation_id DESC
		LIMIT 1`, repoID, treeID[:])
	return scanGeneration(row)
}

// GenerationByCommit returns the newest generation whose commit_id equals commitID, or (nil, nil).
func (s *Store) GenerationByCommit(ctx context.Context, repoID int64, commitID encoding.ID) (*Generation, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT repository_id, generation_id, commit_id, root_tree_id, shard_ids,
		       tombstone_blob_id, doc_count, shard_bytes, checkpoint, created_at
		FROM search_generation
		WHERE repository_id = $1 AND commit_id = $2
		ORDER BY generation_id DESC
		LIMIT 1`, repoID, commitID[:])
	return scanGeneration(row)
}

// ListIndexedRepositories returns the repository IDs that have at least one committed generation.
func (s *Store) ListIndexedRepositories(ctx context.Context) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT repository_id FROM search_cursor ORDER BY repository_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// LiveShards returns metadata for the given shard IDs in repoID.
func (s *Store) LiveShards(ctx context.Context, repoID int64, ids []encoding.ID) (map[encoding.ID]ShardMeta, error) {
	if len(ids) == 0 {
		return map[encoding.ID]ShardMeta{}, nil
	}
	rawIDs := make([][]byte, len(ids))
	for i, id := range ids {
		b := make([]byte, 32)
		copy(b, id[:])
		rawIDs[i] = b
	}
	rows, err := s.pool.Query(ctx, `
		SELECT repository_id, shard_id, level, doc_count, byte_size, raw_bytes, created_at
		FROM search_shard
		WHERE repository_id = $1 AND shard_id = ANY($2)`, repoID, rawIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[encoding.ID]ShardMeta, len(ids))
	for rows.Next() {
		var m ShardMeta
		var sid []byte
		if err := rows.Scan(&m.RepositoryID, &sid, &m.Level, &m.DocCount, &m.ByteSize, &m.RawBytes, &m.CreatedAt); err != nil {
			return nil, err
		}
		if len(sid) != 32 {
			continue
		}
		copy(m.ShardID[:], sid)
		out[m.ShardID] = m
	}
	return out, rows.Err()
}

// CommitGeneration atomically records new shards, retires compacted shards, inserts a new
// search_generation row, and advances search_cursor.
func (s *Store) CommitGeneration(ctx context.Context, gen Generation, newShards []ShardMeta, retiredShards []encoding.ID) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	for _, sm := range newShards {
		if _, err := tx.Exec(ctx, `
			INSERT INTO search_shard (repository_id, shard_id, level, doc_count, byte_size, raw_bytes)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (repository_id, shard_id) DO NOTHING`,
			gen.RepositoryID, sm.ShardID[:], sm.Level, sm.DocCount, sm.ByteSize, sm.RawBytes); err != nil {
			return fmt.Errorf("insert shard %x: %w", sm.ShardID, err)
		}
	}

	for _, rid := range retiredShards {
		if _, err := tx.Exec(ctx, `
			UPDATE search_shard SET retired_at = now()
			WHERE repository_id = $1 AND shard_id = $2 AND retired_at IS NULL`,
			gen.RepositoryID, rid[:]); err != nil {
			return fmt.Errorf("retire shard %x: %w", rid, err)
		}
	}

	rawShards := make([][]byte, len(gen.ShardIDs))
	for i, id := range gen.ShardIDs {
		b := make([]byte, 32)
		copy(b, id[:])
		rawShards[i] = b
	}
	tombBytes := []byte{}
	if gen.TombstoneBlobID != (encoding.ID{}) {
		tombBytes = gen.TombstoneBlobID[:]
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO search_generation (
			repository_id, generation_id, commit_id, root_tree_id,
			shard_ids, tombstone_blob_id, doc_count, shard_bytes, checkpoint
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		gen.RepositoryID, gen.GenerationID, gen.CommitID[:], gen.RootTreeID[:],
		rawShards, tombBytes, gen.DocCount, gen.ShardBytes, gen.Checkpoint); err != nil {
		return fmt.Errorf("insert generation %d: %w", gen.GenerationID, err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO search_cursor (repository_id, generation_id, commit_id, root_tree_id, updated_at)
		VALUES ($1, $2, $3, $4, now())
		ON CONFLICT (repository_id) DO UPDATE SET
			generation_id = EXCLUDED.generation_id,
			commit_id = EXCLUDED.commit_id,
			root_tree_id = EXCLUDED.root_tree_id,
			updated_at = now()`,
		gen.RepositoryID, gen.GenerationID, gen.CommitID[:], gen.RootTreeID[:]); err != nil {
		return fmt.Errorf("upsert cursor: %w", err)
	}

	return tx.Commit(ctx)
}

// SweepRetiredShards deletes retired shards older than retention from S3 and PostgreSQL, skipping
// any shard still referenced by a retained generation.
func (s *Store) SweepRetiredShards(ctx context.Context, blobs blob.Store, retention time.Duration) (int, error) {
	cutoff := time.Now().Add(-retention)
	rows, err := s.pool.Query(ctx, `
		SELECT sh.repository_id, sh.shard_id
		FROM search_shard sh
		WHERE sh.retired_at IS NOT NULL
		  AND sh.retired_at < $1
		  AND NOT EXISTS (
			SELECT 1 FROM search_generation g
			WHERE g.repository_id = sh.repository_id
			  AND (g.checkpoint OR g.created_at >= $1)
			  AND sh.shard_id = ANY(g.shard_ids)
		  )
		LIMIT 256`, cutoff)
	if err != nil {
		return 0, err
	}
	type target struct {
		repoID  int64
		shardID encoding.ID
	}
	var targets []target
	for rows.Next() {
		var repoID int64
		var sid []byte
		if err := rows.Scan(&repoID, &sid); err != nil {
			rows.Close()
			return 0, err
		}
		if len(sid) == 32 {
			var id encoding.ID
			copy(id[:], sid)
			targets = append(targets, target{repoID: repoID, shardID: id})
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(targets) == 0 {
		return 0, nil
	}
	keys := make([]string, len(targets))
	for i, t := range targets {
		keys[i] = ShardBlobKey(t.repoID, t.shardID)
	}
	if err := blobs.Delete(ctx, keys...); err != nil {
		return 0, err
	}
	deleted := 0
	for _, t := range targets {
		if _, err := s.pool.Exec(ctx, `DELETE FROM search_shard WHERE repository_id = $1 AND shard_id = $2`,
			t.repoID, t.shardID[:]); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

func scanGeneration(row pgx.Row) (*Generation, error) {
	var g Generation
	var commitBytes, treeBytes, tombBytes []byte
	var rawShards [][]byte
	err := row.Scan(
		&g.RepositoryID, &g.GenerationID, &commitBytes, &treeBytes,
		&rawShards, &tombBytes, &g.DocCount, &g.ShardBytes, &g.Checkpoint, &g.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(commitBytes) == 32 {
		copy(g.CommitID[:], commitBytes)
	}
	if len(treeBytes) == 32 {
		copy(g.RootTreeID[:], treeBytes)
	}
	if len(tombBytes) == 32 {
		copy(g.TombstoneBlobID[:], tombBytes)
	}
	g.ShardIDs = make([]encoding.ID, 0, len(rawShards))
	for _, raw := range rawShards {
		if len(raw) == 32 {
			var id encoding.ID
			copy(id[:], raw)
			g.ShardIDs = append(g.ShardIDs, id)
		}
	}
	return &g, nil
}

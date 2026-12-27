package index

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/search/query"
	"github.com/Cidan/ok/internal/search/shard"
	"github.com/Cidan/ok/internal/secrets"
	scmpb "github.com/Cidan/ok/proto/ok/scm/v1"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

const (
	DefaultMaxCandidates = 50_000
	DefaultMaxMatches    = 1_000
	MaxDeltaFiles        = 5_000
	defaultWarmEvery     = 15 * time.Second
)

var errDeltaBudgetExceeded = errors.New("index: workspace diff exceeds delta budget")

// Engine serves SearchCandidates, SearchMatches, and GetIndexStatus over mmap'd shards and
// reconciles arbitrary workspace base trees against the nearest indexed generation.
type Engine struct {
	store *Store
	cache *ShardCache
	scm   SCMClient
}

// NewEngine creates a query Engine.
func NewEngine(store *Store, cache *ShardCache, scm SCMClient) *Engine {
	return &Engine{
		store: store,
		cache: cache,
		scm:   scm,
	}
}

// WarmLoop periodically downloads and mmaps the latest committed generation of every indexed
// repository on this replica so queries hit local disk storage instead of waiting on object storage.
func (e *Engine) WarmLoop(ctx context.Context, log *slog.Logger) error {
	if log == nil {
		log = slog.Default()
	}
	warmed := make(map[int64]int64)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		repos, err := e.store.ListIndexedRepositories(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Warn("ok-search: list indexed repositories for warming failed", slog.Any("err", err))
			}
		} else {
			for _, repoID := range repos {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				g, err := e.store.LatestGeneration(ctx, repoID)
				if err != nil {
					if ctx.Err() == nil {
						log.Warn("ok-search: warm lookup generation failed",
							slog.Int64("repo_id", repoID),
							slog.Any("err", err))
					}
					continue
				}
				if g == nil || warmed[repoID] == g.GenerationID {
					continue
				}
				start := time.Now()
				if _, _, err := e.loadGenerationWithWorkers(ctx, repoID, g, 2); err != nil {
					if ctx.Err() == nil {
						log.Warn("ok-search: warm repository shards failed",
							slog.Int64("repo_id", repoID),
							slog.Int64("generation_id", g.GenerationID),
							slog.Any("err", err))
					}
					continue
				}
				warmed[repoID] = g.GenerationID
				if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
					log.Info("ok-search: warmed repository shards",
						slog.Int64("repo_id", repoID),
						slog.Int64("generation_id", g.GenerationID),
						slog.Int("shards", len(g.ShardIDs)),
						slog.Duration("elapsed", elapsed))
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(defaultWarmEvery):
		}
	}
}

type deltaFile struct {
	path   string
	fileID encoding.ID
	size   uint64
}

type reconciled struct {
	gen      *Generation
	excluded map[string]struct{} // paths deleted/modified in target tree relative to gen
	added    []deltaFile         // files added/modified in target tree relative to gen
	exceeded bool
}

func (e *Engine) reconcile(ctx context.Context, repoID int64, treeBytes, commitBytes []byte) (*reconciled, error) {
	var wantTree encoding.ID
	hasTree := len(treeBytes) == 32
	if hasTree {
		copy(wantTree[:], treeBytes)
	}
	var wantCommit encoding.ID
	hasCommit := len(commitBytes) == 32
	if hasCommit {
		copy(wantCommit[:], commitBytes)
	}

	// Fast path 1: exact tree_id match in search_generation.
	if hasTree {
		g, err := e.store.GenerationByTree(ctx, repoID, wantTree)
		if err != nil {
			return nil, err
		}
		if g != nil {
			return &reconciled{gen: g}, nil
		}
	}

	// Fast path 2: commit_id match (if tree was omitted).
	if !hasTree && hasCommit {
		g, err := e.store.GenerationByCommit(ctx, repoID, wantCommit)
		if err != nil {
			return nil, err
		}
		if g != nil {
			return &reconciled{gen: g}, nil
		}
	}

	// Fall back to latest indexed generation.
	latest, err := e.store.LatestGeneration(ctx, repoID)
	if err != nil {
		return nil, err
	}
	if latest == nil {
		return nil, nil
	}
	if !hasTree || latest.RootTreeID == wantTree {
		return &reconciled{gen: latest}, nil
	}

	// Compute bounded delta from latest.RootTreeID -> wantTree.
	excluded := make(map[string]struct{})
	var added []deltaFile
	dctx, cancel := context.WithCancel(ctx)
	defer cancel()

	count := 0
	err = e.scm.StreamDiffTrees(dctx, &scmpb.DiffTreesRequest{
		RepositoryId:  repoID,
		FromTree:      latest.RootTreeID[:],
		ToTree:        wantTree[:],
		DetectRenames: false,
	}, func(ch *scmpb.PathChange) error {
		count++
		if count > MaxDeltaFiles {
			cancel()
			return errDeltaBudgetExceeded
		}
		switch ch.GetKind() {
		case scmpb.PathChange_KIND_DELETED:
			excluded[ch.GetPath()] = struct{}{}
			return nil
		case scmpb.PathChange_KIND_MODIFIED, scmpb.PathChange_KIND_TYPE_CHANGED:
			excluded[ch.GetPath()] = struct{}{}
		}
		after := ch.GetAfter()
		if after != nil && after.GetType() == scmpb.EntryType_ENTRY_TYPE_FILE {
			var fid encoding.ID
			if len(after.GetId()) == 32 {
				copy(fid[:], after.GetId())
			}
			added = append(added, deltaFile{
				path:   ch.GetPath(),
				fileID: fid,
				size:   after.GetSize(),
			})
		}
		return nil
	})
	if errors.Is(err, errDeltaBudgetExceeded) {
		return &reconciled{gen: latest, exceeded: true}, nil
	}
	if err != nil {
		return nil, err
	}
	return &reconciled{
		gen:      latest,
		excluded: excluded,
		added:    added,
	}, nil
}

// GetIndexStatus reports the latest committed index generation for repoID.
func (e *Engine) GetIndexStatus(ctx context.Context, repoID int64) (*searchpb.GetIndexStatusResponse, error) {
	g, err := e.store.LatestGeneration(ctx, repoID)
	if err != nil {
		return nil, err
	}
	if g == nil {
		return &searchpb.GetIndexStatusResponse{Indexed: false}, nil
	}
	return &searchpb.GetIndexStatusResponse{
		Indexed:      true,
		GenerationId: g.GenerationID,
		CommitId:     append([]byte(nil), g.CommitID[:]...),
		RootTreeId:   append([]byte(nil), g.RootTreeID[:]...),
		ShardCount:   uint32(len(g.ShardIDs)),
		DocCount:     uint64(g.DocCount),
		ShardBytes:   uint64(g.ShardBytes),
	}, nil
}

// SearchCandidates returns a zero-false-negative sorted superset of repo-relative file paths that
// may match req.Query, or sets Fallback=true when pruning cannot safely accelerate the query.
func (e *Engine) SearchCandidates(ctx context.Context, req *searchpb.SearchCandidatesRequest) (*searchpb.SearchCandidatesResponse, error) {
	expr := query.ExtractTrigrams(req.GetQuery())
	if expr.IsAll() {
		return &searchpb.SearchCandidatesResponse{
			Fallback:       true,
			FallbackReason: "query requires fewer than three literal bytes or uses unindexable syntax",
		}, nil
	}

	rec, err := e.reconcile(ctx, req.GetRepositoryId(), req.GetTreeId(), req.GetCommitId())
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return &searchpb.SearchCandidatesResponse{
			Fallback:       true,
			FallbackReason: "repository is not yet indexed",
		}, nil
	}
	if rec.exceeded {
		return &searchpb.SearchCandidatesResponse{
			Fallback:        true,
			FallbackReason:  "workspace tree differs from indexed generation by more than delta budget",
			IndexedCommitId: append([]byte(nil), rec.gen.CommitID[:]...),
		}, nil
	}

	readers, tombs, err := e.loadGeneration(ctx, req.GetRepositoryId(), rec.gen)
	if err != nil {
		return nil, err
	}

	maxCands := int(req.GetMaxCandidates())
	if maxCands <= 0 {
		maxCands = DefaultMaxCandidates
	}

	prefixes := req.GetPathPrefixes()
	includeBinary := req.GetIncludeBinary()

	const maxVerifyCandidates = 20_000
	perShard := evalShardsDocsParallel(readers, tombs, expr, prefixes, includeBinary)
	totalShardDocs := 0
	for _, ids := range perShard {
		totalShardDocs += len(ids)
	}
	var shardPaths []string
	if verifier, ok := query.CompileCandidateVerifier(req.GetQuery()); ok && totalShardDocs > 0 && totalShardDocs <= maxVerifyCandidates {
		shardPaths = verifyCandidateShardsParallel(readers, perShard, verifier)
	} else {
		shardPaths = make([]string, 0, totalShardDocs)
		for i, ids := range perShard {
			r := readers[i]
			for _, id := range ids {
				shardPaths = append(shardPaths, r.Path(id))
			}
		}
	}

	seen := make(map[string]struct{}, len(shardPaths)+len(rec.added))
	paths := make([]string, 0, len(shardPaths)+len(rec.added))
	for _, p := range shardPaths {
		if _, dead := rec.excluded[p]; dead {
			continue
		}
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		paths = append(paths, p)
		if len(paths) > maxCands {
			return &searchpb.SearchCandidatesResponse{
				Fallback:        true,
				FallbackReason:  fmt.Sprintf("candidate count exceeded %d", maxCands),
				IndexedCommitId: append([]byte(nil), rec.gen.CommitID[:]...),
			}, nil
		}
	}

	// Union all added/modified files from the workspace tree delta directly (zero SCM file reads).
	for _, df := range rec.added {
		if secrets.IsSecret(df.path) {
			continue
		}
		if !query.MatchPrefixes(df.path, prefixes) {
			continue
		}
		if _, dup := seen[df.path]; dup {
			continue
		}
		seen[df.path] = struct{}{}
		paths = append(paths, df.path)
		if len(paths) > maxCands {
			return &searchpb.SearchCandidatesResponse{
				Fallback:        true,
				FallbackReason:  fmt.Sprintf("candidate count exceeded %d", maxCands),
				IndexedCommitId: append([]byte(nil), rec.gen.CommitID[:]...),
			}, nil
		}
	}

	sort.Strings(paths)
	return &searchpb.SearchCandidatesResponse{
		Paths:           paths,
		IndexedCommitId: append([]byte(nil), rec.gen.CommitID[:]...),
	}, nil
}

// SearchMatches streams exact line matches (with optional context) over a tree, reconciling
// workspace deltas and excluding locally overridden overlay paths.
func (e *Engine) SearchMatches(ctx context.Context, req *searchpb.SearchMatchesRequest, send func(*searchpb.SearchMatchesResponse) error) error {
	matcher, err := query.CompileMatcher(req.GetQuery())
	if err != nil {
		return err
	}
	expr := query.ExtractTrigrams(req.GetQuery())

	rec, err := e.reconcile(ctx, req.GetRepositoryId(), req.GetTreeId(), req.GetCommitId())
	if err != nil {
		return err
	}
	if rec == nil {
		return send(&searchpb.SearchMatchesResponse{
			Frame: &searchpb.SearchMatchesResponse_Summary{
				Summary: &searchpb.SearchSummary{
					FallbackNeeded: true,
					FallbackReason: "repository is not yet indexed",
				},
			},
		})
	}
	if rec.exceeded {
		return send(&searchpb.SearchMatchesResponse{
			Frame: &searchpb.SearchMatchesResponse_Summary{
				Summary: &searchpb.SearchSummary{
					IndexedCommitId: append([]byte(nil), rec.gen.CommitID[:]...),
					FallbackNeeded:  true,
					FallbackReason:  "workspace tree differs from indexed generation by more than delta budget",
				},
			},
		})
	}

	readers, tombs, err := e.loadGeneration(ctx, req.GetRepositoryId(), rec.gen)
	if err != nil {
		return err
	}

	maxMatches := int(req.GetMaxMatches())
	if maxMatches <= 0 {
		maxMatches = DefaultMaxMatches
	}
	ctxLines := int(req.GetContextLines())
	includeBinary := req.GetIncludeBinary()
	filesOnly := req.GetFilesOnly()
	prefixes := req.GetPathPrefixes()
	includes := req.GetIncludeGlobs()
	excludes := req.GetExcludeGlobs()
	sparse := req.GetSparsePatterns()

	excludeSet := make(map[string]struct{}, len(req.GetExcludePaths())+len(rec.excluded))
	for p := range rec.excluded {
		excludeSet[p] = struct{}{}
	}
	for _, p := range req.GetExcludePaths() {
		excludeSet[strings.Trim(p, "/")] = struct{}{}
	}
	excludePrefixes := make([]string, 0, len(req.GetExcludePrefixes()))
	for _, p := range req.GetExcludePrefixes() {
		p = strings.Trim(p, "/")
		if p != "" {
			excludePrefixes = append(excludePrefixes, p)
		}
	}
	isExcluded := func(p string) bool {
		if _, ok := excludeSet[p]; ok {
			return true
		}
		for _, pref := range excludePrefixes {
			if p == pref || strings.HasPrefix(p, pref+"/") {
				return true
			}
		}
		return false
	}

	type shardCand struct {
		path   string
		reader *shard.Reader
		docID  uint32
	}

	// Collect candidate documents from shards in parallel, filtering globs/sparse/exclusions.
	var shardCands []shardCand
	perShard := evalShardsDocsParallel(readers, tombs, expr, prefixes, includeBinary)
	for i, docIDs := range perShard {
		r := readers[i]
		for _, id := range docIDs {
			p := r.Path(id)
			if isExcluded(p) || !query.MatchSparse(p, sparse) || !query.MatchGlobs(p, includes, excludes) {
				continue
			}
			shardCands = append(shardCands, shardCand{path: p, reader: r, docID: id})
		}
	}

	// Filter delta added/modified files.
	var deltaCands []deltaFile
	for _, df := range rec.added {
		if secrets.IsSecret(df.path) || isExcluded(df.path) {
			continue
		}
		if !query.MatchPrefixes(df.path, prefixes) || !query.MatchSparse(df.path, sparse) || !query.MatchGlobs(df.path, includes, excludes) {
			continue
		}
		deltaCands = append(deltaCands, df)
	}

	// Fetch any uncached delta files from ok scm in bulk.
	deltaContents := make(map[encoding.ID][]byte, len(deltaCands))
	var needDelta []encoding.ID
	for _, df := range deltaCands {
		if df.size == 0 || df.size > shard.MaxIndexedFileBytes {
			continue
		}
		if b, ok := e.cache.GetDeltaFile(df.fileID); ok {
			deltaContents[df.fileID] = b
		} else {
			needDelta = append(needDelta, df.fileID)
		}
	}
	if len(needDelta) > 0 {
		fetched, err := e.scm.ReadFiles(ctx, req.GetRepositoryId(), needDelta)
		if err != nil {
			return err
		}
		for fid, data := range fetched {
			e.cache.PutDeltaFile(fid, data)
			deltaContents[fid] = data
		}
	}

	// Merge shard candidates and delta candidates into one path-sorted list.
	type candidate struct {
		path  string
		shard *shardCand
		delta *deltaFile
	}
	all := make([]candidate, 0, len(shardCands)+len(deltaCands))
	for i := range shardCands {
		all = append(all, candidate{path: shardCands[i].path, shard: &shardCands[i]})
	}
	for i := range deltaCands {
		all = append(all, candidate{path: deltaCands[i].path, delta: &deltaCands[i]})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].path < all[j].path })

	type matchResult struct {
		path      string
		fid       encoding.ID
		lines     []*searchpb.LineMatch
		cnt       int
		fileTrunc bool
		err       error
	}
	evalOne := func(cand candidate, remaining int) matchResult {
		var data []byte
		var fid encoding.ID
		if cand.shard != nil {
			meta := cand.shard.reader.Doc(cand.shard.docID)
			fid = meta.FileID
			if meta.Flags&(shard.FlagOversized|shard.FlagBinary) != 0 {
				if meta.Flags&shard.FlagBinary != 0 && !includeBinary {
					return matchResult{}
				}
				// Oversized/binary file content lives in ok scm, not in shard frames.
				if meta.ByteSize <= 64<<20 {
					if cached, ok := e.cache.GetDeltaFile(fid); ok {
						data = cached
					} else {
						fetched, err := e.scm.ReadFiles(ctx, req.GetRepositoryId(), []encoding.ID{fid})
						if err != nil {
							return matchResult{}
						}
						data = fetched[fid]
						e.cache.PutDeltaFile(fid, data)
					}
				}
			} else {
				var err error
				data, err = cand.shard.reader.ReadContent(cand.shard.docID)
				if err != nil {
					return matchResult{err: err}
				}
			}
		} else {
			fid = cand.delta.fileID
			data = deltaContents[fid]
			if !includeBinary && shard.LooksBinary(data) {
				return matchResult{}
			}
		}
		lines, cnt, fileTrunc := matcher.MatchBytes(data, ctxLines, remaining, filesOnly)
		if cnt == 0 {
			return matchResult{}
		}
		return matchResult{
			path:      cand.path,
			fid:       fid,
			lines:     lines,
			cnt:       cnt,
			fileTrunc: fileTrunc,
		}
	}

	const verifyChunkSize = 256
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	totalMatched := 0
	truncated := false
	for start := 0; start < len(all); start += verifyChunkSize {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if totalMatched >= maxMatches {
			truncated = true
			break
		}
		end := start + verifyChunkSize
		if end > len(all) {
			end = len(all)
		}
		chunk := all[start:end]
		remaining := maxMatches - totalMatched
		results := make([]matchResult, len(chunk))
		w := workers
		if w > len(chunk) {
			w = len(chunk)
		}
		if w <= 1 {
			for i, cand := range chunk {
				results[i] = evalOne(cand, remaining)
			}
		} else {
			ch := make(chan int, len(chunk))
			for i := range chunk {
				ch <- i
			}
			close(ch)
			var wg sync.WaitGroup
			for range w {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for idx := range ch {
						if ctx.Err() != nil {
							return
						}
						results[idx] = evalOne(chunk[idx], remaining)
					}
				}()
			}
			wg.Wait()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, res := range results {
			if res.err != nil {
				return res.err
			}
			if res.cnt == 0 {
				continue
			}
			if totalMatched >= maxMatches {
				truncated = true
				break
			}
			lines := res.lines
			cnt := res.cnt
			fileTrunc := res.fileTrunc
			if !filesOnly && totalMatched+cnt > maxMatches {
				lines, cnt = trimLinesToMatchLimit(lines, maxMatches-totalMatched)
				fileTrunc = true
			}
			totalMatched += cnt
			if fileTrunc {
				truncated = true
			}
			if err := send(&searchpb.SearchMatchesResponse{
				Frame: &searchpb.SearchMatchesResponse_File{
					File: &searchpb.FileMatch{
						Path:   res.path,
						FileId: append([]byte(nil), res.fid[:]...),
						Lines:  lines,
					},
				},
			}); err != nil {
				return err
			}
		}
	}

	return send(&searchpb.SearchMatchesResponse{
		Frame: &searchpb.SearchMatchesResponse_Summary{
			Summary: &searchpb.SearchSummary{
				Truncated:         truncated,
				IndexedCommitId:   append([]byte(nil), rec.gen.CommitID[:]...),
				DeltaFilesScanned: uint32(len(deltaCands)),
			},
		},
	})
}

func (e *Engine) loadGeneration(ctx context.Context, repoID int64, g *Generation) ([]*shard.Reader, shard.Tombstones, error) {
	workers := runtime.GOMAXPROCS(0)
	if workers < 2 {
		workers = 2
	}
	if workers > 4 {
		workers = 4
	}
	return e.loadGenerationWithWorkers(ctx, repoID, g, workers)
}

func (e *Engine) loadGenerationWithWorkers(ctx context.Context, repoID int64, g *Generation, workers int) ([]*shard.Reader, shard.Tombstones, error) {
	tombs, err := e.cache.GetTombstones(ctx, repoID, g.TombstoneBlobID)
	if err != nil {
		return nil, nil, err
	}
	readers := make([]*shard.Reader, len(g.ShardIDs))
	if workers > len(g.ShardIDs) {
		workers = len(g.ShardIDs)
	}
	if workers <= 1 {
		for i, sid := range g.ShardIDs {
			r, err := e.cache.GetShard(ctx, repoID, sid)
			if err != nil {
				return nil, nil, err
			}
			readers[i] = r
		}
		return readers, tombs, nil
	}
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	ch := make(chan int, len(g.ShardIDs))
	for i := range g.ShardIDs {
		ch <- i
	}
	close(ch)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range ch {
				r, err := e.cache.GetShard(ctx, repoID, g.ShardIDs[idx])
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
				readers[idx] = r
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, nil, firstErr
	}
	return readers, tombs, nil
}

func evalShardsDocsParallel(readers []*shard.Reader, tombs shard.Tombstones, expr query.Expr, prefixes []string, includeBinary bool) [][]uint32 {
	out := make([][]uint32, len(readers))
	if len(readers) <= 1 {
		for i, r := range readers {
			out[i] = query.EvalShard(r, tombs[r.ID()], expr, prefixes, includeBinary)
		}
		return out
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > len(readers) {
		workers = len(readers)
	}
	ch := make(chan int, len(readers))
	for i := range readers {
		ch <- i
	}
	close(ch)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range ch {
				r := readers[idx]
				out[idx] = query.EvalShard(r, tombs[r.ID()], expr, prefixes, includeBinary)
			}
		}()
	}
	wg.Wait()
	return out
}

func verifyCandidateShardsParallel(readers []*shard.Reader, perShard [][]uint32, verifier *query.Matcher) []string {
	perOut := make([][]string, len(readers))
	var nonEmpty []int
	for i, ids := range perShard {
		if len(ids) > 0 {
			nonEmpty = append(nonEmpty, i)
		}
	}
	if len(nonEmpty) == 0 {
		return nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	if workers > len(nonEmpty) {
		workers = len(nonEmpty)
	}
	ch := make(chan int, len(nonEmpty))
	for _, idx := range nonEmpty {
		ch <- idx
	}
	close(ch)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range ch {
				r := readers[idx]
				ids := perShard[idx]
				var kept []string
				for _, id := range ids {
					meta := r.Doc(id)
					if meta.FrameLen == 0 {
						if meta.Flags&(shard.FlagOversized|shard.FlagUnindexed|shard.FlagBinary) != 0 {
							kept = append(kept, meta.Path)
						}
						continue
					}
					data, err := r.ReadContent(id)
					if err != nil || verifier.MatchesBuffer(data) {
						kept = append(kept, meta.Path)
					}
				}
				perOut[idx] = kept
			}
		}()
	}
	wg.Wait()
	total := 0
	for _, s := range perOut {
		total += len(s)
	}
	out := make([]string, 0, total)
	for _, s := range perOut {
		out = append(out, s...)
	}
	return out
}

func trimLinesToMatchLimit(lines []*searchpb.LineMatch, limit int) ([]*searchpb.LineMatch, int) {
	if limit <= 0 {
		return nil, 0
	}
	keptMatches := 0
	lastMatchIdx := -1
	for i, l := range lines {
		if !l.GetIsContext() {
			if keptMatches >= limit {
				break
			}
			keptMatches++
			lastMatchIdx = i
		}
	}
	if lastMatchIdx < 0 {
		return nil, 0
	}
	end := lastMatchIdx + 1
	for end < len(lines) && lines[end].GetIsContext() {
		end++
	}
	return lines[:end], keptMatches
}

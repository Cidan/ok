package index

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"sort"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Cidan/ok/internal/blob"
	"github.com/Cidan/ok/internal/pgdb"
	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/search/shard"
	"github.com/Cidan/ok/internal/secrets"
	"github.com/Cidan/ok/internal/testdb"
	"github.com/Cidan/ok/internal/testdb/testobjects"
	scmpb "github.com/Cidan/ok/proto/ok/scm/v1"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

type fakeSCM struct {
	repoID  int64
	name    string
	head    encoding.ID
	commits map[encoding.ID]encoding.ID            // commit -> tree
	trees   map[encoding.ID]map[string]encoding.ID // tree -> path -> fileID
	files   map[encoding.ID][]byte                 // fileID -> bytes
	sizes   map[encoding.ID]uint64                 // optional reported size override for oversized files
}

func newFakeSCM(repoID int64, name string) *fakeSCM {
	return &fakeSCM{
		repoID:  repoID,
		name:    name,
		commits: make(map[encoding.ID]encoding.ID),
		trees:   make(map[encoding.ID]map[string]encoding.ID),
		files:   make(map[encoding.ID][]byte),
		sizes:   make(map[encoding.ID]uint64),
	}
}

func (f *fakeSCM) fileSize(id encoding.ID) uint64 {
	if sz, ok := f.sizes[id]; ok {
		return sz
	}
	return uint64(len(f.files[id]))
}

func (f *fakeSCM) commit(label string, content map[string][]byte, advanceMain bool) (encoding.ID, encoding.ID) {
	cid := encoding.Hash([]byte("commit:" + label))
	tid := encoding.Hash([]byte("tree:" + label))
	m := make(map[string]encoding.ID, len(content))
	for p, data := range content {
		fid := encoding.Hash(append([]byte("file:"+p+":"), data...))
		f.files[fid] = append([]byte(nil), data...)
		m[p] = fid
	}
	f.commits[cid] = tid
	f.trees[tid] = m
	if advanceMain {
		f.head = cid
	}
	return cid, tid
}

func (f *fakeSCM) ListRepositories(context.Context) ([]*scmpb.Repository, error) {
	return []*scmpb.Repository{{Id: f.repoID, Name: f.name, Head: append([]byte(nil), f.head[:]...)}}, nil
}

func (f *fakeSCM) GetRepository(context.Context, int64) (*scmpb.Repository, error) {
	return &scmpb.Repository{Id: f.repoID, Name: f.name, Head: append([]byte(nil), f.head[:]...)}, nil
}

func (f *fakeSCM) GetCommitRootTree(_ context.Context, _ int64, commitID encoding.ID) (encoding.ID, error) {
	return f.commits[commitID], nil
}

func (f *fakeSCM) StreamDiffTrees(_ context.Context, req *scmpb.DiffTreesRequest, fn func(*scmpb.PathChange) error) error {
	var fromMap, toMap map[string]encoding.ID
	if len(req.GetFromTree()) == 32 {
		var fid encoding.ID
		copy(fid[:], req.GetFromTree())
		fromMap = f.trees[fid]
	}
	if len(req.GetToTree()) == 32 {
		var tid encoding.ID
		copy(tid[:], req.GetToTree())
		toMap = f.trees[tid]
	}

	paths := make(map[string]struct{}, len(fromMap)+len(toMap))
	for p := range fromMap {
		paths[p] = struct{}{}
	}
	for p := range toMap {
		paths[p] = struct{}{}
	}
	sorted := make([]string, 0, len(paths))
	for p := range paths {
		sorted = append(sorted, p)
	}
	sort.Strings(sorted)

	for _, p := range sorted {
		oldID, hasOld := fromMap[p]
		newID, hasNew := toMap[p]
		switch {
		case !hasOld && hasNew:
			if err := fn(&scmpb.PathChange{
				Kind: scmpb.PathChange_KIND_ADDED,
				Path: p,
				After: &scmpb.TreeValue{
					Type: scmpb.EntryType_ENTRY_TYPE_FILE,
					Id:   append([]byte(nil), newID[:]...),
					Size: f.fileSize(newID),
				},
			}); err != nil {
				return err
			}
		case hasOld && !hasNew:
			if err := fn(&scmpb.PathChange{
				Kind: scmpb.PathChange_KIND_DELETED,
				Path: p,
			}); err != nil {
				return err
			}
		case oldID != newID:
			if err := fn(&scmpb.PathChange{
				Kind: scmpb.PathChange_KIND_MODIFIED,
				Path: p,
				After: &scmpb.TreeValue{
					Type: scmpb.EntryType_ENTRY_TYPE_FILE,
					Id:   append([]byte(nil), newID[:]...),
					Size: f.fileSize(newID),
				},
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *fakeSCM) ReadFiles(_ context.Context, _ int64, fileIDs []encoding.ID) (map[encoding.ID][]byte, error) {
	out := make(map[encoding.ID][]byte, len(fileIDs))
	for _, id := range fileIDs {
		if b, ok := f.files[id]; ok {
			out[id] = b
		}
	}
	return out, nil
}

func (f *fakeSCM) ReadFileHeads(_ context.Context, _ int64, fileIDs []encoding.ID, maxBytes uint64) (map[encoding.ID][]byte, error) {
	out := make(map[encoding.ID][]byte, len(fileIDs))
	for _, id := range fileIDs {
		if b, ok := f.files[id]; ok {
			if maxBytes > 0 && uint64(len(b)) > maxBytes {
				b = b[:maxBytes]
			}
			out[id] = b
		}
	}
	return out, nil
}

func setupTestEnv(t *testing.T) (*Store, blob.Store, *ShardCache) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgdb.Open(ctx, testdb.Postgres(t), Schema, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store, err := OpenStore(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	blobs := testobjects.Store(t)
	cache, err := NewShardCache(t.TempDir(), blobs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	return store, blobs, cache
}

func TestBootstrapIncrementalCompactionAndReconciliation(t *testing.T) {
	ctx := context.Background()
	store, blobs, cache := setupTestEnv(t)
	scm := newFakeSCM(3, "acme")

	// Commit 1 (initial main).
	ptr := secrets.Pointer(secrets.Digest{0x11, 0x22})
	c1, t1 := scm.commit("c1", map[string][]byte{
		"tools/acme/main.go":      []byte("package main\nfunc ProvisionHost() {}\n"),
		"docs/firewall.md":        []byte("host: firewall.host.acme.net\n"),
		"bootstrap/upstream/a.go": []byte("unrelated bootstrap source\n"),
		"secret/api/token":        ptr,
	}, true)

	ix := NewIndexer(store, blobs, cache, scm, nil)
	if err := ix.IndexAll(ctx); err != nil {
		t.Fatalf("bootstrap IndexAll: %v", err)
	}

	// Query from a second cold-cache replica to verify S3 shard download and mmap.
	coldCache, err := NewShardCache(t.TempDir(), blobs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = coldCache.Close() })
	eng := NewEngine(store, coldCache, scm)

	status, err := eng.GetIndexStatus(ctx, 3)
	if err != nil || !status.Indexed || status.GenerationId != 1 {
		t.Fatalf("GetIndexStatus = %+v, %v", status, err)
	}

	// SearchCandidates prunes bootstrap/upstream/a.go and excludes secret/api/token.
	cands, err := eng.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 3,
		TreeId:       t1[:],
		Query:        &searchpb.Query{Pattern: `ProvisionHost|firewall\.host\.acme\.net`},
	})
	if err != nil {
		t.Fatalf("SearchCandidates: %v", err)
	}
	if cands.Fallback {
		t.Fatalf("unexpected fallback: %s", cands.FallbackReason)
	}
	wantCands := []string{"docs/firewall.md", "tools/acme/main.go"}
	if !reflect.DeepEqual(cands.Paths, wantCands) {
		t.Fatalf("SearchCandidates paths = %v, want %v", cands.Paths, wantCands)
	}

	// Unindexable query fails open to Fallback=true.
	shortCands, err := eng.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 3,
		TreeId:       t1[:],
		Query:        &searchpb.Query{Pattern: `a`},
	})
	if err != nil || !shortCands.Fallback {
		t.Fatalf("expected fallback for 1-char query, got %+v err=%v", shortCands, err)
	}

	// Land 4 incremental commits to trigger L0 -> L1 compaction and tombstones.
	scm.commit("c2", map[string][]byte{
		"tools/acme/main.go":      []byte("package main\nfunc ProvisionHostV2() {}\n"),
		"docs/firewall.md":        []byte("host: firewall.host.acme.net\n"),
		"bootstrap/upstream/a.go": []byte("unrelated bootstrap source\n"),
		"apps/new2.go":            []byte("const ProvisionHostMarker = 2\n"),
		"secret/api/token":        ptr,
	}, true)
	if err := ix.IndexAll(ctx); err != nil {
		t.Fatalf("incremental c2: %v", err)
	}
	scm.commit("c3", map[string][]byte{
		"tools/acme/main.go":      []byte("package main\nfunc ProvisionHostV2() {}\n"),
		"bootstrap/upstream/a.go": []byte("unrelated bootstrap source\n"),
		"apps/new2.go":            []byte("const ProvisionHostMarker = 2\n"),
		"apps/new3.go":            []byte("const ProvisionHostMarker = 3\n"),
		"secret/api/token":        ptr,
	}, true)
	if err := ix.IndexAll(ctx); err != nil {
		t.Fatalf("incremental c3: %v", err)
	}
	scm.commit("c4", map[string][]byte{
		"tools/acme/main.go":      []byte("package main\nfunc ProvisionHostV2() {}\n"),
		"bootstrap/upstream/a.go": []byte("unrelated bootstrap source\n"),
		"apps/new2.go":            []byte("const ProvisionHostMarker = 2\n"),
		"apps/new3.go":            []byte("const ProvisionHostMarker = 3\n"),
		"apps/new4.go":            []byte("const ProvisionHostMarker = 4\n"),
		"secret/api/token":        ptr,
	}, true)
	if err := ix.IndexAll(ctx); err != nil {
		t.Fatalf("incremental c4: %v", err)
	}
	_, t5 := scm.commit("c5", map[string][]byte{
		"tools/acme/main.go":      []byte("package main\nfunc ProvisionHostV2() {}\n"),
		"bootstrap/upstream/a.go": []byte("unrelated bootstrap source\n"),
		"apps/new2.go":            []byte("const ProvisionHostMarker = 2\n"),
		"apps/new3.go":            []byte("const ProvisionHostMarker = 3\n"),
		"apps/new4.go":            []byte("const ProvisionHostMarker = 4\n"),
		"apps/new5.go":            []byte("const ProvisionHostMarker = 5\n"),
		"secret/api/token":        ptr,
	}, true)
	if err := ix.IndexAll(ctx); err != nil {
		t.Fatalf("incremental c5: %v", err)
	}

	// Deleted docs/firewall.md must no longer match on t5.
	cands5, err := eng.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 3,
		TreeId:       t5[:],
		Query:        &searchpb.Query{Pattern: `firewall\.host\.acme\.net`},
	})
	if err != nil || len(cands5.Paths) != 0 {
		t.Fatalf("expected 0 candidates for deleted firewall.md, got %v err=%v", cands5.Paths, err)
	}

	// Workspace on an unlanded CL tree (adds unlanded.go, deletes apps/new2.go, edits tools/acme/main.go).
	_, tUnlanded := scm.commit("unlanded", map[string][]byte{
		"tools/acme/main.go":      []byte("package main\nfunc NoMatchHere() {}\n"),
		"bootstrap/upstream/a.go": []byte("unrelated bootstrap source\n"),
		"apps/new3.go":            []byte("const ProvisionHostMarker = 3\n"),
		"apps/new4.go":            []byte("const ProvisionHostMarker = 4\n"),
		"apps/new5.go":            []byte("const ProvisionHostMarker = 5\n"),
		"apps/unlanded.go":        []byte("func ProvisionHostUnlanded() {}\n"),
		"secret/api/token":        ptr,
	}, false)

	var matchedFiles []string
	var summary *searchpb.SearchSummary
	err = eng.SearchMatches(ctx, &searchpb.SearchMatchesRequest{
		RepositoryId: 3,
		TreeId:       tUnlanded[:],
		Query:        &searchpb.Query{Pattern: "ProvisionHost"},
		ExcludePaths: []string{"apps/new5.go"}, // locally overlaid in okfs
	}, func(resp *searchpb.SearchMatchesResponse) error {
		if f := resp.GetFile(); f != nil {
			matchedFiles = append(matchedFiles, f.Path)
		}
		if s := resp.GetSummary(); s != nil {
			summary = s
		}
		return nil
	})
	if err != nil {
		t.Fatalf("SearchMatches on unlanded tree: %v", err)
	}
	wantMatched := []string{"apps/new3.go", "apps/new4.go", "apps/unlanded.go"}
	if !reflect.DeepEqual(matchedFiles, wantMatched) {
		t.Fatalf("SearchMatches files = %v, want %v", matchedFiles, wantMatched)
	}
	if summary == nil || summary.DeltaFilesScanned == 0 {
		t.Fatalf("expected non-zero DeltaFilesScanned in summary, got %+v", summary)
	}

	// Historical generation lookup for c1/t1 still serves exact original commit c1.
	candsOld, err := eng.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 3,
		TreeId:       t1[:],
		CommitId:     c1[:],
		Query:        &searchpb.Query{Pattern: `firewall\.host\.acme\.net`},
	})
	if err != nil || !reflect.DeepEqual(candsOld.Paths, []string{"docs/firewall.md"}) {
		t.Fatalf("historical t1 candidates = %v err=%v", candsOld, err)
	}
}

type orderedRetrySCM struct {
	*fakeSCM
	diffFinished atomic.Bool
	failFirst    atomic.Bool
	overlapSeen  atomic.Bool
	readCalls    atomic.Int32
}

func (s *orderedRetrySCM) StreamDiffTrees(ctx context.Context, req *scmpb.DiffTreesRequest, fn func(*scmpb.PathChange) error) error {
	err := s.fakeSCM.StreamDiffTrees(ctx, req, fn)
	s.diffFinished.Store(true)
	return err
}

func (s *orderedRetrySCM) ReadFiles(ctx context.Context, repoID int64, fileIDs []encoding.ID) (map[encoding.ID][]byte, error) {
	if !s.diffFinished.Load() {
		s.overlapSeen.Store(true)
	}
	s.readCalls.Add(1)
	if s.failFirst.Swap(false) {
		return nil, status.Error(codes.Unavailable, "transient scm blip")
	}
	return s.fakeSCM.ReadFiles(ctx, repoID, fileIDs)
}

func TestStreamAndBuildSpoolsBeforeReadFilesAndRetries(t *testing.T) {
	ctx := context.Background()
	base := newFakeSCM(7, "spool-test")
	files := make(map[string][]byte, 600)
	for i := range 600 {
		files[fmt.Sprintf("dir/%04d.txt", i)] = []byte(fmt.Sprintf("line %d payload\n", i))
	}
	_, tid := base.commit("c1", files, true)

	scm := &orderedRetrySCM{fakeSCM: base}
	scm.failFirst.Store(true)

	cache, err := NewShardCache(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewShardCache: %v", err)
	}
	defer func() { _ = cache.Close() }()

	ix := &Indexer{cache: cache, scm: scm}
	var got int
	if err := ix.streamAndBuild(ctx, 7, nil, tid[:], nil, func(doc shard.InputDoc) error {
		if len(doc.Content) == 0 {
			return fmt.Errorf("empty content for %s", doc.Path)
		}
		got++
		return nil
	}); err != nil {
		t.Fatalf("streamAndBuild: %v", err)
	}
	if scm.overlapSeen.Load() {
		t.Fatal("ReadFiles was called while StreamDiffTrees was still active")
	}
	if got != 600 {
		t.Fatalf("indexed %d docs, want 600", got)
	}
	if scm.readCalls.Load() < 3 {
		t.Fatalf("expected retry + multi-batch ReadFiles calls, got %d", scm.readCalls.Load())
	}
}

func TestV2OversizedBinaryAndV1Upgrade(t *testing.T) {
	ctx := context.Background()
	store, blobs, cache := setupTestEnv(t)

	scm1 := newFakeSCM(11, "v2-repo")
	binHead := []byte{'g', 'l', 'T', 'F', 0x02, 0x00, 0x00, 0x00, 0x10}
	textHead := []byte("plain ascii oversized log line\n")
	latin1 := []byte("Caf\xe9 author: M\xfcller\n")
	_, t1 := scm1.commit("c1", map[string][]byte{
		"tools/main.go":   []byte("package main\nfunc ProvisionHost() {}\n"),
		"legacy/acks.txt": latin1,
		"models/tree.glb": binHead,
		"logs/huge.txt":   textHead,
	}, true)
	scm1.sizes[scm1.trees[t1]["models/tree.glb"]] = shard.MaxIndexedFileBytes + 8192
	scm1.sizes[scm1.trees[t1]["logs/huge.txt"]] = shard.MaxIndexedFileBytes + 8192

	ix1 := NewIndexer(store, blobs, cache, scm1, nil)
	if err := ix1.IndexAll(ctx); err != nil {
		t.Fatalf("IndexAll(v2-repo): %v", err)
	}
	eng1 := NewEngine(store, cache, scm1)

	cands, err := eng1.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 11,
		TreeId:       t1[:],
		Query:        &searchpb.Query{Pattern: "ProvisionHost"},
	})
	if err != nil {
		t.Fatalf("SearchCandidates(ProvisionHost): %v", err)
	}
	want := []string{"logs/huge.txt", "tools/main.go"}
	if !reflect.DeepEqual(cands.GetPaths(), want) {
		t.Fatalf("SearchCandidates(ProvisionHost, text) = %v, want %v", cands.GetPaths(), want)
	}
	candsBin, err := eng1.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId:  11,
		TreeId:        t1[:],
		Query:         &searchpb.Query{Pattern: "ProvisionHost"},
		IncludeBinary: true,
	})
	if err != nil {
		t.Fatalf("SearchCandidates(IncludeBinary): %v", err)
	}
	wantBin := []string{"logs/huge.txt", "models/tree.glb", "tools/main.go"}
	if !reflect.DeepEqual(candsBin.GetPaths(), wantBin) {
		t.Fatalf("SearchCandidates(IncludeBinary) = %v, want %v", candsBin.GetPaths(), wantBin)
	}
	latinCands, err := eng1.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 11,
		TreeId:       t1[:],
		Query:        &searchpb.Query{Pattern: "author"},
	})
	if err != nil {
		t.Fatalf("SearchCandidates(author): %v", err)
	}
	wantLatin := []string{"legacy/acks.txt", "logs/huge.txt"}
	if !reflect.DeepEqual(latinCands.GetPaths(), wantLatin) {
		t.Fatalf("SearchCandidates(author) = %v, want %v", latinCands.GetPaths(), wantLatin)
	}

	scm2 := newFakeSCM(12, "v1-upgrade")
	c2, t2 := scm2.commit("c1", map[string][]byte{
		"tools/main.go":   []byte("package main\nfunc ProvisionHost() {}\n"),
		"models/tree.glb": binHead,
	}, true)
	glbID := scm2.trees[t2]["models/tree.glb"]
	scm2.sizes[glbID] = shard.MaxIndexedFileBytes + 8192

	b := shard.NewBuilder()
	b.Add(shard.InputDoc{
		Path:     "tools/main.go",
		FileID:   scm2.trees[t2]["tools/main.go"],
		ByteSize: uint64(len(scm2.files[scm2.trees[t2]["tools/main.go"]])),
		Content:  scm2.files[scm2.trees[t2]["tools/main.go"]],
	})
	b.Add(shard.InputDoc{
		Path:     "models/tree.glb",
		FileID:   glbID,
		ByteSize: shard.MaxIndexedFileBytes + 8192,
		Flags:    shard.FlagOversized,
	})
	var v1Buf bytes.Buffer
	_, _, rawBytes, err := b.Build(&v1Buf)
	if err != nil {
		t.Fatalf("Build v1 fixture: %v", err)
	}
	v1Bytes := v1Buf.Bytes()
	v1Bytes[8] = shard.MinSupportedVersion
	bodyDigest := encoding.Hash(v1Bytes[:len(v1Bytes)-32])
	copy(v1Bytes[len(v1Bytes)-32:], bodyDigest[:])
	v1ID := encoding.Hash(v1Bytes)

	if err := blobs.Put(ctx, ShardBlobKey(12, v1ID), bytes.NewReader(v1Bytes), int64(len(v1Bytes))); err != nil {
		t.Fatalf("upload v1 shard: %v", err)
	}
	if err := store.CommitGeneration(ctx, Generation{
		RepositoryID: 12,
		GenerationID: 1,
		CommitID:     c2,
		RootTreeID:   t2,
		ShardIDs:     []encoding.ID{v1ID},
		DocCount:     2,
		ShardBytes:   int64(len(v1Bytes)),
		Checkpoint:   true,
	}, []ShardMeta{{
		RepositoryID: 12,
		ShardID:      v1ID,
		Level:        0,
		DocCount:     2,
		ByteSize:     int64(len(v1Bytes)),
		RawBytes:     rawBytes,
	}}, nil); err != nil {
		t.Fatalf("CommitGeneration(v1): %v", err)
	}

	eng2 := NewEngine(store, cache, scm2)
	before, err := eng2.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 12,
		TreeId:       t2[:],
		Query:        &searchpb.Query{Pattern: "ProvisionHost"},
	})
	if err != nil {
		t.Fatalf("SearchCandidates(before upgrade): %v", err)
	}
	if !reflect.DeepEqual(before.GetPaths(), []string{"models/tree.glb", "tools/main.go"}) {
		t.Fatalf("before upgrade = %v, want oversized binary false positive", before.GetPaths())
	}

	ix2 := NewIndexer(store, blobs, cache, scm2, nil)
	if err := ix2.IndexAll(ctx); err != nil {
		t.Fatalf("IndexAll(upgrade): %v", err)
	}
	gen2, err := store.LatestGeneration(ctx, 12)
	if err != nil || gen2 == nil {
		t.Fatalf("LatestGeneration(12): %v %v", gen2, err)
	}
	if gen2.GenerationID != 2 || len(gen2.ShardIDs) != 1 {
		t.Fatalf("upgraded generation = %+v", gen2)
	}
	upgradedReader, err := cache.GetShard(ctx, 12, gen2.ShardIDs[0])
	if err != nil {
		t.Fatalf("GetShard(upgraded): %v", err)
	}
	if upgradedReader.Version() != shard.Version {
		t.Fatalf("upgraded shard version = %d, want %d", upgradedReader.Version(), shard.Version)
	}

	after, err := eng2.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 12,
		TreeId:       t2[:],
		Query:        &searchpb.Query{Pattern: "ProvisionHost"},
	})
	if err != nil {
		t.Fatalf("SearchCandidates(after upgrade): %v", err)
	}
	if !reflect.DeepEqual(after.GetPaths(), []string{"tools/main.go"}) {
		t.Fatalf("after upgrade = %v, want [tools/main.go]", after.GetPaths())
	}

	repos, err := store.ListIndexedRepositories(ctx)
	if err != nil {
		t.Fatalf("ListIndexedRepositories: %v", err)
	}
	if !reflect.DeepEqual(repos, []int64{11, 12}) {
		t.Fatalf("ListIndexedRepositories = %v, want [11 12]", repos)
	}
}

func TestCandidateFrameVerificationAndOversizedLimitUpgrade(t *testing.T) {
	ctx := context.Background()
	store, blobs, cache := setupTestEnv(t)

	scm1 := newFakeSCM(13, "verify-repo")
	_, t1 := scm1.commit("c1", map[string][]byte{
		"real/match.go":      []byte("func ProvisionHost() {}\n"),
		"noise/scattered.md": []byte("provision onhold inhost host\n"),
		"huge/beyond64m.txt": []byte("ascii header\n"),
	}, true)
	scm1.sizes[scm1.trees[t1]["huge/beyond64m.txt"]] = shard.MaxIndexedFileBytes + 4096

	ix1 := NewIndexer(store, blobs, cache, scm1, nil)
	if err := ix1.IndexAll(ctx); err != nil {
		t.Fatalf("IndexAll(verify-repo): %v", err)
	}
	eng1 := NewEngine(store, cache, scm1)
	cands, err := eng1.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 13,
		TreeId:       t1[:],
		Query:        &searchpb.Query{Pattern: "ProvisionHost"},
	})
	if err != nil {
		t.Fatalf("SearchCandidates: %v", err)
	}
	want := []string{"huge/beyond64m.txt", "real/match.go"}
	if !reflect.DeepEqual(cands.GetPaths(), want) {
		t.Fatalf("SearchCandidates = %v, want %v (scattered false positive dropped)", cands.GetPaths(), want)
	}

	scm2 := newFakeSCM(14, "limit-upgrade")
	largeText := []byte("plain ascii content without the search token\n")
	c2, t2 := scm2.commit("c1", map[string][]byte{
		"real/match.go":      []byte("func ProvisionHost() {}\n"),
		"big/twenty_meg.txt": largeText,
	}, true)
	bigID := scm2.trees[t2]["big/twenty_meg.txt"]

	b := shard.NewBuilder()
	b.Add(shard.InputDoc{
		Path:     "real/match.go",
		FileID:   scm2.trees[t2]["real/match.go"],
		ByteSize: uint64(len(scm2.files[scm2.trees[t2]["real/match.go"]])),
		Content:  scm2.files[scm2.trees[t2]["real/match.go"]],
	})
	b.Add(shard.InputDoc{
		Path:     "big/twenty_meg.txt",
		FileID:   bigID,
		ByteSize: 20 << 20,
		Flags:    shard.FlagOversized,
	})
	var v2Buf bytes.Buffer
	oldID, oldSize, oldRaw, err := b.Build(&v2Buf)
	if err != nil {
		t.Fatalf("Build v2 fixture: %v", err)
	}
	if err := blobs.Put(ctx, ShardBlobKey(14, oldID), bytes.NewReader(v2Buf.Bytes()), oldSize); err != nil {
		t.Fatalf("upload v2 fixture: %v", err)
	}
	if err := store.CommitGeneration(ctx, Generation{
		RepositoryID: 14,
		GenerationID: 1,
		CommitID:     c2,
		RootTreeID:   t2,
		ShardIDs:     []encoding.ID{oldID},
		DocCount:     2,
		ShardBytes:   oldSize,
		Checkpoint:   true,
	}, []ShardMeta{{
		RepositoryID: 14,
		ShardID:      oldID,
		Level:        0,
		DocCount:     2,
		ByteSize:     oldSize,
		RawBytes:     oldRaw,
	}}, nil); err != nil {
		t.Fatalf("CommitGeneration: %v", err)
	}

	ix2 := NewIndexer(store, blobs, cache, scm2, nil)
	if err := ix2.IndexAll(ctx); err != nil {
		t.Fatalf("IndexAll(limit-upgrade): %v", err)
	}
	gen2, err := store.LatestGeneration(ctx, 14)
	if err != nil || gen2 == nil || gen2.GenerationID != 2 {
		t.Fatalf("expected selective upgrade to gen 2, got %+v err=%v", gen2, err)
	}
	eng2 := NewEngine(store, cache, scm2)
	after, err := eng2.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 14,
		TreeId:       t2[:],
		Query:        &searchpb.Query{Pattern: "ProvisionHost"},
	})
	if err != nil {
		t.Fatalf("SearchCandidates(after): %v", err)
	}
	if !reflect.DeepEqual(after.GetPaths(), []string{"real/match.go"}) {
		t.Fatalf("after selective upgrade = %v, want [real/match.go]", after.GetPaths())
	}
}

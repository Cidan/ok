package checkout

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/scm/layer"
	scmpb "github.com/Cidan/ok/proto/ok/scm/v1"
)

// held is a source holding one layer of objects for repository 1.
func held(t *testing.T, objs ...encoding.Object) *scm {
	t.Helper()
	l := &decodedLayer{id: ID{9}, objs: map[layerKey][]byte{}}
	for _, o := range objs {
		c, err := encoding.Encode(o)
		if err != nil {
			t.Fatal(err)
		}
		l.objs[layerKey{o.Kind(), ID(encoding.Hash(c))}] = c[1:]
	}
	s := &scm{}
	s.layers.put(1, l)
	return s
}

func objID(t *testing.T, o encoding.Object) ID {
	t.Helper()
	id, err := encoding.IDOf(o)
	if err != nil {
		t.Fatal(err)
	}
	return ID(id)
}

// Two trees the held layers hold compare leaf by leaf, walking only subtrees whose IDs differ: a
// file edited, added, and gone; a file made executable; a symlink retargeted; a file becoming a
// directory and a directory a file. A tree no held layer holds cannot be compared from.
func TestDiffFromHeldLayers(t *testing.T) {
	ctx := context.Background()
	f := func(name string, id ID, exec bool) encoding.TreeEntry {
		return encoding.TreeEntry{Name: name, Value: encoding.TreeValue{Kind: encoding.TreeValueFile, ID: encoding.ID(id), Executable: exec}}
	}
	d := func(name string, id ID) encoding.TreeEntry {
		return encoding.TreeEntry{Name: name, Value: encoding.TreeValue{Kind: encoding.TreeValueTree, ID: encoding.ID(id)}}
	}
	l := func(name string, id ID) encoding.TreeEntry {
		return encoding.TreeEntry{Name: name, Value: encoding.TreeValue{Kind: encoding.TreeValueSymlink, ID: encoding.ID(id)}}
	}
	tree := func(entries ...encoding.TreeEntry) *encoding.Tree {
		slices.SortFunc(entries, func(a, b encoding.TreeEntry) int { return strings.Compare(a.Name, b.Name) })
		return &encoding.Tree{Entries: entries}
	}
	one, two, three := id("one"), id("two"), id("three")
	toA, toB := &encoding.Symlink{Target: "a"}, &encoding.Symlink{Target: "b"}
	same := tree(f("kept", one, false))
	becomes := tree(f("inner", two, false))
	oldT := tree(f("edited", one, false), f("exec", one, false), f("gone", one, false), d("dir", objID(t, becomes)),
		f("file", one, false), l("link", objID(t, toA)), d("same", objID(t, same)))
	newDir := tree(f("x", three, false))
	newT := tree(f("added", three, false), f("dir", two, false), f("edited", two, false), f("exec", one, true),
		d("file", objID(t, newDir)), l("link", objID(t, toB)), d("same", objID(t, same)))
	s := held(t, same, becomes, oldT, newDir, newT, toA, toB)
	co := &checkoutOf{tree: objID(t, newT)}
	var got []string
	if err := s.diff(ctx, 1, co, objID(t, oldT), objID(t, newT), "", func(c Change) {
		what := c.Path + " gone"
		if c.New != nil {
			what = c.Path + " " + c.New.Target
			if c.New.Kind == File {
				what = c.Path + " file"
			}
		}
		got = append(got, what)
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	want := []string{"added file", "dir file", "dir/inner gone", "edited file", "exec file", "file gone", "file/x file", "gone gone", "link b"}
	if !slices.Equal(got, want) {
		t.Errorf("changes %q\nwant    %q", got, want)
	}
	if err := s.diff(ctx, 1, co, ID{1}, objID(t, newT), "", func(Change) {}); err != errNoTree {
		t.Errorf("from a tree no layer holds: %v", err)
	}
}

type sliceStream[T any] struct {
	grpc.ClientStream
	out []*T
}

func (s *sliceStream[T]) Recv() (*T, error) {
	if len(s.out) == 0 {
		return nil, io.EOF
	}
	r := s.out[0]
	s.out = s.out[1:]
	return r, nil
}

type fakeChunkedTree struct {
	body   []byte
	chunks [][]byte // nil means serve whole body (rollback compatibility)
}

type fakeLargeStore struct {
	scmpb.StoreClient
	checkouts map[string]struct {
		tree   encoding.ID
		layers [][]byte
	}
	layerBytes map[encoding.ID][]byte
	trees      map[encoding.ID]fakeChunkedTree

	readObjectsCalls int
	readFilesCalls   int
	requestedRanges  []*scmpb.FileRange
}

func (f *fakeLargeStore) ReadCheckout(_ context.Context, req *scmpb.ReadCheckoutRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[scmpb.CheckoutFrame], error) {
	co, ok := f.checkouts[string(req.GetCommitId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown commit")
	}
	held := map[string]bool{}
	for _, h := range req.GetHeldLayers() {
		held[string(h)] = true
	}
	out := []*scmpb.CheckoutFrame{{
		Frame: &scmpb.CheckoutFrame_Header{Header: &scmpb.CheckoutHeader{
			TreeId: co.tree[:],
			Layers: co.layers,
		}},
	}}
	for _, lid := range co.layers {
		if held[string(lid)] {
			continue
		}
		var id encoding.ID
		copy(id[:], lid)
		out = append(out, &scmpb.CheckoutFrame{
			Frame: &scmpb.CheckoutFrame_Layer{Layer: &scmpb.LayerData{
				LayerId: lid,
				Data:    f.layerBytes[id],
				Last:    true,
			}},
		})
	}
	return &sliceStream[scmpb.CheckoutFrame]{out: out}, nil
}

func (f *fakeLargeStore) ReadObjects(_ context.Context, req *scmpb.ReadObjectsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[scmpb.ObjectResult], error) {
	f.readObjectsCalls++
	var out []*scmpb.ObjectResult
	for _, ref := range req.GetRefs() {
		var id encoding.ID
		copy(id[:], ref.GetId())
		tr, ok := f.trees[id]
		if !ok || ref.GetKind() != scmpb.ObjectKind_OBJECT_KIND_TREE {
			out = append(out, &scmpb.ObjectResult{Result: &scmpb.ObjectResult_NotFound{NotFound: ref}})
			continue
		}
		if req.GetLargeTreesAsChunks() && len(tr.chunks) > 0 {
			obj := &scmpb.EncodedObject{
				Kind: scmpb.ObjectKind_OBJECT_KIND_TREE,
				Id:   id[:],
				Size: uint64(len(tr.body)),
			}
			for _, ch := range tr.chunks {
				h := encoding.NewHasher(encoding.KindChunk)
				h.Write(ch)
				cid := h.Sum()
				obj.Chunks = append(obj.Chunks, &scmpb.ChunkRef{Id: cid[:], Length: uint32(len(ch))})
			}
			out = append(out, &scmpb.ObjectResult{Result: &scmpb.ObjectResult_Object{Object: obj}})
		} else {
			out = append(out, &scmpb.ObjectResult{Result: &scmpb.ObjectResult_Object{Object: &scmpb.EncodedObject{
				Kind: scmpb.ObjectKind_OBJECT_KIND_TREE,
				Id:   id[:],
				Body: tr.body,
			}}})
		}
	}
	return &sliceStream[scmpb.ObjectResult]{out: out}, nil
}

func (f *fakeLargeStore) ReadFiles(_ context.Context, req *scmpb.ReadFilesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[scmpb.FileData], error) {
	f.readFilesCalls++
	f.requestedRanges = append(f.requestedRanges, req.GetFiles()...)
	var out []*scmpb.FileData
	for _, fr := range req.GetFiles() {
		var id encoding.ID
		copy(id[:], fr.GetFileId())
		tr, ok := f.trees[id]
		if !ok {
			out = append(out, &scmpb.FileData{FileId: fr.GetFileId(), NotFound: true, Last: true})
			continue
		}
		end := uint64(len(tr.body))
		if fr.GetLength() != 0 {
			end = fr.GetOffset() + fr.GetLength()
		}
		var off uint64
		type piece struct {
			off uint64
			raw []byte
		}
		var want []piece
		for _, ch := range tr.chunks {
			l := uint64(len(ch))
			if off < end && off+l > fr.GetOffset() {
				want = append(want, piece{off: off, raw: ch})
			}
			off += l
		}
		for i, p := range want {
			h := encoding.NewHasher(encoding.KindChunk)
			h.Write(p.raw)
			cid := h.Sum()
			out = append(out, &scmpb.FileData{
				FileId:    id[:],
				Size:      uint64(len(tr.body)),
				ChunkId:   cid[:],
				Offset:    p.off,
				Data:      p.raw,
				Codec:     scmpb.ChunkCodec_CHUNK_CODEC_RAW,
				RawLength: uint32(len(p.raw)),
				Last:      i == len(want)-1,
			})
		}
	}
	return &sliceStream[scmpb.FileData]{out: out}, nil
}

func encodeBody(t *testing.T, o encoding.Object) (encoding.ID, []byte) {
	t.Helper()
	raw, err := encoding.Encode(o)
	if err != nil {
		t.Fatal(err)
	}
	return encoding.Hash(raw), raw[1:]
}

func newLargeTreeFixture(t *testing.T) (store *fakeLargeStore, c1, c2, c3, cMissing []byte, root1ID, root2ID, big1ID, big2ID, missingSubID, f1, f2 encoding.ID, split int) {
	t.Helper()
	f1 = encoding.Hash([]byte{byte(encoding.KindFile), 1})
	f2 = encoding.Hash([]byte{byte(encoding.KindFile), 2})
	linkID, linkBody := encodeBody(t, &encoding.Symlink{Target: "f000"})

	makeEntries := func(lastFile encoding.ID) ([]encoding.TreeEntry, []uint64) {
		entries := []encoding.TreeEntry{
			{Name: "f000", Value: encoding.TreeValue{Kind: encoding.TreeValueFile, ID: f1}},
			{Name: "f001", Value: encoding.TreeValue{Kind: encoding.TreeValueFile, ID: f1, Executable: true}},
			{Name: "f002", Value: encoding.TreeValue{Kind: encoding.TreeValueFile, ID: lastFile}},
			{Name: "link", Value: encoding.TreeValue{Kind: encoding.TreeValueSymlink, ID: linkID}},
		}
		return entries, []uint64{10, 20, 30, 0}
	}

	e1, sz1 := makeEntries(f1)
	var big1Body, big2Body []byte
	big1ID, big1Body = encodeBody(t, &encoding.Tree{Entries: e1})
	e2, sz2 := makeEntries(f2)
	big2ID, big2Body = encodeBody(t, &encoding.Tree{Entries: e2})
	diffAt := 0
	for diffAt < len(big1Body) && diffAt < len(big2Body) && big1Body[diffAt] == big2Body[diffAt] {
		diffAt++
	}
	if diffAt <= 16 {
		t.Fatalf("unexpected short shared prefix %d", diffAt)
	}
	split = diffAt - 4
	big1Chunks := [][]byte{big1Body[:8], big1Body[8:split], big1Body[split:]}
	big2Chunks := [][]byte{big2Body[:8], big2Body[8:split], big2Body[split:]}
	if !bytes.Equal(big1Chunks[0], big2Chunks[0]) || !bytes.Equal(big1Chunks[1], big2Chunks[1]) {
		t.Fatal("expected shared prefix chunks")
	}

	var root1Body, root2Body, wholeSubBody, root3Body, rootMissingBody []byte
	root1ID, root1Body = encodeBody(t, &encoding.Tree{Entries: []encoding.TreeEntry{
		{Name: "big", Value: encoding.TreeValue{Kind: encoding.TreeValueTree, ID: big1ID}},
	}})
	root2ID, root2Body = encodeBody(t, &encoding.Tree{Entries: []encoding.TreeEntry{
		{Name: "big", Value: encoding.TreeValue{Kind: encoding.TreeValueTree, ID: big2ID}},
	}})
	wholeSubID, wholeSubBody := encodeBody(t, &encoding.Tree{Entries: []encoding.TreeEntry{
		{Name: "x", Value: encoding.TreeValue{Kind: encoding.TreeValueFile, ID: f1}},
	}})
	root3ID, root3Body := encodeBody(t, &encoding.Tree{Entries: []encoding.TreeEntry{
		{Name: "whole", Value: encoding.TreeValue{Kind: encoding.TreeValueTree, ID: wholeSubID}},
	}})
	missingSubID = encoding.Hash([]byte{byte(encoding.KindTree), 99})
	rootMissingID, rootMissingBody := encodeBody(t, &encoding.Tree{Entries: []encoding.TreeEntry{
		{Name: "gone", Value: encoding.TreeValue{Kind: encoding.TreeValueTree, ID: missingSubID}},
	}})

	layer1Bytes, layer1ID := layer.Encode([]encoding.LayerRecord{
		{Kind: encoding.KindTree, ID: root1ID, Body: root1Body},
		{Kind: encoding.KindTreeSizes, ID: root1ID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: []uint64{0}})},
		// big1 intentionally omitted as KindTree, only KindTreeSizes present.
		{Kind: encoding.KindTreeSizes, ID: big1ID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: sz1})},
		{Kind: encoding.KindSymlink, ID: linkID, Body: linkBody},
	})
	layer2Bytes, layer2ID := layer.Encode([]encoding.LayerRecord{
		{Kind: encoding.KindTree, ID: root2ID, Body: root2Body},
		{Kind: encoding.KindTreeSizes, ID: root2ID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: []uint64{0}})},
		{Kind: encoding.KindTreeSizes, ID: big2ID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: sz2})},
	})
	layer3Bytes, layer3ID := layer.Encode([]encoding.LayerRecord{
		{Kind: encoding.KindTree, ID: root3ID, Body: root3Body},
		{Kind: encoding.KindTreeSizes, ID: root3ID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: []uint64{0}})},
		{Kind: encoding.KindTreeSizes, ID: wholeSubID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: []uint64{42}})},
	})
	layerMissingBytes, layerMissingID := layer.Encode([]encoding.LayerRecord{
		{Kind: encoding.KindTree, ID: rootMissingID, Body: rootMissingBody},
		{Kind: encoding.KindTreeSizes, ID: rootMissingID, Body: encoding.EncodeTreeSizes(&encoding.TreeSizes{Sizes: []uint64{0}})},
	})

	c1, c2, c3, cMissing = bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 32), bytes.Repeat([]byte{4}, 32)
	store = &fakeLargeStore{
		checkouts: map[string]struct {
			tree   encoding.ID
			layers [][]byte
		}{
			string(c1):       {tree: root1ID, layers: [][]byte{layer1ID[:]}},
			string(c2):       {tree: root2ID, layers: [][]byte{layer1ID[:], layer2ID[:]}},
			string(c3):       {tree: root3ID, layers: [][]byte{layer3ID[:]}},
			string(cMissing): {tree: rootMissingID, layers: [][]byte{layerMissingID[:]}},
		},
		layerBytes: map[encoding.ID][]byte{
			layer1ID:       layer1Bytes,
			layer2ID:       layer2Bytes,
			layer3ID:       layer3Bytes,
			layerMissingID: layerMissingBytes,
		},
		trees: map[encoding.ID]fakeChunkedTree{
			big1ID:     {body: big1Body, chunks: big1Chunks},
			big2ID:     {body: big2Body, chunks: big2Chunks},
			wholeSubID: {body: wholeSubBody},
		},
	}
	return store, c1, c2, c3, cMissing, root1ID, root2ID, big1ID, big2ID, missingSubID, f1, f2, split
}

// Checkout layers omit large tree bodies while retaining their KindTreeSizes records
// (docs/scm.md, "Large trees"). Entries reads each omitted large tree through ReadObjects
// (large_trees_as_chunks) and ReadFiles, coalescing contiguous missing chunks, reusing cached
// chunks across versions, handling whole-body fallback, and still rejecting trees whose layer
// contains neither KindTree nor KindTreeSizes.
func TestEntriesLargeTree(t *testing.T) {
	ctx := context.Background()
	store, c1, c2, c3, cMissing, _, _, _, _, missingSubID, f1, f2, split := newLargeTreeFixture(t)
	src := SCM(store)

	// Cold read of c1: 1 ReadObjects + 1 ReadFiles with 1 coalesced range covering all 3 chunks.
	es1, err := src.Entries(ctx, 1, c1)
	if err != nil {
		t.Fatalf("Entries(c1): %v", err)
	}
	if len(es1) != 4 || es1[0].Path != "big/f000" || es1[0].Size != 10 ||
		es1[1].Path != "big/f001" || !es1[1].Executable || es1[1].Size != 20 ||
		es1[2].Path != "big/f002" || es1[2].ID != ID(f1) || es1[2].Size != 30 ||
		es1[3].Path != "big/link" || es1[3].Kind != Symlink || es1[3].Target != "f000" {
		t.Fatalf("c1 entries = %+v", es1)
	}
	if store.readObjectsCalls != 1 || store.readFilesCalls != 1 || len(store.requestedRanges) != 1 {
		t.Fatalf("c1 RPC counts: ReadObjects=%d ReadFiles=%d ranges=%d, want 1, 1, 1",
			store.readObjectsCalls, store.readFilesCalls, len(store.requestedRanges))
	}

	// Re-listing c1 hits the assembled large-tree cache: 0 additional ReadObjects or ReadFiles calls.
	if _, err := src.Entries(ctx, 1, c1); err != nil {
		t.Fatalf("Entries(c1) cached: %v", err)
	}
	if store.readObjectsCalls != 1 || store.readFilesCalls != 1 {
		t.Fatalf("cached c1 made extra RPCs: ReadObjects=%d ReadFiles=%d", store.readObjectsCalls, store.readFilesCalls)
	}

	// Listing c2 fetches big2's chunk list (ReadObjects) and ONLY the 1 changed tail chunk (ReadFiles),
	// reusing the 2 cached prefix chunks from big1.
	es2, err := src.Entries(ctx, 1, c2)
	if err != nil {
		t.Fatalf("Entries(c2): %v", err)
	}
	if len(es2) != 4 || es2[2].ID != ID(f2) || es2[2].Size != 30 {
		t.Fatalf("c2 entries = %+v", es2)
	}
	if store.readObjectsCalls != 2 || store.readFilesCalls != 2 || len(store.requestedRanges) != 2 {
		t.Fatalf("c2 RPC counts: ReadObjects=%d ReadFiles=%d ranges=%d, want 2, 2, 2",
			store.readObjectsCalls, store.readFilesCalls, len(store.requestedRanges))
	}
	if got := store.requestedRanges[1]; got.GetOffset() != uint64(split) {
		t.Errorf("c2 requested range offset = %d, want %d (only changed tail chunk)", got.GetOffset(), split)
	}

	// Whole-body fallback (older server returning Body instead of Chunks).
	es3, err := src.Entries(ctx, 1, c3)
	if err != nil {
		t.Fatalf("Entries(c3 whole-body): %v", err)
	}
	if len(es3) != 1 || es3[0].Path != "whole/x" || es3[0].Size != 42 {
		t.Fatalf("c3 entries = %+v", es3)
	}

	// Commit missing BOTH KindTree and KindTreeSizes still errors as lacking the tree.
	_, err = src.Entries(ctx, 1, cMissing)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("its checkout lacks tree %x", missingSubID[:])) {
		t.Errorf("Entries(cMissing) = %v, want 'its checkout lacks tree %x'", err, missingSubID[:])
	}
}

// Changes diffs between two commits whose checkout layers omit large KindTree bodies while
// retaining KindTreeSizes, walking only the changed leaf inside the large tree and reusing cached
// chunks across the two versions.
func TestChangesLargeTree(t *testing.T) {
	ctx := context.Background()
	store, c1, c2, _, _, root1ID, root2ID, _, _, _, _, f2, split := newLargeTreeFixture(t)
	src := SCM(store)

	// Cold Changes on c1 lists c1 whole.
	t1, ch1, whole1, err := src.Changes(ctx, 1, ID{}, c1)
	if err != nil {
		t.Fatalf("Changes(c1): %v", err)
	}
	if !whole1 || t1 != ID(root1ID) || len(ch1) != 4 {
		t.Fatalf("Changes(c1) = (tree=%x, n=%d, whole=%v), want whole 4 entries", t1[:4], len(ch1), whole1)
	}

	// Incremental Changes from c1 to c2 diffs the omitted large trees and reports only big/f002.
	t2, ch2, whole2, err := src.Changes(ctx, 1, t1, c2)
	if err != nil {
		t.Fatalf("Changes(c1 -> c2): %v", err)
	}
	if whole2 || t2 != ID(root2ID) {
		t.Fatalf("Changes(c1 -> c2) = (tree=%x, whole=%v), want incremental diff at %x", t2[:4], whole2, root2ID[:4])
	}
	if len(ch2) != 1 || ch2[0].Path != "big/f002" || ch2[0].New == nil || ch2[0].New.ID != ID(f2) || ch2[0].New.Size != 30 {
		t.Fatalf("Changes(c1 -> c2) changes = %+v, want only big/f002 -> %x", ch2, f2[:4])
	}
	if store.readObjectsCalls != 2 || store.readFilesCalls != 2 || len(store.requestedRanges) != 2 {
		t.Fatalf("Changes RPC counts: ReadObjects=%d ReadFiles=%d ranges=%d, want 2, 2, 2",
			store.readObjectsCalls, store.readFilesCalls, len(store.requestedRanges))
	}
	if got := store.requestedRanges[1]; got.GetOffset() != uint64(split) {
		t.Errorf("Changes c2 requested range offset = %d, want %d", got.GetOffset(), split)
	}
}

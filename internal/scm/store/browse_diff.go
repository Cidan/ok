package store

import (
	"context"
	"encoding/binary"
	"math"
	"path"
	"sort"
	"strings"
	"sync"

	"github.com/Cidan/ok/internal/scm/copies"
	"github.com/Cidan/ok/internal/scm/diff"
	"github.com/Cidan/ok/internal/scm/encoding"
)

// PathChangeKind is how a path changed between two trees.
type PathChangeKind int

const (
	PathAdded PathChangeKind = iota + 1
	PathDeleted
	PathModified
	PathRenamed
	PathCopied
	PathTypeChanged
)

// PathChange is one changed leaf path between two trees. OldPath is a rename's or copy's
// source; Before is nil for an addition, After for a deletion.
type PathChange struct {
	Kind          PathChangeKind
	Path, OldPath string
	Before, After *BrowseValue
}

// DefaultSimilarity is the content similarity a rename or copy needs when the caller
// names none: jj's, 50%.
const DefaultSimilarity = 50

const (
	// diffStreamBatch is the maximum number of PathChange entries emitted per StreamDiffTrees
	// callback (and filled per batch when metadata is requested).
	diffStreamBatch = 4096
	// maxRenameExpand bounds unmatched leaf expansion during rename detection so swapping huge
	// unrelated subtrees cannot exhaust memory; identical-subtree renames stream without expansion.
	maxRenameExpand = 200_000
)

// DiffTreesOptions configures DiffTreesWithOptions and StreamDiffTrees.
type DiffTreesOptions struct {
	Prefixes      []string
	DetectRenames bool
	Similarity    int
	PathsOnly     bool
}

// DiffTrees reports the leaf paths that differ between two trees (the empty tree when
// from or to is zero), in path order, limited to paths under prefixes when any are given.
// With detectRenames, a deletion and an addition with the same copy history are a rename,
// and then the rest pair by content similarity at similarity percent: a deletion's match
// is a rename, a modified file's a copy.
func (s *Store) DiffTrees(ctx context.Context, repo int64, from, to encoding.ID, prefixes []string, detectRenames bool, similarity int) ([]PathChange, error) {
	return s.DiffTreesWithOptions(ctx, repo, from, to, DiffTreesOptions{
		Prefixes:      prefixes,
		DetectRenames: detectRenames,
		Similarity:    similarity,
	})
}

// DiffTreesWithOptions is DiffTrees with explicit DiffTreesOptions, sorted by Path.
func (s *Store) DiffTreesWithOptions(ctx context.Context, repo int64, from, to encoding.ID, opts DiffTreesOptions) ([]PathChange, error) {
	var out []PathChange
	err := s.StreamDiffTrees(ctx, repo, from, to, opts, func(batch []PathChange) error {
		out = append(out, batch...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// StreamDiffTrees walks differing leaves between from and to and invokes emit with chunks of up
// to diffStreamBatch entries. When PathsOnly is true, Before and After are omitted and file sizes
// and symlink targets are not read. When DetectRenames is true, identical deleted/added subtrees
// are matched by TreeID and streamed as PathRenamed without materializing all their leaves.
func (s *Store) StreamDiffTrees(ctx context.Context, repo int64, from, to encoding.ID, opts DiffTreesOptions, emit func([]PathChange) error) error {
	prefixes, err := cleanPrefixes(opts.Prefixes)
	if err != nil {
		return err
	}
	similarity := opts.Similarity
	if similarity < 0 || similarity > 100 {
		return invalid("rename similarity %d%% is outside 0-100", similarity)
	}
	if similarity == 0 {
		similarity = DefaultSimilarity
	}
	if from == (encoding.ID{}) {
		from = encoding.EmptyTreeID
	}
	if to == (encoding.ID{}) {
		to = encoding.EmptyTreeID
	}
	if from == to {
		return nil
	}
	bs := newBoundedTreeStore(treeReader{ctx: ctx, s: s, repo: repo})
	em := &diffEmitter{
		ctx:       ctx,
		s:         s,
		repo:      repo,
		pathsOnly: opts.PathsOnly,
		emit:      emit,
		batch:     make([]PathChange, 0, min(diffStreamBatch, 256)),
	}
	if !opts.DetectRenames {
		collect := func(l leafChange) error {
			return em.push(pathChangeFromLeaf(l, opts.PathsOnly))
		}
		if len(prefixes) == 0 {
			if err := diffTreesStreaming(bs, from, to, "", collect); err != nil {
				return err
			}
		} else {
			for _, p := range outermost(prefixes) {
				if err := streamPrefixDiff(bs, from, to, p, collect); err != nil {
					return err
				}
			}
		}
		return em.flush()
	}

	if err := s.streamDiffWithRenames(ctx, repo, bs, from, to, prefixes, float32(similarity)/100, opts.PathsOnly, em); err != nil {
		return err
	}
	return em.flush()
}

type diffEmitter struct {
	ctx       context.Context
	s         *Store
	repo      int64
	pathsOnly bool
	emit      func([]PathChange) error
	batch     []PathChange
}

func (e *diffEmitter) push(c PathChange) error {
	if e.pathsOnly {
		c.Before, c.After = nil, nil
	}
	e.batch = append(e.batch, c)
	if len(e.batch) >= diffStreamBatch {
		return e.flush()
	}
	return nil
}

func (e *diffEmitter) flush() error {
	if len(e.batch) == 0 {
		return nil
	}
	if err := e.ctx.Err(); err != nil {
		return err
	}
	if !e.pathsOnly {
		vals := make([]*BrowseValue, 0, len(e.batch)*2)
		for i := range e.batch {
			if e.batch[i].Before != nil {
				vals = append(vals, e.batch[i].Before)
			}
			if e.batch[i].After != nil {
				vals = append(vals, e.batch[i].After)
			}
		}
		if err := e.s.fill(e.ctx, e.repo, vals); err != nil {
			return err
		}
	}
	if err := e.emit(e.batch); err != nil {
		return err
	}
	clear(e.batch)
	e.batch = e.batch[:0]
	return nil
}

func pathChangeFromLeaf(l leafChange, pathsOnly bool) PathChange {
	c := PathChange{Path: l.Path}
	switch {
	case l.Before == nil:
		c.Kind = PathAdded
	case l.After == nil:
		c.Kind = PathDeleted
	case l.Before.Kind != l.After.Kind:
		c.Kind = PathTypeChanged
	default:
		c.Kind = PathModified
	}
	if !pathsOnly {
		if l.Before != nil {
			c.Before = &BrowseValue{TreeValue: *l.Before}
		}
		if l.After != nil {
			c.After = &BrowseValue{TreeValue: *l.After}
		}
	}
	return c
}

func streamPrefixDiff(bs *boundedTreeStore, from, to encoding.ID, p string, collect func(leafChange) error) error {
	va, err := lookupPath(bs, from, p)
	if err != nil {
		return err
	}
	vb, err := lookupPath(bs, to, p)
	if err != nil {
		return err
	}
	la, sa := split(va)
	lb, sb := split(vb)
	if !sameValue(la, lb) {
		if err := collect(leafChange{Path: p, Before: la, After: lb}); err != nil {
			return err
		}
	}
	return diffTreesStreaming(bs, sa, sb, p, collect)
}

type namedSubtree struct {
	path string
	id   encoding.ID
}

// collectSharedDiff walks only directories present in both a and b (with differing IDs), emitting
// differing leaves to leaves and recording one-sided subtrees in delTrees / addTrees without
// descending into them.
func collectSharedDiff(bs *boundedTreeStore, a, b encoding.ID, dir string, leaves *[]PathChange, delTrees, addTrees *[]namedSubtree) error {
	if a == b {
		return nil
	}
	if a == encoding.EmptyTreeID {
		*addTrees = append(*addTrees, namedSubtree{path: dir, id: b})
		return nil
	}
	if b == encoding.EmptyTreeID {
		*delTrees = append(*delTrees, namedSubtree{path: dir, id: a})
		return nil
	}
	if err := bs.prefetchPairs([][2]encoding.ID{{a, b}}); err != nil {
		return err
	}
	ta, tb, large, err := bs.largeDiff(a, b)
	if err != nil {
		return err
	}
	if !large {
		if ta, err = bs.readTree(a); err != nil {
			return err
		}
		if tb, err = bs.readTree(b); err != nil {
			return err
		}
	}
	ea, eb := entries(ta), entries(tb)
	ns := names(ta, tb)
	var both [][2]encoding.ID
	for _, name := range ns {
		va, vb := ea[name], eb[name]
		if sameValue(va, vb) {
			continue
		}
		_, sa := split(va)
		_, sb := split(vb)
		if sa != encoding.EmptyTreeID && sb != encoding.EmptyTreeID && sa != sb {
			both = append(both, [2]encoding.ID{sa, sb})
		}
	}
	if len(both) > 0 && len(both) <= streamingTreeCacheMax {
		if err := bs.prefetchPairs(both); err != nil {
			return err
		}
	}
	for _, name := range ns {
		va, vb := ea[name], eb[name]
		if sameValue(va, vb) {
			continue
		}
		p := joinPath(dir, name)
		la, sa := split(va)
		lb, sb := split(vb)
		if !sameValue(la, lb) {
			*leaves = append(*leaves, pathChangeFromLeaf(leafChange{Path: p, Before: la, After: lb}, false))
		}
		switch {
		case sa == sb:
		case sa == encoding.EmptyTreeID:
			*addTrees = append(*addTrees, namedSubtree{path: p, id: sb})
		case sb == encoding.EmptyTreeID:
			*delTrees = append(*delTrees, namedSubtree{path: p, id: sa})
		default:
			if err := collectSharedDiff(bs, sa, sb, p, leaves, delTrees, addTrees); err != nil {
				return err
			}
		}
	}
	return nil
}

// expandSubtreeLevel reads one directory level of trees, appending leaves to outLeaves and child
// subtrees to next.
func expandSubtreeLevel(bs *boundedTreeStore, trees []namedSubtree, added bool, outLeaves *[]PathChange) ([]namedSubtree, error) {
	if len(trees) == 0 {
		return nil, nil
	}
	var pairs [][2]encoding.ID
	for _, st := range trees {
		pairs = append(pairs, [2]encoding.ID{st.id, encoding.EmptyTreeID})
	}
	if len(pairs) <= streamingTreeCacheMax {
		if err := bs.prefetchPairs(pairs); err != nil {
			return nil, err
		}
	}
	var next []namedSubtree
	for _, st := range trees {
		t, err := bs.readTree(st.id)
		if err != nil {
			return nil, err
		}
		for i := range t.Entries {
			e := &t.Entries[i]
			p := joinPath(st.path, e.Name)
			if e.Value.Kind == encoding.TreeValueTree {
				if e.Value.ID != encoding.EmptyTreeID {
					next = append(next, namedSubtree{path: p, id: e.Value.ID})
				}
				continue
			}
			v := e.Value
			if added {
				*outLeaves = append(*outLeaves, pathChangeFromLeaf(leafChange{Path: p, After: &v}, false))
			} else {
				*outLeaves = append(*outLeaves, pathChangeFromLeaf(leafChange{Path: p, Before: &v}, false))
			}
		}
	}
	return next, nil
}

func (s *Store) streamDiffWithRenames(ctx context.Context, repo int64, bs *boundedTreeStore, from, to encoding.ID, prefixes []string, pct float32, pathsOnly bool, em *diffEmitter) error {
	var leaves []PathChange
	var delTrees, addTrees []namedSubtree
	if len(prefixes) == 0 {
		if err := collectSharedDiff(bs, from, to, "", &leaves, &delTrees, &addTrees); err != nil {
			return err
		}
	} else {
		for _, p := range outermost(prefixes) {
			va, err := lookupPath(bs, from, p)
			if err != nil {
				return err
			}
			vb, err := lookupPath(bs, to, p)
			if err != nil {
				return err
			}
			la, sa := split(va)
			lb, sb := split(vb)
			if !sameValue(la, lb) {
				leaves = append(leaves, pathChangeFromLeaf(leafChange{Path: p, Before: la, After: lb}, false))
			}
			if err := collectSharedDiff(bs, sa, sb, p, &leaves, &delTrees, &addTrees); err != nil {
				return err
			}
		}
	}

	// Match identical deleted and added subtrees level by level, streaming their leaves directly
	// as PathRenamed without retaining them in memory or passing them through copies.TrackAt.
	for len(delTrees) > 0 && len(addTrees) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		sort.Slice(delTrees, func(i, j int) bool { return delTrees[i].path < delTrees[j].path })
		sort.Slice(addTrees, func(i, j int) bool { return addTrees[i].path < addTrees[j].path })
		byID := make(map[encoding.ID][]int, len(delTrees))
		for i, dt := range delTrees {
			byID[dt.id] = append(byID[dt.id], i)
		}
		delUsed := make([]bool, len(delTrees))
		addUsed := make([]bool, len(addTrees))
		for ai, at := range addTrees {
			cands := byID[at.id]
			if len(cands) == 0 {
				continue
			}
			base := path.Base(at.path)
			pick := -1
			for _, di := range cands {
				if delUsed[di] {
					continue
				}
				if path.Base(delTrees[di].path) == base {
					pick = di
					break
				}
				if pick < 0 {
					pick = di
				}
			}
			if pick < 0 {
				continue
			}
			delUsed[pick] = true
			addUsed[ai] = true
			oldDir, newDir := delTrees[pick].path, at.path
			if err := diffTreesStreaming(bs, encoding.EmptyTreeID, at.id, "", func(l leafChange) error {
				c := PathChange{
					Kind:    PathRenamed,
					Path:    joinPath(newDir, l.Path),
					OldPath: joinPath(oldDir, l.Path),
				}
				if !pathsOnly && l.After != nil {
					c.Before = &BrowseValue{TreeValue: *l.After}
					c.After = &BrowseValue{TreeValue: *l.After}
				}
				return em.push(c)
			}); err != nil {
				return err
			}
		}
		var remDel, remAdd []namedSubtree
		for i, dt := range delTrees {
			if !delUsed[i] {
				remDel = append(remDel, dt)
			}
		}
		for i, at := range addTrees {
			if !addUsed[i] {
				remAdd = append(remAdd, at)
			}
		}
		delTrees, addTrees = remDel, remAdd
		if len(delTrees) == 0 || len(addTrees) == 0 || len(leaves)+len(delTrees)+len(addTrees) >= maxRenameExpand {
			break
		}
		var err error
		if delTrees, err = expandSubtreeLevel(bs, delTrees, false, &leaves); err != nil {
			return err
		}
		if addTrees, err = expandSubtreeLevel(bs, addTrees, true, &leaves); err != nil {
			return err
		}
	}

	// Only expand remaining one-sided subtrees into leaves if the opposite side has candidates
	// that could pair with them, and stay within maxRenameExpand.
	hasAdd, hasDelOrMod := false, false
	for _, l := range leaves {
		switch l.Kind {
		case PathAdded:
			hasAdd = true
		case PathDeleted, PathModified:
			hasDelOrMod = true
		}
	}
	for len(delTrees) > 0 && hasAdd && len(leaves) < maxRenameExpand {
		var err error
		if delTrees, err = expandSubtreeLevel(bs, delTrees, false, &leaves); err != nil {
			return err
		}
	}
	for len(addTrees) > 0 && hasDelOrMod && len(leaves) < maxRenameExpand {
		var err error
		if addTrees, err = expandSubtreeLevel(bs, addTrees, true, &leaves); err != nil {
			return err
		}
	}

	// Stream any unexpanded one-sided subtrees directly as deletions/additions.
	for _, dt := range delTrees {
		if err := diffTreesStreaming(bs, dt.id, encoding.EmptyTreeID, dt.path, func(l leafChange) error {
			return em.push(pathChangeFromLeaf(l, pathsOnly))
		}); err != nil {
			return err
		}
	}
	for _, at := range addTrees {
		if err := diffTreesStreaming(bs, encoding.EmptyTreeID, at.id, at.path, func(l leafChange) error {
			return em.push(pathChangeFromLeaf(l, pathsOnly))
		}); err != nil {
			return err
		}
	}
	delTrees, addTrees = nil, nil

	if len(leaves) == 0 {
		return nil
	}
	if len(leaves) <= maxRenameExpand {
		var err error
		if leaves, err = s.detectRenames(ctx, repo, leaves, pct); err != nil {
			return err
		}
	}
	for _, c := range leaves {
		if err := em.push(c); err != nil {
			return err
		}
	}
	return nil
}

// outermost drops prefixes inside another, so no path is reported twice.
func outermost(prefixes []string) []string {
	sorted := append([]string(nil), prefixes...)
	sort.Strings(sorted)
	var out []string
	for _, p := range sorted {
		if len(out) > 0 {
			last := out[len(out)-1]
			if p == last || strings.HasPrefix(p, last+"/") {
				continue
			}
		}
		out = append(out, p)
	}
	return out
}

// detectRenames folds matched deletions and additions into renames, and marks additions
// copied from modified files.
func (s *Store) detectRenames(ctx context.Context, repo int64, changes []PathChange, pct float32) ([]PathChange, error) {
	gone := map[int]bool{}
	// By copy history: jj gives a renamed file's new path the old one's copy ID.
	byCopy := map[encoding.ID]int{}
	for i, c := range changes {
		if c.Kind == PathDeleted && c.Before.CopyID != nil {
			byCopy[*c.Before.CopyID] = i
		}
	}
	for i := range changes {
		c := &changes[i]
		if c.Kind != PathAdded || c.After.CopyID == nil {
			continue
		}
		d, ok := byCopy[*c.After.CopyID]
		if !ok || gone[d] {
			continue
		}
		c.Kind, c.OldPath, c.Before = PathRenamed, changes[d].Path, changes[d].Before
		gone[d] = true
	}
	// By content, as jj's git backend finds copy records.
	var tracked []copies.Change
	index := map[string]int{}
	for i, c := range changes {
		if gone[i] {
			continue
		}
		var ch copies.Change
		switch c.Kind {
		case PathAdded:
			ch = copies.Change{Kind: copies.Addition, Path: c.Path, ID: c.After.ID, Symlink: c.After.Kind == encoding.TreeValueSymlink}
		case PathDeleted:
			ch = copies.Change{Kind: copies.Deletion, Path: c.Path, ID: c.Before.ID, Symlink: c.Before.Kind == encoding.TreeValueSymlink}
		case PathModified:
			ch = copies.Change{Kind: copies.Modification, Path: c.Path, ID: c.After.ID, Symlink: c.After.Kind == encoding.TreeValueSymlink}
		default:
			continue
		}
		index[ch.Path] = i
		tracked = append(tracked, ch)
	}
	matches, err := copies.TrackAt(ctx, tracked, func(ctx context.Context, id encoding.ID) ([]byte, error) {
		return s.readFile(ctx, repo, id)
	}, pct)
	if err != nil {
		return nil, err
	}
	for _, m := range matches {
		d, ok := index[m.Dest.Path]
		if !ok {
			continue
		}
		src := index[m.Source.Path]
		c := &changes[d]
		c.OldPath = m.Source.Path
		if m.Copy {
			c.Kind = PathCopied
			before := *changes[src].After
			c.Before = &before
			continue
		}
		c.Kind = PathRenamed
		c.Before = changes[src].Before
		gone[src] = true
	}
	out := changes[:0:0]
	for i, c := range changes {
		if !gone[i] {
			out = append(out, c)
		}
	}
	return out, nil
}

// DiffOp is a diff line's operation.
type DiffOp int

const (
	DiffContext DiffOp = iota + 1
	DiffAdd
	DiffDelete
)

// DiffLine is one line of a hunk. NoNewline marks a file's last line when it has no
// terminating newline.
type DiffLine struct {
	Op        DiffOp
	Text      []byte
	NoNewline bool
}

// Hunk is a run of changes with its context. Starts are 1-based; a side with no lines
// starts at the line before (0 at the top), as unified diffs number them.
type Hunk struct {
	OldStart, OldLines int
	NewStart, NewLines int
	Lines              []DiffLine
}

// FileDiff is one file pair's diff.
type FileDiff struct {
	Binary, TooLarge     bool
	Hunks                []Hunk
	Additions, Deletions int // the lines the diff adds and removes
}

// FilePair names two versions of a file; a nil side is absent.
type FilePair struct {
	Old, New *encoding.ID
}

// Limits beyond which DiffFiles reports a file pair too large to diff, and how many pairs it
// diffs at once.
const (
	maxDiffBytes    = 8 << 20
	maxDiffLines    = 200_000
	diffFilesAtOnce = 8
)

// DiffFiles diffs file pairs line by line (the histogram algorithm), with contextLines
// of context around each run of changes, several pairs at once; with statsOnly, only each pair's
// counts, without hunks. A pair either side of which is binary is only marked so, and one too
// large to diff only marked too large. Every side's manifest is read with one query, which also
// confirms the repository holds it; a pair diffed before is answered from the diff cache, and the
// rest's contents are read a window at a time — at most diffWindowBytes, read together
// (contents) — before the window's pairs are diffed and cached.
func (s *Store) DiffFiles(ctx context.Context, repo int64, pairs []FilePair, contextLines int, statsOnly bool) ([]FileDiff, error) {
	if contextLines < 0 {
		return nil, invalid("context lines %d is negative", contextLines)
	}
	var sides []encoding.ID
	for _, p := range pairs {
		for _, id := range []*encoding.ID{p.Old, p.New} {
			if id != nil {
				sides = append(sides, *id)
			}
		}
	}
	ms, err := s.manifests(ctx, repo, sides)
	if err != nil {
		return nil, err
	}
	for _, id := range sides {
		if ms[id] == nil {
			return nil, notFound("file %s", id)
		}
	}
	out := make([]FileDiff, len(pairs))
	var pending []int
	for i, p := range pairs {
		if d, ok := s.diffs.get(diffKey(repo, p, contextLines, statsOnly)); ok {
			out[i] = d
			continue
		}
		pending = append(pending, i)
	}
	// readable is the side's file when its contents are to be read: present and small enough.
	readable := func(id *encoding.ID) (encoding.ID, bool) {
		if id == nil || ms[*id].size > maxDiffBytes {
			return encoding.ID{}, false
		}
		return *id, true
	}
	for start := 0; start < len(pending); {
		end := start
		var bytes uint64
		var want []encoding.ID
		for end < len(pending) {
			p := pairs[pending[end]]
			var need uint64
			var ids []encoding.ID
			for _, side := range []*encoding.ID{p.Old, p.New} {
				if id, ok := readable(side); ok {
					need += ms[id].size
					ids = append(ids, id)
				}
			}
			if end > start && bytes+need > s.reads.diffWindowBytes {
				break
			}
			bytes += need
			want = append(want, ids...)
			end++
		}
		files, err := s.contents(ctx, repo, ms, want)
		if err != nil {
			return nil, err
		}
		var wg sync.WaitGroup
		sem := make(chan struct{}, diffFilesAtOnce)
		for _, i := range pending[start:end] {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				d := diffPair(pairs[i], ms, files, contextLines, statsOnly)
				out[i] = d
				s.cacheDiff(repo, pairs[i], contextLines, statsOnly, d)
			}()
		}
		wg.Wait()
		start = end
	}
	return out, nil
}

// diffKey is a pair's key in the diff cache: its repository, its sides' IDs, and its context
// lines, or none for counts alone.
func diffKey(repo int64, p FilePair, contextLines int, statsOnly bool) string {
	b := binary.LittleEndian.AppendUint64(make([]byte, 0, 8+1+64+4), uint64(repo))
	var sides byte
	if p.Old != nil {
		sides |= 1
	}
	if p.New != nil {
		sides |= 2
	}
	b = append(b, sides)
	for _, id := range []*encoding.ID{p.Old, p.New} {
		if id != nil {
			b = append(b, id[:]...)
		} else {
			b = append(b, make([]byte, encoding.IDLen)...)
		}
	}
	mode := uint32(contextLines)
	if statsOnly {
		mode = math.MaxUint32
	}
	return string(binary.LittleEndian.AppendUint32(b, mode))
}

// Estimates of a cached diff's bookkeeping beyond its lines' text, for the diff cache's budget.
const (
	diffEntryBytes = 128
	diffHunkBytes  = 64
	diffLineBytes  = 48
)

// cacheDiff keeps d in the diff cache, its lines' text copied into one buffer of its own so the
// cache never holds the files it was diffed from; a full diff also answers counts alone.
func (s *Store) cacheDiff(repo int64, p FilePair, contextLines int, statsOnly bool, d FileDiff) {
	stats := FileDiff{Binary: d.Binary, TooLarge: d.TooLarge, Additions: d.Additions, Deletions: d.Deletions}
	s.diffs.put(diffKey(repo, p, 0, true), stats, diffEntryBytes)
	if statsOnly {
		return
	}
	text, lines := 0, 0
	for _, h := range d.Hunks {
		for _, l := range h.Lines {
			text += len(l.Text)
		}
		lines += len(h.Lines)
	}
	buf := make([]byte, 0, text)
	c := stats
	c.Hunks = make([]Hunk, len(d.Hunks))
	for i, h := range d.Hunks {
		ch := h
		ch.Lines = make([]DiffLine, len(h.Lines))
		for j, l := range h.Lines {
			at := len(buf)
			buf = append(buf, l.Text...)
			ch.Lines[j] = DiffLine{Op: l.Op, Text: buf[at:len(buf):len(buf)], NoNewline: l.NoNewline}
		}
		c.Hunks[i] = ch
	}
	s.diffs.put(diffKey(repo, p, contextLines, false), c, diffEntryBytes+text+len(d.Hunks)*diffHunkBytes+lines*diffLineBytes)
}

// diffPair diffs one file pair from its sides' manifests and the contents of those small enough
// to diff; with statsOnly, its counts alone.
func diffPair(p FilePair, ms map[encoding.ID]*manifest, files map[encoding.ID][]byte, contextLines int, statsOnly bool) FileDiff {
	var out FileDiff
	side := func(id *encoding.ID) ([]byte, bool) {
		if id == nil {
			return nil, false
		}
		if ms[*id].size > maxDiffBytes {
			return nil, true
		}
		return files[*id], false
	}
	old, oldBig := side(p.Old)
	cur, curBig := side(p.New)
	switch {
	case oldBig || curBig:
		out.TooLarge = true
		return out
	case copies.Binary(old) || copies.Binary(cur):
		out.Binary = true
		return out
	}
	before, after := diff.Lines(old), diff.Lines(cur)
	if len(before) > maxDiffLines || len(after) > maxDiffLines {
		out.TooLarge = true
		return out
	}
	d := diff.Compute(before, after)
	for _, r := range d.Hunks() {
		out.Deletions += r.BeforeEnd - r.BeforeStart
		out.Additions += r.AfterEnd - r.AfterStart
	}
	if !statsOnly {
		out.Hunks = hunks(before, after, d, contextLines)
	}
	return out
}

// hunks groups a diff's runs of changes, merging runs whose context would touch, into
// unified-diff hunks.
func hunks(before, after [][]byte, d diff.Diff, context int) []Hunk {
	runs := d.Hunks()
	if len(runs) == 0 {
		return nil
	}
	line := func(l []byte, op DiffOp) DiffLine {
		if n := len(l); n > 0 && l[n-1] == '\n' {
			return DiffLine{Op: op, Text: l[:n-1]}
		}
		return DiffLine{Op: op, Text: l, NoNewline: true}
	}
	var out []Hunk
	for i := 0; i < len(runs); {
		// The group of runs whose gaps are within twice the context.
		j := i
		for j+1 < len(runs) && runs[j+1].BeforeStart-runs[j].BeforeEnd <= 2*context {
			j++
		}
		first, last := runs[i], runs[j]
		lead := min(context, first.BeforeStart)
		trail := min(context, len(before)-last.BeforeEnd)
		oldStart := first.BeforeStart - lead
		newStart := first.AfterStart - lead
		oldEnd := last.BeforeEnd + trail
		newEnd := last.AfterEnd + trail
		h := Hunk{OldLines: oldEnd - oldStart, NewLines: newEnd - newStart}
		h.OldStart, h.NewStart = oldStart+1, newStart+1
		if h.OldLines == 0 {
			h.OldStart = oldStart
		}
		if h.NewLines == 0 {
			h.NewStart = newStart
		}
		o, n := oldStart, newStart
		for k := i; k <= j; k++ {
			r := runs[k]
			for o < r.BeforeStart {
				h.Lines = append(h.Lines, line(before[o], DiffContext))
				o, n = o+1, n+1
			}
			for ; o < r.BeforeEnd; o++ {
				h.Lines = append(h.Lines, line(before[o], DiffDelete))
			}
			for ; n < r.AfterEnd; n++ {
				h.Lines = append(h.Lines, line(after[n], DiffAdd))
			}
		}
		for o < oldEnd {
			h.Lines = append(h.Lines, line(before[o], DiffContext))
			o, n = o+1, n+1
		}
		out = append(out, h)
		i = j + 1
	}
	return out
}

// AnnotateRange attributes lines [FirstLine, FirstLine+LineCount) (1-based) of a file to
// the commit that last changed them.
type AnnotateRange struct {
	FirstLine, LineCount int
	Commit               encoding.ID
}

// fileAt reads the file at a path of a commit's tree, or reports it absent (a missing
// path, or one that is not a file).
func (s *Store) fileAt(ctx context.Context, repo int64, tree encoding.ID, p string) ([]byte, bool, error) {
	v, err := lookupPath(treeReader{ctx: ctx, s: s, repo: repo}, tree, p)
	if err != nil || v == nil || v.Kind != encoding.TreeValueFile {
		return nil, false, err
	}
	b, err := s.readFile(ctx, repo, v.ID)
	return b, err == nil, err
}

// Annotate attributes each line of a file at a commit to the commit that last changed
// it, following the commit's first parents back to main and then main's history of the
// path. Renames are not followed: a line is the path's.
func (s *Store) Annotate(ctx context.Context, repo int64, commit encoding.ID, p string) ([]AnnotateRange, error) {
	p, err := cleanPath(p)
	if err != nil {
		return nil, err
	}
	if p == "" {
		return nil, invalid("annotate needs a file path")
	}
	tree, err := s.resolvedTree(ctx, repo, commit)
	if err != nil {
		return nil, err
	}
	data, ok, err := s.fileAt(ctx, repo, tree, p)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, notFound("file %s at commit %s", p, commit)
	}
	if copies.Binary(data) {
		return nil, invalid("%s is binary", p)
	}
	lines := diff.Lines(data)
	blame := make([]encoding.ID, len(lines))
	// pending maps each line of the version being traced to the output line it is.
	pending := make([]int, len(lines))
	for i := range pending {
		pending[i] = i
	}
	cur := lines
	// attribute gives the lines of cur that its predecessor prev lacks to by, and moves
	// the rest onto prev's line numbers.
	attribute := func(prev [][]byte, by encoding.ID) {
		d := diff.Compute(prev, cur)
		var next []int
		pi := 0
		for ci := range cur {
			if d.Added[ci] {
				if pending[ci] >= 0 {
					blame[pending[ci]] = by
				}
				continue
			}
			for pi < len(prev) && d.Removed[pi] {
				next = append(next, -1)
				pi++
			}
			next = append(next, pending[ci])
			pi++
		}
		for pi < len(prev) {
			next = append(next, -1)
			pi++
		}
		pending, cur = next, prev
	}
	left := func() bool {
		for _, o := range pending {
			if o >= 0 {
				return true
			}
		}
		return false
	}
	// Off main: each commit's own changes to the path, back along first parents.
	at := commit
	for {
		on, err := s.onMain(ctx, s.ops(ctx), repo, at)
		if err != nil {
			return nil, err
		}
		if on {
			break
		}
		c, err := s.readCommit(ctx, repo, at)
		if err != nil {
			return nil, err
		}
		parent := c.Parents[0]
		ptree, err := s.resolvedTree(ctx, repo, parent)
		if err != nil {
			return nil, err
		}
		prev, _, err := s.fileAt(ctx, repo, ptree, p)
		if err != nil {
			return nil, err
		}
		attribute(diff.Lines(prev), at)
		at = parent
		if !left() {
			return ranges(blame), nil
		}
	}
	// On main: the commits that changed the path, newest first.
	if at != encoding.RootCommitID && left() {
		gen, err := s.generation(ctx, repo, at)
		if err != nil {
			return nil, err
		}
		touching, err := s.pathHistory(ctx, repo, p, gen)
		if err != nil {
			return nil, err
		}
		for _, m := range touching {
			if !left() {
				break
			}
			c, err := s.readCommit(ctx, repo, m)
			if err != nil {
				return nil, err
			}
			ptree, err := s.resolvedTree(ctx, repo, c.Parents[0])
			if err != nil {
				return nil, err
			}
			prev, _, err := s.fileAt(ctx, repo, ptree, p)
			if err != nil {
				return nil, err
			}
			attribute(diff.Lines(prev), m)
		}
	}
	return ranges(blame), nil
}

// ranges merges consecutive lines attributed to the same commit. A line no commit
// changed (on the root commit's tree, which is empty, there are none) keeps the zero ID.
func ranges(blame []encoding.ID) []AnnotateRange {
	var out []AnnotateRange
	for i, c := range blame {
		if n := len(out); n > 0 && out[n-1].Commit == c {
			out[n-1].LineCount++
			continue
		}
		out = append(out, AnnotateRange{FirstLine: i + 1, LineCount: 1, Commit: c})
	}
	return out
}

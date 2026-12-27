package query

import (
	"sort"
	"strings"

	"github.com/Cidan/ok/internal/search/shard"
)

// EvalShard evaluates trigram expression expr against shard r, returning sorted candidate docIDs
// that are alive (not in dead), match at least one pathPrefix (or any path if pathPrefixes is
// empty), are not secret pointers or symlinks, and either satisfy expr or are marked unindexed
// (oversized text, non-UTF-8 text, or binary when includeBinary is true).
//
// If expr.IsAll(), every eligible live document in r matching pathPrefixes is returned.
func EvalShard(r *shard.Reader, dead *shard.DeadSet, expr Expr, pathPrefixes []string, includeBinary bool) []uint32 {
	if r.DocCount() == 0 {
		return nil
	}
	ranges := buildRanges(r, pathPrefixes)
	if len(ranges) == 0 {
		return nil
	}

	var docs []uint32
	if expr.Op == OpAll {
		for _, rg := range ranges {
			for id := rg.lo; id < rg.hi; id++ {
				docs = append(docs, id)
			}
		}
	} else {
		matched := evalExpr(r, expr)
		unindexed := r.UnindexedDocs(includeBinary)
		docs = unionSorted(matched, unindexed)
		if len(pathPrefixes) > 0 {
			docs = filterRanges(docs, ranges)
		}
	}

	// Filter out dead docs, secret pointers, symlinks, and (when !includeBinary) binary files.
	out := docs[:0]
	for _, id := range docs {
		if dead.IsDead(id) {
			continue
		}
		flags := r.Flags(id)
		if flags&(shard.FlagSecretPointer|shard.FlagSymlink) != 0 {
			continue
		}
		if !includeBinary && flags&shard.FlagBinary != 0 {
			continue
		}
		out = append(out, id)
	}
	return out
}

type docRange struct {
	lo, hi uint32
}

// buildRanges translates repo-relative path prefixes into sorted, non-overlapping [lo, hi) docID
// ranges within r. Each prefix matches either an exact file path or a directory subtree
// ("prefix/").
func buildRanges(r *shard.Reader, prefixes []string) []docRange {
	if len(prefixes) == 0 {
		return []docRange{{0, r.DocCount()}}
	}
	var raw []docRange
	for _, p := range prefixes {
		p = strings.Trim(p, "/")
		if p == "" {
			return []docRange{{0, r.DocCount()}}
		}
		// Match exact file `p` if present.
		if id, ok := r.LookupPath(p); ok {
			raw = append(raw, docRange{id, id + 1})
		}
		// Match directory subtree `p/`.
		lo, hi := r.PrefixRange(p + "/")
		if lo < hi {
			raw = append(raw, docRange{lo, hi})
		}
	}
	if len(raw) == 0 {
		return nil
	}
	sort.Slice(raw, func(i, j int) bool {
		if raw[i].lo != raw[j].lo {
			return raw[i].lo < raw[j].lo
		}
		return raw[i].hi < raw[j].hi
	})
	merged := raw[:1]
	for _, rg := range raw[1:] {
		last := &merged[len(merged)-1]
		if rg.lo <= last.hi {
			if rg.hi > last.hi {
				last.hi = rg.hi
			}
		} else {
			merged = append(merged, rg)
		}
	}
	return merged
}

func filterRanges(docs []uint32, ranges []docRange) []uint32 {
	if len(docs) == 0 || len(ranges) == 0 {
		return nil
	}
	var out []uint32
	ri := 0
	for _, id := range docs {
		for ri < len(ranges) && id >= ranges[ri].hi {
			ri++
		}
		if ri >= len(ranges) {
			break
		}
		if id >= ranges[ri].lo {
			out = append(out, id)
		}
	}
	return out
}

func evalExpr(r *shard.Reader, e Expr) []uint32 {
	switch e.Op {
	case OpNone:
		return nil
	case OpAll:
		out := make([]uint32, r.DocCount())
		for i := range out {
			out[i] = uint32(i)
		}
		return out
	case OpAtom:
		return r.ContentPostings(e.Trigram)
	case OpAnd:
		if len(e.Sub) == 0 {
			return evalExpr(r, MatchAll())
		}
		// Check atom posting lengths in O(log N) before decoding any posting payload pages: an
		// absent trigram short-circuits immediately, and intersecting rarest-first skips decoding
		// high-frequency trigrams whenever the intersection empties early.
		type atomCost struct {
			tg   shard.Trigram
			size uint32
		}
		var atoms []atomCost
		var compound []Expr
		for _, sub := range e.Sub {
			if sub.Op == OpAtom {
				sz := r.ContentPostingsLen(sub.Trigram)
				if sz == 0 {
					return nil
				}
				atoms = append(atoms, atomCost{tg: sub.Trigram, size: sz})
			} else {
				compound = append(compound, sub)
			}
		}
		sort.Slice(atoms, func(i, j int) bool { return atoms[i].size < atoms[j].size })

		var acc []uint32
		haveAcc := false
		for _, a := range atoms {
			l := r.ContentPostings(a.tg)
			if len(l) == 0 {
				return nil
			}
			if !haveAcc {
				acc = l
				haveAcc = true
			} else {
				acc = intersectSorted(acc, l)
				if len(acc) == 0 {
					return nil
				}
			}
		}
		for _, sub := range compound {
			l := evalExpr(r, sub)
			if len(l) == 0 {
				return nil
			}
			if !haveAcc {
				acc = l
				haveAcc = true
			} else {
				acc = intersectSorted(acc, l)
				if len(acc) == 0 {
					return nil
				}
			}
		}
		return acc
	case OpOr:
		var acc []uint32
		for _, sub := range e.Sub {
			l := evalExpr(r, sub)
			if len(l) == 0 {
				continue
			}
			if len(acc) == 0 {
				acc = l
			} else {
				acc = unionSorted(acc, l)
			}
		}
		return acc
	default:
		return nil
	}
}

func intersectSorted(a, b []uint32) []uint32 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	// Ensure a is the shorter slice.
	if len(a) > len(b) {
		a, b = b, a
	}
	out := make([]uint32, 0, len(a))
	// Use binary search when b is much larger than a (galloping intersection).
	if len(b) > len(a)*8 {
		pos := 0
		for _, x := range a {
			idx := sort.Search(len(b)-pos, func(i int) bool { return b[pos+i] >= x })
			pos += idx
			if pos >= len(b) {
				break
			}
			if b[pos] == x {
				out = append(out, x)
				pos++
			}
		}
		return out
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

func unionSorted(a, b []uint32) []uint32 {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make([]uint32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

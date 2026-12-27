// Package query compiles regex and literal search queries into zero-false-negative trigram
// expressions (Russ Cox / Zoekt algebra over regexp/syntax) and verifies candidate files line by
// line.
package query

import (
	"regexp"
	"regexp/syntax"
	"sort"
	"strings"

	"github.com/Cidan/ok/internal/search/shard"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

// Op classifies a node in a trigram boolean expression tree.
type Op uint8

const (
	OpAll  Op = iota // Unconstrained (must fall back or scan all documents).
	OpNone           // Unsatisfiable.
	OpAtom           // Single required content trigram.
	OpAnd            // Conjunction of sub-expressions.
	OpOr             // Disjunction of sub-expressions.
)

// Expr is a boolean expression over ASCII-case-folded content trigrams. Every document matching
// the source query is guaranteed to satisfy Expr (zero false negatives).
type Expr struct {
	Op      Op
	Trigram shard.Trigram
	Sub     []Expr
}

// MatchAll returns an unconstrained trigram expression.
func MatchAll() Expr { return Expr{Op: OpAll} }

// MatchNone returns an unsatisfiable trigram expression.
func MatchNone() Expr { return Expr{Op: OpNone} }

// IsAll reports whether the expression provides no trigram pruning.
func (e Expr) IsAll() bool { return e.Op == OpAll }

const (
	maxExactStrings = 32
	maxPrefixSuffix = 32
	maxClassExpand  = 8
	maxOrBranches   = 128
)

// ExtractTrigrams converts a searchpb.Query into a simplified zero-false-negative trigram Expr.
// Any construct that cannot be translated with guaranteed zero false negatives (such as
// backreferences, PCRE2 lookarounds, or patterns requiring fewer than 3 literal bytes) returns
// MatchAll so callers fall back cleanly.
func ExtractTrigrams(q *searchpb.Query) Expr {
	if q == nil || q.GetPattern() == "" {
		return MatchAll()
	}
	pat := q.GetPattern()
	if q.GetLiteral() {
		return literalTrigrams(pat, q.GetCaseInsensitive())
	}

	syn := q.GetSyntax()
	switch syn {
	case searchpb.QuerySyntax_QUERY_SYNTAX_BRE:
		converted, ok := breToRE2(pat)
		if !ok {
			return MatchAll()
		}
		pat = converted
	case searchpb.QuerySyntax_QUERY_SYNTAX_PCRE2:
		if hasUnsupportedPCRE(pat) {
			return MatchAll()
		}
	}

	flags := syntax.Perl
	if q.GetCaseInsensitive() {
		flags |= syntax.FoldCase
	}
	re, err := syntax.Parse(pat, flags)
	if err != nil {
		return MatchAll()
	}
	re = re.Simplify()
	info := analyze(re)
	return simplify(info.match)
}

func literalTrigrams(s string, foldCase bool) Expr {
	if !foldCase {
		return trigramsOfBytes([]byte(s))
	}
	// Under case-insensitive matching, non-ASCII characters may fold to multi-byte UTF-8
	// sequences of different length than our ASCII-only index fold. Split on non-ASCII bytes
	// and AND the trigrams of each ASCII run (guaranteed zero false negatives).
	var parts []Expr
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			if i-start >= 3 {
				parts = append(parts, trigramsOfBytes([]byte(s[start:i])))
			}
			start = i + 1
		}
	}
	if len(s)-start >= 3 {
		parts = append(parts, trigramsOfBytes([]byte(s[start:])))
	}
	return andAll(parts)
}

func trigramsOfBytes(b []byte) Expr {
	if len(b) < 3 {
		return MatchAll()
	}
	seen := make(map[shard.Trigram]struct{}, len(b)-2)
	subs := make([]Expr, 0, len(b)-2)
	for i := 0; i+2 < len(b); i++ {
		tg := shard.PackTrigram(b[i], b[i+1], b[i+2])
		if _, dup := seen[tg]; dup {
			continue
		}
		seen[tg] = struct{}{}
		subs = append(subs, Expr{Op: OpAtom, Trigram: tg})
	}
	return andAll(subs)
}

// regexpInfo tracks exact strings, prefixes, suffixes, and required trigram expressions for a
// syntax.Regexp subtree. All strings are already ASCII-case-folded byte strings.
type regexpInfo struct {
	emptyable bool
	exact     []string // non-nil only when the language is a small finite set of exact strings
	prefix    []string // small set of required prefixes (every match starts with one of these)
	suffix    []string // small set of required suffixes (every match ends with one of these)
	match     Expr     // trigram expression satisfied by every string in the language
}

func anyInfo() regexpInfo {
	return regexpInfo{
		emptyable: true,
		prefix:    []string{""},
		suffix:    []string{""},
		match:     MatchAll(),
	}
}

func emptyStringInfo() regexpInfo {
	return regexpInfo{
		emptyable: true,
		exact:     []string{""},
		prefix:    []string{""},
		suffix:    []string{""},
		match:     MatchAll(),
	}
}

func analyze(re *syntax.Regexp) regexpInfo {
	switch re.Op {
	case syntax.OpNoMatch:
		return regexpInfo{match: MatchNone()}
	case syntax.OpEmptyMatch,
		syntax.OpBeginLine, syntax.OpEndLine,
		syntax.OpBeginText, syntax.OpEndText,
		syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return emptyStringInfo()
	case syntax.OpLiteral:
		return analyzeLiteral(re.Rune, re.Flags&syntax.FoldCase != 0)
	case syntax.OpCharClass:
		return analyzeCharClass(re.Rune, re.Flags&syntax.FoldCase != 0)
	case syntax.OpAnyCharNotNL, syntax.OpAnyChar:
		return regexpInfo{
			prefix: []string{""},
			suffix: []string{""},
			match:  MatchAll(),
		}
	case syntax.OpCapture:
		if len(re.Sub) == 1 {
			return analyze(re.Sub[0])
		}
		return anyInfo()
	case syntax.OpStar, syntax.OpQuest:
		return anyInfo()
	case syntax.OpPlus:
		sub := analyze(re.Sub[0])
		if sub.emptyable {
			return anyInfo()
		}
		return regexpInfo{
			prefix: sub.prefix,
			suffix: sub.suffix,
			match:  sub.match,
		}
	case syntax.OpRepeat:
		if re.Min == 0 {
			return anyInfo()
		}
		sub := analyze(re.Sub[0])
		out := sub
		// Expand small fixed/minimum repetitions (e.g. a{3}) so trigrams across repeats appear.
		reps := re.Min
		if reps > 4 {
			reps = 4
		}
		for i := 1; i < reps; i++ {
			out = concatInfo(out, sub)
		}
		if re.Max != re.Min {
			out.exact = nil
			out.suffix = sub.suffix
		}
		return out
	case syntax.OpConcat:
		if len(re.Sub) == 0 {
			return emptyStringInfo()
		}
		out := analyze(re.Sub[0])
		for _, s := range re.Sub[1:] {
			out = concatInfo(out, analyze(s))
		}
		return out
	case syntax.OpAlternate:
		if len(re.Sub) == 0 {
			return regexpInfo{match: MatchNone()}
		}
		out := analyze(re.Sub[0])
		for _, s := range re.Sub[1:] {
			out = altInfo(out, analyze(s))
		}
		return out
	default:
		return anyInfo()
	}
}

func analyzeLiteral(runes []rune, foldCase bool) regexpInfo {
	if len(runes) == 0 {
		return emptyStringInfo()
	}
	if !foldCase {
		s := foldBytes([]byte(string(runes)))
		return regexpInfo{
			exact:  []string{s},
			prefix: []string{s},
			suffix: []string{s},
			match:  trigramsOfBytes([]byte(s)),
		}
	}
	// Under FoldCase, split on any non-ASCII rune so Unicode case folding can never produce
	// false negatives against our ASCII-folded index.
	var pieces []regexpInfo
	var asciiBuf []byte
	flush := func() {
		if len(asciiBuf) == 0 {
			return
		}
		s := string(asciiBuf)
		pieces = append(pieces, regexpInfo{
			exact:  []string{s},
			prefix: []string{s},
			suffix: []string{s},
			match:  trigramsOfBytes(asciiBuf),
		})
		asciiBuf = asciiBuf[:0]
	}
	for _, r := range runes {
		if r >= 0 && r < 0x80 {
			asciiBuf = append(asciiBuf, shard.FoldASCII(byte(r)))
		} else {
			flush()
			pieces = append(pieces, regexpInfo{
				prefix: []string{""},
				suffix: []string{""},
				match:  MatchAll(),
			})
		}
	}
	flush()
	if len(pieces) == 0 {
		return emptyStringInfo()
	}
	out := pieces[0]
	for _, p := range pieces[1:] {
		out = concatInfo(out, p)
	}
	return out
}

func analyzeCharClass(ranges []rune, foldCase bool) regexpInfo {
	if len(ranges) == 0 {
		return regexpInfo{match: MatchNone()}
	}
	seen := make(map[byte]struct{})
	var chars []string
	for i := 0; i+1 < len(ranges); i += 2 {
		lo, hi := ranges[i], ranges[i+1]
		if hi >= 0x80 {
			// Contains non-ASCII characters: do not enumerate.
			return regexpInfo{prefix: []string{""}, suffix: []string{""}, match: MatchAll()}
		}
		for r := lo; r <= hi; r++ {
			b := byte(r)
			if foldCase {
				b = shard.FoldASCII(b)
			} else {
				b = shard.FoldASCII(b)
			}
			if _, ok := seen[b]; !ok {
				seen[b] = struct{}{}
				chars = append(chars, string([]byte{b}))
				if len(chars) > maxClassExpand {
					return regexpInfo{prefix: []string{""}, suffix: []string{""}, match: MatchAll()}
				}
			}
		}
	}
	sort.Strings(chars)
	return regexpInfo{
		exact:  chars,
		prefix: chars,
		suffix: chars,
		match:  MatchAll(),
	}
}

func concatInfo(a, b regexpInfo) regexpInfo {
	if a.match.Op == OpNone || b.match.Op == OpNone {
		return regexpInfo{match: MatchNone()}
	}
	var out regexpInfo
	out.emptyable = a.emptyable && b.emptyable

	// Combine exact sets if both are small finite sets.
	if a.exact != nil && b.exact != nil && len(a.exact)*len(b.exact) <= maxExactStrings {
		out.exact = crossJoin(a.exact, b.exact)
		out.prefix = trimPrefixes(out.exact)
		out.suffix = trimSuffixes(out.exact)
		out.match = orOfStrings(out.exact)
		return out
	}

	// Prefix: if a is exact and small, cross a.exact with b.prefix.
	if a.exact != nil && len(a.exact)*len(b.prefix) <= maxPrefixSuffix {
		out.prefix = trimPrefixes(crossJoin(a.exact, b.prefix))
	} else {
		out.prefix = a.prefix
	}
	// Suffix: if b is exact and small, cross a.suffix with b.exact.
	if b.exact != nil && len(a.suffix)*len(b.exact) <= maxPrefixSuffix {
		out.suffix = trimSuffixes(crossJoin(a.suffix, b.exact))
	} else {
		out.suffix = b.suffix
	}

	// Trigrams crossing the boundary between a.suffix and b.prefix.
	parts := []Expr{a.match, b.match}
	if len(a.suffix) > 0 && len(b.prefix) > 0 && len(a.suffix)*len(b.prefix) <= maxExactStrings {
		cross := crossJoin(a.suffix, b.prefix)
		parts = append(parts, orOfStrings(cross))
	}
	out.match = andAll(parts)
	return out
}

func altInfo(a, b regexpInfo) regexpInfo {
	if a.match.Op == OpNone {
		return b
	}
	if b.match.Op == OpNone {
		return a
	}
	var out regexpInfo
	out.emptyable = a.emptyable || b.emptyable
	if a.exact != nil && b.exact != nil && len(a.exact)+len(b.exact) <= maxExactStrings {
		out.exact = unionStrings(a.exact, b.exact)
	}
	if len(a.prefix)+len(b.prefix) <= maxPrefixSuffix {
		out.prefix = unionStrings(a.prefix, b.prefix)
	} else {
		out.prefix = []string{""}
	}
	if len(a.suffix)+len(b.suffix) <= maxPrefixSuffix {
		out.suffix = unionStrings(a.suffix, b.suffix)
	} else {
		out.suffix = []string{""}
	}
	out.match = orAll([]Expr{a.match, b.match})
	return out
}

func crossJoin(a, b []string) []string {
	out := make([]string, 0, len(a)*len(b))
	seen := make(map[string]struct{}, len(a)*len(b))
	for _, sa := range a {
		for _, sb := range b {
			s := sa + sb
			if _, ok := seen[s]; !ok {
				seen[s] = struct{}{}
				out = append(out, s)
			}
		}
	}
	sort.Strings(out)
	return out
}

func unionStrings(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// Keep up to 2 leading/trailing bytes when exactness is lost (only 2 boundary bytes can form
// a cross-boundary trigram with a neighbor!).
func trimPrefixes(ss []string) []string {
	return dedupStrings(ss, func(s string) string {
		if len(s) > 2 {
			return s[:2]
		}
		return s
	})
}

func trimSuffixes(ss []string) []string {
	return dedupStrings(ss, func(s string) string {
		if len(s) > 2 {
			return s[len(s)-2:]
		}
		return s
	})
}

func dedupStrings(ss []string, fn func(string) string) []string {
	seen := make(map[string]struct{}, len(ss))
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		v := fn(s)
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}

func orOfStrings(ss []string) Expr {
	if len(ss) == 0 {
		return MatchNone()
	}
	branches := make([]Expr, 0, len(ss))
	for _, s := range ss {
		e := trigramsOfBytes([]byte(s))
		if e.Op == OpAll {
			return MatchAll()
		}
		branches = append(branches, e)
	}
	return orAll(branches)
}

func andAll(subs []Expr) Expr {
	var flat []Expr
	seenAtoms := make(map[shard.Trigram]struct{})
	for _, s := range subs {
		s = simplify(s)
		switch s.Op {
		case OpNone:
			return MatchNone()
		case OpAll:
			continue
		case OpAnd:
			for _, child := range s.Sub {
				if child.Op == OpAtom {
					if _, dup := seenAtoms[child.Trigram]; dup {
						continue
					}
					seenAtoms[child.Trigram] = struct{}{}
				}
				flat = append(flat, child)
			}
		case OpAtom:
			if _, dup := seenAtoms[s.Trigram]; dup {
				continue
			}
			seenAtoms[s.Trigram] = struct{}{}
			flat = append(flat, s)
		default:
			flat = append(flat, s)
		}
	}
	switch len(flat) {
	case 0:
		return MatchAll()
	case 1:
		return flat[0]
	default:
		return Expr{Op: OpAnd, Sub: flat}
	}
}

func orAll(subs []Expr) Expr {
	var flat []Expr
	seenAtoms := make(map[shard.Trigram]struct{})
	for _, s := range subs {
		s = simplify(s)
		switch s.Op {
		case OpAll:
			return MatchAll()
		case OpNone:
			continue
		case OpOr:
			for _, child := range s.Sub {
				if child.Op == OpAtom {
					if _, dup := seenAtoms[child.Trigram]; dup {
						continue
					}
					seenAtoms[child.Trigram] = struct{}{}
				}
				flat = append(flat, child)
			}
		case OpAtom:
			if _, dup := seenAtoms[s.Trigram]; dup {
				continue
			}
			seenAtoms[s.Trigram] = struct{}{}
			flat = append(flat, s)
		default:
			flat = append(flat, s)
		}
		if len(flat) > maxOrBranches {
			return MatchAll()
		}
	}
	switch len(flat) {
	case 0:
		return MatchNone()
	case 1:
		return flat[0]
	default:
		return Expr{Op: OpOr, Sub: flat}
	}
}

func simplify(e Expr) Expr {
	switch e.Op {
	case OpAnd:
		return andAll(e.Sub)
	case OpOr:
		return orAll(e.Sub)
	default:
		return e
	}
}

func foldBytes(b []byte) string {
	out := make([]byte, len(b))
	for i, c := range b {
		out[i] = shard.FoldASCII(c)
	}
	return string(out)
}

// breToRE2 conservatively translates POSIX/GNU Basic Regular Expressions (grep -G) into RE2.
// Returns ("", false) on backreferences (\1..\9) or unterminated constructs so callers fail open.
func breToRE2(pat string) (string, bool) {
	var out strings.Builder
	inBracket := false
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if inBracket {
			out.WriteByte(c)
			if c == ']' {
				inBracket = false
			}
			continue
		}
		switch c {
		case '[':
			inBracket = true
			out.WriteByte(c)
		case '\\':
			if i+1 >= len(pat) {
				return "", false
			}
			i++
			next := pat[i]
			switch next {
			case '1', '2', '3', '4', '5', '6', '7', '8', '9':
				// Backreference: cannot be represented in RE2 or trigram algebra.
				return "", false
			case '(', ')', '{', '}', '+', '?', '|':
				// BRE escaped metacharacters become ERE/RE2 metacharacters.
				out.WriteByte(next)
			case '<', '>':
				// GNU BRE word boundary anchors.
				out.WriteString(`\b`)
			default:
				out.WriteByte('\\')
				out.WriteByte(next)
			}
		case '(', ')', '{', '}', '+', '?', '|':
			// Unescaped ERE metacharacters are literal in BRE.
			out.WriteByte('\\')
			out.WriteByte(c)
		default:
			out.WriteByte(c)
		}
	}
	if inBracket {
		return "", false
	}
	return out.String(), true
}

var pcreBackrefRE = regexp.MustCompile(`\\([1-9]|k<|g\{)`)

// hasUnsupportedPCRE detects PCRE2 constructs that RE2 cannot represent accurately (lookarounds,
// backreferences, control verbs, atomic groups) so trigram extraction fails open safely.
func hasUnsupportedPCRE(pat string) bool {
	if pcreBackrefRE.MatchString(pat) {
		return true
	}
	for _, tok := range []string{"(?=", "(?!", "(?<=", "(?<!", "(?>", "(*", "(?R", "(?&", "\\K"} {
		if strings.Contains(pat, tok) {
			return true
		}
	}
	return false
}

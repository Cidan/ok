package query

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"regexp"
	"regexp/syntax"
	"strings"

	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

// Matcher verifies candidate file contents line by line against a compiled query.
type Matcher struct {
	re          *regexp.Regexp
	bufRe       *regexp.Regexp
	litBranches [][]byte
	bufBranches []*regexp.Regexp
}

// CompileMatcher compiles a searchpb.Query into a line Matcher.
func CompileMatcher(q *searchpb.Query) (*Matcher, error) {
	if q == nil || q.GetPattern() == "" {
		return nil, errors.New("query pattern is required")
	}
	pat := q.GetPattern()
	if q.GetLiteral() {
		pat = regexp.QuoteMeta(pat)
	} else {
		switch q.GetSyntax() {
		case searchpb.QuerySyntax_QUERY_SYNTAX_BRE:
			converted, ok := breToRE2(pat)
			if !ok {
				return nil, fmt.Errorf("unsupported BRE pattern %q", pat)
			}
			pat = converted
		case searchpb.QuerySyntax_QUERY_SYNTAX_PCRE2:
			if hasUnsupportedPCRE(pat) {
				return nil, fmt.Errorf("unsupported PCRE2 construct in %q", pat)
			}
		}
	}
	if q.GetWordRegexp() {
		pat = `\b(?:` + pat + `)\b`
	}
	if q.GetLineRegexp() {
		pat = `^(?:` + pat + `)$`
	}
	if q.GetCaseInsensitive() {
		pat = `(?i)` + pat
	}
	re, err := regexp.Compile(pat)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern: %w", err)
	}
	bufRe, err := regexp.Compile(`(?m)` + pat)
	if err != nil {
		return nil, fmt.Errorf("invalid multiline pattern: %w", err)
	}
	lits, branches := buildBufferBranches(pat, bufRe)
	return &Matcher{
		re:          re,
		bufRe:       bufRe,
		litBranches: lits,
		bufBranches: branches,
	}, nil
}

// buildBufferBranches extracts exact literal bytes and per-branch regexps for top-level
// alternations so whole-buffer filtering uses AVX2 bytes.Contains / literal-prefix scans instead
// of falling back to Go regexp's byte-at-a-time NFA on alternations like "A|B".
func buildBufferBranches(pat string, bufRe *regexp.Regexp) ([][]byte, []*regexp.Regexp) {
	if prefix, complete := bufRe.LiteralPrefix(); complete && prefix != "" {
		return [][]byte{[]byte(prefix)}, nil
	}
	parsed, err := syntax.Parse(`(?m)`+pat, syntax.Perl)
	if err != nil {
		return nil, nil
	}
	for parsed.Op == syntax.OpCapture && len(parsed.Sub) == 1 {
		parsed = parsed.Sub[0]
	}
	if parsed.Op != syntax.OpAlternate || len(parsed.Sub) < 2 || len(parsed.Sub) > 16 {
		return nil, nil
	}
	var lits [][]byte
	var branches []*regexp.Regexp
	for _, sub := range parsed.Sub {
		bre, err := regexp.Compile(`(?m)` + sub.String())
		if err != nil {
			return nil, nil
		}
		if prefix, complete := bre.LiteralPrefix(); complete && prefix != "" {
			lits = append(lits, []byte(prefix))
		} else {
			branches = append(branches, bre)
		}
	}
	return lits, branches
}

// CompileCandidateVerifier compiles a zero-false-negative matcher used by SearchCandidates to drop
// scattered-trigram false positives directly against embedded shard content frames. It relaxes
// word/line boundaries and declines PCRE2 or end-of-line anchors so CLI callers (grep, rg) with
// differing locale or CRLF rules never miss a match.
func CompileCandidateVerifier(q *searchpb.Query) (*Matcher, bool) {
	if q == nil || q.GetPattern() == "" {
		return nil, false
	}
	if !q.GetLiteral() {
		if q.GetSyntax() == searchpb.QuerySyntax_QUERY_SYNTAX_PCRE2 {
			return nil, false
		}
		if strings.Contains(q.GetPattern(), "$") {
			return nil, false
		}
	}
	relaxed := &searchpb.Query{
		Pattern:         q.GetPattern(),
		Literal:         q.GetLiteral(),
		CaseInsensitive: q.GetCaseInsensitive(),
		Syntax:          q.GetSyntax(),
	}
	m, err := CompileMatcher(relaxed)
	if err != nil {
		return nil, false
	}
	return m, true
}

// MatchesBuffer reports whether any line of data matches the compiled query.
func (m *Matcher) MatchesBuffer(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	if len(m.litBranches) > 0 || len(m.bufBranches) > 0 {
		for _, lit := range m.litBranches {
			if bytes.Contains(data, lit) {
				return true
			}
		}
		for _, br := range m.bufBranches {
			if br.Match(data) {
				return true
			}
		}
		return false
	}
	return m.bufRe.Match(data)
}

// MatchBytes scans data line by line and returns matching lines (plus contextLines before and
// after each match), the count of matching lines found, and whether matching stopped at
// maxMatches (when maxMatches > 0).
func (m *Matcher) MatchBytes(data []byte, contextLines, maxMatches int, filesOnly bool) ([]*searchpb.LineMatch, int, bool) {
	if len(data) == 0 {
		return nil, 0, false
	}
	if contextLines < 0 {
		contextLines = 0
	}
	if contextLines > 20 {
		contextLines = 20
	}

	// Fast whole-buffer multiline check before splitting lines.
	if !m.MatchesBuffer(data) {
		return nil, 0, false
	}
	if filesOnly {
		return nil, 1, false
	}

	rawLines := splitLines(data)
	var out []*searchpb.LineMatch
	matchedCount := 0
	truncated := false
	nextEmit := 0

	for i, line := range rawLines {
		locs := m.re.FindAllIndex(line, -1)
		if len(locs) == 0 {
			continue
		}
		if maxMatches > 0 && matchedCount >= maxMatches {
			truncated = true
			break
		}
		ctxStart := i - contextLines
		if ctxStart < nextEmit {
			ctxStart = nextEmit
		}
		for c := ctxStart; c < i; c++ {
			out = append(out, &searchpb.LineMatch{
				LineNumber: uint32(c + 1),
				Text:       append([]byte(nil), rawLines[c]...),
				IsContext:  true,
			})
		}
		ranges := make([]*searchpb.MatchRange, len(locs))
		for k, loc := range locs {
			ranges[k] = &searchpb.MatchRange{
				Start: uint32(loc[0]),
				End:   uint32(loc[1]),
			}
		}
		out = append(out, &searchpb.LineMatch{
			LineNumber: uint32(i + 1),
			Text:       append([]byte(nil), line...),
			Ranges:     ranges,
		})
		nextEmit = i + 1
		matchedCount++

		afterEnd := i + 1 + contextLines
		if afterEnd > len(rawLines) {
			afterEnd = len(rawLines)
		}
		for c := i + 1; c < afterEnd; c++ {
			if m.re.Match(rawLines[c]) {
				break
			}
			out = append(out, &searchpb.LineMatch{
				LineNumber: uint32(c + 1),
				Text:       append([]byte(nil), rawLines[c]...),
				IsContext:  true,
			})
			nextEmit = c + 1
		}
	}
	return out, matchedCount, truncated
}

func splitLines(data []byte) [][]byte {
	// Trim one trailing newline so a trailing '\n' does not fabricate a phantom blank line.
	if len(data) > 0 && data[len(data)-1] == '\n' {
		data = data[:len(data)-1]
	}
	lines := bytes.Split(data, []byte{'\n'})
	for i, l := range lines {
		if len(l) > 0 && l[len(l)-1] == '\r' {
			lines[i] = l[:len(l)-1]
		}
	}
	return lines
}

// MatchGlobs reports whether repo-relative path p satisfies include and exclude glob filters.
func MatchGlobs(p string, includes, excludes []string) bool {
	if len(includes) > 0 {
		ok := false
		for _, g := range includes {
			if globMatches(g, p) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for _, g := range excludes {
		if globMatches(g, p) {
			return false
		}
	}
	return true
}

// MatchSparse reports whether repo-relative path p is allowed by sparse prefix patterns.
// Empty sparse slice or an empty-string root entry matches all paths.
func MatchSparse(p string, sparse []string) bool {
	if len(sparse) == 0 {
		return true
	}
	for _, s := range sparse {
		s = strings.Trim(s, "/")
		if s == "" || p == s || strings.HasPrefix(p, s+"/") {
			return true
		}
	}
	return false
}

// MatchPrefixes reports whether repo-relative path p is within at least one prefix.
func MatchPrefixes(p string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, pref := range prefixes {
		pref = strings.Trim(pref, "/")
		if pref == "" || p == pref || strings.HasPrefix(p, pref+"/") {
			return true
		}
	}
	return false
}

func globMatches(pattern, p string) bool {
	pattern = strings.TrimPrefix(pattern, "/")
	for _, expanded := range expandBraces(pattern) {
		if !strings.Contains(expanded, "/") {
			if ok, _ := path.Match(expanded, path.Base(p)); ok {
				return true
			}
		}
		if matchSegments(strings.Split(expanded, "/"), strings.Split(p, "/")) {
			return true
		}
	}
	return false
}

func matchSegments(pat, segs []string) bool {
	if len(pat) == 0 {
		return len(segs) == 0
	}
	if pat[0] == "**" {
		if matchSegments(pat[1:], segs) {
			return true
		}
		return len(segs) > 0 && matchSegments(pat, segs[1:])
	}
	if len(segs) == 0 {
		return false
	}
	ok, err := path.Match(pat[0], segs[0])
	if err != nil || !ok {
		return false
	}
	return matchSegments(pat[1:], segs[1:])
}

func expandBraces(s string) []string {
	open := strings.IndexByte(s, '{')
	if open < 0 {
		return []string{s}
	}
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				var out []string
				for _, alt := range splitAlts(s[open+1 : i]) {
					out = append(out, expandBraces(s[:open]+alt+s[i+1:])...)
				}
				return out
			}
		}
	}
	return []string{s}
}

func splitAlts(s string) []string {
	var out []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

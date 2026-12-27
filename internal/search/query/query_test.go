package query

import (
	"bytes"
	"testing"

	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/search/shard"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

func buildTestShard(t *testing.T, docs []shard.InputDoc) *shard.Reader {
	t.Helper()
	b := shard.NewBuilder()
	for _, d := range docs {
		b.Add(d)
	}
	var buf bytes.Buffer
	if _, _, _, err := b.Build(&buf); err != nil {
		t.Fatalf("Build: %v", err)
	}
	r, err := shard.OpenBytes(buf.Bytes())
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	return r
}

func TestZeroFalseNegativesProperty(t *testing.T) {
	corpus := []shard.InputDoc{
		{Path: "tools/acme/main.go", FileID: encoding.Hash([]byte("1")), Content: []byte("package main\nfunc ProvisionHost() {}\n")},
		{Path: "docs/firewall.md", FileID: encoding.Hash([]byte("2")), Content: []byte("connect to firewall.host.example.com:8472\n")},
		{Path: "apps/apollo/a.go", FileID: encoding.Hash([]byte("3")), Content: []byte("const x = \"a+b\"\nvar cfoo = 1\nvar aaaa = 2\n")},
		{Path: "apps/apollo/utf8.txt", FileID: encoding.Hash([]byte("4")), Content: []byte("café ProvisionHost résumé\n")},
		{Path: "apps/apollo/short.txt", FileID: encoding.Hash([]byte("5")), Content: []byte("ab\ncd\n")},
		{Path: "bootstrap/huge.txt", FileID: encoding.Hash([]byte("6")), ByteSize: shard.MaxIndexedFileBytes + 1},
		{Path: "bootstrap/bin.dat", FileID: encoding.Hash([]byte("7")), Content: []byte{0x00, 'P', 'r', 'o', 'v', 'i', 's', 'i', 'o', 'n', 'H', 'o', 's', 't'}},
		{Path: "bootstrap/noise.go", FileID: encoding.Hash([]byte("8")), Content: []byte("nothing relevant here whatsoever\n")},
	}
	r := buildTestShard(t, corpus)

	queries := []*searchpb.Query{
		{Pattern: "ProvisionHost"},
		{Pattern: "provisionhost", CaseInsensitive: true},
		{Pattern: `ProvisionHost|firewall\.host\.acme\.net`},
		{Pattern: `[a-c]foo`},
		{Pattern: `a{3}`},
		{Pattern: `a+b`, Literal: true},
		{Pattern: `a+b`, Syntax: searchpb.QuerySyntax_QUERY_SYNTAX_BRE},
		{Pattern: `ProvisionHost\|firewall\.host`, Syntax: searchpb.QuerySyntax_QUERY_SYNTAX_BRE},
		{Pattern: `café.*ProvisionHost`, CaseInsensitive: true},
		{Pattern: `ab`},
		{Pattern: `foo|x`},
		{Pattern: `.*`},
		{Pattern: `ProvisionHost`, WordRegexp: true},
	}

	for _, q := range queries {
		expr := ExtractTrigrams(q)
		candIDs := EvalShard(r, nil, expr, nil, false)
		candSet := make(map[string]bool, len(candIDs))
		for _, id := range candIDs {
			candSet[r.Path(id)] = true
		}

		// Oversized text file must ALWAYS appear in candidates.
		if !candSet["bootstrap/huge.txt"] {
			t.Errorf("query %q missed oversized file bootstrap/huge.txt", q.Pattern)
		}
		// Binary file must NOT appear when includeBinary == false.
		if candSet["bootstrap/bin.dat"] {
			t.Errorf("query %q unexpectedly included binary file bootstrap/bin.dat", q.Pattern)
		}

		// Every corpus text file that matches brute-force MUST appear in candSet (zero false negatives).
		m, err := CompileMatcher(q)
		if err != nil {
			t.Fatalf("CompileMatcher(%q): %v", q.Pattern, err)
		}
		for _, d := range corpus {
			if len(d.Content) == 0 || shard.LooksBinary(d.Content) {
				continue
			}
			_, cnt, _ := m.MatchBytes(d.Content, 0, 0, false)
			if cnt > 0 && !candSet[d.Path] {
				t.Errorf("FALSE NEGATIVE: query %q matched %s but EvalShard omitted it (expr=%+v)", q.Pattern, d.Path, expr)
			}
		}
	}

	// Verify pruning actually excludes unrelated bootstrap/noise.go for selective queries!
	sel := ExtractTrigrams(&searchpb.Query{Pattern: `ProvisionHost|firewall\.host\.acme\.net`})
	if sel.IsAll() {
		t.Fatal("expected selective trigram expression, got MatchAll")
	}
	cands := EvalShard(r, nil, sel, nil, false)
	for _, id := range cands {
		if r.Path(id) == "bootstrap/noise.go" {
			t.Fatal("selective query failed to prune bootstrap/noise.go")
		}
	}

	// BRE backreferences and PCRE2 lookarounds fail open to MatchAll.
	if !ExtractTrigrams(&searchpb.Query{Pattern: `\(foo\)\1`, Syntax: searchpb.QuerySyntax_QUERY_SYNTAX_BRE}).IsAll() {
		t.Fatal("BRE backreference did not fail open to MatchAll")
	}
	if !ExtractTrigrams(&searchpb.Query{Pattern: `foo(?=bar)`, Syntax: searchpb.QuerySyntax_QUERY_SYNTAX_PCRE2}).IsAll() {
		t.Fatal("PCRE2 lookahead did not fail open to MatchAll")
	}
}

func TestMatchBytesContextAndGlobs(t *testing.T) {
	m, err := CompileMatcher(&searchpb.Query{Pattern: "needle"})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("line1\nline2\nneedle one\nline4\nneedle two\nline6\nline7\n")
	lines, count, trunc := m.MatchBytes(data, 1, 10, false)
	if count != 2 || trunc {
		t.Fatalf("count=%d trunc=%v want 2,false", count, trunc)
	}
	// Context lines 2, 4, 6 with matches at 3 and 5 — line 4 emitted only once.
	wantNums := []uint32{2, 3, 4, 5, 6}
	if len(lines) != len(wantNums) {
		t.Fatalf("got %d lines, want %d", len(lines), len(wantNums))
	}
	for i, w := range wantNums {
		if lines[i].LineNumber != w {
			t.Fatalf("lines[%d].LineNumber = %d want %d", i, lines[i].LineNumber, w)
		}
	}

	if !MatchGlobs("tools/acme/main.go", []string{"*.go"}, nil) {
		t.Fatal("MatchGlobs *.go failed")
	}
	if MatchGlobs("tools/acme/main.go", []string{"*.{rs,py}"}, nil) {
		t.Fatal("MatchGlobs *.{rs,py} should not match .go")
	}
	if MatchGlobs("bootstrap/foo/a.go", []string{"**/*.go"}, []string{"bootstrap/**"}) {
		t.Fatal("MatchGlobs exclude bootstrap/** failed")
	}
}

func TestLineRegexpMultilineAndCandidateVerifier(t *testing.T) {
	m, err := CompileMatcher(&searchpb.Query{
		Pattern:    "target",
		LineRegexp: true,
	})
	if err != nil {
		t.Fatalf("CompileMatcher(LineRegexp): %v", err)
	}
	data := []byte("first line\ntarget\nlast line\n")
	lines, cnt, _ := m.MatchBytes(data, 0, 10, false)
	if cnt != 1 || len(lines) != 1 || lines[0].GetLineNumber() != 2 {
		t.Fatalf("LineRegexp MatchBytes = (%v, %d), want 1 match at line 2", lines, cnt)
	}

	v, ok := CompileCandidateVerifier(&searchpb.Query{
		Pattern:    "ProvisionHost",
		WordRegexp: true,
	})
	if !ok || v == nil {
		t.Fatal("expected candidate verifier for word-regexp pattern")
	}
	scattered := []byte("provision onhold inhost host\n")
	if v.MatchesBuffer(scattered) {
		t.Fatal("verifier should reject scattered-trigram false positive")
	}
	if !v.MatchesBuffer([]byte("func ProvisionHost() {}\n")) {
		t.Fatal("verifier missed real match")
	}

	if _, ok := CompileCandidateVerifier(&searchpb.Query{
		Pattern: "foo$",
		Syntax:  searchpb.QuerySyntax_QUERY_SYNTAX_ERE,
	}); ok {
		t.Fatal("expected verifier to decline $ anchor regex")
	}
	if _, ok := CompileCandidateVerifier(&searchpb.Query{
		Pattern: "foo(?=bar)",
		Syntax:  searchpb.QuerySyntax_QUERY_SYNTAX_PCRE2,
	}); ok {
		t.Fatal("expected verifier to decline PCRE2 regex")
	}
}

func TestAlternationBufferBranches(t *testing.T) {
	lit, err := CompileMatcher(&searchpb.Query{Pattern: `ProvisionHost`})
	if err != nil {
		t.Fatalf("CompileMatcher literal: %v", err)
	}
	if len(lit.litBranches) != 1 || len(lit.bufBranches) != 0 {
		t.Fatalf("literal branches = (%d, %d), want (1, 0)", len(lit.litBranches), len(lit.bufBranches))
	}

	alt, err := CompileMatcher(&searchpb.Query{Pattern: `ProvisionHost|firewall\.host\.acme\.net`})
	if err != nil {
		t.Fatalf("CompileMatcher alt: %v", err)
	}
	if len(alt.litBranches) != 2 || len(alt.bufBranches) != 0 {
		t.Fatalf("alt branches = (%d, %d), want (2, 0)", len(alt.litBranches), len(alt.bufBranches))
	}
	if alt.MatchesBuffer([]byte("provision host firewall host acme net\n")) {
		t.Fatal("alt should reject non-matching buffer")
	}
	if !alt.MatchesBuffer([]byte("call ProvisionHost()\n")) {
		t.Fatal("alt missed first branch")
	}
	if !alt.MatchesBuffer([]byte("host = firewall.host.acme.net\n")) {
		t.Fatal("alt missed second branch")
	}
	lines, cnt, _ := alt.MatchBytes([]byte("line1\nProvisionHost\nline3\nfirewall.host.acme.net\n"), 0, 10, false)
	if cnt != 2 || len(lines) != 2 || lines[0].GetLineNumber() != 2 || lines[1].GetLineNumber() != 4 {
		t.Fatalf("alt MatchBytes = (%v, %d), want lines 2 and 4", lines, cnt)
	}

	mixed, err := CompileMatcher(&searchpb.Query{Pattern: `ProvisionHost|firewall\.host\.[a-z]+`})
	if err != nil {
		t.Fatalf("CompileMatcher mixed: %v", err)
	}
	if len(mixed.litBranches) != 1 || len(mixed.bufBranches) != 1 {
		t.Fatalf("mixed branches = (%d, %d), want (1, 1)", len(mixed.litBranches), len(mixed.bufBranches))
	}
	if !mixed.MatchesBuffer([]byte("firewall.host.example\n")) || !mixed.MatchesBuffer([]byte("ProvisionHost\n")) {
		t.Fatal("mixed missed valid branch")
	}
	if mixed.MatchesBuffer([]byte("firewall.host.123\n")) {
		t.Fatal("mixed matched non-alpha suffix")
	}

	ci, err := CompileMatcher(&searchpb.Query{
		Pattern:         `ProvisionHost|firewall\.host\.acme\.net`,
		CaseInsensitive: true,
	})
	if err != nil {
		t.Fatalf("CompileMatcher case-insensitive: %v", err)
	}
	if len(ci.bufBranches) != 2 {
		t.Fatalf("case-insensitive branches = (%d, %d), want 2 bufBranches", len(ci.litBranches), len(ci.bufBranches))
	}
	if !ci.MatchesBuffer([]byte("provisionhost\n")) || !ci.MatchesBuffer([]byte("FIREWALL.HOST.ACME.NET\n")) {
		t.Fatal("case-insensitive alt missed match")
	}
	if ci.MatchesBuffer([]byte("other text\n")) {
		t.Fatal("case-insensitive alt matched unrelated text")
	}

	capAlt, err := CompileMatcher(&searchpb.Query{Pattern: `(ProvisionHost|firewall\.host\.acme\.net)`})
	if err != nil {
		t.Fatalf("CompileMatcher captured alt: %v", err)
	}
	if len(capAlt.litBranches) != 2 || len(capAlt.bufBranches) != 0 {
		t.Fatalf("captured alt branches = (%d, %d), want (2, 0)", len(capAlt.litBranches), len(capAlt.bufBranches))
	}
}

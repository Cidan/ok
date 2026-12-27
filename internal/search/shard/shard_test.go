package shard

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/secrets"
)

func TestShardRoundTripMmapAndClassification(t *testing.T) {
	b := NewBuilder()
	var fid1, fid2, fid3, fid4, fid5 [32]byte
	fid1[0], fid2[0], fid3[0], fid4[0], fid5[0] = 1, 2, 3, 4, 5

	ptr := secrets.Pointer(secrets.Digest{0xaa, 0xbb})
	b.Add(InputDoc{
		Path:    "tools/acme/main.go",
		FileID:  fid1,
		Content: []byte("package main\nfunc ProvisionHost() {}\n"),
	})
	b.Add(InputDoc{
		Path:    "docs/firewall.md",
		FileID:  fid2,
		Content: []byte("Endpoint: firewall.host.example.com\n"),
	})
	b.Add(InputDoc{
		Path:    "assets/logo.png",
		FileID:  fid3,
		Content: []byte{0x89, 'P', 'N', 'G', 0x00, 0x01, 0x02},
	})
	b.Add(InputDoc{
		Path:     "data/huge.txt",
		FileID:   fid4,
		ByteSize: MaxIndexedFileBytes + 1024,
	})
	b.Add(InputDoc{
		Path:    "secret/cloudflare/token",
		FileID:  fid5,
		Content: ptr,
	})

	var buf bytes.Buffer
	id, totalBytes, rawBytes, err := b.Build(&buf)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if totalBytes != int64(buf.Len()) {
		t.Fatalf("totalBytes=%d buf.Len=%d", totalBytes, buf.Len())
	}
	if rawBytes <= 0 {
		t.Fatalf("expected positive rawBytes, got %d", rawBytes)
	}

	p := filepath.Join(t.TempDir(), "test.shard")
	if err := os.WriteFile(p, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := Open(p)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer r.Close()

	if r.ID() != id {
		t.Fatalf("ID mismatch: got %x want %x", r.ID(), id)
	}
	if r.DocCount() != 5 {
		t.Fatalf("DocCount=%d want 5", r.DocCount())
	}

	// Sorted path lookup.
	acmeID, ok := r.LookupPath("tools/acme/main.go")
	if !ok {
		t.Fatal("LookupPath tools/acme/main.go failed")
	}
	if got, err := r.ReadContent(acmeID); err != nil || !bytes.Contains(got, []byte("ProvisionHost")) {
		t.Fatalf("ReadContent(tools/acme/main.go) = %q, %v", got, err)
	}

	// Case-folded content trigram matches "ProvisionHost" via lowercase "pro".
	pro := r.ContentPostings(PackTrigram('p', 'r', 'o'))
	if !reflect.DeepEqual(pro, []uint32{acmeID}) {
		t.Fatalf("ContentPostings(pro) = %v, want [%d]", pro, acmeID)
	}

	// Path trigram matches "docs/firewall.md".
	fwID, ok := r.LookupPath("docs/firewall.md")
	if !ok {
		t.Fatal("LookupPath docs/firewall.md failed")
	}
	if got := r.PathPostings(PackTrigram('f', 'i', 'r')); !reflect.DeepEqual(got, []uint32{fwID}) {
		t.Fatalf("PathPostings(fir) = %v, want [%d]", got, fwID)
	}

	// Secret pointer is excluded from content, path trigrams, and unindexed docs.
	secID, ok := r.LookupPath("secret/cloudflare/token")
	if !ok {
		t.Fatal("LookupPath secret/cloudflare/token failed")
	}
	if r.Flags(secID)&FlagSecretPointer == 0 {
		t.Fatalf("expected FlagSecretPointer on secret/cloudflare/token, flags=%v", r.Flags(secID))
	}
	if raw, err := r.ReadContent(secID); err != nil || len(raw) != 0 {
		t.Fatalf("expected empty content for secret pointer, got %q err=%v", raw, err)
	}
	if got := r.ContentPostings(PackTrigram('q', 'u', 'a')); len(got) != 0 {
		t.Fatalf("secret pointer content leaked into trigrams: %v", got)
	}

	// Oversized file is in UnindexedDocs(false); binary file is only in UnindexedDocs(true).
	hugeID, _ := r.LookupPath("data/huge.txt")
	binID, _ := r.LookupPath("assets/logo.png")
	if got := r.UnindexedDocs(false); !reflect.DeepEqual(got, []uint32{hugeID}) {
		t.Fatalf("UnindexedDocs(false) = %v, want [%d]", got, hugeID)
	}
	if got := r.UnindexedDocs(true); !reflect.DeepEqual(got, []uint32{binID, hugeID}) {
		t.Fatalf("UnindexedDocs(true) = %v, want [%d %d]", got, binID, hugeID)
	}

	// PrefixRange narrows strictly to matching prefixes.
	lo, hi := r.PrefixRange("tools/")
	if hi-lo != 1 || r.Path(lo) != "tools/acme/main.go" {
		t.Fatalf("PrefixRange(tools/) = [%d,%d)", lo, hi)
	}

	// Corrupt byte invalidates BLAKE3 digest.
	corrupt := append([]byte(nil), buf.Bytes()...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := OpenBytes(corrupt); err == nil {
		t.Fatal("expected error opening corrupt shard")
	}
}

func TestTombstonesAndCompaction(t *testing.T) {
	buildOne := func(docs ...InputDoc) *Reader {
		b := NewBuilder()
		for _, d := range docs {
			b.Add(d)
		}
		var buf bytes.Buffer
		if _, _, _, err := b.Build(&buf); err != nil {
			t.Fatal(err)
		}
		r, err := OpenBytes(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	r1 := buildOne(
		InputDoc{Path: "a.go", FileID: encoding.Hash([]byte("a1")), Content: []byte("alpha old")},
		InputDoc{Path: "b.go", FileID: encoding.Hash([]byte("b1")), Content: []byte("bravo keep")},
	)
	r2 := buildOne(
		InputDoc{Path: "a.go", FileID: encoding.Hash([]byte("a2")), Content: []byte("alpha new")},
		InputDoc{Path: "c.go", FileID: encoding.Hash([]byte("c1")), Content: []byte("charlie")},
	)

	tombs := make(Tombstones)
	aOld, _ := r1.LookupPath("a.go")
	tombs.Mark(r1.ID(), aOld)

	rawTombs, tombID := EncodeTombstones(tombs)
	if len(rawTombs) == 0 || tombID == (encoding.ID{}) {
		t.Fatal("expected non-empty encoded tombstones")
	}
	decoded, err := DecodeTombstones(rawTombs)
	if err != nil {
		t.Fatalf("DecodeTombstones: %v", err)
	}
	if !decoded[r1.ID()].IsDead(aOld) {
		t.Fatalf("decoded tombstone missing doc %d", aOld)
	}

	var merged bytes.Buffer
	_, _, _, docCount, err := Compact([]*Reader{r1, r2}, decoded, &merged)
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if docCount != 3 {
		t.Fatalf("docCount=%d want 3", docCount)
	}
	rm, err := OpenBytes(merged.Bytes())
	if err != nil {
		t.Fatalf("OpenBytes(merged): %v", err)
	}
	aNew, ok := rm.LookupPath("a.go")
	if !ok {
		t.Fatal("merged shard missing a.go")
	}
	if got, err := rm.ReadContent(aNew); err != nil || string(got) != "alpha new" {
		t.Fatalf("merged a.go = %q, %v", got, err)
	}
	if got := rm.ContentPostings(PackTrigram('o', 'l', 'd')); len(got) != 0 {
		t.Fatalf("dead content trigram survived compaction: %v", got)
	}
}

func TestV2Latin1AndOversizedBinaryClassification(t *testing.T) {
	b := NewBuilder()
	latin1 := []byte("Caf\xe9 author: M\xfcller\nProvisionHost()\n")
	b.Add(InputDoc{
		Path:     "legacy/acks.txt",
		FileID:   encoding.Hash(latin1),
		ByteSize: uint64(len(latin1)),
		Content:  latin1,
		Flags:    FlagUnindexed,
	})
	b.Add(InputDoc{
		Path:     "models/tree.glb",
		FileID:   encoding.Hash([]byte("glb")),
		ByteSize: MaxIndexedFileBytes + 4096,
		Flags:    FlagBinary,
	})
	b.Add(InputDoc{
		Path:     "logs/huge.txt",
		FileID:   encoding.Hash([]byte("huge")),
		ByteSize: MaxIndexedFileBytes + 8192,
		Flags:    FlagOversized,
	})

	var buf bytes.Buffer
	if _, _, _, err := b.Build(&buf); err != nil {
		t.Fatalf("Build: %v", err)
	}
	r, err := OpenBytes(buf.Bytes())
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	if r.Version() != Version {
		t.Fatalf("Version() = %d, want %d", r.Version(), Version)
	}

	latinID, ok := r.LookupPath("legacy/acks.txt")
	if !ok {
		t.Fatal("missing legacy/acks.txt")
	}
	if r.Flags(latinID)&FlagUnindexed != 0 {
		t.Fatalf("expected Latin-1 text to be indexed, flags=%v", r.Flags(latinID))
	}
	if got := r.ContentPostings(PackTrigram('p', 'r', 'o')); !reflect.DeepEqual(got, []uint32{latinID}) {
		t.Fatalf("ContentPostings(pro) = %v, want [%d]", got, latinID)
	}

	glbID, ok := r.LookupPath("models/tree.glb")
	if !ok {
		t.Fatal("missing models/tree.glb")
	}
	if r.Flags(glbID)&FlagBinary == 0 || r.Flags(glbID)&FlagOversized != 0 {
		t.Fatalf("oversized binary flags = %v, want FlagBinary without FlagOversized", r.Flags(glbID))
	}

	hugeID, ok := r.LookupPath("logs/huge.txt")
	if !ok {
		t.Fatal("missing logs/huge.txt")
	}
	if got := r.UnindexedDocs(false); !reflect.DeepEqual(got, []uint32{hugeID}) {
		t.Fatalf("UnindexedDocs(false) = %v, want [%d]", got, hugeID)
	}
	if got := r.UnindexedDocs(true); !reflect.DeepEqual(got, []uint32{hugeID, glbID}) {
		t.Fatalf("UnindexedDocs(true) = %v, want [%d %d]", got, hugeID, glbID)
	}
	if got := r.OversizedDocs(); !reflect.DeepEqual(got, []uint32{hugeID}) {
		t.Fatalf("OversizedDocs() = %v, want [%d]", got, hugeID)
	}
}

func TestReadFrameCacheSkipsLargeFrames(t *testing.T) {
	small := []byte("small file content\n")
	large := bytes.Repeat([]byte("abcd1234\n"), (maxCachedFrameBytes/9)+1024)
	if len(large) <= maxCachedFrameBytes {
		t.Fatalf("large fixture len %d <= maxCachedFrameBytes %d", len(large), maxCachedFrameBytes)
	}

	b := NewBuilder()
	b.Add(InputDoc{
		Path:     "small.txt",
		FileID:   encoding.Hash(small),
		ByteSize: uint64(len(small)),
		Content:  small,
	})
	b.Add(InputDoc{
		Path:     "large.txt",
		FileID:   encoding.Hash(large),
		ByteSize: uint64(len(large)),
		Content:  large,
	})

	var buf bytes.Buffer
	if _, _, _, err := b.Build(&buf); err != nil {
		t.Fatalf("Build: %v", err)
	}
	r, err := OpenBytes(buf.Bytes())
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}

	smallID, ok := r.LookupPath("small.txt")
	if !ok {
		t.Fatal("missing small.txt")
	}
	largeID, ok := r.LookupPath("large.txt")
	if !ok {
		t.Fatal("missing large.txt")
	}

	gotSmall, err := r.ReadContent(smallID)
	if err != nil || !bytes.Equal(gotSmall, small) {
		t.Fatalf("ReadContent(small): err=%v len=%d", err, len(gotSmall))
	}
	gotLarge, err := r.ReadContent(largeID)
	if err != nil || !bytes.Equal(gotLarge, large) {
		t.Fatalf("ReadContent(large): err=%v len=%d", err, len(gotLarge))
	}

	r.frameMu.Lock()
	cached := len(r.frameCache)
	var cachedIdx uint32
	if cached > 0 {
		cachedIdx = r.frameCache[0].idx
	}
	r.frameMu.Unlock()
	if cached != 1 || cachedIdx != r.Doc(smallID).FrameIdx {
		t.Fatalf("frameCache len=%d idx=%d, want 1 entry for small frame %d", cached, cachedIdx, r.Doc(smallID).FrameIdx)
	}
}

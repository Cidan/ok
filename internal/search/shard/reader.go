package shard

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"sync"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/unix"

	"github.com/Cidan/ok/internal/scm/encoding"
)

var shardDecoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))

const (
	frameCacheEntries   = 32
	maxCachedFrameBytes = 2 << 20
)

type cachedFrame struct {
	idx  uint32
	data []byte
}

// Reader provides zero-copy, concurrent read access over an immutable mmap'd or in-memory shard.
type Reader struct {
	id       encoding.ID
	version  uint8
	data     []byte
	mapped   bool
	docCount uint32

	docStrings     []byte
	docTable       []byte
	contentTrigram []byte
	pathTrigram    []byte
	oversizedBits  []byte
	binaryBits     []byte
	unindexedBits  []byte
	secretBits     []byte
	frameIndex     []byte
	frames         []byte

	frameMu    sync.Mutex
	frameCache []cachedFrame
}

// Open maps path read-only and verifies the shard header and trailing BLAKE3 digest.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := fi.Size()
	if size < headerSize+digestSize {
		return nil, fmt.Errorf("%w: file too small (%d bytes)", errInvalidShard, size)
	}
	data, err := unix.Mmap(int(f.Fd()), 0, int(size), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("shard: mmap %s: %w", path, err)
	}
	r, err := parseReader(data, true)
	if err != nil {
		_ = unix.Munmap(data)
		return nil, err
	}
	return r, nil
}

// OpenBytes opens an in-memory shard slice and verifies its header and BLAKE3 digest.
func OpenBytes(data []byte) (*Reader, error) {
	return parseReader(data, false)
}

func parseReader(data []byte, mapped bool) (*Reader, error) {
	if len(data) < headerSize+digestSize {
		return nil, fmt.Errorf("%w: truncated (%d bytes)", errInvalidShard, len(data))
	}
	if string(data[0:8]) != Magic {
		return nil, fmt.Errorf("%w: bad magic %q", errInvalidShard, data[0:8])
	}
	if data[8] < MinSupportedVersion || data[8] > Version {
		return nil, fmt.Errorf("%w: unsupported version %d", errInvalidShard, data[8])
	}

	bodyLen := len(data) - digestSize
	wantDigest := data[bodyLen:]
	gotDigest := encoding.Hash(data[:bodyLen])
	if !bytes.Equal(wantDigest, gotDigest[:]) {
		return nil, errCorruptShard
	}

	docCount := binary.LittleEndian.Uint32(data[12:16])
	sliceSpan := func(pos int) ([]byte, error) {
		off := binary.LittleEndian.Uint64(data[pos : pos+8])
		length := binary.LittleEndian.Uint64(data[pos+8 : pos+16])
		if off > uint64(bodyLen) || length > uint64(bodyLen)-off {
			return nil, fmt.Errorf("%w: span at %d out of bounds", errInvalidShard, pos)
		}
		return data[off : off+length], nil
	}

	docStrings, err := sliceSpan(16)
	if err != nil {
		return nil, err
	}
	docTable, err := sliceSpan(32)
	if err != nil {
		return nil, err
	}
	if uint64(len(docTable)) != uint64(docCount)*docRecordSize {
		return nil, fmt.Errorf("%w: docTable len mismatch", errInvalidShard)
	}
	contentTrigram, err := sliceSpan(48)
	if err != nil {
		return nil, err
	}
	pathTrigram, err := sliceSpan(64)
	if err != nil {
		return nil, err
	}
	bitsets, err := sliceSpan(80)
	if err != nil {
		return nil, err
	}
	bitsetLen := (int(docCount) + 7) / 8
	if len(bitsets) != bitsetLen*4 {
		return nil, fmt.Errorf("%w: bitsets len mismatch", errInvalidShard)
	}
	frameIndex, err := sliceSpan(96)
	if err != nil {
		return nil, err
	}
	if len(frameIndex)%frameEntrySize != 0 {
		return nil, fmt.Errorf("%w: frameIndex len mismatch", errInvalidShard)
	}
	frames, err := sliceSpan(112)
	if err != nil {
		return nil, err
	}

	return &Reader{
		id:             encoding.Hash(data),
		version:        data[8],
		data:           data,
		mapped:         mapped,
		docCount:       docCount,
		docStrings:     docStrings,
		docTable:       docTable,
		contentTrigram: contentTrigram,
		pathTrigram:    pathTrigram,
		oversizedBits:  bitsets[0:bitsetLen],
		binaryBits:     bitsets[bitsetLen : bitsetLen*2],
		unindexedBits:  bitsets[bitsetLen*2 : bitsetLen*3],
		secretBits:     bitsets[bitsetLen*3 : bitsetLen*4],
		frameIndex:     frameIndex,
		frames:         frames,
	}, nil
}

// Version returns the on-disk shard format version (1 or 2).
func (r *Reader) Version() uint8 { return r.version }

// Close releases the underlying mmap mapping if opened via Open.
func (r *Reader) Close() error {
	if r.mapped && r.data != nil {
		err := unix.Munmap(r.data)
		r.data = nil
		r.mapped = false
		return err
	}
	return nil
}

// ID returns the 32-byte BLAKE3 digest of the entire shard file.
func (r *Reader) ID() encoding.ID { return r.id }

// DocCount returns the number of documents in this shard.
func (r *Reader) DocCount() uint32 { return r.docCount }

// ByteSize returns the total byte size of the shard.
func (r *Reader) ByteSize() int64 { return int64(len(r.data)) }

// Path returns the repo-relative path of docID without decoding the full DocMeta.
func (r *Reader) Path(docID uint32) string {
	rec := r.docTable[int(docID)*docRecordSize : (int(docID)+1)*docRecordSize]
	off := binary.LittleEndian.Uint32(rec[0:4])
	length := binary.LittleEndian.Uint32(rec[4:8])
	return string(r.docStrings[off : off+length])
}

// PathBytes returns a zero-copy slice of the repo-relative path of docID.
func (r *Reader) PathBytes(docID uint32) []byte {
	rec := r.docTable[int(docID)*docRecordSize : (int(docID)+1)*docRecordSize]
	off := binary.LittleEndian.Uint32(rec[0:4])
	length := binary.LittleEndian.Uint32(rec[4:8])
	return r.docStrings[off : off+length]
}

// Doc decodes the metadata record of docID.
func (r *Reader) Doc(docID uint32) DocMeta {
	rec := r.docTable[int(docID)*docRecordSize : (int(docID)+1)*docRecordSize]
	off := binary.LittleEndian.Uint32(rec[0:4])
	length := binary.LittleEndian.Uint32(rec[4:8])
	var fid [32]byte
	copy(fid[:], rec[8:40])
	return DocMeta{
		DocID:    docID,
		Path:     string(r.docStrings[off : off+length]),
		FileID:   fid,
		ByteSize: binary.LittleEndian.Uint64(rec[40:48]),
		FrameIdx: binary.LittleEndian.Uint32(rec[48:52]),
		FrameOff: binary.LittleEndian.Uint32(rec[52:56]),
		FrameLen: binary.LittleEndian.Uint32(rec[56:60]),
		Flags:    DocFlags(binary.LittleEndian.Uint32(rec[60:64])),
	}
}

// Flags returns the DocFlags of docID.
func (r *Reader) Flags(docID uint32) DocFlags {
	rec := r.docTable[int(docID)*docRecordSize : (int(docID)+1)*docRecordSize]
	return DocFlags(binary.LittleEndian.Uint32(rec[60:64]))
}

// LookupPath finds the docID for path using binary search over the sorted doc table.
func (r *Reader) LookupPath(path string) (uint32, bool) {
	target := []byte(path)
	n := int(r.docCount)
	idx := sort.Search(n, func(i int) bool {
		return bytes.Compare(r.PathBytes(uint32(i)), target) >= 0
	})
	if idx < n && bytes.Equal(r.PathBytes(uint32(idx)), target) {
		return uint32(idx), true
	}
	return 0, false
}

// PrefixRange returns the half-open docID range [start, end) of all documents whose path begins
// with prefix (or is equal to prefix when prefix does not end in '/').
func (r *Reader) PrefixRange(prefix string) (uint32, uint32) {
	if prefix == "" {
		return 0, r.docCount
	}
	n := int(r.docCount)
	pb := []byte(prefix)
	start := sort.Search(n, func(i int) bool {
		return bytes.Compare(r.PathBytes(uint32(i)), pb) >= 0
	})
	// Upper bound: increment the last byte < 0xff in prefix.
	end := n
	hi := make([]byte, len(pb))
	copy(hi, pb)
	foundHi := false
	for i := len(hi) - 1; i >= 0; i-- {
		if hi[i] < 0xff {
			hi[i]++
			hi = hi[:i+1]
			foundHi = true
			break
		}
	}
	if foundHi {
		end = sort.Search(n, func(i int) bool {
			return bytes.Compare(r.PathBytes(uint32(i)), hi) >= 0
		})
	}
	return uint32(start), uint32(end)
}

// ContentPostings returns the sorted docIDs containing content trigram tg.
func (r *Reader) ContentPostings(tg Trigram) []uint32 {
	return decodePostings(lookupPostingsRaw(r.contentTrigram, tg))
}

// ContentPostingsLen returns the encoded byte length of tg's content posting list (0 if absent)
// without decoding varints or touching posting payload pages.
func (r *Reader) ContentPostingsLen(tg Trigram) uint32 {
	return uint32(len(lookupPostingsRaw(r.contentTrigram, tg)))
}

// PathPostings returns the sorted docIDs whose path contains trigram tg.
func (r *Reader) PathPostings(tg Trigram) []uint32 {
	return decodePostings(lookupPostingsRaw(r.pathTrigram, tg))
}

func lookupPostingsRaw(sec []byte, tg Trigram) []byte {
	if len(sec) < 4 {
		return nil
	}
	count := int(binary.LittleEndian.Uint32(sec[0:4]))
	if count == 0 || 4+count*dirEntrySize > len(sec) {
		return nil
	}
	idx := sort.Search(count, func(i int) bool {
		got := Trigram(binary.LittleEndian.Uint32(sec[4+i*dirEntrySize : 4+i*dirEntrySize+4]))
		return got >= tg
	})
	if idx >= count {
		return nil
	}
	slot := sec[4+idx*dirEntrySize : 4+(idx+1)*dirEntrySize]
	if Trigram(binary.LittleEndian.Uint32(slot[0:4])) != tg {
		return nil
	}
	pOff := binary.LittleEndian.Uint64(slot[4:12])
	pLen := binary.LittleEndian.Uint32(slot[12:16])
	if pOff > uint64(len(sec)) || uint64(pLen) > uint64(len(sec))-pOff {
		return nil
	}
	return sec[pOff : pOff+uint64(pLen)]
}

func decodePostings(b []byte) []uint32 {
	if len(b) == 0 {
		return nil
	}
	out := make([]uint32, 0, len(b)/2+1)
	var prev uint32
	for len(b) > 0 {
		delta, n := binary.Uvarint(b)
		if n <= 0 {
			break
		}
		b = b[n:]
		id := uint32(delta)
		if len(out) > 0 {
			id += prev
		}
		prev = id
		out = append(out, id)
	}
	return out
}

// UnindexedDocs returns sorted docIDs marked unindexed, excluding secret pointers and optionally
// excluding binary files.
func (r *Reader) UnindexedDocs(includeBinary bool) []uint32 {
	return r.collectBitset(r.unindexedBits, includeBinary)
}

// OversizedDocs returns sorted docIDs of oversized text files (> MaxIndexedFileBytes).
func (r *Reader) OversizedDocs() []uint32 {
	var out []uint32
	for byteIdx, v := range r.oversizedBits {
		for v != 0 {
			bit := trailingZeros8(v)
			id := uint32(byteIdx*8 + bit)
			if id < r.docCount && !hasBit(r.secretBits, id) {
				out = append(out, id)
			}
			v &= v - 1
		}
	}
	return out
}

func (r *Reader) collectBitset(bits []byte, includeBinary bool) []uint32 {
	var out []uint32
	for byteIdx, v := range bits {
		if v == 0 {
			continue
		}
		// Mask out secret pointers unconditionally; mask out binary files unless requested.
		v &^= r.secretBits[byteIdx]
		if !includeBinary {
			v &^= r.binaryBits[byteIdx]
		}
		for v != 0 {
			bit := trailingZeros8(v)
			id := uint32(byteIdx*8 + bit)
			if id < r.docCount && r.Flags(id)&FlagSymlink == 0 {
				out = append(out, id)
			}
			v &= v - 1
		}
	}
	return out
}

func trailingZeros8(v byte) int {
	n := 0
	for v&1 == 0 {
		v >>= 1
		n++
	}
	return n
}

// ReadContent returns the uncompressed bytes of docID stored in the shard's zstd content frames.
// Returns (nil, nil) for files with no stored content (empty files, oversized, binary, symlinks,
// or secret pointers).
func (r *Reader) ReadContent(docID uint32) ([]byte, error) {
	meta := r.Doc(docID)
	if meta.FrameLen == 0 {
		return nil, nil
	}
	frame, err := r.readFrame(meta.FrameIdx)
	if err != nil {
		return nil, err
	}
	end := uint64(meta.FrameOff) + uint64(meta.FrameLen)
	if end > uint64(len(frame)) {
		return nil, fmt.Errorf("%w: doc %d frame slice out of bounds", errInvalidShard, docID)
	}
	return frame[meta.FrameOff:end], nil
}

func (r *Reader) readFrame(idx uint32) ([]byte, error) {
	r.frameMu.Lock()
	for i := len(r.frameCache) - 1; i >= 0; i-- {
		if r.frameCache[i].idx == idx {
			hit := r.frameCache[i].data
			r.frameMu.Unlock()
			return hit, nil
		}
	}
	r.frameMu.Unlock()

	numFrames := uint32(len(r.frameIndex) / frameEntrySize)
	if idx >= numFrames {
		return nil, fmt.Errorf("%w: frame index %d >= %d", errInvalidShard, idx, numFrames)
	}
	slot := r.frameIndex[int(idx)*frameEntrySize : (int(idx)+1)*frameEntrySize]
	off := binary.LittleEndian.Uint64(slot[0:8])
	compLen := binary.LittleEndian.Uint32(slot[8:12])
	rawLen := binary.LittleEndian.Uint32(slot[12:16])
	if off > uint64(len(r.frames)) || uint64(compLen) > uint64(len(r.frames))-off {
		return nil, fmt.Errorf("%w: frame %d out of bounds", errInvalidShard, idx)
	}
	raw, err := shardDecoder.DecodeAll(r.frames[off:off+uint64(compLen)], make([]byte, 0, rawLen))
	if err != nil {
		return nil, fmt.Errorf("shard: decode frame %d: %w", idx, err)
	}
	if uint32(len(raw)) != rawLen {
		return nil, fmt.Errorf("%w: frame %d raw length %d != %d", errInvalidShard, idx, len(raw), rawLen)
	}

	if len(raw) <= maxCachedFrameBytes {
		r.frameMu.Lock()
		exists := false
		for i := len(r.frameCache) - 1; i >= 0; i-- {
			if r.frameCache[i].idx == idx {
				exists = true
				break
			}
		}
		if !exists {
			if len(r.frameCache) >= frameCacheEntries {
				copy(r.frameCache, r.frameCache[1:])
				r.frameCache[len(r.frameCache)-1] = cachedFrame{idx: idx, data: raw}
			} else {
				r.frameCache = append(r.frameCache, cachedFrame{idx: idx, data: raw})
			}
		}
		r.frameMu.Unlock()
	}
	return raw, nil
}

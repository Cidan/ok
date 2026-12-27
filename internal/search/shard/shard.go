// Package shard implements the immutable, content-addressed trigram search shard format
// ("OKSRCH01" v1, //docs/ok search.md) and its tombstone and compaction primitives.
//
// Binary layout (little-endian throughout):
//
//	[0..128)                       Fixed 128-byte header
//	[docStringsOff..+len)          Concatenated UTF-8 repo-relative paths
//	[docTableOff..+len)            docCount * 64-byte fixed DocMeta records (sorted by Path)
//	[contentTrigramOff..+len)      Sorted trigram directory + delta-varint doc_id postings
//	[pathTrigramOff..+len)         Sorted trigram directory + delta-varint doc_id postings
//	[bitsetsOff..+len)             4 packed bitsets of ceil(docCount/8) bytes each:
//	                               oversized, binary, unindexed, secret_pointer
//	[frameIndexOff..+len)          frameCount * 16-byte (offset u64, compLen u32, rawLen u32)
//	[framesOff..+len)              Concatenated independently decodable zstd frames
//	[fileLen-32..fileLen)          32-byte BLAKE3-256 digest of file[0..fileLen-32]
package shard

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sort"

	"github.com/klauspost/compress/zstd"

	"github.com/Cidan/ok/internal/scm/encoding"
	"github.com/Cidan/ok/internal/secrets"
)

const (
	// Magic identifies an ok search shard file.
	Magic = "OKSRCH01"
	// MinSupportedVersion is the oldest shard format version Reader still opens.
	MinSupportedVersion = 1
	// Version is the current on-disk shard format version (v2 indexes all non-binary text files
	// including Latin-1/ISO-8859-1 bytes and classifies oversized binaries via head probing).
	Version = 2

	// MaxIndexedFileBytes is the largest text file whose content is trigram-indexed and stored
	// in shard content frames (64 MiB covers ok's 50 MiB tracked-file ceiling). Larger text
	// files are marked FlagOversized | FlagUnindexed so queries always include them as candidates.
	MaxIndexedFileBytes = 64 << 20

	// TargetFrameBytes is the target uncompressed size of each zstd content frame.
	TargetFrameBytes = 128 << 10

	// MaxShardRawBytes caps the raw text packed into a single shard so bootstrap and compaction
	// remain bounded in memory even on multi-million-file repositories.
	MaxShardRawBytes = 128 << 20

	// MaxShardDocs caps the document count of a single shard.
	MaxShardDocs = 200_000

	headerSize     = 128
	docRecordSize  = 64
	dirEntrySize   = 16
	frameEntrySize = 16
	digestSize     = 32

	binaryProbeBytes = 8192
)

// DocFlags records document classification stored in the document table and bitsets.
type DocFlags uint32

const (
	FlagBinary        DocFlags = 1 << 0
	FlagOversized     DocFlags = 1 << 1
	FlagSecretPointer DocFlags = 1 << 2
	FlagSymlink       DocFlags = 1 << 3
	FlagUnindexed     DocFlags = 1 << 4
)

// Trigram is a 3-byte ASCII-case-folded window packed as (b0<<16)|(b1<<8)|b2.
type Trigram uint32

// PackTrigram encodes three bytes (after ASCII case folding) into a Trigram.
func PackTrigram(b0, b1, b2 byte) Trigram {
	return Trigram(uint32(FoldASCII(b0))<<16 | uint32(FoldASCII(b1))<<8 | uint32(FoldASCII(b2)))
}

// FoldASCII lowercases ASCII A-Z and leaves all other bytes untouched.
func FoldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

// LooksBinary reports whether data contains a NUL byte in its first 8 KiB.
func LooksBinary(data []byte) bool {
	if len(data) > binaryProbeBytes {
		data = data[:binaryProbeBytes]
	}
	return bytes.IndexByte(data, 0) >= 0
}

// InputDoc is one file fed to Builder.Add.
type InputDoc struct {
	Path     string
	FileID   [32]byte
	ByteSize uint64
	// Content holds raw file bytes for indexable files (len <= MaxIndexedFileBytes and non-binary).
	// May be nil for oversized, binary, symlink, or secret pointer files.
	Content []byte
	Flags   DocFlags
}

// DocMeta is the decoded metadata of one document in a shard.
type DocMeta struct {
	DocID    uint32
	Path     string
	FileID   [32]byte
	ByteSize uint64
	FrameIdx uint32
	FrameOff uint32
	FrameLen uint32
	Flags    DocFlags
}

type frameEntry struct {
	offset  uint64
	compLen uint32
	rawLen  uint32
}

type pendingDoc struct {
	path     string
	fileID   [32]byte
	byteSize uint64
	flags    DocFlags
	content  []byte
}

// Builder accumulates documents and writes a single immutable shard.
type Builder struct {
	docs     []pendingDoc
	rawBytes int64
}

// NewBuilder creates an empty shard builder.
func NewBuilder() *Builder {
	return &Builder{}
}

// DocCount returns the number of documents currently buffered in the builder.
func (b *Builder) DocCount() int { return len(b.docs) }

// RawBytes returns the total raw content bytes buffered in the builder.
func (b *Builder) RawBytes() int64 { return b.rawBytes }

// Full reports whether the builder reached MaxShardDocs or MaxShardRawBytes.
func (b *Builder) Full() bool {
	return len(b.docs) >= MaxShardDocs || b.rawBytes >= MaxShardRawBytes
}

// Add appends one document to the builder, classifying binary, oversized, and secret pointer files
// automatically. All non-binary text files up to MaxIndexedFileBytes (including non-UTF-8 encodings
// such as Latin-1) are trigram-indexed over raw ASCII-case-folded bytes.
func (b *Builder) Add(in InputDoc) {
	flags := in.Flags
	content := in.Content
	size := in.ByteSize
	if size == 0 && len(content) > 0 {
		size = uint64(len(content))
	}

	if secrets.IsSecret(in.Path) && (flags&FlagSecretPointer != 0 || secrets.IsPointer(content)) {
		flags |= FlagSecretPointer | FlagUnindexed
		content = nil
	} else if flags&FlagSymlink != 0 {
		flags |= FlagUnindexed
		content = nil
	} else if flags&FlagBinary != 0 || LooksBinary(content) {
		flags = (flags &^ FlagOversized) | FlagBinary | FlagUnindexed
		content = nil
	} else if size > MaxIndexedFileBytes || flags&FlagOversized != 0 {
		flags |= FlagOversized | FlagUnindexed
		content = nil
	} else if uint64(len(content)) == size {
		flags &^= FlagUnindexed
	}

	b.rawBytes += int64(len(content))
	b.docs = append(b.docs, pendingDoc{
		path:     in.Path,
		fileID:   in.FileID,
		byteSize: size,
		flags:    flags,
		content:  content,
	})
}

var shardEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))

// Build encodes the accumulated documents into w, returning the shard's 32-byte BLAKE3 ID,
// total encoded byte length, and raw content bytes indexed. Documents are sorted by Path so
// Reader.LookupPath runs in O(log N).
func (b *Builder) Build(w io.Writer) (id encoding.ID, totalBytes int64, rawBytes int64, err error) {
	sort.Slice(b.docs, func(i, j int) bool {
		return b.docs[i].path < b.docs[j].path
	})
	// Deduplicate identical paths if any caller supplied duplicates (keep the last entry).
	if len(b.docs) > 1 {
		dst := 0
		for i := 1; i < len(b.docs); i++ {
			if b.docs[i].path == b.docs[dst].path {
				b.docs[dst] = b.docs[i]
			} else {
				dst++
				b.docs[dst] = b.docs[i]
			}
		}
		b.docs = b.docs[:dst+1]
	}

	docCount := uint32(len(b.docs))
	bitsetLen := (int(docCount) + 7) / 8
	oversizedBits := make([]byte, bitsetLen)
	binaryBits := make([]byte, bitsetLen)
	unindexedBits := make([]byte, bitsetLen)
	secretBits := make([]byte, bitsetLen)

	var docStrings bytes.Buffer
	docRecords := make([]byte, int(docCount)*docRecordSize)

	contentPostings := make(map[Trigram][]uint32)
	pathPostings := make(map[Trigram][]uint32)
	seen := make(map[Trigram]uint32, 4096)

	var framesBuf bytes.Buffer
	var frameEntries []frameEntry
	var curFrame bytes.Buffer

	flushFrame := func() {
		if curFrame.Len() == 0 {
			return
		}
		raw := curFrame.Bytes()
		comp := shardEncoder.EncodeAll(raw, nil)
		off := uint64(framesBuf.Len())
		framesBuf.Write(comp)
		frameEntries = append(frameEntries, frameEntry{
			offset:  off,
			compLen: uint32(len(comp)),
			rawLen:  uint32(len(raw)),
		})
		curFrame.Reset()
	}

	var totalRaw int64
	for i, d := range b.docs {
		docID := uint32(i)
		markID := docID + 1 // 1-based sentinel so zero value means unseen

		pathOff := uint32(docStrings.Len())
		docStrings.WriteString(d.path)
		pathLen := uint32(len(d.path))

		if d.flags&FlagOversized != 0 {
			setBit(oversizedBits, docID)
		}
		if d.flags&FlagBinary != 0 {
			setBit(binaryBits, docID)
		}
		if d.flags&FlagUnindexed != 0 {
			setBit(unindexedBits, docID)
		}
		if d.flags&FlagSecretPointer != 0 {
			setBit(secretBits, docID)
		}

		// Path trigrams (for all non-secret-pointer entries).
		if d.flags&FlagSecretPointer == 0 && len(d.path) >= 3 {
			pb := []byte(d.path)
			for k := 0; k+2 < len(pb); k++ {
				tg := PackTrigram(pb[k], pb[k+1], pb[k+2])
				if seen[tg] != markID {
					seen[tg] = markID
					pathPostings[tg] = append(pathPostings[tg], docID)
				}
			}
		}

		// Content trigrams and frame placement.
		var fIdx, fOff, fLen uint32
		if len(d.content) > 0 {
			totalRaw += int64(len(d.content))
			if curFrame.Len() > 0 && curFrame.Len()+len(d.content) > TargetFrameBytes {
				flushFrame()
			}
			fIdx = uint32(len(frameEntries))
			fOff = uint32(curFrame.Len())
			fLen = uint32(len(d.content))
			curFrame.Write(d.content)
			if curFrame.Len() >= TargetFrameBytes {
				flushFrame()
			}
		}
		if d.flags&FlagUnindexed == 0 && len(d.content) >= 3 {
			// Use a distinct mark sentinel space by clearing or using separate map for content.
			// Note: content trigrams are extracted into contentPostings; reusing `seen` after
			// flipping the high bit avoids allocating a second seen map.
			contentMark := markID | (1 << 31)
			c := d.content
			for k := 0; k+2 < len(c); k++ {
				tg := PackTrigram(c[k], c[k+1], c[k+2])
				if seen[tg] != contentMark {
					seen[tg] = contentMark
					contentPostings[tg] = append(contentPostings[tg], docID)
				}
			}
		}

		rec := docRecords[i*docRecordSize : (i+1)*docRecordSize]
		binary.LittleEndian.PutUint32(rec[0:4], pathOff)
		binary.LittleEndian.PutUint32(rec[4:8], pathLen)
		copy(rec[8:40], d.fileID[:])
		binary.LittleEndian.PutUint64(rec[40:48], d.byteSize)
		binary.LittleEndian.PutUint32(rec[48:52], fIdx)
		binary.LittleEndian.PutUint32(rec[52:56], fOff)
		binary.LittleEndian.PutUint32(rec[56:60], fLen)
		binary.LittleEndian.PutUint32(rec[60:64], uint32(d.flags))
	}
	flushFrame()

	contentSec := encodeTrigramSection(contentPostings)
	pathSec := encodeTrigramSection(pathPostings)

	bitsetsSec := make([]byte, 0, bitsetLen*4)
	bitsetsSec = append(bitsetsSec, oversizedBits...)
	bitsetsSec = append(bitsetsSec, binaryBits...)
	bitsetsSec = append(bitsetsSec, unindexedBits...)
	bitsetsSec = append(bitsetsSec, secretBits...)

	frameIndexSec := make([]byte, len(frameEntries)*frameEntrySize)
	for i, fe := range frameEntries {
		slot := frameIndexSec[i*frameEntrySize : (i+1)*frameEntrySize]
		binary.LittleEndian.PutUint64(slot[0:8], fe.offset)
		binary.LittleEndian.PutUint32(slot[8:12], fe.compLen)
		binary.LittleEndian.PutUint32(slot[12:16], fe.rawLen)
	}

	// Lay out section offsets sequentially after the 128-byte header.
	var hdr [headerSize]byte
	copy(hdr[0:8], Magic)
	hdr[8] = Version
	binary.LittleEndian.PutUint32(hdr[12:16], docCount)

	off := uint64(headerSize)
	writeSpan := func(pos int, n int) {
		binary.LittleEndian.PutUint64(hdr[pos:pos+8], off)
		binary.LittleEndian.PutUint64(hdr[pos+8:pos+16], uint64(n))
		off += uint64(n)
	}
	writeSpan(16, docStrings.Len())
	writeSpan(32, len(docRecords))
	writeSpan(48, len(contentSec))
	writeSpan(64, len(pathSec))
	writeSpan(80, len(bitsetsSec))
	writeSpan(96, len(frameIndexSec))
	writeSpan(112, framesBuf.Len())

	// Stream sections through BLAKE3 hasher and w simultaneously.
	var body bytes.Buffer
	body.Grow(int(off) + digestSize)
	body.Write(hdr[:])
	body.Write(docStrings.Bytes())
	body.Write(docRecords)
	body.Write(contentSec)
	body.Write(pathSec)
	body.Write(bitsetsSec)
	body.Write(frameIndexSec)
	body.Write(framesBuf.Bytes())

	digest := encoding.Hash(body.Bytes())
	body.Write(digest[:])
	finalID := encoding.Hash(body.Bytes())

	n, err := w.Write(body.Bytes())
	if err != nil {
		return encoding.ID{}, 0, 0, err
	}
	if n != body.Len() {
		return encoding.ID{}, 0, 0, io.ErrShortWrite
	}
	return finalID, int64(body.Len()), totalRaw, nil
}

// encodeTrigramSection writes:
//
//	[0..4)                          trigramCount u32
//	[4 .. 4 + count*16)             sorted (trigram u32, postingOff u64, postingLen u32)
//	[4 + count*16 ..)               concatenated delta-varint posting lists
//
// postingOff is relative to the start of the trigram section.
func encodeTrigramSection(m map[Trigram][]uint32) []byte {
	keys := make([]Trigram, 0, len(m))
	for tg := range m {
		keys = append(keys, tg)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	dirBytes := 4 + len(keys)*dirEntrySize
	var postings bytes.Buffer
	dir := make([]byte, dirBytes)
	binary.LittleEndian.PutUint32(dir[0:4], uint32(len(keys)))

	var varBuf [binary.MaxVarintLen32]byte
	for i, tg := range keys {
		list := m[tg]
		pOff := uint64(dirBytes + postings.Len())
		startLen := postings.Len()
		var prev uint32
		for j, id := range list {
			delta := id
			if j > 0 {
				delta = id - prev
			}
			prev = id
			n := binary.PutUvarint(varBuf[:], uint64(delta))
			postings.Write(varBuf[:n])
		}
		pLen := uint32(postings.Len() - startLen)
		slot := dir[4+i*dirEntrySize : 4+(i+1)*dirEntrySize]
		binary.LittleEndian.PutUint32(slot[0:4], uint32(tg))
		binary.LittleEndian.PutUint64(slot[4:12], pOff)
		binary.LittleEndian.PutUint32(slot[12:16], pLen)
	}

	out := make([]byte, len(dir)+postings.Len())
	copy(out, dir)
	copy(out[len(dir):], postings.Bytes())
	return out
}

func setBit(bits []byte, idx uint32) {
	bits[idx/8] |= 1 << (idx % 8)
}

func hasBit(bits []byte, idx uint32) bool {
	if int(idx/8) >= len(bits) {
		return false
	}
	return bits[idx/8]&(1<<(idx%8)) != 0
}

var (
	errInvalidShard = errors.New("shard: invalid format")
	errCorruptShard = errors.New("shard: digest mismatch")
)

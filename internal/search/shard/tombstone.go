package shard

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/Cidan/ok/internal/scm/encoding"
)

const (
	tombMagic   = "QUAYTOMB"
	tombVersion = 1
)

// DeadSet tracks tombstoned docIDs within a single shard via a compact bitset.
type DeadSet struct {
	bits  []byte
	count uint32
}

// NewDeadSet constructs a DeadSet from sorted or unsorted docIDs.
func NewDeadSet(ids []uint32) *DeadSet {
	if len(ids) == 0 {
		return &DeadSet{}
	}
	var maxID uint32
	for _, id := range ids {
		if id > maxID {
			maxID = id
		}
	}
	ds := &DeadSet{bits: make([]byte, int(maxID/8)+1)}
	for _, id := range ids {
		ds.Add(id)
	}
	return ds
}

// Add marks docID as dead.
func (d *DeadSet) Add(docID uint32) {
	need := int(docID/8) + 1
	if need > len(d.bits) {
		grow := make([]byte, need)
		copy(grow, d.bits)
		d.bits = grow
	}
	mask := byte(1 << (docID % 8))
	if d.bits[docID/8]&mask == 0 {
		d.bits[docID/8] |= mask
		d.count++
	}
}

// IsDead reports whether docID is tombstoned.
func (d *DeadSet) IsDead(docID uint32) bool {
	if d == nil {
		return false
	}
	return hasBit(d.bits, docID)
}

// Count returns the number of dead docIDs in this set.
func (d *DeadSet) Count() uint32 {
	if d == nil {
		return 0
	}
	return d.count
}

// SortedIDs returns all dead docIDs in ascending order.
func (d *DeadSet) SortedIDs() []uint32 {
	if d == nil || d.count == 0 {
		return nil
	}
	out := make([]uint32, 0, d.count)
	for byteIdx, v := range d.bits {
		for v != 0 {
			bit := trailingZeros8(v)
			out = append(out, uint32(byteIdx*8+bit))
			v &= v - 1
		}
	}
	return out
}

// Clone returns an independent copy of d.
func (d *DeadSet) Clone() *DeadSet {
	if d == nil {
		return &DeadSet{}
	}
	cp := make([]byte, len(d.bits))
	copy(cp, d.bits)
	return &DeadSet{bits: cp, count: d.count}
}

// Tombstones maps each shard ID to its DeadSet of replaced or deleted docIDs.
type Tombstones map[encoding.ID]*DeadSet

// Clone returns a deep copy of t.
func (t Tombstones) Clone() Tombstones {
	out := make(Tombstones, len(t))
	for k, v := range t {
		if v != nil && v.Count() > 0 {
			out[k] = v.Clone()
		}
	}
	return out
}

// Mark adds docID to shardID's DeadSet.
func (t Tombstones) Mark(shardID encoding.ID, docID uint32) {
	ds := t[shardID]
	if ds == nil {
		ds = &DeadSet{}
		t[shardID] = ds
	}
	ds.Add(docID)
}

// EncodeTombstones serializes tombstones into a deterministic zstd-compressed blob and returns
// the bytes along with their 32-byte BLAKE3 ID. Empty tombstones encode to (nil, zero ID).
func EncodeTombstones(t Tombstones) ([]byte, encoding.ID) {
	keys := make([]encoding.ID, 0, len(t))
	for id, ds := range t {
		if ds != nil && ds.Count() > 0 {
			keys = append(keys, id)
		}
	}
	if len(keys) == 0 {
		return nil, encoding.ID{}
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i][:], keys[j][:]) < 0
	})

	var raw bytes.Buffer
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(len(keys)))
	raw.Write(buf[:n])
	for _, id := range keys {
		raw.Write(id[:])
		ids := t[id].SortedIDs()
		n = binary.PutUvarint(buf[:], uint64(len(ids)))
		raw.Write(buf[:n])
		var prev uint32
		for i, docID := range ids {
			delta := docID
			if i > 0 {
				delta = docID - prev
			}
			prev = docID
			n = binary.PutUvarint(buf[:], uint64(delta))
			raw.Write(buf[:n])
		}
	}

	out := make([]byte, 0, len(tombMagic)+1+raw.Len())
	out = append(out, tombMagic...)
	out = append(out, tombVersion)
	out = shardEncoder.EncodeAll(raw.Bytes(), out)
	return out, encoding.Hash(out)
}

// DecodeTombstones decodes a tombstone blob produced by EncodeTombstones. Empty input yields an
// empty Tombstones map.
func DecodeTombstones(data []byte) (Tombstones, error) {
	if len(data) == 0 {
		return make(Tombstones), nil
	}
	if len(data) < len(tombMagic)+1 || string(data[:len(tombMagic)]) != tombMagic {
		return nil, errors.New("shard: invalid tombstone magic")
	}
	if data[len(tombMagic)] != tombVersion {
		return nil, fmt.Errorf("shard: unsupported tombstone version %d", data[len(tombMagic)])
	}
	raw, err := shardDecoder.DecodeAll(data[len(tombMagic)+1:], nil)
	if err != nil {
		return nil, fmt.Errorf("shard: decode tombstones: %w", err)
	}
	r := raw
	shardCount, n := binary.Uvarint(r)
	if n <= 0 {
		return nil, errors.New("shard: truncated tombstone count")
	}
	r = r[n:]
	out := make(Tombstones, shardCount)
	for i := uint64(0); i < shardCount; i++ {
		if len(r) < 32 {
			return nil, errors.New("shard: truncated tombstone shard ID")
		}
		var sid encoding.ID
		copy(sid[:], r[:32])
		r = r[32:]
		docCount, n := binary.Uvarint(r)
		if n <= 0 {
			return nil, errors.New("shard: truncated tombstone doc count")
		}
		r = r[n:]
		ids := make([]uint32, 0, docCount)
		var prev uint32
		for j := uint64(0); j < docCount; j++ {
			delta, n := binary.Uvarint(r)
			if n <= 0 {
				return nil, errors.New("shard: truncated tombstone doc ID")
			}
			r = r[n:]
			id := uint32(delta)
			if j > 0 {
				id += prev
			}
			prev = id
			ids = append(ids, id)
		}
		out[sid] = NewDeadSet(ids)
	}
	if len(r) != 0 {
		return nil, errors.New("shard: trailing bytes in tombstone blob")
	}
	return out, nil
}

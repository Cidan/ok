package shard

import (
	"io"

	"github.com/Cidan/ok/internal/scm/encoding"
)

// Compact merges all live (non-tombstoned) documents from readers (ordered oldest to newest so
// newer shards win if any path somehow appears twice) into a single fresh shard written to w.
// Returns (zero ID, 0, 0, nil) when no live documents survive.
func Compact(readers []*Reader, tombs Tombstones, w io.Writer) (id encoding.ID, totalBytes int64, rawBytes int64, docCount int, err error) {
	b := NewBuilder()
	for _, r := range readers {
		dead := tombs[r.ID()]
		n := r.DocCount()
		for docID := uint32(0); docID < n; docID++ {
			if dead.IsDead(docID) {
				continue
			}
			meta := r.Doc(docID)
			var content []byte
			if meta.FrameLen > 0 {
				raw, err := r.ReadContent(docID)
				if err != nil {
					return encoding.ID{}, 0, 0, 0, err
				}
				// Copy out of the reader's reusable frame slice before building the new shard.
				content = make([]byte, len(raw))
				copy(content, raw)
			}
			b.Add(InputDoc{
				Path:     meta.Path,
				FileID:   meta.FileID,
				ByteSize: meta.ByteSize,
				Content:  content,
				Flags:    meta.Flags,
			})
		}
	}
	if b.DocCount() == 0 {
		return encoding.ID{}, 0, 0, 0, nil
	}
	id, totalBytes, rawBytes, err = b.Build(w)
	if err != nil {
		return encoding.ID{}, 0, 0, 0, err
	}
	return id, totalBytes, rawBytes, b.DocCount(), nil
}

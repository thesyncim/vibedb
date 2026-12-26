package txnclock

import (
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ExternalHistory is bounded first-committer-wins history whose revisions are
// assigned by an external database-global sequencer. One history belongs to one
// table, so its keys need no table-name encoding.
//
// LastWrite supports coarse table dependencies. Floor marks exact point
// dependencies begun before a bounded-history reset as conflicting. Writes owns
// every retained key inside a pointer-free bytemap.Table arena and therefore
// never pins a caller's transaction arena or exposes key pointers to the GC.
type ExternalHistory struct {
	LastWrite uint64
	Floor     uint64
	Writes    *bytemap.Table[uint64]
}

// ConflictPoint reports whether key changed after begin, or whether this
// table's exact history overflowed after begin.
func (h *ExternalHistory) ConflictPoint(begin uint64, key string) bool {
	if h == nil {
		return false
	}
	if h.Floor != 0 && begin < h.Floor {
		return true
	}
	if h.Writes == nil {
		return false
	}
	rev, ok := h.Writes.Get(byteview.Bytes(key))
	return ok && rev > begin
}

// ConflictTable reports whether any key in the table changed after
// begin. It does not depend on exact key history and therefore cannot overflow.
func (h *ExternalHistory) ConflictTable(begin uint64) bool {
	return h != nil && h.LastWrite > begin
}

// RecordAt records keys at an externally assigned revision. oldest is the
// oldest currently active begin revision. Obsolete exact entries are rebuilt
// only when needed to avoid an overflow, keeping the common overwrite path
// constant-time while preserving the hard HistoryKeys bound.
func (h *ExternalHistory) RecordAt(revision, oldest uint64, keys []string) {
	h.recordAt(revision, oldest, keys, false)
}

// RecordUniqueAt is RecordAt for callers that guarantee keys has no duplicate
// elements. Transaction publication order already has that property, allowing
// history admission to remain linear in the published key count.
func (h *ExternalHistory) RecordUniqueAt(revision, oldest uint64, keys []string) {
	h.recordAt(revision, oldest, keys, true)
}

func (h *ExternalHistory) recordAt(
	revision, oldest uint64,
	keys []string,
	unique bool,
) {
	if h == nil || len(keys) == 0 {
		return
	}
	h.LastWrite = revision
	if h.Floor != 0 && oldest >= h.Floor {
		h.Floor = 0
	}

	if h.Writes == nil && len(keys) <= HistoryKeys {
		// Duplicates overwrite in place without increasing Len, so the table
		// always stays within HistoryKeys for both unique and non-unique inputs.
		writes := bytemap.NewTable[uint64](len(keys))
		for _, key := range keys {
			writes.Put(byteview.Bytes(key), revision)
		}
		h.Writes = writes
		return
	}
	var stackIdx [64]uint32
	var idxBuf []uint32
	if len(keys) <= len(stackIdx) {
		idxBuf = stackIdx[:0]
	} else {
		idxBuf = make([]uint32, 0, len(keys))
	}
	newIdx := collectNewExternalKeys(h.Writes, keys, unique, idxBuf)
	writesLen := 0
	if h.Writes != nil {
		writesLen = h.Writes.Len()
	}
	if writesLen+len(newIdx) > HistoryKeys {
		h.prune(oldest)
		newIdx = collectNewExternalKeys(h.Writes, keys, unique, newIdx[:0])
		writesLen = 0
		if h.Writes != nil {
			writesLen = h.Writes.Len()
		}
		if writesLen+len(newIdx) > HistoryKeys {
			h.Floor = revision
			h.Writes = nil
			return
		}
	}
	if h.Writes == nil {
		h.Writes = bytemap.NewTable[uint64](len(newIdx))
	} else if len(newIdx) != len(keys) {
		for _, key := range keys {
			if ptr, exists := h.Writes.GetPtr(byteview.Bytes(key)); exists {
				*ptr = revision
			}
		}
	}
	// bytemap.Table.Put copies each key into its single pointer-free byte arena.
	for _, i := range newIdx {
		h.Writes.Put(byteview.Bytes(keys[i]), revision)
	}
}

func (h *ExternalHistory) prune(oldest uint64) {
	if h.Writes == nil || h.Writes.Len() == 0 {
		h.Writes = nil
		return
	}
	remaining := 0
	h.Writes.Iterate(func(_ []byte, revision uint64) bool {
		if revision > oldest {
			remaining++
		}
		return true
	})
	if remaining == h.Writes.Len() {
		return
	}
	if remaining == 0 {
		h.Writes = nil
		return
	}
	writes := bytemap.NewTable[uint64](remaining)
	h.Writes.Iterate(func(key []byte, revision uint64) bool {
		if revision > oldest {
			writes.Put(key, revision)
		}
		return true
	})
	h.Writes = writes
}

func collectNewExternalKeys(
	writes *bytemap.Table[uint64],
	keys []string,
	unique bool,
	dst []uint32,
) []uint32 {
	idx := dst[:0]
	if !unique && len(keys) > 16 {
		seen := bytemap.NewSet(len(keys))
		for i, key := range keys {
			kb := byteview.Bytes(key)
			if writes != nil && writes.Has(kb) {
				continue
			}
			if !seen.Add(kb) {
				continue
			}
			idx = append(idx, uint32(i))
		}
		return idx
	}
	for i, key := range keys {
		if writes != nil && writes.Has(byteview.Bytes(key)) {
			continue
		}
		if !unique {
			duplicate := false
			for j := 0; j < i; j++ {
				if keys[j] == key {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
		}
		idx = append(idx, uint32(i))
	}
	return idx
}

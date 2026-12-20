package main

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// The first six binary-search levels recur across unrelated lanes. Keep
// their IDs, then read the last small interval with a single ReadAt.
// Both caches belong to one immutable open file and die on eviction.
const (
	archiveRecordBytes = int64(len(replicatedstate.SplitReceiptProof{}))
	receiptBlockRows   = 32
)

type receiptSearch struct {
	pivots [63][16]byte
	valid  uint64
	start  int64
	count  int64
	block  [receiptBlockRows * archiveRecordBytes]byte
}

func (h *receiptFile) lookup(q replicatedstate.SplitReceiptChallenge, dst *replicatedstate.SplitReceiptProof) (int64, bool) {
	if dst == nil || h.size <= 0 || h.size%archiveRecordBytes != 0 {
		return 0, false
	}
	if bytes.Equal(h.last[:16], q.Lane[:]) {
		// An ID is only a search key. Verify every challenge, including
		// retries with different command, manifest or binding digests.
		n, ok := q.Verify(&h.last)
		if ok {
			*dst = h.last
		}
		return n, ok
	}
	if h.size == archiveRecordBytes {
		n, ok := q.Lookup(h.File, h.size, dst)
		if ok {
			h.last = *dst
		}
		return n, ok
	}
	if h.index == nil {
		h.index = new(receiptSearch)
	}
	if !h.index.find(h, q.Lane, dst) {
		return 0, false
	}
	n, ok := q.Verify(dst)
	if ok {
		h.last = *dst
	}
	return n, ok
}

func (s *receiptSearch) find(h *receiptFile, lane [16]byte, dst *replicatedstate.SplitReceiptProof) bool {
	lo, hi := int64(0), h.size/archiveRecordBytes
	node := 1
	for hi-lo > receiptBlockRows {
		mid := lo + (hi-lo)/2
		cached := node <= len(s.pivots) && s.valid&(uint64(1)<<node) != 0
		var cmp int
		if cached {
			cmp = bytes.Compare(s.pivots[node-1][:], lane[:])
		}
		if !cached || cmp == 0 {
			if n, err := h.File.ReadAt(dst[:], mid*archiveRecordBytes); err != nil || n != len(dst) {
				return false
			}
			cmp = bytes.Compare(dst[:16], lane[:])
			if cmp == 0 {
				return true
			}
			if node <= len(s.pivots) {
				copy(s.pivots[node-1][:], dst[:16])
				s.valid |= uint64(1) << node
			}
		}
		if node <= len(s.pivots) {
			node *= 2
		}
		if cmp < 0 {
			lo = mid + 1
			node++
		} else {
			hi = mid
		}
	}
	if lo >= hi {
		return false
	}
	if s.count != hi-lo || s.start != lo {
		s.count = 0
		p := s.block[:(hi-lo)*archiveRecordBytes]
		if n, err := h.File.ReadAt(p, lo*archiveRecordBytes); err != nil || n != len(p) {
			return false
		}
		s.start, s.count = lo, hi-lo
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		p := s.block[(mid-s.start)*archiveRecordBytes:]
		switch bytes.Compare(p[:16], lane[:]) {
		case -1:
			lo = mid + 1
		case 1:
			hi = mid
		default:
			copy(dst[:], p[:archiveRecordBytes])
			return true
		}
	}
	return false
}

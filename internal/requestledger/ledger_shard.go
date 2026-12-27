package requestledger

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
)

type ledgerEntry struct {
	keyDigest     Digest
	requestDigest Digest
	status        EntryStatus
	outcome       Outcome
	affectedRows  int64
	result        []byte
	bytes         int64
	expiresAt     int64
	done          chan struct{}

	// Intrusive doubly-linked list links (1-based slab index; 0 means nil).
	prevPlusOne int32
	nextPlusOne int32
	slot        int32
}

type ledgerList struct {
	headPlusOne int32
	tailPlusOne int32
}

func (l *ledgerList) pushBack(slab []ledgerEntry, e *ledgerEntry) {
	idx := e.slot + 1
	e.prevPlusOne = l.tailPlusOne
	e.nextPlusOne = 0
	if l.tailPlusOne != 0 {
		slab[l.tailPlusOne-1].nextPlusOne = idx
	} else {
		l.headPlusOne = idx
	}
	l.tailPlusOne = idx
}

func (l *ledgerList) remove(slab []ledgerEntry, e *ledgerEntry) {
	idx := e.slot + 1
	if e.prevPlusOne != 0 {
		slab[e.prevPlusOne-1].nextPlusOne = e.nextPlusOne
	} else if l.headPlusOne == idx {
		l.headPlusOne = e.nextPlusOne
	}
	if e.nextPlusOne != 0 {
		slab[e.nextPlusOne-1].prevPlusOne = e.prevPlusOne
	} else if l.tailPlusOne == idx {
		l.tailPlusOne = e.prevPlusOne
	}
	e.prevPlusOne = 0
	e.nextPlusOne = 0
}

// touchCompleted moves a completed entry to the back of its LRU list. The tail
// already has the desired position, including in the single-entry case.
func (l *ledgerList) touchCompleted(slab []ledgerEntry, e *ledgerEntry) {
	if e.nextPlusOne == 0 || (e.status != EntryCommitted && e.status != EntryAborted) {
		return
	}
	if e.prevPlusOne != 0 {
		slab[e.prevPlusOne-1].nextPlusOne = e.nextPlusOne
	} else {
		l.headPlusOne = e.nextPlusOne
	}
	slab[e.nextPlusOne-1].prevPlusOne = e.prevPlusOne
	e.prevPlusOne = l.tailPlusOne
	e.nextPlusOne = 0
	l.tailPlusOne = e.slot + 1
	slab[e.prevPlusOne-1].nextPlusOne = l.tailPlusOne
}

type ledgerShard struct {
	mu         sync.Mutex
	slab       []ledgerEntry
	index      []int32 // 0 = empty, >0 = 1-based slab index; backward-shift delete
	indexLen   int
	freeHead   int32 // 0 = empty, >0 = 1-based slab index
	inFlight   ledgerList
	acked      ledgerList
	completed  ledgerList
	highwaters map[Digest]uint64
	quotaE     int64
	quotaB     int64

	// Single-writer counters updated under mu via Store(Load()+delta) so Stats
	// stays lock-free and hot paths avoid atomic RMW instructions and cross-core
	// cache-line bouncing.
	entries        atomic.Int64
	bytes          atomic.Int64
	inFlightCount  atomic.Int64
	committedCount atomic.Int64
	ackedCount     atomic.Int64
	hits           atomic.Uint64
	evictions      atomic.Uint64
	expirations    atomic.Uint64
	aborts         atomic.Uint64
	rejections     atomic.Uint64

	_ [ledgerCacheLine]byte
}

func addShardInt64(c *atomic.Int64, delta int64) {
	c.Store(c.Load() + delta)
}

func addShardUint64(c *atomic.Uint64, delta uint64) {
	c.Store(c.Load() + delta)
}

func digestHash(d Digest) uint64 {
	return binary.LittleEndian.Uint64(d[0:8])*0x9e3779b97f4a7c15 ^ binary.LittleEndian.Uint64(d[8:16])
}

// probe returns the bucket and its one-based slab index, or (-1, 0) on
// a miss. Probes wrap in the power-of-two table at the mask boundary.
func (s *ledgerShard) probe(key Digest) (int, int32) {
	mask := len(s.index) - 1
	if mask < 0 {
		return -1, 0
	}
	pos := int(digestHash(key)) & mask
	for {
		slot := s.index[pos]
		if slot == 0 {
			return -1, 0
		}
		if s.slab[slot-1].keyDigest == key {
			return pos, slot
		}
		pos = (pos + 1) & mask
	}
}

func (s *ledgerShard) find(key Digest) *ledgerEntry {
	_, slot := s.probe(key)
	if slot == 0 {
		return nil
	}
	return &s.slab[slot-1]
}

func insertLedgerSlot(index []int32, key Digest, slotPlusOne int32) {
	mask := len(index) - 1
	pos := int(digestHash(key)) & mask
	for index[pos] != 0 {
		pos = (pos + 1) & mask
	}
	index[pos] = slotPlusOne
}

func (s *ledgerShard) growIndex() {
	newCap := len(s.index) * 2
	if newCap == 0 {
		newCap = 16
	}
	newIdx := make([]int32, newCap)
	for _, slot := range s.index {
		if slot != 0 {
			insertLedgerSlot(newIdx, s.slab[slot-1].keyDigest, slot)
		}
	}
	s.index = newIdx
}

func (s *ledgerShard) indexInsert(e *ledgerEntry) {
	if (s.indexLen+1)*10 > len(s.index)*7 {
		s.growIndex()
	}
	insertLedgerSlot(s.index, e.keyDigest, e.slot+1)
	s.indexLen++
}

func (s *ledgerShard) indexDelete(key Digest) {
	pos, _ := s.probe(key)
	if pos < 0 {
		return
	}
	mask := len(s.index) - 1
	// Backward-shift deletion avoids tombstones permanently.
	empty := pos
	for {
		pos = (pos + 1) & mask
		v := s.index[pos]
		if v == 0 {
			s.index[empty] = 0
			s.indexLen--
			return
		}
		home := int(digestHash(s.slab[v-1].keyDigest)) & mask
		if (empty < pos && (home <= empty || home > pos)) ||
			(empty > pos && (home <= empty && home > pos)) {
			s.index[empty] = v
			empty = pos
		}
	}
}

func (s *ledgerShard) allocEntry() *ledgerEntry {
	if s.freeHead != 0 {
		idx := s.freeHead - 1
		e := &s.slab[idx]
		s.freeHead = e.nextPlusOne
		e.nextPlusOne = 0
		e.prevPlusOne = 0
		e.slot = idx
		return e
	}
	idx := int32(len(s.slab))
	s.slab = append(s.slab, ledgerEntry{slot: idx})
	return &s.slab[idx]
}

func (e *ledgerEntry) expired(now int64) bool {
	return e.expiresAt > 0 && now >= e.expiresAt
}

func (e *ledgerEntry) releaseResult() {
	if cap(e.result) > ledgerMaxRetainedResultCap {
		e.result = nil
	} else {
		e.result = e.result[:0]
	}
}

func (e *ledgerEntry) notifyWaiters() {
	if e.done != nil {
		close(e.done)
		e.done = nil
	}
}

func (s *ledgerShard) freeEntry(e *ledgerEntry) {
	e.releaseResult()
	e.keyDigest = Digest{}
	e.requestDigest = Digest{}
	e.status = EntryNotFound
	e.outcome = 0
	e.affectedRows = 0
	e.bytes = 0
	e.expiresAt = 0
	e.done = nil
	e.prevPlusOne = 0
	e.nextPlusOne = s.freeHead
	s.freeHead = e.slot + 1
}

func (e *ledgerEntry) snapshot() EntrySnapshot {
	return EntrySnapshot{
		KeyDigest:     e.keyDigest,
		RequestDigest: e.requestDigest,
		Status:        e.status,
		Outcome:       e.outcome,
		AffectedRows:  e.affectedRows,
		ResultBytes:   len(e.result),
		ExpiresAt:     e.expiresAt,
	}
}

package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"
)

var (
	// ErrMVCCInvalidConfig reports invalid MVCCDeltaRing configuration bounds.
	ErrMVCCInvalidConfig = errors.New("vibedb: mvcc delta ring invalid config")
	// ErrMVCCGenerationOrder reports a write whose generation regresses below the ring's latest generation.
	ErrMVCCGenerationOrder = errors.New("vibedb: mvcc delta ring generation order")
	// ErrMVCCSnapshotTooOld reports a read for a generation already reclaimed past the reader floor.
	ErrMVCCSnapshotTooOld = errors.New("vibedb: mvcc delta ring snapshot too old")
	// ErrMVCCRingFull reports that the bounded undo ring or delta arena cannot absorb a write without evicting pinned history.
	ErrMVCCRingFull = errors.New("vibedb: mvcc delta ring full")
	// ErrMVCCKeyCapacity reports that the bounded key table or key/row arena cannot hold another live key.
	ErrMVCCKeyCapacity = errors.New("vibedb: mvcc delta ring key capacity exceeded")
)

const (
	mvccDeltaInsert uint8 = iota + 1
	mvccDeltaDelete
	mvccDeltaSpanXOR
	mvccDeltaResizeDiff
	mvccDeltaFull
)

const (
	mvccSlotEmpty uint8 = iota
	mvccSlotLive
	mvccSlotTombstone
)

const (
	mvccDefaultMaxKeys    = 4096
	mvccDefaultMaxEntries = 4096
	mvccDefaultKeyArena   = 256 << 10
	mvccDefaultRowArena   = 2 << 20
	mvccDefaultDeltaArena = 512 << 10
	mvccSpanHeaderBytes   = 4
	mvccResizeHeaderBytes = 8
	mvccSpanGapMergeBytes = 4
	mvccMaxSpanOffset     = 0xffff
)

// MVCCDeltaRingConfig configures the fixed-size, pointer-free arenas of an MVCCDeltaRing.
// Zero fields fall back to conservative defaults.
type MVCCDeltaRingConfig struct {
	MaxKeys         int
	MaxEntries      int
	KeyArenaBytes   int
	RowArenaBytes   int
	DeltaArenaBytes int
}

// MVCCDeltaScratch holds caller-owned reusable storage for historical row reconstruction.
// Passing the same scratch across reads avoids heap allocations on the warm path.
type MVCCDeltaScratch struct {
	Buf []byte
}

// MVCCDeltaStats summarizes current occupancy and delta-encoding breakdown.
type MVCCDeltaStats struct {
	LiveKeys         int
	RetainedEntries  int
	RingCapacity     int
	DeltaBytes       uint64
	DeltaArenaCap    uint64
	RowBytes         uint64
	RowArenaCap      uint64
	KeyBytes         uint64
	KeyArenaCap      uint64
	ReclaimedEntries uint64
	ReclaimedGen     uint64
	LatestGen        uint64
	InsertCount      uint64
	DeleteCount      uint64
	SpanXORCount     uint64
	ResizeDiffCount  uint64
	FullCount        uint64
}

type mvccRingSlot struct {
	hash      uint64
	latestGen uint64
	headSeq   uint64 // 1-based newest undo entry sequence; 0 means none
	keyOff    uint32
	keyLen    uint32
	rowOff    uint32
	rowLen    uint32
	rowCap    uint32
	keyCap    uint32
	state     uint8
	present   bool
}

type mvccDeltaEntry struct {
	gen      uint64
	prevSeq  uint64 // 1-based previous undo entry for the same key; 0 means none
	keyHash  uint64
	deltaOff uint32
	deltaLen uint32
	slotIdx  uint32
	flags    uint16
	kind     uint8
	pad      uint8
}

type mvccFreeSpan struct {
	off uint32
	len uint32
}

// MVCCDeltaRing stores only the latest canonical row bytes per key in place plus
// a bounded FIFO ring of compact undo delta records (changed-span XOR for
// same-length updates, prefix/suffix diff for variable-length updates, and full
// preimage only for deletes or incompressible rewrites).
//
// Historical snapshot reads reconstruct any generation >= ReclaimedGen in
// reverse order directly into caller-owned MVCCDeltaScratch. Every write
// synchronously reclaims tail entries at or below minReaderGen so memory stays
// strictly bounded without background goroutines or vacuum passes.
//
// MVCCDeltaRing is safe for concurrent use by multiple readers and writers.
type MVCCDeltaRing struct {
	mu sync.RWMutex

	slots     []mvccRingSlot
	slotMask  uint64
	liveKeys  int
	occupied  int // live + tombstones
	maxKeys   int
	tombstone int

	keyArena []byte
	keyHead  uint32
	keyFree  []mvccFreeSpan
	keyBytes uint64

	rowArena []byte
	rowHead  uint32
	rowFree  []mvccFreeSpan
	rowBytes uint64

	entries   []mvccDeltaEntry
	entryMask uint64
	tailSeq   uint64 // 1-based oldest retained entry
	nextSeq   uint64 // 1-based next sequence to assign

	deltaArena []byte
	deltaTail  uint32
	deltaHead  uint32
	deltaBytes uint64

	latestGen    uint64
	reclaimedGen uint64
	reclaimedCnt uint64
	insertCnt    uint64
	deleteCnt    uint64
	spanXORCnt   uint64
	resizeCnt    uint64
	fullCnt      uint64

	// Reusable scratch owned by the writer lock to avoid per-write allocations.
	encScratch  []byte
	rehashSlots []mvccRingSlot
	rehashRemap []uint32
}

// NewMVCCDeltaRing allocates a bounded MVCCDeltaRing with fixed pointer-free arenas.
func NewMVCCDeltaRing(cfg MVCCDeltaRingConfig) (*MVCCDeltaRing, error) {
	if cfg.MaxKeys < 0 || cfg.MaxEntries < 0 ||
		cfg.KeyArenaBytes < 0 || cfg.RowArenaBytes < 0 || cfg.DeltaArenaBytes < 0 {
		return nil, ErrMVCCInvalidConfig
	}
	if cfg.MaxKeys == 0 {
		cfg.MaxKeys = mvccDefaultMaxKeys
	}
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = mvccDefaultMaxEntries
	}
	if cfg.KeyArenaBytes == 0 {
		cfg.KeyArenaBytes = mvccDefaultKeyArena
	}
	if cfg.RowArenaBytes == 0 {
		cfg.RowArenaBytes = mvccDefaultRowArena
	}
	if cfg.DeltaArenaBytes == 0 {
		cfg.DeltaArenaBytes = mvccDefaultDeltaArena
	}
	// Keep hash table load factor <= 0.5 at MaxKeys.
	tableCap := nextPow2Int(max(16, cfg.MaxKeys*2))
	entryCap := nextPow2Int(max(16, cfg.MaxEntries))
	if tableCap <= 0 || entryCap <= 0 ||
		uint64(cfg.KeyArenaBytes) > uint64(^uint32(0)) ||
		uint64(cfg.RowArenaBytes) > uint64(^uint32(0)) ||
		uint64(cfg.DeltaArenaBytes) > uint64(^uint32(0)) {
		return nil, ErrMVCCInvalidConfig
	}
	return &MVCCDeltaRing{
		slots:      make([]mvccRingSlot, tableCap),
		slotMask:   uint64(tableCap - 1),
		maxKeys:    cfg.MaxKeys,
		keyArena:   make([]byte, cfg.KeyArenaBytes),
		rowArena:   make([]byte, cfg.RowArenaBytes),
		entries:    make([]mvccDeltaEntry, entryCap),
		entryMask:  uint64(entryCap - 1),
		tailSeq:    1,
		nextSeq:    1,
		deltaArena: make([]byte, cfg.DeltaArenaBytes),
		encScratch: make([]byte, 0, min(cfg.DeltaArenaBytes, 4096)),
	}, nil
}

// Put writes value for key at gen and synchronously reclaims tail undo entries
// with entry.gen <= minReaderGen.
func (r *MVCCDeltaRing) Put(key, value []byte, gen, minReaderGen uint64) error {
	if len(key) == 0 || gen == 0 {
		return ErrMVCCInvalidConfig
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if gen < r.latestGen {
		return ErrMVCCGenerationOrder
	}
	r.reclaimLocked(minReaderGen)
	if r.nextSeq-r.tailSeq >= uint64(len(r.entries)) {
		return ErrMVCCRingFull
	}

	hash := hashMVCCKey(key)
	slotIdx, found := r.findSlotLocked(hash, key)
	if !found {
		if r.liveKeys >= r.maxKeys {
			return ErrMVCCKeyCapacity
		}
		keyOff, keyCap, ok := r.allocArena(len(key), r.keyArena, &r.keyHead, &r.keyFree)
		if !ok {
			return ErrMVCCKeyCapacity
		}
		rowOff, rowCap, ok := r.allocArena(len(value), r.rowArena, &r.rowHead, &r.rowFree)
		if !ok {
			r.freeArena(keyOff, keyCap, &r.keyHead, &r.keyFree)
			return ErrMVCCKeyCapacity
		}
		deltaOff, err := r.pushEntryLocked(gen, 0, hash, slotIdx, mvccDeltaInsert, nil)
		if err != nil {
			r.freeArena(rowOff, rowCap, &r.rowHead, &r.rowFree)
			r.freeArena(keyOff, keyCap, &r.keyHead, &r.keyFree)
			return err
		}
		_ = deltaOff
		copy(r.keyArena[keyOff:], key)
		copy(r.rowArena[rowOff:], value)
		r.keyBytes += uint64(keyCap)
		r.rowBytes += uint64(rowCap)
		if r.slots[slotIdx].state == mvccSlotTombstone {
			r.tombstone--
		} else {
			r.occupied++
		}
		r.slots[slotIdx] = mvccRingSlot{
			hash:      hash,
			latestGen: gen,
			headSeq:   r.nextSeq - 1,
			keyOff:    keyOff,
			keyLen:    uint32(len(key)),
			keyCap:    keyCap,
			rowOff:    rowOff,
			rowLen:    uint32(len(value)),
			rowCap:    rowCap,
			state:     mvccSlotLive,
			present:   true,
		}
		r.liveKeys++
		r.latestGen = gen
		r.insertCnt++
		if r.needsRehashLocked() {
			r.rehashLocked()
		}
		return nil
	}

	slot := &r.slots[slotIdx]
	if !slot.present {
		rowOff, rowCap, ok := r.allocArena(len(value), r.rowArena, &r.rowHead, &r.rowFree)
		if !ok {
			return ErrMVCCKeyCapacity
		}
		if _, err := r.pushEntryLocked(gen, slot.headSeq, hash, slotIdx, mvccDeltaInsert, nil); err != nil {
			r.freeArena(rowOff, rowCap, &r.rowHead, &r.rowFree)
			return err
		}
		copy(r.rowArena[rowOff:], value)
		slot.rowOff = rowOff
		slot.rowLen = uint32(len(value))
		slot.rowCap = rowCap
		slot.present = true
		slot.latestGen = gen
		slot.headSeq = r.nextSeq - 1
		r.rowBytes += uint64(rowCap)
		r.latestGen = gen
		r.insertCnt++
		return nil
	}

	oldRow := r.rowArena[slot.rowOff : slot.rowOff+slot.rowLen]
	kind, payload := r.encodeUpdateDeltaLocked(oldRow, value)

	// Allocate new row space only when the updated row exceeds the slot's existing capacity.
	needNewRow := uint32(len(value)) > slot.rowCap
	var newRowOff, newRowCap uint32
	if needNewRow {
		var ok bool
		newRowOff, newRowCap, ok = r.allocArena(len(value), r.rowArena, &r.rowHead, &r.rowFree)
		if !ok {
			return ErrMVCCKeyCapacity
		}
	}
	if _, err := r.pushEntryLocked(gen, slot.headSeq, hash, slotIdx, kind, payload); err != nil {
		if needNewRow {
			r.freeArena(newRowOff, newRowCap, &r.rowHead, &r.rowFree)
		}
		return err
	}
	if needNewRow {
		r.freeArena(slot.rowOff, slot.rowCap, &r.rowHead, &r.rowFree)
		r.rowBytes = r.rowBytes - uint64(slot.rowCap) + uint64(newRowCap)
		slot.rowOff = newRowOff
		slot.rowCap = newRowCap
	}
	copy(r.rowArena[slot.rowOff:], value)
	slot.rowLen = uint32(len(value))
	slot.latestGen = gen
	slot.headSeq = r.nextSeq - 1
	r.latestGen = gen
	switch kind {
	case mvccDeltaSpanXOR:
		r.spanXORCnt++
	case mvccDeltaResizeDiff:
		r.resizeCnt++
	default:
		r.fullCnt++
	}
	return nil
}

// Delete removes key at gen (if currently present) and synchronously reclaims
// tail undo entries with entry.gen <= minReaderGen.
func (r *MVCCDeltaRing) Delete(key []byte, gen, minReaderGen uint64) (bool, error) {
	if len(key) == 0 || gen == 0 {
		return false, ErrMVCCInvalidConfig
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if gen < r.latestGen {
		return false, ErrMVCCGenerationOrder
	}
	r.reclaimLocked(minReaderGen)
	hash := hashMVCCKey(key)
	slotIdx, found := r.findSlotLocked(hash, key)
	if !found || !r.slots[slotIdx].present {
		return false, nil
	}
	if r.nextSeq-r.tailSeq >= uint64(len(r.entries)) {
		return false, ErrMVCCRingFull
	}
	slot := &r.slots[slotIdx]
	oldRow := r.rowArena[slot.rowOff : slot.rowOff+slot.rowLen]
	if _, err := r.pushEntryLocked(gen, slot.headSeq, hash, slotIdx, mvccDeltaDelete, oldRow); err != nil {
		return false, err
	}
	r.freeArena(slot.rowOff, slot.rowCap, &r.rowHead, &r.rowFree)
	r.rowBytes -= uint64(slot.rowCap)
	slot.rowOff = 0
	slot.rowLen = 0
	slot.rowCap = 0
	slot.present = false
	slot.latestGen = gen
	slot.headSeq = r.nextSeq - 1
	r.latestGen = gen
	r.deleteCnt++
	return true, nil
}

// GetAt reconstructs the exact row bytes visible for key at targetGen into
// scratch.Buf and returns a slice backed by scratch.Buf.
func (r *MVCCDeltaRing) GetAt(key []byte, targetGen uint64, scratch *MVCCDeltaScratch) ([]byte, bool, error) {
	if len(key) == 0 || scratch == nil {
		return nil, false, ErrMVCCInvalidConfig
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	if targetGen < r.reclaimedGen {
		return nil, false, ErrMVCCSnapshotTooOld
	}
	hash := hashMVCCKey(key)
	slotIdx, found := r.findSlotLocked(hash, key)
	if !found {
		return scratch.Buf[:0], false, nil
	}
	slot := &r.slots[slotIdx]
	present := slot.present
	if present {
		scratch.Buf = append(scratch.Buf[:0], r.rowArena[slot.rowOff:slot.rowOff+slot.rowLen]...)
	} else {
		scratch.Buf = scratch.Buf[:0]
	}
	if slot.latestGen <= targetGen {
		return scratch.Buf, present, nil
	}

	seq := slot.headSeq
	for seq != 0 && seq >= r.tailSeq {
		entry := &r.entries[(seq-1)&r.entryMask]
		if entry.gen <= targetGen {
			break
		}
		payload := r.deltaArena[entry.deltaOff : entry.deltaOff+entry.deltaLen]
		switch entry.kind {
		case mvccDeltaInsert:
			present = false
			scratch.Buf = scratch.Buf[:0]
		case mvccDeltaDelete, mvccDeltaFull:
			present = true
			scratch.Buf = append(scratch.Buf[:0], payload...)
		case mvccDeltaSpanXOR:
			if !applySpanXOR(scratch.Buf, payload) {
				return nil, false, ErrMVCCInvalidConfig
			}
		case mvccDeltaResizeDiff:
			var ok bool
			scratch.Buf, ok = applyResizeDiff(scratch.Buf, payload)
			if !ok {
				return nil, false, ErrMVCCInvalidConfig
			}
		}
		seq = entry.prevSeq
	}
	return scratch.Buf, present, nil
}

// Reclaim synchronously drops all tail undo records with entry.gen <= minReaderGen
// and frees any deleted key slots whose undo chain is now empty.
func (r *MVCCDeltaRing) Reclaim(minReaderGen uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reclaimLocked(minReaderGen)
}

// Stats returns a point-in-time snapshot of ring occupancy and encoding counters.
func (r *MVCCDeltaRing) Stats() MVCCDeltaStats {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return MVCCDeltaStats{
		LiveKeys:         r.liveKeys,
		RetainedEntries:  int(r.nextSeq - r.tailSeq),
		RingCapacity:     len(r.entries),
		DeltaBytes:       r.deltaBytes,
		DeltaArenaCap:    uint64(len(r.deltaArena)),
		RowBytes:         r.rowBytes,
		RowArenaCap:      uint64(len(r.rowArena)),
		KeyBytes:         r.keyBytes,
		KeyArenaCap:      uint64(len(r.keyArena)),
		ReclaimedEntries: r.reclaimedCnt,
		ReclaimedGen:     r.reclaimedGen,
		LatestGen:        r.latestGen,
		InsertCount:      r.insertCnt,
		DeleteCount:      r.deleteCnt,
		SpanXORCount:     r.spanXORCnt,
		ResizeDiffCount:  r.resizeCnt,
		FullCount:        r.fullCnt,
	}
}

func (r *MVCCDeltaRing) reclaimLocked(minReaderGen uint64) int {
	reclaimed := 0
	for r.tailSeq < r.nextSeq {
		seq := r.tailSeq
		entry := &r.entries[(seq-1)&r.entryMask]
		if entry.gen > minReaderGen {
			break
		}
		if entry.deltaLen > 0 {
			r.deltaTail = entry.deltaOff + entry.deltaLen
			r.deltaBytes -= uint64(entry.deltaLen)
		}
		if entry.gen > r.reclaimedGen {
			r.reclaimedGen = entry.gen
		}
		slot := &r.slots[entry.slotIdx]
		if slot.state == mvccSlotLive && slot.headSeq == seq {
			slot.headSeq = 0
			if !slot.present {
				r.freeArena(slot.keyOff, slot.keyCap, &r.keyHead, &r.keyFree)
				r.keyBytes -= uint64(slot.keyCap)
				*slot = mvccRingSlot{state: mvccSlotTombstone}
				r.liveKeys--
				r.tombstone++
			}
		}
		*entry = mvccDeltaEntry{}
		r.tailSeq++
		r.reclaimedCnt++
		reclaimed++
	}
	if r.tailSeq == r.nextSeq || r.deltaBytes == 0 {
		r.deltaTail = 0
		r.deltaHead = 0
	}
	if reclaimed > 0 && r.needsRehashLocked() {
		r.rehashLocked()
	}
	return reclaimed
}

func (r *MVCCDeltaRing) pushEntryLocked(
	gen, prevSeq, keyHash uint64,
	slotIdx uint32,
	kind uint8,
	payload []byte,
) (uint32, error) {
	if r.nextSeq-r.tailSeq >= uint64(len(r.entries)) {
		return 0, ErrMVCCRingFull
	}
	var deltaOff uint32
	deltaLen := uint32(len(payload))
	if deltaLen > 0 {
		off, ok := r.allocDeltaLocked(deltaLen)
		if !ok {
			return 0, ErrMVCCRingFull
		}
		copy(r.deltaArena[off:off+deltaLen], payload)
		deltaOff = off
		r.deltaBytes += uint64(deltaLen)
	}
	seq := r.nextSeq
	r.entries[(seq-1)&r.entryMask] = mvccDeltaEntry{
		gen:      gen,
		prevSeq:  prevSeq,
		keyHash:  keyHash,
		deltaOff: deltaOff,
		deltaLen: deltaLen,
		slotIdx:  slotIdx,
		kind:     kind,
	}
	r.nextSeq++
	return deltaOff, nil
}

func (r *MVCCDeltaRing) allocDeltaLocked(n uint32) (uint32, bool) {
	arenaCap := uint32(len(r.deltaArena))
	if n > arenaCap {
		return 0, false
	}
	if r.deltaBytes == 0 {
		r.deltaHead = n
		r.deltaTail = 0
		return 0, true
	}
	if r.deltaHead >= r.deltaTail {
		if arenaCap-r.deltaHead >= n {
			off := r.deltaHead
			r.deltaHead += n
			return off, true
		}
		if r.deltaTail > n {
			r.deltaHead = n
			return 0, true
		}
		return 0, false
	}
	if r.deltaTail-r.deltaHead > n {
		off := r.deltaHead
		r.deltaHead += n
		return off, true
	}
	return 0, false
}

func (r *MVCCDeltaRing) encodeUpdateDeltaLocked(oldRow, newRow []byte) (uint8, []byte) {
	if len(oldRow) == len(newRow) && len(oldRow) <= mvccMaxSpanOffset {
		encoded, ok := encodeSpanXOR(r.encScratch[:0], oldRow, newRow)
		r.encScratch = encoded
		if ok && len(encoded) < len(oldRow) {
			return mvccDeltaSpanXOR, encoded
		}
		return mvccDeltaFull, oldRow
	}
	encoded, ok := encodeResizeDiff(r.encScratch[:0], oldRow, newRow)
	r.encScratch = encoded
	if ok && len(encoded) < len(oldRow) {
		return mvccDeltaResizeDiff, encoded
	}
	return mvccDeltaFull, oldRow
}

func (r *MVCCDeltaRing) findSlotLocked(hash uint64, key []byte) (uint32, bool) {
	idx := hash & r.slotMask
	firstTombstone := uint32(0)
	hasTombstone := false
	for {
		slot := &r.slots[idx]
		switch slot.state {
		case mvccSlotEmpty:
			if hasTombstone {
				return firstTombstone, false
			}
			return uint32(idx), false
		case mvccSlotTombstone:
			if !hasTombstone {
				firstTombstone = uint32(idx)
				hasTombstone = true
			}
		case mvccSlotLive:
			if slot.hash == hash && slot.keyLen == uint32(len(key)) &&
				bytes.Equal(r.keyArena[slot.keyOff:slot.keyOff+slot.keyLen], key) {
				return uint32(idx), true
			}
		}
		idx = (idx + 1) & r.slotMask
	}
}

func (r *MVCCDeltaRing) needsRehashLocked() bool {
	return r.tombstone > 0 && (r.tombstone >= len(r.slots)/4 || r.occupied >= len(r.slots)*3/4)
}

func (r *MVCCDeltaRing) rehashLocked() {
	n := len(r.slots)
	if cap(r.rehashSlots) < n {
		r.rehashSlots = make([]mvccRingSlot, n)
	} else {
		r.rehashSlots = r.rehashSlots[:n]
		clear(r.rehashSlots)
	}
	if cap(r.rehashRemap) < n {
		r.rehashRemap = make([]uint32, n)
	} else {
		r.rehashRemap = r.rehashRemap[:n]
	}
	dst := r.rehashSlots
	remap := r.rehashRemap
	mask := r.slotMask
	for oldIdx := range r.slots {
		slot := r.slots[oldIdx]
		if slot.state != mvccSlotLive {
			continue
		}
		newIdx := slot.hash & mask
		for dst[newIdx].state == mvccSlotLive {
			newIdx = (newIdx + 1) & mask
		}
		dst[newIdx] = slot
		remap[oldIdx] = uint32(newIdx)
	}
	r.slots, r.rehashSlots = dst, r.slots
	r.occupied = r.liveKeys
	r.tombstone = 0
	for seq := r.tailSeq; seq < r.nextSeq; seq++ {
		e := &r.entries[(seq-1)&r.entryMask]
		e.slotIdx = remap[e.slotIdx]
	}
}

func (r *MVCCDeltaRing) allocArena(need int, arena []byte, head *uint32, free *[]mvccFreeSpan) (uint32, uint32, bool) {
	if need == 0 {
		return 0, 0, true
	}
	uNeed := uint32(need)
	// First-fit scan over coalesced free spans.
	best := -1
	for i := range *free {
		sp := (*free)[i]
		if sp.len >= uNeed && (best < 0 || sp.len < (*free)[best].len) {
			best = i
			if sp.len == uNeed {
				break
			}
		}
	}
	if best >= 0 {
		sp := (*free)[best]
		off := sp.off
		if sp.len == uNeed {
			copy((*free)[best:], (*free)[best+1:])
			*free = (*free)[:len(*free)-1]
			return off, uNeed, true
		}
		// Avoid leaving tiny unusable slivers.
		if sp.len-uNeed < 16 {
			copy((*free)[best:], (*free)[best+1:])
			*free = (*free)[:len(*free)-1]
			return off, sp.len, true
		}
		(*free)[best].off += uNeed
		(*free)[best].len -= uNeed
		return off, uNeed, true
	}
	if uint64(*head)+uint64(uNeed) > uint64(len(arena)) {
		return 0, 0, false
	}
	off := *head
	*head += uNeed
	return off, uNeed, true
}

func (r *MVCCDeltaRing) freeArena(off, size uint32, head *uint32, free *[]mvccFreeSpan) {
	if size == 0 {
		return
	}
	// Fast path: roll back bump pointer directly when freeing the tail block.
	if off+size == *head {
		*head = off
		for len(*free) > 0 {
			last := (*free)[len(*free)-1]
			if last.off+last.len != *head {
				break
			}
			*head = last.off
			*free = (*free)[:len(*free)-1]
		}
		return
	}
	// Keep free spans sorted by offset so adjacent blocks coalesce immediately.
	list := *free
	lo, hi := 0, len(list)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if list[mid].off < off {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	mergedPrev := lo > 0 && list[lo-1].off+list[lo-1].len == off
	mergedNext := lo < len(list) && off+size == list[lo].off
	switch {
	case mergedPrev && mergedNext:
		list[lo-1].len += size + list[lo].len
		copy(list[lo:], list[lo+1:])
		list = list[:len(list)-1]
	case mergedPrev:
		list[lo-1].len += size
	case mergedNext:
		list[lo].off = off
		list[lo].len += size
	default:
		list = append(list, mvccFreeSpan{})
		copy(list[lo+1:], list[lo:])
		list[lo] = mvccFreeSpan{off: off, len: size}
	}
	*free = list
}

func encodeSpanXOR(dst, oldRow, newRow []byte) ([]byte, bool) {
	n := len(oldRow)
	dst = dst[:0]
	i := 0
	for i < n {
		// Skip matching 8-byte words quickly.
		for i+8 <= n {
			ow := binary.LittleEndian.Uint64(oldRow[i:])
			nw := binary.LittleEndian.Uint64(newRow[i:])
			if ow != nw {
				i += bits.TrailingZeros64(ow^nw) >> 3
				break
			}
			i += 8
		}
		for i < n && oldRow[i] == newRow[i] {
			i++
		}
		if i >= n {
			break
		}
		start := i
		sameRun := 0
		end := i
		for i < n {
			if oldRow[i] != newRow[i] {
				end = i + 1
				sameRun = 0
				i++
				continue
			}
			sameRun++
			if sameRun > mvccSpanGapMergeBytes {
				break
			}
			i++
		}
		spanLen := end - start
		if len(dst)+mvccSpanHeaderBytes+spanLen >= n {
			return dst[:0], false
		}
		var hdr [mvccSpanHeaderBytes]byte
		binary.LittleEndian.PutUint16(hdr[0:2], uint16(start))
		binary.LittleEndian.PutUint16(hdr[2:4], uint16(spanLen))
		dst = append(dst, hdr[:]...)
		for k := start; k < end; k++ {
			dst = append(dst, oldRow[k]^newRow[k])
		}
	}
	return dst, true
}

func applySpanXOR(row, payload []byte) bool {
	pos := 0
	for pos < len(payload) {
		if pos+mvccSpanHeaderBytes > len(payload) {
			return false
		}
		off := int(binary.LittleEndian.Uint16(payload[pos : pos+2]))
		spanLen := int(binary.LittleEndian.Uint16(payload[pos+2 : pos+4]))
		pos += mvccSpanHeaderBytes
		if pos+spanLen > len(payload) || off+spanLen > len(row) {
			return false
		}
		xorBytes := payload[pos : pos+spanLen]
		target := row[off : off+spanLen]
		for k := range spanLen {
			target[k] ^= xorBytes[k]
		}
		pos += spanLen
	}
	return true
}

func encodeResizeDiff(dst, oldRow, newRow []byte) ([]byte, bool) {
	prefix := 0
	minLen := min(len(oldRow), len(newRow))
	for prefix+8 <= minLen {
		if binary.LittleEndian.Uint64(oldRow[prefix:]) != binary.LittleEndian.Uint64(newRow[prefix:]) {
			prefix += bits.TrailingZeros64(
				binary.LittleEndian.Uint64(oldRow[prefix:])^binary.LittleEndian.Uint64(newRow[prefix:]),
			) >> 3
			break
		}
		prefix += 8
	}
	for prefix < minLen && oldRow[prefix] == newRow[prefix] {
		prefix++
	}
	remOld := len(oldRow) - prefix
	remNew := len(newRow) - prefix
	maxSuffix := min(remOld, remNew)
	suffix := 0
	for suffix+8 <= maxSuffix {
		ow := binary.LittleEndian.Uint64(oldRow[len(oldRow)-suffix-8:])
		nw := binary.LittleEndian.Uint64(newRow[len(newRow)-suffix-8:])
		if ow != nw {
			suffix += bits.LeadingZeros64(ow^nw) >> 3
			break
		}
		suffix += 8
	}
	for suffix < maxSuffix && oldRow[len(oldRow)-1-suffix] == newRow[len(newRow)-1-suffix] {
		suffix++
	}
	oldMidLen := len(oldRow) - prefix - suffix
	newMidLen := len(newRow) - prefix - suffix
	if uint64(prefix) > uint64(^uint32(0)) || uint64(newMidLen) > uint64(^uint32(0)) {
		return dst[:0], false
	}
	if mvccResizeHeaderBytes+oldMidLen >= len(oldRow) {
		return dst[:0], false
	}
	dst = dst[:0]
	var hdr [mvccResizeHeaderBytes]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(prefix))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(newMidLen))
	dst = append(dst, hdr[:]...)
	dst = append(dst, oldRow[prefix:prefix+oldMidLen]...)
	return dst, true
}

func applyResizeDiff(cur, payload []byte) ([]byte, bool) {
	if len(payload) < mvccResizeHeaderBytes {
		return cur, false
	}
	prefix := int(binary.LittleEndian.Uint32(payload[0:4]))
	newMidLen := int(binary.LittleEndian.Uint32(payload[4:8]))
	oldMid := payload[mvccResizeHeaderBytes:]
	oldMidLen := len(oldMid)
	curLen := len(cur)
	if prefix < 0 || newMidLen < 0 || prefix > curLen || newMidLen > curLen-prefix {
		return cur, false
	}
	newLen := curLen - newMidLen + oldMidLen
	if newLen < 0 {
		return cur, false
	}
	if newLen > curLen {
		if cap(cur) < newLen {
			grown := make([]byte, newLen)
			copy(grown, cur)
			cur = grown
		} else {
			cur = cur[:newLen]
		}
		copy(cur[prefix+oldMidLen:], cur[prefix+newMidLen:curLen])
	} else {
		copy(cur[prefix+oldMidLen:], cur[prefix+newMidLen:curLen])
		cur = cur[:newLen]
	}
	copy(cur[prefix:], oldMid)
	return cur, true
}

func hashMVCCKey(key []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, b := range key {
		h ^= uint64(b)
		h *= prime64
	}
	// Mix high/low bits for low-collision power-of-2 masking.
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func nextPow2Int(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

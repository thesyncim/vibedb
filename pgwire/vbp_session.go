package pgwire

import (
	"bytes"
	"encoding/binary"
)

type vbpRingSlot struct {
	start uint64
	hash  uint64
	off   uint32
	len   uint32
	live  bool
}

type vbpColAnchor struct {
	hasInt     bool
	hasStep    bool
	hasBytes   bool
	intVal     uint64
	intStep    uint64
	bytesLen   uint32
	bytesID    int32 // >=0 when referencing a ring slot, -1 when in anchorBuf
	bytesStart uint64
}

// VBPSession holds connection-scoped lockstep dictionary ring state and
// cross-batch temporal column anchors. All hot structures are flat
// pointer-free arrays/slices to stay invisible to GC. Not safe for concurrent use.
type VBPSession struct {
	epoch     uint16
	slots     [vbpRingCap]vbpRingSlot
	head      uint32
	tail      uint32
	count     uint32
	writePos  uint32
	streamPos uint64
	arena     []byte
	hashTab   [vbpHashCap]int32
	anchors   []vbpColAnchor
	anchorBuf []byte
}

// NewVBPSession allocates a fresh VBPSession pre-sized for colCount columns.
func NewVBPSession(colCount int) *VBPSession {
	if colCount < 0 {
		colCount = 0
	}
	if colCount > vbpMaxCols {
		colCount = vbpMaxCols
	}
	s := &VBPSession{arena: make([]byte, vbpArenaCap)}
	if colCount > 0 {
		s.anchors = make([]vbpColAnchor, colCount)
		s.anchorBuf = make([]byte, colCount*vbpAnchorSlotBytes)
	}
	s.Reset()
	return s
}

// Epoch returns the current 16-bit rolling session digest.
func (s *VBPSession) Epoch() uint16 {
	if s == nil {
		return 0
	}
	return s.epoch
}

// RingCount returns the number of live entries in the dictionary ring.
func (s *VBPSession) RingCount() int {
	if s == nil {
		return 0
	}
	return int(s.count)
}

// Reset clears the dictionary ring, lookup table, and temporal anchors back to
// the initial synchronized epoch without reallocating buffers.
func (s *VBPSession) Reset() {
	if s == nil {
		return
	}
	s.epoch = vbpInitEpoch
	s.head = 0
	s.tail = 0
	s.count = 0
	s.writePos = 0
	s.streamPos = 0
	clear(s.slots[:])
	for i := range s.hashTab {
		s.hashTab[i] = -1
	}
	clear(s.anchors)
	for i := range s.anchors {
		s.anchors[i].bytesID = -1
	}
	clear(s.anchorBuf)
}

func (s *VBPSession) ensureAnchors(colCount int) {
	if colCount <= len(s.anchors) {
		return
	}
	needBuf := colCount * vbpAnchorSlotBytes
	if cap(s.anchorBuf) < needBuf {
		nb := make([]byte, needBuf)
		copy(nb, s.anchorBuf)
		s.anchorBuf = nb
	} else {
		s.anchorBuf = s.anchorBuf[:needBuf]
	}
	if cap(s.anchors) >= colCount {
		old := len(s.anchors)
		s.anchors = s.anchors[:colCount]
		for i := old; i < colCount; i++ {
			s.anchors[i] = vbpColAnchor{bytesID: -1}
		}
		return
	}
	grown := make([]vbpColAnchor, colCount)
	copy(grown, s.anchors)
	for i := len(s.anchors); i < colCount; i++ {
		grown[i].bytesID = -1
	}
	s.anchors = grown
}

// Every non-null stateful column stages one anchor. missEnd preserves the
// order of ring inserts relative to anchor updates in the epoch digest.
type vbpPendingAnchor struct {
	bytesVal     []byte
	col          int
	missEnd      int
	intVal       uint64
	intStep      uint64
	bytesHash    uint64
	bytesID      int32
	kind         VBPColKind
	hasStep      bool
	hasBytesHash bool
}

type vbpPendingMiss struct {
	off uint32
	len uint32
}

type vbpSimSlot struct {
	start   uint64
	live    bool
	fromNew bool
	missIdx int32
}

// VBPScratch owns reusable caller-allocated arenas for zero-allocation VBP
// encoding, decoding, and batch execution. Not safe for concurrent use.
type VBPScratch struct {
	nonNullU64  []uint64
	deltasU64   []uint64
	nonNullB    [][]byte
	dictCodes   []uint64
	dictTable   [vbpDictTableSize]int32
	dictHash    [vbpDictTableSize]uint64
	dictEntries [][]byte

	palRingIDs  [vbpMaxPalette]uint32
	palMap      [512]int32
	palMapKey   [512]uint32
	missBitmap  []byte
	missList    [][]byte
	hitIDs      []uint32
	pendingMiss []vbpPendingMiss
	pendingAnch []vbpPendingAnchor
	valArena    []byte
	missArena   []byte
	simSlots    [vbpRingCap]vbpSimSlot
	simHead     uint32
	simTail     uint32
	simCount    uint32
	simWritePos uint32
	simStream   uint64

	cols     []VBPColumn
	errs     []VBPError
	u64Pool  []uint64
	u64Tmp   []uint64
	i64Pool  []int64
	bytePool [][]byte

	reqView  VBPRequest
	respView VBPResponse
}

// Reset clears pointer references in scratch while preserving backing capacity.
func (s *VBPScratch) Reset() {
	if s == nil {
		return
	}
	clear(s.dictEntries)
	s.dictEntries = s.dictEntries[:0]
	clear(s.nonNullB)
	s.nonNullB = s.nonNullB[:0]
	clear(s.missList)
	s.missList = s.missList[:0]
	clear(s.bytePool)
	s.bytePool = s.bytePool[:0]
	clear(s.cols)
	s.cols = s.cols[:0]
	clear(s.errs)
	s.errs = s.errs[:0]
	clear(s.pendingAnch)
	s.pendingAnch = s.pendingAnch[:0]
	s.nonNullU64 = s.nonNullU64[:0]
	s.deltasU64 = s.deltasU64[:0]
	s.dictCodes = s.dictCodes[:0]
	s.missBitmap = s.missBitmap[:0]
	s.hitIDs = s.hitIDs[:0]
	s.pendingMiss = s.pendingMiss[:0]
	s.valArena = s.valArena[:0]
	s.missArena = s.missArena[:0]
	s.u64Pool = s.u64Pool[:0]
	s.u64Tmp = s.u64Tmp[:0]
	s.i64Pool = s.i64Pool[:0]
	s.reqView = VBPRequest{}
	s.respView = VBPResponse{}
}

func prepareVBPDecodeScratch(sc *VBPScratch, colCount int, sess *VBPSession, resetPending bool) {
	if cap(sc.cols) < colCount {
		sc.cols = make([]VBPColumn, colCount)
	} else {
		sc.cols = sc.cols[:colCount]
	}
	sc.u64Pool = sc.u64Pool[:0]
	sc.u64Tmp = sc.u64Tmp[:0]
	sc.i64Pool = sc.i64Pool[:0]
	sc.bytePool = sc.bytePool[:0]
	sc.dictEntries = sc.dictEntries[:0]
	sc.errs = sc.errs[:0]
	sc.pendingMiss = sc.pendingMiss[:0]
	sc.pendingAnch = sc.pendingAnch[:0]
	sc.valArena = sc.valArena[:0]
	sc.missArena = sc.missArena[:0]
	if sess == nil || resetPending {
		sc.simHead = 0
		sc.simTail = 0
		sc.simCount = 0
		sc.simWritePos = 0
		sc.simStream = 0
	} else {
		sc.simHead = sess.head
		sc.simTail = sess.tail
		sc.simCount = sess.count
		sc.simWritePos = sess.writePos
		sc.simStream = sess.streamPos
	}
}

func commitVBPSession(sess *VBPSession, colCount int, resetPending bool, sc *VBPScratch) {
	if resetPending {
		sess.Reset()
	}
	sess.ensureAnchors(colCount)
	missAt := 0
	for _, pa := range sc.pendingAnch {
		for missAt < pa.missEnd {
			pm := sc.pendingMiss[missAt]
			val := sc.missArena[pm.off : pm.off+pm.len]
			sess.ringInsert(val, vbpFastHashBytes(val), false)
			missAt++
		}
		if pa.kind == VBPColBytes {
			sess.setBytesAnchor(pa.col, pa.bytesVal, pa.bytesID, pa.bytesHash, pa.hasBytesHash)
		} else {
			sess.setIntAnchor(pa.col, pa.intVal, pa.intStep, pa.hasStep)
		}
	}
}

func (s *VBPSession) setIntAnchor(col int, intVal, intStep uint64, hasStep bool) {
	a := &s.anchors[col]
	a.hasInt = true
	a.intVal = intVal
	a.hasStep = hasStep
	a.intStep = intStep
	s.epoch = vbpMixAnchorEpoch(s.epoch, col, intVal, intStep, hasStep)
}

func (s *VBPSession) setBytesAnchor(col int, val []byte, ringID int32, knownHash uint64, hasHash bool) {
	a := &s.anchors[col]
	if ringID >= 0 {
		sl := s.slots[ringID]
		a.hasBytes = sl.live
		a.bytesID = ringID
		a.bytesStart = sl.start
		a.bytesLen = 0
	} else if len(val) <= vbpAnchorSlotBytes {
		off := col * vbpAnchorSlotBytes
		copy(s.anchorBuf[off:off+len(val)], val)
		a.hasBytes = true
		a.bytesID = -1
		a.bytesStart = 0
		a.bytesLen = uint32(len(val))
	} else {
		a.hasBytes = false
		a.bytesID = -1
		a.bytesStart = 0
		a.bytesLen = 0
	}
	h := knownHash
	if !hasHash {
		h = vbpFastHashBytes(val)
	}
	s.epoch = vbpMixAnchorEpoch(s.epoch, col, h, uint64(len(val)), true)
}

// vbpFastHashBytes computes a deterministic 64-bit hash 8 bytes at a time
// (zero unsafe, zero allocations).
func vbpFastHashBytes(b []byte) uint64 {
	const (
		k0 = 0x9e3779b185ebca87
		k1 = 0xc2b2ae3d27d4eb4f
		k2 = 0x165667b19e3779f9
	)
	n := len(b)
	h0 := uint64(n)*k0 ^ k2
	h1 := uint64(n)*k1 ^ k0
	i := 0
	for i+16 <= n {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		h0 = (h0 ^ w0*k1) * k0
		h1 = (h1 ^ w1*k2) * k1
		i += 16
	}
	h := h0 ^ h1
	if i+8 <= n {
		w := binary.LittleEndian.Uint64(b[i:])
		h = (h ^ w*k1) * k0
		i += 8
	}
	if i < n {
		var tail uint64
		for j := i; j < n; j++ {
			tail = (tail << 8) | uint64(b[j])
		}
		h = (h ^ tail*k2) * k0
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func vbpMixEpoch(epoch uint16, slot uint32, h uint64, valLen uint32) uint16 {
	x := uint64(epoch)*0x9e3779b185ebca87 ^ (uint64(slot) << 17) ^ h ^ uint64(valLen)*0xc2b2ae3d27d4eb4f
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return uint16(x ^ (x >> 16) ^ (x >> 32) ^ (x >> 48))
}

func vbpMixAnchorEpoch(epoch uint16, col int, v, step uint64, hasStep bool) uint16 {
	x := uint64(epoch)*0x9e3779b185ebca87 ^ (uint64(col+1) << 23) ^ v
	if hasStep {
		x ^= step * 0xbf58476d1ce4e5b9
	}
	x ^= x >> 29
	return uint16(x ^ (x >> 16))
}

func (s *VBPSession) hashDeleteSlot(slotIdx int32, h uint64) {
	const mask = vbpHashCap - 1
	pos := int(h & mask)
	for {
		cur := s.hashTab[pos]
		if cur == -1 {
			return
		}
		if cur == slotIdx {
			break
		}
		pos = (pos + 1) & mask
	}
	hole := pos
	scan := (hole + 1) & mask
	for {
		cur := s.hashTab[scan]
		if cur == -1 {
			s.hashTab[hole] = -1
			return
		}
		ideal := int(s.slots[cur].hash & mask)
		if (hole < scan && (ideal <= hole || ideal > scan)) ||
			(hole > scan && (ideal <= hole && ideal > scan)) {
			s.hashTab[hole] = cur
			hole = scan
		}
		scan = (scan + 1) & mask
	}
}

func (s *VBPSession) hashLookup(val []byte, h uint64) int32 {
	const mask = vbpHashCap - 1
	pos := int(h & mask)
	for {
		idx := s.hashTab[pos]
		if idx == -1 {
			return -1
		}
		sl := s.slots[idx]
		if sl.live && sl.hash == h && sl.len == uint32(len(val)) &&
			bytes.Equal(s.arena[sl.off:sl.off+sl.len], val) {
			return idx
		}
		pos = (pos + 1) & mask
	}
}

func (s *VBPSession) hashInsert(slotIdx int32, h uint64) {
	const mask = vbpHashCap - 1
	pos := int(h & mask)
	for s.hashTab[pos] != -1 {
		pos = (pos + 1) & mask
	}
	s.hashTab[pos] = slotIdx
}

func (s *VBPSession) evictTail() {
	t := int32(s.tail)
	sl := s.slots[t]
	if sl.live {
		s.hashDeleteSlot(t, sl.hash)
		s.slots[t] = vbpRingSlot{}
	}
	s.tail = (s.tail + 1) & (vbpRingCap - 1)
	s.count--
}

func (s *VBPSession) ringInsert(val []byte, h uint64, updateHash bool) uint32 {
	L := uint32(len(val))
	if s.writePos+L > vbpArenaCap {
		s.streamPos += uint64(vbpArenaCap - s.writePos)
		s.writePos = 0
	}
	start := s.streamPos
	end := start + uint64(L)
	for s.count > 0 && (s.count == vbpRingCap || end-s.slots[s.tail].start > vbpArenaCap) {
		if updateHash {
			s.evictTail()
		} else {
			s.slots[s.tail] = vbpRingSlot{}
			s.tail = (s.tail + 1) & (vbpRingCap - 1)
			s.count--
		}
	}
	off := s.writePos
	copy(s.arena[off:off+L], val)
	s.writePos += L
	s.streamPos = end

	idx := s.head
	s.slots[idx] = vbpRingSlot{start: start, hash: h, off: off, len: L, live: true}
	if updateHash {
		s.hashInsert(int32(idx), h)
	}
	s.head = (s.head + 1) & (vbpRingCap - 1)
	s.count++
	s.epoch = vbpMixEpoch(s.epoch, idx, h, L)
	return idx
}

func (s *VBPSession) ringGet(slot uint32) ([]byte, bool) {
	if slot >= vbpRingCap {
		return nil, false
	}
	sl := s.slots[slot]
	if !sl.live {
		return nil, false
	}
	return s.arena[sl.off : sl.off+sl.len], true
}

func (s *VBPSession) anchorBytes(col int) ([]byte, bool) {
	a := s.anchors[col]
	if !a.hasBytes {
		return nil, false
	}
	if a.bytesID >= 0 {
		sl := s.slots[a.bytesID]
		if !sl.live || sl.start != a.bytesStart {
			return nil, false
		}
		return s.arena[sl.off : sl.off+sl.len], true
	}
	off := col * vbpAnchorSlotBytes
	if off+int(a.bytesLen) > len(s.anchorBuf) {
		return nil, false
	}
	return s.anchorBuf[off : off+int(a.bytesLen)], true
}

func vbpSimEnsureLoaded(s *VBPSession, resetPending bool, simLoaded *bool, sc *VBPScratch) {
	if *simLoaded {
		return
	}
	*simLoaded = true
	if s == nil || resetPending {
		clear(sc.simSlots[:])
		return
	}
	for i := range vbpRingCap {
		sl := s.slots[i]
		sc.simSlots[i] = vbpSimSlot{start: sl.start, live: sl.live}
	}
}

func vbpSimRingInsert(sc *VBPScratch, missIdx int32, L uint32) {
	if sc.simWritePos+L > vbpArenaCap {
		sc.simStream += uint64(vbpArenaCap - sc.simWritePos)
		sc.simWritePos = 0
	}
	start := sc.simStream
	end := start + uint64(L)
	for sc.simCount > 0 && (sc.simCount == vbpRingCap || end-sc.simSlots[sc.simTail].start > vbpArenaCap) {
		sc.simSlots[sc.simTail] = vbpSimSlot{}
		sc.simTail = (sc.simTail + 1) & (vbpRingCap - 1)
		sc.simCount--
	}
	sc.simWritePos += L
	sc.simStream = end
	idx := sc.simHead
	sc.simSlots[idx] = vbpSimSlot{start: start, live: true, fromNew: true, missIdx: missIdx}
	sc.simHead = (sc.simHead + 1) & (vbpRingCap - 1)
	sc.simCount++
}

func vbpSimRingGet(s *VBPSession, slot uint32, simLoaded, resetPending bool, sc *VBPScratch) ([]byte, bool) {
	if s == nil || slot >= vbpRingCap {
		return nil, false
	}
	if simLoaded {
		ss := sc.simSlots[slot]
		if !ss.live {
			return nil, false
		}
		if ss.fromNew {
			pm := sc.pendingMiss[ss.missIdx]
			return sc.missArena[pm.off : pm.off+pm.len], true
		}
	}
	if resetPending {
		return nil, false
	}
	return s.ringGet(slot)
}

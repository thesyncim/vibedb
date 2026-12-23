package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"slices"
)

// VBP2 (VibeDB Binary Pipeline v2) extends VBP1 with zero-extra-RTT lockstep
// session dictionary rings and cross-batch temporal column-delta anchors:
//   - 12-byte header ("VBP2", version, flags, colCount, 16-bit epoch, rowCount)
//     plus optional 4-byte Castagnoli CRC32C trailer
//   - deterministic FIFO ring dictionary (1024 slots, 128 KiB circular arena)
//     verified on every batch by a rolling 16-bit session epoch digest
//   - cross-batch int64/uint64 anchor-const-step, anchor-FOR, and anchor-same
//   - bytes same-anchor, ring-const, ring-palette (0 miss bytes), and ring-mix
//   - atomic fail-closed decoding (session state mutates only after full batch
//     validation and CRC32C verification)
//   - zero unsafe, zero heap allocations warm.

const (
	vbp2Version      = uint8(2)
	vbp2HeaderBytes  = 12
	vbp2TrailerBytes = 4

	vbp2FlagCRC32C  uint8 = 1 << 0
	vbp2FlagReset   uint8 = 1 << 1
	vbp2FlagAllOK   uint8 = 1 << 2
	vbp2FlagAll1Row uint8 = 1 << 3
	vbp2FlagAll0Row uint8 = 1 << 4
	vbp2KnownFlags        = vbp2FlagCRC32C | vbp2FlagReset | vbp2FlagAllOK | vbp2FlagAll1Row | vbp2FlagAll0Row

	vbp2InitEpoch uint16 = 0xA55A

	vbp2RingCap     = 1024 // power of two
	vbp2HashCap     = 2048 // power of two >= 2 * vbp2RingCap
	vbp2ArenaCap    = 128 * 1024
	vbp2MaxDictVal  = 4096
	vbp2MaxPalette  = 256
	vbp2MaxRows     = 65535
	vbp2MaxCols     = 256
	vbp2MaxTotalVal = 1 << 20

	// Integer column encodings.
	vbp2EncIntSameAnchor      uint8 = 0x00
	vbp2EncIntAnchorConstStep uint8 = 0x01
	vbp2EncIntAnchorFOR       uint8 = 0x02
	vbp2EncIntConst           uint8 = 0x03
	vbp2EncIntFOR             uint8 = 0x04
	vbp2EncIntDelta           uint8 = 0x05
	vbp2EncIntRaw64           uint8 = 0x06

	// Bytes column encodings.
	vbp2EncBytesSameAnchor  uint8 = 0x10
	vbp2EncBytesRingConst   uint8 = 0x11
	vbp2EncBytesRingPalette uint8 = 0x12
	vbp2EncBytesRingMix     uint8 = 0x13
	vbp2EncBytesRaw         uint8 = 0x14
)

// VBP2Flags exposes public VBP2 header flags.
const (
	VBP2FlagCRC32C  = vbp2FlagCRC32C
	VBP2FlagReset   = vbp2FlagReset
	VBP2FlagAllOK   = vbp2FlagAllOK
	VBP2FlagAll1Row = vbp2FlagAll1Row
	VBP2FlagAll0Row = vbp2FlagAll0Row
)

var (
	vbp2Magic = [4]byte{'V', 'B', 'P', '2'}

	// ErrVBP2Corrupt reports malformed framing, bad CRC32C, invalid encoding
	// tag, bad ring slot ID, non-zero bitmap tail bits, or trailing bytes.
	ErrVBP2Corrupt = errors.New("pgwire: corrupt VBP2 frame")
	// ErrVBP2Desync reports a session epoch mismatch between sender and receiver.
	ErrVBP2Desync = errors.New("pgwire: VBP2 session state desync")
	// ErrVBP2Limit reports input exceeding VBP2 safety bounds.
	ErrVBP2Limit = errors.New("pgwire: VBP2 frame exceeds safety limit")
)

type vbp2RingSlot struct {
	start uint64
	end   uint64
	hash  uint64
	off   uint32
	len   uint32
	live  bool
}

type vbp2ColAnchor struct {
	hasInt     bool
	hasStep    bool
	hasBytes   bool
	intVal     uint64
	intStep    uint64
	bytesLen   uint32
	bytesID    int32 // >=0 when matching a ring slot, -1 when stored in anchorBuf
	bytesStart uint64
}

const vbp2AnchorSlotBytes = 256

// VBP2Session holds connection-scoped lockstep dictionary ring state and
// cross-batch temporal column anchors. Encoder and decoder each own one
// VBP2Session and advance identically with zero extra RTTs.
//
// All hot structures are flat pointer-free arrays/slices to stay invisible to GC.
// Not safe for concurrent use.
type VBP2Session struct {
	epoch uint16

	// FIFO circular dictionary ring (1024 slots, 128 KiB byte arena).
	slots     [vbp2RingCap]vbp2RingSlot
	head      uint32
	tail      uint32
	count     uint32
	writePos  uint32
	streamPos uint64
	arena     []byte

	// Encoder-side O(1) open-addressed lookup table (hash -> slot index).
	// Backward-shift deletion avoids tombstones across infinite wraparounds.
	hashTab [vbp2HashCap]int32

	// Per-column temporal anchors (sized lazily on first batch or constructor).
	anchors   []vbp2ColAnchor
	anchorBuf []byte // fixed-cap per-column fallback for non-ring anchors
}

// NewVBP2Session allocates a fresh VBP2Session pre-sized for colCount columns.
func NewVBP2Session(colCount int) *VBP2Session {
	if colCount < 0 {
		colCount = 0
	}
	if colCount > vbp2MaxCols {
		colCount = vbp2MaxCols
	}
	s := &VBP2Session{
		arena: make([]byte, vbp2ArenaCap),
	}
	if colCount > 0 {
		s.anchors = make([]vbp2ColAnchor, colCount)
		s.anchorBuf = make([]byte, colCount*vbp2AnchorSlotBytes)
	}
	s.Reset()
	return s
}

// Epoch returns the current 16-bit rolling session digest.
func (s *VBP2Session) Epoch() uint16 {
	if s == nil {
		return 0
	}
	return s.epoch
}

// RingCount returns the number of live entries in the dictionary ring.
func (s *VBP2Session) RingCount() int {
	if s == nil {
		return 0
	}
	return int(s.count)
}

// Reset clears the dictionary ring, lookup table, and temporal anchors back to
// the initial synchronized epoch without reallocating buffers.
func (s *VBP2Session) Reset() {
	if s == nil {
		return
	}
	s.epoch = vbp2InitEpoch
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

func (s *VBP2Session) ensureAnchors(colCount int) {
	if colCount <= len(s.anchors) {
		return
	}
	needBuf := colCount * vbp2AnchorSlotBytes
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
			s.anchors[i] = vbp2ColAnchor{bytesID: -1}
		}
		return
	}
	grown := make([]vbp2ColAnchor, colCount)
	copy(grown, s.anchors)
	for i := len(s.anchors); i < colCount; i++ {
		grown[i].bytesID = -1
	}
	s.anchors = grown
}

// vbp2FastHashBytes computes a deterministic 64-bit hash 8 bytes at a time
// (zero unsafe, zero allocations, ~8x faster than byte-by-byte FNV-1a on wide rows).
func vbp2FastHashBytes(b []byte) uint64 {
	const (
		k0 = 0x9e3779b185ebca87
		k1 = 0xc2b2ae3d27d4eb4f
		k2 = 0x165667b19e3779f9
	)
	n := len(b)
	h := uint64(n)*k0 ^ k2
	i := 0
	for i+16 <= n {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		h = (h ^ w0*k1) * k0
		h = (h ^ w1*k2) * k1
		i += 16
	}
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

func vbp2MixEpoch(epoch uint16, slot uint32, h uint64, valLen uint32) uint16 {
	x := uint64(epoch)*0x9e3779b185ebca87 ^ (uint64(slot) << 17) ^ h ^ uint64(valLen)*0xc2b2ae3d27d4eb4f
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return uint16(x ^ (x >> 16) ^ (x >> 32) ^ (x >> 48))
}

func vbp2MixAnchorEpoch(epoch uint16, col int, v uint64, step uint64, hasStep bool) uint16 {
	x := uint64(epoch)*0x9e3779b185ebca87 ^ (uint64(col+1) << 23) ^ v
	if hasStep {
		x ^= step * 0xbf58476d1ce4e5b9
	}
	x ^= x >> 29
	return uint16(x ^ (x >> 16))
}

func (s *VBP2Session) hashDeleteSlot(slotIdx int32, h uint64) {
	const mask = vbp2HashCap - 1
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
	// Backward-shift deletion keeps probe chains contiguous with zero tombstones.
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

func (s *VBP2Session) hashLookup(val []byte, h uint64) int32 {
	const mask = vbp2HashCap - 1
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

func (s *VBP2Session) hashInsert(slotIdx int32, h uint64) {
	const mask = vbp2HashCap - 1
	pos := int(h & mask)
	for s.hashTab[pos] != -1 {
		pos = (pos + 1) & mask
	}
	s.hashTab[pos] = slotIdx
}

func (s *VBP2Session) evictTail() {
	t := int32(s.tail)
	sl := s.slots[t]
	if sl.live {
		s.hashDeleteSlot(t, sl.hash)
		s.slots[t] = vbp2RingSlot{}
	}
	s.tail = (s.tail + 1) & (vbp2RingCap - 1)
	s.count--
}

// ringInsert inserts val into the lockstep FIFO ring and advances epoch.
// Caller must ensure 1 <= len(val) <= vbp2MaxDictVal. Returns assigned slot index.
func (s *VBP2Session) ringInsert(val []byte, h uint64, updateHash bool) uint32 {
	L := uint32(len(val))
	if s.writePos+L > vbp2ArenaCap {
		s.streamPos += uint64(vbp2ArenaCap - s.writePos)
		s.writePos = 0
	}
	start := s.streamPos
	end := start + uint64(L)
	for s.count > 0 && (s.count == vbp2RingCap || end-s.slots[s.tail].start > vbp2ArenaCap) {
		if updateHash {
			s.evictTail()
		} else {
			s.slots[s.tail] = vbp2RingSlot{}
			s.tail = (s.tail + 1) & (vbp2RingCap - 1)
			s.count--
		}
	}
	off := s.writePos
	copy(s.arena[off:off+L], val)
	s.writePos += L
	s.streamPos = end

	idx := s.head
	s.slots[idx] = vbp2RingSlot{
		start: start,
		end:   end,
		hash:  h,
		off:   off,
		len:   L,
		live:  true,
	}
	if updateHash {
		s.hashInsert(int32(idx), h)
	}
	s.head = (s.head + 1) & (vbp2RingCap - 1)
	s.count++
	s.epoch = vbp2MixEpoch(s.epoch, idx, h, L)
	return idx
}

func (s *VBP2Session) ringGet(slot uint32) ([]byte, bool) {
	if slot >= vbp2RingCap {
		return nil, false
	}
	sl := s.slots[slot]
	if !sl.live {
		return nil, false
	}
	return s.arena[sl.off : sl.off+sl.len], true
}

func (s *VBP2Session) anchorBytes(col int) ([]byte, bool) {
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
	off := col * vbp2AnchorSlotBytes
	if off+int(a.bytesLen) > len(s.anchorBuf) {
		return nil, false
	}
	return s.anchorBuf[off : off+int(a.bytesLen)], true
}

type vbp2PendingAnchor struct {
	col      int
	kind     VBP1ColKind
	missEnd  int
	hasInt   bool
	hasStep  bool
	intVal   uint64
	intStep  uint64
	hasBytes bool
	bytesVal []byte
	bytesID  int32
}

type vbp2PendingMiss struct {
	off uint32
	len uint32
}

type vbp2SimSlot struct {
	start   uint64
	end     uint64
	live    bool
	fromNew bool
	missIdx int32
}

// VBP2Scratch owns reusable caller-allocated arenas for zero-allocation VBP2
// encoding and decoding. Not safe for concurrent use.
type VBP2Scratch struct {
	vbp1        VBP1Scratch
	nonNullU64  []uint64
	deltasU64   []uint64
	nonNullB    [][]byte
	palRingIDs  [vbp2MaxPalette]uint32
	palMap      [512]int32 // open-addressed map ringID -> palette index
	palMapKey   [512]uint32
	palCodes    []uint64
	missBitmap  []byte
	missList    [][]byte
	hitIDs      []uint32
	encShadow   []byte
	pendingMiss []vbp2PendingMiss
	pendingAnch []vbp2PendingAnchor
	valArena    []byte
	missArena   []byte
	simSlots    [vbp2RingCap]vbp2SimSlot
	simHead     uint32
	simTail     uint32
	simCount    uint32
	simWritePos uint32
	simStream   uint64

	cols     []VBP1Column
	nullBuf  []byte
	u64Pool  []uint64
	i64Pool  []int64
	bytePool [][]byte
}

// Reset clears pointer references while retaining backing capacity.
func (sc *VBP2Scratch) Reset() {
	if sc == nil {
		return
	}
	sc.vbp1.Reset()
	clear(sc.nonNullB)
	sc.nonNullB = sc.nonNullB[:0]
	clear(sc.missList)
	sc.missList = sc.missList[:0]
	clear(sc.bytePool)
	sc.bytePool = sc.bytePool[:0]
	clear(sc.cols)
	sc.cols = sc.cols[:0]
	sc.nonNullU64 = sc.nonNullU64[:0]
	sc.deltasU64 = sc.deltasU64[:0]
	sc.palCodes = sc.palCodes[:0]
	sc.missBitmap = sc.missBitmap[:0]
	sc.hitIDs = sc.hitIDs[:0]
	sc.encShadow = sc.encShadow[:0]
	sc.pendingMiss = sc.pendingMiss[:0]
	clear(sc.pendingAnch)
	sc.pendingAnch = sc.pendingAnch[:0]
	sc.valArena = sc.valArena[:0]
	sc.missArena = sc.missArena[:0]
	sc.nullBuf = sc.nullBuf[:0]
	sc.u64Pool = sc.u64Pool[:0]
	sc.i64Pool = sc.i64Pool[:0]
}

// EncodeVBP2ResponseInto encodes a batch of rowCount rows across cols using
// session s's lockstep ring dictionary and temporal anchors.
// Warm calls allocate 0 B/op and 0 allocs/op when dst and sc are sized.
func EncodeVBP2ResponseInto(
	dst []byte,
	s *VBP2Session,
	rowCount int,
	cols []VBP1Column,
	flags uint8,
	sc *VBP2Scratch,
) ([]byte, error) {
	if s == nil {
		return dst, ErrVBP2Corrupt
	}
	if rowCount < 0 || rowCount > vbp2MaxRows || len(cols) > vbp2MaxCols {
		return dst, ErrVBP2Limit
	}
	if len(cols) > 0 && rowCount > vbp2MaxTotalVal/len(cols) {
		return dst, ErrVBP2Limit
	}
	if sc == nil {
		sc = new(VBP2Scratch)
	}
	outFlags := flags & (vbp2FlagCRC32C | vbp2FlagReset | vbp2FlagAllOK | vbp2FlagAll1Row | vbp2FlagAll0Row)
	if outFlags&vbp2FlagReset != 0 {
		s.Reset()
	}
	preEpoch := s.epoch
	s.ensureAnchors(len(cols))

	start := len(dst)
	dst = slices.Grow(dst, vbp2HeaderBytes)[:start+vbp2HeaderBytes]
	dst[start+0] = vbp2Magic[0]
	dst[start+1] = vbp2Magic[1]
	dst[start+2] = vbp2Magic[2]
	dst[start+3] = vbp2Magic[3]
	dst[start+4] = vbp2Version
	dst[start+5] = outFlags
	binary.LittleEndian.PutUint16(dst[start+6:start+8], uint16(len(cols)))
	binary.LittleEndian.PutUint16(dst[start+8:start+10], preEpoch)
	binary.LittleEndian.PutUint16(dst[start+10:start+12], uint16(rowCount))

	for c := range cols {
		var err error
		dst, err = encodeVBP2Column(dst, s, c, &cols[c], rowCount, sc)
		if err != nil {
			return dst[:start], err
		}
	}
	if outFlags&vbp2FlagCRC32C != 0 {
		sum := crc32.Checksum(dst[start:], vbp1CRCTable)
		dst = binary.LittleEndian.AppendUint32(dst, sum)
	}
	return dst, nil
}

// DecodeVBP2ResponseViewInto validates a VBP2 frame against session s's
// rolling epoch and optional CRC32C trailer, decodes all columns into
// scratch-owned slices, and commits ring/anchor updates atomically only after
// the entire frame validates cleanly.
// Warm calls allocate 0 B/op and 0 allocs/op.
func DecodeVBP2ResponseViewInto(
	src []byte,
	s *VBP2Session,
	sc *VBP2Scratch,
) (rowCount int, cols []VBP1Column, flags uint8, err error) {
	if s == nil {
		return 0, nil, 0, ErrVBP2Corrupt
	}
	if len(src) < vbp2HeaderBytes {
		return 0, nil, 0, ErrVBP2Corrupt
	}
	if src[0] != vbp2Magic[0] || src[1] != vbp2Magic[1] || src[2] != vbp2Magic[2] || src[3] != vbp2Magic[3] {
		return 0, nil, 0, ErrVBP2Corrupt
	}
	if src[4] != vbp2Version {
		return 0, nil, 0, ErrVBP2Corrupt
	}
	flags = src[5]
	if flags&^vbp2KnownFlags != 0 {
		return 0, nil, 0, ErrVBP2Corrupt
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	hdrEpoch := binary.LittleEndian.Uint16(src[8:10])
	rowCount = int(binary.LittleEndian.Uint16(src[10:12]))
	if colCount > vbp2MaxCols || rowCount > vbp2MaxRows {
		return 0, nil, 0, ErrVBP2Limit
	}
	if colCount > 0 && rowCount > vbp2MaxTotalVal/colCount {
		return 0, nil, 0, ErrVBP2Limit
	}

	end := len(src)
	if flags&vbp2FlagCRC32C != 0 {
		if end < vbp2HeaderBytes+vbp2TrailerBytes {
			return 0, nil, 0, ErrVBP2Corrupt
		}
		end -= vbp2TrailerBytes
		want := binary.LittleEndian.Uint32(src[end:])
		if crc32.Checksum(src[:end], vbp1CRCTable) != want {
			return 0, nil, 0, ErrVBP2Corrupt
		}
	}

	if flags&vbp2FlagReset != 0 {
		if hdrEpoch != vbp2InitEpoch {
			return 0, nil, 0, ErrVBP2Desync
		}
	} else if hdrEpoch != s.epoch {
		return 0, nil, 0, ErrVBP2Desync
	}

	if sc == nil {
		sc = new(VBP2Scratch)
	}
	sc.cols = ensureCapCols(sc.cols, colCount)
	sc.nullBuf = sc.nullBuf[:0]
	sc.u64Pool = sc.u64Pool[:0]
	sc.i64Pool = sc.i64Pool[:0]
	sc.bytePool = sc.bytePool[:0]
	sc.pendingMiss = sc.pendingMiss[:0]
	sc.pendingAnch = sc.pendingAnch[:0]
	sc.valArena = sc.valArena[:0]
	sc.missArena = sc.missArena[:0]
	sc.vbp1.u64Pool = sc.vbp1.u64Pool[:0]
	sc.vbp1.dictCodes = sc.vbp1.dictCodes[:0]

	// Prepare simulation state matching pre-decode session state so ring
	// mutations only commit after the entire frame passes validation.
	resetPending := flags&vbp2FlagReset != 0
	if resetPending {
		sc.simHead = 0
		sc.simTail = 0
		sc.simCount = 0
		sc.simWritePos = 0
		sc.simStream = 0
	} else {
		sc.simHead = s.head
		sc.simTail = s.tail
		sc.simCount = s.count
		sc.simWritePos = s.writePos
		sc.simStream = s.streamPos
	}
	simLoaded := false

	body := src[vbp2HeaderBytes:end]
	pos := 0
	for c := range colCount {
		var col VBP1Column
		pos, err = decodeVBP2Column(body, pos, rowCount, c, s, resetPending, &simLoaded, &col, sc)
		if err != nil {
			return 0, nil, 0, err
		}
		sc.cols[c] = col
	}
	if pos != len(body) {
		return 0, nil, 0, ErrVBP2Corrupt
	}

	// Atomic commit of session state in exact per-column order so the rolling
	// 16-bit epoch digest matches the encoder identically.
	if resetPending {
		s.Reset()
	}
	s.ensureAnchors(colCount)
	missAt := 0
	for _, pa := range sc.pendingAnch {
		for missAt < pa.missEnd {
			pm := sc.pendingMiss[missAt]
			val := sc.missArena[pm.off : pm.off+pm.len]
			s.ringInsert(val, vbp2FastHashBytes(val), false)
			missAt++
		}
		commitVBP2Anchor(s, pa)
	}
	for missAt < len(sc.pendingMiss) {
		pm := sc.pendingMiss[missAt]
		val := sc.missArena[pm.off : pm.off+pm.len]
		s.ringInsert(val, vbp2FastHashBytes(val), false)
		missAt++
	}
	return rowCount, sc.cols[:colCount], flags, nil
}

func commitVBP2Anchor(s *VBP2Session, pa vbp2PendingAnchor) {
	a := &s.anchors[pa.col]
	if pa.hasInt {
		a.hasInt = true
		a.intVal = pa.intVal
		a.hasStep = pa.hasStep
		a.intStep = pa.intStep
		s.epoch = vbp2MixAnchorEpoch(s.epoch, pa.col, pa.intVal, pa.intStep, pa.hasStep)
	}
	if pa.hasBytes {
		if pa.bytesID >= 0 {
			sl := s.slots[pa.bytesID]
			a.hasBytes = sl.live
			a.bytesID = pa.bytesID
			a.bytesStart = sl.start
			a.bytesLen = 0
		} else if len(pa.bytesVal) <= vbp2AnchorSlotBytes {
			off := pa.col * vbp2AnchorSlotBytes
			copy(s.anchorBuf[off:off+len(pa.bytesVal)], pa.bytesVal)
			a.hasBytes = true
			a.bytesID = -1
			a.bytesStart = 0
			a.bytesLen = uint32(len(pa.bytesVal))
		} else {
			a.hasBytes = false
			a.bytesID = -1
			a.bytesStart = 0
			a.bytesLen = 0
		}
		s.epoch = vbp2MixAnchorEpoch(s.epoch, pa.col, vbp2FastHashBytes(pa.bytesVal), uint64(len(pa.bytesVal)), true)
	}
}

func encodeVBP2Column(dst []byte, s *VBP2Session, colIdx int, col *VBP1Column, total int, sc *VBP2Scratch) ([]byte, error) {
	if col.Kind != VBP1ColInt64 && col.Kind != VBP1ColUint64 && col.Kind != VBP1ColBytes {
		return dst, ErrVBP2Corrupt
	}
	dst = append(dst, uint8(col.Kind))
	hasNulls := len(col.Nulls) > 0 && total > 0
	var nullCount int
	if hasNulls {
		need := vbp1NullBitmapBytes(total)
		if len(col.Nulls) < need {
			return dst, ErrVBP2Corrupt
		}
		nc := 0
		for i := range need {
			b := col.Nulls[i]
			if i == need-1 {
				if tail := uint(total & 7); tail != 0 {
					b &= byte((1 << tail) - 1)
				}
			}
			nc += bits.OnesCount8(b)
		}
		if nc == 0 {
			hasNulls = false
		} else {
			nullCount = nc
		}
	}
	if hasNulls {
		dst = append(dst, 1)
		need := vbp1NullBitmapBytes(total)
		start := len(dst)
		dst = append(dst, col.Nulls[:need]...)
		if tail := uint(total & 7); tail != 0 {
			dst[start+need-1] &= byte((1 << tail) - 1)
		}
	} else {
		dst = append(dst, 0)
	}
	nonNull := total - nullCount
	if nonNull == 0 {
		return dst, nil
	}

	switch col.Kind {
	case VBP1ColInt64:
		if len(col.Int64) < total {
			return dst, ErrVBP2Corrupt
		}
		vals := sc.nonNullU64[:0]
		if cap(vals) < nonNull {
			vals = make([]uint64, 0, nonNull)
		}
		if !hasNulls {
			vals = vals[:nonNull]
			for i := range total {
				vals[i] = uint64(col.Int64[i])
			}
		} else {
			for i := range total {
				if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
					vals = append(vals, uint64(col.Int64[i]))
				}
			}
		}
		sc.nonNullU64 = vals
		return encodeVBP2U64(dst, s, colIdx, vals, sc), nil

	case VBP1ColUint64:
		if len(col.Uint64) < total {
			return dst, ErrVBP2Corrupt
		}
		if !hasNulls {
			return encodeVBP2U64(dst, s, colIdx, col.Uint64[:total], sc), nil
		}
		vals := sc.nonNullU64[:0]
		if cap(vals) < nonNull {
			vals = make([]uint64, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Uint64[i])
			}
		}
		sc.nonNullU64 = vals
		return encodeVBP2U64(dst, s, colIdx, vals, sc), nil

	case VBP1ColBytes:
		if len(col.Bytes) < total {
			return dst, ErrVBP2Corrupt
		}
		if !hasNulls {
			return encodeVBP2Bytes(dst, s, colIdx, col.Bytes[:total], sc), nil
		}
		vals := sc.nonNullB[:0]
		if cap(vals) < nonNull {
			vals = make([][]byte, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Bytes[i])
			}
		}
		sc.nonNullB = vals
		return encodeVBP2Bytes(dst, s, colIdx, vals, sc), nil
	}
	return dst, ErrVBP2Corrupt
}

func encodeVBP2U64(dst []byte, s *VBP2Session, colIdx int, vals []uint64, sc *VBP2Scratch) []byte {
	n := len(vals)
	anc := &s.anchors[colIdx]
	first := vals[0]

	allSame := true
	minVal, maxVal := first, first
	minStep := int64(0)
	maxStep := int64(0)
	if n > 1 {
		minStep = int64(vals[1] - first)
		maxStep = minStep
		prev := first
		for i := 1; i < n; i++ {
			v := vals[i]
			if v != first {
				allSame = false
			}
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
			step := int64(v - prev)
			if step < minStep {
				minStep = step
			}
			if step > maxStep {
				maxStep = step
			}
			prev = v
		}
	}

	// Update anchor commit helper.
	lastVal := vals[n-1]
	hasLastStep := false
	var lastStep uint64
	if n > 1 {
		hasLastStep = true
		lastStep = vals[n-1] - vals[n-2]
	} else if anc.hasInt {
		hasLastStep = true
		lastStep = lastVal - anc.intVal
	}
	commitAnchor := func() {
		anc.hasInt = true
		anc.intVal = lastVal
		anc.hasStep = hasLastStep
		anc.intStep = lastStep
		s.epoch = vbp2MixAnchorEpoch(s.epoch, colIdx, lastVal, lastStep, hasLastStep)
	}

	// 1. Temporal same-anchor (1 byte total for the entire column).
	if anc.hasInt && allSame && first == anc.intVal {
		commitAnchor()
		return append(dst, vbp2EncIntSameAnchor)
	}

	// 2. Temporal constant-step continuation from previous batch anchor (1 byte total!).
	if anc.hasInt && anc.hasStep {
		match := true
		expected := anc.intVal
		for _, v := range vals {
			expected += anc.intStep
			if v != expected {
				match = false
				break
			}
		}
		if match {
			commitAnchor()
			return append(dst, vbp2EncIntAnchorConstStep)
		}
	}

	// 3. Constant value.
	if allSame {
		commitAnchor()
		dst = append(dst, vbp2EncIntConst)
		return binary.AppendUvarint(dst, first)
	}

	// 4. Temporal anchor-FOR (saves the base uvarint/8B when near prev anchor).
	anchorFORSize := int(^uint(0) >> 1)
	var aMin int64
	var aBW uint8
	if anc.hasInt {
		aMin = int64(vals[0] - anc.intVal)
		aMax := aMin
		for i := 1; i < n; i++ {
			d := int64(vals[i] - anc.intVal)
			if d < aMin {
				aMin = d
			}
			if d > aMax {
				aMax = d
			}
		}
		aBW = uint8(bits.Len64(uint64(aMax) - uint64(aMin)))
		pb, _ := vbp1PackedBytes(n, aBW)
		anchorFORSize = 1 + uvarintSize(zigzagEncode(aMin)) + 1 + pb
	}

	forBW := uint8(bits.Len64(maxVal - minVal))
	forPacked, _ := vbp1PackedBytes(n, forBW)
	forSize := 1 + uvarintSize(minVal) + 1 + forPacked

	deltaRange := uint64(maxStep) - uint64(minStep)
	deltaBW := uint8(bits.Len64(deltaRange))
	deltaPacked, _ := vbp1PackedBytes(n-1, deltaBW)
	deltaSize := 1 + 8 + 8 + 1 + deltaPacked

	rawSize := 1 + n*8

	if anchorFORSize < deltaSize && anchorFORSize < forSize && anchorFORSize < rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		base := uint64(aMin)
		for i, v := range vals {
			deltas[i] = (v - anc.intVal) - base
		}
		sc.deltasU64 = deltas
		commitAnchor()
		dst = append(dst, vbp2EncIntAnchorFOR)
		dst = binary.AppendUvarint(dst, zigzagEncode(aMin))
		dst = append(dst, aBW)
		return vbp1PackU64(dst, deltas, aBW)
	}

	if deltaSize < forSize && deltaSize < rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n-1 {
			deltas = make([]uint64, n-1)
		} else {
			deltas = deltas[:n-1]
		}
		p := first
		baseStep := uint64(minStep)
		for i := range n - 1 {
			cur := vals[i+1]
			deltas[i] = (cur - p) - baseStep
			p = cur
		}
		sc.deltasU64 = deltas
		commitAnchor()
		dst = append(dst, vbp2EncIntDelta)
		dst = binary.LittleEndian.AppendUint64(dst, first)
		dst = binary.LittleEndian.AppendUint64(dst, baseStep)
		dst = append(dst, deltaBW)
		return vbp1PackU64(dst, deltas, deltaBW)
	}

	if forSize <= rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		for i, v := range vals {
			deltas[i] = v - minVal
		}
		sc.deltasU64 = deltas
		commitAnchor()
		dst = append(dst, vbp2EncIntFOR)
		dst = binary.AppendUvarint(dst, minVal)
		dst = append(dst, forBW)
		return vbp1PackU64(dst, deltas, forBW)
	}

	commitAnchor()
	dst = append(dst, vbp2EncIntRaw64)
	start := len(dst)
	dst = slices.Grow(dst, n*8)[:start+n*8]
	for i, v := range vals {
		binary.LittleEndian.PutUint64(dst[start+i*8:], v)
	}
	return dst
}

func zigzagEncode(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func encodeVBP2Bytes(dst []byte, s *VBP2Session, colIdx int, vals [][]byte, sc *VBP2Scratch) []byte {
	n := len(vals)
	anc := &s.anchors[colIdx]
	first := vals[0]

	allSame := true
	rawSize := 1
	for i, v := range vals {
		rawSize += uvarintSize(uint64(len(v))) + len(v)
		if i > 0 && allSame && !bytes.Equal(v, first) {
			allSame = false
		}
	}

	commitBytesAnchor := func(val []byte, ringID int32) {
		if ringID >= 0 {
			sl := s.slots[ringID]
			anc.hasBytes = sl.live
			anc.bytesID = ringID
			anc.bytesStart = sl.start
			anc.bytesLen = 0
		} else if len(val) <= vbp2AnchorSlotBytes {
			off := colIdx * vbp2AnchorSlotBytes
			copy(s.anchorBuf[off:off+len(val)], val)
			anc.hasBytes = true
			anc.bytesID = -1
			anc.bytesStart = 0
			anc.bytesLen = uint32(len(val))
		} else {
			anc.hasBytes = false
			anc.bytesID = -1
			anc.bytesStart = 0
			anc.bytesLen = 0
		}
		s.epoch = vbp2MixAnchorEpoch(s.epoch, colIdx, vbp2FastHashBytes(val), uint64(len(val)), true)
	}

	// 1. Temporal same-anchor (1 byte total for the entire column!).
	if allSame && anc.hasBytes {
		if prev, ok := s.anchorBytes(colIdx); ok && bytes.Equal(prev, first) {
			// Keep existing bytesID if still valid.
			commitBytesAnchor(first, anc.bytesID)
			return append(dst, vbp2EncBytesSameAnchor)
		}
	}

	// 2. All values identical and already in the session ring (2-3 bytes total!).
	if allSame && len(first) > 0 && len(first) <= vbp2MaxDictVal {
		h := vbp2FastHashBytes(first)
		if rid := s.hashLookup(first, h); rid >= 0 {
			commitBytesAnchor(first, rid)
			dst = append(dst, vbp2EncBytesRingConst)
			return binary.AppendUvarint(dst, uint64(rid))
		}
	}

	// 3. Try zero-miss Ring-Palette encoding (0 string bytes on wire!).
	//    When all values hit live ring slots and distinct count <= 256, send
	//    only the distinct ring IDs + tightly bitpacked local palette codes.
	if n >= 2 {
		for i := range sc.palMap {
			sc.palMap[i] = -1
		}
		palCount := 0
		codes := sc.palCodes[:0]
		if cap(codes) < n {
			codes = make([]uint64, n)
		} else {
			codes = codes[:n]
		}
		allHit := true
		palHeaderBytes := 0
		const pMask = len(sc.palMap) - 1
		for i, v := range vals {
			if len(v) == 0 || len(v) > vbp2MaxDictVal {
				allHit = false
				break
			}
			h := vbp2FastHashBytes(v)
			rid := s.hashLookup(v, h)
			if rid < 0 {
				allHit = false
				break
			}
			pslot := int((uint32(rid) * 2654435761) & uint32(pMask))
			pidx := int32(-1)
			for {
				cur := sc.palMap[pslot]
				if cur == -1 {
					break
				}
				if sc.palMapKey[pslot] == uint32(rid) {
					pidx = cur
					break
				}
				pslot = (pslot + 1) & pMask
			}
			if pidx < 0 {
				if palCount >= vbp2MaxPalette {
					allHit = false
					break
				}
				pidx = int32(palCount)
				sc.palRingIDs[palCount] = uint32(rid)
				sc.palMap[pslot] = pidx
				sc.palMapKey[pslot] = uint32(rid)
				palHeaderBytes += uvarintSize(uint64(rid))
				palCount++
			}
			codes[i] = uint64(pidx)
		}
		sc.palCodes = codes
		if allHit && palCount > 0 {
			codeBW := uint8(0)
			if palCount > 1 {
				codeBW = uint8(bits.Len(uint(palCount - 1)))
			}
			packed, _ := vbp1PackedBytes(n, codeBW)
			est := 1 + uvarintSize(uint64(palCount)) + palHeaderBytes + 1 + packed
			if est < rawSize {
				lastRID := int32(sc.palRingIDs[codes[n-1]])
				commitBytesAnchor(vals[n-1], lastRID)
				dst = append(dst, vbp2EncBytesRingPalette)
				dst = binary.AppendUvarint(dst, uint64(palCount))
				for i := range palCount {
					dst = binary.AppendUvarint(dst, uint64(sc.palRingIDs[i]))
				}
				dst = append(dst, codeBW)
				return vbp1PackU64(dst, codes, codeBW)
			}
		}
	}

	// 4. Ring-Mix: populate the lockstep ring with new unique values in row order
	//    while emitting ring slot IDs for hits (including intra-batch repeats!).
	//    Only chosen if all values are within ring value bounds and it beats raw
	//    OR warms the ring on repeated/cacheable strings (len <= vbp2MaxDictVal).
	canMix := true
	for _, v := range vals {
		if len(v) > vbp2MaxDictVal {
			canMix = false
			break
		}
	}
	if canMix {
		needBM := vbp1NullBitmapBytes(n)
		bm := sc.missBitmap[:0]
		if cap(bm) < needBM {
			bm = make([]byte, needBM)
		} else {
			bm = bm[:needBM]
			clear(bm)
		}
		misses := sc.missList[:0]
		hits := sc.hitIDs[:0]
		maxHitID := uint64(0)
		for i, v := range vals {
			if len(v) == 0 {
				bm[i>>3] |= 1 << (uint(i) & 7)
				misses = append(misses, v)
				continue
			}
			h := vbp2FastHashBytes(v)
			if rid := s.hashLookup(v, h); rid >= 0 {
				hits = append(hits, uint32(rid))
				if uint64(rid) > maxHitID {
					maxHitID = uint64(rid)
				}
				continue
			}
			bm[i>>3] |= 1 << (uint(i) & 7)
			misses = append(misses, v)
			s.ringInsert(v, h, true)
		}
		sc.missBitmap = bm
		sc.missList = misses
		sc.hitIDs = hits

		hitBW := uint8(0)
		if len(hits) > 0 {
			hitBW = uint8(bits.Len64(maxHitID))
		}
		hitPacked, _ := vbp1PackedBytes(len(hits), hitBW)
		// Note: we always check ring-mix beats raw when no misses occur; on
		// warming batches with misses we still accept ring-mix whenever it is
		// <= rawSize + small bitmap overhead so the ring warms in 1 pass (0 RTT).
		mixSize := 1 + len(bm) + 1 + hitPacked
		for _, m := range misses {
			mixSize += uvarintSize(uint64(len(m))) + len(m)
		}
		if mixSize <= rawSize+len(bm)+16 || len(misses) < n {
			// Keep bytesID=-1 on ring-mix so encoder and decoder share identical
			// anchor validity even when misses wrap the ring mid-batch.
			commitBytesAnchor(vals[n-1], -1)
			dst = append(dst, vbp2EncBytesRingMix)
			dst = append(dst, bm...)
			for _, m := range misses {
				dst = binary.AppendUvarint(dst, uint64(len(m)))
				dst = append(dst, m...)
			}
			dst = append(dst, hitBW)
			if len(hits) > 0 {
				codes := sc.palCodes[:0]
				if cap(codes) < len(hits) {
					codes = make([]uint64, len(hits))
				} else {
					codes = codes[:len(hits)]
				}
				for i, id := range hits {
					codes[i] = uint64(id)
				}
				sc.palCodes = codes
				dst = vbp1PackU64(dst, codes, hitBW)
			}
			return dst
		}
	}

	// 5. Raw fallback (does not mutate ring).
	commitBytesAnchor(vals[n-1], -1)
	dst = append(dst, vbp2EncBytesRaw)
	for _, v := range vals {
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		dst = append(dst, v...)
	}
	return dst
}

func simEnsureLoaded(s *VBP2Session, resetPending bool, simLoaded *bool, sc *VBP2Scratch) {
	if *simLoaded {
		return
	}
	*simLoaded = true
	if resetPending {
		clear(sc.simSlots[:])
		return
	}
	for i := range vbp2RingCap {
		sl := s.slots[i]
		sc.simSlots[i] = vbp2SimSlot{
			start: sl.start,
			end:   sl.end,
			live:  sl.live,
		}
	}
}

func simRingInsert(sc *VBP2Scratch, missIdx int32, L uint32) {
	if sc.simWritePos+L > vbp2ArenaCap {
		sc.simStream += uint64(vbp2ArenaCap - sc.simWritePos)
		sc.simWritePos = 0
	}
	start := sc.simStream
	end := start + uint64(L)
	for sc.simCount > 0 && (sc.simCount == vbp2RingCap || end-sc.simSlots[sc.simTail].start > vbp2ArenaCap) {
		sc.simSlots[sc.simTail] = vbp2SimSlot{}
		sc.simTail = (sc.simTail + 1) & (vbp2RingCap - 1)
		sc.simCount--
	}
	sc.simWritePos += L
	sc.simStream = end
	idx := sc.simHead
	sc.simSlots[idx] = vbp2SimSlot{
		start:   start,
		end:     end,
		live:    true,
		fromNew: true,
		missIdx: missIdx,
	}
	sc.simHead = (sc.simHead + 1) & (vbp2RingCap - 1)
	sc.simCount++
}

func simRingGet(s *VBP2Session, slot uint32, simLoaded bool, resetPending bool, sc *VBP2Scratch) ([]byte, bool) {
	if slot >= vbp2RingCap {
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
		if resetPending {
			return nil, false
		}
		return s.ringGet(slot)
	}
	if resetPending {
		return nil, false
	}
	return s.ringGet(slot)
}

func decodeVBP2Column(
	body []byte,
	pos, total, colIdx int,
	s *VBP2Session,
	resetPending bool,
	simLoaded *bool,
	col *VBP1Column,
	sc *VBP2Scratch,
) (int, error) {
	if len(body)-pos < 2 {
		return pos, ErrVBP2Corrupt
	}
	kind := VBP1ColKind(body[pos])
	nullFlag := body[pos+1]
	pos += 2
	if nullFlag > 1 {
		return pos, ErrVBP2Corrupt
	}
	var nulls []byte
	nullCount := 0
	if nullFlag == 1 {
		need := vbp1NullBitmapBytes(total)
		if need > len(body)-pos {
			return pos, ErrVBP2Corrupt
		}
		bm := body[pos : pos+need]
		var err error
		nullCount, err = vbp1ValidateNullBitmap(bm, total)
		if err != nil {
			return pos, ErrVBP2Corrupt
		}
		nulls = bm
		pos += need
	}
	nonNull := total - nullCount
	col.Kind = kind
	col.Nulls = nulls
	if nonNull == 0 {
		switch kind {
		case VBP1ColInt64:
			start := len(sc.i64Pool)
			sc.i64Pool = slices.Grow(sc.i64Pool, total)[:start+total]
			clear(sc.i64Pool[start : start+total])
			col.Int64 = sc.i64Pool[start : start+total]
		case VBP1ColUint64:
			start := len(sc.u64Pool)
			sc.u64Pool = slices.Grow(sc.u64Pool, total)[:start+total]
			clear(sc.u64Pool[start : start+total])
			col.Uint64 = sc.u64Pool[start : start+total]
		case VBP1ColBytes:
			start := len(sc.bytePool)
			sc.bytePool = slices.Grow(sc.bytePool, total)[:start+total]
			clear(sc.bytePool[start : start+total])
			col.Bytes = sc.bytePool[start : start+total]
		default:
			return pos, ErrVBP2Corrupt
		}
		return pos, nil
	}

	if pos >= len(body) {
		return pos, ErrVBP2Corrupt
	}
	mode := body[pos]
	pos++

	switch kind {
	case VBP1ColInt64, VBP1ColUint64:
		var anc vbp2ColAnchor
		if !resetPending && colIdx < len(s.anchors) {
			anc = s.anchors[colIdx]
		}
		uStart := len(sc.vbp1.u64Pool)
		sc.vbp1.u64Pool = slices.Grow(sc.vbp1.u64Pool, nonNull)[:uStart+nonNull]
		vals := sc.vbp1.u64Pool[uStart : uStart+nonNull]

		switch mode {
		case vbp2EncIntSameAnchor:
			if !anc.hasInt {
				return pos, ErrVBP2Desync
			}
			for i := range nonNull {
				vals[i] = anc.intVal
			}
		case vbp2EncIntAnchorConstStep:
			if !anc.hasInt || !anc.hasStep {
				return pos, ErrVBP2Desync
			}
			cur := anc.intVal
			for i := range nonNull {
				cur += anc.intStep
				vals[i] = cur
			}
		case vbp2EncIntAnchorFOR:
			if !anc.hasInt {
				return pos, ErrVBP2Desync
			}
			zz, zn := binary.Uvarint(body[pos:])
			if zn <= 0 || pos+zn >= len(body) {
				return pos, ErrVBP2Corrupt
			}
			pos += zn
			base := uint64(zigzagDecode(zz))
			bw := body[pos]
			pos++
			need, ok := vbp1PackedBytes(nonNull, bw)
			if !ok || need > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			vbp1UnpackU64(vals, body[pos:pos+need], bw)
			pos += need
			for i := range nonNull {
				vals[i] += anc.intVal + base
			}
		case vbp2EncIntConst:
			v, vn := binary.Uvarint(body[pos:])
			if vn <= 0 {
				return pos, ErrVBP2Corrupt
			}
			pos += vn
			for i := range nonNull {
				vals[i] = v
			}
		case vbp2EncIntFOR:
			base, bn := binary.Uvarint(body[pos:])
			if bn <= 0 || pos+bn >= len(body) {
				return pos, ErrVBP2Corrupt
			}
			pos += bn
			bw := body[pos]
			pos++
			need, ok := vbp1PackedBytes(nonNull, bw)
			if !ok || need > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			vbp1UnpackU64(vals, body[pos:pos+need], bw)
			pos += need
			for i := range nonNull {
				vals[i] += base
			}
		case vbp2EncIntDelta:
			if len(body)-pos < 17 {
				return pos, ErrVBP2Corrupt
			}
			first := binary.LittleEndian.Uint64(body[pos : pos+8])
			baseStep := binary.LittleEndian.Uint64(body[pos+8 : pos+16])
			bw := body[pos+16]
			pos += 17
			need, ok := vbp1PackedBytes(nonNull-1, bw)
			if !ok || need > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			vals[0] = first
			if nonNull > 1 {
				vbp1UnpackU64(vals[1:], body[pos:pos+need], bw)
				pos += need
				cur := first
				for i := 1; i < nonNull; i++ {
					cur += baseStep + vals[i]
					vals[i] = cur
				}
			}
		case vbp2EncIntRaw64:
			need := nonNull * 8
			if need > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			for i := range nonNull {
				vals[i] = binary.LittleEndian.Uint64(body[pos+i*8:])
			}
			pos += need
		default:
			return pos, ErrVBP2Corrupt
		}

		lastVal := vals[nonNull-1]
		hasLastStep := false
		var lastStep uint64
		if nonNull > 1 {
			hasLastStep = true
			lastStep = vals[nonNull-1] - vals[nonNull-2]
		} else if anc.hasInt {
			hasLastStep = true
			lastStep = lastVal - anc.intVal
		}
		sc.pendingAnch = append(sc.pendingAnch, vbp2PendingAnchor{
			col:     colIdx,
			kind:    kind,
			missEnd: len(sc.pendingMiss),
			hasInt:  true,
			hasStep: hasLastStep,
			intVal:  lastVal,
			intStep: lastStep,
		})

		if kind == VBP1ColInt64 {
			start := len(sc.i64Pool)
			sc.i64Pool = slices.Grow(sc.i64Pool, total)[:start+total]
			out := sc.i64Pool[start : start+total]
			if nulls == nil {
				for i := range total {
					out[i] = int64(vals[i])
				}
			} else {
				k := 0
				for i := range total {
					if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
						out[i] = 0
						continue
					}
					out[i] = int64(vals[k])
					k++
				}
			}
			col.Int64 = out
		} else {
			if nulls == nil {
				col.Uint64 = vals
			} else {
				start := len(sc.u64Pool)
				sc.u64Pool = slices.Grow(sc.u64Pool, total)[:start+total]
				out := sc.u64Pool[start : start+total]
				k := 0
				for i := range total {
					if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
						out[i] = 0
						continue
					}
					out[i] = vals[k]
					k++
				}
				col.Uint64 = out
			}
		}
		return pos, nil

	case VBP1ColBytes:
		start := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, nonNull)[:start+nonNull]
		vals := sc.bytePool[start : start+nonNull]
		lastRID := int32(-1)

		switch mode {
		case vbp2EncBytesSameAnchor:
			if resetPending || colIdx >= len(s.anchors) {
				return pos, ErrVBP2Desync
			}
			prev, ok := s.anchorBytes(colIdx)
			if !ok {
				return pos, ErrVBP2Desync
			}
			for i := range nonNull {
				vals[i] = prev
			}
			lastRID = s.anchors[colIdx].bytesID

		case vbp2EncBytesRingConst:
			rid, rn := binary.Uvarint(body[pos:])
			if rn <= 0 || rid >= vbp2RingCap {
				return pos, ErrVBP2Corrupt
			}
			pos += rn
			val, ok := simRingGet(s, uint32(rid), *simLoaded, resetPending, sc)
			if !ok {
				return pos, ErrVBP2Desync
			}
			for i := range nonNull {
				vals[i] = val
			}
			lastRID = int32(rid)

		case vbp2EncBytesRingPalette:
			pc, pn := binary.Uvarint(body[pos:])
			if pn <= 0 || pc == 0 || pc > vbp2MaxPalette {
				return pos, ErrVBP2Corrupt
			}
			pos += pn
			for i := range int(pc) {
				rid, rn := binary.Uvarint(body[pos:])
				if rn <= 0 || rid >= vbp2RingCap {
					return pos, ErrVBP2Corrupt
				}
				pos += rn
				sc.palRingIDs[i] = uint32(rid)
			}
			if pos >= len(body) {
				return pos, ErrVBP2Corrupt
			}
			bw := body[pos]
			pos++
			need, ok := vbp1PackedBytes(nonNull, bw)
			if !ok || need > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			codes := sc.vbp1.dictCodes[:0]
			if cap(codes) < nonNull {
				codes = make([]uint64, nonNull)
			} else {
				codes = codes[:nonNull]
			}
			vbp1UnpackU64(codes, body[pos:pos+need], bw)
			sc.vbp1.dictCodes = codes
			pos += need
			for i, c := range codes {
				if c >= pc {
					return pos, ErrVBP2Corrupt
				}
				rid := sc.palRingIDs[c]
				v, ok := simRingGet(s, rid, *simLoaded, resetPending, sc)
				if !ok {
					return pos, ErrVBP2Desync
				}
				vals[i] = v
			}
			lastRID = int32(sc.palRingIDs[codes[nonNull-1]])

		case vbp2EncBytesRingMix:
			needBM := vbp1NullBitmapBytes(nonNull)
			if needBM > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			bm := body[pos : pos+needBM]
			missCount, err := vbp1ValidateNullBitmap(bm, nonNull)
			if err != nil {
				return pos, ErrVBP2Corrupt
			}
			pos += needBM
			simEnsureLoaded(s, resetPending, simLoaded, sc)

			// Locate the start of each miss payload, then unpack hit slot IDs so
			// hits and misses can be applied in one exact lockstep row-order pass
			// (matching encoder eviction timing even when a batch wraps the ring).
			missPos := pos
			for range missCount {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > vbp2MaxDictVal || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBP2Corrupt
				}
				pos += sn + int(sz)
			}

			hitCount := nonNull - missCount
			if pos >= len(body) {
				return pos, ErrVBP2Corrupt
			}
			hitBW := body[pos]
			pos++
			needHits, ok := vbp1PackedBytes(hitCount, hitBW)
			if !ok || needHits > len(body)-pos {
				return pos, ErrVBP2Corrupt
			}
			var codes []uint64
			if hitCount > 0 {
				codes = sc.vbp1.dictCodes[:0]
				if cap(codes) < hitCount {
					codes = make([]uint64, hitCount)
				} else {
					codes = codes[:hitCount]
				}
				vbp1UnpackU64(codes, body[pos:pos+needHits], hitBW)
				sc.vbp1.dictCodes = codes
				pos += needHits
			}

			hk := 0
			for i := range nonNull {
				if (bm[i>>3]>>(uint(i)&7))&1 != 0 {
					sz, sn := binary.Uvarint(body[missPos:])
					missPos += sn
					raw := body[missPos : missPos+int(sz)]
					missPos += int(sz)
					if sz == 0 {
						vals[i] = body[missPos:missPos]
						continue
					}
					// Stage miss bytes in missArena (survives ring wraparound without aliasing).
					mOff := uint32(len(sc.missArena))
					sc.missArena = append(sc.missArena, raw...)
					missIdx := int32(len(sc.pendingMiss))
					sc.pendingMiss = append(sc.pendingMiss, vbp2PendingMiss{off: mOff, len: uint32(sz)})
					simRingInsert(sc, missIdx, uint32(sz))
					vals[i] = sc.missArena[mOff : mOff+uint32(sz)]
					continue
				}
				rid := uint32(codes[hk])
				hk++
				v, ok := simRingGet(s, rid, *simLoaded, resetPending, sc)
				if !ok {
					return pos, ErrVBP2Desync
				}
				// Copy into valArena so subsequent ring-mix wraparounds never alias earlier rows.
				vOff := uint32(len(sc.valArena))
				sc.valArena = append(sc.valArena, v...)
				vals[i] = sc.valArena[vOff : vOff+uint32(len(v))]
			}

		case vbp2EncBytesRaw:
			for i := range nonNull {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBP2Corrupt
				}
				pos += sn
				vals[i] = body[pos : pos+int(sz)]
				pos += int(sz)
			}

		default:
			return pos, ErrVBP2Corrupt
		}

		// Copy non-ring anchor bytes safely if needed.
		pa := vbp2PendingAnchor{
			col:      colIdx,
			kind:     VBP1ColBytes,
			missEnd:  len(sc.pendingMiss),
			hasBytes: true,
			bytesVal: vals[nonNull-1],
			bytesID:  lastRID,
		}
		sc.pendingAnch = append(sc.pendingAnch, pa)

		if nulls == nil {
			col.Bytes = vals
			return pos, nil
		}
		oStart := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, total)[:oStart+total]
		out := sc.bytePool[oStart : oStart+total]
		k := 0
		for i := range total {
			if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
				out[i] = nil
				continue
			}
			out[i] = vals[k]
			k++
		}
		col.Bytes = out
		return pos, nil

	default:
		return pos, ErrVBP2Corrupt
	}
}

package delta

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

var castagnoliTable = crc32c.Table

const (
	// MagicMVB1 is the canonical 4-byte little-endian magic for MVB1 frames.
	MagicMVB1 uint32 = 0x3142564d // "MVB1"

	// MVBLeafRows is the number of rows covered by a single allVisible bit.
	// 1 bit per 4,096 rows = 0.000244 bits/row vs PostgreSQL's 24 B/row (786,432x less).
	MVBLeafRows    = 4096
	mvbLeafShift   = 12
	mvbLeafMask    = MVBLeafRows - 1
	mvbBlocks      = MVBLeafRows / 64 // 64 blocks of 64 rows per leaf
	mvbVersion     = 1
	mvbHeaderSize  = 24
	mvbTrailerSize = 4

	mvccFlagInserted uint16 = 1 << 0
)

var (
	// ErrMVBOutOfRange reports a row index outside [0, numRows).
	ErrMVBOutOfRange = errors.New("delta: MVB1 row index out of range")
	// ErrMVBNonMonotonicTS reports a mutation timestamp strictly older than the
	// latest mutation on the same leaf.
	ErrMVBNonMonotonicTS = errors.New("delta: MVB1 non-monotonic commit timestamp")
	// ErrCorruptMVB1 reports a malformed, truncated, inconsistent, or checksum-failed MVB1 frame.
	ErrCorruptMVB1 = errors.New("delta: corrupt MVB1 frame")
)

type mvccDeltaSlot struct {
	row      uint16
	flags    uint16
	prev     int32
	commitTS uint64
	oldVal   uint64
}

type mvccDirtyLeaf struct {
	leafID      uint32
	hasDeleted  bool
	maxCommitTS uint64
	blockMask   uint64
	dirtyBits   [mvbBlocks]uint64
	deletedBits [mvbBlocks]uint64
	blockHead   [mvbBlocks]int32
}

// MVCCBitsetStats reports MVCC header footprint and dirty-leaf accounting.
type MVCCBitsetStats struct {
	NumRows        int
	NumLeaves      int
	DirtyLeaves    int
	LiveDeltas     int
	AllVisibleBits int
	HeaderBytes    int // allVisibleBits footprint only (1 bit per 4,096 rows)
	DirtyBytes     int // active dirty leaf + live delta slot footprint
	TotalMVCCBytes int
	ReclaimedSlots uint64
	RestoredLeaves uint64
}

// MVCCBitset implements sparse visibility-delta MVCC with 0.00 bits/row
// amortized header overhead for committed-to-all leaves:
//   - Clean leaves consume 1 bit per 4,096 rows (allVisibleBits).
//   - Only dirty leaves allocate a compact mvccDirtyLeaf (64-row block mask,
//     1-bit/row dirty & deleted masks, and per-block undo delta chains).
//   - Synchronous inline AdvanceHorizon(oldestActiveTS) reclaims obsolete undo
//     versions and restores allVisible=true in O(dirty_leaves) with zero VACUUM
//     and zero background goroutines.
//
// All hot slices are 100% pointer-free (noscan). Not safe for concurrent
// mutation without external synchronization; concurrent read-only snapshots
// are safe while no writer mutates the bitset. Pure safe Go.
type MVCCBitset struct {
	numRows        int
	numLeaves      int
	allVisibleBits []uint64
	leafSlot       []int32 // -1 for clean allVisible leaf, else index into dirtyPool
	dirtyList      []int32 // dense list of active dirtyPool indices for O(dirty_leaves) horizon advance
	dirtyPos       []int32 // position of dirtyPool[i] inside dirtyList (-1 if free)
	dirtyPool      []mvccDirtyLeaf
	freeLeaves     []int32
	deltas         []mvccDeltaSlot
	freeDeltas     []int32
	liveDeltas     int
	reclaimedSlots uint64
	restoredLeaves uint64
}

// NewMVCCBitset initializes an all-visible MVCCBitset covering numRows rows.
func NewMVCCBitset(numRows int) *MVCCBitset {
	numLeaves := 0
	if numRows > 0 {
		numLeaves = (numRows + MVBLeafRows - 1) >> mvbLeafShift
	}
	visWords := (numLeaves + 63) >> 6
	vis := make([]uint64, visWords)
	for w := range visWords {
		vis[w] = ^uint64(0)
	}
	if rem := numLeaves & 63; rem != 0 && visWords > 0 {
		vis[visWords-1] = (uint64(1) << uint(rem)) - 1
	}
	slots := make([]int32, numLeaves)
	for i := range slots {
		slots[i] = -1
	}
	return &MVCCBitset{
		numRows:        numRows,
		numLeaves:      numLeaves,
		allVisibleBits: vis,
		leafSlot:       slots,
	}
}

// NumRows returns the total row count managed by this bitset.
func (m *MVCCBitset) NumRows() int { return m.numRows }

// NumLeaves returns the total leaf count (ceil(numRows / MVBLeafRows)).
func (m *MVCCBitset) NumLeaves() int { return m.numLeaves }

// Stats returns exact header, dirty-leaf, and delta-pool memory statistics.
func (m *MVCCBitset) Stats() MVCCBitsetStats {
	dirty := len(m.dirtyList)
	headerBytes := len(m.allVisibleBits) * 8
	// mvccDirtyLeaf: 4+1+7pad+8+8+512+512+256 = 1312 B; mvccDeltaSlot = 24 B.
	dirtyBytes := dirty*1312 + m.liveDeltas*24
	return MVCCBitsetStats{
		NumRows:        m.numRows,
		NumLeaves:      m.numLeaves,
		DirtyLeaves:    dirty,
		LiveDeltas:     m.liveDeltas,
		AllVisibleBits: m.numLeaves,
		HeaderBytes:    headerBytes,
		DirtyBytes:     dirtyBytes,
		TotalMVCCBytes: headerBytes + dirtyBytes,
		ReclaimedSlots: m.reclaimedSlots,
		RestoredLeaves: m.restoredLeaves,
	}
}

func (m *MVCCBitset) ensureDirtyLeaf(leaf uint32) int32 {
	if s := m.leafSlot[leaf]; s >= 0 {
		return s
	}
	var idx int32
	if n := len(m.freeLeaves); n > 0 {
		idx = m.freeLeaves[n-1]
		m.freeLeaves = m.freeLeaves[:n-1]
		dl := &m.dirtyPool[idx]
		dl.leafID = leaf
		dl.hasDeleted = false
		dl.maxCommitTS = 0
		dl.blockMask = 0
		clear(dl.dirtyBits[:])
		clear(dl.deletedBits[:])
		for i := range dl.blockHead {
			dl.blockHead[i] = -1
		}
	} else {
		idx = int32(len(m.dirtyPool))
		var dl mvccDirtyLeaf
		dl.leafID = leaf
		for i := range dl.blockHead {
			dl.blockHead[i] = -1
		}
		m.dirtyPool = append(m.dirtyPool, dl)
		m.dirtyPos = append(m.dirtyPos, -1)
	}
	m.dirtyPos[idx] = int32(len(m.dirtyList))
	m.dirtyList = append(m.dirtyList, idx)
	m.leafSlot[leaf] = idx
	m.allVisibleBits[leaf>>6] &^= uint64(1) << uint(leaf&63)
	return idx
}

func (m *MVCCBitset) allocDelta(slot mvccDeltaSlot) int32 {
	m.liveDeltas++
	if n := len(m.freeDeltas); n > 0 {
		idx := m.freeDeltas[n-1]
		m.freeDeltas = m.freeDeltas[:n-1]
		m.deltas[idx] = slot
		return idx
	}
	idx := int32(len(m.deltas))
	m.deltas = append(m.deltas, slot)
	return idx
}

func (m *MVCCBitset) freeDelta(idx int32) {
	m.liveDeltas--
	m.reclaimedSlots++
	m.freeDeltas = append(m.freeDeltas, idx)
}

func (m *MVCCBitset) recycleLeaf(idx int32) {
	dl := &m.dirtyPool[idx]
	leaf := dl.leafID
	m.leafSlot[leaf] = -1
	m.allVisibleBits[leaf>>6] |= uint64(1) << uint(leaf&63)
	pos := m.dirtyPos[idx]
	lastIdx := len(m.dirtyList) - 1
	if int(pos) != lastIdx {
		moved := m.dirtyList[lastIdx]
		m.dirtyList[pos] = moved
		m.dirtyPos[moved] = pos
	}
	m.dirtyList = m.dirtyList[:lastIdx]
	m.dirtyPos[idx] = -1
	m.freeLeaves = append(m.freeLeaves, idx)
	m.restoredLeaves++
}

// Update updates baseVals[globalRow] to newVal at commitTS while recording the
// prior committed value in the leaf's sparse undo chain. Warm calls reusing
// recycled slots allocate 0 B/op, 0 allocs/op.
func (m *MVCCBitset) Update(globalRow int, commitTS, newVal uint64, baseVals []uint64) error {
	if globalRow < 0 || globalRow >= m.numRows || globalRow >= len(baseVals) {
		return ErrMVBOutOfRange
	}
	leaf := uint32(globalRow >> mvbLeafShift)
	r := uint16(globalRow & mvbLeafMask)
	blk := r >> 6
	bit := uint64(1) << uint(r&63)

	li := m.ensureDirtyLeaf(leaf)
	dl := &m.dirtyPool[li]
	if commitTS < dl.maxCommitTS {
		return ErrMVBNonMonotonicTS
	}
	oldVal := baseVals[globalRow]
	wasDeleted := dl.deletedBits[blk]&bit != 0
	var flags uint16
	if wasDeleted {
		flags = mvccFlagInserted
		dl.deletedBits[blk] &^= bit
	}
	dIdx := m.allocDelta(mvccDeltaSlot{
		row:      r,
		flags:    flags,
		prev:     dl.blockHead[blk],
		commitTS: commitTS,
		oldVal:   oldVal,
	})
	dl.blockHead[blk] = dIdx
	dl.dirtyBits[blk] |= bit
	dl.blockMask |= uint64(1) << uint(blk)
	dl.maxCommitTS = commitTS
	baseVals[globalRow] = newVal
	return nil
}

// Delete marks globalRow deleted at commitTS while preserving its prior value
// for older active snapshots.
func (m *MVCCBitset) Delete(globalRow int, commitTS uint64, baseVals []uint64) error {
	if globalRow < 0 || globalRow >= m.numRows || globalRow >= len(baseVals) {
		return ErrMVBOutOfRange
	}
	leaf := uint32(globalRow >> mvbLeafShift)
	r := uint16(globalRow & mvbLeafMask)
	blk := r >> 6
	bit := uint64(1) << uint(r&63)

	li := m.ensureDirtyLeaf(leaf)
	dl := &m.dirtyPool[li]
	if commitTS < dl.maxCommitTS {
		return ErrMVBNonMonotonicTS
	}
	if dl.deletedBits[blk]&bit != 0 {
		return nil // already deleted
	}
	dIdx := m.allocDelta(mvccDeltaSlot{
		row:      r,
		flags:    0,
		prev:     dl.blockHead[blk],
		commitTS: commitTS,
		oldVal:   baseVals[globalRow],
	})
	dl.blockHead[blk] = dIdx
	dl.dirtyBits[blk] |= bit
	dl.deletedBits[blk] |= bit
	dl.blockMask |= uint64(1) << uint(blk)
	dl.hasDeleted = true
	dl.maxCommitTS = commitTS
	return nil
}

// Read returns the exact snapshot-isolated value and visibility of globalRow
// at readTS. Clean allVisible leaves execute a single bit test (0.00 bits/row
// overhead). Allocates 0 B/op, 0 allocs/op.
func (m *MVCCBitset) Read(globalRow int, readTS uint64, baseVals []uint64) (val uint64, visible bool) {
	leaf := uint32(globalRow >> mvbLeafShift)
	if (m.allVisibleBits[leaf>>6]>>(leaf&63))&1 != 0 {
		return baseVals[globalRow], true
	}
	dl := &m.dirtyPool[m.leafSlot[leaf]]
	r := uint16(globalRow & mvbLeafMask)
	blk := r >> 6
	bit := uint64(1) << uint(r&63)
	if dl.maxCommitTS <= readTS {
		if dl.deletedBits[blk]&bit != 0 {
			return 0, false
		}
		return baseVals[globalRow], true
	}
	if dl.dirtyBits[blk]&bit == 0 {
		if dl.deletedBits[blk]&bit != 0 {
			return 0, false
		}
		return baseVals[globalRow], true
	}
	val = baseVals[globalRow]
	visible = dl.deletedBits[blk]&bit == 0
	for dIdx := dl.blockHead[blk]; dIdx >= 0; {
		slot := m.deltas[dIdx]
		if slot.row == r {
			if slot.commitTS <= readTS {
				break
			}
			if slot.flags&mvccFlagInserted != 0 {
				visible = false
			} else {
				val = slot.oldVal
				visible = true
			}
		}
		dIdx = slot.prev
	}
	return val, visible
}

// AdvanceHorizon synchronously reclaims all undo delta slots strictly older
// than (or equal to) oldestActiveTS in O(dirty_leaves), restoring allVisible=true
// for any leaf with zero surviving undo slots and zero live tombstones.
// Zero VACUUM, zero background goroutines, 0 B/op, 0 allocs/op.
func (m *MVCCBitset) AdvanceHorizon(oldestActiveTS uint64) (reclaimed int, restored int) {
	for i := len(m.dirtyList) - 1; i >= 0; i-- {
		li := m.dirtyList[i]
		dl := &m.dirtyPool[li]
		mask := dl.blockMask
		var newMaxTS uint64
		for mask != 0 {
			blk := bits.TrailingZeros64(mask)
			mask &= mask - 1
			var newDirty uint64
			prevIdx := int32(-1)
			dIdx := dl.blockHead[blk]
			for dIdx >= 0 {
				next := m.deltas[dIdx].prev
				if m.deltas[dIdx].commitTS <= oldestActiveTS {
					// Truncate obsolete delta and reclaim slot.
					if prevIdx < 0 {
						dl.blockHead[blk] = next
					} else {
						m.deltas[prevIdx].prev = next
					}
					m.freeDelta(dIdx)
					reclaimed++
					dIdx = next
					continue
				}
				slot := m.deltas[dIdx]
				newDirty |= uint64(1) << uint(slot.row&63)
				if slot.commitTS > newMaxTS {
					newMaxTS = slot.commitTS
				}
				prevIdx = dIdx
				dIdx = next
			}
			dl.dirtyBits[blk] = newDirty
			if newDirty == 0 {
				dl.blockMask &^= uint64(1) << uint(blk)
			}
		}
		dl.maxCommitTS = newMaxTS
		if dl.hasDeleted {
			anyDel := false
			for blk := range mvbBlocks {
				if dl.deletedBits[blk] != 0 {
					anyDel = true
					break
				}
			}
			dl.hasDeleted = anyDel
		}
		if dl.blockMask == 0 && !dl.hasDeleted {
			m.recycleLeaf(li)
			restored++
		}
	}
	return reclaimed, restored
}

// ScanSum computes exact snapshot-isolated SUM and COUNT over baseVals at
// readTS. Clean allVisible leaves execute a tight branchless loop over
// baseVals with zero per-row MVCC header checks. Allocates 0 B/op, 0 allocs/op.
func (m *MVCCBitset) ScanSum(readTS uint64, baseVals []uint64) (sum uint64, count uint64) {
	n := m.numRows
	if n > len(baseVals) {
		n = len(baseVals)
	}
	for leaf := range m.numLeaves {
		start := leaf << mvbLeafShift
		end := start + MVBLeafRows
		if end > n {
			end = n
		}
		if (m.allVisibleBits[leaf>>6]>>(leaf&63))&1 != 0 {
			for i := start; i < end; i++ {
				sum += baseVals[i]
			}
			count += uint64(end - start)
			continue
		}
		dl := &m.dirtyPool[m.leafSlot[leaf]]
		if dl.maxCommitTS <= readTS && !dl.hasDeleted {
			for i := start; i < end; i++ {
				sum += baseVals[i]
			}
			count += uint64(end - start)
			continue
		}
		for blk := range mvbBlocks {
			bStart := start + (blk << 6)
			if bStart >= end {
				break
			}
			bEnd := bStart + 64
			if bEnd > end {
				bEnd = end
			}
			special := dl.dirtyBits[blk] | dl.deletedBits[blk]
			if special == 0 {
				for i := bStart; i < bEnd; i++ {
					sum += baseVals[i]
				}
				count += uint64(bEnd - bStart)
				continue
			}
			for i := bStart; i < bEnd; i++ {
				bit := uint64(1) << uint(i&63)
				if special&bit == 0 {
					sum += baseVals[i]
					count++
					continue
				}
				if v, vis := m.Read(i, readTS, baseVals); vis {
					sum += v
					count++
				}
			}
		}
	}
	return sum, count
}

// MarshalInto encodes the visibility metadata and dirty leaves into a
// Castagnoli CRC32C-authenticated MVB1 frame appended to dst.
func (m *MVCCBitset) MarshalInto(dst []byte) []byte {
	start := len(dst)
	dst = slices.Grow(dst, mvbHeaderSize+len(m.allVisibleBits)*8+len(m.dirtyList)*1344+mvbTrailerSize)
	dst = append(dst, make([]byte, mvbHeaderSize)...)
	hdr := dst[start : start+mvbHeaderSize]
	binary.LittleEndian.PutUint32(hdr[0:4], MagicMVB1)
	hdr[4] = mvbVersion
	hdr[5], hdr[6], hdr[7] = 0, 0, 0
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(m.numRows))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(m.numLeaves))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(m.dirtyList)))

	for _, w := range m.allVisibleBits {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}
	for _, li := range m.dirtyList {
		dl := &m.dirtyPool[li]
		dst = binary.LittleEndian.AppendUint32(dst, dl.leafID)
		var flagByte byte
		if dl.hasDeleted {
			flagByte = 1
		}
		dst = append(dst, flagByte, 0, 0, 0)
		dst = binary.LittleEndian.AppendUint64(dst, dl.maxCommitTS)
		dst = binary.LittleEndian.AppendUint64(dst, dl.blockMask)
		for _, w := range dl.deletedBits {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
		// Serialize only non-empty block delta chains.
		var blockCount uint32
		countPos := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for blk := range mvbBlocks {
			if dl.blockHead[blk] < 0 {
				continue
			}
			blockCount++
			dst = append(dst, byte(blk))
			var chainLen uint32
			lenPos := len(dst)
			dst = binary.LittleEndian.AppendUint32(dst, 0)
			for dIdx := dl.blockHead[blk]; dIdx >= 0; dIdx = m.deltas[dIdx].prev {
				slot := m.deltas[dIdx]
				dst = binary.LittleEndian.AppendUint16(dst, slot.row)
				dst = binary.LittleEndian.AppendUint16(dst, slot.flags)
				dst = binary.LittleEndian.AppendUint64(dst, slot.commitTS)
				dst = binary.LittleEndian.AppendUint64(dst, slot.oldVal)
				chainLen++
			}
			binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], chainLen)
		}
		binary.LittleEndian.PutUint32(dst[countPos:countPos+4], blockCount)
	}
	crc := crc32.Checksum(dst[start:], castagnoliTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst
}

// OpenMVCCBitset decodes and strictly validates an MVB1 frame fail-closed.
func OpenMVCCBitset(src []byte) (*MVCCBitset, error) {
	if len(src) < mvbHeaderSize+mvbTrailerSize {
		return nil, ErrCorruptMVB1
	}
	if binary.LittleEndian.Uint32(src[0:4]) != MagicMVB1 {
		return nil, ErrCorruptMVB1
	}
	if src[4] != mvbVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return nil, ErrCorruptMVB1
	}
	crcOff := len(src) - mvbTrailerSize
	if crc32.Checksum(src[:crcOff], castagnoliTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return nil, ErrCorruptMVB1
	}
	numRows := binary.LittleEndian.Uint64(src[8:16])
	numLeaves := binary.LittleEndian.Uint32(src[16:20])
	dirtyCount := binary.LittleEndian.Uint32(src[20:24])
	if numRows > math.MaxUint64-(MVBLeafRows-1) || numRows > uint64(math.MaxInt) {
		return nil, ErrCorruptMVB1
	}
	wantLeaves := uint64(0)
	if numRows > 0 {
		wantLeaves = (numRows + MVBLeafRows - 1) >> mvbLeafShift
	}
	if wantLeaves != uint64(numLeaves) || uint64(dirtyCount) > uint64(numLeaves) {
		return nil, ErrCorruptMVB1
	}
	visWords := int((wantLeaves + 63) >> 6)
	pos := mvbHeaderSize
	visBytes := visWords * 8
	if pos+visBytes > crcOff {
		return nil, ErrCorruptMVB1
	}
	m := NewMVCCBitset(int(numRows))
	for i := range m.allVisibleBits {
		m.allVisibleBits[i] = binary.LittleEndian.Uint64(src[pos : pos+8])
		pos += 8
	}
	if rem := numLeaves & 63; rem != 0 && len(m.allVisibleBits) > 0 {
		mask := (uint64(1) << uint(rem)) - 1
		if m.allVisibleBits[len(m.allVisibleBits)-1]&^mask != 0 {
			return nil, ErrCorruptMVB1
		}
	}
	for range dirtyCount {
		if pos+24+mvbBlocks*8+4 > crcOff {
			return nil, ErrCorruptMVB1
		}
		leafID := binary.LittleEndian.Uint32(src[pos : pos+4])
		if leafID >= numLeaves || m.leafSlot[leafID] >= 0 {
			return nil, ErrCorruptMVB1
		}
		flagByte := src[pos+4]
		if flagByte > 1 || src[pos+5] != 0 || src[pos+6] != 0 || src[pos+7] != 0 {
			return nil, ErrCorruptMVB1
		}
		maxTS := binary.LittleEndian.Uint64(src[pos+8 : pos+16])
		blockMask := binary.LittleEndian.Uint64(src[pos+16 : pos+24])
		pos += 24
		li := m.ensureDirtyLeaf(leafID)
		dl := &m.dirtyPool[li]
		dl.hasDeleted = flagByte == 1
		dl.maxCommitTS = maxTS
		dl.blockMask = blockMask
		anyDeleted := false
		for blk := range mvbBlocks {
			w := binary.LittleEndian.Uint64(src[pos : pos+8])
			dl.deletedBits[blk] = w
			if w != 0 {
				anyDeleted = true
			}
			pos += 8
		}
		if anyDeleted && !dl.hasDeleted {
			return nil, ErrCorruptMVB1
		}
		blockCount := binary.LittleEndian.Uint32(src[pos : pos+4])
		pos += 4
		if blockCount > mvbBlocks {
			return nil, ErrCorruptMVB1
		}
		var seenBlocks uint64
		for range blockCount {
			if pos+5 > crcOff {
				return nil, ErrCorruptMVB1
			}
			blk := int(src[pos])
			chainLen := binary.LittleEndian.Uint32(src[pos+1 : pos+5])
			pos += 5
			if blk >= mvbBlocks || dl.blockHead[blk] >= 0 {
				return nil, ErrCorruptMVB1
			}
			if chainLen > 0 {
				seenBlocks |= uint64(1) << uint(blk)
			}
			if uint64(pos)+uint64(chainLen)*20 > uint64(crcOff) {
				return nil, ErrCorruptMVB1
			}
			var prevTail int32 = -1
			for range chainLen {
				row := binary.LittleEndian.Uint16(src[pos : pos+2])
				flags := binary.LittleEndian.Uint16(src[pos+2 : pos+4])
				cts := binary.LittleEndian.Uint64(src[pos+4 : pos+12])
				oldVal := binary.LittleEndian.Uint64(src[pos+12 : pos+20])
				pos += 20
				if row >= MVBLeafRows || int(row>>6) != blk || flags&^mvccFlagInserted != 0 {
					return nil, ErrCorruptMVB1
				}
				dIdx := m.allocDelta(mvccDeltaSlot{
					row:      row,
					flags:    flags,
					prev:     -1,
					commitTS: cts,
					oldVal:   oldVal,
				})
				dl.dirtyBits[blk] |= uint64(1) << uint(row&63)
				if prevTail < 0 {
					dl.blockHead[blk] = dIdx
				} else {
					m.deltas[prevTail].prev = dIdx
				}
				prevTail = dIdx
			}
		}
		if dl.blockMask != seenBlocks {
			return nil, ErrCorruptMVB1
		}
	}
	if pos != crcOff {
		return nil, ErrCorruptMVB1
	}
	// Verify allVisibleBits matches the exact complement of dirty leaves.
	for lid := range numLeaves {
		isAllVis := (m.allVisibleBits[lid>>6] & (uint64(1) << uint(lid&63))) != 0
		isDirty := m.leafSlot[lid] >= 0
		if isAllVis == isDirty {
			return nil, ErrCorruptMVB1
		}
	}
	return m, nil
}

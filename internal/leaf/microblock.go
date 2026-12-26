// Package leaf implements a 64-row micro-block direct-addressable columnar
// leaf store (MBS1) with per-micro-block zone maps, O(1) single-row decode,
// copy-on-write single-micro-block patching, and a fail-closed Castagnoli CRC32C
// binary codec.
//
// Zero unsafe, zero CGO, and zero background goroutines are used. All warm
// reads, scans, patches, and encodes execute with 0 B/op, 0 allocs/op.
package leaf

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
)

const (
	// MicroBlockRows is the fixed row count inside each micro-block (one uint64 mask).
	MicroBlockRows = 64
	// LeafMicroBlocks is the maximum number of micro-blocks in one leaf (4,096 rows).
	LeafMicroBlocks = 64
	// LeafMaxRows is the maximum number of rows stored in one MicroBlockLeaf.
	LeafMaxRows = MicroBlockRows * LeafMicroBlocks

	mbsMagic      = "MBS1"
	mbsHeaderSize = 20
	mbsMetaSize   = 32
	mbsCRCSize    = 4
	mbsMaxPayload = 16 << 20
)

var mbsCRCTable = crc32c.Table

// Fail-closed errors returned by MBS1 operations.
var (
	ErrTooManyRows  = errors.New("leaf: row count exceeds LeafMaxRows (4096)")
	ErrOutOfBounds  = errors.New("leaf: row index out of bounds")
	ErrTruncated    = errors.New("mbs1: truncated frame")
	ErrTrailing     = errors.New("mbs1: trailing bytes")
	ErrBadMagic     = errors.New("mbs1: invalid magic")
	ErrBadHeaderCRC = errors.New("mbs1: header crc32c mismatch")
	ErrBadBodyCRC   = errors.New("mbs1: body crc32c mismatch")
	ErrCorrupt      = errors.New("mbs1: invalid micro-block metadata")
)

// MicroBlockHeader describes one 64-row FOR bit-packed micro-block.
// ValidMask bit j == 1 indicates row j is non-null; 0 indicates NULL.
// All fields are scalar so slices/arrays contain zero GC pointers.
type MicroBlockHeader struct {
	Min       int64
	Max       int64
	ValidMask uint64
	DataOff   uint32
	DataLen   uint16
	BitWidth  uint8
	RowCount  uint8
}

// MicroBlockLeaf stores up to 4,096 rows partitioned into 64 micro-blocks of
// 64 rows each. Backing storage is flat and pointer-free.
type MicroBlockLeaf struct {
	rows    int
	mbCount int
	headers [LeafMicroBlocks]MicroBlockHeader
	payload []byte
}

// ScanStats reports micro-block zone-map pruning effectiveness.
type ScanStats struct {
	BlocksTotal   int
	BlocksSkipped int
	BlocksScanned int
}

// BuildLeaf constructs a MicroBlockLeaf from up to 4,096 int64 values.
// If validMask is nil, all rows are treated as non-null.
func BuildLeaf(vals []int64, validMask []uint64) (*MicroBlockLeaf, error) {
	if len(vals) > LeafMaxRows {
		return nil, ErrTooManyRows
	}
	l := &MicroBlockLeaf{}
	if err := l.ResetBuild(vals, validMask); err != nil {
		return nil, err
	}
	return l, nil
}

// ResetBuild encodes vals into l reusing l.payload capacity when available.
func (l *MicroBlockLeaf) ResetBuild(vals []int64, validMask []uint64) error {
	n := len(vals)
	if n > LeafMaxRows {
		return ErrTooManyRows
	}
	mbCount := (n + MicroBlockRows - 1) / MicroBlockRows
	if validMask != nil && len(validMask) < mbCount {
		return ErrCorrupt
	}
	l.rows = n
	l.mbCount = mbCount
	l.payload = l.payload[:0]

	var scratch [MicroBlockRows]int64
	for mb := range l.mbCount {
		start := mb * MicroBlockRows
		end := min(start+MicroBlockRows, n)
		rc := end - start
		var vm uint64
		if validMask != nil {
			vm = validMask[mb]
			if rc < MicroBlockRows {
				vm &= (uint64(1) << uint(rc)) - 1
			}
		} else if rc == MicroBlockRows {
			vm = ^uint64(0)
		} else {
			vm = (uint64(1) << uint(rc)) - 1
		}
		copy(scratch[:rc], vals[start:end])
		for j := rc; j < MicroBlockRows; j++ {
			scratch[j] = 0
		}
		h := encodeMicroBlock(&l.payload, scratch[:rc], vm, -1)
		l.headers[mb] = h
	}
	return nil
}

func minMaxMasked(vals []int64, validMask uint64) (minV, maxV int64, empty bool) {
	first := true
	w := validMask
	for w != 0 {
		j := bits.TrailingZeros64(w)
		v := vals[j]
		if first {
			minV, maxV = v, v
			first = false
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		w &= w - 1
	}
	return minV, maxV, first
}

func encodeMicroBlock(payload *[]byte, vals []int64, validMask uint64, reuseOff int) MicroBlockHeader {
	rc := len(vals)
	minV, maxV, empty := minMaxMasked(vals, validMask)
	if empty {
		return MicroBlockHeader{
			ValidMask: 0,
			RowCount:  uint8(rc),
		}
	}

	// Unsigned span handles full signed int64 range [MinInt64..MaxInt64] without overflow.
	span := uint64(maxV) - uint64(minV)
	bw := uint8(bits.Len64(span))
	dataLen := 0
	if bw > 0 {
		dataLen = (MicroBlockRows*int(bw) + 7) / 8
	}

	var off int
	if reuseOff >= 0 {
		off = reuseOff
	} else {
		off = len(*payload)
		if dataLen > 0 {
			if cap(*payload)-off < dataLen {
				grown := make([]byte, off+max(dataLen, cap(*payload)))
				copy(grown, *payload)
				*payload = grown[:off]
			}
			*payload = (*payload)[:off+dataLen]
		}
	}

	if bw > 0 {
		dst := (*payload)[off : off+dataLen]
		clear(dst)
		uMin := uint64(minV)
		w := validMask
		for w != 0 {
			j := bits.TrailingZeros64(w)
			packBits(dst, j, bw, uint64(vals[j])-uMin)
			w &= w - 1
		}
	}

	return MicroBlockHeader{
		Min:       minV,
		Max:       maxV,
		ValidMask: validMask,
		DataOff:   uint32(off),
		DataLen:   uint16(dataLen),
		BitWidth:  bw,
		RowCount:  uint8(rc),
	}
}

func packBits(dst []byte, lane int, bw uint8, val uint64) {
	if bw == 0 {
		return
	}
	bitPos := lane * int(bw)
	bytePos := bitPos >> 3
	bitOff := uint(bitPos & 7)
	if bytePos+8 <= len(dst) {
		w := binary.LittleEndian.Uint64(dst[bytePos : bytePos+8])
		w |= val << bitOff
		binary.LittleEndian.PutUint64(dst[bytePos:bytePos+8], w)
		if bitOff+uint(bw) > 64 {
			dst[bytePos+8] |= byte(val >> (64 - bitOff))
		}
		return
	}
	rem := int(bw)
	v := val
	for rem > 0 {
		avail := 8 - int(bitOff)
		take := min(rem, avail)
		mask := byte((1 << uint(take)) - 1)
		dst[bytePos] |= byte(v&uint64(mask)) << bitOff
		v >>= uint(take)
		rem -= take
		bytePos++
		bitOff = 0
	}
}

func unpackBits(src []byte, lane int, bw uint8) uint64 {
	if bw == 0 {
		return 0
	}
	bitPos := lane * int(bw)
	bytePos := bitPos >> 3
	bitOff := uint(bitPos & 7)
	mask := widthMask(bw)
	if bytePos+8 <= len(src) {
		w := binary.LittleEndian.Uint64(src[bytePos:bytePos+8]) >> bitOff
		if bitOff+uint(bw) <= 64 {
			return w & mask
		}
		if bytePos+9 <= len(src) {
			return (w | (uint64(src[bytePos+8]) << (64 - bitOff))) & mask
		}
	}
	rem := int(bw)
	var out uint64
	var outShift uint
	for rem > 0 {
		avail := 8 - int(bitOff)
		take := min(rem, avail)
		m := uint64((1 << uint(take)) - 1)
		out |= ((uint64(src[bytePos]) >> bitOff) & m) << outShift
		outShift += uint(take)
		rem -= take
		bytePos++
		bitOff = 0
	}
	return out
}

// Len returns the number of rows in l.
func (l *MicroBlockLeaf) Len() int { return l.rows }

// MicroBlockCount returns the number of 64-row micro-blocks in l.
func (l *MicroBlockLeaf) MicroBlockCount() int { return l.mbCount }

// PayloadBytes returns the packed byte footprint of l.
func (l *MicroBlockLeaf) PayloadBytes() int { return len(l.payload) }

// GetRowAt decodes only the single requested row in O(1) without decompressing
// the leaf or touching any other micro-block (0 B/op, 0 allocs/op).
func (l *MicroBlockLeaf) GetRowAt(row int) (val int64, valid bool, ok bool) {
	if row < 0 || row >= l.rows {
		return 0, false, false
	}
	mb := row >> 6
	lane := row & 63
	h := l.headers[mb]
	if h.ValidMask&(uint64(1)<<uint(lane)) == 0 {
		return 0, false, true
	}
	if h.BitWidth == 0 {
		return h.Min, true, true
	}
	delta := unpackBits(l.payload[h.DataOff:h.DataOff+uint32(h.DataLen)], lane, h.BitWidth)
	return int64(uint64(h.Min) + delta), true, true
}

// ScanBetweenInto appends row indices whose non-null value lies in [lo, hi]
// to dst, skipping entire non-overlapping 64-row micro-blocks in one branch.
// Allocates 0 B/op, 0 allocs/op warm.
func (l *MicroBlockLeaf) ScanBetweenInto(lo, hi int64, dst []uint32, rowBase uint32) ([]uint32, ScanStats) {
	var st ScanStats
	st.BlocksTotal = l.mbCount
	if lo > hi || l.rows == 0 {
		st.BlocksSkipped = l.mbCount
		return dst, st
	}
	for mb := range l.mbCount {
		h := l.headers[mb]
		if h.ValidMask == 0 || h.Max < lo || h.Min > hi {
			st.BlocksSkipped++
			continue
		}
		st.BlocksScanned++
		base := rowBase + uint32(mb<<6)
		// Fully contained zone-map fast path (also covers constant BitWidth == 0 blocks):
		// every valid row matches without unpacking.
		if h.Min >= lo && h.Max <= hi {
			w := h.ValidMask
			for w != 0 {
				j := bits.TrailingZeros64(w)
				dst = append(dst, base+uint32(j))
				w &= w - 1
			}
			continue
		}
		// Surviving boundary block: unpack only valid lanes.
		src := l.payload[h.DataOff : h.DataOff+uint32(h.DataLen)]
		uMin := uint64(h.Min)
		w := h.ValidMask
		for w != 0 {
			j := bits.TrailingZeros64(w)
			v := int64(uMin + unpackBits(src, j, h.BitWidth))
			if v >= lo && v <= hi {
				dst = append(dst, base+uint32(j))
			}
			w &= w - 1
		}
	}
	return dst, st
}

// PatchRow updates a single row by re-encoding ONLY its 64-row micro-block
// (in place when BitWidth does not grow; copy-on-write append otherwise).
// Returns the exact number of payload bytes rewritten (0 B/op, 0 allocs/op warm
// for in-place updates).
func (l *MicroBlockLeaf) PatchRow(row int, val int64, valid bool) (int, error) {
	if row < 0 || row >= l.rows {
		return 0, ErrOutOfBounds
	}
	mb := row >> 6
	lane := row & 63
	oldH := l.headers[mb]
	rc := int(oldH.RowCount)

	// Decode only this single 64-row micro-block into a stack array.
	var vals [MicroBlockRows]int64
	if oldH.BitWidth == 0 {
		w := oldH.ValidMask
		for w != 0 {
			j := bits.TrailingZeros64(w)
			vals[j] = oldH.Min
			w &= w - 1
		}
	} else {
		src := l.payload[oldH.DataOff : oldH.DataOff+uint32(oldH.DataLen)]
		uMin := uint64(oldH.Min)
		w := oldH.ValidMask
		for w != 0 {
			j := bits.TrailingZeros64(w)
			vals[j] = int64(uMin + unpackBits(src, j, oldH.BitWidth))
			w &= w - 1
		}
	}

	vm := oldH.ValidMask
	if valid {
		vm |= uint64(1) << uint(lane)
		vals[lane] = val
	} else {
		vm &^= uint64(1) << uint(lane)
		vals[lane] = 0
	}

	// Determine whether new encoded width fits in place inside oldH.DataLen.
	minV, maxV, empty := minMaxMasked(vals[:rc], vm)
	newLen := 0
	if !empty {
		bw := uint8(bits.Len64(uint64(maxV) - uint64(minV)))
		if bw > 0 {
			newLen = (MicroBlockRows*int(bw) + 7) / 8
		}
	}

	if newLen <= int(oldH.DataLen) {
		newH := encodeMicroBlock(&l.payload, vals[:rc], vm, int(oldH.DataOff))
		l.headers[mb] = newH
		return int(newH.DataLen), nil
	}
	// Copy-on-write append for only this single micro-block.
	newH := encodeMicroBlock(&l.payload, vals[:rc], vm, -1)
	l.headers[mb] = newH
	return int(newH.DataLen), nil
}

// MicroBlockStore stacks multiple 4,096-row MicroBlockLeaf pages seamlessly.
type MicroBlockStore struct {
	rows   int
	leaves []*MicroBlockLeaf
}

// NewMicroBlockStore partitions vals across 4,096-row MBS1 leaves.
func NewMicroBlockStore(vals []int64, validMask []uint64) (*MicroBlockStore, error) {
	n := len(vals)
	totalMB := (n + MicroBlockRows - 1) / MicroBlockRows
	if validMask != nil && len(validMask) < totalMB {
		return nil, ErrCorrupt
	}
	numLeaves := (n + LeafMaxRows - 1) / LeafMaxRows
	leaves := make([]*MicroBlockLeaf, numLeaves)
	for i := range numLeaves {
		s := i * LeafMaxRows
		e := min(s+LeafMaxRows, n)
		var lm []uint64
		if validMask != nil {
			ms := i * LeafMicroBlocks
			me := min(ms+LeafMicroBlocks, len(validMask))
			lm = validMask[ms:me]
		}
		lf, err := BuildLeaf(vals[s:e], lm)
		if err != nil {
			return nil, err
		}
		leaves[i] = lf
	}
	return &MicroBlockStore{rows: n, leaves: leaves}, nil
}

// Len returns total rows across all leaves.
func (s *MicroBlockStore) Len() int { return s.rows }

// LeafCount returns the number of leaves.
func (s *MicroBlockStore) LeafCount() int { return len(s.leaves) }

// TotalPayloadBytes returns total packed payload bytes across all leaves.
func (s *MicroBlockStore) TotalPayloadBytes() int {
	var total int
	for _, lf := range s.leaves {
		total += len(lf.payload)
	}
	return total
}

// GetRowAt decodes only the single target row in O(1).
func (s *MicroBlockStore) GetRowAt(row int) (int64, bool, bool) {
	if row < 0 || row >= s.rows {
		return 0, false, false
	}
	li := row / LeafMaxRows
	return s.leaves[li].GetRowAt(row - li*LeafMaxRows)
}

// ScanBetweenInto scans all leaves with micro-block zone-map pruning (0 B/0 warm).
func (s *MicroBlockStore) ScanBetweenInto(lo, hi int64, dst []uint32) ([]uint32, ScanStats) {
	dst = dst[:0]
	var total ScanStats
	for i, lf := range s.leaves {
		var st ScanStats
		dst, st = lf.ScanBetweenInto(lo, hi, dst, uint32(i*LeafMaxRows))
		total.BlocksTotal += st.BlocksTotal
		total.BlocksSkipped += st.BlocksSkipped
		total.BlocksScanned += st.BlocksScanned
	}
	return dst, total
}

// PatchRow patches a single row across leaves, rewriting only its 64-row micro-block.
func (s *MicroBlockStore) PatchRow(row int, val int64, valid bool) (int, error) {
	if row < 0 || row >= s.rows {
		return 0, ErrOutOfBounds
	}
	li := row / LeafMaxRows
	return s.leaves[li].PatchRow(row-li*LeafMaxRows, val, valid)
}

// EncodeMBS1Into appends a dual Castagnoli CRC32C-framed MBS1 leaf onto dst
// (0 B/op, 0 allocs/op warm when dst has sufficient capacity).
func EncodeMBS1Into(dst []byte, l *MicroBlockLeaf) ([]byte, error) {
	if l.mbCount > LeafMicroBlocks || len(l.payload) > mbsMaxPayload {
		return dst, ErrCorrupt
	}
	need := mbsHeaderSize + l.mbCount*mbsMetaSize + len(l.payload) + mbsCRCSize
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}

	buf := dst[start:]
	copy(buf[0:4], mbsMagic)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(l.rows))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(l.mbCount))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(l.payload)))
	binary.LittleEndian.PutUint32(buf[16:20], crc32.Checksum(buf[0:16], mbsCRCTable))

	off := mbsHeaderSize
	for i := range l.mbCount {
		h := l.headers[i]
		binary.LittleEndian.PutUint64(buf[off:off+8], uint64(h.Min))
		binary.LittleEndian.PutUint64(buf[off+8:off+16], uint64(h.Max))
		binary.LittleEndian.PutUint64(buf[off+16:off+24], h.ValidMask)
		binary.LittleEndian.PutUint32(buf[off+24:off+28], h.DataOff)
		binary.LittleEndian.PutUint16(buf[off+28:off+30], h.DataLen)
		buf[off+30] = h.BitWidth
		buf[off+31] = h.RowCount
		off += mbsMetaSize
	}
	copy(buf[off:off+len(l.payload)], l.payload)
	off += len(l.payload)
	binary.LittleEndian.PutUint32(buf[off:off+mbsCRCSize], crc32.Checksum(buf[:off], mbsCRCTable))
	return dst, nil
}

// DecodeMBS1Into validates and decodes an MBS1 leaf frame into dst (fail-closed).
func DecodeMBS1Into(dst *MicroBlockLeaf, src []byte) error {
	if dst == nil {
		return ErrCorrupt
	}
	if len(src) < mbsHeaderSize+mbsCRCSize {
		return ErrTruncated
	}
	if string(src[0:4]) != mbsMagic {
		return ErrBadMagic
	}
	if crc32.Checksum(src[0:16], mbsCRCTable) != binary.LittleEndian.Uint32(src[16:20]) {
		return ErrBadHeaderCRC
	}
	rows := binary.LittleEndian.Uint32(src[4:8])
	mbCount := binary.LittleEndian.Uint32(src[8:12])
	pLen := binary.LittleEndian.Uint32(src[12:16])
	if rows > LeafMaxRows || mbCount > LeafMicroBlocks || pLen > mbsMaxPayload {
		return ErrCorrupt
	}
	if int(mbCount) != (int(rows)+MicroBlockRows-1)/MicroBlockRows {
		return ErrCorrupt
	}
	expected := uint64(mbsHeaderSize) + uint64(mbCount)*mbsMetaSize + uint64(pLen) + mbsCRCSize
	if uint64(len(src)) < expected {
		return ErrTruncated
	}
	if uint64(len(src)) > expected {
		return ErrTrailing
	}
	bodyEnd := int(expected) - mbsCRCSize
	if crc32.Checksum(src[:bodyEnd], mbsCRCTable) != binary.LittleEndian.Uint32(src[bodyEnd:]) {
		return ErrBadBodyCRC
	}

	off := mbsHeaderSize
	var totalRows int
	for i := range int(mbCount) {
		h := MicroBlockHeader{
			Min:       int64(binary.LittleEndian.Uint64(src[off : off+8])),
			Max:       int64(binary.LittleEndian.Uint64(src[off+8 : off+16])),
			ValidMask: binary.LittleEndian.Uint64(src[off+16 : off+24]),
			DataOff:   binary.LittleEndian.Uint32(src[off+24 : off+28]),
			DataLen:   binary.LittleEndian.Uint16(src[off+28 : off+30]),
			BitWidth:  src[off+30],
			RowCount:  src[off+31],
		}
		off += mbsMetaSize
		if h.BitWidth > 64 || h.RowCount > MicroBlockRows {
			return ErrCorrupt
		}
		if i < int(mbCount)-1 && h.RowCount != MicroBlockRows {
			return ErrCorrupt
		}
		if h.RowCount < MicroBlockRows {
			allowedMask := (uint64(1) << uint(h.RowCount)) - 1
			if h.ValidMask&^allowedMask != 0 {
				return ErrCorrupt
			}
		}
		if h.ValidMask != 0 {
			if h.Min > h.Max {
				return ErrCorrupt
			}
			if h.BitWidth == 0 {
				if h.Min != h.Max {
					return ErrCorrupt
				}
			} else {
				needLen := (MicroBlockRows*int(h.BitWidth) + 7) / 8
				if int(h.DataLen) < needLen {
					return ErrCorrupt
				}
			}
		}
		if uint64(h.DataOff)+uint64(h.DataLen) > uint64(pLen) {
			return ErrCorrupt
		}
		dst.headers[i] = h
		totalRows += int(h.RowCount)
	}
	if totalRows != int(rows) {
		return ErrCorrupt
	}
	if cap(dst.payload) < int(pLen) {
		dst.payload = make([]byte, int(pLen))
	} else {
		dst.payload = dst.payload[:int(pLen)]
	}
	copy(dst.payload, src[off:off+int(pLen)])
	dst.rows = int(rows)
	dst.mbCount = int(mbCount)
	return nil
}

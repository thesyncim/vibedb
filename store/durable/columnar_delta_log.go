package durable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"sync"
)

// ColumnarDeltaLog (TTD1) stores only changed column deltas per update using
// self-inverse byte-masked XOR encoding inside pointer-free (noscan) append-
// only slabs.
//
// Invariants:
//   - Transactions appended for any given rowID must be monotonically
//     non-decreasing (txID >= lastTxID).
//   - Each rowID forms a backward-linked delta chain through deltaMeta.prev,
//     terminating at ttdNoPrev.
//   - All reads (ReadRowAtTx, ReadColumnAtTx, ScanColumnAtTx) operate on
//     caller-owned slices for 0 B/op, 0 allocs/op warm execution.
//   - MarshalBinary wraps the full image with a Castagnoli CRC32C trailer;
//     UnmarshalColumnarDeltaLog fails closed on any magic, version, bounds,
//     chain, or checksum violation.
//   - Thread-safety: all exported methods are safe for concurrent use via mu.

const (
	ttdMagic0     = 'T'
	ttdMagic1     = 'T'
	ttdMagic2     = 'D'
	ttdMagic3     = '1'
	ttdVersion    = 1
	ttdHdrLen     = 20
	ttdCRCLen     = 4
	ttdMetaLen    = 32 // in-memory sizeof(ttdDeltaMeta)
	ttdSerMetaLen = 29 // compact serialized stride
	ttdNoPrev     = uint32(0xFFFFFFFF)
	ttdMaxCols    = 64

	ttdOpUpdate uint8 = 1
	ttdOpInsert uint8 = 2
	ttdOpDelete uint8 = 3
)

var (
	// ErrTTDInvalidInput is returned for invalid dimensions, rowIDs, or masks.
	ErrTTDInvalidInput = errors.New("durable: ttd1 invalid input")
	// ErrTTDNonMonotonicTx is returned when txID decreases below the log tail.
	ErrTTDNonMonotonicTx = errors.New("durable: ttd1 non-monotonic transaction id")
	// ErrTTDCorrupt is returned when a serialized or in-memory delta log fails validation.
	ErrTTDCorrupt = errors.New("durable: ttd1 corrupt delta log")

	ttdCRCTable = crc32.MakeTable(crc32.Castagnoli)
)

// ColumnarDeltaKind identifies the scalar type stored in a ColumnarDeltaCell.
type ColumnarDeltaKind uint8

const (
	DeltaCellNull ColumnarDeltaKind = iota
	DeltaCellInt64
	DeltaCellFloat64
	DeltaCellBool
)

// ColumnarDeltaCell is a pointer-free typed scalar cell (0 GC pointers).
type ColumnarDeltaCell struct {
	Kind ColumnarDeltaKind
	Bits uint64
}

// DeltaNullCell returns a SQL NULL cell.
func DeltaNullCell() ColumnarDeltaCell { return ColumnarDeltaCell{Kind: DeltaCellNull} }

// DeltaInt64Cell wraps an int64 value.
func DeltaInt64Cell(v int64) ColumnarDeltaCell {
	return ColumnarDeltaCell{Kind: DeltaCellInt64, Bits: uint64(v)}
}

// DeltaFloat64Cell wraps a float64 value preserving exact IEEE-754 bits.
func DeltaFloat64Cell(v float64) ColumnarDeltaCell {
	return ColumnarDeltaCell{Kind: DeltaCellFloat64, Bits: math.Float64bits(v)}
}

// DeltaBoolCell wraps a bool value.
func DeltaBoolCell(v bool) ColumnarDeltaCell {
	var b uint64
	if v {
		b = 1
	}
	return ColumnarDeltaCell{Kind: DeltaCellBool, Bits: b}
}

// Equal reports bit-exact equality (NULL == NULL, exact NaN/-0 bit equality).
func (c ColumnarDeltaCell) Equal(o ColumnarDeltaCell) bool {
	if c.Kind != o.Kind {
		return false
	}
	if c.Kind == DeltaCellNull {
		return true
	}
	return c.Bits == o.Bits
}

type ttdDeltaMeta struct {
	txID    uint64
	colMask uint64
	prev    uint32
	rowID   uint32
	off     uint32
	op      uint8
	_       [3]byte
}

// ColumnarDeltaStats summarizes memory footprint and space efficiency.
type ColumnarDeltaStats struct {
	Updates            uint64
	ChangedCols        uint64
	DataBytes          uint64
	MetaBytes          uint64
	TotalBytes         uint64
	BytesPerUpdatedCol float64
}

// ColumnarDeltaLog stores per-column XOR deltas for point-in-time AS OF reads
// and zero-copy MVCC scan compensation.
type ColumnarDeltaLog struct {
	mu          sync.RWMutex
	numCols     int
	rowHead     []uint32
	metas       []ttdDeltaMeta
	data        []byte
	lastTxID    uint64
	changedCols uint64
}

// NewColumnarDeltaLog creates an empty delta log for a table with numCols
// (1..64) and initial row capacity maxRows.
func NewColumnarDeltaLog(numCols, maxRows int) (*ColumnarDeltaLog, error) {
	if numCols < 1 || numCols > ttdMaxCols || maxRows < 0 {
		return nil, ErrTTDInvalidInput
	}
	heads := make([]uint32, maxRows)
	for i := range heads {
		heads[i] = ttdNoPrev
	}
	return &ColumnarDeltaLog{
		numCols: numCols,
		rowHead: heads,
	}, nil
}

func (l *ColumnarDeltaLog) ensureRowLocked(rowID uint32) {
	need := int(rowID) + 1
	if need <= len(l.rowHead) {
		return
	}
	oldLen := len(l.rowHead)
	if cap(l.rowHead) >= need {
		l.rowHead = l.rowHead[:need]
	} else {
		newCap := cap(l.rowHead) * 2
		if newCap < need {
			newCap = need
		}
		grown := make([]uint32, need, newCap)
		copy(grown, l.rowHead)
		l.rowHead = grown
	}
	for i := oldLen; i < need; i++ {
		l.rowHead[i] = ttdNoPrev
	}
}

func (l *ColumnarDeltaLog) validColMask() uint64 {
	if l.numCols == 64 {
		return ^uint64(0)
	}
	return (uint64(1) << uint(l.numCols)) - 1
}

// RecordUpdate appends only columns whose value actually changed between oldRow
// and newRow (restricted to colMask; 0 means check all columns). If no column
// changed, nothing is appended and nil is returned.
func (l *ColumnarDeltaLog) RecordUpdate(rowID uint32, txID uint64, colMask uint64, oldRow, newRow []ColumnarDeltaCell) error {
	if len(oldRow) != l.numCols || len(newRow) != l.numCols {
		return ErrTTDInvalidInput
	}
	if colMask == 0 {
		colMask = l.validColMask()
	} else if colMask&^l.validColMask() != 0 {
		return ErrTTDInvalidInput
	}
	// Filter mask strictly to genuinely changed columns.
	var realMask uint64
	for m := colMask; m != 0; {
		col := bits.TrailingZeros64(m)
		m &= m - 1
		if !oldRow[col].Equal(newRow[col]) {
			realMask |= uint64(1) << uint(col)
		}
	}
	if realMask == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if txID < l.lastTxID {
		return ErrTTDNonMonotonicTx
	}
	l.ensureRowLocked(rowID)
	off := uint32(len(l.data))
	for m := realMask; m != 0; {
		col := bits.TrailingZeros64(m)
		m &= m - 1
		l.data = ttdEncodeCellDelta(l.data, oldRow[col], newRow[col])
	}
	prev := l.rowHead[rowID]
	idx := uint32(len(l.metas))
	l.metas = append(l.metas, ttdDeltaMeta{
		txID:    txID,
		colMask: realMask,
		prev:    prev,
		rowID:   rowID,
		off:     off,
		op:      ttdOpUpdate,
	})
	l.rowHead[rowID] = idx
	l.lastTxID = txID
	l.changedCols += uint64(bits.OnesCount64(realMask))
	return nil
}

// RecordInsert marks that rowID was inserted at txID so AS OF reads before txID
// report exists=false.
func (l *ColumnarDeltaLog) RecordInsert(rowID uint32, txID uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if txID < l.lastTxID {
		return ErrTTDNonMonotonicTx
	}
	l.ensureRowLocked(rowID)
	idx := uint32(len(l.metas))
	l.metas = append(l.metas, ttdDeltaMeta{
		txID:  txID,
		prev:  l.rowHead[rowID],
		rowID: rowID,
		off:   uint32(len(l.data)),
		op:    ttdOpInsert,
	})
	l.rowHead[rowID] = idx
	l.lastTxID = txID
	return nil
}

// RecordDelete records a deleted row's prior image so AS OF reads before txID
// reconstruct the deleted row exactly.
func (l *ColumnarDeltaLog) RecordDelete(rowID uint32, txID uint64, oldRow []ColumnarDeltaCell) error {
	if len(oldRow) != l.numCols {
		return ErrTTDInvalidInput
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if txID < l.lastTxID {
		return ErrTTDNonMonotonicTx
	}
	l.ensureRowLocked(rowID)
	mask := l.validColMask()
	off := uint32(len(l.data))
	for col := range l.numCols {
		l.data = ttdEncodeCellDelta(l.data, oldRow[col], DeltaNullCell())
	}
	idx := uint32(len(l.metas))
	l.metas = append(l.metas, ttdDeltaMeta{
		txID:    txID,
		colMask: mask,
		prev:    l.rowHead[rowID],
		rowID:   rowID,
		off:     off,
		op:      ttdOpDelete,
	})
	l.rowHead[rowID] = idx
	l.lastTxID = txID
	l.changedCols += uint64(l.numCols)
	return nil
}

func ttdEncodeCellDelta(dst []byte, oldC, newC ColumnarDeltaCell) []byte {
	ctrl := byte(oldC.Kind&3) | (byte(newC.Kind&3) << 2)
	dst = append(dst, ctrl)
	if oldC.Kind == newC.Kind {
		switch oldC.Kind {
		case DeltaCellInt64, DeltaCellFloat64:
			return ttdAppendMaskedU64(dst, oldC.Bits^newC.Bits)
		case DeltaCellBool:
			// Exact toggle: old = new ^ 1 (0 extra bytes).
			return dst
		case DeltaCellNull:
			return dst
		}
	}
	// Kind or NULL transition: store old value directly for O(1) backward undo.
	switch oldC.Kind {
	case DeltaCellInt64, DeltaCellFloat64:
		return ttdAppendMaskedU64(dst, oldC.Bits)
	case DeltaCellBool:
		return append(dst, byte(oldC.Bits&1))
	default:
		return dst
	}
}

func ttdAppendMaskedU64(dst []byte, v uint64) []byte {
	var mask byte
	var tmp [8]byte
	n := 0
	for i := range 8 {
		b := byte(v >> uint(i*8))
		if b != 0 {
			mask |= 1 << uint(i)
			tmp[n] = b
			n++
		}
	}
	dst = append(dst, mask)
	return append(dst, tmp[:n]...)
}

func ttdDecodeMaskedU64(src []byte, pos int) (uint64, int, error) {
	if pos >= len(src) {
		return 0, pos, ErrTTDCorrupt
	}
	mask := src[pos]
	pos++
	var v uint64
	for i := range 8 {
		if (mask & (1 << uint(i))) != 0 {
			if pos >= len(src) {
				return 0, pos, ErrTTDCorrupt
			}
			v |= uint64(src[pos]) << uint(i*8)
			pos++
		}
	}
	return v, pos, nil
}

func ttdUndoCellDelta(src []byte, pos int, cur ColumnarDeltaCell) (ColumnarDeltaCell, int, error) {
	if pos >= len(src) {
		return ColumnarDeltaCell{}, pos, ErrTTDCorrupt
	}
	ctrl := src[pos]
	pos++
	oldKind := ColumnarDeltaKind(ctrl & 3)
	newKind := ColumnarDeltaKind((ctrl >> 2) & 3)
	if oldKind == newKind {
		switch oldKind {
		case DeltaCellInt64, DeltaCellFloat64:
			xorVal, nextPos, err := ttdDecodeMaskedU64(src, pos)
			if err != nil {
				return ColumnarDeltaCell{}, pos, err
			}
			return ColumnarDeltaCell{Kind: oldKind, Bits: cur.Bits ^ xorVal}, nextPos, nil
		case DeltaCellBool:
			return ColumnarDeltaCell{Kind: DeltaCellBool, Bits: cur.Bits ^ 1}, pos, nil
		case DeltaCellNull:
			return DeltaNullCell(), pos, nil
		}
	}
	switch oldKind {
	case DeltaCellInt64, DeltaCellFloat64:
		oldBits, nextPos, err := ttdDecodeMaskedU64(src, pos)
		if err != nil {
			return ColumnarDeltaCell{}, pos, err
		}
		return ColumnarDeltaCell{Kind: oldKind, Bits: oldBits}, nextPos, nil
	case DeltaCellBool:
		if pos >= len(src) {
			return ColumnarDeltaCell{}, pos, ErrTTDCorrupt
		}
		return ColumnarDeltaCell{Kind: DeltaCellBool, Bits: uint64(src[pos] & 1)}, pos + 1, nil
	case DeltaCellNull:
		return DeltaNullCell(), pos, nil
	default:
		return ColumnarDeltaCell{}, pos, ErrTTDCorrupt
	}
}

// ReadRowAtTx reconstructs rowID as of asOfTx by walking backward from
// currentRow through only deltas with txID > asOfTx. Caller owns dst
// (0 B/op, 0 allocs/op warm). Pass exists=true if the row exists in currentRow.
func (l *ColumnarDeltaLog) ReadRowAtTx(
	rowID uint32,
	asOfTx uint64,
	currentRow []ColumnarDeltaCell,
	currentExists bool,
	dst []ColumnarDeltaCell,
) (bool, error) {
	if len(currentRow) != l.numCols || len(dst) != l.numCols {
		return false, ErrTTDInvalidInput
	}
	copy(dst, currentRow)
	exists := currentExists

	l.mu.RLock()
	defer l.mu.RUnlock()
	if int(rowID) >= len(l.rowHead) {
		return exists, nil
	}
	cur := l.rowHead[rowID]
	for cur != ttdNoPrev {
		if int(cur) >= len(l.metas) {
			return false, ErrTTDCorrupt
		}
		m := l.metas[cur]
		if m.txID <= asOfTx {
			break
		}
		switch m.op {
		case ttdOpInsert:
			exists = false
		case ttdOpDelete:
			exists = true
			pos := int(m.off)
			for col := range l.numCols {
				oldC, nextPos, err := ttdUndoCellDelta(l.data, pos, dst[col])
				if err != nil {
					return false, err
				}
				dst[col] = oldC
				pos = nextPos
			}
		case ttdOpUpdate:
			pos := int(m.off)
			for mask := m.colMask; mask != 0; {
				col := bits.TrailingZeros64(mask)
				mask &= mask - 1
				oldC, nextPos, err := ttdUndoCellDelta(l.data, pos, dst[col])
				if err != nil {
					return false, err
				}
				dst[col] = oldC
				pos = nextPos
			}
		default:
			return false, ErrTTDCorrupt
		}
		if m.prev != ttdNoPrev && m.prev >= cur {
			return false, ErrTTDCorrupt
		}
		cur = m.prev
	}
	return exists, nil
}

// ReadColumnAtTx reconstructs one column of rowID as of asOfTx, skipping every
// delta frame whose colMask does not touch col in a single bitwise AND.
func (l *ColumnarDeltaLog) ReadColumnAtTx(
	rowID uint32,
	col int,
	asOfTx uint64,
	currentCell ColumnarDeltaCell,
) (ColumnarDeltaCell, error) {
	if col < 0 || col >= l.numCols {
		return ColumnarDeltaCell{}, ErrTTDInvalidInput
	}
	bit := uint64(1) << uint(col)
	val := currentCell

	l.mu.RLock()
	defer l.mu.RUnlock()
	if int(rowID) >= len(l.rowHead) {
		return val, nil
	}
	cur := l.rowHead[rowID]
	for cur != ttdNoPrev {
		if int(cur) >= len(l.metas) {
			return ColumnarDeltaCell{}, ErrTTDCorrupt
		}
		m := l.metas[cur]
		if m.txID <= asOfTx {
			break
		}
		if (m.colMask & bit) != 0 {
			pos := int(m.off)
			for mask := m.colMask; mask != 0; {
				c := bits.TrailingZeros64(mask)
				mask &= mask - 1
				oldC, nextPos, err := ttdUndoCellDelta(l.data, pos, val)
				if err != nil {
					return ColumnarDeltaCell{}, err
				}
				if c == col {
					val = oldC
					break
				}
				pos = nextPos
			}
		}
		if m.prev != ttdNoPrev && m.prev >= cur {
			return ColumnarDeltaCell{}, ErrTTDCorrupt
		}
		cur = m.prev
	}
	return val, nil
}

// ScanColumnAtTx performs zero-copy forward MVCC scan compensation for col as
// of asOfTx: copies currentCol into caller-owned dst, then walks backward only
// through deltas with txID > asOfTx whose colMask includes col.
func (l *ColumnarDeltaLog) ScanColumnAtTx(col int, asOfTx uint64, currentCol, dst []ColumnarDeltaCell) error {
	if col < 0 || col >= l.numCols || len(dst) < len(currentCol) {
		return ErrTTDInvalidInput
	}
	copy(dst, currentCol)
	bit := uint64(1) << uint(col)

	l.mu.RLock()
	defer l.mu.RUnlock()
	for i := len(l.metas) - 1; i >= 0; i-- {
		m := l.metas[i]
		if m.txID <= asOfTx {
			break
		}
		if int(m.rowID) >= len(currentCol) || (m.colMask&bit) == 0 {
			continue
		}
		if m.op != ttdOpUpdate && m.op != ttdOpDelete {
			continue
		}
		pos := int(m.off)
		for mask := m.colMask; mask != 0; {
			c := bits.TrailingZeros64(mask)
			mask &= mask - 1
			oldC, nextPos, err := ttdUndoCellDelta(l.data, pos, dst[m.rowID])
			if err != nil {
				return err
			}
			if c == col {
				dst[m.rowID] = oldC
				break
			}
			pos = nextPos
		}
	}
	return nil
}

// Stats returns exact footprint and bytes-per-updated-column metrics.
func (l *ColumnarDeltaLog) Stats() ColumnarDeltaStats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	dataB := uint64(len(l.data))
	metaB := uint64(len(l.metas)) * ttdMetaLen
	total := dataB + metaB
	var bpc float64
	if l.changedCols > 0 {
		bpc = float64(total) / float64(l.changedCols)
	}
	return ColumnarDeltaStats{
		Updates:            uint64(len(l.metas)),
		ChangedCols:        l.changedCols,
		DataBytes:          dataB,
		MetaBytes:          metaB,
		TotalBytes:         total,
		BytesPerUpdatedCol: bpc,
	}
}

// MarshalBinary encodes the entire delta log with a trailing Castagnoli CRC32C.
func (l *ColumnarDeltaLog) MarshalBinary() ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if uint64(len(l.rowHead)) > math.MaxUint32 || uint64(len(l.metas)) > math.MaxUint32 || uint64(len(l.data)) > math.MaxUint32 {
		return nil, ErrTTDInvalidInput
	}
	total := ttdHdrLen + len(l.rowHead)*4 + len(l.metas)*ttdSerMetaLen + len(l.data) + ttdCRCLen
	out := make([]byte, total)
	out[0], out[1], out[2], out[3] = ttdMagic0, ttdMagic1, ttdMagic2, ttdMagic3
	out[4] = ttdVersion
	out[5] = 0
	binary.LittleEndian.PutUint16(out[6:8], uint16(l.numCols))
	binary.LittleEndian.PutUint32(out[8:12], uint32(len(l.rowHead)))
	binary.LittleEndian.PutUint32(out[12:16], uint32(len(l.metas)))
	binary.LittleEndian.PutUint32(out[16:20], uint32(len(l.data)))
	p := ttdHdrLen
	for _, h := range l.rowHead {
		binary.LittleEndian.PutUint32(out[p:p+4], h)
		p += 4
	}
	for _, m := range l.metas {
		binary.LittleEndian.PutUint64(out[p:p+8], m.txID)
		binary.LittleEndian.PutUint64(out[p+8:p+16], m.colMask)
		binary.LittleEndian.PutUint32(out[p+16:p+20], m.prev)
		binary.LittleEndian.PutUint32(out[p+20:p+24], m.rowID)
		binary.LittleEndian.PutUint32(out[p+24:p+28], m.off)
		out[p+28] = m.op
		p += ttdSerMetaLen
	}
	copy(out[p:], l.data)
	p += len(l.data)
	crc := crc32.Checksum(out[:p], ttdCRCTable)
	binary.LittleEndian.PutUint32(out[p:p+4], crc)
	return out, nil
}

// UnmarshalColumnarDeltaLog decodes and fail-closed validates a TTD1 image.
func UnmarshalColumnarDeltaLog(raw []byte) (*ColumnarDeltaLog, error) {
	if len(raw) < ttdHdrLen+ttdCRCLen {
		return nil, ErrTTDCorrupt
	}
	if raw[0] != ttdMagic0 || raw[1] != ttdMagic1 || raw[2] != ttdMagic2 || raw[3] != ttdMagic3 || raw[4] != ttdVersion || raw[5] != 0 {
		return nil, ErrTTDCorrupt
	}
	bodyEnd := len(raw) - ttdCRCLen
	wantCRC := binary.LittleEndian.Uint32(raw[bodyEnd:])
	if crc32.Checksum(raw[:bodyEnd], ttdCRCTable) != wantCRC {
		return nil, ErrTTDCorrupt
	}
	numCols := int(binary.LittleEndian.Uint16(raw[6:8]))
	nRows := int(binary.LittleEndian.Uint32(raw[8:12]))
	nMetas := int(binary.LittleEndian.Uint32(raw[12:16]))
	dataLen := int(binary.LittleEndian.Uint32(raw[16:20]))
	if numCols < 1 || numCols > ttdMaxCols {
		return nil, ErrTTDCorrupt
	}
	needU64 := uint64(ttdHdrLen) + uint64(nRows)*4 + uint64(nMetas)*ttdSerMetaLen + uint64(dataLen)
	if needU64 != uint64(bodyEnd) {
		return nil, ErrTTDCorrupt
	}
	p := ttdHdrLen
	heads := make([]uint32, nRows)
	for i := range nRows {
		h := binary.LittleEndian.Uint32(raw[p : p+4])
		if h != ttdNoPrev && int(h) >= nMetas {
			return nil, ErrTTDCorrupt
		}
		heads[i] = h
		p += 4
	}
	metas := make([]ttdDeltaMeta, nMetas)
	var lastTx uint64
	var changedCols uint64
	var validMask uint64
	if numCols == 64 {
		validMask = ^uint64(0)
	} else {
		validMask = (uint64(1) << uint(numCols)) - 1
	}
	for i := range nMetas {
		m := ttdDeltaMeta{
			txID:    binary.LittleEndian.Uint64(raw[p : p+8]),
			colMask: binary.LittleEndian.Uint64(raw[p+8 : p+16]),
			prev:    binary.LittleEndian.Uint32(raw[p+16 : p+20]),
			rowID:   binary.LittleEndian.Uint32(raw[p+20 : p+24]),
			off:     binary.LittleEndian.Uint32(raw[p+24 : p+28]),
			op:      raw[p+28],
		}
		if m.op < ttdOpUpdate || m.op > ttdOpDelete || m.txID < lastTx || int(m.off) > dataLen ||
			int(m.rowID) >= nRows || (m.prev != ttdNoPrev && int(m.prev) >= i) || m.colMask&^validMask != 0 {
			return nil, ErrTTDCorrupt
		}
		lastTx = m.txID
		changedCols += uint64(bits.OnesCount64(m.colMask))
		metas[i] = m
		p += ttdSerMetaLen
	}
	data := make([]byte, dataLen)
	copy(data, raw[p:p+dataLen])
	return &ColumnarDeltaLog{
		numCols:     numCols,
		rowHead:     heads,
		metas:       metas,
		data:        data,
		lastTxID:    lastTx,
		changedCols: changedCols,
	}, nil
}

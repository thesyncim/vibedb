package paxblock

import "github.com/thesyncim/vibedb/internal/codec"

// QueryScratch holds reusable decoding buffers so repeated queries against
// sealed PAX1 blocks execute with 0 B/op, 0 allocs/op on warm calls.
type QueryScratch struct {
	uctScratch codec.UnifiedTableScratch
	decoded    codec.UnifiedDecoded
	cachedSrc  []byte // last decoded sealedRaw pointer/len guard
	cachedLen  int
	hasDecoded bool
}

// Reset invalidates any cached decoded view inside q while retaining capacities.
func (q *QueryScratch) Reset() {
	q.cachedSrc = nil
	q.cachedLen = 0
	q.hasDecoded = false
}

func (b *Block) ensureDecoded(q *QueryScratch) (*codec.UnifiedDecoded, error) {
	if q == nil {
		var tmp QueryScratch
		q = &tmp
	}
	if q.hasDecoded && q.cachedLen == len(b.uctSlice) && len(b.uctSlice) > 0 &&
		len(q.cachedSrc) == len(b.uctSlice) && &q.cachedSrc[0] == &b.uctSlice[0] {
		return &q.decoded, nil
	}
	if err := codec.DecodeUnifiedTableInto(&q.decoded, b.uctSlice, &q.uctScratch); err != nil {
		q.hasDecoded = false
		return nil, err
	}
	q.cachedSrc = b.uctSlice
	q.cachedLen = len(b.uctSlice)
	q.hasDecoded = true
	return &q.decoded, nil
}

func isNullDecoded(dec *codec.UnifiedDecoded, col, row int) bool {
	if !dec.HasNulls[col] {
		return false
	}
	return dec.NullsData[col][row>>3]&(1<<uint(row&7)) != 0
}

// CanSkipZoneMap reports whether column col's exact [MinI64, MaxI64] zone map
// proves zero rows can satisfy lo <= col <= hi. Works identically in hot and
// sealed modes with 0 B/op, 0 allocs/op.
func (b *Block) CanSkipZoneMap(col int, lo, hi int64) bool {
	if col < 0 || col >= len(b.schema) || b.rows == 0 {
		return true
	}
	if lo > hi {
		return true
	}
	zm := b.zones[col]
	if zm.AllNull || !zm.Valid {
		return true
	}
	return zm.MaxI64 < lo || zm.MinI64 > hi
}

// CanSkipZoneMapF64 reports whether column col's exact [MinF64, MaxF64] zone
// map proves zero non-null rows can satisfy lo <= col <= hi.
func (b *Block) CanSkipZoneMapF64(col int, lo, hi float64) bool {
	if col < 0 || col >= len(b.schema) || b.rows == 0 || lo > hi {
		return true
	}
	zm := b.zones[col]
	if zm.AllNull || !zm.Valid {
		return true
	}
	return zm.MaxF64 < lo || zm.MinF64 > hi
}

// LookupPK finds the row index matching primary key pk transparently across
// hot mutable and sealed compressed modes:
//   - Hot mode: direct H2-tagged open-addressed probe (0 B/0).
//   - Sealed mode: BinaryFuse8 short-circuit (0 B/0) + zone-map check + UCT1 read.
func (b *Block) LookupPK(pk int64, q *QueryScratch) (row int, found bool, err error) {
	if b.pkCol < 0 || b.rows == 0 {
		return -1, false, nil
	}
	if !b.sealed {
		r, ok := b.lookupPKHot(pk)
		return r, ok, nil
	}
	// Fast zero-alloc zone-map and BinaryFuse8 miss short-circuits.
	if b.CanSkipZoneMap(b.pkCol, pk, pk) {
		return -1, false, nil
	}
	if b.hasPKFilter && !b.pkFilter.Contains(uint64(pk)) {
		return -1, false, nil
	}
	dec, err := b.ensureDecoded(q)
	if err != nil {
		return -1, false, err
	}
	pks := dec.IntsData[b.pkCol]
	for r := range b.rows {
		if isNullDecoded(dec, b.pkCol, r) {
			continue
		}
		if pks[r] == pk {
			return r, true, nil
		}
	}
	return -1, false, nil
}

// ScanRange appends every non-null row index whose int64/bool column col lies
// in [lo, hi] to dst[:0], returning (rows, skippedByZoneMap, err).
func (b *Block) ScanRange(col int, lo, hi int64, dst []uint16, q *QueryScratch) ([]uint16, bool, error) {
	dst = dst[:0]
	if col < 0 || col >= len(b.schema) {
		return dst, false, ErrOutOfRange
	}
	kind := b.schema[col].Kind
	if kind != ColInt64 && kind != ColBool {
		return dst, false, ErrInvalidSchema
	}
	if b.CanSkipZoneMap(col, lo, hi) {
		return dst, true, nil
	}
	if !b.sealed {
		if kind == ColInt64 {
			vals := b.ints[col]
			for r := range b.rows {
				if b.isNullHot(col, r) {
					continue
				}
				v := vals[r]
				if v >= lo && v <= hi {
					dst = append(dst, uint16(r))
				}
			}
			return dst, false, nil
		}
		vals := b.bools[col]
		for r := range b.rows {
			if b.isNullHot(col, r) {
				continue
			}
			v := int64(0)
			if vals[r] {
				v = 1
			}
			if v >= lo && v <= hi {
				dst = append(dst, uint16(r))
			}
		}
		return dst, false, nil
	}
	// Sealed bool fast path using embedded mini posting index for == true queries.
	if kind == ColBool && lo == 1 && hi == 1 && b.hasPostings {
		for i, pc := range b.postingCols {
			if int(pc) == col {
				s, e := b.postingOffs[i], b.postingOffs[i+1]
				dst = append(dst, b.postingRows[s:e]...)
				return dst, false, nil
			}
		}
	}
	dec, err := b.ensureDecoded(q)
	if err != nil {
		return dst, false, err
	}
	vals := dec.IntsData[col]
	for r := range b.rows {
		if isNullDecoded(dec, col, r) {
			continue
		}
		v := vals[r]
		if v >= lo && v <= hi {
			dst = append(dst, uint16(r))
		}
	}
	return dst, false, nil
}

// SumColI64 computes exact non-null SUM and COUNT over int64 column col
// transparently in both hot and sealed modes.
func (b *Block) SumColI64(col int, q *QueryScratch) (sum int64, count uint64, err error) {
	if col < 0 || col >= len(b.schema) || b.schema[col].Kind != ColInt64 {
		return 0, 0, ErrOutOfRange
	}
	if b.rows == 0 || b.zones[col].AllNull {
		return 0, 0, nil
	}
	if !b.sealed {
		vals := b.ints[col]
		if !b.zones[col].HasNull {
			for r := range b.rows {
				sum += vals[r]
			}
			return sum, uint64(b.rows), nil
		}
		for r := range b.rows {
			if b.isNullHot(col, r) {
				continue
			}
			sum += vals[r]
			count++
		}
		return sum, count, nil
	}
	dec, err := b.ensureDecoded(q)
	if err != nil {
		return 0, 0, err
	}
	vals := dec.IntsData[col]
	if !dec.HasNulls[col] {
		for r := range b.rows {
			sum += vals[r]
		}
		return sum, uint64(b.rows), nil
	}
	for r := range b.rows {
		if isNullDecoded(dec, col, r) {
			continue
		}
		sum += vals[r]
		count++
	}
	return sum, count, nil
}

func (b *Block) checkCell(col, row int, kind ColKind) error {
	if col < 0 || col >= len(b.schema) || b.schema[col].Kind != kind || row < 0 || row >= b.rows {
		return ErrOutOfRange
	}
	return nil
}

func (b *Block) cellDecoded(col, row int, q *QueryScratch) (*codec.UnifiedDecoded, bool, error) {
	dec, err := b.ensureDecoded(q)
	if err != nil {
		return nil, false, err
	}
	return dec, isNullDecoded(dec, col, row), nil
}

// ReadCellI64 reads (col, row) as int64 transparently in hot or sealed mode.
func (b *Block) ReadCellI64(col, row int, q *QueryScratch) (int64, bool, error) {
	if err := b.checkCell(col, row, ColInt64); err != nil {
		return 0, false, err
	}
	if !b.sealed {
		if b.isNullHot(col, row) {
			return 0, true, nil
		}
		return b.ints[col][row], false, nil
	}
	dec, isNull, err := b.cellDecoded(col, row, q)
	if err != nil || isNull {
		return 0, isNull, err
	}
	return dec.IntsData[col][row], false, nil
}

// ReadCellF64 reads (col, row) as float64 transparently in hot or sealed mode.
func (b *Block) ReadCellF64(col, row int, q *QueryScratch) (float64, bool, error) {
	if err := b.checkCell(col, row, ColFloat64); err != nil {
		return 0, false, err
	}
	if !b.sealed {
		if b.isNullHot(col, row) {
			return 0, true, nil
		}
		return b.floats[col][row], false, nil
	}
	dec, isNull, err := b.cellDecoded(col, row, q)
	if err != nil || isNull {
		return 0, isNull, err
	}
	return dec.FltData[col][row], false, nil
}

// ReadCellBool reads (col, row) as bool transparently in hot or sealed mode.
func (b *Block) ReadCellBool(col, row int, q *QueryScratch) (bool, bool, error) {
	if err := b.checkCell(col, row, ColBool); err != nil {
		return false, false, err
	}
	if !b.sealed {
		if b.isNullHot(col, row) {
			return false, true, nil
		}
		return b.bools[col][row], false, nil
	}
	dec, isNull, err := b.cellDecoded(col, row, q)
	if err != nil || isNull {
		return false, isNull, err
	}
	return dec.IntsData[col][row] != 0, false, nil
}

// ReadCellBytesInto appends (col, row)'s bytes into dst[:0] transparently in hot or sealed mode.
func (b *Block) ReadCellBytesInto(col, row int, dst []byte, q *QueryScratch) ([]byte, bool, error) {
	if err := b.checkCell(col, row, ColBytes); err != nil {
		return dst[:0], false, err
	}
	if !b.sealed {
		if b.isNullHot(col, row) {
			return dst[:0], true, nil
		}
		bc := &b.bytes[col]
		return append(dst[:0], bc.bytesAt(bc.codes[row])...), false, nil
	}
	dec, isNull, err := b.cellDecoded(col, row, q)
	if err != nil || isNull {
		return dst[:0], isNull, err
	}
	return append(dst[:0], dec.BytesData[col][row]...), false, nil
}

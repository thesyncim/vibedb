package durable

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/storeio"
)

var _ colview.TableReader = (*TableVRS1Index)(nil)

func typedColKindToView(k TypedColumnKind) colview.ColKind {
	switch k {
	case TypedColInt64, TypedColTimestamp:
		return colview.ColInt64
	case TypedColFloat64:
		return colview.ColFloat64
	case TypedColBool:
		return colview.ColBool
	case TypedColText, TypedColUUID:
		return colview.ColDictText
	default:
		return colview.ColInvalid
	}
}

// VRS1ColViewScratch holds reusable column buffers for TableVRS1Index.AsColViewInto
// so projecting a VRS1 stripe into a concrete colview.TableView allocates zero
// bytes when warm without retaining a materialized copy on TableVRS1Index.
type VRS1ColViewScratch struct {
	cols          []colview.ColView
	ints          [][]int64
	floats        [][]float64
	bools         [][]bool
	uuids         [][][16]byte
	textArenas    [][]byte
	textSpans     [][][]byte
	dictCodes     [][]uint32
	nullBytes     [][]byte
	nullWords     [][]uint64
	stripeScratch storeio.VRT1StripeScratch
}

func (sc *VRS1ColViewScratch) prepare(ncols int) {
	if cap(sc.cols) < ncols {
		sc.cols = make([]colview.ColView, ncols)
	} else {
		sc.cols = sc.cols[:ncols]
		clear(sc.cols)
	}
	if cap(sc.ints) < ncols {
		sc.ints = make([][]int64, ncols)
	} else {
		sc.ints = sc.ints[:ncols]
	}
	if cap(sc.floats) < ncols {
		sc.floats = make([][]float64, ncols)
	} else {
		sc.floats = sc.floats[:ncols]
	}
	if cap(sc.bools) < ncols {
		sc.bools = make([][]bool, ncols)
	} else {
		sc.bools = sc.bools[:ncols]
	}
	if cap(sc.uuids) < ncols {
		sc.uuids = make([][][16]byte, ncols)
	} else {
		sc.uuids = sc.uuids[:ncols]
	}
	if cap(sc.textArenas) < ncols {
		sc.textArenas = make([][]byte, ncols)
	} else {
		sc.textArenas = sc.textArenas[:ncols]
	}
	if cap(sc.textSpans) < ncols {
		sc.textSpans = make([][][]byte, ncols)
	} else {
		sc.textSpans = sc.textSpans[:ncols]
	}
	if cap(sc.dictCodes) < ncols {
		sc.dictCodes = make([][]uint32, ncols)
	} else {
		sc.dictCodes = sc.dictCodes[:ncols]
	}
	if cap(sc.nullBytes) < ncols {
		sc.nullBytes = make([][]byte, ncols)
	} else {
		sc.nullBytes = sc.nullBytes[:ncols]
	}
	if cap(sc.nullWords) < ncols {
		sc.nullWords = make([][]uint64, ncols)
	} else {
		sc.nullWords = sc.nullWords[:ncols]
	}
}

func packNullBytesToUint64Into(dst []uint64, src []byte, rows int) []uint64 {
	if len(src) == 0 || rows <= 0 {
		return nil
	}
	words := colview.NullBitmapWords(rows)
	if cap(dst) < words {
		dst = make([]uint64, words)
	} else {
		dst = dst[:words]
		clear(dst)
	}
	n := len(src)
	if maxBytes := (rows + 7) >> 3; n > maxBytes {
		n = maxBytes
	}
	full := n >> 3
	for i := range full {
		dst[i] = binary.LittleEndian.Uint64(src[i*8:])
	}
	rem := n & 7
	if rem != 0 {
		var w uint64
		base := full * 8
		for j := range rem {
			w |= uint64(src[base+j]) << uint(j*8)
		}
		dst[full] = w
	}
	if tail := rows & 63; tail != 0 {
		dst[words-1] &= (uint64(1) << uint(tail)) - 1
	}
	return dst
}

// AsColViewInto projects all columns of idx into caller-owned reusable scratch
// and returns a concrete colview.TableView (0 B/op, 0 allocs/op warm).
func (idx *TableVRS1Index) AsColViewInto(sc *VRS1ColViewScratch) (colview.TableView, error) {
	if idx == nil || idx.schema == nil {
		return colview.TableView{}, ErrTableVRS1Schema
	}
	if sc == nil {
		sc = &VRS1ColViewScratch{}
	}
	ncols := len(idx.schema.cols)
	rows := idx.RowCount
	sc.prepare(ncols)
	for i, c := range idx.schema.cols {
		cv := colview.ColView{
			Name:     idx.schema.names[i],
			Kind:     typedColKindToView(c.kind),
			RowCount: rows,
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if i == idx.PKCol && len(idx.pkVals) == rows {
				cv.Ints = idx.pkVals
			} else {
				vals, nulls, err := idx.stripe.ProjectInt64ColumnInto(sc.ints[i][:0], sc.nullBytes[i][:0], i)
				if err != nil {
					return colview.TableView{}, err
				}
				sc.ints[i] = vals
				sc.nullBytes[i] = nulls
				cv.Ints = vals
				if len(nulls) != 0 {
					words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
					sc.nullWords[i] = words
					cv.Nulls = words
				}
			}
		case TypedColFloat64:
			vals, nulls, err := idx.stripe.ProjectFloat64ColumnInto(sc.floats[i][:0], sc.nullBytes[i][:0], i, &sc.stripeScratch)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.floats[i] = vals
			sc.nullBytes[i] = nulls
			cv.Floats = vals
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		case TypedColBool:
			vals, nulls, err := idx.stripe.ProjectBoolColumnInto(sc.bools[i][:0], sc.nullBytes[i][:0], i)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.bools[i] = vals
			sc.nullBytes[i] = nulls
			cv.Bools = vals
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		case TypedColText:
			arena, spans, nulls, err := idx.stripe.ProjectTextColumnInto(sc.textArenas[i][:0], sc.textSpans[i][:0], sc.nullBytes[i][:0], i, &sc.stripeScratch)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.textArenas[i] = arena
			sc.textSpans[i] = spans
			sc.nullBytes[i] = nulls
			codes := sc.dictCodes[i]
			if cap(codes) < rows {
				codes = make([]uint32, rows)
				for r := range rows {
					codes[r] = uint32(r)
				}
			} else if len(codes) != rows {
				codes = codes[:rows]
				for r := range rows {
					codes[r] = uint32(r)
				}
			}
			sc.dictCodes[i] = codes
			cv.DictCodes = codes
			cv.Dict = spans
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		case TypedColUUID:
			vals, nulls, err := idx.stripe.ProjectUUIDColumnInto(sc.uuids[i][:0], sc.nullBytes[i][:0], i)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.uuids[i] = vals
			sc.nullBytes[i] = nulls
			spans := sc.textSpans[i]
			if cap(spans) < rows {
				spans = make([][]byte, rows)
			} else {
				spans = spans[:rows]
			}
			for r := range rows {
				spans[r] = vals[r][:]
			}
			sc.textSpans[i] = spans
			codes := sc.dictCodes[i]
			if cap(codes) < rows {
				codes = make([]uint32, rows)
				for r := range rows {
					codes[r] = uint32(r)
				}
			} else if len(codes) != rows {
				codes = codes[:rows]
				for r := range rows {
					codes[r] = uint32(r)
				}
			}
			sc.dictCodes[i] = codes
			cv.DictCodes = codes
			cv.Dict = spans
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		default:
			return colview.TableView{}, ErrTableVRS1Schema
		}
		sc.cols[i] = cv
	}
	return colview.NewTableView(sc.cols, rows), nil
}

func (idx *TableVRS1Index) ensureColView() *colview.TableView {
	if idx == nil || idx.schema == nil {
		return nil
	}
	if v := idx.colView.Load(); v != nil {
		return v
	}
	var sc VRS1ColViewScratch
	built, err := idx.AsColViewInto(&sc)
	if err != nil {
		return nil
	}
	ptr := &built
	if idx.colView.CompareAndSwap(nil, ptr) {
		return ptr
	}
	return idx.colView.Load()
}

// AsColView exposes idx through the shared zero-allocation colview.TableReader
// contract, matching (*store.InMemSnapshot).AsColView. Returns nil when idx is nil.
func (idx *TableVRS1Index) AsColView() colview.TableReader {
	if idx == nil {
		return nil
	}
	return idx
}

// Len returns the number of rows in idx.
func (idx *TableVRS1Index) Len() int {
	if idx == nil {
		return 0
	}
	return idx.RowCount
}

// NumCols returns the number of columns in idx's schema.
func (idx *TableVRS1Index) NumCols() int {
	if idx == nil || idx.schema == nil {
		return 0
	}
	return len(idx.schema.cols)
}

// Kind returns the colview.ColKind of column col, or colview.ColInvalid if out of bounds.
func (idx *TableVRS1Index) Kind(col int) colview.ColKind {
	if idx == nil || idx.schema == nil || col < 0 || col >= len(idx.schema.cols) {
		return colview.ColInvalid
	}
	return typedColKindToView(idx.schema.cols[col].kind)
}

// ColName returns the schema name of column col, or "" if out of bounds.
func (idx *TableVRS1Index) ColName(col int) string {
	if idx == nil || idx.schema == nil || col < 0 || col >= len(idx.schema.names) {
		return ""
	}
	return idx.schema.names[col]
}

// IsNull reports whether (col, row) is NULL or out of bounds.
func (idx *TableVRS1Index) IsNull(col, row int) bool {
	if v := idx.ensureColView(); v != nil {
		return v.IsNull(col, row)
	}
	return true
}

// Int64 returns the non-NULL int64/timestamp value at (col, row) and true.
// Before the lazy colview is materialized it serves directly from pkVals or
// CompactVRT1Stripe.ReadRowInt64 without materializing other columns.
func (idx *TableVRS1Index) Int64(col, row int) (int64, bool) {
	if idx == nil || idx.schema == nil || col < 0 || col >= len(idx.schema.cols) || row < 0 || row >= idx.RowCount {
		return 0, false
	}
	if v := idx.colView.Load(); v != nil {
		return v.Int64(col, row)
	}
	k := idx.schema.cols[col].kind
	if k != TypedColInt64 && k != TypedColTimestamp {
		return 0, false
	}
	val, isNull, err := idx.ReadRowInt64(col, row)
	if err != nil || isNull {
		return 0, false
	}
	return val, true
}

// Float64 returns the non-NULL float64 value at (col, row) and true.
func (idx *TableVRS1Index) Float64(col, row int) (float64, bool) {
	if v := idx.ensureColView(); v != nil {
		return v.Float64(col, row)
	}
	return 0, false
}

// Bool returns the non-NULL bool value at (col, row) and true.
func (idx *TableVRS1Index) Bool(col, row int) (bool, bool) {
	if v := idx.ensureColView(); v != nil {
		return v.Bool(col, row)
	}
	return false, false
}

// DictBytes returns a zero-copy byte slice for the non-NULL text cell at (col, row) and true.
func (idx *TableVRS1Index) DictBytes(col, row int) ([]byte, bool) {
	if v := idx.ensureColView(); v != nil {
		return v.DictBytes(col, row)
	}
	return nil, false
}

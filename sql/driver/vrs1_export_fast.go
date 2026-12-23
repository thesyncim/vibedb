package driver

import (
	"bytes"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// VRS1ColumnBatch is a zero-copy columnar view of one projected VRS1 column
// across all rows in the stripe, bypassing query.Cell boxing.
// Slices remain valid until the owning VRS1ExportScratch is reused.
type VRS1ColumnBatch struct {
	Kind   durable.TypedColumnKind
	Nulls  []byte // LSB-first byte bitmap (1 = NULL); empty means all non-NULL
	Ints   []int64
	Floats []float64
	Bools  []bool
	Texts  [][]byte
}

// VRS1ExportScratch holds reusable caller-owned projection and decoding buffers
// so warm StreamVRS1TypedRowsInto / FormatVRS1RowsCSVInto / FormatVRS1RowsTSVInto
// calls execute at 0 B/op and 0 allocs/op.
// Not safe for concurrent sharing across goroutines.
type VRS1ExportScratch struct {
	cols    []vrs1ColBuf
	batches []VRS1ColumnBatch
	scratch storeio.VRT1StripeScratch
}

func (sc *VRS1ExportScratch) projectAll(
	idx *durable.TableVRS1Index,
	colIndices []int,
	colKinds []durable.TypedColumnKind,
) ([]VRS1ColumnBatch, int, error) {
	if idx == nil || len(colIndices) != len(colKinds) || len(colIndices) == 0 {
		return nil, 0, durable.ErrTableVRS1Schema
	}
	nCols := len(colIndices)
	if cap(sc.cols) < nCols {
		sc.cols = make([]vrs1ColBuf, nCols)
	} else {
		sc.cols = sc.cols[:nCols]
	}
	if cap(sc.batches) < nCols {
		sc.batches = make([]VRS1ColumnBatch, nCols)
	} else {
		sc.batches = sc.batches[:nCols]
	}
	rows := idx.RowCount
	for i := range nCols {
		col := colIndices[i]
		kind := colKinds[i]
		cb := &sc.cols[i]
		cb.kind = kind
		var err error
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
			if err != nil {
				return nil, 0, err
			}
			if len(cb.ints) != rows {
				return nil, 0, durable.ErrTableVRS1Schema
			}
			sc.batches[i] = VRS1ColumnBatch{Kind: kind, Nulls: cb.nulls, Ints: cb.ints}
		case durable.TypedColFloat64:
			cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &sc.scratch)
			if err != nil {
				return nil, 0, err
			}
			if len(cb.floats) != rows {
				return nil, 0, durable.ErrTableVRS1Schema
			}
			sc.batches[i] = VRS1ColumnBatch{Kind: kind, Nulls: cb.nulls, Floats: cb.floats}
		case durable.TypedColBool:
			cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
			if err != nil {
				return nil, 0, err
			}
			if len(cb.bools) != rows {
				return nil, 0, durable.ErrTableVRS1Schema
			}
			sc.batches[i] = VRS1ColumnBatch{Kind: kind, Nulls: cb.nulls, Bools: cb.bools}
		case durable.TypedColText:
			cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &sc.scratch)
			if err != nil {
				return nil, 0, err
			}
			if len(cb.tSpans) != rows {
				return nil, 0, durable.ErrTableVRS1Schema
			}
			sc.batches[i] = VRS1ColumnBatch{Kind: kind, Nulls: cb.nulls, Texts: cb.tSpans}
		default:
			return nil, 0, durable.ErrTableVRS1Schema
		}
	}
	return sc.batches, rows, nil
}

// StreamVRS1TypedRowsInto projects the requested VRS1 columns directly into
// caller-owned columnar buffers and invokes fn once with zero query.Cell boxing
// or per-row materialization overhead. Warm calls allocate 0 B/op, 0 allocs/op.
func StreamVRS1TypedRowsInto(
	idx *durable.TableVRS1Index,
	colIndices []int,
	colKinds []durable.TypedColumnKind,
	sc *VRS1ExportScratch,
	fn func(batch []VRS1ColumnBatch, rows int) error,
) (int, error) {
	if sc == nil || fn == nil {
		return 0, durable.ErrTableVRS1Schema
	}
	batches, rows, err := sc.projectAll(idx, colIndices, colKinds)
	if err != nil {
		return 0, err
	}
	if err := fn(batches, rows); err != nil {
		return 0, err
	}
	return rows, nil
}

// FormatVRS1RowsCSVInto directly formats projected VRS1 column stripes into dst
// as RFC 4180 CSV rows without calling materializeIntoResult or boxing query.Cell.
// NULL fields emit empty cells. Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func FormatVRS1RowsCSVInto(
	dst []byte,
	idx *durable.TableVRS1Index,
	colIndices []int,
	colKinds []durable.TypedColumnKind,
	sc *VRS1ExportScratch,
) ([]byte, int, error) {
	if sc == nil {
		return dst, 0, durable.ErrTableVRS1Schema
	}
	batches, rows, err := sc.projectAll(idx, colIndices, colKinds)
	if err != nil {
		return dst, 0, err
	}
	nCols := len(batches)
	for row := range rows {
		byteIdx := row >> 3
		bit := byte(1 << (uint(row) & 7))
		for ci := range nCols {
			if ci > 0 {
				dst = append(dst, ',')
			}
			col := &batches[ci]
			if len(col.Nulls) != 0 && (col.Nulls[byteIdx]&bit) != 0 {
				continue
			}
			switch col.Kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dst = strconv.AppendInt(dst, col.Ints[row], 10)
			case durable.TypedColFloat64:
				dst = strconv.AppendFloat(dst, col.Floats[row], 'g', -1, 64)
			case durable.TypedColBool:
				if col.Bools[row] {
					dst = append(dst, 't')
				} else {
					dst = append(dst, 'f')
				}
			case durable.TypedColText:
				dst = appendCSVBytes(dst, col.Texts[row])
			}
		}
		dst = append(dst, '\n')
	}
	return dst, rows, nil
}

func appendCSVBytes(dst, raw []byte) []byte {
	needQuote := false
	for _, b := range raw {
		if b == ',' || b == '"' || b == '\n' || b == '\r' {
			needQuote = true
			break
		}
	}
	if !needQuote {
		return append(dst, raw...)
	}
	dst = append(dst, '"')
	for {
		q := bytes.IndexByte(raw, '"')
		if q < 0 {
			dst = append(dst, raw...)
			break
		}
		dst = append(dst, raw[:q]...)
		dst = append(dst, '"', '"')
		raw = raw[q+1:]
	}
	return append(dst, '"')
}

// FormatVRS1RowsTSVInto directly formats projected VRS1 column stripes into dst
// as PostgreSQL COPY TEXT (tab-delimited, \N for NULL, backslash-escaped control
// bytes) without calling materializeIntoResult or boxing query.Cell.
// Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func FormatVRS1RowsTSVInto(
	dst []byte,
	idx *durable.TableVRS1Index,
	colIndices []int,
	colKinds []durable.TypedColumnKind,
	sc *VRS1ExportScratch,
) ([]byte, int, error) {
	if sc == nil {
		return dst, 0, durable.ErrTableVRS1Schema
	}
	batches, rows, err := sc.projectAll(idx, colIndices, colKinds)
	if err != nil {
		return dst, 0, err
	}
	nCols := len(batches)
	for row := range rows {
		byteIdx := row >> 3
		bit := byte(1 << (uint(row) & 7))
		for ci := range nCols {
			if ci > 0 {
				dst = append(dst, '\t')
			}
			col := &batches[ci]
			if len(col.Nulls) != 0 && (col.Nulls[byteIdx]&bit) != 0 {
				dst = append(dst, '\\', 'N')
				continue
			}
			switch col.Kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dst = strconv.AppendInt(dst, col.Ints[row], 10)
			case durable.TypedColFloat64:
				dst = strconv.AppendFloat(dst, col.Floats[row], 'g', -1, 64)
			case durable.TypedColBool:
				if col.Bools[row] {
					dst = append(dst, 't')
				} else {
					dst = append(dst, 'f')
				}
			case durable.TypedColText:
				dst = appendTSVBytes(dst, col.Texts[row])
			}
		}
		dst = append(dst, '\n')
	}
	return dst, rows, nil
}

func appendTSVBytes(dst, raw []byte) []byte {
	hasEsc := false
	for _, b := range raw {
		if b == '\\' || b == '\t' || b == '\n' || b == '\r' {
			hasEsc = true
			break
		}
	}
	if !hasEsc {
		return append(dst, raw...)
	}
	for _, b := range raw {
		switch b {
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		default:
			dst = append(dst, b)
		}
	}
	return dst
}

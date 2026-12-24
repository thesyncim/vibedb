package exprjit

import "github.com/thesyncim/vibedb/internal/pgv3enc"

// validatePipelineWireCols checks upfront that every projected wire column and
// optional NULL bitmap covers cols.RowCount, so inner emission loops skip
// per-row bounds errors.
func validatePipelineWireCols(wireCols []PipelineWireCol, cols *PipelineCols) error {
	rowCount := cols.RowCount
	if rowCount == 0 {
		return nil
	}
	needWords := (rowCount + 63) >> 6
	for _, wc := range wireCols {
		c := wc.ColIdx
		if c < 0 || c >= MaxCols {
			return ErrBounds
		}
		switch wc.Kind {
		case WireColInt64, WireColBool:
			if len(cols.Cols[c]) < rowCount {
				return ErrBounds
			}
		case WireColFloat64:
			if len(cols.F64Cols[c]) < rowCount {
				return ErrBounds
			}
		case WireColBytes:
			if len(cols.BytesCols[c]) < rowCount {
				return ErrBounds
			}
		default:
			return ErrInvalidIR
		}
		if len(cols.ColNulls[c]) > 0 && len(cols.ColNulls[c]) < needWords {
			return ErrBounds
		}
	}
	return nil
}

// appendPipelineWireRowsNoNull emits PGv3 DataRow ('D') frames directly into
// dst for dense NOT-NULL projected columns with zero heap allocations when dst
// has spare capacity.
func appendPipelineWireRowsNoNull(dst []byte, wireCols []PipelineWireCol, cols *PipelineCols, indices []uint32) []byte {
	numCols := uint16(len(wireCols))
	for _, rawIdx := range indices {
		r := int(rawIdx)
		var start int
		dst, start = pgv3enc.BeginDataRow(dst, numCols)
		for _, wc := range wireCols {
			c := wc.ColIdx
			switch wc.Kind {
			case WireColInt64:
				v := cols.Cols[c][r]
				if wc.Binary {
					dst = pgv3enc.AppendInt64Bin(dst, v)
				} else {
					dst = pgv3enc.AppendInt64Text(dst, v)
				}
			case WireColFloat64:
				v := cols.F64Cols[c][r]
				if wc.Binary {
					dst = pgv3enc.AppendFloat64Bin(dst, v)
				} else {
					dst = pgv3enc.AppendFloat64Text(dst, v)
				}
			case WireColBool:
				v := cols.Cols[c][r] != 0
				if wc.Binary {
					dst = pgv3enc.AppendBoolBin(dst, v)
				} else {
					dst = pgv3enc.AppendBoolText(dst, v)
				}
			case WireColBytes:
				dst = pgv3enc.AppendBytes(dst, cols.BytesCols[c][r])
			}
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst
}

// appendPipelineWireRowsNulls emits PGv3 DataRow ('D') frames directly into dst
// honoring per-column LSB-first 64-bit NULL bitmaps (1 = SQL NULL).
func appendPipelineWireRowsNulls(dst []byte, wireCols []PipelineWireCol, cols *PipelineCols, indices []uint32) []byte {
	numCols := uint16(len(wireCols))
	for _, rawIdx := range indices {
		r := int(rawIdx)
		wordIdx := r >> 6
		bitMask := uint64(1) << (uint(r) & 63)
		var start int
		dst, start = pgv3enc.BeginDataRow(dst, numCols)
		for _, wc := range wireCols {
			c := wc.ColIdx
			nulls := cols.ColNulls[c]
			if len(nulls) > 0 && (nulls[wordIdx]&bitMask) != 0 {
				dst = pgv3enc.AppendNull(dst)
				continue
			}
			switch wc.Kind {
			case WireColInt64:
				v := cols.Cols[c][r]
				if wc.Binary {
					dst = pgv3enc.AppendInt64Bin(dst, v)
				} else {
					dst = pgv3enc.AppendInt64Text(dst, v)
				}
			case WireColFloat64:
				v := cols.F64Cols[c][r]
				if wc.Binary {
					dst = pgv3enc.AppendFloat64Bin(dst, v)
				} else {
					dst = pgv3enc.AppendFloat64Text(dst, v)
				}
			case WireColBool:
				v := cols.Cols[c][r] != 0
				if wc.Binary {
					dst = pgv3enc.AppendBoolBin(dst, v)
				} else {
					dst = pgv3enc.AppendBoolText(dst, v)
				}
			case WireColBytes:
				dst = pgv3enc.AppendBytes(dst, cols.BytesCols[c][r])
			}
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst
}

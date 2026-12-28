package query

import (
	"strconv"

	"github.com/thesyncim/vibejson"
)

func (p *plan) runTableBatchesInto(dst *Result, batches []TableBatch, tb *tableBatchPlan, w *Workspace) error {
	if err := w.cancel.err(); err != nil {
		return err
	}
	valuePaths, numPaths := tb.valuePaths, tb.numPaths
	if len(valuePaths) != len(p.valuePaths) || len(numPaths) != len(p.numPaths) {
		var valStack, numStack [16]tableBatchPath
		var ok bool
		valuePaths, numPaths, ok = p.resolveTableBatchPaths(tb.names, valStack[:0], numStack[:0], false)
		if !ok {
			return errTableBatch
		}
	}
	need := 0
	for i := range valuePaths {
		if valuePaths[i].col >= need {
			need = valuePaths[i].col + 1
		}
	}
	for i := range numPaths {
		if numPaths[i].col >= need {
			need = numPaths[i].col + 1
		}
	}
	rows := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != tb.table {
			continue
		}
		if b.Rows < 0 || len(b.Columns) < need {
			return errTableBatch
		}
		for j := range valuePaths {
			if valuePaths[j].col >= 0 && len(b.Columns[valuePaths[j].col]) != b.Rows {
				return errTableBatch
			}
		}
		for j := range numPaths {
			if numPaths[j].col >= 0 && len(b.Columns[numPaths[j].col]) != b.Rows {
				return errTableBatch
			}
		}
		rows += b.Rows
	}
	if p.hasLimit && p.limit == 0 && !p.requiresSQLDomainScan() {
		return dst.prepare(p, 0)
	}
	if err := w.activeHeapWorkBudget().admitPlanner(p, rows, heapWorkSegment, false, 0); err != nil {
		return err
	}
	if err := w.activeHeapWorkBudget().admitRows(p, rows, heapWorkSegment, 1); err != nil {
		return err
	}
	w.candidateUsed = 0
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.groupKey = w.groupKey[:0]
	w.groupOrder = w.groupOrder[:0]
	w.interner.Reset()

	ctx := &w.ctx
	ctx.s = nil
	ctx.rows = rows
	ctx.values = resize(ctx.values, len(p.valuePaths))
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	w.raws = resize(w.raws, len(p.valuePaths))

	// Fill filter columns first so WHERE can run before late columns are converted.
	if err := ctx.fillTableBatchValueCols(w, batches, tb.table, p.filterCols, valuePaths, rows, &w.text, nil); err != nil {
		return err
	}
	var selected []int
	var err error
	if p.where != nil {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
		if len(selected) == 0 {
			return p.emit(dst, ctx, selected, w)
		}
	}
	if err := ctx.fillTableBatchValueCols(w, batches, tb.table, p.lateCols, valuePaths, rows, &w.lateText, selected); err != nil {
		return err
	}
	if err := ctx.fillTableBatchNumCols(w, batches, tb.table, valuePaths, numPaths, rows, &w.lateText, selected); err != nil {
		return err
	}
	if p.where == nil {
		if (p.singleRow || p.grouped) && !p.requiresSQLDomainScan() && len(p.joins) == 0 {
			if p.grouped {
				return p.runGroupedMode(dst, ctx, nil, true, w)
			}
			return p.runAggregateDenseInto(dst, ctx, w)
		}
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
	}
	return p.emit(dst, ctx, selected, w)
}

func (ctx *execCtx) fillTableBatchValueCols(
	w *Workspace, batches []TableBatch, table string,
	cols []int, valuePaths []tableBatchPath, rows int,
	text *[]byte,
	sel []int,
) error {
	if len(cols) == 0 {
		return nil
	}
	textNeed := 0
	for _, c := range cols {
		ctx.invalidateDenseCol(c)
		bp := &valuePaths[c]
		if bp.col < 0 {
			continue
		}
		if len(bp.suffix.Tokens) != 0 {
			raws := resize(w.raws[c], rows)
			if err := fillTableBatchNestedRaws(raws, batches, table, bp.col, bp.suffix, sel, w.cancel); err != nil {
				return err
			}
			w.raws[c] = raws
			escaped, err := tableBatchEscapedBytes(raws, sel, w.cancel)
			if err != nil {
				return err
			}
			textNeed += escaped
			continue
		}
		need, err := tableBatchTextNeed(batches, table, bp.col, bp.raw, w.cancel)
		if err != nil {
			return err
		}
		textNeed += need
	}
	if textNeed > 0 && cap(*text)-len(*text) < textNeed {
		*text = make([]byte, len(*text), growCap(cap(*text), len(*text)+textNeed))
	}
	for _, c := range cols {
		dst := resize(ctx.values[c], rows)
		bp := &valuePaths[c]
		if bp.col < 0 {
			clear(dst)
		} else if len(bp.suffix.Tokens) != 0 {
			raws := w.raws[c]
			if err := classifyTableBatchRaws(dst, raws, sel, text, w.cancel); err != nil {
				return err
			}
		} else {
			if err := fillTableBatchScalars(dst, batches, table, bp.col, bp.raw, text, w.cancel); err != nil {
				return err
			}
		}
		ctx.values[c] = dst
	}
	return nil
}

func (ctx *execCtx) fillTableBatchNumCols(
	w *Workspace, batches []TableBatch, table string,
	valuePaths, numPaths []tableBatchPath, rows int,
	text *[]byte,
	sel []int,
) error {
	if len(numPaths) == 0 {
		return nil
	}
	var reuseStack [16]int
	var reuse []int
	if len(numPaths) <= len(reuseStack) {
		reuse = reuseStack[:len(numPaths)]
	} else {
		reuse = make([]int, len(numPaths))
	}
	textNeed := 0
	for i := range numPaths {
		bp := &numPaths[i]
		reuse[i] = -1
		if len(bp.suffix.Tokens) == 0 {
			for vc := range valuePaths {
				if len(valuePaths[vc].suffix.Tokens) == 0 && valuePaths[vc].col == bp.col && len(ctx.values[vc]) == rows {
					reuse[i] = vc
					break
				}
			}
		}
		if reuse[i] >= 0 {
			continue
		}
		if len(bp.suffix.Tokens) != 0 {
			raws := resize(w.numRaws, rows)
			if err := fillTableBatchNestedRaws(raws, batches, table, bp.col, bp.suffix, sel, w.cancel); err != nil {
				return err
			}
			w.numRaws = raws
			escaped, err := tableBatchEscapedBytes(raws, sel, w.cancel)
			if err != nil {
				return err
			}
			textNeed += escaped
			continue
		}
		need, err := tableBatchTextNeed(batches, table, bp.col, false, w.cancel)
		if err != nil {
			return err
		}
		textNeed += need
	}
	if textNeed > 0 && cap(*text)-len(*text) < textNeed {
		*text = make([]byte, len(*text), growCap(cap(*text), len(*text)+textNeed))
	}
	for i := range numPaths {
		ctx.nums[i].denseInt = false
		if vc := reuse[i]; vc >= 0 {
			ctx.nums[i].vals = ctx.values[vc]
			continue
		}
		bp := &numPaths[i]
		dst := resize(ctx.nums[i].vals, rows)
		if len(bp.suffix.Tokens) != 0 {
			raws := resize(w.numRaws, rows)
			if err := fillTableBatchNestedRaws(raws, batches, table, bp.col, bp.suffix, sel, w.cancel); err != nil {
				return err
			}
			w.numRaws = raws
			if err := classifyTableBatchRaws(dst, raws, sel, text, w.cancel); err != nil {
				return err
			}
		} else {
			if err := fillTableBatchScalars(dst, batches, table, bp.col, false, text, w.cancel); err != nil {
				return err
			}
		}
		ctx.nums[i].vals = dst
	}
	return nil
}

// A sparse gather leaves old values in unselected slots. Both the text
// budget and classification must visit only the rows filled for this run.
func tableBatchEscapedBytes(raws []vibejson.RawValue, selected []int, cancel *CancelFlag) (int, error) {
	if selected == nil {
		return escapedTextBytesCancelable(raws, cancel)
	}
	need := 0
	for _, row := range selected {
		if err := cancel.checkpoint(row); err != nil {
			return 0, err
		}
		n, err := escapedTextBytesCancelable(raws[row:row+1], cancel)
		if err != nil {
			return 0, err
		}
		need += n
	}
	return need, nil
}

func classifyTableBatchRaws(dst []scalar, raws []vibejson.RawValue, selected []int, text *[]byte, cancel *CancelFlag) error {
	if selected != nil {
		for _, row := range selected {
			if err := cancel.checkpoint(row); err != nil {
				return err
			}
			dst[row] = classifyRawInto(raws[row], text)
		}
		return nil
	}
	for row, raw := range raws {
		if err := cancel.checkpoint(row); err != nil {
			return err
		}
		dst[row] = classifyRawInto(raw, text)
	}
	return nil
}

func fillTableBatchNestedRaws(
	dst []vibejson.RawValue,
	batches []TableBatch,
	table string,
	colIdx int,
	suffix vibejson.CompiledPointer,
	selected []int,
	cancel *CancelFlag,
) error {
	if selected != nil {
		off, si := 0, 0
		for i := range batches {
			b := &batches[i]
			if b.Table != table || b.Rows == 0 {
				continue
			}
			cells := b.Columns[colIdx]
			end := off + b.Rows
			for si < len(selected) && selected[si] < end {
				row := selected[si]
				si++
				if err := cancel.checkpoint(row); err != nil {
					return err
				}
				raw, err := cells[row-off].resolveNestedRaw(suffix)
				if err != nil {
					return err
				}
				dst[row] = raw
			}
			off = end
			if si >= len(selected) {
				break
			}
		}
		return nil
	}
	off := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != table || b.Rows == 0 {
			continue
		}
		cells := b.Columns[colIdx]
		for r := range cells {
			if err := cancel.checkpoint(off + r); err != nil {
				return err
			}
			raw, err := cells[r].resolveNestedRaw(suffix)
			if err != nil {
				return err
			}
			dst[off+r] = raw
		}
		off += b.Rows
	}
	return nil
}

func (c *Cell) resolveNestedRaw(suffix vibejson.CompiledPointer) (vibejson.RawValue, error) {
	switch {
	case c.kind == TypeNull && c.flag&cellMissing != 0:
		return vibejson.RawValue{}, nil
	case c.kind == TypeNull:
		return vibejson.RawValue{Src: nullBytes}, nil
	case c.raw == nil:
		return vibejson.RawValue{}, nil
	default:
		resolved, ok, err := suffix.GetRawTrusted(c.raw)
		if err != nil {
			return vibejson.RawValue{}, err
		}
		if !ok {
			return vibejson.RawValue{}, nil
		}
		return resolved, nil
	}
}

func tableBatchTextNeed(batches []TableBatch, table string, colIdx int, needRaw bool, cancel *CancelFlag) (int, error) {
	need := 0
	var scratch [32]byte
	for i := range batches {
		b := &batches[i]
		if b.Table != table || b.Rows == 0 {
			continue
		}
		cells := b.Columns[colIdx]
		for r := range cells {
			if err := cancel.checkpoint(r); err != nil {
				return 0, err
			}
			c := &cells[r]
			if c.raw != nil {
				continue
			}
			switch c.kind {
			case TypeNumber:
				if c.flag&cellInteger != 0 {
					if needRaw {
						need += len(strconv.AppendInt(scratch[:0], int64(c.word), 10))
					}
					continue
				}
				need += encodedCellJSONBytes(*c)
			case TypeString:
				if needRaw {
					n, _, err := relationEncodedStringBytesCancelable(c.text, cancel)
					if err != nil {
						return 0, err
					}
					need += n
				}
			case TypeJSON:
				need += encodedCellJSONBytes(*c)
			}
		}
	}
	return need, nil
}

func fillTableBatchScalars(dst []scalar, batches []TableBatch, table string, colIdx int, needRaw bool, text *[]byte, cancel *CancelFlag) error {
	off := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != table || b.Rows == 0 {
			continue
		}
		cells := b.Columns[colIdx]
		for r := range cells {
			if err := cancel.checkpoint(off + r); err != nil {
				return err
			}
			dst[off+r] = cells[r].toScalar(needRaw, text)
		}
		off += b.Rows
	}
	return nil
}

func (cell *Cell) toScalar(needRaw bool, text *[]byte) scalar {
	switch cell.kind {
	case TypeNull:
		if cell.flag&cellMissing != 0 {
			return scalar{kind: kindNull}
		}
		if needRaw && cell.raw == nil {
			return scalar{kind: kindNull, raw: nullBytes}
		}
		return scalar{kind: kindNull, raw: cell.raw}
	case TypeBool:
		v := cell.flag&cellTrue != 0
		raw := cell.raw
		if needRaw && raw == nil {
			if v {
				raw = trueBytes
			} else {
				raw = falseBytes
			}
		}
		return scalar{kind: kindBool, bval: v, raw: raw}
	case TypeNumber:
		if cell.flag&cellInteger != 0 {
			iv := int64(cell.word)
			raw := cell.raw
			if needRaw && raw == nil {
				mark := len(*text)
				*text = strconv.AppendInt(*text, iv, 10)
				raw = (*text)[mark:len(*text):len(*text)]
			}
			return scalar{kind: kindNumber, isInt: true, ival: iv, num: raw, raw: raw}
		}
		raw := cell.raw
		if raw == nil {
			mark := len(*text)
			*text = cell.AppendJSON(*text)
			raw = (*text)[mark:len(*text):len(*text)]
		}
		s := scalar{kind: kindNumber, num: raw, raw: raw}
		if i, ok := parseExactInt64JSON(raw); ok {
			s.isInt, s.ival = true, i
		}
		return s
	case TypeString:
		raw := cell.raw
		if needRaw && raw == nil {
			mark := len(*text)
			*text = cell.AppendJSON(*text)
			raw = (*text)[mark:len(*text):len(*text)]
		}
		return scalar{kind: kindString, sval: cell.text, raw: raw}
	default:
		raw := cell.raw
		if raw == nil {
			mark := len(*text)
			*text = cell.AppendJSON(*text)
			raw = (*text)[mark:len(*text):len(*text)]
		}
		return scalar{kind: kindContainer, raw: raw}
	}
}

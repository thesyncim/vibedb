package gateway

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (t *PartialAggTable) bigVal(idx int) (*big.Int, bool) {
	for i := range t.bigVals {
		if t.bigVals[i].idx == idx {
			return t.bigVals[i].val, true
		}
	}
	return nil, false
}

func (t *PartialAggTable) deleteBig(idx int) {
	for i := range t.bigVals {
		if t.bigVals[i].idx == idx {
			last := len(t.bigVals) - 1
			t.bigVals[i] = t.bigVals[last]
			t.bigVals[last] = aggBigEntry{}
			t.bigVals = t.bigVals[:last]
			return
		}
	}
}

func (t *PartialAggTable) cellVal(idx int) query.Cell {
	for i := range t.cellVals {
		if t.cellVals[i].idx == idx {
			return t.cellVals[i].val
		}
	}
	return query.Cell{}
}

func (t *PartialAggTable) addBig(idx int, v *big.Int) {
	if cur, ok := t.bigVal(idx); ok {
		cur.Add(cur, v)
	} else {
		t.bigVals = append(t.bigVals, aggBigEntry{idx: idx, val: new(big.Int).Set(v)})
	}
	t.hasBig = true
}

func (t *PartialAggTable) setCell(idx int, c query.Cell) {
	owned := t.ownArena.own(c)
	for i := range t.cellVals {
		if t.cellVals[i].idx == idx {
			t.cellVals[i].val = owned
			t.hasCell = true
			return
		}
	}
	t.cellVals = append(t.cellVals, aggCellEntry{idx: idx, val: owned})
	t.hasCell = true
}

func (t *PartialAggTable) addInt64Checked(idx int, delta int64) {
	fl := t.aggFlags[idx]
	if fl&aggFlagBig != 0 {
		t.addBig(idx, big.NewInt(delta))
		return
	}
	if fl&aggFlagFloat != 0 {
		t.aggF64[idx] += float64(delta)
		return
	}
	cur := t.aggInt[idx]
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		sum := new(big.Int).SetInt64(cur)
		sum.Add(sum, big.NewInt(delta))
		t.addBig(idx, sum)
		t.aggFlags[idx] = (fl | aggFlagHasValue | aggFlagBig)
		return
	}
	t.aggInt[idx] = cur + delta
	t.aggFlags[idx] = fl | aggFlagHasValue
}

func (t *PartialAggTable) foldCellSum(idx int, c *query.Cell, isFloat8 bool) error {
	if c.IsNull() {
		return nil
	}
	fl := t.aggFlags[idx]
	if isFloat8 {
		f, ok := cellAsFloat64(c)
		if !ok {
			return fmt.Errorf("%w: non-numeric float8 SUM cell", ErrMergeAggregate)
		}
		if fl&aggFlagHasValue == 0 {
			t.aggF64[idx] = f
		} else {
			t.aggF64[idx] += f
		}
		t.aggFlags[idx] = fl | aggFlagHasValue | aggFlagFloat
		return nil
	}
	if v, ok := c.Int64(); ok {
		t.addInt64Checked(idx, v)
		return nil
	}
	if raw := c.Payload(); len(raw) != 0 {
		trimmed := bytes.TrimSpace(raw)
		if isExactIntBytes(trimmed) {
			var bi big.Int
			if _, ok := bi.SetString(byteview.String(trimmed), 10); ok {
				if fl&aggFlagBig == 0 && fl&aggFlagHasValue != 0 && fl&aggFlagFloat == 0 {
					bi.Add(&bi, big.NewInt(t.aggInt[idx]))
				} else if fl&aggFlagFloat != 0 {
					t.aggF64[idx] += float64FromBigInt(&bi)
					t.aggFlags[idx] = fl | aggFlagHasValue
					return nil
				}
				t.addBig(idx, &bi)
				t.aggFlags[idx] = fl | aggFlagHasValue | aggFlagBig
				return nil
			}
		}
	}
	if f, ok := cellAsFloat64(c); ok {
		if fl&aggFlagFloat == 0 {
			if fl&aggFlagBig != 0 {
				bv, _ := t.bigVal(idx)
				t.aggF64[idx], _ = new(big.Float).SetInt(bv).Float64()
				t.deleteBig(idx)
				fl &^= aggFlagBig
			} else if fl&aggFlagHasValue != 0 {
				t.aggF64[idx] = float64(t.aggInt[idx])
			} else {
				t.aggF64[idx] = 0
			}
			fl |= aggFlagFloat
		}
		t.aggF64[idx] += f
		t.aggFlags[idx] = fl | aggFlagHasValue
		return nil
	}
	raw := c.Payload()
	if len(raw) == 0 {
		return fmt.Errorf("%w: invalid SUM cell", ErrMergeAggregate)
	}
	var bi big.Int
	if _, ok := bi.SetString(byteview.String(bytes.TrimSpace(raw)), 10); ok {
		if fl&aggFlagBig == 0 && fl&aggFlagHasValue != 0 && fl&aggFlagFloat == 0 {
			bi.Add(&bi, big.NewInt(t.aggInt[idx]))
		}
		t.addBig(idx, &bi)
		t.aggFlags[idx] = fl | aggFlagHasValue | aggFlagBig
		return nil
	}
	return fmt.Errorf("%w: non-numeric SUM cell", ErrMergeAggregate)
}

func (t *PartialAggTable) foldCellExtreme(idx int, c *query.Cell, isMax bool) {
	if c.IsNull() {
		return
	}
	fl := t.aggFlags[idx]
	if v, ok := c.Int64(); ok {
		if fl&aggFlagHasValue == 0 {
			t.aggInt[idx] = v
			t.aggFlags[idx] = aggFlagHasValue
			return
		}
		if fl&(aggFlagFloat|aggFlagCell) == 0 {
			cur := t.aggInt[idx]
			if (isMax && v > cur) || (!isMax && v < cur) {
				t.aggInt[idx] = v
			}
			return
		}
	}
	var cur query.Cell
	if fl&aggFlagHasValue == 0 {
		t.setCell(idx, *c)
		t.aggFlags[idx] = aggFlagHasValue | aggFlagCell
		return
	}
	if fl&aggFlagCell != 0 {
		cur = t.cellVal(idx)
	} else if fl&aggFlagFloat != 0 {
		cur = query.FloatSpellingCell(t.aggF64[idx], nil)
	} else {
		cur = query.Int64Cell(t.aggInt[idx])
	}
	cmp := query.CompareCells(c, &cur)
	if (isMax && cmp > 0) || (!isMax && cmp < 0) {
		t.setCell(idx, *c)
		t.aggFlags[idx] = aggFlagHasValue | aggFlagCell
	}
}

func isExactIntBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '-' {
		if len(b) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

func float64FromBigInt(v *big.Int) float64 {
	f, _ := new(big.Float).SetInt(v).Float64()
	return f
}

func cellAsFloat64(c *query.Cell) (float64, bool) {
	if v, ok := c.Int64(); ok {
		return float64(v), true
	}
	if f, ok := c.Float64(); ok {
		return f, true
	}
	if raw := c.Payload(); len(raw) != 0 {
		f, err := strconv.ParseFloat(byteview.String(bytes.TrimSpace(raw)), 64)
		if err == nil || math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

// AddRawRows folds shard-local raw input rows into the Stage-1 partial aggregator.
func (t *PartialAggTable) AddRawRows(raw *colwire.Rows) error {
	if t.isPartial {
		return fmt.Errorf("%w: AddRawRows called on partial combiner", ErrMergeAggregate)
	}
	return t.addRows(raw)
}

// AddPartialRows folds a decoded shard partial aggregate block into the Stage-2
// coordinator combiner.
func (t *PartialAggTable) AddPartialRows(partial *colwire.Rows) error {
	if !t.isPartial {
		return fmt.Errorf("%w: AddPartialRows called on raw aggregator", ErrMergeAggregate)
	}
	if partial.Len() != 0 && partial.Columns() != t.partialWidth {
		return fmt.Errorf("%w: partial width got=%d want=%d", ErrMergeSchema, partial.Columns(), t.partialWidth)
	}
	return t.addRows(partial)
}

func (t *PartialAggTable) addRows(rows *colwire.Rows) error {
	n := rows.Len()
	if n == 0 {
		return nil
	}
	ncols := rows.Columns()
	t.inCols = rowCols(rows, ncols, t.inCols)
	cols := t.inCols
	nKeys := len(t.spec.GroupKeyCols)
	nAgg := len(t.spec.Aggs)

	var partialKeyIdxs [8]int
	var keyColIdxs []int
	if t.isPartial {
		if nKeys <= len(partialKeyIdxs) {
			keyColIdxs = partialKeyIdxs[:nKeys]
		} else {
			keyColIdxs = make([]int, nKeys)
		}
		for i := range nKeys {
			keyColIdxs[i] = i
		}
	} else {
		keyColIdxs = t.spec.GroupKeyCols
	}

	// Global ungrouped aggregate (0 GROUP BY keys): always group 0.
	if nKeys == 0 {
		if t.numGroups == 0 {
			t.allocGroup()
		}
		for r := range n {
			if err := t.foldRowAggs(0, cols, r, nAgg); err != nil {
				return err
			}
		}
		return nil
	}

	// Fast path: single int64 / nullable-int64 GROUP BY key column.
	if t.singleKey {
		kc := cols[t.singleKeyCol]
		for r := range n {
			cell := &kc[r]
			var g int
			if v, ok := cell.Int64(); ok {
				g = t.findOrInsertSingleInt64(v, 0)
			} else if cell.IsNull() {
				g = t.findOrInsertSingleInt64(0, 1)
			} else {
				t.promoteSingleKeyToGeneral()
				for r2 := r; r2 < n; r2++ {
					g2 := t.findOrInsertGeneral(cols, keyColIdxs, r2)
					if err := t.foldRowAggs(g2, cols, r2, nAgg); err != nil {
						return err
					}
				}
				return nil
			}
			if err := t.foldRowAggs(g, cols, r, nAgg); err != nil {
				return err
			}
		}
		return nil
	}

	// General composite / string / decimal GROUP BY keys.
	for r := range n {
		g := t.findOrInsertGeneral(cols, keyColIdxs, r)
		if err := t.foldRowAggs(g, cols, r, nAgg); err != nil {
			return err
		}
	}
	return nil
}

func (t *PartialAggTable) foldRowAggs(g int, cols [][]query.Cell, r, nAgg int) error {
	base := g * nAgg
	for a := range nAgg {
		spec := t.spec.Aggs[a]
		idx := base + a
		if !t.isPartial {
			switch spec.Op {
			case PartialAggCount:
				if spec.InputCol < 0 || !cols[spec.InputCol][r].IsNull() {
					t.addInt64Checked(idx, 1)
				}
			case PartialAggSum:
				c := &cols[spec.InputCol][r]
				if !spec.Float8 {
					if v, ok := c.Int64(); ok {
						t.addInt64Checked(idx, v)
						continue
					}
				}
				if err := t.foldCellSum(idx, c, spec.Float8); err != nil {
					return err
				}
			case PartialAggMin:
				c := &cols[spec.InputCol][r]
				if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
					if t.aggFlags[idx]&aggFlagHasValue == 0 || v < t.aggInt[idx] {
						t.aggInt[idx] = v
						t.aggFlags[idx] = aggFlagHasValue
					}
					continue
				}
				t.foldCellExtreme(idx, c, false)
			case PartialAggMax:
				c := &cols[spec.InputCol][r]
				if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
					if t.aggFlags[idx]&aggFlagHasValue == 0 || v > t.aggInt[idx] {
						t.aggInt[idx] = v
						t.aggFlags[idx] = aggFlagHasValue
					}
					continue
				}
				t.foldCellExtreme(idx, c, true)
			case PartialAggAvg:
				c := &cols[spec.InputCol][r]
				if c.IsNull() {
					continue
				}
				t.aggCnt[idx]++
				if !spec.Float8 {
					if v, ok := c.Int64(); ok {
						t.addInt64Checked(idx, v)
						continue
					}
				}
				if err := t.foldCellSum(idx, c, spec.Float8); err != nil {
					return err
				}
			}
			continue
		}

		// Stage 2: merge shard-local partial aggregate state into final state.
		pCol := t.partialOff[a]
		switch spec.Op {
		case PartialAggCount:
			c := &cols[pCol][r]
			if c.IsNull() {
				continue
			}
			v, ok := c.Int64()
			if !ok {
				return fmt.Errorf("%w: non-integer partial COUNT", ErrMergeAggregate)
			}
			if v < 0 {
				return fmt.Errorf("%w: negative partial COUNT %d", ErrMergeAggregate, v)
			}
			t.addInt64Checked(idx, v)
		case PartialAggSum:
			c := &cols[pCol][r]
			if !spec.Float8 {
				if v, ok := c.Int64(); ok {
					t.addInt64Checked(idx, v)
					continue
				}
			}
			if err := t.foldCellSum(idx, c, spec.Float8); err != nil {
				return err
			}
		case PartialAggMin:
			c := &cols[pCol][r]
			if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
				if t.aggFlags[idx]&aggFlagHasValue == 0 || v < t.aggInt[idx] {
					t.aggInt[idx] = v
					t.aggFlags[idx] = aggFlagHasValue
				}
				continue
			}
			t.foldCellExtreme(idx, c, false)
		case PartialAggMax:
			c := &cols[pCol][r]
			if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
				if t.aggFlags[idx]&aggFlagHasValue == 0 || v > t.aggInt[idx] {
					t.aggInt[idx] = v
					t.aggFlags[idx] = aggFlagHasValue
				}
				continue
			}
			t.foldCellExtreme(idx, c, true)
		case PartialAggAvg:
			cntCell := &cols[pCol+1][r]
			if cntCell.IsNull() {
				continue
			}
			cnt, ok := cntCell.Int64()
			if !ok || cnt < 0 {
				return fmt.Errorf("%w: invalid partial AVG count", ErrMergeAggregate)
			}
			if cnt == 0 {
				continue
			}
			t.aggCnt[idx] += cnt
			sumCell := &cols[pCol][r]
			if !spec.Float8 {
				if v, ok := sumCell.Int64(); ok {
					t.addInt64Checked(idx, v)
					continue
				}
			}
			if err := t.foldCellSum(idx, sumCell, spec.Float8); err != nil {
				return err
			}
		}
	}
	return nil
}

// FinishPartialInto writes Stage-1 partial aggregate columns into dst using
// reusable buffers (0 B/op, 0 allocs/op warm).
func (t *PartialAggTable) FinishPartialInto(dst *colwire.Rows) error {
	if t.isPartial {
		return fmt.Errorf("%w: FinishPartialInto called on combiner", ErrMergeAggregate)
	}
	return t.finishInto(dst, true)
}

// FinishInto writes Stage-2 finalized aggregate columns (with AVG finalized as
// sum / count) into dst using reusable buffers (0 B/op, 0 allocs/op warm).
func (t *PartialAggTable) FinishInto(dst *colwire.Rows) error {
	return t.finishInto(dst, false)
}

func (t *PartialAggTable) finishInto(dst *colwire.Rows, emitPartial bool) error {
	if dst == nil {
		return ErrMergeAggregate
	}
	nGroups := t.numGroups
	nKeys := len(t.spec.GroupKeyCols)
	nAgg := len(t.spec.Aggs)
	outWidth := nKeys + nAgg
	if emitPartial {
		outWidth = t.partialWidth
	}
	// Ungrouped query over empty input emits 1 identity row (COUNT=0, others NULL).
	if nGroups == 0 && nKeys == 0 {
		t.allocGroup()
		nGroups = 1
	}
	if nGroups == 0 {
		*dst = colwire.Rows{}
		return nil
	}

	t.outCols = slices.Grow(t.outCols[:0], outWidth)[:outWidth]
	if dst.Columns() != outWidth || dst.Len() != nGroups {
		dst.Reset(0)
	}

	// Emit group key columns.
	for k := range nKeys {
		col := slices.Grow(t.outCols[k][:0], nGroups)[:nGroups]
		if t.singleKey {
			for g := range nGroups {
				if t.keyNull[g] != 0 {
					col[g] = query.NullCell()
				} else {
					col[g] = query.Int64Cell(t.keyI64[g])
				}
			}
		} else {
			copy(col, t.keyCells[k][:nGroups])
		}
		t.outCols[k] = col
		dst.SetColumn(k, col)
	}

	outCol := nKeys
	for a := range nAgg {
		spec := t.spec.Aggs[a]
		if spec.Op == PartialAggAvg && emitPartial {
			sumCol := slices.Grow(t.outCols[outCol][:0], nGroups)[:nGroups]
			cntCol := slices.Grow(t.outCols[outCol+1][:0], nGroups)[:nGroups]
			for g := range nGroups {
				idx := g*nAgg + a
				sumCol[g] = t.emitNumericCell(idx)
				cntCol[g] = query.Int64Cell(t.aggCnt[idx])
			}
			t.outCols[outCol] = sumCol
			t.outCols[outCol+1] = cntCol
			dst.SetColumn(outCol, sumCol)
			dst.SetColumn(outCol+1, cntCol)
			outCol += 2
			continue
		}

		col := slices.Grow(t.outCols[outCol][:0], nGroups)[:nGroups]
		switch spec.Op {
		case PartialAggCount:
			for g := range nGroups {
				idx := g*nAgg + a
				fl := t.aggFlags[idx]
				if fl&aggFlagBig != 0 {
					bv, _ := t.bigVal(idx)
					col[g] = t.spellBigInt(bv)
				} else {
					col[g] = query.Int64Cell(t.aggInt[idx])
				}
			}
		case PartialAggSum:
			for g := range nGroups {
				col[g] = t.emitNumericCell(g*nAgg + a)
			}
		case PartialAggMin, PartialAggMax:
			for g := range nGroups {
				idx := g*nAgg + a
				fl := t.aggFlags[idx]
				if fl&aggFlagHasValue == 0 {
					col[g] = query.NullCell()
				} else if fl&aggFlagCell != 0 {
					col[g] = t.cellVal(idx)
				} else if fl&aggFlagFloat != 0 {
					col[g] = t.spellFloat64(t.aggF64[idx])
				} else {
					col[g] = query.Int64Cell(t.aggInt[idx])
				}
			}
		case PartialAggAvg:
			for g := range nGroups {
				idx := g*nAgg + a
				cnt := t.aggCnt[idx]
				if cnt == 0 {
					col[g] = query.NullCell()
					continue
				}
				fl := t.aggFlags[idx]
				var avg float64
				if fl&aggFlagBig != 0 {
					bv, _ := t.bigVal(idx)
					numF, _ := new(big.Float).SetInt(bv).Float64()
					avg = numF / float64(cnt)
				} else if fl&aggFlagFloat != 0 {
					avg = t.aggF64[idx] / float64(cnt)
				} else {
					avg = float64(t.aggInt[idx]) / float64(cnt)
				}
				col[g] = t.spellFloat64(avg)
			}
		}
		t.outCols[outCol] = col
		dst.SetColumn(outCol, col)
		outCol++
	}
	return nil
}

func (t *PartialAggTable) emitNumericCell(idx int) query.Cell {
	fl := t.aggFlags[idx]
	if fl&aggFlagHasValue == 0 {
		return query.NullCell()
	}
	if fl&aggFlagBig != 0 {
		bv, _ := t.bigVal(idx)
		return t.spellBigInt(bv)
	}
	if fl&aggFlagFloat != 0 {
		return t.spellFloat64(t.aggF64[idx])
	}
	return query.Int64Cell(t.aggInt[idx])
}

func (t *PartialAggTable) spellFloat64(v float64) query.Cell {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return query.NullCell()
	}
	if v == 0 {
		v = 0
	}
	start := len(t.floatArena)
	t.floatArena = strconv.AppendFloat(t.floatArena, v, 'g', -1, 64)
	return query.FloatSpellingCell(v, t.floatArena[start:])
}

func (t *PartialAggTable) spellBigInt(v *big.Int) query.Cell {
	if v.IsInt64() {
		return query.Int64Cell(v.Int64())
	}
	start := len(t.floatArena)
	t.floatArena = v.Append(t.floatArena, 10)
	cell, err := query.ParseJSONCell(t.floatArena[start:])
	if err != nil {
		return query.NullCell()
	}
	return cell
}

// ShardPartialAggregate executes Stage-1 shard-local partial aggregation over
// raw rows into dst using reusable scratch state (0 B/op, 0 allocs/op warm).
func ShardPartialAggregate(
	dst *colwire.Rows,
	raw *colwire.Rows,
	spec PartialAggSpec,
	sc *PartialAggScratch,
) error {
	if err := sc.Reset(spec, false); err != nil {
		return err
	}
	if err := sc.AddRawRows(raw); err != nil {
		return err
	}
	return sc.FinishPartialInto(dst)
}

// EncodePartialAggBlock encodes shard-local partial aggregate rows into a
// compact internal/exchange XCB2/CSB2 block (or colwire v1 for 1-row global
// aggregates). Reuses dst[:0] on warm calls.
func EncodePartialAggBlock(
	dst []byte,
	partial *colwire.Rows,
	producer uint16,
	maxBytes uint32,
) (exchange.Batch, error) {
	if partial.Len() == 0 {
		return exchange.Batch{Producer: producer, Final: true}, nil
	}
	out, err := exchange.AppendBlock(dst[:0], partial, maxBytes)
	if err != nil {
		return exchange.Batch{}, err
	}
	return exchange.Batch{
		Producer: producer,
		Sequence: 0,
		Rows:     uint32(partial.Len()),
		Data:     out,
		Final:    true,
	}, nil
}

// ExecuteDistributedPartialAgg decodes each shard's partial aggregate block
// (automatically dispatching VZT1 zero-transcode frames or legacy XCB2/CSB2
// blocks), merges all shards through the flat pointer-free combiner, and writes
// finalized rows into dst (0 B/op, 0 allocs/op warm).
func ExecuteDistributedPartialAgg(
	dst *colwire.Rows,
	batches []exchange.Batch,
	spec PartialAggSpec,
	combiner *PartialAggCombiner,
	dec *exchange.BlockDecoder,
	scratch *colwire.Rows,
) (wireBytes int64, err error) {
	if err := combiner.Reset(spec, true); err != nil {
		return 0, err
	}
	width := spec.PartialWidth()
	var localRows colwire.Rows
	if scratch == nil {
		scratch = &localRows
	}
	for i := range batches {
		b := &batches[i]
		wireBytes += int64(len(b.Data))
		if len(b.Data) == 0 {
			continue
		}
		if IsVZT1(b.Data) {
			lim := VZT1Limits{
				MaxCols:       uint16(width),
				MaxFrameBytes: len(b.Data),
			}
			if err := combiner.AddPartialVZT1Stream(b.Data, lim); err != nil {
				return wireBytes, err
			}
			continue
		}
		if b.Rows == 0 {
			continue
		}
		if err := dec.Read(scratch, b, width); err != nil {
			return wireBytes, err
		}
		if err := combiner.AddPartialRows(scratch); err != nil {
			return wireBytes, err
		}
	}
	if err := combiner.FinishInto(dst); err != nil {
		return wireBytes, err
	}
	return wireBytes, nil
}

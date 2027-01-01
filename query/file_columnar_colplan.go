package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Direct zero-JSON column plans over columnbatch.Batch and VerifiedStripe:
//   1. Full ORDER BY (any row count, ASC/DESC, NULLS FIRST/LAST, multi-key,
//      text & numeric, with or without LIMIT) using LCP-skipping 8-byte
//      word-wise MSD radix sort for text keys.
//   2. Single-row MIN(text) / MAX(text) (optionally mixed with COUNT/SUM/AVG/
//      numeric MIN/MAX) directly over columnbatch.Batch / VerifiedStripe.
//   3. COUNT(DISTINCT text) directly over columnbatch.Batch / VerifiedStripe
//      using a pointer-free open-addressed byte set.
//   4. Text JOIN (INNER / SEMI / ANTI) directly over columnbatch.Batch when
//      encoded-dict join declines (e.g., EncPlain/EncFSST or large non-dict
//      dimensions).

const colPlanTextRadixMin = 32

type colPlanTextTask struct {
	lo, hi int
	lcp    int
	step   uint8 // 0..7 byte within current 8-byte word; 8 means reload next word
	diff   uint64
}

type colPlanKeyedRow struct {
	key uint64
	row int32
}

// colPlanCol stores one typed column accumulated across batches with zero Go
// pointers per row.
type colPlanCol struct {
	typ      columnbatch.ColType
	scale    int8
	hasNulls bool
	nulls    []uint64
	i64      []int64
	f64      []float64
	bools    []uint64
	byteOff  []uint32
	byteLen  []uint32
	arena    []byte
}

func (c *colPlanCol) reset(typ columnbatch.ColType, scale int8) {
	c.typ = typ
	c.scale = scale
	c.hasNulls = false
	c.nulls = c.nulls[:0]
	c.i64 = c.i64[:0]
	c.f64 = c.f64[:0]
	c.bools = c.bools[:0]
	c.byteOff = c.byteOff[:0]
	c.byteLen = c.byteLen[:0]
	c.arena = c.arena[:0]
}

func (c *colPlanCol) release() {
	*c = colPlanCol{}
}

func (c *colPlanCol) isNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	return (c.nulls[row>>6] & (uint64(1) << uint(row&63))) != 0
}

func (c *colPlanCol) boolAt(row int) bool {
	return (c.bools[row>>6] & (uint64(1) << uint(row&63))) != 0
}

func (c *colPlanCol) bytesAt(row int) []byte {
	off := uint64(c.byteOff[row])
	ln := uint64(c.byteLen[row])
	return c.arena[off : off+ln]
}

func (c *colPlanCol) cellAt(row int, r *Result) Cell {
	if c.isNull(row) {
		return nullCell()
	}
	switch c.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.i64[row])}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(c.f64[row])}
	case columnbatch.TypeBool:
		return columnarBoolCell(c.boolAt(row))
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(c.i64[row], c.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(c.bytesAt(row))
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

func (c *colPlanCol) compareRows(a, b int, dir Direction) int {
	aNull := c.isNull(a)
	bNull := c.isNull(b)
	if aNull || bNull {
		return compareOrderedNulls(aNull, bNull, dir)
	}
	var d int
	switch c.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		d = cmp.Compare(c.i64[a], c.i64[b])
	case columnbatch.TypeFloat64:
		d = cmpFloat64PG(c.f64[a], c.f64[b])
	case columnbatch.TypeBool:
		d = cmpBool(c.boolAt(a), c.boolAt(b))
	case columnbatch.TypeBytes:
		d = bytes.Compare(c.bytesAt(a), c.bytesAt(b))
	}
	return applyOrderDir(d, dir)
}

func (c *colPlanCol) ensureNullWords(newRows int) {
	need := (newRows + 63) >> 6
	if cap(c.nulls) < need {
		grown := make([]uint64, need)
		copy(grown, c.nulls)
		c.nulls = grown
	} else if len(c.nulls) < need {
		old := len(c.nulls)
		c.nulls = c.nulls[:need]
		clear(c.nulls[old:need])
	}
}

func (c *colPlanCol) ensureBoolWords(newRows int) {
	need := (newRows + 63) >> 6
	if cap(c.bools) < need {
		grown := make([]uint64, need)
		copy(grown, c.bools)
		c.bools = grown
	} else if len(c.bools) < need {
		old := len(c.bools)
		c.bools = c.bools[:need]
		clear(c.bools[old:need])
	}
}

func (c *colPlanCol) appendFromBatch(src *columnbatch.Column, sel []uint16, baseRow int) bool {
	if src.Type == columnbatch.TypeDynamic {
		return false
	}
	add := src.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	newRows := baseRow + add
	if src.HasNulls() {
		c.hasNulls = true
		c.ensureNullWords(newRows)
	}
	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		c.i64 = slices.Grow(c.i64, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.i64 = append(c.i64, 0)
			} else {
				c.i64 = append(c.i64, src.I64[row])
			}
		}
	case columnbatch.TypeFloat64:
		c.f64 = slices.Grow(c.f64, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.f64 = append(c.f64, 0)
			} else {
				c.f64 = append(c.f64, src.F64[row])
			}
		}
	case columnbatch.TypeBool:
		c.ensureBoolWords(newRows)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
			} else if src.Bool(row) {
				c.bools[dstRow>>6] |= uint64(1) << uint(dstRow&63)
			}
		}
	case columnbatch.TypeBytes:
		c.byteOff = slices.Grow(c.byteOff, add)
		c.byteLen = slices.Grow(c.byteLen, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.byteOff = append(c.byteOff, 0)
				c.byteLen = append(c.byteLen, 0)
				continue
			}
			raw := src.Bytes(row)
			off := len(c.arena)
			if uint64(off)+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			c.arena = append(c.arena, raw...)
			c.byteOff = append(c.byteOff, uint32(off))
			c.byteLen = append(c.byteLen, uint32(len(raw)))
		}
	default:
		return false
	}
	return true
}

// colPlanTextExtreme tracks MIN/MAX over a TypeBytes column with zero JSON.
type colPlanTextExtreme struct {
	hasMin bool
	hasMax bool
	minBuf []byte
	maxBuf []byte
}

func (te *colPlanTextExtreme) reset() {
	te.hasMin = false
	te.hasMax = false
	te.minBuf = te.minBuf[:0]
	te.maxBuf = te.maxBuf[:0]
}

func (te *colPlanTextExtreme) updateMin(v []byte) {
	if !te.hasMin || bytes.Compare(v, te.minBuf) < 0 {
		te.hasMin = true
		te.minBuf = append(te.minBuf[:0], v...)
	}
}

func (te *colPlanTextExtreme) updateMax(v []byte) {
	if !te.hasMax || bytes.Compare(v, te.maxBuf) > 0 {
		te.hasMax = true
		te.maxBuf = append(te.maxBuf[:0], v...)
	}
}

type columnarFullOrderCtx struct {
	p               *plan
	e               *Exec
	sc              *fileColumnarScratch
	cp              *colPlanScratch
	cSc             *CompressedExecScratch
	projCols        []int
	hasUnhandled    bool
	rowsScanned     uint64
	batches         uint64
	peakRows        int
	fullColsDecoded uint64
}

type columnarTextAggCtx struct {
	p               *plan
	e               *Exec
	sc              *fileColumnarScratch
	cp              *colPlanScratch
	cSc             *CompressedExecScratch
	projCols        []int
	hasUnhandled    bool
	rowsScanned     uint64
	batches         uint64
	peakRows        int
	fullColsDecoded uint64
}

type columnarCountDistinctCtx struct {
	e      *Exec
	sc     *fileColumnarScratch
	set    *columnarBytesDistinctSet
	cSc    *CompressedExecScratch
	col    int
	cols   [1]int
	count  int64
	okType bool
}

// colPlanScratch owns reusable buffers for zero-JSON full ORDER BY, text
// MIN/MAX, and COUNT(DISTINCT text).
type colPlanScratch struct {
	cols         []colPlanCol
	initialized  bool
	rows         int
	items        []colPlanKeyedRow
	spare        []colPlanKeyedRow
	txtStack     []colPlanTextTask
	textExtremes []colPlanTextExtreme
	distinct     columnarBytesDistinctSet
	bytesJoin    colBytesJoinScratch
	fullOrderCtx columnarFullOrderCtx
	textAggCtx   columnarTextAggCtx
	distinctCtx  columnarCountDistinctCtx
}

func (cs *colPlanScratch) release() {
	for i := range cs.cols {
		cs.cols[i].release()
	}
	cs.cols = nil
	cs.initialized = false
	cs.rows = 0
	cs.items = nil
	cs.spare = nil
	cs.txtStack = nil
	cs.textExtremes = nil
	cs.distinct.release()
	cs.bytesJoin.release()
	cs.fullOrderCtx = columnarFullOrderCtx{}
	cs.textAggCtx = columnarTextAggCtx{}
	cs.distinctCtx = columnarCountDistinctCtx{}
}

func (cs *colPlanScratch) resetTable(nCols int) {
	if cap(cs.cols) < nCols {
		cs.cols = make([]colPlanCol, nCols)
	} else {
		cs.cols = cs.cols[:nCols]
	}
	cs.initialized = false
	cs.rows = 0
}

func (cs *colPlanScratch) appendBatch(b *columnbatch.Batch, sel []uint16) bool {
	add := b.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	if len(b.Cols) != len(cs.cols) {
		return false
	}
	if !cs.initialized {
		for i := range cs.cols {
			t := b.Cols[i].Type
			if t == columnbatch.TypeDynamic {
				return false
			}
			cs.cols[i].reset(t, b.Cols[i].Scale)
		}
		cs.initialized = true
	}
	baseRow := cs.rows
	if baseRow+add > math.MaxInt32 {
		return false
	}
	for i := range cs.cols {
		if b.Cols[i].Type != cs.cols[i].typ {
			return false
		}
		if !cs.cols[i].appendFromBatch(&b.Cols[i], sel, baseRow) {
			return false
		}
	}
	cs.rows = baseRow + add
	return true
}

// --- Self-contained LCP-skipping 8-byte word-wise MSD radix text sort ---

func colPlanCommonPrefixLen(a, b []byte, from int) int {
	n := min(len(a), len(b))
	i := from
	for i+8 <= n {
		wa := binary.LittleEndian.Uint64(a[i:])
		wb := binary.LittleEndian.Uint64(b[i:])
		if diff := wa ^ wb; diff != 0 {
			return i + bits.TrailingZeros64(diff)/8
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func colPlanLoadBE64(b []byte, off int) uint64 {
	if off >= len(b) {
		return 0
	}
	rem := b[off:]
	if len(rem) >= 8 {
		return binary.BigEndian.Uint64(rem)
	}
	var word uint64
	switch len(rem) {
	case 7:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16 | uint64(rem[6])<<8
	case 6:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16
	case 5:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24
	case 4:
		word = uint64(binary.BigEndian.Uint32(rem)) << 32
	case 3:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40
	case 2:
		word = uint64(binary.BigEndian.Uint16(rem)) << 48
	case 1:
		word = uint64(rem[0]) << 56
	}
	return word
}

func (cs *colPlanScratch) compareOrderRows(rowA, rowB int, orderCols []int, orderDirs []Direction, startKey int) int {
	for i := startKey; i < len(orderCols); i++ {
		slot := orderCols[i]
		if slot < 0 {
			continue
		}
		if c := cs.cols[slot].compareRows(rowA, rowB, orderDirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(rowA, rowB)
}

func (cs *colPlanScratch) sortSmall(items []colPlanKeyedRow, orderCols []int, orderDirs []Direction, startKey int) {
	if len(items) <= 1 {
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		return cs.compareOrderRows(int(a.row), int(b.row), orderCols, orderDirs, startKey)
	})
}

func (cs *colPlanScratch) sortRows(orderCols []int, orderDirs []Direction, keep int) {
	n := cs.rows
	if keep <= 0 || n <= 1 {
		if n == 1 {
			cs.items = growKeepCap(cs.items[:0], 1)
			cs.items[0] = colPlanKeyedRow{row: 0}
		} else {
			cs.items = cs.items[:0]
		}
		return
	}
	if keep > n {
		keep = n
	}
	if cap(cs.items) < n {
		cs.items = make([]colPlanKeyedRow, n)
	} else {
		cs.items = cs.items[:n]
	}
	for i := range n {
		cs.items[i] = colPlanKeyedRow{row: int32(i)}
	}
	slot0 := orderCols[0]
	if slot0 >= 0 && cs.cols[slot0].typ == columnbatch.TypeBytes {
		cs.sortTextKey(cs.items, orderCols, orderDirs, keep)
		return
	}
	cs.sortSmall(cs.items, orderCols, orderDirs, 0)
}

func (cs *colPlanScratch) sortTextKey(items []colPlanKeyedRow, orderCols []int, orderDirs []Direction, keep int) {
	col := &cs.cols[orderCols[0]]
	dir := orderDirs[0]
	n := len(items)
	if cap(cs.spare) < n {
		cs.spare = make([]colPlanKeyedRow, n)
	} else {
		cs.spare = cs.spare[:n]
	}

	workLo, workHi := 0, n
	nullLo, nullHi := 0, 0
	if col.hasNulls {
		nonNulls, nulls := 0, 0
		for _, item := range items {
			if col.isNull(int(item.row)) {
				nulls++
			} else {
				nonNulls++
			}
		}
		if nulls > 0 {
			if dir.nullsFirst() {
				nullLo, nullHi = 0, nulls
				workLo, workHi = nulls, n
			} else {
				workLo, workHi = 0, nonNulls
				nullLo, nullHi = nonNulls, n
			}
			wAt, nAt := workLo, nullLo
			for _, item := range items {
				if col.isNull(int(item.row)) {
					cs.spare[nAt] = item
					nAt++
				} else {
					cs.spare[wAt] = item
					wAt++
				}
			}
			copy(items, cs.spare[:n])
		}
	}

	if nullHi > nullLo && nullLo < keep {
		cs.sortSmall(items[nullLo:nullHi], orderCols, orderDirs, 1)
	}
	if workHi > workLo && workLo < keep {
		subKeep := min(workHi, keep) - workLo
		if workHi-workLo < colPlanTextRadixMin {
			cs.sortSmall(items[workLo:workHi], orderCols, orderDirs, 0)
		} else {
			cs.sortTextRun(items[workLo:workHi], col, orderCols, orderDirs, subKeep)
		}
	}
}

func (cs *colPlanScratch) sortTextRun(items []colPlanKeyedRow, col *colPlanCol, orderCols []int, orderDirs []Direction, keep int) {
	desc := orderDirs[0].descending()
	var descMask uint64
	if desc {
		descMask = ^uint64(0)
	}
	spare := cs.spare[:len(items)]
	var counts [256]int32
	var offsets [256]int32
	stack := cs.txtStack[:0]
	stack = append(stack, colPlanTextTask{lo: 0, hi: len(items), lcp: 0, step: 8})

	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff := task.lo, task.hi, task.lcp, task.step, task.diff
		if lo >= keep || hi-lo <= 1 {
			continue
		}
		if hi-lo < colPlanTextRadixMin {
			cs.sortSmall(items[lo:hi], orderCols, orderDirs, 0)
			continue
		}
		if step == 8 {
			ref := col.bytesAt(int(items[lo].row))
			cand := colPlanCommonPrefixLen(ref, col.bytesAt(int(items[hi-1].row)), lcp)
			if cand > lcp {
				mid := lo + (hi-lo)/2
				cand = colPlanCommonPrefixLen(ref[:cand], col.bytesAt(int(items[mid].row)), lcp)
				for i := lo + 1; i < hi && cand > lcp; i++ {
					cand = colPlanCommonPrefixLen(ref[:cand], col.bytesAt(int(items[i].row)), lcp)
				}
				lcp = cand
			}
			firstWord := colPlanLoadBE64(ref, lcp) ^ descMask
			items[lo].key = firstWord
			var orDiff uint64
			hasShort := len(ref) <= lcp+8
			for i := lo + 1; i < hi; i++ {
				t := col.bytesAt(int(items[i].row))
				w := colPlanLoadBE64(t, lcp) ^ descMask
				items[i].key = w
				orDiff |= w ^ firstWord
				if len(t) <= lcp+8 {
					hasShort = true
				}
			}
			if orDiff == 0 {
				if !hasShort {
					stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
					continue
				}
				stack = cs.splitTextWordTie(items, spare, col, lo, hi, lcp, desc, keep, orderCols, orderDirs, stack)
				continue
			}
			step = uint8(bits.LeadingZeros64(orDiff) / 8)
			diff = orDiff
		}

		shift := uint(7-step) * 8
		clear(counts[:])
		for i := lo; i < hi; i++ {
			counts[(items[i].key>>shift)&0xff]++
		}
		at := int32(0)
		for b, c := range counts {
			offsets[b] = at
			at += c
		}
		for i := lo; i < hi; i++ {
			b := (items[i].key >> shift) & 0xff
			spare[lo+int(offsets[b])] = items[i]
			offsets[b]++
		}
		subLo := lo
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		var subTasks [256]colPlanTextTask
		nt := 0
		for b := 0; b < 256 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if c > 1 {
				if nextStep < 8 {
					subTasks[nt] = colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff}
					nt++
				} else {
					stack = cs.splitTextWordTie(items, spare, col, subLo, subHi, lcp, desc, keep, orderCols, orderDirs, stack)
				}
			}
			subLo = subHi
		}
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	cs.txtStack = stack[:0]
}

func (cs *colPlanScratch) splitTextWordTie(
	items, spare []colPlanKeyedRow,
	col *colPlanCol,
	lo, hi, lcp int,
	desc bool,
	keep int,
	orderCols []int,
	orderDirs []Direction,
	stack []colPlanTextTask,
) []colPlanTextTask {
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := len(col.bytesAt(int(items[i].row))) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
	}
	at := int32(0)
	if !desc {
		for b := 0; b < 10; b++ {
			offsets[b] = at
			at += counts[b]
		}
	} else {
		for b := 9; b >= 0; b-- {
			offsets[b] = at
			at += counts[b]
		}
	}
	for i := lo; i < hi; i++ {
		rem := len(col.bytesAt(int(items[i].row))) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		spare[lo+int(offsets[rem])] = items[i]
		offsets[rem]++
	}
	subLo := lo
	if !desc {
		for b := 0; b < 10 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				cs.sortSmall(items[subLo:subHi], orderCols, orderDirs, 1)
			}
			subLo = subHi
		}
	} else {
		for b := 9; b >= 0 && subLo < keep; b-- {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				cs.sortSmall(items[subLo:subHi], orderCols, orderDirs, 1)
			}
			subLo = subHi
		}
	}
	return stack
}

// --- 1. Zero-JSON Full ORDER BY over columnbatch.Batch / VerifiedStripe ---

func (p *plan) canRunColumnarFullOrder() bool {
	if len(p.order) == 0 || p.grouped || p.singleRow {
		return false
	}
	if len(p.groupOrders) != 0 || len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	for i := range p.order {
		if p.order[i].value < 0 || p.order[i].sem != semanticDefault {
			return false
		}
	}
	for i := range p.columns {
		if p.columns[i].value < 0 {
			return false
		}
	}
	return p.canEvalColumnarPathsAndWhere()
}

func evalColumnarFullOrderBlock(ctx *columnarFullOrderCtx, _ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	dst := ctx.cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	var err error
	ctx.sc.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, v.Rows(), ctx.projCols, sel, hasSel, where, ctx.sc.sel16Buf, &ctx.cSc.opScratch, &ctx.rowsScanned, &ctx.batches, &ctx.peakRows, &ctx.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			sel16, active, ferr := where.filterColumnar(b, ctx.sc.valToBatch, sel16, &ctx.sc.pred)
			if ferr != nil || active == 0 {
				return ferr
			}
			if !ctx.cp.appendBatch(b, sel16) {
				return errColumnarNeedFallback
			}
			return nil
		})
	return err
}

func (p *plan) runColumnarFullOrder(
	e *Exec,
	snaps []*durable.Snapshot,
	isWide bool,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(projCols) == 0 {
		return false, nil
	}
	cp := &sc.colPlan
	cp.resetTable(len(projCols))

	var (
		cs          CompressedExecStats
		scanErr     error
		rowsScanned uint64
		batches     uint64
		peakRows    int
	)
	if isWide || len(snaps) > 1 {
		cScs := sc.ensureCompressedWorkers(1)
		ctx := &cp.fullOrderCtx
		*ctx = columnarFullOrderCtx{
			p:            p,
			e:            e,
			sc:           sc,
			cp:           cp,
			cSc:          cScs[0],
			projCols:     projCols,
			hasUnhandled: hasUnhandled,
		}
		cs, scanErr = scanWideSnapshotsParallelCtx(snaps, 1, preds, cScs, ctx, evalColumnarFullOrderBlock)
		rowsScanned, batches, peakRows = ctx.rowsScanned, ctx.batches, ctx.peakRows
		cs.FullColumnsDecoded += ctx.fullColsDecoded
		*ctx = columnarFullOrderCtx{}
	} else {
		scanErr = snaps[0].ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			sel16, active, ferr := p.where.filterColumnar(b, sc.valToBatch, nil, &sc.pred)
			if ferr != nil || active == 0 {
				return ferr
			}
			if !cp.appendBatch(b, sel16) {
				return errColumnarNeedFallback
			}
			return nil
		})
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	outRows := cp.rows
	if p.hasLimit {
		if p.limit <= 0 {
			outRows = 0
		} else if p.limit < outRows {
			outRows = p.limit
		}
	}
	if outRows > 0 {
		orderCols, projSlots := p.fillTopNSlots(sc)
		var dirBuf [16]Direction
		var orderDirs []Direction
		if len(p.order) <= len(dirBuf) {
			orderDirs = dirBuf[:len(p.order)]
		} else {
			orderDirs = make([]Direction, len(p.order))
		}
		for i := range p.order {
			orderDirs[i] = p.order[i].dir
		}
		cp.sortRows(orderCols, orderDirs, outRows)

		r := &e.Result
		if err := r.prepare(p, outRows); err != nil {
			return true, err
		}
		items := cp.items[:outRows]
		for ci := range p.columns {
			slot := projSlots[ci]
			cells := r.Columns[ci].Cells
			if slot < 0 {
				for outIdx := range outRows {
					cells[outIdx] = nullCell()
				}
				continue
			}
			col := &cp.cols[slot]
			for outIdx, item := range items {
				cells[outIdx] = col.cellAt(int(item.row), r)
			}
		}
		r.RowCount = outRows
	} else {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
	}

	stats.ProjectedRows = uint64(outRows)
	if isWide || len(snaps) > 1 {
		e.finishMultiColumnarStats(sc, stats, cs, 1, len(projCols), batches, peakRows)
	} else {
		e.finishFileColumnarStats(stats, 1, len(projCols), rowsScanned, batches, peakRows)
	}
	return true, nil
}

// --- 2. Zero-JSON Single-Row MIN(text) / MAX(text) ---

func (p *plan) hasColumnarTextExtreme() bool {
	if !p.singleRow || len(p.columns) == 0 {
		return false
	}
	hasText := false
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
		case aggSum, aggAvg:
			if pc.num < 0 {
				return false
			}
		case aggMin, aggMax:
			if pc.num < 0 {
				if pc.value < 0 {
					return false
				}
				hasText = true
			}
		default:
			return false
		}
	}
	return hasText
}

func (p *plan) accumulateColumnarSingleRowTextBatch(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	aggs []columnarAggState,
	textEx []colPlanTextExtreme,
	where *compiledPredicate,
	pred *columnarPredScratch,
	sel []uint16,
) error {
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	for ci, pc := range p.columns {
		st := &aggs[ci]
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				st.count += int64(active)
			} else if slot := sc.valToBatch[pc.value]; slot >= 0 {
				st.count += columnbatch.CountNonNull(&b.Cols[slot], sel)
			}
		case aggSum, aggAvg:
			if pc.num < 0 {
				return errColumnarNeedFallback
			}
			if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
				return errColumnarNeedFallback
			}
		case aggMin, aggMax:
			if pc.num >= 0 {
				if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
					return errColumnarNeedFallback
				}
				continue
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			if col.Type != columnbatch.TypeBytes {
				return errColumnarNeedFallback
			}
			te := &textEx[ci]
			if sel == nil {
				for row := 0; row < col.Rows; row++ {
					if col.IsNull(row) {
						continue
					}
					v := col.Bytes(row)
					if pc.agg == aggMin {
						te.updateMin(v)
					} else {
						te.updateMax(v)
					}
				}
			} else {
				for _, rIdx := range sel {
					row := int(rIdx)
					if col.IsNull(row) {
						continue
					}
					v := col.Bytes(row)
					if pc.agg == aggMin {
						te.updateMin(v)
					} else {
						te.updateMax(v)
					}
				}
			}
		}
	}
	return nil
}

func evalColumnarTextAggBlock(ctx *columnarTextAggCtx, _ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	dst := ctx.cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	var err error
	ctx.sc.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, v.Rows(), ctx.projCols, sel, hasSel, where, ctx.sc.sel16Buf, &ctx.cSc.opScratch, &ctx.rowsScanned, &ctx.batches, &ctx.peakRows, &ctx.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			return ctx.p.accumulateColumnarSingleRowTextBatch(ctx.sc, b, ctx.sc.aggs, ctx.cp.textExtremes, where, &ctx.sc.pred, sel16)
		})
	return err
}

func (p *plan) runColumnarSingleRowTextAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	isWide bool,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	cp := &sc.colPlan
	if cap(cp.textExtremes) < len(p.columns) {
		cp.textExtremes = make([]colPlanTextExtreme, len(p.columns))
	} else {
		cp.textExtremes = cp.textExtremes[:len(p.columns)]
	}
	for i := range cp.textExtremes {
		cp.textExtremes[i].reset()
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)

	var (
		cs          CompressedExecStats
		scanErr     error
		rowsScanned uint64
		batches     uint64
		peakRows    int
	)
	if isWide || len(snaps) > 1 {
		cScs := sc.ensureCompressedWorkers(1)
		ctx := &cp.textAggCtx
		*ctx = columnarTextAggCtx{
			p:            p,
			e:            e,
			sc:           sc,
			cp:           cp,
			cSc:          cScs[0],
			projCols:     projCols,
			hasUnhandled: hasUnhandled,
		}
		cs, scanErr = scanWideSnapshotsParallelCtx(snaps, 1, preds, cScs, ctx, evalColumnarTextAggBlock)
		rowsScanned, batches, peakRows = ctx.rowsScanned, ctx.batches, ctx.peakRows
		cs.FullColumnsDecoded += ctx.fullColsDecoded
		*ctx = columnarTextAggCtx{}
	} else {
		scanErr = snaps[0].ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowTextBatch(sc, b, sc.aggs, cp.textExtremes, p.where, &sc.pred, nil)
		})
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return true, err
	}
	for i, pc := range p.columns {
		if (pc.agg == aggMin || pc.agg == aggMax) && pc.num < 0 {
			te := &cp.textExtremes[i]
			if pc.agg == aggMin {
				if !te.hasMin {
					r.Columns[i].Cells[0] = nullCell()
				} else {
					copied := r.fileData.appendBytes(te.minBuf)
					r.Columns[i].Cells[0] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			} else {
				if !te.hasMax {
					r.Columns[i].Cells[0] = nullCell()
				} else {
					copied := r.fileData.appendBytes(te.maxBuf)
					r.Columns[i].Cells[0] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			}
			continue
		}
		cell, err := sc.aggs[i].finalizeCell(&e.Workspace, r)
		if err != nil {
			return true, err
		}
		r.Columns[i].Cells[0] = cell
	}
	if isWide || len(snaps) > 1 {
		cs.OutputGroups = 1
		e.finishMultiColumnarStats(sc, stats, cs, 1, len(projCols), batches, peakRows)
	} else {
		e.finishFileColumnarStats(stats, 1, len(projCols), rowsScanned, batches, peakRows)
	}
	return true, nil
}

// --- 3. Zero-JSON COUNT(DISTINCT text) over columnbatch.Batch / VerifiedStripe ---

type columnarBytesDistinctSet struct {
	buckets []int32 // 1-based entry index, 0 = empty
	hashes  []uint64
	offs    []uint32
	lens    []uint32
	arena   []byte
}

func (s *columnarBytesDistinctSet) reset() {
	clear(s.buckets)
	s.hashes = s.hashes[:0]
	s.offs = s.offs[:0]
	s.lens = s.lens[:0]
	s.arena = s.arena[:0]
}

func (s *columnarBytesDistinctSet) release() {
	*s = columnarBytesDistinctSet{}
}

func (s *columnarBytesDistinctSet) grow(newBuckets int) {
	s.buckets = make([]int32, newBuckets)
	mask := uint64(newBuckets - 1)
	for i, h := range s.hashes {
		slot := h & mask
		for s.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		s.buckets[slot] = int32(i + 1)
	}
}

func (s *columnarBytesDistinctSet) add(v []byte) (added bool, ok bool) {
	if len(s.buckets) == 0 {
		s.grow(64)
	} else if (len(s.hashes)+1)*2 > len(s.buckets) {
		s.grow(len(s.buckets) * 2)
	}
	h := columnbatch.CanonicalHash64(v)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			break
		}
		ei := idx - 1
		if s.hashes[ei] == h && int(s.lens[ei]) == len(v) {
			off := uint64(s.offs[ei])
			if bytes.Equal(s.arena[off:off+uint64(len(v))], v) {
				return false, true
			}
		}
		slot = (slot + 1) & mask
	}
	off := len(s.arena)
	if uint64(off)+uint64(len(v)) > math.MaxUint32 {
		return false, false
	}
	s.arena = append(s.arena, v...)
	s.hashes = append(s.hashes, h)
	s.offs = append(s.offs, uint32(off))
	s.lens = append(s.lens, uint32(len(v)))
	s.buckets[slot] = int32(len(s.hashes))
	return true, true
}

func evalColumnarCountDistinctBlock(ctx *columnarCountDistinctCtx, _ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	if len(residual) != 0 {
		// Residual predicates require additional columns; caller falls back.
		ctx.okType = false
		return errColumnarNeedFallback
	}
	if vs.ColType(ctx.col) != columnbatch.TypeBytes {
		ctx.okType = false
		return errColumnarNeedFallback
	}
	dst := ctx.cSc.ensureDecodeBatch()
	var err error
	ctx.sc.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, v.Rows(), ctx.cols[:], sel, hasSel, nil, ctx.sc.sel16Buf, &ctx.cSc.opScratch, nil, nil, nil, nil,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			c := &b.Cols[0]
			if c.Type != columnbatch.TypeBytes {
				ctx.okType = false
				return errColumnarNeedFallback
			}
			if sel16 == nil {
				for row := 0; row < c.Rows; row++ {
					if c.IsNull(row) {
						continue
					}
					added, ok := ctx.set.add(c.Bytes(row))
					if !ok {
						ctx.okType = false
						return errColumnarNeedFallback
					}
					if added {
						ctx.count++
					}
				}
			} else {
				for _, rIdx := range sel16 {
					row := int(rIdx)
					if c.IsNull(row) {
						continue
					}
					added, ok := ctx.set.add(c.Bytes(row))
					if !ok {
						ctx.okType = false
						return errColumnarNeedFallback
					}
					if added {
						ctx.count++
					}
				}
			}
			return nil
		})
	return err
}

// ColumnarCountDistinctBytes counts distinct non-NULL byte/text values in col
// across snaps directly over columnbatch.Batch / VerifiedStripe with zero JSON.
// Returns (count, true, nil) on success, or (0, false, nil) if col is not
// TypeBytes or overflows the 32-bit arena.
func ColumnarCountDistinctBytes(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
) (int64, bool, error) {
	if len(snaps) == 0 {
		return 0, true, nil
	}
	sc := e.file.ensureColumnar()
	set := &sc.colPlan.distinct
	set.reset()
	cScs := sc.ensureCompressedWorkers(1)
	ctx := &sc.colPlan.distinctCtx
	*ctx = columnarCountDistinctCtx{
		e:      e,
		sc:     sc,
		set:    set,
		cSc:    cScs[0],
		col:    col,
		cols:   [1]int{col},
		okType: true,
	}
	_, scanErr := scanWideSnapshotsParallelCtx(snaps, 1, preds, cScs, ctx, evalColumnarCountDistinctBlock)
	count, okType := ctx.count, ctx.okType
	*ctx = columnarCountDistinctCtx{}
	if errors.Is(scanErr, errColumnarNeedFallback) || !okType {
		return 0, false, nil
	}
	if scanErr != nil {
		return 0, true, scanErr
	}
	return count, true, nil
}

// ColumnarCountDistinctBytesCursor executes SELECT COUNT(DISTINCT col) over
// snaps and populates e.Result with a single-row, single-column integer result
// named header, reusing sc.colPlan.distinct with zero warm allocations.
// The returned Cursor borrows e.Result until closed or overwritten by the next
// query on e.
func ColumnarCountDistinctBytesCursor(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
	header string,
) (Cursor, bool, error) {
	cnt, ok, err := ColumnarCountDistinctBytes(e, snaps, col, preds)
	if err != nil || !ok {
		return Cursor{}, ok, err
	}
	r := &e.Result
	var hdr [1]string
	hdr[0] = header
	r.prepareNamedColumns(hdr[:], 1)
	r.Columns[0].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
	r.RowCount = 1
	cur, cerr := NewResultCursor(r)
	if cerr != nil {
		return Cursor{}, true, cerr
	}
	return cur, true, nil
}

// --- 4. Zero-JSON Text Hash JOIN over columnbatch.Batch ---

type colBytesJoinEntry struct {
	hash     uint64
	off      uint32
	length   uint32
	dimBlock uint32
	buildRow uint32
	next     int32
}

type colBytesJoinScratch struct {
	buckets []int32 // 1-based entry index, 0 = empty
	entries []colBytesJoinEntry
	arena   []byte
	cols    []int
}

func (s *colBytesJoinScratch) reset() {
	clear(s.buckets)
	s.entries = s.entries[:0]
	s.arena = s.arena[:0]
	s.cols = s.cols[:0]
}

func (s *colBytesJoinScratch) release() {
	*s = colBytesJoinScratch{}
}

func (s *colBytesJoinScratch) grow(newBuckets int) {
	s.buckets = make([]int32, newBuckets)
	mask := uint64(newBuckets - 1)
	for i := range s.entries {
		slot := s.entries[i].hash & mask
		for s.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		s.buckets[slot] = int32(i + 1)
	}
}

func (s *colBytesJoinScratch) insert(key []byte, dimBlock, buildRow uint32) bool {
	if len(s.buckets) == 0 {
		s.grow(64)
	} else if (len(s.entries)+1)*2 > len(s.buckets) {
		s.grow(len(s.buckets) * 2)
	}
	off := len(s.arena)
	if uint64(off)+uint64(len(key)) > math.MaxUint32 {
		return false
	}
	h := columnbatch.CanonicalHash64(key)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	prev := int32(-1)
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			break
		}
		ei := idx - 1
		e := &s.entries[ei]
		if e.hash == h && int(e.length) == len(key) && bytes.Equal(s.arena[uint64(e.off):uint64(e.off)+uint64(e.length)], key) {
			prev = ei
			break
		}
		slot = (slot + 1) & mask
	}
	s.arena = append(s.arena, key...)
	newIdx := int32(len(s.entries))
	s.entries = append(s.entries, colBytesJoinEntry{
		hash:     h,
		off:      uint32(off),
		length:   uint32(len(key)),
		dimBlock: dimBlock,
		buildRow: buildRow,
		next:     -1,
	})
	if prev >= 0 {
		s.entries[newIdx].next = s.entries[prev].next
		s.entries[prev].next = newIdx
	} else {
		s.buckets[slot] = newIdx + 1
	}
	return true
}

func (s *colBytesJoinScratch) lookup(key []byte) int32 {
	if len(s.buckets) == 0 {
		return -1
	}
	h := columnbatch.CanonicalHash64(key)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			return -1
		}
		ei := idx - 1
		e := &s.entries[ei]
		if e.hash == h && int(e.length) == len(key) && bytes.Equal(s.arena[uint64(e.off):uint64(e.off)+uint64(e.length)], key) {
			return ei
		}
		slot = (slot + 1) & mask
	}
}

func (j *compressedJoin) canRunBytesHashJoin() bool {
	if len(j.coord.dimBlocks) == 0 {
		return j.spec.JoinMode == columnbatch.JoinAnti
	}
	for i := range j.coord.dimVerified {
		if j.coord.dimVerified[i].ColType(j.spec.DimCol) != columnbatch.TypeBytes {
			return false
		}
	}
	return true
}

func (j *compressedJoin) runBytesHashJoin(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	ht := &sc.colPlan.bytesJoin
	ht.reset()
	coord := j.coord
	keyBatch := sc.cSc.ensureDecodeBatch()
	singleCol := [1]int{j.spec.DimCol}

	for bi := range coord.dimBlocks {
		db := &coord.dimBlocks[bi]
		dimVS := &coord.dimVerified[bi]
		for start := 0; start < db.rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, db.rows-start)
			var b *columnbatch.Batch
			var colIdx int
			if j.dimJoinSlot >= 0 {
				b = coord.dimDecoded[db.decodedOff+start/columnbatch.MaxBatchRows]
				colIdx = j.dimJoinSlot
			} else {
				if err := dimVS.DecodeWideChunkWithScratchInto(keyBatch, start, n, singleCol[:], &sc.cSc.opScratch); err != nil {
					return Cursor{}, false, nil
				}
				b = keyBatch
				colIdx = 0
			}
			col := &b.Cols[colIdx]
			if col.Type != columnbatch.TypeBytes {
				return Cursor{}, false, nil
			}
			for local := range n {
				row := start + local
				if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
					continue
				}
				if col.IsNull(local) {
					continue
				}
				if !ht.insert(col.Bytes(local), uint32(bi), uint32(row)) {
					return Cursor{}, false, nil
				}
			}
		}
	}

	buildValidations := sc.cSc.stripeValidations
	buildValidationBytes := sc.cSc.stripeValidationBytes
	j.prepareWorkers(sc)
	wSc := j.workers[0]
	w := &wSc.join

	needCols := ht.cols[:0]
	for _, c := range coord.factCols {
		addJoinCol(&needCols, c)
	}
	factKeySlot := addJoinCol(&needCols, j.spec.FactCol)
	ht.cols = needCols

	mode := j.spec.JoinMode
	cs, err := scanWideSnapshotsParallel(j.spec.FactSnaps, 1, j.spec.FactPreds, j.workers[:1],
		func(_ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := j.cancel.err(); err != nil {
				return err
			}
			if vs.ColType(j.spec.FactCol) != columnbatch.TypeBytes {
				return errColumnarNeedFallback
			}
			dst := wSc.ensureDecodeBatch()
			_, derr := decodeWideOrSparse(e, dst, vs, v.Rows(), needCols, sel, hasSel, nil, nil, &wSc.opScratch, nil, nil, nil, &w.fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					kCol := &b.Cols[factKeySlot]
					if kCol.Type != columnbatch.TypeBytes {
						return errColumnarNeedFallback
					}
					nRows := b.Rows
					if sel16 != nil {
						nRows = len(sel16)
					}
					f := factDecoder{sc: wSc, vs: vs, cols: needCols, rows: v.Rows(), batch: b}
					for k := range nRows {
						local := k
						if sel16 != nil {
							local = int(sel16[k])
						}
						if len(residual) > 0 && !evalResidualRow(b, local, needCols, residual) {
							continue
						}
						var head int32 = -1
						if !kCol.IsNull(local) {
							head = ht.lookup(kCol.Bytes(local))
						}
						switch mode {
						case columnbatch.JoinSemi:
							if head < 0 {
								continue
							}
							w.pairs++
							if j.countOnly {
								for oi := range w.single {
									w.single[oi].count++
								}
								continue
							}
							ent := &ht.entries[head]
							row := joinInputRow{join: j, fact: &f, factRow: local, buildRow: int(ent.buildRow), block: &coord.dimBlocks[ent.dimBlock]}
							if !row.emit(w) {
								return errColumnarNeedFallback
							}
						case columnbatch.JoinAnti:
							if head >= 0 {
								continue
							}
							w.pairs++
							if j.countOnly {
								for oi := range w.single {
									w.single[oi].count++
								}
								continue
							}
							row := joinInputRow{join: j, fact: &f, factRow: local}
							if !row.emit(w) {
								return errColumnarNeedFallback
							}
						default:
							for ei := head; ei >= 0; ei = ht.entries[ei].next {
								w.pairs++
								if j.countOnly {
									for oi := range w.single {
										w.single[oi].count++
									}
									continue
								}
								ent := &ht.entries[ei]
								row := joinInputRow{join: j, fact: &f, factRow: local, buildRow: int(ent.buildRow), block: &coord.dimBlocks[ent.dimBlock]}
								if !row.emit(w) {
									return errColumnarNeedFallback
								}
							}
						}
					}
					return nil
				})
			return derr
		})
	if err != nil {
		return joinFailure(err)
	}
	if err := j.merge(e); err != nil {
		return joinFailure(err)
	}
	if !j.directPublished {
		j.publish(&e.Result)
	}
	stats := cs
	stats.JoinPairsEmitted = w.pairs
	stats.FullColumnsDecoded += w.fullColsDecoded + coord.buildFullColsDecoded
	stats.StripeValidations += buildValidations
	stats.StripeValidationBytes += buildValidationBytes
	sc.compressedStats = stats
	e.Stats = ExecStats{
		Workers:            1,
		RowsTotal:          stats.RowsTotal,
		RowsScanned:        stats.RowsScanned,
		DataSkippedStripes: uint64(stats.BlocksSkippedMinMax + stats.BlocksSkippedVTT1),
		DataSkippedRows:    stats.RowsSkipped,
		ColumnarScan:       true,
		JoinBuilds:         len(coord.dimBlocks),
		JoinProbes:         stats.RowsScanned,
		JoinPairs:          w.pairs,
	}
	cur, err := NewResultCursor(&e.Result)
	return cur, true, err
}

package driver

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
)

// directColumnarCache holds immutable per-generation typed column copies for a
// single prepared PK point/range SELECT over a USING columnar (VCLF) table.
// Keyed on Table.Generation(), which advances atomically on every write.
type directColumnarCache struct {
	loaded        bool
	eligible      bool
	desc          bool
	allInt8NoNull bool
	pointTracked  bool
	pointReuse    uint32
	pointPromote  uint32
	pointGen      uint64
	gen           uint64
	rows          int
	pkIdx         int
	pkPos         int
	db            *database
	tableID       uint64
	cSchema       *query.ColumnarSchema
	scanCols      []int
	projPos       []int
	projOverride  []*directColumnarCol
	cols          []*directColumnarCol
	colKinds      []typedColumnKind
	point         *columnarPointPlan // non-nil for direct single-row PK lookups (no full cache rebuild)
}

func (c *directColumnarCache) outCol(i int) *directColumnarCol {
	if i < len(c.projOverride) && c.projOverride[i] != nil {
		return c.projOverride[i]
	}
	return c.cols[c.projPos[i]]
}

func isDirectColumnarTypeSupported(t columnbatch.ColType) bool {
	switch t {
	case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBool, columnbatch.TypeBytes, columnbatch.TypeDecimal, columnbatch.TypeDynamic:
		return true
	default:
		return false
	}
}

func buildColumnarProjMap(cSchema *query.ColumnarSchema, projCols []string, extraPhys int) ([]int, []int, bool) {
	capHint := len(projCols)
	var fetch []int
	if extraPhys >= 0 {
		capHint++
		fetch = make([]int, 1, capHint)
		fetch[0] = extraPhys
	} else {
		fetch = make([]int, 0, capHint)
	}
	projPhys := make([]int, len(projCols))
	for i, name := range projCols {
		idx := cSchema.IndexOf(name)
		if idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return nil, nil, false
		}
		projPhys[i] = idx
		if !slices.Contains(fetch, idx) {
			fetch = append(fetch, idx)
		}
	}
	slices.Sort(fetch)
	projPos := make([]int, len(projPhys))
	for i, idx := range projPhys {
		projPos[i] = slices.Index(fetch, idx)
	}
	return fetch, projPos, true
}

func (d *directRead) planColumnar(s *stmt, t *table, prev *directRead) {
	if t.columnarSchema == nil || len(t.columnarSchema.Columns) == 0 {
		return
	}
	key, cols, desc, ok := d.validatePlanBase(s, t, true)
	if !ok {
		return
	}
	cSchema := t.columnarSchema
	pkIdx := cSchema.IndexOf(key)
	if pkIdx < 0 || pkIdx >= len(cSchema.Types) || cSchema.Types[pkIdx] != columnbatch.TypeInt64 {
		return
	}
	scanCols, projPos, ok := buildColumnarProjMap(cSchema, cols, pkIdx)
	if !ok {
		return
	}
	pkPos := slices.Index(scanCols, pkIdx)

	var cc *directColumnarCache
	if prev != nil && prev.col != nil {
		cc = prev.col
	} else {
		cc = &directColumnarCache{}
	}
	if d.bounds == nil {
		if cc.point == nil {
			cc.point = &columnarPointPlan{}
		}
		if !cc.point.bind(cSchema, "", cols) {
			return
		}
		cc.initPlan(s.conn.db, t.ensureSlabTableID(), cSchema, scanCols, projPos, pkIdx, pkPos, desc)
		d.key, d.cols, d.computed, d.col = key, cols, s.computed, cc
		d.initPointValue(true)
		d.table = t.collection
		return
	}
	cc.point = nil
	cc.initPlan(s.conn.db, t.ensureSlabTableID(), cSchema, scanCols, projPos, pkIdx, pkPos, desc)

	d.key, d.cols, d.computed, d.col = key, cols, s.computed, cc
	d.table = t.collection
}

func (c *directColumnarCache) initPlan(db *database, tableID uint64, cSchema *query.ColumnarSchema, scanCols, projPos []int, pkIdx, pkPos int, desc bool) {
	c.loaded, c.eligible, c.desc, c.allInt8NoNull = false, false, desc, false
	c.pointTracked, c.pointReuse, c.pointPromote, c.pointGen = false, 0, 0, 0
	c.gen, c.rows, c.pkIdx, c.pkPos = 0, 0, pkIdx, pkPos
	c.db, c.tableID, c.cSchema = db, tableID, cSchema
	c.scanCols, c.projPos, c.projOverride = scanCols, projPos, nil
	if cap(c.cols) < len(scanCols) {
		c.cols = make([]*directColumnarCol, len(scanCols))
	} else {
		c.cols = c.cols[:len(scanCols)]
		clear(c.cols)
	}
}

func (c *directColumnarCache) setColKinds(kinds []typedColumnKind) {
	if len(kinds) == 0 || len(c.scanCols) == 0 {
		c.colKinds = c.colKinds[:0]
		return
	}
	if cap(c.colKinds) < len(c.scanCols) {
		c.colKinds = make([]typedColumnKind, len(c.scanCols))
	} else {
		c.colKinds = c.colKinds[:len(c.scanCols)]
	}
	for i, phys := range c.scanCols {
		if phys >= 0 && phys < len(kinds) {
			c.colKinds[i] = kinds[phys]
		} else {
			c.colKinds[i] = typedNone
		}
	}
}

func (c *directColumnarCache) colKind(pos int) typedColumnKind {
	if pos >= 0 && pos < len(c.colKinds) {
		return c.colKinds[pos]
	}
	return typedNone
}

func (c *directColumnarCache) refreshAllInt8NoNull() {
	allInt8 := true
	for _, pos := range c.projPos {
		col := c.cols[pos]
		if col == nil || col.typ != columnbatch.TypeInt64 || col.hasNulls {
			allInt8 = false
			break
		}
	}
	c.allInt8NoNull = allInt8
}

func (c *directColumnarCache) tryAttachCachedSlabs(curGen uint64) bool {
	if c.db == nil || c.tableID == 0 {
		return false
	}
	cs := c.db.colSlabs.Load()
	if cs == nil {
		return false
	}
	rows, ok := cs.peekAll(c.tableID, curGen, c.scanCols, c.cols, true, c.pkPos)
	if !ok {
		return false
	}
	c.loaded = true
	c.gen = curGen
	c.rows = rows
	c.eligible = true
	c.refreshAllInt8NoNull()
	return true
}

func (c *directColumnarCache) ensure(table *durable.Table) bool {
	return c.ensureCols(table, true)
}

func (c *directColumnarCache) ensureCols(table *durable.Table, requireSortedPK bool) bool {
	if table == nil || c.db == nil || c.tableID == 0 {
		return false
	}
	curGen := table.Generation()
	if c.loaded && c.gen == curGen {
		return c.eligible
	}
	cs := c.db.ensureColSlabs()
	snapGen, rowCount, ok := cs.loadMissing(c.tableID, table, c.cSchema, c.scanCols, c.cols, requireSortedPK, c.pkPos)
	c.loaded = true
	c.gen = snapGen
	if !ok {
		c.eligible = false
		c.rows = 0
		c.allInt8NoNull = false
		return false
	}
	c.rows = rowCount
	c.refreshAllInt8NoNull()
	c.eligible = true
	return true
}

func growBitmap(dst []uint64, words int) []uint64 {
	if len(dst) >= words {
		return dst
	}
	if cap(dst) < words {
		next := make([]uint64, words)
		copy(next, dst)
		return next
	}
	prev := len(dst)
	dst = dst[:words]
	clear(dst[prev:words])
	return dst
}

func appendDirectBatchInts(dst *directColumnarCol, src *columnbatch.Column, n, rowBase int) bool {
	if dst.typ == columnbatch.TypeDecimal {
		if rowBase > 0 && dst.scale != src.Scale {
			return false
		}
		dst.scale = src.Scale
	}
	vals := src.I64[:n]
	dst.ints = append(dst.ints, vals...)
	hasNulls := src.HasNulls()
	for i, v := range vals {
		if hasNulls && src.IsNull(i) {
			continue
		}
		if !dst.hasMinMax {
			dst.loI64, dst.hiI64, dst.hasMinMax = v, v, true
		} else if v < dst.loI64 {
			dst.loI64 = v
		} else if v > dst.hiI64 {
			dst.hiI64 = v
		}
	}
	return true
}

func appendDirectBatchFloats(dst *directColumnarCol, src *columnbatch.Column, n int) {
	vals := src.F64[:n]
	dst.floats = append(dst.floats, vals...)
	hasNulls := src.HasNulls()
	for i, v := range vals {
		if hasNulls && src.IsNull(i) {
			continue
		}
		if math.IsNaN(v) {
			dst.hasNaN = true
			continue
		}
		if math.IsInf(v, 0) {
			dst.hasInf = true
			continue
		}
		if !dst.hasMinMax {
			dst.loF64, dst.hiF64, dst.hasMinMax = v, v, true
		} else if v < dst.loF64 {
			dst.loF64 = v
		} else if v > dst.hiF64 {
			dst.hiF64 = v
		}
	}
}

func appendDirectArenaBytes(dst *directColumnarCol, raw []byte, arena *[]byte) bool {
	off := len(*arena)
	if uint64(off) > math.MaxUint32 || uint64(len(raw)) > math.MaxUint32-uint64(off) {
		return false
	}
	*arena = append(*arena, raw...)
	if dst.allASCII {
		for _, b := range raw {
			if b >= 0x80 {
				dst.allASCII = false
				break
			}
		}
	}
	dst.byteOff = append(dst.byteOff, uint32(off))
	dst.byteLen = append(dst.byteLen, uint32(len(raw)))
	return true
}

func appendDirectColumnarBatchCol(dst *directColumnarCol, src *columnbatch.Column, n, rowBase int, arena *[]byte) bool {
	if src.HasNulls() {
		dst.hasNulls = true
		dst.nulls = growBitmap(dst.nulls, columnbatch.NullWords(rowBase+n))
		for i := range n {
			if src.IsNull(i) {
				r := rowBase + i
				dst.nulls[r>>6] |= uint64(1) << uint(r&63)
			}
		}
	}
	switch dst.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return appendDirectBatchInts(dst, src, n, rowBase)
	case columnbatch.TypeFloat64:
		appendDirectBatchFloats(dst, src, n)
		return true
	case columnbatch.TypeBool:
		dst.bools = growBitmap(dst.bools, columnbatch.NullWords(rowBase+n))
		for i := range n {
			if !src.IsNull(i) && src.Bool(i) {
				r := rowBase + i
				dst.bools[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		return true
	case columnbatch.TypeBytes:
		for i := range n {
			if src.IsNull(i) {
				dst.byteOff = append(dst.byteOff, 0)
				dst.byteLen = append(dst.byteLen, 0)
				continue
			}
			if !appendDirectArenaBytes(dst, src.Bytes(i), arena) {
				return false
			}
		}
		return true
	case columnbatch.TypeDynamic:
		for i := range n {
			if src.IsNull(i) {
				dst.byteOff = append(dst.byteOff, 0)
				dst.byteLen = append(dst.byteLen, 0)
				continue
			}
			if src.DynamicKindAt(i) != columnbatch.DynJSON {
				return false
			}
			if !appendDirectArenaBytes(dst, src.DynamicBytes(i), arena) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func searchInt64GE(vals []int64, target int64) int {
	idx, _ := slices.BinarySearch(vals, target)
	return idx
}

func searchInt64GT(vals []int64, target int64) int {
	idx, found := slices.BinarySearch(vals, target)
	if found {
		idx++
	}
	return idx
}

func (c *directColumnarCache) appendPointCached(dst []byte, target int64, oids []int32, formats []int16) ([]byte, int64, bool) {
	pks := c.cols[c.pkPos].ints
	idx := searchInt64GE(pks, target)
	if idx >= len(pks) || pks[idx] != target {
		return dst, 0, true
	}
	return c.encodeRows(dst, len(dst), idx, idx+1, false, oids, formats, pgDirectMaxDataRowBytes, true)
}

func (d *directRead) resolveDirectPointTarget(params [2]int64, paramCount int) (int64, bool) {
	switch d.valueKind {
	case directValueParam0:
		if paramCount < 1 {
			return 0, false
		}
		return params[0], true
	case directValueParam1:
		if paramCount < 2 {
			return 0, false
		}
		return params[1], true
	case directValueLiteral:
		return int64(binary.LittleEndian.Uint64(d.literalKey[:8])), true
	default:
		return d.integer(d.value, params, paramCount)
	}
}

func (c *directColumnarCache) trackPointReuse(table *durable.Table, curGen uint64) bool {
	if !c.pointTracked || c.pointGen != curGen {
		c.pointTracked = true
		c.pointGen = curGen
		c.pointReuse = 1
		if c.loaded && c.gen != curGen {
			c.loaded = false
			c.eligible = false
			c.rows = 0
		}
		total := table.Len()
		if total > directColumnarMaxCachedRows {
			c.pointPromote = 0
		} else {
			scaled := (total * uint64(len(c.scanCols))) / 16
			if scaled < directColumnarPointMinReuse {
				scaled = directColumnarPointMinReuse
			}
			if scaled > math.MaxUint32 {
				c.pointPromote = 0
			} else {
				c.pointPromote = uint32(scaled)
			}
		}
		return false
	}
	if c.pointReuse < math.MaxUint32 {
		c.pointReuse++
		if c.pointPromote != 0 && c.pointReuse == c.pointPromote && !c.loaded {
			if c.ensure(table) && c.eligible {
				c.pointGen = c.gen
				return true
			}
		}
	}
	return false
}

func (d *directRead) appendColumnarPoint(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) ([]byte, int64, bool) {
	if len(oids) != len(d.cols) {
		return dst, 0, false
	}
	target, valid := d.resolveDirectPointTarget(params, paramCount)
	if !valid {
		return dst, 0, false
	}
	cc := d.col
	curGen := d.table.Generation()
	if cc.loaded && cc.gen == curGen && cc.eligible {
		return cc.appendPointCached(dst, target, oids, formats)
	}
	if cc.tryAttachCachedSlabs(curGen) {
		cc.pointGen = curGen
		return cc.appendPointCached(dst, target, oids, formats)
	}
	if cc.trackPointReuse(d.table, curGen) {
		return cc.appendPointCached(dst, target, oids, formats)
	}
	plan := cc.point
	if plan == nil {
		return dst, 0, false
	}
	var keyBuf [16]byte
	key := orderedkey.AppendInt64Ascending(keyBuf[:0], target)
	status, err := plan.lookup(d.table, key)
	if err != nil {
		return dst, 0, false
	}
	switch status {
	case durable.PointAbsent:
		return dst, 0, true
	case durable.PointHit:
		out, ok := appendColumnarBatchRowPGv3(dst, &plan.batch, plan.projPos, oids, formats)
		if !ok {
			return dst, 0, false
		}
		return out, 1, true
	default:
		return dst, 0, false
	}
}

func (d *directRead) appendColumnarRange(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) ([]byte, int64, bool) {
	if len(oids) != len(d.cols) {
		return dst, 0, false
	}
	low, high, limit, empty, ok := d.resolveBounds(params, paramCount)
	if !ok {
		return dst, 0, false
	}
	if empty || low > high || limit == 0 {
		return dst, 0, true
	}
	cc := d.col
	if !cc.ensure(d.table) {
		return dst, 0, false
	}
	if cc.rows == 0 {
		return dst, 0, true
	}
	pks := cc.cols[cc.pkPos].ints
	lo := searchInt64GE(pks, low)
	if lo >= len(pks) || pks[lo] > high {
		return dst, 0, true
	}
	hi := searchInt64GT(pks, high)
	if limit >= 0 && int64(hi-lo) > limit {
		if cc.desc {
			lo = hi - int(limit)
		} else {
			hi = lo + int(limit)
		}
	}
	return cc.encodeRows(dst, len(dst), lo, hi, cc.desc, oids, formats, directRangeBytes, false)
}

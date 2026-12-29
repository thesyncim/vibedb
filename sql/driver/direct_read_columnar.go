package driver

import (
	"encoding/binary"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

// directColumnarMaxCachedRows caps per-statement cached VCSB columns so huge
// analytical tables stay on the streaming executor.
const directColumnarMaxCachedRows = 262144

type directColumnarCol struct {
	typ      columnbatch.ColType
	hasNulls bool
	nulls    []uint64
	ints     []int64
	floats   []float64
	bools    []uint64
	byteOff  []uint32
	byteLen  []uint32
}

func (c *directColumnarCol) reset(typ columnbatch.ColType) {
	c.typ = typ
	c.hasNulls = false
	c.nulls = c.nulls[:0]
	c.ints = c.ints[:0]
	c.floats = c.floats[:0]
	c.bools = c.bools[:0]
	c.byteOff = c.byteOff[:0]
	c.byteLen = c.byteLen[:0]
}

func (c *directColumnarCol) isNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	w := row >> 6
	return w < len(c.nulls) && (c.nulls[w]>>uint(row&63))&1 != 0
}

func (c *directColumnarCol) boolVal(row int) bool {
	return (c.bools[row>>6]>>uint(row&63))&1 != 0
}

// directColumnarCache holds immutable per-generation typed column copies for a
// single prepared PK point/range SELECT over a USING columnar (VCSB) table.
// Keyed on Table.Generation(), which advances atomically on every write.
type directColumnarCache struct {
	loaded        bool
	eligible      bool
	desc          bool
	allInt8NoNull bool
	gen           uint64
	rows          int
	pkIdx         int
	pkPos         int
	scanCols      []int
	projPos       []int
	cols          []directColumnarCol
	arena         []byte
	batch         columnbatch.Batch
}

func isDirectColumnarTypeSupported(t columnbatch.ColType) bool {
	switch t {
	case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBool, columnbatch.TypeBytes:
		return true
	default:
		return false
	}
}

func (d *directRead) planColumnar(s *stmt, t *table, prev *directRead) {
	meta, sel := t.meta, s.tree.Select
	if t.collection == nil || meta == nil || meta.Schema == nil || !meta.Columnar || meta.isMaterializedView() ||
		t.columnarSchema == nil || len(t.columnarSchema.Columns) == 0 ||
		meta.PrimaryKey == "" || len(meta.PrimaryKeys) != 0 {
		return
	}
	if from := &sel.From[0]; len(sel.From) != 1 || from.Query != nil || sel.With != nil || sel.Set != nil ||
		sel.Distinct || sel.DistinctGrouped || len(sel.GroupBy) != 0 || sel.Having != nil ||
		len(sel.Windows) != 0 || sel.Offset != nil || sel.FetchWithTies() || sel.LockMode != 0 || sel.Correlation != nil ||
		!strings.HasPrefix(meta.PrimaryKey, "/") {
		return
	}
	key := meta.PrimaryKey[1:]
	d.bounds = appendDirectBounds(d.bounds, sel.Where, key)
	desc := false
	switch {
	case len(d.bounds) == 0:
		return
	case d.bounds[0].op == sqlast.OpEq:
		if len(d.bounds) != 1 || len(sel.OrderBy) != 0 || sel.Limit != nil {
			return
		}
		d.value, d.bounds = d.bounds[0].value, nil
	case len(d.bounds) == 1 && sel.Limit == nil || len(sel.OrderBy) > 1:
		return
	case len(sel.OrderBy) == 1:
		term := &sel.OrderBy[0]
		if name, ok := directColumn(term.Path); !ok || name != key || term.Scalar != nil || term.Output != 0 {
			return
		}
		desc = term.Desc
	}
	d.limit = sel.Limit

	var names bytemap.Set
	useNamesSet := len(meta.Schema.Fields) > 16
	if useNamesSet {
		names.Reserve(len(meta.Schema.Fields))
	}
	all := make([]string, 0, len(meta.Schema.Fields))
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if strings.ContainsAny(name, "/~") {
			return
		}
		if name == key && store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaInteger {
			return
		}
		if useNamesSet {
			names.AddString(name)
		}
		all = append(all, name)
	}
	headers := s.query.Columns()
	var cols []string
	for _, c := range sel.Columns {
		if c.Window != nil || c.Scalar != nil || c.Agg != sqlast.AggNone || c.Path == nil {
			return
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(all) {
				return
			}
			for i, name := range all {
				if headers[i] != name {
					return
				}
			}
			cols = all
			break
		}
		name, ok := directColumn(c.Path)
		if !ok {
			return
		}
		if useNamesSet {
			if !names.HasString(name) {
				return
			}
		} else if !slices.Contains(all, name) {
			return
		}
		cols = append(cols, name)
	}
	if len(cols) == 0 || len(cols) > dirtyJSONMaxProjCols || len(cols) != len(headers) {
		return
	}

	cSchema := t.columnarSchema
	pkIdx := cSchema.IndexOf(key)
	if pkIdx < 0 || pkIdx >= len(cSchema.Types) || cSchema.Types[pkIdx] != columnbatch.TypeInt64 {
		return
	}
	projPhys := make([]int, len(cols))
	scanCols := []int{pkIdx}
	for i, name := range cols {
		idx := cSchema.IndexOf(name)
		if idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return
		}
		projPhys[i] = idx
		if !slices.Contains(scanCols, idx) {
			scanCols = append(scanCols, idx)
		}
	}
	slices.Sort(scanCols)
	pkPos := slices.Index(scanCols, pkIdx)
	projPos := make([]int, len(projPhys))
	for i, idx := range projPhys {
		projPos[i] = slices.Index(scanCols, idx)
	}

	var cc *directColumnarCache
	if prev != nil && prev.col != nil {
		cc = prev.col
	} else {
		cc = &directColumnarCache{}
	}
	cc.loaded = false
	cc.eligible = false
	cc.desc = desc
	cc.allInt8NoNull = false
	cc.gen = 0
	cc.rows = 0
	cc.pkIdx = pkIdx
	cc.pkPos = pkPos
	cc.scanCols = scanCols
	cc.projPos = projPos
	if cap(cc.cols) < len(scanCols) {
		cc.cols = make([]directColumnarCol, len(scanCols))
	} else {
		cc.cols = cc.cols[:len(scanCols)]
	}
	for i, idx := range scanCols {
		cc.cols[i].reset(cSchema.Types[idx])
	}

	d.key, d.cols, d.computed, d.col = key, cols, s.computed, cc
	if d.bounds == nil {
		switch {
		case d.computed == nil && d.value.Kind == sqlast.OperandParam && d.value.Ordinal == 0:
			d.valueKind = directValueParam0
		case d.computed == nil && d.value.Kind == sqlast.OperandParam && d.value.Ordinal == 1:
			d.valueKind = directValueParam1
		default:
			if lit, ok := extractVRS1Int64OperandRaw(d.value, [2]int64{}, 0); ok {
				d.valueKind = directValueLiteral
				binary.LittleEndian.PutUint64(d.literalKey[:8], uint64(lit))
				d.literalKeyLen = 8
			}
		}
	}
	d.table = t.collection
}

func (c *directColumnarCache) ensure(table *durable.Table) bool {
	if table == nil {
		return false
	}
	curGen := table.Generation()
	if c.loaded && c.gen == curGen {
		return c.eligible
	}
	var snap durable.Snapshot
	if err := table.SnapshotInto(&snap); err != nil {
		return false
	}
	defer snap.Close()

	snapGen := snap.Generation()
	if c.loaded && c.gen == snapGen {
		return c.eligible
	}
	c.loaded = true
	c.gen = snapGen
	c.eligible = false
	c.rows = 0
	c.allInt8NoNull = false

	total := snap.Len()
	if total > directColumnarMaxCachedRows {
		return false
	}
	if total == 0 {
		for i := range c.cols {
			c.cols[i].reset(c.cols[i].typ)
		}
		c.arena = c.arena[:0]
		c.eligible = true
		return true
	}

	for i := range c.cols {
		c.cols[i].reset(c.cols[i].typ)
	}
	c.arena = c.arena[:0]

	rowCount := 0
	var prevPK int64
	ok := true
	err := snap.ScanColumnarInto(c.scanCols, &c.batch, func(b *columnbatch.Batch) error {
		if b.Rows == 0 {
			return nil
		}
		if len(b.Cols) != len(c.cols) || rowCount+b.Rows > directColumnarMaxCachedRows {
			ok = false
			return durable.ErrClosed
		}
		pkCol := &b.Cols[c.pkPos]
		if pkCol.Type != columnbatch.TypeInt64 || pkCol.HasNulls() {
			ok = false
			return durable.ErrClosed
		}
		for i := range b.Rows {
			v := pkCol.I64[i]
			if (rowCount > 0 || i > 0) && v <= prevPK {
				ok = false
				return durable.ErrClosed
			}
			prevPK = v
		}
		for s := range c.cols {
			src := &b.Cols[s]
			dst := &c.cols[s]
			if src.Type != dst.typ {
				ok = false
				return durable.ErrClosed
			}
			if !appendDirectColumnarBatchCol(dst, src, b.Rows, rowCount, &c.arena) {
				ok = false
				return durable.ErrClosed
			}
		}
		rowCount += b.Rows
		return nil
	})
	if err != nil || !ok {
		return false
	}
	c.rows = rowCount
	allInt8 := true
	for _, pos := range c.projPos {
		col := &c.cols[pos]
		if col.typ != columnbatch.TypeInt64 || col.hasNulls {
			allInt8 = false
			break
		}
	}
	c.allInt8NoNull = allInt8
	c.eligible = true
	return true
}

func appendDirectColumnarBatchCol(dst *directColumnarCol, src *columnbatch.Column, n, rowBase int, arena *[]byte) bool {
	if src.HasNulls() {
		dst.hasNulls = true
		words := columnbatch.NullWords(rowBase + n)
		if cap(dst.nulls) < words {
			next := make([]uint64, words)
			copy(next, dst.nulls)
			dst.nulls = next
		} else {
			prev := len(dst.nulls)
			dst.nulls = dst.nulls[:words]
			clear(dst.nulls[prev:words])
		}
		for i := range n {
			if src.IsNull(i) {
				r := rowBase + i
				dst.nulls[r>>6] |= uint64(1) << uint(r&63)
			}
		}
	}
	switch dst.typ {
	case columnbatch.TypeInt64:
		dst.ints = append(dst.ints, src.I64[:n]...)
	case columnbatch.TypeFloat64:
		dst.floats = append(dst.floats, src.F64[:n]...)
	case columnbatch.TypeBool:
		words := columnbatch.NullWords(rowBase + n)
		if cap(dst.bools) < words {
			next := make([]uint64, words)
			copy(next, dst.bools)
			dst.bools = next
		} else {
			prev := len(dst.bools)
			dst.bools = dst.bools[:words]
			clear(dst.bools[prev:words])
		}
		for i := range n {
			if !src.IsNull(i) && src.Bool(i) {
				r := rowBase + i
				dst.bools[r>>6] |= uint64(1) << uint(r&63)
			}
		}
	case columnbatch.TypeBytes:
		for i := range n {
			if src.IsNull(i) {
				dst.byteOff = append(dst.byteOff, 0)
				dst.byteLen = append(dst.byteLen, 0)
				continue
			}
			raw := src.Bytes(i)
			off := len(*arena)
			if off > math.MaxUint32 || len(raw) > math.MaxUint32-off {
				return false
			}
			*arena = append(*arena, raw...)
			dst.byteOff = append(dst.byteOff, uint32(off))
			dst.byteLen = append(dst.byteLen, uint32(len(raw)))
		}
	default:
		return false
	}
	return true
}

func searchInt64GE(vals []int64, target int64) int {
	lo, hi := 0, len(vals)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if vals[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func searchInt64GT(vals []int64, target int64) int {
	lo, hi := 0, len(vals)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if vals[mid] <= target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (d *directRead) appendColumnarPoint(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) ([]byte, int64, bool) {
	width := len(oids)
	if width != len(d.cols) {
		return dst, 0, false
	}
	var target int64
	switch d.valueKind {
	case directValueParam0:
		if paramCount < 1 {
			return dst, 0, false
		}
		target = params[0]
	case directValueParam1:
		if paramCount < 2 {
			return dst, 0, false
		}
		target = params[1]
	case directValueLiteral:
		target = int64(binary.LittleEndian.Uint64(d.literalKey[:8]))
	default:
		var valid bool
		target, valid = d.integer(d.value, params, paramCount)
		if !valid {
			return dst, 0, false
		}
	}
	cc := d.col
	if !cc.ensure(d.table) {
		return dst, 0, false
	}
	pks := cc.cols[cc.pkPos].ints
	idx := searchInt64GE(pks, target)
	if idx >= len(pks) || pks[idx] != target {
		return dst, 0, true
	}
	return cc.encodeRows(dst, len(dst), idx, idx+1, false, oids, formats, pgDirectMaxDataRowBytes, true)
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

func (c *directColumnarCache) encodeRows(
	dst []byte,
	start int,
	lo, hi int,
	desc bool,
	oids []int32,
	formats []int16,
	maxBytes int,
	singleRow bool,
) ([]byte, int64, bool) {
	width := len(oids)
	projPos := c.projPos
	cols := c.cols
	nRows := hi - lo

	// Zero-overhead fast path: non-null BIGINT columns with uniform text/binary format.
	if c.allInt8NoNull && width <= 8 && len(formats) <= 1 {
		var fmtCode int16
		if len(formats) == 1 {
			fmtCode = formats[0]
		}
		allInt8OID := true
		for i := range width {
			if oids[i] != pgDirectOIDInt8 {
				allInt8OID = false
				break
			}
		}
		if allInt8OID {
			perCol := 24
			if fmtCode == 1 {
				perCol = 12
			}
			rowMax := 7 + width*perCol
			buf := dst[:start]
			if cap(buf)-start >= nRows*rowMax && nRows*rowMax <= maxBytes {
				buf = buf[:start+nRows*rowMax]
				pos := start
				if !desc && fmtCode == 0 && width == 3 {
					c0 := cols[projPos[0]].ints[lo:hi]
					c1 := cols[projPos[1]].ints[lo:hi]
					c2 := cols[projPos[2]].ints[lo:hi]
					for k := range nRows {
						rowStart := pos
						buf[pos] = 'D'
						buf[pos+5], buf[pos+6] = 0, 3
						pos += 7
						pos = writeDirectInt64TextAt(buf, pos, c0[k])
						pos = writeDirectInt64TextAt(buf, pos, c1[k])
						pos = writeDirectInt64TextAt(buf, pos, c2[k])
						binary.BigEndian.PutUint32(buf[rowStart+1:rowStart+5], uint32(pos-rowStart-1))
					}
					return buf[:pos], int64(nRows), true
				}
				for k := range nRows {
					row := lo + k
					if desc {
						row = hi - 1 - k
					}
					rowStart := pos
					buf[pos] = 'D'
					binary.BigEndian.PutUint16(buf[pos+5:pos+7], uint16(width))
					pos += 7
					if fmtCode == 0 {
						for i := range width {
							pos = writeDirectInt64TextAt(buf, pos, cols[projPos[i]].ints[row])
						}
					} else {
						for i := range width {
							buf[pos], buf[pos+1], buf[pos+2], buf[pos+3] = 0, 0, 0, 8
							binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(cols[projPos[i]].ints[row]))
							pos += 12
						}
					}
					binary.BigEndian.PutUint32(buf[rowStart+1:rowStart+5], uint32(pos-rowStart-1))
				}
				return buf[:pos], int64(nRows), true
			}
			out := dst
			for k := range nRows {
				row := lo + k
				if desc {
					row = hi - 1 - k
				}
				if cap(out)-len(out) < rowMax {
					next := make([]byte, len(out), max(cap(out)*2, len(out)+rowMax))
					copy(next, out)
					out = next
				}
				pos := len(out)
				buf := out[:pos+rowMax]
				buf[pos] = 'D'
				binary.BigEndian.PutUint16(buf[pos+5:pos+7], uint16(width))
				cur := pos + 7
				if fmtCode == 0 {
					for i := range width {
						cur = writeDirectInt64TextAt(buf, cur, cols[projPos[i]].ints[row])
					}
				} else {
					for i := range width {
						buf[cur], buf[cur+1], buf[cur+2], buf[cur+3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(buf[cur+4:cur+12], uint64(cols[projPos[i]].ints[row]))
						cur += 12
					}
				}
				binary.BigEndian.PutUint32(buf[pos+1:pos+5], uint32(cur-pos-1))
				limit := maxBytes
				if singleRow {
					limit = maxBytes + 1
				}
				if cur-start > limit {
					return dst[:start], 0, false
				}
				out = buf[:cur]
			}
			return out, int64(nRows), true
		}
	}

	out := dst
	arena := c.arena
	for k := range nRows {
		row := lo + k
		if desc {
			row = hi - 1 - k
		}
		var rowStart int
		out, rowStart = pgv3enc.BeginDataRow(out, uint16(width))
		for i := range width {
			col := &cols[projPos[i]]
			fmtCode := pgDirectFormatFor(formats, i)
			if col.isNull(row) {
				out = pgv3enc.AppendNull(out)
				continue
			}
			var ok bool
			switch col.typ {
			case columnbatch.TypeInt64:
				if oids[i] == pgDirectOIDFloat8 {
					out, ok = appendPGDirectFloat64(out, float64(col.ints[row]), oids[i], fmtCode)
				} else {
					out, ok = appendPGDirectInt64(out, col.ints[row], oids[i], fmtCode)
				}
			case columnbatch.TypeFloat64:
				out, ok = appendPGDirectFloat64(out, col.floats[row], oids[i], fmtCode)
			case columnbatch.TypeBool:
				out, ok = appendPGDirectBool(out, col.boolVal(row), oids[i], fmtCode)
			case columnbatch.TypeBytes:
				off := col.byteOff[row]
				ln := col.byteLen[row]
				out, ok = appendPGDirectText(out, arena[off:off+ln], oids[i], fmtCode)
			}
			if !ok {
				return dst[:start], 0, false
			}
		}
		out = pgv3enc.FinishDataRow(out, rowStart)
		limit := maxBytes
		if singleRow {
			limit = maxBytes + 1
		}
		if len(out)-start > limit {
			return dst[:start], 0, false
		}
	}
	return out, int64(nRows), true
}

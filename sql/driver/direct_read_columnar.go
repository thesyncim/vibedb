package driver

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldatetime"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibemem/memlife"
)

// directColumnarMaxCachedRows caps per-statement cached VCLF columns so huge
// analytical tables stay on the streaming executor.
const (
	directColumnarMaxCachedRows = 262144
	directColumnarPointMinReuse = 512
	directGroupDictMaxDistinct  = 65536
	pgDirectOIDDate             = int32(1082)
	pgDirectOIDTimestamp        = int32(1114)
	pgDirectOIDTimestamptz      = int32(1184)
	pgDirectOIDNumeric          = int32(1700)
)

type directColumnarCol struct {
	typ           columnbatch.ColType
	sqlKind       typedColumnKind
	scale         int8
	hasNulls      bool
	hasNaN        bool
	hasInf        bool
	hasMinMax     bool
	loI64         int64
	hiI64         int64
	loF64         float64
	hiF64         float64
	nulls         []uint64
	ints          []int64
	floats        []float64
	bools         []uint64
	boolIntsOnce  sync.Once
	boolIntsBuilt bool
	boolInts      []int64
	byteOff       []uint32
	byteLen       []uint32
	arena         []byte
	rows          int
	sortedAscPK   bool
	retainedBytes int64
	strViewsOnce  sync.Once
	strViewsBuilt bool
	strViewsOK    bool
	strViews      []exprjit.StringView16
	strArena      exprjit.StringArena
	dictOnce      sync.Once
	dictBuilt     bool
	dictTooHigh   bool
	dictCodes     []int64
	dictViews     []exprjit.StringView16
	allASCII      bool
	tsOnce        sync.Once
	tsBuilt       atomic.Bool
	tsOK          bool
	tsKind        typedColumnKind
	hasMinMaxTS   bool
	loTS          int64
	hiTS          int64
	tsMicros      []int64
	uuidOnce      sync.Once
	uuidBuilt     bool
	uuidOK        bool
	uuidHi        []int64
	uuidLo        []int64
	jsonbOnce     sync.Once
	jsonb         *directJSONBCol
}

func isTemporalTypedKind(k typedColumnKind) bool {
	return k == typedTimestamp || k == typedTimestampTZ || k == typedDate
}

func timeToUnixMicroChecked(t time.Time) (int64, bool) {
	if t.Nanosecond()%1000 != 0 {
		return 0, false
	}
	sec := t.Unix()
	usec := int64(t.Nanosecond() / 1000)
	// math.MinInt64 = -9223372036855*1e6 + 224192
	// math.MaxInt64 =  9223372036854*1e6 + 775807
	const minSec = -9223372036855
	const maxSec = 9223372036854
	if sec < minSec || sec > maxSec {
		return 0, false
	}
	if sec == minSec {
		if usec < 224192 {
			return 0, false
		}
		return math.MinInt64 + (usec - 224192), true
	}
	if sec == maxSec && usec > 775807 {
		return 0, false
	}
	return sec*1_000_000 + usec, true
}

func parseTemporalValue(kind typedColumnKind, raw string) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if _, inf := sqldatetime.InfiniteTimestamp(raw); inf {
		return 0, false
	}
	switch kind {
	case typedDate:
		s := strings.TrimSpace(raw)
		if len(s) < 8 || s[0] < '0' || s[0] > '9' {
			return 0, false
		}
		d, err := pginput.ParseDate(s, time.Time{})
		if err != nil || d.Special != pginput.DateFinite || d.Year < 1 {
			return 0, false
		}
		return time.Date(d.Year, time.Month(d.Month), d.Day, 0, 0, 0, 0, time.UTC).Unix() / 86400, true
	case typedTimestamp:
		t, ok := sqldatetime.ParseTimestampNoTZ(raw)
		if !ok {
			return 0, false
		}
		return timeToUnixMicroChecked(t)
	case typedTimestampTZ:
		t, ok := sqldatetime.ParseTimestamp(raw)
		if !ok {
			return 0, false
		}
		return timeToUnixMicroChecked(t)
	default:
		return 0, false
	}
}

func hexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func uuidBytesToBiased(u *[16]byte) (hi, lo int64) {
	const bias = uint64(1) << 63
	uHi := binary.BigEndian.Uint64(u[0:8])
	uLo := binary.BigEndian.Uint64(u[8:16])
	return int64(uHi ^ bias), int64(uLo ^ bias)
}

func parseCanonicalUUIDBiased(raw []byte) (hi, lo int64, ok bool) {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return 0, 0, false
	}
	var u [16]byte
	j := 0
	for i := 0; i < 36; {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			i++
			continue
		}
		hiN, ok1 := hexNibble(raw[i])
		loN, ok2 := hexNibble(raw[i+1])
		if !ok1 || !ok2 {
			return 0, 0, false
		}
		u[j] = (hiN << 4) | loN
		j++
		i += 2
	}
	hi, lo = uuidBytesToBiased(&u)
	return hi, lo, true
}

func parseUUIDAnyBiased(raw string) (hi, lo int64, ok bool) {
	var u [16]byte
	if !pginput.UUID(raw, &u) {
		return 0, 0, false
	}
	hi, lo = uuidBytesToBiased(&u)
	return hi, lo, true
}

func (c *directColumnarCol) ensureTemporal(kind typedColumnKind, rows int) bool {
	if c.typ != columnbatch.TypeBytes || !isTemporalTypedKind(kind) {
		return false
	}
	c.tsOnce.Do(func() {
		c.tsKind = kind
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			c.tsBuilt.Store(true)
			return
		}
		buf := make([]int64, rows)
		arenaLen := uint64(len(c.arena))
		var lo, hi int64
		hasMM := false
		for i := range rows {
			if c.hasNulls && c.isNull(i) {
				continue
			}
			off := uint64(c.byteOff[i])
			ln := uint64(c.byteLen[i])
			if off > arenaLen || ln > arenaLen-off {
				c.tsBuilt.Store(true)
				return
			}
			v, ok := parseTemporalValue(kind, byteview.String(c.arena[off:off+ln]))
			if !ok {
				c.tsBuilt.Store(true)
				return
			}
			buf[i] = v
			if !hasMM {
				lo, hi, hasMM = v, v, true
			} else if v < lo {
				lo = v
			} else if v > hi {
				hi = v
			}
		}
		c.tsMicros = buf
		c.loTS, c.hiTS, c.hasMinMaxTS = lo, hi, hasMM
		c.tsOK = true
		c.tsBuilt.Store(true)
	})
	return c.tsOK && c.tsKind == kind && len(c.tsMicros) >= rows
}

func (c *directColumnarCol) ensureUUID(rows int) bool {
	if c.typ != columnbatch.TypeBytes {
		return false
	}
	c.uuidOnce.Do(func() {
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			c.uuidBuilt = true
			return
		}
		his := make([]int64, rows)
		los := make([]int64, rows)
		arenaLen := uint64(len(c.arena))
		for i := range rows {
			if c.hasNulls && c.isNull(i) {
				continue
			}
			off := uint64(c.byteOff[i])
			ln := uint64(c.byteLen[i])
			if off > arenaLen || ln > arenaLen-off {
				c.uuidBuilt = true
				return
			}
			hi, lo, ok := parseCanonicalUUIDBiased(c.arena[off : off+ln])
			if !ok {
				c.uuidBuilt = true
				return
			}
			his[i] = hi
			los[i] = lo
		}
		c.uuidHi = his
		c.uuidLo = los
		c.uuidOK = true
		c.uuidBuilt = true
	})
	return c.uuidOK && len(c.uuidHi) >= rows && len(c.uuidLo) >= rows
}

func isPlainBytewiseTextKind(k typedColumnKind) bool {
	return k == typedNone || k == typedText || k == typedVarchar || k == typedName
}

func columnarTypedKinds(meta *tableMeta, cSchema *query.ColumnarSchema) []typedColumnKind {
	if meta == nil || meta.Schema == nil || cSchema == nil || len(cSchema.Columns) == 0 {
		return nil
	}
	var kinds []typedColumnKind
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if len(f.Path) < 2 || f.Path[0] != '/' || f.SQLType == "" {
			continue
		}
		k, _ := classifyTypedSQLType(f.SQLType)
		if k == typedNone {
			continue
		}
		idx := cSchema.IndexOf(f.Path[1:])
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeBytes {
			continue
		}
		if kinds == nil {
			kinds = make([]typedColumnKind, len(cSchema.Columns))
		}
		kinds[idx] = k
	}
	return kinds
}
func (c *directColumnarCol) ensureBoolInts(rows int) bool {
	if c.typ != columnbatch.TypeBool {
		return false
	}
	c.boolIntsOnce.Do(func() {
		buf := make([]int64, rows)
		for r := range rows {
			w := r >> 6
			var b int64
			if w < len(c.bools) {
				b = int64((c.bools[w] >> uint(r&63)) & 1)
			}
			buf[r] = b
		}
		c.boolInts = buf
		c.boolIntsBuilt = true
	})
	return c.boolIntsBuilt && len(c.boolInts) >= rows
}

func strView16Bytes(sv exprjit.StringView16, arena []byte, buf *[exprjit.StringView16MaxInline]byte) []byte {
	n := int(sv.Len)
	if n > exprjit.StringView16MaxInline {
		off := int(sv.Tail)
		return arena[off : off+n]
	}
	if n > 0 {
		buf[0] = byte(sv.Prefix >> 24)
	}
	if n > 1 {
		buf[1] = byte(sv.Prefix >> 16)
	}
	if n > 2 {
		buf[2] = byte(sv.Prefix >> 8)
	}
	if n > 3 {
		buf[3] = byte(sv.Prefix)
	}
	for i := 4; i < n; i++ {
		buf[i] = byte(sv.Tail >> uint((11-i)*8))
	}
	return buf[:n]
}

func compareStrView16(a, b exprjit.StringView16, arena []byte) int {
	if a.Prefix != b.Prefix {
		return cmp.Compare(a.Prefix, b.Prefix)
	}
	if a.Len <= exprjit.StringView16MaxInline && b.Len <= exprjit.StringView16MaxInline {
		if a.Tail != b.Tail {
			return cmp.Compare(a.Tail, b.Tail)
		}
		return cmp.Compare(a.Len, b.Len)
	}
	var bufA, bufB [exprjit.StringView16MaxInline]byte
	return bytes.Compare(strView16Bytes(a, arena, &bufA), strView16Bytes(b, arena, &bufB))
}

func (c *directColumnarCol) ensureGroupDict(rows int) ([]int64, []exprjit.StringView16, bool) {
	if c.typ != columnbatch.TypeBytes || c.hasNulls || rows <= 0 {
		return nil, nil, false
	}
	c.dictOnce.Do(func() {
		if !c.ensureStrViews(rows) {
			c.dictBuilt = true
			c.dictTooHigh = true
			return
		}
		codes := make([]int64, rows)
		var views []exprjit.StringView16
		var inlineMap map[exprjit.StringView16]int64
		var oolMap map[string]int64
		viewArena := c.strArena.Bytes()
		arenaLen := uint64(len(viewArena))
		for r, sv := range c.strViews[:rows] {
			if sv.Len <= exprjit.StringView16MaxInline {
				if inlineMap == nil {
					inlineMap = make(map[exprjit.StringView16]int64, min(rows, 64))
				}
				if code, ok := inlineMap[sv]; ok {
					codes[r] = code
					continue
				}
				if len(views) >= directGroupDictMaxDistinct {
					c.dictBuilt = true
					c.dictTooHigh = true
					return
				}
				code := int64(len(views))
				inlineMap[sv] = code
				views = append(views, sv)
				codes[r] = code
				continue
			}
			if oolMap == nil {
				oolMap = make(map[string]int64, min(rows, 64))
			}
			off := uint64(sv.Tail)
			end := off + uint64(sv.Len)
			if end > arenaLen {
				c.dictBuilt = true
				c.dictTooHigh = true
				return
			}
			raw := viewArena[off:end]
			if code, ok := oolMap[string(raw)]; ok {
				codes[r] = code
				continue
			}
			if len(views) >= directGroupDictMaxDistinct {
				c.dictBuilt = true
				c.dictTooHigh = true
				return
			}
			code := int64(len(views))
			oolMap[string(raw)] = code
			views = append(views, sv)
			codes[r] = code
		}
		c.dictCodes = codes
		c.dictViews = views
		c.dictBuilt = true
	})
	if c.dictTooHigh || len(c.dictCodes) < rows {
		return nil, nil, false
	}
	return c.dictCodes[:rows], c.dictViews, true
}

func (c *directColumnarCol) ensureStrViews(rows int) bool {
	if c.typ != columnbatch.TypeBytes {
		return false
	}
	c.strViewsOnce.Do(func() {
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			c.strViewsBuilt = true
			return
		}
		views := make([]exprjit.StringView16, rows)
		c.strArena.Reset()
		arenaLen := uint64(len(c.arena))
		for i := range rows {
			if c.hasNulls && c.isNull(i) {
				views[i] = exprjit.StringView16{}
				continue
			}
			off := uint64(c.byteOff[i])
			ln := uint64(c.byteLen[i])
			if off > arenaLen || ln > arenaLen-off {
				c.strViewsBuilt = true
				return
			}
			views[i] = c.strArena.Append(c.arena[off : off+ln])
		}
		c.strViews = views
		c.strViewsOK = true
		c.strViewsBuilt = true
	})
	return c.strViewsOK && len(c.strViews) >= rows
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
	batch         columnbatch.Batch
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
	case columnbatch.TypeFloat64:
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
	case columnbatch.TypeBool:
		dst.bools = growBitmap(dst.bools, columnbatch.NullWords(rowBase+n))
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
		}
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
			raw := src.DynamicBytes(i)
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
		}
	default:
		return false
	}
	return true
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
	curGen := d.table.Generation()
	if cc.loaded && cc.gen == curGen && cc.eligible {
		return cc.appendPointCached(dst, target, oids, formats)
	}
	if cc.tryAttachCachedSlabs(curGen) {
		cc.pointGen = curGen
		return cc.appendPointCached(dst, target, oids, formats)
	}
	if !cc.pointTracked || cc.pointGen != curGen {
		cc.pointTracked = true
		cc.pointGen = curGen
		cc.pointReuse = 1
		if cc.loaded && cc.gen != curGen {
			cc.loaded = false
			cc.eligible = false
			cc.rows = 0
		}
		total := d.table.Len()
		if total > directColumnarMaxCachedRows {
			cc.pointPromote = 0
		} else {
			scaled := (total * uint64(len(cc.scanCols))) / 16
			if scaled < directColumnarPointMinReuse {
				scaled = directColumnarPointMinReuse
			}
			if scaled > math.MaxUint32 {
				cc.pointPromote = 0
			} else {
				cc.pointPromote = uint32(scaled)
			}
		}
	} else if cc.pointReuse < math.MaxUint32 {
		cc.pointReuse++
		if cc.pointPromote != 0 && cc.pointReuse == cc.pointPromote && !cc.loaded {
			if cc.ensure(d.table) && cc.eligible {
				cc.pointGen = cc.gen
				return cc.appendPointCached(dst, target, oids, formats)
			}
		}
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

// appendColumnarBatchRowPGv3 encodes row 0 of a projected 1-row
// columnbatch.Batch straight into PostgreSQL v3 DataRow ('D') bytes with 0
// heap allocations when dst has sufficient capacity.
func appendColumnarBatchRowPGv3(
	dst []byte,
	batch *columnbatch.Batch,
	projPos []int,
	oids []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(oids)
	if batch == nil || batch.Rows == 0 || len(projPos) < width {
		return dst, false
	}
	if width <= 8 && len(formats) <= 1 {
		var fmtCode int16
		if len(formats) == 1 {
			fmtCode = formats[0]
		}
		start := len(dst)
		perCol := 24
		if fmtCode == 1 {
			perCol = 12
		}
		need := 7 + width*perCol
		if cap(dst)-start >= need {
			buf := dst[:start+need]
			buf[start] = 'D'
			binary.BigEndian.PutUint16(buf[start+5:start+7], uint16(width))
			pos := start + 7
			for i := range width {
				col := &batch.Cols[projPos[i]]
				if col.Type == columnbatch.TypeInt64 && !col.IsNull(0) && oids[i] == pgDirectOIDInt8 {
					if fmtCode == 0 {
						pos = writeDirectInt64TextAt(buf, pos, col.I64[0])
					} else {
						buf[pos], buf[pos+1], buf[pos+2], buf[pos+3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(col.I64[0]))
						pos += 12
					}
					continue
				}
				out := buf[:pos]
				for j := i; j < width; j++ {
					var ok bool
					out, ok = appendColumnarBatchCellPGv3(out, &batch.Cols[projPos[j]], oids[j], fmtCode)
					if !ok {
						return dst, false
					}
				}
				if len(out)-start-1 > pgDirectMaxDataRowBytes {
					return dst, false
				}
				return pgv3enc.FinishDataRow(out, start), true
			}
			binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(pos-start-1))
			return buf[:pos], true
		}
	}
	out, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		var ok bool
		out, ok = appendColumnarBatchCellPGv3(out, &batch.Cols[projPos[i]], oids[i], pgDirectFormatFor(formats, i))
		if !ok {
			return dst, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, false
	}
	return pgv3enc.FinishDataRow(out, start), true
}

func appendColumnarBatchCellPGv3(dst []byte, col *columnbatch.Column, oid int32, fmtCode int16) ([]byte, bool) {
	if col.IsNull(0) {
		return pgv3enc.AppendNull(dst), true
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		if oid == pgDirectOIDFloat8 {
			return appendPGDirectFloat64(dst, float64(col.I64[0]), oid, fmtCode)
		}
		return appendPGDirectInt64(dst, col.I64[0], oid, fmtCode)
	case columnbatch.TypeDecimal:
		return appendPGDirectDecimal(dst, col.I64[0], col.Scale, oid, fmtCode)
	case columnbatch.TypeFloat64:
		return appendPGDirectFloat64(dst, col.F64[0], oid, fmtCode)
	case columnbatch.TypeBool:
		return appendPGDirectBool(dst, col.Bool(0), oid, fmtCode)
	case columnbatch.TypeBytes:
		return appendPGDirectColumnarBytes(dst, col.Bytes(0), oid, fmtCode)
	case columnbatch.TypeDynamic:
		if col.DynamicKindAt(0) != columnbatch.DynJSON {
			return dst, false
		}
		return appendPGDirectJSONRaw(dst, col.DynamicBytes(0), oid, fmtCode)
	default:
		return dst, false
	}
}

func appendPGDirectTemporalMicros(dst []byte, us int64, oid int32, fmtCode int16) ([]byte, bool) {
	if oid == pgDirectOIDText {
		if fmtCode != 0 {
			return dst, false
		}
		var buf [64]byte
		return pgv3enc.AppendBytes(dst, sqldatetime.AppendCanonicalTimestamptzUTC(buf[:0], time.UnixMicro(us).UTC())), true
	}
	if oid != pgDirectOIDTimestamp && oid != pgDirectOIDTimestamptz {
		return dst, false
	}
	if fmtCode == 1 {
		const epochMicros = pgv3enc.PGEpochUnix * 1_000_000
		if us < math.MinInt64+epochMicros {
			return dst, false
		}
		return pgv3enc.AppendInt64Bin(dst, us-epochMicros), true
	}
	if fmtCode != 0 {
		return dst, false
	}
	var buf [64]byte
	canon := sqldatetime.AppendCanonicalTimestamptzUTC(buf[:0], time.UnixMicro(us).UTC())
	return appendPGDirectTimestampText(dst, canon, oid == pgDirectOIDTimestamptz), true
}

func appendPGDirectTimestampText(dst, text []byte, withTZ bool) []byte {
	at := len(dst)
	out, ok := pgv3enc.AppendTimestampText(append(dst, 0, 0, 0, 0), text, withTZ)
	if !ok {
		out = append(out, text...)
	}
	binary.BigEndian.PutUint32(out[at:], uint32(len(out)-at-4))
	return out
}

func appendPGDirectColumnarBytes(dst, raw []byte, oid int32, fmtCode int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDDate:
		if fmtCode != 0 {
			return dst, false
		}
		return pgv3enc.AppendBytes(dst, raw), true
	case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
		withTZ := oid == pgDirectOIDTimestamptz
		if fmtCode == 1 {
			tKind := typedTimestamp
			if withTZ {
				tKind = typedTimestampTZ
			}
			us, ok := parseTemporalValue(tKind, byteview.String(raw))
			if !ok {
				return dst, false
			}
			return appendPGDirectTemporalMicros(dst, us, oid, fmtCode)
		}
		if fmtCode != 0 {
			return dst, false
		}
		if sqldatetime.IsCanonicalTimestamptzASCII(raw) {
			return appendPGDirectTimestampText(dst, raw, withTZ), true
		}
		var t time.Time
		var ok bool
		if withTZ {
			t, ok = sqldatetime.ParseTimestamp(byteview.String(raw))
		} else {
			t, ok = sqldatetime.ParseTimestampNoTZ(byteview.String(raw))
		}
		if ok {
			var buf [64]byte
			canon := sqldatetime.AppendCanonicalTimestamptzUTC(buf[:0], t)
			return appendPGDirectTimestampText(dst, canon, withTZ), true
		}
		return appendPGDirectTimestampText(dst, raw, withTZ), true
	default:
		return appendPGDirectText(dst, raw, oid, fmtCode)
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

var wireBinaryInputPool = memlife.NewPool(
	func() *exprjit.WireBinaryInput { return &exprjit.WireBinaryInput{} },
	func(in *exprjit.WireBinaryInput) bool {
		*in = exprjit.WireBinaryInput{}
		return true
	},
)

func getCompiledWireBinary(width int, f64Mask uint32) *exprjit.CompiledWireBinary {
	if width <= 0 || width > exprjit.MaxCols {
		return nil
	}
	var specs [exprjit.MaxCols]exprjit.WireColSpec
	for i := range width {
		kind := exprjit.WireColInt64
		if f64Mask&(uint32(1)<<uint(i)) != 0 {
			kind = exprjit.WireColFloat64
		}
		specs[i] = exprjit.WireColSpec{Kind: kind, ColIdx: i}
	}
	wb, err := query.SharedExprJIT().CompileWire(specs[:width])
	if err != nil {
		return nil
	}
	return wb
}

func (c *directColumnarCache) wireBinaryMeta(oids []int32, formats []int16) (wb *exprjit.CompiledWireBinary, specs [exprjit.MaxCols]exprjit.WireColSpec, anyNulls bool, ok bool) {
	width := len(oids)
	if width == 0 || width > exprjit.MaxCols {
		return nil, specs, false, false
	}
	for i := range width {
		fmtCode := pgDirectFormatFor(formats, i)
		col := c.outCol(i)
		anyNulls = anyNulls || col.hasNulls
		switch col.typ {
		case columnbatch.TypeInt64:
			if fmtCode != 0 && fmtCode != 1 {
				return nil, specs, false, false
			}
			switch oids[i] {
			case pgDirectOIDInt8:
				if fmtCode == 1 {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64, ColIdx: i}
				} else {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				}
			case pgDirectOIDInt4:
				if !col.hasMinMax || col.loI64 < math.MinInt32 || col.hiI64 > math.MaxInt32 {
					return nil, specs, false, false
				}
				if fmtCode == 1 {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt4, ColIdx: i}
				} else {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				}
			case pgDirectOIDInt2:
				if !col.hasMinMax || col.loI64 < math.MinInt16 || col.hiI64 > math.MaxInt16 {
					return nil, specs, false, false
				}
				if fmtCode == 1 {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt2, ColIdx: i}
				} else {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				}
			default:
				return nil, specs, false, false
			}
		case columnbatch.TypeFloat64:
			if fmtCode != 1 || oids[i] != pgDirectOIDFloat8 {
				return nil, specs, false, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColFloat64, ColIdx: i}
		case columnbatch.TypeBool:
			if (fmtCode != 0 && fmtCode != 1) || oids[i] != pgDirectOIDBool {
				return nil, specs, false, false
			}
			if fmtCode == 1 {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColBool, ColIdx: i}
			} else {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColBoolText, ColIdx: i}
			}
		case columnbatch.TypeBytes:
			switch oids[i] {
			case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
				if (fmtCode != 0 && fmtCode != 1) || !col.ensureStrViews(c.rows) {
					return nil, specs, false, false
				}
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: i}
			case pgDirectOIDDate:
				if fmtCode != 0 || !col.ensureStrViews(c.rows) {
					return nil, specs, false, false
				}
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: i}
			case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
				if fmtCode != 1 {
					return nil, specs, false, false
				}
				tKind := typedTimestamp
				if oids[i] == pgDirectOIDTimestamptz {
					tKind = typedTimestampTZ
				}
				if !col.ensureTemporal(tKind, c.rows) || (col.hasMinMaxTS && col.loTS < math.MinInt64+exprjit.PGEpochUnixMicros) {
					return nil, specs, false, false
				}
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColTimestamp64, ColIdx: i}
			case pgDirectOIDUUID:
				if fmtCode == 1 {
					if !col.ensureUUID(c.rows) {
						return nil, specs, false, false
					}
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColUUID16Biased, ColIdx: i}
				} else if fmtCode == 0 && col.ensureStrViews(c.rows) {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: i}
				} else {
					return nil, specs, false, false
				}
			default:
				return nil, specs, false, false
			}
		default:
			return nil, specs, false, false
		}
	}
	var err error
	wb, err = query.SharedExprJIT().CompileWire(specs[:width])
	return wb, specs, anyNulls, err == nil && wb != nil
}

func (c *directColumnarCache) wireBinaryNeedBytes(
	wb *exprjit.CompiledWireBinary, specs []exprjit.WireColSpec, lo, hi int, selIdx []uint32,
) (needBytes int, maxRowBytes int, ok bool) {
	useSel := len(selIdx) > 0
	nRows := hi - lo
	if useSel {
		nRows = len(selIdx)
	}
	if nRows <= 0 {
		return 0, 0, true
	}
	if wb.Plan().FixedWidthOnly() {
		maxRow := int(wb.Plan().MaxRowBytes())
		if nRows > math.MaxInt/maxRow {
			return 0, 0, false
		}
		return nRows * maxRow, maxRow, true
	}
	hasStrView := false
	staticMax := uint64(7)
	for _, sp := range specs {
		switch sp.Kind {
		case exprjit.WireColInt64, exprjit.WireColFloat64, exprjit.WireColTimestamp64:
			staticMax += 12
		case exprjit.WireColInt4:
			staticMax += 8
		case exprjit.WireColInt2:
			staticMax += 6
		case exprjit.WireColBool, exprjit.WireColBoolText:
			staticMax += 5
		case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
			staticMax += 20
		case exprjit.WireColInt64Text:
			staticMax += 24
		case exprjit.WireColStrView16:
			hasStrView = true
		}
	}
	if !hasStrView {
		if staticMax > uint64(pgDirectMaxDataRowBytes) || nRows > math.MaxInt/int(staticMax) {
			return 0, 0, false
		}
		return nRows * int(staticMax), int(staticMax), true
	}
	total := uint64(0)
	maxRow := uint64(0)
	for k := range nRows {
		r := lo + k
		if useSel {
			r = int(selIdx[k])
			if r < 0 || r >= c.rows {
				return 0, 0, false
			}
		}
		rowBytes := uint64(7)
		for i := range specs {
			col := c.outCol(i)
			if col.isNull(r) {
				rowBytes += 4
				continue
			}
			switch specs[i].Kind {
			case exprjit.WireColInt64, exprjit.WireColFloat64, exprjit.WireColTimestamp64:
				rowBytes += 12
			case exprjit.WireColInt4:
				rowBytes += 8
			case exprjit.WireColInt2:
				rowBytes += 6
			case exprjit.WireColBool, exprjit.WireColBoolText:
				rowBytes += 5
			case exprjit.WireColInt64Text:
				rowBytes += 24
			case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
				rowBytes += 20
			case exprjit.WireColStrView16:
				sLen := uint64(col.strViews[r].Len)
				if sLen > math.MaxUint32-4 || rowBytes > uint64(math.MaxUint32)-(4+sLen) {
					return 0, 0, false
				}
				rowBytes += 4 + sLen
			}
		}
		if rowBytes > maxRow {
			maxRow = rowBytes
		}
		if rowBytes > uint64(math.MaxInt)-total {
			return 0, 0, false
		}
		total += rowBytes
	}
	return int(total), int(maxRow), true
}

func (c *directColumnarCache) tryEncodeWireBinary(
	dst []byte, start, lo, hi int, selIdx []uint32, oids []int32, formats []int16, maxBytes int,
) ([]byte, int64, bool) {
	wb, specs, anyNulls, ok := c.wireBinaryMeta(oids, formats)
	if !ok {
		return dst[:start], 0, false
	}
	if len(selIdx) == 0 && anyNulls && (lo&63) != 0 {
		return dst[:start], 0, false
	}
	needBytes, maxSingle, okSz := c.wireBinaryNeedBytes(wb, specs[:len(oids)], lo, hi, selIdx)
	if !okSz || maxSingle > pgDirectMaxDataRowBytes {
		return dst[:start], 0, false
	}
	return c.encodeWireBinaryWithMeta(dst, start, lo, hi, selIdx, wb, specs[:len(oids)], anyNulls, needBytes, maxBytes)
}

func (c *directColumnarCache) encodeWireBinaryWithMeta(
	dst []byte, start, lo, hi int, selIdx []uint32,
	wb *exprjit.CompiledWireBinary, specs []exprjit.WireColSpec, anyNulls bool, needBytes, maxBytes int,
) ([]byte, int64, bool) {
	useSel := len(selIdx) > 0
	var nRows int
	if useSel {
		nRows = len(selIdx)
	} else {
		if anyNulls && (lo&63) != 0 {
			return dst[:start], 0, false
		}
		nRows = hi - lo
	}
	if maxBytes > 0 && needBytes > maxBytes {
		return dst[:start], 0, false
	}
	out := dst[:start]
	if cap(out)-start < needBytes {
		next := make([]byte, start, max(cap(out)*2, start+needBytes))
		copy(next, out)
		out = next
	}
	in := wireBinaryInputPool.Get()
	defer wireBinaryInputPool.Put(in)
	in.Out = out[start : start+needBytes]
	rowLo, rowHi, nw := lo, hi, lo>>6
	if useSel {
		rowLo, rowHi, nw = 0, c.rows, 0
		in.RowCount, in.SelIndices = c.rows, selIdx
	} else {
		in.RowCount = nRows
	}
	for i := range specs {
		col := c.outCol(i)
		switch specs[i].Kind {
		case exprjit.WireColFloat64:
			in.F64Cols[i] = col.floats[rowLo:rowHi]
		case exprjit.WireColBool, exprjit.WireColBoolText:
			if !col.ensureBoolInts(c.rows) {
				return dst[:start], 0, false
			}
			in.Cols[i] = col.boolInts[rowLo:rowHi]
		case exprjit.WireColTimestamp64:
			in.Cols[i] = col.tsMicros[rowLo:rowHi]
		case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
			in.Cols[i] = col.uuidHi[rowLo:rowHi]
			in.UUIDLoCols[i] = col.uuidLo[rowLo:rowHi]
		case exprjit.WireColStrView16:
			in.StrCols[i] = col.strViews[rowLo:rowHi]
			in.StrArenas[i] = col.strArena.Bytes()
		default:
			in.Cols[i] = col.ints[rowLo:rowHi]
		}
		if col.hasNulls {
			in.ColNulls[i] = col.nulls[nw:]
		}
	}
	written, err := wb.Emit(in)
	if err != nil {
		return dst[:start], 0, false
	}
	return out[:start+written], int64(nRows), true
}

func appendScaledInt64Exact(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	u := uint64(v)
	if v < 0 {
		u = 0 - u
		dst = append(dst, '-')
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], u, 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for range scale - len(s) {
			dst = append(dst, '0')
		}
		return append(dst, s...)
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	return append(dst, s[split:]...)
}

func appendPGDirectDecimal(dst []byte, v int64, scale int8, oid int32, format int16) ([]byte, bool) {
	if format != 0 || oid != pgDirectOIDNumeric {
		return dst, false
	}
	var buf [48]byte
	return pgv3enc.AppendBytes(dst, appendScaledInt64Exact(buf[:0], v, int(scale))), true
}

func (c *directColumnarCache) appendRow(dst []byte, row int, oids []int32, formats []int16) ([]byte, bool) {
	width := len(oids)
	out, rowStart := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		col := c.outCol(i)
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
		case columnbatch.TypeDecimal:
			out, ok = appendPGDirectDecimal(out, col.ints[row], col.scale, oids[i], fmtCode)
		case columnbatch.TypeFloat64:
			out, ok = appendPGDirectFloat64(out, col.floats[row], oids[i], fmtCode)
		case columnbatch.TypeBool:
			out, ok = appendPGDirectBool(out, col.boolVal(row), oids[i], fmtCode)
		case columnbatch.TypeBytes:
			if col.tsBuilt.Load() && col.tsOK && (oids[i] == pgDirectOIDTimestamptz || oids[i] == pgDirectOIDTimestamp) && col.tsKind != typedDate {
				out, ok = appendPGDirectTemporalMicros(out, col.tsMicros[row], oids[i], fmtCode)
			} else {
				off, ln := col.byteOff[row], col.byteLen[row]
				out, ok = appendPGDirectColumnarBytes(out, col.arena[off:off+ln], oids[i], fmtCode)
			}
		case columnbatch.TypeDynamic:
			off, ln := col.byteOff[row], col.byteLen[row]
			out, ok = appendPGDirectJSONRaw(out, col.arena[off:off+ln], oids[i], fmtCode)
		}
		if !ok {
			return dst, false
		}
	}
	return pgv3enc.FinishDataRow(out, rowStart), true
}

func (c *directColumnarCache) allInt8TextMeta(oids []int32, formats []int16) (int, bool) {
	width := len(oids)
	if !c.allInt8NoNull || len(c.projOverride) != 0 || width == 0 || width > 8 || len(formats) > 1 || (len(formats) == 1 && formats[0] != 0) {
		return 0, false
	}
	for i := range width {
		if oids[i] != pgDirectOIDInt8 {
			return 0, false
		}
	}
	return 7 + width*24, true
}

func (c *directColumnarCache) appendInt8TextRow(dst []byte, row, width, rowMax int) []byte {
	if cap(dst)-len(dst) < rowMax {
		next := make([]byte, len(dst), max(cap(dst)*2, len(dst)+rowMax))
		copy(next, dst)
		dst = next
	}
	pos := len(dst)
	buf := dst[:pos+rowMax]
	buf[pos] = 'D'
	binary.BigEndian.PutUint16(buf[pos+5:pos+7], uint16(width))
	cur := pos + 7
	for i := range width {
		cur = writeDirectInt64TextAt(buf, cur, c.cols[c.projPos[i]].ints[row])
	}
	binary.BigEndian.PutUint32(buf[pos+1:pos+5], uint32(cur-pos-1))
	return buf[:cur]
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
	limit := maxBytes
	if singleRow {
		limit = maxBytes + 1
	}
	if !desc && nRows >= 4 {
		if out, rows, ok := c.tryEncodeWireBinary(dst, start, lo, hi, nil, oids, formats, limit); ok {
			return out, rows, true
		}
	}

	// Zero-overhead fast path: non-null BIGINT columns with uniform text format.
	if rowMax, okText := c.allInt8TextMeta(oids, formats); okText {
		if !desc && width == 3 && cap(dst)-start >= nRows*rowMax && nRows*rowMax <= maxBytes {
			buf := dst[:start+nRows*rowMax]
			pos := start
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
		out := dst[:start]
		for k := range nRows {
			row := lo + k
			if desc {
				row = hi - 1 - k
			}
			out = c.appendInt8TextRow(out, row, width, rowMax)
			if len(out)-start > limit {
				return dst[:start], 0, false
			}
		}
		return out, int64(nRows), true
	}

	out := dst
	for k := range nRows {
		row := lo + k
		if desc {
			row = hi - 1 - k
		}
		var ok bool
		if out, ok = c.appendRow(out, row, oids, formats); !ok {
			return dst[:start], 0, false
		}
		if len(out)-start > limit {
			return dst[:start], 0, false
		}
	}
	return out, int64(nRows), true
}

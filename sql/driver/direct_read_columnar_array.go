package driver

import (
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

type arrayElemKind uint8

const (
	arrElemNone arrayElemKind = iota
	arrElemAuto
	arrElemEmpty
	arrElemText
	arrElemInt
	arrElemUUID
)

type arrayPredOp uint8

const (
	arrPredOverlap arrayPredOp = iota
	arrPredContains
	arrPredAnyEq
	arrPredAllNe
)

const (
	arrayMaskModeMaxDistinct = 64
	arrayMaxSidecarEntries   = 64
	arrayMaxSidecarBytes     = 64 << 20 // 64 MiB global budget
	arrayMaxDenseBitmapBytes = 32 << 20 // 32 MiB cap for per-column inverted bitmaps
	maxStrProbeLits          = 16384
)

type arrayUUIDKey struct {
	hi int64
	lo int64
}

type arrayColSidecar struct {
	gen         uint64
	rows        int
	elemKind    arrayElemKind
	byteSize    int64
	rowNulls    []uint64 // bit r = 1 iff row r is SQL NULL
	hasNullElem []uint64 // bit r = 1 iff row r is non-NULL array containing NULL element
	maskMode    bool
	numDistinct int
	dictStr     map[string]uint32
	dictInt     map[int64]uint32
	dictUUID    map[arrayUUIDKey]uint32
	masks       []int64    // mask mode: per-row uint64 bitmask of present elements
	words       int        // bitmap mode: len of each inverted row bitmap
	bitmaps     [][]uint64 // bitmap mode: code -> row bitmap
	bitmapArena []uint64   // backing storage for bitmaps
}

type arraySidecarKey struct {
	table   *durable.Table
	colPhys int
}

type arraySidecarEntry struct {
	val  *arrayColSidecar
	tick uint64
}

var (
	arraySidecarMu     sync.Mutex
	arraySidecarCache  = make(map[arraySidecarKey]*arraySidecarEntry)
	arraySidecarBytes  int64
	arraySidecarTick   uint64
	sharedArrayBufMu   sync.RWMutex
	sharedArrayRowIdx  []int64
	sharedArrayZeroI64 []int64
	sharedArrayAllOnes []uint64
)

func getSharedArrayRowIdx(n int) []int64 {
	sharedArrayBufMu.RLock()
	if len(sharedArrayRowIdx) >= n {
		out := sharedArrayRowIdx[:n]
		sharedArrayBufMu.RUnlock()
		return out
	}
	sharedArrayBufMu.RUnlock()
	sharedArrayBufMu.Lock()
	defer sharedArrayBufMu.Unlock()
	if len(sharedArrayRowIdx) < n {
		grow := max(n, len(sharedArrayRowIdx)*2)
		if grow < 256 {
			grow = 256
		}
		buf := make([]int64, grow)
		for i := range buf {
			buf[i] = int64(i)
		}
		sharedArrayRowIdx = buf
	}
	return sharedArrayRowIdx[:n]
}

func getSharedArrayZeroI64(n int) []int64 {
	sharedArrayBufMu.RLock()
	if len(sharedArrayZeroI64) >= n {
		out := sharedArrayZeroI64[:n]
		sharedArrayBufMu.RUnlock()
		return out
	}
	sharedArrayBufMu.RUnlock()
	sharedArrayBufMu.Lock()
	defer sharedArrayBufMu.Unlock()
	if len(sharedArrayZeroI64) < n {
		grow := max(n, len(sharedArrayZeroI64)*2)
		if grow < 256 {
			grow = 256
		}
		sharedArrayZeroI64 = make([]int64, grow)
	}
	return sharedArrayZeroI64[:n]
}

func getSharedArrayAllOnes(words int) []uint64 {
	sharedArrayBufMu.RLock()
	if len(sharedArrayAllOnes) >= words {
		out := sharedArrayAllOnes[:words]
		sharedArrayBufMu.RUnlock()
		return out
	}
	sharedArrayBufMu.RUnlock()
	sharedArrayBufMu.Lock()
	defer sharedArrayBufMu.Unlock()
	if len(sharedArrayAllOnes) < words {
		grow := max(words, len(sharedArrayAllOnes)*2)
		if grow < 64 {
			grow = 64
		}
		buf := make([]uint64, grow)
		for i := range buf {
			buf[i] = ^uint64(0)
		}
		sharedArrayAllOnes = buf
	}
	return sharedArrayAllOnes[:words]
}

func lookupArraySidecar(table *durable.Table, colPhys int, gen uint64, rows int) *arrayColSidecar {
	key := arraySidecarKey{table: table, colPhys: colPhys}
	arraySidecarMu.Lock()
	defer arraySidecarMu.Unlock()
	ent := arraySidecarCache[key]
	if ent == nil || ent.val.gen != gen || ent.val.rows != rows {
		return nil
	}
	arraySidecarTick++
	ent.tick = arraySidecarTick
	return ent.val
}

func storeArraySidecar(table *durable.Table, colPhys int, sc *arrayColSidecar) {
	if sc == nil || sc.byteSize > arrayMaxSidecarBytes {
		return
	}
	key := arraySidecarKey{table: table, colPhys: colPhys}
	arraySidecarMu.Lock()
	defer arraySidecarMu.Unlock()
	if old := arraySidecarCache[key]; old != nil {
		arraySidecarBytes -= old.val.byteSize
		delete(arraySidecarCache, key)
	}
	for len(arraySidecarCache) >= arrayMaxSidecarEntries ||
		(len(arraySidecarCache) > 0 && arraySidecarBytes+sc.byteSize > arrayMaxSidecarBytes) {
		var victimKey arraySidecarKey
		var victimTick uint64
		first := true
		for k, e := range arraySidecarCache {
			if first || e.tick < victimTick {
				victimKey = k
				victimTick = e.tick
				first = false
			}
		}
		if victim := arraySidecarCache[victimKey]; victim != nil {
			arraySidecarBytes -= victim.val.byteSize
		}
		delete(arraySidecarCache, victimKey)
	}
	arraySidecarTick++
	arraySidecarCache[key] = &arraySidecarEntry{val: sc, tick: arraySidecarTick}
	arraySidecarBytes += sc.byteSize
}

func classifyArraySQLType(sqlType string) arrayElemKind {
	s := strings.TrimSpace(sqlType)
	if s == "" {
		return arrElemNone
	}
	up := strings.ToUpper(s)
	switch {
	case strings.HasSuffix(up, "[]"):
		up = strings.TrimSpace(up[:len(up)-2])
	case strings.HasSuffix(up, " ARRAY"):
		up = strings.TrimSpace(up[:len(up)-6])
	default:
		return arrElemNone
	}
	if up == "" || strings.HasSuffix(up, "]") || strings.HasSuffix(up, " ARRAY") {
		return arrElemNone
	}
	if idx := strings.IndexByte(up, '('); idx >= 0 {
		up = strings.TrimSpace(up[:idx])
	}
	switch up {
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "BPCHAR":
		return arrElemText
	case "INT", "INT2", "INT4", "INT8", "INTEGER", "SMALLINT", "BIGINT":
		return arrElemInt
	case "UUID":
		return arrElemUUID
	default:
		return arrElemNone
	}
}

func columnarArrayKinds(meta *tableMeta, cSchema *query.ColumnarSchema) []arrayElemKind {
	if meta == nil || meta.Schema == nil || cSchema == nil || len(cSchema.Columns) == 0 {
		return nil
	}
	var kinds []arrayElemKind
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if len(f.Path) < 2 || f.Path[0] != '/' {
			continue
		}
		if f.SQLType == "JSON" || f.SQLType == "JSONB" || isVectorSQLType(f.SQLType) {
			continue
		}
		if store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaArray {
			continue
		}
		ek := arrElemAuto
		if f.SQLType != "" {
			ek = classifyArraySQLType(f.SQLType)
			if ek == arrElemNone {
				continue
			}
		}
		idx := cSchema.IndexOf(f.Path[1:])
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeDynamic {
			continue
		}
		if kinds == nil {
			kinds = make([]arrayElemKind, len(cSchema.Columns))
		}
		kinds[idx] = ek
	}
	return kinds
}

type durableArrayBind struct {
	colPhys      int
	elemKind     arrayElemKind
	op           arrayPredOp
	maskMode     bool
	hasNullSlot  bool
	exprSlot     uint8 // maskMode: mask col; bitmapMode: rowIdx col
	nullElemSlot uint8 // valid iff hasNullSlot
	bitsetSlot   uint8 // valid iff !maskMode
	paramSlot    uint8 // maskMode: qMask (or qBit for ANY/ALL)
	expectSlot   uint8 // maskMode + Contains: expected masked value
	argIdx       int   // >= 0 for param, -1 for literal
	litRaw       string
	litInt       int64
	litIsInt     bool
	sidecar      *arrayColSidecar
	bitsBuf      []uint64
	tmpStr       []string
	tmpInt       []int64
	tmpUUID      []arrayUUIDKey
	tmpCodes     []uint32
}

type durableStrProbeSet struct {
	slot       uint8
	argIdx     int // >= 0 for = ANY($1) / != ALL($1), -1 for literal IN list
	tbl        exprjit.StrProbeTable
	cacheArena []byte
	cacheOffs  []uint32
	tmpStrs    []string
}

type durableScanWhereExt struct {
	table       *durable.Table
	arrayKinds  []arrayElemKind
	jsonbCols   []bool
	arrays      []durableArrayBind
	arraySlots  []int // exprCol slots owned by arrays (skipped by bindDurableInputColsTyped)
	strProbes   []durableStrProbeSet
	nextBitset  int
	usesStrView bool
}

func newDurableWhereExt(table *durable.Table, meta *tableMeta, cSchema *query.ColumnarSchema) *durableScanWhereExt {
	if table == nil {
		return nil
	}
	return &durableScanWhereExt{
		table:      table,
		arrayKinds: columnarArrayKinds(meta, cSchema),
		jsonbCols:  columnarJSONBCols(meta, cSchema),
	}
}

func durableWhereExtForSelect(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt) *durableScanWhereExt {
	if s == nil || s.conn == nil || s.conn.db == nil || sel == nil || len(sel.From) == 0 {
		return nil
	}
	t := s.conn.db.tables.get(sel.From[0].Name)
	if t == nil {
		return nil
	}
	return newDurableWhereExt(t.collection, t.meta, cSchema)
}

func (b *durableWhereBuilder) extValid() bool {
	return b.ext == nil || !(b.ext.usesStrView && len(b.nodes) > exprjit.MaxOps-3)
}

func (b *durableWhereBuilder) topBitsetSlotsUsed() int {
	n := 0
	for i := range b.bounds {
		if m := b.bounds[i].jsonb; m != nil && m.mode == jsonbModeBitmap {
			n++
		}
	}
	if b.ext != nil {
		n += b.ext.nextBitset
	}
	return n
}

func (b *durableWhereBuilder) allocTopBitsetSlot() (uint8, bool) {
	top := b.topBitsetSlotsUsed()
	if len(b.bitsets)+top >= exprjit.MaxBitsets {
		return 0, false
	}
	return uint8(exprjit.MaxBitsets - 1 - top), true
}

func (b *durableWhereBuilder) extArrays() []durableArrayBind {
	if b.ext == nil {
		return nil
	}
	return b.ext.arrays
}

func (b *durableWhereBuilder) extStrProbes() []durableStrProbeSet {
	if b.ext == nil {
		return nil
	}
	return b.ext.strProbes
}

func remapWhereArrayCols(whereExprPhys, scanCols []int) []int {
	out := make([]int, len(whereExprPhys))
	for i, p := range whereExprPhys {
		if p < 0 {
			out[i] = -1
		} else {
			out[i] = slices.Index(scanCols, p)
		}
	}
	return out
}

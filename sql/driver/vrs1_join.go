package driver

import (
	"bytes"
	"cmp"
	"context"
	sqldriver "database/sql/driver"
	"io"
	"math"
	"math/bits"
	"slices"
	"sync"
	"weak"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	vrs1JoinMaxTables          = 4
	vrs1JoinMaxDenseSpan       = 1 << 20 // 4 MiB max per dense PK int32 lookup table
	vrs1JoinMaxDenseFactor     = 4
	vrs1JoinMaxCollapseDimRows = 262144
	vrs1JoinDimCacheMaxEntries = 64
	vrs1JoinHashMul            = uint64(0x9e3779b97f4a7c15)
	vrs1AdaptivePilotRows      = 512
	vrs1SemiFilterMinDimRows   = 64
)

var vrs1AdaptiveMorselPool = sync.Pool{
	New: func() any { return &query.AdaptiveMorselScratch{} },
}

type vrs1JoinTableSpec struct {
	tableName string
	joinLeft  int // table index in [0, i) for i >= 1; -1 for driving table 0
	leftCol   int // column ordinal in tables[joinLeft]
	rightCol  int // column ordinal in tables[i]
}

type vrs1JoinPred struct {
	tbl  int
	pred vrs1Pred
}

type vrs1JoinAggOutput struct {
	agg     sqlast.AggKind // AggNone means the GROUP BY key
	tbl     int            // table index; -1 for COUNT(*)
	col     int            // column ordinal; -1 for COUNT(*)
	colKind durable.TypedColumnKind
	isTime  bool
}

type vrs1JoinPlan struct {
	numTables  int
	tables     [vrs1JoinMaxTables]vrs1JoinTableSpec
	outHeaders []string

	preds       []vrs1JoinPred
	hasDimParam bool

	hasGroupBy  bool
	groupTbl    int
	groupCol    int
	groupKind   durable.TypedColumnKind
	groupIsTime bool

	aggOutputs []vrs1JoinAggOutput

	hasOrder        bool
	orderOutputOrd  int
	orderDesc       bool
	orderNullsFirst bool

	hasLimit bool
	limitOp  sqlast.Operand

	collapseEligible bool // fact(0) -> dim1(1) -> optional dims(2..), all aggs on fact or COUNT(*), static dim preds
}

type stmtVRS1JoinCache struct {
	metas    [vrs1JoinMaxTables]*tableMeta
	schemas  [vrs1JoinMaxTables]*durable.TypedTupleSchema
	pkCols   [vrs1JoinMaxTables]int
	colNames [vrs1JoinMaxTables][]string
	plan     vrs1JoinPlan
	eligible bool

	// Single-goroutine stmt-local cache of immutable dimension lookup tables,
	// optional fact projected columns, and optional snowflake collapse mapping.
	// Verified by pointer equality on the immutable *durable.TableVRS1Index handles.
	dimTables    [vrs1JoinMaxTables]*vrs1DimTable
	collapse     *vrs1CollapsedDims
	collapseIdxs [vrs1JoinMaxTables]*durable.TableVRS1Index
}

type vrs1FactColCache struct {
	owner   *durable.TableVRS1Index
	buildMu sync.Mutex
	colMu   sync.RWMutex
	cols    []vrs1CachedDimCol

	liveMu sync.Mutex
	live   []vrs1LiveCol
}

// vrs1LiveCol is a base column followed by the overlay's rows. Views of it
// share one backing array that only grows, so a new overlay costs its new rows.
type vrs1LiveCol struct {
	col   int
	epoch uint32
	rows  int // overlay rows appended
	view  *vrs1ColBuf
}

// liveCol is getCol for a table with changes: overlay row r is at row
// owner.RowCount+r.
func (fc *vrs1FactColCache) liveCol(delta *durable.VRS1DeltaOverlay, col int, kind durable.TypedColumnKind) (*vrs1ColBuf, error) {
	base, err := fc.getCol(col, kind)
	if err != nil || delta == nil {
		return base, err
	}
	fc.liveMu.Lock()
	defer fc.liveMu.Unlock()
	idx := -1
	for i := range fc.live {
		if fc.live[i].col != col {
			continue
		}
		if fc.live[i].epoch == delta.Epoch {
			idx = i
			break
		}
		if fc.live[i].epoch < delta.Epoch {
			fc.live = slices.Delete(fc.live, i, i+1)
			break
		}
		// This reader holds an overlay from before a renumbering.
		return extendVRS1Col(base, delta, fc.owner.RowCount, 0, col), nil
	}
	if idx < 0 {
		idx = len(fc.live)
		fc.live = append(fc.live, vrs1LiveCol{col: col, epoch: delta.Epoch, view: base})
	}
	lc := &fc.live[idx]
	if delta.RowCount > lc.rows {
		lc.view = extendVRS1Col(lc.view, delta, fc.owner.RowCount, lc.rows, col)
		lc.rows = delta.RowCount
	}
	return lc.view, nil
}

// extendVRS1Col appends overlay rows from onward to a view that ends there.
func extendVRS1Col(view *vrs1ColBuf, delta *durable.VRS1DeltaOverlay, baseRows, from, col int) *vrs1ColBuf {
	next := *view
	switch view.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		next.ints = append(next.ints, delta.Ints[col][from:delta.RowCount]...)
	case durable.TypedColFloat64:
		next.floats = append(next.floats, delta.Floats[col][from:delta.RowCount]...)
	case durable.TypedColBool:
		next.bools = append(next.bools, delta.Bools[col][from:delta.RowCount]...)
	case durable.TypedColText:
		next.tSpans = append(next.tSpans, delta.Texts[col][from:delta.RowCount]...)
	}
	// Two rows can share a byte of the NULL bitmap, so readers of the older
	// view keep theirs.
	hasNulls := len(view.nulls) != 0
	for r := from; r < delta.RowCount && !hasNulls; r++ {
		hasNulls = delta.IsNull(col, r)
	}
	if hasNulls {
		next.nulls = make([]byte, (baseRows+delta.RowCount+7)>>3)
		copy(next.nulls, view.nulls)
		for r := from; r < delta.RowCount; r++ {
			if delta.IsNull(col, r) {
				row := baseRows + r
				next.nulls[row>>3] |= 1 << (uint(row) & 7)
			}
		}
	}
	return &next
}

func (fc *vrs1FactColCache) getCol(col int, kind durable.TypedColumnKind) (*vrs1ColBuf, error) {
	fc.colMu.RLock()
	for i := range fc.cols {
		if fc.cols[i].col == col {
			cb := &fc.cols[i].buf
			fc.colMu.RUnlock()
			return cb, nil
		}
	}
	fc.colMu.RUnlock()

	fc.buildMu.Lock()
	defer fc.buildMu.Unlock()
	fc.colMu.RLock()
	for i := range fc.cols {
		if fc.cols[i].col == col {
			cb := &fc.cols[i].buf
			fc.colMu.RUnlock()
			return cb, nil
		}
	}
	fc.colMu.RUnlock()

	var buf vrs1ColBuf
	buf.kind = kind
	var sc storeio.VRT1StripeScratch
	var err error
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		buf.ints, buf.nulls, err = fc.owner.ProjectInt64ColumnInto(nil, nil, col)
	case durable.TypedColFloat64:
		buf.floats, buf.nulls, err = fc.owner.ProjectFloat64ColumnInto(nil, nil, col, &sc)
	case durable.TypedColBool:
		buf.bools, buf.nulls, err = fc.owner.ProjectBoolColumnInto(nil, nil, col)
	case durable.TypedColText:
		buf.tBytes, buf.tSpans, buf.nulls, err = fc.owner.ProjectTextColumnInto(nil, nil, nil, col, &sc)
	default:
		return nil, durable.ErrTableVRS1Schema
	}
	if err != nil {
		return nil, err
	}

	fc.colMu.Lock()
	defer fc.colMu.Unlock()
	for i := range fc.cols {
		if fc.cols[i].col == col {
			return &fc.cols[i].buf, nil
		}
	}
	fc.cols = append(fc.cols, vrs1CachedDimCol{col: col, buf: buf})
	return &fc.cols[len(fc.cols)-1].buf, nil
}

// getColTry returns a cached column buffer without blocking if another
// goroutine is currently decoding a cold column into fc. Returns ok=false on
// lock contention so concurrent PointPK readers can serve directly from raw
// storage instead of stalling on buildMu.
func (fc *vrs1FactColCache) getColTry(col int, kind durable.TypedColumnKind) (*vrs1ColBuf, bool, error) {
	fc.colMu.RLock()
	for i := range fc.cols {
		if fc.cols[i].col == col {
			cb := &fc.cols[i].buf
			fc.colMu.RUnlock()
			return cb, true, nil
		}
	}
	fc.colMu.RUnlock()

	if !fc.buildMu.TryLock() {
		return nil, false, nil
	}
	defer fc.buildMu.Unlock()
	fc.colMu.RLock()
	for i := range fc.cols {
		if fc.cols[i].col == col {
			cb := &fc.cols[i].buf
			fc.colMu.RUnlock()
			return cb, true, nil
		}
	}
	fc.colMu.RUnlock()

	var buf vrs1ColBuf
	buf.kind = kind
	var sc storeio.VRT1StripeScratch
	var err error
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		buf.ints, buf.nulls, err = fc.owner.ProjectInt64ColumnInto(nil, nil, col)
	case durable.TypedColFloat64:
		buf.floats, buf.nulls, err = fc.owner.ProjectFloat64ColumnInto(nil, nil, col, &sc)
	case durable.TypedColBool:
		buf.bools, buf.nulls, err = fc.owner.ProjectBoolColumnInto(nil, nil, col)
	case durable.TypedColText:
		buf.tBytes, buf.tSpans, buf.nulls, err = fc.owner.ProjectTextColumnInto(nil, nil, nil, col, &sc)
	default:
		return nil, false, durable.ErrTableVRS1Schema
	}
	if err != nil {
		return nil, false, err
	}

	fc.colMu.Lock()
	defer fc.colMu.Unlock()
	for i := range fc.cols {
		if fc.cols[i].col == col {
			return &fc.cols[i].buf, true, nil
		}
	}
	fc.cols = append(fc.cols, vrs1CachedDimCol{col: col, buf: buf})
	return &fc.cols[len(fc.cols)-1].buf, true, nil
}

const vrs1JoinFactCacheMaxEntries = 16

type vrs1FactCacheKey struct {
	identity   durable.SnapshotIdentity
	schemaHash uint64
}

type vrs1FactCacheEntry struct {
	owner weak.Pointer[durable.TableVRS1Index]
	cache *vrs1FactColCache
}

var vrs1GlobalFactCache struct {
	mu      sync.RWMutex
	entries map[vrs1FactCacheKey]vrs1FactCacheEntry
}

func getOrBuildVRS1FactCache(idx *durable.TableVRS1Index) *vrs1FactColCache {
	key := vrs1FactCacheKey{identity: idx.Identity, schemaHash: idx.SchemaHash}
	vrs1GlobalFactCache.mu.RLock()
	if ent, ok := vrs1GlobalFactCache.entries[key]; ok && ent.owner.Value() == idx {
		fc := ent.cache
		vrs1GlobalFactCache.mu.RUnlock()
		return fc
	}
	vrs1GlobalFactCache.mu.RUnlock()

	fc := &vrs1FactColCache{owner: idx}
	vrs1GlobalFactCache.mu.Lock()
	if ent, ok := vrs1GlobalFactCache.entries[key]; ok && ent.owner.Value() == idx {
		existing := ent.cache
		vrs1GlobalFactCache.mu.Unlock()
		return existing
	}
	if vrs1GlobalFactCache.entries == nil {
		vrs1GlobalFactCache.entries = make(map[vrs1FactCacheKey]vrs1FactCacheEntry, 8)
	}
	if len(vrs1GlobalFactCache.entries) >= vrs1JoinFactCacheMaxEntries {
		for k, e := range vrs1GlobalFactCache.entries {
			if e.owner.Value() == nil {
				delete(vrs1GlobalFactCache.entries, k)
			}
		}
		if len(vrs1GlobalFactCache.entries) >= vrs1JoinFactCacheMaxEntries {
			for k := range vrs1GlobalFactCache.entries {
				delete(vrs1GlobalFactCache.entries, k)
				break
			}
		}
	}
	vrs1GlobalFactCache.entries[key] = vrs1FactCacheEntry{
		owner: weak.Make(idx),
		cache: fc,
	}
	vrs1GlobalFactCache.mu.Unlock()
	return fc
}

type vrs1DimHashSlot struct {
	key int64
	row int32 // -1 empty
}

type vrs1CachedDimCol struct {
	col int
	buf vrs1ColBuf
}

// vrs1DimTable is an immutable lookup structure built from a snapshot-pinned
// TableVRS1Index on a single unique non-NULL int64 join key column.
type vrs1DimTable struct {
	owner      *durable.TableVRS1Index
	identity   durable.SnapshotIdentity
	schemaHash uint64
	keyCol     int
	rowCount   int
	duplicate  bool

	isDense   bool
	minPK     int64
	dense     []int32 // row + 1, 0 = absent
	hashMask  uint64
	hashSlots []vrs1DimHashSlot
	semiBits  []uint64 // compact L1/L2 2-hash Bloom semi-filter for sparse hash dims
	semiMask  uint64

	columns *vrs1FactColCache

	// Rows changed since owner was built: base rows that no longer count, and
	// the keys of the rows that joined, numbered from rowCount.
	delta  *durable.VRS1DeltaOverlay
	joined []vrs1DimHashSlot
}

// withDelta returns dt with an overlay's rows. A key that two rows now share
// makes the result a duplicate, as it does in buildVRS1DimTable.
func (dt *vrs1DimTable) withDelta(delta *durable.VRS1DeltaOverlay) (*vrs1DimTable, error) {
	next := *dt
	next.delta = delta
	next.joined = nil
	if dt.duplicate {
		return &next, nil
	}
	keys, err := dt.columns.liveCol(delta, dt.keyCol, durable.TypedColInt64)
	if err != nil {
		return nil, err
	}
	size := 16
	for size < 2*delta.RowCount {
		size <<= 1
	}
	next.joined = make([]vrs1DimHashSlot, size)
	for i := range next.joined {
		next.joined[i].row = -1
	}
	for r := range delta.RowCount {
		row := dt.rowCount + r
		if delta.RowDead(r) || isColNull(keys, row) {
			continue
		}
		key := keys.ints[row]
		if next.probe(key) >= 0 {
			next.duplicate = true
			return &next, nil
		}
		pos := next.joinedSlot(key)
		next.joined[pos] = vrs1DimHashSlot{key: key, row: int32(row)}
	}
	return &next, nil
}

// joinedSlot returns key's slot, or the empty slot where it belongs.
func (dt *vrs1DimTable) joinedSlot(key int64) uint64 {
	mask := uint64(len(dt.joined) - 1)
	pos := (uint64(key) * vrs1JoinHashMul >> 32) & mask
	for dt.joined[pos].row >= 0 && dt.joined[pos].key != key {
		pos = (pos + 1) & mask
	}
	return pos
}

// current turns the row probeBase found for fk into the row fk has now.
func (dt *vrs1DimTable) current(fk int64, row int) int {
	if row >= 0 && !dt.delta.BaseDead(row) {
		return row
	}
	if len(dt.joined) == 0 {
		return -1
	}
	return int(dt.joined[dt.joinedSlot(fk)].row)
}

func (dt *vrs1DimTable) probe(fk int64) int {
	row := dt.probeBase(fk)
	if dt.delta != nil {
		row = dt.current(fk, row)
	}
	return row
}

func (dt *vrs1DimTable) probeBase(fk int64) int {
	if dt.isDense {
		off := uint64(fk) - uint64(dt.minPK)
		if off >= uint64(len(dt.dense)) {
			return -1
		}
		return int(dt.dense[off]) - 1
	}
	if len(dt.hashSlots) == 0 {
		return -1
	}
	mask := dt.hashMask
	idx := (uint64(fk) * vrs1JoinHashMul) & mask
	for {
		s := dt.hashSlots[idx]
		if s.row < 0 {
			return -1
		}
		if s.key == fk {
			return int(s.row)
		}
		idx = (idx + 1) & mask
	}
}

func (dt *vrs1DimTable) getCol(col int, kind durable.TypedColumnKind) (*vrs1ColBuf, error) {
	return dt.columns.liveCol(dt.delta, col, kind)
}

type vrs1DimCacheKey struct {
	identity   durable.SnapshotIdentity
	schemaHash uint64
	keyCol     int
}

type vrs1DimCacheEntry struct {
	owner weak.Pointer[durable.TableVRS1Index]
	table *vrs1DimTable
}

var vrs1GlobalDimCache struct {
	mu      sync.RWMutex
	entries map[vrs1DimCacheKey]vrs1DimCacheEntry
}

func getOrBuildVRS1DimTable(idx *durable.TableVRS1Index, keyCol int) (*vrs1DimTable, error) {
	if idx == nil {
		return nil, durable.ErrTableVRS1Schema
	}
	key := vrs1DimCacheKey{
		identity:   idx.Identity,
		schemaHash: idx.SchemaHash,
		keyCol:     keyCol,
	}
	vrs1GlobalDimCache.mu.RLock()
	if ent, ok := vrs1GlobalDimCache.entries[key]; ok && ent.owner.Value() == idx {
		dt := ent.table
		vrs1GlobalDimCache.mu.RUnlock()
		return dt, nil
	}
	vrs1GlobalDimCache.mu.RUnlock()

	dt, err := buildVRS1DimTable(idx, keyCol)
	if err != nil {
		return nil, err
	}

	vrs1GlobalDimCache.mu.Lock()
	if vrs1GlobalDimCache.entries == nil {
		vrs1GlobalDimCache.entries = make(map[vrs1DimCacheKey]vrs1DimCacheEntry, 16)
	}
	if len(vrs1GlobalDimCache.entries) >= vrs1JoinDimCacheMaxEntries {
		for k, e := range vrs1GlobalDimCache.entries {
			if e.owner.Value() == nil {
				delete(vrs1GlobalDimCache.entries, k)
			}
		}
		if len(vrs1GlobalDimCache.entries) >= vrs1JoinDimCacheMaxEntries {
			for k := range vrs1GlobalDimCache.entries {
				delete(vrs1GlobalDimCache.entries, k)
				break
			}
		}
	}
	vrs1GlobalDimCache.entries[key] = vrs1DimCacheEntry{
		owner: weak.Make(idx),
		table: dt,
	}
	vrs1GlobalDimCache.mu.Unlock()
	return dt, nil
}

func buildVRS1DimTable(idx *durable.TableVRS1Index, keyCol int) (*vrs1DimTable, error) {
	keys, nulls, err := idx.ProjectInt64ColumnInto(nil, nil, keyCol)
	if err != nil {
		return nil, err
	}
	dt := &vrs1DimTable{
		owner:      idx,
		identity:   idx.Identity,
		schemaHash: idx.SchemaHash,
		keyCol:     keyCol,
		rowCount:   idx.RowCount,
		columns:    getOrBuildVRS1FactCache(idx),
	}
	if len(keys) == 0 {
		dt.isDense = true
		return dt, nil
	}

	hasNulls := len(nulls) != 0
	var minK, maxK int64
	nonNull := 0
	for r, k := range keys {
		if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
			continue
		}
		if nonNull == 0 {
			minK, maxK = k, k
		} else {
			if k < minK {
				minK = k
			}
			if k > maxK {
				maxK = k
			}
		}
		nonNull++
	}
	if nonNull == 0 {
		dt.isDense = true
		return dt, nil
	}

	// Check unsigned span to prevent signed overflow on negative/extreme keys.
	span := uint64(maxK) - uint64(minK)
	maxDense := uint64(nonNull) * vrs1JoinMaxDenseFactor
	if maxDense > vrs1JoinMaxDenseSpan {
		maxDense = vrs1JoinMaxDenseSpan
	}
	if span < maxDense && span+1 <= vrs1JoinMaxDenseSpan {
		denseLen := int(span + 1)
		dense := make([]int32, denseLen)
		for r, k := range keys {
			if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
				continue
			}
			off := int(uint64(k) - uint64(minK))
			if dense[off] != 0 {
				dt.duplicate = true
				return dt, nil
			}
			dense[off] = int32(r + 1)
		}
		dt.isDense = true
		dt.minPK = minK
		dt.dense = dense
		return dt, nil
	}

	capSlots := 16
	need := nonNull * 2
	for capSlots < need {
		capSlots <<= 1
	}
	slots := make([]vrs1DimHashSlot, capSlots)
	for i := range slots {
		slots[i].row = -1
	}
	var semiBits []uint64
	var semiMask uint64
	if nonNull >= vrs1SemiFilterMinDimRows {
		// 8 bits/key => nonNull/8 uint64 words (power of two); 3 bits per key
		// inside a single 64-bit word yields ~3.1% FP with 1 memory load.
		needWords := uint64(max(nonNull/8, 1))
		pow2Words := uint64(1) << uint(bits.Len64(needWords-1))
		semiBits = make([]uint64, pow2Words)
		semiMask = pow2Words - 1
	}
	mask := uint64(capSlots - 1)
	for r, k := range keys {
		if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
			continue
		}
		pos := (uint64(k) * vrs1JoinHashMul) & mask
		for slots[pos].row >= 0 {
			if slots[pos].key == k {
				dt.duplicate = true
				return dt, nil
			}
			pos = (pos + 1) & mask
		}
		slots[pos] = vrs1DimHashSlot{key: k, row: int32(r)}
		if len(semiBits) != 0 {
			h := uint64(k) * vrs1JoinHashMul
			semiBits[(h>>32)&semiMask] |= (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
		}
	}
	dt.hashMask = mask
	dt.hashSlots = slots
	dt.semiBits = semiBits
	dt.semiMask = semiMask
	return dt, nil
}

// vrs1CollapsedDims precomputes dim1 -> groupID across chained dimensions
// (tables[1..numTables-1]) so the driving fact loop collapses multi-hop joins,
// dimension filters, and group-key hashing into one array lookup per fact row.
type vrs1CollapsedDims struct {
	d1IsDense    bool
	d1MinPK      int64
	denseToGroup []int32 // indexed by fk - d1MinPK; -1 means miss/filtered
	dim1ToGroup  []int32 // indexed by dim1 row; -1 means miss/filtered

	numGroups int
	groupKeys []vrs1GroupKey
	textArena []byte
}

func buildVRS1CollapsedDims(plan *vrs1JoinPlan, dimTables [vrs1JoinMaxTables]*vrs1DimTable, dimIdxs [vrs1JoinMaxTables]*durable.TableVRS1Index) (*vrs1CollapsedDims, bool, error) {
	for t := 1; t < plan.numTables; t++ {
		if dimTables[t].delta != nil {
			return nil, false, nil
		}
	}
	d1 := dimTables[1]
	if d1 == nil || !d1.isDense || d1.rowCount > vrs1JoinMaxCollapseDimRows {
		return nil, false, nil
	}
	// Verify every dimension table 2..n-1 joins onto an earlier dim table (>= 1),
	// not back onto fact (0).
	for t := 2; t < plan.numTables; t++ {
		if plan.tables[t].joinLeft < 1 {
			return nil, false, nil
		}
	}

	// Preload FK, predicate, and group columns for dimensions 1..n-1.
	var fkCols [vrs1JoinMaxTables]*vrs1ColBuf
	for t := 2; t < plan.numTables; t++ {
		src := plan.tables[t].joinLeft
		col := plan.tables[t].leftCol
		cb, err := dimTables[src].getCol(col, durable.TypedColInt64)
		if err != nil {
			return nil, false, err
		}
		fkCols[t] = cb
	}
	var dimPreds [vrs1JoinMaxTables][]vrs1BoundPred
	var dimPredCols [vrs1JoinMaxTables][]vrs1ColBuf
	alwaysNone := false
	for _, jp := range plan.preds {
		if jp.tbl == 0 {
			continue
		}
		bp, ok, none := bindStaticVRS1Pred(jp.pred)
		if !ok {
			return nil, false, nil
		}
		if none {
			alwaysNone = true
			continue
		}
		cb, err := dimTables[jp.tbl].getCol(bp.col, bp.kind)
		if err != nil {
			return nil, false, err
		}
		dimPreds[jp.tbl] = append(dimPreds[jp.tbl], bp)
		dimPredCols[jp.tbl] = append(dimPredCols[jp.tbl], *cb)
	}

	grpCol, err := dimTables[plan.groupTbl].getCol(plan.groupCol, plan.groupKind)
	if err != nil {
		return nil, false, err
	}

	dim1ToGroup := make([]int32, d1.rowCount)
	for i := range dim1ToGroup {
		dim1ToGroup[i] = -1
	}

	cd := &vrs1CollapsedDims{
		dim1ToGroup: dim1ToGroup,
	}
	if alwaysNone {
		if d1.isDense {
			cd.d1IsDense = true
			cd.d1MinPK = d1.minPK
			cd.denseToGroup = make([]int32, len(d1.dense))
			for i := range cd.denseToGroup {
				cd.denseToGroup[i] = -1
			}
		}
		return cd, true, nil
	}

	var gtbl vrs1JoinGroupTable
	gtbl.reset(plan.groupKind)
	var rows [vrs1JoinMaxTables]int
	for r1 := 0; r1 < d1.rowCount; r1++ {
		rows[1] = r1
		if !matchColPreds(dimPreds[1], dimPredCols[1], r1) {
			continue
		}
		ok := true
		for t := 2; t < plan.numTables; t++ {
			fkBuf := fkCols[t]
			pr := rows[plan.tables[t].joinLeft]
			if isColNull(fkBuf, pr) {
				ok = false
				break
			}
			dr := dimTables[t].probe(fkBuf.ints[pr])
			if dr < 0 || !matchColPreds(dimPreds[t], dimPredCols[t], dr) {
				ok = false
				break
			}
			rows[t] = dr
		}
		if !ok {
			continue
		}
		gr := rows[plan.groupTbl]
		gi := gtbl.ensureFromCol(grpCol, gr, plan.groupKind)
		dim1ToGroup[r1] = int32(gi)
	}

	cd.numGroups = gtbl.numGroups
	cd.groupKeys = make([]vrs1GroupKey, gtbl.numGroups)
	copy(cd.groupKeys, gtbl.keys[:gtbl.numGroups])
	if len(gtbl.textArena) > 0 {
		cd.textArena = make([]byte, len(gtbl.textArena))
		copy(cd.textArena, gtbl.textArena)
	}
	if d1.isDense {
		cd.d1IsDense = true
		cd.d1MinPK = d1.minPK
		denseToGroup := make([]int32, len(d1.dense))
		for off, enc := range d1.dense {
			if enc == 0 {
				denseToGroup[off] = -1
			} else {
				denseToGroup[off] = dim1ToGroup[int(enc)-1]
			}
		}
		cd.denseToGroup = denseToGroup
	}
	_ = dimIdxs
	return cd, true, nil
}

func isColNull(cb *vrs1ColBuf, row int) bool {
	return len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
}

func matchColPreds(preds []vrs1BoundPred, cols []vrs1ColBuf, row int) bool {
	for i := range preds {
		if !evalColPred(&preds[i], &cols[i], row) {
			return false
		}
	}
	return true
}

func evalColPred(bp *vrs1BoundPred, cb *vrs1ColBuf, row int) bool {
	isNull := isColNull(cb, row)
	if bp.exprKind == sqlast.ExprIsNull {
		if bp.negated {
			return !isNull
		}
		return isNull
	}
	if isNull {
		return false
	}
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := cb.ints[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.i1
			case sqlast.OpNe:
				return v != bp.i1
			case sqlast.OpLt:
				return v < bp.i1
			case sqlast.OpLe:
				return v <= bp.i1
			case sqlast.OpGt:
				return v > bp.i1
			case sqlast.OpGe:
				return v >= bp.i1
			}
		case sqlast.ExprBetween:
			in := v >= bp.i1 && v <= bp.i2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.iList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColFloat64:
		v := cb.floats[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.f1
			case sqlast.OpNe:
				return v != bp.f1
			case sqlast.OpLt:
				return v < bp.f1
			case sqlast.OpLe:
				return v <= bp.f1
			case sqlast.OpGt:
				return v > bp.f1
			case sqlast.OpGe:
				return v >= bp.f1
			}
		case sqlast.ExprBetween:
			in := v >= bp.f1 && v <= bp.f2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.fList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColBool:
		v := cb.bools[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			if bp.op == sqlast.OpEq {
				return v == bp.b1
			}
			return v != bp.b1
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.bList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColText:
		raw := byteview.String(cb.tSpans[row])
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return raw == bp.s1
			case sqlast.OpNe:
				return raw != bp.s1
			case sqlast.OpLt:
				return raw < bp.s1
			case sqlast.OpLe:
				return raw <= bp.s1
			case sqlast.OpGt:
				return raw > bp.s1
			case sqlast.OpGe:
				return raw >= bp.s1
			}
		case sqlast.ExprBetween:
			in := raw >= bp.s1 && raw <= bp.s2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.sList {
				if raw == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	}
	return false
}

func bindStaticVRS1Pred(p vrs1Pred) (vrs1BoundPred, bool, bool) {
	return bindVRS1JoinPred(p, nil, nil)
}

func bindVRS1JoinPred(p vrs1Pred, args []any, scratch *vrs1JoinRows) (vrs1BoundPred, bool, bool) {
	bp := vrs1BoundPred{
		col: p.col, kind: p.kind, exprKind: p.exprKind, op: p.op, negated: p.negated,
	}
	switch p.exprKind {
	case sqlast.ExprIsNull:
		return bp, true, false
	case sqlast.ExprCompare:
		if vrs1OperandIsNull(p.val1, args) {
			bp.alwaysNone = true
			return bp, true, true
		}
		var ok bool
		switch p.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			bp.i1, ok = extractVRS1Int64Operand(p.val1, args)
		case durable.TypedColFloat64:
			bp.f1, ok = extractVRS1Float64Operand(p.val1, args)
		case durable.TypedColBool:
			bp.b1, ok = extractVRS1BoolOperand(p.val1, args)
		case durable.TypedColText:
			bp.s1, ok = extractVRS1TextOperand(p.val1, args)
		}
		return bp, ok, false
	case sqlast.ExprBetween:
		if vrs1OperandIsNull(p.val1, args) || vrs1OperandIsNull(p.val2, args) {
			bp.alwaysNone = true
			return bp, true, true
		}
		var ok1, ok2 bool
		switch p.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			bp.i1, ok1 = extractVRS1Int64Operand(p.val1, args)
			bp.i2, ok2 = extractVRS1Int64Operand(p.val2, args)
		case durable.TypedColFloat64:
			bp.f1, ok1 = extractVRS1Float64Operand(p.val1, args)
			bp.f2, ok2 = extractVRS1Float64Operand(p.val2, args)
		case durable.TypedColText:
			bp.s1, ok1 = extractVRS1TextOperand(p.val1, args)
			bp.s2, ok2 = extractVRS1TextOperand(p.val2, args)
		}
		return bp, ok1 && ok2, false
	case sqlast.ExprIn:
		hasNull := false
		switch p.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			var list []int64
			start := 0
			if scratch != nil {
				list = scratch.inI64
				start = len(list)
			}
			for _, op := range p.list {
				if vrs1OperandIsNull(op, args) {
					hasNull = true
					continue
				}
				v, ok := extractVRS1Int64Operand(op, args)
				if !ok {
					return bp, false, false
				}
				list = append(list, v)
			}
			if scratch != nil {
				scratch.inI64 = list
			}
			bp.iList = list[start:]
		case durable.TypedColFloat64:
			var list []float64
			start := 0
			if scratch != nil {
				list = scratch.inF64
				start = len(list)
			}
			for _, op := range p.list {
				if vrs1OperandIsNull(op, args) {
					hasNull = true
					continue
				}
				v, ok := extractVRS1Float64Operand(op, args)
				if !ok {
					return bp, false, false
				}
				list = append(list, v)
			}
			if scratch != nil {
				scratch.inF64 = list
			}
			bp.fList = list[start:]
		case durable.TypedColBool:
			var list []bool
			start := 0
			if scratch != nil {
				list = scratch.inBol
				start = len(list)
			}
			for _, op := range p.list {
				if vrs1OperandIsNull(op, args) {
					hasNull = true
					continue
				}
				v, ok := extractVRS1BoolOperand(op, args)
				if !ok {
					return bp, false, false
				}
				list = append(list, v)
			}
			if scratch != nil {
				scratch.inBol = list
			}
			bp.bList = list[start:]
		case durable.TypedColText:
			var list []string
			start := 0
			if scratch != nil {
				list = scratch.inStr
				start = len(list)
			}
			for _, op := range p.list {
				if vrs1OperandIsNull(op, args) {
					hasNull = true
					continue
				}
				v, ok := extractVRS1TextOperand(op, args)
				if !ok {
					return bp, false, false
				}
				list = append(list, v)
			}
			if scratch != nil {
				scratch.inStr = list
			}
			bp.sList = list[start:]
		}
		if p.negated && hasNull {
			bp.alwaysNone = true
			return bp, true, true
		}
		if !p.negated && len(bp.iList)+len(bp.fList)+len(bp.bList)+len(bp.sList) == 0 {
			bp.alwaysNone = true
			return bp, true, true
		}
		return bp, true, false
	}
	return bp, false, false
}

func vrs1PredHasParam(p vrs1Pred) bool {
	if p.val1.Kind == sqlast.OperandParam || p.val2.Kind == sqlast.OperandParam {
		return true
	}
	for _, op := range p.list {
		if op.Kind == sqlast.OperandParam {
			return true
		}
	}
	return false
}

func (s *stmt) matchVRS1JoinQuery(
	metas [vrs1JoinMaxTables]*tableMeta,
	schemas [vrs1JoinMaxTables]*durable.TypedTupleSchema,
	colNames [vrs1JoinMaxTables][]string,
	numTables int,
) (vrs1JoinPlan, bool) {
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return vrs1JoinPlan{}, false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Distinct || sel.DistinctGrouped ||
		sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) > 1 || sel.Offset != nil ||
		sel.Set != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return vrs1JoinPlan{}, false
	}
	if len(sel.Columns) == 0 || len(sel.GroupBy) > 1 || len(sel.From) != numTables || numTables < 2 || numTables > vrs1JoinMaxTables {
		return vrs1JoinPlan{}, false
	}

	plan := vrs1JoinPlan{
		numTables:      numTables,
		groupTbl:       -1,
		groupCol:       -1,
		orderOutputOrd: -1,
	}
	plan.tables[0] = vrs1JoinTableSpec{
		tableName: sel.From[0].Name,
		joinLeft:  -1,
		leftCol:   -1,
		rightCol:  -1,
	}
	for i := 1; i < numTables; i++ {
		fr := sel.From[i]
		if fr.Kind != sqlast.RelationTable || fr.Query != nil || fr.Join != sqlast.JoinInner {
			return vrs1JoinPlan{}, false
		}
		if fr.On == nil || fr.On.Residual || len(fr.On.Keys) != 1 {
			return vrs1JoinPlan{}, false
		}
		jk := fr.On.Keys[0]
		if jk.Left == nil || jk.Right == nil {
			return vrs1JoinPlan{}, false
		}
		leftSrc := jk.Left.Source
		rightSrc := jk.Right.Source
		if leftSrc < 0 || leftSrc >= i || rightSrc != i {
			return vrs1JoinPlan{}, false
		}
		leftCol, okL := vrs1FindColumn(colNames[leftSrc], jk.Left)
		rightCol, okR := vrs1FindColumn(colNames[rightSrc], jk.Right)
		if !okL || !okR {
			return vrs1JoinPlan{}, false
		}
		lk, errL := schemas[leftSrc].ColumnKind(leftCol)
		rk, errR := schemas[rightSrc].ColumnKind(rightCol)
		if errL != nil || errR != nil || lk != durable.TypedColInt64 || rk != durable.TypedColInt64 {
			return vrs1JoinPlan{}, false
		}
		if vrs1ColumnIsTemporal(metas[leftSrc], leftCol) || vrs1ColumnIsTemporal(metas[rightSrc], rightCol) {
			return vrs1JoinPlan{}, false
		}
		plan.tables[i] = vrs1JoinTableSpec{
			tableName: fr.Name,
			joinLeft:  leftSrc,
			leftCol:   leftCol,
			rightCol:  rightCol,
		}
	}

	// WHERE predicates (conjunctive AND across any joined table).
	if sel.Where != nil {
		addJoinPred := func(e *sqlast.Expr) bool {
			if e == nil || e.Path == nil || e.Path.Source < 0 || e.Path.Source >= numTables {
				return false
			}
			tblIdx := e.Path.Source
			compiled, ok := vrs1CompileOnePred(e, metas[tblIdx], schemas[tblIdx], colNames[tblIdx])
			if !ok {
				return false
			}
			if tblIdx > 0 && vrs1PredHasParam(compiled) {
				plan.hasDimParam = true
			}
			plan.preds = append(plan.preds, vrs1JoinPred{tbl: tblIdx, pred: compiled})
			return true
		}
		if sel.Where.Kind == sqlast.ExprAnd {
			if len(sel.Where.Kids) == 0 || len(sel.Where.Kids) > 32 {
				return vrs1JoinPlan{}, false
			}
			plan.preds = make([]vrs1JoinPred, 0, len(sel.Where.Kids))
			for _, e := range sel.Where.Kids {
				if !addJoinPred(e) {
					return vrs1JoinPlan{}, false
				}
			}
		} else {
			plan.preds = make([]vrs1JoinPred, 0, 1)
			if !addJoinPred(sel.Where) {
				return vrs1JoinPlan{}, false
			}
		}
	}

	if sel.Limit != nil {
		plan.hasLimit = true
		plan.limitOp = *sel.Limit
	}

	// GROUP BY.
	if len(sel.GroupBy) == 1 {
		gp := sel.GroupBy[0]
		if gp == nil || gp.Source < 0 || gp.Source >= numTables {
			return vrs1JoinPlan{}, false
		}
		gc, found := vrs1FindColumn(colNames[gp.Source], gp)
		if !found {
			return vrs1JoinPlan{}, false
		}
		gk, err := schemas[gp.Source].ColumnKind(gc)
		if err != nil {
			return vrs1JoinPlan{}, false
		}
		plan.hasGroupBy = true
		plan.groupTbl = gp.Source
		plan.groupCol = gc
		plan.groupKind = gk
		plan.groupIsTime = vrs1ColumnIsTemporal(metas[gp.Source], gc)
	}

	// SELECT list (require aggregate/grouped query shape).
	hasAgg := plan.hasGroupBy
	allAggsOnFact := true
	plan.aggOutputs = make([]vrs1JoinAggOutput, len(sel.Columns))
	for i, rc := range sel.Columns {
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return vrs1JoinPlan{}, false
		}
		if rc.Agg == sqlast.AggNone {
			if !plan.hasGroupBy || rc.Path == nil || rc.Path.Source != plan.groupTbl {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[plan.groupTbl], rc.Path)
			if !found || col != plan.groupCol {
				return vrs1JoinPlan{}, false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{
				agg:     sqlast.AggNone,
				tbl:     plan.groupTbl,
				col:     col,
				colKind: plan.groupKind,
				isTime:  plan.groupIsTime,
			}
			continue
		}
		hasAgg = true
		switch rc.Agg {
		case sqlast.AggCount:
			if rc.Path == nil {
				plan.aggOutputs[i] = vrs1JoinAggOutput{agg: sqlast.AggCount, tbl: -1, col: -1}
				continue
			}
			if rc.Path.Source < 0 || rc.Path.Source >= numTables {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[rc.Path.Source], rc.Path)
			if !found {
				return vrs1JoinPlan{}, false
			}
			kind, err := schemas[rc.Path.Source].ColumnKind(col)
			if err != nil {
				return vrs1JoinPlan{}, false
			}
			if rc.Path.Source != 0 {
				allAggsOnFact = false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{agg: sqlast.AggCount, tbl: rc.Path.Source, col: col, colKind: kind}
		case sqlast.AggSum, sqlast.AggAvg:
			if rc.Path == nil || rc.Path.Source < 0 || rc.Path.Source >= numTables {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[rc.Path.Source], rc.Path)
			if !found {
				return vrs1JoinPlan{}, false
			}
			kind, err := schemas[rc.Path.Source].ColumnKind(col)
			if err != nil || (kind != durable.TypedColInt64 && kind != durable.TypedColFloat64) {
				return vrs1JoinPlan{}, false
			}
			if rc.Path.Source != 0 {
				allAggsOnFact = false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{agg: rc.Agg, tbl: rc.Path.Source, col: col, colKind: kind}
		case sqlast.AggMin, sqlast.AggMax:
			if rc.Path == nil || rc.Path.Source < 0 || rc.Path.Source >= numTables {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[rc.Path.Source], rc.Path)
			if !found || vrs1ColumnIsTemporal(metas[rc.Path.Source], col) {
				return vrs1JoinPlan{}, false
			}
			kind, err := schemas[rc.Path.Source].ColumnKind(col)
			if err != nil {
				return vrs1JoinPlan{}, false
			}
			if rc.Path.Source != 0 {
				allAggsOnFact = false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{agg: rc.Agg, tbl: rc.Path.Source, col: col, colKind: kind}
		default:
			return vrs1JoinPlan{}, false
		}
	}
	if !hasAgg {
		return vrs1JoinPlan{}, false
	}

	plan.outHeaders = s.query.Columns()
	if len(plan.outHeaders) != len(plan.aggOutputs) {
		return vrs1JoinPlan{}, false
	}

	// ORDER BY.
	if len(sel.OrderBy) == 1 {
		if !plan.hasGroupBy {
			return vrs1JoinPlan{}, false
		}
		term := sel.OrderBy[0]
		if term.Scalar != nil {
			return vrs1JoinPlan{}, false
		}
		ord := -1
		if term.Output > 0 {
			if term.Output > len(plan.aggOutputs) {
				return vrs1JoinPlan{}, false
			}
			ord = term.Output - 1
		} else {
			if term.Path == nil || term.Path.Source != plan.groupTbl {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[plan.groupTbl], term.Path)
			if !found || col != plan.groupCol {
				return vrs1JoinPlan{}, false
			}
			for i, ao := range plan.aggOutputs {
				if ao.agg == sqlast.AggNone {
					ord = i
					break
				}
			}
			if ord < 0 {
				return vrs1JoinPlan{}, false
			}
		}
		if plan.aggOutputs[ord].agg == sqlast.AggNone && plan.groupIsTime {
			return vrs1JoinPlan{}, false
		}
		plan.hasOrder = true
		plan.orderOutputOrd = ord
		plan.orderDesc = term.Desc
		plan.orderNullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
	}

	// Check snowflake collapse eligibility:
	// GROUP BY on a dim table (>= 1), every agg on fact (0) or COUNT(*),
	// no parameterized dim predicates, and all dims 2..n-1 chain onto dims >= 1.
	collapseOK := plan.hasGroupBy && plan.groupTbl >= 1 && allAggsOnFact && !plan.hasDimParam
	if collapseOK {
		for t := 2; t < numTables; t++ {
			if plan.tables[t].joinLeft < 1 {
				collapseOK = false
				break
			}
		}
	}
	plan.collapseEligible = collapseOK
	return plan, true
}

func (s *stmt) tryExecVRS1JoinQuery(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.query == nil || s.conn == nil || s.conn.db == nil || s.conn.pointRead != nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.clock.depth != 0 ||
		s.mutationCTE || s.mutation != nil || s.explain || s.referencesGraph ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.views != nil || s.conn.exec.Options.Graph != nil ||
		(s.conn.db.wasmFuncs != nil && s.conn.db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return nil, false, nil
	}
	sel := s.tree.Select
	numTables := len(sel.From)
	if numTables < 2 || numTables > vrs1JoinMaxTables {
		return nil, false, nil
	}
	for i := 0; i < numTables; i++ {
		if sel.From[i].Kind != sqlast.RelationTable || sel.From[i].Query != nil {
			return nil, false, nil
		}
		if i > 0 && sel.From[i].Join != sqlast.JoinInner {
			return nil, false, nil
		}
	}

	c := s.conn
	var cols [vrs1JoinMaxTables]*durable.Table
	var metas [vrs1JoinMaxTables]*tableMeta
	var idxs [vrs1JoinMaxTables]*durable.TableVRS1Index
	var deltas [vrs1JoinMaxTables]*durable.VRS1DeltaOverlay
	var needBuild [vrs1JoinMaxTables]bool
	anyBig := false
	anyMissing := false

	c.db.mu.RLock()
	for i := 0; i < numTables; i++ {
		t := c.db.tables[sel.From[i].Name]
		if t == nil || t.collection == nil || t.meta == nil || t.meta.isUnpopulatedMatView() || t.meta.isMaterializedView() {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		cols[i] = t.collection
		metas[i] = t.meta
		var live bool
		idxs[i], deltas[i], live = t.collection.AttachedVRS1LiveWithDelta()
		if t.collection.Len() >= vrs1AutoBuildMinRows {
			anyBig = true
		}
		if !live {
			if !c.copiesColumns(t.meta) {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
			needBuild[i] = true
			anyMissing = true
		}
	}
	c.db.mu.RUnlock()

	if anyMissing && !anyBig {
		return nil, false, nil
	}

	jc := s.vrs1JoinCache
	metaMatch := jc != nil && jc.plan.numTables == numTables
	if metaMatch {
		for i := 0; i < numTables; i++ {
			if jc.metas[i] != metas[i] {
				metaMatch = false
				break
			}
		}
	}
	if metaMatch {
		if !jc.eligible {
			return nil, false, nil
		}
	} else {
		var schemas [vrs1JoinMaxTables]*durable.TypedTupleSchema
		var pkCols [vrs1JoinMaxTables]int
		var colNames [vrs1JoinMaxTables][]string
		for i := 0; i < numTables; i++ {
			sc, pk, names, ok := compileTableVRS1Schema(metas[i])
			if !ok {
				s.vrs1JoinCache = &stmtVRS1JoinCache{metas: metas, eligible: false, plan: vrs1JoinPlan{numTables: numTables}}
				return nil, false, nil
			}
			schemas[i] = sc
			pkCols[i] = pk
			colNames[i] = names
		}
		plan, matched := s.matchVRS1JoinQuery(metas, schemas, colNames, numTables)
		if !matched {
			s.vrs1JoinCache = &stmtVRS1JoinCache{metas: metas, eligible: false, plan: vrs1JoinPlan{numTables: numTables}}
			return nil, false, nil
		}
		jc = &stmtVRS1JoinCache{
			metas:    metas,
			schemas:  schemas,
			pkCols:   pkCols,
			colNames: colNames,
			plan:     plan,
			eligible: true,
		}
		s.vrs1JoinCache = jc
	}

	// Identical validation & RBAC contract as queryRows.
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		clear(args)
		return nil, true, err
	}
	if err := c.usable(ctx); err != nil {
		clear(args)
		return nil, true, err
	}
	if c.open {
		clear(args)
		return nil, true, errCursorOpen()
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return nil, true, err
	}

	// Auto-build VRS1 for any missing joined table when at least one table qualifies.
	for i := 0; i < numTables; i++ {
		if !needBuild[i] {
			continue
		}
		var err error
		if idxs[i], deltas[i], err = cols[i].BuildVRS1(jc.schemas[i], jc.pkCols[i]); err != nil {
			return nil, false, nil
		}
	}

	plan := jc.plan
	var limit int64 = -1
	if plan.hasLimit {
		if vrs1OperandIsNull(plan.limitOp, args) {
			limit = -1
		} else {
			lv, ok := extractVRS1Int64Operand(plan.limitOp, args)
			if !ok || lv < 0 {
				return nil, false, nil
			}
			limit = lv
		}
	}

	// Acquire / validate immutable fact column cache & dimension lookup tables.
	fc := getOrBuildVRS1FactCache(idxs[0])
	var dimTables [vrs1JoinMaxTables]*vrs1DimTable
	for i := 1; i < numTables; i++ {
		dt := jc.dimTables[i]
		if dt == nil || dt.owner != idxs[i] || dt.keyCol != plan.tables[i].rightCol {
			built, err := getOrBuildVRS1DimTable(idxs[i], plan.tables[i].rightCol)
			if err != nil {
				return nil, false, nil
			}
			jc.dimTables[i] = built
			dt = built
		}
		if dt.delta != deltas[i] {
			if base, err := getOrBuildVRS1DimTable(idxs[i], plan.tables[i].rightCol); err != nil {
				return nil, false, nil
			} else if deltas[i] == nil {
				dt = base
			} else if dt, err = base.withDelta(deltas[i]); err != nil {
				return nil, false, nil
			}
			jc.dimTables[i] = dt
		}
		if dt.duplicate {
			// Non-unique dim key -> exact standard executor preserves multiplicity.
			return nil, false, nil
		}
		dimTables[i] = dt
	}

	r := vrs1JoinRowsPool.Get().(*vrs1JoinRows)
	r.reset(c, s, plan)
	r.factCache = fc
	if r.factDelta = deltas[0]; r.factDelta != nil {
		r.factDead = r.factDelta.AppendDead(r.factDeadBuf[:0], idxs[0].RowCount)
		if r.factDead != nil {
			r.factDeadBuf = r.factDead
		}
	}

	// Bind predicates using caller arguments.
	r.boundPreds = r.boundPreds[:0]
	r.inI64 = r.inI64[:0]
	r.inF64 = r.inF64[:0]
	r.inBol = r.inBol[:0]
	r.inStr = r.inStr[:0]
	alwaysNone := false
	for _, jp := range plan.preds {
		bp, ok, none := bindVRS1JoinPred(jp.pred, args, r)
		if !ok {
			r.releaseToPool()
			return nil, false, nil
		}
		if none {
			alwaysNone = true
		}
		r.boundPreds = append(r.boundPreds, vrs1BoundJoinPred{tbl: jp.tbl, pred: bp})
	}

	// Handle zero-row short-circuit cleanly.
	if alwaysNone || (plan.hasLimit && limit == 0) {
		clear(args)
		if !plan.hasGroupBy && !(plan.hasLimit && limit == 0) {
			r.allocSingleEmptyGroup()
		}
		r.finishOrder(limit)
		c.open = true
		return r, true, nil
	}

	handled := false
	if plan.collapseEligible {
		cd := jc.collapse
		cdOK := cd != nil
		for i := 1; i < numTables; i++ {
			cdOK = cdOK && deltas[i] == nil
		}
		if cdOK {
			for i := 1; i < numTables; i++ {
				if jc.collapseIdxs[i] != idxs[i] {
					cdOK = false
					break
				}
			}
		}
		if !cdOK {
			var builtOK bool
			cd, builtOK, err = buildVRS1CollapsedDims(&plan, dimTables, idxs)
			if err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
			if builtOK {
				jc.collapse = cd
				for i := 1; i < numTables; i++ {
					jc.collapseIdxs[i] = idxs[i]
				}
			} else {
				cd = nil
			}
		}
		if cd != nil {
			handled, err = r.execCollapsed(idxs[0], &plan, cd, limit)
		}
	}
	if !handled && err == nil {
		handled, err = r.execGeneral(idxs, dimTables, &plan, limit)
	}
	if err != nil || !handled {
		r.releaseToPool()
		return nil, false, nil
	}

	clear(args)
	c.open = true
	return r, true, nil
}

type vrs1BoundJoinPred struct {
	tbl  int
	pred vrs1BoundPred
}

var vrs1JoinRowsPool = sync.Pool{New: func() any { return new(vrs1JoinRows) }}

type vrs1JoinGroupTable struct {
	numGroups    int
	keys         []vrs1GroupKey
	textArena    []byte
	slots        []vrs1GroupSlot
	mask         uint64
	hasNullGroup bool
	nullGroupIdx int
	boolGroupIdx [2]int
}

func (g *vrs1JoinGroupTable) reset(keyKind durable.TypedColumnKind) {
	g.numGroups = 0
	g.keys = g.keys[:0]
	g.textArena = g.textArena[:0]
	g.hasNullGroup = false
	g.nullGroupIdx = -1
	g.boolGroupIdx = [2]int{-1, -1}
	if keyKind == durable.TypedColBool {
		return
	}
	if len(g.slots) == 0 {
		g.slots = make([]vrs1GroupSlot, vrs1MaxGroupInitSlots)
	}
	for i := range g.slots {
		g.slots[i].groupIdx = -1
	}
	g.mask = uint64(len(g.slots) - 1)
}

func (g *vrs1JoinGroupTable) allocKey(key vrs1GroupKey) int {
	gi := g.numGroups
	g.numGroups++
	g.keys = append(g.keys, key)
	return gi
}

func (g *vrs1JoinGroupTable) grow(keyKind durable.TypedColumnKind) {
	newCap := len(g.slots) * 2
	if newCap < vrs1MaxGroupInitSlots {
		newCap = vrs1MaxGroupInitSlots
	}
	if cap(g.slots) < newCap {
		g.slots = make([]vrs1GroupSlot, newCap)
	} else {
		g.slots = g.slots[:newCap]
	}
	for i := range g.slots {
		g.slots[i].groupIdx = -1
	}
	g.mask = uint64(newCap - 1)
	for gi := 0; gi < g.numGroups; gi++ {
		k := &g.keys[gi]
		if k.isNull {
			continue
		}
		var h uint64
		switch keyKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			h = uint64(k.i64) * vrs1JoinHashMul
		case durable.TypedColFloat64:
			f := k.f64
			if f == 0 {
				f = 0
			}
			h = math.Float64bits(f) * vrs1JoinHashMul
		case durable.TypedColText:
			h = vrs1HashBytes(g.textArena[k.tOff : k.tOff+k.tLen])
		}
		pos := h & g.mask
		for g.slots[pos].groupIdx >= 0 {
			pos = (pos + 1) & g.mask
		}
		g.slots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	}
}

func (g *vrs1JoinGroupTable) ensureFromCol(cb *vrs1ColBuf, row int, keyKind durable.TypedColumnKind) int {
	if isColNull(cb, row) {
		if g.hasNullGroup {
			return g.nullGroupIdx
		}
		gi := g.allocKey(vrs1GroupKey{isNull: true})
		g.hasNullGroup = true
		g.nullGroupIdx = gi
		return gi
	}
	if keyKind == durable.TypedColBool {
		idx := 0
		if cb.bools[row] {
			idx = 1
		}
		if gi := g.boolGroupIdx[idx]; gi >= 0 {
			return gi
		}
		gi := g.allocKey(vrs1GroupKey{bol: idx == 1})
		g.boolGroupIdx[idx] = gi
		return gi
	}
	var h uint64
	var key vrs1GroupKey
	var rawText []byte
	switch keyKind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := cb.ints[row]
		key.i64 = v
		h = uint64(v) * vrs1JoinHashMul
	case durable.TypedColFloat64:
		v := cb.floats[row]
		if v == 0 {
			v = 0
		}
		key.f64 = v
		h = math.Float64bits(v) * vrs1JoinHashMul
	case durable.TypedColText:
		rawText = cb.tSpans[row]
		h = vrs1HashBytes(rawText)
	}
	if (g.numGroups+1)*2 > len(g.slots) {
		g.grow(keyKind)
	}
	pos := h & g.mask
	for {
		sl := g.slots[pos]
		if sl.groupIdx < 0 {
			break
		}
		if sl.hash == h {
			gi := int(sl.groupIdx)
			ek := &g.keys[gi]
			match := false
			switch keyKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				match = ek.i64 == key.i64
			case durable.TypedColFloat64:
				match = ek.f64 == key.f64
			case durable.TypedColText:
				match = bytes.Equal(g.textArena[ek.tOff:ek.tOff+ek.tLen], rawText)
			}
			if match {
				return gi
			}
		}
		pos = (pos + 1) & g.mask
	}
	if keyKind == durable.TypedColText {
		key.tOff = uint32(len(g.textArena))
		key.tLen = uint32(len(rawText))
		g.textArena = append(g.textArena, rawText...)
	}
	gi := g.allocKey(key)
	g.slots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	return gi
}

type vrs1JoinRows struct {
	conn   *conn
	stmt   *stmt
	plan   vrs1JoinPlan
	cur    int
	end    int
	closed bool

	scratch    storeio.VRT1StripeScratch
	boundPreds []vrs1BoundJoinPred

	// Fact projected columns (borrowed from immutable vrs1FactColCache).
	factCache *vrs1FactColCache
	factCols  []vrs1ColBuf
	factMap   []int // col ordinal -> index in factCols

	// Changes to the fact table, and a bit per row that no longer counts.
	factDelta   *durable.VRS1DeltaOverlay
	factDead    []uint64
	factDeadBuf []uint64

	// IN-list reusable slices.
	inI64 []int64
	inF64 []float64
	inBol []bool
	inStr []string

	// Group & aggregate storage.
	numAggOutputs int
	numGroups     int
	collapsedMode bool
	fastSumMode   bool // flat L1-hot fastSums/fastCounts for 2-col (group, SUM/AVG/COUNT)
	collapseRef   *vrs1CollapsedDims
	gtbl          vrs1JoinGroupTable
	groupAggs     []vrs1AggAcc // flat [g*numAggOutputs + a]
	fastSums      []int64
	fastCounts    []int64
	groupHits     []int64
	aggTextArena  []byte // MIN/MAX text scratch for this execution
	groupOrder    []int

	// Adaptive morsel pilot telemetry (zero pointers, reset per run).
	adaptiveStrategy  query.AdaptiveMorselStrategy
	adaptivePilotRows uint64
	adaptivePilotHits uint64
	adaptiveObsSel    float64
	adaptiveFlipped   bool
}

func (r *vrs1JoinRows) reset(c *conn, s *stmt, plan vrs1JoinPlan) {
	r.conn = c
	r.stmt = s
	r.plan = plan
	r.cur = 0
	r.end = 0
	r.closed = false
	r.numAggOutputs = len(plan.aggOutputs)
	r.numGroups = 0
	r.collapsedMode = false
	r.fastSumMode = false
	r.collapseRef = nil
	r.factCache = nil
	r.factDelta, r.factDead = nil, nil
	r.factMap = r.factMap[:0]
	r.factCols = r.factCols[:0]
	r.aggTextArena = r.aggTextArena[:0]
	r.groupOrder = r.groupOrder[:0]
	r.groupAggs = r.groupAggs[:0]
	r.groupHits = r.groupHits[:0]
	r.adaptiveStrategy = query.StrategyOriginal
	r.adaptivePilotRows = 0
	r.adaptivePilotHits = 0
	r.adaptiveObsSel = 0
	r.adaptiveFlipped = false
}

func (r *vrs1JoinRows) releaseToPool() {
	r.closed = true
	if r.conn != nil {
		r.conn.open = false
	}
	r.conn = nil
	r.stmt = nil
	r.collapseRef = nil
	r.factCache = nil
	r.factDelta, r.factDead = nil, nil
	clear(r.factCols)
	vrs1JoinRowsPool.Put(r)
}

func (r *vrs1JoinRows) loadFactCol(idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind) (int, error) {
	for i, existing := range r.factMap {
		if existing == col {
			return i, nil
		}
	}
	cb, err := r.factCache.liveCol(r.factDelta, col, kind)
	if err != nil {
		return -1, err
	}
	slot := len(r.factMap)
	r.factCols = append(r.factCols, *cb)
	r.factMap = append(r.factMap, col)
	return slot, nil
}

func (r *vrs1JoinRows) allocSingleEmptyGroup() {
	r.numGroups = 1
	need := r.numAggOutputs
	if cap(r.groupAggs) < need {
		r.groupAggs = make([]vrs1AggAcc, need)
	} else {
		r.groupAggs = r.groupAggs[:need]
		clear(r.groupAggs)
	}
}

func (r *vrs1JoinRows) ensureAggSlot(gi int) {
	need := (gi + 1) * r.numAggOutputs
	if need <= len(r.groupAggs) {
		return
	}
	if cap(r.groupAggs) >= need {
		old := len(r.groupAggs)
		r.groupAggs = r.groupAggs[:need]
		clear(r.groupAggs[old:need])
		return
	}
	newCap := cap(r.groupAggs) * 2
	if newCap < need {
		newCap = need
	}
	if newCap < 16*r.numAggOutputs {
		newCap = 16 * r.numAggOutputs
	}
	grown := make([]vrs1AggAcc, need, newCap)
	copy(grown, r.groupAggs)
	r.groupAggs = grown
}

func (r *vrs1JoinRows) updateAgg(acc *vrs1AggAcc, ao vrs1JoinAggOutput, cb *vrs1ColBuf, row int) bool {
	if ao.agg == sqlast.AggCount {
		if ao.col < 0 || !isColNull(cb, row) {
			acc.count++
		}
		return true
	}
	if isColNull(cb, row) {
		return true
	}
	acc.count++
	switch ao.agg {
	case sqlast.AggSum, sqlast.AggAvg:
		if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
			v := cb.ints[row]
			if (acc.sumI64 > 0 && v > math.MaxInt64-acc.sumI64) || (acc.sumI64 < 0 && v < math.MinInt64-acc.sumI64) {
				return false // overflow -> exact fallback
			}
			acc.sumI64 += v
			acc.hasVal = true
		} else {
			acc.sumF64 += cb.floats[row]
			acc.hasVal = true
		}
	case sqlast.AggMin:
		switch ao.colKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v := cb.ints[row]
			if !acc.hasVal || v < acc.minI64 {
				acc.minI64 = v
				acc.hasVal = true
			}
		case durable.TypedColFloat64:
			v := cb.floats[row]
			if !acc.hasVal || v < acc.minF64 {
				acc.minF64 = v
				acc.hasVal = true
			}
		case durable.TypedColBool:
			v := cb.bools[row]
			if !acc.hasVal || (!v && acc.minBol) {
				acc.minBol = v
				acc.hasVal = true
			}
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if !acc.hasVal || bytes.Compare(raw, r.aggTextArena[acc.minOff:acc.minOff+acc.minLen]) < 0 {
				acc.minOff = uint32(len(r.aggTextArena))
				acc.minLen = uint32(len(raw))
				r.aggTextArena = append(r.aggTextArena, raw...)
				acc.hasVal = true
			}
		}
	case sqlast.AggMax:
		switch ao.colKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v := cb.ints[row]
			if !acc.hasVal || v > acc.maxI64 {
				acc.maxI64 = v
				acc.hasVal = true
			}
		case durable.TypedColFloat64:
			v := cb.floats[row]
			if !acc.hasVal || v > acc.maxF64 {
				acc.maxF64 = v
				acc.hasVal = true
			}
		case durable.TypedColBool:
			v := cb.bools[row]
			if !acc.hasVal || (v && !acc.maxBol) {
				acc.maxBol = v
				acc.hasVal = true
			}
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if !acc.hasVal || bytes.Compare(raw, r.aggTextArena[acc.maxOff:acc.maxOff+acc.maxLen]) > 0 {
				acc.maxOff = uint32(len(r.aggTextArena))
				acc.maxLen = uint32(len(raw))
				r.aggTextArena = append(r.aggTextArena, raw...)
				acc.hasVal = true
			}
		}
	}
	return true
}

func (r *vrs1JoinRows) execCollapsed(factIdx *durable.TableVRS1Index, plan *vrs1JoinPlan, cd *vrs1CollapsedDims, limit int64) (bool, error) {
	if cd.numGroups == 0 {
		r.collapsedMode = true
		r.collapseRef = cd
		r.numGroups = 0
		r.finishOrder(limit)
		return true, nil
	}

	fkSlot, err := r.loadFactCol(factIdx, plan.tables[1].leftCol, durable.TypedColInt64)
	if err != nil {
		return false, err
	}
	var factPreds []vrs1BoundPred
	var factPredSlots []int
	for i := range r.boundPreds {
		bp := &r.boundPreds[i]
		if bp.tbl != 0 {
			continue
		}
		slot, lerr := r.loadFactCol(factIdx, bp.pred.col, bp.pred.kind)
		if lerr != nil {
			return false, lerr
		}
		factPreds = append(factPreds, bp.pred)
		factPredSlots = append(factPredSlots, slot)
	}
	var aggSlots [8]int
	var aggSlotSlice []int
	if len(plan.aggOutputs) <= len(aggSlots) {
		aggSlotSlice = aggSlots[:len(plan.aggOutputs)]
	} else {
		aggSlotSlice = make([]int, len(plan.aggOutputs))
	}
	for i, ao := range plan.aggOutputs {
		if ao.agg == sqlast.AggNone || ao.col < 0 {
			aggSlotSlice[i] = -1
			continue
		}
		slot, lerr := r.loadFactCol(factIdx, ao.col, ao.colKind)
		if lerr != nil {
			return false, lerr
		}
		aggSlotSlice[i] = slot
	}

	G := cd.numGroups
	nOut := r.numAggOutputs
	if cap(r.groupHits) < G {
		r.groupHits = make([]int64, G)
	} else {
		r.groupHits = r.groupHits[:G]
		clear(r.groupHits)
	}

	r.collapsedMode = true
	r.collapseRef = cd
	r.numGroups = G

	fkBuf := &r.factCols[fkSlot]
	fkInts := fkBuf.ints
	fkNulls := fkBuf.nulls
	hasFKNulls := len(fkNulls) != 0
	rowCount := len(fkInts)
	groupHits := r.groupHits
	dead := r.factDead
	denseToGroup := cd.denseToGroup
	d1MinPK := cd.d1MinPK
	d1Span := uint64(len(denseToGroup))

	// L1-hot flat single-pass path when dense dim1 and no fact WHERE preds:
	// handles nullable FKs and nullable values inline with zero updateAgg dispatch.
	if cd.d1IsDense && len(factPreds) == 0 && nOut == 2 && plan.aggOutputs[0].agg == sqlast.AggNone {
		ao1 := plan.aggOutputs[1]
		if (ao1.agg == sqlast.AggSum || ao1.agg == sqlast.AggAvg) && ao1.colKind == durable.TypedColInt64 {
			vb := &r.factCols[aggSlotSlice[1]]
			vals := vb.ints
			vNulls := vb.nulls
			hasVNulls := len(vNulls) != 0
			if cap(r.fastSums) < G {
				r.fastSums = make([]int64, G)
			} else {
				r.fastSums = r.fastSums[:G]
				clear(r.fastSums)
			}
			if cap(r.fastCounts) < G {
				r.fastCounts = make([]int64, G)
			} else {
				r.fastCounts = r.fastCounts[:G]
				clear(r.fastCounts)
			}
			fastSums := r.fastSums
			fastCounts := r.fastCounts
			if !hasFKNulls && !hasVNulls {
				for row := 0; row < rowCount; row++ {
					if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
						continue
					}
					off := uint64(fkInts[row]) - uint64(d1MinPK)
					if off >= d1Span {
						continue
					}
					g := denseToGroup[off]
					if g < 0 {
						continue
					}
					v := vals[row]
					cur := fastSums[g]
					if (cur > 0 && v > math.MaxInt64-cur) || (cur < 0 && v < math.MinInt64-cur) {
						return false, nil
					}
					fastSums[g] = cur + v
					fastCounts[g]++
					groupHits[g]++
				}
			} else {
				for row := 0; row < rowCount; row++ {
					if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
						continue
					}
					if hasFKNulls && (fkNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						continue
					}
					off := uint64(fkInts[row]) - uint64(d1MinPK)
					if off >= d1Span {
						continue
					}
					g := denseToGroup[off]
					if g < 0 {
						continue
					}
					groupHits[g]++
					if hasVNulls && (vNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						continue
					}
					v := vals[row]
					cur := fastSums[g]
					if (cur > 0 && v > math.MaxInt64-cur) || (cur < 0 && v < math.MinInt64-cur) {
						return false, nil
					}
					fastSums[g] = cur + v
					fastCounts[g]++
				}
			}
			r.fastSumMode = true
			r.finishOrder(limit)
			return true, nil
		}
		if ao1.agg == sqlast.AggCount && ao1.col < 0 {
			for row := 0; row < rowCount; row++ {
				if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
					continue
				}
				if hasFKNulls && (fkNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					continue
				}
				off := uint64(fkInts[row]) - uint64(d1MinPK)
				if off >= d1Span {
					continue
				}
				g := denseToGroup[off]
				if g < 0 {
					continue
				}
				groupHits[g]++
			}
			r.fastSumMode = true
			r.finishOrder(limit)
			return true, nil
		}
	}

	needAgg := G * nOut
	if cap(r.groupAggs) < needAgg {
		r.groupAggs = make([]vrs1AggAcc, needAgg)
	} else {
		r.groupAggs = r.groupAggs[:needAgg]
		clear(r.groupAggs)
	}
	groupAggs := r.groupAggs

	// General collapsed fact loop (supports fact WHERE, NULL FKs, all aggs).
	for row := 0; row < rowCount; row++ {
		if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
			continue
		}
		if hasFKNulls && (fkNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			continue
		}
		if len(factPreds) != 0 {
			matched := true
			for pi := range factPreds {
				if !evalColPred(&factPreds[pi], &r.factCols[factPredSlots[pi]], row) {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
		}
		var g int32
		if cd.d1IsDense {
			off := uint64(fkInts[row]) - uint64(d1MinPK)
			if off >= d1Span {
				continue
			}
			g = denseToGroup[off]
		} else {
			return false, nil
		}
		if g < 0 {
			continue
		}
		groupHits[g]++
		base := int(g) * nOut
		for a, ao := range plan.aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			var cb *vrs1ColBuf
			if aggSlotSlice[a] >= 0 {
				cb = &r.factCols[aggSlotSlice[a]]
			}
			if !r.updateAgg(&groupAggs[base+a], ao, cb, row) {
				return false, nil
			}
		}
	}

	r.finishOrder(limit)
	return true, nil
}

func (r *vrs1JoinRows) execGeneral(
	idxs [vrs1JoinMaxTables]*durable.TableVRS1Index,
	dimTables [vrs1JoinMaxTables]*vrs1DimTable,
	plan *vrs1JoinPlan,
	limit int64,
) (bool, error) {
	return r.execGeneralWithMode(idxs, dimTables, plan, limit, true, query.StrategyOriginal)
}

func (r *vrs1JoinRows) execGeneralWithMode(
	idxs [vrs1JoinMaxTables]*durable.TableVRS1Index,
	dimTables [vrs1JoinMaxTables]*vrs1DimTable,
	plan *vrs1JoinPlan,
	limit int64,
	adaptive bool,
	fixedStrategy query.AdaptiveMorselStrategy,
) (bool, error) {
	if plan.hasGroupBy {
		r.gtbl.reset(plan.groupKind)
	} else {
		r.allocSingleEmptyGroup()
	}

	// Preload FK columns for every join stage.
	var factFKSlots [vrs1JoinMaxTables]int
	var dimFKCols [vrs1JoinMaxTables]*vrs1ColBuf
	for t := 1; t < plan.numTables; t++ {
		src := plan.tables[t].joinLeft
		col := plan.tables[t].leftCol
		if src == 0 {
			slot, err := r.loadFactCol(idxs[0], col, durable.TypedColInt64)
			if err != nil {
				return false, err
			}
			factFKSlots[t] = slot
		} else {
			cb, err := dimTables[src].getCol(col, durable.TypedColInt64)
			if err != nil {
				return false, err
			}
			dimFKCols[t] = cb
		}
	}

	// Preload predicate columns per table (stack-backed for common shapes).
	var predsByTbl [vrs1JoinMaxTables][]vrs1BoundPred
	var predsArr [vrs1JoinMaxTables][4]vrs1BoundPred
	var factPredSlots [vrs1JoinMaxTables][]int
	var factPredSlotsArr [4]int
	var dimPredCols [vrs1JoinMaxTables][]vrs1ColBuf
	var dimPredColsArr [vrs1JoinMaxTables][4]vrs1ColBuf
	for t := range vrs1JoinMaxTables {
		predsByTbl[t] = predsArr[t][:0]
		dimPredCols[t] = dimPredColsArr[t][:0]
	}
	factPredSlots[0] = factPredSlotsArr[:0]
	for i := range r.boundPreds {
		bp := &r.boundPreds[i]
		predsByTbl[bp.tbl] = append(predsByTbl[bp.tbl], bp.pred)
		if bp.tbl == 0 {
			slot, err := r.loadFactCol(idxs[0], bp.pred.col, bp.pred.kind)
			if err != nil {
				return false, err
			}
			factPredSlots[0] = append(factPredSlots[0], slot)
		} else {
			cb, err := dimTables[bp.tbl].getCol(bp.pred.col, bp.pred.kind)
			if err != nil {
				return false, err
			}
			dimPredCols[bp.tbl] = append(dimPredCols[bp.tbl], *cb)
		}
	}

	// Preload GROUP BY column.
	grpFactSlot := -1
	var grpDimCol *vrs1ColBuf
	if plan.hasGroupBy {
		if plan.groupTbl == 0 {
			slot, err := r.loadFactCol(idxs[0], plan.groupCol, plan.groupKind)
			if err != nil {
				return false, err
			}
			grpFactSlot = slot
		} else {
			cb, err := dimTables[plan.groupTbl].getCol(plan.groupCol, plan.groupKind)
			if err != nil {
				return false, err
			}
			grpDimCol = cb
		}
	}

	// Preload aggregate columns (stack-backed for <= 8 outputs).
	nOut := r.numAggOutputs
	var aggFactSlotsArr [8]int
	var aggDimColsArr [8]vrs1ColBuf
	var aggFactSlots []int
	var aggDimCols []vrs1ColBuf
	if nOut <= len(aggFactSlotsArr) {
		aggFactSlots = aggFactSlotsArr[:nOut]
		aggDimCols = aggDimColsArr[:nOut]
	} else {
		aggFactSlots = make([]int, nOut)
		aggDimCols = make([]vrs1ColBuf, nOut)
	}
	for i, ao := range plan.aggOutputs {
		aggFactSlots[i] = -1
		if ao.agg == sqlast.AggNone || ao.col < 0 {
			continue
		}
		if ao.tbl == 0 {
			slot, err := r.loadFactCol(idxs[0], ao.col, ao.colKind)
			if err != nil {
				return false, err
			}
			aggFactSlots[i] = slot
		} else {
			cb, err := dimTables[ao.tbl].getCol(ao.col, ao.colKind)
			if err != nil {
				return false, err
			}
			aggDimCols[i] = *cb
		}
	}

	factRows := idxs[0].RowCount
	if r.factDelta != nil {
		factRows += r.factDelta.RowCount
	}
	dead := r.factDead
	stage1Hash := plan.numTables >= 2 && plan.tables[1].joinLeft == 0 &&
		dimTables[1] != nil && !dimTables[1].isDense && len(dimTables[1].semiBits) != 0

	runRange := func(start, end int, useSemiFilter, countPilot bool) (probes, hits uint64, ok bool) {
		var rows [vrs1JoinMaxTables]int
		d1 := dimTables[1]
		var semiBits []uint64
		var semiMask uint64
		var d1Slots []vrs1DimHashSlot
		var d1Mask uint64
		if useSemiFilter && d1 != nil {
			semiBits = d1.semiBits
			semiMask = d1.semiMask
			d1Slots = d1.hashSlots
			d1Mask = d1.hashMask
		}
		hasSemi := len(semiBits) != 0
		if hasSemi && !countPilot && len(predsByTbl[0]) == 0 && plan.tables[1].joinLeft == 0 {
			fkBuf := &r.factCols[factFKSlots[1]]
			fkInts := fkBuf.ints
			fkNulls := fkBuf.nulls
			hasFKNulls := len(fkNulls) != 0
			for frow := start; frow < end; frow++ {
				if dead != nil && dead[frow>>6]&(1<<(uint(frow)&63)) != 0 {
					continue
				}
				if hasFKNulls && (fkNulls[frow>>3]&(1<<(uint(frow)&7))) != 0 {
					continue
				}
				fk := fkInts[frow]
				h := uint64(fk) * vrs1JoinHashMul
				pat := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
				if d1.delta == nil && semiBits[(h>>32)&semiMask]&pat != pat {
					continue
				}
				idx := h & d1Mask
				dr := -1
				for {
					s := d1Slots[idx]
					if s.row < 0 {
						break
					}
					if s.key == fk {
						dr = int(s.row)
						break
					}
					idx = (idx + 1) & d1Mask
				}
				if d1.delta != nil {
					dr = d1.current(fk, dr)
				}
				if dr < 0 {
					continue
				}
				if len(predsByTbl[1]) != 0 && !matchColPreds(predsByTbl[1], dimPredCols[1], dr) {
					continue
				}
				rows[0] = frow
				rows[1] = dr
				rowOK := true
				for t := 2; t < plan.numTables; t++ {
					src := plan.tables[t].joinLeft
					var buf *vrs1ColBuf
					if src == 0 {
						buf = &r.factCols[factFKSlots[t]]
					} else {
						buf = dimFKCols[t]
					}
					pr := rows[src]
					if isColNull(buf, pr) {
						rowOK = false
						break
					}
					tr := dimTables[t].probe(buf.ints[pr])
					if tr < 0 {
						rowOK = false
						break
					}
					if len(predsByTbl[t]) != 0 && !matchColPreds(predsByTbl[t], dimPredCols[t], tr) {
						rowOK = false
						break
					}
					rows[t] = tr
				}
				if !rowOK {
					continue
				}
				gi := 0
				if plan.hasGroupBy {
					var gcb *vrs1ColBuf
					if plan.groupTbl == 0 {
						gcb = &r.factCols[grpFactSlot]
					} else {
						gcb = grpDimCol
					}
					gi = r.gtbl.ensureFromCol(gcb, rows[plan.groupTbl], plan.groupKind)
					r.ensureAggSlot(gi)
				}
				base := gi * nOut
				for a, ao := range plan.aggOutputs {
					if ao.agg == sqlast.AggNone {
						continue
					}
					var cb *vrs1ColBuf
					var targetRow int
					if ao.col >= 0 {
						if ao.tbl == 0 {
							cb = &r.factCols[aggFactSlots[a]]
							targetRow = frow
						} else {
							cb = &aggDimCols[a]
							targetRow = rows[ao.tbl]
						}
					}
					if !r.updateAgg(&r.groupAggs[base+a], ao, cb, targetRow) {
						return probes, hits, false
					}
				}
			}
			return 0, 0, true
		}
		for frow := start; frow < end; frow++ {
			if dead != nil && dead[frow>>6]&(1<<(uint(frow)&63)) != 0 {
				continue
			}
			rows[0] = frow
			if len(predsByTbl[0]) != 0 {
				matched := true
				for pi := range predsByTbl[0] {
					if !evalColPred(&predsByTbl[0][pi], &r.factCols[factPredSlots[0][pi]], frow) {
						matched = false
						break
					}
				}
				if !matched {
					continue
				}
			}
			rowOK := true
			for t := 1; t < plan.numTables; t++ {
				src := plan.tables[t].joinLeft
				var fkBuf *vrs1ColBuf
				if src == 0 {
					fkBuf = &r.factCols[factFKSlots[t]]
				} else {
					fkBuf = dimFKCols[t]
				}
				pr := rows[src]
				if isColNull(fkBuf, pr) {
					rowOK = false
					break
				}
				var dr int
				if t == 1 && hasSemi {
					fk := fkBuf.ints[pr]
					h := uint64(fk) * vrs1JoinHashMul
					pat := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
					if d1.delta == nil && semiBits[(h>>32)&semiMask]&pat != pat {
						rowOK = false
						break
					}
					dr = d1.probe(fk)
				} else {
					if countPilot && t == 1 {
						probes++
					}
					dr = dimTables[t].probe(fkBuf.ints[pr])
					if countPilot && t == 1 && dr >= 0 {
						hits++
					}
				}
				if dr < 0 {
					rowOK = false
					break
				}
				if len(predsByTbl[t]) != 0 && !matchColPreds(predsByTbl[t], dimPredCols[t], dr) {
					rowOK = false
					break
				}
				rows[t] = dr
			}
			if !rowOK {
				continue
			}

			gi := 0
			if plan.hasGroupBy {
				var gcb *vrs1ColBuf
				if plan.groupTbl == 0 {
					gcb = &r.factCols[grpFactSlot]
				} else {
					gcb = grpDimCol
				}
				gi = r.gtbl.ensureFromCol(gcb, rows[plan.groupTbl], plan.groupKind)
				r.ensureAggSlot(gi)
			}
			base := gi * nOut
			for a, ao := range plan.aggOutputs {
				if ao.agg == sqlast.AggNone {
					continue
				}
				var cb *vrs1ColBuf
				var targetRow int
				if ao.col >= 0 {
					if ao.tbl == 0 {
						cb = &r.factCols[aggFactSlots[a]]
						targetRow = frow
					} else {
						cb = &aggDimCols[a]
						targetRow = rows[ao.tbl]
					}
				}
				if !r.updateAgg(&r.groupAggs[base+a], ao, cb, targetRow) {
					return probes, hits, false
				}
			}
		}
		return probes, hits, true
	}

	if adaptive && stage1Hash && factRows > vrs1AdaptivePilotRows {
		// 1. Run deterministic pilot morsel using direct hash probe (never re-scanned).
		pilotEnd := vrs1AdaptivePilotRows
		pilotProbes, pilotHits, ok := runRange(0, pilotEnd, false, true)
		if !ok {
			return false, nil
		}
		// 2. Closed-loop strategy decision via query.AdaptiveMorselExecutor.
		sc := vrs1AdaptiveMorselPool.Get().(*query.AdaptiveMorselScratch)
		sc.Reset()
		var ex query.AdaptiveMorselExecutor
		cfg := query.AdaptiveMorselConfig{
			PilotRows:            vrs1AdaptivePilotRows,
			EstLeftCard:          uint64(factRows),
			EstRightCard:         uint64(dimTables[1].rowCount),
			EstSelectivity:       0.50,
			SemiJoinSelThreshold: 0.05,
			MaxErrorRatio:        4.0,
		}
		strategy, obsSel, _ := ex.ChooseStrategy(cfg, pilotProbes, pilotHits, dimTables[1].rowCount)
		vrs1AdaptiveMorselPool.Put(sc)

		r.adaptiveStrategy = strategy
		r.adaptivePilotRows = pilotProbes
		r.adaptivePilotHits = pilotHits
		r.adaptiveObsSel = obsSel
		r.adaptiveFlipped = strategy == query.StrategySemiJoinBitset

		// 3. Execute remaining morsels without re-scanning pilot rows.
		useSemi := strategy == query.StrategySemiJoinBitset
		if _, _, ok := runRange(pilotEnd, factRows, useSemi, false); !ok {
			return false, nil
		}
	} else {
		useSemi := !adaptive && fixedStrategy == query.StrategySemiJoinBitset && stage1Hash
		if _, _, ok := runRange(0, factRows, useSemi, false); !ok {
			return false, nil
		}
		r.adaptiveStrategy = fixedStrategy
	}

	if plan.hasGroupBy {
		r.numGroups = r.gtbl.numGroups
	}
	r.finishOrder(limit)
	return true, nil
}

func (r *vrs1JoinRows) groupKeysAndArena() ([]vrs1GroupKey, []byte) {
	if r.collapsedMode && r.collapseRef != nil {
		return r.collapseRef.groupKeys, r.collapseRef.textArena
	}
	return r.gtbl.keys, r.gtbl.textArena
}

func (r *vrs1JoinRows) finishOrder(limit int64) {
	ord := r.groupOrder[:0]
	if r.collapsedMode {
		for g := 0; g < r.numGroups; g++ {
			if g < len(r.groupHits) && r.groupHits[g] > 0 {
				ord = append(ord, g)
			}
		}
	} else {
		for g := 0; g < r.numGroups; g++ {
			ord = append(ord, g)
		}
	}
	if r.plan.hasOrder && len(ord) > 1 {
		outOrd := r.plan.orderOutputOrd
		ao := r.plan.aggOutputs[outOrd]
		keys, keyArena := r.groupKeysAndArena()
		nOut := r.numAggOutputs
		desc := r.plan.orderDesc
		nullsFirst := r.plan.orderNullsFirst
		groupKind := r.plan.groupKind
		slices.SortFunc(ord, func(ga, gb int) int {
			c := r.compareOutput(ga, gb, outOrd, ao, groupKind, keys, keyArena, nOut, desc, nullsFirst)
			if c == 0 {
				return cmp.Compare(ga, gb)
			}
			return c
		})
	}
	if r.plan.hasLimit && limit >= 0 && int64(len(ord)) > limit {
		ord = ord[:int(limit)]
	}
	r.groupOrder = ord
	r.cur = 0
	r.end = len(ord)
}

func (r *vrs1JoinRows) compareOutput(
	ga, gb, outOrd int,
	ao vrs1JoinAggOutput,
	groupKind durable.TypedColumnKind,
	keys []vrs1GroupKey,
	keyArena []byte,
	nOut int,
	desc, nullsFirst bool,
) int {
	var aNull, bNull bool
	var c int
	if ao.agg == sqlast.AggNone {
		ka, kb := &keys[ga], &keys[gb]
		aNull, bNull = ka.isNull, kb.isNull
		if aNull || bNull {
			return cmpNulls(aNull, bNull, nullsFirst)
		}
		switch groupKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			c = cmp.Compare(ka.i64, kb.i64)
		case durable.TypedColFloat64:
			c = cmp.Compare(ka.f64, kb.f64)
		case durable.TypedColBool:
			c = cmpBool(ka.bol, kb.bol)
		case durable.TypedColText:
			c = bytes.Compare(keyArena[ka.tOff:ka.tOff+ka.tLen], keyArena[kb.tOff:kb.tOff+kb.tLen])
		}
	} else if r.fastSumMode {
		if ao.agg == sqlast.AggCount {
			c = cmp.Compare(r.groupHits[ga], r.groupHits[gb])
		} else {
			ca, cb := r.fastCounts[ga], r.fastCounts[gb]
			aNull, bNull = ca == 0, cb == 0
			if aNull || bNull {
				return cmpNulls(aNull, bNull, nullsFirst)
			}
			if ao.agg == sqlast.AggSum {
				c = cmp.Compare(r.fastSums[ga], r.fastSums[gb])
			} else {
				fa := float64(r.fastSums[ga]) / float64(ca)
				fb := float64(r.fastSums[gb]) / float64(cb)
				c = cmp.Compare(fa, fb)
			}
		}
	} else {
		aa, ab := &r.groupAggs[ga*nOut+outOrd], &r.groupAggs[gb*nOut+outOrd]
		if ao.agg == sqlast.AggCount {
			c = cmp.Compare(aa.count, ab.count)
		} else {
			aNull, bNull = !aa.hasVal, !ab.hasVal
			if aNull || bNull {
				return cmpNulls(aNull, bNull, nullsFirst)
			}
			switch ao.agg {
			case sqlast.AggSum:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					c = cmp.Compare(aa.sumI64, ab.sumI64)
				} else {
					c = cmp.Compare(aa.sumF64, ab.sumF64)
				}
			case sqlast.AggAvg:
				var fa, fb float64
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					fa = float64(aa.sumI64) / float64(aa.count)
					fb = float64(ab.sumI64) / float64(ab.count)
				} else {
					fa = aa.sumF64 / float64(aa.count)
					fb = ab.sumF64 / float64(ab.count)
				}
				c = cmp.Compare(fa, fb)
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					c = cmp.Compare(aa.minI64, ab.minI64)
				case durable.TypedColFloat64:
					c = cmp.Compare(aa.minF64, ab.minF64)
				case durable.TypedColBool:
					c = cmpBool(aa.minBol, ab.minBol)
				case durable.TypedColText:
					c = bytes.Compare(r.aggTextArena[aa.minOff:aa.minOff+aa.minLen], r.aggTextArena[ab.minOff:ab.minOff+ab.minLen])
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					c = cmp.Compare(aa.maxI64, ab.maxI64)
				case durable.TypedColFloat64:
					c = cmp.Compare(aa.maxF64, ab.maxF64)
				case durable.TypedColBool:
					c = cmpBool(aa.maxBol, ab.maxBol)
				case durable.TypedColText:
					c = bytes.Compare(r.aggTextArena[aa.maxOff:aa.maxOff+aa.maxLen], r.aggTextArena[ab.maxOff:ab.maxOff+ab.maxLen])
				}
			}
		}
	}
	if desc {
		return -c
	}
	return c
}

func cmpNulls(aNull, bNull, nullsFirst bool) int {
	if aNull && bNull {
		return 0
	}
	if aNull {
		if nullsFirst {
			return -1
		}
		return 1
	}
	if nullsFirst {
		return 1
	}
	return -1
}

func cmpBool(a, b bool) int {
	if a == b {
		return 0
	}
	if !a && b {
		return -1
	}
	return 1
}

func (r *vrs1JoinRows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1JoinRows) Close() error {
	if r.closed {
		return nil
	}
	r.releaseToPool()
	return nil
}

func (r *vrs1JoinRows) Next(dest []sqldriver.Value) error {
	if r.closed || r.cur >= r.end {
		return io.EOF
	}
	pos := r.cur
	r.cur++
	gi := r.groupOrder[pos]
	base := gi * r.numAggOutputs
	keys, keyArena := r.groupKeysAndArena()
	var tsCols []sqlast.TimestampTypeKind
	if r.stmt != nil {
		tsCols = r.stmt.timestampCols
	}
	for i := range dest {
		if i >= r.numAggOutputs {
			dest[i] = nil
			continue
		}
		ao := r.plan.aggOutputs[i]
		if ao.agg == sqlast.AggNone {
			k := &keys[gi]
			if k.isNull {
				dest[i] = nil
				continue
			}
			switch r.plan.groupKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = k.i64
			case durable.TypedColFloat64:
				dest[i] = k.f64
			case durable.TypedColBool:
				dest[i] = k.bol
			case durable.TypedColText:
				raw := keyArena[k.tOff : k.tOff+k.tLen]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			}
			continue
		}
		if r.fastSumMode {
			if ao.agg == sqlast.AggCount {
				dest[i] = r.groupHits[gi]
				continue
			}
			cnt := r.fastCounts[gi]
			if cnt == 0 {
				dest[i] = nil
				continue
			}
			if ao.agg == sqlast.AggSum {
				dest[i] = r.fastSums[gi]
			} else {
				dest[i] = float64(r.fastSums[gi]) / float64(cnt)
			}
			continue
		}
		acc := &r.groupAggs[base+i]
		if ao.agg == sqlast.AggCount {
			dest[i] = acc.count
			continue
		}
		if !acc.hasVal {
			dest[i] = nil
			continue
		}
		switch ao.agg {
		case sqlast.AggSum:
			if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
				dest[i] = acc.sumI64
			} else {
				dest[i] = acc.sumF64
			}
		case sqlast.AggAvg:
			if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
				dest[i] = float64(acc.sumI64) / float64(acc.count)
			} else {
				dest[i] = acc.sumF64 / float64(acc.count)
			}
		case sqlast.AggMin:
			switch ao.colKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = acc.minI64
			case durable.TypedColFloat64:
				dest[i] = acc.minF64
			case durable.TypedColBool:
				dest[i] = acc.minBol
			case durable.TypedColText:
				raw := r.aggTextArena[acc.minOff : acc.minOff+acc.minLen]
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			}
		case sqlast.AggMax:
			switch ao.colKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = acc.maxI64
			case durable.TypedColFloat64:
				dest[i] = acc.maxF64
			case durable.TypedColBool:
				dest[i] = acc.maxBol
			case durable.TypedColText:
				raw := r.aggTextArena[acc.maxOff : acc.maxOff+acc.maxLen]
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			}
		}
	}
	return nil
}

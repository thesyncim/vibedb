package driver

import (
	"math/bits"
	"slices"
	"sync"
	"weak"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// vrs1WeakCache is a small bounded flat-slice weak-pointer cache keyed by a
// compact comparable struct, avoiding Go map hashing overhead on hot paths.
type vrs1WeakCache[K comparable, O any, V any] struct {
	mu      sync.RWMutex
	max     int
	entries []vrs1WeakCacheEntry[K, O, V]
}

type vrs1WeakCacheEntry[K comparable, O any, V any] struct {
	key   K
	owner weak.Pointer[O]
	val   *V
}

func (c *vrs1WeakCache[K, O, V]) get(key K, owner *O) (*V, bool) {
	c.mu.RLock()
	for i := range c.entries {
		ent := &c.entries[i]
		if ent.key == key && ent.owner.Value() == owner {
			v := ent.val
			c.mu.RUnlock()
			return v, true
		}
	}
	c.mu.RUnlock()
	return nil, false
}

func (c *vrs1WeakCache[K, O, V]) getOrPut(key K, owner *O, val *V) *V {
	c.mu.Lock()
	for i := range c.entries {
		ent := &c.entries[i]
		if ent.key == key && ent.owner.Value() == owner {
			existing := ent.val
			c.mu.Unlock()
			return existing
		}
	}
	if len(c.entries) >= c.max {
		w := 0
		for i := range c.entries {
			if c.entries[i].owner.Value() != nil {
				c.entries[w] = c.entries[i]
				w++
			}
		}
		clear(c.entries[w:])
		c.entries = c.entries[:w]
		if len(c.entries) >= c.max && len(c.entries) > 0 {
			copy(c.entries, c.entries[1:])
			c.entries = c.entries[:len(c.entries)-1]
		}
	}
	c.entries = append(c.entries, vrs1WeakCacheEntry[K, O, V]{
		key:   key,
		owner: weak.Make(owner),
		val:   val,
	})
	c.mu.Unlock()
	return val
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

func (fc *vrs1FactColCache) findColLocked(col int) *vrs1ColBuf {
	for i := range fc.cols {
		if fc.cols[i].col == col {
			return &fc.cols[i].buf
		}
	}
	return nil
}

func (fc *vrs1FactColCache) findCol(col int) *vrs1ColBuf {
	fc.colMu.RLock()
	cb := fc.findColLocked(col)
	fc.colMu.RUnlock()
	return cb
}

func (fc *vrs1FactColCache) decodeAndStoreCol(col int, kind durable.TypedColumnKind) (*vrs1ColBuf, error) {
	if cb := fc.findCol(col); cb != nil {
		return cb, nil
	}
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
	if cb := fc.findColLocked(col); cb != nil {
		return cb, nil
	}
	fc.cols = append(fc.cols, vrs1CachedDimCol{col: col, buf: buf})
	return &fc.cols[len(fc.cols)-1].buf, nil
}

func (fc *vrs1FactColCache) getCol(col int, kind durable.TypedColumnKind) (*vrs1ColBuf, error) {
	if cb := fc.findCol(col); cb != nil {
		return cb, nil
	}
	fc.buildMu.Lock()
	defer fc.buildMu.Unlock()
	return fc.decodeAndStoreCol(col, kind)
}

// getColTry returns a cached column buffer without blocking if another
// goroutine is currently decoding a cold column into fc. Returns ok=false on
// lock contention so concurrent PointPK readers can serve directly from raw
// storage instead of stalling on buildMu.
func (fc *vrs1FactColCache) getColTry(col int, kind durable.TypedColumnKind) (*vrs1ColBuf, bool, error) {
	if cb := fc.findCol(col); cb != nil {
		return cb, true, nil
	}
	if !fc.buildMu.TryLock() {
		return nil, false, nil
	}
	defer fc.buildMu.Unlock()
	cb, err := fc.decodeAndStoreCol(col, kind)
	if err != nil {
		return nil, false, err
	}
	return cb, true, nil
}

type vrs1FactCacheKey struct {
	identity   durable.SnapshotIdentity
	schemaHash uint64
}

var vrs1GlobalFactCache = vrs1WeakCache[vrs1FactCacheKey, durable.TableVRS1Index, vrs1FactColCache]{
	max: vrs1JoinFactCacheMaxEntries,
}

func getOrBuildVRS1FactCache(idx *durable.TableVRS1Index) *vrs1FactColCache {
	key := vrs1FactCacheKey{identity: idx.Identity, schemaHash: idx.SchemaHash}
	if fc, ok := vrs1GlobalFactCache.get(key, idx); ok {
		return fc
	}
	return vrs1GlobalFactCache.getOrPut(key, idx, &vrs1FactColCache{owner: idx})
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

var vrs1GlobalDimCache = vrs1WeakCache[vrs1DimCacheKey, durable.TableVRS1Index, vrs1DimTable]{
	max: vrs1JoinDimCacheMaxEntries,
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
	if dt, ok := vrs1GlobalDimCache.get(key, idx); ok {
		return dt, nil
	}
	dt, err := buildVRS1DimTable(idx, keyCol)
	if err != nil {
		return nil, err
	}
	return vrs1GlobalDimCache.getOrPut(key, idx, dt), nil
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
		// 8 bits/key => nonNull/8 uint64 words (power of two); 2 bits per key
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

func buildVRS1CollapsedDims(plan *vrs1JoinPlan, dimTables [vrs1JoinMaxTables]*vrs1DimTable) (*vrs1CollapsedDims, bool, error) {
	for t := 1; t < plan.numTables; t++ {
		if dimTables[t].delta != nil {
			return nil, false, nil
		}
	}
	d1 := dimTables[1]
	if d1 == nil || !d1.isDense || d1.rowCount > vrs1JoinMaxCollapseDimRows {
		return nil, false, nil
	}
	for t := 2; t < plan.numTables; t++ {
		if plan.tables[t].joinLeft < 1 {
			return nil, false, nil
		}
	}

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
	return cd, true, nil
}

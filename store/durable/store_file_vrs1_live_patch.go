package durable

import (
	"sync"
	"sync/atomic"
)

const vrs1LivePatchMaxRegistryEntries = 128

// VRS1LivePatch provides wait-free, atomic in-place int64 column patching and
// mutated-row tracking on top of an immutable TableVRS1Index snapshot without
// rebuilding the underlying VRS1 stripe.
//
// Thread-safety invariants:
//   - Readers execute zero locks and zero heap allocations on hot paths:
//     mutatedRows is an atomic.Uint64 bitset, liveCols stores immutable slice
//     pointers published via atomic.Pointer after sync.Once initialization, and
//     individual cell updates use atomic.Int64.Store / atomic.Int64.Load.
//   - Any arbitrary Put/Delete calls MarkRowMutated(pk); once a row's mutated
//     bit is set, ApplyLiveInt64PatchAt refuses to overwrite it so readers
//     always fall through to durable.Table.AppendRaw for MVCC exactness.
//   - CoversTable verifies that the live table's visible generation still
//     equals trackedGen, failing closed if an unhooked mutation advanced the
//     table generation.
type VRS1LivePatch struct {
	base         *TableVRS1Index
	baseIdentity SnapshotIdentity

	mutatedRows []atomic.Uint64
	colInit     []sync.Once
	liveCols    []atomic.Pointer[[]atomic.Int64]
	initErr     []atomic.Bool

	hasInsertedOutsideDense atomic.Bool
	invalidated             atomic.Bool
	trackedGen              atomic.Uint64
	hasTrackedGen           atomic.Bool
}

var (
	vrs1LivePatchMu    sync.RWMutex
	vrs1LivePatchMap   = make(map[SnapshotIdentity]*VRS1LivePatch)
	vrs1LivePatchOrder []SnapshotIdentity
)

func newVRS1LivePatch(idx *TableVRS1Index) *VRS1LivePatch {
	nRows := idx.RowCount
	nCols := idx.schema.ColumnCount()
	words := (nRows + 63) / 64
	lp := &VRS1LivePatch{
		base:         idx,
		baseIdentity: idx.Identity,
		mutatedRows:  make([]atomic.Uint64, words),
		colInit:      make([]sync.Once, nCols),
		liveCols:     make([]atomic.Pointer[[]atomic.Int64], nCols),
		initErr:      make([]atomic.Bool, nCols),
	}
	return lp
}

// LivePatch returns the live-patch overlay attached to idx, or nil if none has
// been created yet or it has been invalidated.
func (idx *TableVRS1Index) LivePatch() *VRS1LivePatch {
	if idx == nil {
		return nil
	}
	vrs1LivePatchMu.RLock()
	lp := vrs1LivePatchMap[idx.Identity]
	vrs1LivePatchMu.RUnlock()
	if lp == nil || lp.invalidated.Load() || lp.base != idx {
		return nil
	}
	return lp
}

// EnsureLivePatch returns the existing VRS1LivePatch for idx or creates and
// registers one atomically. Returns nil when idx has no compiled schema.
func (idx *TableVRS1Index) EnsureLivePatch() *VRS1LivePatch {
	if idx == nil || idx.schema == nil {
		return nil
	}
	if lp := idx.LivePatch(); lp != nil {
		return lp
	}
	vrs1LivePatchMu.Lock()
	defer vrs1LivePatchMu.Unlock()
	if lp := vrs1LivePatchMap[idx.Identity]; lp != nil && !lp.invalidated.Load() && lp.base == idx {
		return lp
	}
	if len(vrs1LivePatchMap) >= vrs1LivePatchMaxRegistryEntries && len(vrs1LivePatchOrder) > 0 {
		oldest := vrs1LivePatchOrder[0]
		vrs1LivePatchOrder = vrs1LivePatchOrder[1:]
		if old := vrs1LivePatchMap[oldest]; old != nil {
			old.invalidated.Store(true)
			delete(vrs1LivePatchMap, oldest)
		}
	}
	lp := newVRS1LivePatch(idx)
	vrs1LivePatchMap[idx.Identity] = lp
	vrs1LivePatchOrder = append(vrs1LivePatchOrder, idx.Identity)
	return lp
}

func (idx *TableVRS1Index) findColumnByName(colName string) int {
	if idx == nil || idx.schema == nil || colName == "" {
		return -1
	}
	for i, n := range idx.schema.names {
		if n == colName {
			return i
		}
	}
	return -1
}

// ensureLiveCol lazily materializes the base VRS1 int64/timestamp column into
// a slice of atomic.Int64 values once. Returns nil for non-int64 columns or on
// decode error.
func (lp *VRS1LivePatch) ensureLiveCol(colIdx int) *[]atomic.Int64 {
	if lp == nil || colIdx < 0 || colIdx >= len(lp.liveCols) {
		return nil
	}
	if p := lp.liveCols[colIdx].Load(); p != nil {
		return p
	}
	if lp.initErr[colIdx].Load() {
		return nil
	}
	lp.colInit[colIdx].Do(func() {
		kind, err := lp.base.schema.ColumnKind(colIdx)
		if err != nil || (kind != TypedColInt64 && kind != TypedColTimestamp) {
			lp.initErr[colIdx].Store(true)
			return
		}
		vals, nulls, err := lp.base.ProjectInt64ColumnInto(nil, nil, colIdx)
		if err != nil || len(vals) != lp.base.RowCount {
			lp.initErr[colIdx].Store(true)
			return
		}
		// Any row whose base value is NULL cannot be safely replaced by a
		// non-null atomic int64 without losing null-bitmap tracking; mark
		// those rows mutated so readers fall back cleanly.
		if len(nulls) != 0 {
			for r := range lp.base.RowCount {
				if (nulls[r>>3] & (1 << (uint(r) & 7))) != 0 {
					lp.mutatedRows[r>>6].Or(1 << (uint(r) & 63))
				}
			}
		}
		col := make([]atomic.Int64, len(vals))
		for r, v := range vals {
			col[r].Store(v)
		}
		lp.liveCols[colIdx].Store(&col)
	})
	return lp.liveCols[colIdx].Load()
}

// IsInvalidated reports whether the live patch overlay has been invalidated.
func (lp *VRS1LivePatch) IsInvalidated() bool {
	return lp == nil || lp.invalidated.Load()
}

// HasInsertedOutsideDense reports whether an insert or mutation outside the
// base VRS1 row set has been observed.
func (lp *VRS1LivePatch) HasInsertedOutsideDense() bool {
	return lp != nil && lp.hasInsertedOutsideDense.Load()
}

// IsRowMutated reports whether base row row has been marked mutated for
// fallback to durable.Table.AppendRaw.
func (lp *VRS1LivePatch) IsRowMutated(row int) bool {
	if lp == nil || row < 0 || row >= lp.base.RowCount {
		return true
	}
	return (lp.mutatedRows[row>>6].Load() & (1 << (uint(row) & 63))) != 0
}

// HasLiveColumn reports whether column colIdx currently carries a live atomic
// int64 patch slice.
func (lp *VRS1LivePatch) HasLiveColumn(colIdx int) bool {
	if lp == nil || colIdx < 0 || colIdx >= len(lp.liveCols) {
		return false
	}
	return lp.liveCols[colIdx].Load() != nil
}

// CoversTable reports whether lp is valid and its tracked generation matches
// c's current visible logical generation. If an unhooked mutation advanced c's
// generation, CoversTable returns false so readers fail closed to AppendRaw.
func (lp *VRS1LivePatch) CoversTable(c *Table) bool {
	if lp == nil || c == nil || lp.invalidated.Load() {
		return false
	}
	if !lp.base.MatchesBaseState(c) {
		return false
	}
	if !lp.hasTrackedGen.Load() {
		return false
	}
	return c.observeLogicalView(true).generation == lp.trackedGen.Load()
}

// RecordTrackedGeneration records c's current visible logical generation as
// covered by lp. Call only immediately after applying a patch matching c's
// latest committed mutation.
func (lp *VRS1LivePatch) RecordTrackedGeneration(c *Table) {
	if lp == nil || c == nil {
		return
	}
	lp.trackedGen.Store(c.observeLogicalView(true).generation)
	lp.hasTrackedGen.Store(true)
}

// ApplyLiveInt64Patch atomically updates column colName for primary key pk to
// newVal on idx's live patch layer. Returns false if idx is ineligible, pk is
// absent, the row is already mutated/null, or the column is not int64/timestamp.
func (idx *TableVRS1Index) ApplyLiveInt64Patch(colName string, pk int64, newVal int64) bool {
	colIdx := idx.findColumnByName(colName)
	if colIdx < 0 {
		return false
	}
	return idx.ApplyLiveInt64PatchAt(colIdx, pk, newVal)
}

// ApplyLiveInt64PatchAt atomically updates column colIdx for primary key pk to
// newVal on idx's live patch layer.
func (idx *TableVRS1Index) ApplyLiveInt64PatchAt(colIdx int, pk int64, newVal int64) bool {
	if idx == nil || idx.PKCol < 0 || colIdx == idx.PKCol {
		return false
	}
	lp := idx.EnsureLivePatch()
	if lp == nil || lp.invalidated.Load() {
		return false
	}
	row, found, err := idx.LookupInt64Key(pk)
	if err != nil || !found {
		lp.hasInsertedOutsideDense.Store(true)
		return false
	}
	if lp.IsRowMutated(row) {
		return false
	}
	col := lp.ensureLiveCol(colIdx)
	if col == nil || row >= len(*col) {
		return false
	}
	// Re-check after lazy init in case base value was NULL and marked mutated.
	if lp.IsRowMutated(row) || lp.invalidated.Load() {
		return false
	}
	(*col)[row].Store(newVal)
	return true
}

// MarkRowMutated marks the base row for primary key pk as mutated so readers
// fall through to durable.Table.AppendRaw. If pk is not in the base VRS1 index,
// hasInsertedOutsideDense is set.
func (idx *TableVRS1Index) MarkRowMutated(pk int64) {
	if idx == nil || idx.PKCol < 0 {
		return
	}
	lp := idx.EnsureLivePatch()
	if lp == nil || lp.invalidated.Load() {
		return
	}
	row, found, err := idx.LookupInt64Key(pk)
	if err != nil || !found {
		lp.hasInsertedOutsideDense.Store(true)
		return
	}
	lp.mutatedRows[row>>6].Or(1 << (uint(row) & 63))
}

// InvalidateLivePatch invalidates and detaches idx's live patch overlay.
func (idx *TableVRS1Index) InvalidateLivePatch() {
	if idx == nil {
		return
	}
	vrs1LivePatchMu.Lock()
	lp := vrs1LivePatchMap[idx.Identity]
	if lp != nil && lp.base == idx {
		lp.invalidated.Store(true)
		delete(vrs1LivePatchMap, idx.Identity)
	}
	vrs1LivePatchMu.Unlock()
}

// ReadLivePointRowInt64 returns the live atomic int64 value for (row, colIdx)
// when lp is valid, row is unmutated, and colIdx has been live-patched.
// Wait-free and zero-allocation.
func (idx *TableVRS1Index) ReadLivePointRowInt64(row int, colIdx int) (int64, bool) {
	lp := idx.LivePatch()
	if lp == nil {
		return 0, false
	}
	return lp.ReadLivePointRowInt64(row, colIdx)
}

// ReadLivePointRowInt64 returns the live atomic int64 value for (row, colIdx)
// directly from lp with zero locks and zero allocations.
func (lp *VRS1LivePatch) ReadLivePointRowInt64(row int, colIdx int) (int64, bool) {
	if lp == nil || lp.invalidated.Load() || lp.IsRowMutated(row) {
		return 0, false
	}
	if colIdx < 0 || colIdx >= len(lp.liveCols) {
		return 0, false
	}
	col := lp.liveCols[colIdx].Load()
	if col == nil || row >= len(*col) {
		return 0, false
	}
	return (*col)[row].Load(), true
}

// ApplyLiveInt64Patch applies an in-place atomic int64 patch to c's attached
// TableVRS1Index and advances its tracked generation to c's current visible
// logical generation.
func (c *Table) ApplyLiveInt64Patch(colName string, pk int64, newVal int64) bool {
	if c == nil {
		return false
	}
	idx := c.attachedVRS1.Load()
	if idx == nil || !idx.MatchesBaseState(c) {
		return false
	}
	if !idx.ApplyLiveInt64Patch(colName, pk, newVal) {
		return false
	}
	if lp := idx.LivePatch(); lp != nil {
		lp.RecordTrackedGeneration(c)
	}
	return true
}

// MarkRowMutated marks pk mutated on c's attached TableVRS1Index live patch.
func (c *Table) MarkRowMutated(pk int64) {
	if c == nil {
		return
	}
	idx := c.attachedVRS1.Load()
	if idx == nil {
		return
	}
	idx.MarkRowMutated(pk)
}

// InvalidateLivePatch invalidates any live patch attached to c's VRS1 index.
func (c *Table) InvalidateLivePatch() {
	if c == nil {
		return
	}
	idx := c.attachedVRS1.Load()
	if idx == nil {
		return
	}
	idx.InvalidateLivePatch()
}

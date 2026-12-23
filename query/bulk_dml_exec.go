package query

import (
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bitmap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrBulkDMLInvalidConfig reports invalid BulkDMLExecutor construction or arguments.
var ErrBulkDMLInvalidConfig = errors.New("query: invalid bulk DML executor configuration")

// BulkDMLTier classifies the physical execution path chosen for a bulk DML
// operation or secondary maintenance step.
type BulkDMLTier uint8

const (
	BulkTierNone BulkDMLTier = iota
	// BulkTierZoneMapDrop drops whole leaves whose zone-map bounds lie entirely
	// inside the predicate range in O(leaves) with zero row scans.
	BulkTierZoneMapDrop
	// BulkTierPositionalDelete stamps sorted row positions into a versioned
	// roaring delete vector and lazily tombstones shared secondary indexes.
	BulkTierPositionalDelete
	// BulkTierInlineCompact indicates a leaf crossed its dead-row threshold and
	// is eligible for synchronous inline gather-copy compaction (no background
	// goroutines, no VACUUM).
	BulkTierInlineCompact
	// BulkTierColumnSwap replaces only the k mutated column chunks in a
	// copy-on-write manifest while sharing pointers for the C-k untouched ones.
	BulkTierColumnSwap
)

// String returns the canonical EXPLAIN label for t.
func (t BulkDMLTier) String() string {
	switch t {
	case BulkTierZoneMapDrop:
		return "zone_map_drop"
	case BulkTierPositionalDelete:
		return "positional_delete_vector"
	case BulkTierInlineCompact:
		return "inline_compact"
	case BulkTierColumnSwap:
		return "column_swap_cow"
	default:
		return "none"
	}
}

// BulkDMLOptions configures synchronous cost-based thresholds on BulkDMLExecutor.
type BulkDMLOptions struct {
	// CompactThresholdPct triggers inline-compact attribution when a leaf's dead
	// ratio reaches this integer percentage (1..100). Zero disables attribution.
	CompactThresholdPct uint32
	// IndexCount reports how many secondary/FTS indexes share the lazy delete
	// registry for EXPLAIN write-amplification accounting.
	IndexCount int
}

// BulkDMLResult reports exact execution metrics and EXPLAIN tier attribution
// for a single bulk DML operation.
type BulkDMLResult struct {
	Tier               BulkDMLTier
	SecondaryTier      BulkDMLTier
	TxID               uint64
	LeavesDropped      int
	LeavesPartial      int
	LeavesSkipped      int
	LeavesCompacted    int
	RowsAffected       uint64
	ColumnsTotal       int
	ColumnsSwapped     int
	ColumnsUnchanged   int
	BytesWritten       int64
	FullTableBytes     int64
	IndexWritesAvoided uint64
}

// AppendExplain appends a single-line human-readable EXPLAIN summary to dst
// without heap allocations when dst has sufficient capacity.
func (r BulkDMLResult) AppendExplain(dst []byte) []byte {
	dst = append(dst, "tier="...)
	dst = append(dst, r.Tier.String()...)
	if r.SecondaryTier != BulkTierNone {
		dst = append(dst, " secondary="...)
		dst = append(dst, r.SecondaryTier.String()...)
	}
	dst = append(dst, " rows="...)
	dst = strconv.AppendUint(dst, r.RowsAffected, 10)
	if r.LeavesDropped > 0 || r.LeavesPartial > 0 || r.LeavesSkipped > 0 {
		dst = append(dst, " leaves(drop="...)
		dst = strconv.AppendInt(dst, int64(r.LeavesDropped), 10)
		dst = append(dst, ",partial="...)
		dst = strconv.AppendInt(dst, int64(r.LeavesPartial), 10)
		dst = append(dst, ",skip="...)
		dst = strconv.AppendInt(dst, int64(r.LeavesSkipped), 10)
		dst = append(dst, ')')
	}
	if r.ColumnsTotal > 0 {
		dst = append(dst, " cols(swap="...)
		dst = strconv.AppendInt(dst, int64(r.ColumnsSwapped), 10)
		dst = append(dst, ",keep="...)
		dst = strconv.AppendInt(dst, int64(r.ColumnsUnchanged), 10)
		dst = append(dst, ')')
	}
	if r.BytesWritten > 0 || r.FullTableBytes > 0 {
		dst = append(dst, " bytes="...)
		dst = strconv.AppendInt(dst, r.BytesWritten, 10)
		dst = append(dst, '/')
		dst = strconv.AppendInt(dst, r.FullTableBytes, 10)
	}
	if r.IndexWritesAvoided > 0 {
		dst = append(dst, " idx_writes_avoided="...)
		dst = strconv.AppendUint(dst, r.IndexWritesAvoided, 10)
	}
	return dst
}

// Explain returns the formatted EXPLAIN summary string for r.
func (r BulkDMLResult) Explain() string {
	var buf [192]byte
	return string(r.AppendExplain(buf[:0]))
}

// BulkDMLScratch holds reusable caller-owned working memory across bulk DML
// operations so steady-state execution allocates zero bytes on the heap.
type BulkDMLScratch struct {
	Delete     storeio.DeleteScanScratch
	Swap       storeio.ColumnSwapScratch
	Mask       bitmap.Bitmap
	BM         bitmap.Scratch
	ExplainBuf []byte
}

// BulkDMLSnapshot pins a consistent MVCC point-in-time view across delete
// vectors, copy-on-write column chunks, and the lazy secondary tombstone
// generation. Call Release when finished.
type BulkDMLSnapshot struct {
	deletes   *storeio.DeleteTable
	indexes   *storeio.LazySecondaryIndexes
	ReadTx    uint64
	Cols      storeio.ColumnSnapshot
	IndexSnap *storeio.LazyDeleteSnapshot
}

// Release releases the pinned column manifest snapshot. Safe to call on a
// snapshot whose column table is nil.
func (s *BulkDMLSnapshot) Release() {
	if s == nil {
		return
	}
	s.Cols.Release()
}

// IsRowDeleted reports whether (leafIdx, rowPos) is deleted at s.ReadTx.
func (s *BulkDMLSnapshot) IsRowDeleted(leafIdx int, rowPos uint32) bool {
	if s == nil || s.deletes == nil || leafIdx < 0 || leafIdx >= s.deletes.Len() {
		return false
	}
	return s.deletes.LeafVector(leafIdx).IsDeleted(rowPos, s.ReadTx)
}

// LookupIndexLiveInto reads live row IDs from secondary index indexID filtered
// through the pinned IndexSnap generation with zero warm allocations.
func (s *BulkDMLSnapshot) LookupIndexLiveInto(
	indexID int,
	key uint64,
	dst []uint32,
	sc *bitmap.Scratch,
) ([]uint32, uint32, bool, error) {
	if s == nil || s.indexes == nil {
		return dst[:0], 0, false, ErrBulkDMLInvalidConfig
	}
	return s.indexes.LookupLiveInto(indexID, key, dst, s.IndexSnap, sc)
}

// BulkDMLStagedUpdate wraps a staged copy-on-write column replacement so
// callers can commit atomically or roll back in O(1) without touching the live
// manifest.
type BulkDMLStagedUpdate struct {
	staged *storeio.StagedSwap
	txID   uint64
}

// Commit publishes the staged column replacement atomically.
func (u *BulkDMLStagedUpdate) Commit() (BulkDMLResult, error) {
	if u == nil || u.staged == nil {
		return BulkDMLResult{}, ErrBulkDMLInvalidConfig
	}
	st, err := u.staged.Commit()
	if err != nil {
		return BulkDMLResult{}, err
	}
	return swapStatsToResult(st, u.txID), nil
}

// Rollback aborts the staged update in O(1) by dropping staged chunk pointers.
func (u *BulkDMLStagedUpdate) Rollback() {
	if u != nil && u.staged != nil {
		u.staged.Rollback()
	}
}

// BulkDMLExecutor composes storeio.DeleteTable, storeio.ColumnSwapTable, and
// storeio.LazySecondaryIndexes into one synchronous, deterministic, zero-VACUUM
// bulk DML execution layer with MVCC snapshot isolation and O(1) rollback.
//
// Invariants and thread-safety:
//   - Spawns zero background goroutines and performs no VACUUM sweeps.
//   - Readers call AcquireSnapshot lock-free across column manifests and lazy
//     secondary tombstone generations.
//   - Delete mutations follow storeio.DeleteTable single-writer rules; column
//     swaps serialize via ColumnSwapTable's mutex and atomic manifest swap.
type BulkDMLExecutor struct {
	deletes *storeio.DeleteTable
	columns *storeio.ColumnSwapTable
	indexes *storeio.LazySecondaryIndexes
	opts    BulkDMLOptions
}

// NewBulkDMLExecutor constructs a BulkDMLExecutor over the provided storage
// components. At least one component must be non-nil.
func NewBulkDMLExecutor(
	deletes *storeio.DeleteTable,
	columns *storeio.ColumnSwapTable,
	indexes *storeio.LazySecondaryIndexes,
	opts BulkDMLOptions,
) (*BulkDMLExecutor, error) {
	if deletes == nil && columns == nil && indexes == nil {
		return nil, ErrBulkDMLInvalidConfig
	}
	if opts.CompactThresholdPct > 100 {
		return nil, ErrBulkDMLInvalidConfig
	}
	if opts.IndexCount < 0 {
		return nil, ErrBulkDMLInvalidConfig
	}
	return &BulkDMLExecutor{
		deletes: deletes,
		columns: columns,
		indexes: indexes,
		opts:    opts,
	}, nil
}

// AcquireSnapshot captures a consistent MVCC snapshot at readTx across all
// attached engines.
func (e *BulkDMLExecutor) AcquireSnapshot(readTx uint64) BulkDMLSnapshot {
	snap := BulkDMLSnapshot{
		deletes: e.deletes,
		indexes: e.indexes,
		ReadTx:  readTx,
	}
	if e.columns != nil {
		snap.Cols = e.columns.AcquireSnapshot()
	}
	if e.indexes != nil {
		snap.IndexSnap = e.indexes.Registry().Current()
	}
	return snap
}

// DeleteRange applies Tier 0 zone-map whole-leaf drops across all leaves whose
// bounds lie entirely inside [lo, hi] (inclusive). Partial-overlap leaves are
// reported in result.LeavesPartial for Tier 1 positional deletion.
func (e *BulkDMLExecutor) DeleteRange(lo, hi int64, txID uint64, _ *BulkDMLScratch) (BulkDMLResult, error) {
	if e.deletes == nil {
		return BulkDMLResult{}, ErrBulkDMLInvalidConfig
	}
	st, err := e.deletes.DeleteWhereRange(lo, hi, txID)
	if err != nil {
		return BulkDMLResult{}, err
	}
	res := BulkDMLResult{
		Tier:          BulkTierZoneMapDrop,
		TxID:          txID,
		LeavesDropped: st.LeavesDropped,
		LeavesPartial: st.LeavesPartial,
		LeavesSkipped: st.LeavesSkipped,
		RowsAffected:  st.RowsDroppedFast,
	}
	if e.opts.IndexCount > 0 && st.RowsDroppedFast > 0 {
		res.IndexWritesAvoided = st.RowsDroppedFast * uint64(e.opts.IndexCount)
	}
	return res, nil
}

// DeleteSelective applies Tier 1 versioned positional deletes to leafIdx and,
// when publishIndexes is true and globalRowIDs is non-empty, stamps the shared
// lazy secondary delete registry once (zero per-index writes).
//
// For transactional rollback of M3, pass publishIndexes=false and call
// PublishIndexDeletes only after commit.
func (e *BulkDMLExecutor) DeleteSelective(
	leafIdx int,
	sortedRowPos []uint32,
	globalRowIDs []uint32,
	txID uint64,
	publishIndexes bool,
	sc *BulkDMLScratch,
) (BulkDMLResult, error) {
	if e.deletes == nil || sc == nil || leafIdx < 0 || leafIdx >= e.deletes.Len() {
		return BulkDMLResult{}, ErrBulkDMLInvalidConfig
	}
	if len(sortedRowPos) == 0 {
		return BulkDMLResult{Tier: BulkTierNone, TxID: txID}, nil
	}
	if err := e.deletes.LeafVector(leafIdx).ApplySortedDeletes(sortedRowPos, txID, &sc.Delete); err != nil {
		return BulkDMLResult{}, err
	}
	res := BulkDMLResult{
		Tier:         BulkTierPositionalDelete,
		TxID:         txID,
		RowsAffected: uint64(len(sortedRowPos)),
	}
	if publishIndexes && e.indexes != nil && len(globalRowIDs) > 0 {
		e.indexes.Registry().MarkDeletedSorted(globalRowIDs)
		if e.opts.IndexCount > 0 {
			res.IndexWritesAvoided = uint64(len(globalRowIDs)) * uint64(e.opts.IndexCount)
		}
	}
	if e.opts.CompactThresholdPct > 0 && e.deletes.ShouldCompact(leafIdx, txID, e.opts.CompactThresholdPct, &sc.Delete) {
		res.SecondaryTier = BulkTierInlineCompact
		res.LeavesCompacted = 1
	}
	return res, nil
}

// PublishIndexDeletes commits pre-sorted global row IDs into the shared lazy
// secondary delete registry once for all attached indexes.
func (e *BulkDMLExecutor) PublishIndexDeletes(sortedGlobalRowIDs []uint32) uint64 {
	if e.indexes == nil || len(sortedGlobalRowIDs) == 0 {
		return 0
	}
	e.indexes.Registry().MarkDeletedSorted(sortedGlobalRowIDs)
	return uint64(len(sortedGlobalRowIDs)) * uint64(max(e.opts.IndexCount, 0))
}

// UpdateColumns executes a warm zero-alloc copy-on-write vertical column-slice
// replacement over mask via storeio.ColumnSwapTable.
func (e *BulkDMLExecutor) UpdateColumns(
	mask *bitmap.Bitmap,
	muts []storeio.ColumnMutation,
	txID uint64,
	sc *BulkDMLScratch,
) (BulkDMLResult, error) {
	if e.columns == nil || mask == nil || len(muts) == 0 || sc == nil {
		return BulkDMLResult{}, ErrBulkDMLInvalidConfig
	}
	st, err := e.columns.ApplyBulkUpdateInto(mask, muts, &sc.Swap)
	if err != nil {
		return BulkDMLResult{}, err
	}
	return swapStatsToResult(st, txID), nil
}

// StageUpdateColumns stages a transactional column-slice replacement that can
// be committed atomically or rolled back in O(1).
func (e *BulkDMLExecutor) StageUpdateColumns(
	mask *bitmap.Bitmap,
	muts []storeio.ColumnMutation,
	txID uint64,
) (*BulkDMLStagedUpdate, error) {
	if e.columns == nil || mask == nil || len(muts) == 0 {
		return nil, ErrBulkDMLInvalidConfig
	}
	staged, err := e.columns.StageBulkUpdate(mask, muts)
	if err != nil {
		return nil, err
	}
	return &BulkDMLStagedUpdate{staged: staged, txID: txID}, nil
}

// RollbackTx reverts all Tier 0 drops and Tier 1 positional deletes tagged
// with txID in O(leaves). Returns the number of reverted version entries.
func (e *BulkDMLExecutor) RollbackTx(txID uint64) int {
	if e.deletes == nil {
		return 0
	}
	return e.deletes.RollbackTx(txID)
}

// CompactInt64LeafInto performs a synchronous Tier 2 gather-copy compaction of
// values into dst[:0] using leafIdx's delete vector at readTx.
func (e *BulkDMLExecutor) CompactInt64LeafInto(
	leafIdx int,
	values []int64,
	readTx uint64,
	dst []int64,
	sc *BulkDMLScratch,
) ([]int64, storeio.CompactStats) {
	if e.deletes == nil || sc == nil || leafIdx < 0 || leafIdx >= e.deletes.Len() {
		return dst[:0], storeio.CompactStats{InputRows: len(values)}
	}
	return storeio.CompactSliceInto(values, e.deletes.LeafVector(leafIdx), readTx, dst, &sc.Delete)
}

func swapStatsToResult(st storeio.SwapStats, txID uint64) BulkDMLResult {
	return BulkDMLResult{
		Tier:             BulkTierColumnSwap,
		TxID:             txID,
		RowsAffected:     uint64(st.RowsMatched),
		ColumnsTotal:     st.ColumnsTotal,
		ColumnsSwapped:   st.ColumnsSwapped,
		ColumnsUnchanged: st.ColumnsUnchanged,
		BytesWritten:     st.BytesWritten,
		FullTableBytes:   st.FullTableBytes,
	}
}

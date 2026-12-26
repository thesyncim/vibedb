// Package compose integrates the four core storage primitives directly:
//   - internal/sim    (deterministic torn-write/reorder/crash-point Disk)
//   - internal/delta  (unified single-write VDR1 commit/version/delta log)
//   - internal/ledger (64-slot timing wheel tax & snapshot-pinned debt)
//   - internal/derive (fold-derived DLOC/DRUN secondary indexes)
//
// Zero unsafe, zero CGO, zero background goroutines, zero VACUUM.
package compose

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/derive"
	"github.com/thesyncim/vibedb/internal/ledger"
	"github.com/thesyncim/vibedb/internal/sim"
)

const (
	// NumSecondaryCols is the number of derived secondary-indexed columns.
	NumSecondaryCols = 6

	opUpsert uint8 = 0
	opDelete uint8 = 1

	// Payload layout: [0:2] keyFP, [2:10] rowID, [10] opKind, [11] rsv, [12:60] cols[0..5]
	rowPayloadSize = 60
)

// Row is a flat, pointer-free relational tuple with 6 secondary-indexed columns.
type Row struct {
	RowID   uint64
	LeafID  uint32
	Cols    [NumSecondaryCols]uint64
	Deleted bool
	Present bool
}

// simBlockIO adapts *sim.Disk to delta.BlockIO.
type simBlockIO struct {
	d *sim.Disk
}

func (s *simBlockIO) WriteAt(p []byte, off int64) (int, error) { return s.d.WriteAt(p, off) }
func (s *simBlockIO) ReadAt(p []byte, off int64) (int, error)  { return s.d.ReadAt(p, off) }
func (s *simBlockIO) Sync() error                              { return s.d.Fsync() }
func (s *simBlockIO) Size() (int64, error)                     { return s.d.Size(), nil }
func (s *simBlockIO) Truncate(size int64) error                { return s.d.Truncate(size) }

// EngineConfig configures the composed single-write storage engine.
type EngineConfig struct {
	LeafBytes     int     // logical leaf size d in bytes (default 16384)
	MaxBloatRatio float64 // explicit bloat fraction knob β (default 0.05)
	TaxRateTau    float64 // ledger maintenance tax τ >= g·ρ (default 1.2)
	MaxDebtBytes  uint64  // D_max bound on unpinned reclaimable debt (default 1 MiB)
	MaxLeaves     int     // preallocated leaf capacity (default 256)
	MaxRows       int     // preallocated flat primary row slot capacity (default 16384)
	MaxDeltas     int     // preallocated DeltaIndex capacity (default 32768)
	SyncOnCommit  bool    // fsync simulated disk on every commit
	// DirectBetaFold bypasses amortized credit accumulation and folds a leaf
	// immediately when pendingBytes >= β * LeafBytes (used for (β, WA) sweeps).
	DirectBetaFold bool
}

func (c EngineConfig) normalize() (EngineConfig, error) {
	if c.LeafBytes == 0 {
		c.LeafBytes = 16384
	}
	if c.MaxBloatRatio == 0 {
		c.MaxBloatRatio = 0.05
	}
	if c.TaxRateTau == 0 {
		c.TaxRateTau = 1.2
	}
	if c.MaxDebtBytes == 0 {
		c.MaxDebtBytes = 1 << 20
	}
	if c.MaxLeaves == 0 {
		c.MaxLeaves = 256
	}
	if c.MaxRows == 0 {
		c.MaxRows = 16384
	}
	if c.MaxDeltas == 0 {
		c.MaxDeltas = 32768
	}
	if c.LeafBytes <= 0 || c.MaxBloatRatio <= 0 || c.MaxLeaves <= 0 || c.MaxRows <= 0 {
		return EngineConfig{}, errors.New("compose: invalid EngineConfig")
	}
	return c, nil
}

// EngineStats summarizes single-write, tax, debt, and derived-index telemetry.
type EngineStats struct {
	Commits            uint64
	FoldsCompleted     uint64
	LogicalBytes       uint64
	EncodedBytes       uint64
	DeviceBytesWritten uint64
	MaxCommitIORatio   float64
	ActiveDebtBytes    uint64
	PinnedDebtBytes    uint64
	MaxDebtBytes       uint64
	TotalTaxIO         uint64
}

// WriteAmp returns DeviceBytesWritten / LogicalBytes.
func (s EngineStats) WriteAmp() float64 {
	if s.LogicalBytes == 0 {
		return 0
	}
	return float64(s.DeviceBytesWritten) / float64(s.LogicalBytes)
}

// DoubleWriteRatio returns DeviceBytesWritten / EncodedBytes.
func (s EngineStats) DoubleWriteRatio() float64 {
	if s.EncodedBytes == 0 {
		return 0
	}
	return float64(s.DeviceBytesWritten) / float64(s.EncodedBytes)
}

// LookupScratch owns reusable buffers for 0 B/op, 0 allocs/op secondary lookups.
type LookupScratch struct {
	derive derive.LookupScratch
}

// Engine composes sim.Disk, delta.Log, ledger.Ledger, and derive.DerivedIndex
// into a single goroutine-free transactional storage spine.
type Engine struct {
	cfg     EngineConfig
	disk    *sim.Disk
	bio     *simBlockIO
	dlog    *delta.Log
	ldgr    *ledger.Ledger
	derived *derive.DerivedIndex

	// Flat primary row state for O(1), 0 B/op warm point reads.
	rows    []Row
	leafGen []uint32

	// Tracking folded-leaf row positions so updates/deletes suppress stale entries.
	foldedPos  []leafRowPos
	foldedRef  []*derive.FoldedLeaf
	leafRowIDs [][]uint64

	// Pending (unfolded) rows tracked in a dense slice for 0-alloc lookup union.
	pendingIDs []uint64
	pendingPos []int32 // rowID -> index in pendingIDs (-1 = not pending)

	pendingBytes []uint64
	foldCredit   []uint64
	foldBuf      []byte
	recBuf       [rowPayloadSize]byte
	nextTS       uint32
	foldsDone    uint64
	commits      uint64
	taxIO        uint64
	maxIORatio   float64
	maxDebtObs   uint64

	// Reusable closure target for zero-alloc secondary pending lookup.
	pendFn derive.PendingDeltaLookup
	// Reusable closure for zero-alloc ledger retirement.
	retireFn ledger.RetireFunc
}

type leafRowPos struct {
	leafID uint32
	pos    int32
	valid  bool
}

// NewEngine creates a fresh composed Engine backed by disk.
func NewEngine(disk *sim.Disk, cfg EngineConfig) (*Engine, error) {
	if disk == nil {
		return nil, errors.New("compose: nil sim.Disk")
	}
	nc, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	bio := &simBlockIO{d: disk}
	foldPayloadLen := min(nc.LeafBytes, delta.MaxPayloadBytes)
	// Keep dlog auto-fold disabled when ledger owns fold scheduling.
	logBeta := 1e9
	if nc.DirectBetaFold {
		logBeta = nc.MaxBloatRatio
	}
	dlog, err := delta.NewLog(bio, delta.LogConfig{
		LeafBytes:        nc.LeafBytes,
		MaxBloatRatio:    logBeta,
		MaxLeaves:        nc.MaxLeaves,
		MaxDeltas:        nc.MaxDeltas,
		FoldPayloadBytes: foldPayloadLen,
		SyncOnCommit:     nc.SyncOnCommit,
	})
	if err != nil {
		return nil, err
	}
	ldgr, err := ledger.New(ledger.Config{
		TaxRateTau:        nc.TaxRateTau,
		MaxDebtBytes:      nc.MaxDebtBytes,
		DebtGenPerWrite:   1.0,
		RetireCostPerDebt: 1.0,
		InitialCapacity:   max(nc.MaxLeaves*2, 1024),
	})
	if err != nil {
		return nil, err
	}

	pendPos := make([]int32, nc.MaxRows)
	for i := range pendPos {
		pendPos[i] = -1
	}
	e := &Engine{
		cfg:          nc,
		disk:         disk,
		bio:          bio,
		dlog:         dlog,
		ldgr:         ldgr,
		derived:      derive.NewDerivedIndex(NumSecondaryCols, delta.EncodedSize(rowPayloadSize)),
		rows:         make([]Row, nc.MaxRows),
		leafGen:      make([]uint32, nc.MaxLeaves),
		foldedPos:    make([]leafRowPos, nc.MaxRows),
		foldedRef:    make([]*derive.FoldedLeaf, nc.MaxLeaves),
		leafRowIDs:   make([][]uint64, nc.MaxLeaves),
		pendingIDs:   make([]uint64, 0, min(nc.MaxRows, 4096)),
		pendingPos:   pendPos,
		pendingBytes: make([]uint64, nc.MaxLeaves),
		foldCredit:   make([]uint64, nc.MaxLeaves),
		foldBuf:      make([]byte, foldPayloadLen),
	}
	e.pendFn = e.collectPendingCol
	e.retireFn = e.retireEntry
	return e, nil
}

// Disk returns the underlying simulated block device.
func (e *Engine) Disk() *sim.Disk { return e.disk }

// Ledger returns the unified maintenance debt ledger.
func (e *Engine) Ledger() *ledger.Ledger { return e.ldgr }

// Derived returns the fold-derived secondary index manager.
func (e *Engine) Derived() *derive.DerivedIndex { return e.derived }

// Stats returns exact composed accounting metrics.
func (e *Engine) Stats() EngineStats {
	ds := e.dlog.Stats()
	ls := e.ldgr.Stats()
	return EngineStats{
		Commits:            e.commits,
		FoldsCompleted:     e.foldsDone,
		LogicalBytes:       ds.LogicalBytes,
		EncodedBytes:       ds.EncodedBytes,
		DeviceBytesWritten: ds.DeviceBytesWritten,
		MaxCommitIORatio:   e.maxIORatio,
		ActiveDebtBytes:    ls.ActiveDebtBytes,
		PinnedDebtBytes:    ls.PinnedDebtBytes,
		MaxDebtBytes:       max(e.maxDebtObs, ls.MaxObservedDebtBytes),
		TotalTaxIO:         e.taxIO,
	}
}

func (e *Engine) ensureRowCap(rowID uint64) {
	if int(rowID) < len(e.rows) {
		return
	}
	newLen := len(e.rows) * 2
	for newLen <= int(rowID) {
		newLen *= 2
	}
	nr := make([]Row, newLen)
	copy(nr, e.rows)
	e.rows = nr

	nf := make([]leafRowPos, newLen)
	copy(nf, e.foldedPos)
	e.foldedPos = nf

	np := make([]int32, newLen)
	oldLen := len(e.pendingPos)
	copy(np, e.pendingPos)
	for i := oldLen; i < newLen; i++ {
		np[i] = -1
	}
	e.pendingPos = np
}

func encodeRowPayload(dst *[rowPayloadSize]byte, rowID uint64, op uint8, cols [NumSecondaryCols]uint64) {
	fp := uint16((rowID ^ (rowID >> 16) ^ (rowID >> 32)) | 1)
	binary.LittleEndian.PutUint16(dst[0:2], fp)
	binary.LittleEndian.PutUint64(dst[2:10], rowID)
	dst[10] = op
	dst[11] = 0
	for c := range NumSecondaryCols {
		binary.LittleEndian.PutUint64(dst[12+c*8:20+c*8], cols[c])
	}
}

func decodeRowPayload(p []byte) (rowID uint64, op uint8, cols [NumSecondaryCols]uint64, ok bool) {
	if len(p) != rowPayloadSize || p[11] != 0 {
		return 0, 0, cols, false
	}
	rowID = binary.LittleEndian.Uint64(p[2:10])
	op = p[10]
	if op != opUpsert && op != opDelete {
		return 0, 0, cols, false
	}
	for c := range NumSecondaryCols {
		cols[c] = binary.LittleEndian.Uint64(p[12+c*8 : 20+c*8])
	}
	return rowID, op, cols, true
}

// Upsert commits a single-write row insert/update touching only its primary leaf
// (zero secondary-index WAL, zero double-write) and taxes the unified ledger.
func (e *Engine) Upsert(leafID uint32, rowID uint64, cols [NumSecondaryCols]uint64) error {
	if int(leafID) >= len(e.pendingBytes) {
		return errors.New("compose: leafID out of range")
	}
	e.nextTS++
	encodeRowPayload(&e.recBuf, rowID, opUpsert, cols)
	rec := delta.Record{
		Header: delta.Header{
			LeafID:   leafID,
			CommitTS: e.nextTS,
			OpCount:  1,
			ColMask:  (1 << NumSecondaryCols) - 1,
		},
		Payload: e.recBuf[:],
	}
	return e.commitRecord(leafID, rowID, opUpsert, cols, rec)
}

// Delete commits a single-write logical row deletion and taxes the unified ledger.
func (e *Engine) Delete(leafID uint32, rowID uint64) error {
	if int(leafID) >= len(e.pendingBytes) {
		return errors.New("compose: leafID out of range")
	}
	var zero [NumSecondaryCols]uint64
	e.nextTS++
	encodeRowPayload(&e.recBuf, rowID, opDelete, zero)
	rec := delta.Record{
		Header: delta.Header{
			LeafID:   leafID,
			CommitTS: e.nextTS,
			OpCount:  1,
			Flags:    delta.FlagDelete,
		},
		Payload: e.recBuf[:],
	}
	return e.commitRecord(leafID, rowID, opDelete, zero, rec)
}

func (e *Engine) commitRecord(leafID uint32, rowID uint64, op uint8, cols [NumSecondaryCols]uint64, rec delta.Record) error {
	prevFolds := e.dlog.Stats().FoldCount
	prevDev := e.dlog.Stats().DeviceBytesWritten

	if _, err := e.dlog.Commit(rec); err != nil {
		return err
	}
	writeBytes := e.dlog.Stats().DeviceBytesWritten - prevDev
	e.commits++

	e.applyMemoryMutation(leafID, rowID, op, cols)

	// DirectBetaFold mode lets (β, WA) tests observe raw β folding directly.
	if e.cfg.DirectBetaFold {
		if e.dlog.Stats().FoldCount > prevFolds {
			e.foldDerivedLeaf(leafID)
			e.foldsDone++
		}
		return nil
	}

	// Amortized ledger-governed debt & bounded maintenance tax (strict max_io_ratio <= 1 + τ).
	encLen := uint64(delta.EncodedSize(len(rec.Payload)))
	e.pendingBytes[leafID] += encLen
	e.ldgr.ReportDebt(ledger.ClassDeltaFold, uint64(leafID), e.pendingBytes[leafID], uint64(e.nextTS))

	taxRes := e.ldgr.RecordCommit(encLen, e.retireFn)
	e.taxIO += taxRes.IOSpent
	if taxRes.ActiveDebtBytes > e.maxDebtObs {
		e.maxDebtObs = taxRes.ActiveDebtBytes
	}
	if encLen > 0 {
		ratio := float64(writeBytes+taxRes.IOSpent) / float64(encLen)
		if ratio > e.maxIORatio {
			e.maxIORatio = ratio
		}
	}
	return nil
}

func (e *Engine) applyMemoryMutation(leafID uint32, rowID uint64, op uint8, cols [NumSecondaryCols]uint64) {
	e.ensureRowCap(rowID)
	// Suppress any stale entry inside a previously folded leaf.
	if fp := e.foldedPos[rowID]; fp.valid {
		if fl := e.foldedRef[fp.leafID]; fl != nil && int(fp.pos) < len(fl.Live) {
			fl.Live[fp.pos] = false
		}
		e.foldedPos[rowID].valid = false
	}

	if op == opDelete {
		e.rows[rowID] = Row{RowID: rowID, LeafID: leafID, Deleted: true, Present: true}
		e.removePending(rowID)
		return
	}

	// Track membership inside leafRowIDs so folds capture all live rows of leafID.
	if !e.rows[rowID].Present || e.rows[rowID].LeafID != leafID {
		e.leafRowIDs[leafID] = append(e.leafRowIDs[leafID], rowID)
	}
	e.rows[rowID] = Row{RowID: rowID, LeafID: leafID, Cols: cols, Deleted: false, Present: true}
	e.addPending(rowID)
}

func (e *Engine) addPending(rowID uint64) {
	if e.pendingPos[rowID] >= 0 {
		return
	}
	e.pendingPos[rowID] = int32(len(e.pendingIDs))
	e.pendingIDs = append(e.pendingIDs, rowID)
}

func (e *Engine) removePending(rowID uint64) {
	pos := e.pendingPos[rowID]
	if pos < 0 {
		return
	}
	lastIdx := len(e.pendingIDs) - 1
	lastID := e.pendingIDs[lastIdx]
	e.pendingIDs[pos] = lastID
	e.pendingPos[lastID] = pos
	e.pendingIDs = e.pendingIDs[:lastIdx]
	e.pendingPos[rowID] = -1
}

// retireEntry implements ledger.RetireFunc. Retires up to budgetBytes of debt
// for the oldest unpinned dirty leaf; folds the leaf once accumulated debt is
// paid off and derives all 6 secondary indexes strictly at fold time.
func (e *Engine) retireEntry(class ledger.Class, id uint64, budgetBytes uint64) (uint64, uint64) {
	if class != ledger.ClassDeltaFold || int(id) >= len(e.pendingBytes) {
		return 0, 0
	}
	lid := uint32(id)
	cur := e.pendingBytes[lid]
	if cur == 0 || budgetBytes == 0 {
		return 0, 0
	}
	pay := min(cur, budgetBytes)
	e.pendingBytes[lid] -= pay
	if e.pendingBytes[lid] == 0 {
		e.foldDerivedLeaf(lid)
		e.dlog.Index().DeleteLeaf(lid)
		e.foldsDone++
	}
	return pay, pay
}

// Maintain drains oldest-deadline unpinned debt using the given I/O budget.
func (e *Engine) Maintain(budgetBytes uint64) ledger.CommitTaxResult {
	res := e.ldgr.Maintain(budgetBytes, e.retireFn)
	e.taxIO += res.IOSpent
	return res
}

// PinLeafDebt pins leafID's debt for an active long-running reader snapshot.
func (e *Engine) PinLeafDebt(leafID uint32) bool {
	return e.ldgr.PinDebt(ledger.ClassDeltaFold, uint64(leafID))
}

// UnpinLeafDebt releases a snapshot pin on leafID's debt.
func (e *Engine) UnpinLeafDebt(leafID uint32) bool {
	return e.ldgr.UnpinDebt(ledger.ClassDeltaFold, uint64(leafID))
}

// foldDerivedLeaf materializes all live rows of leafID into a derive.FoldedLeaf
// and updates all 6 derived secondary indexes strictly at fold time.
func (e *Engine) foldDerivedLeaf(leafID uint32) {
	rawIDs := e.leafRowIDs[leafID]
	if len(rawIDs) == 0 {
		return
	}
	liveIDs := make([]uint64, 0, len(rawIDs))
	colCodes := make([][]uint64, NumSecondaryCols)
	for c := range NumSecondaryCols {
		colCodes[c] = make([]uint64, 0, len(rawIDs))
	}
	for _, rid := range rawIDs {
		r := e.rows[rid]
		if !r.Present || r.Deleted || r.LeafID != leafID {
			continue
		}
		liveIDs = append(liveIDs, rid)
		for c := range NumSecondaryCols {
			colCodes[c] = append(colCodes[c], r.Cols[c])
		}
	}
	liveMask := make([]bool, len(liveIDs))
	for i, rid := range liveIDs {
		liveMask[i] = true
		e.removePending(rid)
		e.foldedPos[rid] = leafRowPos{leafID: leafID, pos: int32(i), valid: true}
	}
	fl := &derive.FoldedLeaf{
		ID:       uint64(leafID),
		RowIDs:   liveIDs,
		ColCodes: colCodes,
		Live:     liveMask,
	}
	e.leafRowIDs[leafID] = liveIDs
	e.foldedRef[leafID] = fl
	e.derived.FoldLeaf(fl)
	if e.derived.RunCount() > 8 {
		e.derived.MergeRuns(4096)
	}
}

// Get returns the committed Row for rowID in O(1) with 0 B/op, 0 allocs/op warm.
func (e *Engine) Get(rowID uint64) (Row, bool) {
	if int(rowID) >= len(e.rows) {
		return Row{}, false
	}
	r := e.rows[rowID]
	if !r.Present || r.Deleted {
		return Row{}, false
	}
	return r, true
}

func (e *Engine) collectPendingCol(col uint16, code uint64, dst []uint64) []uint64 {
	if int(col) >= NumSecondaryCols {
		return dst
	}
	for _, rid := range e.pendingIDs {
		r := e.rows[rid]
		if r.Present && !r.Deleted && r.Cols[col] == code {
			dst = append(dst, rid)
		}
	}
	return dst
}

// LookupSecondary returns all live rowIDs where Cols[col] == code, unioning
// folded derived runs and pending delta rows (0 B/op, 0 allocs/op warm).
func (e *Engine) LookupSecondary(col uint16, code uint64, dst []uint64, sc *LookupScratch) []uint64 {
	return e.derived.LookupInto(col, code, e.pendFn, dst, &sc.derive)
}

// RecoverFromDisk replays all valid CRC32C-checked VDR1 records from disk,
// stopping atomically at the first torn or corrupted tail record, and rebuilds
// both primary rows and all 6 derived secondary indexes from scratch.
func RecoverFromDisk(disk *sim.Disk, cfg EngineConfig) (*Engine, delta.ReplayResult, error) {
	e, err := NewEngine(disk, cfg)
	if err != nil {
		return nil, delta.ReplayResult{}, err
	}
	var foldedLeaves []uint32
	foldedSeen := make(map[uint32]struct{})
	res, err := delta.Replay(e.bio, 1, e.dlog.Index(), func(rv delta.RecordView) error {
		if rv.Header.Flags&delta.FlagFoldMarker != 0 {
			if _, ok := foldedSeen[rv.Header.LeafID]; !ok {
				foldedSeen[rv.Header.LeafID] = struct{}{}
				foldedLeaves = append(foldedLeaves, rv.Header.LeafID)
			}
			return nil
		}
		rid, op, cols, ok := decodeRowPayload(rv.Payload)
		if !ok {
			return delta.ErrCorrupt
		}
		e.applyMemoryMutation(rv.Header.LeafID, rid, op, cols)
		if rv.Header.CommitTS > e.nextTS {
			e.nextTS = rv.Header.CommitTS
		}
		return nil
	})
	if err != nil {
		return nil, res, err
	}
	slices.Sort(foldedLeaves)
	for _, lid := range foldedLeaves {
		e.foldDerivedLeaf(lid)
	}
	return e, res, nil
}

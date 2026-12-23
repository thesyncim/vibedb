package driver

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/compose"
	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/extent"
	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/ledger"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/sim"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	// ErrLocalTableClosed reports operations invoked after Close.
	ErrLocalTableClosed = errors.New("driver: local accelerated table closed")
	// ErrLocalTableConfig reports invalid LocalTableConfig parameters.
	ErrLocalTableConfig = errors.New("driver: invalid local accelerated table config")
)

// LocalTableConfig configures a goroutine-free LocalAcceleratedTable over a
// durable *durable.Table.
type LocalTableConfig struct {
	// NumLeaves controls the VAC1 algebraic cube bucket count (default 64).
	NumLeaves int
	// LeafSpan maps row IDs into contiguous cube leaves via id / LeafSpan,
	// clamped to [0, NumLeaves-1] (default 64).
	LeafSpan uint64
	// CodeCacheBytes caps executable JIT pages (default exprjit.DefaultCodeCacheBytes).
	CodeCacheBytes int
	// LedgerConfig configures deamortized maintenance debt accounting.
	// Zero value uses ledger.DefaultConfig().
	LedgerConfig ledger.Config
	// SLMBackingPath enables an inline zero-bloat SLM1 slotted extent store
	// backed by SLMBackingPath (synchronous tail ftruncate on delete).
	// Optional; when empty, SLM1 operates in-memory without touching disk.
	SLMBackingPath string
	// DisableSLM disables the inline SLM1 mirror.
	DisableSLM bool
	// DurableOptions are passed directly to durable.Open.
	DurableOptions durable.Options
}

// LocalTableRow is a decoded generic relational row stored in LocalAcceleratedTable.
type LocalTableRow struct {
	ID     uint64
	Metric int64
	Text   []byte
}

// LocalAcceleratedTable is a synchronous, goroutine-free facade composing a
// live durable *durable.Table with:
//   - VAC1 inline algebraic prefix cube (query.AlgebraicCubeIndex)
//   - TRG1 roaring trigram index (internal/index.TrigramIndex)
//   - VART pointer-free SWAR adaptive radix tree (internal/index.ART)
//   - SLM1 zero-bloat slotted extent store (internal/extent.SlottedExtentStore)
//   - UltraEngine unified snapshot builder (WEL1+CWL1+IPM1+MBS1+MVB1+CPC1+BFF1+FRL1)
//   - NVMeGroupCommitWAL optional synchronous group-commit WAL
//   - CTR1 & XCR1 FD-quotient columnar archival (internal/codec)
//   - Compressed-domain execution (RLE, DictJoin, FORRange in internal/pipe)
//   - DPhyp hypergraph CBO join planning (query.OptimizeHypergraph)
//   - Deamortized maintenance debt accounting (internal/ledger.Ledger)
//   - Verified multi-arch native predicate+agg pushdown (internal/exprjit)
//
// Zero background goroutines, zero unsafe, zero CGO, zero VACUUM.
// Not safe for concurrent use without external synchronization.
type LocalAcceleratedTable struct {
	table *durable.Table
	cfg   LocalTableConfig

	cube    *query.AlgebraicCubeIndex
	led     *ledger.Ledger
	jit     *exprjit.CodeCache
	jitProg *exprjit.CompiledProgram
	jitLo   int64
	jitHi   int64
	hasJIT  bool

	// Live pointer-free VART ordered key index & SLM1 zero-bloat extent store.
	art     *index.ART
	slm     *extent.SlottedExtentStore
	nvmeWAL *delta.NVMeGroupCommitWAL

	// Dense live columnar mirror maintained inline for O(1) swap-remove,
	// TRG1 rebuilds, CTR1/XCR1 archival, and zero-alloc exprjit scans.
	slotByID    map[uint64]int
	colIDs      []uint64
	colMetrics  []int64
	colTexts    [][]byte
	dirtyTrg    bool
	dirtyCTR    bool
	trigram     *index.TrigramIndex
	trigramDoc  []uint64 // dense docID -> rowID at last TRG1 build
	pendingIDs  []uint64 // rows inserted/updated since last TRG1 build
	pendingSet  map[uint64]struct{}
	trgScratch  index.TrigramScratch
	trgDocBuf   []uint32
	archiveBuf  []byte
	lastArchive []byte

	// Reusable scratch buffers (0 B/op, 0 allocs/op warm).
	keyBuf     [8]byte
	valBuf     []byte
	rawBuf     []byte
	jitIn      exprjit.EvalInput
	xcrSc      codec.XCR1Scratch
	xcrIDs     []int64
	xcrCols    [3]codec.XCR1Column
	rleSc      pipe.RLEGroupScratch
	dictJoinSc pipe.DictJoinScratch
	dphypSc    *query.HyperDPhypScratch
	closed     bool
}

// OpenLocalAcceleratedTable opens file as a durable *durable.Table and
// initializes all inline acceleration engines synchronously.
func OpenLocalAcceleratedTable(file *os.File, cfg LocalTableConfig) (*LocalAcceleratedTable, error) {
	if file == nil {
		return nil, ErrLocalTableConfig
	}
	if cfg.NumLeaves <= 0 {
		cfg.NumLeaves = 64
	}
	if cfg.LeafSpan == 0 {
		cfg.LeafSpan = 64
	}
	if cfg.CodeCacheBytes <= 0 {
		cfg.CodeCacheBytes = exprjit.DefaultCodeCacheBytes
	}
	lcfg := cfg.LedgerConfig
	if lcfg == (ledger.Config{}) {
		lcfg = ledger.DefaultConfig()
	}
	if err := lcfg.Validate(); err != nil {
		return nil, err
	}

	opts := cfg.DurableOptions
	opts.OpaqueValues = true
	st, err := file.Stat()
	if err != nil {
		return nil, err
	}
	var tbl *durable.Table
	if st.Size() == 0 {
		tbl, err = durable.Create(file, opts)
	} else {
		tbl, err = durable.Open(file, opts)
	}
	if err != nil {
		return nil, err
	}
	cube, err := query.NewAlgebraicCubeIndex(cfg.NumLeaves)
	if err != nil {
		_ = tbl.Close()
		return nil, err
	}
	led, err := ledger.New(lcfg)
	if err != nil {
		_ = tbl.Close()
		return nil, err
	}

	var slm *extent.SlottedExtentStore
	if !cfg.DisableSLM {
		slm, err = extent.NewSlottedExtentStore(extent.SLMConfig{
			ExtentSlots:     64,
			InitialCapacity: 256,
			ValBitWidth:     64,
			BackingPath:     cfg.SLMBackingPath,
		})
		if err != nil {
			_ = tbl.Close()
			return nil, err
		}
	}

	return &LocalAcceleratedTable{
		table:      tbl,
		cfg:        cfg,
		cube:       cube,
		led:        led,
		jit:        exprjit.NewCodeCache(cfg.CodeCacheBytes),
		art:        index.NewART(256),
		slm:        slm,
		dphypSc:    query.NewHyperDPhypScratch(64),
		slotByID:   make(map[uint64]int, 256),
		pendingSet: make(map[uint64]struct{}, 64),
	}, nil
}

// Close releases the compiled JIT handle, closes the code cache, and closes
// the underlying durable *durable.Table. Safe to call multiple times.
func (t *LocalAcceleratedTable) Close() error {
	if t == nil || t.closed {
		return nil
	}
	t.closed = true
	if t.jitProg != nil {
		t.jitProg.Release()
		t.jitProg = nil
		t.hasJIT = false
	}
	if t.jit != nil {
		t.jit.Close()
	}
	if t.nvmeWAL != nil {
		_ = t.nvmeWAL.Close()
		t.nvmeWAL = nil
	}
	if t.slm != nil {
		_ = t.slm.Close()
		t.slm = nil
	}
	return t.table.Close()
}

// Len returns the current live row count.
func (t *LocalAcceleratedTable) Len() int {
	if t == nil {
		return 0
	}
	return len(t.colIDs)
}

func (t *LocalAcceleratedTable) leafForID(id uint64) int {
	l := id / t.cfg.LeafSpan
	if l >= uint64(t.cfg.NumLeaves) {
		return t.cfg.NumLeaves - 1
	}
	return int(l)
}

func (t *LocalAcceleratedTable) encodeKey(id uint64) []byte {
	binary.BigEndian.PutUint64(t.keyBuf[:], id)
	return t.keyBuf[:]
}

func (t *LocalAcceleratedTable) encodeVal(metric int64, text []byte) []byte {
	need := 8 + len(text)
	t.valBuf = slices.Grow(t.valBuf[:0], need)[:need]
	binary.LittleEndian.PutUint64(t.valBuf[0:8], uint64(metric))
	copy(t.valBuf[8:], text)
	return t.valBuf
}

func (t *LocalAcceleratedTable) rescanCubeLeaf(leaf int) error {
	s := query.EmptyCubeLeafSummary()
	for i, id := range t.colIDs {
		if t.leafForID(id) == leaf {
			s = s.Merge(singleCubeSummary(t.colMetrics[i]))
		}
	}
	return t.cube.SetLeaf(leaf, s)
}

// Put inserts or updates row (id, metric, text) durably in *durable.Table and
// synchronously updates the VAC1 cube, columnar mirror, trigram delta set, and
// maintenance debt ledger (zero background goroutines).
func (t *LocalAcceleratedTable) Put(id uint64, metric int64, text []byte) error {
	if t == nil || t.closed {
		return ErrLocalTableClosed
	}
	key := t.encodeKey(id)
	val := t.encodeVal(metric, text)
	if err := t.table.Update(func(b *durable.WriteBatch) error {
		return b.Put(key, val)
	}); err != nil {
		return err
	}

	leaf := t.leafForID(id)
	debtBytes := uint64(16 + len(text))
	if slot, exists := t.slotByID[id]; exists {
		oldMetric := t.colMetrics[slot]
		oldLeaf := leaf // id unchanged -> same leaf
		needRescan, err := t.cube.UpdateRow(oldLeaf, oldMetric, metric)
		if err != nil {
			return err
		}
		t.colMetrics[slot] = metric
		t.colTexts[slot] = append(t.colTexts[slot][:0], text...)
		if needRescan {
			if err := t.rescanCubeLeaf(oldLeaf); err != nil {
				return err
			}
		}
	} else {
		if err := t.cube.InsertRow(leaf, metric); err != nil {
			return err
		}
		slot = len(t.colIDs)
		t.slotByID[id] = slot
		t.colIDs = append(t.colIDs, id)
		t.colMetrics = append(t.colMetrics, metric)
		cp := make([]byte, len(text))
		copy(cp, text)
		t.colTexts = append(t.colTexts, cp)
	}

	if t.art != nil {
		t.art.Put(key, uint64(metric))
	}
	if t.slm != nil {
		if err := t.slm.Put(id, uint64(metric)); err != nil {
			return err
		}
	}

	if _, seen := t.pendingSet[id]; !seen {
		t.pendingSet[id] = struct{}{}
		t.pendingIDs = append(t.pendingIDs, id)
	}
	t.dirtyTrg = true
	t.dirtyCTR = true
	t.reportMutationDebt(debtBytes)
	return nil
}

// Delete removes row id durably from *durable.Table and updates all inline
// acceleration structures synchronously. Returns true if the row existed.
func (t *LocalAcceleratedTable) Delete(id uint64) (bool, error) {
	if t == nil || t.closed {
		return false, ErrLocalTableClosed
	}
	slot, exists := t.slotByID[id]
	if !exists {
		return false, nil
	}
	key := t.encodeKey(id)
	if err := t.table.Update(func(b *durable.WriteBatch) error {
		return b.Delete(key)
	}); err != nil {
		return false, err
	}

	leaf := t.leafForID(id)
	oldMetric := t.colMetrics[slot]
	needRescan, err := t.cube.DeleteRow(leaf, oldMetric)
	if err != nil {
		return false, err
	}

	// Swap-remove from dense columnar mirror in O(1).
	last := len(t.colIDs) - 1
	if slot != last {
		movedID := t.colIDs[last]
		t.colIDs[slot] = movedID
		t.colMetrics[slot] = t.colMetrics[last]
		t.colTexts[slot] = t.colTexts[last]
		t.slotByID[movedID] = slot
	}
	t.colIDs = t.colIDs[:last]
	t.colMetrics = t.colMetrics[:last]
	t.colTexts[last] = nil
	t.colTexts = t.colTexts[:last]
	delete(t.slotByID, id)
	delete(t.pendingSet, id)
	if needRescan {
		if err := t.rescanCubeLeaf(leaf); err != nil {
			return false, err
		}
	}

	if t.art != nil {
		t.art.Delete(key)
	}
	if t.slm != nil {
		if _, err := t.slm.Delete(id); err != nil {
			return false, err
		}
	}

	t.dirtyTrg = true
	t.dirtyCTR = true
	t.reportMutationDebt(16)
	return true, nil
}

const (
	debtIDArchive uint64 = 1
	debtIDTrigram uint64 = 2
)

func (t *LocalAcceleratedTable) reportMutationDebt(bytes uint64) {
	commitNum := t.led.Stats().TotalCommits + 1
	t.led.ReportDebt(ledger.ClassDeltaFold, debtIDArchive, bytes, commitNum)
	t.led.ReportDebt(ledger.ClassIndexMerge, debtIDTrigram, bytes, commitNum)
	// Charge bounded commit tax bookkeeping without forcing full rebuilds on every write.
	t.led.RecordCommit(bytes, nil)
}

// Get reads row id directly from the durable *durable.Table snapshot.
func (t *LocalAcceleratedTable) Get(id uint64, textDst []byte) (metric int64, text []byte, ok bool, err error) {
	if t == nil || t.closed {
		return 0, textDst[:0], false, ErrLocalTableClosed
	}
	snap, err := t.table.Snapshot()
	if err != nil {
		return 0, textDst[:0], false, err
	}
	defer func() { _ = snap.Close() }()

	t.rawBuf, ok, err = snap.AppendRaw(t.rawBuf[:0], t.encodeKey(id))
	if err != nil || !ok {
		return 0, textDst[:0], false, err
	}
	if len(t.rawBuf) < 8 {
		return 0, textDst[:0], false, nil
	}
	metric = int64(binary.LittleEndian.Uint64(t.rawBuf[0:8]))
	text = append(textDst[:0], t.rawBuf[8:]...)
	return metric, text, true, nil
}

func singleCubeSummary(v int64) query.CubeLeafSummary {
	var hi uint64
	if v < 0 {
		hi = ^uint64(0)
	}
	absV := uint64(v)
	if v < 0 {
		absV = uint64(-v)
	}
	sqHi, sqLo := bits.Mul64(absV, absV)
	return query.CubeLeafSummary{
		Count: 1,
		Sum:   query.CubeU128{Lo: uint64(v), Hi: hi},
		SumSq: query.CubeU192{Lo: sqLo, Mid: sqHi},
		Min:   v,
		Max:   v,
	}
}

// RangeCube summarizes metric over closed row-ID range [loID, hiID] using the
// VAC1 algebraic prefix cube for interior leaves in O(log L) and exact boundary
// filtering for partial edge leaves. Allocates 0 B/op, 0 allocs/op warm.
func (t *LocalAcceleratedTable) RangeCube(loID, hiID uint64) (query.CubeLeafSummary, error) {
	if t == nil || t.closed {
		return query.EmptyCubeLeafSummary(), ErrLocalTableClosed
	}
	if hiID < loID {
		return query.EmptyCubeLeafSummary(), nil
	}
	loLeaf := t.leafForID(loID)
	hiLeaf := t.leafForID(hiID)
	lastLeaf := t.cfg.NumLeaves - 1
	// Scan boundary leaves when the interval cuts inside a leaf or touches the
	// clamped tail bucket (which holds all IDs >= NumLeaves*LeafSpan).
	needLeft := loID%t.cfg.LeafSpan != 0 || loLeaf == lastLeaf || loLeaf == hiLeaf
	needRight := hiLeaf != loLeaf && ((hiID+1)%t.cfg.LeafSpan != 0 || hiLeaf == lastLeaf)

	out := query.EmptyCubeLeafSummary()
	if needLeft {
		for i, id := range t.colIDs {
			if id >= loID && id <= hiID && t.leafForID(id) == loLeaf {
				out = out.Merge(singleCubeSummary(t.colMetrics[i]))
			}
		}
	}
	midLo := loLeaf
	if needLeft {
		midLo++
	}
	midHi := hiLeaf
	if needRight {
		midHi--
	}
	if midLo <= midHi {
		mid, err := t.cube.QueryLeaves(midLo, midHi)
		if err != nil {
			return query.EmptyCubeLeafSummary(), err
		}
		out = out.Merge(mid)
	}
	if needRight {
		for i, id := range t.colIDs {
			if id >= loID && id <= hiID && t.leafForID(id) == hiLeaf {
				out = out.Merge(singleCubeSummary(t.colMetrics[i]))
			}
		}
	}
	return out, nil
}

// BuildTrigram synchronously builds/refreshes the TRG1 roaring trigram index
// over all live row texts and clears pending delta entries.
func (t *LocalAcceleratedTable) BuildTrigram() error {
	if t == nil || t.closed {
		return ErrLocalTableClosed
	}
	t.trigram = index.BuildTrigramIndex(t.colTexts)
	t.trigramDoc = slices.Grow(t.trigramDoc[:0], len(t.colIDs))[:len(t.colIDs)]
	copy(t.trigramDoc, t.colIDs)
	clear(t.pendingSet)
	t.pendingIDs = t.pendingIDs[:0]
	t.dirtyTrg = false
	return nil
}

// LikeTrigram executes an exact unanchored substring query (`LIKE '%needle%'`)
// using the TRG1 roaring trigram index plus exact live verification over any
// rows inserted/updated since the last BuildTrigram/Maintain. Zero false
// positives and zero stale hits from deleted or updated rows.
func (t *LocalAcceleratedTable) LikeTrigram(needle []byte, dst []uint64) ([]uint64, error) {
	if t == nil || t.closed {
		return dst[:0], ErrLocalTableClosed
	}
	dst = dst[:0]
	if t.trigram == nil {
		// Fallback exact scan before first build.
		for i, txt := range t.colTexts {
			if bytes.Contains(txt, needle) {
				dst = append(dst, t.colIDs[i])
			}
		}
		return dst, nil
	}

	if len(needle) < 3 {
		for i, txt := range t.colTexts {
			if bytes.Contains(txt, needle) {
				dst = append(dst, t.colIDs[i])
			}
		}
		return dst, nil
	}

	// Reuse t.trgDocBuf so warm LikeTrigram runs at 0 B/op, 0 allocs/op.
	t.trgDocBuf = t.trigram.QueryLikeInto(needle, func(docID uint32) bool {
		if int(docID) >= len(t.trigramDoc) {
			return false
		}
		rowID := t.trigramDoc[docID]
		// Exclude rows deleted or modified since last build (modified rows are
		// checked via pendingIDs below so zero duplicates occur).
		if _, pending := t.pendingSet[rowID]; pending {
			return false
		}
		slot, live := t.slotByID[rowID]
		if !live {
			return false
		}
		return bytes.Contains(t.colTexts[slot], needle)
	}, t.trgDocBuf[:0], &t.trgScratch)
	for _, docID := range t.trgDocBuf {
		dst = append(dst, t.trigramDoc[docID])
	}
	// Check newly inserted/updated rows since last TRG1 build for exact parity.
	for _, rowID := range t.pendingIDs {
		if slot, live := t.slotByID[rowID]; live && bytes.Contains(t.colTexts[slot], needle) {
			dst = append(dst, rowID)
		}
	}
	return dst, nil
}

// ArchiveCTR1 snapshots all live rows into a CRC32C-authenticated CTR1 columnar
// archive frame (codec.EncodeTreeInto) appended to dst[:0].
func (t *LocalAcceleratedTable) ArchiveCTR1(dst []byte) ([]byte, codec.TreeStats, error) {
	if t == nil || t.closed {
		return dst[:0], codec.TreeStats{}, ErrLocalTableClosed
	}
	idsI64 := make([]int64, len(t.colIDs))
	for i, id := range t.colIDs {
		idsI64[i] = int64(id)
	}
	cols := []codec.TreeColumn{
		{Kind: codec.TreeInt64, Ints: idsI64},
		{Kind: codec.TreeInt64, Ints: t.colMetrics},
		{Kind: codec.TreeBytes, Bytes: t.colTexts},
	}
	frame, stats, err := codec.EncodeTreeInto(dst[:0], cols)
	if err != nil {
		return dst[:0], codec.TreeStats{}, err
	}
	t.dirtyCTR = false
	return frame, stats, nil
}

// LastArchive returns the most recent CTR1 snapshot produced by Maintain.
func (t *LocalAcceleratedTable) LastArchive() []byte {
	return t.lastArchive
}

// Maintain is the explicit goroutine-free host maintenance hook that retires
// oldest-deadline ledger debt up to budgetBytes, rebuilding TRG1 or refreshing
// the CTR1 snapshot inline as debt is retired.
func (t *LocalAcceleratedTable) Maintain(budgetBytes uint64) ledger.CommitTaxResult {
	if t == nil || t.closed {
		return ledger.CommitTaxResult{}
	}
	return t.led.Maintain(budgetBytes, func(class ledger.Class, id uint64, entryBudget uint64) (uint64, uint64) {
		switch class {
		case ledger.ClassIndexMerge:
			if t.dirtyTrg {
				if err := t.BuildTrigram(); err != nil {
					return 0, 0
				}
			}
			return entryBudget, entryBudget
		case ledger.ClassDeltaFold:
			if t.dirtyCTR {
				frame, _, err := t.ArchiveCTR1(t.archiveBuf[:0])
				if err != nil {
					return 0, 0
				}
				t.archiveBuf = frame
				t.lastArchive = frame
			}
			return entryBudget, entryBudget
		default:
			return 0, 0
		}
	})
}

// LedgerStats returns a snapshot of the deamortized maintenance debt ledger.
func (t *LocalAcceleratedTable) LedgerStats() ledger.Stats {
	if t == nil {
		return ledger.Stats{}
	}
	return t.led.Stats()
}

// JITAgg executes verified native (or interpreter fallback under -tags nojit)
// predicate+aggregation pushdown:
//
//	SELECT COUNT(*), SUM(metric), MIN(metric), MAX(metric)
//	WHERE metric >= minMetric AND metric <= maxMetric
//
// Returns (result, usedNative, err). Warm calls with repeated (minMetric,
// maxMetric) allocate 0 B/op, 0 allocs/op.
func (t *LocalAcceleratedTable) JITAgg(minMetric, maxMetric int64) (exprjit.EvalResult, bool, error) {
	if t == nil || t.closed {
		return exprjit.EvalResult{}, false, ErrLocalTableClosed
	}
	if !t.hasJIT || t.jitLo != minMetric || t.jitHi != maxMetric {
		prog := &exprjit.Program{
			NumCols: 1,
			Nodes: []exprjit.Node{
				{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
				{Op: exprjit.OpConstI64, Imm: minMetric, A: -1, B: -1, C: -1},
				{Op: exprjit.OpConstI64, Imm: maxMetric, A: -1, B: -1, C: -1},
				{Op: exprjit.OpBetween, A: 0, B: 1, C: 2},
			},
			FilterNode: 3,
			ValueNode:  0,
			GroupCol:   -1,
			Sink:       exprjit.SinkMinMaxSumCount,
		}
		cp, err := t.jit.Compile(prog)
		if err != nil {
			return exprjit.EvalResult{}, false, err
		}
		if t.jitProg != nil {
			t.jitProg.Release()
		}
		t.jitProg = cp
		t.jitLo = minMetric
		t.jitHi = maxMetric
		t.hasJIT = true
	}

	var res exprjit.EvalResult
	t.jitIn.RowCount = len(t.colMetrics)
	t.jitIn.Cols[0] = t.colMetrics
	if err := t.jitProg.Eval(&t.jitIn, &res); err != nil {
		return exprjit.EvalResult{}, false, err
	}
	return res, t.jitProg.IsNative(), nil
}

// SeekGEART returns the smallest live row ID >= minID and its metric using the
// pointer-free VART SWAR adaptive radix tree (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) SeekGEART(minID uint64) (id uint64, metric int64, ok bool) {
	if t == nil || t.closed || t.art == nil {
		return 0, 0, false
	}
	foundKey, val, found := t.art.SeekGE(t.encodeKey(minID))
	if !found || len(foundKey) != 8 {
		return 0, 0, false
	}
	return binary.BigEndian.Uint64(foundKey), int64(val), true
}

// RangeScanART scans [loID, hiID] in ascending key order via the VART SWAR
// adaptive radix tree (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) RangeScanART(loID, hiID uint64, fn func(id uint64, metric int64) bool) {
	if t == nil || t.closed || t.art == nil || hiID < loID {
		return
	}
	var loBuf, hiBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], loID)
	binary.BigEndian.PutUint64(hiBuf[:], hiID)
	t.art.RangeScan(loBuf[:], hiBuf[:], func(key []byte, val uint64) bool {
		if len(key) != 8 {
			return false
		}
		return fn(binary.BigEndian.Uint64(key), int64(val))
	})
}

// SLMStats returns zero-bloat SLM1 slotted extent store metrics.
func (t *LocalAcceleratedTable) SLMStats() extent.SLMStats {
	if t == nil || t.slm == nil {
		return extent.SLMStats{}
	}
	return t.slm.Stats()
}

// SLMGet reads metric directly from the inline SLM1 extent store.
func (t *LocalAcceleratedTable) SLMGet(id uint64) (int64, bool) {
	if t == nil || t.slm == nil {
		return 0, false
	}
	v, ok := t.slm.Get(id)
	return int64(v), ok
}

// SLMSeal seals and tail-reclaims the inline SLM1 extent store synchronously.
func (t *LocalAcceleratedTable) SLMSeal() error {
	if t == nil || t.closed {
		return ErrLocalTableClosed
	}
	if t.slm == nil {
		return nil
	}
	return t.slm.Seal()
}

// ArchiveXCR1 snapshots live rows into a CRC32C-authenticated XCR1 FD-quotient
// columnar archive frame appended to dst[:0] (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) ArchiveXCR1(dst []byte) ([]byte, error) {
	if t == nil || t.closed {
		return dst[:0], ErrLocalTableClosed
	}
	n := len(t.colIDs)
	if cap(t.xcrIDs) < n {
		t.xcrIDs = make([]int64, n)
	} else {
		t.xcrIDs = t.xcrIDs[:n]
	}
	for i, id := range t.colIDs {
		t.xcrIDs[i] = int64(id)
	}
	t.xcrCols[0] = codec.XCR1Column{Kind: codec.XCR1Int64, Ints: t.xcrIDs}
	t.xcrCols[1] = codec.XCR1Column{Kind: codec.XCR1Int64, Ints: t.colMetrics}
	t.xcrCols[2] = codec.XCR1Column{Kind: codec.XCR1Bytes, Bytes: t.colTexts}
	return codec.EncodeXCR1Into(dst[:0], t.xcrCols[:], &t.xcrSc)
}

// BuildUltraSnapshot builds a unified compose.UltraEngine snapshot composing
// WEL1+CWL1+IPM1+MBS1+MVB1+CPC1+BFF1+FRL1 over the table's live numeric columns.
func (t *LocalAcceleratedTable) BuildUltraSnapshot(disk *sim.Disk) (*compose.UltraEngine, error) {
	if t == nil || t.closed {
		return nil, ErrLocalTableClosed
	}
	n := len(t.colIDs)
	if n == 0 {
		return nil, ErrLocalTableConfig
	}
	col0 := make([]uint64, n)
	col1 := make([]uint64, n)
	for i := range n {
		col0[i] = uint64(t.colMetrics[i])
		col1[i] = t.colIDs[i]
	}
	return compose.NewUltraEngine(compose.Config{
		Rows:      n,
		ColWidths: []uint8{64, 64},
	}, [][]uint64{col0, col1}, disk)
}

// AttachNVMeWAL opens a synchronous NVMeGroupCommitWAL on io (zero goroutines).
func (t *LocalAcceleratedTable) AttachNVMeWAL(io delta.BlockIO, cfg delta.NVMeGroupCommitConfig) error {
	if t == nil || t.closed {
		return ErrLocalTableClosed
	}
	w, err := delta.OpenNVMeGroupCommitWAL(io, cfg)
	if err != nil {
		return err
	}
	if t.nvmeWAL != nil {
		_ = t.nvmeWAL.Close()
	}
	t.nvmeWAL = w
	return nil
}

// CommitNVMeWAL appends and commits one mutation through the attached NVMe WAL.
func (t *LocalAcceleratedTable) CommitNVMeWAL(leafID uint32, key uint64, before, after []uint64) (uint64, error) {
	if t == nil || t.closed {
		return 0, ErrLocalTableClosed
	}
	if t.nvmeWAL == nil {
		return 0, ErrLocalTableConfig
	}
	return t.nvmeWAL.CommitTx(leafID, key, before, after)
}

// NVMeWALStats returns counters from the attached NVMe group-commit WAL.
func (t *LocalAcceleratedTable) NVMeWALStats() delta.NVMeGroupCommitStats {
	if t == nil || t.nvmeWAL == nil {
		return delta.NVMeGroupCommitStats{}
	}
	return t.nvmeWAL.Stats()
}

// RLEGroupSumCountMinMax runs compressed-domain O(runs) grouped aggregation
// using reusable table scratch (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) RLEGroupSumCountMinMax(runs []pipe.RLEGroupRun) []pipe.GroupAgg {
	return pipe.RLEGroupSumCountMinMaxInto(runs, &t.rleSc)
}

// DictJoinCount executes compressed-domain dictionary-remapped equi-join
// counting without materializing strings (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) DictJoinCount(leftDict [][]byte, leftCodes []uint32, rightDict [][]byte, rightCodes []uint32) uint64 {
	return pipe.DictDomainEquiJoinCountInto(leftDict, leftCodes, -1, rightDict, rightCodes, -1, &t.dictJoinSc)
}

// FORRangeSumCountU16 evaluates range SUM/COUNT directly over FOR-shifted
// uint16 codes without unpacking to int64 (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) FORRangeSumCountU16(codes []uint16, base, lo, hi int64) pipe.FORRangeResult {
	return pipe.FORRangeSumCountU16Into(codes, base, nil, lo, hi)
}

// OptimizeJoinGraph computes an exact DPhyp join plan using reusable scratch
// (0 B/op, 0 allocs/op warm).
func (t *LocalAcceleratedTable) OptimizeJoinGraph(g *query.HyperGraph) (query.HyperPlan, error) {
	if t == nil || t.closed {
		return query.HyperPlan{}, ErrLocalTableClosed
	}
	if t.dphypSc == nil {
		t.dphypSc = query.NewHyperDPhypScratch(64)
	}
	return query.OptimizeHypergraph(g, t.dphypSc)
}

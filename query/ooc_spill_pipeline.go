package query

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync/atomic"
)

const (
	// OOCNodeMem4MiB is the strict 4 MiB per-query/node memory cap preset.
	OOCNodeMem4MiB int64 = 4 << 20
	// OOCNodeMem16MiB is the strict 16 MiB per-query/node memory cap preset.
	OOCNodeMem16MiB int64 = 16 << 20

	oocAggRowBytes = 40
	oocKVRowBytes  = 16
	oocMaxMergeFan = 32
)

// OOCPipelineStats summarizes end-to-end execution across one or more
// out-of-core pipeline stages.
type OOCPipelineStats struct {
	MemCapBytes    int64
	PeakAllocated  int64
	SpillBytesRaw  uint64
	SpillBytesDisk uint64
	SpillCount     uint64
	ActiveFiles    int
	RowsEmitted    uint64
}

// OOCPipeline enforces a hard nodemem RAM cap across external Grace hash-join,
// external radix GROUP BY, external k-way merge ORDER BY, and streaming scans.
// All intermediate spills use LZ4-compressed, Castagnoli CRC32C-verified VSP1
// files managed by OOCSpillStore, with guaranteed temp-file cleanup on Close,
// error, or context cancellation.
//
// Invariants:
//   - PeakAllocated <= MemCapBytes holds across every single stage and chained
//     pipeline; each stage releases its memory reservation before the next
//     stage begins.
//   - Any CRC32C mismatch, header corruption, or truncation fails closed with
//     ErrOOCSpillCorrupt or ErrOOCSpillTruncated.
//
// Thread-safety: OOCPipeline safely coordinates budget reservations and spill
// file lifecycle across goroutines; Close is idempotent.
type OOCPipeline struct {
	budget *OOCMemoryBudget
	store  *OOCSpillStore
	closed atomic.Bool
}

// NewOOCPipeline creates an out-of-core pipeline backed by dir with a hard
// memCapBytes limit (floored at 64 KiB by NewOOCMemoryBudget).
func NewOOCPipeline(dir string, memCapBytes int64) (*OOCPipeline, error) {
	budget := NewOOCMemoryBudget(memCapBytes)
	store, err := NewOOCSpillStore(dir, budget)
	if err != nil {
		return nil, err
	}
	return &OOCPipeline{budget: budget, store: store}, nil
}

// Budget returns the shared hard memory budget.
func (p *OOCPipeline) Budget() *OOCMemoryBudget { return p.budget }

// Store returns the underlying VSP1 spill file store.
func (p *OOCPipeline) Store() *OOCSpillStore { return p.store }

// Close immediately closes and removes every active spill file. Safe to call
// multiple times or after cancellation.
func (p *OOCPipeline) Close() error {
	if p == nil || !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	return p.store.Close()
}

func (p *OOCPipeline) checkOpen(ctx context.Context) error {
	if p == nil || p.closed.Load() {
		return ErrOOCClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

// StreamScanBatches reads rows from src in fixed batchRows slices whose memory
// footprint is reserved from p.budget (capped inside memCap/4), honoring
// ctx.Done() and releasing its reservation deterministically on exit.
func (p *OOCPipeline) StreamScanBatches(
	ctx context.Context,
	src func(yield func(OOCRowKV) bool) error,
	batchRows int,
	consume func(batch []OOCRowKV) error,
) (OOCPipelineStats, error) {
	if err := p.checkOpen(ctx); err != nil {
		return OOCPipelineStats{}, err
	}
	maxBatchRows := max(16, int((p.budget.Limit()/4)/oocKVRowBytes))
	if batchRows <= 0 || batchRows > maxBatchRows {
		batchRows = maxBatchRows
	}
	need := int64(batchRows) * oocKVRowBytes
	if !p.budget.Reserve(need) {
		return OOCPipelineStats{}, ErrOOCBudgetExceeded
	}
	defer p.budget.Release(need)

	buf := make([]OOCRowKV, 0, batchRows)
	var emitted uint64
	var cbErr error
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := consume(buf); err != nil {
			return err
		}
		emitted += uint64(len(buf))
		buf = buf[:0]
		return nil
	}
	srcErr := src(func(row OOCRowKV) bool {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				cbErr = err
				return false
			}
		}
		buf = append(buf, row)
		if len(buf) >= batchRows {
			if err := flush(); err != nil {
				cbErr = err
				return false
			}
		}
		return true
	})
	if cbErr != nil {
		return p.snapshotStats(0, 0, emitted), cbErr
	}
	if srcErr != nil {
		return p.snapshotStats(0, 0, emitted), srcErr
	}
	if err := flush(); err != nil {
		return p.snapshotStats(0, 0, emitted), err
	}
	return p.snapshotStats(0, 0, emitted), nil
}

// VerifySpillFile reads every VSP1 block in f verifying magic, version, header
// CRC32C, body CRC32C, bounds, and LZ4 decompression. Fails closed on any
// corruption or truncation.
func (p *OOCPipeline) VerifySpillFile(f *OOCSpillFile, expectedKind uint8) (uint64, error) {
	if f == nil {
		return 0, ErrOOCSpillCorrupt
	}
	r, err := f.OpenReader()
	if err != nil {
		return 0, err
	}
	var totalRows uint64
	for {
		rows, _, err := r.ReadNext(expectedKind)
		if errors.Is(err, io.EOF) {
			return totalRows, nil
		}
		if err != nil {
			return totalRows, err
		}
		totalRows += uint64(rows)
	}
}

func (p *OOCPipeline) snapshotStats(rawBefore, diskBefore, emitted uint64) OOCPipelineStats {
	st := p.store.Stats()
	return OOCPipelineStats{
		MemCapBytes:    p.budget.Limit(),
		PeakAllocated:  p.budget.Peak(),
		SpillBytesRaw:  st.RawBytes - rawBefore,
		SpillBytesDisk: st.StoredBytes - diskBefore,
		SpillCount:     p.budget.Spills(),
		ActiveFiles:    st.ActiveFiles,
		RowsEmitted:    emitted,
	}
}

// Join executes a context-cancellable Grace hash-join inside the pipeline cap.
func (p *OOCPipeline) Join(
	ctx context.Context,
	buildStream, probeStream func(yield func(OOCRowKV) bool) error,
	emit func(key, buildVal, probeVal int64),
) (OOCPipelineStats, error) {
	if err := p.checkOpen(ctx); err != nil {
		return OOCPipelineStats{}, err
	}
	rawBefore, diskBefore := p.store.rawBytes.Load(), p.store.storedBytes.Load()
	var ctxErr error
	var emitted uint64
	bWrap := wrapOOCStreamCtx(ctx, buildStream, &ctxErr)
	pWrap := wrapOOCStreamCtx(ctx, probeStream, &ctxErr)
	_, err := OOCHashJoin(p.store, bWrap, pWrap, func(k, bv, pv int64) {
		emitted++
		if emit != nil {
			emit(k, bv, pv)
		}
	})
	if ctxErr != nil {
		return p.snapshotStats(rawBefore, diskBefore, emitted), ctxErr
	}
	return p.snapshotStats(rawBefore, diskBefore, emitted), err
}

// GroupBy executes a context-cancellable external radix GROUP BY inside the cap.
func (p *OOCPipeline) GroupBy(
	ctx context.Context,
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCAggRow),
) (OOCPipelineStats, error) {
	if err := p.checkOpen(ctx); err != nil {
		return OOCPipelineStats{}, err
	}
	rawBefore, diskBefore := p.store.rawBytes.Load(), p.store.storedBytes.Load()
	var ctxErr error
	var emitted uint64
	_, err := OOCGroupBy(p.store, wrapOOCStreamCtx(ctx, stream, &ctxErr), func(row OOCAggRow) {
		emitted++
		if emit != nil {
			emit(row)
		}
	})
	if ctxErr != nil {
		return p.snapshotStats(rawBefore, diskBefore, emitted), ctxErr
	}
	return p.snapshotStats(rawBefore, diskBefore, emitted), err
}

// OrderBy executes a context-cancellable external k-way merge ORDER BY key.
func (p *OOCPipeline) OrderBy(
	ctx context.Context,
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCRowKV),
) (OOCPipelineStats, error) {
	if err := p.checkOpen(ctx); err != nil {
		return OOCPipelineStats{}, err
	}
	rawBefore, diskBefore := p.store.rawBytes.Load(), p.store.storedBytes.Load()
	var ctxErr error
	var emitted uint64
	_, err := OOCExternalSortInt64(p.store, wrapOOCStreamCtx(ctx, stream, &ctxErr), func(row OOCRowKV) {
		emitted++
		if emit != nil {
			emit(row)
		}
	})
	if ctxErr != nil {
		return p.snapshotStats(rawBefore, diskBefore, emitted), ctxErr
	}
	return p.snapshotStats(rawBefore, diskBefore, emitted), err
}

func wrapOOCStreamCtx(
	ctx context.Context,
	src func(yield func(OOCRowKV) bool) error,
	ctxErr *error,
) func(yield func(OOCRowKV) bool) error {
	return func(yield func(OOCRowKV) bool) error {
		return src(func(r OOCRowKV) bool {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					*ctxErr = err
					return false
				}
			}
			return yield(r)
		})
	}
}

// JoinGroupByOrderBy executes a full 3-stage out-of-core pipeline:
//  1. External Grace hash-join (build ⋈ probe) streaming into a CRC32C-verified
//     VSP1 intermediate spill file (join RAM released before stage 2).
//  2. External radix GROUP BY key (COUNT, SUM, MIN, MAX) streaming into sorted
//     VSP1 aggregate runs (group-by RAM released before stage 3).
//  3. External k-way loser-tree merge ORDER BY key with optional LIMIT early
//     stop (limit <= 0 emits all groups).
//
// Guarantees PeakAllocated <= MemCapBytes across the entire pipeline and zero
// leaked temp files on return, error, or cancellation.
func (p *OOCPipeline) JoinGroupByOrderBy(
	ctx context.Context,
	buildStream, probeStream func(yield func(OOCRowKV) bool) error,
	combine func(key, buildVal, probeVal int64) int64,
	limit int,
	emit func(OOCAggRow),
) (OOCPipelineStats, error) {
	if err := p.checkOpen(ctx); err != nil {
		return OOCPipelineStats{}, err
	}
	rawBefore, diskBefore := p.store.rawBytes.Load(), p.store.storedBytes.Load()

	// Stage 1: Join -> bounded VSP1 KV spill file.
	joinFile, err := p.store.CreateFile()
	if err != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), err
	}
	defer func() {
		if joinFile != nil {
			_ = joinFile.Remove()
		}
	}()

	flushRows := max(64, oocDefaultBlockBytes/oocKVRowBytes)
	jKeys := make([]int64, 0, flushRows)
	jVals := make([]int64, 0, flushRows)
	var jRaw []byte
	var stageErr error
	flushJoin := func() error {
		if len(jKeys) == 0 {
			return nil
		}
		jRaw = oocEncodeKVColumnar(jRaw[:0], jKeys, jVals)
		if err := joinFile.WriteBlock(vsp1KindKV64, uint32(len(jKeys)), jRaw); err != nil {
			return err
		}
		jKeys, jVals = jKeys[:0], jVals[:0]
		return nil
	}
	_, err = p.Join(ctx, buildStream, probeStream, func(k, bv, pv int64) {
		if stageErr != nil {
			return
		}
		v := pv
		if combine != nil {
			v = combine(k, bv, pv)
		}
		jKeys = append(jKeys, k)
		jVals = append(jVals, v)
		if len(jKeys) >= flushRows {
			stageErr = flushJoin()
		}
	})
	if stageErr != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), stageErr
	}
	if err != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), err
	}
	if err := flushJoin(); err != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), err
	}
	jKeys, jVals, jRaw = nil, nil, nil

	// Stage 2: Stream VSP1 join file -> External radix GROUP BY -> sorted VSP1 agg runs.
	runRows := max(64, int((p.budget.Limit()/4)/oocAggRowBytes))
	var runs []*OOCSpillFile
	defer func() {
		for _, rf := range runs {
			if rf != nil {
				_ = rf.Remove()
			}
		}
	}()
	var runBuf []OOCAggRow
	var runRaw []byte
	flushAggRun := func() error {
		if len(runBuf) == 0 {
			return nil
		}
		slices.SortFunc(runBuf, func(a, b OOCAggRow) int {
			if a.Key < b.Key {
				return -1
			}
			if a.Key > b.Key {
				return 1
			}
			return 0
		})
		rf, err := p.store.CreateFile()
		if err != nil {
			return err
		}
		runRaw = oocEncodeAggColumnar(runRaw[:0], runBuf)
		if err := rf.WriteBlock(vsp1KindAgg64, uint32(len(runBuf)), runRaw); err != nil {
			_ = rf.Remove()
			return err
		}
		runs = append(runs, rf)
		runBuf = runBuf[:0]
		return nil
	}

	readJoin := func(yield func(OOCRowKV) bool) error {
		r, err := joinFile.OpenReader()
		if err != nil {
			return err
		}
		var rk, rv []int64
		for {
			rows, data, err := r.ReadNext(vsp1KindKV64)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := oocDecodeKVColumnar(data, rows, &rk, &rv); err != nil {
				return err
			}
			for i := range int(rows) {
				if !yield(OOCRowKV{Key: rk[i], Val: rv[i]}) {
					return nil
				}
			}
		}
	}
	var aggErr error
	_, err = p.GroupBy(ctx, readJoin, func(row OOCAggRow) {
		if aggErr != nil {
			return
		}
		runBuf = append(runBuf, row)
		if len(runBuf) >= runRows {
			aggErr = flushAggRun()
		}
	})
	_ = joinFile.Remove()
	joinFile = nil
	if aggErr != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), aggErr
	}
	if err != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), err
	}
	if err := flushAggRun(); err != nil {
		return p.snapshotStats(rawBefore, diskBefore, 0), err
	}
	runBuf, runRaw = nil, nil

	// Stage 3: Multi-pass bounded k-way loser-tree merge over sorted VSP1 agg runs.
	var emitted uint64
	mergeErr := p.mergeAggRuns(ctx, runs, limit, func(row OOCAggRow) {
		emitted++
		if emit != nil {
			emit(row)
		}
	})
	for _, rf := range runs {
		if rf != nil {
			_ = rf.Remove()
		}
	}
	runs = nil
	if mergeErr != nil {
		return p.snapshotStats(rawBefore, diskBefore, emitted), mergeErr
	}
	return p.snapshotStats(rawBefore, diskBefore, emitted), nil
}

func (p *OOCPipeline) mergeAggRuns(ctx context.Context, runs []*OOCSpillFile, limit int, emit func(OOCAggRow)) error {
	for len(runs) > oocMaxMergeFan {
		if err := ctx.Err(); err != nil {
			return err
		}
		group := runs[:oocMaxMergeFan]
		merged, err := p.store.CreateFile()
		if err != nil {
			return err
		}
		var outBuf []OOCAggRow
		var raw []byte
		blockRows := max(64, oocDefaultBlockBytes/oocAggRowBytes)
		var wErr error
		if err := p.kwayMergeAgg(ctx, group, 0, func(row OOCAggRow) {
			if wErr != nil {
				return
			}
			outBuf = append(outBuf, row)
			if len(outBuf) >= blockRows {
				raw = oocEncodeAggColumnar(raw[:0], outBuf)
				wErr = merged.WriteBlock(vsp1KindAgg64, uint32(len(outBuf)), raw)
				outBuf = outBuf[:0]
			}
		}); err != nil {
			_ = merged.Remove()
			return err
		}
		if wErr != nil {
			_ = merged.Remove()
			return wErr
		}
		if len(outBuf) > 0 {
			raw = oocEncodeAggColumnar(raw[:0], outBuf)
			if err := merged.WriteBlock(vsp1KindAgg64, uint32(len(outBuf)), raw); err != nil {
				_ = merged.Remove()
				return err
			}
		}
		for _, rf := range group {
			_ = rf.Remove()
		}
		runs = append(runs[oocMaxMergeFan:], merged)
	}
	return p.kwayMergeAgg(ctx, runs, limit, emit)
}

func (p *OOCPipeline) kwayMergeAgg(ctx context.Context, runs []*OOCSpillFile, limit int, emit func(OOCAggRow)) error {
	k := len(runs)
	if k == 0 {
		return nil
	}
	readers := make([]*oocBlockReader, k)
	bufs := make([][]OOCAggRow, k)
	pos := make([]int, k)
	active := make([]bool, k)
	loadNext := func(i int) error {
		rows, data, err := readers[i].ReadNext(vsp1KindAgg64)
		if errors.Is(err, io.EOF) {
			active[i] = false
			return nil
		}
		if err != nil {
			return err
		}
		if err := oocDecodeAggColumnar(data, rows, &bufs[i]); err != nil {
			return err
		}
		pos[i] = 0
		active[i] = rows > 0
		return nil
	}
	for i := range k {
		r, err := runs[i].OpenReader()
		if err != nil {
			return err
		}
		readers[i] = r
		if err := loadNext(i); err != nil {
			return err
		}
	}
	lt := newOOCLoserTree(k, func(i, j int) bool {
		return bufs[i][pos[i]].Key < bufs[j][pos[j]].Key
	})
	lt.init(active)
	emitted := 0
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		w := lt.winner()
		if w == -1 {
			return nil
		}
		emit(bufs[w][pos[w]])
		emitted++
		if limit > 0 && emitted >= limit {
			return nil
		}
		pos[w]++
		if pos[w] >= len(bufs[w]) {
			if err := loadNext(w); err != nil {
				return err
			}
		}
		lt.adjust(w, active[w])
	}
}

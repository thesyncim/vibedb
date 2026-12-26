package storeio

import (
	"sync"
	"sync/atomic"
)

type VPT2PredKind uint8

const (
	VPT2PredNone VPT2PredKind = iota
	VPT2PredIntEq
	VPT2PredIntRange
	VPT2PredIntOrder
	VPT2PredBWV1
)

// VPT2Pred describes a single pushdown predicate evaluated before I/O (zone map)
// and/or bank-by-bank via BWV1 early stopping.
type VPT2Pred struct {
	Kind    VPT2PredKind
	Col     int
	Op      BWV1Op
	Lo      int64
	Hi      int64
	OrderOp UnifiedIntegerOrder
}

// VPT2ScanOptions configures bounded out-of-core scanning.
type VPT2ScanOptions struct {
	ProjectedCols   []int            // columns to materialize (nil = all columns)
	Pred            VPT2Pred         // optional zone-map + BWV1 pushdown predicate
	HasPKRange      bool             // enable VLI2 PGM-Index leaf skipping
	MinPK           int64            // inclusive PK lower bound when HasPKRange
	MaxPK           int64            // inclusive PK upper bound when HasPKRange
	MaxMemoryBytes  int              // strict cap on ring buffer memory (default 8 MiB)
	RingDepth       int              // prefetch ring slots (default 2)
	PrefetchWorkers int              // parallel ReadAt workers (default 2; 1 = synchronous)
	Scratch         *VPT2ScanScratch // optional caller-owned scratch for zero-alloc sync scan
}

// VPT2ScanStats records exact I/O, pruning, and memory telemetry for a Scan.
type VPT2ScanStats struct {
	TotalLeaves      int
	LeavesScanned    int
	LeavesPrunedVLI2 int
	LeavesPrunedZone int
	LeavesPrunedBWV1 int
	LogicalRows      uint64
	RowsDecoded      uint64
	RowsMatched      uint64
	TotalFileBytes   int64
	BytesRead        int64
	ReadAtCalls      int64
	BWV1BanksRead    int64
	BWV1BanksSkipped int64
	PeakBufferBytes  int
}

// IOSkipRatio returns the fraction of dataset file bytes NOT read by ReadAt.
func (s VPT2ScanStats) IOSkipRatio() float64 {
	if s.TotalFileBytes <= 0 {
		return 0
	}
	r := 1.0 - float64(s.BytesRead)/float64(s.TotalFileBytes)
	if r < 0 {
		return 0
	}
	return r
}

func (d *VPT2Dataset) leafMayMatch(leaf int, pred VPT2Pred) bool {
	if pred.Kind == VPT2PredNone {
		return true
	}
	z, ok := d.leafZone(leaf, pred.Col)
	if !ok {
		return true
	}
	switch pred.Kind {
	case VPT2PredIntEq:
		return z.MayMatchIntEq(pred.Lo)
	case VPT2PredIntRange:
		return z.MayMatchIntRange(pred.Lo, pred.Hi, true, true)
	case VPT2PredIntOrder:
		return z.MayMatchIntOrder(pred.OrderOp, pred.Lo)
	case VPT2PredBWV1:
		switch pred.Op {
		case BWV1OpEq:
			return z.MayMatchIntEq(pred.Lo)
		case BWV1OpGT:
			return z.MayMatchIntOrder(UnifiedIntegerGreater, pred.Lo)
		case BWV1OpGE:
			return z.MayMatchIntOrder(UnifiedIntegerGreaterEqual, pred.Lo)
		case BWV1OpLT:
			return z.MayMatchIntOrder(UnifiedIntegerLess, pred.Lo)
		case BWV1OpLE:
			return z.MayMatchIntOrder(UnifiedIntegerLessEqual, pred.Lo)
		case BWV1OpBetween:
			return z.MayMatchIntRange(pred.Lo, pred.Hi, true, true)
		}
	}
	return true
}

func (d *VPT2Dataset) pkLeafWindow(minPK, maxPK int64) (first, last int) {
	if d.leafCount == 0 || minPK > maxPK {
		return 0, -1
	}
	// Use embedded VLI2 PGM-Index to locate the first leaf whose maxPK >= minPK
	// and last leaf whose minPK <= maxPK.
	lo := d.vli2.LowerBoundInt64(d.minPKs, minPK)
	if lo > 0 && d.dir[lo-1].maxPK >= minPK {
		first = lo - 1
	} else {
		first = lo
	}
	hi := d.vli2.LowerBoundInt64(d.minPKs, maxPK)
	if hi < d.leafCount && d.dir[hi].minPK <= maxPK {
		last = hi
	} else {
		last = hi - 1
	}
	if first < 0 {
		first = 0
	}
	if last >= d.leafCount {
		last = d.leafCount - 1
	}
	return first, last
}

func (d *VPT2Dataset) normalizeProjectedColsInto(proj []int, sc *VPT2ScanScratch) ([]int, error) {
	if sc == nil {
		return d.normalizeProjectedCols(proj)
	}
	if len(proj) == 0 {
		out := sc.normProj[:0]
		if cap(out) < d.colCount {
			out = make([]int, d.colCount)
		} else {
			out = out[:d.colCount]
		}
		for i := range d.colCount {
			out[i] = i
		}
		sc.normProj = out
		return out, nil
	}
	seen := sc.seenCols
	if cap(seen) < d.colCount {
		seen = make([]bool, d.colCount)
	} else {
		seen = seen[:d.colCount]
		clear(seen)
	}
	sc.seenCols = seen
	out := sc.normProj[:0]
	for _, c := range proj {
		if c < 0 || c >= d.colCount {
			return nil, ErrVPT2DSInvalidInput
		}
		if !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	for i := 1; i < len(out); i++ {
		v := out[i]
		j := i - 1
		for j >= 0 && out[j] > v {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = v
	}
	sc.normProj = out
	return out, nil
}

func (d *VPT2Dataset) normalizeProjectedCols(proj []int) ([]int, error) {
	if len(proj) == 0 {
		out := make([]int, d.colCount)
		for i := range d.colCount {
			out[i] = i
		}
		return out, nil
	}
	seen := make([]bool, d.colCount)
	out := make([]int, 0, len(proj))
	for _, c := range proj {
		if c < 0 || c >= d.colCount {
			return nil, ErrVPT2DSInvalidInput
		}
		if !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	// Keep projected columns sorted for single-pass coalesced ReadAt ranges.
	for i := 1; i < len(out); i++ {
		v := out[i]
		j := i - 1
		for j >= 0 && out[j] > v {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = v
	}
	return out, nil
}

// estimateSlotBytes returns a conservative upper bound on buffer RAM for one
// ring slot given the dataset schema and projected columns.
func (d *VPT2Dataset) estimateSlotBytes(projCols []int) int {
	// Per-row decoded buffer + worst-case raw chunk read buffer (excluding huge arbitrary strings).
	perRow := d.leafRows * (1 + 4) // rowState + matched
	for _, c := range projCols {
		switch d.colKinds[c] {
		case VPK1Int64:
			perRow += d.leafRows * (1 + 8 + 8)
		case VPK1Float64:
			perRow += d.leafRows * (1 + 8 + 8)
		case VPK1Bool:
			perRow += d.leafRows * (1 + 1 + 1)
		case VPK1String:
			perRow += d.leafRows * (1 + 4 + 16)
		}
	}
	return perRow + vpt2DSBWV1HdrLen + d.leafRows + vpt2DSChunkCRCLen
}

// Scan streams surviving leaves in ascending leaf order using a bounded
// double-buffered parallel prefetch ring strictly capped by MaxMemoryBytes.
// Callback fn returns false to stop scanning early cleanly.
func (d *VPT2Dataset) Scan(opts VPT2ScanOptions, fn func(batch *VPT2LeafBatch) bool) (VPT2ScanStats, error) {
	stats := VPT2ScanStats{
		TotalLeaves:    d.leafCount,
		LogicalRows:    d.totalRows,
		TotalFileBytes: d.fileSize,
	}
	if d.leafCount == 0 || fn == nil {
		return stats, nil
	}
	if opts.Pred.Kind != VPT2PredNone && (opts.Pred.Col < 0 || opts.Pred.Col >= d.colCount) {
		return stats, ErrVPT2DSInvalidInput
	}
	projCols, err := d.normalizeProjectedColsInto(opts.ProjectedCols, opts.Scratch)
	if err != nil {
		return stats, err
	}
	// If a predicate references an unprojected int64 column without BWV1 on all leaves, include it.
	if opts.Pred.Kind != VPT2PredNone {
		found := false
		for _, c := range projCols {
			if c == opts.Pred.Col {
				found = true
				break
			}
		}
		if !found {
			needCol := opts.Pred.Kind != VPT2PredBWV1
			if !needCol {
				for l := range d.leafCount {
					if d.chunkFlags[l*d.colCount+opts.Pred.Col]&vpt2DSChunkBWV1 == 0 {
						needCol = true
						break
					}
				}
			}
			if needCol {
				projCols = append(projCols, opts.Pred.Col)
				for i := len(projCols) - 1; i > 0 && projCols[i] < projCols[i-1]; i-- {
					projCols[i], projCols[i-1] = projCols[i-1], projCols[i]
				}
			}
		}
	}

	maxMem := opts.MaxMemoryBytes
	if maxMem <= 0 {
		maxMem = vpt2DSDefaultMaxMem
	}
	ringDepth := opts.RingDepth
	if ringDepth <= 0 {
		ringDepth = vpt2DSDefaultRingDepth
	}
	workers := opts.PrefetchWorkers
	if workers <= 0 {
		workers = vpt2DSDefaultWorkers
	}

	slotEst := d.estimateSlotBytes(projCols)
	if slotEst > maxMem {
		return stats, ErrVPT2DSMemoryBudget
	}
	if ringDepth*slotEst > maxMem {
		ringDepth = max(1, maxMem/slotEst)
	}
	if workers > ringDepth {
		workers = ringDepth
	}

	firstLeaf, lastLeaf := 0, d.leafCount-1
	if opts.HasPKRange {
		firstLeaf, lastLeaf = d.pkLeafWindow(opts.MinPK, opts.MaxPK)
		if firstLeaf > lastLeaf {
			stats.LeavesPrunedVLI2 = d.leafCount
			return stats, nil
		}
		stats.LeavesPrunedVLI2 = d.leafCount - (lastLeaf - firstLeaf + 1)
	}

	// Synchronous zero-goroutine fast path (also used when Scratch is provided).
	if workers == 1 || ringDepth == 1 || opts.Scratch != nil {
		sc := opts.Scratch
		if sc == nil {
			sc = &VPT2ScanScratch{}
		}
		for leaf := firstLeaf; leaf <= lastLeaf; leaf++ {
			if !d.leafMayMatch(leaf, opts.Pred) {
				stats.LeavesPrunedZone++
				continue
			}
			var prunedBWV1 bool
			var br, rc, bkr, bks int64
			var serr error
			sc.batch, prunedBWV1, br, rc, bkr, bks, serr = d.ScanLeafInto(leaf, projCols, opts.Pred, sc)
			stats.BytesRead += br
			stats.ReadAtCalls += rc
			stats.BWV1BanksRead += bkr
			stats.BWV1BanksSkipped += bks
			if pk := sc.trackedBytes(); pk > stats.PeakBufferBytes {
				stats.PeakBufferBytes = pk
			}
			if serr != nil {
				return stats, serr
			}
			if stats.PeakBufferBytes > maxMem {
				return stats, ErrVPT2DSMemoryBudget
			}
			if prunedBWV1 {
				stats.LeavesPrunedBWV1++
				continue
			}
			stats.LeavesScanned++
			stats.RowsDecoded += uint64(sc.batch.Rows)
			if sc.batch.AllMatch {
				stats.RowsMatched += uint64(sc.batch.Rows)
			} else {
				stats.RowsMatched += uint64(len(sc.batch.MatchedRows))
			}
			if !fn(&sc.batch) {
				break
			}
		}
		return stats, nil
	}

	// Double-buffered / bounded parallel prefetch ring preserving strict leaf order.
	type slotJob struct {
		slot         *VPT2ScanScratch
		leaf         int
		batch        VPT2LeafBatch
		prunedBWV1   bool
		bytesRead    int64
		readCalls    int64
		banksRead    int64
		banksSkipped int64
		err          error
		done         chan struct{}
	}

	jobs := make(chan *slotJob, ringDepth)
	free := make(chan *slotJob, ringDepth)
	for range ringDepth {
		free <- &slotJob{
			slot: &VPT2ScanScratch{},
			done: make(chan struct{}, 1),
		}
	}

	var peakBuf atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				j.batch, j.prunedBWV1, j.bytesRead, j.readCalls, j.banksRead, j.banksSkipped, j.err =
					d.ScanLeafInto(j.leaf, projCols, opts.Pred, j.slot)
				j.done <- struct{}{}
			}
		}()
	}

	// Submit surviving leaves ahead in strict order; consume oldest completed job.
	ring := make([]*slotJob, 0, ringDepth)
	var firstErr error
	stop := false

	consumeOne := func() {
		j := ring[0]
		copy(ring, ring[1:])
		ring = ring[:len(ring)-1]
		<-j.done

		stats.BytesRead += j.bytesRead
		stats.ReadAtCalls += j.readCalls
		stats.BWV1BanksRead += j.banksRead
		stats.BWV1BanksSkipped += j.banksSkipped
		curPeak := 0
		if tb := j.slot.trackedBytes(); tb > 0 {
			curPeak = tb * ringDepth
		}
		for {
			old := peakBuf.Load()
			if int64(curPeak) <= old || peakBuf.CompareAndSwap(old, int64(curPeak)) {
				break
			}
		}
		if j.err != nil && firstErr == nil {
			firstErr = j.err
			stop = true
		} else if !stop {
			if j.prunedBWV1 {
				stats.LeavesPrunedBWV1++
			} else {
				stats.LeavesScanned++
				stats.RowsDecoded += uint64(j.batch.Rows)
				if j.batch.AllMatch {
					stats.RowsMatched += uint64(j.batch.Rows)
				} else {
					stats.RowsMatched += uint64(len(j.batch.MatchedRows))
				}
				if !fn(&j.batch) {
					stop = true
				}
			}
		}
		j.err = nil
		free <- j
	}

	for leaf := firstLeaf; leaf <= lastLeaf && !stop; leaf++ {
		if !d.leafMayMatch(leaf, opts.Pred) {
			stats.LeavesPrunedZone++
			continue
		}
		if len(ring) == ringDepth {
			consumeOne()
			if stop {
				break
			}
		}
		j := <-free
		j.leaf = leaf
		ring = append(ring, j)
		jobs <- j
	}
	for len(ring) > 0 {
		consumeOne()
	}
	close(jobs)
	wg.Wait()

	// Report actual exact sum of allocated slot capacities across the ring.
	totalSlotBytes := 0
	for range ringDepth {
		j := <-free
		totalSlotBytes += j.slot.trackedBytes()
	}
	stats.PeakBufferBytes = totalSlotBytes
	if firstErr == nil && stats.PeakBufferBytes > maxMem {
		firstErr = ErrVPT2DSMemoryBudget
	}
	return stats, firstErr
}

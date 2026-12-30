package durable

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/cores"
)

// ErrBulkStreamFallback reports that a row cannot be appended through the
// direct bulk leaf stream (out-of-order key or out-of-line overflow value) and
// the caller must drain into the standard write path.
var ErrBulkStreamFallback = errors.New("vibedb: bulk leaf stream fallback required")

const (
	bulkStreamWaveBytes = 12 << 20
	bulkStreamMaxRows   = storeio.CompactPrimaryStripeMaxRows * 64
	bulkStreamPageAlign = 4096
)

type bulkPrewrittenLeaf struct {
	tabletID       uint32
	localID        uint16
	rows           uint32
	firstS, firstE uint32
	lastS, lastE   uint32
	ref            storeio.PageRef
}

type bulkTabletSpan struct {
	tabletID   uint32
	start, end int // indices into s.leaves
	rows       int64
}

type bulkSealTask struct {
	dstOff  int
	extent  int
	header  storeio.CommonPrimaryLeafHeader
	payload []byte
}

// BulkLeafStream streams strictly ascending inline rows directly into sealed
// compact primary leaves appended past baseFileEnd in parallel across worker
// cores, bypassing intermediate spill files. Leaves remain unpublished until
// Commit attaches their tablet routing graph inside commitPrimaryStructural.
//
// Safe only while Table.SyncsDeferred() is true and no other writer touches
// the table.
type BulkLeafStream struct {
	table     *Table
	canonical bool
	baseState *fileStoreState
	baseEnd   uint64
	leafGen   uint64
	nextOff   uint64
	maxDoc    int
	maxKey    int

	// Producer-owned fields (caller serializes Append/Commit/Abort/DrainRecords).
	waves    [2]ingestAppendWave
	cur      *ingestAppendWave
	lastKey  []byte
	workCh   chan *ingestAppendWave
	freeCh   chan *ingestAppendWave
	doneCh   chan struct{}
	closed   bool
	finished bool
	bgErrVal atomic.Pointer[error]
	rowsIn   uint64

	// Coordinator-owned fields (accessed by producer only after doneCh closes).
	builder       *storeio.UnifiedPrimaryLeafBuilder
	crew          *primaryFoldCrew
	warmed        bool
	hint          int
	writeBuf      []byte
	sealTasks     []bulkSealTask
	keyArena      []byte
	leaves        []bulkPrewrittenLeaf
	tablets       []bulkTabletSpan
	curTabletID   uint32
	curLocalID    uint16
	curFenceBytes int
	totalRows     uint64
	pubStarted    bool
}

func alignBulkOffset(off uint64) uint64 {
	const mask = bulkStreamPageAlign - 1
	return (off + mask) &^ mask
}

// BeginBulkLeafStream opens a direct parallel leaf writer on an empty,
// unindexed table whose durability barriers are deferred.
func (c *Table) BeginBulkLeafStream(canonical bool) (*BulkLeafStream, error) {
	if c == nil || c.committer == nil {
		return nil, ErrClosed
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if err := c.ingestSupportedLocked(); err != nil {
		return nil, err
	}
	if !c.syncDeferral.Deferred() {
		return nil, ErrIngestUnsupported
	}
	if c.primaryExactActive() {
		return nil, ErrIngestUnsupported
	}
	if err := c.flushPendingForStructural(); err != nil {
		return nil, err
	}
	state := c.state.Load()
	if state == nil {
		return nil, ErrClosed
	}
	if !c.IsEmpty() || primarySlotGeometryMaintained(state.root) {
		return nil, ErrIngestUnsupported
	}
	if state.root.Generation+1 == 0 || state.root.Generation+1 >= uint64(1)<<48 {
		return nil, storeio.ErrGenerationOrder
	}
	baseEnd := state.fileEnd
	b := storeio.NewUnifiedPrimaryLeafBuilder()
	b.SetTypedDocument(c.appendTypedDocument)
	b.SetBulkFSSTHints(true)
	b.SetBulkCanonical(canonical)
	if err := b.SetOpaqueValues(c.options.OpaqueValues); err != nil {
		return nil, err
	}
	s := &BulkLeafStream{
		table:     c,
		canonical: canonical,
		baseState: state,
		baseEnd:   baseEnd,
		leafGen:   state.root.Generation + 1,
		nextOff:   alignBulkOffset(baseEnd),
		maxDoc:    c.options.MaxDocumentBytes,
		maxKey:    min(c.options.MaxKeyBytes, storeio.CommonPrimaryLeafMaxKeyBytes),
		workCh:    make(chan *ingestAppendWave, 1),
		freeCh:    make(chan *ingestAppendWave, 2),
		doneCh:    make(chan struct{}),
		builder:   b,
	}
	s.waves[0].arena = make([]byte, 0, bulkStreamWaveBytes)
	s.waves[1].arena = make([]byte, 0, bulkStreamWaveBytes)
	s.cur = &s.waves[0]
	s.freeCh <- &s.waves[1]
	go s.runCoordinator()
	return s, nil
}

func (s *BulkLeafStream) setBgErr(err error) {
	if err != nil {
		e := err
		s.bgErrVal.CompareAndSwap(nil, &e)
	}
}

func (s *BulkLeafStream) bgErr() error {
	if p := s.bgErrVal.Load(); p != nil {
		return *p
	}
	return nil
}

// IsKeyAboveLast reports whether key sorts strictly after the last key
// accepted by Append (or true if no rows have been appended yet).
func (s *BulkLeafStream) IsKeyAboveLast(key []byte) bool {
	return len(s.lastKey) == 0 || bytes.Compare(key, s.lastKey) > 0
}

// Rows returns the total number of rows accepted so far.
func (s *BulkLeafStream) Rows() uint64 {
	return s.rowsIn
}

// Append validates framing and ordering and buffers one row into the active
// wave, dispatching full waves to the background parallel encoder.
func (s *BulkLeafStream) Append(key, value []byte) error {
	if err := s.bgErr(); err != nil {
		return err
	}
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 || len(key) > s.maxKey {
		return ErrKeyTooLarge
	}
	if len(value) == 0 || len(value) > s.maxDoc {
		return ErrDocumentTooLarge
	}
	if !s.table.primaryOverflowValueIsInline(len(value)) {
		return ErrBulkStreamFallback
	}
	if len(s.lastKey) > 0 && bytes.Compare(s.lastKey, key) >= 0 {
		return ErrBulkStreamFallback
	}

	w := s.cur
	need := len(w.arena) + len(key) + len(value)
	if len(w.rows) > 0 && (need > bulkStreamWaveBytes || len(w.rows) >= bulkStreamMaxRows) {
		if err := s.dispatchActiveWave(); err != nil {
			return err
		}
		w = s.cur
	}

	row := ingestAheadRow{key: len(w.arena)}
	w.arena = append(w.arena, key...)
	row.keyEnd = len(w.arena)
	w.arena = append(w.arena, value...)
	row.valueEnd = len(w.arena)
	w.rows = append(w.rows, row)
	s.lastKey = append(s.lastKey[:0], key...)
	s.rowsIn++
	return nil
}

func (s *BulkLeafStream) dispatchActiveWave() error {
	w := s.cur
	if len(w.rows) == 0 {
		return nil
	}
	if err := s.bgErr(); err != nil {
		return err
	}
	s.workCh <- w
	next := <-s.freeCh
	if err := s.bgErr(); err != nil {
		s.cur = next
		s.cur.reset(0)
		return err
	}
	next.reset(0)
	s.cur = next
	return nil
}

func (s *BulkLeafStream) runCoordinator() {
	defer func() {
		if s.crew != nil {
			s.crew.finish()
			s.crew = nil
		}
		close(s.doneCh)
	}()
	for w := range s.workCh {
		if s.bgErr() == nil {
			if err := s.processWave(w); err != nil {
				s.setBgErr(err)
			}
		}
		s.freeCh <- w
	}
}

func (s *BulkLeafStream) stopCoordinator() {
	if !s.closed {
		s.closed = true
		if s.bgErr() == nil && s.cur != nil && len(s.cur.rows) > 0 {
			s.workCh <- s.cur
			s.cur = nil
		}
		close(s.workCh)
		<-s.doneCh
	}
}

func (s *BulkLeafStream) processWave(w *ingestAppendWave) error {
	c, n := s.table, len(w.rows)
	if n == 0 {
		return nil
	}
	waveStartOff, startOff, maxLeafRows := s.nextOff, 0, storeio.CompactPrimaryStripeMaxRows
	s.writeBuf = s.writeBuf[:0]
	if !s.warmed {
		warmBytes, win := 0, 0
		for win < n && win < maxLeafRows && (win < 2 || (win < 256 && warmBytes+w.rows[win].valueEnd-w.rows[win].key <= 4*storeio.CommonPrimaryLeafMaxExtentBytes)) {
			warmBytes += w.rows[win].valueEnd - w.rows[win].key
			win++
		}
		fitN, err := s.encodeSegmentRange(w, 0, win, s.builder, true)
		if err != nil {
			return err
		}
		startOff, s.warmed = fitN, true
	}
	if totalRows := n - startOff; totalRows > 0 {
		hint, workers := max(s.hint, 1), cores.Count()
		W := min(workers, max(1, max(totalRows/hint, 1)/2))
		if W < 2 {
			if _, err := s.encodeSegmentRange(w, startOff, n, s.builder, false); err != nil {
				return err
			}
		} else {
			if s.crew == nil {
				var err error
				if s.crew, err = c.startPrimaryCrew(workers); err != nil {
					return err
				}
			}
			var segsBuf [128]parallelAppendSeg
			if _, numSegs, err := c.encodeParallelAppendSegments(w, &segsBuf, startOff, totalRows, 0, hint, maxLeafRows, s.maxDoc, !c.options.OpaqueValues && !s.canonical, true, s.crew, s.builder, min(W, s.crew.workers)); err != nil {
				return err
			} else if err := s.sealWaveResults(w, numSegs); err != nil {
				return err
			}
		}
	}
	if len(s.writeBuf) > 0 {
		return writeAllAt(c.file, s.writeBuf, int64(waveStartOff))
	}
	return nil
}

func (s *BulkLeafStream) sealWaveResults(w *ingestAppendWave, numSegs int) error {
	baseBufOff, waveBytes := len(s.writeBuf), 0
	defer func() { clear(s.sealTasks); s.sealTasks = s.sealTasks[:0] }()
	s.sealTasks = s.sealTasks[:0]
	for si := range numSegs {
		res := &w.results[si]
		if !res.ok {
			return ErrBulkStreamFallback
		}
		for li := range res.leaves {
			L := &res.leaves[li]
			task, err := s.planSealedLeaf(baseBufOff+waveBytes, res.payloads[L.payloadStart:L.payloadEnd], w.key(L.firstRow), w.key(L.lastRow), L.rows)
			if err != nil {
				return err
			}
			s.sealTasks, waveBytes = append(s.sealTasks, task), waveBytes+task.extent
			if li+1 < len(res.leaves) {
				s.hint = L.rows
			}
		}
	}
	if len(s.sealTasks) == 0 {
		return nil
	}
	s.writeBuf = slices.Grow(s.writeBuf, waveBytes)[:baseBufOff+waveBytes]
	var sealErr atomic.Pointer[error]
	s.crew.each(len(s.sealTasks), func(_ *primaryFoldLane, idx int) {
		t := &s.sealTasks[idx]
		if _, err := storeio.EncodeCompactPrimaryStripeImage(s.writeBuf[t.dstOff:t.dstOff+t.extent], t.header, t.payload); err != nil {
			sealErr.CompareAndSwap(nil, &err)
		}
	})
	if ep := sealErr.Load(); ep != nil {
		return *ep
	}
	return nil
}

func (s *BulkLeafStream) encodeSegmentRange(w *ingestAppendWave, from, to int, b *storeio.UnifiedPrimaryLeafBuilder, warmup bool) (int, error) {
	c := s.table
	records, _, err := c.prepareWaveLeafRecords(w, from, to, 0, s.maxDoc, !c.options.OpaqueValues && !s.canonical, true, nil)
	if err != nil {
		return 0, err
	}
	if warmup {
		b.SetBulkFSSTHints(true)
		b.SetBulkCanonical(!c.options.OpaqueValues)
		b.SetBulkFixedSchema(0, 0, nil, nil)
	}
	hint := max(s.hint, 1)
	if warmup {
		hint = 0
	}
	for off, nSeg, maxLeafRows := 0, len(records), storeio.CompactPrimaryStripeMaxRows; off < nSeg; {
		sub := records[off : off+min(nSeg-off, maxLeafRows)]
		for i := range sub {
			sub[i].Slot = uint8(i)
		}
		if !warmup {
			b.SetBulkCanonical(!c.options.OpaqueValues)
		}
		fitN, payload, err := storeio.FitCompactPrimaryStripePrefix(sub, b, hint)
		if err != nil {
			return 0, err
		}
		if payload == nil {
			if payload, err = storeio.BuildCompactPrimaryStripePayload(sub[:fitN], b); err != nil {
				return 0, err
			}
		}
		if err := s.appendSealedLeaf(payload, sub[0].Key, sub[fitN-1].Key, fitN); err != nil {
			return 0, err
		}
		hint, s.hint, off = fitN, fitN, off+fitN
		if warmup {
			return fitN, nil
		}
	}
	return len(records), nil
}

func (s *BulkLeafStream) planSealedLeaf(dstOff int, payload, firstKey, lastKey []byte, rows int) (bulkSealTask, error) {
	fenceAdd := len(firstKey) + 48
	if s.curLocalID >= uint16(ingestTabletFillLeaves) || (s.curLocalID >= 2 && s.curFenceBytes+fenceAdd > storeio.SegmentedTabletRouterAnchorPageBytes-256) {
		s.curTabletID, s.curLocalID, s.curFenceBytes = s.curTabletID+1, 0, 0
	}
	if s.curTabletID >= storeio.TabletLocalIdentityTabletCount {
		return bulkSealTask{}, ErrPrimaryMacroSplitRequired
	}
	extent := storeio.CompactPrimaryStripeExtentClass(storeio.PageHeaderSize + len(payload) + storeio.PageTrailerSize)
	if extent > storeio.CommonPrimaryLeafMaxExtentBytes {
		return bulkSealTask{}, storeio.ErrCommonPrimaryLeafFull
	}
	bucketU, ok := storeio.MakeTabletLocalIdentityBucket(s.curTabletID, uint32(s.curLocalID))
	if !ok {
		return bulkSealTask{}, ErrPrimaryMacroSplitRequired
	}
	logicalID, lok := storeio.CommonPrimaryLeafLogicalID(storeio.BucketID(bucketU))
	if !lok {
		return bulkSealTask{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	firstS := uint32(len(s.keyArena))
	s.keyArena = append(s.keyArena, firstKey...)
	firstE := uint32(len(s.keyArena))
	s.keyArena = append(s.keyArena, lastKey...)
	ref := storeio.PageRef{Offset: s.nextOff, Length: uint32(extent), Generation: s.leafGen, Kind: storeio.PagePrimaryLeaf, LogicalID: logicalID}
	s.nextOff += uint64(extent)
	leafIdx := len(s.leaves)
	s.leaves = append(s.leaves, bulkPrewrittenLeaf{tabletID: s.curTabletID, localID: s.curLocalID, rows: uint32(rows), firstS: firstS, firstE: firstE, lastS: firstE, lastE: uint32(len(s.keyArena)), ref: ref})
	if len(s.tablets) == 0 || s.tablets[len(s.tablets)-1].tabletID != s.curTabletID {
		s.tablets = append(s.tablets, bulkTabletSpan{tabletID: s.curTabletID, start: leafIdx, end: leafIdx + 1, rows: int64(rows)})
	} else {
		ts := &s.tablets[len(s.tablets)-1]
		ts.end, ts.rows = leafIdx+1, ts.rows+int64(rows)
	}
	if s.curLocalID > 0 {
		s.curFenceBytes += fenceAdd
	}
	s.curLocalID++
	s.totalRows += uint64(rows)
	return bulkSealTask{dstOff: dstOff, extent: extent, header: storeio.CommonPrimaryLeafHeader{StoreID: s.table.storeID, Generation: s.leafGen, Bucket: storeio.BucketID(bucketU), PageSize: uint32(extent)}, payload: payload}, nil
}

func (s *BulkLeafStream) appendSealedLeaf(payload, firstKey, lastKey []byte, rows int) error {
	task, err := s.planSealedLeaf(len(s.writeBuf), payload, firstKey, lastKey, rows)
	if err != nil {
		return err
	}
	s.writeBuf = slices.Grow(s.writeBuf, task.extent)[:task.dstOff+task.extent]
	_, err = storeio.EncodeCompactPrimaryStripeImage(s.writeBuf[task.dstOff:task.dstOff+task.extent], task.header, task.payload)
	return err
}

func writeAllAt(file interface {
	WriteAt([]byte, int64) (int, error)
}, b []byte, off int64) error {
	for len(b) > 0 {
		n, err := file.WriteAt(b, off)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b, off = b[n:], off+int64(n)
	}
	return nil
}

func (s *BulkLeafStream) Abort() error {
	if s == nil || s.finished {
		return nil
	}
	s.stopCoordinator()
	s.finished = true
	if s.pubStarted || s.nextOff <= s.baseEnd {
		return nil
	}
	c := s.table
	c.writer.Lock()
	defer c.writer.Unlock()
	if !c.closed && c.state.Load() == s.baseState {
		return c.file.Truncate(int64(s.baseEnd))
	}
	return nil
}

func (s *BulkLeafStream) DrainRecords(fn func(key, value []byte) error) (err error) {
	if s == nil || s.finished {
		return ErrClosed
	}
	s.stopCoordinator()
	defer func() {
		if aErr := s.Abort(); err == nil {
			err = aErr
		}
	}()
	if err = s.bgErr(); err != nil {
		return err
	}
	c := s.table
	pageBuf := make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	scratch := storeio.NewPrimaryLeafMutationScratch(storeio.CommonPrimaryLeafMaxExtentBytes)
	for i := range s.leaves {
		L := &s.leaves[i]
		page := pageBuf[:L.ref.Length]
		if _, err = c.file.ReadAt(page, int64(L.ref.Offset)); err != nil {
			return err
		}
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(L.tabletID, uint32(L.localID))
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		hdr, _, hErr := storeio.OpenPage(page)
		if hErr != nil {
			return hErr
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripePage(hdr, page, c.storeID, storeio.BucketID(bucketU))
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		recs, rErr := stripe.RenderRecordsWithScratch(scratch)
		if rErr != nil {
			return rErr
		}
		for r := range recs {
			if err = fn(recs[r].Key, recs[r].Value.Inline); err != nil {
				return err
			}
		}
	}
	return nil
}

func bulkShortestFence(prevLast, curFirst []byte) ([]byte, error) {
	var tmp [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	return storeio.ShortestPrimaryFence(tmp[:len(curFirst)], prevLast, curFirst)
}

func (s *BulkLeafStream) Commit() (stats IngestStats, err error) {
	if s == nil || s.finished {
		return IngestStats{}, ErrClosed
	}
	s.stopCoordinator()
	if bgErr := s.bgErr(); bgErr != nil {
		_ = s.Abort()
		return IngestStats{}, bgErr
	}
	if len(s.leaves) == 0 {
		return IngestStats{}, s.Abort()
	}
	c := s.table
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return IngestStats{}, ErrClosed
	}
	if !c.syncDeferral.Deferred() || c.state.Load() != s.baseState || !c.IsEmpty() {
		s.finished = true
		if s.nextOff > s.baseEnd && c.state.Load() == s.baseState {
			_ = c.file.Truncate(int64(s.baseEnd))
		}
		return IngestStats{}, ErrIngestUnsupported
	}
	c.ingestDeferFlush = true
	defer func() {
		c.ingestDeferFlush, c.prewrittenFileEnd, s.finished = false, 0, true
		if !s.pubStarted && s.nextOff > s.baseEnd && c.state.Load() == s.baseState {
			_ = c.file.Truncate(int64(s.baseEnd))
		}
	}()
	var fenceBuf []byte
	buildTabletLeaves := func(ts bulkTabletSpan) ([]storeio.SegmentedTabletRouterLeaf, error) {
		out := make([]storeio.SegmentedTabletRouterLeaf, ts.end-ts.start)
		fenceBuf = fenceBuf[:0]
		for i := range out {
			L := &s.leaves[ts.start+i]
			var fence []byte
			if i > 0 {
				prev := &s.leaves[ts.start+i-1]
				f, ferr := bulkShortestFence(s.keyArena[prev.lastS:prev.lastE], s.keyArena[L.firstS:L.firstE])
				if ferr != nil {
					return nil, ferr
				}
				at := len(fenceBuf)
				fenceBuf = append(fenceBuf, f...)
				fence = fenceBuf[at : at+len(f)]
			}
			out[i] = storeio.SegmentedTabletRouterLeaf{LocalID: L.localID, Fence: fence, Ref: L.ref}
		}
		return out, nil
	}
	t0 := s.tablets[0]
	t0Leaves, err := buildTabletLeaves(t0)
	if err != nil {
		return stats, err
	}
	c.prewrittenFileEnd = s.nextOff
	state := c.state.Load()
	var path filePrimaryMutationPath
	current, route, err := c.acquireIngestTabletPath(&path, state, s.keyArena[s.leaves[0].firstS:s.leaves[0].firstE])
	if err != nil {
		return stats, err
	}
	start := structuralIndexOfBucket(current, route.Bucket)
	if start < 0 {
		path.Release()
		return stats, storeio.ErrSegmentedTabletRouterCorrupt
	}
	err = c.commitPrimaryStructural(state, &path, structuralIngest, func(*storeio.WriteTransaction) ([]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error) {
		c.structuralCountDelta = t0.rows
		return t0Leaves, []storeio.PageRef{current[start].ref}, nil, nil
	})
	path.Release()
	if err != nil {
		return stats, err
	}
	s.pubStarted, c.prewrittenFileEnd = true, 0
	stats = IngestStats{Generations: 1, LeavesRewritten: 1, LeavesWritten: uint64(t0.end - t0.start), Rows: uint64(t0.rows), Inserted: uint64(t0.rows)}
	stepBytes := uint64(ingestLeavesPerGeneration) * uint64(storeio.CommonPrimaryLeafMaxExtentBytes)
	for ti := 1; ti < len(s.tablets); ti++ {
		if c.cache != nil {
			if dirty, capacity := c.cache.DirtyWindow(); capacity > 0 && (dirty+stepBytes > capacity*3/4 || c.committer.NeedsFrameCheckpointFor(c.options.maxTransactionPages)) {
				if err := c.flushPublishedPhysicalLocked(); err != nil {
					return stats, err
				}
			}
		}
		prevTS, ts := s.tablets[ti-1], s.tablets[ti]
		prevLastLeaf, curFirstLeaf := &s.leaves[prevTS.end-1], &s.leaves[ts.start]
		floorSlice, ferr := bulkShortestFence(s.keyArena[prevLastLeaf.lastS:prevLastLeaf.lastE], s.keyArena[curFirstLeaf.firstS:curFirstLeaf.firstE])
		if ferr != nil {
			return stats, ferr
		}
		floor := append([]byte(nil), floorSlice...)
		macroLeaves, err := buildTabletLeaves(ts)
		if err != nil {
			return stats, err
		}
		state = c.state.Load()
		var p filePrimaryMutationPath
		prevCur, _, err := c.acquireIngestTabletPath(&p, state, s.keyArena[prevLastLeaf.firstS:prevLastLeaf.firstE])
		if err != nil {
			return stats, err
		}
		if p.directLeaf {
			p.Release()
			return stats, storeio.ErrSegmentedTabletRouterCorrupt
		}
		kept := make([]storeio.SegmentedTabletRouterLeaf, len(prevCur))
		for i := range prevCur {
			kept[i] = structuralRouterLeaf(prevCur[i])
		}
		err = c.commitPrimaryStructural(state, &p, structuralIngest, func(*storeio.WriteTransaction) ([]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error) {
			c.structuralCountDelta = ts.rows
			return kept, nil, &primaryLocalizedLeafSplit{macro: &primaryMacroTabletSplit{tabletID: ts.tabletID, floor: floor, leaves: macroLeaves}}, nil
		})
		p.Release()
		if err != nil {
			return stats, err
		}
		stats.Generations++
		stats.LeavesWritten += uint64(ts.end - ts.start)
		stats.Rows += uint64(ts.rows)
		stats.Inserted += uint64(ts.rows)
	}
	if err := c.flushPublishedPhysicalLocked(); err != nil {
		return stats, err
	}
	c.maybePreGrowAdaptiveJournalLocked()
	return stats, nil
}

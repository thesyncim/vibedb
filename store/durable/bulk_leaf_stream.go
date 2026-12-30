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

type bulkStreamWave struct {
	arena   []byte
	rows    []ingestAheadRow
	results []ingestAppendResult
}

func (w *bulkStreamWave) reset() {
	w.arena = w.arena[:0]
	w.rows = w.rows[:0]
	for i := range w.results {
		w.results[i].payloads = w.results[i].payloads[:0]
		w.results[i].leaves = w.results[i].leaves[:0]
		w.results[i].ok = false
	}
}

func (w *bulkStreamWave) key(i int) []byte {
	r := &w.rows[i]
	return w.arena[r.key:r.keyEnd:r.keyEnd]
}

func (w *bulkStreamWave) value(i int) []byte {
	r := &w.rows[i]
	return w.arena[r.keyEnd:r.valueEnd:r.valueEnd]
}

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
	waves    [2]bulkStreamWave
	cur      *bulkStreamWave
	lastKey  []byte
	workCh   chan *bulkStreamWave
	freeCh   chan *bulkStreamWave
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
		workCh:    make(chan *bulkStreamWave, 1),
		freeCh:    make(chan *bulkStreamWave, 2),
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
		s.cur.reset()
		return err
	}
	next.reset()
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

func (s *BulkLeafStream) processWave(w *bulkStreamWave) error {
	c := s.table
	n := len(w.rows)
	if n == 0 {
		return nil
	}
	waveStartOff := s.nextOff
	s.writeBuf = s.writeBuf[:0]
	startOff := 0
	maxLeafRows := storeio.CompactPrimaryStripeMaxRows

	if !s.warmed {
		warmBytes := 0
		win := 0
		for win < n && win < maxLeafRows {
			r := &w.rows[win]
			rowBytes := r.valueEnd - r.key
			if win >= 2 && (win >= 256 || warmBytes+rowBytes > 4*storeio.CommonPrimaryLeafMaxExtentBytes) {
				break
			}
			warmBytes += rowBytes
			win++
		}
		recs := make([]storeio.CommonPrimaryLeafRecord, win)
		var canonArena []byte
		if !c.options.OpaqueValues && !s.canonical {
			for i := range win {
				rawVal := w.value(i)
				if err := c.validatePrimarySchema(rawVal); err != nil {
					return err
				}
				canon, err := c.canonicalPrimaryMutationValue(rawVal)
				if err != nil {
					return err
				}
				if len(canon) > s.maxDoc {
					return ErrDocumentTooLarge
				}
				if !c.primaryOverflowValueIsInline(len(canon)) {
					return ErrBulkStreamFallback
				}
				start := len(canonArena)
				canonArena = append(canonArena, canon...)
				recs[i] = storeio.CommonPrimaryLeafRecord{
					Key:   w.key(i),
					Value: storeio.CommonPrimaryLeafValue{Inline: canonArena[start:len(canonArena):len(canonArena)]},
					Slot:  uint8(i),
				}
			}
		} else {
			for i := range win {
				recs[i] = storeio.CommonPrimaryLeafRecord{
					Key:   w.key(i),
					Value: storeio.CommonPrimaryLeafValue{Inline: w.value(i)},
					Slot:  uint8(i),
				}
			}
		}
		s.builder.SetBulkFSSTHints(true)
		s.builder.SetBulkCanonical(!c.options.OpaqueValues)
		s.builder.SetBulkFixedSchema(0, 0, nil, nil)
		fitN, payload, err := storeio.FitCompactPrimaryStripePrefix(recs, s.builder, 0)
		if err != nil {
			return err
		}
		if payload == nil {
			payload, err = storeio.BuildCompactPrimaryStripePayload(recs[:fitN], s.builder)
			if err != nil {
				return err
			}
		}
		if err := s.appendSealedLeaf(payload, recs[0].Key, recs[fitN-1].Key, fitN); err != nil {
			return err
		}
		s.hint = fitN
		s.warmed = true
		startOff = fitN
	}

	totalRows := n - startOff
	if totalRows > 0 {
		hint := max(s.hint, 1)
		workers := cores.Count()
		estLeaves := max(totalRows/hint, 1)
		W := min(workers, max(1, estLeaves/2))
		if W < 2 {
			// Single-worker sequential path.
			if err := s.encodeSegmentRange(w, startOff, n, s.builder, &s.writeBuf); err != nil {
				return err
			}
		} else {
			if s.crew == nil {
				var err error
				if s.crew, err = c.startPrimaryCrew(workers); err != nil {
					return err
				}
			}
			W = min(W, s.crew.workers)
			numSegs := W
			if estLeaves >= W*12 {
				numSegs = W * 2
			}
			if cap(w.results) < numSegs {
				w.results = make([]ingestAppendResult, numSegs)
			} else {
				w.results = w.results[:numSegs]
			}
			for i := range numSegs {
				w.results[i].payloads = w.results[i].payloads[:0]
				w.results[i].leaves = w.results[i].leaves[:0]
				w.results[i].ok = false
			}
			type segRange struct{ start, end int }
			var segsBuf [128]segRange
			var segs []segRange
			if numSegs > len(segsBuf) {
				segs = make([]segRange, numSegs)
			} else {
				segs = segsBuf[:numSegs]
			}
			base := totalRows / numSegs
			rem := totalRows % numSegs
			pos := startOff
			for si := range numSegs {
				cnt := base
				if si < rem {
					cnt++
				}
				segs[si] = segRange{start: pos, end: pos + cnt}
				pos += cnt
			}
			activeLanes := min(s.crew.workers, numSegs)
			for li := range activeLanes {
				lane := &s.crew.lanes[li]
				lane.builder.SetBulkCanonical(!c.options.OpaqueValues)
				lane.builder.CopyBulkFSSTHintsFrom(s.builder)
			}
			needCheck := !c.options.OpaqueValues && !s.canonical
			maxDoc := s.maxDoc
			results := w.results
			var segErr atomic.Pointer[error]
			s.crew.each(numSegs, func(lane *primaryFoldLane, si int) {
				res := &results[si]
				res.payloads = res.payloads[:0]
				res.leaves = res.leaves[:0]
				res.ok = true
				seg := segs[si]
				nSeg := seg.end - seg.start
				if nSeg == 0 {
					return
				}
				if cap(lane.appendRecords) < nSeg {
					lane.appendRecords = make([]storeio.CommonPrimaryLeafRecord, nSeg)
				} else {
					lane.appendRecords = lane.appendRecords[:nSeg]
				}
				records := lane.appendRecords
				if cap(lane.appendSpans) < nSeg {
					lane.appendSpans = make([]ingestAppendDocSpan, nSeg)
				} else {
					lane.appendSpans = lane.appendSpans[:nSeg]
				}
				spans := lane.appendSpans
				lane.documents = lane.documents[:0]
				if needCheck {
					rawBytes := w.rows[seg.end-1].valueEnd - w.rows[seg.start].key
					lane.documents = slices.Grow(lane.documents, rawBytes)
				}
				for i := range nSeg {
					ri := seg.start + i
					rawVal := w.value(ri)
					if !needCheck {
						spans[i] = ingestAppendDocSpan{fromWave: true}
						continue
					}
					canon, ok := c.ingestCheckAhead(lane, rawVal)
					if !ok || len(canon) > maxDoc || !c.primaryOverflowValueIsInline(len(canon)) {
						err := ErrBulkStreamFallback
						segErr.CompareAndSwap(nil, &err)
						res.ok = false
						return
					}
					if len(canon) == len(rawVal) && len(rawVal) > 0 && &canon[0] == &rawVal[0] {
						spans[i] = ingestAppendDocSpan{fromWave: true}
					} else {
						end := len(lane.documents)
						spans[i] = ingestAppendDocSpan{s: end - len(canon), e: end}
					}
				}
				for i := range nSeg {
					ri := seg.start + i
					var val []byte
					if spans[i].fromWave {
						val = w.value(ri)
					} else {
						val = lane.documents[spans[i].s:spans[i].e:spans[i].e]
					}
					records[i] = storeio.CommonPrimaryLeafRecord{
						Key:   w.key(ri),
						Value: storeio.CommonPrimaryLeafValue{Inline: val},
						Slot:  uint8(i),
					}
				}
				off := 0
				segHint := hint
				for off < nSeg {
					left := nSeg - off
					winCap := min(left, maxLeafRows)
					window := min(winCap, max(segHint+max(segHint/6, 8), 32))
					useHint := segHint
					if left > segHint && left <= segHint*2 && segHint >= 16 {
						window = left / 2
						useHint = window
					}
					var fitN int
					var payload []byte
					var err error
					for {
						sub := records[off : off+window]
						for i := range sub {
							sub[i].Slot = uint8(i)
						}
						fitN, payload, err = storeio.FitCompactPrimaryStripePrefix(sub, lane.builder, useHint)
						if err != nil {
							segErr.CompareAndSwap(nil, &err)
							res.ok = false
							return
						}
						if fitN == window && window < winCap {
							window = min(winCap, window*2)
							useHint = window
							continue
						}
						break
					}
					if payload == nil {
						sub := records[off : off+fitN]
						for {
							for i := range fitN {
								sub[i].Slot = uint8(i)
							}
							payload, err = storeio.BuildCompactPrimaryStripePayload(sub[:fitN], lane.builder)
							if err == nil && storeio.PageHeaderSize+len(payload)+storeio.PageTrailerSize <= storeio.CommonPrimaryLeafMaxExtentBytes {
								break
							}
							if fitN < 2 {
								if err == nil {
									err = storeio.ErrCommonPrimaryLeafFull
								}
								segErr.CompareAndSwap(nil, &err)
								res.ok = false
								return
							}
							fitN--
						}
					}
					pStart := len(res.payloads)
					res.payloads = append(res.payloads, payload...)
					res.leaves = append(res.leaves, ingestAppendLeaf{
						firstRow:     seg.start + off,
						lastRow:      seg.start + off + fitN - 1,
						payloadStart: pStart,
						payloadEnd:   len(res.payloads),
						rows:         fitN,
					})
					if storeio.PageHeaderSize+len(payload)+storeio.PageTrailerSize > storeio.CommonPrimaryLeafMaxExtentBytes-storeio.CommonPrimaryLeafMaxExtentBytes/32 && fitN > 8 {
						segHint = fitN - max(fitN/64, 1)
					} else {
						segHint = fitN
					}
					off += fitN
				}
			})
			for li := range activeLanes {
				s.builder.MergeBulkFSSTHintsFrom(s.crew.lanes[li].builder)
			}
			if ep := segErr.Load(); ep != nil {
				return *ep
			}
			baseBufOff := len(s.writeBuf)
			waveBytes := 0
			s.sealTasks = s.sealTasks[:0]
			for si := range numSegs {
				res := &results[si]
				if !res.ok {
					clear(s.sealTasks)
					s.sealTasks = s.sealTasks[:0]
					return ErrBulkStreamFallback
				}
				for li := range res.leaves {
					L := &res.leaves[li]
					payload := res.payloads[L.payloadStart:L.payloadEnd]
					task, err := s.planSealedLeaf(baseBufOff+waveBytes, payload, w.key(L.firstRow), w.key(L.lastRow), L.rows)
					if err != nil {
						clear(s.sealTasks)
						s.sealTasks = s.sealTasks[:0]
						return err
					}
					s.sealTasks = append(s.sealTasks, task)
					waveBytes += task.extent
					if li+1 < len(res.leaves) {
						s.hint = L.rows
					}
				}
			}
			if len(s.sealTasks) > 0 {
				s.writeBuf = slices.Grow(s.writeBuf, waveBytes)[:baseBufOff+waveBytes]
				var sealErr atomic.Pointer[error]
				s.crew.each(len(s.sealTasks), func(_ *primaryFoldLane, idx int) {
					t := &s.sealTasks[idx]
					if _, err := storeio.EncodeCompactPrimaryStripeImage(s.writeBuf[t.dstOff:t.dstOff+t.extent], t.header, t.payload); err != nil {
						sealErr.CompareAndSwap(nil, &err)
					}
				})
				clear(s.sealTasks)
				s.sealTasks = s.sealTasks[:0]
				if ep := sealErr.Load(); ep != nil {
					return *ep
				}
			}
		}
	}

	if len(s.writeBuf) > 0 {
		if err := writeAllAt(c.file, s.writeBuf, int64(waveStartOff)); err != nil {
			return err
		}
	}
	return nil
}

func (s *BulkLeafStream) encodeSegmentRange(w *bulkStreamWave, from, to int, b *storeio.UnifiedPrimaryLeafBuilder, _ *[]byte) error {
	c := s.table
	nSeg := to - from
	records := make([]storeio.CommonPrimaryLeafRecord, nSeg)
	var canonArena []byte
	needCheck := !c.options.OpaqueValues && !s.canonical
	for i := range nSeg {
		ri := from + i
		val := w.value(ri)
		if needCheck {
			if err := c.validatePrimarySchema(val); err != nil {
				return err
			}
			canon, err := c.canonicalPrimaryMutationValue(val)
			if err != nil {
				return err
			}
			if len(canon) > s.maxDoc {
				return ErrDocumentTooLarge
			}
			if !c.primaryOverflowValueIsInline(len(canon)) {
				return ErrBulkStreamFallback
			}
			start := len(canonArena)
			canonArena = append(canonArena, canon...)
			val = canonArena[start:len(canonArena):len(canonArena)]
		}
		records[i] = storeio.CommonPrimaryLeafRecord{
			Key:   w.key(ri),
			Value: storeio.CommonPrimaryLeafValue{Inline: val},
			Slot:  uint8(i),
		}
	}
	off := 0
	hint := max(s.hint, 1)
	maxLeafRows := storeio.CompactPrimaryStripeMaxRows
	for off < nSeg {
		left := nSeg - off
		window := min(left, maxLeafRows)
		sub := records[off : off+window]
		for i := range sub {
			sub[i].Slot = uint8(i)
		}
		b.SetBulkCanonical(!c.options.OpaqueValues)
		fitN, payload, err := storeio.FitCompactPrimaryStripePrefix(sub, b, hint)
		if err != nil {
			return err
		}
		if payload == nil {
			payload, err = storeio.BuildCompactPrimaryStripePayload(sub[:fitN], b)
			if err != nil {
				return err
			}
		}
		if err := s.appendSealedLeaf(payload, sub[0].Key, sub[fitN-1].Key, fitN); err != nil {
			return err
		}
		hint = fitN
		s.hint = fitN
		off += fitN
	}
	return nil
}

func (s *BulkLeafStream) planSealedLeaf(dstOff int, payload, firstKey, lastKey []byte, rows int) (bulkSealTask, error) {
	// Keep each tablet well inside a single anchor page's fence capacity while
	// leaving half the local-ID namespace free for later splits.
	fenceAdd := len(firstKey) + 48
	if s.curLocalID >= uint16(ingestTabletFillLeaves) ||
		(s.curLocalID >= 2 && s.curFenceBytes+fenceAdd > storeio.SegmentedTabletRouterAnchorPageBytes-256) {
		s.curTabletID++
		s.curLocalID = 0
		s.curFenceBytes = 0
	}
	if s.curTabletID >= storeio.TabletLocalIdentityTabletCount {
		return bulkSealTask{}, ErrPrimaryMacroSplitRequired
	}
	need := storeio.PageHeaderSize + len(payload) + storeio.PageTrailerSize
	extent := storeio.CompactPrimaryStripeExtentClass(need)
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
	header := storeio.CommonPrimaryLeafHeader{
		StoreID:    s.table.storeID,
		Generation: s.leafGen,
		Bucket:     storeio.BucketID(bucketU),
		PageSize:   uint32(extent),
	}
	firstS := uint32(len(s.keyArena))
	s.keyArena = append(s.keyArena, firstKey...)
	firstE := uint32(len(s.keyArena))
	lastS := firstE
	s.keyArena = append(s.keyArena, lastKey...)
	lastE := uint32(len(s.keyArena))
	ref := storeio.PageRef{
		Offset:     s.nextOff,
		Length:     uint32(extent),
		Generation: s.leafGen,
		Kind:       storeio.PagePrimaryLeaf,
		LogicalID:  logicalID,
	}
	s.nextOff += uint64(extent)
	leafIdx := len(s.leaves)
	s.leaves = append(s.leaves, bulkPrewrittenLeaf{
		tabletID: s.curTabletID,
		localID:  s.curLocalID,
		rows:     uint32(rows),
		firstS:   firstS,
		firstE:   firstE,
		lastS:    lastS,
		lastE:    lastE,
		ref:      ref,
	})
	if len(s.tablets) == 0 || s.tablets[len(s.tablets)-1].tabletID != s.curTabletID {
		s.tablets = append(s.tablets, bulkTabletSpan{
			tabletID: s.curTabletID,
			start:    leafIdx,
			end:      leafIdx + 1,
			rows:     int64(rows),
		})
	} else {
		ts := &s.tablets[len(s.tablets)-1]
		ts.end = leafIdx + 1
		ts.rows += int64(rows)
	}
	if s.curLocalID > 0 {
		s.curFenceBytes += fenceAdd
	}
	s.curLocalID++
	s.totalRows += uint64(rows)
	return bulkSealTask{
		dstOff:  dstOff,
		extent:  extent,
		header:  header,
		payload: payload,
	}, nil
}

func (s *BulkLeafStream) appendSealedLeaf(payload, firstKey, lastKey []byte, rows int) error {
	task, err := s.planSealedLeaf(len(s.writeBuf), payload, firstKey, lastKey, rows)
	if err != nil {
		return err
	}
	s.writeBuf = slices.Grow(s.writeBuf, task.extent)[:task.dstOff+task.extent]
	if _, err := storeio.EncodeCompactPrimaryStripeImage(s.writeBuf[task.dstOff:task.dstOff+task.extent], task.header, task.payload); err != nil {
		return err
	}
	return nil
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
		b = b[n:]
		off += int64(n)
	}
	return nil
}

// Abort stops background encoding and truncates any unpublished bytes appended
// past baseFileEnd. Safe to call multiple times or after Commit.
func (s *BulkLeafStream) Abort() error {
	if s == nil || s.finished {
		return nil
	}
	s.stopCoordinator()
	s.finished = true
	if s.pubStarted {
		return nil
	}
	c := s.table
	if s.nextOff > s.baseEnd {
		c.writer.Lock()
		defer c.writer.Unlock()
		if !c.closed && c.state.Load() == s.baseState {
			return c.file.Truncate(int64(s.baseEnd))
		}
	}
	return nil
}

// DrainRecords reads back every pre-written leaf in ascending key order,
// calls fn(key, value) for each row, and aborts the unpublished stream.
func (s *BulkLeafStream) DrainRecords(fn func(key, value []byte) error) error {
	if s == nil || s.finished {
		return ErrClosed
	}
	s.stopCoordinator()
	if err := s.bgErr(); err != nil {
		_ = s.Abort()
		return err
	}
	c := s.table
	pageBuf := make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	scratch := storeio.NewPrimaryLeafMutationScratch(storeio.CommonPrimaryLeafMaxExtentBytes)
	for i := range s.leaves {
		L := &s.leaves[i]
		page := pageBuf[:L.ref.Length]
		if _, err := c.file.ReadAt(page, int64(L.ref.Offset)); err != nil {
			_ = s.Abort()
			return err
		}
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(L.tabletID, uint32(L.localID))
		if !ok {
			_ = s.Abort()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		hdr, _, err := storeio.OpenPage(page)
		if err != nil {
			_ = s.Abort()
			return err
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripePage(hdr, page, c.storeID, storeio.BucketID(bucketU))
		if !ok {
			_ = s.Abort()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		recs, err := stripe.RenderRecordsWithScratch(scratch)
		if err != nil {
			_ = s.Abort()
			return err
		}
		for r := range recs {
			if err := fn(recs[r].Key, recs[r].Value.Inline); err != nil {
				_ = s.Abort()
				return err
			}
		}
	}
	return s.Abort()
}

// Commit attaches the pre-written compact primary leaves to the table's
// routing catalog in ascending tablet order without rewriting leaf payloads.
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
	if !c.syncDeferral.Deferred() {
		s.finished = true
		if s.nextOff > s.baseEnd && c.state.Load() == s.baseState {
			_ = c.file.Truncate(int64(s.baseEnd))
		}
		return IngestStats{}, ErrIngestUnsupported
	}
	if c.state.Load() != s.baseState || !c.IsEmpty() {
		s.finished = true
		if s.nextOff > s.baseEnd && c.state.Load() == s.baseState {
			_ = c.file.Truncate(int64(s.baseEnd))
		}
		return IngestStats{}, ErrIngestUnsupported
	}

	c.ingestDeferFlush = true
	defer func() {
		c.ingestDeferFlush = false
		c.prewrittenFileEnd = 0
		s.finished = true
		if !s.pubStarted && s.nextOff > s.baseEnd && c.state.Load() == s.baseState {
			_ = c.file.Truncate(int64(s.baseEnd))
		}
	}()

	var fenceBuf []byte
	buildTabletLeaves := func(ts bulkTabletSpan) ([]storeio.SegmentedTabletRouterLeaf, error) {
		count := ts.end - ts.start
		out := make([]storeio.SegmentedTabletRouterLeaf, count)
		fenceBuf = fenceBuf[:0]
		for i := range count {
			L := &s.leaves[ts.start+i]
			var fence []byte
			if i > 0 {
				prev := &s.leaves[ts.start+i-1]
				prevLast := s.keyArena[prev.lastS:prev.lastE]
				curFirst := s.keyArena[L.firstS:L.firstE]
				var tmp [storeio.CommonPrimaryLeafMaxKeyBytes]byte
				f, ferr := storeio.ShortestPrimaryFence(tmp[:len(curFirst)], prevLast, curFirst)
				if ferr != nil {
					return nil, ferr
				}
				at := len(fenceBuf)
				fenceBuf = append(fenceBuf, f...)
				fence = fenceBuf[at : at+len(f)]
			}
			out[i] = storeio.SegmentedTabletRouterLeaf{
				LocalID: L.localID,
				Fence:   fence,
				Ref:     L.ref,
			}
		}
		return out, nil
	}

	// Publish Tablet 0 first, setting prewrittenFileEnd so routing pages start
	// strictly past all pre-written leaf extents.
	t0 := s.tablets[0]
	t0Leaves, err := buildTabletLeaves(t0)
	if err != nil {
		return stats, err
	}
	c.prewrittenFileEnd = s.nextOff
	state := c.state.Load()
	firstKey := s.keyArena[s.leaves[0].firstS:s.leaves[0].firstE]
	var path filePrimaryMutationPath
	current, route, err := c.acquireIngestTabletPath(&path, state, firstKey)
	if err != nil {
		return stats, err
	}
	start := structuralIndexOfBucket(current, route.Bucket)
	if start < 0 {
		path.Release()
		return stats, storeio.ErrSegmentedTabletRouterCorrupt
	}
	err = c.commitPrimaryStructural(state, &path, structuralIngest,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			retired := []storeio.PageRef{current[start].ref}
			c.structuralCountDelta = t0.rows
			return t0Leaves, retired, nil, nil
		})
	path.Release()
	if err != nil {
		return stats, err
	}
	s.pubStarted = true
	c.prewrittenFileEnd = 0
	stats.Generations++
	stats.LeavesRewritten = 1
	stats.LeavesWritten += uint64(t0.end - t0.start)
	stats.Rows += uint64(t0.rows)
	stats.Inserted += uint64(t0.rows)

	// Attach Tablets 1..N-1 sequentially as macro right siblings.
	stepBytes := uint64(ingestLeavesPerGeneration) * uint64(storeio.CommonPrimaryLeafMaxExtentBytes)
	for ti := 1; ti < len(s.tablets); ti++ {
		if c.cache != nil {
			dirty, capacity := c.cache.DirtyWindow()
			if capacity > 0 && (dirty+stepBytes > capacity*3/4 || c.committer.NeedsFrameCheckpointFor(c.options.maxTransactionPages)) {
				if err := c.flushPublishedPhysicalLocked(); err != nil {
					return stats, err
				}
			}
		}
		prevTS := s.tablets[ti-1]
		ts := s.tablets[ti]
		prevLastLeaf := &s.leaves[prevTS.end-1]
		curFirstLeaf := &s.leaves[ts.start]
		prevLastKey := s.keyArena[prevLastLeaf.lastS:prevLastLeaf.lastE]
		curFirstKey := s.keyArena[curFirstLeaf.firstS:curFirstLeaf.firstE]
		var floorTmp [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		floorSlice, ferr := storeio.ShortestPrimaryFence(floorTmp[:len(curFirstKey)], prevLastKey, curFirstKey)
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
		err = c.commitPrimaryStructural(state, &p, structuralIngest,
			func(tx *storeio.WriteTransaction) (
				[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
				*primaryLocalizedLeafSplit, error,
			) {
				c.structuralCountDelta = ts.rows
				return kept, nil, &primaryLocalizedLeafSplit{
					macro: &primaryMacroTabletSplit{
						tabletID: ts.tabletID,
						floor:    floor,
						leaves:   macroLeaves,
					},
				}, nil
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

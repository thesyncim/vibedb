package durable

import (
	"errors"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/cores"
)

// ingestAppendMaxBytes bounds raw bytes gathered into one parallel append wave.
const ingestAppendMaxBytes = 8 << 20

// ingestParallelAppendWaves counts parallel append waves dispatched across all
// tables (used by unit tests to confirm the parallel path engaged).
var ingestParallelAppendWaves atomic.Uint64

type ingestAppendLeaf struct {
	firstRow, lastRow        int
	payloadStart, payloadEnd int
	rows                     int
}

type ingestAppendResult struct {
	payloads []byte
	leaves   []ingestAppendLeaf
	ok       bool
}

// ingestAppendWave holds a contiguous run of inline insert rows gathered from
// the sorted source for parallel compact-leaf encoding, plus per-segment output
// slots so crew work-stealing never aliases across segments.
type ingestAppendWave struct {
	arena   []byte
	rows    []ingestAheadRow
	results []ingestAppendResult
}

func (w *ingestAppendWave) reset(maxArenaCap int) {
	if maxArenaCap > 0 && cap(w.arena) > maxArenaCap {
		w.arena = nil
	} else {
		w.arena = w.arena[:0]
	}
	if maxArenaCap > 0 && cap(w.rows) > ingestLeavesPerGeneration*storeio.CompactPrimaryStripeMaxRows {
		w.rows = nil
	} else {
		w.rows = w.rows[:0]
	}
	for i := range w.results {
		w.results[i].payloads = w.results[i].payloads[:0]
		w.results[i].leaves = w.results[i].leaves[:0]
		w.results[i].ok = false
	}
}

func (w *ingestAppendWave) key(i int) []byte {
	r := &w.rows[i]
	return w.arena[r.key:r.keyEnd:r.keyEnd]
}

func (w *ingestAppendWave) value(i int) []byte {
	r := &w.rows[i]
	return w.arena[r.keyEnd:r.valueEnd:r.valueEnd]
}

func (c *Table) canParallelAppendWave(ws *ingestWorkspace) bool {
	if ws.ahead.active || ws.hasBulkShape || c.primaryExactActive() ||
		cores.Count() <= 1 || ingestLeavesPerGeneration-ws.leaves < 4 {
		return false
	}
	if n := ws.pendingSpans(); n > 0 {
		for _, s := range ws.spans[ws.spanHead : ws.spanHead+n] {
			if s.overflow != (storeio.PageRef{}) {
				return false
			}
		}
	}
	return true
}

func (c *Table) ingestAppendWaveRow(ws *ingestWorkspace, i, checkedUpTo int, needCheck bool) error {
	wave := &ws.appendWave
	if wave.rows[i].remove {
		return nil
	}
	key, value := wave.key(i), wave.value(i)
	if needCheck && i >= checkedUpTo {
		if err := c.validatePrimarySchema(value); err != nil {
			return err
		}
		var err error
		if value, err = c.canonicalPrimaryMutationValue(value); err != nil {
			return err
		}
		if len(value) > c.options.MaxDocumentBytes {
			return ErrDocumentTooLarge
		}
	}
	if i >= checkedUpTo {
		ws.stats.Inserted++
		ws.delta++
	}
	if c.primaryOverflowValueIsInline(len(value)) {
		return ws.appendRow(key, storeio.CommonPrimaryLeafValue{Inline: value})
	}
	head, err := c.stagePrimaryOverflowChain(ws.tx, value, ws.generation)
	if err != nil {
		return err
	}
	return ws.appendRow(key, storeio.CommonPrimaryLeafValue{Overflow: head})
}

func (c *Table) ingestAppendSequentialSlice(ws *ingestWorkspace, from, to, checkedUpTo int) (hitLimit bool, err error) {
	needCheck := !c.options.OpaqueValues && !ws.canonical
	for i := from; i < to; i++ {
		if err := c.ingestAppendWaveRow(ws, i, checkedUpTo, needCheck); err != nil {
			return false, err
		}
		if err := c.ingestCut(ws, false); err != nil {
			return false, err
		}
		if ws.leaves >= ingestLeavesPerGeneration {
			if err := c.ingestSpillRemaining(ws, i+1, to, checkedUpTo); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	if err := c.ingestCut(ws, true); err != nil {
		return false, err
	}
	return ws.leaves >= ingestLeavesPerGeneration, nil
}

// ingestSpillRemaining moves un-emitted wave rows [from, to) back into
// ws.spans so the next structural generation picks them up cleanly.
func (c *Table) ingestSpillRemaining(ws *ingestWorkspace, from, to, checkedUpTo int) error {
	needCheck := !c.options.OpaqueValues && !ws.canonical
	for i := from; i < to; i++ {
		if err := c.ingestAppendWaveRow(ws, i, checkedUpTo, needCheck); err != nil {
			return err
		}
	}
	return nil
}

func (c *Table) ingestAppendWarmupLeaf(ws *ingestWorkspace, carriedCount int) (emitted int, err error) {
	wave := &ws.appendWave
	n := len(wave.rows)
	if n == 0 {
		return 0, nil
	}
	maxLeafRows := ws.rows
	win := min(n, maxLeafRows)
	if win <= 0 {
		return 0, nil
	}
	needCheck := !c.options.OpaqueValues && !ws.canonical
	var recordsBuf []storeio.CommonPrimaryLeafRecord
	if cap(ws.records) < win {
		ws.records = make([]storeio.CommonPrimaryLeafRecord, win)
	}
	recordsBuf = ws.records[:win]
	var canonArena []byte
	type spanRef struct {
		s, e     int
		fromWave bool
	}
	spans := make([]spanRef, win)
	for i := range win {
		rawVal := wave.value(i)
		if !needCheck || i < carriedCount {
			spans[i] = spanRef{fromWave: true}
			continue
		}
		if err := c.validatePrimarySchema(rawVal); err != nil {
			return 0, err
		}
		canon, err := c.canonicalPrimaryMutationValue(rawVal)
		if err != nil {
			return 0, err
		}
		if len(canon) > c.options.MaxDocumentBytes {
			return 0, ErrDocumentTooLarge
		}
		if !c.primaryOverflowValueIsInline(len(canon)) {
			return 0, nil
		}
		if len(canon) == len(rawVal) && len(rawVal) > 0 && &canon[0] == &rawVal[0] {
			spans[i] = spanRef{fromWave: true}
		} else {
			s := len(canonArena)
			canonArena = append(canonArena, canon...)
			spans[i] = spanRef{s: s, e: len(canonArena)}
		}
	}
	for i := range win {
		var val []byte
		if spans[i].fromWave {
			val = wave.value(i)
		} else {
			val = canonArena[spans[i].s:spans[i].e:spans[i].e]
		}
		recordsBuf[i] = storeio.CommonPrimaryLeafRecord{
			Key:   wave.key(i),
			Value: storeio.CommonPrimaryLeafValue{Inline: val},
			Slot:  uint8(i),
		}
	}
	c.primaryUnifiedBuilder.SetBulkFSSTHints(true)
	c.primaryUnifiedBuilder.SetBulkCanonical(!c.options.OpaqueValues)
	c.primaryUnifiedBuilder.SetBulkFixedSchema(0, 0, nil, nil)
	fitN, payload, err := storeio.FitCompactPrimaryStripePrefix(recordsBuf, c.primaryUnifiedBuilder, 0)
	if err != nil {
		return 0, err
	}
	for {
		err = c.ingestEmit(ws, recordsBuf[:fitN], payload, recordsBuf[0].Key, recordsBuf[fitN-1].Key)
		payload = nil
		if err == nil {
			break
		}
		if !storeioErrIsLeafFull(err) || fitN < 2 {
			return 0, err
		}
		fitN--
	}
	if newRows := fitN - carriedCount; newRows > 0 {
		ws.stats.Inserted += uint64(newRows)
		ws.delta += int64(newRows)
	}
	ws.hint = fitN
	return fitN, nil
}

func storeioErrIsLeafFull(err error) bool {
	return errors.Is(err, storeio.ErrCommonPrimaryLeafFull)
}

type parallelAppendSeg struct{ start, end int }

// encodeParallelAppendSegments partitions wave rows [startOff, startOff+totalRows)
// across crew workers, clones/merges FSST hints against seedBuilder, and
// encodes compact primary leaf payloads into wave.results[:numSegs]. When
// isBulkStream is true, the first segment error is returned directly; otherwise
// failed segments leave ok=false so the caller falls back sequentially.
func (c *Table) encodeParallelAppendSegments(
	wave *ingestAppendWave,
	segsBuf *[128]parallelAppendSeg,
	startOff, totalRows, carriedCount, hint, maxLeafRows, maxDocBytes int,
	needCheck, isBulkStream bool,
	crew *primaryFoldCrew,
	seedBuilder *storeio.UnifiedPrimaryLeafBuilder,
	workers int,
) (segs []parallelAppendSeg, numSegs int, err error) {
	numSegs = workers
	if estLeaves := totalRows / max(hint, 1); estLeaves >= workers*12 {
		numSegs = workers * 2
	}
	if cap(wave.results) < numSegs {
		wave.results = make([]ingestAppendResult, numSegs)
	} else {
		wave.results = wave.results[:numSegs]
	}
	for i := range numSegs {
		wave.results[i].payloads = wave.results[i].payloads[:0]
		wave.results[i].leaves = wave.results[i].leaves[:0]
		wave.results[i].ok = false
	}
	if numSegs > len(segsBuf) {
		segs = make([]parallelAppendSeg, numSegs)
	} else {
		segs = segsBuf[:numSegs]
	}
	base, rem, pos := totalRows/numSegs, totalRows%numSegs, startOff
	for w := range numSegs {
		cnt := base
		if w < rem {
			cnt++
		}
		segs[w] = parallelAppendSeg{start: pos, end: pos + cnt}
		pos += cnt
	}

	activeLanes := min(crew.workers, numSegs)
	for li := range activeLanes {
		lane := &crew.lanes[li]
		lane.builder.SetBulkCanonical(!c.options.OpaqueValues)
		lane.builder.CopyBulkFSSTHintsFrom(seedBuilder)
	}

	results := wave.results
	var segErr atomic.Pointer[error]
	failSeg := func(res *ingestAppendResult, e error) {
		if isBulkStream {
			segErr.CompareAndSwap(nil, &e)
		}
		res.ok = false
	}

	crew.each(numSegs, func(lane *primaryFoldLane, w int) {
		res := &results[w]
		res.ok = true
		seg := segs[w]
		nSeg := seg.end - seg.start
		if nSeg == 0 {
			return
		}
		if cap(lane.appendRecords) < nSeg {
			lane.appendRecords = make([]storeio.CommonPrimaryLeafRecord, nSeg)
		} else {
			lane.appendRecords = lane.appendRecords[:nSeg]
		}
		if cap(lane.appendSpans) < nSeg {
			lane.appendSpans = make([]ingestAppendDocSpan, nSeg)
		} else {
			lane.appendSpans = lane.appendSpans[:nSeg]
		}
		records, spans := lane.appendRecords, lane.appendSpans
		lane.documents = lane.documents[:0]
		if needCheck {
			rawBytes := wave.rows[seg.end-1].valueEnd - wave.rows[seg.start].key
			lane.documents = slices.Grow(lane.documents, rawBytes)
		}
		for i := range nSeg {
			ri := seg.start + i
			rawVal := wave.value(ri)
			if !needCheck || ri < carriedCount {
				spans[i] = ingestAppendDocSpan{fromWave: true}
				continue
			}
			canon, ok := c.ingestCheckAhead(lane, rawVal)
			if !ok || len(canon) > maxDocBytes || !c.primaryOverflowValueIsInline(len(canon)) {
				failSeg(res, ErrBulkStreamFallback)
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
			val := wave.value(ri)
			if !spans[i].fromWave {
				val = lane.documents[spans[i].s:spans[i].e:spans[i].e]
			}
			records[i] = storeio.CommonPrimaryLeafRecord{
				Key:   wave.key(ri),
				Value: storeio.CommonPrimaryLeafValue{Inline: val},
				Slot:  uint8(i),
			}
		}
		off, segHint := 0, hint
		for off < nSeg {
			left := nSeg - off
			winCap := min(left, maxLeafRows)
			window := min(winCap, max(segHint+max(segHint/6, 8), 32))
			useHint := segHint
			if left > segHint && left <= segHint*2 && segHint >= 16 {
				window = left / 2
				useHint = window
			} else if !isBulkStream && maxLeafRows <= storeio.CommonPrimaryLeafWideSlots && left > maxLeafRows && left <= maxLeafRows*2 {
				window = left / 2
				useHint = window
			}
			var fitN int
			var payload []byte
			var ferr error
			for {
				sub := records[off : off+window]
				for i := range sub {
					sub[i].Slot = uint8(i)
				}
				fitN, payload, ferr = storeio.FitCompactPrimaryStripePrefix(sub, lane.builder, useHint)
				if ferr != nil {
					failSeg(res, ferr)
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
					payload, ferr = storeio.BuildCompactPrimaryStripePayload(sub[:fitN], lane.builder)
					if ferr == nil && storeio.PageHeaderSize+len(payload)+storeio.PageTrailerSize <= storeio.CommonPrimaryLeafMaxExtentBytes {
						break
					}
					if fitN < 2 {
						if ferr == nil {
							ferr = storeio.ErrCommonPrimaryLeafFull
						}
						failSeg(res, ferr)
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
		seedBuilder.MergeBulkFSSTHintsFrom(crew.lanes[li].builder)
	}
	if ep := segErr.Load(); ep != nil {
		return segs, numSegs, *ep
	}
	return segs, numSegs, nil
}

func (c *Table) ingestAppendSequentialFallback(ws *ingestWorkspace, upper []byte, startOff, carriedCount int, stoppedForOverflow bool) (bool, error) {
	hitLimit, err := c.ingestAppendSequentialSlice(ws, startOff, len(ws.appendWave.rows), carriedCount)
	if err != nil {
		return false, err
	}
	if hitLimit {
		return ws.headBefore(upper) || ws.pendingSpans() != 0, nil
	}
	if stoppedForOverflow {
		return c.ingestAppendFallbackLoop(ws, upper)
	}
	if ws.headBefore(upper) && ws.leaves >= ingestLeavesPerGeneration {
		return true, nil
	}
	return false, nil
}

func (c *Table) ingestAppendParallelWave(ws *ingestWorkspace, upper []byte) (bool, error) {
	wave := &ws.appendWave
	wave.reset(ingestAppendMaxBytes)

	carriedCount := ws.pendingSpans()
	if carriedCount > 0 {
		for _, s := range ws.spans[ws.spanHead : ws.spanHead+carriedCount] {
			row := ingestAheadRow{key: len(wave.arena)}
			wave.arena = append(wave.arena, ws.arena[s.keyStart:s.keyEnd]...)
			row.keyEnd = len(wave.arena)
			wave.arena = append(wave.arena, ws.arena[s.valueStart:s.valueEnd]...)
			row.valueEnd = len(wave.arena)
			wave.rows = append(wave.rows, row)
		}
		ws.resetWindow()
	}

	stoppedForOverflow := false
	gatherMore := func(limitRows, limitBytes int) error {
		for ws.headBefore(upper) && len(wave.rows) < limitRows {
			if ws.headRemove {
				if err := c.ingestAdvance(ws, true); err != nil {
					return err
				}
				continue
			}
			if !c.primaryOverflowValueIsInline(len(ws.headValue)) {
				stoppedForOverflow = true
				break
			}
			need := len(wave.arena) + len(ws.headKey) + len(ws.headValue)
			if len(wave.rows) > 0 && need > limitBytes {
				break
			}
			if cap(wave.arena) < need {
				target := max(cap(wave.arena)*2, need)
				if target > ingestAppendMaxBytes && need <= ingestAppendMaxBytes {
					target = ingestAppendMaxBytes
				}
				next := make([]byte, len(wave.arena), target)
				copy(next, wave.arena)
				wave.arena = next
			}
			row := ingestAheadRow{key: len(wave.arena)}
			wave.arena = append(wave.arena, ws.headKey...)
			row.keyEnd = len(wave.arena)
			wave.arena = append(wave.arena, ws.headValue...)
			row.valueEnd = len(wave.arena)
			wave.rows = append(wave.rows, row)
			if err := c.ingestAdvance(ws, true); err != nil {
				return err
			}
		}
		return nil
	}

	startOff := 0
	if ws.hint <= 0 {
		if err := gatherMore(max(min(ws.rows, 256), 2), 4*storeio.CommonPrimaryLeafMaxExtentBytes); err != nil {
			return false, err
		}
		if len(wave.rows) == 0 {
			if stoppedForOverflow {
				return c.ingestAppendFallbackLoop(ws, upper)
			}
			return c.finishIngestLeafRange(ws)
		}
		emitted, err := c.ingestAppendWarmupLeaf(ws, carriedCount)
		if err != nil {
			return false, err
		}
		if emitted == 0 {
			return c.ingestAppendSequentialFallback(ws, upper, 0, carriedCount, stoppedForOverflow)
		}
		startOff = emitted
	}

	targetLeaves := max((ingestLeavesPerGeneration-ws.leaves)*7/8, 2)
	hint := ws.hint
	maxRows := max(min(targetLeaves*hint, targetLeaves*ws.rows), 2*hint)
	if err := gatherMore(startOff+maxRows, ingestAppendMaxBytes); err != nil {
		return false, err
	}
	totalRows := len(wave.rows) - startOff
	if totalRows == 0 {
		if stoppedForOverflow {
			return c.ingestAppendFallbackLoop(ws, upper)
		}
		return c.finishIngestLeafRange(ws)
	}
	W := min(cores.Count(), totalRows/max(hint*2, 1))
	if totalRows < max(2*hint, 2) || W < 2 {
		return c.ingestAppendSequentialFallback(ws, upper, startOff, carriedCount, stoppedForOverflow)
	}
	if ws.crew == nil {
		var err error
		if ws.crew, err = c.startPrimaryCrew(W); err != nil {
			return false, err
		}
	}

	c.primaryUnifiedBuilder.SetBulkFSSTHints(true)
	ingestParallelAppendWaves.Add(1)
	var segsBuf [128]parallelAppendSeg
	segs, numSegs, _ := c.encodeParallelAppendSegments(
		wave, &segsBuf, startOff, totalRows, carriedCount, hint, ws.rows,
		c.options.MaxDocumentBytes, !c.options.OpaqueValues && !ws.canonical, false,
		ws.crew, c.primaryUnifiedBuilder, W,
	)

	for w := range numSegs {
		res := &wave.results[w]
		if !res.ok {
			if ws.leaves >= ingestLeavesPerGeneration {
				return true, c.ingestSpillRemaining(ws, segs[w].start, len(wave.rows), carriedCount)
			}
			hitLimit, err := c.ingestAppendSequentialSlice(ws, segs[w].start, segs[w].end, carriedCount)
			if err != nil {
				return false, err
			}
			if hitLimit {
				return true, c.ingestSpillRemaining(ws, segs[w].end, len(wave.rows), carriedCount)
			}
			continue
		}
		for li := range res.leaves {
			L := &res.leaves[li]
			if ws.leaves >= ingestLeavesPerGeneration {
				return true, c.ingestSpillRemaining(ws, L.firstRow, len(wave.rows), carriedCount)
			}
			payload := res.payloads[L.payloadStart:L.payloadEnd]
			if err := c.ingestEmit(ws, nil, payload, wave.key(L.firstRow), wave.key(L.lastRow)); err != nil {
				return false, err
			}
			if newRows := L.lastRow + 1 - max(L.firstRow, carriedCount); newRows > 0 {
				ws.stats.Inserted += uint64(newRows)
				ws.delta += int64(newRows)
			}
			if li+1 < len(res.leaves) {
				ws.hint = L.rows
			}
		}
	}
	if stoppedForOverflow {
		return c.ingestAppendFallbackLoop(ws, upper)
	}
	if ws.headBefore(upper) {
		if ws.leaves >= ingestLeavesPerGeneration {
			return true, nil
		}
		return c.ingestAppendRange(ws, upper)
	}
	return false, nil
}

func (c *Table) ingestAppendFallbackLoop(ws *ingestWorkspace, upper []byte) (bool, error) {
	for ws.headBefore(upper) {
		if !ws.headRemove {
			ws.stats.Inserted++
			ws.delta++
			if err := c.ingestAppendHead(ws); err != nil {
				return false, err
			}
		}
		if err := c.ingestAdvance(ws, true); err != nil {
			return false, err
		}
		if err := c.ingestCut(ws, false); err != nil {
			return false, err
		}
		if ws.leaves >= ingestLeavesPerGeneration && !ws.ahead.active && ws.headBefore(upper) {
			return true, nil
		}
	}
	return c.finishIngestLeafRange(ws)
}

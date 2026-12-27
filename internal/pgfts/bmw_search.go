package pgfts

import (
	"math"
	"slices"
)

func (m *BP128BMWIndex) searchOR(cursors []bmwCursor, k int, sc *BP128BMWScratch) {
	idx := m.idx
	heap := sc.heap
	order := sc.order
	active := sc.active[:0]
	prefixMax := sc.prefixMax
	tightMax := sc.tightMax
	evalIdxs := sc.evalIdxs
	evalScores := sc.evalScores
	docLens := idx.docLens
	avgDocLen := idx.avgDocLen
	var k1BOverAvg float64
	if avgDocLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / avgDocLen
	}
	n := len(cursors)

	// Sort order by ascending termMax so non-essential low-IDF terms sit at [0..split-1]
	// and essential high-IDF terms sit at [split..n-1].
	for i := range n {
		order[i] = i
	}
	for i := 1; i < n; i++ {
		key := order[i]
		keyMax := cursors[key].termMax
		j := i - 1
		for j >= 0 && cursors[order[j]].termMax > keyMax {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = key
	}
	prefixMax[0] = 0
	for i := range n {
		prefixMax[i+1] = prefixMax[i] + cursors[order[i]].termMax
	}

	// Warm up cursors once for Block-Max WAND.
	for i := range n {
		c := &cursors[i]
		m.decodeBlock(c, c.blockStart, sc)
		if !c.exhausted {
			active = append(active, i)
		}
	}

	split := 0
	updateSplit := func() {
		if len(heap) < k {
			return
		}
		th := heap[0].Score
		for split < n && bmwCannotBeat(prefixMax[split+1], th) {
			split++
		}
	}

	// Block-Max WAND loop while multiple terms remain essential (or heap is filling).
	for len(active) > 0 {
		if len(heap) == k {
			updateSplit()
			if split >= n {
				break
			}
			if split == n-1 {
				// Switch to ultra-tight single-essential-term block scanner with
				// non-essential block-max pre-checks before decoding ess blocks.
				ess := &cursors[order[n-1]]
				if ess.exhausted {
					break
				}
				startBI := ess.blockIdx
				startDocIdx := ess.docIdx
				nonEssMax := prefixMax[n-1]
				// Subtract any non-essential terms already exhausted.
				for j := range n - 1 {
					if cursors[order[j]].exhausted {
						nonEssMax -= cursors[order[j]].termMax
					}
				}
				for bi := startBI; bi < ess.blockEnd; bi++ {
					th := heap[0].Score
					essBMax := m.BlockMaxScore(ess.termIdx, bi)
					if bmwCannotBeat(nonEssMax+essBMax, th) {
						continue
					}
					// Tighten non-essential upper bound using block-max metadata
					// covering ess block [essFirst, essLast] (zero block unpacking!).
					essLast := idx.blockMeta[bi].lastDocID
					essFirst := uint32(0)
					if bi > ess.blockStart {
						essFirst = idx.blockMeta[bi-1].lastDocID + 1
					}
					tightNonEss := 0.0
					for j := range n - 1 {
						cj := &cursors[order[j]]
						if cj.exhausted {
							tightMax[j] = 0
							continue
						}
						st := cj.blockIdx
						if cj.decoded && cj.blockLast < essFirst {
							st = cj.blockIdx + 1
						}
						bound, ok := m.spanBlockMax(cj, st, essFirst, essLast, 4)
						if !ok {
							cj.exhausted = true
							nonEssMax -= cj.termMax
							tightMax[j] = 0
							continue
						}
						tightMax[j] = bound
						tightNonEss += bound
					}
					if bmwCannotBeat(tightNonEss+essBMax, th) {
						continue
					}
					if bi != ess.blockIdx || !ess.decoded {
						m.decodeBlock(ess, bi, sc)
						startDocIdx = 0
					}
					cnt := ess.docCount
					essIDFK1p1 := ess.idfK1p1
					for di := startDocIdx; di < cnt; di++ {
						docID := ess.docs[di]
						dl := docLens[docID]
						essFast := bm25ScoreFast(essIDFK1p1, ess.tfs[di], dl, k1BOverAvg)
						th = heap[0].Score
						if bmwCannotBeat(essFast+tightNonEss, th) {
							continue
						}
						essScore := bm25Score(ess.idf, ess.tfs[di], dl, avgDocLen)
						if bmwCannotBeat(essScore+tightNonEss, th) {
							continue
						}
						evalIdxs = evalIdxs[:0]
						evalScores = evalScores[:0]
						evalIdxs = append(evalIdxs, order[n-1])
						evalScores = append(evalScores, essScore)
						ess.curDoc = docID
						ess.curTF = ess.tfs[di]
						running := essScore
						remMax := tightNonEss
						alive := true
						for j := n - 2; j >= 0; j-- {
							if bmwCannotBeat(running+remMax, th) {
								alive = false
								break
							}
							cj := &cursors[order[j]]
							if cj.exhausted {
								continue
							}
							remMax -= tightMax[j]
							tf, found := m.lookupDocAt(cj, docID, running, remMax, true, th, sc)
							if found {
								cs := bm25Score(cj.idf, tf, dl, avgDocLen)
								running += cs
								evalIdxs = append(evalIdxs, order[j])
								evalScores = append(evalScores, cs)
							}
						}
						if !alive || running <= 0 {
							continue
						}
						exactScore := sumCanonicalEvalScores(cursors, evalIdxs, evalScores)
						if sc.RecordStats {
							sc.Stats.DocsScored++
						}
						if exactScore > 0 {
							heap = bmwMinHeapPush(heap, k, docID, float32(exactScore))
							if bmwCannotBeat(prefixMax[n], heap[0].Score) {
								sc.heap = heap
								sc.evalIdxs = evalIdxs
								sc.evalScores = evalScores
								sc.active = active
								if sc.RecordStats {
									sc.Stats.BlocksSkipped = sc.Stats.BlocksTotal - sc.Stats.BlocksDecoded
								}
								return
							}
						}
					}
					startDocIdx = 0
				}
				break
			}
		}

		// Sort active cursors by ascending curDoc.
		mActive := len(active)
		if mActive == 2 {
			if cursors[active[1]].curDoc < cursors[active[0]].curDoc {
				active[0], active[1] = active[1], active[0]
			}
		} else {
			for i := 1; i < mActive; i++ {
				key := active[i]
				keyDoc := cursors[key].curDoc
				j := i - 1
				for j >= 0 && cursors[active[j]].curDoc > keyDoc {
					active[j+1] = active[j]
					j--
				}
				active[j+1] = key
			}
		}

		if len(heap) < k {
			// Heap not full yet: score minDoc directly (DAAT).
			minDoc := cursors[active[0]].curDoc
			dl := docLens[minDoc]
			evalIdxs = evalIdxs[:0]
			evalScores = evalScores[:0]
			endP := 0
			for endP < mActive && cursors[active[endP]].curDoc == minDoc {
				ci := active[endP]
				evalIdxs = append(evalIdxs, ci)
				evalScores = append(evalScores, bm25Score(cursors[ci].idf, cursors[ci].curTF, dl, avgDocLen))
				endP++
			}
			exactScore := sumCanonicalEvalScores(cursors, evalIdxs, evalScores)
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if exactScore > 0 {
				heap = bmwMinHeapPush(heap, k, minDoc, float32(exactScore))
			}
			// Advance all cursors at minDoc.
			write := 0
			for i := range mActive {
				ci := active[i]
				c := &cursors[ci]
				if i < endP {
					m.advanceSkip(c, minDoc+1, sc)
				}
				if !c.exhausted {
					active[write] = ci
					write++
				}
			}
			active = active[:write]
			continue
		}

		// Heap is full: true Block-Max WAND pivot selection.
		th := heap[0].Score
		var upper float64
		pivot := -1
		for i := range mActive {
			upper += cursors[active[i]].termMax
			if !bmwCannotBeat(upper, th) {
				pivot = i
				break
			}
		}
		if pivot < 0 {
			break
		}
		pivotDoc := cursors[active[pivot]].curDoc
		for pivot+1 < mActive && cursors[active[pivot+1]].curDoc == pivotDoc {
			pivot++
		}

		// Compute tight block-max upper bound over active[0..pivot] at pivotDoc
		// without unpacking any intermediate blocks.
		var bSum float64
		minBlockLast := uint32(math.MaxUint32)
		for i := 0; i <= pivot; i++ {
			c := &cursors[active[i]]
			if c.blockLast >= pivotDoc {
				bSum += c.blockMax
				if c.blockLast < minBlockLast {
					minBlockLast = c.blockLast
				}
			} else {
				bi := m.findBlockAt(c, c.blockIdx+1, pivotDoc)
				if bi >= c.blockEnd {
					continue
				}
				bSum += m.BlockMaxScore(c.termIdx, bi)
				if last := idx.blockMeta[bi].lastDocID; last < minBlockLast {
					minBlockLast = last
				}
			}
		}

		if bmwCannotBeat(bSum, th) {
			// Safe block-max skip: no doc in [pivotDoc .. nextDoc-1] can beat th.
			nextDoc := minBlockLast
			if nextDoc < math.MaxUint32 {
				nextDoc++
			}
			if pivot+1 < mActive && cursors[active[pivot+1]].curDoc < nextDoc {
				nextDoc = cursors[active[pivot+1]].curDoc
			}
			// Advance the highest-termMax cursor in [0..pivot].
			advPos := 0
			bestMax := cursors[active[0]].termMax
			for i := 1; i <= pivot; i++ {
				if tm := cursors[active[i]].termMax; tm > bestMax {
					bestMax = tm
					advPos = i
				}
			}
			c := &cursors[active[advPos]]
			m.advanceSkip(c, nextDoc, sc)
			if c.exhausted {
				active = append(active[:advPos], active[advPos+1:]...)
			}
			continue
		}

		if cursors[active[0]].curDoc == pivotDoc {
			// All cursors in [0..pivot] align on pivotDoc; score exact!
			dl := docLens[pivotDoc]
			evalIdxs = evalIdxs[:0]
			evalScores = evalScores[:0]
			for i := 0; i <= pivot; i++ {
				ci := active[i]
				evalIdxs = append(evalIdxs, ci)
				evalScores = append(evalScores, bm25Score(cursors[ci].idf, cursors[ci].curTF, dl, avgDocLen))
			}
			exactScore := sumCanonicalEvalScores(cursors, evalIdxs, evalScores)
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if exactScore > 0 {
				heap = bmwMinHeapPush(heap, k, pivotDoc, float32(exactScore))
			}
			write := 0
			for i := range mActive {
				ci := active[i]
				c := &cursors[ci]
				if i <= pivot {
					m.advanceSkip(c, pivotDoc+1, sc)
				}
				if !c.exhausted {
					active[write] = ci
					write++
				}
			}
			active = active[:write]
			continue
		}

		// Align the highest-termMax cursor preceding pivotDoc to pivotDoc.
		advPos := 0
		bestMax := cursors[active[0]].termMax
		for i := 1; i < pivot; i++ {
			if cursors[active[i]].curDoc < pivotDoc {
				if tm := cursors[active[i]].termMax; tm > bestMax {
					bestMax = tm
					advPos = i
				}
			}
		}
		c := &cursors[active[advPos]]
		m.advanceSkip(c, pivotDoc, sc)
		if c.exhausted {
			active = append(active[:advPos], active[advPos+1:]...)
		}
	}

	sc.heap = heap
	sc.evalIdxs = evalIdxs
	sc.evalScores = evalScores
	sc.active = active
	if sc.RecordStats {
		sc.Stats.BlocksSkipped = sc.Stats.BlocksTotal - sc.Stats.BlocksDecoded
	}
}

func (m *BP128BMWIndex) searchAND(cursors []bmwCursor, k int, sc *BP128BMWScratch) {
	idx := m.idx
	heap := sc.heap
	order := sc.order
	n := len(cursors)

	// Order by ascending DF so the rarest term drives intersection.
	for i := range n {
		order[i] = i
	}
	for i := 1; i < n; i++ {
		key := order[i]
		keyDF := idx.termDF[cursors[key].termIdx]
		j := i - 1
		for j >= 0 && idx.termDF[cursors[order[j]].termIdx] > keyDF {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = key
	}

	// Quick term-level upper-bound check only applies when heap fills.
	// Initialize driver's first block lazily inside the loop so we can skip
	// low-scoring blocks before decoding!
	docLens := idx.docLens
	avgDocLen := idx.avgDocLen
	var k1BOverAvg float64
	if avgDocLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / avgDocLen
	}
	driver := &cursors[order[0]]
	driverIDFK1p1 := driver.idfK1p1
	driverBlock := driver.blockStart
	for driverBlock < driver.blockEnd {
		heapFull := len(heap) == k
		var thresholdF32 float32
		if heapFull {
			thresholdF32 = heap[0].Score
		}

		// Compute upper bound across all terms covering driverBlock without
		// unpacking any block!
		driverLast := idx.blockMeta[driverBlock].lastDocID
		driverFirst := uint32(0)
		if driverBlock > driver.blockStart {
			driverFirst = idx.blockMeta[driverBlock-1].lastDocID + 1
		}
		if heapFull {
			blockSum := m.BlockMaxScore(driver.termIdx, driverBlock)
			for i := 1; i < n; i++ {
				ci := &cursors[order[i]]
				start := ci.blockStart
				if ci.decoded {
					if ci.blockLast >= driverFirst {
						start = ci.blockIdx
					} else {
						start = ci.blockIdx + 1
					}
				}
				bound, ok := m.spanBlockMax(ci, start, driverFirst, driverLast, 4)
				if !ok {
					if sc.RecordStats {
						sc.Stats.BlocksSkipped += uint64(driver.blockEnd - driverBlock)
					}
					sc.heap = heap
					return
				}
				blockSum += bound
			}
			if bmwCannotBeat(blockSum, thresholdF32) {
				if sc.RecordStats {
					sc.Stats.BlocksSkipped++
				}
				driverBlock++
				continue
			}
		}

		// Decode driver block and intersect against followers.
		m.decodeBlock(driver, driverBlock, sc)
		cnt := driver.docCount
		for di := range cnt {
			docID := driver.docs[di]
			tf0 := driver.tfs[di]

			// If heap is full, check block-max upper bound for this exact docID
			// before unpacking followers (using exact driver score + current blockMax).
			heapFull = len(heap) == k
			var driverFast float64
			if heapFull {
				thresholdF32 = heap[0].Score
				driverFast = bm25ScoreFast(driverIDFK1p1, tf0, docLens[docID], k1BOverAvg)
			}

			matched := true
			for i := 1; i < n; i++ {
				ci := &cursors[order[i]]
				if ci.exhausted {
					sc.heap = heap
					return
				}
				if !ci.decoded || ci.blockLast < docID {
					start := ci.blockStart
					if ci.decoded {
						start = ci.blockIdx + 1
					}
					next := m.findBlockAt(ci, start, docID)
					if sc.RecordStats && next > start {
						sc.Stats.BlocksSkipped += uint64(next - start)
					}
					if next >= ci.blockEnd {
						ci.exhausted = true
						sc.heap = heap
						return
					}
					if heapFull {
						// Check block-max upper bound with driver's fast score and
						// ci's exact target block before unpacking!
						upper := driverFast + m.BlockMaxScore(ci.termIdx, next)
						for j := 1; j < n; j++ {
							if j == i {
								continue
							}
							cj := &cursors[order[j]]
							if j < i {
								upper += bm25ScoreFast(cj.idfK1p1, cj.curTF, docLens[docID], k1BOverAvg)
							} else if cj.decoded && cj.blockLast >= docID {
								upper += cj.blockMax
							} else {
								upper += cj.termMax
							}
						}
						if bmwCannotBeat(upper, thresholdF32) {
							matched = false
							break
						}
					}
					m.decodeBlock(ci, next, sc)
				}
				// Advance inside decoded block to docID via binary search.
				pos := binarySearchDoc(ci.docs[:], ci.docIdx, ci.docCount, docID)
				if pos >= ci.docCount {
					// Could still be in the next block — use advanceSkip.
					m.advanceSkip(ci, docID, sc)
					if ci.exhausted {
						sc.heap = heap
						return
					}
				} else {
					ci.docIdx = pos
					ci.curDoc = ci.docs[pos]
					ci.curTF = ci.tfs[pos]
				}
				if ci.curDoc != docID {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}

			// Exact BM25 score summed in ascending termIdx order (cursors[] is
			// already sorted by termIdx!) for bit-exact parity with BP128.
			dl := idx.docLens[docID]
			var docScore float64
			for ci := range n {
				c := &cursors[ci]
				var tf uint32
				if ci == order[0] {
					tf = tf0
				} else {
					tf = c.curTF
				}
				docScore += bm25Score(c.idf, tf, dl, idx.avgDocLen)
			}
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if docScore > 0 {
				heap = bmwMinHeapPush(heap, k, docID, float32(docScore))
			}
		}
		driverBlock++
	}
	sc.heap = heap
}

func sortIntsInline(a []int) {
	if len(a) <= 16 {
		for i := 1; i < len(a); i++ {
			v := a[i]
			j := i - 1
			for j >= 0 && a[j] > v {
				a[j+1] = a[j]
				j--
			}
			a[j+1] = v
		}
		return
	}
	slices.Sort(a)
}

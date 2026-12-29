package durable

import (
	"math"
	"sort"
)

const wandBlockSize = 128

// WANDPosting represents a single scored posting sorted by ascending DocID.
type WANDPosting struct {
	DocID uint64
	Score float32
}

// WANDTermList stores a term's postings alongside per-block maximum score and
// last-DocID metadata for lazy Block-Max WAND pruning. Zero on-disk changes.
type WANDTermList struct {
	Postings     []WANDPosting
	BlockMax     []float32
	BlockLastDoc []uint64
	TermMax      float32
	IDF          float32
}

// WANDStats records block pruning and scoring work performed by TopKBlockMaxWAND.
type WANDStats struct {
	BlocksScanned  uint64
	BlocksSkipped  uint64
	PostingsScored uint64
}

// BlockMaxWANDIndex holds lazily constructed per-term Block-Max WAND lists in RAM.
type BlockMaxWANDIndex struct {
	Terms []WANDTermList
}

// NewBlockMaxWANDIndex constructs an in-memory BlockMaxWANDIndex over per-term
// posting slices sorted by ascending DocID.
func NewBlockMaxWANDIndex(termPostings [][]WANDPosting) *BlockMaxWANDIndex {
	terms := make([]WANDTermList, len(termPostings))
	for i, p := range termPostings {
		terms[i] = BuildWANDTermList(p)
	}
	return &BlockMaxWANDIndex{Terms: terms}
}

// TopK executes exact Block-Max WAND top-K retrieval over idx.
func (idx *BlockMaxWANDIndex) TopK(k int) ([]WANDPosting, WANDStats) {
	if idx == nil {
		return nil, WANDStats{}
	}
	return TopKBlockMaxWAND(idx.Terms, k)
}

// BuildWANDTermList computes per-block max scores, last DocIDs, and TermMax
// over postings sorted by ascending DocID without modifying or copying postings.
func BuildWANDTermList(postings []WANDPosting) WANDTermList {
	if len(postings) == 0 {
		return WANDTermList{}
	}
	nBlocks := (len(postings) + wandBlockSize - 1) / wandBlockSize
	blockMax := make([]float32, nBlocks)
	blockLast := make([]uint64, nBlocks)
	var termMax float32
	for b := range nBlocks {
		start := b * wandBlockSize
		end := start + wandBlockSize
		if end > len(postings) {
			end = len(postings)
		}
		bMax := postings[start].Score
		for i := start + 1; i < end; i++ {
			if postings[i].Score > bMax {
				bMax = postings[i].Score
			}
		}
		blockMax[b] = bMax
		blockLast[b] = postings[end-1].DocID
		if b == 0 || bMax > termMax {
			termMax = bMax
		}
	}
	return WANDTermList{
		Postings:     postings,
		BlockMax:     blockMax,
		BlockLastDoc: blockLast,
		TermMax:      termMax,
	}
}

type wandCursor struct {
	list         *WANDTermList
	termIdx      int
	pos          int
	blockIdx     int
	docID        uint64
	score        float32
	termMax      float32
	blockEntered bool
}

func (c *wandCursor) advanceOne(stats *WANDStats) bool {
	c.pos++
	if c.pos >= len(c.list.Postings) {
		if !c.blockEntered {
			stats.BlocksSkipped++
		}
		c.blockIdx = len(c.list.BlockMax)
		return false
	}
	newBlock := c.pos / wandBlockSize
	if newBlock != c.blockIdx {
		if !c.blockEntered {
			stats.BlocksSkipped++
		}
		c.blockIdx = newBlock
		c.blockEntered = false
	}
	p := c.list.Postings[c.pos]
	c.docID = p.DocID
	c.score = p.Score
	return true
}

func (c *wandCursor) advanceTo(target uint64, stats *WANDStats) bool {
	if c.docID >= target {
		return true
	}
	nBlocks := len(c.list.BlockMax)
	// Shallow skip whole blocks via BlockLastDoc before touching Postings.
	b := c.blockIdx
	for b < nBlocks && c.list.BlockLastDoc[b] < target {
		b++
	}
	if b > c.blockIdx {
		if !c.blockEntered {
			stats.BlocksSkipped++
		}
		stats.BlocksSkipped += uint64(b - c.blockIdx - 1)
		c.blockIdx = b
		c.blockEntered = false
	}
	if b >= nBlocks {
		return false
	}
	start := max(c.pos, b*wandBlockSize)
	end := min((b+1)*wandBlockSize, len(c.list.Postings))
	rel := sort.Search(end-start, func(i int) bool {
		return c.list.Postings[start+i].DocID >= target
	})
	c.pos = start + rel
	p := c.list.Postings[c.pos]
	c.docID = p.DocID
	c.score = p.Score
	return true
}

func (c *wandCursor) shallowBlockAt(doc uint64) (blockMax float32, blockEnd uint64, ok bool) {
	b := c.blockIdx
	nBlocks := len(c.list.BlockMax)
	if b >= nBlocks {
		return 0, math.MaxUint64, false
	}
	if c.list.BlockLastDoc[b] < doc {
		rem := nBlocks - b
		off := sort.Search(rem, func(i int) bool {
			return c.list.BlockLastDoc[b+i] >= doc
		})
		b += off
		if b >= nBlocks {
			return 0, math.MaxUint64, false
		}
	}
	return c.list.BlockMax[b], c.list.BlockLastDoc[b], true
}

// wandUpperBoundSafe inflates sum slightly to cover worst-case IEEE-754 float32
// rounding across nTerms additions, guaranteeing zero false prunes.
func wandUpperBoundSafe(sum float64, nTerms int) float64 {
	if nTerms <= 1 || sum <= 0 || math.IsInf(sum, 1) || math.IsNaN(sum) {
		return sum
	}
	return sum * (1.0 + float64(nTerms)*6e-8)
}

func wandCanBeatHeap(upper float64, nTerms int, doc uint64, worst WANDPosting) bool {
	if math.IsNaN(upper) || math.IsInf(upper, 1) {
		return true
	}
	safe := wandUpperBoundSafe(upper, nTerms)
	thresh := float64(worst.Score)
	if safe > thresh {
		return true
	}
	return safe == thresh && doc < worst.DocID
}

func wandWorse(a, b WANDPosting) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.DocID > b.DocID
}

func wandHeapSiftUp(h []WANDPosting, i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !wandWorse(h[i], h[p]) {
			break
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
}

func wandHeapSiftDown(h []WANDPosting, i int) {
	n := len(h)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && wandWorse(h[right], h[left]) {
			worst = right
		}
		if !wandWorse(h[worst], h[i]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func wandSortCursors(cursors []wandCursor) {
	for i := 1; i < len(cursors); i++ {
		cur := cursors[i]
		j := i - 1
		for j >= 0 && (cursors[j].docID > cur.docID ||
			(cursors[j].docID == cur.docID && cursors[j].termIdx > cur.termIdx)) {
			cursors[j+1] = cursors[j]
			j--
		}
		cursors[j+1] = cur
	}
}

func wandScoreMatched(cursors []wandCursor, endIdx int, stats *WANDStats) float32 {
	// Sum matching terms in canonical ascending termIdx order so float32
	// results are bit-identical to exhaustive merge scoring.
	if endIdx == 0 {
		c := &cursors[0]
		if !c.blockEntered {
			c.blockEntered = true
			stats.BlocksScanned++
		}
		stats.PostingsScored++
		return c.score
	}
	type pair struct {
		termIdx int
		score   float32
	}
	var stack [8]pair
	matched := stack[:0]
	if endIdx+1 > len(stack) {
		matched = make([]pair, 0, endIdx+1)
	}
	for i := 0; i <= endIdx; i++ {
		c := &cursors[i]
		if !c.blockEntered {
			c.blockEntered = true
			stats.BlocksScanned++
		}
		stats.PostingsScored++
		matched = append(matched, pair{termIdx: c.termIdx, score: c.score})
	}
	for i := 1; i < len(matched); i++ {
		cur := matched[i]
		j := i - 1
		for j >= 0 && matched[j].termIdx > cur.termIdx {
			matched[j+1] = matched[j]
			j--
		}
		matched[j+1] = cur
	}
	var total float32
	for _, m := range matched {
		total += m.score
	}
	return total
}

func wandRemoveCursor(cursors []wandCursor, idx int) []wandCursor {
	last := len(cursors) - 1
	cursors[idx] = cursors[last]
	return cursors[:last]
}

func wandInitCursors(terms []WANDTermList) []wandCursor {
	cursors := make([]wandCursor, 0, len(terms))
	for i := range terms {
		t := &terms[i]
		if len(t.Postings) == 0 {
			continue
		}
		p := t.Postings[0]
		cursors = append(cursors, wandCursor{
			list:    t,
			termIdx: i,
			docID:   p.DocID,
			score:   p.Score,
			termMax: t.TermMax,
		})
	}
	return cursors
}

func wandFindPivot(cursors []wandCursor, heap []WANDPosting, k int) (int, bool) {
	if len(heap) < k {
		return 0, true
	}
	var upper float64
	pivotIdx := -1
	for i := range cursors {
		upper += float64(cursors[i].termMax)
		if wandCanBeatHeap(upper, i+1, cursors[i].docID, heap[0]) {
			pivotIdx = i
			break
		}
	}
	if pivotIdx < 0 {
		return 0, false
	}
	// Include every cursor sitting on pivotDoc so cursors[pivotIdx+1].docID > pivotDoc.
	pivotDoc := cursors[pivotIdx].docID
	for pivotIdx+1 < len(cursors) && cursors[pivotIdx+1].docID == pivotDoc {
		pivotIdx++
	}
	return pivotIdx, true
}

func wandSkipRemainingBlocks(c *wandCursor, stats *WANDStats) {
	rem := len(c.list.BlockMax) - c.blockIdx
	if c.blockEntered {
		rem--
	}
	if rem > 0 {
		stats.BlocksSkipped += uint64(rem)
	}
}

func wandTryBlockMaxSkip(cursors []wandCursor, pivotIdx int, worst WANDPosting, stats *WANDStats) ([]wandCursor, bool) {
	pivotDoc := cursors[pivotIdx].docID
	var blockUpper float64
	upperEnd := uint64(math.MaxUint64)
	for i := 0; i <= pivotIdx; i++ {
		bMax, bEnd, ok := cursors[i].shallowBlockAt(pivotDoc)
		if ok {
			blockUpper += float64(bMax)
			upperEnd = min(upperEnd, bEnd)
		}
	}
	if wandCanBeatHeap(blockUpper, pivotIdx+1, pivotDoc, worst) {
		return cursors, false
	}
	// Extend the skip window across later cursors whose blocks overlap [pivotDoc, upperEnd]
	// so dense term lists skip full blocks instead of advancing 1 docID at a time.
	termsCount := pivotIdx + 1
	for j := pivotIdx + 1; j < len(cursors); j++ {
		if cursors[j].docID > upperEnd {
			break
		}
		bMax, bEnd, ok := cursors[j].shallowBlockAt(pivotDoc)
		if !ok || cursors[j].docID > bEnd {
			upperEnd = min(upperEnd, cursors[j].docID-1)
			break
		}
		nextUpper := blockUpper + float64(bMax)
		if wandCanBeatHeap(nextUpper, termsCount+1, pivotDoc, worst) {
			upperEnd = min(upperEnd, cursors[j].docID-1)
			break
		}
		blockUpper = nextUpper
		termsCount++
		upperEnd = min(upperEnd, bEnd)
	}
	m := 0
	for i := 1; i <= pivotIdx; i++ {
		if cursors[i].termMax > cursors[m].termMax {
			m = i
		}
	}
	if upperEnd == math.MaxUint64 {
		wandSkipRemainingBlocks(&cursors[m], stats)
		return wandRemoveCursor(cursors, m), true
	}
	if !cursors[m].advanceTo(upperEnd+1, stats) {
		return wandRemoveCursor(cursors, m), true
	}
	return cursors, true
}

// TopKBlockMaxWAND returns the exact top-K highest total BM25 score documents
// across terms (sum across matching terms, ties broken by lowest DocID),
// bit-identical to exhaustive merge scoring.
func TopKBlockMaxWAND(terms []WANDTermList, k int) ([]WANDPosting, WANDStats) {
	var stats WANDStats
	if len(terms) == 0 {
		return nil, stats
	}
	if k <= 0 {
		for i := range terms {
			stats.BlocksSkipped += uint64(len(terms[i].BlockMax))
		}
		return nil, stats
	}
	cursors := wandInitCursors(terms)
	heap := make([]WANDPosting, 0, k)
	for len(cursors) > 0 {
		wandSortCursors(cursors)
		pivotIdx, ok := wandFindPivot(cursors, heap, k)
		if !ok {
			break
		}
		pivotDoc := cursors[pivotIdx].docID
		if len(heap) == k {
			var skipped bool
			cursors, skipped = wandTryBlockMaxSkip(cursors, pivotIdx, heap[0], &stats)
			if skipped {
				continue
			}
		}
		if cursors[0].docID == pivotDoc {
			endIdx := pivotIdx
			for endIdx+1 < len(cursors) && cursors[endIdx+1].docID == pivotDoc {
				endIdx++
			}
			cand := WANDPosting{DocID: pivotDoc, Score: wandScoreMatched(cursors, endIdx, &stats)}
			if len(heap) < k {
				heap = append(heap, cand)
				wandHeapSiftUp(heap, len(heap)-1)
			} else if wandWorse(heap[0], cand) {
				heap[0] = cand
				wandHeapSiftDown(heap, 0)
			}
			for i := endIdx; i >= 0; i-- {
				if !cursors[i].advanceOne(&stats) {
					cursors = wandRemoveCursor(cursors, i)
				}
			}
			continue
		}
		m := 0
		for i := 1; i < pivotIdx && cursors[i].docID < pivotDoc; i++ {
			if cursors[i].termMax > cursors[m].termMax {
				m = i
			}
		}
		if !cursors[m].advanceTo(pivotDoc, &stats) {
			cursors = wandRemoveCursor(cursors, m)
		}
	}
	for i := range cursors {
		wandSkipRemainingBlocks(&cursors[i], &stats)
	}
	sort.Slice(heap, func(i, j int) bool {
		if heap[i].Score != heap[j].Score {
			return heap[i].Score > heap[j].Score
		}
		return heap[i].DocID < heap[j].DocID
	})
	return heap, stats
}

package tin

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/filterset"
)

type streamPosTermCache struct {
	entry   streamTermEntry
	hdrs    []streamBlockHeader
	payBase uint64
	blk     int
	ids     [sealedBlockRows]DocID
	cnts    [sealedBlockRows]uint32
	nRows   int
	bases   []uint32
	pos     []uint32
	posBlk  int
}

func (tc *streamPosTermCache) hasPostings() bool {
	return tc.entry.isInlineHapax() || len(tc.hdrs) > 0
}

func (sr *SealedReader) ensurePosBlockLoaded(
	tc *streamPosTermCache,
	b int,
	sc *SealedReadScratch,
	stats *StreamStats,
) error {
	if tc.blk != b {
		bl := &tc.hdrs[b]
		nRead, err := sr.readAndUnpackBlock(tc.payBase, bl, sc, tc.ids[:], tc.cnts[:])
		if err != nil {
			return err
		}
		tc.nRows = int(bl.rows)
		tc.blk = b
		stats.BlocksRead++
		stats.BytesRead += nRead
	}
	if tc.posBlk == b {
		return nil
	}
	bl := &tc.hdrs[b]
	rows := int(bl.rows)
	if bl.baseW == 0 || bl.baseW > 32 {
		return fmt.Errorf("tin stream: invalid base bit-width %d", bl.baseW)
	}
	needBaseWords := (rows*int(bl.baseW) + 31) / 32
	if int(bl.basesWords) < needBaseWords {
		return fmt.Errorf("tin stream: truncated base words (%d < %d)", bl.basesWords, needBaseWords)
	}
	if bl.posW > 32 {
		return fmt.Errorf("tin stream: invalid pos bit-width %d", bl.posW)
	}
	totalWords := uint64(bl.basesWords) + uint64(bl.posWords)
	nBytesU64 := totalWords * 4
	idCntBytes := (uint64(bl.idsWords) + uint64(bl.cntsWords)) * 4
	if tc.payBase > sr.postEnd ||
		uint64(bl.payloadRelOff) > sr.postEnd-tc.payBase ||
		idCntBytes > sr.postEnd-tc.payBase-uint64(bl.payloadRelOff) {
		return fmt.Errorf("tin stream: positional block offset out of bounds")
	}
	posOff := tc.payBase + uint64(bl.payloadRelOff) + idCntBytes
	if nBytesU64 > sr.postEnd-posOff || nBytesU64 > uint64(math.MaxInt) {
		return fmt.Errorf("tin stream: positional block out of bounds")
	}
	nBytes := int(nBytesU64)
	if nBytes > 0 {
		sc.rawBytes = extendN(sc.rawBytes[:0], nBytes)
		if err := readAtFull(sr.r, sc.rawBytes, int64(posOff)); err != nil {
			return err
		}
		stats.BytesRead += int64(nBytes)
		raw := sc.rawBytes[:nBytes]
		nBases := int(bl.basesWords)
		tc.bases = extendN(tc.bases[:0], nBases)
		bases := tc.bases[:nBases]
		for i := 0; i < nBases; i++ {
			o := i * 4
			bases[i] = binary.LittleEndian.Uint32(raw[o : o+4])
		}
		posWords := int(bl.posWords)
		tc.pos = extendN(tc.pos[:0], posWords)
		pos := tc.pos[:posWords]
		baseByteOff := nBases * 4
		for i := 0; i < posWords; i++ {
			o := baseByteOff + i*4
			pos[i] = binary.LittleEndian.Uint32(raw[o : o+4])
		}
	} else {
		tc.bases = tc.bases[:0]
		tc.pos = tc.pos[:0]
	}
	tc.posBlk = b
	return nil
}

func (sr *SealedReader) appendTermDocPositions(
	tc *streamPosTermCache,
	doc DocID,
	sc *SealedReadScratch,
	stats *StreamStats,
	dst []uint32,
) ([]uint32, error) {
	if tc.entry.isInlineHapax() {
		if doc == tc.entry.inlineDocID() {
			dst = append(dst, tc.entry.inlinePos())
		}
		return dst, nil
	}
	if len(tc.hdrs) == 0 {
		return dst, nil
	}
	// O(1) hit when doc falls in the already-cached block before binary search.
	b := -1
	if tc.blk >= 0 && tc.blk < len(tc.hdrs) &&
		DocID(tc.hdrs[tc.blk].firstDocID) <= doc &&
		(tc.blk+1 >= len(tc.hdrs) || doc < DocID(tc.hdrs[tc.blk+1].firstDocID)) {
		b = tc.blk
	} else {
		lo, hi := 0, len(tc.hdrs)
		for lo < hi {
			m := int(uint(lo+hi) >> 1)
			if DocID(tc.hdrs[m].firstDocID) <= doc {
				lo = m + 1
			} else {
				hi = m
			}
		}
		if lo == 0 {
			return dst, nil
		}
		b = lo - 1
	}
	if tc.blk != b {
		bl := &tc.hdrs[b]
		nRead, err := sr.readAndUnpackBlock(tc.payBase, bl, sc, tc.ids[:], tc.cnts[:])
		if err != nil {
			return dst, err
		}
		tc.nRows = int(bl.rows)
		tc.blk = b
		stats.BlocksRead++
		stats.BytesRead += nRead
	}
	// Binary search inside block ids.
	rlo, rhi := 0, tc.nRows
	for rlo < rhi {
		m := rlo + (rhi-rlo)/2
		if tc.ids[m] < doc {
			rlo = m + 1
		} else {
			rhi = m
		}
	}
	if rlo >= tc.nRows || tc.ids[rlo] != doc {
		return dst, nil
	}
	if err := sr.ensurePosBlockLoaded(tc, b, sc, stats); err != nil {
		return dst, err
	}
	bl := &tc.hdrs[b]
	baseR := packReaderSeek(tc.bases, 0, uint32(rlo)*uint32(bl.baseW))
	cur := baseR.next(bl.baseW)
	dst = append(dst, cur)
	c := tc.cnts[rlo]
	if c > 1 {
		if bl.posW == 0 {
			return dst, fmt.Errorf("tin stream: posW=0 with tf=%d > 1", c)
		}
		var posBit uint64
		for k := 0; k < rlo; k++ {
			posBit += uint64(tc.cnts[k]-1) * uint64(bl.posW)
		}
		needBits := posBit + uint64(c-1)*uint64(bl.posW)
		if posBit > math.MaxUint32 || needBits > uint64(len(tc.pos))*32 {
			return dst, fmt.Errorf("tin stream: positional gaps truncated")
		}
		posR := packReaderSeek(tc.pos, 0, uint32(posBit))
		for t := uint32(1); t < c; t++ {
			cur += posR.next(bl.posW)
			dst = append(dst, cur)
		}
	}
	return dst, nil
}

func (sr *SealedReader) collectTermDocIDsRange(
	tc *streamPosTermCache,
	hasRange bool,
	minDoc, maxDoc DocID,
	sc *SealedReadScratch,
	stats *StreamStats,
	dst []DocID,
) ([]DocID, error) {
	if tc.entry.isInlineHapax() {
		d := tc.entry.inlineDocID()
		if !hasRange || (d >= minDoc && d <= maxDoc) {
			dst = append(dst, d)
		}
		return dst, nil
	}
	hdrs := tc.hdrs
	if len(hdrs) == 0 {
		return dst, nil
	}
	bStart, bEnd := 0, len(hdrs)
	if hasRange {
		// First block that may contain minDoc is the last block with firstDocID <= minDoc.
		lo, hi := 0, len(hdrs)
		for lo < hi {
			m := int(uint(lo+hi) >> 1)
			if DocID(hdrs[m].firstDocID) <= minDoc {
				lo = m + 1
			} else {
				hi = m
			}
		}
		if lo > 0 {
			bStart = lo - 1
		}
		// Last block that may contain maxDoc is the last block with firstDocID <= maxDoc.
		lo, hi = bStart, len(hdrs)
		for lo < hi {
			m := int(uint(lo+hi) >> 1)
			if DocID(hdrs[m].firstDocID) <= maxDoc {
				lo = m + 1
			} else {
				hi = m
			}
		}
		bEnd = lo
		if bStart >= bEnd {
			return dst, nil
		}
	}
	for b := bStart; b < bEnd; b++ {
		bl := &hdrs[b]
		nRead, err := sr.readAndUnpackBlock(tc.payBase, bl, sc, sc.ids[:], sc.cnts[:])
		if err != nil {
			return dst, err
		}
		stats.BlocksRead++
		stats.BytesRead += nRead
		dst = append(dst, sc.ids[:bl.rows]...)
	}
	return dst, nil
}

// TopKPhrase executes a streaming phrase query with slop and per-slot
// alternatives directly against io.ReaderAt. Only candidate documents that
// satisfy all constrained slots load positional blocks from disk.
// When topK <= 0, all matching documents are returned in rank order.
func (sr *SealedReader) TopKPhrase(
	ph []PhrasePos,
	slop int,
	boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if len(ph) == 0 || sr.nDocs == 0 {
		return out, stats, nil
	}
	if !sr.hasPositions {
		return out, stats, errNoPositions
	}
	sc, pooled := borrowScratch(scratch)
	defer releaseScratch(sc, pooled)
	matched, tf, dl, err := sr.phraseCollect(ph, slop, nil, sc, &stats)
	if err != nil {
		return out, stats, err
	}
	return sr.phraseTopK(sc, matched, tf, dl, idf(int(sr.nDocs), len(matched)), sr.AvgDocLen(), boost, topK, out), stats, nil
}

// phraseCollect gathers a phrase's matching live documents (dead nil for a
// plain reader) with their occurrence counts and lengths into sc.phMatched,
// sc.tf, and sc.dl, which the returned slices alias. Scoring is the
// caller's: a layered phrase needs both layers' match counts before its
// idf exists.
func (sr *SealedReader) phraseCollect(
	ph []PhrasePos,
	slop int,
	dead *Tombstones,
	sc *SealedReadScratch,
	stats *StreamStats,
) ([]DocID, []float64, []float64, error) {
	anchor := -1
	for i, slot := range ph {
		if slot.Any {
			continue
		}
		if len(slot.Alts) == 0 {
			return nil, nil, nil, nil
		}
		if anchor == -1 {
			anchor = i
		}
	}
	if anchor == -1 {
		// All-Any phrase: every window of len(ph) words in every document.
		nLen := uint32(len(ph))
		matched := sc.phMatched[:0]
		tf := sc.tf[:0]
		dl := sc.dl[:0]
		for i, length := range sr.lenVals {
			if length >= nLen && length > 0 {
				id := sr.docAt(i)
				if dead.Has(id) {
					continue
				}
				matched = append(matched, id)
				tf = append(tf, float64(length-nLen+1))
				dl = append(dl, float64(length))
			}
		}
		sc.phMatched, sc.tf, sc.dl = matched[:0], tf[:0], dl[:0]
		return matched, tf, dl, nil
	}

	// One positional cache per distinct alternative, sized before use.
	if err := sr.openPhraseCaches(sc, ph, stats); err != nil {
		return nil, nil, nil, err
	}
	for t, slot := range ph {
		if slot.Any {
			continue
		}
		anyLive := false
		for _, ci := range sc.slotCaches(t) {
			if sc.posCaches[ci].hasPostings() {
				anyLive = true
				break
			}
		}
		if !anyLive {
			return nil, nil, nil, nil
		}
	}

	// Order constrained slots by ascending total docFreq so the rarest slot
	// drives candidate intersection and later slots skip non-overlapping blocks.
	slotOrder := extendN(sc.wandOrder[:0], 0)
	for t, slot := range ph {
		if !slot.Any {
			slotOrder = append(slotOrder, t)
		}
	}
	for i := 1; i < len(slotOrder); i++ {
		key := slotOrder[i]
		keyDF := uint64(0)
		for _, ci := range sc.slotCaches(key) {
			keyDF += uint64(sc.posCaches[ci].entry.docFreq)
		}
		j := i - 1
		for j >= 0 {
			jDF := uint64(0)
			for _, ci := range sc.slotCaches(slotOrder[j]) {
				jDF += uint64(sc.posCaches[ci].entry.docFreq)
			}
			if jDF <= keyDF {
				break
			}
			slotOrder[j+1] = slotOrder[j]
			j--
		}
		slotOrder[j+1] = key
	}

	// Collect candidate docs by intersecting all constrained slots' doc sets.
	cands := sc.phCands[:0]
	firstSlot := true
	for _, t := range slotOrder {
		slot := ph[t]
		slotDocs := sc.phSlotDocs[:0]
		hasRange := !firstSlot && len(cands) > 0
		var minDoc, maxDoc DocID
		if hasRange {
			minDoc = cands[0]
			maxDoc = cands[len(cands)-1]
		}
		for _, ci := range sc.slotCaches(t) {
			tc := &sc.posCaches[ci]
			if !tc.hasPostings() {
				continue
			}
			var err error
			slotDocs, err = sr.collectTermDocIDsRange(tc, hasRange, minDoc, maxDoc, sc, stats, slotDocs)
			if err != nil {
				return nil, nil, nil, err
			}
		}
		if len(slot.Alts) > 1 && len(slotDocs) > 1 {
			slices.Sort(slotDocs)
			slotDocs = slices.Compact(slotDocs)
		}
		if firstSlot {
			cands = append(cands, slotDocs...)
			firstSlot = false
		} else {
			cands = intersectInto(cands, slotDocs, cands[:0])
		}
		sc.phSlotDocs = slotDocs[:0]
		if len(cands) == 0 {
			sc.wandOrder = slotOrder[:0]
			sc.phCands = cands
			return nil, nil, nil, nil
		}
	}
	sc.wandOrder = slotOrder[:0]

	// Verify positional chains on candidate documents only.
	slotsBuf := extendN(sc.phSlots[:0], len(ph))
	posStage := sc.phStage[:0]
	matched := sc.phMatched[:0]
	tf := sc.tf[:0]
	dl := sc.dl[:0]
	lists := extendN(sc.phLists[:0], len(ph))

	for _, doc := range cands {
		docLen := sr.docLength(doc)
		if docLen == 0 || dead.Has(doc) {
			continue
		}
		stage := posStage[:0]
		complete := true
		for t, slot := range ph {
			if slot.Any {
				lists[t] = nil
				continue
			}
			start := len(stage)
			for _, ci := range sc.slotCaches(t) {
				tc := &sc.posCaches[ci]
				if !tc.hasPostings() {
					continue
				}
				var err error
				stage, err = sr.appendTermDocPositions(tc, doc, sc, stats, stage)
				if err != nil {
					return nil, nil, nil, err
				}
			}
			tail := stage[start:]
			if len(slot.Alts) > 1 && len(tail) > 1 {
				slices.Sort(tail)
				tail = slices.Compact(tail)
				stage = stage[:start+len(tail)]
			}
			lists[t] = tail
			if len(tail) == 0 {
				complete = false
				break
			}
		}
		posStage = stage
		if !complete {
			continue
		}
		hits := 0
		for _, a := range lists[anchor] {
			if _, _, ok := chainFrom(ph, lists, docLen, anchor, a, slop, slotsBuf); ok {
				hits++
			}
		}
		if hits > 0 {
			matched = append(matched, doc)
			tf = append(tf, float64(hits))
			dl = append(dl, float64(docLen))
		}
	}
	clear(lists)
	sc.phCands, sc.phSlots, sc.phStage, sc.phLists = cands[:0], slotsBuf[:0], posStage[:0], lists[:0]
	sc.phMatched, sc.tf, sc.dl = matched[:0], tf[:0], dl[:0]
	return matched, tf, dl, nil
}

// phraseTopK scores a phrase's matched documents from their occurrence
// counts under (idfV, avg) and appends the ranked top-K.
func (sr *SealedReader) phraseTopK(sc *SealedReadScratch, matched []DocID, tf, dl []float64, idfV, avg, boost float64, topK int, out []Scored) []Scored {
	return sr.phraseTopKFiltered(sc, matched, tf, dl, idfV, avg, boost, topK, nil, nil, out)
}

func (sr *SealedReader) phraseTopKFiltered(sc *SealedReadScratch, matched []DocID, tf, dl []float64, idfV, avg, boost float64, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) []Scored {
	if len(matched) == 0 || (fs != nil && fs.Popcount() == 0) {
		sc.tf, sc.dl = tf[:0], dl[:0]
		return out
	}
	if fs != nil {
		w := 0
		for i, d := range matched {
			if filterAllowsDoc(fs, res, d) {
				matched[w] = d
				tf[w] = tf[i]
				dl[w] = dl[i]
				w++
			}
		}
		matched, tf, dl = matched[:w], tf[:w], dl[:w]
		if w == 0 {
			sc.tf, sc.dl = tf[:0], dl[:0]
			return out
		}
	}
	scores := bm25Scores(idfV, avg, boost, tf, dl, sc.sc[:0])
	h := sc.heap[:0]
	for i, d := range matched {
		h = append(h, Scored{Doc: d, Score: scores[i]})
	}
	sortScored(h)
	if topK > 0 && len(h) > topK {
		h = h[:topK]
	}
	sc.tf, sc.dl, sc.sc, sc.heap = tf[:0], dl[:0], scores[:0], h[:0]
	return append(out, h...)
}

// Score executes a parsed TINQL Query directly against io.ReaderAt, for
// every operator, with the bits and top-K Index.Score returns over the
// same postings. Single terms, all-term ORs (Block-Max WAND), all-term
// ANDs, and phrases run their dedicated streams; every other shape runs
// the shared evaluator over the stream (sealed_source.go). A positional
// shape against a stream without positional sections, or a corrupt block,
// returns the error.
func (sr *SealedReader) Score(
	q Query,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.ScoreFilteredWithResolver(q, topK, nil, nil, scratch, out)
}

// ScoreFiltered executes q directly against io.ReaderAt restricted to ordinals
// set in fs (nil means unfiltered), pruning non-matching ordinals before BM25
// scoring and heap insertion with 0 B/op, 0 allocs/op on warm scratch.
func (sr *SealedReader) ScoreFiltered(
	q Query,
	topK int,
	fs *filterset.FilterSet,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.ScoreFilteredWithResolver(q, topK, fs, nil, scratch, out)
}

// ScoreFilteredWithResolver executes q against io.ReaderAt restricted to
// documents permitted by (fs, res). When res == nil, uint64(DocID) is tested
// directly as the FilterSet ordinal (identity mode).
func (sr *SealedReader) ScoreFilteredWithResolver(
	q Query,
	topK int,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	if fs != nil && fs.Popcount() == 0 {
		return out, StreamStats{}, nil
	}
	switch q.Op {
	case OpTerm:
		if sr.nDocs == 0 {
			return out, StreamStats{}, nil
		}
		entry, ok := sr.findTerm(q.Term)
		if !ok || entry.docFreq == 0 {
			return out, StreamStats{}, nil
		}
		sc, pooled := borrowScratch(scratch)
		defer releaseScratch(sc, pooled)
		return sr.topKTermStats(q.Term, idf(int(sr.nDocs), int(entry.docFreq)), sr.AvgDocLen(), q.boostOf(), topK, nil, fs, res, sc, out)
	case OpOr:
		if len(q.Kids) > 0 && allTerms(q.Kids) {
			sc, pooled := borrowScratch(scratch)
			defer releaseScratch(sc, pooled)
			dfs := sc.kidDF[:0]
			for _, k := range q.Kids {
				dfs = append(dfs, int(sr.DocFreq(k.Term)))
			}
			sc.kidDF = dfs
			return sr.topKOrWAND(q.Kids, q.boostOf(), topK, int(sr.nDocs), sr.AvgDocLen(), dfs, nil, fs, res, sc, out)
		}
	case OpAnd:
		if len(q.Kids) > 0 && allTerms(q.Kids) {
			sc, pooled := borrowScratch(scratch)
			defer releaseScratch(sc, pooled)
			dfs := sc.kidDF[:0]
			for _, k := range q.Kids {
				dfs = append(dfs, int(sr.DocFreq(k.Term)))
			}
			sc.kidDF = dfs
			return sr.topKAnd(q.Kids, q.boostOf(), topK, int(sr.nDocs), sr.AvgDocLen(), dfs, nil, fs, res, sc, out)
		}
	case OpPhrase:
		var stats StreamStats
		if sr.nDocs == 0 || len(q.Phrase) == 0 {
			return out, stats, nil
		}
		if !sr.hasPositions {
			return out, stats, errNoPositions
		}
		sc, pooled := borrowScratch(scratch)
		defer releaseScratch(sc, pooled)
		matched, tf, dl, err := sr.phraseCollect(q.Phrase, q.Slop, nil, sc, &stats)
		if err != nil {
			return out, stats, err
		}
		return sr.phraseTopKFiltered(sc, matched, tf, dl, idf(int(sr.nDocs), len(matched)), sr.AvgDocLen(), q.boostOf(), topK, fs, res, out), stats, nil
	}
	return sr.scoreGenericFiltered(q, topK, fs, res, scratch, out)
}

// ScoreFilteredInto scores q restricted to (fs, res) using scratch and
// appending hits to out with 0 allocs/op on warm calls.
func (sr *SealedReader) ScoreFilteredInto(
	q Query,
	topK int,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, error) {
	scored, _, err := sr.ScoreFilteredWithResolver(q, topK, fs, res, scratch, out)
	return scored, err
}

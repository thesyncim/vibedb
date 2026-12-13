package tin

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// Streaming evaluation source: the generic evaluators over a SealedReader.
//
// sealedSource binds one reader to one query's SealedReadScratch and
// implements postingSource, so SealedReader.Match, the shapes
// SealedReader.Score has no dedicated stream for, and RefreshScoreStats
// run the very tree walk Index runs — the canonical fold holds by
// construction. Every leaf decodes posting blocks one at a time into the
// scratch (ReadAt, payload CRC check, unpack), never hydrating a list into
// a resident structure. A leaf materializes a whole run only where the
// heap leaf does and the operator needs it: a term's document or span run
// under a boolean or span node, a scored run under a scored boolean, and
// the anchor-alternative union a phrase walks. An all-term conjunction
// probes its longer lists block by block and decodes only blocks holding a
// driver document.
//
// The evaluators have no error returns, so the source latches the first
// I/O, CRC, or format error, every later leaf appends nothing, and the
// entry point discards the partial result and returns the error: a corrupt
// block fails closed exactly like the dedicated streams.

// errNoPositions rejects a positional query against a stream written
// without positional sections.
var errNoPositions = errors.New("tin stream: index has no positional streams")

// sealedSource is one query's view of a SealedReader; it lives inside the
// query's SealedReadScratch so binding it to an interface never allocates.
// dead, when set, is the layered view's tombstone set (layered.go): every
// leaf drops a dead base document before it reaches the evaluator, so the
// source is exactly the base layer's live documents. A plain reader binds
// with dead nil.
type sealedSource struct {
	sr    *SealedReader
	rs    *SealedReadScratch
	dead  *Tombstones
	err   error
	stats StreamStats
}

var _ postingSource = (*sealedSource)(nil)

// bind points the scratch's source at sr for one query.
func (rs *SealedReadScratch) bind(sr *SealedReader) *sealedSource {
	rs.src = sealedSource{sr: sr, rs: rs}
	return &rs.src
}

// unbind drops the reader so idle scratch pins nothing, returning the
// query's latched error and block statistics.
func (rs *SealedReadScratch) unbind() (StreamStats, error) {
	st, err := rs.src.stats, rs.src.err
	rs.src = sealedSource{}
	return st, err
}

func (s *sealedSource) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

func (s *sealedSource) corpus() (int, uint64) { return int(s.sr.nDocs), s.sr.tokens }

func (s *sealedSource) termDocCount(term uint64) int { return int(s.sr.DocFreq(term)) }

// termHeadersForEntry reads entry's block headers into the scratch, returning
// the payload base; ok is false on a latched or read error.
func (s *sealedSource) termHeadersForEntry(entry streamTermEntry) (payBase uint64, ok bool) {
	if s.err != nil || entry.isInlineHapax() {
		return 0, false
	}
	rs := s.rs
	var n int64
	var err error
	rs.hdrBytes, rs.blkHdrs, n, err = s.sr.readBlockHeaders(entry, rs.hdrBytes, rs.blkHdrs)
	if err != nil {
		s.fail(err)
		return 0, false
	}
	s.stats.BlocksTotal += len(rs.blkHdrs)
	s.stats.BytesRead += n
	return entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize, true
}

// readBlock decodes one block's ids and counts into the scratch.
func (s *sealedSource) readBlock(payBase uint64, bl *streamBlockHeader) bool {
	n, err := s.sr.readAndUnpackBlock(payBase, bl, s.rs, s.rs.ids[:], s.rs.cnts[:])
	if err != nil {
		s.fail(err)
		return false
	}
	s.stats.BlocksRead++
	s.stats.BytesRead += n
	return true
}

func (s *sealedSource) appendTermDocs(_ *queryScratch, term uint64, out []DocID) []DocID {
	if s.err != nil {
		return out
	}
	entry, found := s.sr.findTerm(term)
	if !found || entry.docFreq == 0 || entry.nBlocks == 0 {
		return out
	}
	if entry.isInlineHapax() {
		doc := entry.inlineDocID()
		if !s.dead.Has(doc) {
			out = append(out, doc)
		}
		return out
	}
	payBase, ok := s.termHeadersForEntry(entry)
	if !ok {
		return out
	}
	rs := s.rs
	for b := range rs.blkHdrs {
		bl := &rs.blkHdrs[b]
		if !s.readBlock(payBase, bl) {
			return out
		}
		if s.dead == nil {
			out = append(out, rs.ids[:bl.rows]...)
			continue
		}
		for _, id := range rs.ids[:bl.rows] {
			if !s.dead.Has(id) {
				out = append(out, id)
			}
		}
	}
	return out
}

// liveRows compacts the block just decoded into the scratch to its live
// rows and returns their count.
func (s *sealedSource) liveRows(rows int) int {
	return compactLive(s.dead, s.rs.ids[:], s.rs.cnts[:], rows)
}

// OrdinalResolver maps an external document ID to its canonical dense uint32
// ordinal in a shared snapshot ordinal space. Returning ok == false excludes
// the document (unknown or tombstoned).
//
// When nil is passed to ScoreFilteredWithResolver / ScoreFilteredInto, TIN
// treats uint64(DocID) directly as the FilterSet ordinal (identity mode),
// enabling full block-range and NextSet leapfrog skipping.
type OrdinalResolver interface {
	ResolveOrdinal(docID uint64) (uint32, bool)
}

// filterAllowsDoc reports whether doc passes fs (nil allows all) under res
// (nil treats uint64(doc) directly as the FilterSet ordinal).
func filterAllowsDoc(fs *filterset.FilterSet, res OrdinalResolver, doc DocID) bool {
	if fs == nil {
		return true
	}
	if res == nil {
		return fs.HasUint64(uint64(doc))
	}
	ord, ok := res.ResolveOrdinal(uint64(doc))
	return ok && fs.Has(ord)
}

// compactLive compacts one decoded block's first rows (ids and counts
// together, order kept) to the rows dead does not hold, returning their
// count; a nil set keeps every row.
func compactLive(dead *Tombstones, ids []DocID, cnts []uint32, rows int) int {
	return compactLiveFiltered(dead, nil, nil, ids, cnts, rows)
}

// compactLiveFiltered compacts one decoded block's first rows (ids and counts
// together, order kept) to rows not dead and allowed by (fs, res) (nil fs means
// all), returning the surviving row count with zero allocations.
func compactLiveFiltered(dead *Tombstones, fs *filterset.FilterSet, res OrdinalResolver, ids []DocID, cnts []uint32, rows int) int {
	if dead == nil && fs == nil {
		return rows
	}
	w := 0
	if res == nil {
		for k := 0; k < rows; k++ {
			id := ids[k]
			if dead.Has(id) || (fs != nil && !fs.HasUint64(uint64(id))) {
				continue
			}
			ids[w], cnts[w] = id, cnts[k]
			w++
		}
		return w
	}
	for k := 0; k < rows; k++ {
		id := ids[k]
		if dead.Has(id) || !filterAllowsDoc(fs, res, id) {
			continue
		}
		ids[w], cnts[w] = id, cnts[k]
		w++
	}
	return w
}

// filterScoredByFilterSet compacts s in place to documents allowed by (fs, res)
// (no-op when fs == nil) with zero allocations.
func filterScoredByFilterSet(s []Scored, fs *filterset.FilterSet, res OrdinalResolver) []Scored {
	if fs == nil {
		return s
	}
	if fs.Popcount() == 0 {
		return s[:0]
	}
	w := 0
	if res == nil {
		for _, item := range s {
			if fs.HasUint64(uint64(item.Doc)) {
				s[w] = item
				w++
			}
		}
		return s[:w]
	}
	for _, item := range s {
		if filterAllowsDoc(fs, res, item.Doc) {
			s[w] = item
			w++
		}
	}
	return s[:w]
}

// scoreTerm mirrors Index.scoreTerm block by block: the same statistics,
// the same kernel, element-wise identical bits (bm25Scores is batching
// independent).
func (s *sealedSource) scoreTerm(qsc *queryScratch, term uint64, boost float64, acc *[]Scored) {
	sr := s.sr
	if sr.nDocs == 0 {
		return
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return
	}
	s.scoreTermWith(qsc, term, boost, idf(int(sr.nDocs), int(entry.docFreq)), float64(sr.tokens)/float64(sr.nDocs), acc)
}

// scoreTermWith appends term's BM25 run under caller-pinned statistics:
// the reader's own (scoreTerm) or the layered view's combined ones. Dead
// rows leave each block before the kernel runs; the kernel is element-wise,
// so the surviving rows score exactly as they would unfiltered.
func (s *sealedSource) scoreTermWith(qsc *queryScratch, term uint64, boost, idfV, avg float64, acc *[]Scored) {
	if s.err != nil {
		return
	}
	entry, found := s.sr.findTerm(term)
	if !found || entry.docFreq == 0 || entry.nBlocks == 0 {
		return
	}
	sr := s.sr
	if entry.isInlineHapax() {
		doc := entry.inlineDocID()
		if !s.dead.Has(doc) {
			dl := float64(sr.docLength(doc))
			*acc = append(*acc, Scored{Doc: doc, Score: bm25One(idfV, avg, boost, 1, dl)})
		}
		return
	}
	payBase, ok := s.termHeadersForEntry(entry)
	if !ok {
		return
	}
	rs := s.rs
	tf, dl, sc := qsc.scoreTF[:0], qsc.scoreDL[:0], qsc.scoreOut[:0]
	for b := range rs.blkHdrs {
		bl := &rs.blkHdrs[b]
		if !s.readBlock(payBase, bl) {
			break
		}
		rows := s.liveRows(int(bl.rows))
		tf = extendN(tf[:0], rows)
		dl = extendN(dl[:0], rows)
		u32ToF64(rs.cnts[:rows], tf)
		for k := 0; k < rows; k++ {
			dl[k] = float64(sr.docLength(rs.ids[k]))
		}
		sc = bm25Scores(idfV, avg, boost, tf, dl, sc[:0])
		for k := 0; k < rows; k++ {
			*acc = append(*acc, Scored{Doc: rs.ids[k], Score: sc[k]})
		}
	}
	qsc.scoreTF, qsc.scoreDL, qsc.scoreOut = tf[:0], dl[:0], sc[:0]
}

// matchTermsIntoWithScratch intersects all-term kids: the rarest list
// drives (decoded whole, it is the output bound), and every other list is
// probed in ascending driver order, decoding only the blocks a surviving
// driver document falls in.
func (s *sealedSource) matchTermsIntoWithScratch(sc *queryScratch, kids []Query, out []DocID) []DocID {
	if len(kids) == 0 || s.err != nil {
		return out
	}
	short := 0
	var shortDF uint32
	for i, k := range kids {
		e, ok := s.sr.findTerm(k.Term)
		if !ok || e.docFreq == 0 {
			return out
		}
		if i == 0 || e.docFreq < shortDF {
			short, shortDF = i, e.docFreq
		}
	}
	base := len(out)
	out = s.appendTermDocs(sc, kids[short].Term, out)
	driver := out[base:]
	for i, k := range kids {
		if i == short {
			continue
		}
		if len(driver) == 0 || s.err != nil {
			break
		}
		driver = s.probeTerm(k.Term, driver)
	}
	return out[:base+len(driver)]
}

// probeTerm keeps the ascending driver documents term holds, in place.
func (s *sealedSource) probeTerm(term uint64, driver []DocID) []DocID {
	if s.err != nil {
		return driver[:0]
	}
	entry, found := s.sr.findTerm(term)
	if !found || entry.docFreq == 0 || entry.nBlocks == 0 {
		return driver[:0]
	}
	if entry.isInlineHapax() {
		doc := entry.inlineDocID()
		if _, ok := slices.BinarySearch(driver, doc); ok {
			driver[0] = doc
			return driver[:1]
		}
		return driver[:0]
	}
	payBase, ok := s.termHeadersForEntry(entry)
	if !ok {
		return driver[:0]
	}
	rs := s.rs
	hdrs := rs.blkHdrs
	b, loaded, row, rows := 0, -1, 0, 0
	w := 0
	for _, d := range driver {
		for b+1 < len(hdrs) && DocID(hdrs[b+1].firstDocID) <= d {
			b++
		}
		if DocID(hdrs[b].firstDocID) > d {
			continue
		}
		if loaded != b {
			if !s.readBlock(payBase, &hdrs[b]) {
				return driver[:0]
			}
			loaded, row, rows = b, 0, int(hdrs[b].rows)
		}
		for row < rows && rs.ids[row] < d {
			row++
		}
		if row < rows && rs.ids[row] == d {
			driver[w] = d
			w++
		}
	}
	return driver[:w]
}

// openPosCache readies tc for term's positional blocks; an absent term
// leaves tc empty, so lookups through it find nothing.
func (sr *SealedReader) openPosCache(tc *streamPosTermCache, term uint64, rs *SealedReadScratch, stats *StreamStats) error {
	tc.hdrs = tc.hdrs[:0]
	tc.blk, tc.posBlk, tc.nRows = -1, -1, 0
	entry, ok := sr.findTerm(term)
	tc.entry = entry
	if !ok || entry.docFreq == 0 || entry.nBlocks == 0 {
		tc.entry.hash = term
		return nil
	}
	if entry.isInlineHapax() {
		tc.ids[0] = entry.inlineDocID()
		tc.cnts[0] = 1
		tc.nRows = 1
		tc.blk = 0
		tc.posBlk = 0
		return nil
	}
	var n int64
	var err error
	rs.hdrBytes, tc.hdrs, n, err = sr.readBlockHeaders(entry, rs.hdrBytes, tc.hdrs)
	if err != nil {
		return err
	}
	stats.BlocksTotal += len(tc.hdrs)
	stats.BytesRead += n
	tc.payBase = entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
	return nil
}

func (s *sealedSource) appendTermSpans(_ *queryScratch, term uint64, out []spanHit) []spanHit {
	sr, rs := s.sr, s.rs
	if s.err != nil {
		return out
	}
	if !sr.hasPositions {
		s.fail(errNoPositions)
		return out
	}
	tc := &rs.spanCache
	if err := sr.openPosCache(tc, term, rs, &s.stats); err != nil {
		s.fail(err)
		return out
	}
	if tc.entry.isInlineHapax() {
		doc := tc.entry.inlineDocID()
		if !s.dead.Has(doc) {
			p := tc.entry.inlinePos()
			out = append(out, spanHit{doc: doc, start: p, end: p + 1})
		}
		return out
	}
	for b := range tc.hdrs {
		if err := sr.ensurePosBlockLoaded(tc, b, rs, &s.stats); err != nil {
			s.fail(err)
			return out
		}
		bl := &tc.hdrs[b]
		var gapBits uint64
		for k := 0; k < tc.nRows; k++ {
			gapBits += uint64(tc.cnts[k] - 1)
		}
		if gapBits > 0 && bl.posW == 0 {
			s.fail(fmt.Errorf("tin stream: posW=0 with gaps in block %d", b))
			return out
		}
		if gapBits*uint64(bl.posW) > uint64(len(tc.pos))*32 {
			s.fail(fmt.Errorf("tin stream: positional gaps truncated"))
			return out
		}
		baseR := packReaderAt(tc.bases, 0)
		posR := packReaderAt(tc.pos, 0)
		for k := 0; k < tc.nRows; k++ {
			doc := tc.ids[k]
			cur := baseR.next(bl.baseW)
			if s.dead.Has(doc) {
				// The gap stream is shared by the block's rows: a
				// dead row still consumes its gaps.
				for t := uint32(1); t < tc.cnts[k]; t++ {
					posR.next(bl.posW)
				}
				continue
			}
			out = append(out, spanHit{doc: doc, start: cur, end: cur + 1})
			for t := uint32(1); t < tc.cnts[k]; t++ {
				cur += posR.next(bl.posW)
				out = append(out, spanHit{doc: doc, start: cur, end: cur + 1})
			}
		}
	}
	return out
}

func (s *sealedSource) appendAllDocs(out []DocID) []DocID {
	sr := s.sr
	for i := range sr.lenVals {
		if id := sr.docAt(i); !s.dead.Has(id) {
			out = append(out, id)
		}
	}
	return out
}

func (s *sealedSource) appendAllSpans(out []spanHit) []spanHit {
	sr := s.sr
	for i, length := range sr.lenVals {
		if id := sr.docAt(i); !s.dead.Has(id) {
			out = append(out, spanHit{doc: id, start: 0, end: length})
		}
	}
	// The table ascends; the sort orders out's earlier contents as the
	// heap leaf does.
	sortSpanHits(out)
	return out
}

func (s *sealedSource) filterSpans(f FilterSpec, in, out []spanHit) []spanHit {
	for _, sp := range in {
		if length, ok := s.sr.docLen(sp.doc); ok {
			if window := filterWindowLen(f, length); sp.start >= window[0] && sp.end <= window[1] {
				out = append(out, sp)
			}
		}
	}
	return out
}

func (s *sealedSource) appendDocLens(_ *queryScratch, docs []DocID, dl []float64) []float64 {
	for _, d := range docs {
		dl = append(dl, float64(s.sr.docLength(d)))
	}
	return dl
}

// openPhraseCaches readies one positional term cache per distinct
// alternative of ph's constrained slots in rs.posCaches, and resolves every
// slot's alternatives to cache indices once (see slotCaches), so per-document
// lookups never search. The cache slice is sized before any cache is
// addressed, so cache pointers stay valid for the whole phrase evaluation.
func (sr *SealedReader) openPhraseCaches(rs *SealedReadScratch, ph []PhrasePos, stats *StreamStats) error {
	if rs.phIndex == nil {
		rs.phIndex = make(map[uint64]int32)
	}
	clear(rs.phIndex)
	hashes := rs.phHashes[:0]
	alt := rs.phAlt[:0]
	off := extendN(rs.phAltOff[:0], len(ph)+1)
	for t, slot := range ph {
		off[t] = int32(len(alt))
		if slot.Any {
			continue
		}
		for _, h := range slot.Alts {
			ci, ok := rs.phIndex[h]
			if !ok {
				ci = int32(len(hashes))
				rs.phIndex[h] = ci
				hashes = append(hashes, h)
			}
			alt = append(alt, ci)
		}
	}
	off[len(ph)] = int32(len(alt))
	rs.phHashes, rs.phAlt, rs.phAltOff = hashes, alt, off
	if cap(rs.posCaches) < len(hashes) {
		grown := make([]streamPosTermCache, len(hashes))
		copy(grown, rs.posCaches[:cap(rs.posCaches)])
		rs.posCaches = grown
	}
	rs.posCaches = rs.posCaches[:len(hashes)]
	for i, h := range hashes {
		if err := sr.openPosCache(&rs.posCaches[i], h, rs, stats); err != nil {
			return err
		}
	}
	return nil
}

// slotCaches returns slot t's alternatives as rs.posCaches indices, in
// alternative order (repeats included).
func (rs *SealedReadScratch) slotCaches(t int) []int32 {
	return rs.phAlt[rs.phAltOff[t]:rs.phAltOff[t+1]]
}

// slotPositions mirrors Index.slotPositions: the ascending, duplicate-free
// union of the slot's alternatives' positions in doc, appended to stage.
func (s *sealedSource) slotPositions(caches []int32, doc DocID, stage []uint32) ([]uint32, []uint32) {
	base := len(stage)
	for _, ci := range caches {
		var err error
		stage, err = s.sr.appendTermDocPositions(&s.rs.posCaches[ci], doc, s.rs, &s.stats, stage)
		if err != nil {
			s.fail(err)
			return nil, stage[:base]
		}
	}
	tail := stage[base:]
	if len(caches) > 1 {
		slices.Sort(tail)
		tail = slices.Compact(tail)
		stage = stage[:base+len(tail)]
	}
	if len(tail) == 0 {
		return nil, stage
	}
	return tail, stage
}

func (s *sealedSource) phraseSpans(sc *queryScratch, ph []PhrasePos, slop int, out []spanHit) []spanHit {
	out, _ = s.phrase(sc, ph, slop, false, out, nil)
	return out
}

func (s *sealedSource) matchPhraseDocsWithScratch(sc *queryScratch, ph []PhrasePos, slop int, out []DocID) []DocID {
	_, out = s.phrase(sc, ph, slop, true, nil, out)
	return out
}

// phrase mirrors Index.phraseSpans (docsOnly false: one span per anchor
// occurrence whose chain completes) and Index.matchPhraseDocsWithScratch
// (docsOnly true: each document once, on its first chain). Candidates are
// the anchor alternatives' union; a candidate absent from the length table
// is skipped, as the heap skips one absent from its document map.
func (s *sealedSource) phrase(sc *queryScratch, ph []PhrasePos, slop int, docsOnly bool, spans []spanHit, docs []DocID) ([]spanHit, []DocID) {
	sr, rs := s.sr, s.rs
	if len(ph) == 0 || s.err != nil {
		return spans, docs
	}
	anchor := -1
	for i, slot := range ph {
		if !slot.Any && len(slot.Alts) > 0 {
			anchor = i
			break
		}
	}
	if anchor == -1 {
		// All-Any: every window of len(ph) words in every document.
		n := uint32(len(ph))
		for i, length := range sr.lenVals {
			id := sr.docAt(i)
			if s.dead.Has(id) {
				continue
			}
			if docsOnly {
				if n <= length {
					docs = append(docs, id)
				}
				continue
			}
			for st := uint32(0); st+n <= length && length > 0; st++ {
				spans = append(spans, spanHit{doc: id, start: st, end: st + n})
			}
		}
		return spans, docs
	}
	if !sr.hasPositions {
		s.fail(errNoPositions)
		return spans, docs
	}
	if err := sr.openPhraseCaches(rs, ph, &s.stats); err != nil {
		s.fail(err)
		return spans, docs
	}
	cands := rs.phCands[:0]
	for _, h := range ph[anchor].Alts {
		cands = s.appendTermDocs(sc, h, cands)
	}
	sortDocIDs(cands)
	cands = dedupeInto(cands)
	lists := extendN(rs.phLists[:0], len(ph))
	slots := extendN(rs.phSlots[:0], len(ph))
	stage := rs.phStage[:0]
	for _, doc := range cands {
		if s.err != nil {
			break
		}
		length, ok := sr.docLen(doc)
		if !ok {
			continue
		}
		stage = stage[:0]
		complete := true
		for t, slot := range ph {
			if slot.Any {
				lists[t] = nil
				continue
			}
			var tail []uint32
			tail, stage = s.slotPositions(rs.slotCaches(t), doc, stage)
			lists[t] = tail
			if len(tail) == 0 {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		for _, a := range lists[anchor] {
			if s0, s1, ok := chainFrom(ph, lists, length, anchor, a, slop, slots); ok {
				if docsOnly {
					docs = append(docs, doc)
					break
				}
				spans = append(spans, spanHit{doc: doc, start: s0, end: s1 + 1})
			}
		}
	}
	clear(lists)
	rs.phCands, rs.phLists, rs.phSlots, rs.phStage = cands[:0], lists[:0], slots[:0], stage[:0]
	return spans, docs
}

// docAt returns the DocID of the length table's ith row.
func (sr *SealedReader) docAt(i int) DocID {
	if sr.lenContig {
		return DocID(sr.lenBase + uint64(i))
	}
	return DocID(sr.lenIDs[i])
}

// Match appends every document matching q, ascending, and returns out:
// Index.Match's contract over the stream, for every operator. Warm calls
// with a reused (or pooled nil) scratch allocate nothing for term,
// boolean, and phrase trees; span operators allocate bounded by the query
// shape, as on the heap. A corrupt or unreadable block returns out
// unchanged and the error.
func (sr *SealedReader) Match(q Query, scratch *SealedReadScratch, out []DocID) ([]DocID, error) {
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	base := len(out)
	out = matchInto(rs.bind(sr), &rs.qs, q, out)
	if _, err := rs.unbind(); err != nil {
		return out[:base], err
	}
	return out, nil
}

// RefreshScoreStats recomputes st for q exactly as Index.RefreshScoreStats
// does over the same postings: average length plus one idf per idf-bearing
// node in preorder, span nodes counting their matches. Per-row SCORE()
// (ScoreSingle) then scores rows against the reader's statistics with no
// hydration. Warm calls allocate nothing beyond the match buffer's growth.
func (sr *SealedReader) RefreshScoreStats(q Query, st *ScoreStats, scratch *SealedReadScratch) (*ScoreStats, error) {
	if st == nil {
		st = &ScoreStats{}
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	refreshScoreStats(rs.bind(sr), &rs.qs, q, st)
	if _, err := rs.unbind(); err != nil {
		return st, err
	}
	return st, nil
}

// scoreGeneric scores q through the shared evaluator: every shape the
// dedicated streams do not cover.
func (sr *SealedReader) scoreGeneric(q Query, topK int, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	return sr.scoreGenericFiltered(q, topK, nil, nil, scratch, out)
}

func (sr *SealedReader) scoreGenericFiltered(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	if fs != nil && fs.Popcount() == 0 {
		return out, StreamStats{}, nil
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	qs := &rs.qs
	qs.scratchS = qs.scratchS[:0]
	scoreIntoWithScratch(rs.bind(sr), qs, q, &qs.scratchS)
	stats, err := rs.unbind()
	if err == nil {
		filtered := filterScoredByFilterSet(qs.scratchS, fs, res)
		out = append(out, topKScored(filtered, topK)...)
	}
	qs.scratchS = qs.scratchS[:0]
	stats.BlocksSkipped = stats.BlocksTotal - stats.BlocksRead
	return out, stats, err
}

// docLen returns id's length and whether the length table holds id: the
// presence the heap reads from its document map. docLength folds absence
// to 0, as the heap's length lookup does.
func (sr *SealedReader) docLen(id DocID) (uint32, bool) {
	u := uint64(id)
	if sr.lenContig {
		if u >= sr.lenBase {
			if d := u - sr.lenBase; d < uint64(len(sr.lenVals)) {
				return sr.lenVals[d], true
			}
		}
		return 0, false
	}
	lo, hi := 0, len(sr.lenIDs)
	for lo < hi {
		m := lo + (hi-lo)/2
		if sr.lenIDs[m] < u {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(sr.lenIDs) && sr.lenIDs[lo] == u {
		return sr.lenVals[lo], true
	}
	return 0, false
}

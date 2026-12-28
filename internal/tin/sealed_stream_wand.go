package tin

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/filterset"
)

func (sr *SealedReader) readBlockHeadersScratch(entry streamTermEntry, sc *SealedReadScratch) ([]streamBlockHeader, int64, error) {
	var n int64
	var err error
	sc.blkHdrs, n, err = sr.readBlockHeadersScratchInto(entry, sc, sc.blkHdrs)
	return sc.blkHdrs, n, err
}

func (sr *SealedReader) readBlockHeadersScratchInto(entry streamTermEntry, sc *SealedReadScratch, dst []streamBlockHeader) ([]streamBlockHeader, int64, error) {
	if entry.isInlineHapax() || entry.nBlocks == 0 {
		return dst[:0], 0, nil
	}
	nb := int(entry.nBlocks)
	hdrBytesLenU64 := uint64(entry.nBlocks) * streamBlkHdrSize
	if entry.termMetaOff > sr.postEnd || hdrBytesLenU64 > sr.postEnd-entry.termMetaOff || hdrBytesLenU64 > uint64(math.MaxInt) {
		return dst, 0, fmt.Errorf("tin stream: block headers out of bounds")
	}
	hdrBytesLen := int(hdrBytesLenU64)
	raw := sc.ensureHdrBytes(hdrBytesLen)
	if err := readAtFull(sr.r, raw, int64(entry.termMetaOff)); err != nil {
		return dst, 0, err
	}
	dst = extendN(dst[:0], nb)
	decodeStreamBlockHeaders(raw[:hdrBytesLen], dst)
	return dst, int64(hdrBytesLen), nil
}

func (sr *SealedReader) readBlockHeaders(entry streamTermEntry, rawBuf []byte, dst []streamBlockHeader) ([]byte, []streamBlockHeader, int64, error) {
	if entry.isInlineHapax() || entry.nBlocks == 0 {
		return rawBuf, dst[:0], 0, nil
	}
	nb := int(entry.nBlocks)
	hdrBytesLenU64 := uint64(entry.nBlocks) * streamBlkHdrSize
	if entry.termMetaOff > sr.postEnd || hdrBytesLenU64 > sr.postEnd-entry.termMetaOff || hdrBytesLenU64 > uint64(math.MaxInt) {
		return rawBuf, dst, 0, fmt.Errorf("tin stream: block headers out of bounds")
	}
	hdrBytesLen := int(hdrBytesLenU64)
	rawBuf = extendN(rawBuf[:0], hdrBytesLen)
	if err := readAtFull(sr.r, rawBuf, int64(entry.termMetaOff)); err != nil {
		return rawBuf, dst, 0, err
	}
	dst = extendN(dst[:0], nb)
	decodeStreamBlockHeaders(rawBuf[:hdrBytesLen], dst)
	return rawBuf, dst, int64(hdrBytesLen), nil
}

func decodeStreamBlockHeaders(raw []byte, dst []streamBlockHeader) {
	for i := range dst {
		o := i * streamBlkHdrSize
		b := raw[o : o+streamBlkHdrSize]
		dst[i] = streamBlockHeader{
			firstDocID:    binary.LittleEndian.Uint64(b[0:8]),
			rows:          b[8],
			idW:           b[9],
			cntW:          b[10],
			baseW:         b[11],
			posW:          b[12],
			flags:         b[13],
			idsWords:      binary.LittleEndian.Uint16(b[14:16]),
			cntsWords:     binary.LittleEndian.Uint16(b[16:18]),
			basesWords:    binary.LittleEndian.Uint16(b[18:20]),
			maxTF:         binary.LittleEndian.Uint32(b[20:24]),
			minDocLen:     binary.LittleEndian.Uint32(b[24:28]),
			payloadRelOff: binary.LittleEndian.Uint32(b[28:32]),
			posWords:      binary.LittleEndian.Uint32(b[32:36]),
			payloadCRC:    binary.LittleEndian.Uint32(b[36:40]),
		}
	}
}

func (sr *SealedReader) readAndUnpackBlock(
	payBase uint64,
	bl *streamBlockHeader,
	scratch *SealedReadScratch,
	idsDst []DocID,
	cntsDst []uint32,
) (int64, error) {
	rows := int(bl.rows)
	if rows <= 0 || rows > sealedBlockRows {
		return 0, fmt.Errorf("tin stream: invalid block rows %d", rows)
	}
	if bl.idW > 32 {
		return 0, fmt.Errorf("tin stream: invalid id bit-width %d", bl.idW)
	}
	if bl.idW == 0 {
		if bl.idsWords != 0 {
			return 0, fmt.Errorf("tin stream: non-zero id words (%d) for idW=0", bl.idsWords)
		}
	} else {
		needIDWords := ((rows-1)*int(bl.idW) + 31) / 32
		if int(bl.idsWords) < needIDWords {
			return 0, fmt.Errorf("tin stream: truncated id words (%d < %d)", bl.idsWords, needIDWords)
		}
	}
	if bl.cntW > 32 {
		return 0, fmt.Errorf("tin stream: invalid count bit-width %d", bl.cntW)
	}
	if bl.cntW == 0 {
		if bl.cntsWords != 0 {
			return 0, fmt.Errorf("tin stream: non-zero count words (%d) for cntW=0", bl.cntsWords)
		}
	} else {
		needCntWords := (rows*int(bl.cntW) + 31) / 32
		if int(bl.cntsWords) < needCntWords {
			return 0, fmt.Errorf("tin stream: truncated count words (%d < %d)", bl.cntsWords, needCntWords)
		}
	}

	nWords := int(bl.idsWords) + int(bl.cntsWords)
	nBytes := nWords * 4
	if payBase > sr.postEnd || uint64(bl.payloadRelOff) > sr.postEnd-payBase || uint64(nBytes) > sr.postEnd-payBase-uint64(bl.payloadRelOff) {
		return 0, fmt.Errorf("tin stream: block payload out of bounds")
	}
	if nBytes > 0 {
		raw := scratch.ensureRawBytes(nBytes)
		off := int64(payBase) + int64(bl.payloadRelOff)
		if err := readAtFull(sr.r, raw, off); err != nil {
			return 0, err
		}
		if gotCRC := crc32c.Checksum(raw); gotCRC != bl.payloadCRC {
			return 0, fmt.Errorf("tin stream: block payload crc mismatch (got %#08x, want %#08x)", gotCRC, bl.payloadCRC)
		}
		scratch.words = extendN(scratch.words[:0], nWords)
		words := scratch.words[:nWords]
		for i := 0; i < nWords; i++ {
			o := i * 4
			words[i] = binary.LittleEndian.Uint32(raw[o : o+4])
		}
	} else if bl.payloadCRC != 0 {
		return 0, fmt.Errorf("tin stream: non-zero payload crc %#08x for empty id+cnt payload", bl.payloadCRC)
	}

	if bl.idW == 0 {
		fillContigDocIDs(DocID(bl.firstDocID), idsDst[:rows])
	} else {
		if rows > 1 {
			unpackBlock(scratch.words[:bl.idsWords], 0, bl.idW, rows-1, scratch.deltas[:rows-1])
		}
		prefixSumDocIDsPlus1(DocID(bl.firstDocID), scratch.deltas[:rows-1], idsDst[:rows])
	}
	if bl.cntW == 0 {
		for i := 0; i < rows; i++ {
			cntsDst[i] = 1
		}
	} else {
		unpackBlockPlus1(scratch.words[bl.idsWords:nWords], 0, bl.cntW, rows, cntsDst[:rows])
	}
	return int64(nBytes), nil
}

// TopKTerm executes a streaming Block-Max WAND single-term Top-K query directly
// against io.ReaderAt. Blocks whose exact (maxTF, minDocLen) BM25 upper bound
// cannot beat the current Top-K threshold are skipped without issuing ReadAt.
// Warm calls with a reused (or pooled nil) scratch allocate 0 B/op, 0 allocs/op.
func (sr *SealedReader) TopKTerm(
	term uint64,
	boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 {
		return out, stats, nil
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return out, stats, nil
	}
	return sr.TopKTermWithStats(term, idf(int(sr.nDocs), int(entry.docFreq)), sr.AvgDocLen(), boost, topK, scratch, out)
}

// AppendLiveDocIDs appends all document IDs in sr's doc-length table in
// ascending order to dst.
func (sr *SealedReader) AppendLiveDocIDs(dst []DocID) []DocID {
	if sr == nil {
		return dst
	}
	for i := range sr.lenVals {
		dst = append(dst, sr.docAt(i))
	}
	return dst
}

// TopKTermWithStats executes a streaming Block-Max WAND single-term Top-K query
// using caller-supplied global (idfV, avg) statistics (e.g., for distributed
// cluster-wide BM25 scoring directly over on-disk sealed shards).
// When topK <= 0, all matching documents are returned in rank order.
func (sr *SealedReader) TopKTermWithStats(
	term uint64,
	idfV, avg, boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	sc, pooled := scratch.borrow()
	defer sc.release(pooled)
	return sr.topKTermStats(term, idfV, avg, boost, topK, nil, nil, nil, sc, out)
}

// topKTermStats is TopKTermWithStats over the reader's live documents:
// dead (nil for a plain reader) drops tombstoned rows and (fs, res) (nil fs for
// unfiltered queries) drops non-matching ordinals before any BM25 scoring or
// heap push, so filtered/dead documents never raise the threshold that prunes
// live blocks. In identity mode (res == nil), blocks whose entire DocID span
// contains zero fs survivors are skipped before ReadAt.
func (sr *SealedReader) topKTermStats(
	term uint64,
	idfV, avg, boost float64,
	topK int,
	dead *Tombstones,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	sc *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 || (fs != nil && fs.Popcount() == 0) {
		return out, stats, nil
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return out, stats, nil
	}
	if entry.isInlineHapax() {
		doc := entry.inlineDocID()
		if dead.Has(doc) || !filterAllowsDoc(fs, res, doc) {
			return out, stats, nil
		}
		dl := float64(sr.docLength(doc))
		return append(out, Scored{Doc: doc, Score: bm25One(idfV, avg, boost, 1, dl)}), stats, nil
	}
	var err error
	var hdrRead int64
	sc.blkHdrs, hdrRead, err = sr.readBlockHeadersScratch(entry, sc)
	if err != nil {
		return out, stats, err
	}
	stats.BlocksTotal = len(sc.blkHdrs)
	stats.BytesRead += hdrRead

	payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
	bounded := topK > 0
	skip := bounded && boost >= 0
	h := sc.heap[:0]
	tf := sc.tf[:0]
	dl := sc.dl[:0]
	scores := sc.sc[:0]

	var maxOrd uint64
	if fs != nil && res == nil {
		maxOrd = uint64(fs.MaxOrd())
	}
	for b := range sc.blkHdrs {
		bl := &sc.blkHdrs[b]
		if fs != nil && res == nil {
			if bl.firstDocID >= maxOrd {
				stats.BlocksSkipped += len(sc.blkHdrs) - b
				break
			}
			hi := maxOrd
			if b+1 < len(sc.blkHdrs) && sc.blkHdrs[b+1].firstDocID < hi {
				hi = sc.blkHdrs[b+1].firstDocID
			}
			if !fs.AnyInRange(uint32(bl.firstDocID), uint32(hi)) {
				stats.BlocksSkipped++
				continue
			}
		}
		minLen := bl.minDocLen
		if minLen == 0 {
			minLen = sr.minDocLen
		}
		if skip && len(h) == topK &&
			blockSkippable(idfV, avg, boost, float64(bl.maxTF), minLen, h[0].Score) {
			stats.BlocksSkipped++
			continue
		}
		nRead, err := sr.readAndUnpackBlock(payBase, bl, sc, sc.ids[:], sc.cnts[:])
		if err != nil {
			return out, stats, err
		}
		stats.BlocksRead++
		stats.BytesRead += nRead

		rows := dead.compactLive(fs, res, sc.ids[:], sc.cnts[:], int(bl.rows))
		if rows == 0 {
			continue
		}
		tf = extendN(tf[:0], rows)
		dl = extendN(dl[:0], rows)
		u32ToF64(sc.cnts[:rows], tf)
		for k := 0; k < rows; k++ {
			dl[k] = float64(sr.docLength(sc.ids[k]))
		}
		scores = bm25Scores(idfV, avg, boost, tf, dl, scores[:0])
		if bounded {
			for k := 0; k < rows; k++ {
				c := Scored{Doc: sc.ids[k], Score: scores[k]}
				if len(h) < topK || worseScored(h[0], c) {
					h = heapPush(h, topK, c)
				}
			}
		} else {
			for k := 0; k < rows; k++ {
				h = append(h, Scored{Doc: sc.ids[k], Score: scores[k]})
			}
		}
	}
	sc.tf, sc.dl, sc.sc = tf[:0], dl[:0], scores[:0]
	sc.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

// TopKOrWAND executes a multi-term streaming Block-Max WAND OR Top-K query
// directly against io.ReaderAt. Only block headers are read upfront; posting
// block payloads are fetched lazily via ReadAt only when a block survives
// Block-Max WAND upper-bound pruning. Warm calls with a reused (or pooled nil)
// scratch allocate 0 B/op, 0 allocs/op.
func (sr *SealedReader) TopKOrWAND(
	kids []Query,
	outerBoost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.TopKOrWANDWithStats(kids, outerBoost, topK, int(sr.nDocs), sr.AvgDocLen(), func(term uint64) int {
		return int(sr.DocFreq(term))
	}, scratch, out)
}

// TopKOrWANDWithStats executes a multi-term streaming Block-Max WAND OR Top-K
// query over io.ReaderAt using caller-supplied global corpus statistics.
// When topK <= 0, all matching documents are returned in rank order.
func (sr *SealedReader) TopKOrWANDWithStats(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	df func(term uint64) int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	sc, pooled := scratch.borrow()
	defer sc.release(pooled)
	return sr.topKOrWAND(kids, outerBoost, topK, nDocs, avg, sc.fillKidDF(kids, df), nil, nil, nil, sc, out)
}

// fillKidDF stages one document frequency per kid, in kid order, so the
// kernels take plain values: a layered caller resolves its live
// frequencies (with I/O and error latching) before the kernel runs.
func (sc *SealedReadScratch) fillKidDF(kids []Query, df func(term uint64) int) []int {
	dfs := sc.kidDF[:0]
	for _, k := range kids {
		dfs = append(dfs, df(k.Term))
	}
	sc.kidDF = dfs
	return dfs
}

// topKOrWAND is TopKOrWANDWithStats over the reader's live documents, with
// dfs[i] kid i's document frequency. A dead pivot (dead nil for a plain
// reader) advances its cursors without scoring, before any heap push: a
// dead document never raises the threshold. Block bounds stay sound for
// the reason topKTermStats gives.
func (sr *SealedReader) topKOrWAND(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	dfs []int,
	dead *Tombstones,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	sc *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 || nDocs == 0 || len(kids) == 0 || !allTerms(kids) || (fs != nil && fs.Popcount() == 0) {
		return out, stats, nil
	}
	wandHdrs := sc.wandHdrs[:0]
	curs := sc.wandCurs[:0]
	bounded := topK > 0
	negBoost := !bounded || outerBoost < 0
	for ki, k := range kids {
		entry, ok := sr.findTerm(k.Term)
		if !ok || entry.docFreq == 0 || entry.nBlocks == 0 {
			continue
		}
		if k.boostOf() < 0 {
			negBoost = true
		}
		if entry.isInlineHapax() {
			doc := entry.inlineDocID()
			c := streamWandCursor{
				kidIdx: ki,
				hdrLen: 1,
				idfV:   idf(nDocs, dfs[ki]),
				boost:  k.boostOf(),
				avg:    avg,
				blk:    0,
				wrow:   0,
				nRows:  1,
				loaded: 0,
				doc:    doc,
				blkEnd: wandExhausted,
			}
			c.ids[0] = doc
			c.cnts[0] = 1
			if negBoost {
				c.ub = math.Inf(1)
			} else {
				minLen := sr.docLength(doc)
				if minLen == 0 {
					minLen = sr.minDocLen
				}
				c.ub = blockBound(c.idfV, c.avg, c.boost, 1, minLen)
			}
			curs = append(curs, c)
			continue
		}
		var hdrRead int64
		var err error
		sc.blkHdrs, hdrRead, err = sr.readBlockHeadersScratch(entry, sc)
		if err != nil {
			return out, stats, err
		}
		stats.BlocksTotal += len(sc.blkHdrs)
		stats.BytesRead += hdrRead

		start := len(wandHdrs)
		wandHdrs = append(wandHdrs, sc.blkHdrs...)
		payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
		c := streamWandCursor{
			kidIdx:   ki,
			hdrStart: start,
			hdrLen:   len(sc.blkHdrs),
			idfV:     idf(nDocs, dfs[ki]),
			boost:    k.boostOf(),
			avg:      avg,
			blk:      0,
			wrow:     0,
			loaded:   -1,
			payBase:  payBase,
		}
		sr.streamWandSetBlock(&c, wandHdrs, negBoost)
		curs = append(curs, c)
	}
	sc.wandHdrs = wandHdrs
	if len(curs) == 0 {
		sc.wandCurs = curs[:0]
		return out, stats, nil
	}

	// Sort cursors indirectly via wandOrder so each swap moves an 8-byte index
	// instead of a ~1.6 KiB streamWandCursor struct.
	nCurs := len(curs)
	order := extendN(sc.wandOrder[:0], nCurs)
	for i := range nCurs {
		order[i] = i
	}
	h := sc.heap[:0]
	bar := 0.0
	threshValid := false
	for {
		if nCurs == 2 {
			c0, c1 := &curs[order[0]], &curs[order[1]]
			if c1.doc < c0.doc || (c1.doc == c0.doc && c1.kidIdx < c0.kidIdx) {
				order[0], order[1] = order[1], order[0]
			}
		} else {
			for i := 1; i < nCurs; i++ {
				key := order[i]
				kd := curs[key].doc
				kk := curs[key].kidIdx
				j := i - 1
				if !(kd < curs[order[j]].doc || (kd == curs[order[j]].doc && kk < curs[order[j]].kidIdx)) {
					continue
				}
				for j >= 0 && (kd < curs[order[j]].doc || (kd == curs[order[j]].doc && kk < curs[order[j]].kidIdx)) {
					order[j+1] = order[j]
					j--
				}
				order[j+1] = key
			}
		}
		if curs[order[0]].doc == wandExhausted {
			break
		}
		var pivot DocID
		pivotIdx := 0
		if !bounded || len(h) < topK || negBoost {
			pivot = curs[order[0]].doc
		} else {
			if !threshValid {
				thresh := h[0].Score
				limit := thresh
				if outerBoost != 0 {
					limit = thresh / outerBoost
				}
				bar = limit * (1 - 1e-9)
				threshValid = true
			}
			cum := 0.0
			pivot = wandExhausted
			for i := range nCurs {
				c := &curs[order[i]]
				if c.doc == wandExhausted {
					break
				}
				cum += c.ub
				if cum > bar {
					pivot = c.doc
					pivotIdx = i
					break
				}
			}
			if pivot == wandExhausted {
				minEnd := wandExhausted
				for i := range nCurs {
					c := &curs[order[i]]
					if c.doc == wandExhausted {
						break
					}
					if c.blkEnd < minEnd {
						minEnd = c.blkEnd
					}
				}
				if minEnd == wandExhausted {
					break
				}
				target := minEnd + 1
				for i := range nCurs {
					c := &curs[order[i]]
					if c.doc >= target {
						break
					}
					if err := sr.streamWandAdvance(c, wandHdrs, target, negBoost, sc, &stats); err != nil {
						return out, stats, err
					}
				}
				continue
			}
		}

		if curs[order[0]].doc == pivot {
			if fs != nil && res == nil && !fs.HasUint64(uint64(pivot)) {
				if uint64(pivot) >= uint64(fs.MaxOrd()) {
					break
				}
				nextSet, ok := fs.NextSet(uint32(pivot) + 1)
				if !ok {
					break
				}
				target := DocID(nextSet)
				for j := range nCurs {
					c := &curs[order[j]]
					if c.doc >= target {
						break
					}
					if err := sr.streamWandAdvance(c, wandHdrs, target, negBoost, sc, &stats); err != nil {
						return out, stats, err
					}
				}
				continue
			}
			i := 0
			for i < nCurs && curs[order[i]].doc == pivot {
				i++
			}
			if !dead.Has(pivot) && filterAllowsDoc(fs, res, pivot) {
				dl := float64(sr.docLength(pivot))
				sum := 0.0
				for j := 0; j < i; j++ {
					cj := &curs[order[j]]
					if err := sr.streamWandEnsureLoaded(cj, wandHdrs, sc, &stats); err != nil {
						return out, stats, err
					}
					sum += bm25One(cj.idfV, avg, cj.boost, float64(cj.cnts[cj.wrow]), dl)
				}
				c := Scored{Doc: pivot, Score: sum * outerBoost}
				if bounded {
					if len(h) < topK || worseScored(h[0], c) {
						h = heapPush(h, topK, c)
						threshValid = false
					}
				} else {
					h = append(h, c)
				}
			}
			for j := 0; j < i; j++ {
				if err := sr.streamWandAdvance(&curs[order[j]], wandHdrs, pivot+1, negBoost, sc, &stats); err != nil {
					return out, stats, err
				}
			}
		} else {
			target := pivot
			for i := 0; i < pivotIdx; i++ {
				if curs[order[i]].blkEnd < target {
					target = curs[order[i]].blkEnd + 1
				}
			}
			for i := range nCurs {
				c := &curs[order[i]]
				if c.doc >= target {
					break
				}
				if err := sr.streamWandAdvance(c, wandHdrs, target, negBoost, sc, &stats); err != nil {
					return out, stats, err
				}
			}
		}
	}

	stats.BlocksSkipped = stats.BlocksTotal - stats.BlocksRead
	sc.wandOrder = order[:0]
	sc.wandCurs = curs[:0]
	sc.wandHdrs = wandHdrs[:0]
	sc.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

// TopKAnd executes a multi-term streaming AND Top-K query directly against
// io.ReaderAt using shortest-first block-skipping leapfrog intersection.
// Non-overlapping blocks are skipped via block-header binary search without
// issuing ReadAt. When topK <= 0, all matching documents are returned.
func (sr *SealedReader) TopKAnd(
	kids []Query,
	outerBoost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.TopKAndWithStats(kids, outerBoost, topK, int(sr.nDocs), sr.AvgDocLen(), func(term uint64) int {
		return int(sr.DocFreq(term))
	}, scratch, out)
}

// TopKAndWithStats executes a multi-term streaming AND Top-K query over
// io.ReaderAt using caller-supplied global corpus statistics.
func (sr *SealedReader) TopKAndWithStats(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	df func(term uint64) int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	sc, pooled := scratch.borrow()
	defer sc.release(pooled)
	return sr.topKAnd(kids, outerBoost, topK, nDocs, avg, sc.fillKidDF(kids, df), nil, nil, nil, sc, out)
}

// topKAnd is TopKAndWithStats over the reader's live documents, with
// dfs[i] kid i's document frequency. A dead or filtered-out intersection
// document advances cursors without scoring, before any heap push.
func (sr *SealedReader) topKAnd(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	dfs []int,
	dead *Tombstones,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	sc *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 || nDocs == 0 || len(kids) == 0 || !allTerms(kids) || (fs != nil && fs.Popcount() == 0) {
		return out, stats, nil
	}
	// Reorder shortest-first by df (matching scoreAndTopKCore); the
	// reorder drives the leapfrog only, never the summation order.
	short := 0
	for i := range kids {
		if dfs[i] < dfs[short] {
			short = i
		}
	}
	ordered := kids
	if short != 0 {
		ordered = append(sc.andKids[:0], kids...)
		ordered[0], ordered[short] = ordered[short], ordered[0]
		sc.andKids = ordered
	}

	wandHdrs := sc.wandHdrs[:0]
	curs := sc.wandCurs[:0]
	for ki, k := range ordered {
		entry, ok := sr.findTerm(k.Term)
		if !ok || entry.docFreq == 0 || entry.nBlocks == 0 {
			sc.wandCurs = curs[:0]
			sc.wandHdrs = wandHdrs[:0]
			return out, stats, nil
		}
		if entry.isInlineHapax() {
			doc := entry.inlineDocID()
			c := streamWandCursor{
				kidIdx: ki,
				hdrLen: 1,
				idfV:   idf(nDocs, dfs[swappedLane(ki, short)]),
				boost:  k.boostOf(),
				avg:    avg,
				blk:    0,
				wrow:   0,
				nRows:  1,
				loaded: 0,
				doc:    doc,
				ub:     math.Inf(1),
				blkEnd: wandExhausted,
			}
			c.ids[0] = doc
			c.cnts[0] = 1
			curs = append(curs, c)
			continue
		}
		var hdrRead int64
		var err error
		sc.blkHdrs, hdrRead, err = sr.readBlockHeadersScratch(entry, sc)
		if err != nil {
			return out, stats, err
		}
		stats.BlocksTotal += len(sc.blkHdrs)
		stats.BytesRead += hdrRead

		start := len(wandHdrs)
		wandHdrs = append(wandHdrs, sc.blkHdrs...)
		payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
		c := streamWandCursor{
			kidIdx:   ki,
			hdrStart: start,
			hdrLen:   len(sc.blkHdrs),
			idfV:     idf(nDocs, dfs[swappedLane(ki, short)]),
			boost:    k.boostOf(),
			avg:      avg,
			blk:      0,
			wrow:     0,
			loaded:   -1,
			payBase:  payBase,
		}
		sr.streamWandSetBlock(&c, wandHdrs, true)
		curs = append(curs, c)
	}
	sc.wandHdrs = wandHdrs

	bounded := topK > 0
	h := sc.heap[:0]
	for {
		maxDoc := curs[0].doc
		allEqual := true
		for i := 1; i < len(curs); i++ {
			if curs[i].doc != maxDoc {
				allEqual = false
				if curs[i].doc > maxDoc {
					maxDoc = curs[i].doc
				}
			}
		}
		if maxDoc == wandExhausted {
			break
		}
		if fs != nil && res == nil {
			if uint64(maxDoc) >= uint64(fs.MaxOrd()) {
				goto done
			}
			if !fs.Has(uint32(maxDoc)) {
				nextSet, ok := fs.NextSet(uint32(maxDoc))
				if !ok {
					goto done
				}
				target := DocID(nextSet)
				for i := range curs {
					if curs[i].doc < target {
						if err := sr.streamWandAdvance(&curs[i], wandHdrs, target, true, sc, &stats); err != nil {
							return out, stats, err
						}
						if curs[i].doc == wandExhausted {
							goto done
						}
					}
				}
				continue
			}
		}
		if allEqual {
			if !dead.Has(maxDoc) && filterAllowsDoc(fs, res, maxDoc) {
				dl := float64(sr.docLength(maxDoc))
				sum := 0.0
				// Fold in query-kid order (cursor short holds kid 0
				// and cursor 0 kid short): the canonical sum,
				// identical to the in-memory AND cores and the
				// streaming pipeline.
				for ki := range curs {
					c := &curs[swappedLane(ki, short)]
					if err := sr.streamWandEnsureLoaded(c, wandHdrs, sc, &stats); err != nil {
						return out, stats, err
					}
					sum += bm25One(c.idfV, avg, c.boost, float64(c.cnts[c.wrow]), dl)
				}
				c := Scored{Doc: maxDoc, Score: sum * outerBoost}
				if bounded {
					if len(h) < topK || worseScored(h[0], c) {
						h = heapPush(h, topK, c)
					}
				} else {
					h = append(h, c)
				}
			}
			nextTarget := maxDoc + 1
			for i := range curs {
				if err := sr.streamWandAdvance(&curs[i], wandHdrs, nextTarget, true, sc, &stats); err != nil {
					return out, stats, err
				}
			}
		} else {
			for i := range curs {
				if curs[i].doc < maxDoc {
					if err := sr.streamWandAdvance(&curs[i], wandHdrs, maxDoc, true, sc, &stats); err != nil {
						return out, stats, err
					}
					if curs[i].doc == wandExhausted {
						goto done
					}
				}
			}
		}
	}
done:
	stats.BlocksSkipped = stats.BlocksTotal - stats.BlocksRead
	sc.wandCurs = curs[:0]
	sc.wandHdrs = wandHdrs[:0]
	sc.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

func (sr *SealedReader) streamWandSetBlock(c *streamWandCursor, allHdrs []streamBlockHeader, negBoost bool) {
	if c.blk >= c.hdrLen {
		c.doc = wandExhausted
		c.ub = 0
		c.blkEnd = wandExhausted
		return
	}
	hdrs := allHdrs[c.hdrStart : c.hdrStart+c.hdrLen]
	bl := &hdrs[c.blk]
	c.doc = DocID(bl.firstDocID)
	c.wrow = 0
	if negBoost {
		c.ub = math.Inf(1)
	} else {
		minLen := bl.minDocLen
		if minLen == 0 {
			minLen = sr.minDocLen
		}
		c.ub = blockBound(c.idfV, c.avg, c.boost, float64(bl.maxTF), minLen)
	}
	if c.blk+1 < c.hdrLen {
		if nextFirst := hdrs[c.blk+1].firstDocID; nextFirst > 0 {
			c.blkEnd = DocID(nextFirst) - 1
		} else {
			c.blkEnd = 0
		}
	} else {
		c.blkEnd = wandExhausted
	}
}

func (sr *SealedReader) streamWandEnsureLoaded(
	c *streamWandCursor,
	allHdrs []streamBlockHeader,
	scratch *SealedReadScratch,
	stats *StreamStats,
) error {
	if c.loaded == c.blk {
		return nil
	}
	bl := &allHdrs[c.hdrStart+c.blk]
	nRead, err := sr.readAndUnpackBlock(c.payBase, bl, scratch, c.ids[:], c.cnts[:])
	if err != nil {
		return err
	}
	c.nRows = int(bl.rows)
	c.loaded = c.blk
	stats.BlocksRead++
	stats.BytesRead += nRead
	return nil
}

// upperBoundBlockHeader returns the first index in [lo, hi) whose firstDocID > target.
func upperBoundBlockHeader(hdrs []streamBlockHeader, lo, hi int, target DocID) int {
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if DocID(hdrs[m].firstDocID) <= target {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// lowerBoundDocID returns the first index in [lo, hi) whose value >= target.
func lowerBoundDocID(ids []DocID, lo, hi int, target DocID) int {
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if ids[m] < target {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

func (sr *SealedReader) streamWandAdvance(
	c *streamWandCursor,
	allHdrs []streamBlockHeader,
	target DocID,
	negBoost bool,
	scratch *SealedReadScratch,
	stats *StreamStats,
) error {
	// Skip across block headers without reading skipped blocks: O(1) next-block
	// check followed by exponential gallop + binary search.
	if c.blk+1 < c.hdrLen {
		hdrs := allHdrs[c.hdrStart : c.hdrStart+c.hdrLen]
		if DocID(hdrs[c.blk+1].firstDocID) <= target {
			if c.blk+2 >= c.hdrLen || DocID(hdrs[c.blk+2].firstDocID) > target {
				c.blk++
			} else {
				lo := c.blk + 1
				step := 1
				for step < c.hdrLen-lo && DocID(hdrs[lo+step].firstDocID) <= target {
					lo += step
					step <<= 1
				}
				hi := c.hdrLen
				if step < c.hdrLen-lo {
					hi = lo + step
				}
				c.blk = upperBoundBlockHeader(hdrs, lo+1, hi, target) - 1
			}
			sr.streamWandSetBlock(c, allHdrs, negBoost)
			if c.doc >= target {
				return nil
			}
		}
	}
	// Need to seek inside c.blk.
	if err := sr.streamWandEnsureLoaded(c, allHdrs, scratch, stats); err != nil {
		return err
	}
	nRows := c.nRows
	lo := c.wrow
	if lo+1 < nRows && c.ids[lo+1] >= target {
		c.wrow = lo + 1
		c.doc = c.ids[lo+1]
		return nil
	}
	step := 1
	for step < nRows-lo && c.ids[lo+step] < target {
		lo += step
		step <<= 1
	}
	hi := nRows
	if step < nRows-lo {
		hi = lo + step
	}
	lo = lowerBoundDocID(c.ids[:nRows], lo+1, hi, target)
	if lo < nRows {
		c.wrow = lo
		c.doc = c.ids[lo]
		return nil
	}
	c.blk++
	sr.streamWandSetBlock(c, allHdrs, negBoost)
	return nil
}

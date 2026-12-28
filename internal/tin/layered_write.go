package tin

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	maxPooledWriteDocs  = 1 << 18
	maxPooledWriteTerms = 1 << 18
	maxPooledWriteSpans = 1 << 17
	maxPooledWriteBytes = 1 << 20
)

type layeredWriteScratch struct {
	deltaIDs   []DocID
	docIDs     []DocID
	docLens    []uint32
	breaks     []DocID
	deltaTerms []uint64
	entries    []streamTermEntry
	dictHashes []uint64
	rawPayBuf  []byte
	bSpans     []spanHit
	dSpans     []spanHit
	ids        []DocID
	off        []uint32
	pos        []uint32
	enc        streamTermEncoder
}

var layeredWriteScratchPool = memlife.NewPool(nil, func(s *layeredWriteScratch) bool {
	s.deltaIDs = memlife.ReuseCap(s.deltaIDs, maxPooledWriteDocs)
	s.docIDs = memlife.ReuseCap(s.docIDs, maxPooledWriteDocs)
	s.docLens = memlife.ReuseCap(s.docLens, maxPooledWriteDocs)
	s.breaks = memlife.ReuseCap(s.breaks, maxPooledWriteDocs)
	s.deltaTerms = memlife.ReuseCap(s.deltaTerms, maxPooledWriteTerms)
	s.entries = memlife.ReuseCap(s.entries, maxPooledWriteTerms)
	s.dictHashes = memlife.ReuseCap(s.dictHashes, maxPooledWriteTerms)
	s.rawPayBuf = memlife.ReuseCap(s.rawPayBuf, tinSlabMinBytes)
	s.bSpans = memlife.ReuseCap(s.bSpans, maxPooledWriteSpans)
	s.dSpans = memlife.ReuseCap(s.dSpans, maxPooledWriteSpans)
	s.ids = memlife.ReuseCap(s.ids, maxPooledWriteSpans)
	s.off = memlife.ReuseCap(s.off, maxPooledWriteSpans)
	s.pos = memlife.ReuseCap(s.pos, maxPooledWriteSpans)
	s.enc.packedIDs = memlife.ReuseCap(s.enc.packedIDs, maxPooledWriteSpans)
	s.enc.packedCnts = memlife.ReuseCap(s.enc.packedCnts, maxPooledWriteSpans)
	s.enc.packedBases = memlife.ReuseCap(s.enc.packedBases, maxPooledWriteSpans)
	s.enc.packedPos = memlife.ReuseCap(s.enc.packedPos, maxPooledWriteSpans)
	s.enc.gapsBuf = memlife.ReuseCap(s.enc.gapsBuf, maxPooledWriteSpans)
	s.enc.hdrs = memlife.ReuseCap(s.enc.hdrs, 4096)
	s.enc.payload = memlife.ReuseCap(s.enc.payload, maxPooledWriteBytes)
	return true
})

// WriteLayeredStream writes l's live view — base minus dead, plus delta —
// as one "tinF" stream to w without materializing either layer: terms merge
// by hash, and each term's postings merge by DocID from the base's decoded
// blocks and the delta's lists, so the writer holds one term's postings,
// the live length table, and the term directory, never the index.
//
// Base-only terms with no dead documents and a constant ordinal shift over
// their blocks bypass decoding and re-encoding completely: inline hapax
// terms remap in O(1) with zero I/O, and out-of-line posting blocks stream
// their verified raw compressed bytes directly into w with only firstDocID
// adjusted when the block shifted.
//
// remap maps every live DocID to its DocID in the new stream (nil keeps
// them). It must be strictly increasing over the live DocIDs — a dense rank
// reclaims the ordinals dead documents and holes left — so every merged
// run stays ascending and the merge still streams. The written stream is
// the stream a fresh build over the live documents (under the remapped
// DocIDs) writes: the same postings, positions, lengths, statistics, and
// the vocabulary of exactly the live terms.
func WriteLayeredStream(l *Layered, remap func(DocID) DocID, w io.Writer) (int64, error) {
	if l == nil || l.base == nil {
		return 0, fmt.Errorf("tin stream: nil layered view")
	}
	base := l.base
	if !base.hasPositions && base.nDocs > 0 {
		return 0, errNoPositions
	}
	remapIsNil := remap == nil
	if remap == nil {
		remap = func(id DocID) DocID { return id }
	}
	dead := l.liveDead()
	delta := l.delta

	lws := layeredWriteScratchPool.Get()
	defer layeredWriteScratchPool.Put(lws)

	// Live length table, merged ascending by old DocID, then remapped.
	// While walking base documents we also collect sorted break points — every
	// dead base DocID and every live base DocID whose (remap(id) - id) shift
	// differs from the preceding live base DocID — so base-only blocks can
	// prove zero dead hits and constant shift in O(log B) without decoding.
	deltaIDs := lws.deltaIDs[:0]
	if delta != nil {
		if cap(deltaIDs) < delta.docs.Len() {
			deltaIDs = make([]DocID, 0, delta.docs.Len())
		}
		for gi := range delta.docs.groups {
			gr := &delta.docs.groups[gi]
			occ := u64MatchOccupied(gr.ctrl)
			for occ != 0 {
				slot := bits.TrailingZeros64(occ) >> 3
				occ &= occ - 1
				deltaIDs = append(deltaIDs, DocID(gr.keys[slot]))
			}
		}
		slices.Sort(deltaIDs)
	}
	lws.deltaIDs = deltaIDs
	nLive, _ := l.corpus()
	docIDs := lws.docIDs[:0]
	if cap(docIDs) < nLive {
		docIDs = make([]DocID, 0, nLive)
	}
	docLens := lws.docLens[:0]
	if cap(docLens) < nLive {
		docLens = make([]uint32, 0, nLive)
	}
	var tokens uint64
	minDocLen := uint32(math.MaxUint32)
	emitDoc := func(id DocID, length uint32) (DocID, error) {
		nid := remap(id)
		if n := len(docIDs); n > 0 && nid <= docIDs[n-1] {
			return 0, fmt.Errorf("tin stream: remap is not increasing at %d", id)
		}
		docIDs = append(docIDs, nid)
		docLens = append(docLens, length)
		tokens += uint64(length)
		minDocLen = min(minDocLen, length)
		return nid, nil
	}
	breaks := lws.breaks[:0]
	var prevLiveShift uint64
	havePrevLive := false
	var maxBaseDoc DocID
	if len(base.lenVals) > 0 {
		maxBaseDoc = base.docAt(len(base.lenVals) - 1)
	}
	di := 0
	for i, length := range base.lenVals {
		id := base.docAt(i)
		for di < len(deltaIDs) && deltaIDs[di] < id {
			meta, _ := delta.docs.Get(uint64(deltaIDs[di]))
			if _, err := emitDoc(deltaIDs[di], meta.length); err != nil {
				return 0, err
			}
			di++
		}
		if dead.Has(id) {
			breaks = append(breaks, id)
			havePrevLive = false
			continue
		}
		nid, err := emitDoc(id, length)
		if err != nil {
			return 0, err
		}
		if !remapIsNil {
			shift := uint64(nid) - uint64(id)
			if havePrevLive && shift != prevLiveShift {
				breaks = append(breaks, id)
			}
			prevLiveShift = shift
			havePrevLive = true
		}
	}
	for ; di < len(deltaIDs); di++ {
		meta, _ := delta.docs.Get(uint64(deltaIDs[di]))
		if _, err := emitDoc(deltaIDs[di], meta.length); err != nil {
			return 0, err
		}
	}
	lws.docIDs = docIDs
	lws.docLens = docLens
	lws.breaks = breaks
	if minDocLen == math.MaxUint32 {
		minDocLen = 0
	}
	denseDocIDs := len(docIDs) > 0 && docIDs[0] == 0 && docIDs[len(docIDs)-1] == DocID(len(docIDs)-1)
	lenCursor := 0
	baseContigNilRemap := !denseDocIDs && remapIsNil && base.lenContig
	baseLenBase := base.lenBase
	baseLenVals := base.lenVals
	newLen := func(nid DocID) uint32 {
		if denseDocIDs {
			if uint64(nid) < uint64(len(docLens)) {
				return docLens[nid]
			}
			return 0
		}
		if baseContigNilRemap {
			u := uint64(nid)
			inBase := u >= baseLenBase && u-baseLenBase < uint64(len(baseLenVals))
			if !inBase || dead.Has(nid) {
				if delta != nil {
					if m, ok := delta.docs.Get(u); ok {
						return m.length
					}
				}
				return 0
			}
			return baseLenVals[u-baseLenBase]
		}
		if lenCursor < len(docIDs) && docIDs[lenCursor] <= nid {
			// Fast O(1) scan for dense runs with small holes, then gallop +
			// binary search for sparse jumps so we never O(N)-scan docIDs.
			limit := lenCursor + 8
			if limit > len(docIDs) {
				limit = len(docIDs)
			}
			for lenCursor < limit && docIDs[lenCursor] < nid {
				lenCursor++
			}
			if lenCursor < len(docIDs) {
				if docIDs[lenCursor] == nid {
					return docLens[lenCursor]
				}
				if docIDs[lenCursor] > nid {
					return 0
				}
				step := 8
				hi := lenCursor + step
				for hi < len(docIDs) && docIDs[hi] < nid {
					lenCursor = hi
					step <<= 1
					hi = lenCursor + step
				}
				if hi > len(docIDs) {
					hi = len(docIDs)
				}
				if rel, ok := slices.BinarySearch(docIDs[lenCursor:hi], nid); ok {
					lenCursor += rel
					return docLens[lenCursor]
				}
			}
			return 0
		}
		if i, ok := slices.BinarySearch(docIDs, nid); ok {
			lenCursor = i
			return docLens[i]
		}
		return 0
	}

	// Terms in hash order: the base directory and the delta's posted terms.
	deltaTerms := lws.deltaTerms[:0]
	if delta != nil {
		if cap(deltaTerms) < delta.postIdx.Len() {
			deltaTerms = make([]uint64, 0, delta.postIdx.Len())
		}
		for gi := range delta.postIdx.groups {
			gr := &delta.postIdx.groups[gi]
			occ := u64MatchOccupied(gr.ctrl)
			for occ != 0 {
				slot := bits.TrailingZeros64(occ) >> 3
				occ &= occ - 1
				if delta.postHdrs[gr.vals[slot]].docCount() > 0 {
					deltaTerms = append(deltaTerms, gr.keys[slot])
				}
			}
		}
		slices.Sort(deltaTerms)
	}
	lws.deltaTerms = deltaTerms
	rs := getSealedReadScratch()
	defer rs.release(true)
	src := sealedSource{sr: base, rs: rs, dead: dead}
	swBufLease, swBuf := acquireTinStreamBuf()
	defer swBufLease.release()
	sw := streamWriter{w: w, buf: swBuf[:0]}
	enc := &lws.enc
	baseTermCount := len(base.termHashes)
	needEntries := baseTermCount + len(deltaTerms)
	entries := lws.entries[:0]
	if cap(entries) < needEntries {
		entries = make([]streamTermEntry, 0, needEntries)
	}
	var rawPayLease memlife.SlabLease
	defer rawPayLease.Release()
	rawPayBuf := lws.rawPayBuf[:0]
	bSpans := lws.bSpans[:0]
	dSpans := lws.dSpans[:0]
	ids := lws.ids[:0]
	off := lws.off[:0]
	pos := lws.pos[:0]
	defer func() {
		lws.entries = entries[:0]
		lws.rawPayBuf = rawPayBuf[:0]
		lws.bSpans = bSpans[:0]
		lws.dSpans = dSpans[:0]
		lws.ids = ids[:0]
		lws.off = off[:0]
		lws.pos = pos[:0]
	}()
	bi, ti := 0, 0
	for bi < baseTermCount || ti < len(deltaTerms) {
		var h uint64
		var baseEntry streamTermEntry
		inBase, inDelta := false, false
		switch {
		case ti == len(deltaTerms) || (bi < baseTermCount && base.termHashes[bi] < deltaTerms[ti]):
			h, baseEntry, inBase = base.termHashes[bi], base.termEntryAt(bi), true
		case bi == baseTermCount || deltaTerms[ti] < base.termHashes[bi]:
			h, inDelta = deltaTerms[ti], true
		default:
			h, baseEntry, inBase, inDelta = deltaTerms[ti], base.termEntryAt(bi), true, true
		}
		if inBase {
			bi++
		}
		if inDelta {
			ti++
		}

		if inBase && !inDelta {
			// Fast path 0: inline hapax in base — zero ReadAt, zero decode, zero encode.
			if baseEntry.isInlineHapax() {
				doc := baseEntry.inlineDocID()
				if dead.Has(doc) {
					continue
				}
				if uint64(len(entries)) >= math.MaxUint32 {
					return sw.n, fmt.Errorf("tin stream: terms exceed the directory")
				}
				nid := remap(doc)
				p0 := baseEntry.inlinePos()
				if uint64(nid) <= math.MaxUint32 {
					entries = append(entries, makeInlineHapaxEntry(h, nid, p0))
					continue
				}
				ids = append(ids[:0], nid)
				off = append(off[:0], 0, 1)
				pos = append(pos[:0], p0)
				lenCursor = 0
				if err := enc.encodeOpen(ids, off, pos, newLen); err != nil {
					return sw.n, err
				}
				entries = append(entries, enc.writeTerm(&sw, h, 1))
				if sw.err != nil {
					return sw.n, sw.err
				}
				continue
			}

			// Fast path 1 & 2: raw posting block passthrough for base-only terms
			// with zero dead docs and constant ordinal shift across each block.
			if entry, ok, err := base.tryRawCopyTerm(baseEntry, dead, remap, remapIsNil, breaks, maxBaseDoc,
				rs, &rawPayBuf, &rawPayLease, &sw,
			); err != nil {
				return sw.n, err
			} else if ok {
				if uint64(len(entries)) >= math.MaxUint32 {
					return sw.n, fmt.Errorf("tin stream: terms exceed the directory")
				}
				entries = append(entries, entry)
				continue
			}
		}

		bSpans, dSpans = bSpans[:0], dSpans[:0]
		if inBase {
			bSpans = src.appendTermSpans(&rs.qs, h, bSpans)
			if src.err != nil {
				return sw.n, src.err
			}
		}
		if inDelta {
			dSpans = delta.appendTermSpans(&rs.qs, h, dSpans)
		}
		bSpans = mergeSpansTail(bSpans, 0, dSpans)
		if len(bSpans) == 0 {
			// Every posting of the term is dead: a fresh build never saw it.
			continue
		}
		ids, off, pos = ids[:0], append(off[:0], 0), pos[:0]
		for _, sp := range bSpans {
			nid := remap(sp.doc)
			if n := len(ids); n == 0 || ids[n-1] != nid {
				if n > 0 {
					off = append(off, uint32(len(pos)))
				}
				ids = append(ids, nid)
			}
			pos = append(pos, sp.start)
		}
		off = append(off, uint32(len(pos)))
		if uint64(len(entries)) >= math.MaxUint32 {
			return sw.n, fmt.Errorf("tin stream: terms exceed the directory")
		}
		if len(ids) == 1 && len(pos) == 1 && uint64(ids[0]) <= math.MaxUint32 {
			entries = append(entries, makeInlineHapaxEntry(h, ids[0], pos[0]))
			continue
		}
		lenCursor = 0
		if err := enc.encodeOpen(ids, off, pos, newLen); err != nil {
			return sw.n, err
		}
		entries = append(entries, enc.writeTerm(&sw, h, len(ids)))
		if sw.err != nil {
			return sw.n, sw.err
		}
	}

	// The vocabulary is exactly the written terms, already hash ordered.
	dictHashes := lws.dictHashes[:0]
	if cap(dictHashes) < len(entries) {
		dictHashes = make([]uint64, len(entries))
	} else {
		dictHashes = dictHashes[:len(entries)]
	}
	for i, e := range entries {
		dictHashes[i] = e.hash
	}
	lws.dictHashes = dictHashes
	baseDictIdx := 0
	var prevSpellHash uint64
	spelling := func(h uint64) []byte {
		if delta != nil {
			if sp, ok := delta.dict.Get(h); ok {
				return delta.spellArena[sp.off : sp.off+sp.length]
			}
		}
		if h < prevSpellHash {
			baseDictIdx = 0
		}
		prevSpellHash = h
		hashes := base.dict.Hashes
		for baseDictIdx < len(hashes) && hashes[baseDictIdx] < h {
			baseDictIdx++
		}
		if baseDictIdx < len(hashes) && hashes[baseDictIdx] == h {
			return base.dict.Arena[base.dict.Offsets[baseDictIdx]:base.dict.Offsets[baseDictIdx+1]]
		}
		return base.dict.Lookup(h)
	}
	return sw.writeTail(w, entries, docIDs, docLens, dictHashes, spelling, minDocLen, uint64(len(docIDs)), tokens)
}

// hasBreakInRange reports whether sorted breaks contains any b with lo < b <= hi.
func hasBreakInRange(breaks []DocID, lo, hi DocID) bool {
	if len(breaks) == 0 || lo >= hi {
		return false
	}
	idx, found := slices.BinarySearch(breaks, lo)
	if found {
		idx++
	}
	return idx < len(breaks) && breaks[idx] <= hi
}

// blockMaxDocUpperBound returns a sound upper bound on the largest DocID
// stored in hdrs[b] without decoding the block's payload.
func blockMaxDocUpperBound(b int, hdrs []streamBlockHeader, maxBaseDoc DocID) (DocID, bool) {
	bl := &hdrs[b]
	first := bl.firstDocID
	if first > uint64(maxBaseDoc) {
		return 0, false
	}
	hi := uint64(maxBaseDoc)
	if b+1 < len(hdrs) {
		next := hdrs[b+1].firstDocID
		if next <= first {
			return 0, false
		}
		if next-1 < hi {
			hi = next - 1
		}
	}
	rows := uint64(bl.rows)
	if rows == 1 {
		return DocID(first), true
	}
	if bl.idW == 0 {
		if rows-1 <= math.MaxUint64-first && first+rows-1 < hi {
			hi = first + rows - 1
		}
		return DocID(hi), true
	}
	// Each d-1 delta fits in idW bits, so d <= 1<<idW.
	maxGap := uint64(1) << bl.idW
	maxSpan := (rows - 1) * maxGap
	if maxSpan <= math.MaxUint64-first && first+maxSpan < hi {
		hi = first + maxSpan
	}
	return DocID(hi), true
}

// tryRawCopyTerm attempts to copy a base-only out-of-line term's compressed
// block headers and packed payloads directly into sw without decoding positions
// or re-encoding bit-packed blocks.
//
// It succeeds when every block of baseEntry is structurally valid, contains
// zero dead documents, has a constant (remap(id) - id) shift across all its
// rows, and is not an old out-of-line hapax eligible for inline promotion.
// Block payloadCRC is verified before copying so corrupt base blocks fail
// closed identically to the decoded path.
func (base *SealedReader) tryRawCopyTerm(
	baseEntry streamTermEntry,
	dead *Tombstones,
	remap func(DocID) DocID,
	remapIsNil bool,
	breaks []DocID,
	maxBaseDoc DocID,
	rs *SealedReadScratch,
	rawPayBuf *[]byte,
	rawPayLease *memlife.SlabLease,
	sw *streamWriter,
) (streamTermEntry, bool, error) {
	if baseEntry.nBlocks == 0 || len(base.lenVals) == 0 {
		return streamTermEntry{}, false, nil
	}
	var err error
	rs.blkHdrs, _, err = base.readBlockHeadersScratch(baseEntry, rs)
	if err != nil {
		return streamTermEntry{}, false, err
	}
	hdrs := rs.blkHdrs
	payBase := baseEntry.termMetaOff + uint64(baseEntry.nBlocks)*streamBlkHdrSize

	var totalPayBytes uint64
	for b := range hdrs {
		bl := &hdrs[b]
		rows := int(bl.rows)
		if rows <= 0 || rows > sealedBlockRows ||
			bl.flags&streamBlkFlagHasPos == 0 ||
			bl.minDocLen == 0 ||
			bl.idW > 32 || bl.cntW > 32 || bl.baseW == 0 || bl.baseW > 32 || bl.posW > 32 {
			return streamTermEntry{}, false, nil
		}
		if bl.idW == 0 {
			if bl.idsWords != 0 {
				return streamTermEntry{}, false, nil
			}
		} else if int(bl.idsWords) < ((rows-1)*int(bl.idW)+31)/32 {
			return streamTermEntry{}, false, nil
		}
		if bl.cntW == 0 {
			if bl.cntsWords != 0 {
				return streamTermEntry{}, false, nil
			}
		} else if int(bl.cntsWords) < (rows*int(bl.cntW)+31)/32 {
			return streamTermEntry{}, false, nil
		}
		if int(bl.basesWords) < (rows*int(bl.baseW)+31)/32 {
			return streamTermEntry{}, false, nil
		}
		if bl.maxTF > 1 && (bl.posW == 0 || bl.posWords == 0) {
			return streamTermEntry{}, false, nil
		}
		if uint64(bl.payloadRelOff) != totalPayBytes {
			return streamTermEntry{}, false, nil
		}
		blkWords := uint64(bl.idsWords) + uint64(bl.cntsWords) + uint64(bl.basesWords) + uint64(bl.posWords)
		blkBytes := blkWords * 4
		if blkBytes > math.MaxUint32-totalPayBytes {
			return streamTermEntry{}, false, nil
		}
		totalPayBytes += blkBytes
		if b > 0 && bl.firstDocID <= hdrs[b-1].firstDocID {
			return streamTermEntry{}, false, nil
		}
	}
	if payBase > base.postEnd || totalPayBytes > base.postEnd-payBase || totalPayBytes > uint64(math.MaxInt) {
		return streamTermEntry{}, false, nil
	}

	// Allow an out-of-line v1 single-occurrence hapax to promote to inline.
	if len(hdrs) == 1 && hdrs[0].rows == 1 && hdrs[0].maxTF == 1 {
		doc := DocID(hdrs[0].firstDocID)
		if !dead.Has(doc) && uint64(remap(doc)) <= math.MaxUint32 {
			return streamTermEntry{}, false, nil
		}
	}

	// Tier 1: whole-term range-proven passthrough (zero unpacking of ids/cnts/pos).
	allRangeClean := true
	for b := range hdrs {
		lo := DocID(hdrs[b].firstDocID)
		if dead.Has(lo) {
			allRangeClean = false
			break
		}
		if _, ok := base.docLen(lo); !ok {
			allRangeClean = false
			break
		}
		hi, ok := blockMaxDocUpperBound(b, hdrs, maxBaseDoc)
		if !ok || hasBreakInRange(breaks, lo, hi) {
			allRangeClean = false
			break
		}
	}
	if allRangeClean {
		need := int(totalPayBytes)
		var pay []byte
		if need >= tinSlabMinBytes {
			pay = growTinSlab(rawPayLease, need)
		} else {
			pay = extendN((*rawPayBuf)[:0], need)
			*rawPayBuf = pay
		}
		if totalPayBytes > 0 {
			if err := readAtFull(base.r, pay, int64(payBase)); err != nil {
				return streamTermEntry{}, false, err
			}
		}
		for b := range hdrs {
			bl := &hdrs[b]
			idCntBytes := (uint64(bl.idsWords) + uint64(bl.cntsWords)) * 4
			if idCntBytes > 0 {
				start := uint64(bl.payloadRelOff)
				if gotCRC := crc32c.Checksum(pay[start : start+idCntBytes]); gotCRC != bl.payloadCRC {
					return streamTermEntry{}, false, fmt.Errorf("tin stream: block payload crc mismatch (got %#08x, want %#08x)", gotCRC, bl.payloadCRC)
				}
			} else if bl.payloadCRC != 0 {
				return streamTermEntry{}, false, fmt.Errorf("tin stream: non-zero payload crc %#08x for empty id+cnt payload", bl.payloadCRC)
			}
			if !remapIsNil {
				newFirst := uint64(remap(DocID(bl.firstDocID)))
				if newFirst != bl.firstDocID {
					o := b * streamBlkHdrSize
					binary.LittleEndian.PutUint64(rs.hdrBytes[o:o+8], newFirst)
				}
			}
		}
		termOff := uint64(sw.n)
		sw.write(rs.hdrBytes)
		sw.write(pay)
		return streamTermEntry{
			hash:        baseEntry.hash,
			termMetaOff: termOff,
			docFreq:     baseEntry.docFreq,
			nBlocks:     baseEntry.nBlocks,
		}, true, sw.err
	}

	// Tier 2: single-block ID-verified passthrough when breaks fall in the
	// block's outer DocID span but miss all of this term's actual postings.
	// Skips position decoding, []spanHit staging, and block re-encoding.
	if len(hdrs) == 1 {
		bl := &hdrs[0]
		if _, err := base.readAndUnpackBlock(payBase, bl, rs, rs.ids[:], rs.cnts[:]); err != nil {
			return streamTermEntry{}, false, err
		}
		rows := int(bl.rows)
		clean := true
		var newFirst uint64
		var shift uint64
		for k := 0; k < rows; k++ {
			id := rs.ids[k]
			if dead.Has(id) {
				clean = false
				break
			}
			if _, ok := base.docLen(id); !ok {
				clean = false
				break
			}
			if !remapIsNil {
				nid := remap(id)
				if k == 0 {
					newFirst = uint64(nid)
					shift = uint64(nid) - uint64(id)
				} else if uint64(nid)-uint64(id) != shift {
					clean = false
					break
				}
			}
		}
		if clean {
			if !remapIsNil && newFirst != bl.firstDocID {
				binary.LittleEndian.PutUint64(rs.hdrBytes[0:8], newFirst)
			}
			idCntBytes := (uint64(bl.idsWords) + uint64(bl.cntsWords)) * 4
			posBytes := totalPayBytes - idCntBytes
			need := int(posBytes)
			var rawPos []byte
			if need >= tinSlabMinBytes {
				rawPos = growTinSlab(rawPayLease, need)
			} else {
				rawPos = extendN((*rawPayBuf)[:0], need)
				*rawPayBuf = rawPos
			}
			if posBytes > 0 {
				if err := readAtFull(base.r, rawPos, int64(payBase+uint64(bl.payloadRelOff)+idCntBytes)); err != nil {
					return streamTermEntry{}, false, err
				}
			}
			termOff := uint64(sw.n)
			sw.write(rs.hdrBytes)
			if idCntBytes > 0 {
				sw.write(rs.rawBytes[:idCntBytes])
			}
			if posBytes > 0 {
				sw.write(rawPos)
			}
			return streamTermEntry{
				hash:        baseEntry.hash,
				termMetaOff: termOff,
				docFreq:     baseEntry.docFreq,
				nBlocks:     1,
			}, true, sw.err
		}
	}

	return streamTermEntry{}, false, nil
}

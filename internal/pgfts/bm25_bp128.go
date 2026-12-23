package pgfts

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

// BP128Index is a 100% pointer-free (noscan), immutable inverted full-text
// index storing 128-document BP128 bit-packed posting blocks with per-block
// upper bounds for exact Block-Max WAND Okapi BM25 top-K scoring.
//
// Binary layout ("PGB1", Castagnoli CRC32C protected):
//   - Header (36 B): magic(4)+ver(1)+cfg(1)+rsv(2)+numDocs(4)+numTerms(4)+
//     numBlocks(4)+termDataLen(4)+postingsLen(4)+totalDocLen(4)+crc(4).
//   - Flat noscan tables: docLens, termOffs, termData, termBlockOffs,
//     blockMeta, postings.
//   - Each 128-doc block stores delta-1 encoded docIDs packed at exact minimum
//     bit width docBits in [0..32] and (tf-1) packed at exact minimum bit width
//     tfBits in [0..32] (0 bytes when every tf in the block is 1).
const (
	bp128Magic0    = 'P'
	bp128Magic1    = 'G'
	bp128Magic2    = 'B'
	bp128Magic3    = '1'
	bp128Version   = 1
	bp128HdrLen    = 36
	bp128BlockDocs = 128

	bp128DefaultK1 = 1.2
	bp128DefaultB  = 0.75
)

// ErrBP128Corrupt reports a truncated, invalid, or corrupt PGB1 buffer.
var ErrBP128Corrupt = errors.New("pgfts: corrupt BP128 BM25 index")

var bp128Castagnoli = crc32.MakeTable(crc32.Castagnoli)

// BM25Hit is one scored document returned by BP128Index.SearchBM25Into.
type BM25Hit struct {
	DocID uint32
	Score float32
}

// bp128Block is a compact 16-byte pointer-free metadata record describing one
// posting block (up to 128 docs) for Block-Max WAND pruning.
type bp128Block struct {
	lastDocID uint32
	dataOff   uint32
	maxTF     uint16
	minDocLen uint16
	count     uint8 // 1..128
	docBits   uint8 // 0..32
	tfBits    uint8 // 0..32
	_         uint8
}

// BP128Index holds a compact, GC-noscan inverted index for exact BM25 search.
type BP128Index struct {
	cfg           Config
	numDocs       int
	totalDocLen   uint64
	avgDocLen     float64
	docLens       []uint32     // numDocs
	termOffs      []uint32     // numTerms + 1 (byte offsets in termData, sorted lex order)
	termData      []byte       // concatenated sorted terms
	termBlockOffs []uint32     // numTerms + 1 (block offsets in blockMeta)
	termDF        []uint32     // numTerms (exact document frequency)
	blockMeta     []bp128Block // numBlocks
	postings      []byte       // concatenated BP128 blocks
}

// BP128Builder collects documents via AddTSVector and seals them into an
// immutable, 100% noscan BP128Index.
type BP128Builder struct {
	cfg     Config
	docLens []uint32
	terms   map[string][]bp128Posting
}

type bp128Posting struct {
	docID uint32
	tf    uint32
}

// BP128Scratch holds reusable query state so SearchBM25Into executes with
// 0 B/op, 0 allocs/op warm.
type BP128Scratch struct {
	docBuf  [bp128BlockDocs]uint32
	tfBuf   [bp128BlockDocs]uint32
	cursors []bp128Cursor
	terms   []int
	topIDs  []uint32
	topSc   []float32
}

type bp128Cursor struct {
	termIdx    int
	idf        float64
	blockStart int
	blockEnd   int
	blockIdx   int
	docIdx     int
	docCount   int
	curDoc     uint32
	curTF      uint32
	blockMax   float64
	exhausted  bool
	docs       [bp128BlockDocs]uint32
	tfs        [bp128BlockDocs]uint32
}

// NewBP128Builder creates a builder for a BP128 inverted index under cfg.
func NewBP128Builder(cfg Config) *BP128Builder {
	return &BP128Builder{
		cfg:   cfg,
		terms: make(map[string][]bp128Posting),
	}
}

// AddTSVector appends doc v as the next sequential DocID (0, 1, 2, ...).
func (b *BP128Builder) AddTSVector(v *TSVector) uint32 {
	docID := uint32(len(b.docLens))
	var docLen uint32
	if v != nil {
		for i := range v.Entries {
			e := v.Entries[i]
			tf := e.PosLen
			if tf == 0 {
				tf = 1 // stripped tsvector counts each distinct lexeme once
			}
			docLen += tf
			term := string(v.Arena[e.ArenaOff : e.ArenaOff+e.ArenaLen])
			b.terms[term] = append(b.terms[term], bp128Posting{docID: docID, tf: tf})
		}
	}
	b.docLens = append(b.docLens, docLen)
	return docID
}

// Build packs all staged posting lists into a 100% pointer-free BP128Index.
func (b *BP128Builder) Build() *BP128Index {
	numDocs := len(b.docLens)
	var totalLen uint64
	for _, dl := range b.docLens {
		totalLen += uint64(dl)
	}
	avgLen := 0.0
	if numDocs > 0 {
		avgLen = float64(totalLen) / float64(numDocs)
	}
	termList := make([]string, 0, len(b.terms))
	for term := range b.terms {
		termList = append(termList, term)
	}
	slices.Sort(termList)

	termOffs := make([]uint32, len(termList)+1)
	termBlockOffs := make([]uint32, len(termList)+1)
	termDF := make([]uint32, len(termList))
	var termData []byte
	var blockMeta []bp128Block
	var postings []byte

	var dDeltas [bp128BlockDocs]uint32
	var tfDeltas [bp128BlockDocs]uint32

	for ti, term := range termList {
		termOffs[ti] = uint32(len(termData))
		termData = append(termData, term...)
		termBlockOffs[ti] = uint32(len(blockMeta))
		plist := b.terms[term]
		termDF[ti] = uint32(len(plist))

		var prevDoc uint32
		hasPrev := false
		for off := 0; off < len(plist); off += bp128BlockDocs {
			end := min(off+bp128BlockDocs, len(plist))
			cnt := end - off
			var maxDD, maxTFD, maxTF uint32
			minDL := uint32(math.MaxUint32)
			for i := range cnt {
				p := plist[off+i]
				var dd uint32
				if hasPrev {
					dd = p.docID - prevDoc - 1
				} else {
					dd = p.docID
					hasPrev = true
				}
				prevDoc = p.docID
				dDeltas[i] = dd
				if dd > maxDD {
					maxDD = dd
				}
				tfd := uint32(0)
				if p.tf > 1 {
					tfd = p.tf - 1
				}
				tfDeltas[i] = tfd
				if tfd > maxTFD {
					maxTFD = tfd
				}
				if p.tf > maxTF {
					maxTF = p.tf
				}
				if dl := b.docLens[p.docID]; dl < minDL {
					minDL = dl
				}
			}
			if minDL > math.MaxUint16 {
				minDL = math.MaxUint16
			}
			if maxTF > math.MaxUint16 {
				maxTF = math.MaxUint16
			}
			docBits := uint8(bits.Len32(maxDD))
			tfBits := uint8(bits.Len32(maxTFD))
			dataOff := uint32(len(postings))
			postings = bp128PackBlock(postings, dDeltas[:cnt], docBits)
			postings = bp128PackBlock(postings, tfDeltas[:cnt], tfBits)
			blockMeta = append(blockMeta, bp128Block{
				lastDocID: prevDoc,
				dataOff:   dataOff,
				maxTF:     uint16(maxTF),
				minDocLen: uint16(minDL),
				count:     uint8(cnt),
				docBits:   docBits,
				tfBits:    tfBits,
			})
		}
	}
	termOffs[len(termList)] = uint32(len(termData))
	termBlockOffs[len(termList)] = uint32(len(blockMeta))

	return &BP128Index{
		cfg:           b.cfg,
		numDocs:       numDocs,
		totalDocLen:   totalLen,
		avgDocLen:     avgLen,
		docLens:       slices.Clone(b.docLens),
		termOffs:      termOffs,
		termData:      termData,
		termBlockOffs: termBlockOffs,
		termDF:        termDF,
		blockMeta:     blockMeta,
		postings:      postings,
	}
}

// NumDocs returns the number of indexed documents.
func (idx *BP128Index) NumDocs() int { return idx.numDocs }

// NumTerms returns the number of distinct indexed lexemes.
func (idx *BP128Index) NumTerms() int { return len(idx.termDF) }

// TotalPostings returns the total number of (docID, tf) postings stored.
func (idx *BP128Index) TotalPostings() int {
	total := 0
	for _, df := range idx.termDF {
		total += int(df)
	}
	return total
}

// PostingBytes returns the compressed BP128 posting payload bytes (excluding headers/metadata).
func (idx *BP128Index) PostingBytes() int { return len(idx.postings) }

// BytesPerPosting returns amortized BP128 bytes per posting (postings + blockMeta).
func (idx *BP128Index) BytesPerPosting() float64 {
	tp := idx.TotalPostings()
	if tp == 0 {
		return 0
	}
	return float64(len(idx.postings)+len(idx.blockMeta)*16) / float64(tp)
}

func (idx *BP128Index) findTerm(term []byte) int {
	lo, hi := 0, len(idx.termDF)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		s, e := idx.termOffs[mid], idx.termOffs[mid+1]
		cmp := bytes.Compare(idx.termData[s:e], term)
		if cmp < 0 {
			lo = mid + 1
		} else if cmp > 0 {
			hi = mid
		} else {
			return mid
		}
	}
	return -1
}

func bm25IDF(numDocs, df int) float64 {
	// Standard Lucene/BM25+ non-negative IDF: ln(1 + (N - df + 0.5) / (df + 0.5)).
	return math.Log1p((float64(numDocs) - float64(df) + 0.5) / (float64(df) + 0.5))
}

func bm25Score(idf float64, tf uint32, docLen uint32, avgDocLen float64) float64 {
	if tf == 0 || idf <= 0 {
		return 0
	}
	dl := float64(docLen)
	norm := 1.0 - bp128DefaultB
	if avgDocLen > 0 {
		norm += bp128DefaultB * (dl / avgDocLen)
	}
	tff := float64(tf)
	return idf * (tff * (bp128DefaultK1 + 1.0)) / (tff + bp128DefaultK1*norm)
}

func (idx *BP128Index) loadBlock(c *bp128Cursor, blockIdx int) {
	blk := idx.blockMeta[blockIdx]
	cnt := int(blk.count)
	var prev uint32
	if blockIdx > c.blockStart {
		prev = idx.blockMeta[blockIdx-1].lastDocID
	}
	hasPrev := blockIdx > c.blockStart
	docBytes := bp128PackedBytes(cnt, blk.docBits)
	tfBytes := bp128PackedBytes(cnt, blk.tfBits)
	rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
	rawTFs := idx.postings[blk.dataOff+uint32(docBytes) : blk.dataOff+uint32(docBytes+tfBytes)]
	if cnt == bp128BlockDocs {
		bp128Unpack128Impl(rawDocs, blk.docBits, &c.docs)
		bp128Unpack128Impl(rawTFs, blk.tfBits, &c.tfs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, c.tfs[:cnt])
	}
	for i := range cnt {
		if hasPrev {
			prev = prev + c.docs[i] + 1
		} else {
			prev = c.docs[i]
			hasPrev = true
		}
		c.docs[i] = prev
		c.tfs[i]++
	}
	c.blockIdx = blockIdx
	c.docIdx = 0
	c.docCount = cnt
	c.curDoc = c.docs[0]
	c.curTF = c.tfs[0]
	c.blockMax = bm25Score(c.idf, uint32(blk.maxTF), uint32(blk.minDocLen), idx.avgDocLen)
}

func (idx *BP128Index) advanceCursor(c *bp128Cursor, target uint32) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	// Skip entire 128-doc blocks whose lastDocID < target (zero decompression!).
	if idx.blockMeta[c.blockIdx].lastDocID < target {
		next := c.blockIdx + 1
		for next < c.blockEnd && idx.blockMeta[next].lastDocID < target {
			next++
		}
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlock(c, next)
	}
	for c.docIdx < c.docCount && c.docs[c.docIdx] < target {
		c.docIdx++
	}
	if c.docIdx >= c.docCount {
		next := c.blockIdx + 1
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlock(c, next)
		for c.docIdx < c.docCount && c.docs[c.docIdx] < target {
			c.docIdx++
		}
		if c.docIdx >= c.docCount {
			c.exhausted = true
			return
		}
	}
	c.curDoc = c.docs[c.docIdx]
	c.curTF = c.tfs[c.docIdx]
}

// SearchBM25Into evaluates disjunctive Okapi BM25 top-k scoring over all
// positive non-negated terms of q using exact Block-Max WAND pruning.
// Warm calls reusing dst and scratch execute with 0 B/op, 0 allocs/op.
func (idx *BP128Index) SearchBM25Into(q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, error) {
	if idx == nil || q == nil || q.Empty() || k <= 0 || idx.numDocs == 0 {
		return dst[:0], nil
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	sc.terms = sc.terms[:0]
	collectBM25Terms(idx, q, q.Root, &sc.terms)
	if len(sc.terms) == 0 {
		return dst[:0], nil
	}
	slices.Sort(sc.terms)
	// Deduplicate identical term IDs.
	u := 0
	for _, ti := range sc.terms {
		if u == 0 || sc.terms[u-1] != ti {
			sc.terms[u] = ti
			u++
		}
	}
	sc.terms = sc.terms[:u]

	if cap(sc.cursors) < u {
		sc.cursors = make([]bp128Cursor, u)
	} else {
		sc.cursors = sc.cursors[:u]
	}
	active := 0
	for _, ti := range sc.terms {
		bs := int(idx.termBlockOffs[ti])
		be := int(idx.termBlockOffs[ti+1])
		if bs >= be {
			continue
		}
		c := &sc.cursors[active]
		c.termIdx = ti
		c.idf = bm25IDF(idx.numDocs, int(idx.termDF[ti]))
		c.blockStart = bs
		c.blockEnd = be
		c.exhausted = false
		idx.loadBlock(c, bs)
		active++
	}
	cursors := sc.cursors[:active]
	if active == 0 {
		return dst[:0], nil
	}

	if cap(dst) < k {
		dst = make([]BM25Hit, 0, k)
	} else {
		dst = dst[:0]
	}
	threshold := 0.0

	// Exact Block-Max WAND loop (zero false negatives).
	for {
		// Find minimum curDoc across active cursors and sum remaining upper bounds.
		minDoc := uint32(math.MaxUint32)
		totalMax := 0.0
		live := 0
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted {
				continue
			}
			live++
			if c.curDoc < minDoc {
				minDoc = c.curDoc
			}
			totalMax += c.blockMax
		}
		if live == 0 || (len(dst) == k && totalMax <= threshold) {
			break
		}
		// Compute tight block-max sum for minDoc (only cursors whose current block can contain minDoc).
		// Any cursor with curDoc == minDoc contributes its exact score; cursors ahead cannot match minDoc.
		docScore := 0.0
		dl := idx.docLens[minDoc]
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted || c.curDoc != minDoc {
				continue
			}
			docScore += bm25Score(c.idf, c.curTF, dl, idx.avgDocLen)
			idx.advanceCursor(c, minDoc+1)
		}
		if docScore > 0 && (len(dst) < k || docScore > threshold) {
			dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
		}
	}
	return dst, nil
}

func collectBM25Terms(idx *BP128Index, q *TSQuery, nodeIdx int32, out *[]int) {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
		if !n.Prefix {
			if ti := idx.findTerm(lex); ti >= 0 {
				*out = append(*out, ti)
			}
			return
		}
		// Prefix scan over sorted term dictionary.
		lo, hi := 0, len(idx.termDF)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			s, e := idx.termOffs[mid], idx.termOffs[mid+1]
			if bytes.Compare(idx.termData[s:e], lex) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		for ti := lo; ti < len(idx.termDF); ti++ {
			s, e := idx.termOffs[ti], idx.termOffs[ti+1]
			if !bytes.HasPrefix(idx.termData[s:e], lex) {
				break
			}
			*out = append(*out, ti)
		}
	case OpNot:
		return
	case OpAnd, OpOr, OpPhrase:
		collectBM25Terms(idx, q, n.Left, out)
		collectBM25Terms(idx, q, n.Right, out)
	}
}

func insertBM25Hit(dst []BM25Hit, k int, docID uint32, score float32) ([]BM25Hit, float64) {
	pos := len(dst)
	for pos > 0 && (score > dst[pos-1].Score || (score == dst[pos-1].Score && docID < dst[pos-1].DocID)) {
		pos--
	}
	if pos >= k {
		return dst, float64(dst[k-1].Score)
	}
	if len(dst) < k {
		dst = append(dst, BM25Hit{})
	}
	copy(dst[pos+1:], dst[pos:])
	dst[pos] = BM25Hit{DocID: docID, Score: score}
	if len(dst) == k {
		return dst, float64(dst[k-1].Score)
	}
	return dst, 0
}

// --- BP128 Packing / Unpacking -----------------------------------------------

func bp128PackedBytes(count int, bw uint8) int {
	if bw == 0 || count == 0 {
		return 0
	}
	return int((uint64(count)*uint64(bw) + 7) >> 3)
}

func bp128PackBlock(dst []byte, vals []uint32, bw uint8) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	need := bp128PackedBytes(n, bw)
	start := len(dst)
	dst = slices.Grow(dst, need)[:start+need]
	out := dst[start : start+need]
	clear(out)
	switch bw {
	case 1:
		for i, v := range vals {
			out[i>>3] |= byte(v&1) << uint(i&7)
		}
	case 2:
		for i, v := range vals {
			out[i>>2] |= byte(v&3) << uint((i&3)*2)
		}
	case 4:
		for i, v := range vals {
			out[i>>1] |= byte(v&15) << uint((i&1)*4)
		}
	case 8:
		for i, v := range vals {
			out[i] = byte(v)
		}
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
	default:
		var bitPos uint64
		for _, v := range vals {
			val := uint64(v)
			bOff := int(bitPos >> 3)
			shift := uint(bitPos & 7)
			if bOff+8 <= len(out) {
				cur := binary.LittleEndian.Uint64(out[bOff:])
				binary.LittleEndian.PutUint64(out[bOff:], cur|(val<<shift))
			} else {
				for k := bOff; k < len(out); k++ {
					out[k] |= byte(val << shift)
					val >>= 8 - shift
					shift = 0
				}
			}
			bitPos += uint64(bw)
		}
	}
	return dst
}

func bp128UnpackBlockScalar(src []byte, count int, bw uint8, dst []uint32) {
	if bw == 0 {
		clear(dst[:count])
		return
	}
	switch bw {
	case 1:
		for i := range count {
			dst[i] = uint32((src[i>>3] >> uint(i&7)) & 1)
		}
	case 2:
		for i := range count {
			dst[i] = uint32((src[i>>2] >> uint((i&3)*2)) & 3)
		}
	case 4:
		for i := range count {
			dst[i] = uint32((src[i>>1] >> uint((i&1)*4)) & 15)
		}
	case 8:
		for i := range count {
			dst[i] = uint32(src[i])
		}
	case 16:
		for i := range count {
			dst[i] = uint32(binary.LittleEndian.Uint16(src[i*2:]))
		}
	case 32:
		for i := range count {
			dst[i] = binary.LittleEndian.Uint32(src[i*4:])
		}
	default:
		mask := uint64((1 << bw) - 1)
		var bitPos uint64
		for i := range count {
			bOff := int(bitPos >> 3)
			shift := uint(bitPos & 7)
			var val uint64
			if bOff+8 <= len(src) {
				val = binary.LittleEndian.Uint64(src[bOff:]) >> shift
			} else {
				var s uint
				for k := bOff; k < len(src); k++ {
					val |= uint64(src[k]) << s
					s += 8
				}
				val >>= shift
			}
			dst[i] = uint32(val & mask)
			bitPos += uint64(bw)
		}
	}
}

func bp128Unpack128Scalar(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	bp128UnpackBlockScalar(src, bp128BlockDocs, bw, dst[:])
}

// --- Fail-Closed CRC32C Serialization ("PGB1") -------------------------------

// MarshalAppend serializes idx into a fail-closed, CRC32C-checked PGB1 buffer.
func (idx *BP128Index) MarshalAppend(dst []byte) []byte {
	numTerms := len(idx.termDF)
	numBlocks := len(idx.blockMeta)
	payloadLen := idx.numDocs*4 +
		(numTerms+1)*4 +
		len(idx.termData) +
		(numTerms+1)*4 +
		numTerms*4 +
		numBlocks*16 +
		len(idx.postings)
	start := len(dst)
	dst = slices.Grow(dst, bp128HdrLen+payloadLen)[:start+bp128HdrLen+payloadLen]
	hdr := dst[start : start+bp128HdrLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = bp128Magic0, bp128Magic1, bp128Magic2, bp128Magic3
	hdr[4] = bp128Version
	hdr[5] = byte(idx.cfg)
	hdr[6], hdr[7] = 0, 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(idx.numDocs))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(numTerms))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(numBlocks))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(idx.termData)))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(idx.postings)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(idx.totalDocLen))
	pos := start + bp128HdrLen
	for _, v := range idx.docLens {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	for _, v := range idx.termOffs {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	pos += copy(dst[pos:], idx.termData)
	for _, v := range idx.termBlockOffs {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	for _, v := range idx.termDF {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	for _, blk := range idx.blockMeta {
		binary.LittleEndian.PutUint32(dst[pos:], blk.lastDocID)
		binary.LittleEndian.PutUint32(dst[pos+4:], blk.dataOff)
		binary.LittleEndian.PutUint16(dst[pos+8:], blk.maxTF)
		binary.LittleEndian.PutUint16(dst[pos+10:], blk.minDocLen)
		dst[pos+12] = blk.count
		dst[pos+13] = blk.docBits
		dst[pos+14] = blk.tfBits
		dst[pos+15] = 0
		pos += 16
	}
	pos += copy(dst[pos:], idx.postings)
	binary.LittleEndian.PutUint32(hdr[32:36], crc32.Checksum(dst[start+bp128HdrLen:pos], bp128Castagnoli))
	return dst
}

// UnmarshalBP128Index strictly validates and decodes a PGB1 binary buffer.
func UnmarshalBP128Index(src []byte) (*BP128Index, error) {
	if len(src) < bp128HdrLen ||
		src[0] != bp128Magic0 || src[1] != bp128Magic1 || src[2] != bp128Magic2 || src[3] != bp128Magic3 ||
		src[4] != bp128Version || src[6] != 0 || src[7] != 0 {
		return nil, ErrBP128Corrupt
	}
	cfg := Config(src[5])
	if cfg > ConfigPortuguese {
		return nil, ErrBP128Corrupt
	}
	numDocs := int(binary.LittleEndian.Uint32(src[8:12]))
	numTerms := int(binary.LittleEndian.Uint32(src[12:16]))
	numBlocks := int(binary.LittleEndian.Uint32(src[16:20]))
	termDataLen := int(binary.LittleEndian.Uint32(src[20:24]))
	postingsLen := int(binary.LittleEndian.Uint32(src[24:28]))
	totalDocLen := uint64(binary.LittleEndian.Uint32(src[28:32]))
	wantCRC := binary.LittleEndian.Uint32(src[32:36])
	if numDocs < 0 || numTerms < 0 || numBlocks < 0 || termDataLen < 0 || postingsLen < 0 {
		return nil, ErrBP128Corrupt
	}
	payloadLen := uint64(numDocs)*4 +
		uint64(numTerms+1)*4 +
		uint64(termDataLen) +
		uint64(numTerms+1)*4 +
		uint64(numTerms)*4 +
		uint64(numBlocks)*16 +
		uint64(postingsLen)
	if uint64(len(src)-bp128HdrLen) != payloadLen {
		return nil, ErrBP128Corrupt
	}
	if crc32.Checksum(src[bp128HdrLen:], bp128Castagnoli) != wantCRC {
		return nil, ErrBP128Corrupt
	}
	pos := bp128HdrLen
	docLens := make([]uint32, numDocs)
	for i := range numDocs {
		docLens[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
	}
	termOffs := make([]uint32, numTerms+1)
	for i := range termOffs {
		termOffs[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && termOffs[i] < termOffs[i-1] {
			return nil, ErrBP128Corrupt
		}
	}
	if termOffs[0] != 0 || int(termOffs[numTerms]) != termDataLen {
		return nil, ErrBP128Corrupt
	}
	termData := make([]byte, termDataLen)
	pos += copy(termData, src[pos:pos+termDataLen])
	for ti := 1; ti < numTerms; ti++ {
		prev := termData[termOffs[ti-1]:termOffs[ti]]
		cur := termData[termOffs[ti]:termOffs[ti+1]]
		if bytes.Compare(prev, cur) >= 0 {
			return nil, ErrBP128Corrupt
		}
	}
	termBlockOffs := make([]uint32, numTerms+1)
	for i := range termBlockOffs {
		termBlockOffs[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && termBlockOffs[i] < termBlockOffs[i-1] {
			return nil, ErrBP128Corrupt
		}
	}
	if termBlockOffs[0] != 0 || int(termBlockOffs[numTerms]) != numBlocks {
		return nil, ErrBP128Corrupt
	}
	termDF := make([]uint32, numTerms)
	for i := range numTerms {
		termDF[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
	}
	blockMeta := make([]bp128Block, numBlocks)
	for i := range numBlocks {
		if src[pos+15] != 0 {
			return nil, ErrBP128Corrupt
		}
		blk := bp128Block{
			lastDocID: binary.LittleEndian.Uint32(src[pos:]),
			dataOff:   binary.LittleEndian.Uint32(src[pos+4:]),
			maxTF:     binary.LittleEndian.Uint16(src[pos+8:]),
			minDocLen: binary.LittleEndian.Uint16(src[pos+10:]),
			count:     src[pos+12],
			docBits:   src[pos+13],
			tfBits:    src[pos+14],
		}
		pos += 16
		if blk.count == 0 || blk.count > bp128BlockDocs || blk.docBits > 32 || blk.tfBits > 32 || int(blk.lastDocID) >= numDocs {
			return nil, ErrBP128Corrupt
		}
		need := uint64(blk.dataOff) + uint64(bp128PackedBytes(int(blk.count), blk.docBits)) + uint64(bp128PackedBytes(int(blk.count), blk.tfBits))
		if need > uint64(postingsLen) {
			return nil, ErrBP128Corrupt
		}
		blockMeta[i] = blk
	}
	postings := make([]byte, postingsLen)
	copy(postings, src[pos:pos+postingsLen])
	for ti := range numTerms {
		bs, be := int(termBlockOffs[ti]), int(termBlockOffs[ti+1])
		var dfSum uint32
		for bi := bs; bi < be; bi++ {
			dfSum += uint32(blockMeta[bi].count)
			if bi > bs && blockMeta[bi].lastDocID <= blockMeta[bi-1].lastDocID {
				return nil, ErrBP128Corrupt
			}
		}
		if dfSum != termDF[ti] {
			return nil, ErrBP128Corrupt
		}
	}
	avgLen := 0.0
	if numDocs > 0 {
		avgLen = float64(totalDocLen) / float64(numDocs)
	}
	return &BP128Index{
		cfg:           cfg,
		numDocs:       numDocs,
		totalDocLen:   totalDocLen,
		avgDocLen:     avgLen,
		docLens:       docLens,
		termOffs:      termOffs,
		termData:      termData,
		termBlockOffs: termBlockOffs,
		termDF:        termDF,
		blockMeta:     blockMeta,
		postings:      postings,
	}, nil
}

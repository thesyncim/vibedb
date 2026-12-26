package pgfts

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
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

var bp128Castagnoli = crc32c.Table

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
	cfg              Config
	numDocs          int
	totalDocLen      uint64
	avgDocLen        float64
	docLens          []uint32     // numDocs
	termOffs         []uint32     // numTerms + 1 (byte offsets in termData, sorted lex order)
	termData         []byte       // concatenated sorted terms
	termBlockOffs    []uint32     // numTerms + 1 (block offsets in blockMeta)
	termDF           []uint32     // numTerms (exact document frequency)
	blockMeta        []bp128Block // numBlocks
	postings         []byte       // concatenated BP128 blocks (append-only during incremental merges)
	deadPostingBytes int          // orphaned bytes in postings awaiting compaction
}

// BP128Builder collects documents via AddTSVector or AddDocBytes and seals them
// into an immutable, 100% noscan BP128Index.
type BP128Builder struct {
	cfg          Config
	docLens      []uint32
	termDict     bp128TermDict
	postHead     []int32
	postTail     []int32
	termDF       []uint32
	postPool     []bp128DeltaPostingNode
	postOverflow []bp128Posting
	scratch      TSVector
}

type bp128Posting struct {
	docID uint32
	tf    uint32
}

// BP128GlobalParams supplies exact cluster-wide statistics for distributed
// Okapi BM25 scoring across multiple shard BP128Index instances.
// Callers may supply either sorted parallel Terms/TermDFs slices (zero-alloc,
// closure-free) or a TermDF callback.
type BP128GlobalParams struct {
	TotalDocs uint64
	AvgDocLen float64
	Terms     [][]byte
	TermDFs   []uint64
	TermDF    func(term []byte) uint64
}

func (g *BP128GlobalParams) lookupDF(term []byte) uint64 {
	if g.TermDF != nil {
		return g.TermDF(term)
	}
	if len(g.Terms) > 0 && len(g.Terms) == len(g.TermDFs) {
		lo, hi := 0, len(g.Terms)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			c := bytes.Compare(term, g.Terms[mid])
			if c > 0 {
				lo = mid + 1
			} else if c < 0 {
				hi = mid
			} else {
				return g.TermDFs[mid]
			}
		}
		return 0
	}
	return 0
}

// BP128ShardStats captures one shard's exact Phase-1 statistics for a query so
// a coordinator can merge cluster-wide DocCount, AvgDocLen, and per-term DF.
type BP128ShardStats struct {
	DocCount    uint64
	TotalDocLen uint64
	Terms       [][]byte
	TermDFs     []uint64
}

// BP128Scratch holds reusable query state so SearchBM25Into,
// SearchBM25ExactInto, and SearchBM25GlobalInto execute with 0 B/op, 0 allocs/op warm.
type BP128Scratch struct {
	docBuf        [bp128BlockDocs]uint32
	tfBuf         [bp128BlockDocs]uint32
	cursors       []bp128Cursor
	terms         []int
	nodeTerm      []int // maps TSQuery node index -> cursor index (-1 if none)
	deltaCursors  []bp128DeltaCursor
	deltaNodeTerm []int
	topIDs        []uint32
	topSc         []float32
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
	termMax    float64
	positive   bool
	exhausted  bool
	docs       [bp128BlockDocs]uint32
	tfs        [bp128BlockDocs]uint32
}

// NewBP128Builder creates a builder for a BP128 inverted index under cfg.
func NewBP128Builder(cfg Config) *BP128Builder {
	return &BP128Builder{
		cfg: cfg,
	}
}

// AddDocBytes tokenizes raw text under the builder's Config using reusable
// scratch storage and appends it as the next sequential DocID.
func (b *BP128Builder) AddDocBytes(raw []byte) uint32 {
	ToTSVectorBytesInto(&b.scratch, b.cfg, raw)
	return b.AddTSVector(&b.scratch)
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
			lex := v.Arena[e.ArenaOff : e.ArenaOff+e.ArenaLen]
			tid, added := b.termDict.Intern(lex)
			if added {
				b.postHead = append(b.postHead, -1)
				b.postTail = append(b.postTail, -1)
				b.termDF = append(b.termDF, 0)
			}
			nodeIdx := int32(len(b.postPool))
			var node bp128DeltaPostingNode
			node, b.postOverflow = encodeBP128PostingNode(0, docID, tf, b.postOverflow)
			b.postPool = append(b.postPool, node)
			if tail := b.postTail[tid]; tail >= 0 {
				b.postPool[tail].next = nodeIdx
			} else {
				b.postHead[tid] = nodeIdx
			}
			b.postTail[tid] = nodeIdx
			b.termDF[tid]++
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
	nTerms := b.termDict.Len()
	termOrder := make([]int, nTerms)
	for i := range termOrder {
		termOrder[i] = i
	}
	slices.SortFunc(termOrder, func(a, c int) int {
		return bytes.Compare(b.termDict.Get(a), b.termDict.Get(c))
	})

	termOffs := make([]uint32, nTerms+1)
	termBlockOffs := make([]uint32, nTerms+1)
	termDF := make([]uint32, nTerms)
	var termData []byte
	var blockMeta []bp128Block
	var postings []byte

	var dDeltas [bp128BlockDocs]uint32
	var tfDeltas [bp128BlockDocs]uint32
	pool := b.postPool
	overflow := b.postOverflow

	for ti, tid := range termOrder {
		termOffs[ti] = uint32(len(termData))
		termData = append(termData, b.termDict.Get(tid)...)
		termBlockOffs[ti] = uint32(len(blockMeta))
		termDF[ti] = b.termDF[tid]

		var prevDoc uint32
		hasPrev := false
		for idx := b.postHead[tid]; idx >= 0; {
			cnt := 0
			var maxDD, maxTFD, maxTF uint32
			minDL := uint32(math.MaxUint32)
			for idx >= 0 && cnt < bp128BlockDocs {
				p := pool[idx]
				idx = p.next
				pDocID, pTF := decodeBP128PostingNode(p, 0, overflow)
				var dd uint32
				if hasPrev {
					dd = pDocID - prevDoc - 1
				} else {
					dd = pDocID
					hasPrev = true
				}
				prevDoc = pDocID
				dDeltas[cnt] = dd
				if dd > maxDD {
					maxDD = dd
				}
				tfd := uint32(0)
				if pTF > 1 {
					tfd = pTF - 1
				}
				tfDeltas[cnt] = tfd
				if tfd > maxTFD {
					maxTFD = tfd
				}
				if pTF > maxTF {
					maxTF = pTF
				}
				if dl := b.docLens[pDocID]; dl < minDL {
					minDL = dl
				}
				cnt++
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
	termOffs[nTerms] = uint32(len(termData))
	termBlockOffs[nTerms] = uint32(len(blockMeta))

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

// Config returns the text-search analyzer configuration used to build idx.
func (idx *BP128Index) Config() Config { return idx.cfg }

// TotalDocLen returns the sum of document lengths across all indexed docs.
func (idx *BP128Index) TotalDocLen() uint64 { return idx.totalDocLen }

// AvgDocLen returns the mean document length across all indexed docs.
func (idx *BP128Index) AvgDocLen() float64 { return idx.avgDocLen }

// DocLen returns the stored token count for docID, or 0 if out of range.
func (idx *BP128Index) DocLen(docID uint32) uint32 {
	if idx == nil || int(docID) >= len(idx.docLens) {
		return 0
	}
	return idx.docLens[docID]
}

// TermDF returns the exact document frequency of term in idx (0 if absent).
func (idx *BP128Index) TermDF(term []byte) uint32 {
	if idx == nil || len(term) == 0 {
		return 0
	}
	ti := idx.findTerm(term)
	if ti < 0 {
		return 0
	}
	return idx.termDF[ti]
}

// TermBytes returns the slice backing term index ti (read-only).
func (idx *BP128Index) termBytes(ti int) []byte {
	return idx.termData[idx.termOffs[ti]:idx.termOffs[ti+1]]
}

// MarshalSize returns the exact byte length produced by MarshalAppend.
func (idx *BP128Index) MarshalSize() int {
	numTerms := len(idx.termDF)
	numBlocks := len(idx.blockMeta)
	return bp128HdrLen +
		idx.numDocs*4 +
		(numTerms+1)*4 +
		len(idx.termData) +
		(numTerms+1)*4 +
		numTerms*4 +
		numBlocks*16 +
		len(idx.postings)
}

// CollectQueryTermsInto appends the sorted, deduplicated unique term strings
// referenced by positive (non-negated) unweighted non-prefix lexemes of q.
// Returns ok=false if q contains phrases, prefixes, or weight filters.
func SupportsExactBP128Query(q *TSQuery) bool {
	if q == nil || q.Empty() || int(q.Root) >= len(q.Nodes) {
		return false
	}
	return supportsExactBP128Node(q, q.Root, false)
}

func supportsExactBP128Node(q *TSQuery, nodeIdx int32, negated bool) bool {
	if nodeIdx < 0 || int(nodeIdx) >= len(q.Nodes) {
		return false
	}
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return !n.Prefix && n.WeightMask == 0
	case OpNot:
		return supportsExactBP128Node(q, n.Left, !negated)
	case OpAnd, OpOr:
		return supportsExactBP128Node(q, n.Left, negated) &&
			supportsExactBP128Node(q, n.Right, negated)
	default:
		// OpPhrase or unknown ops fall back cleanly.
		return false
	}
}

func isPureDisjunctiveBP128Node(q *TSQuery, nodeIdx int32) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return !n.Prefix && n.WeightMask == 0
	case OpOr:
		return isPureDisjunctiveBP128Node(q, n.Left) && isPureDisjunctiveBP128Node(q, n.Right)
	default:
		return false
	}
}

// ShardStatsInto populates dst with idx's exact Phase-1 document count, total
// document length, and per-term document frequencies for every positive lexeme
// in q. Returns ok=false when q is unsupported for exact BP128 scoring.
func (idx *BP128Index) ShardStatsInto(q *TSQuery, dst *BP128ShardStats) bool {
	if idx == nil || dst == nil || !SupportsExactBP128Query(q) {
		return false
	}
	dst.DocCount = uint64(idx.numDocs)
	dst.TotalDocLen = idx.totalDocLen
	dst.Terms = dst.Terms[:0]
	dst.TermDFs = dst.TermDFs[:0]
	collectUniqueQueryLexemes(q, q.Root, &dst.Terms)
	slices.SortFunc(dst.Terms, bytes.Compare)
	u := 0
	for _, term := range dst.Terms {
		if u == 0 || !bytes.Equal(dst.Terms[u-1], term) {
			dst.Terms[u] = term
			u++
		}
	}
	dst.Terms = dst.Terms[:u]
	if cap(dst.TermDFs) < u {
		dst.TermDFs = make([]uint64, u)
	} else {
		dst.TermDFs = dst.TermDFs[:u]
	}
	for i, term := range dst.Terms {
		if ti := idx.findTerm(term); ti >= 0 {
			dst.TermDFs[i] = uint64(idx.termDF[ti])
		} else {
			dst.TermDFs[i] = 0
		}
	}
	return true
}

func collectUniqueQueryLexemes(q *TSQuery, nodeIdx int32, out *[][]byte) {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		*out = append(*out, q.Arena[n.LexOff:n.LexOff+n.LexLen])
	case OpNot:
		collectUniqueQueryLexemes(q, n.Left, out)
	case OpAnd, OpOr:
		collectUniqueQueryLexemes(q, n.Left, out)
		collectUniqueQueryLexemes(q, n.Right, out)
	}
}

// TotalPostings returns the total number of (docID, tf) postings stored.
func (idx *BP128Index) TotalPostings() int {
	total := 0
	for _, df := range idx.termDF {
		total += int(df)
	}
	return total
}

// PostingBytes returns the compressed BP128 posting payload bytes (excluding headers/metadata).
// PostingBytes returns the total byte size of the postings buffer.
func (idx *BP128Index) PostingBytes() int { return len(idx.postings) }

// HasDeadPostingBytes reports whether incremental merges left orphaned bytes
// inside postings that CompactPostings can reclaim before persistence.
func (idx *BP128Index) HasDeadPostingBytes() bool {
	return idx != nil && idx.deadPostingBytes > 0
}

// CompactPostings packs all live blocks sequentially into scratch (reusing its
// capacity when sufficient), updates blockMeta offsets in place, and swaps the
// old postings buffer out as the returned reusable scratch slice.
func (idx *BP128Index) CompactPostings(scratch []byte) []byte {
	if idx == nil || idx.deadPostingBytes == 0 {
		return scratch
	}
	liveNeed := len(idx.postings) - idx.deadPostingBytes
	if liveNeed < 0 {
		liveNeed = 0
	}
	out := scratch[:0]
	aliasesPostings := cap(out) > 0 && cap(idx.postings) > 0 &&
		&out[:cap(out)][cap(out)-1] == &idx.postings[:cap(idx.postings)][cap(idx.postings)-1]
	if aliasesPostings || cap(out) < liveNeed {
		out = make([]byte, 0, liveNeed)
	}
	for i := range idx.blockMeta {
		blk := &idx.blockMeta[i]
		cnt := int(blk.count)
		nBytes := bp128PackedBytes(cnt, blk.docBits) + bp128PackedBytes(cnt, blk.tfBits)
		oldOff := int(blk.dataOff)
		newOff := uint32(len(out))
		out = append(out, idx.postings[oldOff:oldOff+nBytes]...)
		blk.dataOff = newOff
	}
	old := idx.postings
	idx.postings = out
	idx.deadPostingBytes = 0
	return old[:0]
}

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

func (idx *BP128Index) termUpperBound(bs, be int, idf, avgDocLen float64) float64 {
	if idf <= 0 {
		return 0
	}
	var maxSc float64
	for bi := bs; bi < be; bi++ {
		blk := idx.blockMeta[bi]
		if sc := bm25Score(idf, uint32(blk.maxTF), uint32(blk.minDocLen), avgDocLen); sc > maxSc {
			maxSc = sc
		}
	}
	return maxSc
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
		bp128Unpack128Delta1(rawDocs, blk.docBits, hasPrev, prev, &c.docs)
		bp128Unpack128Add1(rawTFs, blk.tfBits, &c.tfs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, c.tfs[:cnt])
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
		c.termMax = idx.termUpperBound(bs, be, c.idf, idx.avgDocLen)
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
			totalMax += c.termMax
		}
		if live == 0 || (len(dst) == k && float32(totalMax+totalMax*1e-12) < float32(threshold)) {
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

// CountExactInto returns the exact count of documents matching a boolean
// TSQuery (OpLexeme, OpAnd, OpOr, OpNot — no phrases, prefixes, or weights)
// without unpacking term frequencies, computing BM25 scores, reading docLens,
// or materializing a hit slice. For pure conjunctive queries it drives from the
// rarest term and skip-advances whole BP128 blocks. When isDead is non-nil,
// matching documents for which isDead returns true are excluded. Returns
// handled=false for unsupported query shapes. Warm calls with isDead == nil
// execute with 0 B/op, 0 allocs/op.
func (idx *BP128Index) CountExactInto(q *TSQuery, sc *BP128Scratch, isDead func(uint32) bool) (int64, bool, error) {
	return idx.countExactInternal(q, sc, isDead, nil)
}

func (idx *BP128Index) countExactInternal(q *TSQuery, sc *BP128Scratch, isDead func(uint32) bool, deadBits []uint64) (int64, bool, error) {
	if idx == nil {
		return 0, false, nil
	}
	if q == nil || q.Empty() || idx.numDocs == 0 {
		return 0, true, nil
	}
	if !SupportsExactBP128Query(q) {
		return 0, false, nil
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	// Fast path: pure conjunctive AND / single-lexeme query with rarest-term driving.
	if isPureConjunctiveBP128Node(q, q.Root) {
		sc.terms = sc.terms[:0]
		allFound := collectConjunctiveBP128Terms(idx, q, q.Root, &sc.terms)
		if !allFound {
			return 0, true, nil
		}
		if len(sc.terms) == 0 {
			return 0, false, nil
		}
		slices.Sort(sc.terms)
		u := 0
		for _, ti := range sc.terms {
			if u == 0 || sc.terms[u-1] != ti {
				sc.terms[u] = ti
				u++
			}
		}
		sc.terms = sc.terms[:u]
		// Order cursors by ascending term document frequency so the rarest term drives.
		for i := 1; i < u; i++ {
			ti := sc.terms[i]
			df := idx.termDF[ti]
			j := i
			for j > 0 && idx.termDF[sc.terms[j-1]] > df {
				sc.terms[j] = sc.terms[j-1]
				j--
			}
			sc.terms[j] = ti
		}
		if cap(sc.cursors) < u {
			sc.cursors = make([]bp128Cursor, u)
		} else {
			sc.cursors = sc.cursors[:u]
		}
		for i, ti := range sc.terms {
			bs := int(idx.termBlockOffs[ti])
			be := int(idx.termBlockOffs[ti+1])
			if bs >= be {
				return 0, true, nil
			}
			c := &sc.cursors[i]
			c.termIdx = ti
			c.blockStart = bs
			c.blockEnd = be
			c.positive = true
			c.exhausted = false
			idx.loadBlockDocs(c, bs)
		}
		cursors := sc.cursors[:u]
		var count int64
		if u == 1 {
			c0 := &cursors[0]
			if isDead == nil && len(deadBits) == 0 {
				for !c0.exhausted {
					count += int64(c0.docCount - c0.docIdx)
					next := c0.blockIdx + 1
					if next >= c0.blockEnd {
						break
					}
					idx.loadBlockDocs(c0, next)
				}
				return count, true, nil
			}
			for !c0.exhausted {
				for i := c0.docIdx; i < c0.docCount; i++ {
					id := c0.docs[i]
					if !bp128DocIsDead(id, isDead, deadBits) {
						count++
					}
				}
				next := c0.blockIdx + 1
				if next >= c0.blockEnd {
					break
				}
				idx.loadBlockDocs(c0, next)
			}
			return count, true, nil
		}
		c0 := &cursors[0]
		for !c0.exhausted {
			target := c0.curDoc
			aligned := true
			for i := 1; i < u; i++ {
				ci := &cursors[i]
				if ci.curDoc < target {
					idx.advanceCursorDocs(ci, target)
				}
				if ci.exhausted {
					return count, true, nil
				}
				if ci.curDoc > target {
					target = ci.curDoc
					aligned = false
					break
				}
			}
			if !aligned {
				idx.advanceCursorDocs(c0, target)
				continue
			}
			if !bp128DocIsDead(target, isDead, deadBits) {
				count++
			}
			idx.advanceCursorDocs(c0, target+1)
		}
		return count, true, nil
	}

	// General exact boolean count (OR / NOT / mixed) with zero TF decode or BM25 scoring.
	nNodes := len(q.Nodes)
	if cap(sc.nodeTerm) < nNodes {
		sc.nodeTerm = make([]int, nNodes)
	} else {
		sc.nodeTerm = sc.nodeTerm[:nNodes]
	}
	for i := range sc.nodeTerm {
		sc.nodeTerm[i] = -1
	}
	if cap(sc.cursors) < nNodes {
		sc.cursors = make([]bp128Cursor, nNodes)
	} else {
		sc.cursors = sc.cursors[:0]
	}
	active := 0
	var bind func(nodeIdx int32, negated bool)
	bind = func(nodeIdx int32, negated bool) {
		n := q.Nodes[nodeIdx]
		switch n.Op {
		case OpLexeme:
			lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
			ti := idx.findTerm(lex)
			if ti < 0 {
				sc.nodeTerm[nodeIdx] = -1
				return
			}
			for ci := range active {
				if sc.cursors[ci].termIdx == ti {
					if !negated {
						sc.cursors[ci].positive = true
					}
					sc.nodeTerm[nodeIdx] = ci
					return
				}
			}
			bs := int(idx.termBlockOffs[ti])
			be := int(idx.termBlockOffs[ti+1])
			if bs >= be {
				sc.nodeTerm[nodeIdx] = -1
				return
			}
			if active == len(sc.cursors) {
				sc.cursors = sc.cursors[:active+1]
			}
			c := &sc.cursors[active]
			c.termIdx = ti
			c.blockStart = bs
			c.blockEnd = be
			c.positive = !negated
			c.exhausted = false
			idx.loadBlockDocs(c, bs)
			sc.nodeTerm[nodeIdx] = active
			active++
		case OpNot:
			bind(n.Left, !negated)
		case OpAnd, OpOr:
			bind(n.Left, negated)
			bind(n.Right, negated)
		}
	}
	bind(q.Root, false)
	cursors := sc.cursors[:active]
	if !bp128HasMatchableDoc(q, q.Root, sc.nodeTerm) {
		return 0, true, nil
	}
	if !bp128RequiresPositiveMatch(q, q.Root, false) {
		return 0, false, nil
	}
	var count int64
	for {
		minDoc := uint32(math.MaxUint32)
		livePos := 0
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted || !c.positive {
				continue
			}
			livePos++
			if c.curDoc < minDoc {
				minDoc = c.curDoc
			}
		}
		if livePos == 0 {
			break
		}
		for i := range cursors {
			c := &cursors[i]
			if !c.positive && !c.exhausted && c.curDoc < minDoc {
				idx.advanceCursorDocs(c, minDoc)
			}
		}
		if evalBP128Node(q, q.Root, sc.nodeTerm, cursors, minDoc) {
			if !bp128DocIsDead(minDoc, isDead, deadBits) {
				count++
			}
		}
		for i := range cursors {
			c := &cursors[i]
			if c.positive && !c.exhausted && c.curDoc == minDoc {
				idx.advanceCursorDocs(c, minDoc+1)
			}
		}
	}
	return count, true, nil
}

func collectConjunctiveBP128Terms(idx *BP128Index, q *TSQuery, nodeIdx int32, dst *[]int) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		ti := idx.findTerm(q.Arena[n.LexOff : n.LexOff+n.LexLen])
		if ti < 0 {
			return false
		}
		*dst = append(*dst, ti)
		return true
	case OpAnd:
		return collectConjunctiveBP128Terms(idx, q, n.Left, dst) &&
			collectConjunctiveBP128Terms(idx, q, n.Right, dst)
	default:
		return false
	}
}

func (idx *BP128Index) loadBlockDocs(c *bp128Cursor, blockIdx int) {
	blk := idx.blockMeta[blockIdx]
	cnt := int(blk.count)
	var prev uint32
	if blockIdx > c.blockStart {
		prev = idx.blockMeta[blockIdx-1].lastDocID
	}
	hasPrev := blockIdx > c.blockStart
	docBytes := bp128PackedBytes(cnt, blk.docBits)
	rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
	if cnt == bp128BlockDocs {
		bp128Unpack128Delta1(rawDocs, blk.docBits, hasPrev, prev, &c.docs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		for i := range cnt {
			if hasPrev {
				prev = prev + c.docs[i] + 1
			} else {
				prev = c.docs[i]
				hasPrev = true
			}
			c.docs[i] = prev
		}
	}
	c.blockIdx = blockIdx
	c.docIdx = 0
	c.docCount = cnt
	c.curDoc = c.docs[0]
}

func (idx *BP128Index) advanceCursorDocs(c *bp128Cursor, target uint32) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	if idx.blockMeta[c.blockIdx].lastDocID < target {
		next := c.blockIdx + 1
		for next < c.blockEnd && idx.blockMeta[next].lastDocID < target {
			next++
		}
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		idx.loadBlockDocs(c, next)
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
		idx.loadBlockDocs(c, next)
		for c.docIdx < c.docCount && c.docs[c.docIdx] < target {
			c.docIdx++
		}
		if c.docIdx >= c.docCount {
			c.exhausted = true
			return
		}
	}
	c.curDoc = c.docs[c.docIdx]
}

// SearchBM25ExactInto evaluates an exact PostgreSQL boolean TSQuery
// (OpLexeme, OpAnd, OpOr, OpNot — no phrases, prefixes, or weights) against idx
// and returns the top-k matching documents scored by exact Okapi BM25 over
// positive matching terms. Returns handled=false for unsupported query shapes
// so callers fall back cleanly to pgfts.Match or tin.
func (idx *BP128Index) SearchBM25ExactInto(q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	return idx.searchBM25ExactInternal(q, k, nil, dst, sc)
}

// SearchBM25GlobalInto evaluates an exact boolean TSQuery using exact
// cluster-wide global BM25 statistics (global.TotalDocs, global.AvgDocLen, and
// global.TermDF) with exact Block-Max WAND pruning. Returns handled=false for
// unsupported query shapes. Warm calls execute with 0 B/op, 0 allocs/op.
func (idx *BP128Index) SearchBM25GlobalInto(q *TSQuery, k int, global *BP128GlobalParams, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	if global == nil || global.TotalDocs == 0 {
		return dst[:0], true, nil
	}
	return idx.searchBM25ExactInternal(q, k, global, dst, sc)
}

func (idx *BP128Index) searchBM25ExactInternal(q *TSQuery, k int, global *BP128GlobalParams, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	if idx == nil {
		return dst[:0], false, nil
	}
	if q == nil || q.Empty() || k <= 0 || idx.numDocs == 0 {
		return dst[:0], true, nil
	}
	if !SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	// Pure disjunctive OR queries run the fastest WAND loop directly.
	if global == nil && isPureDisjunctiveBP128Node(q, q.Root) {
		hits, err := idx.SearchBM25Into(q, k, dst, sc)
		return hits, true, err
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	nNodes := len(q.Nodes)
	if cap(sc.nodeTerm) < nNodes {
		sc.nodeTerm = make([]int, nNodes)
	} else {
		sc.nodeTerm = sc.nodeTerm[:nNodes]
	}
	for i := range sc.nodeTerm {
		sc.nodeTerm[i] = -1
	}
	if cap(sc.cursors) < nNodes {
		sc.cursors = make([]bp128Cursor, nNodes)
	} else {
		sc.cursors = sc.cursors[:0]
	}
	totalDocs := float64(idx.numDocs)
	avgDocLen := idx.avgDocLen
	if global != nil {
		totalDocs = float64(global.TotalDocs)
		avgDocLen = global.AvgDocLen
	}
	active := 0
	var bind func(nodeIdx int32, negated bool)
	bind = func(nodeIdx int32, negated bool) {
		n := q.Nodes[nodeIdx]
		switch n.Op {
		case OpLexeme:
			lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
			ti := idx.findTerm(lex)
			if ti < 0 {
				sc.nodeTerm[nodeIdx] = -1
				return
			}
			// Reuse an existing cursor for the same termIdx if already bound.
			for ci := range active {
				if sc.cursors[ci].termIdx == ti {
					if !negated {
						sc.cursors[ci].positive = true
					}
					sc.nodeTerm[nodeIdx] = ci
					return
				}
			}
			bs := int(idx.termBlockOffs[ti])
			be := int(idx.termBlockOffs[ti+1])
			if bs >= be {
				sc.nodeTerm[nodeIdx] = -1
				return
			}
			df := float64(idx.termDF[ti])
			if global != nil && (global.TermDF != nil || len(global.Terms) > 0) {
				df = float64(global.lookupDF(lex))
			}
			idf := 0.0
			if df > 0 && totalDocs > 0 {
				idf = math.Log1p((totalDocs - df + 0.5) / (df + 0.5))
				if idf < 0 {
					idf = 0
				}
			}
			if active == len(sc.cursors) {
				sc.cursors = sc.cursors[:active+1]
			}
			c := &sc.cursors[active]
			c.termIdx = ti
			c.idf = idf
			c.blockStart = bs
			c.blockEnd = be
			c.termMax = idx.termUpperBound(bs, be, c.idf, avgDocLen)
			c.positive = !negated
			c.exhausted = false
			idx.loadBlock(c, bs)
			if avgDocLen != idx.avgDocLen {
				blk := idx.blockMeta[bs]
				c.blockMax = bm25Score(c.idf, uint32(blk.maxTF), uint32(blk.minDocLen), avgDocLen)
			}
			sc.nodeTerm[nodeIdx] = active
			active++
		case OpNot:
			bind(n.Left, !negated)
		case OpAnd, OpOr:
			bind(n.Left, negated)
			bind(n.Right, negated)
		}
	}
	bind(q.Root, false)
	cursors := sc.cursors[:active]

	// Determine whether the query can match any document without a positive cursor
	// (e.g. `!missing`). Refuse top-K global scan if root matches empty set of cursors.
	if !bp128HasMatchableDoc(q, q.Root, sc.nodeTerm) {
		return dst[:0], true, nil
	}
	// If root can match a doc with NO positive terms (e.g. pure negation `!foo`),
	// decline cleanly to fallback so caller preserves full document set semantics.
	if !bp128RequiresPositiveMatch(q, q.Root, false) {
		return dst[:0], false, nil
	}

	if cap(dst) < k {
		dst = make([]BM25Hit, 0, k)
	} else {
		dst = dst[:0]
	}
	threshold := 0.0
	for {
		minDoc := uint32(math.MaxUint32)
		totalMax := 0.0
		livePos := 0
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted || !c.positive {
				continue
			}
			livePos++
			if c.curDoc < minDoc {
				minDoc = c.curDoc
			}
			totalMax += c.termMax
		}
		if livePos == 0 || (len(dst) == k && float32(totalMax+totalMax*1e-12) < float32(threshold)) {
			break
		}
		// Advance any negated cursors up to minDoc so exact AST eval sees their state.
		for i := range cursors {
			c := &cursors[i]
			if !c.positive && !c.exhausted && c.curDoc < minDoc {
				idx.advanceCursorWithAvg(c, minDoc, avgDocLen)
			}
		}
		matched := evalBP128Node(q, q.Root, sc.nodeTerm, cursors, minDoc)
		docScore := 0.0
		if matched {
			dl := idx.docLens[minDoc]
			for i := range cursors {
				c := &cursors[i]
				if c.positive && !c.exhausted && c.curDoc == minDoc {
					docScore += bm25Score(c.idf, c.curTF, dl, avgDocLen)
				}
			}
			if len(dst) < k || docScore > threshold {
				dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
			}
		}
		// Advance all positive cursors sitting on minDoc.
		for i := range cursors {
			c := &cursors[i]
			if c.positive && !c.exhausted && c.curDoc == minDoc {
				idx.advanceCursorWithAvg(c, minDoc+1, avgDocLen)
			}
		}
	}
	return dst, true, nil
}

func (idx *BP128Index) advanceCursorWithAvg(c *bp128Cursor, target uint32, avgDocLen float64) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	oldBlock := c.blockIdx
	idx.advanceCursor(c, target)
	if !c.exhausted && c.blockIdx != oldBlock && avgDocLen != idx.avgDocLen {
		blk := idx.blockMeta[c.blockIdx]
		c.blockMax = bm25Score(c.idf, uint32(blk.maxTF), uint32(blk.minDocLen), avgDocLen)
	}
}

func bp128HasMatchableDoc(q *TSQuery, nodeIdx int32, nodeTerm []int) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return nodeTerm[nodeIdx] >= 0
	case OpNot:
		return true
	case OpAnd:
		return bp128HasMatchableDoc(q, n.Left, nodeTerm) && bp128HasMatchableDoc(q, n.Right, nodeTerm)
	case OpOr:
		return bp128HasMatchableDoc(q, n.Left, nodeTerm) || bp128HasMatchableDoc(q, n.Right, nodeTerm)
	default:
		return false
	}
}

func bp128RequiresPositiveMatch(q *TSQuery, nodeIdx int32, negated bool) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return !negated
	case OpNot:
		return bp128RequiresPositiveMatch(q, n.Left, !negated)
	case OpAnd:
		if negated {
			return bp128RequiresPositiveMatch(q, n.Left, true) && bp128RequiresPositiveMatch(q, n.Right, true)
		}
		return bp128RequiresPositiveMatch(q, n.Left, false) || bp128RequiresPositiveMatch(q, n.Right, false)
	case OpOr:
		if negated {
			return bp128RequiresPositiveMatch(q, n.Left, true) || bp128RequiresPositiveMatch(q, n.Right, true)
		}
		return bp128RequiresPositiveMatch(q, n.Left, false) && bp128RequiresPositiveMatch(q, n.Right, false)
	default:
		return false
	}
}

func evalBP128Node(q *TSQuery, nodeIdx int32, nodeTerm []int, cursors []bp128Cursor, docID uint32) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		ci := nodeTerm[nodeIdx]
		if ci < 0 {
			return false
		}
		c := &cursors[ci]
		return !c.exhausted && c.curDoc == docID
	case OpNot:
		return !evalBP128Node(q, n.Left, nodeTerm, cursors, docID)
	case OpAnd:
		return evalBP128Node(q, n.Left, nodeTerm, cursors, docID) &&
			evalBP128Node(q, n.Right, nodeTerm, cursors, docID)
	case OpOr:
		return evalBP128Node(q, n.Left, nodeTerm, cursors, docID) ||
			evalBP128Node(q, n.Right, nodeTerm, cursors, docID)
	default:
		return false
	}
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
	bp128Unpack128Fast(src, bw, dst)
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
	if numDocs < 0 || numTerms < 0 || numBlocks < 0 || termDataLen < 0 || postingsLen < 0 ||
		uint64(numTerms) >= math.MaxUint32 {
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

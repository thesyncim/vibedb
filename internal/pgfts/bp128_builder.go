package pgfts

import (
	"math"
	"math/bits"
	"slices"
)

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
	order := b.termDict.sortedIDs(nil)
	nTerms := len(order)
	nBlocks := 0
	for _, df := range b.termDF {
		nBlocks += (int(df) + bp128BlockDocs - 1) / bp128BlockDocs
	}
	idx := &BP128Index{
		cfg:           b.cfg,
		numDocs:       numDocs,
		totalDocLen:   totalLen,
		avgDocLen:     avgLen,
		docLens:       slices.Clone(b.docLens),
		termOffs:      make([]uint32, 0, nTerms+1),
		termData:      make([]byte, 0, b.termDict.names.Bytes()),
		termBlockOffs: make([]uint32, 0, nTerms+1),
		termDF:        make([]uint32, 0, nTerms),
		blockMeta:     make([]bp128Block, 0, nBlocks),
	}
	var enc bp128Encoder
	for _, tid := range order {
		idx.startTerm(b.termDict.Get(tid), b.termDF[tid])
		enc.packNodes(idx, b.postPool, b.postOverflow, b.postHead[tid], 0, 0, 0, nil)
	}
	idx.endTerms()
	return idx
}

// Both initial construction and incremental merge write terms in lexical
// order. Each offset table carries a final sentinel for the last term.
func (idx *BP128Index) startTerm(term []byte, df uint32) {
	idx.termOffs = append(idx.termOffs, uint32(len(idx.termData)))
	idx.termData = append(idx.termData, term...)
	idx.termBlockOffs = append(idx.termBlockOffs, uint32(len(idx.blockMeta)))
	idx.termDF = append(idx.termDF, df)
}

func (idx *BP128Index) endTerms() {
	idx.termOffs = append(idx.termOffs, uint32(len(idx.termData)))
	idx.termBlockOffs = append(idx.termBlockOffs, uint32(len(idx.blockMeta)))
}

// bp128Encoder stages a single block. Only the occupied prefix is read,
// so neither array needs clearing between blocks or terms.
type bp128Encoder struct {
	gaps, freqs [bp128BlockDocs]uint32
}

type bp128BlockStats struct {
	maxGap, maxTF, minLen uint32
}

// next is zero at the beginning of a term and lastDocID+1 thereafter.
// This encodes the first ID verbatim and every later ID as a gap minus one.
func (e *bp128Encoder) put(i int, doc, tf, length, next uint32, st *bp128BlockStats) {
	gap := doc - next
	e.gaps[i] = gap
	e.freqs[i] = max(tf, 1) - 1
	st.maxGap = max(st.maxGap, gap)
	st.maxTF = max(st.maxTF, tf)
	st.minLen = min(st.minLen, length)
}

func (e *bp128Encoder) flush(idx *BP128Index, count int, lastDoc uint32, st bp128BlockStats) {
	blk := bp128Block{
		lastDocID: lastDoc,
		dataOff:   uint32(len(idx.postings)),
		maxTF:     uint16(min(st.maxTF, math.MaxUint16)),
		minDocLen: uint16(min(st.minLen, math.MaxUint16)),
		count:     uint8(count),
		docBits:   uint8(bits.Len32(st.maxGap)),
		tfBits:    uint8(bits.Len32(max(st.maxTF, 1) - 1)),
	}
	idx.postings = bp128PackBlock(idx.postings, e.gaps[:count], blk.docBits)
	idx.postings = bp128PackBlock(idx.postings, e.freqs[:count], blk.tfBits)
	idx.blockMeta = append(idx.blockMeta, blk)
}

// packNodes streams the builder or an unfiltered delta list directly.
// A nonzero IDF requests per-block maxima for an incremental BMW update.
func (e *bp128Encoder) packNodes(idx *BP128Index, pool []bp128DeltaPostingNode, overflow []bp128Posting, head int32, baseDocs, next uint32, idf float64, maxima []float64) []float64 {
	for head >= 0 {
		st := bp128BlockStats{minLen: math.MaxUint32}
		var bound float64
		n := 0
		for head >= 0 && n < bp128BlockDocs {
			p := pool[head]
			head = p.next
			doc, tf := decodeBP128PostingNode(p, baseDocs, overflow)
			length := idx.docLens[doc]
			e.put(n, doc, tf, length, next, &st)
			next = doc + 1
			if idf != 0 {
				bound = max(bound, bm25Score(idf, tf, length, idx.avgDocLen))
			}
			n++
		}
		e.flush(idx, n, next-1, st)
		if idf != 0 {
			maxima = append(maxima, bound)
		}
	}
	return maxima
}

// packPostings consumes the live tail staged by a merge. The slice and
// linked-list walks are separate so each has a straight-line inner loop.
func (e *bp128Encoder) packPostings(idx *BP128Index, postings []bp128Posting, next uint32, idf float64, maxima []float64) []float64 {
	for len(postings) > 0 {
		st := bp128BlockStats{minLen: math.MaxUint32}
		var bound float64
		n := min(len(postings), bp128BlockDocs)
		for i, p := range postings[:n] {
			length := idx.docLens[p.docID]
			e.put(i, p.docID, p.tf, length, next, &st)
			next = p.docID + 1
			if idf != 0 {
				bound = max(bound, bm25Score(idf, p.tf, length, idx.avgDocLen))
			}
		}
		e.flush(idx, n, next-1, st)
		if idf != 0 {
			maxima = append(maxima, bound)
		}
		postings = postings[n:]
	}
	return maxima
}

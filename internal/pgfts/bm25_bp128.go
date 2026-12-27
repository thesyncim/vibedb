package pgfts

import (
	"bytes"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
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

type bp128Posting struct {
	docID uint32
	tf    uint32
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

// termBytes returns the slice backing term index ti (read-only).
func (idx *BP128Index) termBytes(ti int) []byte {
	return idx.termData[idx.termOffs[ti]:idx.termOffs[ti+1]]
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
		nBytes := bp128BlockByteSize(*blk)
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
		cmp := bytes.Compare(idx.termBytes(mid), term)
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

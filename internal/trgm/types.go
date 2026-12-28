package trgm

import (
	"errors"
	"slices"
)

// Errors returned by persistence and codec operations.
var (
	ErrCorruptFile        = errors.New("trgm: corrupt .vtrgm file")
	ErrUnsupportedVersion = errors.New("trgm: unsupported .vtrgm format version")
	ErrUnsupportedFlags   = errors.New("trgm: unsupported .vtrgm flags")
	ErrTruncatedData      = errors.New("trgm: truncated encoded data")
	ErrInvalidBitWidth    = errors.New("trgm: invalid BP128 bit width")
)

// ExtractOptions controls trigram normalization during extraction.
// The zero value matches PostgreSQL pg_trgm defaults (case-insensitive, accents preserved).
type ExtractOptions struct {
	// CaseSensitive preserves uppercase/lowercase distinctions when true.
	// When false (default, matching PostgreSQL pg_trgm), characters are lowercased.
	CaseSensitive bool

	// Unaccent folds Latin/Portuguese diacritics (e.g. á->a, ç->c, õ->o) when true.
	Unaccent bool
}

// Config configures a TrigramIndex.
type Config struct {
	// CaseSensitive preserves character case in indexed trigrams when true.
	// Default false matches PostgreSQL pg_trgm / gin_trgm_ops.
	CaseSensitive bool

	// Unaccent folds Latin/Portuguese diacritics when true.
	Unaccent bool
}

func (c Config) extractOptions() ExtractOptions {
	return ExtractOptions{
		CaseSensitive: c.CaseSensitive,
		Unaccent:      c.Unaccent,
	}
}

// Hit represents a scored document returned by SearchSimilarInto or SearchTopKInto.
type Hit struct {
	DocID      uint64
	Similarity float32
	Distance   float32 // 1 - Similarity (matches PostgreSQL <-> operator)
}

// Stats summarizes the size and compression profile of a TrigramIndex.
type Stats struct {
	LiveDocs       int
	TotalSlots     int
	DeletedSlots   int
	UniqueTrigrams int
	TotalPostings  uint64
	BP128Blocks    int
	PackedBytes    uint64
	TailBytes      uint64
}

// WordScratch holds caller-owned reusable buffers for zero-allocation
// TextSimilarity, WordSimilarityWithOptions, and StrictWordSimilarityWithOptions.
type WordScratch struct {
	trgmsA     []uint32
	trgmsB     []uint32
	wordTrgms  []uint32 // ordered trigrams of text2
	wordStarts []int    // trigram start index of each word in wordTrgms
	wordEnds   []int    // trigram inclusive end index of each word in wordTrgms
	sortedU2   []uint32 // unique trigrams of text2 (unused by hash path; kept for Reset compatibility)
	posToUID   []uint32 // maps position in wordTrgms -> unique ID
	inQuery    []bool   // whether uid is in trgmsA
	seenGen    []uint32 // generation stamp per uid
	gen        uint32
	uidKey     []uint32
	uidVal     []uint32
	uidGen     []uint32
	uidEpoch   uint32
}

// Reset retains backing capacities while resetting lengths.
func (ws *WordScratch) Reset() {
	ws.trgmsA = ws.trgmsA[:0]
	ws.trgmsB = ws.trgmsB[:0]
	ws.wordTrgms = ws.wordTrgms[:0]
	ws.wordStarts = ws.wordStarts[:0]
	ws.wordEnds = ws.wordEnds[:0]
	ws.sortedU2 = ws.sortedU2[:0]
	ws.posToUID = ws.posToUID[:0]
	ws.inQuery = ws.inQuery[:0]
}

// termPosting pairs a posting list index with its document frequency for sorting.
type termPosting struct {
	listIdx uint32
	docFreq uint32
}

// heapEntry tracks a candidate slot inside the Top-K min-heap.
type heapEntry struct {
	slot       uint32
	docID      uint64
	similarity float32
}

// SearchScratch holds caller-owned reusable scratch buffers for zero-allocation
// SearchSubstringInto, SearchSimilarInto, and SearchTopKInto calls.
//
// A SearchScratch must not be shared concurrently by multiple goroutines, but can
// be reused across queries (e.g. via sync.Pool or per-worker state) to achieve
// 0 B/op, 0 allocs/op on warm paths.
type SearchScratch struct {
	queryTrgms []uint32
	terms      []termPosting

	// Substring intersection buffers.
	candA     []uint32
	candB     []uint32
	unionBufA []uint32
	unionBufB []uint32
	docIDs    []uint64

	// Similarity / Top-K accumulator:
	// Bits 31..16: epoch (1..65535)
	// Bit  15:     inHeap flag (Top-K)
	// Bit  14:     rejected flag (deleted / filter false / out of bounds)
	// Bits 13..0:  overlap count (up to 16383)
	acc        []uint32
	counts32   []uint32 // overflow fallback only when query has >= 16383 trigrams
	epoch      uint32
	touched    []uint32
	cands      []uint32
	seedSlots  []uint32
	seedCounts []uint32
	heap       []heapEntry
	hits       []Hit

	// Stack-friendly reusable BP128 decode buffer.
	blockBuf [128]uint32
	tailBuf  [128]uint32
}

// NewSearchScratch allocates a SearchScratch with sensible default capacities.
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		queryTrgms: make([]uint32, 0, 128),
		terms:      make([]termPosting, 0, 128),
		candA:      make([]uint32, 0, 256),
		candB:      make([]uint32, 0, 256),
		docIDs:     make([]uint64, 0, 256),
		touched:    make([]uint32, 0, 512),
		cands:      make([]uint32, 0, 256),
		seedSlots:  make([]uint32, 0, 64),
		seedCounts: make([]uint32, 0, 64),
		heap:       make([]heapEntry, 0, 64),
		hits:       make([]Hit, 0, 64),
	}
}

// --- Zero-allocation in-place sorting helpers --------------------------------

// sortUint32s sorts s in ascending order with zero allocations.
func sortUint32s(s []uint32) {
	if len(s) <= 24 {
		for i := 1; i < len(s); i++ {
			v := s[i]
			j := i - 1
			for j >= 0 && s[j] > v {
				s[j+1] = s[j]
				j--
			}
			s[j+1] = v
		}
		return
	}
	slices.Sort(s)
}

// dedupSortedUint32s removes consecutive duplicates in-place from a sorted slice.
func dedupSortedUint32s(s []uint32) []uint32 {
	if len(s) <= 1 {
		return s
	}
	w := 1
	prev := s[0]
	for i := 1; i < len(s); i++ {
		if s[i] != prev {
			prev = s[i]
			s[w] = prev
			w++
		}
	}
	return s[:w]
}

// sortUint64s sorts s in ascending order with zero allocations.
func sortUint64s(s []uint64) {
	slices.Sort(s)
}

// hitBetter reports whether a ranks ahead of b: higher Similarity first, then lower DocID.
func hitBetter(a, b Hit) bool {
	if a.Similarity != b.Similarity {
		return a.Similarity > b.Similarity
	}
	return a.DocID < b.DocID
}

// sortHits sorts hits in descending Similarity order, tie-broken by ascending DocID, with zero allocs.
func sortHits(s []Hit) {
	slices.SortFunc(s, func(a, b Hit) int {
		if hitBetter(a, b) {
			return -1
		}
		if hitBetter(b, a) {
			return 1
		}
		return 0
	})
}

// sortTermsByFreq sorts term postings by ascending docFreq (tie-break listIdx) with zero allocs.
func sortTermsByFreq(s []termPosting) {
	for i := 1; i < len(s); i++ {
		v := s[i]
		j := i - 1
		for j >= 0 && (s[j].docFreq > v.docFreq || (s[j].docFreq == v.docFreq && s[j].listIdx > v.listIdx)) {
			s[j+1] = s[j]
			j--
		}
		s[j+1] = v
	}
}

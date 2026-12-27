package colbert

import (
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

// Index stores multi-vector token embeddings for documents in contiguous flat
// arenas (zero pointer chasing) and performs zero-allocation, register-blocked
// SIMD MaxSim late-interaction reranking.
//
// Index is safe for concurrent readers under RLock; Insert and Delete acquire
// the exclusive write lock.
type Index struct {
	mu sync.RWMutex
	tokenStore

	// Document registry and flat token-range index:
	// tokens of internal slot s occupy [docOffsets[s], docOffsets[s+1]).
	docIDs          []uint64
	docIDToInternal idxutil.IDMap
	docOffsets      []uint32
	deleted         []uint64
	deletedCount    int
	totalTokens     int64
}

// New creates a new empty ColBERT multi-vector Index configured by cfg.
func New(cfg Config) (*Index, error) {
	norm, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	maxInt := uint64(^uint(0) >> 1)
	if uint64(norm.InitialDocs) >= maxInt || uint64(norm.InitialDocs) > maxInt/8 {
		return nil, fmt.Errorf("%w: initial docs exceeds addressable limit", ErrInvalidConfig)
	}
	idx := &Index{
		tokenStore: tokenStore{
			cfg:        norm,
			dim:        norm.Dim,
			quant:      norm.Quantization,
			f32Stride:  align8(norm.Dim),
			sq8Stride:  align16(norm.Dim),
			planeBytes: bitplaneBytesForDim(norm.Dim),
		},
		docIDs:     make([]uint64, 0, norm.InitialDocs),
		docOffsets: make([]uint32, 1, norm.InitialDocs+1),
	}
	idx.docIDToInternal.Init(norm.InitialDocs)
	if norm.InitialDocs > 0 {
		idx.deleted = make([]uint64, (uint64(norm.InitialDocs)+63)/64)
	}
	if norm.InitialTokens > 0 {
		nt := uint64(norm.InitialTokens)
		switch norm.Quantization {
		case QuantF32:
			if nt > maxInt/uint64(idx.f32Stride) {
				return nil, fmt.Errorf("%w: initial tokens exceed addressable limit", ErrInvalidConfig)
			}
			idx.f32Tokens = make([]float32, 0, norm.InitialTokens*idx.f32Stride)
		case QuantSQ8:
			if nt > maxInt/uint64(idx.sq8Stride) {
				return nil, fmt.Errorf("%w: initial tokens exceed addressable limit", ErrInvalidConfig)
			}
			idx.sq8Codes = make([]byte, 0, norm.InitialTokens*idx.sq8Stride)
			idx.sq8Meta = make([]SQ8Meta, 0, norm.InitialTokens)
		case Quant2Bit:
			if nt > maxInt/uint64(2*idx.planeBytes) {
				return nil, fmt.Errorf("%w: initial tokens exceed addressable limit", ErrInvalidConfig)
			}
			idx.q2Planes = make([]byte, 0, norm.InitialTokens*2*idx.planeBytes)
			idx.q2Meta = make([]Q2Meta, 0, norm.InitialTokens)
		case QuantBinary:
			if nt > maxInt/uint64(idx.planeBytes) {
				return nil, fmt.Errorf("%w: initial tokens exceed addressable limit", ErrInvalidConfig)
			}
			idx.binPlanes = make([]byte, 0, norm.InitialTokens*idx.planeBytes)
			idx.binScale = make([]float32, 0, norm.InitialTokens)
		}
	}
	return idx, nil
}

// Config returns the normalized index configuration.
func (idx *Index) Config() Config {
	return idx.cfg
}

// Len returns the number of live (non-deleted) documents in idx.
func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.docIDs) - idx.deletedCount
}

// Insert stores a document's multi-vector token embeddings (flat slice of length
// nTokens * Dim) under docID. If docID already exists, its previous slot is
// tombstoned and replaced.
func (idx *Index) Insert(docID uint64, tokens []float32) error {
	nTok, err := validateTokens(tokens, idx.dim)
	if err != nil {
		return err
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if uint64(len(idx.docIDs)) >= uint64(math.MaxUint32-1) ||
		uint64(idx.totalTokens)+uint64(nTok) >= uint64(math.MaxUint32) {
		return ErrIndexFull
	}

	dim := idx.dim
	switch idx.quant {
	case QuantF32:
		stride := idx.f32Stride
		base := len(idx.f32Tokens)
		idx.f32Tokens = growSlice(idx.f32Tokens, nTok*stride)
		for t := 0; t < nTok; t++ {
			dst := idx.f32Tokens[base+t*stride : base+(t+1)*stride]
			copy(dst[:dim], tokens[t*dim:(t+1)*dim])
			if stride > dim {
				clear(dst[dim:])
			}
		}
	case QuantSQ8:
		stride := idx.sq8Stride
		codeBase := len(idx.sq8Codes)
		metaBase := len(idx.sq8Meta)
		idx.sq8Codes = growSlice(idx.sq8Codes, nTok*stride)
		idx.sq8Meta = slices.Grow(idx.sq8Meta, nTok)
		for t := 0; t < nTok; t++ {
			m := QuantizeTokenSQ8(tokens[t*dim:(t+1)*dim], idx.sq8Codes[codeBase+t*stride:codeBase+(t+1)*stride])
			if !isFiniteF32(m.Offset) || !isFiniteF32(m.Scale) || !isFiniteF32(m.SumR) || m.Scale < 0 {
				idx.sq8Codes = idx.sq8Codes[:codeBase]
				idx.sq8Meta = idx.sq8Meta[:metaBase]
				return ErrInvalidVector
			}
			idx.sq8Meta = append(idx.sq8Meta, m)
		}
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		planeBase := len(idx.q2Planes)
		metaBase := len(idx.q2Meta)
		idx.q2Planes = growSlice(idx.q2Planes, nTok*tokBytes)
		idx.q2Meta = slices.Grow(idx.q2Meta, nTok)
		for t := 0; t < nTok; t++ {
			off := planeBase + t*tokBytes
			m := QuantizeToken2Bit(tokens[t*dim:(t+1)*dim], idx.q2Planes[off:off+pb], idx.q2Planes[off+pb:off+tokBytes])
			if !isFiniteF32(m.Offset) || !isFiniteF32(m.Scale) || !isFiniteF32(m.SumCode) || m.Scale < 0 {
				idx.q2Planes = idx.q2Planes[:planeBase]
				idx.q2Meta = idx.q2Meta[:metaBase]
				return ErrInvalidVector
			}
			idx.q2Meta = append(idx.q2Meta, m)
		}
	case QuantBinary:
		pb := idx.planeBytes
		planeBase := len(idx.binPlanes)
		scaleBase := len(idx.binScale)
		idx.binPlanes = growSlice(idx.binPlanes, nTok*pb)
		idx.binScale = slices.Grow(idx.binScale, nTok)
		for t := 0; t < nTok; t++ {
			off := planeBase + t*pb
			sc := QuantizeTokenBinary(tokens[t*dim:(t+1)*dim], idx.binPlanes[off:off+pb])
			if !isFiniteF32(sc) || sc < 0 {
				idx.binPlanes = idx.binPlanes[:planeBase]
				idx.binScale = idx.binScale[:scaleBase]
				return ErrInvalidVector
			}
			idx.binScale = append(idx.binScale, sc)
		}
	}

	slot := uint32(len(idx.docIDs))
	if oldSlot, exists := idx.docIDToInternal.Set(docID, slot); exists {
		idx.markDeletedLocked(oldSlot)
	}
	idx.docIDs = append(idx.docIDs, docID)
	if needWords := (len(idx.docIDs) + 63) / 64; len(idx.deleted) < needWords {
		idx.deleted = append(idx.deleted, 0)
	}

	idx.totalTokens += int64(nTok)
	idx.docOffsets = append(idx.docOffsets, uint32(idx.totalTokens))
	return nil
}

// Delete tombstones docID, reporting whether it was present and live.
func (idx *Index) Delete(docID uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	slot, exists := idx.docIDToInternal.Delete(docID)
	if !exists {
		return false
	}
	return idx.markDeletedLocked(slot)
}

func (idx *Index) markDeletedLocked(slot uint32) bool {
	word := slot >> 6
	bit := uint64(1) << (slot & 63)
	if idx.deleted[word]&bit != 0 {
		return false
	}
	idx.deleted[word] |= bit
	idx.deletedCount++
	return true
}

// ScoreDoc computes the MaxSim late-interaction score between queryTokens
// (length nQ * Dim) and docID, reporting ok=false if docID is missing or deleted.
// Warm calls execute with 0 B/op, 0 allocs/op.
func (idx *Index) ScoreDoc(queryTokens []float32, docID uint64, scratch *SearchScratch) (score float32, ok bool, err error) {
	nQ, err := validateTokens(queryTokens, idx.dim)
	if err != nil {
		return 0, false, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	slot, exists := idx.docIDToInternal.Get(docID)
	if !exists {
		return 0, false, nil
	}
	idx.prepareQuery(queryTokens, nQ, scratch)
	return idx.scoreTokens(queryTokens, nQ, int(idx.docOffsets[slot]), int(idx.docOffsets[slot+1]), scratch), true, nil
}

// Rerank scores candidateDocIDs against queryTokens using ColBERT MaxSim and
// returns the top-k hits in descending score order.
func (idx *Index) Rerank(queryTokens []float32, candidateDocIDs []uint64, k int) ([]Hit, error) {
	sc := NewSearchScratch()
	hits, err := idx.RerankInto(queryTokens, candidateDocIDs, k, sc)
	if err != nil {
		return nil, err
	}
	out := make([]Hit, len(hits))
	copy(out, hits)
	return out, nil
}

// RerankInto scores candidateDocIDs against queryTokens (flat nQ * Dim floats)
// using register-blocked SIMD MaxSim, returning up to k top hits ordered by
// descending Score (ties by ascending DocID).
//
// The returned slice aliases scratch.hits. On warm calls with sufficient scratch
// capacity, RerankInto executes with 0 B/op, 0 allocs/op.
func (idx *Index) RerankInto(queryTokens []float32, candidateDocIDs []uint64, k int, scratch *SearchScratch) ([]Hit, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	nQ, err := validateTokens(queryTokens, idx.dim)
	if err != nil {
		return nil, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	scratch.hits = scratch.hits[:0]
	if len(candidateDocIDs) == 0 || len(idx.docIDs)-idx.deletedCount <= 0 {
		return scratch.hits, nil
	}

	// Quantize/align query tokens ONCE across all candidate documents.
	idx.prepareQuery(queryTokens, nQ, scratch)

	heap := scratch.heap[:0]
	for _, docID := range candidateDocIDs {
		slot, exists := idx.docIDToInternal.Get(docID)
		if !exists {
			continue
		}
		score := idx.scoreTokens(queryTokens, nQ, int(idx.docOffsets[slot]), int(idx.docOffsets[slot+1]), scratch)
		cand := Hit{DocID: docID, Score: score}
		if len(heap) < k {
			heap = idxutil.NaNLast.Push(heap, cand)
		} else if idxutil.NaNLast.Better(cand, heap[0]) {
			idxutil.NaNLast.ReplaceRoot(heap, cand)
		}
	}

	scratch.hits = idxutil.NaNLast.DrainInto(scratch.hits, heap)
	scratch.heap = heap[:0]
	return scratch.hits, nil
}

// Stats returns runtime size and memory accounting for idx.
func (idx *Index) Stats() Stats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	var payloadBytes int64
	switch idx.quant {
	case QuantF32:
		payloadBytes = int64(len(idx.f32Tokens)) * 4
	case QuantSQ8:
		payloadBytes = int64(len(idx.sq8Codes)) + int64(len(idx.sq8Meta))*12
	case Quant2Bit:
		payloadBytes = int64(len(idx.q2Planes)) + int64(len(idx.q2Meta))*12
	case QuantBinary:
		payloadBytes = int64(len(idx.binPlanes)) + int64(len(idx.binScale))*4
	}
	metaBytes := int64(len(idx.docIDs))*8 +
		int64(len(idx.docOffsets))*4 +
		int64(len(idx.deleted))*8

	return Stats{
		Dim:           idx.dim,
		Quantization:  idx.quant,
		TotalDocs:     len(idx.docIDs),
		LiveDocs:      len(idx.docIDs) - idx.deletedCount,
		DeletedDocs:   idx.deletedCount,
		TotalTokens:   idx.totalTokens,
		PayloadBytes:  payloadBytes,
		MetadataBytes: metaBytes,
		EstimatedRAM:  payloadBytes + metaBytes,
	}
}

func growSlice[T any](s []T, n int) []T {
	oldLen := len(s)
	s = slices.Grow(s, n)
	return s[:oldLen+n]
}

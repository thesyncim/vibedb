package colbert

import (
	"fmt"
	"math"
	"slices"
	"sync"
)

// Index stores multi-vector token embeddings for documents in contiguous flat
// arenas (zero pointer chasing) and performs zero-allocation, register-blocked
// SIMD MaxSim late-interaction reranking.
//
// Index is safe for concurrent readers under RLock; Insert and Delete acquire
// the exclusive write lock.
type Index struct {
	mu    sync.RWMutex
	cfg   Config
	dim   int
	quant Quantization

	// Aligned per-token strides in memory (padded with trailing zeros for
	// branchless SIMD streaming; disk serialization writes unpadded bytes).
	f32Stride  int // align8(dim)
	sq8Stride  int // align16(dim)
	planeBytes int // align16((dim+7)/8)

	// Document registry and flat token-range index:
	// tokens of internal slot s occupy [docOffsets[s], docOffsets[s+1]).
	docIDs          []uint64
	docIDToInternal u64ToU32Table
	docOffsets      []uint32
	deleted         []uint64
	deletedCount    int
	totalTokens     int64

	// Contiguous flat token payload arenas (only the active quantization arena
	// is allocated).
	f32Tokens []float32
	sq8Codes  []byte
	sq8Meta   []SQ8Meta
	q2Planes  []byte
	q2Meta    []Q2Meta
	binPlanes []byte
	binScale  []float32
}

// SearchScratch holds caller-owned reusable query quantization and top-K staging
// buffers so warm RerankInto and ScoreDoc calls execute with 0 B/op, 0 allocs/op.
type SearchScratch struct {
	qF32      []float32
	qSums     []float32
	qSQ8Codes []byte
	qSQ8Meta  []SQ8Meta
	q2Planes  []byte
	q2Meta    []Q2Meta
	qBinPlane []byte
	qBinScale []float32
	heap      []Hit
	hits      []Hit
}

// NewSearchScratch allocates a reusable SearchScratch pre-sized for typical
// ColBERT/BGE-M3 rerank queries (up to 64 query tokens, 1024 dims, top-100).
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		qF32:      make([]float32, 0, 64*1024),
		qSums:     make([]float32, 0, 64),
		qSQ8Codes: make([]byte, 0, 64*1024),
		qSQ8Meta:  make([]SQ8Meta, 0, 64),
		q2Planes:  make([]byte, 0, 64*256),
		q2Meta:    make([]Q2Meta, 0, 64),
		qBinPlane: make([]byte, 0, 64*128),
		qBinScale: make([]float32, 0, 64),
		heap:      make([]Hit, 0, 128),
		hits:      make([]Hit, 0, 128),
	}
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
		cfg:        norm,
		dim:        norm.Dim,
		quant:      norm.Quantization,
		f32Stride:  align8(norm.Dim),
		sq8Stride:  align16(norm.Dim),
		planeBytes: bitplaneBytesForDim(norm.Dim),
		docIDs:     make([]uint64, 0, norm.InitialDocs),
		docOffsets: make([]uint32, 1, norm.InitialDocs+1),
	}
	idx.docIDToInternal.init(norm.InitialDocs)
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
	if oldSlot, exists := idx.docIDToInternal.set(docID, slot); exists {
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

	slot, exists := idx.docIDToInternal.del(docID)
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

// prepareQuery quantizes or aligns queryTokens ONCE into scratch with 0 allocs
// once scratch has sufficient capacity.
func (idx *Index) prepareQuery(queryTokens []float32, nQ int, s *SearchScratch) {
	dim := idx.dim
	switch idx.quant {
	case QuantF32:
		if idx.f32Stride == dim {
			// Zero-copy direct slice when dim is already 8-float aligned (e.g. 128, 1024).
			return
		}
		need := nQ * idx.f32Stride
		if cap(s.qF32) < need {
			s.qF32 = make([]float32, need)
		} else {
			s.qF32 = s.qF32[:need]
		}
		for t := 0; t < nQ; t++ {
			dst := s.qF32[t*idx.f32Stride : (t+1)*idx.f32Stride]
			copy(dst[:dim], queryTokens[t*dim:(t+1)*dim])
			clear(dst[dim:])
		}
	case QuantSQ8:
		if idx.cfg.AsymmetricQuery {
			if cap(s.qSums) < nQ {
				s.qSums = make([]float32, nQ)
			} else {
				s.qSums = s.qSums[:nQ]
			}
			for t := 0; t < nQ; t++ {
				q := queryTokens[t*dim : (t+1)*dim]
				var sum float64
				for _, v := range q {
					sum += float64(v)
				}
				s.qSums[t] = float32(sum)
			}
			return
		}
		needCodes := nQ * idx.sq8Stride
		if cap(s.qSQ8Codes) < needCodes {
			s.qSQ8Codes = make([]byte, needCodes)
		} else {
			s.qSQ8Codes = s.qSQ8Codes[:needCodes]
		}
		if cap(s.qSQ8Meta) < nQ {
			s.qSQ8Meta = make([]SQ8Meta, nQ)
		} else {
			s.qSQ8Meta = s.qSQ8Meta[:nQ]
		}
		QuantizeTokensSQ8Into(queryTokens, dim, idx.sq8Stride, s.qSQ8Codes, s.qSQ8Meta)
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		need := nQ * tokBytes
		if cap(s.q2Planes) < need {
			s.q2Planes = make([]byte, need)
		} else {
			s.q2Planes = s.q2Planes[:need]
		}
		if cap(s.q2Meta) < nQ {
			s.q2Meta = make([]Q2Meta, nQ)
		} else {
			s.q2Meta = s.q2Meta[:nQ]
		}
		for t := 0; t < nQ; t++ {
			off := t * tokBytes
			s.q2Meta[t] = QuantizeToken2Bit(queryTokens[t*dim:(t+1)*dim], s.q2Planes[off:off+pb], s.q2Planes[off+pb:off+tokBytes])
		}
	case QuantBinary:
		pb := idx.planeBytes
		need := nQ * pb
		if cap(s.qBinPlane) < need {
			s.qBinPlane = make([]byte, need)
		} else {
			s.qBinPlane = s.qBinPlane[:need]
		}
		if cap(s.qBinScale) < nQ {
			s.qBinScale = make([]float32, nQ)
		} else {
			s.qBinScale = s.qBinScale[:nQ]
		}
		for t := 0; t < nQ; t++ {
			off := t * pb
			s.qBinScale[t] = QuantizeTokenBinary(queryTokens[t*dim:(t+1)*dim], s.qBinPlane[off:off+pb])
		}
	}
}

func (idx *Index) scoreSlotLocked(queryTokens []float32, nQ int, slot uint32, s *SearchScratch) float32 {
	tokStart := int(idx.docOffsets[slot])
	tokEnd := int(idx.docOffsets[slot+1])
	nD := tokEnd - tokStart
	if nD <= 0 {
		return 0
	}
	dim := idx.dim
	switch idx.quant {
	case QuantF32:
		stride := idx.f32Stride
		qBuf := queryTokens
		if stride != dim {
			qBuf = s.qF32
		}
		return maxSimF32Impl(qBuf, idx.f32Tokens[tokStart*stride:tokEnd*stride], nQ, nD, dim, stride)
	case QuantSQ8:
		stride := idx.sq8Stride
		dCodes := idx.sq8Codes[tokStart*stride : tokEnd*stride]
		dMeta := idx.sq8Meta[tokStart:tokEnd]
		if idx.cfg.AsymmetricQuery {
			return maxSimSQ8AsymImpl(queryTokens, s.qSums, dCodes, dMeta, nQ, nD, dim, dim, stride)
		}
		return maxSimSQ8Impl(s.qSQ8Codes, s.qSQ8Meta, dCodes, dMeta, nQ, nD, dim, stride)
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		return maxSim2BitImpl(s.q2Planes, s.q2Meta, idx.q2Planes[tokStart*tokBytes:tokEnd*tokBytes], idx.q2Meta[tokStart:tokEnd], nQ, nD, dim, pb)
	case QuantBinary:
		pb := idx.planeBytes
		return maxSimBinaryImpl(s.qBinPlane, s.qBinScale, idx.binPlanes[tokStart*pb:tokEnd*pb], idx.binScale[tokStart:tokEnd], nQ, nD, dim, pb)
	default:
		return 0
	}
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

	slot, exists := idx.docIDToInternal.get(docID)
	if !exists {
		return 0, false, nil
	}
	idx.prepareQuery(queryTokens, nQ, scratch)
	return idx.scoreSlotLocked(queryTokens, nQ, slot, scratch), true, nil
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
		slot, exists := idx.docIDToInternal.get(docID)
		if !exists {
			continue
		}
		score := idx.scoreSlotLocked(queryTokens, nQ, slot, scratch)
		cand := Hit{DocID: docID, Score: score}
		if len(heap) < k {
			heap = pushHitHeap(heap, cand)
		} else if betterHit(cand, heap[0]) {
			replaceHitHeapRoot(heap, cand)
		}
	}

	n := len(heap)
	if cap(scratch.hits) < n {
		scratch.hits = make([]Hit, n)
	} else {
		scratch.hits = scratch.hits[:n]
	}
	for i := n - 1; i >= 0; i-- {
		heap, scratch.hits[i] = popHitHeap(heap)
	}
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

func betterHit(a, b Hit) bool {
	aNaN := a.Score != a.Score
	bNaN := b.Score != b.Score
	if aNaN || bNaN {
		if aNaN != bNaN {
			return !aNaN
		}
		return a.DocID < b.DocID
	}
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.DocID < b.DocID
}

func worseHit(a, b Hit) bool {
	aNaN := a.Score != a.Score
	bNaN := b.Score != b.Score
	if aNaN || bNaN {
		if aNaN != bNaN {
			return aNaN
		}
		return a.DocID > b.DocID
	}
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.DocID > b.DocID
}

func pushHitHeap(h []Hit, item Hit) []Hit {
	h = append(h, item)
	i := len(h) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if !worseHit(h[i], h[p]) {
			break
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
	return h
}

func replaceHitHeapRoot(h []Hit, item Hit) {
	h[0] = item
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		smallest := l
		if r := l + 1; r < n && worseHit(h[r], h[l]) {
			smallest = r
		}
		if !worseHit(h[smallest], h[i]) {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

func popHitHeap(h []Hit) ([]Hit, Hit) {
	top := h[0]
	last := len(h) - 1
	if last == 0 {
		return h[:0], top
	}
	h[0] = h[last]
	h = h[:last]
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		smallest := l
		if r := l + 1; r < n && worseHit(h[r], h[l]) {
			smallest = r
		}
		if !worseHit(h[smallest], h[i]) {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
	return h, top
}

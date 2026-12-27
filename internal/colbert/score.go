package colbert

// tokenStore holds either mutable token arenas or views of the sealed slabs.
// Scoring requires the owner's read lock or a live mapping pin.
type tokenStore struct {
	cfg   Config
	dim   int
	quant Quantization

	// Aligned per-token strides in memory (padded with trailing zeros for
	// branchless SIMD streaming; disk serialization writes unpadded bytes).
	f32Stride  int // align8(dim)
	sq8Stride  int // align16(dim)
	planeBytes int // align16((dim+7)/8)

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

// prepareQuery quantizes or aligns queryTokens ONCE into scratch with 0 allocs
// once scratch has sufficient capacity.
func (idx *tokenStore) prepareQuery(queryTokens []float32, nQ int, s *SearchScratch) {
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

// scoreTokens scores a single token interval. The owning index resolves the
// interval from its native offset width before entering the shared kernels.
func (idx *tokenStore) scoreTokens(queryTokens []float32, nQ, tokStart, tokEnd int, s *SearchScratch) float32 {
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
		return maxSimF32Impl(qBuf, idx.f32Tokens[tokStart*stride:tokEnd*stride:tokEnd*stride], nQ, nD, dim, stride)
	case QuantSQ8:
		stride := idx.sq8Stride
		dCodes := idx.sq8Codes[tokStart*stride : tokEnd*stride : tokEnd*stride]
		dMeta := idx.sq8Meta[tokStart:tokEnd:tokEnd]
		if idx.cfg.AsymmetricQuery {
			return maxSimSQ8AsymImpl(queryTokens, s.qSums, dCodes, dMeta, nQ, nD, dim, dim, stride)
		}
		return maxSimSQ8Impl(s.qSQ8Codes, s.qSQ8Meta, dCodes, dMeta, nQ, nD, dim, stride)
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		return maxSim2BitImpl(s.q2Planes, s.q2Meta, idx.q2Planes[tokStart*tokBytes:tokEnd*tokBytes:tokEnd*tokBytes], idx.q2Meta[tokStart:tokEnd:tokEnd], nQ, nD, dim, pb)
	case QuantBinary:
		pb := idx.planeBytes
		return maxSimBinaryImpl(s.qBinPlane, s.qBinScale, idx.binPlanes[tokStart*pb:tokEnd*pb:tokEnd*pb], idx.binScale[tokStart:tokEnd:tokEnd], nQ, nD, dim, pb)
	default:
		return 0
	}
}

package hnsw

import (
	"fmt"
	"math"
)

// vectorStore holds all indexed vectors in pointer-free contiguous slabs so
// the Go GC performs zero per-vector scanning and graph traversal enjoys
// sequential cache-line locality.
type vectorStore struct {
	dim       int
	dimF      float32
	sq4Stride int
	metric    Metric
	quant     Quantization
	keepF32   bool
	count     int

	f32     []float32 // contiguous [count * dim] when keepF32
	sq8     []byte    // contiguous [count * dim] when quant == QuantSQ8
	meta    []sq8Meta // contiguous [count] when quant == QuantSQ8
	sq4     []byte    // contiguous [count * sq4Stride] when quant == QuantSQ4
	sq4Meta []sq4Meta // contiguous [count] when quant == QuantSQ4
}

func newVectorStore(dim int, metric Metric, quant Quantization, keepF32 bool, initCap int) (vectorStore, error) {
	s := vectorStore{
		dim:       dim,
		dimF:      float32(dim),
		sq4Stride: sq4PackedLen(dim),
		metric:    metric,
		quant:     quant,
		keepF32:   keepF32,
	}
	if initCap > 0 {
		if err := s.reserve(initCap); err != nil {
			return vectorStore{}, err
		}
	}
	return s, nil
}

func (s *vectorStore) reserve(capNodes int) error {
	if capNodes <= 0 {
		return nil
	}
	totalElems := int64(capNodes) * int64(s.dim)
	if totalElems > math.MaxInt {
		return fmt.Errorf("%w: vector slab size %d overflows int", ErrIndexFull, totalElems)
	}
	if s.keepF32 && cap(s.f32) < int(totalElems) {
		next := make([]float32, len(s.f32), int(totalElems))
		copy(next, s.f32)
		s.f32 = next
	}
	switch s.quant {
	case QuantSQ8:
		if cap(s.sq8) < int(totalElems) {
			next := make([]byte, len(s.sq8), int(totalElems))
			copy(next, s.sq8)
			s.sq8 = next
		}
		if cap(s.meta) < capNodes {
			next := make([]sq8Meta, len(s.meta), capNodes)
			copy(next, s.meta)
			s.meta = next
		}
	case QuantSQ4:
		totalSQ4 := int64(capNodes) * int64(s.sq4Stride)
		if totalSQ4 > math.MaxInt {
			return fmt.Errorf("%w: SQ4 slab size %d overflows int", ErrIndexFull, totalSQ4)
		}
		if cap(s.sq4) < int(totalSQ4) {
			next := make([]byte, len(s.sq4), int(totalSQ4))
			copy(next, s.sq4)
			s.sq4 = next
		}
		if cap(s.sq4Meta) < capNodes {
			next := make([]sq4Meta, len(s.sq4Meta), capNodes)
			copy(next, s.sq4Meta)
			s.sq4Meta = next
		}
	}
	return nil
}

// appendPrepared appends a vector that has already been validated and
// (for MetricCosine) L2-normalized. Returns its dense nodeID.
func (s *vectorStore) appendPrepared(prepared []float32, sq8Scratch, sq4Scratch []byte) (uint32, error) {
	nextCount := s.count + 1
	if int64(nextCount)*int64(s.dim) > math.MaxInt {
		return 0, ErrIndexFull
	}
	if s.count >= math.MaxInt32 {
		return 0, ErrIndexFull
	}
	id := uint32(s.count)
	if s.keepF32 {
		s.f32 = append(s.f32, prepared...)
	}
	switch s.quant {
	case QuantSQ8:
		m := quantizeSQ8Signed(prepared, sq8Scratch[:s.dim])
		if s.metric == MetricCosine {
			m = m.normalizeUnit(s.dim)
		}
		s.sq8 = append(s.sq8, sq8Scratch[:s.dim]...)
		s.meta = append(s.meta, m)
	case QuantSQ4:
		m := quantizeSQ4Meta(prepared, sq4Scratch[:s.sq4Stride], s.metric == MetricCosine)
		s.sq4 = append(s.sq4, sq4Scratch[:s.sq4Stride]...)
		s.sq4Meta = append(s.sq4Meta, m)
	}
	s.count = nextCount
	return id, nil
}

// growTo extends every slab to hold exactly n vectors without writing their
// contents, so parallel builders can fill disjoint slots with writePreparedAt.
// The caller must have reserved capacity for n vectors (so no slab
// reallocates) and validated n against the int32 node-id limit.
func (s *vectorStore) growTo(n int) {
	if s.keepF32 {
		s.f32 = s.f32[:n*s.dim]
	}
	switch s.quant {
	case QuantSQ8:
		s.sq8 = s.sq8[:n*s.dim]
		s.meta = s.meta[:n]
	case QuantSQ4:
		s.sq4 = s.sq4[:n*s.sq4Stride]
		s.sq4Meta = s.sq4Meta[:n]
	}
	s.count = n
}

// writePreparedAt stores an already validated (and, for MetricCosine,
// L2-normalized) vector into slot id created by growTo. It produces exactly
// the bytes appendPrepared would and touches only slot id, so distinct slots
// may be written concurrently.
func (s *vectorStore) writePreparedAt(id uint32, prepared []float32, sq8Scratch, sq4Scratch []byte) {
	if s.keepF32 {
		copy(s.vecF32(id), prepared)
	}
	switch s.quant {
	case QuantSQ8:
		m := quantizeSQ8Signed(prepared, sq8Scratch[:s.dim])
		if s.metric == MetricCosine {
			m = m.normalizeUnit(s.dim)
		}
		copy(s.vecSQ8(id), sq8Scratch[:s.dim])
		s.meta[id] = m
	case QuantSQ4:
		m := quantizeSQ4Meta(prepared, sq4Scratch[:s.sq4Stride], s.metric == MetricCosine)
		copy(s.vecSQ4(id), sq4Scratch[:s.sq4Stride])
		s.sq4Meta[id] = m
	}
}

func (s *vectorStore) vecF32(id uint32) []float32 {
	base := int(id) * s.dim
	return s.f32[base : base+s.dim]
}

func (s *vectorStore) vecSQ8(id uint32) []byte {
	base := int(id) * s.dim
	return s.sq8[base : base+s.dim]
}

func (s *vectorStore) vecSQ4(id uint32) []byte {
	base := int(id) * s.sq4Stride
	return s.sq4[base : base+s.sq4Stride]
}

// searchQuery holds the prepared query representation for a single Search call.
type searchQuery struct {
	f32       []float32 // normalized if MetricCosine
	sq8       []byte    // quantized if QuantSQ8
	meta      sq8Meta
	dimF      float32
	dimOa     float32
	sumQ      float32 // sum(f32) precomputed once per query for SQ4 Cosine/IP
	sq4Even   []byte  // symmetric int8 even dims (0, 2, ...) for fast SQ4 traversal
	sq4Odd    []byte  // symmetric int8 odd dims (1, 3, ...) for fast SQ4 traversal
	sq4QScale float32 // symmetric query quantization scale
	sq4QSum   float32 // sq4QScale * sum(q8_i)
	sq4UseI8  bool    // true when fast symmetric int8 x uint4 traversal is active
}

// distQuery computes the traversal distance between query q and node id.
// For MetricL2, this returns squared L2 distance (monotonically equivalent to Euclidean L2).
// Runs with 0 allocs/op.
func (s *vectorStore) distQuery(q *searchQuery, id uint32) float32 {
	switch s.quant {
	case QuantSQ8:
		return s.distQuerySQ8(q, id)
	case QuantSQ4:
		return s.distQuerySQ4(q, id)
	default:
		return s.distQueryF32(q.f32, id)
	}
}

func (s *vectorStore) distQueryF32(qf []float32, id uint32) float32 {
	base := int(id) * s.dim
	v := s.f32[base : base+s.dim]
	switch s.metric {
	case MetricCosine:
		d := 1 - DotF32(qf, v)
		if d < 0 {
			return 0
		}
		return d
	case MetricInnerProduct:
		return -DotF32(qf, v)
	default: // MetricL2 (squared)
		return L2SqF32(qf, v)
	}
}

func (s *vectorStore) distQuerySQ8(q *searchQuery, id uint32) float32 {
	base := int(id) * s.dim
	mb := s.meta[id]
	dotQ := float32(dotSQ8SignedBytes(q.sq8, s.sq8[base:base+s.dim]))
	switch s.metric {
	case MetricCosine:
		dot := q.dimOa*mb.offset + q.meta.offset*mb.sumR + mb.offset*q.meta.sumR + (q.meta.scale*mb.scale)*dotQ
		d := 1 - dot
		if d < 0 {
			return 0
		}
		return d
	case MetricInnerProduct:
		return -(q.dimOa*mb.offset + q.meta.offset*mb.sumR + mb.offset*q.meta.sumR + (q.meta.scale*mb.scale)*dotQ)
	default: // MetricL2 (squared)
		do := q.meta.offset - mb.offset
		d := q.dimF*do*do + 2*do*(q.meta.sumR-mb.sumR) + q.meta.normSqR + mb.normSqR - 2*(q.meta.scale*mb.scale)*dotQ
		if d < 0 {
			return 0
		}
		return d
	}
}

// distQuerySQ8Asymmetric scores the exact float32 query qf (whose element sum is sumQ)
// against node id's compact 1-byte/dim SQ8 code, eliminating query quantization noise
// with zero extra RAM or disk footprint.
func (s *vectorStore) distQuerySQ8Asymmetric(qf []float32, sumQ float32, id uint32) float32 {
	base := int(id) * s.dim
	mb := s.meta[id]
	code := s.sq8[base : base+s.dim]
	switch s.metric {
	case MetricCosine:
		dot := mb.offset*sumQ + mb.scale*dotF32SQ8SignedBytes(qf, code)
		d := 1 - dot
		if d < 0 {
			return 0
		}
		return d
	case MetricInnerProduct:
		return -(mb.offset*sumQ + mb.scale*dotF32SQ8SignedBytes(qf, code))
	default: // MetricL2 (squared)
		return l2SqF32SQ8SignedBytes(qf, code, mb.offset, mb.scale)
	}
}

// distQuerySQ4 computes asymmetric traversal distance between query q and
// packed 4-bit SQ4 node id using compact 8-byte (minVal, scale) metadata.
// Runs with 0 allocs/op.
func (s *vectorStore) distQuerySQ4(q *searchQuery, id uint32) float32 {
	base := int(id) * s.sq4Stride
	packed := s.sq4[base : base+s.sq4Stride]
	mb := s.sq4Meta[id]
	switch s.metric {
	case MetricCosine:
		var dot float32
		if q.sq4UseI8 {
			dot = mb.minVal*q.sq4QSum + (q.sq4QScale*mb.scale)*float32(dotI8SQ4Split(q.sq4Even, q.sq4Odd, packed, s.dim))
		} else {
			dot = mb.minVal*q.sumQ + mb.scale*DotF32SQ4(q.f32, packed, s.dim)
		}
		d := 1 - dot
		if d < 0 {
			return 0
		}
		return d
	case MetricInnerProduct:
		if q.sq4UseI8 {
			return -(mb.minVal*q.sq4QSum + (q.sq4QScale*mb.scale)*float32(dotI8SQ4Split(q.sq4Even, q.sq4Odd, packed, s.dim)))
		}
		return -(mb.minVal*q.sumQ + mb.scale*DotF32SQ4(q.f32, packed, s.dim))
	default: // MetricL2 (squared)
		return L2SqF32SQ4(q.f32, packed, s.dim, mb.minVal, mb.scale)
	}
}

// distQuerySQ4Asymmetric scores the exact unquantized float32 query qf
// (whose element sum is sumQ) against node id's packed 4-bit SQ4 code,
// eliminating query quantization noise with zero extra RAM or disk footprint.
func (s *vectorStore) distQuerySQ4Asymmetric(qf []float32, sumQ float32, id uint32) float32 {
	base := int(id) * s.sq4Stride
	packed := s.sq4[base : base+s.sq4Stride]
	mb := s.sq4Meta[id]
	switch s.metric {
	case MetricCosine:
		dot := mb.minVal*sumQ + mb.scale*DotF32SQ4(qf, packed, s.dim)
		d := 1 - dot
		if d < 0 {
			return 0
		}
		return d
	case MetricInnerProduct:
		return -(mb.minVal*sumQ + mb.scale*DotF32SQ4(qf, packed, s.dim))
	default: // MetricL2 (squared)
		return L2SqF32SQ4(qf, packed, s.dim, mb.minVal, mb.scale)
	}
}

// distNodes computes the traversal distance between two indexed nodes a and b.
// Used during HNSW graph construction and heuristic neighbor pruning.
func (s *vectorStore) distNodes(a, b uint32) float32 {
	if s.quant == QuantSQ8 {
		baseA := int(a) * s.dim
		baseB := int(b) * s.dim
		ma := s.meta[a]
		mb := s.meta[b]
		dotQ := float32(dotSQ8SignedBytes(s.sq8[baseA:baseA+s.dim], s.sq8[baseB:baseB+s.dim]))
		switch s.metric {
		case MetricCosine:
			dot := s.dimF*ma.offset*mb.offset + ma.offset*mb.sumR + mb.offset*ma.sumR + (ma.scale*mb.scale)*dotQ
			d := 1 - dot
			if d < 0 {
				return 0
			}
			return d
		case MetricInnerProduct:
			return -(s.dimF*ma.offset*mb.offset + ma.offset*mb.sumR + mb.offset*ma.sumR + (ma.scale*mb.scale)*dotQ)
		default: // MetricL2 (squared)
			do := ma.offset - mb.offset
			d := s.dimF*do*do + 2*do*(ma.sumR-mb.sumR) + ma.normSqR + mb.normSqR - 2*(ma.scale*mb.scale)*dotQ
			if d < 0 {
				return 0
			}
			return d
		}
	}
	if s.quant == QuantSQ4 {
		baseA := int(a) * s.sq4Stride
		baseB := int(b) * s.sq4Stride
		pa := s.sq4[baseA : baseA+s.sq4Stride]
		pb := s.sq4[baseB : baseB+s.sq4Stride]
		ma := s.sq4Meta[a]
		mb := s.sq4Meta[b]
		switch s.metric {
		case MetricCosine:
			dotQ, sumA, sumB := dotAndSumSQ4(pa, pb, s.dim)
			dot := s.dimF*ma.minVal*mb.minVal +
				ma.minVal*mb.scale*float32(sumB) +
				mb.minVal*ma.scale*float32(sumA) +
				(ma.scale*mb.scale)*float32(dotQ)
			d := 1 - dot
			if d < 0 {
				return 0
			}
			return d
		case MetricInnerProduct:
			dotQ, sumA, sumB := dotAndSumSQ4(pa, pb, s.dim)
			return -(s.dimF*ma.minVal*mb.minVal +
				ma.minVal*mb.scale*float32(sumB) +
				mb.minVal*ma.scale*float32(sumA) +
				(ma.scale*mb.scale)*float32(dotQ))
		default: // MetricL2 (squared)
			return l2SqSQ4Nodes(pa, pb, s.dim, ma.minVal, ma.scale, mb.minVal, mb.scale)
		}
	}
	baseA := int(a) * s.dim
	baseB := int(b) * s.dim
	va := s.f32[baseA : baseA+s.dim]
	vb := s.f32[baseB : baseB+s.dim]
	switch s.metric {
	case MetricCosine:
		d := 1 - DotF32(va, vb)
		if d < 0 {
			return 0
		}
		return d
	case MetricInnerProduct:
		return -DotF32(va, vb)
	default: // MetricL2 (squared)
		return L2SqF32(va, vb)
	}
}

func (s *vectorStore) finalizeDistance(rawDist float32) float32 {
	if s.metric == MetricL2 {
		if rawDist <= 0 {
			return 0
		}
		return float32(math.Sqrt(float64(rawDist)))
	}
	return rawDist
}

func (s *vectorStore) vectorBytes() int64 {
	var total int64
	if s.keepF32 {
		total += int64(len(s.f32)) * 4
	}
	switch s.quant {
	case QuantSQ8:
		total += int64(len(s.sq8))
		total += int64(len(s.meta)) * sq8MetaBytes
	case QuantSQ4:
		total += int64(len(s.sq4))
		total += int64(len(s.sq4Meta)) * sq4MetaBytes
	}
	return total
}

package hnsw

import (
	"fmt"
	"math"
)

// vectorStore holds all indexed vectors in pointer-free contiguous slabs so
// the Go GC performs zero per-vector scanning and graph traversal enjoys
// sequential cache-line locality.
type vectorStore struct {
	dim     int
	dimF    float32
	metric  Metric
	quant   Quantization
	keepF32 bool
	count   int

	f32  []float32 // contiguous [count * dim] when keepF32
	sq8  []byte    // contiguous [count * dim] when quant == QuantSQ8
	meta []sq8Meta // contiguous [count] when quant == QuantSQ8
}

func newVectorStore(dim int, metric Metric, quant Quantization, keepF32 bool, initCap int) (vectorStore, error) {
	s := vectorStore{
		dim:     dim,
		dimF:    float32(dim),
		metric:  metric,
		quant:   quant,
		keepF32: keepF32,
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
	if s.quant == QuantSQ8 {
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
	}
	return nil
}

// appendPrepared appends a vector that has already been validated and
// (for MetricCosine) L2-normalized. Returns its dense nodeID.
func (s *vectorStore) appendPrepared(prepared []float32, sq8Scratch []byte) (uint32, error) {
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
	if s.quant == QuantSQ8 {
		m := quantizeSQ8Signed(prepared, sq8Scratch[:s.dim])
		if s.metric == MetricCosine {
			m = m.normalizeUnit(s.dim)
		}
		s.sq8 = append(s.sq8, sq8Scratch[:s.dim]...)
		s.meta = append(s.meta, m)
	}
	s.count = nextCount
	return id, nil
}

func (s *vectorStore) vecF32(id uint32) []float32 {
	base := int(id) * s.dim
	return s.f32[base : base+s.dim]
}

func (s *vectorStore) vecSQ8(id uint32) []byte {
	base := int(id) * s.dim
	return s.sq8[base : base+s.dim]
}

// searchQuery holds the prepared query representation for a single Search call.
type searchQuery struct {
	f32   []float32 // normalized if MetricCosine
	sq8   []byte    // quantized if QuantSQ8
	meta  sq8Meta
	dimF  float32
	dimOa float32
}

// distQuery computes the traversal distance between query q and node id.
// For MetricL2, this returns squared L2 distance (monotonically equivalent to Euclidean L2).
// Runs with 0 allocs/op.
func (s *vectorStore) distQuery(q *searchQuery, id uint32) float32 {
	if s.quant == QuantSQ8 {
		return s.distQuerySQ8(q, id)
	}
	return s.distQueryF32(q.f32, id)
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
	if s.quant == QuantSQ8 {
		total += int64(len(s.sq8))
		total += int64(len(s.meta)) * sq8MetaBytes
	}
	return total
}

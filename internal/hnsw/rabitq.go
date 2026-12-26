package hnsw

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

// RaBitQ implements Randomized 1-bit Binary Quantization with Asymmetric 4-bit
// Query Dot-Product and Unbiased Distance Correction (Gao & Long, SIGMOD 2024).
//
// Key properties:
//   - Zero-matrix orthogonal rotation: deterministic multi-block FWHT with
//     random sign-flips and bijective cross-block shuffle — strictly orthogonal
//     (R^T R = I), O(D log D) time, and 0 bytes of dense rotation matrix RAM.
//   - Ultra-compact 100% pointer-free (noscan) storage: ceil(D/64)*8 bytes of
//     1-bit codewords + 16 bytes of float32 factors per vector (~208 B at
//     D=1536 vs 6,144 B float32 = 29.5x smaller, vs 1,536 B SQ8 = 7.4x smaller).
//   - Asymmetric 4-bit query dot-product evaluated over 4 bit-planes via NEON
//     hardware AND+OnesCount SIMD (exact bits.OnesCount64 fallback on nosimd).
//   - Zero heap allocations warm on query preparation, distance evaluation, and
//     batch top-K scanning.
const (
	rabitqMagic0  = 'R'
	rabitqMagic1  = 'B'
	rabitqMagic2  = 'Q'
	rabitqMagic3  = '1'
	rabitqVersion = 1
	rabitqHdrLen  = 32 // magic(4) + ver(1) + metric(1) + flags(1) + rsv(1) + dim(4) + words(4) + count(4) + seed(8) + crc(4)

	rabitqFlagHasCentroid = 1 << 0
	rabitqMetaFloats      = 4 // factor, normSq, popcntF, rawNorm (16 B/vec)
)

// ErrRaBitQCorrupt reports a truncated, invalid, or corrupt RaBitQ buffer.
var ErrRaBitQCorrupt = errors.New("hnsw: corrupt RaBitQ store")

// RaBitQStore stores RaBitQ-quantized vectors in 100% pointer-free flat slabs.
type RaBitQStore struct {
	dim      int
	words    int // (dim + 63) / 64
	count    int
	metric   Metric
	seed     uint64
	centroid []float32 // optional length dim (nil == origin-centered)
	codes    []uint64  // count * words (100% noscan)
	meta     []float32 // count * 4: [factor, normSq, popcntF, rawNorm]
	signs1   []float32 // deterministic +/-1 mask (dim)
	signs2   []float32 // deterministic +/-1 mask (dim)
}

// NewRaBitQStore creates an empty RaBitQStore for vectors of dimension dim.
func NewRaBitQStore(dim int, metric Metric, seed uint64, centroid []float32) (*RaBitQStore, error) {
	if dim <= 0 || dim > maxAllowedDim || !metric.Valid() {
		return nil, ErrRaBitQCorrupt
	}
	if seed == 0 {
		seed = DefaultSeed
	}
	var c []float32
	if len(centroid) != 0 {
		if len(centroid) != dim {
			return nil, ErrRaBitQCorrupt
		}
		c = slices.Clone(centroid)
	}
	s := &RaBitQStore{
		dim:      dim,
		words:    (dim + 63) / 64,
		metric:   metric,
		seed:     seed,
		centroid: c,
		signs1:   buildRaBitQSigns(dim, seed^0x517cc1b727220a95),
		signs2:   buildRaBitQSigns(dim, seed^0x6c62272e07bb0142),
	}
	return s, nil
}

// Dim returns the vector dimensionality.
func (s *RaBitQStore) Dim() int { return s.dim }

// Len returns the number of stored quantized vectors.
func (s *RaBitQStore) Len() int { return s.count }

// Words returns the number of uint64 codewords per vector.
func (s *RaBitQStore) Words() int { return s.words }

// BytesPerVector returns the exact quantized payload bytes per vector
// (codewords + 16-byte metadata).
func (s *RaBitQStore) BytesPerVector() int { return s.words*8 + rabitqMetaFloats*4 }

// Reserve pre-allocates flat slab capacity for capVecs vectors.
func (s *RaBitQStore) Reserve(capVecs int) {
	if capVecs <= 0 {
		return
	}
	if cap(s.codes) < capVecs*s.words {
		next := make([]uint64, len(s.codes), capVecs*s.words)
		copy(next, s.codes)
		s.codes = next
	}
	if cap(s.meta) < capVecs*rabitqMetaFloats {
		next := make([]float32, len(s.meta), capVecs*rabitqMetaFloats)
		copy(next, s.meta)
		s.meta = next
	}
}

// RaBitQQuery holds a prepared 4-bit asymmetric query split into 4 bit-planes
// for zero-allocation SIMD scanning against a RaBitQStore.
type RaBitQQuery struct {
	dim      int
	words    int
	normSq   float32 // ||q - c||^2
	rawNorm  float32 // ||q||
	twoLo    float32 // 2 * qLo
	twoDelta float32 // 2 * qDelta
	bias     float32 // qLo*D + qDelta*sum(qInt)
	cDot     float32 // <q - c, c> + ||c||^2 (for IP with centroid)
	rot      []float32
	planes   []uint64 // 4 * words (bit-planes 0..3)
}

// RaBitQScratch holds reusable buffers for zero-alloc encoding.
type RaBitQScratch struct {
	rot []float32
}

// Add quantizes and appends vec using reusable scratch (zero allocs once
// store capacity and scratch are warmed). Returns the assigned vector ID.
func (s *RaBitQStore) Add(vec []float32, scratch *RaBitQScratch) (int, error) {
	if len(vec) != s.dim {
		return -1, ErrRaBitQCorrupt
	}
	if scratch == nil {
		var local RaBitQScratch
		scratch = &local
	}
	if cap(scratch.rot) < s.dim {
		scratch.rot = make([]float32, s.dim)
	}
	rot := scratch.rot[:s.dim]
	var normSq float64
	var rawNormSq float64
	if s.centroid != nil {
		for i := range s.dim {
			v := float64(vec[i])
			rawNormSq += v * v
			d := v - float64(s.centroid[i])
			rot[i] = float32(d)
			normSq += d * d
		}
	} else {
		for i := range s.dim {
			v := float64(vec[i])
			rawNormSq += v * v
			rot[i] = vec[i]
		}
		normSq = rawNormSq
	}

	id := s.count
	cStart := len(s.codes)
	s.codes = slices.Grow(s.codes, s.words)[:cStart+s.words]
	code := s.codes[cStart : cStart+s.words]
	clear(code)

	mStart := len(s.meta)
	s.meta = slices.Grow(s.meta, rabitqMetaFloats)[:mStart+rabitqMetaFloats]
	meta := s.meta[mStart : mStart+rabitqMetaFloats]

	rawNorm := float32(math.Sqrt(rawNormSq))
	if normSq <= 0 || math.IsNaN(normSq) || math.IsInf(normSq, 0) {
		meta[0], meta[1], meta[2], meta[3] = 0, 0, 0, rawNorm
		s.count++
		return id, nil
	}
	norm := math.Sqrt(normSq)
	invNorm := float32(1.0 / norm)
	for i := range s.dim {
		rot[i] *= invNorm
	}

	// Apply strictly orthogonal multi-block FWHT rotation (0 B dense matrix).
	s.rotate(rot)

	invSqrtD := 1.0 / math.Sqrt(float64(s.dim))
	var absSum float64
	pop := 0
	for i := range s.dim {
		v := rot[i]
		if v >= 0 {
			code[i>>6] |= uint64(1) << uint(i&63)
			pop++
			absSum += float64(v)
		} else {
			absSum -= float64(v)
		}
	}
	// <x_bar, rx> = absSum / sqrt(D)
	// factor = norm / (<x_bar, rx> * sqrt(D)) = norm / absSum
	factor := float32(0)
	if absSum > 0 {
		factor = float32(norm / absSum)
	}
	meta[0] = factor
	meta[1] = float32(normSq)
	meta[2] = float32(pop)
	meta[3] = rawNorm
	_ = invSqrtD
	s.count++
	return id, nil
}

// PrepareQueryInto rotates query q and quantizes it into 4 bit-planes inside
// caller-owned dst with zero heap allocations warm.
func (s *RaBitQStore) PrepareQueryInto(dst *RaBitQQuery, q []float32) error {
	if dst == nil || len(q) != s.dim {
		return ErrRaBitQCorrupt
	}
	if cap(dst.rot) < s.dim {
		dst.rot = make([]float32, s.dim)
	}
	rot := dst.rot[:s.dim]
	if cap(dst.planes) < 4*s.words {
		dst.planes = make([]uint64, 4*s.words)
	}
	planes := dst.planes[:4*s.words]
	clear(planes)

	var normSq, rawNormSq float64
	if s.centroid != nil {
		for i := range s.dim {
			v := float64(q[i])
			rawNormSq += v * v
			d := v - float64(s.centroid[i])
			rot[i] = float32(d)
			normSq += d * d
		}
	} else {
		for i := range s.dim {
			v := float64(q[i])
			rawNormSq += v * v
			rot[i] = q[i]
		}
		normSq = rawNormSq
	}

	s.rotate(rot)

	qLo := float64(rot[0])
	qHi := qLo
	for i := 1; i < s.dim; i++ {
		v := float64(rot[i])
		if v < qLo {
			qLo = v
		}
		if v > qHi {
			qHi = v
		}
	}
	span := qHi - qLo
	qDelta := 0.0
	invDelta := 0.0
	if span > 0 && !math.IsNaN(span) && !math.IsInf(span, 0) {
		qDelta = span / 15.0
		invDelta = 15.0 / span
	}
	var sumQ int64
	for i := range s.dim {
		qi := 0
		if invDelta > 0 {
			qf := math.Round((float64(rot[i]) - qLo) * invDelta)
			if qf < 0 {
				qf = 0
			} else if qf > 15 {
				qf = 15
			}
			qi = int(qf)
		}
		sumQ += int64(qi)
		w := i >> 6
		bit := uint64(1) << uint(i&63)
		if qi&1 != 0 {
			planes[w] |= bit
		}
		if qi&2 != 0 {
			planes[s.words+w] |= bit
		}
		if qi&4 != 0 {
			planes[2*s.words+w] |= bit
		}
		if qi&8 != 0 {
			planes[3*s.words+w] |= bit
		}
	}

	dst.dim = s.dim
	dst.words = s.words
	dst.normSq = float32(normSq)
	dst.rawNorm = float32(math.Sqrt(rawNormSq))
	dst.twoLo = float32(2.0 * qLo)
	dst.twoDelta = float32(2.0 * qDelta)
	dst.bias = float32(qLo*float64(s.dim) + qDelta*float64(sumQ))
	dst.rot = rot
	dst.planes = planes
	return nil
}

// Distance computes the unbiased RaBitQ distance estimate between prepared
// query q and stored vector id. Zero allocations.
func (s *RaBitQStore) Distance(q *RaBitQQuery, id int) float32 {
	cOff := id * s.words
	mOff := id * rabitqMetaFloats
	code := s.codes[cOff : cOff+s.words]
	factor := s.meta[mOff]
	normSq := s.meta[mOff+1]
	popF := s.meta[mOff+2]
	rawNorm := s.meta[mOff+3]

	dot4 := rabitqDot4Impl(code, q.planes, s.words)
	estDot := factor * (q.twoLo*popF + q.twoDelta*float32(dot4) - q.bias)

	switch s.metric {
	case MetricL2:
		d2 := normSq + q.normSq - 2.0*estDot
		if d2 < 0 {
			return 0
		}
		return d2
	case MetricCosine:
		denom := rawNorm * q.rawNorm
		if denom <= 0 {
			return 1
		}
		return 1.0 - estDot/denom
	default: // MetricInnerProduct
		return -estDot
	}
}

// BatchDistancesInto computes RaBitQ distances for every stored vector into
// dst (growing only if cap(dst) < s.count). Zero heap allocations warm.
func (s *RaBitQStore) BatchDistancesInto(dst []float32, q *RaBitQQuery) []float32 {
	if cap(dst) < s.count {
		dst = make([]float32, s.count)
	} else {
		dst = dst[:s.count]
	}
	words := s.words
	planes := q.planes
	twoLo := q.twoLo
	twoDelta := q.twoDelta
	bias := q.bias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	codes := s.codes
	meta := s.meta
	count := s.count
	var dot4Buf [4]uint32
	switch s.metric {
	case MetricL2:
		id := 0
		for ; id+4 <= count; id += 4 {
			rabitqFastScan4Impl(codes[id*words:(id+4)*words], planes, words, &dot4Buf)
			for j := range 4 {
				mOff := (id + j) * rabitqMetaFloats
				estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4Buf[j]) - bias)
				d2 := meta[mOff+1] + qNormSq - 2.0*estDot
				if d2 < 0 {
					d2 = 0
				}
				dst[id+j] = d2
			}
		}
		for ; id < count; id++ {
			cOff := id * words
			mOff := id * rabitqMetaFloats
			dot4 := rabitqDot4Impl(codes[cOff:cOff+words], planes, words)
			estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4) - bias)
			d2 := meta[mOff+1] + qNormSq - 2.0*estDot
			if d2 < 0 {
				d2 = 0
			}
			dst[id] = d2
		}
	case MetricCosine:
		id := 0
		for ; id+4 <= count; id += 4 {
			rabitqFastScan4Impl(codes[id*words:(id+4)*words], planes, words, &dot4Buf)
			for j := range 4 {
				mOff := (id + j) * rabitqMetaFloats
				estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4Buf[j]) - bias)
				denom := meta[mOff+3] * qRawNorm
				if denom <= 0 {
					dst[id+j] = 1
				} else {
					dst[id+j] = 1.0 - estDot/denom
				}
			}
		}
		for ; id < count; id++ {
			cOff := id * words
			mOff := id * rabitqMetaFloats
			dot4 := rabitqDot4Impl(codes[cOff:cOff+words], planes, words)
			estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4) - bias)
			denom := meta[mOff+3] * qRawNorm
			if denom <= 0 {
				dst[id] = 1
			} else {
				dst[id] = 1.0 - estDot/denom
			}
		}
	default:
		id := 0
		for ; id+4 <= count; id += 4 {
			rabitqFastScan4Impl(codes[id*words:(id+4)*words], planes, words, &dot4Buf)
			for j := range 4 {
				mOff := (id + j) * rabitqMetaFloats
				estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4Buf[j]) - bias)
				dst[id+j] = -estDot
			}
		}
		for ; id < count; id++ {
			cOff := id * words
			mOff := id * rabitqMetaFloats
			dot4 := rabitqDot4Impl(codes[cOff:cOff+words], planes, words)
			estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4) - bias)
			dst[id] = -estDot
		}
	}
	return dst
}

// TopKInto returns the k smallest-distance vector IDs (ascending distance) in
// dstIDs and dstDists using a simple insertion-maintained slice (ideal for
// small k like 10..100). Zero heap allocations warm.
func (s *RaBitQStore) TopKInto(q *RaBitQQuery, k int, dstIDs []int, dstDists []float32) ([]int, []float32) {
	if k <= 0 || s.count == 0 {
		return dstIDs[:0], dstDists[:0]
	}
	if k > s.count {
		k = s.count
	}
	if cap(dstIDs) < k {
		dstIDs = make([]int, 0, k)
	} else {
		dstIDs = dstIDs[:0]
	}
	if cap(dstDists) < k {
		dstDists = make([]float32, 0, k)
	} else {
		dstDists = dstDists[:0]
	}
	worst := float32(math.Inf(1))
	for id := range s.count {
		d := s.Distance(q, id)
		if d != d {
			continue
		}
		if len(dstDists) == k && d >= worst {
			continue
		}
		// Find insertion point.
		pos := len(dstDists)
		for pos > 0 && d < dstDists[pos-1] {
			pos--
		}
		if len(dstDists) < k {
			dstDists = append(dstDists, 0)
			dstIDs = append(dstIDs, 0)
		}
		copy(dstDists[pos+1:], dstDists[pos:])
		copy(dstIDs[pos+1:], dstIDs[pos:])
		dstDists[pos] = d
		dstIDs[pos] = id
		if len(dstDists) == k {
			worst = dstDists[k-1]
		}
	}
	return dstIDs, dstDists
}

// MarshalAppend serializes s into a fail-closed, CRC32C-protected RBQ1 binary
// buffer. Zero allocations when dst has capacity.
func (s *RaBitQStore) MarshalAppend(dst []byte) []byte {
	var flags uint8
	if s.centroid != nil {
		flags = rabitqFlagHasCentroid
	}
	payloadLen := s.count*s.words*8 + s.count*rabitqMetaFloats*4
	if s.centroid != nil {
		payloadLen += s.dim * 4
	}
	start := len(dst)
	dst = slices.Grow(dst, rabitqHdrLen+payloadLen)[:start+rabitqHdrLen+payloadLen]
	hdr := dst[start : start+rabitqHdrLen]
	hdr[0] = rabitqMagic0
	hdr[1] = rabitqMagic1
	hdr[2] = rabitqMagic2
	hdr[3] = rabitqMagic3
	hdr[4] = rabitqVersion
	hdr[5] = byte(s.metric)
	hdr[6] = flags
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(s.dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(s.words))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(s.count))
	binary.LittleEndian.PutUint64(hdr[20:28], s.seed)
	pos := start + rabitqHdrLen
	if s.centroid != nil {
		for _, v := range s.centroid {
			binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(v))
			pos += 4
		}
	}
	for _, cw := range s.codes {
		binary.LittleEndian.PutUint64(dst[pos:], cw)
		pos += 8
	}
	for _, m := range s.meta {
		binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(m))
		pos += 4
	}
	sum := rabitqCRC32(dst[start+rabitqHdrLen : pos])
	binary.LittleEndian.PutUint32(hdr[28:32], sum)
	return dst
}

// UnmarshalRaBitQ strictly validates and decodes an RBQ1 binary buffer.
func UnmarshalRaBitQ(src []byte) (*RaBitQStore, error) {
	if len(src) < rabitqHdrLen ||
		src[0] != rabitqMagic0 || src[1] != rabitqMagic1 || src[2] != rabitqMagic2 || src[3] != rabitqMagic3 ||
		src[4] != rabitqVersion || src[7] != 0 {
		return nil, ErrRaBitQCorrupt
	}
	metric := Metric(src[5])
	flags := src[6]
	if !metric.Valid() || flags&^rabitqFlagHasCentroid != 0 {
		return nil, ErrRaBitQCorrupt
	}
	dim := int(binary.LittleEndian.Uint32(src[8:12]))
	words := int(binary.LittleEndian.Uint32(src[12:16]))
	count := int(binary.LittleEndian.Uint32(src[16:20]))
	seed := binary.LittleEndian.Uint64(src[20:28])
	wantSum := binary.LittleEndian.Uint32(src[28:32])
	if dim <= 0 || dim > maxAllowedDim || words != (dim+63)/64 || count < 0 || seed == 0 {
		return nil, ErrRaBitQCorrupt
	}
	payloadLen := uint64(count)*uint64(words)*8 + uint64(count)*rabitqMetaFloats*4
	if flags&rabitqFlagHasCentroid != 0 {
		payloadLen += uint64(dim) * 4
	}
	if uint64(len(src)-rabitqHdrLen) != payloadLen {
		return nil, ErrRaBitQCorrupt
	}
	if rabitqCRC32(src[rabitqHdrLen:]) != wantSum {
		return nil, ErrRaBitQCorrupt
	}
	pos := rabitqHdrLen
	var centroid []float32
	if flags&rabitqFlagHasCentroid != 0 {
		centroid = make([]float32, dim)
		for i := range dim {
			centroid[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
			pos += 4
		}
	}
	codes := make([]uint64, count*words)
	for i := range codes {
		codes[i] = binary.LittleEndian.Uint64(src[pos:])
		pos += 8
	}
	meta := make([]float32, count*rabitqMetaFloats)
	for i := range meta {
		meta[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
		pos += 4
	}
	return &RaBitQStore{
		dim:      dim,
		words:    words,
		count:    count,
		metric:   metric,
		seed:     seed,
		centroid: centroid,
		codes:    codes,
		meta:     meta,
		signs1:   buildRaBitQSigns(dim, seed^0x517cc1b727220a95),
		signs2:   buildRaBitQSigns(dim, seed^0x6c62272e07bb0142),
	}, nil
}

var rabitqCastagnoli = crc32c.Table

func rabitqCRC32(b []byte) uint32 {
	return crc32.Checksum(b, rabitqCastagnoli)
}

// rotate applies a strictly orthogonal, matrix-free 2-round randomized
// multi-block FWHT: S2 * FWHT * Reverse * S1 * FWHT.
// Because diagonal +/-1, normalized FWHT blocks, and reversal are all
// orthogonal, their composition satisfies R^T R = I exactly for every dim >= 1.
func (s *RaBitQStore) rotate(v []float32) {
	n := len(v)
	for i := range n {
		v[i] *= s.signs1[i]
	}
	fwhtBlocks(v)
	// Bijective reversal/swap across block boundaries mixes every coordinate
	// between maximal power-of-two blocks (e.g. 1024 <-> 512 for D=1536).
	for i, j := 0, n-1; i < j; i, j = i+1, j-1 {
		v[i], v[j] = v[j], v[i]
	}
	for i := range n {
		v[i] *= s.signs2[i]
	}
	fwhtBlocks(v)
}

// fwhtBlocks partitions v into maximal power-of-two blocks and applies a
// normalized Fast Walsh-Hadamard Transform in place on each block.
func fwhtBlocks(v []float32) {
	off := 0
	rem := len(v)
	for rem > 0 {
		b := 1 << (bits.Len(uint(rem)) - 1)
		if b >= 2 {
			fwhtInPlace(v[off : off+b])
		}
		off += b
		rem -= b
	}
}

func fwhtInPlace(v []float32) {
	n := len(v)
	for step := 1; step < n; step <<= 1 {
		for i := 0; i < n; i += step << 1 {
			for j := i; j < i+step; j++ {
				a := v[j]
				b := v[j+step]
				v[j] = a + b
				v[j+step] = a - b
			}
		}
	}
	inv := float32(1.0 / math.Sqrt(float64(n)))
	for i := range n {
		v[i] *= inv
	}
}

func buildRaBitQSigns(dim int, seed uint64) []float32 {
	out := make([]float32, dim)
	x := seed
	for i := range dim {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		if z&1 != 0 {
			out[i] = -1
		} else {
			out[i] = 1
		}
	}
	return out
}

func rabitqDot4Scalar(code, planes []uint64, words int) uint32 {
	var s0, s1, s2, s3 int
	p0 := planes[0:words]
	p1 := planes[words : 2*words]
	p2 := planes[2*words : 3*words]
	p3 := planes[3*words : 4*words]
	for w := range words {
		c := code[w]
		s0 += bits.OnesCount64(c & p0[w])
		s1 += bits.OnesCount64(c & p1[w])
		s2 += bits.OnesCount64(c & p2[w])
		s3 += bits.OnesCount64(c & p3[w])
	}
	return uint32(s0 + (s1 << 1) + (s2 << 2) + (s3 << 3))
}

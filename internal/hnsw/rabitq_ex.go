package hnsw

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
)

// RaBitQExStore implements Extended RaBitQ (SIGMOD 2025): 2-bit and 4-bit
// multi-bit residual quantization packed into 100% pointer-free (noscan)
// 16-vector transposed FastScan blocks scored via 4-bit LUT SIMD
// (NEON TBL.16B on arm64, AVX2 VPSHUFB on amd64).
//
// Layout per 16-vector block (blockIdx = id >> 4, lane = id & 15):
//   - B=4 (4 bits/dim = 0.5 B/dim = ~8x smaller than float32):
//     paddedDim = roundUp(dim, 2), byteGroups = paddedDim / 2.
//     Byte blk[g*16 + lane] holds dim (2g) in low nibble and dim (2g+1) in high nibble.
//     Each nibble q in [0..15] maps symmetrically to signed integer c = 2*q - 15.
//   - B=2 (2 bits/dim = 0.25 B/dim = ~16x smaller than float32):
//     paddedDim = roundUp(dim, 4), byteGroups = paddedDim / 4.
//     Byte blk[g*16 + lane] holds dims (4g, 4g+1) as (q0 + 4*q1) in low nibble
//     and dims (4g+2, 4g+3) as (q2 + 4*q3) in high nibble.
//     Each 2-bit code q in [0..3] maps symmetrically to signed integer c = 2*q - 3.
//
// Per-vector metadata is 3 float32 scalars (12 B/vec): [factor, normSq, rawNorm].
const (
	rabitqExMagic0 = 'R'
	rabitqExMagic1 = 'B'
	rabitqExMagic2 = 'Q'
	rabitqExMagic3 = '2'
	rabitqExVer    = 1
	rabitqExHdrLen = 36 // magic(4)+ver(1)+metric(1)+bits(1)+flags(1)+dim(4)+byteGroups(4)+count(4)+seed(8)+rsv(4)+crc(4)

	rabitqExFlagHasCentroid = 1 << 0
	rabitqExMetaFloats      = 3 // factor, normSq, rawNorm (12 B/vec)
	rabitqExBlockVecs       = 16
)

// ErrRaBitQExCorrupt reports a truncated, invalid, or corrupt RBQ2 buffer.
var ErrRaBitQExCorrupt = errors.New("hnsw: corrupt RaBitQ-ex store")

// RaBitQExStore stores 2-bit or 4-bit RaBitQ-ex quantized vectors in 100%
// pointer-free flat slabs grouped into 16-vector FastScan blocks.
type RaBitQExStore struct {
	dim        int
	paddedDim  int
	bits       int // 2 or 4
	byteGroups int // bytes per vector (paddedDim/4 for B=2, paddedDim/2 for B=4)
	count      int
	metric     Metric
	seed       uint64
	centroid   []float32 // optional length dim (nil == origin-centered)
	blocks     []uint8   // numBlocks * byteGroups * 16 (100% noscan)
	meta       []float32 // count * 3: [factor, normSq, rawNorm] (100% noscan)
	signs1     []float32 // deterministic +/-1 mask (dim)
	signs2     []float32 // deterministic +/-1 mask (dim)
}

// RaBitQExScratch holds reusable buffers for zero-alloc RaBitQ-ex encoding.
type RaBitQExScratch struct {
	rot   []float32
	codes []uint8
	bestC []uint8
}

// RaBitQExQuery holds a prepared 8-bit LUT query for zero-alloc 16-vector
// FastScan scoring against a RaBitQExStore.
type RaBitQExQuery struct {
	dim        int
	bits       int
	byteGroups int
	numTables  int // 2 * byteGroups (one 16-byte LUT per nibble)
	normSq     float32
	rawNorm    float32
	lutDelta   float32
	lutBias    float32 // numTables * lutMin
	rot        []float32
	lut        []uint8 // numTables * 16 bytes (100% noscan)
	scanOut    [16]uint32
}

func rabitqExGeometry(dim, bitsPerDim int) (paddedDim, byteGroups int, ok bool) {
	if dim <= 0 || dim > maxAllowedDim {
		return 0, 0, false
	}
	switch bitsPerDim {
	case 2:
		paddedDim = (dim + 3) &^ 3
		return paddedDim, paddedDim / 4, true
	case 4:
		paddedDim = (dim + 1) &^ 1
		return paddedDim, paddedDim / 2, true
	default:
		return 0, 0, false
	}
}

// NewRaBitQExStore creates an empty 2-bit or 4-bit RaBitQ-ex store.
func NewRaBitQExStore(dim, bitsPerDim int, metric Metric, seed uint64, centroid []float32) (*RaBitQExStore, error) {
	paddedDim, byteGroups, ok := rabitqExGeometry(dim, bitsPerDim)
	if !ok || !metric.Valid() {
		return nil, ErrRaBitQExCorrupt
	}
	if seed == 0 {
		seed = DefaultSeed
	}
	var c []float32
	if len(centroid) != 0 {
		if len(centroid) != dim {
			return nil, ErrRaBitQExCorrupt
		}
		c = slices.Clone(centroid)
	}
	return &RaBitQExStore{
		dim:        dim,
		paddedDim:  paddedDim,
		bits:       bitsPerDim,
		byteGroups: byteGroups,
		metric:     metric,
		seed:       seed,
		centroid:   c,
		signs1:     buildRaBitQSigns(dim, seed^0x517cc1b727220a95),
		signs2:     buildRaBitQSigns(dim, seed^0x6c62272e07bb0142),
	}, nil
}

// Dim returns the vector dimensionality.
func (s *RaBitQExStore) Dim() int { return s.dim }

// Bits returns the quantization bit width (2 or 4).
func (s *RaBitQExStore) Bits() int { return s.bits }

// Len returns the number of stored quantized vectors.
func (s *RaBitQExStore) Len() int { return s.count }

// ByteGroups returns the number of packed bytes per vector.
func (s *RaBitQExStore) ByteGroups() int { return s.byteGroups }

// BytesPerVector returns the payload bytes per vector (packed code + 12B meta).
func (s *RaBitQExStore) BytesPerVector() int {
	return s.byteGroups + rabitqExMetaFloats*4
}

// BlockBytes returns the exact byte length of one 16-vector FastScan block.
func (s *RaBitQExStore) BlockBytes() int {
	return s.byteGroups * rabitqExBlockVecs
}

// Reserve pre-allocates flat slab capacity for capVecs vectors.
func (s *RaBitQExStore) Reserve(capVecs int) {
	if capVecs <= 0 {
		return
	}
	wantBlocks := (capVecs + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	wantBytes := wantBlocks * s.byteGroups * rabitqExBlockVecs
	if cap(s.blocks) < wantBytes {
		next := make([]uint8, len(s.blocks), wantBytes)
		copy(next, s.blocks)
		s.blocks = next
	}
	if cap(s.meta) < capVecs*rabitqExMetaFloats {
		next := make([]float32, len(s.meta), capVecs*rabitqExMetaFloats)
		copy(next, s.meta)
		s.meta = next
	}
}

// Add quantizes and packs vec into its 16-vector FastScan block using reusable
// scratch (zero heap allocations once store capacity and scratch are warmed).
func (s *RaBitQExStore) Add(vec []float32, scratch *RaBitQExScratch) (int, error) {
	if len(vec) != s.dim {
		return -1, ErrRaBitQExCorrupt
	}
	if scratch == nil {
		var local RaBitQExScratch
		scratch = &local
	}
	if cap(scratch.rot) < s.dim {
		scratch.rot = make([]float32, s.dim)
	}
	if cap(scratch.codes) < s.paddedDim {
		scratch.codes = make([]uint8, s.paddedDim)
		scratch.bestC = make([]uint8, s.paddedDim)
	}
	rot := scratch.rot[:s.dim]
	codes := scratch.codes[:s.paddedDim]
	bestC := scratch.bestC[:s.paddedDim]

	var normSq, rawNormSq float64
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
	blockIdx := id >> 4
	lane := id & 15
	blkSize := s.byteGroups * rabitqExBlockVecs
	needBytes := (blockIdx + 1) * blkSize
	if len(s.blocks) < needBytes {
		grow := needBytes - len(s.blocks)
		prevLen := len(s.blocks)
		s.blocks = slices.Grow(s.blocks, grow)[:needBytes]
		clear(s.blocks[prevLen:needBytes])
	}
	mStart := len(s.meta)
	s.meta = slices.Grow(s.meta, rabitqExMetaFloats)[:mStart+rabitqExMetaFloats]
	meta := s.meta[mStart : mStart+rabitqExMetaFloats]

	rawNorm := float32(math.Sqrt(rawNormSq))
	if normSq <= 0 || !isFiniteF64(normSq) {
		// Neutral zero-factor entry; code bytes remain zero (already cleared).
		meta[0], meta[1], meta[2] = 0, 0, rawNorm
		s.count++
		return id, nil
	}

	norm := math.Sqrt(normSq)
	invNorm := float32(1.0 / norm)
	for i := range s.dim {
		rot[i] *= invNorm
	}
	rotateWithSigns(rot, s.signs1, s.signs2)

	// Optimal 1D scale search maximizing cosine(o', c(t)) per SIGMOD 2025 RaBitQ-ex.
	// Coordinates of rotated unit vector follow ~N(0, 1/D).
	var maxAbs float64
	for _, v := range rot {
		av := math.Abs(float64(v))
		if av > maxAbs {
			maxAbs = av
		}
	}
	halfLevels := 1 << (s.bits - 1) // 2 for B=2, 8 for B=4
	maxCode := float64((uint(1) << uint(s.bits)) - 1)
	std := 1.0 / math.Sqrt(float64(s.dim))

	// Grid covers both isotropic Gaussian optimum and heavy-tailed coordinates.
	tLo := 0.35 / std
	tHi := (float64(halfLevels) + 0.5) / maxAbs
	if tHi < tLo {
		tHi = tLo * 1.5
	}
	if s.bits == 2 {
		tLo = 0.5 / std
		if tHi > 2.2/std {
			tHi = 2.2 / std
		}
		if tHi < tLo {
			tHi = tLo + 0.5/std
		}
	}

	clear(bestC[:s.dim])
	if std <= 0 || !isFiniteF64(std) {
		tLo, tHi = 0, 0
	}
	const steps = 12
	bestCos := -1.0
	bestIP := 0.0
	for step := range steps {
		frac := float64(step) / float64(steps-1)
		t := tLo + frac*(tHi-tLo)
		var ip, cNormSq float64
		for d := range s.dim {
			v := float64(rot[d])
			av := math.Abs(v)
			mag := int(math.Floor(av * t))
			if mag >= halfLevels {
				mag = halfLevels - 1
			}
			var q uint8
			if v >= 0 {
				q = uint8(halfLevels + mag)
			} else {
				q = uint8(halfLevels - 1 - mag)
			}
			codes[d] = q
			c := 2.0*float64(q) - maxCode
			ip += v * c
			cNormSq += c * c
		}
		if cNormSq > 0 {
			cos := ip / math.Sqrt(cNormSq)
			if cos > bestCos {
				bestCos = cos
				bestIP = ip
				copy(bestC[:s.dim], codes[:s.dim])
			}
		}
	}

	// Neutral padding coordinates for paddedDim > dim (query LUT pads with 0).
	neutral := uint8(halfLevels)
	for d := s.dim; d < s.paddedDim; d++ {
		bestC[d] = neutral
	}

	// Pack into 16-vector transposed FastScan block.
	blk := s.blocks[blockIdx*blkSize : (blockIdx+1)*blkSize]
	if s.bits == 4 {
		for g := range s.byteGroups {
			lo := bestC[2*g] & 0x0f
			hi := bestC[2*g+1] & 0x0f
			blk[g*16+lane] = lo | (hi << 4)
		}
	} else { // B == 2
		for g := range s.byteGroups {
			d0 := bestC[4*g] & 0x03
			d1 := bestC[4*g+1] & 0x03
			d2 := bestC[4*g+2] & 0x03
			d3 := bestC[4*g+3] & 0x03
			lo := d0 | (d1 << 2)
			hi := d2 | (d3 << 2)
			blk[g*16+lane] = lo | (hi << 4)
		}
	}

	// Unbiased minimum-variance estimator: factor = ||r|| / <o', c>.
	factor := float32(0)
	if bestIP > 0 {
		factor = float32(norm / bestIP)
	}
	meta[0] = factor
	meta[1] = float32(normSq)
	meta[2] = rawNorm
	s.count++
	return id, nil
}

// PrepareQueryInto rotates query q and builds the 16-entry uint8 FastScan LUT
// per nibble inside caller-owned dst with zero heap allocations warm.
func (s *RaBitQExStore) PrepareQueryInto(dst *RaBitQExQuery, q []float32) error {
	return dst.prepare(q, s.dim, s.bits, s.byteGroups, s.centroid, s.signs1, s.signs2)
}

// prepare only needs the quantizer geometry and rotation. A mapped Vamana
// graph can build the same tables without materializing a RaBitQExStore.
func (dst *RaBitQExQuery) prepare(q []float32, dim, bits, byteGroups int, centroid, signs1, signs2 []float32) error {
	if dst == nil || len(q) != dim {
		return ErrRaBitQExCorrupt
	}
	if cap(dst.rot) < dim {
		dst.rot = make([]float32, dim)
	}
	rot := dst.rot[:dim]
	numTables := 2 * byteGroups
	needLUT := numTables * 16
	if cap(dst.lut) < needLUT {
		dst.lut = make([]uint8, needLUT)
	}
	lut := dst.lut[:needLUT]

	var normSq, rawNormSq float64
	if len(centroid) != 0 {
		for i := range dim {
			v := float64(q[i])
			rawNormSq += v * v
			d := v - float64(centroid[i])
			rot[i] = float32(d)
			normSq += d * d
		}
	} else {
		for i := range dim {
			v := float64(q[i])
			rawNormSq += v * v
			rot[i] = q[i]
		}
		normSq = rawNormSq
	}
	rotateWithSigns(rot, signs1, signs2)

	var lutMin, lutDelta float64
	if bits == 4 {
		var maxAbs float64
		for d := range dim {
			av := math.Abs(float64(rot[d]))
			if av > maxAbs {
				maxAbs = av
			}
		}
		bound := maxAbs * 15.0
		lutMin = -bound
		invDelta := 0.0
		if bound > 0 && isFiniteF64(bound) {
			lutDelta = (2.0 * bound) / 255.0
			invDelta = 255.0 / (2.0 * bound)
		}
		for d := range numTables {
			qv := paddedQueryValue(rot, d)
			tab := lut[d*16 : d*16+16]
			for v := range 16 {
				c := float64(2*v - 15)
				u := 0.0
				if invDelta > 0 {
					u = math.Round((qv*c - lutMin) * invDelta)
					if u < 0 {
						u = 0
					} else if u > 255 {
						u = 255
					}
				}
				tab[v] = uint8(u)
			}
		}
	} else { // B == 2
		var maxPair float64
		for g := range numTables {
			p := (math.Abs(paddedQueryValue(rot, 2*g)) + math.Abs(paddedQueryValue(rot, 2*g+1))) * 3.0
			if p > maxPair {
				maxPair = p
			}
		}
		lutMin = -maxPair
		invDelta := 0.0
		if maxPair > 0 && isFiniteF64(maxPair) {
			lutDelta = (2.0 * maxPair) / 255.0
			invDelta = 255.0 / (2.0 * maxPair)
		}
		for g := range numTables {
			q0 := paddedQueryValue(rot, 2*g)
			q1 := paddedQueryValue(rot, 2*g+1)
			tab := lut[g*16 : g*16+16]
			for q1i := range 4 {
				c1 := float64(2*q1i - 3)
				for q0i := range 4 {
					c0 := float64(2*q0i - 3)
					u := 0.0
					if invDelta > 0 {
						u = math.Round((q0*c0 + q1*c1 - lutMin) * invDelta)
						if u < 0 {
							u = 0
						} else if u > 255 {
							u = 255
						}
					}
					tab[q0i|(q1i<<2)] = uint8(u)
				}
			}
		}
	}

	dst.dim = dim
	dst.bits = bits
	dst.byteGroups = byteGroups
	dst.numTables = numTables
	dst.normSq = float32(normSq)
	dst.rawNorm = float32(math.Sqrt(rawNormSq))
	dst.lutDelta = float32(lutDelta)
	dst.lutBias = float32(float64(numTables) * lutMin)
	dst.rot = rot
	dst.lut = lut
	return nil
}

func paddedQueryValue(rot []float32, d int) float64 {
	if d < len(rot) {
		return float64(rot[d])
	}
	return 0
}

// BatchDistancesInto scores every stored vector via 16-vector LUT FastScan
// into dst. Zero heap allocations warm.
func (s *RaBitQExStore) BatchDistancesInto(dst []float32, q *RaBitQExQuery) []float32 {
	if cap(dst) < s.count {
		dst = make([]float32, s.count)
	} else {
		dst = dst[:s.count]
	}
	if s.count == 0 {
		return dst
	}
	byteGroups := s.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	numBlocks := (s.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	meta := s.meta
	blocks := s.blocks
	out := &q.scanOut

	switch s.metric {
	case MetricL2:
		for bi := range numBlocks {
			blk := blocks[:blkSize]
			blocks = blocks[blkSize:]
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			baseID := bi * rabitqExBlockVecs
			limit := min(rabitqExBlockVecs, s.count-baseID)
			for lane := range limit {
				id := baseID + lane
				mOff := id * rabitqExMetaFloats
				estDot := meta[mOff] * (lutDelta*float32(out[lane]) + lutBias)
				d2 := meta[mOff+1] + qNormSq - 2.0*estDot
				if d2 < 0 {
					d2 = 0
				}
				dst[id] = d2
			}
		}
	case MetricCosine:
		for bi := range numBlocks {
			blk := blocks[:blkSize]
			blocks = blocks[blkSize:]
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			baseID := bi * rabitqExBlockVecs
			limit := min(rabitqExBlockVecs, s.count-baseID)
			for lane := range limit {
				id := baseID + lane
				mOff := id * rabitqExMetaFloats
				estDot := meta[mOff] * (lutDelta*float32(out[lane]) + lutBias)
				denom := meta[mOff+2] * qRawNorm
				if denom <= 0 {
					dst[id] = 1
				} else {
					dst[id] = 1.0 - estDot/denom
				}
			}
		}
	default:
		for bi := range numBlocks {
			blk := blocks[:blkSize]
			blocks = blocks[blkSize:]
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			baseID := bi * rabitqExBlockVecs
			limit := min(rabitqExBlockVecs, s.count-baseID)
			for lane := range limit {
				id := baseID + lane
				mOff := id * rabitqExMetaFloats
				estDot := meta[mOff] * (lutDelta*float32(out[lane]) + lutBias)
				dst[id] = -estDot
			}
		}
	}
	return dst
}

// TopKInto returns the k smallest-distance vector IDs (ascending distance) via
// 16-vector LUT FastScan with zero heap allocations warm.
func (s *RaBitQExStore) TopKInto(q *RaBitQExQuery, k int, dstIDs []int, dstDists []float32) ([]int, []float32) {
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
	byteGroups := s.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	numBlocks := (s.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	meta := s.meta
	blocks := s.blocks
	out := &q.scanOut
	worst := float32(math.Inf(1))

	for bi := range numBlocks {
		blk := blocks[bi*blkSize : (bi+1)*blkSize]
		rabitqLUTScan16Impl(blk, lut, byteGroups, out)
		baseID := bi * rabitqExBlockVecs
		limit := min(rabitqExBlockVecs, s.count-baseID)
		for lane := range limit {
			id := baseID + lane
			mOff := id * rabitqExMetaFloats
			estDot := meta[mOff] * (lutDelta*float32(out[lane]) + lutBias)
			var d float32
			switch s.metric {
			case MetricL2:
				d = meta[mOff+1] + qNormSq - 2.0*estDot
				if d < 0 {
					d = 0
				}
			case MetricCosine:
				denom := meta[mOff+2] * qRawNorm
				if denom <= 0 {
					d = 1
				} else {
					d = 1.0 - estDot/denom
				}
			default:
				d = -estDot
			}
			if d != d {
				continue
			}
			if len(dstDists) == k && d >= worst {
				continue
			}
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
	}
	return dstIDs, dstDists
}

// MarshalAppend serializes s into a fail-closed, CRC32C-checked RBQ2 buffer.
func (s *RaBitQExStore) MarshalAppend(dst []byte) []byte {
	var flags uint8
	if s.centroid != nil {
		flags = rabitqExFlagHasCentroid
	}
	numBlocks := (s.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	blkBytes := numBlocks * s.byteGroups * rabitqExBlockVecs
	payloadLen := blkBytes + s.count*rabitqExMetaFloats*4
	if s.centroid != nil {
		payloadLen += s.dim * 4
	}
	start := len(dst)
	dst = slices.Grow(dst, rabitqExHdrLen+payloadLen)[:start+rabitqExHdrLen+payloadLen]
	hdr := dst[start : start+rabitqExHdrLen]
	hdr[0] = rabitqExMagic0
	hdr[1] = rabitqExMagic1
	hdr[2] = rabitqExMagic2
	hdr[3] = rabitqExMagic3
	hdr[4] = rabitqExVer
	hdr[5] = byte(s.metric)
	hdr[6] = byte(s.bits)
	hdr[7] = flags
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(s.dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(s.byteGroups))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(s.count))
	binary.LittleEndian.PutUint64(hdr[20:28], s.seed)
	binary.LittleEndian.PutUint32(hdr[28:32], 0)
	pos := start + rabitqExHdrLen
	if s.centroid != nil {
		for _, v := range s.centroid {
			binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(v))
			pos += 4
		}
	}
	pos += copy(dst[pos:], s.blocks[:blkBytes])
	for _, m := range s.meta[:s.count*rabitqExMetaFloats] {
		binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(m))
		pos += 4
	}
	binary.LittleEndian.PutUint32(hdr[32:36], rabitqCRC32(dst[start+rabitqExHdrLen:pos]))
	return dst
}

// UnmarshalRaBitQEx strictly validates and decodes an RBQ2 binary buffer.
func UnmarshalRaBitQEx(src []byte) (*RaBitQExStore, error) {
	if len(src) < rabitqExHdrLen ||
		src[0] != rabitqExMagic0 || src[1] != rabitqExMagic1 || src[2] != rabitqExMagic2 || src[3] != rabitqExMagic3 ||
		src[4] != rabitqExVer || binary.LittleEndian.Uint32(src[28:32]) != 0 {
		return nil, ErrRaBitQExCorrupt
	}
	metric := Metric(src[5])
	bitsPerDim := int(src[6])
	flags := src[7]
	if !metric.Valid() || flags&^rabitqExFlagHasCentroid != 0 {
		return nil, ErrRaBitQExCorrupt
	}
	dim := int(binary.LittleEndian.Uint32(src[8:12]))
	byteGroups := int(binary.LittleEndian.Uint32(src[12:16]))
	count := int(binary.LittleEndian.Uint32(src[16:20]))
	seed := binary.LittleEndian.Uint64(src[20:28])
	wantSum := binary.LittleEndian.Uint32(src[32:36])
	paddedDim, wantGroups, ok := rabitqExGeometry(dim, bitsPerDim)
	if !ok || byteGroups != wantGroups || count < 0 || seed == 0 {
		return nil, ErrRaBitQExCorrupt
	}
	numBlocks := (uint64(count) + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	blkBytes := numBlocks * uint64(byteGroups) * rabitqExBlockVecs
	payloadLen := blkBytes + uint64(count)*rabitqExMetaFloats*4
	if flags&rabitqExFlagHasCentroid != 0 {
		payloadLen += uint64(dim) * 4
	}
	if uint64(len(src)-rabitqExHdrLen) != payloadLen {
		return nil, ErrRaBitQExCorrupt
	}
	if rabitqCRC32(src[rabitqExHdrLen:]) != wantSum {
		return nil, ErrRaBitQExCorrupt
	}
	pos := rabitqExHdrLen
	var centroid []float32
	if flags&rabitqExFlagHasCentroid != 0 {
		centroid = make([]float32, dim)
		for i := range dim {
			centroid[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
			pos += 4
		}
	}
	blocks := make([]uint8, blkBytes)
	pos += copy(blocks, src[pos:pos+int(blkBytes)])
	meta := make([]float32, count*rabitqExMetaFloats)
	for i := range meta {
		meta[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
		pos += 4
	}
	return &RaBitQExStore{
		dim:        dim,
		paddedDim:  paddedDim,
		bits:       bitsPerDim,
		byteGroups: byteGroups,
		count:      count,
		metric:     metric,
		seed:       seed,
		centroid:   centroid,
		blocks:     blocks,
		meta:       meta,
		signs1:     buildRaBitQSigns(dim, seed^0x517cc1b727220a95),
		signs2:     buildRaBitQSigns(dim, seed^0x6c62272e07bb0142),
	}, nil
}

// rabitqLUTScan16Scalar is the exact reference implementation of 16-vector
// 4-bit LUT FastScan over byteGroups packed bytes per vector.
func rabitqLUTScan16Scalar(blk, lut []byte, byteGroups int, out *[16]uint32) {
	*out = [16]uint32{}
	if byteGroups <= 0 || len(blk) < byteGroups*16 || len(lut) < byteGroups*32 {
		return
	}
	for g := range byteGroups {
		src := blk[g*16 : g*16+16]
		tabLo := lut[g*32 : g*32+16]
		tabHi := lut[g*32+16 : g*32+32]
		for lane := range 16 {
			b := src[lane]
			out[lane] += uint32(tabLo[b&0x0f]) + uint32(tabHi[b>>4])
		}
	}
}

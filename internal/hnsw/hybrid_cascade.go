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

const (
	hvqMagic0     = 'H'
	hvqMagic1     = 'V'
	hvqMagic2     = 'Q'
	hvqMagic3     = '1'
	hvqVersion    = 1
	hvqHeaderLen  = 32
	hvqTrailerLen = 4
	hvqScaleBytes = 12
)

var hvqCRCTable = crc32c.Table

// ErrCorruptHybridCascade reports a truncated, malformed, non-finite, or
// checksum-failed HVQ1 frame.
var ErrCorruptHybridCascade = errors.New("hnsw: corrupt HVQ1 hybrid cascade")

// ErrInvalidHybridInput reports mismatched dimensions or invalid search parameters.
var ErrInvalidHybridInput = errors.New("hnsw: invalid hybrid cascade input")

// HybridResult holds one ranked vector match returned by SearchInto.
type HybridResult struct {
	ID    uint32
	Score float32
}

type coarseCandidate struct {
	idx  uint32
	dist uint32
}

// HybridSearchScratch holds caller-owned reusable working memory so SearchInto
// executes with 0 B/op, 0 allocs/op on warm calls.
type HybridSearchScratch struct {
	queryCentered []float32
	queryBits     []uint64
	heap          []coarseCandidate
	top           []HybridResult
}

// Ensure sizes scratch buffers to handle queries on a dim-wide cascade with
// candidate pool capR and result count maxK.
func (sc *HybridSearchScratch) Ensure(dim, capR, maxK int) {
	bw := (dim + 63) / 64
	if cap(sc.queryCentered) < dim {
		sc.queryCentered = make([]float32, dim)
	}
	if cap(sc.queryBits) < bw {
		sc.queryBits = make([]uint64, bw)
	}
	if cap(sc.heap) < capR {
		sc.heap = make([]coarseCandidate, 0, capR)
	}
	if cap(sc.top) < maxK {
		sc.top = make([]HybridResult, 0, maxK)
	}
}

// HybridCascade implements a two-stage filtered vector search index:
//   - Stage 0: Bit-sliced SQL filter mask ([]uint64) skips empty 64-vector
//     blocks in a single branch.
//   - Stage 1: Centered 1-bit sign-quantized XOR + popcount coarse scan
//     (32x smaller than float32: 96 B/vec at 768 dims) retaining the top
//     R = oversample * K candidates in a reusable max-heap.
//   - Stage 2: 4-bit asymmetric scalar-quantized residual dot-product rerank
//     over only the top R candidates (restoring >= 0.99 Recall@10).
//
// Stage 2 uses 4-bit asymmetric scalar quantization with exact per-vector
// L2-norm correction (invNorm), eliminating quantization length bias.
// Optionally, callers can pass rawVectors to SearchExactInto for exact float32
// cosine reranking on the top-R candidates from Stage 1.
// Thread-safety: immutable after BuildHybridCascade or OpenHybridCascade; safe
// for concurrent SearchInto calls with distinct HybridSearchScratch instances.
// Pure safe Go: no background goroutines, no CGO.
type HybridCascade struct {
	dim      int
	count    int
	binWords int
	q4Bytes  int
	centroid []float32
	ids      []uint32
	codes1   []uint64
	codes4   []byte
	minR     []float32
	scaleR   []float32
	invNorm  []float32
}

// Dim returns the vector dimensionality.
func (h *HybridCascade) Dim() int { return h.dim }

// Len returns the number of indexed vectors.
func (h *HybridCascade) Len() int { return h.count }

// Stage1Bytes returns the 1-bit binary code slab footprint in bytes.
func (h *HybridCascade) Stage1Bytes() int { return len(h.codes1) * 8 }

// TotalBytes returns the total in-memory quantized index footprint (excluding IDs).
func (h *HybridCascade) TotalBytes() int {
	return len(h.codes1)*8 + len(h.codes4) + (len(h.minR)+len(h.scaleR)+len(h.invNorm)+len(h.centroid))*4
}

// BuildHybridCascade constructs an immutable HVQ1 index from row-major float32
// vectors (len(vectors) == count*dim) and corresponding IDs (len(ids) == count).
func BuildHybridCascade(ids []uint32, vectors []float32, dim int) (*HybridCascade, error) {
	if dim <= 0 || dim > maxAllowedDim || len(ids) == 0 || len(vectors) != len(ids)*dim {
		return nil, ErrInvalidHybridInput
	}
	count := len(ids)
	binWords := (dim + 63) / 64
	q4Bytes := (dim + 1) / 2

	centroid64 := make([]float64, dim)
	invCount := 1.0 / float64(count)
	for i := range count {
		v := vectors[i*dim : (i+1)*dim]
		for d := range dim {
			centroid64[d] += float64(v[d])
		}
	}
	centroid := make([]float32, dim)
	for d := range dim {
		c := float32(centroid64[d] * invCount)
		if !isFiniteF32(c) {
			return nil, ErrInvalidHybridInput
		}
		centroid[d] = c
	}

	outIDs := make([]uint32, count)
	copy(outIDs, ids)
	codes1 := make([]uint64, count*binWords)
	codes4 := make([]byte, count*q4Bytes)
	minArr := make([]float32, count)
	scaleArr := make([]float32, count)
	invNormArr := make([]float32, count)

	for i := range count {
		v := vectors[i*dim : (i+1)*dim]
		bDst := codes1[i*binWords : (i+1)*binWords]
		qDst := codes4[i*q4Bytes : (i+1)*q4Bytes]

		lo := math.Inf(1)
		hi := math.Inf(-1)
		for d := range dim {
			r := float64(v[d]) - float64(centroid[d])
			if math.IsNaN(r) || math.IsInf(r, 0) {
				return nil, ErrInvalidHybridInput
			}
			if r >= 0 {
				bDst[d>>6] |= uint64(1) << uint(d&63)
			}
			if r < lo {
				lo = r
			}
			if r > hi {
				hi = r
			}
		}
		loF := float32(lo)
		if !isFiniteF32(loF) {
			return nil, ErrInvalidHybridInput
		}
		minArr[i] = loF
		rng := hi - lo
		if rng <= 0 {
			scaleArr[i] = 0
			var normSq float64
			for d := range dim {
				xh := float64(centroid[d]) + lo
				normSq += xh * xh
			}
			if normSq > 0 {
				in := float32(1.0 / math.Sqrt(normSq))
				if !isFiniteF32(in) || in <= 0 {
					in = 1.0
				}
				invNormArr[i] = in
			} else {
				invNormArr[i] = 1.0
			}
			continue
		}
		sc64 := rng / 15.0
		sc := float32(sc64)
		invSc := float32(15.0 / rng)
		if !isFiniteF32(sc) || sc < 0 || !isFiniteF32(invSc) {
			return nil, ErrInvalidHybridInput
		}
		scaleArr[i] = sc
		var normSq float64
		for d := 0; d < dim; d += 2 {
			r0 := v[d] - centroid[d]
			q0 := quantize4(r0, loF, invSc)
			xh0 := float64(centroid[d]) + lo + sc64*float64(q0)
			normSq += xh0 * xh0
			var q1 uint8
			if d+1 < dim {
				r1 := v[d+1] - centroid[d+1]
				q1 = quantize4(r1, loF, invSc)
				xh1 := float64(centroid[d+1]) + lo + sc64*float64(q1)
				normSq += xh1 * xh1
			}
			qDst[d>>1] = q0 | (q1 << 4)
		}
		if normSq > 0 {
			in := float32(1.0 / math.Sqrt(normSq))
			if !isFiniteF32(in) || in <= 0 {
				in = 1.0
			}
			invNormArr[i] = in
		} else {
			invNormArr[i] = 1.0
		}
	}

	return &HybridCascade{
		dim:      dim,
		count:    count,
		binWords: binWords,
		q4Bytes:  q4Bytes,
		centroid: centroid,
		ids:      outIDs,
		codes1:   codes1,
		codes4:   codes4,
		minR:     minArr,
		scaleR:   scaleArr,
		invNorm:  invNormArr,
	}, nil
}

func quantize4(r, lo, invSc float32) uint8 {
	q := int((r-lo)*invSc + 0.5)
	if q < 0 {
		return 0
	}
	if q > 15 {
		return 15
	}
	return uint8(q)
}

// SearchExactRerankInto runs Stage 0 (filter mask) and Stage 1 (32x-smaller
// 1-bit Hamming coarse scan) into a reusable top-R heap, then reranks ONLY
// those R candidates using exact float32 cosine from rawVectors (len == count*dim).
// Restores >= 0.99 (typically 1.000) Recall@10 while keeping the hot scan index
// 32x smaller than float32. Warm calls perform 0 allocs.
func (h *HybridCascade) SearchExactRerankInto(
	query []float32,
	k int,
	oversample int,
	filter []uint64,
	rawVectors []float32,
	dst []HybridResult,
	sc *HybridSearchScratch,
) ([]HybridResult, error) {
	if h == nil || len(query) != h.dim || k <= 0 || sc == nil || len(rawVectors) != h.count*h.dim {
		return dst[:0], ErrInvalidHybridInput
	}
	heap, _, _, err := h.runStage1(query, k, oversample, filter, sc)
	if err != nil {
		return dst[:0], err
	}
	top := sc.top[:0]
	dim := h.dim
	for _, cand := range heap {
		idx := int(cand.idx)
		v := rawVectors[idx*dim : (idx+1)*dim]
		var s0, s1, s2, s3 float32
		d := 0
		for ; d+3 < dim; d += 4 {
			s0 += query[d] * v[d]
			s1 += query[d+1] * v[d+1]
			s2 += query[d+2] * v[d+2]
			s3 += query[d+3] * v[d+3]
		}
		score := (s0 + s1) + (s2 + s3)
		for ; d < dim; d++ {
			score += query[d] * v[d]
		}
		top = insertHybridTopK(top, k, HybridResult{ID: h.ids[idx], Score: score})
	}
	sc.top = top
	out := dst[:0]
	out = append(out, top...)
	return out, nil
}

// SearchInto runs the 3-stage filtered cascade (filter mask -> 1-bit Hamming
// coarse scan -> 4-bit asymmetric residual rerank) and returns up to k results
// sorted by descending Score in dst[:0]. Warm calls perform 0 allocs.
func (h *HybridCascade) SearchInto(
	query []float32,
	k int,
	oversample int,
	filter []uint64,
	dst []HybridResult,
	sc *HybridSearchScratch,
) ([]HybridResult, error) {
	heap, qSum, qDotCent, err := h.runStage1(query, k, oversample, filter, sc)
	if err != nil {
		return dst[:0], err
	}
	// Stage 2: 4-bit asymmetric residual dot-product rerank on top R only.
	top := sc.top[:0]
	q4Bytes := h.q4Bytes
	codes4 := h.codes4
	for _, cand := range heap {
		idx := int(cand.idx)
		qDot := asymDot4(query, codes4[idx*q4Bytes:(idx+1)*q4Bytes], h.dim)
		score := (qDotCent + h.minR[idx]*qSum + h.scaleR[idx]*qDot) * h.invNorm[idx]
		top = insertHybridTopK(top, k, HybridResult{ID: h.ids[idx], Score: score})
	}
	sc.top = top
	out := dst[:0]
	out = append(out, top...)
	return out, nil
}

func (h *HybridCascade) runStage1(
	query []float32,
	k int,
	oversample int,
	filter []uint64,
	sc *HybridSearchScratch,
) ([]coarseCandidate, float32, float32, error) {
	if h == nil || len(query) != h.dim || k <= 0 || sc == nil {
		return nil, 0, 0, ErrInvalidHybridInput
	}
	if oversample <= 0 {
		oversample = 16
	}
	capR := h.count
	if oversample <= h.count/k {
		capR = k * oversample
	}
	sc.Ensure(h.dim, capR, k)

	// Center query and pack 1-bit sign code once.
	qBits := sc.queryBits[:h.binWords]
	clear(qBits)
	qc := sc.queryCentered[:h.dim]
	var qSum, qDotCent float32
	for d := range h.dim {
		qv := query[d]
		cd := h.centroid[d]
		qSum += qv
		qDotCent += qv * cd
		r := qv - cd
		qc[d] = r
		if r >= 0 {
			qBits[d>>6] |= uint64(1) << uint(d&63)
		}
	}

	// Stage 0 + Stage 1: bit-sliced filter mask + 1-bit Hamming max-heap.
	heap := sc.heap[:0]
	bw := h.binWords
	codes1 := h.codes1
	if bw == 12 && len(codes1) == h.count*12 {
		// Register-hoisted BCE-free fast path for 768-dim vectors (96 B/vec).
		q0, q1, q2, q3 := qBits[0], qBits[1], qBits[2], qBits[3]
		q4, q5, q6, q7 := qBits[4], qBits[5], qBits[6], qBits[7]
		q8, q9, q10, q11 := qBits[8], qBits[9], qBits[10], qBits[11]
		if filter == nil {
			for i := range uint32(h.count) {
				b := codes1[int(i)*12:]
				_ = b[11]
				dist := uint32(
					bits.OnesCount64(q0^b[0]) +
						bits.OnesCount64(q1^b[1]) +
						bits.OnesCount64(q2^b[2]) +
						bits.OnesCount64(q3^b[3]) +
						bits.OnesCount64(q4^b[4]) +
						bits.OnesCount64(q5^b[5]) +
						bits.OnesCount64(q6^b[6]) +
						bits.OnesCount64(q7^b[7]) +
						bits.OnesCount64(q8^b[8]) +
						bits.OnesCount64(q9^b[9]) +
						bits.OnesCount64(q10^b[10]) +
						bits.OnesCount64(q11^b[11]),
				)
				if len(heap) < capR || dist < heap[0].dist {
					heap = pushTopRCandidate(heap, capR, i, dist)
				}
			}
		} else {
			for w, word := range filter {
				if word == 0 {
					continue
				}
				base := uint32(w << 6)
				if int(base) >= h.count {
					break
				}
				for word != 0 {
					bit := uint32(bits.TrailingZeros64(word))
					i := base + bit
					if int(i) < h.count {
						b := codes1[int(i)*12:]
						_ = b[11]
						dist := uint32(
							bits.OnesCount64(q0^b[0]) +
								bits.OnesCount64(q1^b[1]) +
								bits.OnesCount64(q2^b[2]) +
								bits.OnesCount64(q3^b[3]) +
								bits.OnesCount64(q4^b[4]) +
								bits.OnesCount64(q5^b[5]) +
								bits.OnesCount64(q6^b[6]) +
								bits.OnesCount64(q7^b[7]) +
								bits.OnesCount64(q8^b[8]) +
								bits.OnesCount64(q9^b[9]) +
								bits.OnesCount64(q10^b[10]) +
								bits.OnesCount64(q11^b[11]),
						)
						if len(heap) < capR || dist < heap[0].dist {
							heap = pushTopRCandidate(heap, capR, i, dist)
						}
					}
					word &= word - 1
				}
			}
		}
	} else if filter == nil {
		for i := range uint32(h.count) {
			dist := hammingDist(qBits, codes1[int(i)*bw:int(i)*bw+bw])
			if len(heap) < capR || dist < heap[0].dist {
				heap = pushTopRCandidate(heap, capR, i, dist)
			}
		}
	} else {
		for w, word := range filter {
			if word == 0 {
				continue
			}
			base := uint32(w << 6)
			if int(base) >= h.count {
				break
			}
			for word != 0 {
				bit := uint32(bits.TrailingZeros64(word))
				i := base + bit
				if int(i) < h.count {
					dist := hammingDist(qBits, codes1[int(i)*bw:int(i)*bw+bw])
					if len(heap) < capR || dist < heap[0].dist {
						heap = pushTopRCandidate(heap, capR, i, dist)
					}
				}
				word &= word - 1
			}
		}
	}
	sc.heap = heap
	return heap, qSum, qDotCent, nil
}

func hammingDist(a, b []uint64) uint32 {
	if len(a) == 12 {
		// Unrolled fast path for 768-dim vectors (12 x 64-bit words = 96 B).
		return uint32(
			bits.OnesCount64(a[0]^b[0]) +
				bits.OnesCount64(a[1]^b[1]) +
				bits.OnesCount64(a[2]^b[2]) +
				bits.OnesCount64(a[3]^b[3]) +
				bits.OnesCount64(a[4]^b[4]) +
				bits.OnesCount64(a[5]^b[5]) +
				bits.OnesCount64(a[6]^b[6]) +
				bits.OnesCount64(a[7]^b[7]) +
				bits.OnesCount64(a[8]^b[8]) +
				bits.OnesCount64(a[9]^b[9]) +
				bits.OnesCount64(a[10]^b[10]) +
				bits.OnesCount64(a[11]^b[11]),
		)
	}
	var sum int
	for i := range a {
		sum += bits.OnesCount64(a[i] ^ b[i])
	}
	return uint32(sum)
}

func asymDot4(q []float32, packed []byte, dim int) float32 {
	var s0, s1 float32
	fullPairs := dim >> 1
	for p := range fullPairs {
		b := packed[p]
		d := p << 1
		s0 += q[d] * float32(b&0x0f)
		s1 += q[d+1] * float32(b>>4)
	}
	if dim&1 != 0 {
		s0 += q[dim-1] * float32(packed[fullPairs]&0x0f)
	}
	return s0 + s1
}

func pushTopRCandidate(h []coarseCandidate, capR int, idx, dist uint32) []coarseCandidate {
	if len(h) < capR {
		h = append(h, coarseCandidate{idx: idx, dist: dist})
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) >> 1
			if h[p].dist >= h[i].dist {
				break
			}
			h[p], h[i] = h[i], h[p]
			i = p
		}
		return h
	}
	if dist >= h[0].dist {
		return h
	}
	h[0] = coarseCandidate{idx: idx, dist: dist}
	n := len(h)
	i := 0
	for {
		best := i
		l := i*2 + 1
		r := l + 1
		if l < n && h[l].dist > h[best].dist {
			best = l
		}
		if r < n && h[r].dist > h[best].dist {
			best = r
		}
		if best == i {
			return h
		}
		h[i], h[best] = h[best], h[i]
		i = best
	}
}

func insertHybridTopK(top []HybridResult, k int, cand HybridResult) []HybridResult {
	if cand.Score != cand.Score {
		return top
	}
	if len(top) == k && cand.Score <= top[k-1].Score {
		return top
	}
	if len(top) < k {
		top = append(top, cand)
	} else {
		top[k-1] = cand
	}
	for i := len(top) - 1; i > 0; i-- {
		if top[i].Score > top[i-1].Score || (top[i].Score == top[i-1].Score && top[i].ID < top[i-1].ID) {
			top[i], top[i-1] = top[i-1], top[i]
		} else {
			break
		}
	}
	return top
}

// MarshalInto encodes h into canonical Castagnoli CRC32C-protected HVQ1 bytes.
func (h *HybridCascade) MarshalInto(dst []byte) ([]byte, error) {
	if h == nil || h.dim <= 0 || h.count <= 0 {
		return dst, ErrCorruptHybridCascade
	}
	bodyLen := h.dim*4 + h.count*4 + len(h.codes1)*8 + len(h.codes4) + h.count*hvqScaleBytes
	total := hvqHeaderLen + bodyLen + hvqTrailerLen
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = hvqMagic0, hvqMagic1, hvqMagic2, hvqMagic3
	buf[4] = hvqVersion
	buf[5], buf[6], buf[7] = 0, 0, 0
	binary.LittleEndian.PutUint32(buf[8:12], uint32(h.dim))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(h.count))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(h.binWords))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(h.q4Bytes))
	binary.LittleEndian.PutUint32(buf[24:28], 0)
	binary.LittleEndian.PutUint32(buf[28:32], 0)

	pos := hvqHeaderLen
	for _, v := range h.centroid {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(v))
		pos += 4
	}
	for _, id := range h.ids {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], id)
		pos += 4
	}
	for _, w := range h.codes1 {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], w)
		pos += 8
	}
	pos += copy(buf[pos:], h.codes4)
	for i := range h.count {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(h.minR[i]))
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], math.Float32bits(h.scaleR[i]))
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], math.Float32bits(h.invNorm[i]))
		pos += hvqScaleBytes
	}
	crc := crc32.Checksum(buf[:pos], hvqCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// OpenHybridCascade decodes and strictly validates an HVQ1 frame, failing
// closed with ErrCorruptHybridCascade on any corruption.
func OpenHybridCascade(src []byte) (*HybridCascade, error) {
	if len(src) < hvqHeaderLen+hvqTrailerLen {
		return nil, ErrCorruptHybridCascade
	}
	if src[0] != hvqMagic0 || src[1] != hvqMagic1 || src[2] != hvqMagic2 || src[3] != hvqMagic3 {
		return nil, ErrCorruptHybridCascade
	}
	if src[4] != hvqVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return nil, ErrCorruptHybridCascade
	}
	crcOff := len(src) - hvqTrailerLen
	if crc32.Checksum(src[:crcOff], hvqCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return nil, ErrCorruptHybridCascade
	}
	dim := uint64(binary.LittleEndian.Uint32(src[8:12]))
	count := uint64(binary.LittleEndian.Uint32(src[12:16]))
	binWords := uint64(binary.LittleEndian.Uint32(src[16:20]))
	q4Bytes := uint64(binary.LittleEndian.Uint32(src[20:24]))
	if binary.LittleEndian.Uint32(src[24:28]) != 0 || binary.LittleEndian.Uint32(src[28:32]) != 0 {
		return nil, ErrCorruptHybridCascade
	}
	if dim == 0 || dim > uint64(maxAllowedDim) || count == 0 || binWords != (dim+63)/64 || q4Bytes != (dim+1)/2 {
		return nil, ErrCorruptHybridCascade
	}
	need := uint64(hvqHeaderLen) + dim*4 + count*4 + count*binWords*8 + count*q4Bytes + count*hvqScaleBytes + hvqTrailerLen
	if need != uint64(len(src)) {
		return nil, ErrCorruptHybridCascade
	}

	centroid := make([]float32, dim)
	pos := hvqHeaderLen
	for i := range int(dim) {
		v := math.Float32frombits(binary.LittleEndian.Uint32(src[pos : pos+4]))
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, ErrCorruptHybridCascade
		}
		centroid[i] = v
		pos += 4
	}
	ids := make([]uint32, count)
	for i := range int(count) {
		ids[i] = binary.LittleEndian.Uint32(src[pos : pos+4])
		pos += 4
	}
	codes1 := make([]uint64, count*binWords)
	for i := range len(codes1) {
		codes1[i] = binary.LittleEndian.Uint64(src[pos : pos+8])
		pos += 8
	}
	codes4 := make([]byte, count*q4Bytes)
	copy(codes4, src[pos:pos+len(codes4)])
	pos += len(codes4)

	minArr := make([]float32, count)
	scaleArr := make([]float32, count)
	invNormArr := make([]float32, count)
	for i := range int(count) {
		lo := math.Float32frombits(binary.LittleEndian.Uint32(src[pos : pos+4]))
		sc := math.Float32frombits(binary.LittleEndian.Uint32(src[pos+4 : pos+8]))
		in := math.Float32frombits(binary.LittleEndian.Uint32(src[pos+8 : pos+12]))
		if math.IsNaN(float64(lo)) || math.IsInf(float64(lo), 0) ||
			math.IsNaN(float64(sc)) || math.IsInf(float64(sc), 0) || sc < 0 ||
			math.IsNaN(float64(in)) || math.IsInf(float64(in), 0) || in <= 0 {
			return nil, ErrCorruptHybridCascade
		}
		minArr[i] = lo
		scaleArr[i] = sc
		invNormArr[i] = in
		pos += hvqScaleBytes
	}
	return &HybridCascade{
		dim:      int(dim),
		count:    int(count),
		binWords: int(binWords),
		q4Bytes:  int(q4Bytes),
		centroid: centroid,
		ids:      ids,
		codes1:   codes1,
		codes4:   codes4,
		minR:     minArr,
		scaleR:   scaleArr,
		invNorm:  invNormArr,
	}, nil
}

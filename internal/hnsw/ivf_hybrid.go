package hnsw

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"math/rand"
	"slices"
)

const (
	ivhMagic0                 = 'I'
	ivhMagic1                 = 'V'
	ivhMagic2                 = 'H'
	ivhMagic3                 = '1'
	ivhVersion                = 1
	ivhHeaderLen              = 40
	ivhTrailerLen             = 4
	ivhDefaultNList           = 256
	ivhDefaultNProbe          = 16
	ivhDefaultOversample      = 32
	ivhDefaultIters           = 6
	ivhDefaultDirectThreshold = 0.005
)

var ivhCRCTable = crc32c.Table

// ErrCorruptIVFHybrid reports a truncated, malformed, non-finite, duplicate-index,
// or checksum-failed IVH1 frame.
var ErrCorruptIVFHybrid = errors.New("hnsw: corrupt IVH1 IVF-hybrid index")

// ErrInvalidIVFHybridInput reports invalid build or search parameters.
var ErrInvalidIVFHybridInput = errors.New("hnsw: invalid IVF-hybrid input")

// IVFHybridConfig controls deterministic IVF-hybrid index construction.
type IVFHybridConfig struct {
	NList               int
	Iters               int
	Seed                uint64
	DirectFallbackRatio float64
	TrainSampleCap      int
}

// IVFHybridSearchParams controls per-query probing, reranking, and adaptive
// direct-scan fallback.
type IVFHybridSearchParams struct {
	K                   int
	NProbe              int
	Oversample          int
	DirectFallbackRatio float64 // 0 uses index default; < 0 disables fallback.
}

type ivfCandidate struct {
	orig  uint32
	score float32
}

// IVFHybridScratch holds caller-owned reusable working memory so SearchInto
// executes with 0 B/op, 0 allocs/op on warm calls.
type IVFHybridScratch struct {
	qBits    []uint64
	probeIDs []int
	probeD   []float32
	heap     []ivfCandidate
	top      []HybridResult
}

// Ensure sizes scratch buffers for dim-wide queries probing up to nprobe lists
// with candidate pool capR and result count maxK.
func (sc *IVFHybridScratch) Ensure(dim, nprobe, capR, maxK int) {
	bw := (dim + 63) / 64
	if cap(sc.qBits) < bw {
		sc.qBits = make([]uint64, bw)
	}
	if cap(sc.probeIDs) < nprobe {
		sc.probeIDs = make([]int, 0, nprobe)
	}
	if cap(sc.probeD) < nprobe {
		sc.probeD = make([]float32, 0, nprobe)
	}
	if cap(sc.heap) < capR {
		sc.heap = make([]ivfCandidate, 0, capR)
	}
	if cap(sc.top) < maxK {
		sc.top = make([]HybridResult, 0, maxK)
	}
}

// IVFHybrid composes a Voronoi IVF partition (deterministic k-means++ centroids),
// cluster-centered 1-bit binary Hamming coarse codes (32x smaller than float32)
// with cluster-calibrated cosine scoring (q.c + ||q-c|| * meanResNorm * cos(pi*H/d))
// and integer max-Hamming pruning, exact float32 cosine reranking over top-R
// candidates, and a bit-sliced SQL filter mask ([]uint64 words) with adaptive
// direct-scan fallback when filter selectivity drops below DirectFallbackRatio
// (default 0.5%).
//
// Thread-safety: immutable after BuildIVFHybrid or OpenIVFHybrid; safe for
// concurrent SearchInto calls using distinct IVFHybridScratch instances.
// Pure safe Go: no background goroutines, no CGO.
type IVFHybrid struct {
	dim                 int
	count               int
	binWords            int
	nlist               int
	seed                uint64
	directFallbackRatio float64

	centroids   []float32 // nlist * dim
	meanResNorm []float32 // nlist, mean ||x - c|| per cluster for calibrated ranking
	listOffsets []uint32  // nlist + 1
	ids         []uint32  // count, grouped by list
	origIdx     []uint32  // count, original row index 0..count-1, grouped by list
	idByOrig    []uint32  // count, rebuilt in memory for O(1) direct-scan fallback
	cosLUT      []float32 // dim + 1, cos(pi * h / dim) lookup table
	codes1      []uint64  // count * binWords, centered on each vector's own centroid
}

// Dim returns the vector dimensionality.
func (idx *IVFHybrid) Dim() int { return idx.dim }

// Len returns the number of indexed vectors.
func (idx *IVFHybrid) Len() int { return idx.count }

// NList returns the number of Voronoi clusters.
func (idx *IVFHybrid) NList() int { return idx.nlist }

// Stage1Bytes returns the 1-bit binary code slab footprint in bytes.
func (idx *IVFHybrid) Stage1Bytes() int { return len(idx.codes1) * 8 }

// PersistedBytes returns the serialized in-memory payload bytes excluding the
// derived idByOrig and cosLUT lookup slices.
func (idx *IVFHybrid) PersistedBytes() int {
	return len(idx.centroids)*4 + len(idx.meanResNorm)*4 + len(idx.listOffsets)*4 + len(idx.ids)*4 + len(idx.origIdx)*4 + len(idx.codes1)*8
}

// TotalBytes returns the total in-memory index footprint including idByOrig and cosLUT.
func (idx *IVFHybrid) TotalBytes() int {
	return idx.PersistedBytes() + len(idx.idByOrig)*4 + len(idx.cosLUT)*4
}

func buildCosLUT(dim int) []float32 {
	lut := make([]float32, dim+1)
	invD := math.Pi / float64(dim)
	for h := range dim + 1 {
		lut[h] = float32(math.Cos(float64(h) * invD))
	}
	return lut
}

// BuildIVFHybrid constructs an immutable IVH1 index over row-major float32
// vectors (len(vectors) == len(ids)*dim).
func BuildIVFHybrid(ids []uint32, vectors []float32, dim int, cfg IVFHybridConfig) (*IVFHybrid, error) {
	if dim <= 0 || dim > maxAllowedDim || len(ids) == 0 || len(vectors) != len(ids)*dim {
		return nil, ErrInvalidIVFHybridInput
	}
	count := len(ids)
	nlist := cfg.NList
	if nlist <= 0 {
		nlist = ivhDefaultNList
	}
	if nlist > count {
		nlist = count
	}
	iters := cfg.Iters
	if iters <= 0 {
		iters = ivhDefaultIters
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = DefaultSeed
	}
	ratio := cfg.DirectFallbackRatio
	if ratio == 0 {
		ratio = ivhDefaultDirectThreshold
	} else if ratio < 0 {
		ratio = 0
	} else if ratio > 1 {
		ratio = 1
	}
	trainCap := cfg.TrainSampleCap
	if trainCap <= 0 {
		trainCap = max(nlist*64, 16384)
	}
	if trainCap > count {
		trainCap = count
	}

	// Train Voronoi centroids deterministically via existing k-means++.
	trainVecs := vectors
	if count > trainCap {
		rng := rand.New(rand.NewSource(int64(seed)))
		perm := rng.Perm(count)[:trainCap]
		trainVecs = make([]float32, trainCap*dim)
		for i, srcIdx := range perm {
			copy(trainVecs[i*dim:(i+1)*dim], vectors[srcIdx*dim:(srcIdx+1)*dim])
		}
	}
	centroids, _ := kmeansPlusPlus(trainVecs, trainCap, dim, nlist, iters, seed)

	// Assign every vector once to its nearest centroid.
	assign := make([]int, count)
	listOffsets := make([]uint32, nlist+1)
	for i := range count {
		v := vectors[i*dim : (i+1)*dim]
		bestC := 0
		bestD := L2SqF32(v, centroids[:dim])
		for c := 1; c < nlist; c++ {
			d := L2SqF32(v, centroids[c*dim:(c+1)*dim])
			if d < bestD {
				bestD = d
				bestC = c
			}
		}
		assign[i] = bestC
		listOffsets[bestC+1]++
	}
	for c := range nlist {
		listOffsets[c+1] += listOffsets[c]
	}

	binWords := (dim + 63) / 64
	outIDs := make([]uint32, count)
	outOrig := make([]uint32, count)
	idByOrig := make([]uint32, count)
	copy(idByOrig, ids)
	codes1 := make([]uint64, count*binWords)
	resNormSum := make([]float64, nlist)
	cursor := make([]uint32, nlist)
	copy(cursor, listOffsets[:nlist])

	for i := range count {
		c := assign[i]
		pos := int(cursor[c])
		cursor[c]++
		outIDs[pos] = ids[i]
		outOrig[pos] = uint32(i)
		v := vectors[i*dim : (i+1)*dim]
		cent := centroids[c*dim : (c+1)*dim]
		dst := codes1[pos*binWords : (pos+1)*binWords]
		var rSq float64
		for d := range dim {
			r := float64(v[d]) - float64(cent[d])
			rSq += r * r
			if r >= 0 {
				dst[d>>6] |= uint64(1) << uint(d&63)
			}
		}
		resNormSum[c] += math.Sqrt(rSq)
	}
	meanResNorm := make([]float32, nlist)
	for c := range nlist {
		cnt := listOffsets[c+1] - listOffsets[c]
		if cnt > 0 {
			m := float32(resNormSum[c] / float64(cnt))
			if !isFiniteF32(m) || m < 0 {
				return nil, ErrInvalidHybridInput
			}
			meanResNorm[c] = m
		}
	}

	return &IVFHybrid{
		dim:                 dim,
		count:               count,
		binWords:            binWords,
		nlist:               nlist,
		seed:                seed,
		directFallbackRatio: ratio,
		centroids:           centroids,
		meanResNorm:         meanResNorm,
		listOffsets:         listOffsets,
		ids:                 outIDs,
		origIdx:             outOrig,
		idByOrig:            idByOrig,
		cosLUT:              buildCosLUT(dim),
		codes1:              codes1,
	}, nil
}

// SearchInto runs adaptive filtered ANN search and returns up to params.K
// results sorted by descending exact cosine similarity in dst[:0].
// The boolean return is true when the adaptive low-selectivity direct-scan
// fallback handled the query. Warm calls perform 0 B/op, 0 allocs/op.
func (idx *IVFHybrid) SearchInto(
	query []float32,
	params IVFHybridSearchParams,
	filter []uint64,
	rawVectors []float32,
	dst []HybridResult,
	sc *IVFHybridScratch,
) ([]HybridResult, bool, error) {
	if idx == nil || len(query) != idx.dim || params.K <= 0 || sc == nil || len(rawVectors) != idx.count*idx.dim {
		return dst[:0], false, ErrInvalidIVFHybridInput
	}
	k := params.K
	if k > idx.count {
		k = idx.count
	}
	nprobe := params.NProbe
	if nprobe <= 0 {
		nprobe = ivhDefaultNProbe
	}
	if nprobe > idx.nlist {
		nprobe = idx.nlist
	}
	oversample := params.Oversample
	if oversample <= 0 {
		oversample = ivhDefaultOversample
	}
	capR := idx.count
	if oversample <= idx.count/k {
		capR = k * oversample
	}
	ratio := params.DirectFallbackRatio
	if ratio == 0 {
		ratio = idx.directFallbackRatio
	}
	sc.Ensure(idx.dim, nprobe, capR, k)

	// Stage 0: adaptive selectivity check for ultra-selective SQL filters.
	if filter != nil {
		if len(filter) == 0 {
			return dst[:0], true, nil
		}
		if ratio > 0 {
			limit := max(k, int(float64(idx.count)*ratio))
			exceeds, matches := filterExceedsLimit(filter, idx.count, limit)
			if matches == 0 {
				return dst[:0], true, nil
			}
			if !exceeds {
				out := idx.directScanFilter(query, k, filter, rawVectors, dst, sc)
				return out, true, nil
			}
		}
	}

	// Stage 1a: select top nprobe Voronoi centroids by L2SqF32 distance.
	probeIDs := sc.probeIDs[:0]
	probeD := sc.probeD[:0]
	dim := idx.dim
	centroids := idx.centroids
	for c := range idx.nlist {
		d := L2SqF32(query, centroids[c*dim:(c+1)*dim])
		if len(probeIDs) < nprobe {
			probeIDs = append(probeIDs, c)
			probeD = append(probeD, d)
			for i := len(probeIDs) - 1; i > 0 && probeD[i] < probeD[i-1]; i-- {
				probeD[i], probeD[i-1] = probeD[i-1], probeD[i]
				probeIDs[i], probeIDs[i-1] = probeIDs[i-1], probeIDs[i]
			}
			continue
		}
		if d >= probeD[nprobe-1] {
			continue
		}
		probeIDs[nprobe-1] = c
		probeD[nprobe-1] = d
		for i := nprobe - 1; i > 0 && probeD[i] < probeD[i-1]; i-- {
			probeD[i], probeD[i-1] = probeD[i-1], probeD[i]
			probeIDs[i], probeIDs[i-1] = probeIDs[i-1], probeIDs[i]
		}
	}
	sc.probeIDs = probeIDs
	sc.probeD = probeD

	// Stage 1b: cluster-calibrated 1-bit Hamming scan inside probed lists.
	qBits := sc.qBits[:idx.binWords]
	heap := sc.heap[:0]
	bw := idx.binWords
	codes1 := idx.codes1
	offsets := idx.listOffsets
	origIdx := idx.origIdx
	meanResNorm := idx.meanResNorm
	cosLUT := idx.cosLUT
	filterLen := len(filter)

	for _, cid := range probeIDs {
		cent := centroids[cid*dim : (cid+1)*dim]
		qDotC := DotF32(query, cent)
		rQNorm := float32(math.Sqrt(float64(L2SqF32(query, cent))))
		rQScale := rQNorm * meanResNorm[cid]
		// Upper-bound cluster pruning: best possible calibrated score is qDotC + rQScale.
		if len(heap) == capR && qDotC+rQScale <= heap[0].score {
			continue
		}
		clear(qBits)
		for d := range dim {
			if query[d]-cent[d] >= 0 {
				qBits[d>>6] |= uint64(1) << uint(d&63)
			}
		}
		start := int(offsets[cid])
		end := int(offsets[cid+1])
		heap = scanIVFList(qBits, bw, dim, codes1, origIdx, start, end, filter, filterLen, qDotC, rQScale, cosLUT, heap, capR)
	}
	sc.heap = heap

	// Stage 2: exact float32 cosine rerank on top-R candidates only.
	top := sc.top[:0]
	idByOrig := idx.idByOrig
	for _, cand := range heap {
		orig := int(cand.orig)
		score := 1 - CosineF32(query, rawVectors[orig*dim:(orig+1)*dim])
		top = insertHybridTopK(top, k, HybridResult{ID: idByOrig[orig], Score: score})
	}
	sc.top = top
	out := dst[:0]
	out = append(out, top...)
	return out, false, nil
}

func maxHammingThreshold(dim int, qDotC, rQScale float32, heap []ivfCandidate, capR int) uint32 {
	if len(heap) < capR {
		return uint32(dim) + 1
	}
	worst := heap[0].score
	if rQScale <= 0 {
		if qDotC > worst {
			return uint32(dim) + 1
		}
		return 0
	}
	needCos := (worst - qDotC) / rQScale
	if needCos != needCos {
		return uint32(dim) + 1
	}
	if needCos >= 1 {
		return 0
	}
	if needCos <= -1 {
		return uint32(dim) + 1
	}
	h := uint32(math.Acos(float64(needCos)) * float64(dim) / math.Pi)
	if int(h) >= dim {
		return uint32(dim) + 1
	}
	return h + 1
}

func pushIVFCandidate(h []ivfCandidate, capR int, orig uint32, score float32) []ivfCandidate {
	if len(h) < capR {
		h = append(h, ivfCandidate{orig: orig, score: score})
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) >> 1
			if h[p].score <= h[i].score {
				break
			}
			h[p], h[i] = h[i], h[p]
			i = p
		}
		return h
	}
	if score <= h[0].score {
		return h
	}
	h[0] = ivfCandidate{orig: orig, score: score}
	n := len(h)
	i := 0
	for {
		best := i
		l := i*2 + 1
		r := l + 1
		if l < n && h[l].score < h[best].score {
			best = l
		}
		if r < n && h[r].score < h[best].score {
			best = r
		}
		if best == i {
			return h
		}
		h[i], h[best] = h[best], h[i]
		i = best
	}
}

func scanIVFList(
	qBits []uint64,
	bw int,
	dim int,
	codes1 []uint64,
	origIdx []uint32,
	start, end int,
	filter []uint64,
	filterLen int,
	qDotC float32,
	rQScale float32,
	cosLUT []float32,
	heap []ivfCandidate,
	capR int,
) []ivfCandidate {
	maxH := maxHammingThreshold(dim, qDotC, rQScale, heap, capR)
	if maxH == 0 {
		return heap
	}
	if bw == 6 {
		// Register-hoisted BCE-free fast path for 384-dim vectors (48 B/vec).
		q0, q1, q2, q3, q4, q5 := qBits[0], qBits[1], qBits[2], qBits[3], qBits[4], qBits[5]
		if filter == nil {
			for pos := start; pos < end; pos++ {
				b := codes1[pos*6:]
				_ = b[5]
				dist := uint32(
					bits.OnesCount64(q0^b[0]) +
						bits.OnesCount64(q1^b[1]) +
						bits.OnesCount64(q2^b[2]) +
						bits.OnesCount64(q3^b[3]) +
						bits.OnesCount64(q4^b[4]) +
						bits.OnesCount64(q5^b[5]),
				)
				if dist < maxH {
					score := qDotC + rQScale*cosLUT[dist]
					heap = pushIVFCandidate(heap, capR, origIdx[pos], score)
					if len(heap) == capR {
						maxH = maxHammingThreshold(dim, qDotC, rQScale, heap, capR)
						if maxH == 0 {
							return heap
						}
					}
				}
			}
			return heap
		}
		for pos := start; pos < end; pos++ {
			orig := origIdx[pos]
			w := int(orig >> 6)
			if w >= filterLen || (filter[w]>>(orig&63))&1 == 0 {
				continue
			}
			b := codes1[pos*6:]
			_ = b[5]
			dist := uint32(
				bits.OnesCount64(q0^b[0]) +
					bits.OnesCount64(q1^b[1]) +
					bits.OnesCount64(q2^b[2]) +
					bits.OnesCount64(q3^b[3]) +
					bits.OnesCount64(q4^b[4]) +
					bits.OnesCount64(q5^b[5]),
			)
			if dist < maxH {
				score := qDotC + rQScale*cosLUT[dist]
				heap = pushIVFCandidate(heap, capR, orig, score)
				if len(heap) == capR {
					maxH = maxHammingThreshold(dim, qDotC, rQScale, heap, capR)
					if maxH == 0 {
						return heap
					}
				}
			}
		}
		return heap
	}

	if filter == nil {
		for pos := start; pos < end; pos++ {
			dist := hammingDist(qBits, codes1[pos*bw:pos*bw+bw])
			if dist < maxH {
				score := qDotC + rQScale*cosLUT[dist]
				heap = pushIVFCandidate(heap, capR, origIdx[pos], score)
				if len(heap) == capR {
					maxH = maxHammingThreshold(dim, qDotC, rQScale, heap, capR)
					if maxH == 0 {
						return heap
					}
				}
			}
		}
		return heap
	}
	for pos := start; pos < end; pos++ {
		orig := origIdx[pos]
		w := int(orig >> 6)
		if w >= filterLen || (filter[w]>>(orig&63))&1 == 0 {
			continue
		}
		dist := hammingDist(qBits, codes1[pos*bw:pos*bw+bw])
		if dist < maxH {
			score := qDotC + rQScale*cosLUT[dist]
			heap = pushIVFCandidate(heap, capR, orig, score)
			if len(heap) == capR {
				maxH = maxHammingThreshold(dim, qDotC, rQScale, heap, capR)
				if maxH == 0 {
					return heap
				}
			}
		}
	}
	return heap
}

func (idx *IVFHybrid) directScanFilter(
	query []float32,
	k int,
	filter []uint64,
	rawVectors []float32,
	dst []HybridResult,
	sc *IVFHybridScratch,
) []HybridResult {
	top := sc.top[:0]
	dim := idx.dim
	count := idx.count
	idByOrig := idx.idByOrig
	for w, word := range filter {
		if word == 0 {
			continue
		}
		base := w << 6
		if base >= count {
			break
		}
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			orig := base + bit
			if orig < count {
				score := 1 - CosineF32(query, rawVectors[orig*dim:(orig+1)*dim])
				top = insertHybridTopK(top, k, HybridResult{ID: idByOrig[orig], Score: score})
			}
			word &= word - 1
		}
	}
	sc.top = top
	out := dst[:0]
	out = append(out, top...)
	return out
}

func filterExceedsLimit(filter []uint64, count, limit int) (exceeds bool, total int) {
	fullWords := count >> 6
	remBits := count & 63
	nWords := len(filter)
	if nWords > fullWords {
		nWords = fullWords
	}
	for w := range nWords {
		total += bits.OnesCount64(filter[w])
		if total > limit {
			return true, total
		}
	}
	if remBits != 0 && len(filter) > fullWords {
		mask := (uint64(1) << uint(remBits)) - 1
		total += bits.OnesCount64(filter[fullWords] & mask)
		if total > limit {
			return true, total
		}
	}
	return false, total
}

// MarshalInto encodes idx into canonical Castagnoli CRC32C-protected IVH1 bytes.
func (idx *IVFHybrid) MarshalInto(dst []byte) ([]byte, error) {
	if idx == nil || idx.dim <= 0 || idx.count <= 0 || idx.nlist <= 0 {
		return dst, ErrCorruptIVFHybrid
	}
	bodyLen := idx.PersistedBytes()
	total := ivhHeaderLen + bodyLen + ivhTrailerLen
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = ivhMagic0, ivhMagic1, ivhMagic2, ivhMagic3
	buf[4] = ivhVersion
	buf[5], buf[6], buf[7] = 0, 0, 0
	binary.LittleEndian.PutUint32(buf[8:12], uint32(idx.dim))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(idx.binWords))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(idx.nlist))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(idx.count))
	binary.LittleEndian.PutUint64(buf[24:32], idx.seed)
	binary.LittleEndian.PutUint64(buf[32:40], math.Float64bits(idx.directFallbackRatio))

	pos := ivhHeaderLen
	for _, v := range idx.centroids {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(v))
		pos += 4
	}
	for _, rn := range idx.meanResNorm {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(rn))
		pos += 4
	}
	for _, off := range idx.listOffsets {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], off)
		pos += 4
	}
	for _, id := range idx.ids {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], id)
		pos += 4
	}
	for _, orig := range idx.origIdx {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], orig)
		pos += 4
	}
	for _, w := range idx.codes1 {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], w)
		pos += 8
	}
	crc := crc32.Checksum(buf[:pos], ivhCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// OpenIVFHybrid decodes and strictly validates an IVH1 frame, failing closed
// with ErrCorruptIVFHybrid on any corruption, non-finite centroid, non-monotonic
// list offset, out-of-range/duplicate origIdx, or bad Castagnoli CRC32C.
func OpenIVFHybrid(src []byte) (*IVFHybrid, error) {
	if len(src) < ivhHeaderLen+ivhTrailerLen {
		return nil, ErrCorruptIVFHybrid
	}
	if src[0] != ivhMagic0 || src[1] != ivhMagic1 || src[2] != ivhMagic2 || src[3] != ivhMagic3 {
		return nil, ErrCorruptIVFHybrid
	}
	if src[4] != ivhVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return nil, ErrCorruptIVFHybrid
	}
	crcOff := len(src) - ivhTrailerLen
	if crc32.Checksum(src[:crcOff], ivhCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return nil, ErrCorruptIVFHybrid
	}
	dim := uint64(binary.LittleEndian.Uint32(src[8:12]))
	binWords := uint64(binary.LittleEndian.Uint32(src[12:16]))
	nlist := uint64(binary.LittleEndian.Uint32(src[16:20]))
	count := uint64(binary.LittleEndian.Uint32(src[20:24]))
	seed := binary.LittleEndian.Uint64(src[24:32])
	ratio := math.Float64frombits(binary.LittleEndian.Uint64(src[32:40]))

	if dim == 0 || dim > uint64(maxAllowedDim) || nlist == 0 || count == 0 || nlist > count {
		return nil, ErrCorruptIVFHybrid
	}
	if binWords != (dim+63)/64 {
		return nil, ErrCorruptIVFHybrid
	}
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
		return nil, ErrCorruptIVFHybrid
	}
	if seed == 0 {
		return nil, ErrCorruptIVFHybrid
	}
	need := uint64(ivhHeaderLen) + nlist*dim*4 + nlist*4 + (nlist+1)*4 + count*4 + count*4 + count*binWords*8 + uint64(ivhTrailerLen)
	if need != uint64(len(src)) {
		return nil, ErrCorruptIVFHybrid
	}

	pos := ivhHeaderLen
	centroids := make([]float32, nlist*dim)
	for i := range len(centroids) {
		v := math.Float32frombits(binary.LittleEndian.Uint32(src[pos : pos+4]))
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, ErrCorruptIVFHybrid
		}
		centroids[i] = v
		pos += 4
	}

	meanResNorm := make([]float32, nlist)
	for i := range len(meanResNorm) {
		v := math.Float32frombits(binary.LittleEndian.Uint32(src[pos : pos+4]))
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) || v < 0 {
			return nil, ErrCorruptIVFHybrid
		}
		meanResNorm[i] = v
		pos += 4
	}

	listOffsets := make([]uint32, nlist+1)
	for i := range len(listOffsets) {
		off := binary.LittleEndian.Uint32(src[pos : pos+4])
		if i == 0 && off != 0 {
			return nil, ErrCorruptIVFHybrid
		}
		if i > 0 && off < listOffsets[i-1] {
			return nil, ErrCorruptIVFHybrid
		}
		listOffsets[i] = off
		pos += 4
	}
	if uint64(listOffsets[nlist]) != count {
		return nil, ErrCorruptIVFHybrid
	}

	ids := make([]uint32, count)
	for i := range int(count) {
		ids[i] = binary.LittleEndian.Uint32(src[pos : pos+4])
		pos += 4
	}

	origIdx := make([]uint32, count)
	idByOrig := make([]uint32, count)
	seen := make([]uint64, (count+63)/64)
	for i := range int(count) {
		orig := binary.LittleEndian.Uint32(src[pos : pos+4])
		if uint64(orig) >= count {
			return nil, ErrCorruptIVFHybrid
		}
		mask := uint64(1) << uint(orig&63)
		w := orig >> 6
		if seen[w]&mask != 0 {
			return nil, ErrCorruptIVFHybrid
		}
		seen[w] |= mask
		origIdx[i] = orig
		idByOrig[orig] = ids[i]
		pos += 4
	}

	codes1 := make([]uint64, count*binWords)
	for i := range len(codes1) {
		codes1[i] = binary.LittleEndian.Uint64(src[pos : pos+8])
		pos += 8
	}

	return &IVFHybrid{
		dim:                 int(dim),
		count:               int(count),
		binWords:            int(binWords),
		nlist:               int(nlist),
		seed:                seed,
		directFallbackRatio: ratio,
		centroids:           centroids,
		meanResNorm:         meanResNorm,
		listOffsets:         listOffsets,
		ids:                 ids,
		origIdx:             origIdx,
		idByOrig:            idByOrig,
		cosLUT:              buildCosLUT(int(dim)),
		codes1:              codes1,
	}, nil
}

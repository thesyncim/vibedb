package hnsw

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"math/rand"
)

// IVFRaBitQ implements cluster-centered Inverted File RaBitQ (SIGMOD 2024):
//   - Deterministic seeded k-means++ partitions vectors into K centroids.
//   - Each vector is quantized as a residual r = x - c_k around its OWN cluster
//     centroid c_k (eliminating the global-centroid intra-cluster collision
//     that degrades global RaBitQ on clustered datasets).
//   - Inverted lists are laid out in 100% pointer-free (noscan) contiguous slabs
//     for cache-aligned 4-vector register-unrolled FastScan NEON/POPCNT scoring.
//   - Query SearchInto allocates zero heap bytes warm.
const (
	ivrMagic0       = 'I'
	ivrMagic1       = 'V'
	ivrMagic2       = 'R'
	ivrMagic3       = '1'
	ivrVersion      = 1
	ivrFlagHasDotXC = 1 << 0
	ivrHdrLen       = 36 // magic(4)+ver(1)+metric(1)+flags(1)+rsv(1)+dim(4)+words(4)+kLists(4)+count(4)+seed(8)+crc(4)
)

// ErrIVFRaBitQCorrupt reports a truncated, invalid, or corrupt IVR1 buffer.
var ErrIVFRaBitQCorrupt = errors.New("hnsw: corrupt IVFRaBitQ index")

// IVFRaBitQ is a compact, 100% pointer-free cluster-centered RaBitQ index.
type IVFRaBitQ struct {
	dim    int
	words  int
	kLists int
	count  int
	metric Metric
	seed   uint64

	centroids   []float32 // kLists * dim
	listOffsets []uint32  // kLists + 1 (prefix sum of list sizes)
	vecIDs      []uint32  // count (original vector IDs grouped by list)
	codes       []uint64  // count * words (grouped sequentially by list)
	meta        []float32 // count * 4: [factor, resNormSq, popcntF, rawNormOrDotXC]
	dotXC       []float32 // count (populated for MetricCosine: <r_x, c_k>)

	signs1 []float32
	signs2 []float32
}

// IVFRaBitQScratch holds reusable query buffers so SearchInto allocates zero
// heap bytes warm.
type IVFRaBitQScratch struct {
	rot      []float32
	planes   []uint64 // 4 * words
	probeIDs []int
	probeD   []float32
	dot4Buf  [4]uint32
	candIDs  []uint32
	candD    []float32
}

// Dim returns the vector dimensionality.
func (idx *IVFRaBitQ) Dim() int { return idx.dim }

// Len returns the number of indexed vectors.
func (idx *IVFRaBitQ) Len() int { return idx.count }

// Lists returns the number of inverted lists (coarse centroids).
func (idx *IVFRaBitQ) Lists() int { return idx.kLists }

// BytesPerVector returns amortized payload bytes per vector including list IDs,
// codewords, 16-byte metadata, and centroid table.
func (idx *IVFRaBitQ) BytesPerVector() float64 {
	if idx.count == 0 {
		return 0
	}
	payload := idx.count*(idx.words*8+rabitqMetaFloats*4+4) + idx.kLists*idx.dim*4 + (idx.kLists+1)*4
	return float64(payload) / float64(idx.count)
}

// QuantizedBytesPerVector returns just the RaBitQ codeword + 16-byte metadata
// bytes per vector (excluding the 4-byte ID table and shared centroids).
func (idx *IVFRaBitQ) QuantizedBytesPerVector() int {
	return idx.words*8 + rabitqMetaFloats*4
}

// BuildIVFRaBitQ constructs a deterministic cluster-centered IVFRaBitQ index
// over n vectors stored row-major in vecs (len == n*dim).
func BuildIVFRaBitQ(vecs []float32, n, dim, kLists, iters int, metric Metric, seed uint64) (*IVFRaBitQ, error) {
	if n <= 0 || dim <= 0 || dim > maxAllowedDim || kLists <= 0 || !metric.Valid() || len(vecs) != n*dim {
		return nil, ErrIVFRaBitQCorrupt
	}
	if kLists > n {
		kLists = n
	}
	if iters <= 0 {
		iters = 8
	}
	if seed == 0 {
		seed = DefaultSeed
	}
	words := (dim + 63) / 64

	// Deterministic seeded k-means++ centroid initialization + Lloyd iterations.
	centroids, assign := kmeansPlusPlus(vecs, n, dim, kLists, iters, seed)

	// Count list sizes and compute prefix offsets.
	listOffsets := make([]uint32, kLists+1)
	for _, cid := range assign {
		listOffsets[cid+1]++
	}
	for c := range kLists {
		listOffsets[c+1] += listOffsets[c]
	}

	signs1 := buildRaBitQSigns(dim, seed^0x517cc1b727220a95)
	signs2 := buildRaBitQSigns(dim, seed^0x6c62272e07bb0142)

	vecIDs := make([]uint32, n)
	codes := make([]uint64, n*words)
	meta := make([]float32, n*rabitqMetaFloats)
	var dotXCArr []float32
	if metric == MetricCosine {
		dotXCArr = make([]float32, n)
	}
	cursor := make([]uint32, kLists)
	copy(cursor, listOffsets[:kLists])
	rot := make([]float32, dim)

	for i := range n {
		cid := assign[i]
		slot := int(cursor[cid])
		cursor[cid]++
		vecIDs[slot] = uint32(i)

		v := vecs[i*dim : (i+1)*dim]
		cent := centroids[cid*dim : (cid+1)*dim]
		var resNormSq, rawNormSq, dotXC float64
		for d := range dim {
			vd := float64(v[d])
			cd := float64(cent[d])
			r := vd - cd
			rot[d] = float32(r)
			resNormSq += r * r
			rawNormSq += vd * vd
			dotXC += r * cd
		}

		code := codes[slot*words : (slot+1)*words]
		m := meta[slot*rabitqMetaFloats : (slot+1)*rabitqMetaFloats]
		if resNormSq <= 0 || math.IsNaN(resNormSq) || math.IsInf(resNormSq, 0) {
			m[0], m[1], m[2] = 0, 0, 0
			if metric == MetricInnerProduct {
				m[3] = float32(dotXC)
			} else {
				m[3] = float32(math.Sqrt(rawNormSq))
				if dotXCArr != nil {
					dotXCArr[slot] = float32(dotXC)
				}
			}
			continue
		}
		resNorm := math.Sqrt(resNormSq)
		invNorm := float32(1.0 / resNorm)
		for d := range dim {
			rot[d] *= invNorm
		}
		rotateWithSigns(rot, signs1, signs2)

		var absSum float64
		pop := 0
		for d := range dim {
			x := rot[d]
			if x >= 0 {
				code[d>>6] |= uint64(1) << uint(d&63)
				pop++
				absSum += float64(x)
			} else {
				absSum -= float64(x)
			}
		}
		factor := float32(0)
		if absSum > 0 {
			factor = float32(resNorm / absSum)
		}
		m[0] = factor
		m[1] = float32(resNormSq)
		m[2] = float32(pop)
		if metric == MetricInnerProduct {
			m[3] = float32(dotXC)
		} else {
			m[3] = float32(math.Sqrt(rawNormSq))
			if dotXCArr != nil {
				dotXCArr[slot] = float32(dotXC)
			}
		}
	}

	return &IVFRaBitQ{
		dim:         dim,
		words:       words,
		kLists:      kLists,
		count:       n,
		metric:      metric,
		seed:        seed,
		centroids:   centroids,
		listOffsets: listOffsets,
		vecIDs:      vecIDs,
		codes:       codes,
		meta:        meta,
		dotXC:       dotXCArr,
		signs1:      signs1,
		signs2:      signs2,
	}, nil
}

func rotateWithSigns(v, s1, s2 []float32) {
	n := len(v)
	for i := range n {
		v[i] *= s1[i]
	}
	fwhtBlocks(v)
	for i, j := 0, n-1; i < j; i, j = i+1, j-1 {
		v[i], v[j] = v[j], v[i]
	}
	for i := range n {
		v[i] *= s2[i]
	}
	fwhtBlocks(v)
}

func kmeansPlusPlus(vecs []float32, n, dim, k, iters int, seed uint64) (centroids []float32, assign []int) {
	rng := rand.New(rand.NewSource(int64(seed)))
	centroids = make([]float32, k*dim)
	// First centroid chosen uniformly at random.
	first := rng.Intn(n)
	copy(centroids[:dim], vecs[first*dim:(first+1)*dim])

	minDist := make([]float64, n)
	for i := range n {
		minDist[i] = float64(L2SqF32(vecs[i*dim:(i+1)*dim], centroids[:dim]))
	}
	for c := 1; c < k; c++ {
		total := 0.0
		for i := range n {
			total += minDist[i]
		}
		pick := rng.Intn(n)
		if total > 0 {
			target := rng.Float64() * total
			acc := 0.0
			for i := range n {
				acc += minDist[i]
				if acc >= target {
					pick = i
					break
				}
			}
		}
		cent := centroids[c*dim : (c+1)*dim]
		copy(cent, vecs[pick*dim:(pick+1)*dim])
		for i := range n {
			d := float64(L2SqF32(vecs[i*dim:(i+1)*dim], cent))
			if d < minDist[i] {
				minDist[i] = d
			}
		}
	}

	assign = make([]int, n)
	sums := make([]float64, k*dim)
	counts := make([]int, k)
	for iter := range iters {
		changed := false
		for i := range n {
			v := vecs[i*dim : (i+1)*dim]
			bestC := 0
			bestD := L2SqF32(v, centroids[:dim])
			for c := 1; c < k; c++ {
				d := L2SqF32(v, centroids[c*dim:(c+1)*dim])
				if d < bestD {
					bestD = d
					bestC = c
				}
			}
			if assign[i] != bestC {
				assign[i] = bestC
				changed = true
			}
		}
		if iter > 0 && !changed {
			break
		}
		clear(sums)
		clear(counts)
		for i := range n {
			c := assign[i]
			counts[c]++
			v := vecs[i*dim : (i+1)*dim]
			s := sums[c*dim : (c+1)*dim]
			for d := range dim {
				s[d] += float64(v[d])
			}
		}
		for c := range k {
			if counts[c] == 0 {
				continue
			}
			inv := 1.0 / float64(counts[c])
			cent := centroids[c*dim : (c+1)*dim]
			s := sums[c*dim : (c+1)*dim]
			for d := range dim {
				cent[d] = float32(s[d] * inv)
			}
		}
	}
	return centroids, assign
}

// SearchInto probes the top-nprobe closest coarse centroids using each list's
// rotated residual q - c_k and 4-vector register-unrolled FastScan SIMD,
// returning the top-k vector IDs and distances. When rawVecs != nil and
// rerank > k, the top-rerank candidates are reranked using exact distances.
// Zero heap allocations warm.
func (idx *IVFRaBitQ) SearchInto(
	query []float32,
	nprobe, k, rerank int,
	rawVecs []float32,
	dstIDs []uint32,
	dstDists []float32,
	scratch *IVFRaBitQScratch,
) ([]uint32, []float32, error) {
	if len(query) != idx.dim || k <= 0 || (rawVecs != nil && len(rawVecs) != idx.count*idx.dim) {
		return dstIDs[:0], dstDists[:0], ErrIVFRaBitQCorrupt
	}
	if idx.count == 0 {
		return dstIDs[:0], dstDists[:0], nil
	}
	if nprobe <= 0 {
		nprobe = 1
	}
	if nprobe > idx.kLists {
		nprobe = idx.kLists
	}
	candK := k
	if rawVecs != nil && rerank > candK {
		candK = rerank
	}
	if candK > idx.count {
		candK = idx.count
	}
	if k > candK {
		k = candK
	}
	if scratch == nil {
		var local IVFRaBitQScratch
		scratch = &local
	}
	if cap(scratch.rot) < idx.dim {
		scratch.rot = make([]float32, idx.dim)
	}
	if cap(scratch.planes) < 4*idx.words {
		scratch.planes = make([]uint64, 4*idx.words)
	}
	if cap(scratch.probeIDs) < nprobe {
		scratch.probeIDs = make([]int, 0, nprobe)
		scratch.probeD = make([]float32, 0, nprobe)
	}
	probeIDs := scratch.probeIDs[:0]
	probeD := scratch.probeD[:0]

	// 1. Find top-nprobe closest non-empty coarse centroids.
	worstP := float32(math.Inf(1))
	for c := range idx.kLists {
		if idx.listOffsets[c+1] <= idx.listOffsets[c] {
			continue
		}
		cent := idx.centroids[c*idx.dim : (c+1)*idx.dim]
		var d float32
		switch idx.metric {
		case MetricCosine:
			d = CosineF32(query, cent)
		case MetricInnerProduct:
			d = -DotF32(query, cent)
		default:
			d = L2SqF32(query, cent)
		}
		if d != d {
			continue
		}
		if len(probeD) == nprobe && d >= worstP {
			continue
		}
		pos := len(probeD)
		for pos > 0 && d < probeD[pos-1] {
			pos--
		}
		if len(probeD) < nprobe {
			probeD = append(probeD, 0)
			probeIDs = append(probeIDs, 0)
		}
		copy(probeD[pos+1:], probeD[pos:])
		copy(probeIDs[pos+1:], probeIDs[pos:])
		probeD[pos] = d
		probeIDs[pos] = c
		if len(probeD) == nprobe {
			worstP = probeD[nprobe-1]
		}
	}
	scratch.probeIDs = probeIDs
	scratch.probeD = probeD

	// Compute query raw norm once (only needed for cosine).
	var qRawNorm float32
	if idx.metric == MetricCosine {
		var qRawNormSq float64
		for d := range idx.dim {
			v := float64(query[d])
			qRawNormSq += v * v
		}
		qRawNorm = float32(math.Sqrt(qRawNormSq))
	}

	if cap(scratch.candIDs) < candK {
		scratch.candIDs = make([]uint32, 0, candK)
		scratch.candD = make([]float32, 0, candK)
	}
	candIDs := scratch.candIDs[:0]
	candD := scratch.candD[:0]
	worstC := float32(math.Inf(1))

	words := idx.words
	rot := scratch.rot[:idx.dim]
	planes := scratch.planes[:4*words]

	// 2. Scan each probed list with its rotated residual q - c_k using 4-vector FastScan.
	codes := idx.codes
	meta := idx.meta
	vecIDs := idx.vecIDs
	for _, cid := range probeIDs {
		start := int(idx.listOffsets[cid])
		end := int(idx.listOffsets[cid+1])
		if start >= end {
			continue
		}
		cent := idx.centroids[cid*idx.dim : (cid+1)*idx.dim]
		qNormSq, qDotC, twoLo, twoDelta, bias := idx.prepareListQuery(query, cent, rot, planes)

		slot := start
		switch idx.metric {
		case MetricL2:
			for ; slot+4 <= end; slot += 4 {
				rabitqFastScan4Impl(codes[slot*words:(slot+4)*words], planes, words, &scratch.dot4Buf)
				for j := range 4 {
					s := slot + j
					mOff := s * rabitqMetaFloats
					estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(scratch.dot4Buf[j]) - bias)
					d := meta[mOff+1] + qNormSq - 2.0*estDot
					if d < 0 {
						d = 0
					}
					if len(candD) == candK && d >= worstC {
						continue
					}
					candIDs, candD, worstC = insertTopK(candIDs, candD, candK, vecIDs[s], d)
				}
			}
			for ; slot < end; slot++ {
				dot4 := rabitqDot4Impl(codes[slot*words:(slot+1)*words], planes, words)
				mOff := slot * rabitqMetaFloats
				estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4) - bias)
				d := meta[mOff+1] + qNormSq - 2.0*estDot
				if d < 0 {
					d = 0
				}
				if len(candD) == candK && d >= worstC {
					continue
				}
				candIDs, candD, worstC = insertTopK(candIDs, candD, candK, vecIDs[slot], d)
			}
		case MetricCosine:
			dotXC := idx.dotXC
			for ; slot+4 <= end; slot += 4 {
				rabitqFastScan4Impl(codes[slot*words:(slot+4)*words], planes, words, &scratch.dot4Buf)
				for j := range 4 {
					s := slot + j
					mOff := s * rabitqMetaFloats
					estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(scratch.dot4Buf[j]) - bias)
					var xc float32
					if dotXC != nil {
						xc = dotXC[s]
					}
					denom := meta[mOff+3] * qRawNorm
					d := float32(1)
					if denom > 0 {
						d = 1.0 - (estDot+xc+qDotC)/denom
					}
					if len(candD) == candK && d >= worstC {
						continue
					}
					candIDs, candD, worstC = insertTopK(candIDs, candD, candK, vecIDs[s], d)
				}
			}
			for ; slot < end; slot++ {
				dot4 := rabitqDot4Impl(codes[slot*words:(slot+1)*words], planes, words)
				mOff := slot * rabitqMetaFloats
				estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4) - bias)
				var xc float32
				if dotXC != nil {
					xc = dotXC[slot]
				}
				denom := meta[mOff+3] * qRawNorm
				d := float32(1)
				if denom > 0 {
					d = 1.0 - (estDot+xc+qDotC)/denom
				}
				if len(candD) == candK && d >= worstC {
					continue
				}
				candIDs, candD, worstC = insertTopK(candIDs, candD, candK, vecIDs[slot], d)
			}
		default:
			for ; slot+4 <= end; slot += 4 {
				rabitqFastScan4Impl(codes[slot*words:(slot+4)*words], planes, words, &scratch.dot4Buf)
				for j := range 4 {
					s := slot + j
					mOff := s * rabitqMetaFloats
					estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(scratch.dot4Buf[j]) - bias)
					d := -(estDot + meta[mOff+3] + qDotC)
					if len(candD) == candK && d >= worstC {
						continue
					}
					candIDs, candD, worstC = insertTopK(candIDs, candD, candK, vecIDs[s], d)
				}
			}
			for ; slot < end; slot++ {
				dot4 := rabitqDot4Impl(codes[slot*words:(slot+1)*words], planes, words)
				mOff := slot * rabitqMetaFloats
				estDot := meta[mOff] * (twoLo*meta[mOff+2] + twoDelta*float32(dot4) - bias)
				d := -(estDot + meta[mOff+3] + qDotC)
				if len(candD) == candK && d >= worstC {
					continue
				}
				candIDs, candD, worstC = insertTopK(candIDs, candD, candK, vecIDs[slot], d)
			}
		}
	}
	scratch.candIDs = candIDs
	scratch.candD = candD

	// 3. Optional exact float32 reranking over top-candK candidates.
	if cap(dstIDs) < k {
		dstIDs = make([]uint32, 0, k)
	} else {
		dstIDs = dstIDs[:0]
	}
	if cap(dstDists) < k {
		dstDists = make([]float32, 0, k)
	} else {
		dstDists = dstDists[:0]
	}
	if rawVecs == nil || len(candIDs) == 0 {
		outN := min(k, len(candIDs))
		dstIDs = append(dstIDs, candIDs[:outN]...)
		dstDists = append(dstDists, candD[:outN]...)
		return dstIDs, dstDists, nil
	}
	worstR := float32(math.Inf(1))
	dim := idx.dim
	switch idx.metric {
	case MetricL2:
		for _, id := range candIDs {
			d := L2SqF32(rawVecs[int(id)*dim:(int(id)+1)*dim], query)
			if len(dstDists) == k && d >= worstR {
				continue
			}
			dstIDs, dstDists, worstR = insertTopK(dstIDs, dstDists, k, id, d)
		}
	case MetricCosine:
		for _, id := range candIDs {
			d := CosineF32(rawVecs[int(id)*dim:(int(id)+1)*dim], query)
			if len(dstDists) == k && d >= worstR {
				continue
			}
			dstIDs, dstDists, worstR = insertTopK(dstIDs, dstDists, k, id, d)
		}
	default:
		for _, id := range candIDs {
			d := -DotF32(rawVecs[int(id)*dim:(int(id)+1)*dim], query)
			if len(dstDists) == k && d >= worstR {
				continue
			}
			dstIDs, dstDists, worstR = insertTopK(dstIDs, dstDists, k, id, d)
		}
	}
	return dstIDs, dstDists, nil
}

func (idx *IVFRaBitQ) prepareListQuery(query, cent, rot []float32, planes []uint64) (qNormSq, qDotC, twoLo, twoDelta, bias float32) {
	clear(planes)
	var normSq, dotC float64
	for d := range idx.dim {
		qd := float64(query[d])
		cd := float64(cent[d])
		r := qd - cd
		rot[d] = float32(r)
		normSq += r * r
		dotC += qd * cd
	}
	rotateWithSigns(rot, idx.signs1, idx.signs2)

	qLo := float64(rot[0])
	qHi := qLo
	for d := 1; d < idx.dim; d++ {
		v := float64(rot[d])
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
	words := idx.words
	for d := range idx.dim {
		qi := 0
		if invDelta > 0 {
			qf := math.Round((float64(rot[d]) - qLo) * invDelta)
			if qf < 0 {
				qf = 0
			} else if qf > 15 {
				qf = 15
			}
			qi = int(qf)
		}
		sumQ += int64(qi)
		w := d >> 6
		bit := uint64(1) << uint(d&63)
		if qi&1 != 0 {
			planes[w] |= bit
		}
		if qi&2 != 0 {
			planes[words+w] |= bit
		}
		if qi&4 != 0 {
			planes[2*words+w] |= bit
		}
		if qi&8 != 0 {
			planes[3*words+w] |= bit
		}
	}
	return float32(normSq), float32(dotC), float32(2.0 * qLo), float32(2.0 * qDelta), float32(qLo*float64(idx.dim) + qDelta*float64(sumQ))
}

func rabitqFastScan4Scalar(codes4, planes []uint64, words int, out *[4]uint32) {
	var t [4][4]int
	p0 := planes[0:words]
	p1 := planes[words : 2*words]
	p2 := planes[2*words : 3*words]
	p3 := planes[3*words : 4*words]
	c0 := codes4[0:words]
	c1 := codes4[words : 2*words]
	c2 := codes4[2*words : 3*words]
	c3 := codes4[3*words : 4*words]
	for w := range words {
		q0, q1, q2, q3 := p0[w], p1[w], p2[w], p3[w]
		a := c0[w]
		t[0][0] += bits.OnesCount64(a & q0)
		t[0][1] += bits.OnesCount64(a & q1)
		t[0][2] += bits.OnesCount64(a & q2)
		t[0][3] += bits.OnesCount64(a & q3)
		b := c1[w]
		t[1][0] += bits.OnesCount64(b & q0)
		t[1][1] += bits.OnesCount64(b & q1)
		t[1][2] += bits.OnesCount64(b & q2)
		t[1][3] += bits.OnesCount64(b & q3)
		c := c2[w]
		t[2][0] += bits.OnesCount64(c & q0)
		t[2][1] += bits.OnesCount64(c & q1)
		t[2][2] += bits.OnesCount64(c & q2)
		t[2][3] += bits.OnesCount64(c & q3)
		d := c3[w]
		t[3][0] += bits.OnesCount64(d & q0)
		t[3][1] += bits.OnesCount64(d & q1)
		t[3][2] += bits.OnesCount64(d & q2)
		t[3][3] += bits.OnesCount64(d & q3)
	}
	for j := range 4 {
		out[j] = uint32(t[j][0] + (t[j][1] << 1) + (t[j][2] << 2) + (t[j][3] << 3))
	}
}

func insertTopK(ids []uint32, dists []float32, k int, id uint32, d float32) ([]uint32, []float32, float32) {
	if d != d || (len(dists) == k && d >= dists[k-1]) {
		if len(dists) == k {
			return ids, dists, dists[k-1]
		}
		return ids, dists, float32(math.Inf(1))
	}
	pos := len(dists)
	for pos > 0 && d < dists[pos-1] {
		pos--
	}
	if len(dists) < k {
		dists = append(dists, 0)
		ids = append(ids, 0)
	}
	copy(dists[pos+1:], dists[pos:])
	copy(ids[pos+1:], ids[pos:])
	dists[pos] = d
	ids[pos] = id
	if len(dists) == k {
		return ids, dists, dists[k-1]
	}
	return ids, dists, float32(math.Inf(1))
}

// MarshalAppend serializes idx as a fail-closed, Castagnoli CRC32C-checked IVR1 frame.
func (idx *IVFRaBitQ) MarshalAppend(dst []byte) []byte {
	var flags uint8
	if len(idx.dotXC) > 0 {
		flags = ivrFlagHasDotXC
	}
	payloadLen := idx.kLists*idx.dim*4 + (idx.kLists+1)*4 + idx.count*4 + idx.count*idx.words*8 + idx.count*rabitqMetaFloats*4 + len(idx.dotXC)*4
	start := len(dst)
	if cap(dst)-start < ivrHdrLen+payloadLen {
		grown := make([]byte, start+ivrHdrLen+payloadLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+ivrHdrLen+payloadLen]
	}
	hdr := dst[start : start+ivrHdrLen]
	hdr[0] = ivrMagic0
	hdr[1] = ivrMagic1
	hdr[2] = ivrMagic2
	hdr[3] = ivrMagic3
	hdr[4] = ivrVersion
	hdr[5] = byte(idx.metric)
	hdr[6] = flags
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(idx.dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(idx.words))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(idx.kLists))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(idx.count))
	binary.LittleEndian.PutUint64(hdr[24:32], idx.seed)
	pos := start + ivrHdrLen
	for _, v := range idx.centroids {
		binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(v))
		pos += 4
	}
	for _, o := range idx.listOffsets {
		binary.LittleEndian.PutUint32(dst[pos:], o)
		pos += 4
	}
	for _, id := range idx.vecIDs {
		binary.LittleEndian.PutUint32(dst[pos:], id)
		pos += 4
	}
	for _, cw := range idx.codes {
		binary.LittleEndian.PutUint64(dst[pos:], cw)
		pos += 8
	}
	for _, m := range idx.meta {
		binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(m))
		pos += 4
	}
	for _, v := range idx.dotXC {
		binary.LittleEndian.PutUint32(dst[pos:], math.Float32bits(v))
		pos += 4
	}
	binary.LittleEndian.PutUint32(hdr[32:36], crc32.Checksum(dst[start+ivrHdrLen:pos], rabitqCastagnoli))
	return dst
}

// UnmarshalIVFRaBitQ strictly validates and decodes an IVR1 frame.
func UnmarshalIVFRaBitQ(src []byte) (*IVFRaBitQ, error) {
	if len(src) < ivrHdrLen ||
		src[0] != ivrMagic0 || src[1] != ivrMagic1 || src[2] != ivrMagic2 || src[3] != ivrMagic3 ||
		src[4] != ivrVersion || (src[6]&^ivrFlagHasDotXC) != 0 || src[7] != 0 {
		return nil, ErrIVFRaBitQCorrupt
	}
	metric := Metric(src[5])
	hasDotXC := (src[6] & ivrFlagHasDotXC) != 0
	dim := int(binary.LittleEndian.Uint32(src[8:12]))
	words := int(binary.LittleEndian.Uint32(src[12:16]))
	kLists := int(binary.LittleEndian.Uint32(src[16:20]))
	count := int(binary.LittleEndian.Uint32(src[20:24]))
	seed := binary.LittleEndian.Uint64(src[24:32])
	wantSum := binary.LittleEndian.Uint32(src[32:36])
	if !metric.Valid() || dim <= 0 || dim > maxAllowedDim || words != (dim+63)/64 || kLists <= 0 || count < 0 || seed == 0 {
		return nil, ErrIVFRaBitQCorrupt
	}
	var dotXCLen uint64
	if hasDotXC {
		if metric != MetricCosine {
			return nil, ErrIVFRaBitQCorrupt
		}
		dotXCLen = uint64(count) * 4
	}
	payloadLen := uint64(kLists)*uint64(dim)*4 + uint64(kLists+1)*4 + uint64(count)*4 + uint64(count)*uint64(words)*8 + uint64(count)*rabitqMetaFloats*4 + dotXCLen
	if uint64(len(src)-ivrHdrLen) != payloadLen {
		return nil, ErrIVFRaBitQCorrupt
	}
	if crc32.Checksum(src[ivrHdrLen:], rabitqCastagnoli) != wantSum {
		return nil, ErrIVFRaBitQCorrupt
	}
	pos := ivrHdrLen
	centroids := make([]float32, kLists*dim)
	for i := range centroids {
		v := math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
		if !isFiniteF32(v) {
			return nil, ErrIVFRaBitQCorrupt
		}
		centroids[i] = v
		pos += 4
	}
	listOffsets := make([]uint32, kLists+1)
	for i := range listOffsets {
		listOffsets[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && listOffsets[i] < listOffsets[i-1] {
			return nil, ErrIVFRaBitQCorrupt
		}
	}
	if listOffsets[0] != 0 || int(listOffsets[kLists]) != count {
		return nil, ErrIVFRaBitQCorrupt
	}
	seenIDs := make([]uint64, (uint64(count)+63)/64)
	vecIDs := make([]uint32, count)
	for i := range vecIDs {
		id := binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if int(id) >= count {
			return nil, ErrIVFRaBitQCorrupt
		}
		mask := uint64(1) << (id & 63)
		if seenIDs[id>>6]&mask != 0 {
			return nil, ErrIVFRaBitQCorrupt
		}
		seenIDs[id>>6] |= mask
		vecIDs[i] = id
	}
	codes := make([]uint64, count*words)
	for i := range codes {
		codes[i] = binary.LittleEndian.Uint64(src[pos:])
		pos += 8
	}
	meta := make([]float32, count*rabitqMetaFloats)
	for i := range meta {
		v := math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
		if !isFiniteF32(v) {
			return nil, ErrIVFRaBitQCorrupt
		}
		meta[i] = v
		pos += 4
	}
	for i := range count {
		mOff := i * rabitqMetaFloats
		if meta[mOff+1] < 0 || meta[mOff+2] < 0 {
			return nil, ErrIVFRaBitQCorrupt
		}
		if metric == MetricCosine && meta[mOff+3] < 0 {
			return nil, ErrIVFRaBitQCorrupt
		}
	}
	var dotXC []float32
	if hasDotXC {
		dotXC = make([]float32, count)
		for i := range dotXC {
			v := math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
			if !isFiniteF32(v) {
				return nil, ErrIVFRaBitQCorrupt
			}
			dotXC[i] = v
			pos += 4
		}
	}
	return &IVFRaBitQ{
		dim:         dim,
		words:       words,
		kLists:      kLists,
		count:       count,
		metric:      metric,
		seed:        seed,
		centroids:   centroids,
		listOffsets: listOffsets,
		vecIDs:      vecIDs,
		codes:       codes,
		meta:        meta,
		dotXC:       dotXC,
		signs1:      buildRaBitQSigns(dim, seed^0x517cc1b727220a95),
		signs2:      buildRaBitQSigns(dim, seed^0x6c62272e07bb0142),
	}, nil
}

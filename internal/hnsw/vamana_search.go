package hnsw

import (
	"encoding/binary"
	"math"
)

func (v *VamanaRaBitQ) prepareQuery(q *RaBitQExQuery, query []float32) error {
	if !v.zeroCopy {
		return v.quant.PrepareQueryInto(q, query)
	}
	return q.prepare(query, v.dim, v.bits, v.byteGroups, v.centroid, v.signs1, v.signs2)
}

func (v *VamanaRaBitQ) degreeAt(id int) int {
	if v.zeroCopy {
		return int(v.rawDegrees[id])
	}
	return int(v.degrees[id])
}

func (v *VamanaRaBitQ) neighborAt(base, j int) uint32 {
	if v.zeroCopy {
		off := (base + j) * 4
		return binary.LittleEndian.Uint32(v.rawAdj[off : off+4])
	}
	return v.adj[base+j]
}

func (v *VamanaRaBitQ) scoreBatchInto(q *RaBitQExQuery, ids []uint32, dst []float32) []float32 {
	n := len(ids)
	dst = dst[:n]
	if n == 0 {
		return dst
	}
	byteGroups := v.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	out := &q.scanOut
	metric := v.metric
	var blocks []byte
	var qMeta []float32
	var rawMeta []byte
	zeroCopy := v.zeroCopy
	if zeroCopy {
		blocks = v.rawBlocks
		rawMeta = v.rawMeta
	} else {
		blocks = v.quant.blocks
		qMeta = v.quant.meta
	}
	lutLen := byteGroups * 32
	if len(lut) < lutLen {
		return dst
	}
	lut = lut[:lutLen:lutLen]

	// Score sorted ascending ids: for blocks with >= 3 active neighbors use the
	// 16-vector SIMD LUT FastScan kernel; for sparse 1–2 neighbor hits score
	// only the active lanes directly (fusing 2-lane hits to load LUT once per
	// byteGroup while producing bit-exact identical integer sums).
	for i := 0; i < n; {
		bi := int(ids[i] >> 4)
		end := i + 1
		for end < n && int(ids[end]>>4) == bi {
			end++
		}
		blk := blocks[bi*blkSize : (bi+1)*blkSize : (bi+1)*blkSize]
		runLen := end - i
		if runLen >= 3 {
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			for ; i < end; i++ {
				id := ids[i]
				lane := id & 15
				var factor, normSq, rawNorm float32
				if zeroCopy {
					off := int(id) * (rabitqExMetaFloats * 4)
					m := rawMeta[off : off+12]
					factor = math.Float32frombits(binary.LittleEndian.Uint32(m[0:4]))
					normSq = math.Float32frombits(binary.LittleEndian.Uint32(m[4:8]))
					rawNorm = math.Float32frombits(binary.LittleEndian.Uint32(m[8:12]))
				} else {
					mOff := int(id) * rabitqExMetaFloats
					m := qMeta[mOff : mOff+3]
					factor, normSq, rawNorm = m[0], m[1], m[2]
				}
				estDot := factor * (lutDelta*float32(out[lane]) + lutBias)
				dst[i] = vvr1DistFromEstDot(metric, estDot, normSq, rawNorm, qNormSq, qRawNorm)
			}
			continue
		}
		if runLen == 2 {
			id0, id1 := ids[i], ids[i+1]
			lane0, lane1 := int(id0&15), int(id1&15)
			var acc0, acc1 uint32
			bp := blk
			lp := lut
			for len(bp) >= 16 && len(lp) >= 32 {
				b0 := bp[lane0]
				b1 := bp[lane1]
				tab := lp[:32]
				acc0 += uint32(tab[int(b0&0x0f)]) + uint32(tab[16+int(b0>>4)])
				acc1 += uint32(tab[int(b1&0x0f)]) + uint32(tab[16+int(b1>>4)])
				if len(bp) <= 16 || len(lp) <= 32 {
					break
				}
				bp = bp[16:]
				lp = lp[32:]
			}
			var f0, ns0, rn0, f1, ns1, rn1 float32
			if zeroCopy {
				o0 := int(id0) * (rabitqExMetaFloats * 4)
				m0 := rawMeta[o0 : o0+12]
				f0 = math.Float32frombits(binary.LittleEndian.Uint32(m0[0:4]))
				ns0 = math.Float32frombits(binary.LittleEndian.Uint32(m0[4:8]))
				rn0 = math.Float32frombits(binary.LittleEndian.Uint32(m0[8:12]))
				o1 := int(id1) * (rabitqExMetaFloats * 4)
				m1 := rawMeta[o1 : o1+12]
				f1 = math.Float32frombits(binary.LittleEndian.Uint32(m1[0:4]))
				ns1 = math.Float32frombits(binary.LittleEndian.Uint32(m1[4:8]))
				rn1 = math.Float32frombits(binary.LittleEndian.Uint32(m1[8:12]))
			} else {
				o0 := int(id0) * rabitqExMetaFloats
				m0 := qMeta[o0 : o0+3]
				f0, ns0, rn0 = m0[0], m0[1], m0[2]
				o1 := int(id1) * rabitqExMetaFloats
				m1 := qMeta[o1 : o1+3]
				f1, ns1, rn1 = m1[0], m1[1], m1[2]
			}
			dst[i] = vvr1DistFromEstDot(metric, f0*(lutDelta*float32(acc0)+lutBias), ns0, rn0, qNormSq, qRawNorm)
			dst[i+1] = vvr1DistFromEstDot(metric, f1*(lutDelta*float32(acc1)+lutBias), ns1, rn1, qNormSq, qRawNorm)
			i += 2
			continue
		}
		id := ids[i]
		lane := int(id & 15)
		var acc0, acc1, acc2, acc3 uint32
		bp := blk[lane:]
		lp := lut
		for len(bp) >= 64 && len(lp) >= 128 {
			b0, b1, b2, b3 := bp[0], bp[16], bp[32], bp[48]
			tab := lp[:128]
			acc0 += uint32(tab[int(b0&0x0f)]) + uint32(tab[16+int(b0>>4)])
			acc1 += uint32(tab[32+int(b1&0x0f)]) + uint32(tab[48+int(b1>>4)])
			acc2 += uint32(tab[64+int(b2&0x0f)]) + uint32(tab[80+int(b2>>4)])
			acc3 += uint32(tab[96+int(b3&0x0f)]) + uint32(tab[112+int(b3>>4)])
			if len(bp) <= 64 || len(lp) <= 128 {
				bp, lp = nil, nil
				break
			}
			bp = bp[64:]
			lp = lp[128:]
		}
		acc := (acc0 + acc1) + (acc2 + acc3)
		for len(bp) > 0 && len(lp) >= 32 {
			b := bp[0]
			tab := lp[:32]
			acc += uint32(tab[int(b&0x0f)]) + uint32(tab[16+int(b>>4)])
			if len(bp) <= 16 || len(lp) <= 32 {
				break
			}
			bp = bp[16:]
			lp = lp[32:]
		}
		var factor, normSq, rawNorm float32
		if zeroCopy {
			off := int(id) * (rabitqExMetaFloats * 4)
			m := rawMeta[off : off+12]
			factor = math.Float32frombits(binary.LittleEndian.Uint32(m[0:4]))
			normSq = math.Float32frombits(binary.LittleEndian.Uint32(m[4:8]))
			rawNorm = math.Float32frombits(binary.LittleEndian.Uint32(m[8:12]))
		} else {
			mOff := int(id) * rabitqExMetaFloats
			m := qMeta[mOff : mOff+3]
			factor, normSq, rawNorm = m[0], m[1], m[2]
		}
		estDot := factor * (lutDelta*float32(acc) + lutBias)
		dst[i] = vvr1DistFromEstDot(metric, estDot, normSq, rawNorm, qNormSq, qRawNorm)
		i++
	}
	return dst
}

func vvr1DistFromEstDot(metric Metric, estDot, normSq, rawNorm, qNormSq, qRawNorm float32) float32 {
	switch metric {
	case MetricL2:
		d := normSq + qNormSq - 2.0*estDot
		if d < 0 {
			return 0
		}
		return d
	case MetricCosine:
		denom := rawNorm * qRawNorm
		if denom <= 0 {
			return 1
		}
		return 1.0 - estDot/denom
	default:
		return -estDot
	}
}

func insertionSortUint32(a []uint32) {
	for i := 1; i < len(a); i++ {
		x := a[i]
		j := i - 1
		for j >= 0 && a[j] > x {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = x
	}
}

func (v *VamanaRaBitQ) beamSearchFastScan(query []float32, ef int, sc *VamanaRaBitQScratch) error {
	if err := v.prepareQuery(&sc.rq, query); err != nil {
		return err
	}
	sc.prepare(v.count, ef, v.maxDegree)

	// Score entry point via FastScan.
	sc.nbrIDs = append(sc.nbrIDs, v.entryPoint)
	sc.nbrDists = sc.nbrDists[:1]
	v.scoreBatchInto(&sc.rq, sc.nbrIDs, sc.nbrDists)
	sc.visited[v.entryPoint] = sc.gen
	sc.beam = append(sc.beam, vvr1Cand{id: v.entryPoint, dist: sc.nbrDists[0]})
	sc.expanded = append(sc.expanded, false)

	beam := sc.beam
	expanded := sc.expanded
	visited := sc.visited
	gen := sc.gen
	maxDeg := v.maxDegree
	nbrIDs := sc.nbrIDs
	nbrDists := sc.nbrDists

	for {
		cur := -1
		for i := range beam {
			if !expanded[i] {
				cur = i
				break
			}
		}
		if cur < 0 {
			break
		}
		expanded[cur] = true
		u := int(beam[cur].id)
		base := u * maxDeg
		deg := v.degreeAt(u)

		nbrIDs = nbrIDs[:0]
		for j := range deg {
			nid := v.neighborAt(base, j)
			if visited[nid] == gen {
				continue
			}
			visited[nid] = gen
			nbrIDs = append(nbrIDs, nid)
		}
		if len(nbrIDs) == 0 {
			continue
		}
		if len(nbrIDs) > 1 {
			insertionSortUint32(nbrIDs)
		}
		nbrDists = nbrDists[:len(nbrIDs)]
		v.scoreBatchInto(&sc.rq, nbrIDs, nbrDists)

		for i, nid := range nbrIDs {
			d := nbrDists[i]
			if d != d {
				continue
			}
			if len(beam) == ef && d >= beam[ef-1].dist {
				continue
			}
			pos := len(beam)
			for pos > 0 && d < beam[pos-1].dist {
				pos--
			}
			if len(beam) < ef {
				beam = append(beam, vvr1Cand{})
				expanded = append(expanded, false)
			}
			copy(beam[pos+1:], beam[pos:])
			copy(expanded[pos+1:], expanded[pos:])
			beam[pos] = vvr1Cand{id: nid, dist: d}
			expanded[pos] = false
		}
	}
	sc.beam = beam
	sc.expanded = expanded
	sc.nbrIDs = nbrIDs
	sc.nbrDists = nbrDists
	return nil
}

// SearchInto executes single-pass RaBitQ-ex FastScan greedy beam search into
// caller-owned dstIDs and dstDists. Strictly zero allocations once sc, dstIDs,
// and dstDists are warmed.
func (v *VamanaRaBitQ) SearchInto(query []float32, k, ef int, sc *VamanaRaBitQScratch, dstIDs []uint32, dstDists []float32) ([]uint32, []float32, error) {
	if k <= 0 || v.count == 0 {
		return dstIDs[:0], dstDists[:0], nil
	}
	if len(query) != v.dim || sc == nil {
		return dstIDs[:0], dstDists[:0], ErrVVR1Corrupt
	}
	if k > v.count {
		k = v.count
	}
	if ef < k {
		ef = k
	}
	if err := v.beamSearchFastScan(query, ef, sc); err != nil {
		return dstIDs[:0], dstDists[:0], err
	}
	nOut := min(k, len(sc.beam))
	if cap(dstIDs) < nOut {
		dstIDs = make([]uint32, nOut)
	} else {
		dstIDs = dstIDs[:nOut]
	}
	if cap(dstDists) < nOut {
		dstDists = make([]float32, nOut)
	} else {
		dstDists = dstDists[:nOut]
	}
	for i := range nOut {
		dstIDs[i] = sc.beam[i].id
		d := sc.beam[i].dist
		if v.metric == MetricL2 {
			if d <= 0 {
				d = 0
			} else {
				d = float32(math.Sqrt(float64(d)))
			}
		}
		dstDists[i] = d
	}
	return dstIDs, dstDists, nil
}

// SearchRerankInto executes single-pass RaBitQ-ex FastScan beam search with beam
// width ef, then reranks the top min(rerank, ef) candidates using exact float32
// vectors (contiguous row-major len = v.Len()*v.Dim). Zero allocations warm.
func (v *VamanaRaBitQ) SearchRerankInto(query, exactVecs []float32, k, ef, rerank int, sc *VamanaRaBitQScratch, dstIDs []uint32, dstDists []float32) ([]uint32, []float32, error) {
	if k <= 0 || v.count == 0 {
		return dstIDs[:0], dstDists[:0], nil
	}
	if len(query) != v.dim || len(exactVecs) != v.count*v.dim || sc == nil {
		return dstIDs[:0], dstDists[:0], ErrVVR1Corrupt
	}
	if k > v.count {
		k = v.count
	}
	if ef < k {
		ef = k
	}
	if rerank < k {
		rerank = k
	}
	if rerank > ef {
		ef = rerank
	}
	if err := v.beamSearchFastScan(query, ef, sc); err != nil {
		return dstIDs[:0], dstDists[:0], err
	}
	nCand := min(rerank, len(sc.beam))
	if cap(sc.rerankBuf) < nCand {
		sc.rerankBuf = make([]vvr1Cand, nCand)
	} else {
		sc.rerankBuf = sc.rerankBuf[:nCand]
	}
	dim := v.dim
	for i := range nCand {
		id := sc.beam[i].id
		off := int(id) * dim
		d := vvr1ExactDist(v.metric, query, exactVecs[off:off+dim])
		sc.rerankBuf[i] = vvr1Cand{id: id, dist: d}
	}
	// Insertion sort / partial select top k.
	for i := 1; i < nCand; i++ {
		c := sc.rerankBuf[i]
		j := i - 1
		for j >= 0 && (c.dist < sc.rerankBuf[j].dist || (c.dist == sc.rerankBuf[j].dist && c.id < sc.rerankBuf[j].id)) {
			sc.rerankBuf[j+1] = sc.rerankBuf[j]
			j--
		}
		sc.rerankBuf[j+1] = c
	}
	nOut := min(k, nCand)
	if cap(dstIDs) < nOut {
		dstIDs = make([]uint32, nOut)
	} else {
		dstIDs = dstIDs[:nOut]
	}
	if cap(dstDists) < nOut {
		dstDists = make([]float32, nOut)
	} else {
		dstDists = dstDists[:nOut]
	}
	for i := range nOut {
		dstIDs[i] = sc.rerankBuf[i].id
		dstDists[i] = sc.rerankBuf[i].dist
	}
	return dstIDs, dstDists, nil
}

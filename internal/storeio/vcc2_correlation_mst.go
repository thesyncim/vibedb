package storeio

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"math/bits"
	"slices"
)

const (
	vcc2Magic0      = 'V'
	vcc2Magic1      = 'C'
	vcc2Magic2      = 'C'
	vcc2Magic3      = '2'
	vcc2Version     = 1
	vcc2HeaderLen   = 24
	vcc2DirEntryLen = 20
	vcc2TrailerLen  = 4
	vcc2MaxRows     = 1 << 24
	vcc2SampleRows  = 256

	// Extended VCC2 column encodings (strictly backward-compatible with vcc1 VCCEnc*).
	VCCEncIntFORRANS        uint8 = 20
	VCCEncIntDeltaFORRANS   uint8 = 21
	VCCEncIntDictRANS       uint8 = 22
	VCCEncIntAffineV2       uint8 = 23
	VCCEncStrRawRANS        uint8 = 24
	VCCEncStrDictRANS       uint8 = 25
	VCCEncStrFDFromDictRANS uint8 = 26
	VCCEncStrHexPack        uint8 = 27
	VCCEncStrDotQuad        uint8 = 28

	// Sub-mode flags for extended VCC2 encodings.
	vcc2IntFORFlagU8 uint8 = 1 << 0

	vcc2DeltaOrder2 uint8 = 1 << 0
	vcc2DeltaRANS   uint8 = 1 << 1
	vcc2DeltaU8     uint8 = 1 << 2

	vcc2AffFlagRound uint8 = 1 << 0
	vcc2AffFlagRANS  uint8 = 1 << 1
	vcc2AffFlagU8    uint8 = 1 << 2

	vcc2StrDictModeU8RANS      uint8 = 0
	vcc2StrDictModeU16Split    uint8 = 1
	vcc2StrDictModeBitpack     uint8 = 2
	vcc2StrDictModeBitpackRANS uint8 = 3

	vcc2StrRawOffRaw   uint8 = 0
	vcc2StrRawOffFixed uint8 = 1
	vcc2StrRawOffU8    uint8 = 2

	vcc2FDFlagMapRANS uint8 = 1 << 0
	vcc2FDFlagExcRANS uint8 = 1 << 1

	vcc2HexFlagUpper    uint8 = 1 << 0
	vcc2HexFlagFixedLen uint8 = 1 << 1
	vcc2HexFlagHasDash  uint8 = 1 << 2
)

var (
	// ErrVCC2Corrupt is returned on any magic, version, bounds, CRC32C, or inner encoding error.
	ErrVCC2Corrupt = errors.New("storeio: corrupt VCC2 correlation frame")
	// ErrVCC2Cycle is returned when a directory contains a parent-link cycle.
	ErrVCC2Cycle = errors.New("storeio: cycle detected in VCC2 MST directory")
	// ErrVCC2InvalidInput is returned on empty/mismatched encoder input.
	ErrVCC2InvalidInput = errors.New("storeio: invalid VCC2 encode input")
)

// Canonical aliases unifying VCC2 MST types with the single VCC engine namespace.
type (
	VCCColKind       = VCC2ColKind
	VCCColumnInput   = VCC2ColumnInput
	VCCEdgeDesc      = VCC2EdgeDesc
	VCCPlan          = VCC2Plan
	VCCEncodeScratch = VCC2EncodeScratch
	VCCDecodeScratch = VCC2DecodeScratch
	VCCView          = VCC2View
)

// VCC2ColKind identifies the physical type of one column inside a VCC2 frame.
type VCC2ColKind uint8

const (
	VCC2Int64 VCC2ColKind = iota + 1
	VCC2String
)

// VCC2ColumnInput supplies dense column data for automatic MST compression.
type VCC2ColumnInput struct {
	Kind    VCC2ColKind
	Ints    []int64
	Strings [][]byte
}

// VCC2EdgeDesc summarizes the chosen MST encoding for one column.
type VCC2EdgeDesc struct {
	Col         int
	Kind        VCC2ColKind
	Parent      int // -1 for root
	Encoding    uint8
	Mul         int64
	Div         uint32
	IndepBytes  int
	ActualBytes int
	SavedBytes  int
}

// VCC2Plan is the acyclic Maximum Spanning Forest plan produced by AnalyzeVCC2MST.
type VCC2Plan struct {
	ColCount    int
	SampleRows  int
	Edges       []VCC2EdgeDesc
	DecodeOrder []int
}

// VCC2EncodeScratch holds reusable buffers for zero-churn VCC2 analysis and encoding.
type VCC2EncodeScratch struct {
	dictHash  []uint32
	dictOff   []uint32
	dictBuf   []byte
	colCodes  [VCCMaxCols][]uint16
	colDictN  [VCCMaxCols]int
	colIsDict [VCCMaxCols]bool
	resTmp    []uint64
	excRows   []uint32
	excVals   []int64
	excCodes  []uint16
	fdCounts  []uint32
	fdTopCode []uint16
	fdTopCnt  []uint32
	fdBest    []uint16
	payload   []byte
	tmpBuf    []byte
	indepBuf  []byte
	rans      RANSScratch
	ransBuf   []byte
	ransBuf2  []byte
	candBuf   []byte
	candBuf2  []byte
	deltaBuf  []int64
	u8Buf     []byte
	u8Buf2    []byte
	planeLo   []byte
	planeHi   []byte
	intDict   []int64
	intHash   []uint32
	intCodes  []uint16
	fdSeen    []bool
	fdLens    []uint32
	fdIdx     []int
}

// VCC2DecodeScratch holds reusable per-column buffers for 0 B/op, 0 allocs/op warm decoding.
type VCC2DecodeScratch struct {
	ints     [VCCMaxCols][]int64
	codes    [VCCMaxCols][]uint16
	seen     [VCCMaxCols]bool
	rans     RANSScratch
	ransBuf  []byte
	ransBuf2 []byte
	tmpBuf   []byte
}

type vcc2CandidateEdge struct {
	parent int
	child  int
	enc    uint8
	mul    int64
	div    uint32
	saving int
}

// --- <50 µs 256-Row Sample Analyzer & Optimal Acyclic MST --------------------

func vcc2SampleIndices(rows int, dst *[vcc2SampleRows]int) int {
	if rows <= vcc2SampleRows {
		for i := range rows {
			dst[i] = i
		}
		return rows
	}
	step := rows / vcc2SampleRows
	if step > 1 && step&1 == 0 {
		step--
	}
	if step < 1 {
		step = 1
	}
	n := 0
	for i := 0; i < rows && n < vcc2SampleRows; i += step {
		dst[n] = i
		n++
	}
	return n
}

func vcc2AffinePredict(x int64, mul int64, div uint32, bias int64) int64 {
	return vcc2AffinePredictMode(x, mul, div, bias, false)
}

func vcc2AffinePredictMode(x int64, mul int64, div uint32, bias int64, roundHalf bool) int64 {
	if div <= 1 {
		return int64(uint64(mul)*uint64(x) + uint64(bias))
	}
	// Fast single-instruction 64-bit signed multiply-divide when |x|*|mul| fits in int64.
	if x >= -(1<<42) && x <= (1<<42) && mul >= -(1<<20) && mul <= (1<<20) {
		prod := x * mul
		d := int64(div)
		if roundHalf {
			if prod >= 0 {
				prod += d / 2
			} else {
				prod -= d / 2
			}
		}
		return int64(uint64(prod/d) + uint64(bias))
	}
	// Overflow-safe rational multiply-divide using 128-bit product.
	neg := (x < 0) != (mul < 0)
	var ax, am uint64
	if x < 0 {
		ax = uint64(-x)
	} else {
		ax = uint64(x)
	}
	if mul < 0 {
		am = uint64(-mul)
	} else {
		am = uint64(mul)
	}
	hi, lo := bits.Mul64(ax, am)
	d := uint64(div)
	q, rem := bits.Div64(hi%d, lo, d)
	if roundHalf && rem >= d-d/2 {
		q++
	}
	if neg {
		return int64(uint64(-int64(q)) + uint64(bias))
	}
	return int64(q + uint64(bias))
}

func vcc2EstimateAffine(
	pVals, cVals []int64,
	sampIdx *[vcc2SampleRows]int,
	sampN, totalRows int,
	indepBytes int,
	mul int64,
	div uint32,
) (estBytes int, ok bool) {
	if sampN < 2 {
		return 0, false
	}
	// Fast 16-row early bailout: if residual span already cannot beat indepBytes,
	// skip the remaining 240 rows immediately.
	// Try both truncation and round-half-up when div > 1.
	best := indepBytes
	found := false
	rounds := [2]bool{false, true}
	nRounds := 1
	if div > 1 {
		nRounds = 2
	}
	for ri := range nRounds {
		rh := rounds[ri]
		var mn, mx int64
		probe := min(sampN, 16)
		for i := range probe {
			r := sampIdx[i]
			diff := cVals[r] - vcc2AffinePredictMode(pVals[r], mul, div, 0, rh)
			if i == 0 {
				mn, mx = diff, diff
			} else if diff < mn {
				mn = diff
			} else if diff > mx {
				mx = diff
			}
		}
		span := uint64(mx) - uint64(mn)
		if bw := bits.Len64(span); bw >= 64 || 26+vccPackedBytes(totalRows, uint8(bw)) >= best {
			continue
		}
		for i := probe; i < sampN; i++ {
			r := sampIdx[i]
			diff := cVals[r] - vcc2AffinePredictMode(pVals[r], mul, div, 0, rh)
			if diff < mn {
				mn = diff
			} else if diff > mx {
				mx = diff
			}
		}
		span = uint64(mx) - uint64(mn)
		bw := bits.Len64(span)
		if bw >= 64 {
			continue
		}
		est := 26 + vccPackedBytes(totalRows, uint8(bw))
		if rh {
			est += 5 // AffineV2 header delta
		}
		if est < best {
			best = est
			found = true
		}
	}
	if !found {
		return 0, false
	}
	return best, true
}

func vcc2SampleDict(
	strs [][]byte,
	sampIdx *[vcc2SampleRows]int,
	sampN int,
	codes *[vcc2SampleRows]uint16,
	sc *VCC2EncodeScratch,
) (uniq int, totalRaw int, uniqBytes int, ok bool) {
	if len(sc.dictHash) < 512 {
		sc.dictHash = make([]uint32, 512)
	} else {
		clear(sc.dictHash)
	}
	sc.dictOff = append(sc.dictOff[:0], 0)
	sc.dictBuf = sc.dictBuf[:0]
	mask := uint32(len(sc.dictHash) - 1)
	for i := range sampN {
		v := strs[sampIdx[i]]
		totalRaw += len(v)
		h := vcc2HashBytes(v) & mask
		found := false
		for {
			slot := sc.dictHash[h]
			if slot == 0 {
				break
			}
			idx := slot - 1
			s, e := sc.dictOff[idx], sc.dictOff[idx+1]
			if bytes.Equal(sc.dictBuf[s:e], v) {
				codes[i] = uint16(idx)
				found = true
				break
			}
			h = (h + 1) & mask
		}
		if !found {
			idx := len(sc.dictOff) - 1
			if idx >= 65535 {
				return 0, totalRaw, 0, false
			}
			if (idx+2)*2 > len(sc.dictHash) {
				vcc2GrowDictHash(sc)
				mask = uint32(len(sc.dictHash) - 1)
				h = vcc2HashBytes(v) & mask
				for sc.dictHash[h] != 0 {
					h = (h + 1) & mask
				}
			}
			sc.dictBuf = append(sc.dictBuf, v...)
			sc.dictOff = append(sc.dictOff, uint32(len(sc.dictBuf)))
			sc.dictHash[h] = uint32(idx) + 1
			codes[i] = uint16(idx)
		}
	}
	return len(sc.dictOff) - 1, totalRaw, len(sc.dictBuf), true
}

func vcc2EstimateStrFD(
	pCodes, cCodes *[vcc2SampleRows]uint16,
	pUniq, cUniq, sampN, totalRows int,
) (estBytes int, ok bool) {
	if pUniq == 0 || cUniq == 0 || pUniq >= sampN || pUniq > 256 || cUniq > 256 {
		return 0, false
	}
	// Check approximate FD strength using small stack arrays (<= 256 codes).
	var pairHit [256]uint16
	var pairVal [256]uint16
	var seen [256]bool
	exc := 0
	for i := range sampN {
		pc := pCodes[i]
		cc := cCodes[i]
		if !seen[pc] {
			seen[pc] = true
			pairVal[pc] = cc
			pairHit[pc] = 1
			continue
		}
		if pairVal[pc] == cc {
			pairHit[pc]++
		} else {
			exc++
		}
	}
	// Require <= 10% exceptions in sample to be considered a functional dependency.
	if exc*10 > sampN {
		return 0, false
	}
	scaleExc := (exc * totalRows) / sampN
	// Map + dict header estimate (child dict bytes are accounted for by caller).
	codeBytes := 1
	if cUniq > 256 {
		codeBytes = 2
	}
	return 16 + pUniq*codeBytes + scaleExc*6, true
}

// AnalyzeVCC2MST runs the <50 µs 256-row sample analyzer to discover pairwise
// affine/rational int correlations and string functional dependencies, then
// builds the optimal acyclic Maximum Spanning Forest (guaranteeing zero cycles).
func AnalyzeVCC2MST(cols []VCC2ColumnInput, sc *VCC2EncodeScratch) (VCC2Plan, error) {
	colCount := len(cols)
	if colCount == 0 || colCount > VCCMaxCols {
		return VCC2Plan{}, ErrVCC2InvalidInput
	}
	rows := vcc2ColLen(&cols[0])
	for i := range colCount {
		if vcc2ColLen(&cols[i]) != rows {
			return VCC2Plan{}, ErrVCC2InvalidInput
		}
	}
	if sc == nil {
		sc = &VCC2EncodeScratch{}
	}
	var sampIdx [vcc2SampleRows]int
	sampN := vcc2SampleIndices(rows, &sampIdx)

	var indepBuf [VCCMaxCols]int
	indepBytes := indepBuf[:colCount]
	var strUniq [VCCMaxCols]int
	var strDictHdr [VCCMaxCols]int
	var strSampleOK [VCCMaxCols]bool
	var strCodes [VCCMaxCols][vcc2SampleRows]uint16

	for c := range colCount {
		if rows == 0 || sampN == 0 {
			continue
		}
		if cols[c].Kind == VCC2Int64 {
			vals := cols[c].Ints
			mn, mx := vals[sampIdx[0]], vals[sampIdx[0]]
			for i := 1; i < sampN; i++ {
				v := vals[sampIdx[i]]
				if v < mn {
					mn = v
				} else if v > mx {
					mx = v
				}
			}
			bw := bits.Len64(uint64(mx) - uint64(mn))
			indepBytes[c] = 9 + vccPackedBytes(rows, uint8(bw))
		} else {
			uniq, sRaw, sUniqBytes, ok := vcc2SampleDict(cols[c].Strings, &sampIdx, sampN, &strCodes[c], sc)
			strSampleOK[c] = ok
			strUniq[c] = uniq
			avgRaw := (sRaw * rows) / sampN
			rawEst := (rows+1)*4 + avgRaw
			if ok {
				codeB := 1
				if uniq > 256 {
					codeB = 2
				}
				dictHdr := 2 + (uniq+1)*4 + sUniqBytes
				strDictHdr[c] = dictHdr
				dictEst := dictHdr + rows*codeB
				indepBytes[c] = min(rawEst, dictEst)
			} else {
				indepBytes[c] = rawEst
			}
		}
	}

	// Collect strictly positive-saving directed candidate edges.
	var candsBuf [VCCMaxCols * 4]vcc2CandidateEdge
	cands := candsBuf[:0]
	type mulDiv struct {
		m int64
		d uint32
	}
	for p := range colCount {
		for c := range colCount {
			if p == c || sampN < 2 {
				continue
			}
			if cols[p].Kind == VCC2Int64 && cols[c].Kind == VCC2Int64 {
				// Always test delta (+1), inverse (-1), plus rational slope hints
				// inferred from sample pairs (e.g. price -> tax = 8/100 * price).
				var trials [6]mulDiv
				tn := 2
				trials[0] = mulDiv{1, 1}
				trials[1] = mulDiv{-1, 1}
				p0, c0 := cols[p].Ints[sampIdx[0]], cols[c].Ints[sampIdx[0]]
				bestDP := int64(0)
				bestK := -1
				for k := 1; k < sampN; k++ {
					dp := cols[p].Ints[sampIdx[k]] - p0
					adp := dp
					if adp < 0 {
						adp = -adp
					}
					if adp > bestDP {
						bestDP = adp
						bestK = k
					}
				}
				probeKs := [2]int{1, bestK}
				for _, k := range probeKs {
					if k <= 0 || k >= sampN || tn >= len(trials) {
						continue
					}
					pk, ck := cols[p].Ints[sampIdx[k]], cols[c].Ints[sampIdx[k]]
					dp := pk - p0
					dc := ck - c0
					if dp == 0 || dc == 0 {
						continue
					}
					if dc%dp == 0 {
						m := dc / dp
						if m != 1 && m != -1 {
							trials[tn] = mulDiv{m, 1}
							tn++
							break
						}
					} else {
						// Test common business/telemetry denominators (100, 1000, 10000).
						for _, div := range [3]uint32{100, 1000, 10000} {
							if tn >= len(trials) {
								break
							}
							mFloat := (float64(dc) * float64(div)) / float64(dp)
							if math.IsNaN(mFloat) || math.IsInf(mFloat, 0) || math.Abs(mFloat) > 1e6 {
								continue
							}
							m := int64(math.Round(mFloat))
							if m != 0 {
								dup := false
								for ti := range tn {
									if trials[ti].m == m && trials[ti].d == div {
										dup = true
										break
									}
								}
								if !dup {
									trials[tn] = mulDiv{m, div}
									tn++
								}
							}
						}
						if k == bestK {
							break
						}
					}
				}
				bestCost := indepBytes[c]
				var best vcc2CandidateEdge
				for ti := range tn {
					cost, ok := vcc2EstimateAffine(cols[p].Ints, cols[c].Ints, &sampIdx, sampN, rows, bestCost, trials[ti].m, trials[ti].d)
					if ok && cost < bestCost {
						bestCost = cost
						best = vcc2CandidateEdge{
							parent: p,
							child:  c,
							enc:    VCCEncIntAffine,
							mul:    trials[ti].m,
							div:    trials[ti].d,
							saving: indepBytes[c] - cost,
						}
					}
				}
				if best.saving > 0 {
					cands = append(cands, best)
				}
			} else if cols[p].Kind == VCC2String && cols[c].Kind == VCC2String && strSampleOK[p] && strSampleOK[c] {
				fdExtra, ok := vcc2EstimateStrFD(&strCodes[p], &strCodes[c], strUniq[p], strUniq[c], sampN, rows)
				if !ok {
					continue
				}
				est := strDictHdr[c] + fdExtra
				if est < indepBytes[c] {
					cands = append(cands, vcc2CandidateEdge{
						parent: p,
						child:  c,
						enc:    VCCEncStrFDFromDict,
						saving: indepBytes[c] - est,
					})
				}
			}
		}
	}

	// Greedy max-saving directed forest (in-degree <= 1, strictly acyclic).
	slices.SortFunc(cands, func(a, b vcc2CandidateEdge) int {
		if a.saving != b.saving {
			return cmp.Compare(b.saving, a.saving)
		}
		if a.child != b.child {
			return cmp.Compare(a.child, b.child)
		}
		return cmp.Compare(a.parent, b.parent)
	})

	parent := make([]int, colCount)
	enc := make([]uint8, colCount)
	mul := make([]int64, colCount)
	div := make([]uint32, colCount)
	estSaved := make([]int, colCount)
	for i := range colCount {
		parent[i] = -1
		if cols[i].Kind == VCC2Int64 {
			enc[i] = VCCEncIntFOR
		} else {
			enc[i] = VCCEncStrDict
		}
	}

	for _, e := range cands {
		if parent[e.child] != -1 {
			continue
		}
		// Reject if e.child is already an ancestor of e.parent (would form a cycle).
		cycle := false
		for cur := e.parent; cur != -1; cur = parent[cur] {
			if cur == e.child {
				cycle = true
				break
			}
		}
		if cycle {
			continue
		}
		parent[e.child] = e.parent
		enc[e.child] = e.enc
		mul[e.child] = e.mul
		div[e.child] = e.div
		estSaved[e.child] = e.saving
	}

	order, err := vcc2TopoOrder(parent)
	if err != nil {
		return VCC2Plan{}, err
	}
	edges := make([]VCC2EdgeDesc, colCount)
	for i := range colCount {
		edges[i] = VCC2EdgeDesc{
			Col:        i,
			Kind:       cols[i].Kind,
			Parent:     parent[i],
			Encoding:   enc[i],
			Mul:        mul[i],
			Div:        div[i],
			IndepBytes: indepBytes[i],
			SavedBytes: estSaved[i],
		}
	}
	return VCC2Plan{
		ColCount:    colCount,
		SampleRows:  sampN,
		Edges:       edges,
		DecodeOrder: order,
	}, nil
}

func vcc2TopoOrder(parent []int) ([]int, error) {
	var buf [VCCMaxCols]int
	n, err := vcc2TopoOrderInto(parent, buf[:0])
	if err != nil {
		return nil, err
	}
	out := make([]int, n)
	copy(out, buf[:n])
	return out, nil
}

func vcc2TopoOrderInto(parent []int, dst []int) (int, error) {
	n := len(parent)
	var visited [VCCMaxCols]uint8 // 0=unvisited, 1=visiting, 2=done
	var stack [VCCMaxCols]int
	outLen := 0
	for start := range n {
		if visited[start] != 0 {
			continue
		}
		top := 0
		stack[top] = start
		top++
		for top > 0 {
			u := stack[top-1]
			switch visited[u] {
			case 0:
				visited[u] = 1
				p := parent[u]
				if p != -1 {
					if p < 0 || p >= n || p == u {
						return 0, ErrVCC2Cycle
					}
					if visited[p] == 1 {
						return 0, ErrVCC2Cycle
					}
					if visited[p] == 0 {
						stack[top] = p
						top++
						continue
					}
				}
				visited[u] = 2
				dst = append(dst, u)
				outLen++
				top--
			case 1:
				visited[u] = 2
				dst = append(dst, u)
				outLen++
				top--
			default:
				top--
			}
		}
	}
	return outLen, nil
}

func vcc2ColLen(c *VCC2ColumnInput) int {
	if c.Kind == VCC2Int64 {
		return len(c.Ints)
	}
	return len(c.Strings)
}

func vcc2HashBytes(b []byte) uint32 {
	h := uint32(2166136261)
	for _, c := range b {
		h ^= uint32(c)
		h *= 16777619
	}
	h ^= h >> 16
	h *= 0x7feb352d
	h ^= h >> 15
	return h
}

func vcc2GrowDictHash(sc *VCC2EncodeScratch) {
	newCap := len(sc.dictHash) * 2
	if newCap < 256 {
		newCap = 256
	}
	nh := make([]uint32, newCap)
	mask := uint32(newCap - 1)
	for _, slot := range sc.dictHash {
		if slot == 0 {
			continue
		}
		di := slot - 1
		j := vcc2HashBytes(sc.dictBuf[sc.dictOff[di]:sc.dictOff[di+1]]) & mask
		for nh[j] != 0 {
			j = (j + 1) & mask
		}
		nh[j] = slot
	}
	sc.dictHash = nh
}

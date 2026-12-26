package storeio

import (
	"bytes"
	"cmp"
	"encoding/binary"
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

// --- Encoder (Guaranteed <= Independent Per-Column Encoding) -----------------

// EncodeVCC2Into analyzes cols (when plan == nil), encodes roots and MST child
// columns in topological order, falls back to independent encoding for any edge
// that fails to strictly save bytes on the full dataset, and appends a
// Castagnoli CRC32C-authenticated VCC2 frame to dst.
func EncodeVCC2Into(dst []byte, cols []VCC2ColumnInput, plan *VCC2Plan, sc *VCC2EncodeScratch) ([]byte, VCC2Plan, error) {
	colCount := len(cols)
	if colCount == 0 || colCount > VCCMaxCols {
		return dst, VCC2Plan{}, ErrVCC2InvalidInput
	}
	rows := vcc2ColLen(&cols[0])
	if rows > vcc2MaxRows {
		return dst, VCC2Plan{}, ErrVCC2InvalidInput
	}
	for i := range colCount {
		if (cols[i].Kind != VCC2Int64 && cols[i].Kind != VCC2String) || vcc2ColLen(&cols[i]) != rows {
			return dst, VCC2Plan{}, ErrVCC2InvalidInput
		}
	}
	if sc == nil {
		sc = &VCC2EncodeScratch{}
	}
	var chosen VCC2Plan
	var err error
	if plan == nil {
		chosen, err = AnalyzeVCC2MST(cols, sc)
		if err != nil {
			return dst, VCC2Plan{}, err
		}
	} else {
		if plan.ColCount != colCount || len(plan.Edges) != colCount {
			return dst, VCC2Plan{}, ErrVCC2InvalidInput
		}
		parents := make([]int, colCount)
		for i, e := range plan.Edges {
			parents[i] = e.Parent
		}
		order, err := vcc2TopoOrder(parents)
		if err != nil {
			return dst, VCC2Plan{}, err
		}
		chosen = *plan
		chosen.Edges = slices.Clone(plan.Edges)
		chosen.DecodeOrder = order
	}

	dirLen := colCount * vcc2DirEntryLen
	sc.payload = growZeroBytes(sc.payload, dirLen)
	for i := range colCount {
		sc.colIsDict[i] = false
		sc.colDictN[i] = 0
	}

	for _, c := range chosen.DecodeOrder {
		in := &cols[c]
		edge := &chosen.Edges[c]
		off := uint32(len(sc.payload))
		var enc uint8
		var parent int = -1
		var bw uint8
		var dictN uint32
		var excN uint32

		// Compute independent baseline into sc.indepBuf.
		var indepEnc uint8
		var indepBW uint8
		var indepDictN uint32
		if in.Kind == VCC2Int64 {
			sc.indepBuf, indepEnc, indepBW = vcc2EncodeIntRootBest(sc.indepBuf[:0], in.Ints, rows, sc)
		} else {
			sc.indepBuf, indepEnc, indepDictN = vcc2EncodeStrRootBest(sc.indepBuf[:0], in.Strings, rows, c, sc)
		}
		edge.IndepBytes = len(sc.indepBuf)

		useChild := false
		if edge.Parent >= 0 && rows > 0 {
			p := edge.Parent
			if in.Kind == VCC2Int64 && edge.Encoding == VCCEncIntAffine && cols[p].Kind == VCC2Int64 {
				var cEnc uint8
				var cBW uint8
				var cExc uint32
				var ok bool
				sc.tmpBuf, cEnc, cBW, cExc, ok = vcc2EncodeIntAffineBest(sc.tmpBuf[:0], cols[p].Ints, in.Ints, p, edge.Mul, edge.Div, rows, sc)
				if ok && len(sc.tmpBuf) < len(sc.indepBuf) {
					sc.payload = append(sc.payload, sc.tmpBuf...)
					enc = cEnc
					parent = p
					bw = cBW
					excN = cExc
					useChild = true
				}
			} else if in.Kind == VCC2String && edge.Encoding == VCCEncStrFDFromDict && sc.colIsDict[p] && sc.colIsDict[c] {
				var cEnc uint8
				var cExc uint32
				var ok bool
				sc.tmpBuf, cEnc, cExc, ok = vcc2EncodeStrFDBest(
					sc.tmpBuf[:0],
					in.Strings,
					sc.colCodes[p][:rows],
					sc.colDictN[p],
					sc.colCodes[c][:rows],
					sc.colDictN[c],
					p,
					rows,
					sc,
				)
				if ok && len(sc.tmpBuf) < len(sc.indepBuf) {
					sc.payload = append(sc.payload, sc.tmpBuf...)
					enc = cEnc
					parent = p
					dictN = uint32(sc.colDictN[c])
					excN = cExc
					useChild = true
				}
			}
		}

		if !useChild {
			sc.payload = append(sc.payload, sc.indepBuf...)
			enc = indepEnc
			bw = indepBW
			dictN = indepDictN
			parent = -1
			if in.Kind == VCC2String && enc != VCCEncStrDict && enc != VCCEncStrDictRANS {
				sc.colIsDict[c] = false
			}
		}

		dataLen := uint32(len(sc.payload)) - off
		edge.Parent = parent
		edge.Encoding = enc
		edge.ActualBytes = int(dataLen)
		edge.SavedBytes = edge.IndepBytes - edge.ActualBytes

		de := sc.payload[c*vcc2DirEntryLen : (c+1)*vcc2DirEntryLen]
		de[0] = byte(in.Kind)
		de[1] = enc
		de[2] = byte(int8(parent))
		de[3] = bw
		binary.LittleEndian.PutUint32(de[4:8], off)
		binary.LittleEndian.PutUint32(de[8:12], dataLen)
		binary.LittleEndian.PutUint32(de[12:16], dictN)
		binary.LittleEndian.PutUint32(de[16:20], excN)
	}

	totalLen := vcc2HeaderLen + len(sc.payload) + vcc2TrailerLen
	start := len(dst)
	if cap(dst)-start < totalLen {
		nd := make([]byte, start, max(cap(dst)*2, start+totalLen))
		copy(nd, dst)
		dst = nd
	}
	dst = dst[:start+totalLen]
	hdr := dst[start : start+vcc2HeaderLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = vcc2Magic0, vcc2Magic1, vcc2Magic2, vcc2Magic3
	hdr[4] = vcc2Version
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(sc.payload)))
	edgeCount := uint16(0)
	for _, e := range chosen.Edges {
		if e.Parent >= 0 {
			edgeCount++
		}
	}
	binary.LittleEndian.PutUint16(hdr[16:18], edgeCount)
	binary.LittleEndian.PutUint16(hdr[18:20], 0)
	binary.LittleEndian.PutUint32(hdr[20:24], 0)

	copy(dst[start+vcc2HeaderLen:start+vcc2HeaderLen+len(sc.payload)], sc.payload)
	crc := PageChecksum(dst[start : start+vcc2HeaderLen+len(sc.payload)])
	binary.LittleEndian.PutUint32(dst[start+vcc2HeaderLen+len(sc.payload):], crc)
	return dst, chosen, nil
}

func vcc2EncodeIntRoot(dst []byte, vals []int64, rows int) ([]byte, uint8, uint8) {
	if rows == 0 {
		return dst, VCCEncIntConst, 0
	}
	mn, mx := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < mn {
			mn = v
		} else if v > mx {
			mx = v
		}
	}
	if mn == mx {
		return binary.LittleEndian.AppendUint64(dst, uint64(mn)), VCCEncIntConst, 0
	}
	bw := uint8(bits.Len64(uint64(mx) - uint64(mn)))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mn))
	dst = append(dst, bw)
	pStart := len(dst)
	pLen := vccPackedBytes(rows, bw)
	dst = appendZeroTail(dst, pLen)
	packI64DeltaLE(dst[pStart:pStart+pLen], vals, mn, bw)
	return dst, VCCEncIntFOR, bw
}

func vcc2EncodeIntAffine(
	dst []byte,
	pVals, cVals []int64,
	parent int,
	mul int64,
	div uint32,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint8, uint32, bool) {
	if div == 0 {
		div = 1
	}
	if cap(sc.resTmp) < rows {
		sc.resTmp = make([]uint64, rows)
	}
	diffs := sc.resTmp[:rows]
	var mn int64
	for i := range rows {
		pred := vcc2AffinePredict(pVals[i], mul, div, 0)
		d := cVals[i] - pred
		diffs[i] = uint64(d)
		if i == 0 || d < mn {
			mn = d
		}
	}
	// Select PFOR bitwidth minimizing (packed + 12*exceptions) bytes; cap at <= 5% rows.
	mnU := uint64(mn)
	bestBW, _ := vccSelectPFORBitWidth(diffs, mnU, rows/20)
	if bestBW > 64 {
		return dst, 0, 0, false
	}
	sc.excRows = sc.excRows[:0]
	sc.excVals = sc.excVals[:0]
	var mask uint64
	if bestBW == 64 {
		mask = ^uint64(0)
	} else if bestBW > 0 {
		mask = (uint64(1) << uint(bestBW)) - 1
	}

	// Header: parent(1) | bw(1) | div(4) | mul(8) | bias(8) | excCount(4) = 26B
	dst = append(dst, uint8(parent), bestBW)
	dst = binary.LittleEndian.AppendUint32(dst, div)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mul))
	dst = binary.LittleEndian.AppendUint64(dst, mnU)
	excCountPos := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)

	pStart := len(dst)
	pLen := vccPackedBytes(rows, bestBW)
	dst = appendZeroTail(dst, pLen)
	packed := dst[pStart : pStart+pLen]
	for i := range rows {
		d := diffs[i] - mnU
		if bestBW < 64 && d > mask {
			sc.excRows = append(sc.excRows, uint32(i))
			sc.excVals = append(sc.excVals, cVals[i])
			d = 0
		}
		diffs[i] = d
	}
	if bestBW > 0 {
		packU64LE(packed, diffs, bestBW)
	}
	excCount := uint32(len(sc.excRows))
	binary.LittleEndian.PutUint32(dst[excCountPos:excCountPos+4], excCount)
	for i := range len(sc.excRows) {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excRows[i])
		dst = binary.LittleEndian.AppendUint64(dst, uint64(sc.excVals[i]))
	}
	return dst, bestBW, excCount, true
}

func vcc2EncodeStrRoot(dst []byte, strs [][]byte, rows, colIdx int, sc *VCC2EncodeScratch) ([]byte, uint8, uint32) {
	if len(sc.dictHash) < 256 {
		sc.dictHash = make([]uint32, 256)
	} else {
		clear(sc.dictHash)
	}
	sc.dictOff = append(sc.dictOff[:0], 0)
	sc.dictBuf = sc.dictBuf[:0]
	if cap(sc.colCodes[colIdx]) < rows {
		sc.colCodes[colIdx] = make([]uint16, rows)
	}
	codes := sc.colCodes[colIdx][:rows]
	rawTotal := 0
	dictOK := true
	mask := uint32(len(sc.dictHash) - 1)
	for r := range rows {
		v := strs[r]
		rawTotal += len(v)
		if !dictOK {
			continue
		}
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
				codes[r] = uint16(idx)
				found = true
				break
			}
			h = (h + 1) & mask
		}
		if !found {
			idx := len(sc.dictOff) - 1
			if idx >= 65535 {
				dictOK = false
				continue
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
			codes[r] = uint16(idx)
		}
	}
	dictCount := len(sc.dictOff) - 1
	codeB := 1
	if dictCount > 256 {
		codeB = 2
	}
	rawEst := (rows+1)*4 + rawTotal
	dictEst := 2 + (dictCount+1)*4 + len(sc.dictBuf) + rows*codeB
	if dictOK && dictEst <= rawEst {
		sc.colIsDict[colIdx] = true
		sc.colDictN[colIdx] = dictCount
		dst = binary.LittleEndian.AppendUint16(dst, uint16(dictCount))
		for _, off := range sc.dictOff {
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		dst = append(dst, sc.dictBuf...)
		if codeB == 1 {
			start := len(dst)
			dst = appendZeroTail(dst, rows)
			out := dst[start:]
			for r := range rows {
				out[r] = uint8(codes[r])
			}
		} else {
			start := len(dst)
			dst = appendZeroTail(dst, rows*2)
			out := dst[start:]
			for r := range rows {
				binary.LittleEndian.PutUint16(out[r*2:], codes[r])
			}
		}
		return dst, VCCEncStrDict, uint32(dictCount)
	}
	sc.colIsDict[colIdx] = false
	sc.colDictN[colIdx] = 0
	offStart := len(dst)
	dst = appendZeroTail(dst, (rows+1)*4)
	cur := uint32(0)
	for r := range rows {
		binary.LittleEndian.PutUint32(dst[offStart+r*4:], cur)
		cur += uint32(len(strs[r]))
	}
	binary.LittleEndian.PutUint32(dst[offStart+rows*4:], cur)
	for r := range rows {
		dst = append(dst, strs[r]...)
	}
	return dst, VCCEncStrRaw, 0
}

func vcc2EncodeStrFDFromDict(
	dst []byte,
	childStrs [][]byte,
	parentCodes []uint16,
	parentDictN int,
	childCodes []uint16,
	childDictN int,
	parentIdx int,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint32, bool) {
	if parentDictN == 0 || childDictN == 0 || parentDictN > 4096 || childDictN > 65535 {
		return dst, 0, false
	}
	// Compute exact majority child code per parent code.
	if cap(sc.fdBest) < parentDictN {
		sc.fdBest = make([]uint16, parentDictN)
	}
	fdBest := sc.fdBest[:parentDictN]
	if parentDictN*childDictN <= 65536 {
		need := parentDictN * childDictN
		if cap(sc.fdCounts) < need {
			sc.fdCounts = make([]uint32, need)
		}
		counts := sc.fdCounts[:need]
		clear(counts)
		for r := range rows {
			counts[int(parentCodes[r])*childDictN+int(childCodes[r])]++
		}
		for p := range parentDictN {
			base := p * childDictN
			var bestC uint16
			var bestCnt uint32
			for c := range childDictN {
				if cnt := counts[base+c]; cnt > bestCnt {
					bestCnt = cnt
					bestC = uint16(c)
				}
			}
			fdBest[p] = bestC
		}
	} else {
		// Boyer-Moore majority fallback for wide dicts (zero extra allocs).
		if cap(sc.fdTopCode) < parentDictN {
			sc.fdTopCode = make([]uint16, parentDictN)
			sc.fdTopCnt = make([]uint32, parentDictN)
		}
		topC := sc.fdTopCode[:parentDictN]
		topCnt := sc.fdTopCnt[:parentDictN]
		clear(topCnt)
		for r := range rows {
			p := parentCodes[r]
			c := childCodes[r]
			if topCnt[p] == 0 {
				topC[p] = c
				topCnt[p] = 1
			} else if topC[p] == c {
				topCnt[p]++
			} else {
				topCnt[p]--
			}
		}
		copy(fdBest, topC)
	}

	sc.excRows = sc.excRows[:0]
	sc.excCodes = sc.excCodes[:0]
	for r := range rows {
		if childCodes[r] != fdBest[parentCodes[r]] {
			sc.excRows = append(sc.excRows, uint32(r))
			sc.excCodes = append(sc.excCodes, childCodes[r])
		}
	}
	excCount := len(sc.excRows)
	// Reject weak FDs (> 15% exceptions).
	if excCount*100 > rows*15 {
		return dst, 0, false
	}

	// Layout:
	// parentIdx(1) | childDictCount(2) | childDictOff[dictCount+1](4) | childDictBytes |
	// mapLen(4) | mapCodes(1B/2B) | excCount(4) | excPairs(u32 row, u16 code)
	dst = append(dst, uint8(parentIdx))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(childDictN))
	// Rebuild child dict bytes cleanly in sc.dictOff/sc.dictBuf?
	// We collect unique bytes in first-seen order using childCodes directly.
	offPos := len(dst)
	dst = appendZeroTail(dst, (childDictN+1)*4)
	var seen []bool
	if childDictN <= 256 {
		var stackSeen [256]bool
		seen = stackSeen[:childDictN]
	} else {
		seen = make([]bool, childDictN)
	}
	uniqLens := make([]uint32, childDictN)
	uniqIdx := make([]int, childDictN)
	for r := range rows {
		cc := childCodes[r]
		if !seen[cc] {
			seen[cc] = true
			uniqLens[cc] = uint32(len(childStrs[r]))
			uniqIdx[cc] = r
		}
	}
	cur := uint32(0)
	for c := range childDictN {
		binary.LittleEndian.PutUint32(dst[offPos+c*4:], cur)
		cur += uniqLens[c]
	}
	binary.LittleEndian.PutUint32(dst[offPos+childDictN*4:], cur)
	for c := range childDictN {
		dst = append(dst, childStrs[uniqIdx[c]]...)
	}

	dst = binary.LittleEndian.AppendUint32(dst, uint32(parentDictN))
	if childDictN <= 256 {
		for p := range parentDictN {
			dst = append(dst, uint8(fdBest[p]))
		}
	} else {
		for p := range parentDictN {
			dst = binary.LittleEndian.AppendUint16(dst, fdBest[p])
		}
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(excCount))
	for i := range excCount {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excRows[i])
		dst = binary.LittleEndian.AppendUint16(dst, sc.excCodes[i])
	}
	return dst, uint32(excCount), true
}

// --- Extended MDL Encoders (VRA1 rANS / Delta / Dict / Rounded Affine / Hex / DotQuad) ---

// vcc2EstimateRANSSize predicts the encoded VRA1 byte size of src from a
// single-pass Shannon-Order-0 + consecutive-pair Order-1-delta entropy
// estimate over at most 512 strided positions. It runs in a few microseconds
// with zero allocations (stack [256]uint32) so encoders skip full-column VRA1
// trial encodes when estimated savings vs the raw baseline fall below the 12%
// MDL speed-efficiency margin.
func vcc2EstimateRANSSize(src []byte) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	const maxSample = 512
	var freq0, freq1 [256]uint32
	sampN := 0
	if n <= maxSample {
		prev := src[0]
		freq0[prev]++
		sampN = 1
		for i := 1; i < n; i++ {
			b := src[i]
			freq0[b]++
			freq1[b-prev]++
			prev = b
		}
		sampN = n
	} else {
		step := n / maxSample
		if step > 1 && step&1 == 0 {
			step--
		}
		for i := 1; i < n && sampN < maxSample; i += step {
			b := src[i]
			freq0[b]++
			freq1[b-src[i-1]]++
			sampN++
		}
	}
	est := vcc2RANSEstFromFreq(&freq0, sampN, n)
	if sampN > 1 {
		dSamp := sampN
		if n <= maxSample {
			dSamp = n - 1
		}
		if est1 := vcc2RANSEstFromFreq(&freq1, dSamp, n); est1 < est {
			est = est1
		}
	}
	return est
}

func vcc2EstimateRANSSizeStrs(strs [][]byte, total int) int {
	rows := len(strs)
	if rows == 0 || total == 0 {
		return 0
	}
	const maxSampleRows = 512
	var freq0, freq1 [256]uint32
	sampN := 0
	deltaN := 0
	if rows <= maxSampleRows {
		for _, s := range strs {
			if len(s) == 0 {
				continue
			}
			prev := s[0]
			freq0[prev]++
			for i := 1; i < len(s); i++ {
				b := s[i]
				freq0[b]++
				freq1[b-prev]++
				prev = b
				deltaN++
			}
			sampN += len(s)
		}
	} else {
		step := rows / maxSampleRows
		if step > 1 && step&1 == 0 {
			step--
		}
		for i := 0; i < rows && sampN < 16384; i += step {
			s := strs[i]
			if len(s) == 0 {
				continue
			}
			prev := s[0]
			freq0[prev]++
			for j := 1; j < len(s); j++ {
				b := s[j]
				freq0[b]++
				freq1[b-prev]++
				prev = b
				deltaN++
			}
			sampN += len(s)
		}
	}
	if sampN == 0 {
		return 0
	}
	est := vcc2RANSEstFromFreq(&freq0, sampN, total)
	if deltaN > 0 {
		if est1 := vcc2RANSEstFromFreq(&freq1, deltaN, total); est1 < est {
			est = est1
		}
	}
	return est
}

func vcc2RANSEstFromFreq(freq *[256]uint32, sampN, totalBytes int) int {
	if sampN <= 0 || totalBytes <= 0 {
		return 0
	}
	inv := 1.0 / float64(sampN)
	var entropy float64
	nonZero := 0
	for _, c := range freq {
		if c == 0 {
			continue
		}
		nonZero++
		p := float64(c) * inv
		entropy -= p * math.Log2(p)
	}
	return int(math.Ceil(float64(totalBytes)*entropy/8.0)) + 24 + nonZero*2
}

// vcc2RANSMDLWorth reports whether estimated VRA1 size beats baselineBytes by
// at least the 12% MDL speed-efficiency margin.
func vcc2RANSMDLWorth(estBytes, baselineBytes int) bool {
	return baselineBytes > 0 && estBytes > 0 && estBytes*100 < baselineBytes*88
}

func vcc2EncodeIntRootBest(dst []byte, vals []int64, rows int, sc *VCC2EncodeScratch) ([]byte, uint8, uint8) {
	dst, bestEnc, bestBW := vcc2EncodeIntRoot(dst[:0], vals, rows)
	if rows < 32 || bestEnc == VCCEncIntConst {
		return dst, bestEnc, bestBW
	}
	bestLen := len(dst)
	baseInt := int64(binary.LittleEndian.Uint64(dst[0:8]))
	rawPacked := dst[9:]

	// Sampled MDL winner selection: estimate VRA1 sizes across all candidate
	// transforms with zero full-column rANS calls, then run EncodeRANSInto only
	// on the single winning candidate that clears the 12% MDL margin.
	const (
		winNone = iota
		winFORPacked
		winFORU8
		winDelta1Packed
		winDelta1U8
		winDelta2Packed
		winDelta2U8
	)
	winKind := winNone
	winEst := bestLen
	var winBW uint8
	var winMin int64

	// Candidate 1: VCCEncIntFORRANS estimates.
	if bestBW > 0 && bestBW < 56 {
		if est := vcc2EstimateRANSSize(rawPacked); vcc2RANSMDLWorth(est, len(rawPacked)) && 10+est < winEst {
			winKind = winFORPacked
			winEst = 10 + est
			winBW = bestBW
			winMin = baseInt
		}
		if bestBW <= 8 {
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for i := range rows {
				u8[i] = byte(uint64(vals[i]) - uint64(baseInt))
			}
			if est := vcc2EstimateRANSSize(u8); vcc2RANSMDLWorth(est, len(rawPacked)) && 10+est < winEst {
				winKind = winFORU8
				winEst = 10 + est
				winBW = bestBW
				winMin = baseInt
			}
		}
	}

	// Candidate 2: VCCEncIntDeltaFORRANS (order-1 delta and order-2 double-delta).
	for order := 1; order <= 2; order++ {
		if rows <= order+1 {
			continue
		}
		dLen := rows - order
		if cap(sc.deltaBuf) < dLen {
			sc.deltaBuf = make([]int64, dLen)
		}
		db := sc.deltaBuf[:dLen]
		var mn, mx int64
		if order == 1 {
			for i := range dLen {
				d := int64(uint64(vals[i+1]) - uint64(vals[i]))
				db[i] = d
				if i == 0 {
					mn, mx = d, d
				} else if d < mn {
					mn = d
				} else if d > mx {
					mx = d
				}
			}
		} else {
			for i := range dLen {
				d1 := int64(uint64(vals[i+2]) - uint64(vals[i+1]))
				d0 := int64(uint64(vals[i+1]) - uint64(vals[i]))
				dd := int64(uint64(d1) - uint64(d0))
				db[i] = dd
				if i == 0 {
					mn, mx = dd, dd
				} else if dd < mn {
					mn = dd
				} else if dd > mx {
					mx = dd
				}
			}
		}
		bw := uint8(bits.Len64(uint64(mx) - uint64(mn)))
		hdrLen := 1 + 8*order + 8 + 1
		var baseFlags uint8
		if order == 2 {
			baseFlags |= vcc2DeltaOrder2
		}
		writeDeltaHdr := func(b []byte, flags uint8) []byte {
			b = append(b, flags)
			b = binary.LittleEndian.AppendUint64(b, uint64(vals[0]))
			if order == 2 {
				b = binary.LittleEndian.AppendUint64(b, uint64(vals[1]))
			}
			b = binary.LittleEndian.AppendUint64(b, uint64(mn))
			b = append(b, bw)
			return b
		}
		if bw == 0 {
			if hdrLen < bestLen {
				sc.candBuf = writeDeltaHdr(sc.candBuf[:0], baseFlags)
				dst = append(dst[:0], sc.candBuf...)
				bestEnc = VCCEncIntDeltaFORRANS
				bestBW = bw
				bestLen = len(dst)
				if bestLen <= winEst {
					winKind = winNone
					winEst = bestLen
				}
			}
			continue
		}
		pLen := vccPackedBytes(dLen, bw)
		packed := false
		if hdrLen+pLen < bestLen {
			sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
			packI64DeltaLE(sc.candBuf2[:pLen], db, mn, bw)
			packed = true
			sc.candBuf = writeDeltaHdr(sc.candBuf[:0], baseFlags)
			sc.candBuf = append(sc.candBuf, sc.candBuf2[:pLen]...)
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncIntDeltaFORRANS
			bestBW = bw
			bestLen = len(dst)
			if bestLen <= winEst {
				winKind = winNone
				winEst = bestLen
			}
		}
		if bw < 56 && hdrLen+24 < winEst {
			if !packed {
				sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
				packI64DeltaLE(sc.candBuf2[:pLen], db, mn, bw)
			}
			if est := vcc2EstimateRANSSize(sc.candBuf2[:pLen]); vcc2RANSMDLWorth(est, pLen) && hdrLen+est < winEst {
				if order == 1 {
					winKind = winDelta1Packed
				} else {
					winKind = winDelta2Packed
				}
				winEst = hdrLen + est
				winBW = bw
				winMin = mn
			}
		}
		if bw <= 8 && hdrLen+24 < winEst {
			const maxSample = 512
			var freq0, freq1 [256]uint32
			sampN := 0
			if dLen <= maxSample {
				prev := byte(uint64(db[0]) - uint64(mn))
				freq0[prev]++
				sampN = 1
				for i := 1; i < dLen; i++ {
					b := byte(uint64(db[i]) - uint64(mn))
					freq0[b]++
					freq1[b-prev]++
					prev = b
				}
				sampN = dLen
			} else {
				step := dLen / maxSample
				if step > 1 && step&1 == 0 {
					step--
				}
				for i := 1; i < dLen && sampN < maxSample; i += step {
					b := byte(uint64(db[i]) - uint64(mn))
					p := byte(uint64(db[i-1]) - uint64(mn))
					freq0[b]++
					freq1[b-p]++
					sampN++
				}
			}
			est := vcc2RANSEstFromFreq(&freq0, sampN, dLen)
			if sampN > 1 {
				dSamp := sampN
				if dLen <= maxSample {
					dSamp = dLen - 1
				}
				if est1 := vcc2RANSEstFromFreq(&freq1, dSamp, dLen); est1 < est {
					est = est1
				}
			}
			if vcc2RANSMDLWorth(est, pLen) && hdrLen+est < winEst {
				if order == 1 {
					winKind = winDelta1U8
				} else {
					winKind = winDelta2U8
				}
				winEst = hdrLen + est
				winBW = bw
				winMin = mn
			}
		}
	}

	// Materialize and run full EncodeRANSInto ONLY on the winning rANS strategy.
	if winKind != winNone {
		switch winKind {
		case winFORPacked:
			if rb, _, err := EncodeRANSInto(sc.ransBuf[:0], rawPacked, &sc.rans); err == nil {
				sc.ransBuf = rb
				if 10+len(rb) < bestLen {
					sc.candBuf = sc.candBuf[:0]
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(winMin))
					sc.candBuf = append(sc.candBuf, winBW, 0)
					sc.candBuf = append(sc.candBuf, rb...)
					dst = append(dst[:0], sc.candBuf...)
					bestEnc = VCCEncIntFORRANS
					bestBW = winBW
					bestLen = len(dst)
				}
			}
		case winFORU8:
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for i := range rows {
				u8[i] = byte(uint64(vals[i]) - uint64(winMin))
			}
			if rb, _, err := EncodeRANSInto(sc.ransBuf[:0], u8, &sc.rans); err == nil {
				sc.ransBuf = rb
				if 10+len(rb) < bestLen {
					sc.candBuf = sc.candBuf[:0]
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(winMin))
					sc.candBuf = append(sc.candBuf, winBW, vcc2IntFORFlagU8)
					sc.candBuf = append(sc.candBuf, rb...)
					dst = append(dst[:0], sc.candBuf...)
					bestEnc = VCCEncIntFORRANS
					bestBW = winBW
					bestLen = len(dst)
				}
			}
		case winDelta1Packed, winDelta1U8, winDelta2Packed, winDelta2U8:
			order := 1
			var flags uint8 = vcc2DeltaRANS
			if winKind == winDelta2Packed || winKind == winDelta2U8 {
				order = 2
				flags |= vcc2DeltaOrder2
			}
			useU8 := winKind == winDelta1U8 || winKind == winDelta2U8
			if useU8 {
				flags |= vcc2DeltaU8
			}
			dLen := rows - order
			if cap(sc.deltaBuf) < dLen {
				sc.deltaBuf = make([]int64, dLen)
			}
			db := sc.deltaBuf[:dLen]
			if order == 1 {
				for i := range dLen {
					db[i] = int64(uint64(vals[i+1]) - uint64(vals[i]))
				}
			} else {
				for i := range dLen {
					d1 := int64(uint64(vals[i+2]) - uint64(vals[i+1]))
					d0 := int64(uint64(vals[i+1]) - uint64(vals[i]))
					db[i] = int64(uint64(d1) - uint64(d0))
				}
			}
			var src []byte
			if useU8 {
				if cap(sc.u8Buf) < dLen {
					sc.u8Buf = make([]byte, dLen)
				}
				u8 := sc.u8Buf[:dLen]
				for i := range dLen {
					u8[i] = byte(uint64(db[i]) - uint64(winMin))
				}
				src = u8
			} else {
				pLen := vccPackedBytes(dLen, winBW)
				sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
				packI64DeltaLE(sc.candBuf2[:pLen], db, winMin, winBW)
				src = sc.candBuf2[:pLen]
			}
			hdrLen := 1 + 8*order + 8 + 1
			if rb, _, err := EncodeRANSInto(sc.ransBuf[:0], src, &sc.rans); err == nil {
				sc.ransBuf = rb
				if hdrLen+len(rb) < bestLen {
					sc.candBuf = append(sc.candBuf[:0], flags)
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(vals[0]))
					if order == 2 {
						sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(vals[1]))
					}
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(winMin))
					sc.candBuf = append(sc.candBuf, winBW)
					sc.candBuf = append(sc.candBuf, rb...)
					dst = append(dst[:0], sc.candBuf...)
					bestEnc = VCCEncIntDeltaFORRANS
					bestBW = winBW
					bestLen = len(dst)
				}
			}
		}
	}

	// Candidate 3: VCCEncIntDictRANS (skewed discrete ints, <= 256 unique).
	if cand, ok := vcc2TryEncodeIntDictRANS(sc.candBuf[:0], vals, rows, 256, bestLen, sc); ok && len(cand) < bestLen {
		sc.candBuf = cand
		dst = append(dst[:0], cand...)
		bestEnc = VCCEncIntDictRANS
		bestBW = 0
	}
	return dst, bestEnc, bestBW
}

func vcc2TryEncodeIntDictRANS(dst []byte, vals []int64, rows, maxCard, bestLen int, sc *VCC2EncodeScratch) ([]byte, bool) {
	const tableSz = 1024
	if len(sc.intHash) < tableSz {
		sc.intHash = make([]uint32, tableSz)
	} else {
		clear(sc.intHash[:tableSz])
	}
	sc.intDict = sc.intDict[:0]
	if cap(sc.intCodes) < rows {
		sc.intCodes = make([]uint16, rows)
	}
	codes := sc.intCodes[:rows]
	mask := uint32(tableSz - 1)
	for i := range rows {
		v := vals[i]
		h := uint32((uint64(v)*0x9e3779b97f4a7c15)>>32) & mask
		found := false
		for {
			slot := sc.intHash[h]
			if slot == 0 {
				break
			}
			idx := slot - 1
			if sc.intDict[idx] == v {
				codes[i] = uint16(idx)
				found = true
				break
			}
			h = (h + 1) & mask
		}
		if !found {
			idx := len(sc.intDict)
			if idx >= maxCard {
				return dst[:0], false
			}
			sc.intDict = append(sc.intDict, v)
			sc.intHash[h] = uint32(idx) + 1
			codes[i] = uint16(idx)
		}
	}
	dc := len(sc.intDict)
	if dc == 0 || dc >= rows/2 {
		return dst[:0], false
	}
	if cap(sc.u8Buf) < rows {
		sc.u8Buf = make([]byte, rows)
	}
	u8 := sc.u8Buf[:rows]
	for i := range rows {
		u8[i] = byte(codes[i])
	}
	if 2+dc*8+vcc2EstimateRANSSize(u8) >= bestLen {
		return dst[:0], false
	}
	rb, _, err := EncodeRANSInto(sc.ransBuf[:0], u8, &sc.rans)
	sc.ransBuf = rb
	if err != nil {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint16(dst[:0], uint16(dc))
	for _, dv := range sc.intDict {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(dv))
	}
	dst = append(dst, rb...)
	return dst, true
}

func vcc2EncodeIntAffineBest(
	dst []byte,
	pVals, cVals []int64,
	parent int,
	mul int64,
	div uint32,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint8, uint8, uint32, bool) {
	if div == 0 {
		div = 1
	}
	dst, bestBW, bestExc, ok := vcc2EncodeIntAffine(dst[:0], pVals, cVals, parent, mul, div, rows, sc)
	bestEnc := VCCEncIntAffine
	bestLen := len(dst)
	if !ok {
		bestLen = math.MaxInt
	}

	nRounds := 1
	if div > 1 {
		nRounds = 2
	}
	for ri := range nRounds {
		roundHalf := ri == 1
		if cap(sc.resTmp) < rows {
			sc.resTmp = make([]uint64, rows)
		}
		diffs := sc.resTmp[:rows]
		var mn int64
		for i := range rows {
			pred := vcc2AffinePredictMode(pVals[i], mul, div, 0, roundHalf)
			d := cVals[i] - pred
			diffs[i] = uint64(d)
			if i == 0 || d < mn {
				mn = d
			}
		}
		mnU := uint64(mn)
		bw, _ := vccSelectPFORBitWidth(diffs, mnU, rows/20)
		if bw > 64 {
			continue
		}
		sc.excRows = sc.excRows[:0]
		sc.excVals = sc.excVals[:0]
		var mask uint64
		if bw == 64 {
			mask = ^uint64(0)
		} else if bw > 0 {
			mask = (uint64(1) << uint(bw)) - 1
		}
		for i := range rows {
			d := diffs[i] - mnU
			if bw < 64 && d > mask {
				sc.excRows = append(sc.excRows, uint32(i))
				sc.excVals = append(sc.excVals, cVals[i])
				d = 0
			}
			diffs[i] = d
		}
		excCount := uint32(len(sc.excRows))
		var baseFlags uint8
		if roundHalf {
			baseFlags |= vcc2AffFlagRound
		}
		const hdrLen = 31
		excBytes := int(excCount) * 12

		emit := func(flags uint8, res []byte) {
			if hdrLen+len(res)+excBytes >= bestLen {
				return
			}
			sc.candBuf = sc.candBuf[:0]
			sc.candBuf = append(sc.candBuf, uint8(parent), flags, bw)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, div)
			sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(mul))
			sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, mnU)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, excCount)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(res)))
			sc.candBuf = append(sc.candBuf, res...)
			for i := range len(sc.excRows) {
				sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, sc.excRows[i])
				sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(sc.excVals[i]))
			}
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncIntAffineV2
			bestBW = bw
			bestExc = excCount
			bestLen = len(dst)
			ok = true
		}

		if bw == 0 {
			emit(baseFlags, nil)
			continue
		}
		pLen := vccPackedBytes(rows, bw)
		sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
		packU64LE(sc.candBuf2[:pLen], diffs, bw)
		emit(baseFlags, sc.candBuf2[:pLen])

		estPacked := vcc2EstimateRANSSize(sc.candBuf2[:pLen])
		usePacked := vcc2RANSMDLWorth(estPacked, pLen) && hdrLen+estPacked+excBytes < bestLen
		estU8 := math.MaxInt
		useU8 := false
		if bw <= 8 {
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for i := range rows {
				u8[i] = byte(diffs[i])
			}
			estU8 = vcc2EstimateRANSSize(u8)
			useU8 = vcc2RANSMDLWorth(estU8, pLen) && hdrLen+estU8+excBytes < bestLen
		}
		if useU8 && estU8 <= estPacked {
			rb, _, err := EncodeRANSInto(sc.ransBuf[:0], sc.u8Buf[:rows], &sc.rans)
			sc.ransBuf = rb
			if err == nil {
				emit(baseFlags|vcc2AffFlagRANS|vcc2AffFlagU8, rb)
			}
		} else if usePacked {
			rb, _, err := EncodeRANSInto(sc.ransBuf[:0], sc.candBuf2[:pLen], &sc.rans)
			sc.ransBuf = rb
			if err == nil {
				emit(baseFlags|vcc2AffFlagRANS, rb)
			}
		}
	}
	return dst, bestEnc, bestBW, bestExc, ok
}

func vcc2EncodeStrRootBest(dst []byte, strs [][]byte, rows, colIdx int, sc *VCC2EncodeScratch) ([]byte, uint8, uint32) {
	dst, bestEnc, bestDictN := vcc2EncodeStrRoot(dst[:0], strs, rows, colIdx, sc)
	if rows < 32 {
		return dst, bestEnc, bestDictN
	}
	bestLen := len(dst)
	wasDict := sc.colIsDict[colIdx]
	origDictN := sc.colDictN[colIdx]

	// Candidate 1: VCCEncStrDictRANS (when dict succeeded).
	if wasDict && origDictN > 0 {
		codes := sc.colCodes[colIdx][:rows]
		dictBytesEnd := 2 + (origDictN+1)*4
		totalDictStrBytes := int(binary.LittleEndian.Uint32(dst[2+origDictN*4 : dictBytesEnd]))
		dictPrefixLen := dictBytesEnd + totalDictStrBytes
		dictPrefix := dst[:dictPrefixLen]

		tryDictMode := func(mode uint8, codePayload []byte) {
			candLen := dictPrefixLen + 1 + 4 + len(codePayload)
			if candLen >= bestLen {
				return
			}
			sc.candBuf = sc.candBuf[:0]
			sc.candBuf = append(sc.candBuf, dictPrefix...)
			sc.candBuf = append(sc.candBuf, mode)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(codePayload)))
			sc.candBuf = append(sc.candBuf, codePayload...)
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncStrDictRANS
			bestDictN = uint32(origDictN)
			bestLen = len(dst)
		}

		if origDictN <= 256 {
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for r := range rows {
				u8[r] = byte(codes[r])
			}
			bw := uint8(bits.Len(uint(max(origDictN-1, 0))))
			rawBP := vccPackedBytes(rows, bw)
			if est := vcc2EstimateRANSSize(u8); vcc2RANSMDLWorth(est, rawBP) && dictPrefixLen+5+est < bestLen {
				rb, _, err := EncodeRANSInto(sc.ransBuf[:0], u8, &sc.rans)
				sc.ransBuf = rb
				if err == nil {
					tryDictMode(vcc2StrDictModeU8RANS, rb)
				}
			}
		} else {
			if cap(sc.planeHi) < rows {
				sc.planeHi = make([]byte, rows)
				sc.planeLo = make([]byte, rows)
			}
			hi := sc.planeHi[:rows]
			lo := sc.planeLo[:rows]
			for r := range rows {
				v := codes[r]
				hi[r] = byte(v >> 8)
				lo[r] = byte(v)
			}
			bw := uint8(bits.Len(uint(origDictN - 1)))
			pLen := vccPackedBytes(rows, bw)
			estHi := vcc2EstimateRANSSize(hi)
			estLo := vcc2EstimateRANSSize(lo)
			estSplit := 4 + estHi + estLo
			if vcc2RANSMDLWorth(estSplit, pLen) && dictPrefixLen+5+estSplit < bestLen {
				rHi, _, err1 := EncodeRANSInto(sc.ransBuf[:0], hi, &sc.rans)
				sc.ransBuf = rHi
				rLo, _, err2 := EncodeRANSInto(sc.ransBuf2[:0], lo, &sc.rans)
				sc.ransBuf2 = rLo
				if err1 == nil && err2 == nil {
					sc.candBuf2 = sc.candBuf2[:0]
					sc.candBuf2 = binary.LittleEndian.AppendUint32(sc.candBuf2, uint32(len(rHi)))
					sc.candBuf2 = append(sc.candBuf2, rHi...)
					sc.candBuf2 = append(sc.candBuf2, rLo...)
					tryDictMode(vcc2StrDictModeU16Split, sc.candBuf2)
				}
			}
			if bw > 0 && bw < 16 {
				sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
				packU16LE(sc.candBuf2[:pLen], codes, bw)
				tryDictMode(vcc2StrDictModeBitpack, sc.candBuf2[:pLen])
				if estBP := vcc2EstimateRANSSize(sc.candBuf2[:pLen]); vcc2RANSMDLWorth(estBP, pLen) && dictPrefixLen+5+estBP < bestLen {
					rbp, _, err := EncodeRANSInto(sc.ransBuf[:0], sc.candBuf2[:pLen], &sc.rans)
					sc.ransBuf = rbp
					if err == nil {
						tryDictMode(vcc2StrDictModeBitpackRANS, rbp)
					}
				}
			}
		}
	}

	// Candidate 2: VCCEncStrDotQuad (canonical IPv4 dotted-quad -> 4 VRA1 octet planes).
	if cand, ok := vcc2TryEncodeStrDotQuad(sc.candBuf[:0], strs, rows, sc); ok && len(cand) < bestLen {
		sc.candBuf = cand
		dst = append(dst[:0], cand...)
		bestEnc = VCCEncStrDotQuad
		bestDictN = 0
		bestLen = len(dst)
		sc.colIsDict[colIdx] = false
		sc.colDictN[colIdx] = 0
	}

	// Candidate 3: VCCEncStrHexPack (4-bit nibble packing for uniform-case hex / UUID strings).
	if cand, ok := vcc2TryEncodeStrHexPack(sc.candBuf[:0], strs, rows); ok && len(cand) < bestLen {
		sc.candBuf = cand
		dst = append(dst[:0], cand...)
		bestEnc = VCCEncStrHexPack
		bestDictN = 0
		bestLen = len(dst)
		sc.colIsDict[colIdx] = false
		sc.colDictN[colIdx] = 0
	}

	// Candidate 4: VCCEncStrRawRANS (raw bytes + offsets compressed with VRA1).
	if !wasDict || len(strs[0]) > 0 {
		if cand, ok := vcc2TryEncodeStrRawRANS(sc.candBuf[:0], strs, rows, bestLen, sc); ok && len(cand) < bestLen {
			sc.candBuf = cand
			dst = append(dst[:0], cand...)
			bestEnc = VCCEncStrRawRANS
			bestDictN = 0
			bestLen = len(dst)
			sc.colIsDict[colIdx] = false
			sc.colDictN[colIdx] = 0
		}
	}

	if bestEnc != VCCEncStrDict && bestEnc != VCCEncStrDictRANS {
		sc.colIsDict[colIdx] = false
		sc.colDictN[colIdx] = 0
	}
	return dst, bestEnc, bestDictN
}

func vcc2ParseIPv4Strict(b []byte) (byte, byte, byte, byte, bool) {
	if len(b) < 7 || len(b) > 15 {
		return 0, 0, 0, 0, false
	}
	var oct [4]byte
	pos := 0
	for oi := range 4 {
		if pos >= len(b) {
			return 0, 0, 0, 0, false
		}
		ch := b[pos]
		if ch < '0' || ch > '9' {
			return 0, 0, 0, 0, false
		}
		val := int(ch - '0')
		pos++
		digits := 1
		for pos < len(b) && b[pos] != '.' {
			if val == 0 {
				return 0, 0, 0, 0, false
			}
			ch = b[pos]
			if ch < '0' || ch > '9' {
				return 0, 0, 0, 0, false
			}
			val = val*10 + int(ch-'0')
			pos++
			digits++
			if digits > 3 || val > 255 {
				return 0, 0, 0, 0, false
			}
		}
		oct[oi] = byte(val)
		if oi < 3 {
			if pos >= len(b) || b[pos] != '.' {
				return 0, 0, 0, 0, false
			}
			pos++
		}
	}
	if pos != len(b) {
		return 0, 0, 0, 0, false
	}
	return oct[0], oct[1], oct[2], oct[3], true
}

func vcc2AppendIPv4(dst []byte, a, b, c, d byte) []byte {
	dst = vcc2AppendU8Dec(dst, a)
	dst = append(dst, '.')
	dst = vcc2AppendU8Dec(dst, b)
	dst = append(dst, '.')
	dst = vcc2AppendU8Dec(dst, c)
	dst = append(dst, '.')
	return vcc2AppendU8Dec(dst, d)
}

func vcc2AppendU8Dec(dst []byte, v byte) []byte {
	if v >= 100 {
		q := v / 100
		r := v - q*100
		t := r / 10
		return append(dst, '0'+q, '0'+t, '0'+(r-t*10))
	}
	if v >= 10 {
		t := v / 10
		return append(dst, '0'+t, '0'+(v-t*10))
	}
	return append(dst, '0'+v)
}

func vcc2TryEncodeStrDotQuad(dst []byte, strs [][]byte, rows int, sc *VCC2EncodeScratch) ([]byte, bool) {
	if rows == 0 {
		return dst[:0], false
	}
	if _, _, _, _, ok := vcc2ParseIPv4Strict(strs[0]); !ok {
		return dst[:0], false
	}
	need := rows * 4
	if cap(sc.u8Buf) < need {
		sc.u8Buf = make([]byte, need)
	}
	p0 := sc.u8Buf[0:rows]
	p1 := sc.u8Buf[rows : rows*2]
	p2 := sc.u8Buf[rows*2 : rows*3]
	p3 := sc.u8Buf[rows*3 : rows*4]
	for r := range rows {
		a, b, c, d, ok := vcc2ParseIPv4Strict(strs[r])
		if !ok {
			return dst[:0], false
		}
		p0[r], p1[r], p2[r], p3[r] = a, b, c, d
	}
	dst = dst[:0]
	planes := [4][]byte{p0, p1, p2, p3}
	for pi := range 4 {
		rb, _, err := EncodeRANSInto(sc.ransBuf[:0], planes[pi], &sc.rans)
		sc.ransBuf = rb
		if err != nil {
			return dst[:0], false
		}
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rb)))
		dst = append(dst, rb...)
	}
	return dst, true
}

func vcc2HexCharVal(b byte, upper bool) (byte, bool) {
	if b >= '0' && b <= '9' {
		return b - '0', true
	}
	if !upper && b >= 'a' && b <= 'f' {
		return b - 'a' + 10, true
	}
	if upper && b >= 'A' && b <= 'F' {
		return b - 'A' + 10, true
	}
	return 0, false
}

func vcc2TryEncodeStrHexPack(dst []byte, strs [][]byte, rows int) ([]byte, bool) {
	if rows == 0 {
		return dst[:0], false
	}
	upper := false
	caseDecided := false
	fixedLen := len(strs[0])
	allFixed := true
	hasDash := false
	var dashMask uint64
	rawTotal := 0
	for ri, r := range strs {
		rawTotal += len(r)
		if len(r) != fixedLen {
			allFixed = false
		}
		if len(r) == 0 && allFixed {
			continue
		}
		if ri == 0 && len(r) <= 64 {
			for i, b := range r {
				if b == '-' {
					hasDash = true
					dashMask |= uint64(1) << uint(i)
				}
			}
		}
		for i, b := range r {
			if b == '-' {
				if !allFixed || !hasDash || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
					return dst[:0], false
				}
				continue
			}
			if hasDash && allFixed && i < 64 && (dashMask&(uint64(1)<<uint(i))) != 0 {
				return dst[:0], false
			}
			if b >= '0' && b <= '9' {
				continue
			}
			if !caseDecided {
				if b >= 'a' && b <= 'f' {
					upper = false
					caseDecided = true
					continue
				}
				if b >= 'A' && b <= 'F' {
					upper = true
					caseDecided = true
					continue
				}
				return dst[:0], false
			}
			if _, ok := vcc2HexCharVal(b, upper); !ok {
				return dst[:0], false
			}
		}
	}
	if rawTotal < 64 || (hasDash && (!allFixed || fixedLen > 64)) {
		return dst[:0], false
	}
	var flags uint8
	if upper {
		flags |= vcc2HexFlagUpper
	}
	if hasDash {
		flags |= vcc2HexFlagHasDash
	}
	var totalNibbles uint64
	if allFixed && fixedLen <= 65535 {
		flags |= vcc2HexFlagFixedLen
		hexLen := 0
		for i := range fixedLen {
			if !hasDash || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
				hexLen++
			}
		}
		totalNibbles = uint64(rows) * uint64(hexLen)
	} else {
		for _, r := range strs {
			totalNibbles += uint64(len(r))
		}
	}
	dst = append(dst[:0], flags)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(fixedLen))
	dst = binary.LittleEndian.AppendUint64(dst, dashMask)
	dataBytes := int((totalNibbles + 1) / 2)
	if flags&vcc2HexFlagFixedLen == 0 {
		offStart := len(dst)
		dst = appendZeroTail(dst, (rows+1)*4)
		dataStart := len(dst)
		dst = appendZeroTail(dst, dataBytes)
		data := dst[dataStart:]
		wp := uint64(0)
		for i, r := range strs {
			binary.LittleEndian.PutUint32(dst[offStart+i*4:], uint32(wp))
			for _, b := range r {
				nib, _ := vcc2HexCharVal(b, upper)
				if wp&1 == 0 {
					data[wp>>1] |= nib << 4
				} else {
					data[wp>>1] |= nib
				}
				wp++
			}
		}
		binary.LittleEndian.PutUint32(dst[offStart+rows*4:], uint32(wp))
	} else {
		dataStart := len(dst)
		dst = appendZeroTail(dst, dataBytes)
		data := dst[dataStart:]
		wp := uint64(0)
		for _, r := range strs {
			for i, b := range r {
				if hasDash && i < 64 && (dashMask&(uint64(1)<<uint(i))) != 0 {
					continue
				}
				nib, _ := vcc2HexCharVal(b, upper)
				if wp&1 == 0 {
					data[wp>>1] |= nib << 4
				} else {
					data[wp>>1] |= nib
				}
				wp++
			}
		}
	}
	return dst, true
}

func vcc2TryEncodeStrRawRANS(dst []byte, strs [][]byte, rows, bestLen int, sc *VCC2EncodeScratch) ([]byte, bool) {
	if rows == 0 {
		return dst[:0], false
	}
	fixedLen := len(strs[0])
	allFixed := true
	maxLen := fixedLen
	total := 0
	for _, s := range strs {
		total += len(s)
		if len(s) != fixedLen {
			allFixed = false
		}
		if len(s) > maxLen {
			maxLen = len(s)
		}
	}
	if total == 0 {
		return dst[:0], false
	}
	// Sampled MDL gate BEFORE flattening all strings or running VRA1.
	estFlat := vcc2EstimateRANSSizeStrs(strs, total)
	if estFlat+9 >= bestLen {
		return dst[:0], false
	}
	if cap(sc.u8Buf2) < total {
		sc.u8Buf2 = make([]byte, total)
	}
	flat := sc.u8Buf2[:0]
	for _, s := range strs {
		flat = append(flat, s...)
	}
	rb, _, err := EncodeRANSInto(sc.ransBuf[:0], flat, &sc.rans)
	sc.ransBuf = rb
	if err != nil {
		return dst[:0], false
	}
	var offMode uint8
	var offPay []byte
	if allFixed {
		offMode = vcc2StrRawOffFixed
		sc.ransBuf2 = binary.LittleEndian.AppendUint32(sc.ransBuf2[:0], uint32(fixedLen))
		offPay = sc.ransBuf2
	} else if maxLen <= 255 {
		offMode = vcc2StrRawOffU8
		if cap(sc.u8Buf) < rows {
			sc.u8Buf = make([]byte, rows)
		}
		lens := sc.u8Buf[:rows]
		for r := range rows {
			lens[r] = byte(len(strs[r]))
		}
		rOff, _, err2 := EncodeRANSInto(sc.ransBuf2[:0], lens, &sc.rans)
		sc.ransBuf2 = rOff
		if err2 != nil {
			return dst[:0], false
		}
		offPay = rOff
	} else {
		offMode = vcc2StrRawOffRaw
		sc.ransBuf2 = growZeroBytes(sc.ransBuf2, (rows+1)*4)
		cur := uint32(0)
		for r := range rows {
			binary.LittleEndian.PutUint32(sc.ransBuf2[r*4:], cur)
			cur += uint32(len(strs[r]))
		}
		binary.LittleEndian.PutUint32(sc.ransBuf2[rows*4:], cur)
		offPay = sc.ransBuf2[:(rows+1)*4]
	}
	dst = append(dst[:0], offMode)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(offPay)))
	dst = append(dst, offPay...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rb)))
	dst = append(dst, rb...)
	return dst, true
}

func vcc2EncodeStrFDBest(
	dst []byte,
	childStrs [][]byte,
	parentCodes []uint16,
	parentDictN int,
	childCodes []uint16,
	childDictN int,
	parentIdx int,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint8, uint32, bool) {
	dst, excCount, ok := vcc2EncodeStrFDFromDict(dst[:0], childStrs, parentCodes, parentDictN, childCodes, childDictN, parentIdx, rows, sc)
	if !ok {
		return dst, 0, 0, false
	}
	bestEnc := VCCEncStrFDFromDict
	bestLen := len(dst)

	offEnd := 3 + (childDictN+1)*4
	dictBytesLen := int(binary.LittleEndian.Uint32(dst[3+childDictN*4 : offEnd]))
	dictPrefixLen := offEnd + dictBytesLen
	dictPrefix := dst[:dictPrefixLen]
	codeB := 1
	if childDictN > 256 {
		codeB = 2
	}
	mapLenOff := dictPrefixLen
	mapOff := mapLenOff + 4
	mapRawLen := parentDictN * codeB
	mapRaw := dst[mapOff : mapOff+mapRawLen]
	excOff := mapOff + mapRawLen + 4
	excRaw := dst[excOff:]

	var flags uint8
	mapPay := mapRaw
	if estMap := vcc2EstimateRANSSize(mapRaw); vcc2RANSMDLWorth(estMap, len(mapRaw)) {
		rMap, _, err := EncodeRANSInto(sc.ransBuf[:0], mapRaw, &sc.rans)
		sc.ransBuf = rMap
		if err == nil && len(rMap) < len(mapRaw) {
			flags |= vcc2FDFlagMapRANS
			mapPay = rMap
		}
	}
	// Keep raw sorted exception pairs for small exception sets (< 512) so
	// point reads (DecodeStringAtInto) stay O(log exc) with 0 allocs.
	if excCount >= 512 {
		rawRowB := int(excCount) * 4
		rawCodeB := int(excCount) * 2
		if cap(sc.u8Buf) < rawRowB+rawCodeB {
			sc.u8Buf = make([]byte, rawRowB+rawCodeB)
		}
		rowBytes := sc.u8Buf[:rawRowB]
		codeBytes := sc.u8Buf[rawRowB : rawRowB+rawCodeB]
		var prev uint32
		for i := range int(excCount) {
			er := sc.excRows[i]
			binary.LittleEndian.PutUint32(rowBytes[i*4:], er-prev)
			prev = er
			binary.LittleEndian.PutUint16(codeBytes[i*2:], sc.excCodes[i])
		}
		if vcc2RANSMDLWorth(4+vcc2EstimateRANSSize(rowBytes)+vcc2EstimateRANSSize(codeBytes), len(excRaw)) {
			rRows, _, e1 := EncodeRANSInto(sc.ransBuf2[:0], rowBytes, &sc.rans)
			sc.ransBuf2 = rRows
			rCodes, _, e2 := EncodeRANSInto(sc.candBuf2[:0], codeBytes, &sc.rans)
			sc.candBuf2 = rCodes
			if e1 == nil && e2 == nil && 4+len(rRows)+len(rCodes) < len(excRaw) {
				flags |= vcc2FDFlagExcRANS
			}
		}
	}
	if flags != 0 {
		sc.candBuf = sc.candBuf[:0]
		sc.candBuf = append(sc.candBuf, dictPrefix...)
		sc.candBuf = append(sc.candBuf, flags)
		sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(parentDictN))
		sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(mapPay)))
		sc.candBuf = append(sc.candBuf, mapPay...)
		sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, excCount)
		if flags&vcc2FDFlagExcRANS != 0 {
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(sc.ransBuf2)))
			sc.candBuf = append(sc.candBuf, sc.ransBuf2...)
			sc.candBuf = append(sc.candBuf, sc.candBuf2...)
		} else {
			sc.candBuf = append(sc.candBuf, excRaw...)
		}
		if len(sc.candBuf) < bestLen {
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncStrFDFromDictRANS
		}
	}
	return dst, bestEnc, excCount, true
}

func packU16LE(dst []byte, vals []uint16, bw uint8) {
	if bw == 0 {
		return
	}
	var acc uint64
	var accBits uint
	pos := 0
	for _, v := range vals {
		acc |= uint64(v) << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
}

func unpackU16LE(dst []uint16, src []byte, bw uint8) {
	if bw == 0 {
		clear(dst)
		return
	}
	n := len(dst)
	if bw == 8 {
		for i := range n {
			dst[i] = uint16(src[i])
		}
		return
	}
	if bw == 16 {
		for i := range n {
			dst[i] = binary.LittleEndian.Uint16(src[i*2:])
		}
		return
	}
	mask := (uint64(1) << uint(bw)) - 1
	i := 0
	var bitPos uint64
	srcLen := len(src)
	if bw <= 16 && srcLen >= 8 {
		safeBytes := uint64(srcLen - 8)
		bwU := uint64(bw)
		for ; i+4 <= n && ((bitPos+3*bwU)>>3) <= safeBytes; i += 4 {
			b0 := bitPos >> 3
			s0 := uint(bitPos & 7)
			bitPos += bwU
			b1 := bitPos >> 3
			s1 := uint(bitPos & 7)
			bitPos += bwU
			b2 := bitPos >> 3
			s2 := uint(bitPos & 7)
			bitPos += bwU
			b3 := bitPos >> 3
			s3 := uint(bitPos & 7)
			bitPos += bwU
			out := dst[i : i+4]
			out[0] = uint16((binary.LittleEndian.Uint64(src[b0:]) >> s0) & mask)
			out[1] = uint16((binary.LittleEndian.Uint64(src[b1:]) >> s1) & mask)
			out[2] = uint16((binary.LittleEndian.Uint64(src[b2:]) >> s2) & mask)
			out[3] = uint16((binary.LittleEndian.Uint64(src[b3:]) >> s3) & mask)
		}
		for ; i < n && (bitPos>>3) <= safeBytes; i++ {
			dst[i] = uint16((binary.LittleEndian.Uint64(src[bitPos>>3:]) >> uint(bitPos&7)) & mask)
			bitPos += bwU
		}
	}
	if i == n {
		return
	}
	pos := int(bitPos >> 3)
	var acc uint64
	var accBits uint
	if shift := uint(bitPos & 7); shift != 0 {
		acc = uint64(src[pos]) >> shift
		pos++
		accBits = 8 - shift
	}
	for ; i < n; i++ {
		for accBits < uint(bw) {
			acc |= uint64(src[pos]) << accBits
			pos++
			accBits += 8
		}
		dst[i] = uint16(acc & mask)
		acc >>= uint(bw)
		accBits -= uint(bw)
	}
}

func vcc2ValidateVRA1Span(pay []byte, wantOrigLen int) bool {
	if wantOrigLen < 0 || len(pay) < ransMinFrame {
		return false
	}
	if string(pay[0:4]) != ransMagic || pay[5] != 0 {
		return false
	}
	if RANSMode(pay[4]) > RANSModeXorRANS {
		return false
	}
	origLen := binary.LittleEndian.Uint32(pay[6:10])
	return uint64(origLen) == uint64(wantOrigLen)
}

// --- Zero-Copy Fail-Closed Reader --------------------------------------------

type vcc2ColMeta struct {
	kind         VCC2ColKind
	enc          uint8
	parent       int
	bitWidth     uint8
	bodyOff      uint32
	dataEnd      uint32
	dictCount    uint32
	excCount     uint32
	baseInt      int64
	mul          int64
	div          uint32
	packedOff    uint32
	packedLen    uint32
	excOff       uint32
	dictOffStart uint32
	dictBytesOff uint32
	dictBytesLen uint32
	codesOff     uint32
	mapLen       uint32
	mapOff       uint32
	rawOffStart  uint32
	rawBytesOff  uint32
	subFlags     uint8
	secondInt    int64
	resOff       uint32
	resLen       uint32
	excPayLen    uint32
	mapPayLen    uint32
	dictLenOff   uint32
	dictLenLen   uint32
	quadOff      [4]uint32
	quadLen      [4]uint32
	hexFixed     uint16
	hexDash      uint64
}

// VCC2View is a zero-copy, zero-unsafe, fail-closed reader over a VCC2 MST frame.
type VCC2View struct {
	raw         []byte
	payload     []byte
	rows        int
	colCount    int
	edgeCount   int
	cols        [VCCMaxCols]vcc2ColMeta
	decodeOrder [VCCMaxCols]int
}

// Rows returns the row count.
func (v *VCC2View) Rows() int { return v.rows }

// ColCount returns the column count.
func (v *VCC2View) ColCount() int { return v.colCount }

// EdgeCount returns the number of MST-compressed child columns.
func (v *VCC2View) EdgeCount() int { return v.edgeCount }

// Parent returns column col's parent column index, or -1 if col is a root.
func (v *VCC2View) Parent(col int) int {
	if col < 0 || col >= v.colCount {
		return -1
	}
	return v.cols[col].parent
}

// Encoding returns column col's physical encoding tag.
func (v *VCC2View) Encoding(col int) uint8 {
	if col < 0 || col >= v.colCount {
		return 0
	}
	return v.cols[col].enc
}

// ColumnMeta returns validated zero-copy column metadata for col without
// requiring callers to re-parse frame headers or directory entries.
func (v *VCC2View) ColumnMeta(col int) (VCCColMeta, bool) {
	if v == nil || col < 0 || col >= v.colCount {
		return VCCColMeta{}, false
	}
	cm := &v.cols[col]
	return VCCColMeta{
		Kind:      cm.kind,
		Encoding:  cm.enc,
		Parent:    cm.parent,
		BitWidth:  cm.bitWidth,
		DictCount: cm.dictCount,
		ExcCount:  cm.excCount,
		Mul:       cm.mul,
		Div:       cm.div,
		Bias:      cm.baseInt,
	}, true
}

// OpenVCC2ViewInto strictly validates magic, version, flags, exact length,
// Castagnoli CRC32C, acyclic MST parent links (rejecting cycles with ErrVCC2Cycle),
// contiguous non-overlapping offsets, and every inner section before populating dst.
func OpenVCC2ViewInto(src []byte, dst *VCC2View) error {
	if dst == nil {
		return ErrVCC2Corrupt
	}
	*dst = VCC2View{}
	if len(src) < vcc2HeaderLen+vcc2TrailerLen {
		return ErrVCC2Corrupt
	}
	if src[0] != vcc2Magic0 || src[1] != vcc2Magic1 || src[2] != vcc2Magic2 || src[3] != vcc2Magic3 {
		return ErrVCC2Corrupt
	}
	if src[4] != vcc2Version || src[5] != 0 {
		return ErrVCC2Corrupt
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	payloadLen := int(binary.LittleEndian.Uint32(src[12:16]))
	edgeCount := int(binary.LittleEndian.Uint16(src[16:18]))
	res16 := binary.LittleEndian.Uint16(src[18:20])
	res32 := binary.LittleEndian.Uint32(src[20:24])
	if colCount <= 0 || colCount > VCCMaxCols || rowsU > vcc2MaxRows || res16 != 0 || res32 != 0 {
		return ErrVCC2Corrupt
	}
	if uint64(vcc2HeaderLen)+uint64(payloadLen)+uint64(vcc2TrailerLen) != uint64(len(src)) {
		return ErrVCC2Corrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[vcc2HeaderLen+payloadLen:])
	if PageChecksum(src[:vcc2HeaderLen+payloadLen]) != wantCRC {
		return ErrVCC2Corrupt
	}
	payload := src[vcc2HeaderLen : vcc2HeaderLen+payloadLen]
	dirLen := colCount * vcc2DirEntryLen
	if payloadLen < dirLen {
		return ErrVCC2Corrupt
	}
	rows := int(rowsU)
	actualEdges := 0
	var parents [VCCMaxCols]int
	type byteSpan struct {
		start, end int
	}
	var spans [VCCMaxCols]byteSpan

	for c := range colCount {
		de := payload[c*vcc2DirEntryLen : (c+1)*vcc2DirEntryLen]
		kind := VCC2ColKind(de[0])
		enc := de[1]
		parent := int(int8(de[2]))
		bw := de[3]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		dictN := binary.LittleEndian.Uint32(de[12:16])
		excN := binary.LittleEndian.Uint32(de[16:20])

		if parent < -1 || parent >= colCount || parent == c {
			return ErrVCC2Cycle
		}
		if off < dirLen || dLen < 0 || uint64(off)+uint64(dLen) > uint64(payloadLen) {
			return ErrVCC2Corrupt
		}
		spans[c] = byteSpan{start: off, end: off + dLen}
		if parent >= 0 {
			actualEdges++
		}
		parents[c] = parent
		end := off + dLen
		cm := vcc2ColMeta{
			kind:      kind,
			enc:       enc,
			parent:    parent,
			bitWidth:  bw,
			bodyOff:   uint32(off),
			dataEnd:   uint32(end),
			dictCount: dictN,
			excCount:  excN,
		}

		switch kind {
		case VCC2Int64:
			switch enc {
			case VCCEncIntConst:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				if rows == 0 {
					if off != end {
						return ErrVCC2Corrupt
					}
					break
				}
				if off+8 != end {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
			case VCCEncIntFOR:
				if parent != -1 || off+9 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
				if payload[off+8] != bw {
					return ErrVCC2Corrupt
				}
				pLen := vccPackedBytes(rows, bw)
				if off+9+pLen != end {
					return ErrVCC2Corrupt
				}
				cm.packedOff = uint32(off + 9)
				cm.packedLen = uint32(pLen)
			case VCCEncIntAffine:
				if parent < 0 || off+26 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent || payload[off+1] != bw {
					return ErrVCC2Corrupt
				}
				cm.div = binary.LittleEndian.Uint32(payload[off+2 : off+6])
				if cm.div == 0 {
					return ErrVCC2Corrupt
				}
				cm.mul = int64(binary.LittleEndian.Uint64(payload[off+6 : off+14]))
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off+14 : off+22]))
				if binary.LittleEndian.Uint32(payload[off+22:off+26]) != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				pLen := vccPackedBytes(rows, bw)
				excBytes := uint64(excN) * 12
				if uint64(off+26)+uint64(pLen)+excBytes != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.packedOff = uint32(off + 26)
				cm.packedLen = uint32(pLen)
				cm.excOff = uint32(off + 26 + pLen)
				if !vccValidateExcRows(payload[cm.excOff:end], int(excN), rows, 12) {
					return ErrVCC2Corrupt
				}
			case VCCEncIntFORRANS:
				if parent != -1 || off+10 > end || bw == 0 || bw > 64 {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
				if payload[off+8] != bw {
					return ErrVCC2Corrupt
				}
				flags := payload[off+9]
				if flags&^vcc2IntFORFlagU8 != 0 {
					return ErrVCC2Corrupt
				}
				if flags&vcc2IntFORFlagU8 != 0 && bw > 8 {
					return ErrVCC2Corrupt
				}
				wantLen := vccPackedBytes(rows, bw)
				if flags&vcc2IntFORFlagU8 != 0 {
					wantLen = rows
				}
				rOff := off + 10
				if !vcc2ValidateVRA1Span(payload[rOff:end], wantLen) {
					return ErrVCC2Corrupt
				}
				cm.subFlags = flags
				cm.resOff = uint32(rOff)
				cm.resLen = uint32(end - rOff)
			case VCCEncIntDeltaFORRANS:
				if parent != -1 || off+1 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				flags := payload[off]
				if flags&^(vcc2DeltaOrder2|vcc2DeltaRANS|vcc2DeltaU8) != 0 {
					return ErrVCC2Corrupt
				}
				order := 1
				if flags&vcc2DeltaOrder2 != 0 {
					order = 2
				}
				if rows <= order {
					return ErrVCC2Corrupt
				}
				if flags&vcc2DeltaU8 != 0 && (flags&vcc2DeltaRANS == 0 || bw > 8) {
					return ErrVCC2Corrupt
				}
				hdrLen := 1 + 8*order + 8 + 1
				if off+hdrLen > end {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off+1 : off+9]))
				cur := off + 9
				if order == 2 {
					cm.secondInt = int64(binary.LittleEndian.Uint64(payload[cur : cur+8]))
					cur += 8
				}
				cm.mul = int64(binary.LittleEndian.Uint64(payload[cur : cur+8]))
				if payload[cur+8] != bw {
					return ErrVCC2Corrupt
				}
				rOff := off + hdrLen
				rLen := end - rOff
				dLen := rows - order
				if bw == 0 {
					if rLen != 0 {
						return ErrVCC2Corrupt
					}
				} else if flags&vcc2DeltaRANS != 0 {
					wantLen := vccPackedBytes(dLen, bw)
					if flags&vcc2DeltaU8 != 0 {
						wantLen = dLen
					}
					if !vcc2ValidateVRA1Span(payload[rOff:end], wantLen) {
						return ErrVCC2Corrupt
					}
				} else if rLen != vccPackedBytes(dLen, bw) {
					return ErrVCC2Corrupt
				}
				cm.subFlags = flags
				cm.resOff = uint32(rOff)
				cm.resLen = uint32(rLen)
			case VCCEncIntDictRANS:
				if parent != -1 || off+2 > end {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off : off+2]))
				if dc == 0 || dc > 256 {
					return ErrVCC2Corrupt
				}
				dictEnd := off + 2 + dc*8
				if dictEnd > end {
					return ErrVCC2Corrupt
				}
				if !vcc2ValidateVRA1Span(payload[dictEnd:end], rows) {
					return ErrVCC2Corrupt
				}
				cm.dictCount = uint32(dc)
				cm.dictBytesOff = uint32(off + 2)
				cm.resOff = uint32(dictEnd)
				cm.resLen = uint32(end - dictEnd)
			case VCCEncIntAffineV2:
				if parent < 0 || off+31 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent || payload[off+2] != bw {
					return ErrVCC2Corrupt
				}
				flags := payload[off+1]
				if flags&^(vcc2AffFlagRound|vcc2AffFlagRANS|vcc2AffFlagU8) != 0 {
					return ErrVCC2Corrupt
				}
				if flags&vcc2AffFlagU8 != 0 && (flags&vcc2AffFlagRANS == 0 || bw > 8) {
					return ErrVCC2Corrupt
				}
				cm.div = binary.LittleEndian.Uint32(payload[off+3 : off+7])
				if cm.div == 0 {
					return ErrVCC2Corrupt
				}
				cm.mul = int64(binary.LittleEndian.Uint64(payload[off+7 : off+15]))
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off+15 : off+23]))
				if binary.LittleEndian.Uint32(payload[off+23:off+27]) != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				rLen := int(binary.LittleEndian.Uint32(payload[off+27 : off+31]))
				excBytes := uint64(excN) * 12
				if uint64(off+31)+uint64(rLen)+excBytes != uint64(end) {
					return ErrVCC2Corrupt
				}
				rOff := off + 31
				if bw == 0 {
					if rLen != 0 {
						return ErrVCC2Corrupt
					}
				} else if flags&vcc2AffFlagRANS != 0 {
					wantLen := vccPackedBytes(rows, bw)
					if flags&vcc2AffFlagU8 != 0 {
						wantLen = rows
					}
					if !vcc2ValidateVRA1Span(payload[rOff:rOff+rLen], wantLen) {
						return ErrVCC2Corrupt
					}
				} else if rLen != vccPackedBytes(rows, bw) {
					return ErrVCC2Corrupt
				}
				cm.subFlags = flags
				cm.resOff = uint32(rOff)
				cm.resLen = uint32(rLen)
				cm.excOff = uint32(rOff + rLen)
				if !vccValidateExcRows(payload[cm.excOff:end], int(excN), rows, 12) {
					return ErrVCC2Corrupt
				}
			default:
				return ErrVCC2Corrupt
			}
		case VCC2String:
			switch enc {
			case VCCEncStrRaw:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				offBytes := (rows + 1) * 4
				if off+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[off:off+offBytes], rows)
				if !ok || uint64(off+offBytes)+uint64(prev) != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.rawOffStart = uint32(off)
				cm.rawBytesOff = uint32(off + offBytes)
			case VCCEncStrDict:
				if parent != -1 || off+2 > end {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off : off+2]))
				if uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 2
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				codeB := 1
				if dc > 256 {
					codeB = 2
				}
				codesOff := bytesOff + int(prev)
				if uint64(codesOff)+uint64(rows)*uint64(codeB) != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.codesOff = uint32(codesOff)
			case VCCEncStrFDFromDict:
				if parent < 0 || off+3 > end {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off+1 : off+3]))
				if dc == 0 || uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 3
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				mapLenOff := bytesOff + int(prev)
				if mapLenOff+4 > end {
					return ErrVCC2Corrupt
				}
				mapLen := int(binary.LittleEndian.Uint32(payload[mapLenOff : mapLenOff+4]))
				codeB := 1
				if dc > 256 {
					codeB = 2
				}
				mapOff := mapLenOff + 4
				excCountOff := mapOff + mapLen*codeB
				if excCountOff+4 > end {
					return ErrVCC2Corrupt
				}
				gotExc := binary.LittleEndian.Uint32(payload[excCountOff : excCountOff+4])
				if gotExc != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				excOff := excCountOff + 4
				if uint64(excOff)+uint64(excN)*6 != uint64(end) {
					return ErrVCC2Corrupt
				}
				for mi := range mapLen {
					var code int
					if codeB == 1 {
						code = int(payload[mapOff+mi])
					} else {
						code = int(binary.LittleEndian.Uint16(payload[mapOff+mi*2:]))
					}
					if code >= dc {
						return ErrVCC2Corrupt
					}
				}
				if !vccValidateExcRows(payload[excOff:end], int(excN), rows, 6) {
					return ErrVCC2Corrupt
				}
				for ei := range int(excN) {
					ec := int(binary.LittleEndian.Uint16(payload[excOff+ei*6+4:]))
					if ec >= dc {
						return ErrVCC2Corrupt
					}
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.mapLen = uint32(mapLen)
				cm.mapOff = uint32(mapOff)
				cm.excOff = uint32(excOff)
			case VCCEncStrRawRANS:
				if parent != -1 || off+5 > end {
					return ErrVCC2Corrupt
				}
				offMode := payload[off]
				offPayLen := int(binary.LittleEndian.Uint32(payload[off+1 : off+5]))
				offPayStart := off + 5
				if uint64(offPayStart)+uint64(offPayLen)+4 > uint64(end) {
					return ErrVCC2Corrupt
				}
				switch offMode {
				case vcc2StrRawOffFixed:
					if offPayLen != 4 {
						return ErrVCC2Corrupt
					}
				case vcc2StrRawOffU8:
					if !vcc2ValidateVRA1Span(payload[offPayStart:offPayStart+offPayLen], rows) {
						return ErrVCC2Corrupt
					}
				case vcc2StrRawOffRaw:
					if offPayLen != (rows+1)*4 {
						return ErrVCC2Corrupt
					}
					if _, ok := vccValidateOffsets(payload[offPayStart:offPayStart+offPayLen], rows); !ok {
						return ErrVCC2Corrupt
					}
				default:
					return ErrVCC2Corrupt
				}
				bLenOff := offPayStart + offPayLen
				bLen := int(binary.LittleEndian.Uint32(payload[bLenOff : bLenOff+4]))
				bStart := bLenOff + 4
				if uint64(bStart)+uint64(bLen) != uint64(end) {
					return ErrVCC2Corrupt
				}
				if bLen < ransMinFrame || string(payload[bStart:bStart+4]) != ransMagic || payload[bStart+5] != 0 || RANSMode(payload[bStart+4]) > RANSModeXorRANS {
					return ErrVCC2Corrupt
				}
				cm.subFlags = offMode
				cm.dictLenOff = uint32(offPayStart)
				cm.dictLenLen = uint32(offPayLen)
				cm.resOff = uint32(bStart)
				cm.resLen = uint32(bLen)
			case VCCEncStrDictRANS:
				if parent != -1 || off+2 > end {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off : off+2]))
				if dc == 0 || uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 2
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				modeOff := bytesOff + int(prev)
				if uint64(modeOff)+5 > uint64(end) {
					return ErrVCC2Corrupt
				}
				mode := payload[modeOff]
				cLen := int(binary.LittleEndian.Uint32(payload[modeOff+1 : modeOff+5]))
				cOff := modeOff + 5
				if uint64(cOff)+uint64(cLen) != uint64(end) {
					return ErrVCC2Corrupt
				}
				switch mode {
				case vcc2StrDictModeU8RANS:
					if dc > 256 || !vcc2ValidateVRA1Span(payload[cOff:end], rows) {
						return ErrVCC2Corrupt
					}
				case vcc2StrDictModeU16Split:
					if dc <= 256 || cLen < 4 {
						return ErrVCC2Corrupt
					}
					hiLen := int(binary.LittleEndian.Uint32(payload[cOff : cOff+4]))
					if uint64(cOff+4)+uint64(hiLen) > uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[cOff+4:cOff+4+hiLen], rows) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[cOff+4+hiLen:end], rows) {
						return ErrVCC2Corrupt
					}
				case vcc2StrDictModeBitpack:
					bwDict := uint8(bits.Len(uint(dc - 1)))
					if dc <= 256 || bwDict == 0 || bwDict >= 16 || cLen != vccPackedBytes(rows, bwDict) {
						return ErrVCC2Corrupt
					}
					cm.bitWidth = bwDict
				case vcc2StrDictModeBitpackRANS:
					bwDict := uint8(bits.Len(uint(dc - 1)))
					if dc <= 256 || bwDict == 0 || bwDict >= 16 || !vcc2ValidateVRA1Span(payload[cOff:end], vccPackedBytes(rows, bwDict)) {
						return ErrVCC2Corrupt
					}
					cm.bitWidth = bwDict
				default:
					return ErrVCC2Corrupt
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.subFlags = mode
				cm.resOff = uint32(cOff)
				cm.resLen = uint32(cLen)
			case VCCEncStrFDFromDictRANS:
				if parent < 0 || off+3 > end {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off+1 : off+3]))
				if dc == 0 || uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 3
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				fOff := bytesOff + int(prev)
				if uint64(fOff)+9 > uint64(end) {
					return ErrVCC2Corrupt
				}
				flags := payload[fOff]
				if flags&^(vcc2FDFlagMapRANS|vcc2FDFlagExcRANS) != 0 {
					return ErrVCC2Corrupt
				}
				mapLen := int(binary.LittleEndian.Uint32(payload[fOff+1 : fOff+5]))
				mapPayLen := int(binary.LittleEndian.Uint32(payload[fOff+5 : fOff+9]))
				mapOff := fOff + 9
				if uint64(mapOff)+uint64(mapPayLen)+4 > uint64(end) {
					return ErrVCC2Corrupt
				}
				codeB := 1
				if dc > 256 {
					codeB = 2
				}
				if flags&vcc2FDFlagMapRANS != 0 {
					if !vcc2ValidateVRA1Span(payload[mapOff:mapOff+mapPayLen], mapLen*codeB) {
						return ErrVCC2Corrupt
					}
				} else {
					if mapPayLen != mapLen*codeB {
						return ErrVCC2Corrupt
					}
					for mi := range mapLen {
						var code int
						if codeB == 1 {
							code = int(payload[mapOff+mi])
						} else {
							code = int(binary.LittleEndian.Uint16(payload[mapOff+mi*2:]))
						}
						if code >= dc {
							return ErrVCC2Corrupt
						}
					}
				}
				excCountOff := mapOff + mapPayLen
				gotExc := binary.LittleEndian.Uint32(payload[excCountOff : excCountOff+4])
				if gotExc != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				excOff := excCountOff + 4
				if flags&vcc2FDFlagExcRANS != 0 {
					if excN == 0 || uint64(excOff)+4 > uint64(end) {
						return ErrVCC2Corrupt
					}
					rRowLen := int(binary.LittleEndian.Uint32(payload[excOff : excOff+4]))
					rRowOff := excOff + 4
					if uint64(rRowOff)+uint64(rRowLen) > uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[rRowOff:rRowOff+rRowLen], int(excN)*4) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[rRowOff+rRowLen:end], int(excN)*2) {
						return ErrVCC2Corrupt
					}
				} else {
					if uint64(excOff)+uint64(excN)*6 != uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vccValidateExcRows(payload[excOff:end], int(excN), rows, 6) {
						return ErrVCC2Corrupt
					}
					for ei := range int(excN) {
						ec := int(binary.LittleEndian.Uint16(payload[excOff+ei*6+4:]))
						if ec >= dc {
							return ErrVCC2Corrupt
						}
					}
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.subFlags = flags
				cm.mapLen = uint32(mapLen)
				cm.mapOff = uint32(mapOff)
				cm.mapPayLen = uint32(mapPayLen)
				cm.excOff = uint32(excOff)
				cm.excPayLen = uint32(end - excOff)
			case VCCEncStrHexPack:
				if parent != -1 || off+11 > end {
					return ErrVCC2Corrupt
				}
				flags := payload[off]
				if flags&^(vcc2HexFlagUpper|vcc2HexFlagFixedLen|vcc2HexFlagHasDash) != 0 {
					return ErrVCC2Corrupt
				}
				fixedLen := binary.LittleEndian.Uint16(payload[off+1 : off+3])
				dashMask := binary.LittleEndian.Uint64(payload[off+3 : off+11])
				dataOff := off + 11
				if flags&vcc2HexFlagFixedLen != 0 {
					if flags&vcc2HexFlagHasDash != 0 && fixedLen > 64 {
						return ErrVCC2Corrupt
					}
					hexLen := 0
					for i := range int(fixedLen) {
						if flags&vcc2HexFlagHasDash == 0 || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
							hexLen++
						}
					}
					needBytes := int((uint64(rows)*uint64(hexLen) + 1) / 2)
					if dataOff+needBytes != end {
						return ErrVCC2Corrupt
					}
					cm.resOff = uint32(dataOff)
					cm.resLen = uint32(needBytes)
				} else {
					if flags&vcc2HexFlagHasDash != 0 {
						return ErrVCC2Corrupt
					}
					offBytes := (rows + 1) * 4
					if dataOff+offBytes > end {
						return ErrVCC2Corrupt
					}
					prev, ok := vccValidateOffsets(payload[dataOff:dataOff+offBytes], rows)
					if !ok {
						return ErrVCC2Corrupt
					}
					needBytes := int((uint64(prev) + 1) / 2)
					if dataOff+offBytes+needBytes != end {
						return ErrVCC2Corrupt
					}
					cm.rawOffStart = uint32(dataOff)
					cm.resOff = uint32(dataOff + offBytes)
					cm.resLen = uint32(needBytes)
				}
				cm.subFlags = flags
				cm.hexFixed = fixedLen
				cm.hexDash = dashMask
			case VCCEncStrDotQuad:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				cur := off
				for pi := range 4 {
					if cur+4 > end {
						return ErrVCC2Corrupt
					}
					pLen := int(binary.LittleEndian.Uint32(payload[cur : cur+4]))
					cur += 4
					if uint64(cur)+uint64(pLen) > uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[cur:cur+pLen], rows) {
						return ErrVCC2Corrupt
					}
					cm.quadOff[pi] = uint32(cur)
					cm.quadLen[pi] = uint32(pLen)
					cur += pLen
				}
				if cur != end {
					return ErrVCC2Corrupt
				}
			default:
				return ErrVCC2Corrupt
			}
		default:
			return ErrVCC2Corrupt
		}
		dst.cols[c] = cm
	}

	// Verify exact contiguous non-overlapping column layout (columns may appear in DecodeOrder).
	spanSlice := spans[:colCount]
	slices.SortFunc(spanSlice, func(a, b byteSpan) int {
		if a.start != b.start {
			return cmp.Compare(a.start, b.start)
		}
		return cmp.Compare(a.end, b.end)
	})
	cursor := dirLen
	for _, sp := range spanSlice {
		if sp.start != cursor {
			return ErrVCC2Corrupt
		}
		cursor = sp.end
	}
	if cursor != payloadLen || actualEdges != edgeCount {
		return ErrVCC2Corrupt
	}
	// Verify MST is strictly acyclic and every parent has matching dict type/size.
	orderLen, err := vcc2TopoOrderInto(parents[:colCount], dst.decodeOrder[:0])
	if err != nil || orderLen != colCount {
		if err != nil {
			return err
		}
		return ErrVCC2Cycle
	}
	for c := range colCount {
		cm := &dst.cols[c]
		if cm.enc == VCCEncIntAffine || cm.enc == VCCEncIntAffineV2 {
			if dst.cols[cm.parent].kind != VCC2Int64 {
				return ErrVCC2Corrupt
			}
		} else if cm.enc == VCCEncStrFDFromDict || cm.enc == VCCEncStrFDFromDictRANS {
			pcm := &dst.cols[cm.parent]
			if pcm.kind != VCC2String || (pcm.enc != VCCEncStrDict && pcm.enc != VCCEncStrDictRANS && pcm.enc != VCCEncStrFDFromDict && pcm.enc != VCCEncStrFDFromDictRANS) {
				return ErrVCC2Corrupt
			}
			if pcm.dictCount != cm.mapLen {
				return ErrVCC2Corrupt
			}
		}
	}

	dst.raw = src
	dst.payload = payload
	dst.rows = rows
	dst.colCount = colCount
	dst.edgeCount = edgeCount
	return nil
}

// --- Zero-Alloc Warm Decoders ------------------------------------------------

// DecodeInt64ColumnInto decodes column col (and only its MST ancestors) into
// dst, reusing sc for 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeInt64ColumnInto(col int, dst []int64, sc *VCC2DecodeScratch) ([]int64, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2Int64 {
		return dst[:0], ErrVCC2Corrupt
	}
	if cap(dst) < v.rows {
		dst = make([]int64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	if v.rows == 0 {
		return dst, nil
	}
	if sc == nil {
		var local VCC2DecodeScratch
		sc = &local
	}
	clear(sc.seen[:v.colCount])
	return v.decodeIntColRecursive(col, dst, sc)
}

func (v *VCC2View) decodeIntColRecursive(col int, dst []int64, sc *VCC2DecodeScratch) ([]int64, error) {
	cm := &v.cols[col]
	switch cm.enc {
	case VCCEncIntConst:
		base := cm.baseInt
		for i := range v.rows {
			dst[i] = base
		}
		return dst, nil
	case VCCEncIntFOR:
		unpackU64ToI64LE(dst, v.payload[cm.packedOff:int(cm.packedOff)+int(cm.packedLen)], cm.bitWidth)
		if cm.baseInt != 0 {
			vccAddConstImpl(dst, dst, cm.baseInt)
		}
		return dst, nil
	case VCCEncIntAffine:
		p := cm.parent
		var pBuf []int64
		if sc.seen[p] {
			pBuf = sc.ints[p][:v.rows]
		} else {
			if cap(sc.ints[p]) < v.rows {
				sc.ints[p] = make([]int64, v.rows)
			}
			var err error
			pBuf, err = v.decodeIntColRecursive(p, sc.ints[p][:v.rows], sc)
			if err != nil {
				return dst[:0], err
			}
			sc.ints[p] = pBuf
			sc.seen[p] = true
		}
		unpackU64ToI64LE(dst, v.payload[cm.packedOff:int(cm.packedOff)+int(cm.packedLen)], cm.bitWidth)
		mul := cm.mul
		div := cm.div
		if div <= 1 {
			if mul == 1 {
				vccAddDeltaImpl(dst, pBuf, dst, cm.baseInt)
			} else {
				mU := uint64(mul)
				baseU := uint64(cm.baseInt)
				for i := range v.rows {
					dst[i] = int64(mU*uint64(pBuf[i]) + baseU + uint64(dst[i]))
				}
			}
		} else {
			baseU := uint64(cm.baseInt)
			for i := range v.rows {
				dst[i] = vcc2AffinePredict(pBuf[i], mul, div, int64(baseU+uint64(dst[i])))
			}
		}
		for ei := range int(cm.excCount) {
			off := int(cm.excOff) + ei*12
			er := binary.LittleEndian.Uint32(v.payload[off : off+4])
			ev := int64(binary.LittleEndian.Uint64(v.payload[off+4 : off+12]))
			dst[er] = ev
		}
		return dst, nil
	case VCCEncIntFORRANS:
		wantLen := vccPackedBytes(v.rows, cm.bitWidth)
		if cm.subFlags&vcc2IntFORFlagU8 != 0 {
			wantLen = v.rows
		}
		raw, _, err := DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], wantLen, &sc.rans)
		sc.ransBuf = raw
		if err != nil || len(raw) != wantLen {
			return dst[:0], ErrVCC2Corrupt
		}
		if cm.subFlags&vcc2IntFORFlagU8 != 0 {
			baseU := uint64(cm.baseInt)
			for i := range v.rows {
				dst[i] = int64(baseU + uint64(raw[i]))
			}
		} else {
			unpackU64ToI64LE(dst, raw, cm.bitWidth)
			if cm.baseInt != 0 {
				vccAddConstImpl(dst, dst, cm.baseInt)
			}
		}
		return dst, nil
	case VCCEncIntDeltaFORRANS:
		order := 1
		if cm.subFlags&vcc2DeltaOrder2 != 0 {
			order = 2
		}
		dLen := v.rows - order
		dst[0] = cm.baseInt
		if order == 2 {
			dst[1] = cm.secondInt
		}
		dMin := uint64(cm.mul)
		if cm.bitWidth == 0 {
			if order == 1 {
				cur := uint64(cm.baseInt)
				for i := 1; i < v.rows; i++ {
					cur += dMin
					dst[i] = int64(cur)
				}
			} else {
				prev := uint64(cm.baseInt)
				cur := uint64(cm.secondInt)
				step := cur - prev
				for i := 2; i < v.rows; i++ {
					step += dMin
					cur += step
					dst[i] = int64(cur)
				}
			}
			return dst, nil
		}
		var raw []byte
		if cm.subFlags&vcc2DeltaRANS != 0 {
			wantLen := vccPackedBytes(dLen, cm.bitWidth)
			if cm.subFlags&vcc2DeltaU8 != 0 {
				wantLen = dLen
			}
			var err error
			raw, _, err = DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], wantLen, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
		} else {
			raw = v.payload[cm.resOff : cm.resOff+cm.resLen]
		}
		if cm.subFlags&vcc2DeltaU8 != 0 {
			if order == 1 {
				cur := uint64(cm.baseInt)
				for i := range dLen {
					cur += dMin + uint64(raw[i])
					dst[i+1] = int64(cur)
				}
			} else {
				prev := uint64(cm.baseInt)
				cur := uint64(cm.secondInt)
				step := cur - prev
				for i := range dLen {
					step += dMin + uint64(raw[i])
					cur += step
					dst[i+2] = int64(cur)
				}
			}
			return dst, nil
		}
		unpackU64ToI64LE(dst[order:], raw, cm.bitWidth)
		if order == 1 {
			cur := uint64(cm.baseInt)
			for i := 1; i < v.rows; i++ {
				cur += dMin + uint64(dst[i])
				dst[i] = int64(cur)
			}
		} else {
			prev := uint64(cm.baseInt)
			cur := uint64(cm.secondInt)
			step := cur - prev
			for i := 2; i < v.rows; i++ {
				step += dMin + uint64(dst[i])
				cur += step
				dst[i] = int64(cur)
			}
		}
		return dst, nil
	case VCCEncIntDictRANS:
		dc := int(cm.dictCount)
		var dictVals [256]int64
		dOff := int(cm.dictBytesOff)
		for i := range dc {
			dictVals[i] = int64(binary.LittleEndian.Uint64(v.payload[dOff+i*8:]))
		}
		codes, _, err := DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], v.rows, &sc.rans)
		sc.ransBuf = codes
		if err != nil || len(codes) != v.rows {
			return dst[:0], ErrVCC2Corrupt
		}
		for i := range v.rows {
			c := int(codes[i])
			if c >= dc {
				return dst[:0], ErrVCC2Corrupt
			}
			dst[i] = dictVals[c]
		}
		return dst, nil
	case VCCEncIntAffineV2:
		p := cm.parent
		var pBuf []int64
		if sc.seen[p] {
			pBuf = sc.ints[p][:v.rows]
		} else {
			if cap(sc.ints[p]) < v.rows {
				sc.ints[p] = make([]int64, v.rows)
			}
			var err error
			pBuf, err = v.decodeIntColRecursive(p, sc.ints[p][:v.rows], sc)
			if err != nil {
				return dst[:0], err
			}
			sc.ints[p] = pBuf
			sc.seen[p] = true
		}
		if cm.bitWidth == 0 {
			clear(dst)
		} else if cm.subFlags&vcc2AffFlagRANS != 0 {
			wantLen := vccPackedBytes(v.rows, cm.bitWidth)
			if cm.subFlags&vcc2AffFlagU8 != 0 {
				wantLen = v.rows
			}
			raw, _, err := DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], wantLen, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
			if cm.subFlags&vcc2AffFlagU8 != 0 {
				for i := range v.rows {
					dst[i] = int64(raw[i])
				}
			} else {
				unpackU64ToI64LE(dst, raw, cm.bitWidth)
			}
		} else {
			unpackU64ToI64LE(dst, v.payload[cm.resOff:cm.resOff+cm.resLen], cm.bitWidth)
		}
		mul := cm.mul
		div := cm.div
		roundHalf := cm.subFlags&vcc2AffFlagRound != 0
		if div <= 1 {
			if mul == 1 {
				vccAddDeltaImpl(dst, pBuf, dst, cm.baseInt)
			} else {
				mU := uint64(mul)
				baseU := uint64(cm.baseInt)
				for i := range v.rows {
					dst[i] = int64(mU*uint64(pBuf[i]) + baseU + uint64(dst[i]))
				}
			}
		} else {
			baseU := uint64(cm.baseInt)
			for i := range v.rows {
				dst[i] = vcc2AffinePredictMode(pBuf[i], mul, div, int64(baseU+uint64(dst[i])), roundHalf)
			}
		}
		for ei := range int(cm.excCount) {
			off := int(cm.excOff) + ei*12
			er := binary.LittleEndian.Uint32(v.payload[off : off+4])
			ev := int64(binary.LittleEndian.Uint64(v.payload[off+4 : off+12]))
			dst[er] = ev
		}
		return dst, nil
	default:
		return dst[:0], ErrVCC2Corrupt
	}
}

// DecodeStringCodesInto decodes dictionary codes for a VCCEncStrDict,
// VCCEncStrDictRANS, VCCEncStrFDFromDict, or VCCEncStrFDFromDictRANS column
// (walking only its MST parent chain) into dst with 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeStringCodesInto(col int, dst []uint16, sc *VCC2DecodeScratch) ([]uint16, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2String {
		return dst[:0], ErrVCC2Corrupt
	}
	cm := &v.cols[col]
	if cm.enc != VCCEncStrDict && cm.enc != VCCEncStrDictRANS && cm.enc != VCCEncStrFDFromDict && cm.enc != VCCEncStrFDFromDictRANS {
		return dst[:0], ErrVCC2Corrupt
	}
	if cap(dst) < v.rows {
		dst = make([]uint16, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	if v.rows == 0 {
		return dst, nil
	}
	if sc == nil {
		var local VCC2DecodeScratch
		sc = &local
	}
	clear(sc.seen[:v.colCount])
	return v.decodeStrCodesRecursive(col, dst, sc)
}

func (v *VCC2View) decodeStrCodesRecursive(col int, dst []uint16, sc *VCC2DecodeScratch) ([]uint16, error) {
	cm := &v.cols[col]
	switch cm.enc {
	case VCCEncStrDict:
		cOff := int(cm.codesOff)
		if cm.dictCount <= 256 {
			for i := range v.rows {
				dst[i] = uint16(v.payload[cOff+i])
			}
		} else {
			for i := range v.rows {
				dst[i] = binary.LittleEndian.Uint16(v.payload[cOff+i*2:])
			}
		}
		return dst, nil
	case VCCEncStrDictRANS:
		dc := int(cm.dictCount)
		cPay := v.payload[cm.resOff : cm.resOff+cm.resLen]
		switch cm.subFlags {
		case vcc2StrDictModeU8RANS:
			raw, _, err := DecodeRANSInto(sc.ransBuf[:0], cPay, v.rows, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != v.rows {
				return dst[:0], ErrVCC2Corrupt
			}
			for i := range v.rows {
				c := uint16(raw[i])
				if int(c) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[i] = c
			}
		case vcc2StrDictModeU16Split:
			hiLen := int(binary.LittleEndian.Uint32(cPay[0:4]))
			hi, _, err1 := DecodeRANSInto(sc.ransBuf[:0], cPay[4:4+hiLen], v.rows, &sc.rans)
			sc.ransBuf = hi
			lo, _, err2 := DecodeRANSInto(sc.ransBuf2[:0], cPay[4+hiLen:], v.rows, &sc.rans)
			sc.ransBuf2 = lo
			if err1 != nil || err2 != nil || len(hi) != v.rows || len(lo) != v.rows {
				return dst[:0], ErrVCC2Corrupt
			}
			for i := range v.rows {
				c := (uint16(hi[i]) << 8) | uint16(lo[i])
				if int(c) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[i] = c
			}
		case vcc2StrDictModeBitpack:
			unpackU16LE(dst, cPay, cm.bitWidth)
			for i := range v.rows {
				if int(dst[i]) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
			}
		case vcc2StrDictModeBitpackRANS:
			wantLen := vccPackedBytes(v.rows, cm.bitWidth)
			raw, _, err := DecodeRANSInto(sc.ransBuf[:0], cPay, wantLen, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
			unpackU16LE(dst, raw, cm.bitWidth)
			for i := range v.rows {
				if int(dst[i]) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
			}
		default:
			return dst[:0], ErrVCC2Corrupt
		}
		return dst, nil
	case VCCEncStrFDFromDict, VCCEncStrFDFromDictRANS:
		p := cm.parent
		var pCodes []uint16
		if sc.seen[p] {
			pCodes = sc.codes[p][:v.rows]
		} else {
			if cap(sc.codes[p]) < v.rows {
				sc.codes[p] = make([]uint16, v.rows)
			}
			var err error
			pCodes, err = v.decodeStrCodesRecursive(p, sc.codes[p][:v.rows], sc)
			if err != nil {
				return dst[:0], err
			}
			sc.codes[p] = pCodes
			sc.seen[p] = true
		}
		if cm.enc == VCCEncStrFDFromDict {
			mOff := int(cm.mapOff)
			if cm.dictCount <= 256 {
				for i := range v.rows {
					dst[i] = uint16(v.payload[mOff+int(pCodes[i])])
				}
			} else {
				for i := range v.rows {
					dst[i] = binary.LittleEndian.Uint16(v.payload[mOff+int(pCodes[i])*2:])
				}
			}
			for ei := range int(cm.excCount) {
				off := int(cm.excOff) + ei*6
				er := binary.LittleEndian.Uint32(v.payload[off : off+4])
				ec := binary.LittleEndian.Uint16(v.payload[off+4 : off+6])
				dst[er] = ec
			}
			return dst, nil
		}
		// VCCEncStrFDFromDictRANS
		dc := int(cm.dictCount)
		codeB := 1
		if dc > 256 {
			codeB = 2
		}
		var mapRaw []byte
		if cm.subFlags&vcc2FDFlagMapRANS != 0 {
			wantLen := int(cm.mapLen) * codeB
			var err error
			mapRaw, _, err = DecodeRANSInto(sc.tmpBuf[:0], v.payload[cm.mapOff:cm.mapOff+cm.mapPayLen], wantLen, &sc.rans)
			sc.tmpBuf = mapRaw
			if err != nil || len(mapRaw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
		} else {
			mapRaw = v.payload[cm.mapOff : cm.mapOff+cm.mapPayLen]
		}
		if codeB == 1 {
			for i := range v.rows {
				c := uint16(mapRaw[int(pCodes[i])])
				if int(c) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[i] = c
			}
		} else {
			for i := range v.rows {
				c := binary.LittleEndian.Uint16(mapRaw[int(pCodes[i])*2:])
				if int(c) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[i] = c
			}
		}
		if cm.subFlags&vcc2FDFlagExcRANS != 0 {
			excPay := v.payload[cm.excOff : cm.excOff+cm.excPayLen]
			rRowLen := int(binary.LittleEndian.Uint32(excPay[0:4]))
			rowBytes, _, e1 := DecodeRANSInto(sc.ransBuf[:0], excPay[4:4+rRowLen], int(cm.excCount)*4, &sc.rans)
			sc.ransBuf = rowBytes
			codeBytes, _, e2 := DecodeRANSInto(sc.ransBuf2[:0], excPay[4+rRowLen:], int(cm.excCount)*2, &sc.rans)
			sc.ransBuf2 = codeBytes
			if e1 != nil || e2 != nil || len(rowBytes) != int(cm.excCount)*4 || len(codeBytes) != int(cm.excCount)*2 {
				return dst[:0], ErrVCC2Corrupt
			}
			var prev uint32
			for ei := range int(cm.excCount) {
				d := binary.LittleEndian.Uint32(rowBytes[ei*4:])
				er := prev + d
				if er >= uint32(v.rows) || (ei > 0 && d == 0) {
					return dst[:0], ErrVCC2Corrupt
				}
				ec := binary.LittleEndian.Uint16(codeBytes[ei*2:])
				if int(ec) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[er] = ec
				prev = er
			}
		} else {
			for ei := range int(cm.excCount) {
				off := int(cm.excOff) + ei*6
				er := binary.LittleEndian.Uint32(v.payload[off : off+4])
				ec := binary.LittleEndian.Uint16(v.payload[off+4 : off+6])
				dst[er] = ec
			}
		}
		return dst, nil
	default:
		return dst[:0], ErrVCC2Corrupt
	}
}

// DecodeStringColumnInto decodes any VCC2 string column into dst and arena with
// 0 B/op, 0 allocs/op warm when dst, arena, and sc are reused.
func (v *VCC2View) DecodeStringColumnInto(col int, dst [][]byte, arena []byte, sc *VCC2DecodeScratch) ([][]byte, []byte, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2String {
		return dst[:0], arena[:0], ErrVCC2Corrupt
	}
	if cap(dst) < v.rows {
		dst = make([][]byte, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	if v.rows == 0 {
		return dst, arena[:0], nil
	}
	if sc == nil {
		var local VCC2DecodeScratch
		sc = &local
	}
	cm := &v.cols[col]
	switch cm.enc {
	case VCCEncStrRaw:
		for r := range v.rows {
			s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+r*4:])
			e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(r+1)*4:])
			dst[r] = v.payload[int(cm.rawBytesOff)+int(s) : int(cm.rawBytesOff)+int(e)]
		}
		return dst, arena[:0], nil
	case VCCEncStrRawRANS:
		raw, _, err := DecodeRANSInto(arena[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], 0, &sc.rans)
		if err != nil {
			return dst[:0], raw[:0], ErrVCC2Corrupt
		}
		switch cm.subFlags {
		case vcc2StrRawOffFixed:
			fl := int(binary.LittleEndian.Uint32(v.payload[cm.dictLenOff : cm.dictLenOff+4]))
			if uint64(fl)*uint64(v.rows) != uint64(len(raw)) {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
			for r := range v.rows {
				dst[r] = raw[r*fl : (r+1)*fl]
			}
		case vcc2StrRawOffU8:
			lens, _, err2 := DecodeRANSInto(sc.tmpBuf[:0], v.payload[cm.dictLenOff:cm.dictLenOff+cm.dictLenLen], v.rows, &sc.rans)
			sc.tmpBuf = lens
			if err2 != nil || len(lens) != v.rows {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
			pos := 0
			for r := range v.rows {
				l := int(lens[r])
				if pos+l > len(raw) {
					return dst[:0], raw[:0], ErrVCC2Corrupt
				}
				dst[r] = raw[pos : pos+l]
				pos += l
			}
			if pos != len(raw) {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
		case vcc2StrRawOffRaw:
			offs := v.payload[cm.dictLenOff : cm.dictLenOff+cm.dictLenLen]
			total := int(binary.LittleEndian.Uint32(offs[v.rows*4:]))
			if total != len(raw) {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
			for r := range v.rows {
				s := binary.LittleEndian.Uint32(offs[r*4:])
				e := binary.LittleEndian.Uint32(offs[(r+1)*4:])
				dst[r] = raw[s:e]
			}
		default:
			return dst[:0], raw[:0], ErrVCC2Corrupt
		}
		return dst, raw, nil
	case VCCEncStrDict, VCCEncStrDictRANS, VCCEncStrFDFromDict, VCCEncStrFDFromDictRANS:
		if cap(sc.codes[col]) < v.rows {
			sc.codes[col] = make([]uint16, v.rows)
		}
		clear(sc.seen[:v.colCount])
		codes, err := v.decodeStrCodesRecursive(col, sc.codes[col][:v.rows], sc)
		if err != nil {
			return dst[:0], arena[:0], err
		}
		sc.codes[col] = codes
		for r := range v.rows {
			b, ok := v.DictEntryBytes(col, codes[r])
			if !ok {
				return dst[:0], arena[:0], ErrVCC2Corrupt
			}
			dst[r] = b
		}
		return dst, arena[:0], nil
	case VCCEncStrHexPack:
		const hexLower = "0123456789abcdef"
		const hexUpper = "0123456789ABCDEF"
		digits := hexLower
		if cm.subFlags&vcc2HexFlagUpper != 0 {
			digits = hexUpper
		}
		data := v.payload[cm.resOff : cm.resOff+cm.resLen]
		if cm.subFlags&vcc2HexFlagFixedLen != 0 {
			fl := int(cm.hexFixed)
			hasDash := cm.subFlags&vcc2HexFlagHasDash != 0
			need := v.rows * fl
			if cap(arena) < need {
				arena = make([]byte, need)
			}
			arena = arena[:need]
			wp := 0
			ap := 0
			for r := range v.rows {
				start := ap
				for i := range fl {
					if hasDash && i < 64 && (cm.hexDash&(uint64(1)<<uint(i))) != 0 {
						arena[ap] = '-'
						ap++
						continue
					}
					var nib byte
					if wp&1 == 0 {
						nib = data[wp>>1] >> 4
					} else {
						nib = data[wp>>1] & 0x0f
					}
					arena[ap] = digits[nib]
					ap++
					wp++
				}
				dst[r] = arena[start:ap]
			}
			return dst, arena, nil
		}
		offs := v.payload[cm.rawOffStart:]
		total := int(binary.LittleEndian.Uint32(offs[v.rows*4:]))
		if cap(arena) < total {
			arena = make([]byte, total)
		}
		arena = arena[:total]
		for r := range v.rows {
			s := int(binary.LittleEndian.Uint32(offs[r*4:]))
			e := int(binary.LittleEndian.Uint32(offs[(r+1)*4:]))
			for wp := s; wp < e; wp++ {
				var nib byte
				if wp&1 == 0 {
					nib = data[wp>>1] >> 4
				} else {
					nib = data[wp>>1] & 0x0f
				}
				arena[wp] = digits[nib]
			}
			dst[r] = arena[s:e]
		}
		return dst, arena, nil
	case VCCEncStrDotQuad:
		need := v.rows * 4
		if cap(sc.tmpBuf) < need {
			sc.tmpBuf = make([]byte, need)
		}
		var planes [4][]byte
		for pi := range 4 {
			dstP := sc.tmpBuf[pi*v.rows : (pi+1)*v.rows]
			p, _, err := DecodeRANSInto(dstP[:0], v.payload[cm.quadOff[pi]:cm.quadOff[pi]+cm.quadLen[pi]], v.rows, &sc.rans)
			if err != nil || len(p) != v.rows {
				return dst[:0], arena[:0], ErrVCC2Corrupt
			}
			planes[pi] = p
		}
		maxArena := v.rows * 15
		if cap(arena) < maxArena {
			arena = make([]byte, 0, maxArena)
		} else {
			arena = arena[:0]
		}
		// Track offsets first to survive if arena somehow didn't hold (it always does since IPv4 <= 15B).
		for r := range v.rows {
			start := len(arena)
			arena = vcc2AppendIPv4(arena, planes[0][r], planes[1][r], planes[2][r], planes[3][r])
			dst[r] = arena[start:len(arena)]
		}
		return dst, arena, nil
	default:
		return dst[:0], arena[:0], ErrVCC2Corrupt
	}
}

// DictEntryBytes returns the raw byte slice for dictionary code inside col (zero-copy).
func (v *VCC2View) DictEntryBytes(col int, code uint16) ([]byte, bool) {
	if col < 0 || col >= v.colCount {
		return nil, false
	}
	cm := &v.cols[col]
	if (cm.enc != VCCEncStrDict && cm.enc != VCCEncStrDictRANS && cm.enc != VCCEncStrFDFromDict && cm.enc != VCCEncStrFDFromDictRANS) || uint32(code) >= cm.dictCount {
		return nil, false
	}
	s := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+int(code)*4:])
	e := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+(int(code)+1)*4:])
	return v.payload[int(cm.dictBytesOff)+int(s) : int(cm.dictBytesOff)+int(e)], true
}

// DecodeStringAtInto appends string cell (col, row) into dst with 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeStringAtInto(col, row int, dst []byte) ([]byte, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows || v.cols[col].kind != VCC2String {
		return dst, false
	}
	cm := &v.cols[col]
	if cm.enc == VCCEncStrRaw {
		s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+row*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(row+1)*4:])
		return append(dst, v.payload[int(cm.rawBytesOff)+int(s):int(cm.rawBytesOff)+int(e)]...), true
	}
	if cm.enc == VCCEncStrHexPack {
		const hexLower = "0123456789abcdef"
		const hexUpper = "0123456789ABCDEF"
		digits := hexLower
		if cm.subFlags&vcc2HexFlagUpper != 0 {
			digits = hexUpper
		}
		data := v.payload[cm.resOff : cm.resOff+cm.resLen]
		if cm.subFlags&vcc2HexFlagFixedLen != 0 {
			fl := int(cm.hexFixed)
			hasDash := cm.subFlags&vcc2HexFlagHasDash != 0
			hexLen := fl
			if hasDash {
				hexLen = 0
				for i := range fl {
					if i >= 64 || (cm.hexDash&(uint64(1)<<uint(i))) == 0 {
						hexLen++
					}
				}
			}
			wp := row * hexLen
			for i := range fl {
				if hasDash && i < 64 && (cm.hexDash&(uint64(1)<<uint(i))) != 0 {
					dst = append(dst, '-')
					continue
				}
				var nib byte
				if wp&1 == 0 {
					nib = data[wp>>1] >> 4
				} else {
					nib = data[wp>>1] & 0x0f
				}
				dst = append(dst, digits[nib])
				wp++
			}
			return dst, true
		}
		offs := v.payload[cm.rawOffStart:]
		s := int(binary.LittleEndian.Uint32(offs[row*4:]))
		e := int(binary.LittleEndian.Uint32(offs[(row+1)*4:]))
		for wp := s; wp < e; wp++ {
			var nib byte
			if wp&1 == 0 {
				nib = data[wp>>1] >> 4
			} else {
				nib = data[wp>>1] & 0x0f
			}
			dst = append(dst, digits[nib])
		}
		return dst, true
	}
	if cm.enc == VCCEncStrDict || cm.enc == VCCEncStrFDFromDict || (cm.enc == VCCEncStrFDFromDictRANS && cm.subFlags&vcc2FDFlagExcRANS == 0) {
		if code, ok := v.strCodeAtFast(col, row); ok {
			b, ok := v.DictEntryBytes(col, code)
			if !ok {
				return dst, false
			}
			return append(dst, b...), true
		}
	}
	// Fallback for rANS-coded point reads (correctness path).
	var sc VCC2DecodeScratch
	return v.DecodeStringAtWithScratchInto(col, row, dst, &sc)
}

// DecodeStringAtWithScratchInto appends string cell (col, row) into dst, reusing sc.
func (v *VCC2View) DecodeStringAtWithScratchInto(col, row int, dst []byte, sc *VCC2DecodeScratch) ([]byte, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows || v.cols[col].kind != VCC2String {
		return dst, false
	}
	cm := &v.cols[col]
	if cm.enc == VCCEncStrRaw || cm.enc == VCCEncStrHexPack {
		return v.DecodeStringAtInto(col, row, dst)
	}
	if cm.enc == VCCEncStrDict || cm.enc == VCCEncStrFDFromDict {
		if code, ok := v.strCodeAtFast(col, row); ok {
			if b, ok := v.DictEntryBytes(col, code); ok {
				return append(dst, b...), true
			}
		}
	}
	var rowsBuf [][]byte
	var arena []byte
	var err error
	rowsBuf, arena, err = v.DecodeStringColumnInto(col, rowsBuf, arena, sc)
	if err != nil {
		return dst, false
	}
	return append(dst, rowsBuf[row]...), true
}

func (v *VCC2View) strCodeAtFast(col, row int) (uint16, bool) {
	cm := &v.cols[col]
	if cm.enc == VCCEncStrDict {
		if cm.dictCount <= 256 {
			return uint16(v.payload[int(cm.codesOff)+row]), true
		}
		return binary.LittleEndian.Uint16(v.payload[int(cm.codesOff)+row*2:]), true
	}
	if cm.enc == VCCEncStrFDFromDict {
		if cm.excCount > 0 {
			if idx, hit := vccFindExcIndex(v.payload[cm.excOff:], int(cm.excCount), 6, uint32(row)); hit {
				return binary.LittleEndian.Uint16(v.payload[int(cm.excOff)+idx*6+4:]), true
			}
		}
		pc, ok := v.strCodeAtFast(cm.parent, row)
		if !ok {
			return 0, false
		}
		if cm.dictCount <= 256 {
			return uint16(v.payload[int(cm.mapOff)+int(pc)]), true
		}
		return binary.LittleEndian.Uint16(v.payload[int(cm.mapOff)+int(pc)*2:]), true
	}
	if cm.enc == VCCEncStrFDFromDictRANS && cm.subFlags&vcc2FDFlagExcRANS == 0 {
		if cm.excCount > 0 {
			if idx, hit := vccFindExcIndex(v.payload[cm.excOff:], int(cm.excCount), 6, uint32(row)); hit {
				return binary.LittleEndian.Uint16(v.payload[int(cm.excOff)+idx*6+4:]), true
			}
		}
		if cm.subFlags&vcc2FDFlagMapRANS == 0 {
			pc, ok := v.strCodeAtFast(cm.parent, row)
			if !ok {
				return 0, false
			}
			if cm.dictCount <= 256 {
				return uint16(v.payload[int(cm.mapOff)+int(pc)]), true
			}
			return binary.LittleEndian.Uint16(v.payload[int(cm.mapOff)+int(pc)*2:]), true
		}
	}
	return 0, false
}

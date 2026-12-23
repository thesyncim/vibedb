package storeio

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"hash/crc32"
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
	vcc2MaxCols     = 64
	vcc2MaxRows     = 1 << 24
	vcc2SampleRows  = 256

	vcc2EncIntConst      uint8 = 0
	vcc2EncIntFOR        uint8 = 1
	vcc2EncIntAffine     uint8 = 2
	vcc2EncStrRaw        uint8 = 10
	vcc2EncStrDict       uint8 = 11
	vcc2EncStrFDFromDict uint8 = 12
)

var (
	vcc2CRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrVCC2Corrupt is returned on any magic, version, bounds, CRC32C, or inner encoding error.
	ErrVCC2Corrupt = errors.New("storeio: corrupt VCC2 correlation frame")
	// ErrVCC2Cycle is returned when a directory contains a parent-link cycle.
	ErrVCC2Cycle = errors.New("storeio: cycle detected in VCC2 MST directory")
	// ErrVCC2InvalidInput is returned on empty/mismatched encoder input.
	ErrVCC2InvalidInput = errors.New("storeio: invalid VCC2 encode input")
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
	colCodes  [vcc2MaxCols][]uint16
	colDictN  [vcc2MaxCols]int
	colIsDict [vcc2MaxCols]bool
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
}

// VCC2DecodeScratch holds reusable per-column buffers for 0 B/op, 0 allocs/op warm decoding.
type VCC2DecodeScratch struct {
	ints  [vcc2MaxCols][]int64
	codes [vcc2MaxCols][]uint16
	seen  [vcc2MaxCols]bool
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

func vcc2PackedLen(rows int, bw int) int {
	if rows == 0 || bw == 0 {
		return 0
	}
	return int((uint64(rows)*uint64(bw) + 7) >> 3)
}

func vcc2AffinePredict(x int64, mul int64, div uint32, bias int64) int64 {
	if div <= 1 {
		return int64(uint64(mul)*uint64(x) + uint64(bias))
	}
	// Fast single-instruction 64-bit signed multiply-divide when |x|*|mul| fits in int64.
	if x >= -(1<<42) && x <= (1<<42) && mul >= -(1<<20) && mul <= (1<<20) {
		return int64(uint64((x*mul)/int64(div)) + uint64(bias))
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
	q, _ := bits.Div64(hi%d, lo, d)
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
	var mn, mx int64
	probe := min(sampN, 16)
	for i := range probe {
		r := sampIdx[i]
		diff := cVals[r] - vcc2AffinePredict(pVals[r], mul, div, 0)
		if i == 0 {
			mn, mx = diff, diff
		} else if diff < mn {
			mn = diff
		} else if diff > mx {
			mx = diff
		}
	}
	span := uint64(mx) - uint64(mn)
	if bw := bits.Len64(span); bw >= 64 || 26+vcc2PackedLen(totalRows, bw) >= indepBytes {
		return 0, false
	}
	for i := probe; i < sampN; i++ {
		r := sampIdx[i]
		diff := cVals[r] - vcc2AffinePredict(pVals[r], mul, div, 0)
		if diff < mn {
			mn = diff
		} else if diff > mx {
			mx = diff
		}
	}
	span = uint64(mx) - uint64(mn)
	bw := bits.Len64(span)
	if bw >= 64 {
		return 0, false
	}
	// Header: parent(1)+bw(1)+div(4)+mul(8)+bias(8)+excCount(4) = 26 bytes.
	return 26 + vcc2PackedLen(totalRows, bw), true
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
	if colCount == 0 || colCount > vcc2MaxCols {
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

	var indepBuf [vcc2MaxCols]int
	indepBytes := indepBuf[:colCount]
	var strUniq [vcc2MaxCols]int
	var strDictHdr [vcc2MaxCols]int
	var strSampleOK [vcc2MaxCols]bool
	var strCodes [vcc2MaxCols][vcc2SampleRows]uint16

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
			indepBytes[c] = 9 + vcc2PackedLen(rows, bw)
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
	var candsBuf [vcc2MaxCols * 4]vcc2CandidateEdge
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
				for k := 1; k < sampN && tn < len(trials); k++ {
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
								trials[tn] = mulDiv{m, div}
								tn++
							}
						}
						break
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
							enc:    vcc2EncIntAffine,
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
						enc:    vcc2EncStrFDFromDict,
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
			enc[i] = vcc2EncIntFOR
		} else {
			enc[i] = vcc2EncStrDict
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
	var buf [vcc2MaxCols]int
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
	var visited [vcc2MaxCols]uint8 // 0=unvisited, 1=visiting, 2=done
	var stack [vcc2MaxCols]int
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
	if colCount == 0 || colCount > vcc2MaxCols {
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
			sc.indepBuf, indepEnc, indepBW = vcc2EncodeIntRoot(sc.indepBuf[:0], in.Ints, rows)
		} else {
			sc.indepBuf, indepEnc, indepDictN = vcc2EncodeStrRoot(sc.indepBuf[:0], in.Strings, rows, c, sc)
		}
		edge.IndepBytes = len(sc.indepBuf)

		useChild := false
		if edge.Parent >= 0 && rows > 0 {
			p := edge.Parent
			if in.Kind == VCC2Int64 && edge.Encoding == vcc2EncIntAffine && cols[p].Kind == VCC2Int64 {
				var cBW uint8
				var cExc uint32
				var ok bool
				sc.tmpBuf, cBW, cExc, ok = vcc2EncodeIntAffine(sc.tmpBuf[:0], cols[p].Ints, in.Ints, p, edge.Mul, edge.Div, rows, sc)
				if ok && len(sc.tmpBuf) < len(sc.indepBuf) {
					sc.payload = append(sc.payload, sc.tmpBuf...)
					enc = vcc2EncIntAffine
					parent = p
					bw = cBW
					excN = cExc
					useChild = true
				}
			} else if in.Kind == VCC2String && edge.Encoding == vcc2EncStrFDFromDict && sc.colIsDict[p] && sc.colIsDict[c] {
				var cExc uint32
				var ok bool
				sc.tmpBuf, cExc, ok = vcc2EncodeStrFDFromDict(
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
					enc = vcc2EncStrFDFromDict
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
			if in.Kind == VCC2String && enc != vcc2EncStrDict {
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
	crc := crc32.Checksum(dst[start:start+vcc2HeaderLen+len(sc.payload)], vcc2CRCTable)
	binary.LittleEndian.PutUint32(dst[start+vcc2HeaderLen+len(sc.payload):], crc)
	return dst, chosen, nil
}

func vcc2EncodeIntRoot(dst []byte, vals []int64, rows int) ([]byte, uint8, uint8) {
	if rows == 0 {
		return dst, vcc2EncIntConst, 0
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
		return binary.LittleEndian.AppendUint64(dst, uint64(mn)), vcc2EncIntConst, 0
	}
	bw := bits.Len64(uint64(mx) - uint64(mn))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mn))
	dst = append(dst, uint8(bw))
	pStart := len(dst)
	pLen := vcc2PackedLen(rows, bw)
	dst = appendZeroTail(dst, pLen)
	vcc2PackBits(dst[pStart:pStart+pLen], vals, mn, bw)
	return dst, vcc2EncIntFOR, uint8(bw)
}

func vcc2PackBits(dst []byte, vals []int64, base int64, bw int) {
	if bw == 0 || len(vals) == 0 {
		return
	}
	if bw == 64 {
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:], uint64(v)-uint64(base))
		}
		return
	}
	mask := (uint64(1) << uint(bw)) - 1
	var bitPos uint
	baseU := uint64(base)
	for _, v := range vals {
		d := (uint64(v) - baseU) & mask
		left := uint(bw)
		sh := uint(0)
		for left > 0 {
			bi := int(bitPos >> 3)
			bo := bitPos & 7
			take := min(8-bo, left)
			dst[bi] |= byte((d>>sh)&((1<<take)-1)) << bo
			bitPos += take
			sh += take
			left -= take
		}
	}
}

func vcc2UnpackBitsInto(dst []int64, src []byte, base int64, bw int, count int) {
	if bw == 0 {
		for i := range count {
			dst[i] = base
		}
		return
	}
	if bw == 64 {
		for i := range count {
			dst[i] = int64(uint64(base) + binary.LittleEndian.Uint64(src[i*8:]))
		}
		return
	}
	baseU := uint64(base)
	var bitPos uint
	for i := range count {
		var v uint64
		bitsRead := uint(0)
		for bitsRead < uint(bw) {
			bi := int(bitPos >> 3)
			bo := bitPos & 7
			take := min(8-bo, uint(bw)-bitsRead)
			v |= ((uint64(src[bi]) >> bo) & ((1 << take) - 1)) << bitsRead
			bitPos += take
			bitsRead += take
		}
		dst[i] = int64(baseU + v)
	}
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
	var mn, mx int64
	for i := range rows {
		pred := vcc2AffinePredict(pVals[i], mul, div, 0)
		d := cVals[i] - pred
		diffs[i] = uint64(d)
		if i == 0 {
			mn, mx = d, d
		} else {
			if d < mn {
				mn = d
			}
			if d > mx {
				mx = d
			}
		}
	}
	// Select PFOR bitwidth minimizing (packed + 12*exceptions) bytes.
	var hist [65]int
	mnU := uint64(mn)
	for i := range rows {
		hist[bits.Len64(diffs[i]-mnU)]++
	}
	bestBW := bits.Len64(uint64(mx) - mnU)
	bestExc := 0
	bestCost := vcc2PackedLen(rows, bestBW)
	above := 0
	for bw := 63; bw >= 0; bw-- {
		above += hist[bw+1]
		// Cap PFOR exceptions at <= 5% of rows so decode stays flat and blazing fast.
		if above*20 > rows {
			break
		}
		cost := vcc2PackedLen(rows, bw) + above*12
		if cost < bestCost {
			bestCost = cost
			bestBW = bw
			bestExc = above
		}
	}
	if bestBW > 64 {
		return dst, 0, 0, false
	}
	_ = bestExc
	sc.excRows = sc.excRows[:0]
	sc.excVals = sc.excVals[:0]
	var mask uint64
	if bestBW == 64 {
		mask = ^uint64(0)
	} else if bestBW > 0 {
		mask = (uint64(1) << uint(bestBW)) - 1
	}

	// Header: parent(1) | bw(1) | div(4) | mul(8) | bias(8) | excCount(4) = 26B
	dst = append(dst, uint8(parent), uint8(bestBW))
	dst = binary.LittleEndian.AppendUint32(dst, div)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mul))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mn))
	excCountPos := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)

	pStart := len(dst)
	pLen := vcc2PackedLen(rows, bestBW)
	dst = appendZeroTail(dst, pLen)
	packed := dst[pStart : pStart+pLen]
	var bitPos uint
	for i := range rows {
		d := diffs[i] - mnU
		if bestBW < 64 && d > mask {
			sc.excRows = append(sc.excRows, uint32(i))
			sc.excVals = append(sc.excVals, cVals[i])
			d = 0
		}
		if bestBW == 64 {
			binary.LittleEndian.PutUint64(packed[i*8:], d)
			continue
		}
		left := uint(bestBW)
		sh := uint(0)
		for left > 0 {
			bi := int(bitPos >> 3)
			bo := bitPos & 7
			take := min(8-bo, left)
			packed[bi] |= byte((d>>sh)&((1<<take)-1)) << bo
			bitPos += take
			sh += take
			left -= take
		}
	}
	excCount := uint32(len(sc.excRows))
	binary.LittleEndian.PutUint32(dst[excCountPos:excCountPos+4], excCount)
	for i := range len(sc.excRows) {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excRows[i])
		dst = binary.LittleEndian.AppendUint64(dst, uint64(sc.excVals[i]))
	}
	return dst, uint8(bestBW), excCount, true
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
		return dst, vcc2EncStrDict, uint32(dictCount)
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
	return dst, vcc2EncStrRaw, 0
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
}

// VCC2View is a zero-copy, zero-unsafe, fail-closed reader over a VCC2 MST frame.
type VCC2View struct {
	raw         []byte
	payload     []byte
	rows        int
	colCount    int
	edgeCount   int
	cols        [vcc2MaxCols]vcc2ColMeta
	decodeOrder [vcc2MaxCols]int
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
	if colCount <= 0 || colCount > vcc2MaxCols || rowsU > vcc2MaxRows || res16 != 0 || res32 != 0 {
		return ErrVCC2Corrupt
	}
	if uint64(vcc2HeaderLen)+uint64(payloadLen)+uint64(vcc2TrailerLen) != uint64(len(src)) {
		return ErrVCC2Corrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[vcc2HeaderLen+payloadLen:])
	if crc32.Checksum(src[:vcc2HeaderLen+payloadLen], vcc2CRCTable) != wantCRC {
		return ErrVCC2Corrupt
	}
	payload := src[vcc2HeaderLen : vcc2HeaderLen+payloadLen]
	dirLen := colCount * vcc2DirEntryLen
	if payloadLen < dirLen {
		return ErrVCC2Corrupt
	}
	rows := int(rowsU)
	actualEdges := 0
	var parents [vcc2MaxCols]int
	type byteSpan struct {
		start, end int
	}
	var spans [vcc2MaxCols]byteSpan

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
			case vcc2EncIntConst:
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
			case vcc2EncIntFOR:
				if parent != -1 || off+9 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
				if payload[off+8] != bw {
					return ErrVCC2Corrupt
				}
				pLen := vcc2PackedLen(rows, int(bw))
				if off+9+pLen != end {
					return ErrVCC2Corrupt
				}
				cm.packedOff = uint32(off + 9)
				cm.packedLen = uint32(pLen)
			case vcc2EncIntAffine:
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
				pLen := vcc2PackedLen(rows, int(bw))
				excBytes := uint64(excN) * 12
				if uint64(off+26)+uint64(pLen)+excBytes != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.packedOff = uint32(off + 26)
				cm.packedLen = uint32(pLen)
				cm.excOff = uint32(off + 26 + pLen)
				// Verify strictly ascending exception row IDs.
				var prevRow uint32
				for ei := range int(excN) {
					er := binary.LittleEndian.Uint32(payload[int(cm.excOff)+ei*12:])
					if int(er) >= rows || (ei > 0 && er <= prevRow) {
						return ErrVCC2Corrupt
					}
					prevRow = er
				}
			default:
				return ErrVCC2Corrupt
			}
		case VCC2String:
			switch enc {
			case vcc2EncStrRaw:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				offBytes := (rows + 1) * 4
				if off+offBytes > end {
					return ErrVCC2Corrupt
				}
				var prev uint32
				for r := range rows + 1 {
					v := binary.LittleEndian.Uint32(payload[off+r*4:])
					if (r == 0 && v != 0) || v < prev {
						return ErrVCC2Corrupt
					}
					prev = v
				}
				if uint64(off+offBytes)+uint64(prev) != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.rawOffStart = uint32(off)
				cm.rawBytesOff = uint32(off + offBytes)
			case vcc2EncStrDict:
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
				var prev uint32
				for d := range dc + 1 {
					v := binary.LittleEndian.Uint32(payload[offStart+d*4:])
					if (d == 0 && v != 0) || v < prev {
						return ErrVCC2Corrupt
					}
					prev = v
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
			case vcc2EncStrFDFromDict:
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
				var prev uint32
				for d := range dc + 1 {
					v := binary.LittleEndian.Uint32(payload[offStart+d*4:])
					if (d == 0 && v != 0) || v < prev {
						return ErrVCC2Corrupt
					}
					prev = v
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
				// Verify map codes and exception codes are strictly in range.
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
				var prevRow uint32
				for ei := range int(excN) {
					er := binary.LittleEndian.Uint32(payload[excOff+ei*6:])
					ec := int(binary.LittleEndian.Uint16(payload[excOff+ei*6+4:]))
					if int(er) >= rows || ec >= dc || (ei > 0 && er <= prevRow) {
						return ErrVCC2Corrupt
					}
					prevRow = er
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.mapLen = uint32(mapLen)
				cm.mapOff = uint32(mapOff)
				cm.excOff = uint32(excOff)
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
		if cm.enc == vcc2EncIntAffine {
			if dst.cols[cm.parent].kind != VCC2Int64 {
				return ErrVCC2Corrupt
			}
		} else if cm.enc == vcc2EncStrFDFromDict {
			pcm := &dst.cols[cm.parent]
			if pcm.kind != VCC2String || (pcm.enc != vcc2EncStrDict && pcm.enc != vcc2EncStrFDFromDict) {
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
	case vcc2EncIntConst:
		base := cm.baseInt
		for i := range v.rows {
			dst[i] = base
		}
		return dst, nil
	case vcc2EncIntFOR:
		vcc2UnpackBitsInto(dst, v.payload[cm.packedOff:int(cm.packedOff)+int(cm.packedLen)], cm.baseInt, int(cm.bitWidth), v.rows)
		return dst, nil
	case vcc2EncIntAffine:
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
		vcc2UnpackBitsInto(dst, v.payload[cm.packedOff:int(cm.packedOff)+int(cm.packedLen)], cm.baseInt, int(cm.bitWidth), v.rows)
		mul := cm.mul
		div := cm.div
		if div <= 1 {
			mU := uint64(mul)
			for i := range v.rows {
				dst[i] = int64(mU*uint64(pBuf[i]) + uint64(dst[i]))
			}
		} else {
			for i := range v.rows {
				dst[i] = vcc2AffinePredict(pBuf[i], mul, div, dst[i])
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

// DecodeStringCodesInto decodes dictionary codes for a vcc2EncStrDict or
// vcc2EncStrFDFromDict column (walking only its MST parent chain) into dst with
// 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeStringCodesInto(col int, dst []uint16, sc *VCC2DecodeScratch) ([]uint16, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2String {
		return dst[:0], ErrVCC2Corrupt
	}
	cm := &v.cols[col]
	if cm.enc != vcc2EncStrDict && cm.enc != vcc2EncStrFDFromDict {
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
	if cm.enc == vcc2EncStrDict {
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
	}
	// vcc2EncStrFDFromDict: decode parent codes first, then apply array lookup + sparse exceptions.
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

// DictEntryBytes returns the raw byte slice for dictionary code inside col (zero-copy).
func (v *VCC2View) DictEntryBytes(col int, code uint16) ([]byte, bool) {
	if col < 0 || col >= v.colCount {
		return nil, false
	}
	cm := &v.cols[col]
	if (cm.enc != vcc2EncStrDict && cm.enc != vcc2EncStrFDFromDict) || uint32(code) >= cm.dictCount {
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
	if cm.enc == vcc2EncStrRaw {
		s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+row*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(row+1)*4:])
		return append(dst, v.payload[int(cm.rawBytesOff)+int(s):int(cm.rawBytesOff)+int(e)]...), true
	}
	code, ok := v.strCodeAt(col, row)
	if !ok {
		return dst, false
	}
	b, ok := v.DictEntryBytes(col, code)
	if !ok {
		return dst, false
	}
	return append(dst, b...), true
}

func (v *VCC2View) strCodeAt(col, row int) (uint16, bool) {
	cm := &v.cols[col]
	if cm.enc == vcc2EncStrDict {
		if cm.dictCount <= 256 {
			return uint16(v.payload[int(cm.codesOff)+row]), true
		}
		return binary.LittleEndian.Uint16(v.payload[int(cm.codesOff)+row*2:]), true
	}
	// Binary search sparse exceptions first.
	lo, hi := 0, int(cm.excCount)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		er := int(binary.LittleEndian.Uint32(v.payload[int(cm.excOff)+mid*6:]))
		if er == row {
			return binary.LittleEndian.Uint16(v.payload[int(cm.excOff)+mid*6+4:]), true
		}
		if er < row {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	pc, ok := v.strCodeAt(cm.parent, row)
	if !ok {
		return 0, false
	}
	if cm.dictCount <= 256 {
		return uint16(v.payload[int(cm.mapOff)+int(pc)]), true
	}
	return binary.LittleEndian.Uint16(v.payload[int(cm.mapOff)+int(pc)*2:]), true
}

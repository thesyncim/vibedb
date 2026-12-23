package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

// HLC1 provides branchless 2D (32-bit x 2 -> uint64) and 3D (21-bit x 3 -> uint64)
// Hilbert space-filling curve codecs, exact best-first box-to-interval decomposition
// with budget-controlled coalescing, sorted leaf-range pruning, and a compact
// CRC32C-checked leaf-directory wire frame.
//
// Invariants:
//   - Hilbert2DEncode/Decode and Hilbert3DEncode/Decode are exact bijections
//     matching VZM2's HilbertEncode2D/Decode2D and HilbertEncode3D/Decode3D bit-for-bit.
//   - Every interval slice produced by HilbertBox2DIntervalsInto and
//     HilbertBox3DIntervalsInto is sorted, disjoint, non-adjacent, contains at most
//     maxSpans intervals, and is a guaranteed superset of the query box (zero false negatives).
//   - All encode/decode tables are immutable after package init; lookup and
//     encode/decode functions are safe for concurrent use. HilbertScratch is
//     caller-owned and not safe for concurrent use.
//   - Zero unsafe; hot paths perform 0 B/op and 0 allocs/op when dst and scratch are reused.
//
// Hilbert3DBits is the per-axis precision of 3D Hilbert keys (3*21 = 63 bits).
const (
	Hilbert3DBits            = 21
	Hilbert3DMaxCoord uint32 = (1 << Hilbert3DBits) - 1

	HilbertDefaultMaxSpans = 32
	HilbertDefaultMaxWork  = 64

	hlc1Magic0, hlc1Magic1, hlc1Magic2, hlc1Magic3 = 'H', 'L', 'C', '1'
	hlc1Version                                    = 1
	hlc1HdrLen                                     = 24
	hlc1SpanLen                                    = 16
)

var (
	// ErrHilbertBounds reports invalid query box bounds, out-of-range 3D coordinates,
	// or a non-positive maxSpans budget.
	ErrHilbertBounds = errors.New("storeio: invalid Hilbert query bounds")
	// ErrHilbertCorrupt reports a truncated, malformed, unsorted, or CRC-invalid HLC1 frame.
	ErrHilbertCorrupt = errors.New("storeio: corrupt HLC1 leaf index")

	hlc1CRCTable = crc32.MakeTable(crc32.Castagnoli)

	// 2D Hilbert tables (4 orientation states; 1-bit and 2-bit-per-axis forms).
	// Entry layout: (outBits << 2) | nextState.
	hilbert2DEnc1 [4][4]uint8
	hilbert2DDec1 [4][4]uint8
	hilbert2DEnc2 [4][16]uint8
	hilbert2DDec2 [4][16]uint8

	// 3D Skilling Hilbert tables (48 reachable signed-permutation states padded to 64
	// so state&63 eliminates bounds checks). Entry layout: (rawPosOrOct << 6) | nextState.
	hilbert3DEnc [64][8]uint16
	hilbert3DDec [64][8]uint16
)

func init() {
	initHilbert2DTables()
	initHilbert3DTables()
}

func initHilbert2DTables() {
	type st2 struct{ swap, fx, fy uint8 }
	seen := map[st2]uint8{{}: 0}
	queue := []st2{{}}
	for head := 0; head < len(queue); head++ {
		st := queue[head]
		for rx := uint8(0); rx < 2; rx++ {
			for ry := uint8(0); ry < 2; ry++ {
				tx, ty := rx, ry
				if st.swap != 0 {
					tx, ty = ty, tx
				}
				tx, ty = tx^st.fx, ty^st.fy
				q := (3 * tx) ^ ty
				nst := st
				if ty == 0 {
					if tx == 1 {
						nst.fx ^= 1
						nst.fy ^= 1
					}
					nst.swap ^= 1
					nst.fx, nst.fy = nst.fy, nst.fx
				}
				id, ok := seen[nst]
				if !ok {
					id = uint8(len(seen))
					seen[nst] = id
					queue = append(queue, nst)
				}
				oct := (rx << 1) | ry
				hilbert2DEnc1[head][oct] = (q << 2) | id
				hilbert2DDec1[head][q] = (oct << 2) | id
			}
		}
	}
	for s := range 4 {
		for x2 := range 4 {
			for y2 := range 4 {
				e1 := hilbert2DEnc1[s][uint8(((x2>>1)&1)<<1)|uint8((y2>>1)&1)]
				e2 := hilbert2DEnc1[e1&3][uint8((x2&1)<<1)|uint8(y2&1)]
				q4 := ((e1 >> 2) << 2) | (e2 >> 2)
				nib := uint8((x2 << 2) | y2)
				hilbert2DEnc2[s][nib] = (q4 << 2) | (e2 & 3)
				hilbert2DDec2[s][q4] = (nib << 2) | (e2 & 3)
			}
		}
	}
}

func initHilbert3DTables() {
	type st3 struct{ perm, flip [3]uint8 }
	initSt := st3{perm: [3]uint8{0, 1, 2}}
	seen := map[st3]uint16{initSt: 0}
	queue := []st3{initSt}
	for head := 0; head < len(queue); head++ {
		st := queue[head]
		for oct := range 8 {
			var c [3]uint8
			for j := range 3 {
				c[j] = uint8((oct>>(2-st.perm[j]))&1) ^ st.flip[j]
			}
			nst := st
			for i := range 3 {
				if c[i] != 0 {
					nst.flip[0] ^= 1
				} else {
					nst.perm[0], nst.perm[i] = nst.perm[i], nst.perm[0]
					nst.flip[0], nst.flip[i] = nst.flip[i], nst.flip[0]
				}
			}
			id, ok := seen[nst]
			if !ok {
				id = uint16(len(seen))
				seen[nst] = id
				queue = append(queue, nst)
			}
			rawPos := uint16((c[0] << 2) | ((c[1] ^ c[0]) << 1) | (c[2] ^ c[1] ^ c[0]))
			hilbert3DEnc[head][oct] = (rawPos << 6) | id
			hilbert3DDec[head][rawPos] = (uint16(oct) << 6) | id
		}
	}
}

// Hilbert2DEncode maps a full 32-bit coordinate pair (x, y) to its bijective
// 64-bit Hilbert index using 16 branchless 2-bit-per-axis table lookups.
func Hilbert2DEncode(x, y uint32) uint64 {
	var state uint8
	var d uint64
	for shift := uint(30); ; shift -= 2 {
		nib := (((x >> shift) & 3) << 2) | ((y >> shift) & 3)
		e := hilbert2DEnc2[state&3][nib]
		d = (d << 4) | uint64(e>>2)
		state = e & 3
		if shift == 0 {
			return d
		}
	}
}

// Hilbert2DDecode is the exact inverse of Hilbert2DEncode.
func Hilbert2DDecode(d uint64) (x, y uint32) {
	var state uint8
	for shift := uint(60); ; shift -= 4 {
		e := hilbert2DDec2[state&3][(d>>shift)&15]
		nib := uint32(e >> 2)
		state = e & 3
		x = (x << 2) | (nib >> 2)
		y = (y << 2) | (nib & 3)
		if shift == 0 {
			return x, y
		}
	}
}

// Hilbert3DEncode maps 21-bit coordinates (x, y, z) to their bijective 63-bit
// Skilling Hilbert index using 21 branchless table lookups.
func Hilbert3DEncode(x, y, z uint32) uint64 {
	x &= Hilbert3DMaxCoord
	y &= Hilbert3DMaxCoord
	z &= Hilbert3DMaxCoord
	var state uint16
	var gpar, d uint64
	for shift := uint(Hilbert3DBits - 1); ; shift-- {
		oct := (((x >> shift) & 1) << 2) | (((y >> shift) & 1) << 1) | ((z >> shift) & 1)
		e := hilbert3DEnc[state&63][oct]
		rawPos := uint64(e >> 6)
		state = e & 63
		d = (d << 3) | (rawPos ^ gpar)
		gpar ^= (rawPos & 1) * 7
		if shift == 0 {
			return d
		}
	}
}

// Hilbert3DDecode is the exact inverse of Hilbert3DEncode over 21-bit axes.
func Hilbert3DDecode(d uint64) (x, y, z uint32) {
	var state uint16
	var gpar uint64
	for shift := uint((Hilbert3DBits - 1) * 3); ; shift -= 3 {
		rawPos := ((d >> shift) & 7) ^ gpar
		gpar ^= (rawPos & 1) * 7
		e := hilbert3DDec[state&63][rawPos]
		oct := uint32(e >> 6)
		state = e & 63
		x = (x << 1) | (oct >> 2)
		y = (y << 1) | ((oct >> 1) & 1)
		z = (z << 1) | (oct & 1)
		if shift == 0 {
			return x, y, z
		}
	}
}

// HilbertSpan is an inclusive Hilbert curve index interval [Lo, Hi].
type HilbertSpan struct {
	Lo uint64
	Hi uint64
}

type hilbertNode struct {
	dLo, waste uint64
	x0, y0, z0 uint32
	level, st  uint8
	gpar       uint8
}

// HilbertScratch holds reusable caller-owned buffers so box-to-interval
// decomposition performs zero heap allocations once warm. Contains no GC pointers.
type HilbertScratch struct {
	heap []hilbertNode
	tmp  []HilbertSpan
}

// Reset clears active lengths while retaining backing capacity.
func (s *HilbertScratch) Reset() {
	s.heap = s.heap[:0]
	s.tmp = s.tmp[:0]
}

func (s *HilbertScratch) push(n hilbertNode) {
	s.heap = append(s.heap, n)
	i := len(s.heap) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if s.heap[p].waste >= s.heap[i].waste {
			break
		}
		s.heap[p], s.heap[i] = s.heap[i], s.heap[p]
		i = p
	}
}

func (s *HilbertScratch) pop() hilbertNode {
	top := s.heap[0]
	last := len(s.heap) - 1
	if last == 0 {
		s.heap = s.heap[:0]
		return top
	}
	s.heap[0] = s.heap[last]
	s.heap = s.heap[:last]
	i := 0
	for {
		l := (i << 1) + 1
		if l >= last {
			break
		}
		best := l
		if r := l + 1; r < last && s.heap[r].waste > s.heap[l].waste {
			best = r
		}
		if s.heap[i].waste >= s.heap[best].waste {
			break
		}
		s.heap[i], s.heap[best] = s.heap[best], s.heap[i]
		i = best
	}
	return top
}

// HilbertBox2DIntervalsInto decomposes [xLo..xHi] x [yLo..yHi] into at most
// maxSpans sorted, disjoint, non-adjacent Hilbert intervals appended to dst.
// Uses best-first max-waste-area subdivision with zero false negatives.
func HilbertBox2DIntervalsInto(dst []HilbertSpan, xLo, yLo, xHi, yHi uint32, maxSpans int, scratch *HilbertScratch) ([]HilbertSpan, error) {
	if xLo > xHi || yLo > yHi || maxSpans <= 0 {
		return dst, ErrHilbertBounds
	}
	if xLo == 0 && yLo == 0 && xHi == math.MaxUint32 && yHi == math.MaxUint32 {
		return append(dst, HilbertSpan{Lo: 0, Hi: math.MaxUint64}), nil
	}
	if xLo == xHi && yLo == yHi {
		h := Hilbert2DEncode(xLo, yLo)
		return append(dst, HilbertSpan{Lo: h, Hi: h}), nil
	}
	var local HilbertScratch
	if scratch == nil {
		scratch = &local
	}
	scratch.Reset()
	// Jump straight to the lowest common ancestor cell containing the box.
	lcaLvl := uint(bits.Len32((xLo ^ xHi) | (yLo ^ yHi)))
	var dPre uint64
	var st uint8
	for shift := uint(31); shift >= lcaLvl; shift-- {
		oct := (((xLo >> shift) & 1) << 1) | ((yLo >> shift) & 1)
		e := hilbert2DEnc1[st&3][oct]
		dPre = (dPre << 2) | uint64(e>>2)
		st = e & 3
		if shift == 0 {
			break
		}
	}
	mask := ^uint32(0) << lcaLvl
	root := hilbertNode{dLo: dPre << (lcaLvl * 2), x0: xLo & mask, y0: yLo & mask, level: uint8(lcaLvl), st: st}
	maxWork := min(max(maxSpans*2, HilbertDefaultMaxWork), 512)
	expand2D(root, xLo, yLo, xHi, yHi, scratch)
	for len(scratch.heap) > 0 && len(scratch.tmp)+len(scratch.heap)+3 <= maxWork {
		if scratch.heap[0].level == 0 {
			break
		}
		expand2D(scratch.pop(), xLo, yLo, xHi, yHi, scratch)
	}
	for i := range scratch.heap {
		n := scratch.heap[i]
		scratch.tmp = append(scratch.tmp, HilbertSpan{Lo: n.dLo, Hi: n.dLo + (uint64(1) << (uint(n.level) * 2)) - 1})
	}
	scratch.heap = scratch.heap[:0]
	return coalesceSpansInto(dst, scratch.tmp, maxSpans), nil
}

func expand2D(parent hilbertNode, qxLo, qyLo, qxHi, qyHi uint32, sc *HilbertScratch) {
	childLvl := parent.level - 1
	side := uint64(1) << childLvl
	area := side * side
	childShift := uint(childLvl)
	for pos := uint8(0); pos < 4; pos++ {
		e := hilbert2DDec1[parent.st&3][pos]
		oct := e >> 2
		cx0 := parent.x0 | (uint32(oct>>1) << childShift)
		cy0 := parent.y0 | (uint32(oct&1) << childShift)
		cx1, cy1 := cx0+uint32(side-1), cy0+uint32(side-1)
		if cx1 < qxLo || cx0 > qxHi || cy1 < qyLo || cy0 > qyHi {
			continue
		}
		dLo := parent.dLo + uint64(pos)*area
		if cx0 >= qxLo && cx1 <= qxHi && cy0 >= qyLo && cy1 <= qyHi {
			sc.tmp = append(sc.tmp, HilbertSpan{Lo: dLo, Hi: dLo + area - 1})
		} else if childLvl == 0 {
			sc.tmp = append(sc.tmp, HilbertSpan{Lo: dLo, Hi: dLo})
		} else {
			ox := uint64(min(cx1, qxHi)-max(cx0, qxLo)) + 1
			oy := uint64(min(cy1, qyHi)-max(cy0, qyLo)) + 1
			sc.push(hilbertNode{dLo: dLo, waste: area - ox*oy, x0: cx0, y0: cy0, level: childLvl, st: e & 3})
		}
	}
}

// HilbertBox3DIntervalsInto decomposes [xLo..xHi] x [yLo..yHi] x [zLo..zHi]
// (each axis in [0, Hilbert3DMaxCoord]) into at most maxSpans sorted, disjoint,
// non-adjacent Hilbert intervals appended to dst with zero false negatives.
func HilbertBox3DIntervalsInto(dst []HilbertSpan, xLo, yLo, zLo, xHi, yHi, zHi uint32, maxSpans int, scratch *HilbertScratch) ([]HilbertSpan, error) {
	if xLo > xHi || yLo > yHi || zLo > zHi ||
		xHi > Hilbert3DMaxCoord || yHi > Hilbert3DMaxCoord || zHi > Hilbert3DMaxCoord || maxSpans <= 0 {
		return dst, ErrHilbertBounds
	}
	if xLo == 0 && yLo == 0 && zLo == 0 &&
		xHi == Hilbert3DMaxCoord && yHi == Hilbert3DMaxCoord && zHi == Hilbert3DMaxCoord {
		return append(dst, HilbertSpan{Lo: 0, Hi: (uint64(1) << (Hilbert3DBits * 3)) - 1}), nil
	}
	if xLo == xHi && yLo == yHi && zLo == zHi {
		h := Hilbert3DEncode(xLo, yLo, zLo)
		return append(dst, HilbertSpan{Lo: h, Hi: h}), nil
	}
	var local HilbertScratch
	if scratch == nil {
		scratch = &local
	}
	scratch.Reset()
	lcaLvl := uint(bits.Len32((xLo ^ xHi) | (yLo ^ yHi) | (zLo ^ zHi)))
	var dPre, gpar uint64
	var st uint16
	for shift := uint(Hilbert3DBits - 1); shift >= lcaLvl; shift-- {
		oct := (((xLo >> shift) & 1) << 2) | (((yLo >> shift) & 1) << 1) | ((zLo >> shift) & 1)
		e := hilbert3DEnc[st&63][oct]
		rawPos := uint64(e >> 6)
		st = e & 63
		dPre = (dPre << 3) | (rawPos ^ gpar)
		gpar ^= (rawPos & 1) * 7
		if shift == 0 {
			break
		}
	}
	mask := ^uint32(0) << lcaLvl
	root := hilbertNode{dLo: dPre << (lcaLvl * 3), x0: xLo & mask, y0: yLo & mask, z0: zLo & mask, level: uint8(lcaLvl), st: uint8(st), gpar: uint8(gpar)}
	maxWork := min(max(maxSpans*2, HilbertDefaultMaxWork), 512)
	expand3D(root, xLo, yLo, zLo, xHi, yHi, zHi, scratch)
	for len(scratch.heap) > 0 && len(scratch.tmp)+len(scratch.heap)+7 <= maxWork {
		if scratch.heap[0].level == 0 {
			break
		}
		expand3D(scratch.pop(), xLo, yLo, zLo, xHi, yHi, zHi, scratch)
	}
	for i := range scratch.heap {
		n := scratch.heap[i]
		scratch.tmp = append(scratch.tmp, HilbertSpan{Lo: n.dLo, Hi: n.dLo + (uint64(1) << (uint(n.level) * 3)) - 1})
	}
	scratch.heap = scratch.heap[:0]
	return coalesceSpansInto(dst, scratch.tmp, maxSpans), nil
}

func expand3D(parent hilbertNode, qxLo, qyLo, qzLo, qxHi, qyHi, qzHi uint32, sc *HilbertScratch) {
	childLvl := parent.level - 1
	side := uint64(1) << childLvl
	vol := side * side * side
	childShift := uint(childLvl)
	gpar := uint64(parent.gpar)
	for pos := uint64(0); pos < 8; pos++ {
		rawPos := pos ^ gpar
		ngpar := uint8(gpar ^ ((rawPos & 1) * 7))
		e := hilbert3DDec[parent.st&63][rawPos]
		oct := uint32(e >> 6)
		cx0 := parent.x0 | ((oct >> 2) << childShift)
		cy0 := parent.y0 | (((oct >> 1) & 1) << childShift)
		cz0 := parent.z0 | ((oct & 1) << childShift)
		cx1, cy1, cz1 := cx0+uint32(side-1), cy0+uint32(side-1), cz0+uint32(side-1)
		if cx1 < qxLo || cx0 > qxHi || cy1 < qyLo || cy0 > qyHi || cz1 < qzLo || cz0 > qzHi {
			continue
		}
		dLo := parent.dLo + pos*vol
		if cx0 >= qxLo && cx1 <= qxHi && cy0 >= qyLo && cy1 <= qyHi && cz0 >= qzLo && cz1 <= qzHi {
			sc.tmp = append(sc.tmp, HilbertSpan{Lo: dLo, Hi: dLo + vol - 1})
		} else if childLvl == 0 {
			sc.tmp = append(sc.tmp, HilbertSpan{Lo: dLo, Hi: dLo})
		} else {
			ox := uint64(min(cx1, qxHi)-max(cx0, qxLo)) + 1
			oy := uint64(min(cy1, qyHi)-max(cy0, qyLo)) + 1
			oz := uint64(min(cz1, qzHi)-max(cz0, qzLo)) + 1
			sc.push(hilbertNode{dLo: dLo, waste: vol - ox*oy*oz, x0: cx0, y0: cy0, z0: cz0, level: childLvl, st: uint8(e & 63), gpar: ngpar})
		}
	}
}

// Hilb coalesce/prune/HLC1 helpers.
func coalesceSpansInto(dst, raw []HilbertSpan, maxSpans int) []HilbertSpan {
	n := len(raw)
	if n == 0 {
		return dst
	}
	for gap := n >> 1; gap > 0; gap >>= 1 {
		for i := gap; i < n; i++ {
			key, j := raw[i], i
			for j >= gap && (raw[j-gap].Lo > key.Lo || (raw[j-gap].Lo == key.Lo && raw[j-gap].Hi > key.Hi)) {
				raw[j] = raw[j-gap]
				j -= gap
			}
			raw[j] = key
		}
	}
	w := 0
	for i := 1; i < n; i++ {
		if raw[i].Lo <= raw[w].Hi || (raw[w].Hi < math.MaxUint64 && raw[i].Lo == raw[w].Hi+1) {
			raw[w].Hi = max(raw[w].Hi, raw[i].Hi)
		} else {
			w++
			raw[w] = raw[i]
		}
	}
	spans := raw[:w+1]
	for len(spans) > maxSpans {
		bestIdx, bestGap := 0, spans[1].Lo-spans[0].Hi-1
		for i := 1; i < len(spans)-1; i++ {
			if g := spans[i+1].Lo - spans[i].Hi - 1; g < bestGap {
				bestGap, bestIdx = g, i
			}
		}
		spans[bestIdx].Hi = spans[bestIdx+1].Hi
		copy(spans[bestIdx+1:], spans[bestIdx+2:])
		spans = spans[:len(spans)-1]
	}
	return append(dst, spans...)
}

// HilbertPruneLeavesInto appends indices of sorted Hilbert-clustered leaf ranges
// that intersect any interval in sorted spans. Zero heap allocations when dst has capacity.
func HilbertPruneLeavesInto(dst []uint32, leaves, spans []HilbertSpan) []uint32 {
	if len(leaves) == 0 || len(spans) == 0 {
		return dst
	}
	li := 0
	for si := range spans {
		sLo := spans[si].Lo
		sHi := spans[si].Hi
		// Advance li with binary search when far behind sLo.
		lo, hi := li, len(leaves)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if leaves[mid].Hi < sLo {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		li = lo
		for li < len(leaves) && leaves[li].Lo <= sHi {
			dst = append(dst, uint32(li))
			li++
		}
		if li >= len(leaves) {
			break
		}
	}
	return dst
}

// MarshalHLC1Into serializes sorted, disjoint Hilbert leaf bounds into a
// CRC32C-protected HLC1 directory frame (24-byte LE header + 16 B/leaf).
func MarshalHLC1Into(dst []byte, dims uint8, leaves []HilbertSpan) ([]byte, error) {
	if dims != 2 && dims != 3 {
		return dst, ErrHilbertBounds
	}
	if uint64(len(leaves)) > math.MaxUint32/hlc1SpanLen {
		return dst, ErrHilbertBounds
	}
	for i, sp := range leaves {
		if sp.Lo > sp.Hi || (i > 0 && sp.Lo <= leaves[i-1].Hi) {
			return dst, ErrHilbertCorrupt
		}
	}
	payLen := len(leaves) * hlc1SpanLen
	total := hlc1HdrLen + payLen
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start : start+total]
	clear(buf[:hlc1HdrLen])
	buf[0], buf[1], buf[2], buf[3] = hlc1Magic0, hlc1Magic1, hlc1Magic2, hlc1Magic3
	buf[4] = hlc1Version
	buf[5] = dims
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(leaves)))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(payLen))
	off := hlc1HdrLen
	for _, sp := range leaves {
		binary.LittleEndian.PutUint64(buf[off:off+8], sp.Lo)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], sp.Hi)
		off += hlc1SpanLen
	}
	binary.LittleEndian.PutUint32(buf[20:24], crc32.Checksum(buf[hlc1HdrLen:], hlc1CRCTable))
	return dst, nil
}

// OpenHLC1View validates an HLC1 leaf directory frame fail-closed and decodes
// its sorted Hilbert leaf bounds into dst[:0]. Returns 0 allocs warm.
func OpenHLC1View(src []byte, dst []HilbertSpan) ([]HilbertSpan, uint8, error) {
	if len(src) < hlc1HdrLen {
		return dst, 0, ErrHilbertCorrupt
	}
	if src[0] != hlc1Magic0 || src[1] != hlc1Magic1 || src[2] != hlc1Magic2 || src[3] != hlc1Magic3 {
		return dst, 0, ErrHilbertCorrupt
	}
	dims := src[5]
	if src[4] != hlc1Version || (dims != 2 && dims != 3) || src[6] != 0 || src[7] != 0 {
		return dst, 0, ErrHilbertCorrupt
	}
	if binary.LittleEndian.Uint32(src[12:16]) != 0 {
		return dst, 0, ErrHilbertCorrupt
	}
	n := int(binary.LittleEndian.Uint32(src[8:12]))
	payLen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	if payLen != uint64(n)*hlc1SpanLen || uint64(hlc1HdrLen)+payLen != uint64(len(src)) {
		return dst, 0, ErrHilbertCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[20:24])
	if crc32.Checksum(src[hlc1HdrLen:], hlc1CRCTable) != wantCRC {
		return dst, 0, ErrHilbertCorrupt
	}
	out := slices.Grow(dst[:0], n)[:n]
	off := hlc1HdrLen
	var prevHi uint64
	for i := range n {
		lo := binary.LittleEndian.Uint64(src[off : off+8])
		hi := binary.LittleEndian.Uint64(src[off+8 : off+16])
		if lo > hi || (i > 0 && lo <= prevHi) {
			return out[:0], 0, ErrHilbertCorrupt
		}
		out[i] = HilbertSpan{Lo: lo, Hi: hi}
		prevHi = hi
		off += hlc1SpanLen
	}
	return out, dims, nil
}

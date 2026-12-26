package storeio

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// BSI1 is a zero-copy, fail-closed, Castagnoli CRC32C-checked Bit-Sliced Index
// stored as FOR-shifted VRP1+EF16 posting slices (O'Neil & Quass, SIGMOD 1997).
//
// Header (32 bytes, little-endian):
//
//	magic("BSI1", 4B) | ver(u8=1) | bitWidth(u8, 0..64) | flags(u8=0) | reserved(u8=0) |
//	rows(u32) | minVal(i64 LE) | maxVal(i64 LE) | ebmLen(u32)
//
// Slice length table: bitWidth * u32 LE.
// Payloads: ebm (VRP1) followed by slice[0..bitWidth-1] (each VRP1).
// Trailer: 4-byte Castagnoli CRC32C over header + table + payloads.
const (
	bsiMagic0  = 'B'
	bsiMagic1  = 'S'
	bsiMagic2  = 'I'
	bsiMagic3  = '1'
	bsiVersion = 1
	bsiHdrLen  = 32
	bsiCRCLen  = 4
)

// ErrBSI1Corrupt is returned when a BSI1 block fails framing, CRC32C, or inner
// VRP1 validation.
var ErrBSI1Corrupt = errors.New("storeio: corrupt BSI1 bit-sliced index")

// BSIScratch holds caller-owned reusable ping-pong buffers so multi-way VRP1
// algebra, BSI range filters, and zero-decode aggregations allocate 0 B warm.
type BSIScratch struct {
	rp      RoaringScratch
	order   []int
	ppA     []byte
	ppB     []byte
	eqBuf   []byte
	gtBuf   []byte
	tmpBuf  []byte
	curBuf  []byte
	nextBuf []byte
	vA      RoaringView
	vB      RoaringView
	vEq     RoaringView
	vGt     RoaringView
	vTmp    RoaringView
	vCur    RoaringView
	vNext   RoaringView
	idsBuf  []uint32
	// Reusable OLAP scratch (0 allocs warm across Kth, InSortedInto, GroupByCountSum).
	inKeys    []uint64
	inAccA    []byte
	inAccB    []byte
	vInAccA   RoaringView
	vInAccB   RoaringView
	levelBuf  [65][]byte
	levelView [65]RoaringView
	groupTmp  []byte
	groupV    RoaringView
	// Zero-CRC32C NEON/AVX2 8 KiB chunk-bitmap scratch for Between/Range.
	bmCand  [8192]byte
	bmMask  [8192]byte
	bmEBM   [8192]byte
	bmTmp   [8192]byte
	bmSlice [8192]byte
}

// BSIView is a zero-copy validated view over a serialized BSI1 column.
type BSIView struct {
	raw      []byte
	rows     uint32
	bitWidth uint8
	verified bool
	minVal   int64
	maxVal   int64
	ebm      RoaringView
	slices   []RoaringView
}

// IsVerified reports whether v passed full Castagnoli CRC32C and structural validation.
func (v *BSIView) IsVerified() bool { return v != nil && v.verified }

// openVRP1TrustedInto parses a VRP1 buffer that was JUST produced inside this
// package (by AndInto/OrInto/AndNotInto/finalizeVRP1) without recomputing
// Castagnoli CRC32C or re-scanning EF16 elements. Untrusted/external bytes MUST
// always go through OpenVRP1Into.
func openVRP1TrustedInto(src []byte, dst *RoaringView) error {
	if dst == nil || len(src) < vrpHdrLen+vrpCRCLen {
		return ErrVRP1Corrupt
	}
	payloadEnd := len(src) - vrpCRCLen
	chunkCount := binary.LittleEndian.Uint32(src[8:12])
	totalCard := binary.LittleEndian.Uint64(src[12:20])
	dirBytes := int(chunkCount) * vrpDirLen
	if payloadEnd-vrpHdrLen < dirBytes {
		return ErrVRP1Corrupt
	}
	dst.raw = src
	dst.dir = src[vrpHdrLen : vrpHdrLen+dirBytes]
	dst.payload = src[vrpHdrLen+dirBytes : payloadEnd]
	dst.chunkCount = chunkCount
	dst.totalCard = totalCard
	return nil
}

// Rows returns the logical row count of the indexed column.
func (v *BSIView) Rows() int { return int(v.rows) }

// BitWidth returns the number of bit-slices stored (0 for constant or all-null).
func (v *BSIView) BitWidth() int { return int(v.bitWidth) }

// MinBound returns the indexed minimum non-null value.
func (v *BSIView) MinBound() int64 { return v.minVal }

// MaxBound returns the indexed maximum non-null value.
func (v *BSIView) MaxBound() int64 { return v.maxVal }

// NonNullCount returns the number of non-null rows (ebm cardinality).
func (v *BSIView) NonNullCount() uint64 { return v.ebm.Count() }

// EBM returns the validated existence bitmap (non-null row IDs).
func (v *BSIView) EBM() *RoaringView { return &v.ebm }

// Slice returns bit-slice b (0 = LSB).
func (v *BSIView) Slice(b int) *RoaringView { return &v.slices[b] }

// Bytes returns the serialized byte length of the BSI1 block.
func (v *BSIView) Bytes() int { return len(v.raw) }

// --- Multi-Way VRP1 Set Algebra ---

// IntersectManyInto computes the intersection of all views smallest-first with
// instant 0-cardinality early abort and ping-pong scratch (0 allocs warm).
func IntersectManyInto(dst []byte, views []*RoaringView, sc *BSIScratch) ([]byte, error) {
	if len(views) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	order := sortedViewOrder(sc.order[:0], views)
	sc.order = order
	first := views[order[0]]
	if first == nil || first.Count() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if len(views) == 1 {
		return append(dst, first.Raw()...), nil
	}
	cur := first
	useA := true
	for _, idx := range order[1:] {
		next := views[idx]
		if next == nil || next.Count() == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		var err error
		if useA {
			sc.ppA, err = AndInto(sc.ppA[:0], cur, next, &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
				return dst, err
			}
			cur = &sc.vA
		} else {
			sc.ppB, err = AndInto(sc.ppB[:0], cur, next, &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
				return dst, err
			}
			cur = &sc.vB
		}
		if cur.Count() == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		useA = !useA
	}
	return append(dst, cur.Raw()...), nil
}

// UnionManyInto computes the union of all views smallest-first using ping-pong
// scratch (0 allocs warm).
func UnionManyInto(dst []byte, views []*RoaringView, sc *BSIScratch) ([]byte, error) {
	if len(views) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	order := sortedViewOrder(sc.order[:0], views)
	sc.order = order
	var cur *RoaringView
	useA := true
	for _, idx := range order {
		next := views[idx]
		if next == nil || next.Count() == 0 {
			continue
		}
		if cur == nil {
			cur = next
			continue
		}
		var err error
		if useA {
			sc.ppA, err = OrInto(sc.ppA[:0], cur, next, &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
				return dst, err
			}
			cur = &sc.vA
		} else {
			sc.ppB, err = OrInto(sc.ppB[:0], cur, next, &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
				return dst, err
			}
			cur = &sc.vB
		}
		useA = !useA
	}
	if cur == nil {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	return append(dst, cur.Raw()...), nil
}

func sortedViewOrder(dst []int, views []*RoaringView) []int {
	if cap(dst) < len(views) {
		dst = make([]int, len(views))
	} else {
		dst = dst[:len(views)]
	}
	for i := range views {
		dst[i] = i
	}
	// Insertion sort by ascending cardinality (ideal for small multi-way lists).
	for i := 1; i < len(dst); i++ {
		key := dst[i]
		kc := uint64(0)
		if views[key] != nil {
			kc = views[key].Count()
		}
		j := i - 1
		for j >= 0 {
			jc := uint64(0)
			if views[dst[j]] != nil {
				jc = views[dst[j]].Count()
			}
			if jc <= kc {
				break
			}
			dst[j+1] = dst[j]
			j--
		}
		dst[j+1] = key
	}
	return dst
}

// --- BSI1 Build & Open ---

// BuildBSIInto encodes vals (with optional valid bitmap; nil means all valid)
// as a FOR-shifted, CRC32C-checked BSI1 bit-sliced index over VRP1+EF16.
func BuildBSIInto(dst []byte, vals []int64, valid []bool, sc *BSIScratch) ([]byte, error) {
	if valid != nil && len(valid) != len(vals) {
		return dst, ErrBSI1Corrupt
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	var minVal, maxVal int64
	hasAny := false
	sc.idsBuf = sc.idsBuf[:0]
	for i, v := range vals {
		if valid != nil && !valid[i] {
			continue
		}
		if !hasAny {
			minVal, maxVal = v, v
			hasAny = true
		} else {
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
		}
		sc.idsBuf = append(sc.idsBuf, uint32(i))
	}
	var bitWidth uint8
	if hasAny && maxVal > minVal {
		span := uint64(maxVal) - uint64(minVal)
		bitWidth = uint8(bits.Len64(span))
	}

	start := len(dst)
	tableLen := int(bitWidth) * 4
	hdrTotal := bsiHdrLen + tableLen
	if cap(dst)-start < hdrTotal {
		grown := make([]byte, start+hdrTotal)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+hdrTotal]
	}

	// Encode EBM (non-null row IDs).
	ebmStart := len(dst)
	var err error
	dst, err = BuildVRP1Into(dst, sc.idsBuf, &sc.rp)
	if err != nil {
		return dst[:start], err
	}
	ebmLen := uint32(len(dst) - ebmStart)

	// Encode bit slices 0..bitWidth-1 (LSB first).
	for b := range int(bitWidth) {
		sc.idsBuf = sc.idsBuf[:0]
		bit := uint64(1) << uint(b)
		for i, v := range vals {
			if valid != nil && !valid[i] {
				continue
			}
			if (uint64(v)-uint64(minVal))&bit != 0 {
				sc.idsBuf = append(sc.idsBuf, uint32(i))
			}
		}
		sStart := len(dst)
		dst, err = BuildVRP1Into(dst, sc.idsBuf, &sc.rp)
		if err != nil {
			return dst[:start], err
		}
		binary.LittleEndian.PutUint32(dst[start+bsiHdrLen+b*4:], uint32(len(dst)-sStart))
	}

	dst[start+0], dst[start+1], dst[start+2], dst[start+3] = bsiMagic0, bsiMagic1, bsiMagic2, bsiMagic3
	dst[start+4] = bsiVersion
	dst[start+5] = bitWidth
	dst[start+6] = 0
	dst[start+7] = 0
	binary.LittleEndian.PutUint32(dst[start+8:start+12], uint32(len(vals)))
	binary.LittleEndian.PutUint64(dst[start+12:start+20], uint64(minVal))
	binary.LittleEndian.PutUint64(dst[start+20:start+28], uint64(maxVal))
	binary.LittleEndian.PutUint32(dst[start+28:start+32], ebmLen)

	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenBSIInto strictly validates CRC32C, header, slice lengths, and every inner
// VRP1 bitmap (fail-closed), reusing dst.slices for zero-alloc warm opens.
func OpenBSIInto(src []byte, dst *BSIView) error {
	if dst == nil {
		return ErrBSI1Corrupt
	}
	dst.verified = false
	if len(src) < bsiHdrLen+bsiCRCLen {
		return ErrBSI1Corrupt
	}
	payloadEnd := len(src) - bsiCRCLen
	if PageChecksum(src[:payloadEnd]) != binary.LittleEndian.Uint32(src[payloadEnd:]) {
		return ErrBSI1Corrupt
	}
	if src[0] != bsiMagic0 || src[1] != bsiMagic1 || src[2] != bsiMagic2 || src[3] != bsiMagic3 ||
		src[4] != bsiVersion || src[6] != 0 || src[7] != 0 {
		return ErrBSI1Corrupt
	}
	bitWidth := src[5]
	if bitWidth > 64 {
		return ErrBSI1Corrupt
	}
	rows := binary.LittleEndian.Uint32(src[8:12])
	minVal := int64(binary.LittleEndian.Uint64(src[12:20]))
	maxVal := int64(binary.LittleEndian.Uint64(src[20:28]))
	ebmLen := uint64(binary.LittleEndian.Uint32(src[28:32]))
	if maxVal < minVal {
		return ErrBSI1Corrupt
	}
	span := uint64(maxVal) - uint64(minVal)
	if bitWidth == 0 && span != 0 {
		return ErrBSI1Corrupt
	}
	if bitWidth > 0 && bits.Len64(span) != int(bitWidth) {
		return ErrBSI1Corrupt
	}
	pos := uint64(bsiHdrLen) + uint64(bitWidth)*4
	if pos > uint64(payloadEnd) || ebmLen > uint64(payloadEnd)-pos {
		return ErrBSI1Corrupt
	}
	if err := OpenVRP1Into(src[pos:pos+ebmLen], &dst.ebm); err != nil {
		return ErrBSI1Corrupt
	}
	if dst.ebm.Count() > uint64(rows) {
		return ErrBSI1Corrupt
	}
	if nChunks := dst.ebm.Chunks(); nChunks > 0 {
		key, kind, card, elemCount, data := dst.ebm.chunkMeta(nChunks - 1)
		base := uint64(key) << 16
		if base >= uint64(rows) {
			return ErrBSI1Corrupt
		}
		if base+65535 >= uint64(rows) {
			limit := uint64(rows) - base
			var maxLow uint32
			switch kind {
			case RoaringArray:
				maxLow = uint32(binary.LittleEndian.Uint16(data[(int(elemCount)-1)*2:]))
			case RoaringRun:
				j := (int(elemCount) - 1) * 4
				maxLow = uint32(binary.LittleEndian.Uint16(data[j:])) + uint32(binary.LittleEndian.Uint16(data[j+2:]))
			case RoaringBitmap:
				for bi := vrpBmpBytes - 1; bi >= 0; bi-- {
					if data[bi] != 0 {
						maxLow = uint32(bi*8 + 7 - bits.LeadingZeros8(data[bi]))
						break
					}
				}
			case RoaringEliasFano:
				var tmp [vrpMaxArr]uint16
				vals := efDecodeInto(tmp[:0], data, int(card))
				if len(vals) > 0 {
					maxLow = uint32(vals[len(vals)-1])
				}
			}
			if uint64(maxLow) >= limit {
				return ErrBSI1Corrupt
			}
		}
	}
	pos += ebmLen
	if cap(dst.slices) < int(bitWidth) {
		dst.slices = make([]RoaringView, bitWidth)
	} else {
		dst.slices = dst.slices[:bitWidth]
	}
	for b := range int(bitWidth) {
		sLen := uint64(binary.LittleEndian.Uint32(src[bsiHdrLen+b*4:]))
		if sLen > uint64(payloadEnd)-pos {
			return ErrBSI1Corrupt
		}
		if err := OpenVRP1Into(src[pos:pos+sLen], &dst.slices[b]); err != nil {
			return ErrBSI1Corrupt
		}
		pos += sLen
	}
	if pos != uint64(payloadEnd) {
		return ErrBSI1Corrupt
	}
	dst.raw = src
	dst.rows = rows
	dst.bitWidth = bitWidth
	dst.verified = true
	dst.minVal = minVal
	dst.maxVal = maxVal
	return nil
}

// --- Compressed-Domain Filters (zero row decoding, 0 allocs warm) ---

func (v *BSIView) activeMask(mask *RoaringView, sc *BSIScratch) (*RoaringView, error) {
	if mask == nil {
		return &v.ebm, nil
	}
	if mask.Count() == 0 || v.ebm.Count() == 0 {
		var err error
		sc.curBuf, err = AndInto(sc.curBuf[:0], &v.ebm, mask, &sc.rp)
		if err != nil {
			return nil, err
		}
		if err := openVRP1TrustedInto(sc.curBuf, &sc.vCur); err != nil {
			return nil, err
		}
		return &sc.vCur, nil
	}
	var err error
	sc.curBuf, err = AndInto(sc.curBuf[:0], &v.ebm, mask, &sc.rp)
	if err != nil {
		return nil, err
	}
	if err := openVRP1TrustedInto(sc.curBuf, &sc.vCur); err != nil {
		return nil, err
	}
	return &sc.vCur, nil
}

// EqInto returns a VRP1 bitmap of rows in active matching value == target.
func (v *BSIView) EqInto(dst []byte, target int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || target < v.minVal || target > v.maxVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if active.Count() == 0 || v.bitWidth == 0 {
		return append(dst, active.Raw()...), nil
	}
	u := uint64(target) - uint64(v.minVal)
	cur := active
	useEq := true
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		set := (u>>uint(b))&1 != 0
		var nextBuf []byte
		var nextV *RoaringView
		if useEq {
			nextBuf = sc.eqBuf[:0]
			nextV = &sc.vEq
		} else {
			nextBuf = sc.gtBuf[:0]
			nextV = &sc.vGt
		}
		if set {
			nextBuf, err = AndInto(nextBuf, cur, &v.slices[b], &sc.rp)
		} else {
			nextBuf, err = AndNotInto(nextBuf, cur, &v.slices[b], &sc.rp)
		}
		if err != nil {
			return dst, err
		}
		if err := openVRP1TrustedInto(nextBuf, nextV); err != nil {
			return dst, err
		}
		if useEq {
			sc.eqBuf = nextBuf
		} else {
			sc.gtBuf = nextBuf
		}
		cur = nextV
		if cur.Count() == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		useEq = !useEq
	}
	return append(dst, cur.Raw()...), nil
}

// gtOrGEInto computes rows in active with value > bound (or >= when inclusive).
func (v *BSIView) gtOrGEInto(dst []byte, active *RoaringView, u uint64, inclusive bool, sc *BSIScratch) ([]byte, error) {
	if active.Count() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	span := uint64(v.maxVal) - uint64(v.minVal)
	if u == 0 && inclusive {
		return append(dst, active.Raw()...), nil
	}
	if u == span && !inclusive {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	// Start eq = active, gt = empty.
	eq := active
	sc.gtBuf = finalizeVRP1(sc.gtBuf[:0], 0, 0, nil, nil)
	if err := openVRP1TrustedInto(sc.gtBuf, &sc.vGt); err != nil {
		return dst, err
	}
	gt := &sc.vGt
	var err error
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		bit := (u>>uint(b))&1 != 0
		if bit {
			sc.tmpBuf, err = AndInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.tmpBuf, &sc.vTmp); err != nil {
				return dst, err
			}
			sc.eqBuf = append(sc.eqBuf[:0], sc.tmpBuf...)
			if err := openVRP1TrustedInto(sc.eqBuf, &sc.vEq); err != nil {
				return dst, err
			}
			eq = &sc.vEq
		} else {
			// gt = gt ∪ (eq ∩ S_b)
			sc.tmpBuf, err = AndInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.tmpBuf, &sc.vTmp); err != nil {
				return dst, err
			}
			if sc.vTmp.Count() > 0 {
				if gt.Count() == 0 {
					sc.gtBuf = append(sc.gtBuf[:0], sc.tmpBuf...)
				} else {
					sc.nextBuf, err = OrInto(sc.nextBuf[:0], gt, &sc.vTmp, &sc.rp)
					if err != nil {
						return dst, err
					}
					sc.gtBuf = append(sc.gtBuf[:0], sc.nextBuf...)
				}
				if err := openVRP1TrustedInto(sc.gtBuf, &sc.vGt); err != nil {
					return dst, err
				}
				gt = &sc.vGt
			}
			// eq = eq \ S_b
			sc.tmpBuf, err = AndNotInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
			if err != nil {
				return dst, err
			}
			sc.eqBuf = append(sc.eqBuf[:0], sc.tmpBuf...)
			if err := openVRP1TrustedInto(sc.eqBuf, &sc.vEq); err != nil {
				return dst, err
			}
			eq = &sc.vEq
		}
		if eq.Count() == 0 {
			break
		}
	}
	if inclusive && eq.Count() > 0 {
		if gt.Count() == 0 {
			return append(dst, eq.Raw()...), nil
		}
		return OrInto(dst, gt, eq, &sc.rp)
	}
	return append(dst, gt.Raw()...), nil
}

// GTInto returns rows matching value > bound.
func (v *BSIView) GTInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound >= v.maxVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound < v.minVal {
		return append(dst, active.Raw()...), nil
	}
	return v.gtOrGEInto(dst, active, uint64(bound)-uint64(v.minVal), false, sc)
}

// GEInto returns rows matching value >= bound.
func (v *BSIView) GEInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound > v.maxVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound <= v.minVal {
		return append(dst, active.Raw()...), nil
	}
	return v.gtOrGEInto(dst, active, uint64(bound)-uint64(v.minVal), true, sc)
}

// LTInto returns rows matching value < bound.
func (v *BSIView) LTInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound <= v.minVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound > v.maxVal {
		return append(dst, active.Raw()...), nil
	}
	var err2 error
	sc.ppA, err2 = v.gtOrGEInto(sc.ppA[:0], active, uint64(bound)-uint64(v.minVal), true, sc)
	if err2 != nil {
		return dst, err2
	}
	if err2 := openVRP1TrustedInto(sc.ppA, &sc.vA); err2 != nil {
		return dst, err2
	}
	return AndNotInto(dst, active, &sc.vA, &sc.rp)
}

// LEInto returns rows matching value <= bound.
func (v *BSIView) LEInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound < v.minVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound >= v.maxVal {
		return append(dst, active.Raw()...), nil
	}
	var err2 error
	sc.ppA, err2 = v.gtOrGEInto(sc.ppA[:0], active, uint64(bound)-uint64(v.minVal), false, sc)
	if err2 != nil {
		return dst, err2
	}
	if err2 := openVRP1TrustedInto(sc.ppA, &sc.vA); err2 != nil {
		return dst, err2
	}
	return AndNotInto(dst, active, &sc.vA, &sc.rp)
}

// BetweenInto returns rows matching lo <= value <= hi (or exclusive bounds).
// BetweenInto returns rows matching lo <= value <= hi (with independent
// inclusive/exclusive flags). Uses a zero-CRC32C NEON/AVX2 8 KiB chunk-bitmap
// pass (single finalizeVRP1 CRC32C on the returned bitmap) for massive speedups
// over multi-slice VRP1 ping-pong, at 0 B/op, 0 allocs/op warm.
func (v *BSIView) BetweenInto(dst []byte, lo, hi int64, loIncl, hiIncl bool, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if lo == hi {
		return v.EqInto(dst, lo, mask, sc)
	}
	if (loIncl && lo > v.maxVal) || (!loIncl && lo >= v.maxVal) ||
		(hiIncl && hi < v.minVal) || (!hiIncl && hi <= v.minVal) {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}

	// Normalize bounds to inclusive unsigned offsets [loU, hiU] within [0, maxVal-minVal].
	loU := uint64(0)
	hasLo := false
	if loIncl {
		if lo > v.minVal {
			loU = uint64(lo) - uint64(v.minVal)
			hasLo = true
		}
	} else if lo >= v.minVal {
		if lo == math.MaxInt64 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		loU = uint64(lo+1) - uint64(v.minVal)
		hasLo = true
	}
	hiU := uint64(v.maxVal) - uint64(v.minVal)
	hasHi := false
	if hiIncl {
		if hi < v.maxVal {
			hiU = uint64(hi) - uint64(v.minVal)
			hasHi = true
		}
	} else if hi <= v.maxVal {
		if hi == math.MinInt64 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		hiU = uint64(hi-1) - uint64(v.minVal)
		hasHi = true
	}
	if loU > hiU {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if !hasLo && !hasHi {
		active, err := v.activeMask(mask, sc)
		if err != nil {
			return dst, err
		}
		return append(dst, active.Raw()...), nil
	}
	if loU == hiU {
		return v.EqInto(dst, int64(uint64(v.minVal)+loU), mask, sc)
	}

	// Chunk-by-chunk zero-CRC32C NEON/AVX2 8 KiB bitmap evaluation.
	bw := int(v.bitWidth)
	rp := &sc.rp
	rp.ensureBuilder()
	rp.dirBuf = rp.dirBuf[:0]
	rp.payloadBuf = rp.payloadBuf[:0]
	var chunks uint32
	var total uint64

	nChunks := v.ebm.Chunks()
	for ci := range nChunks {
		key, eKind, eCard, eCount, eData := v.ebm.chunkMeta(ci)
		var cnt int
		if mask != nil {
			mBM := resolveChunkBM(&sc.bmMask, mask, key, &rp.arrBuf)
			if mBM == nil {
				continue
			}
			eBM := fillChunkBM(&sc.bmEBM, eKind, eCard, eCount, eData, &rp.arrBuf)
			cnt = rpBitmapAndInto(sc.bmCand[:], eBM, mBM)
			if cnt == 0 {
				continue
			}
		} else {
			bm := fillChunkBM(&sc.bmEBM, eKind, eCard, eCount, eData, &rp.arrBuf)
			copy(sc.bmCand[:], bm)
			cnt = int(eCard)
		}

		// Filter >= loU and <= hiU directly on 8 KiB bitmaps (zero CRC32C, zero EF16 re-encode!).
		if hasLo {
			cnt = v.bsiChunkFilterGE(sc.bmCand[:], cnt, key, loU, bw, &sc.bmSlice, &sc.bmTmp, &rp.arrBuf)
			if cnt == 0 {
				continue
			}
		}
		if hasHi {
			cnt = v.bsiChunkFilterLE(sc.bmCand[:], cnt, key, hiU, bw, &sc.bmSlice, &sc.bmTmp, &rp.arrBuf)
			if cnt == 0 {
				continue
			}
		}
		rp.emitOptimalFromBitmap(key, sc.bmCand[:], cnt)
		chunks++
		total += uint64(cnt)
	}
	return finalizeVRP1(dst, chunks, total, rp.dirBuf, rp.payloadBuf), nil
}

func (v *BSIView) bsiChunkFilterGE(cur []byte, curCnt int, key uint16, loU uint64, bw int, sBuf, tmp *[8192]byte, arrScratch *[]uint16) int {
	if loU == 0 {
		return curCnt
	}
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := resolveChunkBM(sBuf, &v.slices[b], key, arrScratch)
		if (loU>>uint(b))&1 != 0 {
			if sb == nil {
				curCnt = 0
				break
			}
			curCnt = rpBitmapAndInto(cur, cur, sb)
		} else if sb != nil {
			if rpBitmapAndInto(tmp[:], cur, sb) > 0 {
				rpBitmapOrInto(out[:], out[:], tmp[:])
				hasOut = true
			}
			curCnt = rpBitmapAndNotInto(cur, cur, sb)
		}
	}
	if curCnt > 0 {
		if hasOut {
			rpBitmapOrInto(cur, cur, out[:])
			return rpBitmapPopCount(cur)
		}
		return curCnt
	}
	if hasOut {
		copy(cur, out[:])
		return rpBitmapPopCount(cur)
	}
	return 0
}

func (v *BSIView) bsiChunkFilterLE(cur []byte, curCnt int, key uint16, hiU uint64, bw int, sBuf, tmp *[8192]byte, arrScratch *[]uint16) int {
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := resolveChunkBM(sBuf, &v.slices[b], key, arrScratch)
		if (hiU>>uint(b))&1 == 0 {
			if sb == nil {
				continue
			}
			curCnt = rpBitmapAndNotInto(cur, cur, sb)
		} else {
			if sb == nil {
				rpBitmapOrInto(out[:], out[:], cur)
				hasOut = true
				curCnt = 0
				break
			}
			if rpBitmapAndNotInto(tmp[:], cur, sb) > 0 {
				rpBitmapOrInto(out[:], out[:], tmp[:])
				hasOut = true
			}
			curCnt = rpBitmapAndInto(cur, cur, sb)
		}
	}
	if curCnt > 0 {
		if hasOut {
			rpBitmapOrInto(cur, cur, out[:])
			return rpBitmapPopCount(cur)
		}
		return curCnt
	}
	if hasOut {
		copy(cur, out[:])
		return rpBitmapPopCount(cur)
	}
	return 0
}

// --- Zero-Decode Analytical Aggregations (pure NEON/AVX2 CountAnd!) ---

// Count returns the number of non-null rows matching mask (or all non-null if nil).
func (v *BSIView) Count(mask *RoaringView) uint64 {
	if mask == nil {
		return v.ebm.Count()
	}
	return CountAnd(&v.ebm, mask)
}

// Sum returns the exact SQL SUM over non-null rows matching mask with ZERO row
// decoding. Returns (sum, nonNull, ok); ok is false only if the exact sum
// overflows int64, and nonNull is false if no non-null rows matched.
func (v *BSIView) Sum(mask *RoaringView, sc *BSIScratch) (sum int64, nonNull, ok bool, err error) {
	if v.ebm.Count() == 0 {
		return 0, false, true, nil
	}
	active := &v.ebm
	if mask != nil {
		if sc == nil {
			sc = &BSIScratch{}
		}
		active, err = v.activeMask(mask, sc)
		if err != nil {
			return 0, false, false, err
		}
	}
	cnt := active.Count()
	if cnt == 0 {
		return 0, false, true, nil
	}

	// Accumulate exact 128-bit sum = minVal * cnt + Σ popcount(active ∩ S_b) * 2^b.
	// Note: intermediate signed/unsigned terms may exceed int64 even when final sum fits.
	var addHi, addLo uint64
	for b := range int(v.bitWidth) {
		c := CountAnd(active, &v.slices[b])
		if c == 0 {
			continue
		}
		sh := uint(b)
		lo := c << sh
		hi := uint64(0)
		if sh > 0 {
			hi = c >> (64 - sh)
		}
		var carry uint64
		addLo, carry = bits.Add64(addLo, lo, 0)
		addHi += hi + carry
	}

	// Combine signed minVal * cnt with unsigned (addHi, addLo) in exact 128-bit two's complement.
	var baseHi int64
	var baseLo uint64
	if v.minVal >= 0 {
		hi, lo := bits.Mul64(uint64(v.minVal), cnt)
		if hi > math.MaxInt64 {
			return 0, true, false, nil
		}
		baseHi, baseLo = int64(hi), lo
	} else {
		mag := uint64(-v.minVal) // works even for math.MinInt64 (1<<63)
		hi, lo := bits.Mul64(mag, cnt)
		// Negate 128-bit (hi, lo).
		negLo := ^lo + 1
		carry := uint64(0)
		if negLo == 0 {
			carry = 1
		}
		negHi := ^hi + carry
		baseHi, baseLo = int64(negHi), negLo
	}

	resLo, carry := bits.Add64(baseLo, addLo, 0)
	resHi := baseHi + int64(addHi+carry)
	// Exact int64 range check: sign-extension of resLo must equal resHi.
	res := int64(resLo)
	if resHi != res>>63 {
		return 0, true, false, nil
	}
	return res, true, true, nil
}

// Min returns the exact SQL MIN over non-null rows matching mask in O(bitWidth)
// CountAnd calls with zero row decoding.
func (v *BSIView) Min(mask *RoaringView, sc *BSIScratch) (val int64, nonNull bool, err error) {
	if v.ebm.Count() == 0 {
		return 0, false, nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	cur, err := v.activeMask(mask, sc)
	if err != nil {
		return 0, false, err
	}
	if cur.Count() == 0 {
		return 0, false, nil
	}
	if v.bitWidth == 0 {
		return v.minVal, true, nil
	}
	var u uint64
	useA := true
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		curCnt := cur.Count()
		withB := CountAnd(cur, &v.slices[b])
		if curCnt == 1 {
			if withB > 0 {
				u |= uint64(1) << uint(b)
			}
			continue
		}
		if withB < curCnt {
			// At least one row has bit b == 0: restrict only if some rows have bit b == 1.
			if withB > 0 {
				if useA {
					sc.ppA, err = AndNotInto(sc.ppA[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
						return 0, false, err
					}
					cur = &sc.vA
				} else {
					sc.ppB, err = AndNotInto(sc.ppB[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
						return 0, false, err
					}
					cur = &sc.vB
				}
				useA = !useA
			}
		} else {
			u |= uint64(1) << uint(b)
		}
	}
	return int64(uint64(v.minVal) + u), true, nil
}

// Max returns the exact SQL MAX over non-null rows matching mask in O(bitWidth)
// CountAnd calls with zero row decoding.
func (v *BSIView) Max(mask *RoaringView, sc *BSIScratch) (val int64, nonNull bool, err error) {
	if v.ebm.Count() == 0 {
		return 0, false, nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	cur, err := v.activeMask(mask, sc)
	if err != nil {
		return 0, false, err
	}
	if cur.Count() == 0 {
		return 0, false, nil
	}
	if v.bitWidth == 0 {
		return v.minVal, true, nil
	}
	var u uint64
	useA := true
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		curCnt := cur.Count()
		withB := CountAnd(cur, &v.slices[b])
		if withB > 0 {
			u |= uint64(1) << uint(b)
			if curCnt > 1 && withB < curCnt {
				if useA {
					sc.ppA, err = AndInto(sc.ppA[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
						return 0, false, err
					}
					cur = &sc.vA
				} else {
					sc.ppB, err = AndInto(sc.ppB[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
						return 0, false, err
					}
					cur = &sc.vB
				}
				useA = !useA
			}
		}
	}
	return int64(uint64(v.minVal) + u), true, nil
}

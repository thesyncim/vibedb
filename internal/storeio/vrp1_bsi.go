package storeio

import (
	"encoding/binary"
	"errors"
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
	if dst == nil {
		return ErrVRP1Corrupt
	}
	dir, payload, chunkCount, totalCard, err := parseVRP1Header(src)
	if err != nil {
		return err
	}
	dst.raw = src
	dst.dir = dir
	dst.payload = payload
	dst.chunkCount = chunkCount
	dst.totalCard = totalCard
	return nil
}

func setTrustedVRP1(buf []byte, view *RoaringView, src []byte) ([]byte, error) {
	buf = append(buf[:0], src...)
	return buf, openVRP1TrustedInto(buf, view)
}

func growBM(bm [][8192]byte, ptrs [][]byte, n int) ([][8192]byte, [][]byte) {
	if cap(bm) < n {
		bm = make([][8192]byte, n)
	}
	if cap(ptrs) < n {
		ptrs = make([][]byte, n)
	}
	return bm[:n], ptrs[:n]
}

func resolveSliceBMs(ptrs [][]byte, bm [][8192]byte, slices []RoaringView, key uint16, arrScratch *[]uint16) {
	for b := range slices {
		ptrs[b] = resolveChunkBM(&bm[b], &slices[b], key, arrScratch)
	}
}

func loadRootChunkBM(rootBM, maskBM *[8192]byte, ebm *RoaringView, ci int, mask *RoaringView, arrScratch *[]uint16) (key uint16, root []byte, cnt int) {
	key, eKind, eCard, eCount, eData := ebm.chunkMeta(ci)
	if mask == nil {
		return key, fillChunkBM(rootBM, eKind, eCard, eCount, eData, arrScratch), int(eCard)
	}
	mBM := resolveChunkBM(maskBM, mask, key, arrScratch)
	if mBM == nil {
		return key, nil, 0
	}
	eBM := fillChunkBM(rootBM, eKind, eCard, eCount, eData, arrScratch)
	cnt = rpBitmapAndInto(rootBM[:], eBM, mBM)
	if cnt == 0 {
		return key, nil, 0
	}
	return key, rootBM[:], cnt
}

func loadMaskedChunkBM(dst, ebmBM, maskBM *[8192]byte, ebm *RoaringView, ci int, mask *RoaringView, arrScratch *[]uint16) (key uint16, cnt int) {
	key, eKind, eCard, eCount, eData := ebm.chunkMeta(ci)
	if mask == nil {
		bm := fillChunkBM(ebmBM, eKind, eCard, eCount, eData, arrScratch)
		copy(dst[:], bm)
		return key, int(eCard)
	}
	mBM := resolveChunkBM(maskBM, mask, key, arrScratch)
	if mBM == nil {
		return key, 0
	}
	eBM := fillChunkBM(ebmBM, eKind, eCard, eCount, eData, arrScratch)
	return key, rpBitmapAndInto(dst[:], eBM, mBM)
}

func appendMappedInKeys(dst []uint64, ids []int64, minBound, maxBound int64, dedup bool) []uint64 {
	dst = dst[:0]
	minU := uint64(minBound)
	for i, val := range ids {
		if dedup && i > 0 && val == ids[i-1] {
			continue
		}
		if val < minBound || val > maxBound {
			continue
		}
		dst = append(dst, uint64(val)-minU)
	}
	return dst
}

func splitKeysByBit(keys []uint64, b int) int {
	bit := uint64(1) << uint(b)
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid]&bit == 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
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

const (
	vrpOpAnd = iota
	vrpOpOr
	vrpOpAndNot
)

func (sc *BSIScratch) applyVRP1Op(dst *[]byte, view *RoaringView, left, right *RoaringView, op int) (*RoaringView, error) {
	var buf []byte
	var err error
	switch op {
	case vrpOpAnd:
		buf, err = AndInto((*dst)[:0], left, right, &sc.rp)
	case vrpOpOr:
		buf, err = OrInto((*dst)[:0], left, right, &sc.rp)
	default:
		buf, err = AndNotInto((*dst)[:0], left, right, &sc.rp)
	}
	if err != nil {
		return nil, err
	}
	*dst = buf
	if err := openVRP1TrustedInto(buf, view); err != nil {
		return nil, err
	}
	return view, nil
}

func (sc *BSIScratch) pingPong(useA bool, left, right *RoaringView, op int) (*RoaringView, error) {
	if useA {
		return sc.applyVRP1Op(&sc.ppA, &sc.vA, left, right, op)
	}
	return sc.applyVRP1Op(&sc.ppB, &sc.vB, left, right, op)
}

func (sc *BSIScratch) splitLevelBit(cur *RoaringView, b int, slice *RoaringView, andOp bool) (*RoaringView, error) {
	op := vrpOpAndNot
	if andOp {
		op = vrpOpAnd
	}
	return sc.applyVRP1Op(&sc.levelBuf[b], &sc.levelView[b], cur, slice, op)
}

func (sc *BSIScratch) foldManyInto(dst []byte, views []*RoaringView, op int) ([]byte, error) {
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
			if op == vrpOpAnd {
				return finalizeVRP1(dst, 0, 0, nil, nil), nil
			}
			continue
		}
		if cur == nil {
			cur = next
			continue
		}
		var err error
		if cur, err = sc.pingPong(useA, cur, next, op); err != nil {
			return dst, err
		}
		if op == vrpOpAnd && cur.Count() == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		useA = !useA
	}
	if cur == nil {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	return append(dst, cur.Raw()...), nil
}

// IntersectManyInto computes the intersection of all views smallest-first with
// instant 0-cardinality early abort and ping-pong scratch (0 allocs warm).
func IntersectManyInto(dst []byte, views []*RoaringView, sc *BSIScratch) ([]byte, error) {
	return sc.foldManyInto(dst, views, vrpOpAnd)
}

// UnionManyInto computes the union of all views smallest-first using ping-pong
// scratch (0 allocs warm).
func UnionManyInto(dst []byte, views []*RoaringView, sc *BSIScratch) ([]byte, error) {
	return sc.foldManyInto(dst, views, vrpOpOr)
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
			if uint64(maxChunkLow(kind, card, elemCount, data)) >= uint64(rows)-base {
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

func maxChunkLow(kind RoaringKind, card uint32, elemCount uint16, data []byte) uint32 {
	switch kind {
	case RoaringArray:
		return uint32(binary.LittleEndian.Uint16(data[(int(elemCount)-1)*2:]))
	case RoaringRun:
		j := (int(elemCount) - 1) * 4
		return uint32(binary.LittleEndian.Uint16(data[j:])) + uint32(binary.LittleEndian.Uint16(data[j+2:]))
	case RoaringBitmap:
		for bi := vrpBmpBytes - 1; bi >= 0; bi-- {
			if data[bi] != 0 {
				return uint32(bi*8 + 7 - bits.LeadingZeros8(data[bi]))
			}
		}
	case RoaringEliasFano:
		var tmp [vrpMaxArr]uint16
		vals := efDecodeInto(tmp[:0], data, int(card))
		if len(vals) > 0 {
			return uint32(vals[len(vals)-1])
		}
	}
	return 0
}

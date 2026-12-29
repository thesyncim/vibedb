package storeio

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	// BtrMagic identifies a self-describing VBT1 2-level codec tree container.
	BtrMagic = "VBT1"
	// BtrVersion is the current VBT1 container format version.
	BtrVersion uint8 = 1
	// BtrAlign is the SIMD stream alignment in bytes (NEON/AVX2 cache-line aligned).
	BtrAlign = 64

	btrHeaderLen       = 64
	btrStrViewSize     = 16
	btrStrInlineMax    = 12
	btrMaxDictEntries  = 4096
	btrMaxFormatBytes  = uint64(1) << 40
	btrUint32Max       = uint64(math.MaxUint32)
	btrMaxInt64Count   = uint64(maxIntValue) / 8
	btrMaxStrViewCount = uint64(maxIntValue) / btrStrViewSize
)

// BtrCodec identifies a VBT1 codec tree node kind.
type BtrCodec uint8

const (
	BtrCodecRawI64     BtrCodec = 1
	BtrCodecFORBitPack BtrCodec = 2
	BtrCodecRLE        BtrCodec = 3
	BtrCodecDict       BtrCodec = 4
	BtrCodecStrView16  BtrCodec = 5
)

// ErrBtrCorrupt is returned when a VBT1 container fails structural or bounds checks.
var ErrBtrCorrupt = errors.New("storeio: corrupt VBT1 codec tree")

var btrZeroPad64 [BtrAlign]byte

// Align64 rounds a non-negative byte offset up to the next 64-byte boundary.
func Align64(off int) int {
	if off <= 0 {
		return 0
	}
	return (off + BtrAlign - 1) &^ (BtrAlign - 1)
}

// AppendAligned64 appends zero bytes until len(dst) is a multiple of 64.
func AppendAligned64(dst []byte) []byte {
	if pad := Align64(len(dst)) - len(dst); pad > 0 {
		return append(dst, btrZeroPad64[:pad]...)
	}
	return dst
}

func appendPad64From(dst []byte, start int) []byte {
	rel := len(dst) - start
	if pad := Align64(rel) - rel; pad > 0 {
		return append(dst, btrZeroPad64[:pad]...)
	}
	return dst
}

func growZeroBytes(dst []byte, n int) ([]byte, int) {
	off := len(dst)
	if cap(dst)-off >= n {
		dst = dst[:off+n]
		clear(dst[off:])
		return dst, off
	}
	return append(dst, make([]byte, n)...), off
}

func align64U64(n uint64) (uint64, bool) {
	if rem := n & (BtrAlign - 1); rem != 0 {
		return checkedSizeAdd(n, BtrAlign-rem, btrMaxFormatBytes)
	}
	return n, true
}

type btrHeader struct {
	codec     BtrCodec
	width     uint8
	rowCount  uint64
	base      uint64
	child0Off uint64
	child0Len uint64
	child1Off uint64
	child1Len uint64
}

func writeBtrHeader(buf []byte, h btrHeader) {
	copy(buf[0:4], BtrMagic)
	buf[4], buf[5], buf[6], buf[7] = BtrVersion, byte(h.codec), h.width, 0
	binary.LittleEndian.PutUint64(buf[8:16], h.rowCount)
	binary.LittleEndian.PutUint64(buf[16:24], h.base)
	binary.LittleEndian.PutUint64(buf[24:32], h.child0Off)
	binary.LittleEndian.PutUint64(buf[32:40], h.child0Len)
	binary.LittleEndian.PutUint64(buf[40:48], h.child1Off)
	binary.LittleEndian.PutUint64(buf[48:56], h.child1Len)
	binary.LittleEndian.PutUint64(buf[56:64], 0)
}

func isValidBtrWidth(w uint8) bool {
	return w == 0 || w == 2 || w == 4 || w == 8 || w == 16 || w == 32
}

func parseBtrHeader(src []byte) (btrHeader, error) {
	if len(src) < btrHeaderLen || len(src)%BtrAlign != 0 {
		return btrHeader{}, ErrBtrCorrupt
	}
	if string(src[0:4]) != BtrMagic || src[4] != BtrVersion || src[7] != 0 || binary.LittleEndian.Uint64(src[56:64]) != 0 {
		return btrHeader{}, ErrBtrCorrupt
	}
	h := btrHeader{
		codec:     BtrCodec(src[5]),
		width:     src[6],
		rowCount:  binary.LittleEndian.Uint64(src[8:16]),
		base:      binary.LittleEndian.Uint64(src[16:24]),
		child0Off: binary.LittleEndian.Uint64(src[24:32]),
		child0Len: binary.LittleEndian.Uint64(src[32:40]),
		child1Off: binary.LittleEndian.Uint64(src[40:48]),
		child1Len: binary.LittleEndian.Uint64(src[48:56]),
	}
	if h.codec < BtrCodecRawI64 || h.codec > BtrCodecStrView16 {
		return btrHeader{}, ErrBtrCorrupt
	}
	if (h.codec == BtrCodecFORBitPack && !isValidBtrWidth(h.width)) || (h.codec != BtrCodecFORBitPack && (h.width != 0 || h.base != 0)) {
		return btrHeader{}, ErrBtrCorrupt
	}
	total := uint64(len(src))
	if h.child0Len == 0 {
		if h.child0Off != 0 || h.child1Off != 0 || h.child1Len != 0 || total != btrHeaderLen {
			return btrHeader{}, ErrBtrCorrupt
		}
		return h, nil
	}
	if h.child0Off != btrHeaderLen || h.child0Len > total-btrHeaderLen {
		return btrHeader{}, ErrBtrCorrupt
	}
	c0End := h.child0Off + h.child0Len
	c0Al, ok := align64U64(c0End)
	if !ok {
		return btrHeader{}, ErrBtrCorrupt
	}
	if h.child1Len == 0 {
		if h.child1Off != 0 || c0Al != total || !allZero(src[c0End:total]) {
			return btrHeader{}, ErrBtrCorrupt
		}
		return h, nil
	}
	if h.child1Off != c0Al || h.child1Off > total || h.child1Len > total-h.child1Off || !allZero(src[c0End:h.child1Off]) {
		return btrHeader{}, ErrBtrCorrupt
	}
	c1End := h.child1Off + h.child1Len
	if c1Al, ok := align64U64(c1End); !ok || c1Al != total || !allZero(src[c1End:total]) {
		return btrHeader{}, ErrBtrCorrupt
	}
	return h, nil
}

// PeekBtrCodec validates src's header and returns its top-level codec kind.
func PeekBtrCodec(src []byte) (BtrCodec, error) {
	h, err := parseBtrHeader(src)
	if err != nil {
		return 0, err
	}
	return h.codec, nil
}

func btrFORWidth(minV, maxV int64) (uint8, bool) {
	span := uint64(maxV) - uint64(minV)
	switch {
	case span == 0:
		return 0, true
	case span <= 0x3:
		return 2, true
	case span <= 0xF:
		return 4, true
	case span <= 0xFF:
		return 8, true
	case span <= 0xFFFF:
		return 16, true
	case span <= btrUint32Max:
		return 32, true
	default:
		return 0, false
	}
}

func btrFORPayloadLen(n uint64, width uint8) (uint64, bool) {
	if n == 0 || width == 0 {
		return 0, true
	}
	bits, ok := checkedSizeMul(n, uint64(width), btrMaxFormatBytes)
	if !ok {
		return 0, false
	}
	bp, ok := checkedSizeAdd(bits, 7, btrMaxFormatBytes)
	return bp / 8, ok
}

func btrFOREncodedLen(n uint64, width uint8) int {
	if n == 0 || width == 0 {
		return btrHeaderLen
	}
	p, ok := btrFORPayloadLen(n, width)
	if !ok {
		return math.MaxInt
	}
	return btrHeaderLen + Align64(int(p))
}

func btrRawEncodedLen(n uint64) int {
	if n == 0 {
		return btrHeaderLen
	}
	return btrHeaderLen + Align64(int(n*8))
}

func appendBtrRawI64(dst []byte, vals []int64) []byte {
	start := len(dst)
	dst = append(dst, btrZeroPad64[:]...)
	h := btrHeader{codec: BtrCodecRawI64, rowCount: uint64(len(vals))}
	if len(vals) > 0 {
		h.child0Off, h.child0Len = btrHeaderLen, uint64(len(vals)*8)
		var off int
		dst, off = growZeroBytes(dst, int(h.child0Len))
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[off+i*8:], uint64(v))
		}
		dst = appendPad64From(dst, start)
	}
	writeBtrHeader(dst[start:start+btrHeaderLen], h)
	return dst
}

func appendBtrFORBitPack(dst []byte, vals []int64, base uint64, width uint8) []byte {
	start := len(dst)
	dst = append(dst, btrZeroPad64[:]...)
	h := btrHeader{codec: BtrCodecFORBitPack, width: width, rowCount: uint64(len(vals)), base: base}
	if len(vals) > 0 && width > 0 {
		pLen, _ := btrFORPayloadLen(uint64(len(vals)), width)
		h.child0Off, h.child0Len = btrHeaderLen, pLen
		var off int
		dst, off = growZeroBytes(dst, int(pLen))
		packFORResiduals(dst[off:off+int(pLen)], vals, base, width)
		dst = appendPad64From(dst, start)
	}
	writeBtrHeader(dst[start:start+btrHeaderLen], h)
	return dst
}

func packFORResiduals(out []byte, vals []int64, base uint64, width uint8) {
	switch width {
	case 2:
		for i, v := range vals {
			out[i>>2] |= byte((uint64(v)-base)&0x3) << ((uint(i) & 3) * 2)
		}
	case 4:
		for i, v := range vals {
			out[i>>1] |= byte((uint64(v)-base)&0xF) << ((uint(i) & 1) * 4)
		}
	case 8:
		for i, v := range vals {
			out[i] = byte(uint64(v) - base)
		}
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(uint64(v)-base))
		}
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(uint64(v)-base))
		}
	}
}

func unpackFORResiduals(out []int64, p []byte, base uint64, width uint8) {
	switch width {
	case 0:
		v := int64(base)
		for i := range out {
			out[i] = v
		}
	case 2:
		for i := range out {
			out[i] = int64(base + uint64((p[i>>2]>>((uint(i)&3)*2))&0x3))
		}
	case 4:
		for i := range out {
			out[i] = int64(base + uint64((p[i>>1]>>((uint(i)&1)*4))&0xF))
		}
	case 8:
		for i := range out {
			out[i] = int64(base + uint64(p[i]))
		}
	case 16:
		for i := range out {
			out[i] = int64(base + uint64(binary.LittleEndian.Uint16(p[i*2:])))
		}
	case 32:
		for i := range out {
			out[i] = int64(base + uint64(binary.LittleEndian.Uint32(p[i*4:])))
		}
	}
}

func btrFORAt(p []byte, width uint8, base uint64, i int) int64 {
	switch width {
	case 0:
		return int64(base)
	case 2:
		return int64(base + uint64((p[i>>2]>>((uint(i)&3)*2))&0x3))
	case 4:
		return int64(base + uint64((p[i>>1]>>((uint(i)&1)*4))&0xF))
	case 8:
		return int64(base + uint64(p[i]))
	case 16:
		return int64(base + uint64(binary.LittleEndian.Uint16(p[i*2:])))
	case 32:
		return int64(base + uint64(binary.LittleEndian.Uint32(p[i*4:])))
	default:
		return int64(base)
	}
}

type btrIntStats struct {
	minV, maxV     int64
	runs           int
	minLen, maxLen int64
}

func analyzeBtrInt64(vals []int64) btrIntStats {
	st := btrIntStats{minV: vals[0], maxV: vals[0], runs: 1, minLen: math.MaxInt64}
	cur, runLen := vals[0], int64(1)
	for _, v := range vals[1:] {
		st.minV, st.maxV = min(st.minV, v), max(st.maxV, v)
		if v == cur {
			runLen++
			continue
		}
		st.minLen, st.maxLen = min(st.minLen, runLen), max(st.maxLen, runLen)
		cur, runLen = v, 1
		st.runs++
	}
	st.minLen, st.maxLen = min(st.minLen, runLen), max(st.maxLen, runLen)
	return st
}

func appendBtrRLE(dst []byte, vals []int64, st btrIntStats, vw, lw uint8) []byte {
	rv, rl := make([]int64, 0, st.runs), make([]int64, 0, st.runs)
	cur, n := vals[0], int64(1)
	for _, v := range vals[1:] {
		if v == cur {
			n++
			continue
		}
		rv, rl = append(rv, cur), append(rl, n)
		cur, n = v, 1
	}
	rv, rl = append(rv, cur), append(rl, n)
	start := len(dst)
	dst = append(dst, btrZeroPad64[:]...)
	c0Off := uint64(btrHeaderLen)
	dst = appendBtrFORBitPack(dst, rv, uint64(st.minV), vw)
	c0Len := uint64(len(dst)-start) - c0Off
	c1Off := uint64(len(dst) - start)
	dst = appendBtrFORBitPack(dst, rl, uint64(st.minLen), lw)
	writeBtrHeader(dst[start:start+btrHeaderLen], btrHeader{
		codec: BtrCodecRLE, rowCount: uint64(len(vals)),
		child0Off: c0Off, child0Len: c0Len, child1Off: c1Off, child1Len: uint64(len(dst)-start) - c1Off,
	})
	return dst
}

func tryBuildBtrDict(vals []int64, bestSize int) ([]int64, []int64, uint8, int, bool) {
	maxDict := min(btrMaxDictEntries, len(vals)/2)
	if maxDict < 2 {
		return nil, nil, 0, 0, false
	}
	m := make(map[int64]int64, 64)
	dv := make([]int64, 0, 64)
	codes := make([]int64, len(vals))
	for i, v := range vals {
		code, ok := m[v]
		if !ok {
			if len(dv) >= maxDict {
				return nil, nil, 0, 0, false
			}
			code = int64(len(dv))
			m[v] = code
			dv = append(dv, v)
			cw, _ := btrFORWidth(0, code)
			if btrHeaderLen+btrRawEncodedLen(uint64(len(dv)))+btrFOREncodedLen(uint64(len(vals)), cw) >= bestSize {
				return nil, nil, 0, 0, false
			}
		}
		codes[i] = code
	}
	cw, ok := btrFORWidth(0, int64(len(dv)-1))
	sz := btrHeaderLen + btrRawEncodedLen(uint64(len(dv))) + btrFOREncodedLen(uint64(len(vals)), cw)
	if !ok || sz >= bestSize {
		return nil, nil, 0, 0, false
	}
	return dv, codes, cw, sz, true
}

func appendBtrDict(dst []byte, dv, codes []int64, cw uint8) []byte {
	start := len(dst)
	dst = append(dst, btrZeroPad64[:]...)
	c0Off := uint64(btrHeaderLen)
	dst = appendBtrRawI64(dst, dv)
	c0Len := uint64(len(dst)-start) - c0Off
	c1Off := uint64(len(dst) - start)
	dst = appendBtrFORBitPack(dst, codes, 0, cw)
	writeBtrHeader(dst[start:start+btrHeaderLen], btrHeader{
		codec: BtrCodecDict, rowCount: uint64(len(codes)),
		child0Off: c0Off, child0Len: c0Len, child1Off: c1Off, child1Len: uint64(len(dst)-start) - c1Off,
	})
	return dst
}

// EncodeBtrInt64Auto appends the smallest exact VBT1 representation of vals.
func EncodeBtrInt64Auto(dst []byte, vals []int64) []byte {
	if len(vals) == 0 {
		return appendBtrFORBitPack(dst, nil, 0, 0)
	}
	st := analyzeBtrInt64(vals)
	if st.minV == st.maxV {
		return appendBtrFORBitPack(dst, vals, uint64(st.minV), 0)
	}
	bestCodec, bestSize := BtrCodecRawI64, btrRawEncodedLen(uint64(len(vals)))
	forW, forOK := btrFORWidth(st.minV, st.maxV)
	if forOK {
		if sz := btrFOREncodedLen(uint64(len(vals)), forW); sz < bestSize {
			bestCodec, bestSize = BtrCodecFORBitPack, sz
		}
	}
	var rleLW uint8
	if forOK && st.runs < len(vals) {
		if lw, ok := btrFORWidth(st.minLen, st.maxLen); ok {
			if sz := btrHeaderLen + btrFOREncodedLen(uint64(st.runs), forW) + btrFOREncodedLen(uint64(st.runs), lw); sz < bestSize {
				bestCodec, bestSize, rleLW = BtrCodecRLE, sz, lw
			}
		}
	}
	if !forOK || forW >= 4 {
		if dv, codes, cw, sz, ok := tryBuildBtrDict(vals, bestSize); ok && sz < bestSize {
			return appendBtrDict(dst, dv, codes, cw)
		}
	}
	switch bestCodec {
	case BtrCodecFORBitPack:
		return appendBtrFORBitPack(dst, vals, uint64(st.minV), forW)
	case BtrCodecRLE:
		return appendBtrRLE(dst, vals, st, forW, rleLW)
	default:
		return appendBtrRawI64(dst, vals)
	}
}

// DecodeBtrInt64Into validates and decodes a VBT1 int64 container into dst[:0].
func DecodeBtrInt64Into(src []byte, dst []int64) ([]int64, error) {
	h, err := parseBtrHeader(src)
	if err != nil {
		return nil, err
	}
	switch h.codec {
	case BtrCodecRawI64:
		want, ok := checkedSizeMul(h.rowCount, 8, btrMaxFormatBytes)
		if !ok || h.child0Len != want || h.child1Len != 0 {
			return nil, ErrBtrCorrupt
		}
		out, err := growInt64Dst(dst, h.rowCount)
		if err != nil {
			return nil, err
		}
		p := src[h.child0Off : h.child0Off+h.child0Len]
		for i := range out {
			out[i] = int64(binary.LittleEndian.Uint64(p[i*8:]))
		}
		return out, nil
	case BtrCodecFORBitPack:
		fh, p, err := parseBtrFORStream(src, h)
		if err != nil {
			return nil, err
		}
		out, err := growInt64Dst(dst, fh.rowCount)
		if err != nil {
			return nil, err
		}
		unpackFORResiduals(out, p, fh.base, fh.width)
		return out, nil
	case BtrCodecRLE:
		return decodeBtrRLEInto(src, h, dst)
	case BtrCodecDict:
		return decodeBtrDictInto(src, h, dst)
	default:
		return nil, ErrBtrCorrupt
	}
}

func growInt64Dst(dst []int64, n uint64) ([]int64, error) {
	count, ok := checkedSizeInt(n, btrMaxInt64Count)
	if !ok {
		return nil, ErrBtrCorrupt
	}
	if cap(dst) < count {
		return make([]int64, count), nil
	}
	return dst[:count], nil
}

func parseBtrFORStream(src []byte, h btrHeader) (btrHeader, []byte, error) {
	if h.codec != BtrCodecFORBitPack || h.child1Len != 0 {
		return btrHeader{}, nil, ErrBtrCorrupt
	}
	if h.rowCount == 0 && (h.width != 0 || h.base != 0 || h.child0Len != 0) {
		return btrHeader{}, nil, ErrBtrCorrupt
	}
	want, ok := btrFORPayloadLen(h.rowCount, h.width)
	if !ok || h.child0Len != want {
		return btrHeader{}, nil, ErrBtrCorrupt
	}
	p := src[h.child0Off : h.child0Off+h.child0Len]
	if h.width == 2 {
		if rem := h.rowCount & 3; rem != 0 && p[len(p)-1]>>(rem*2) != 0 {
			return btrHeader{}, nil, ErrBtrCorrupt
		}
	} else if h.width == 4 && h.rowCount&1 != 0 && p[len(p)-1]>>4 != 0 {
		return btrHeader{}, nil, ErrBtrCorrupt
	}
	return h, p, nil
}

func parseBtrFORChild(raw []byte) (btrHeader, []byte, error) {
	h, err := parseBtrHeader(raw)
	if err != nil {
		return btrHeader{}, nil, ErrBtrCorrupt
	}
	return parseBtrFORStream(raw, h)
}

func decodeBtrRLEInto(src []byte, h btrHeader, dst []int64) ([]int64, error) {
	if h.rowCount == 0 || h.child0Len == 0 || h.child1Len == 0 {
		return nil, ErrBtrCorrupt
	}
	vh, vp, err := parseBtrFORChild(src[h.child0Off : h.child0Off+h.child0Len])
	if err != nil || vh.rowCount < 2 || vh.width == 0 || vh.rowCount > h.rowCount {
		return nil, ErrBtrCorrupt
	}
	lh, lp, err := parseBtrFORChild(src[h.child1Off : h.child1Off+h.child1Len])
	if err != nil || lh.rowCount != vh.rowCount {
		return nil, ErrBtrCorrupt
	}
	runs, ok := checkedSizeInt(lh.rowCount, btrMaxInt64Count)
	if !ok {
		return nil, ErrBtrCorrupt
	}
	var sum uint64
	for i := 0; i < runs; i++ {
		n := btrFORAt(lp, lh.width, lh.base, i)
		if n <= 0 || uint64(n) > h.rowCount-sum {
			return nil, ErrBtrCorrupt
		}
		sum += uint64(n)
	}
	if sum != h.rowCount {
		return nil, ErrBtrCorrupt
	}
	out, err := growInt64Dst(dst, h.rowCount)
	if err != nil {
		return nil, err
	}
	pos := 0
	for i := 0; i < runs; i++ {
		v, n := btrFORAt(vp, vh.width, vh.base, i), int(btrFORAt(lp, lh.width, lh.base, i))
		for j := 0; j < n; j++ {
			out[pos+j] = v
		}
		pos += n
	}
	return out, nil
}

func decodeBtrDictInto(src []byte, h btrHeader, dst []int64) ([]int64, error) {
	if h.rowCount == 0 || h.child0Len == 0 || h.child1Len == 0 {
		return nil, ErrBtrCorrupt
	}
	dictRaw := src[h.child0Off : h.child0Off+h.child0Len]
	dh, err := parseBtrHeader(dictRaw)
	if err != nil || dh.codec != BtrCodecRawI64 || dh.rowCount == 0 || dh.child1Len != 0 {
		return nil, ErrBtrCorrupt
	}
	wantDict, ok := checkedSizeMul(dh.rowCount, 8, btrMaxFormatBytes)
	if !ok || dh.child0Len != wantDict {
		return nil, ErrBtrCorrupt
	}
	ch, cp, err := parseBtrFORChild(src[h.child1Off : h.child1Off+h.child1Len])
	if err != nil || ch.rowCount != h.rowCount {
		return nil, ErrBtrCorrupt
	}
	out, err := growInt64Dst(dst, h.rowCount)
	if err != nil {
		return nil, err
	}
	dp := dictRaw[dh.child0Off : dh.child0Off+dh.child0Len]
	for i := range out {
		code := btrFORAt(cp, ch.width, ch.base, i)
		if code < 0 || uint64(code) >= dh.rowCount {
			return nil, ErrBtrCorrupt
		}
		out[i] = int64(binary.LittleEndian.Uint64(dp[int(code)*8:]))
	}
	return out, nil
}

// BtrStrView16 is a 16-byte German string view: [len u32][prefix 4B][inline8B | arenaOff u64].
type BtrStrView16 struct {
	Len    uint32
	Prefix [4]byte
	Data   [8]byte
}

// ArenaOffset returns the arena byte offset for strings longer than 12 bytes.
func (v BtrStrView16) ArenaOffset() uint64 { return binary.LittleEndian.Uint64(v.Data[:]) }

// Bytes returns the string bytes backed by either the inline view or arena.
func (v BtrStrView16) Bytes(arena []byte) []byte {
	n := int(v.Len)
	if n <= btrStrInlineMax {
		buf := make([]byte, n)
		copy(buf[:min(n, 4)], v.Prefix[:min(n, 4)])
		if n > 4 {
			copy(buf[4:], v.Data[:n-4])
		}
		return buf
	}
	off := v.ArenaOffset()
	return arena[off : off+uint64(n)]
}

// String decodes the view into a Go string using arena for strings > 12 bytes.
func (v BtrStrView16) String(arena []byte) string { return string(v.Bytes(arena)) }

// EncodeBtrStrView16 appends a VBT1 BtrCodecStrView16 container for vals.
func EncodeBtrStrView16(dst []byte, vals []string) ([]byte, error) {
	if len(vals) == 0 {
		start := len(dst)
		dst = append(dst, btrZeroPad64[:]...)
		writeBtrHeader(dst[start:start+btrHeaderLen], btrHeader{codec: BtrCodecStrView16})
		return dst, nil
	}
	var arenaLen uint64
	for _, s := range vals {
		if uint64(len(s)) > btrUint32Max {
			return nil, ErrBtrCorrupt
		}
		if len(s) > btrStrInlineMax {
			var ok bool
			if arenaLen, ok = checkedSizeAdd(arenaLen, uint64(len(s)), btrMaxFormatBytes); !ok {
				return nil, ErrBtrCorrupt
			}
		}
	}
	viewBytes, ok := checkedSizeMul(uint64(len(vals)), btrStrViewSize, btrMaxFormatBytes)
	if !ok {
		return nil, ErrBtrCorrupt
	}
	start := len(dst)
	dst = append(dst, btrZeroPad64[:]...)
	var viewOff int
	dst, viewOff = growZeroBytes(dst, int(viewBytes))
	dst = appendPad64From(dst, start)
	var c1Off, arenaPos uint64
	if arenaLen > 0 {
		c1Off = uint64(len(dst) - start)
	}
	for i, s := range vals {
		rec := dst[viewOff+i*btrStrViewSize : viewOff+(i+1)*btrStrViewSize]
		binary.LittleEndian.PutUint32(rec[0:4], uint32(len(s)))
		if len(s) <= btrStrInlineMax {
			p := min(len(s), 4)
			copy(rec[4:4+p], s[:p])
			if len(s) > 4 {
				copy(rec[8:8+len(s)-4], s[4:])
			}
			continue
		}
		copy(rec[4:8], s[:4])
		binary.LittleEndian.PutUint64(rec[8:16], arenaPos)
		dst = append(dst, s...)
		arenaPos += uint64(len(s))
	}
	dst = appendPad64From(dst, start)
	writeBtrHeader(dst[start:start+btrHeaderLen], btrHeader{
		codec: BtrCodecStrView16, rowCount: uint64(len(vals)),
		child0Off: btrHeaderLen, child0Len: viewBytes, child1Off: c1Off, child1Len: arenaLen,
	})
	return dst, nil
}

// DecodeBtrStrView16 validates a VBT1 BtrCodecStrView16 container fail-closed.
func DecodeBtrStrView16(src []byte) ([]BtrStrView16, []byte, error) {
	h, err := parseBtrHeader(src)
	if err != nil || h.codec != BtrCodecStrView16 {
		return nil, nil, ErrBtrCorrupt
	}
	if h.rowCount == 0 {
		if h.child0Len != 0 || h.child1Len != 0 {
			return nil, nil, ErrBtrCorrupt
		}
		return nil, nil, nil
	}
	wantViews, ok := checkedSizeMul(h.rowCount, btrStrViewSize, btrMaxFormatBytes)
	count, countOK := checkedSizeInt(h.rowCount, btrMaxStrViewCount)
	if !ok || !countOK || h.child0Len != wantViews {
		return nil, nil, ErrBtrCorrupt
	}
	vp := src[h.child0Off : h.child0Off+h.child0Len]
	var arena []byte
	if h.child1Len > 0 {
		arena = src[h.child1Off : h.child1Off+h.child1Len]
	}
	views := make([]BtrStrView16, count)
	for i := range views {
		rec := vp[i*btrStrViewSize : (i+1)*btrStrViewSize]
		v := BtrStrView16{Len: binary.LittleEndian.Uint32(rec[0:4])}
		copy(v.Prefix[:], rec[4:8])
		copy(v.Data[:], rec[8:16])
		if v.Len <= btrStrInlineMax {
			tail := max(int(v.Len)-4, 0)
			if !allZero(v.Prefix[min(int(v.Len), 4):]) || !allZero(v.Data[tail:]) {
				return nil, nil, ErrBtrCorrupt
			}
		} else {
			off := v.ArenaOffset()
			if end, ok := checkedSizeAdd(off, uint64(v.Len), uint64(len(arena))); !ok || end > uint64(len(arena)) || string(v.Prefix[:]) != string(arena[off:off+4]) {
				return nil, nil, ErrBtrCorrupt
			}
		}
		views[i] = v
	}
	return views, arena, nil
}

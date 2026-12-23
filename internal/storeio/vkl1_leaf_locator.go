package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

const (
	// vkl1MinBlocks skips the ephemeral locator on small leaves where pure
	// binary search already finishes in <= 3-4 restart-block probes.
	vkl1MinBlocks = 16

	// vkl1MaxMidErr is the maximum tolerated error (in restart blocks) on the
	// 3-point linearity check (first, mid, last). Skewed leaves mark the cached
	// model disabled so subsequent lookups go straight to binary search.
	vkl1MaxMidErr = 2

	vkl1MaxPrefixBytes   = 16
	vkl1MaxDecimalDigits = 18

	vkl1StateEmpty    uint8 = 0
	vkl1StateActive   uint8 = 1
	vkl1StateDisabled uint8 = 2

	vkl1ModeRaw      uint8 = 0
	vkl1ModeDecimal  uint8 = 1
	vkl1ModeAlphabet uint8 = 2
)

// vkl1LeafModel is a 100% pointer-free (noscan), ephemeral intra-leaf restart
// block predictor cached inside CompactPointScratch. It requires zero extra
// bytes on disk and zero heap allocations.
//
// Soundness never depends on cache-tag uniqueness or model accuracy: every
// lookup probes the predicted restart block directly on the live leaf and
// falls back to exponential/galloping + binary search on any mismatch, so even
// adversarial skew or a colliding leaf produces the exact lower-bound rank.
type vkl1LeafModel struct {
	// Lightweight cache identity tag (zero pointers).
	dataLen  uint32
	rows     uint32
	firstOff uint32
	lastOff  uint32
	kind     uint8

	state    uint8
	mode     uint8
	skip     uint8
	digitLen uint8
	_        [7]byte

	base   uint64
	slope  uint64 // 0 when active indicates exact step-1 integer mapping
	alphaN uint64 // alphabet length when mode == vkl1ModeAlphabet
	prefix [vkl1MaxPrefixBytes]byte
}

func (m *vkl1LeafModel) matches(dataLen, rows int, firstOff, lastOff uint32, kind uint8) bool {
	return m.state != vkl1StateEmpty &&
		m.dataLen == uint32(dataLen) &&
		m.rows == uint32(rows) &&
		m.firstOff == firstOff &&
		m.lastOff == lastOff &&
		m.kind == kind
}

func (m *vkl1LeafModel) setTag(dataLen, rows int, firstOff, lastOff uint32, kind uint8) {
	*m = vkl1LeafModel{
		dataLen:  uint32(dataLen),
		rows:     uint32(rows),
		firstOff: firstOff,
		lastOff:  lastOff,
		kind:     kind,
		state:    vkl1StateDisabled,
	}
}

func (m *vkl1LeafModel) fitThreePoint(baseVal, midVal, topVal uint64, midBlock, numBlocks int, mode uint8) bool {
	if numBlocks < vkl1MinBlocks || midBlock <= 0 || midBlock >= numBlocks-1 {
		return false
	}
	if topVal <= baseVal || midVal < baseVal || midVal > topVal {
		return false
	}
	span := topVal - baseVal
	lastBlock := uint64(numBlocks - 1)
	var slope uint64
	if span == lastBlock {
		slope = 0
	} else if span > lastBlock {
		q, rem := bits.Div64(lastBlock, 0, span)
		if q == 0 {
			return false
		}
		if rem != 0 && q < math.MaxUint64 {
			q++
		}
		slope = q
	} else {
		return false
	}
	m.base = baseVal
	m.slope = slope
	m.mode = mode
	predMid := m.predict(midVal, numBlocks)
	d := predMid - midBlock
	if d < 0 {
		d = -d
	}
	if d > vkl1MaxMidErr {
		m.state = vkl1StateDisabled
		return false
	}
	m.state = vkl1StateActive
	return true
}

func (m *vkl1LeafModel) predict(val uint64, count int) int {
	if count <= 1 || val <= m.base {
		return 0
	}
	d := val - m.base
	if m.slope == 0 {
		if d >= uint64(count-1) {
			return count - 1
		}
		return int(d)
	}
	p, _ := bits.Mul64(d, m.slope)
	if p >= uint64(count-1) {
		return count - 1
	}
	return int(p)
}

func vkl1ParseDecimal8(v uint64) (uint64, bool) {
	if (v&0xf0f0f0f0f0f0f0f0) != 0x3030303030303030 ||
		(((v&0x0f0f0f0f0f0f0f0f)+0x0606060606060606)&0x1010101010101010) != 0 {
		return 0, false
	}
	v &= 0x0f0f0f0f0f0f0f0f
	v = (v*10 + (v >> 8)) & 0x00ff00ff00ff00ff
	v = (v*100 + (v >> 16)) & 0x0000ffff0000ffff
	v = (v*10000 + (v >> 32)) & 0x00000000ffffffff
	return v, true
}

func vkl1ParseDecimal(s []byte) (uint64, bool) {
	n := len(s)
	if n == 8 {
		return vkl1ParseDecimal8(binary.LittleEndian.Uint64(s))
	}
	if n == 0 || n > 8 {
		return vkl1ParseDecimalLong(s)
	}
	var acc uint64
	for _, c := range s {
		d := c - '0'
		if d > 9 {
			return 0, false
		}
		acc = acc*10 + uint64(d)
	}
	return acc, true
}

func vkl1ParseDecimalLong(s []byte) (uint64, bool) {
	n := len(s)
	if n == 0 || n > vkl1MaxDecimalDigits {
		return 0, false
	}
	var acc uint64
	i := 0
	for i+8 <= n {
		chunk, ok := vkl1ParseDecimal8(binary.LittleEndian.Uint64(s[i : i+8]))
		if !ok {
			return 0, false
		}
		acc = acc*100_000_000 + chunk
		i += 8
	}
	for ; i < n; i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		acc = acc*10 + uint64(d)
	}
	return acc, true
}

func vkl1PackWindow(s []byte) uint64 {
	if len(s) >= 8 {
		return binary.BigEndian.Uint64(s[:8])
	}
	var buf [8]byte
	copy(buf[:], s)
	return binary.BigEndian.Uint64(buf[:])
}

func vkl1FitFront(m *vkl1LeafModel, data []byte, rows, numBlocks int, firstOff, lastOff uint32) bool {
	m.setTag(len(data), rows, firstOff, lastOff, uint8(compactStreamFront))
	if numBlocks < vkl1MinBlocks {
		return false
	}
	midBlock := numBlocks >> 1
	k0, ok0 := readFrontRestartKey(data, 0)
	kMid, okM := readFrontRestartKey(data, midBlock)
	kLast, okL := readFrontRestartKey(data, numBlocks-1)
	if !ok0 || !okM || !okL {
		return false
	}
	skip := 0
	limit := min(len(k0), len(kLast), vkl1MaxPrefixBytes)
	for skip < limit && k0[skip] == kLast[skip] {
		skip++
	}
	if len(kMid) < skip || (skip > 0 && !bytes.Equal(kMid[:skip], k0[:skip])) {
		return false
	}
	m.skip = uint8(skip)
	copy(m.prefix[:skip], k0[:skip])

	t0, tMid, tLast := k0[skip:], kMid[skip:], kLast[skip:]
	dLen := 0
	for dLen < len(t0) && dLen < vkl1MaxDecimalDigits && t0[dLen] >= '0' && t0[dLen] <= '9' {
		dLen++
	}
	if dLen >= 1 && len(tMid) >= dLen && len(tLast) >= dLen {
		v0, ok0 := vkl1ParseDecimal(t0[:dLen])
		vM, okM := vkl1ParseDecimal(tMid[:dLen])
		vL, okL := vkl1ParseDecimal(tLast[:dLen])
		if ok0 && okM && okL && v0 < vL {
			m.digitLen = uint8(dLen)
			if m.fitThreePoint(v0, vM, vL, midBlock, numBlocks, vkl1ModeDecimal) {
				return true
			}
		}
	}
	return m.fitThreePoint(vkl1PackWindow(t0), vkl1PackWindow(tMid), vkl1PackWindow(tLast), midBlock, numBlocks, vkl1ModeRaw)
}

func (m *vkl1LeafModel) mapFrontKey(key []byte) (uint64, bool) {
	skip := int(m.skip)
	if len(key) < skip {
		return 0, false
	}
	if skip > 0 {
		if skip == 1 {
			if key[0] != m.prefix[0] {
				return 0, false
			}
		} else if !bytes.Equal(key[:skip], m.prefix[:skip]) {
			return 0, false
		}
	}
	tail := key[skip:]
	if m.mode == vkl1ModeDecimal {
		dLen := int(m.digitLen)
		if len(tail) < dLen {
			return 0, false
		}
		return vkl1ParseDecimal(tail[:dLen])
	}
	return vkl1PackWindow(tail), true
}

func readFrontRestartKey(data []byte, block int) ([]byte, bool) {
	off := block * 4
	if off+4 > len(data) {
		return nil, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[off:]))
	if cursor < 0 || cursor >= len(data) {
		return nil, false
	}
	var length int
	if b := data[cursor]; b < 0x80 {
		length = int(b)
		cursor++
	} else {
		l, n, ok := readCompactUvarint(data[cursor:])
		if !ok || l > uint64(len(data)-cursor-n) {
			return nil, false
		}
		length = int(l)
		cursor += n
	}
	if length > len(data)-cursor {
		return nil, false
	}
	return data[cursor : cursor+length], true
}

func compareFrontRestartKey(data []byte, block int, key []byte) (int, bool) {
	head, ok := readFrontRestartKey(data, block)
	if !ok {
		return 0, false
	}
	return bytes.Compare(head, key), true
}

// vkl1LocateFrontBlock locates the lower-bound restart block using m when
// active, verifying directly against the live leaf and galloping on any miss.
// Returns (exactRow, true, true) on an exact restart-key match, (loBlock, false, true)
// with the exact insertion block index in [0, numBlocks], or (0, false, false)
// on malformed data.
func vkl1LocateFrontBlock(data []byte, numBlocks int, key []byte, m *vkl1LeafModel) (int, bool, bool) {
	val, ok := m.mapFrontKey(key)
	if !ok {
		return -1, false, false
	}
	pred := m.predict(val, numBlocks)
	cmp, valid := compareFrontRestartKey(data, pred, key)
	if !valid {
		return 0, false, false
	}
	if cmp == 0 {
		return pred * compactStreamRestart, true, true
	}
	if cmp < 0 {
		if pred == numBlocks-1 {
			return numBlocks, false, true
		}
		nextCmp, valid := compareFrontRestartKey(data, pred+1, key)
		if !valid {
			return 0, false, false
		}
		if nextCmp == 0 {
			return (pred + 1) * compactStreamRestart, true, true
		}
		if nextCmp > 0 {
			return pred + 1, false, true
		}
		// Exponential gallop forward from pred+2.
		lo := pred + 2
		step := 2
		hi := lo + step
		for hi < numBlocks {
			hc, valid := compareFrontRestartKey(data, hi, key)
			if !valid {
				return 0, false, false
			}
			if hc == 0 {
				return hi * compactStreamRestart, true, true
			}
			if hc > 0 {
				break
			}
			lo = hi + 1
			step <<= 1
			hi = lo + step
		}
		if hi > numBlocks {
			hi = numBlocks
		}
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			mc, valid := compareFrontRestartKey(data, mid, key)
			if !valid {
				return 0, false, false
			}
			if mc == 0 {
				return mid * compactStreamRestart, true, true
			}
			if mc < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, false, true
	}
	// cmp > 0: target lies strictly before pred.
	if pred == 0 {
		return 0, false, true
	}
	prevCmp, valid := compareFrontRestartKey(data, pred-1, key)
	if !valid {
		return 0, false, false
	}
	if prevCmp == 0 {
		return (pred - 1) * compactStreamRestart, true, true
	}
	if prevCmp < 0 {
		return pred, false, true
	}
	// Exponential gallop backward from pred-2.
	hi := pred - 1
	step := 2
	lo := hi - step
	for lo >= 0 {
		lc, valid := compareFrontRestartKey(data, lo, key)
		if !valid {
			return 0, false, false
		}
		if lc == 0 {
			return lo * compactStreamRestart, true, true
		}
		if lc < 0 {
			lo++
			break
		}
		hi = lo
		step <<= 1
		lo = hi - step
	}
	if lo < 0 {
		lo = 0
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mc, valid := compareFrontRestartKey(data, mid, key)
		if !valid {
			return 0, false, false
		}
		if mc == 0 {
			return mid * compactStreamRestart, true, true
		}
		if mc < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false, true
}

// vkl1EncodeAlphabetKey maps a fixed-width symbol sequence into a strictly
// order-preserving base-alphaLen uint64 when it fits without overflow.
func vkl1EncodeAlphabetKey(codes []byte, alphaLen uint64) (uint64, bool) {
	if len(codes) == 0 || alphaLen < 2 {
		return 0, false
	}
	maxAcc := (uint64(1)<<62 - 1) / alphaLen
	var acc uint64
	for _, c := range codes {
		if uint64(c) >= alphaLen || acc > maxAcc {
			return 0, false
		}
		acc = acc*alphaLen + uint64(c)
	}
	return acc, true
}

func vkl1EncodeAlphabetPacked(data []byte, dataBits, bitPos, length, symWidth int, symMask, alphaLen uint64) (uint64, bool) {
	if length <= 0 || alphaLen < 2 || bitPos+length*symWidth > dataBits {
		return 0, false
	}
	maxAcc := (uint64(1)<<62 - 1) / alphaLen
	var acc uint64
	for i := 0; i < length; i++ {
		c := compactReadBits(data, bitPos+i*symWidth, symWidth) & symMask
		if c >= alphaLen || acc > maxAcc {
			return 0, false
		}
		acc = acc*alphaLen + c
	}
	return acc, true
}

func vkl1ReadAlphaRestartMeta(data []byte, rows, block int) (base uint64, lengthWidth, lengthBytes, headerEnd, bitPos int, firstLen int, ok bool) {
	off := block * 4
	if off+4 > len(data) {
		return 0, 0, 0, 0, 0, 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[off:]))
	if cursor < 0 || cursor >= len(data) {
		return 0, 0, 0, 0, 0, 0, false
	}
	var n int
	if b := data[cursor]; b < 0x80 {
		base = uint64(b)
		n = 1
	} else {
		base, n, ok = readCompactUvarint(data[cursor:])
		if !ok {
			return 0, 0, 0, 0, 0, 0, false
		}
	}
	if cursor+n >= len(data) {
		return 0, 0, 0, 0, 0, 0, false
	}
	lengthWidth = int(data[cursor+n])
	rowsInBlock := min(compactStreamRestart, rows-block*compactStreamRestart)
	lengthBytes = (rowsInBlock*lengthWidth + 7) / 8
	headerEnd = cursor + n + 1
	if lengthBytes > len(data)-headerEnd {
		return 0, 0, 0, 0, 0, 0, false
	}
	length := base
	if lengthWidth != 0 {
		length += compactReadBits(data, headerEnd*8, lengthWidth)
	}
	if length > CommonPrimaryLeafMaxExtentBytes {
		return 0, 0, 0, 0, 0, 0, false
	}
	return base, lengthWidth, lengthBytes, headerEnd, (headerEnd + lengthBytes) * 8, int(length), true
}

func vkl1FitAlpha(m *vkl1LeafModel, data []byte, dataBits, rows, numBlocks, symWidth int, symMask, alphaLen uint64, firstOff, lastOff uint32) bool {
	m.setTag(len(data), rows, firstOff, lastOff, uint8(compactStreamAlphabet))
	if numBlocks < vkl1MinBlocks || alphaLen < 2 {
		return false
	}
	midBlock := numBlocks >> 1
	_, _, _, _, bp0, l0, ok0 := vkl1ReadAlphaRestartMeta(data, rows, 0)
	_, _, _, _, bpM, lM, okM := vkl1ReadAlphaRestartMeta(data, rows, midBlock)
	_, _, _, _, bpL, lL, okL := vkl1ReadAlphaRestartMeta(data, rows, numBlocks-1)
	if !ok0 || !okM || !okL || l0 <= 0 || l0 != lM || l0 != lL {
		return false
	}
	v0, ok0 := vkl1EncodeAlphabetPacked(data, dataBits, bp0, l0, symWidth, symMask, alphaLen)
	vM, okM := vkl1EncodeAlphabetPacked(data, dataBits, bpM, lM, symWidth, symMask, alphaLen)
	vL, okL := vkl1EncodeAlphabetPacked(data, dataBits, bpL, lL, symWidth, symMask, alphaLen)
	if !ok0 || !okM || !okL {
		return false
	}
	m.digitLen = uint8(l0)
	m.alphaN = alphaLen
	return m.fitThreePoint(v0, vM, vL, midBlock, numBlocks, vkl1ModeAlphabet)
}

func vkl1CompareAlphaRestart(
	data []byte, dataBits, rows, block, targetLen, symWidth int,
	symMask, alphaLen uint64, useWord bool, targetWord, wordMask uint64, codes []byte,
) (int, bool) {
	_, _, _, _, bitPos, length, ok := vkl1ReadAlphaRestartMeta(data, rows, block)
	if !ok {
		return 0, false
	}
	if useWord && length == targetLen && (bitPos>>3)+8 <= len(data) && bitPos+targetLen*symWidth <= dataBits {
		word := (binary.LittleEndian.Uint64(data[bitPos>>3:]) >> uint(bitPos&7)) & wordMask
		if word == targetWord {
			return 0, true
		}
		diff := word ^ targetWord
		uSymWidth := uint(symWidth)
		shift := uint(bits.TrailingZeros64(diff)) / uSymWidth * uSymWidth
		candCode := (word >> shift) & symMask
		if candCode >= alphaLen {
			return 0, false
		}
		if candCode < (targetWord>>shift)&symMask {
			return -1, true
		}
		return 1, true
	}
	return cmpAlphabetCodes(data, dataBits, bitPos, length, symWidth, symMask, alphaLen, codes)
}

// vkl1LocateAlphaBlock locates the lower-bound restart block in a
// compactStreamAlphabet stream using m with direct live-leaf verification and
// exponential galloping fallback.
func vkl1LocateAlphaBlock(
	data []byte, dataBits, rows, numBlocks, targetLen, symWidth int,
	symMask, alphaLen uint64, useWord bool, targetWord, wordMask uint64, codes []byte,
	targetVal uint64, m *vkl1LeafModel,
) (int, bool, bool) {
	pred := m.predict(targetVal, numBlocks)
	cmp, valid := vkl1CompareAlphaRestart(data, dataBits, rows, pred, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
	if !valid {
		return 0, false, false
	}
	if cmp == 0 {
		return pred * compactStreamRestart, true, true
	}
	if cmp < 0 {
		if pred == numBlocks-1 {
			return numBlocks, false, true
		}
		nextCmp, valid := vkl1CompareAlphaRestart(data, dataBits, rows, pred+1, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
		if !valid {
			return 0, false, false
		}
		if nextCmp == 0 {
			return (pred + 1) * compactStreamRestart, true, true
		}
		if nextCmp > 0 {
			return pred + 1, false, true
		}
		lo := pred + 2
		step := 2
		hi := lo + step
		for hi < numBlocks {
			hc, valid := vkl1CompareAlphaRestart(data, dataBits, rows, hi, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
			if !valid {
				return 0, false, false
			}
			if hc == 0 {
				return hi * compactStreamRestart, true, true
			}
			if hc > 0 {
				break
			}
			lo = hi + 1
			step <<= 1
			hi = lo + step
		}
		if hi > numBlocks {
			hi = numBlocks
		}
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			mc, valid := vkl1CompareAlphaRestart(data, dataBits, rows, mid, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
			if !valid {
				return 0, false, false
			}
			if mc == 0 {
				return mid * compactStreamRestart, true, true
			}
			if mc < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, false, true
	}
	if pred == 0 {
		return 0, false, true
	}
	prevCmp, valid := vkl1CompareAlphaRestart(data, dataBits, rows, pred-1, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
	if !valid {
		return 0, false, false
	}
	if prevCmp == 0 {
		return (pred - 1) * compactStreamRestart, true, true
	}
	if prevCmp < 0 {
		return pred, false, true
	}
	hi := pred - 1
	step := 2
	lo := hi - step
	for lo >= 0 {
		lc, valid := vkl1CompareAlphaRestart(data, dataBits, rows, lo, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
		if !valid {
			return 0, false, false
		}
		if lc == 0 {
			return lo * compactStreamRestart, true, true
		}
		if lc < 0 {
			lo++
			break
		}
		hi = lo
		step <<= 1
		lo = hi - step
	}
	if lo < 0 {
		lo = 0
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mc, valid := vkl1CompareAlphaRestart(data, dataBits, rows, mid, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes)
		if !valid {
			return 0, false, false
		}
		if mc == 0 {
			return mid * compactStreamRestart, true, true
		}
		if mc < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false, true
}

package query

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// CDEFORColumn stores bitpacked Frame-of-Reference unsigned offsets from Base.
// Exact 128-bit sum holds unconditionally for all int64 values (including
// MinInt64/MaxInt64): SUM = nonNullCount * Base + SUM(offsets).
type CDEFORColumn struct {
	Base     int64
	BitWidth uint8
	RowCount int
	Packed   []byte
	Nulls    []uint64 // optional bitset; NULL rows store offset 0
}

// EncodeCDEFORColumnInto encodes vals into a bitpacked FOR column (0 allocs warm).
func EncodeCDEFORColumnInto(dst *CDEFORColumn, vals []int64, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(vals) {
		return ErrCDEInvalidInput
	}
	dst.RowCount = len(vals)
	dst.Packed = dst.Packed[:0]
	dst.Nulls = dst.Nulls[:0]
	dst.Base = 0
	dst.BitWidth = 0
	if len(vals) == 0 {
		return nil
	}
	hasNulls := false
	hasValid := false
	var minV, maxV int64
	for i, v := range vals {
		if len(nulls) != 0 && nulls[i] != 0 {
			hasNulls = true
			continue
		}
		if !hasValid {
			minV = v
			maxV = v
			hasValid = true
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
	}
	if hasNulls {
		words := (len(vals) + 63) / 64
		if cap(dst.Nulls) < words {
			dst.Nulls = make([]uint64, words)
		} else {
			dst.Nulls = dst.Nulls[:words]
			clear(dst.Nulls)
		}
		for i, nf := range nulls {
			if nf != 0 {
				dst.Nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
	}
	if !hasValid {
		return nil
	}
	dst.Base = minV
	span := uint64(maxV) - uint64(minV)
	bw := uint8(bits.Len64(span))
	dst.BitWidth = bw
	if bw == 0 {
		return nil
	}
	need, ok := cdeBitpackByteLen(len(vals), bw)
	if !ok {
		return ErrCDEOverflow
	}
	if cap(dst.Packed) < need {
		dst.Packed = make([]byte, need)
	} else {
		dst.Packed = dst.Packed[:need]
		clear(dst.Packed)
	}
	cdePackOffsets(dst.Packed, vals, dst.Nulls, minV, bw)
	return nil
}

func cdeBitpackByteLen(count int, bw uint8) (int, bool) {
	if count < 0 || bw > 64 {
		return 0, false
	}
	if count == 0 || bw == 0 {
		return 0, true
	}
	hi, lo := bits.Mul64(uint64(count), uint64(bw))
	if hi != 0 || lo > uint64(math.MaxInt-7) {
		return 0, false
	}
	return int((lo + 7) >> 3), true
}

func cdePackOffsets(dst []byte, vals []int64, nulls []uint64, base int64, bw uint8) {
	hasNulls := len(nulls) != 0
	ub := uint64(base)
	switch bw {
	case 8:
		for i, v := range vals {
			if hasNulls && (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) != 0 {
				dst[i] = 0
				continue
			}
			dst[i] = byte(uint64(v) - ub)
		}
		return
	case 16:
		for i, v := range vals {
			var off uint16
			if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
				off = uint16(uint64(v) - ub)
			}
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], off)
		}
		return
	case 32:
		for i, v := range vals {
			var off uint32
			if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
				off = uint32(uint64(v) - ub)
			}
			binary.LittleEndian.PutUint32(dst[i*4:i*4+4], off)
		}
		return
	case 64:
		for i, v := range vals {
			var off uint64
			if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
				off = uint64(v) - ub
			}
			binary.LittleEndian.PutUint64(dst[i*8:i*8+8], off)
		}
		return
	}
	var bitPos uint64
	for i, v := range vals {
		var off uint64
		if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
			off = uint64(v) - ub
		}
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		rem := bw
		val := off
		for rem > 0 {
			take := uint8(8 - shift)
			if take > rem {
				take = rem
			}
			dst[byteIdx] |= byte((val & ((uint64(1) << take) - 1)) << shift)
			val >>= take
			rem -= take
			byteIdx++
			shift = 0
		}
		bitPos += uint64(bw)
	}
}

// Sum computes exact 128-bit SUM and non-null COUNT directly over bitpacked
// FOR offsets using N*base + SUM(offsets) — zero []int64 materialization.
func (c *CDEFORColumn) Sum() (CDEInt128, uint64, error) {
	n := c.RowCount
	if n < 0 || c.BitWidth > 64 {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	if n == 0 {
		return CDEInt128{}, 0, nil
	}
	valid := uint64(n)
	if len(c.Nulls) != 0 {
		needWords := (n + 63) / 64
		if len(c.Nulls) < needWords {
			return CDEInt128{}, 0, ErrCDEInvalidInput
		}
		var nullCnt uint64
		for i := range needWords - 1 {
			nullCnt += uint64(bits.OnesCount64(c.Nulls[i]))
		}
		lastMask := ^uint64(0)
		if rem := uint(n) & 63; rem != 0 {
			lastMask = (uint64(1) << rem) - 1
		}
		nullCnt += uint64(bits.OnesCount64(c.Nulls[needWords-1] & lastMask))
		if nullCnt > valid {
			return CDEInt128{}, 0, ErrCDEInvalidInput
		}
		valid -= nullCnt
		if valid == 0 {
			return CDEInt128{}, 0, nil
		}
	}
	baseTerm := cdeMulI64U64Signed(c.Base, valid)
	bw := c.BitWidth
	if bw == 0 {
		return baseTerm, valid, nil
	}
	need, ok := cdeBitpackByteLen(n, bw)
	if !ok || len(c.Packed) < need {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	offHi, offLo := cdeSumPackedU64(c.Packed[:need], n, bw)
	return baseTerm.AddU128(offHi, offLo), valid, nil
}

// cdeSumPackedU64 sums n unsigned bw-bit integers packed little-endian into src
// directly into a 128-bit accumulator (hi, lo) with zero buffer allocation.
func cdeSumPackedU64(src []byte, n int, bw uint8) (hi, lo uint64) {
	switch bw {
	case 0:
		return 0, 0
	case 1:
		fullWords := n >> 6
		var s uint64
		for w := 0; w < fullWords; w++ {
			s += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(src[w*8 : w*8+8])))
		}
		fullBytes := n >> 3
		for _, b := range src[fullWords*8 : fullBytes] {
			s += uint64(bits.OnesCount8(b))
		}
		if rem := uint(n) & 7; rem != 0 {
			s += uint64(bits.OnesCount8(src[fullBytes] & ((1 << rem) - 1)))
		}
		return 0, s
	case 2:
		var s uint64
		full := n >> 2
		for _, b := range src[:full] {
			s += uint64(b&3) + uint64((b>>2)&3) + uint64((b>>4)&3) + uint64(b>>6)
		}
		if rem := n & 3; rem != 0 {
			b := src[full]
			for k := range rem {
				s += uint64((b >> uint(k*2)) & 3)
			}
		}
		return 0, s
	case 4:
		var s uint64
		fullWords := n >> 4
		const nibMask = 0x0f0f0f0f0f0f0f0f
		const ones = 0x0101010101010101
		for w := 0; w < fullWords; w++ {
			v := binary.LittleEndian.Uint64(src[w*8 : w*8+8])
			byteSum := (v & nibMask) + ((v >> 4) & nibMask)
			s += (byteSum * ones) >> 56
		}
		full := n >> 1
		for _, b := range src[fullWords*8 : full] {
			s += uint64(b&0x0f) + uint64(b>>4)
		}
		if (n & 1) != 0 {
			s += uint64(src[full] & 0x0f)
		}
		return 0, s
	case 8:
		var s0, s1, s2, s3 uint64
		i := 0
		for ; i+3 < n; i += 4 {
			s0 += uint64(src[i])
			s1 += uint64(src[i+1])
			s2 += uint64(src[i+2])
			s3 += uint64(src[i+3])
		}
		s := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			s += uint64(src[i])
		}
		return 0, s
	case 16:
		var s0, s1, s2, s3 uint64
		i := 0
		for ; i+3 < n; i += 4 {
			b := src[i*2 : i*2+8]
			s0 += uint64(binary.LittleEndian.Uint16(b[0:2]))
			s1 += uint64(binary.LittleEndian.Uint16(b[2:4]))
			s2 += uint64(binary.LittleEndian.Uint16(b[4:6]))
			s3 += uint64(binary.LittleEndian.Uint16(b[6:8]))
		}
		s := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			s += uint64(binary.LittleEndian.Uint16(src[i*2 : i*2+2]))
		}
		return 0, s
	case 32:
		var s uint64
		var c uint64
		for i := range n {
			v := uint64(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
			var carry uint64
			s, carry = bits.Add64(s, v, 0)
			c += carry
		}
		return c, s
	case 64:
		var s uint64
		var c uint64
		for i := range n {
			v := binary.LittleEndian.Uint64(src[i*8 : i*8+8])
			var carry uint64
			s, carry = bits.Add64(s, v, 0)
			c += carry
		}
		return c, s
	}
	// Generic bit-buffer reader for arbitrary bw in 3..63.
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	var s uint64
	var c uint64
	srcLen := len(src)
	for range n {
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		if byteIdx+9 <= srcLen {
			w := binary.LittleEndian.Uint64(src[byteIdx : byteIdx+8])
			v = (w >> shift) & mask
			if uint(bw)+shift > 64 {
				v |= (uint64(src[byteIdx+8]) << (64 - shift)) & mask
			}
		} else {
			var rem = bw
			var outShift uint
			bi := byteIdx
			sh := shift
			for rem > 0 && bi < srcLen {
				take := uint8(8 - sh)
				if take > rem {
					take = rem
				}
				chunk := uint64((src[bi] >> sh) & ((1 << take) - 1))
				v |= chunk << outShift
				outShift += uint(take)
				rem -= take
				bi++
				sh = 0
			}
		}
		var carry uint64
		s, carry = bits.Add64(s, v, 0)
		c += carry
		bitPos += uint64(bw)
	}
	return c, s
}

// CDEFORDeltaColumn stores Base + zigzag-encoded delta-1 residuals bitpacked
// at the minimum exact width.
//   - If IsArith is true (all deltas identical), Sum executes in O(1).
//   - If HasWrap is false, Sum computes exact 128-bit N*base + sum((N-1-j)*d[j])
//     directly over bitpacked deltas without materializing []int64.
//   - If HasWrap is true (a running prefix wrapped int64), Sum tracks exact
//     64-bit wrapping values in registers with zero buffer materialization.
type CDEFORDeltaColumn struct {
	Base     int64
	Step     int64 // valid when IsArith is true
	BitWidth uint8
	IsArith  bool
	HasWrap  bool
	RowCount int
	Packed   []byte
}

// EncodeCDEFORDeltaColumnInto encodes non-null vals into a FOR-delta column.
func EncodeCDEFORDeltaColumnInto(dst *CDEFORDeltaColumn, vals []int64) error {
	dst.RowCount = len(vals)
	dst.Packed = dst.Packed[:0]
	dst.Base = 0
	dst.Step = 0
	dst.BitWidth = 0
	dst.IsArith = false
	dst.HasWrap = false
	n := len(vals)
	if n == 0 {
		return nil
	}
	base := vals[0]
	dst.Base = base
	if n == 1 {
		dst.IsArith = true
		return nil
	}
	deltas := n - 1
	step0 := vals[1] - base
	allSame := true
	hasWrap := false
	var orAll uint64
	prev := base
	for i := range deltas {
		cur := vals[i+1]
		d := cur - prev
		if (prev^d) >= 0 && (prev^cur) < 0 {
			hasWrap = true
		}
		if d != step0 {
			allSame = false
		}
		z := uint64((d << 1) ^ (d >> 63))
		orAll |= z
		prev = cur
	}
	dst.HasWrap = hasWrap
	if allSame && !hasWrap {
		dst.IsArith = true
		dst.Step = step0
		return nil
	}
	bw := uint8(bits.Len64(orAll))
	dst.BitWidth = bw
	if bw == 0 {
		return nil
	}
	need, ok := cdeBitpackByteLen(deltas, bw)
	if !ok {
		return ErrCDEOverflow
	}
	if cap(dst.Packed) < need {
		dst.Packed = make([]byte, need)
	} else {
		dst.Packed = dst.Packed[:need]
		clear(dst.Packed)
	}
	cdePackZigzagDeltas(dst.Packed, vals, bw)
	return nil
}

func cdePackZigzagDeltas(dst []byte, vals []int64, bw uint8) {
	deltas := len(vals) - 1
	prev := vals[0]
	switch bw {
	case 8:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			dst[i] = byte(uint64((d << 1) ^ (d >> 63)))
			prev = cur
		}
		return
	case 16:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(uint64((d<<1)^(d>>63))))
			prev = cur
		}
		return
	case 32:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			binary.LittleEndian.PutUint32(dst[i*4:i*4+4], uint32(uint64((d<<1)^(d>>63))))
			prev = cur
		}
		return
	case 64:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			binary.LittleEndian.PutUint64(dst[i*8:i*8+8], uint64((d<<1)^(d>>63)))
			prev = cur
		}
		return
	}
	var bitPos uint64
	for i := range deltas {
		cur := vals[i+1]
		d := cur - prev
		z := uint64((d << 1) ^ (d >> 63))
		prev = cur
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		rem := bw
		for rem > 0 {
			take := uint8(8 - shift)
			if take > rem {
				take = rem
			}
			dst[byteIdx] |= byte((z & ((uint64(1) << take) - 1)) << shift)
			z >>= take
			rem -= take
			byteIdx++
			shift = 0
		}
		bitPos += uint64(bw)
	}
}

func cdeZigzagDecode(z uint64) int64 {
	return int64((z >> 1) ^ -(z & 1))
}

// Sum computes exact 128-bit SUM directly over bitpacked FOR-delta residuals
// without materializing []int64.
func (c *CDEFORDeltaColumn) Sum() (CDEInt128, uint64, error) {
	n := c.RowCount
	if n < 0 || c.BitWidth > 64 {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	if n == 0 {
		return CDEInt128{}, 0, nil
	}
	un := uint64(n)
	if c.IsArith {
		baseTerm := cdeMulI64U64Signed(c.Base, un)
		if n == 1 || c.Step == 0 {
			return baseTerm, un, nil
		}
		// N*(N-1)/2 fits in uint64 for any feasible slice length.
		var tri uint64
		if un&1 == 0 {
			tri = (un >> 1) * (un - 1)
		} else {
			tri = un * ((un - 1) >> 1)
		}
		return baseTerm.Add(cdeMulI64U64Signed(c.Step, tri)), un, nil
	}
	deltas := n - 1
	bw := c.BitWidth
	if bw == 0 {
		return cdeMulI64U64Signed(c.Base, un), un, nil
	}
	need, ok := cdeBitpackByteLen(deltas, bw)
	if !ok || len(c.Packed) < need {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	src := c.Packed[:need]
	// Running-sum accumulation in registers (zero []int64 materialization, zero
	// bits.Mul64 per element, exact two's-complement 128-bit sum regardless of
	// HasWrap!).
	cur := c.Base
	sLo := uint64(cur)
	sHi := cur >> 63
	var carry uint64
	switch bw {
	case 8:
		for _, b := range src[:deltas] {
			cur += cdeZigzagDecode(uint64(b))
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	case 16:
		for i := range deltas {
			z := uint64(binary.LittleEndian.Uint16(src[i*2 : i*2+2]))
			cur += cdeZigzagDecode(z)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	case 32:
		for i := range deltas {
			z := uint64(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
			cur += cdeZigzagDecode(z)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	case 64:
		for i := range deltas {
			z := binary.LittleEndian.Uint64(src[i*8 : i*8+8])
			cur += cdeZigzagDecode(z)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	i := 0
	// Fast branch-minimal interior loop while a full 8-byte load is in bounds.
	if bw <= 56 {
		for i < deltas {
			bi := int(bitPos >> 3)
			if bi+8 > srcLen {
				break
			}
			sh := uint(bitPos & 7)
			if uint(bw)+sh > 64 {
				break
			}
			w := binary.LittleEndian.Uint64(src[bi : bi+8])
			cur += cdeZigzagDecode((w >> sh) & mask)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
			bitPos += uint64(bw)
			i++
		}
	}
	for ; i < deltas; i++ {
		z := cdeReadPackedBits(src, srcLen, bitPos, bw, mask)
		cur += cdeZigzagDecode(z)
		sLo, carry = bits.Add64(sLo, uint64(cur), 0)
		sHi += (cur >> 63) + int64(carry)
		bitPos += uint64(bw)
	}
	return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
}

func cdeReadPackedBits(src []byte, srcLen int, bitPos uint64, bw uint8, mask uint64) uint64 {
	byteIdx := int(bitPos >> 3)
	shift := uint(bitPos & 7)
	if byteIdx+9 <= srcLen {
		w := binary.LittleEndian.Uint64(src[byteIdx : byteIdx+8])
		v := (w >> shift) & mask
		if uint(bw)+shift > 64 {
			v |= (uint64(src[byteIdx+8]) << (64 - shift)) & mask
		}
		return v
	}
	var v uint64
	rem := bw
	var outShift uint
	bi := byteIdx
	sh := shift
	for rem > 0 && bi < srcLen {
		take := uint8(8 - sh)
		if take > rem {
			take = rem
		}
		v |= uint64((src[bi]>>sh)&((1<<take)-1)) << outShift
		outShift += uint(take)
		rem -= take
		bi++
		sh = 0
	}
	return v
}

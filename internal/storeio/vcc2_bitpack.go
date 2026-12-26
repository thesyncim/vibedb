package storeio

import (
	"encoding/binary"
	"math/bits"
)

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
	if n == 0 {
		return
	}
	if bw == 8 {
		vcc2WidenU8ToU16Impl(dst, src[:n])
		return
	}
	if bw == 16 {
		vcc2CopyU16LEImpl(dst, src[:n*2])
		return
	}
	if bw == 4 {
		i := 0
		for ; i+8 <= n; i += 8 {
			w := binary.LittleEndian.Uint32(src[i>>1:])
			out := dst[i : i+8]
			_ = out[7]
			out[0] = uint16(w & 0xf)
			out[1] = uint16((w >> 4) & 0xf)
			out[2] = uint16((w >> 8) & 0xf)
			out[3] = uint16((w >> 12) & 0xf)
			out[4] = uint16((w >> 16) & 0xf)
			out[5] = uint16((w >> 20) & 0xf)
			out[6] = uint16((w >> 24) & 0xf)
			out[7] = uint16((w >> 28) & 0xf)
		}
		for ; i+2 <= n; i += 2 {
			b := src[i>>1]
			dst[i] = uint16(b & 0xf)
			dst[i+1] = uint16(b >> 4)
		}
		if i < n {
			dst[i] = uint16(src[i>>1] & 0xf)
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

func vcc2WidenU8ToU16Scalar(dst []uint16, src []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(src[i:])
		d := dst[i : i+8]
		_ = d[7]
		d[0] = uint16(byte(w))
		d[1] = uint16(byte(w >> 8))
		d[2] = uint16(byte(w >> 16))
		d[3] = uint16(byte(w >> 24))
		d[4] = uint16(byte(w >> 32))
		d[5] = uint16(byte(w >> 40))
		d[6] = uint16(byte(w >> 48))
		d[7] = uint16(byte(w >> 56))
	}
	for ; i < n; i++ {
		dst[i] = uint16(src[i])
	}
}

func vcc2CopyU16LEScalar(dst []uint16, src []byte) {
	n := len(dst)
	i := 0
	for ; i+4 <= n; i += 4 {
		w := binary.LittleEndian.Uint64(src[i*2:])
		d := dst[i : i+4]
		_ = d[3]
		d[0] = uint16(w)
		d[1] = uint16(w >> 16)
		d[2] = uint16(w >> 32)
		d[3] = uint16(w >> 48)
	}
	for ; i < n; i++ {
		dst[i] = binary.LittleEndian.Uint16(src[i*2:])
	}
}

// vcc2CheckBytesBelow returns true iff every byte in src is strictly < limit.
// Uses branchless 8-lane SWAR accumulation with zero allocations.
func vcc2CheckBytesBelow(src []byte, limit int) bool {
	if limit >= 256 {
		return true
	}
	if limit <= 0 {
		return len(src) == 0
	}
	const (
		rep8 = uint64(0x0101010101010101)
		low7 = uint64(0x7f7f7f7f7f7f7f7f)
		hi1  = uint64(0x8080808080808080)
	)
	n := len(src)
	i := 0
	var bad uint64
	if limit <= 128 {
		bias := uint64(0x80-limit) * rep8
		for ; i+8 <= n; i += 8 {
			w := binary.LittleEndian.Uint64(src[i:])
			bad |= w | ((w & low7) + bias)
		}
	} else {
		bias := uint64(0x100-limit) * rep8
		for ; i+8 <= n; i += 8 {
			w := binary.LittleEndian.Uint64(src[i:])
			bad |= w & ((w & low7) + bias)
		}
	}
	if bad&hi1 != 0 {
		return false
	}
	for ; i < n; i++ {
		if int(src[i]) >= limit {
			return false
		}
	}
	return true
}

// vcc2CheckU16Below returns true iff every value in vals is strictly < limit.
// Uses branchless 4-lane SWAR accumulation with zero allocations.
func vcc2CheckU16Below(vals []uint16, limit int) bool {
	if limit >= 0x10000 {
		return true
	}
	if limit <= 0 {
		return len(vals) == 0
	}
	const (
		rep16 = uint64(0x0001000100010001)
		low15 = uint64(0x7fff7fff7fff7fff)
		hi1   = uint64(0x8000800080008000)
	)
	n := len(vals)
	i := 0
	var bad uint64
	if limit <= 0x8000 {
		bias := uint64(0x8000-limit) * rep16
		for ; i+4 <= n; i += 4 {
			v := vals[i : i+4]
			_ = v[3]
			w := uint64(v[0]) | uint64(v[1])<<16 | uint64(v[2])<<32 | uint64(v[3])<<48
			bad |= w | ((w & low15) + bias)
		}
	} else {
		bias := uint64(0x10000-limit) * rep16
		for ; i+4 <= n; i += 4 {
			v := vals[i : i+4]
			_ = v[3]
			w := uint64(v[0]) | uint64(v[1])<<16 | uint64(v[2])<<32 | uint64(v[3])<<48
			bad |= w & ((w & low15) + bias)
		}
	}
	if bad&hi1 != 0 {
		return false
	}
	for ; i < n; i++ {
		if int(vals[i]) >= limit {
			return false
		}
	}
	return true
}

// vcc2ApplyAffineDivLoop applies dst[i] = trunc_or_round(pBuf[i]*mul/div) + baseInt + dst[i]
// using a hoisted Granlund-Montgomery reciprocal multiply-shift for div > 1,
// falling back to vcc2AffinePredictMode only if |pBuf[i]| > 2^42.
func vcc2ApplyAffineDivLoop(dst, pBuf []int64, mul int64, div uint32, baseInt int64, roundHalf bool) {
	baseU := uint64(baseInt)
	if mul < -(1<<20) || mul > (1<<20) {
		for i := range dst {
			dst[i] = vcc2AffinePredictMode(pBuf[i], mul, div, int64(baseU+uint64(dst[i])), roundHalf)
		}
		return
	}
	const maxFastX = int64(1 << 42)
	dHalf := uint64(div / 2)
	if div&(div-1) == 0 {
		shift := uint(bits.TrailingZeros32(div))
		if !roundHalf {
			for i, x := range pBuf {
				if x >= -maxFastX && x <= maxFastX {
					prod := x * mul
					sign := prod >> 63
					u := uint64((prod ^ sign) - sign)
					q := int64(u >> shift)
					q = (q ^ sign) - sign
					dst[i] = int64(baseU + uint64(q) + uint64(dst[i]))
				} else {
					dst[i] = vcc2AffinePredictMode(x, mul, div, int64(baseU+uint64(dst[i])), false)
				}
			}
			return
		}
		for i, x := range pBuf {
			if x >= -maxFastX && x <= maxFastX {
				prod := x * mul
				sign := prod >> 63
				u := uint64((prod^sign)-sign) + dHalf
				q := int64(u >> shift)
				q = (q ^ sign) - sign
				dst[i] = int64(baseU + uint64(q) + uint64(dst[i]))
			} else {
				dst[i] = vcc2AffinePredictMode(x, mul, div, int64(baseU+uint64(dst[i])), true)
			}
		}
		return
	}
	p := bits.Len32(div - 1)
	qMagic, _ := bits.Div64(uint64(1)<<(p-1), 0, uint64(div))
	magic := qMagic + 1
	shift := uint(p - 1)
	if !roundHalf {
		for i, x := range pBuf {
			if x >= -maxFastX && x <= maxFastX {
				prod := x * mul
				sign := prod >> 63
				u := uint64((prod ^ sign) - sign)
				hi, _ := bits.Mul64(u, magic)
				q := int64(hi >> shift)
				q = (q ^ sign) - sign
				dst[i] = int64(baseU + uint64(q) + uint64(dst[i]))
			} else {
				dst[i] = vcc2AffinePredictMode(x, mul, div, int64(baseU+uint64(dst[i])), false)
			}
		}
		return
	}
	for i, x := range pBuf {
		if x >= -maxFastX && x <= maxFastX {
			prod := x * mul
			sign := prod >> 63
			u := uint64((prod^sign)-sign) + dHalf
			hi, _ := bits.Mul64(u, magic)
			q := int64(hi >> shift)
			q = (q ^ sign) - sign
			dst[i] = int64(baseU + uint64(q) + uint64(dst[i]))
		} else {
			dst[i] = vcc2AffinePredictMode(x, mul, div, int64(baseU+uint64(dst[i])), true)
		}
	}
}

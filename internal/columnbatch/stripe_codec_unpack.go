package columnbatch

import (
	"encoding/binary"
)

var (
	// deltaBW1Prefix holds cumulative popcounts for each byte of 1-bit deltas (2 KiB, L1-resident).
	deltaBW1Prefix = func() (t [256][8]uint8) {
		for b := range 256 {
			var acc uint8
			for k := range 8 {
				acc += uint8((b >> uint(k)) & 1)
				t[b][k] = acc
			}
		}
		return t
	}()
	// deltaBW2Prefix holds cumulative sums for each byte of 2-bit deltas (1 KiB, L1-resident).
	deltaBW2Prefix = func() (t [256][4]uint8) {
		for b := range 256 {
			var acc uint8
			for k := range 4 {
				acc += uint8((b >> uint(k*2)) & 3)
				t[b][k] = acc
			}
		}
		return t
	}()
)

type unpackTarget interface{ int64 | uint32 }

func unpackBW1[T unpackTarget](dst []T, packed []byte, baseU uint64) {
	n := len(dst)
	i := 0
	if n >= 32 {
		groups := n >> 5
		_ = packed[groups*4-1]
		_ = dst[groups*32-1]
		for g := 0; g < groups; g++ {
			w := uint64(binary.LittleEndian.Uint32(packed[g*4 : g*4+4]))
			d := dst[g*32 : g*32+32 : g*32+32]
			for k := range 32 {
				d[k] = T(baseU + ((w >> uint(k)) & 1))
			}
		}
		i = groups << 5
	}
	for ; i+8 <= n; i += 8 {
		b := uint64(packed[i>>3])
		d := dst[i : i+8 : i+8]
		for k := range 8 {
			d[k] = T(baseU + ((b >> uint(k)) & 1))
		}
	}
	if rem := n - i; rem != 0 {
		b := uint64(packed[i>>3])
		for k := 0; k < rem; k++ {
			dst[i+k] = T(baseU + ((b >> uint(k)) & 1))
		}
	}
}

func unpackBW2[T unpackTarget](dst []T, packed []byte, baseU uint64) {
	n := len(dst)
	i := 0
	if n >= 16 {
		groups := n >> 4
		_ = packed[groups*4-1]
		_ = dst[groups*16-1]
		for g := 0; g < groups; g++ {
			w := uint64(binary.LittleEndian.Uint32(packed[g*4 : g*4+4]))
			d := dst[g*16 : g*16+16 : g*16+16]
			for k := range 16 {
				d[k] = T(baseU + ((w >> uint(k*2)) & 3))
			}
		}
		i = groups << 4
	}
	for ; i+4 <= n; i += 4 {
		b := uint64(packed[i>>2])
		d := dst[i : i+4 : i+4]
		for k := range 4 {
			d[k] = T(baseU + ((b >> uint(k*2)) & 3))
		}
	}
	if rem := n - i; rem != 0 {
		b := uint64(packed[i>>2])
		for k := 0; k < rem; k++ {
			dst[i+k] = T(baseU + ((b >> uint(k*2)) & 3))
		}
	}
}

func unpackGeneralBits[T unpackTarget](dst []T, packed []byte, baseU uint64, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		for i := range dst {
			dst[i] = T(baseU)
		}
		return
	}
	if bw == 64 {
		for i := range dst {
			dst[i] = T(baseU + binary.LittleEndian.Uint64(packed[i*8:i*8+8]))
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 56 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2, bw3, bw4 := bw*2, bw*3, bw*4
		for ; i+4 <= n && bitPos+bw3 < bitLimit; i += 4 {
			bp0, bp1, bp2, bp3 := bitPos, bitPos+bw, bitPos+bw2, bitPos+bw3
			bitPos += bw4
			d := dst[i : i+4 : i+4]
			d[0] = T(baseU + ((binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask))
			d[1] = T(baseU + ((binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask))
			d[2] = T(baseU + ((binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask))
			d[3] = T(baseU + ((binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask))
		}
		for ; i < n && bitPos < bitLimit; i++ {
			dst[i] = T(baseU + ((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask))
			bitPos += bw
		}
		if i == n {
			return
		}
	}
	pos := bitPos >> 3
	var acc uint64
	var accBits uint
	if bitOff := uint(bitPos & 7); bitOff != 0 {
		acc = uint64(packed[pos]) >> bitOff
		accBits = 8 - bitOff
		pos++
	}
	for ; i < n; i++ {
		for accBits+8 <= 64 && accBits < ubw {
			acc |= uint64(packed[pos]) << accBits
			pos++
			accBits += 8
		}
		var u uint64
		if accBits >= ubw {
			u = acc & mask
			acc >>= ubw
			accBits -= ubw
		} else {
			need := ubw - accBits
			b := uint64(packed[pos])
			pos++
			u = (acc | (b << accBits)) & mask
			acc = b >> need
			accBits = 8 - need
		}
		dst[i] = T(baseU + u)
	}
}

func unpackFORInt64(dst []int64, packed []byte, base int64, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	baseU := uint64(base)
	switch bw {
	case 0:
		for i := range dst {
			dst[i] = base
		}
		return
	case 1:
		unpackBW1(dst, packed, baseU)
		return
	case 2:
		unpackBW2(dst, packed, baseU)
		return
	case 4:
		unpackFORInt64BW4(dst, packed, baseU)
		return
	case 8:
		unpackFORInt64BW8(dst, packed, baseU)
		return
	case 10:
		unpackFORInt64BW10(dst, packed, baseU)
		return
	case 12:
		unpackFORInt64BW12(dst, packed, baseU)
		return
	case 16:
		unpackFORInt64BW16(dst, packed, baseU)
		return
	case 32:
		unpackFORInt64BW32(dst, packed, baseU)
		return
	case 64:
		_ = packed[n*8-1]
		for i := range dst {
			dst[i] = int64(baseU + binary.LittleEndian.Uint64(packed[i*8:i*8+8]))
		}
		return
	}
	i := unpackFORInt64Shuffled(dst, packed, baseU, bw)
	unpackGeneralBits(dst[i:], packed[i/8*bw:], baseU, bw)
}

func unpackFORInt64General(dst []int64, packed []byte, base int64, bw int) {
	unpackGeneralBits(dst, packed, uint64(base), bw)
}

func emitDelta4(out []int64, prev, step, s0, s1, s2, s3 uint64) uint64 {
	p01 := s0 + s1
	step2 := step + step
	dw := out[:4:4]
	dw[0] = int64(prev + step + s0)
	dw[1] = int64(prev + step2 + p01)
	dw[2] = int64(prev + step2 + step + p01 + s2)
	prev += step2 + step2 + p01 + s2 + s3
	dw[3] = int64(prev)
	return prev
}

func unpackDeltaInt64(dst []int64, packed []byte, first, minDelta int64, bw int) {
	if len(dst) == 0 {
		return
	}
	dst[0] = first
	if len(dst) <= 1 {
		return
	}
	out := dst[1:]
	m := len(out)
	prev := uint64(first)
	step := uint64(minDelta)
	switch bw {
	case 0:
		i := 0
		for ; i+4 <= m; i += 4 {
			prev = emitDelta4(out[i:], prev, step, 0, 0, 0, 0)
		}
		for ; i < m; i++ {
			prev += step
			out[i] = int64(prev)
		}
		return
	case 1:
		fullBytes := m >> 3
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			_ = out[fullBytes*8-1]
			lut := &deltaBW1Prefix
			for bi := range fullBytes {
				ps := &lut[packed[bi]]
				j := bi << 3
				d := out[j : j+8 : j+8]
				for k := range 7 {
					d[k] = int64(prev + step*uint64(k+1) + uint64(ps[k]))
				}
				prev += step*8 + uint64(ps[7])
				d[7] = int64(prev)
			}
		}
		if rem := m & 7; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 3
			for k := range rem {
				prev += step + ((b >> uint(k)) & 1)
				out[j+k] = int64(prev)
			}
		}
		return
	case 2:
		fullBytes := m >> 2
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			_ = out[fullBytes*4-1]
			lut := &deltaBW2Prefix
			for bi := range fullBytes {
				ps := &lut[packed[bi]]
				j := bi << 2
				d := out[j : j+4 : j+4]
				d[0] = int64(prev + step + uint64(ps[0]))
				d[1] = int64(prev + step*2 + uint64(ps[1]))
				d[2] = int64(prev + step*3 + uint64(ps[2]))
				prev += step*4 + uint64(ps[3])
				d[3] = int64(prev)
			}
		}
		if rem := m & 3; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 2
			for k := range rem {
				prev += step + ((b >> uint(k*2)) & 3)
				out[j+k] = int64(prev)
			}
		}
		return
	case 4:
		i := 0
		if m >= 4 {
			groups := m >> 2
			_ = packed[groups*2-1]
			_ = out[groups*4-1]
			for g := range groups {
				w := uint64(binary.LittleEndian.Uint16(packed[g*2 : g*2+2]))
				prev = emitDelta4(out[g*4:], prev, step, w&0x0f, (w>>4)&0x0f, (w>>8)&0x0f, w>>12)
			}
			i = groups << 2
		}
		for ; i+2 <= m; i += 2 {
			b := uint64(packed[i>>1])
			out[i] = int64(prev + step + (b & 0x0f))
			prev += step + step + (b & 0x0f) + (b >> 4)
			out[i+1] = int64(prev)
		}
		if m&1 != 0 {
			prev += step + uint64(packed[m>>1]&0x0f)
			out[m-1] = int64(prev)
		}
		return
	case 8:
		_ = out[m-1]
		p := packed[:m]
		i := 0
		for ; i+4 <= m; i += 4 {
			w := uint64(binary.LittleEndian.Uint32(p[i : i+4]))
			prev = emitDelta4(out[i:], prev, step, w&0xff, (w>>8)&0xff, (w>>16)&0xff, w>>24)
		}
		for ; i < m; i++ {
			prev += step + uint64(p[i])
			out[i] = int64(prev)
		}
		return
	case 16:
		_ = packed[m*2-1]
		_ = out[m-1]
		i := 0
		for ; i+4 <= m; i += 4 {
			w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
			prev = emitDelta4(out[i:], prev, step, w&0xffff, (w>>16)&0xffff, (w>>32)&0xffff, w>>48)
		}
		for ; i < m; i++ {
			prev += step + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2]))
			out[i] = int64(prev)
		}
		return
	case 32:
		_ = packed[m*4-1]
		_ = out[m-1]
		i := 0
		for ; i+4 <= m; i += 4 {
			w0 := binary.LittleEndian.Uint64(packed[i*4 : i*4+8])
			w1 := binary.LittleEndian.Uint64(packed[i*4+8 : i*4+16])
			prev = emitDelta4(out[i:], prev, step, w0&0xffffffff, w0>>32, w1&0xffffffff, w1>>32)
		}
		for ; i < m; i++ {
			prev += step + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4]))
			out[i] = int64(prev)
		}
		return
	case 64:
		_ = packed[m*8-1]
		for i := range out {
			prev += step + binary.LittleEndian.Uint64(packed[i*8:i*8+8])
			out[i] = int64(prev)
		}
		return
	}
	unpackDeltaInt64General(dst, packed, first, minDelta, bw)
}

func unpackDeltaInt64General(dst []int64, packed []byte, first, minDelta int64, bw int) {
	if len(dst) == 0 {
		return
	}
	dst[0] = first
	if len(dst) <= 1 {
		return
	}
	unpackGeneralBits(dst[1:], packed, 0, bw)
	prev := uint64(first)
	step := uint64(minDelta)
	for i := 1; i < len(dst); i++ {
		prev += step + uint64(dst[i])
		dst[i] = int64(prev)
	}
}

func unpackUint32(dst []uint32, packed []byte, bw int) {
	if len(dst) == 0 {
		return
	}
	switch bw {
	case 0:
		clear(dst)
	case 1:
		unpackBW1(dst, packed, 0)
	case 2:
		unpackBW2(dst, packed, 0)
	case 4:
		unpackUint32BW4(dst, packed)
	case 8:
		unpackUint32BW8(dst, packed)
	case 16:
		unpackUint32BW16(dst, packed)
	default:
		unpackGeneralBits(dst, packed, 0, bw)
	}
}

func unpackUint32General(dst []uint32, packed []byte, bw int) {
	unpackGeneralBits(dst, packed, 0, bw)
}

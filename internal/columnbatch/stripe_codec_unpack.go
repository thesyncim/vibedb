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
		i := 0
		if n >= 32 {
			groups := n >> 5
			_ = packed[groups*4-1]
			_ = dst[groups*32-1]
			for g := 0; g < groups; g++ {
				w := uint64(binary.LittleEndian.Uint32(packed[g*4 : g*4+4]))
				d := dst[g*32 : g*32+32 : g*32+32]
				d[0] = int64(baseU + (w & 1))
				d[1] = int64(baseU + ((w >> 1) & 1))
				d[2] = int64(baseU + ((w >> 2) & 1))
				d[3] = int64(baseU + ((w >> 3) & 1))
				d[4] = int64(baseU + ((w >> 4) & 1))
				d[5] = int64(baseU + ((w >> 5) & 1))
				d[6] = int64(baseU + ((w >> 6) & 1))
				d[7] = int64(baseU + ((w >> 7) & 1))
				d[8] = int64(baseU + ((w >> 8) & 1))
				d[9] = int64(baseU + ((w >> 9) & 1))
				d[10] = int64(baseU + ((w >> 10) & 1))
				d[11] = int64(baseU + ((w >> 11) & 1))
				d[12] = int64(baseU + ((w >> 12) & 1))
				d[13] = int64(baseU + ((w >> 13) & 1))
				d[14] = int64(baseU + ((w >> 14) & 1))
				d[15] = int64(baseU + ((w >> 15) & 1))
				d[16] = int64(baseU + ((w >> 16) & 1))
				d[17] = int64(baseU + ((w >> 17) & 1))
				d[18] = int64(baseU + ((w >> 18) & 1))
				d[19] = int64(baseU + ((w >> 19) & 1))
				d[20] = int64(baseU + ((w >> 20) & 1))
				d[21] = int64(baseU + ((w >> 21) & 1))
				d[22] = int64(baseU + ((w >> 22) & 1))
				d[23] = int64(baseU + ((w >> 23) & 1))
				d[24] = int64(baseU + ((w >> 24) & 1))
				d[25] = int64(baseU + ((w >> 25) & 1))
				d[26] = int64(baseU + ((w >> 26) & 1))
				d[27] = int64(baseU + ((w >> 27) & 1))
				d[28] = int64(baseU + ((w >> 28) & 1))
				d[29] = int64(baseU + ((w >> 29) & 1))
				d[30] = int64(baseU + ((w >> 30) & 1))
				d[31] = int64(baseU + (w >> 31))
			}
			i = groups << 5
		}
		for ; i+8 <= n; i += 8 {
			b := uint64(packed[i>>3])
			d := dst[i : i+8 : i+8]
			d[0] = int64(baseU + (b & 1))
			d[1] = int64(baseU + ((b >> 1) & 1))
			d[2] = int64(baseU + ((b >> 2) & 1))
			d[3] = int64(baseU + ((b >> 3) & 1))
			d[4] = int64(baseU + ((b >> 4) & 1))
			d[5] = int64(baseU + ((b >> 5) & 1))
			d[6] = int64(baseU + ((b >> 6) & 1))
			d[7] = int64(baseU + ((b >> 7) & 1))
		}
		if rem := n - i; rem != 0 {
			b := uint64(packed[i>>3])
			for k := 0; k < rem; k++ {
				dst[i+k] = int64(baseU + ((b >> uint(k)) & 1))
			}
		}
		return
	case 2:
		i := 0
		if n >= 16 {
			groups := n >> 4
			_ = packed[groups*4-1]
			_ = dst[groups*16-1]
			for g := 0; g < groups; g++ {
				w := uint64(binary.LittleEndian.Uint32(packed[g*4 : g*4+4]))
				d := dst[g*16 : g*16+16 : g*16+16]
				d[0] = int64(baseU + (w & 3))
				d[1] = int64(baseU + ((w >> 2) & 3))
				d[2] = int64(baseU + ((w >> 4) & 3))
				d[3] = int64(baseU + ((w >> 6) & 3))
				d[4] = int64(baseU + ((w >> 8) & 3))
				d[5] = int64(baseU + ((w >> 10) & 3))
				d[6] = int64(baseU + ((w >> 12) & 3))
				d[7] = int64(baseU + ((w >> 14) & 3))
				d[8] = int64(baseU + ((w >> 16) & 3))
				d[9] = int64(baseU + ((w >> 18) & 3))
				d[10] = int64(baseU + ((w >> 20) & 3))
				d[11] = int64(baseU + ((w >> 22) & 3))
				d[12] = int64(baseU + ((w >> 24) & 3))
				d[13] = int64(baseU + ((w >> 26) & 3))
				d[14] = int64(baseU + ((w >> 28) & 3))
				d[15] = int64(baseU + (w >> 30))
			}
			i = groups << 4
		}
		for ; i+4 <= n; i += 4 {
			b := uint64(packed[i>>2])
			d := dst[i : i+4 : i+4]
			d[0] = int64(baseU + (b & 3))
			d[1] = int64(baseU + ((b >> 2) & 3))
			d[2] = int64(baseU + ((b >> 4) & 3))
			d[3] = int64(baseU + ((b >> 6) & 3))
		}
		if rem := n - i; rem != 0 {
			b := uint64(packed[i>>2])
			for k := 0; k < rem; k++ {
				dst[i+k] = int64(baseU + ((b >> uint(k*2)) & 3))
			}
		}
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
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			dst[i] = int64(baseU + u)
		}
		return
	}
	i := unpackFORInt64Shuffled(dst, packed, baseU, bw)
	unpackFORInt64General(dst[i:], packed[i/8*bw:], base, bw)
}

func unpackFORInt64General(dst []int64, packed []byte, base int64, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		for i := range dst {
			dst[i] = base
		}
		return
	}
	baseU := uint64(base)
	if bw == 64 {
		for i := range dst {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			dst[i] = int64(baseU + u)
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 56 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2 := bw * 2
		bw3 := bw * 3
		bw4 := bw * 4
		for ; i+4 <= n && bitPos+bw3 < bitLimit; i += 4 {
			bp0 := bitPos
			bp1 := bitPos + bw
			bp2 := bitPos + bw2
			bp3 := bitPos + bw3
			bitPos += bw4
			u0 := (binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask
			u1 := (binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask
			u2 := (binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask
			u3 := (binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask
			d := dst[i : i+4 : i+4]
			d[0] = int64(baseU + u0)
			d[1] = int64(baseU + u1)
			d[2] = int64(baseU + u2)
			d[3] = int64(baseU + u3)
		}
		for ; i < n && bitPos < bitLimit; i++ {
			u := (binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask
			dst[i] = int64(baseU + u)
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
		dst[i] = int64(baseU + u)
	}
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
		step2 := step + step
		step3 := step2 + step
		step4 := step2 + step2
		for ; i+4 <= m; i += 4 {
			d := out[i : i+4 : i+4]
			d[0] = int64(prev + step)
			d[1] = int64(prev + step2)
			d[2] = int64(prev + step3)
			prev += step4
			d[3] = int64(prev)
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
			step2 := step + step
			step3 := step2 + step
			step4 := step2 + step2
			step5 := step4 + step
			step6 := step4 + step2
			step7 := step4 + step3
			step8 := step4 + step4
			lut := &deltaBW1Prefix
			for bi := 0; bi < fullBytes; bi++ {
				ps := &lut[packed[bi]]
				j := bi << 3
				d := out[j : j+8 : j+8]
				d[0] = int64(prev + step + uint64(ps[0]))
				d[1] = int64(prev + step2 + uint64(ps[1]))
				d[2] = int64(prev + step3 + uint64(ps[2]))
				d[3] = int64(prev + step4 + uint64(ps[3]))
				d[4] = int64(prev + step5 + uint64(ps[4]))
				d[5] = int64(prev + step6 + uint64(ps[5]))
				d[6] = int64(prev + step7 + uint64(ps[6]))
				prev += step8 + uint64(ps[7])
				d[7] = int64(prev)
			}
		}
		if rem := m & 7; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 3
			for k := 0; k < rem; k++ {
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
			step2 := step + step
			step3 := step2 + step
			step4 := step2 + step2
			lut := &deltaBW2Prefix
			for bi := 0; bi < fullBytes; bi++ {
				ps := &lut[packed[bi]]
				j := bi << 2
				d := out[j : j+4 : j+4]
				d[0] = int64(prev + step + uint64(ps[0]))
				d[1] = int64(prev + step2 + uint64(ps[1]))
				d[2] = int64(prev + step3 + uint64(ps[2]))
				prev += step4 + uint64(ps[3])
				d[3] = int64(prev)
			}
		}
		if rem := m & 3; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 2
			for k := 0; k < rem; k++ {
				prev += step + ((b >> uint(k*2)) & 3)
				out[j+k] = int64(prev)
			}
		}
		return
	case 4:
		step2 := step + step
		step3 := step2 + step
		step4 := step2 + step2
		i := 0
		if m >= 4 {
			groups := m >> 2
			_ = packed[groups*2-1]
			_ = out[groups*4-1]
			for g := 0; g < groups; g++ {
				w := uint64(binary.LittleEndian.Uint16(packed[g*2 : g*2+2]))
				s0 := w & 0x0f
				s1 := (w >> 4) & 0x0f
				s2 := (w >> 8) & 0x0f
				s3 := w >> 12
				p01 := s0 + s1
				p23 := s2 + s3
				d := out[g*4 : g*4+4 : g*4+4]
				d[0] = int64(prev + step + s0)
				d[1] = int64(prev + step2 + p01)
				d[2] = int64(prev + step3 + p01 + s2)
				prev += step4 + p01 + p23
				d[3] = int64(prev)
			}
			i = groups << 2
		}
		for ; i+2 <= m; i += 2 {
			b := uint64(packed[i>>1])
			s0 := b & 0x0f
			s1 := b >> 4
			out[i] = int64(prev + step + s0)
			prev += step2 + s0 + s1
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
		step2 := step + step
		step3 := step2 + step
		step4 := step2 + step2
		i := 0
		for ; i+4 <= m; i += 4 {
			w := uint64(binary.LittleEndian.Uint32(p[i : i+4]))
			s0 := w & 0xff
			s1 := (w >> 8) & 0xff
			s2 := (w >> 16) & 0xff
			s3 := w >> 24
			p01 := s0 + s1
			p23 := s2 + s3
			dw := out[i : i+4 : i+4]
			dw[0] = int64(prev + step + s0)
			dw[1] = int64(prev + step2 + p01)
			dw[2] = int64(prev + step3 + p01 + s2)
			prev += step4 + p01 + p23
			dw[3] = int64(prev)
		}
		for ; i < m; i++ {
			prev += step + uint64(p[i])
			out[i] = int64(prev)
		}
		return
	case 16:
		_ = packed[m*2-1]
		_ = out[m-1]
		step2 := step + step
		step3 := step2 + step
		step4 := step2 + step2
		i := 0
		for ; i+4 <= m; i += 4 {
			w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
			s0 := w & 0xffff
			s1 := (w >> 16) & 0xffff
			s2 := (w >> 32) & 0xffff
			s3 := w >> 48
			p01 := s0 + s1
			p23 := s2 + s3
			dw := out[i : i+4 : i+4]
			dw[0] = int64(prev + step + s0)
			dw[1] = int64(prev + step2 + p01)
			dw[2] = int64(prev + step3 + p01 + s2)
			prev += step4 + p01 + p23
			dw[3] = int64(prev)
		}
		for ; i < m; i++ {
			prev += step + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2]))
			out[i] = int64(prev)
		}
		return
	case 32:
		_ = packed[m*4-1]
		_ = out[m-1]
		step2 := step + step
		step3 := step2 + step
		step4 := step2 + step2
		i := 0
		for ; i+4 <= m; i += 4 {
			w0 := binary.LittleEndian.Uint64(packed[i*4 : i*4+8])
			w1 := binary.LittleEndian.Uint64(packed[i*4+8 : i*4+16])
			s0 := w0 & 0xffffffff
			s1 := w0 >> 32
			s2 := w1 & 0xffffffff
			s3 := w1 >> 32
			p01 := s0 + s1
			p23 := s2 + s3
			dw := out[i : i+4 : i+4]
			dw[0] = int64(prev + step + s0)
			dw[1] = int64(prev + step2 + p01)
			dw[2] = int64(prev + step3 + p01 + s2)
			prev += step4 + p01 + p23
			dw[3] = int64(prev)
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
	out := dst[1:]
	m := len(out)
	prev := uint64(first)
	step := uint64(minDelta)
	if bw == 0 {
		for i := range out {
			prev += step
			out[i] = int64(prev)
		}
		return
	}
	if bw == 64 {
		for i := range out {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			prev += step + u
			out[i] = int64(prev)
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 56 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2 := bw * 2
		bw3 := bw * 3
		bw4 := bw * 4
		step2 := step + step
		step3 := step2 + step
		step4 := step2 + step2
		for ; i+4 <= m && bitPos+bw3 < bitLimit; i += 4 {
			bp0 := bitPos
			bp1 := bitPos + bw
			bp2 := bitPos + bw2
			bp3 := bitPos + bw3
			bitPos += bw4
			s0 := (binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask
			s1 := (binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask
			s2 := (binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask
			s3 := (binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask
			p01 := s0 + s1
			p23 := s2 + s3
			dw := out[i : i+4 : i+4]
			dw[0] = int64(prev + step + s0)
			dw[1] = int64(prev + step2 + p01)
			dw[2] = int64(prev + step3 + p01 + s2)
			prev += step4 + p01 + p23
			dw[3] = int64(prev)
		}
		for ; i < m && bitPos < bitLimit; i++ {
			u := (binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask
			prev += step + u
			out[i] = int64(prev)
			bitPos += bw
		}
		if i == m {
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
	for ; i < m; i++ {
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
		prev += step + u
		out[i] = int64(prev)
	}
}

func unpackUint32(dst []uint32, packed []byte, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	switch bw {
	case 0:
		clear(dst)
		return
	case 1:
		i := 0
		if n >= 32 {
			groups := n >> 5
			_ = packed[groups*4-1]
			_ = dst[groups*32-1]
			for g := 0; g < groups; g++ {
				w := binary.LittleEndian.Uint32(packed[g*4 : g*4+4])
				d := dst[g*32 : g*32+32 : g*32+32]
				d[0] = w & 1
				d[1] = (w >> 1) & 1
				d[2] = (w >> 2) & 1
				d[3] = (w >> 3) & 1
				d[4] = (w >> 4) & 1
				d[5] = (w >> 5) & 1
				d[6] = (w >> 6) & 1
				d[7] = (w >> 7) & 1
				d[8] = (w >> 8) & 1
				d[9] = (w >> 9) & 1
				d[10] = (w >> 10) & 1
				d[11] = (w >> 11) & 1
				d[12] = (w >> 12) & 1
				d[13] = (w >> 13) & 1
				d[14] = (w >> 14) & 1
				d[15] = (w >> 15) & 1
				d[16] = (w >> 16) & 1
				d[17] = (w >> 17) & 1
				d[18] = (w >> 18) & 1
				d[19] = (w >> 19) & 1
				d[20] = (w >> 20) & 1
				d[21] = (w >> 21) & 1
				d[22] = (w >> 22) & 1
				d[23] = (w >> 23) & 1
				d[24] = (w >> 24) & 1
				d[25] = (w >> 25) & 1
				d[26] = (w >> 26) & 1
				d[27] = (w >> 27) & 1
				d[28] = (w >> 28) & 1
				d[29] = (w >> 29) & 1
				d[30] = (w >> 30) & 1
				d[31] = w >> 31
			}
			i = groups << 5
		}
		for ; i+8 <= n; i += 8 {
			b := uint32(packed[i>>3])
			d := dst[i : i+8 : i+8]
			d[0] = b & 1
			d[1] = (b >> 1) & 1
			d[2] = (b >> 2) & 1
			d[3] = (b >> 3) & 1
			d[4] = (b >> 4) & 1
			d[5] = (b >> 5) & 1
			d[6] = (b >> 6) & 1
			d[7] = (b >> 7) & 1
		}
		if rem := n - i; rem != 0 {
			b := uint32(packed[i>>3])
			for k := 0; k < rem; k++ {
				dst[i+k] = (b >> uint(k)) & 1
			}
		}
		return
	case 2:
		i := 0
		if n >= 16 {
			groups := n >> 4
			_ = packed[groups*4-1]
			_ = dst[groups*16-1]
			for g := 0; g < groups; g++ {
				w := binary.LittleEndian.Uint32(packed[g*4 : g*4+4])
				d := dst[g*16 : g*16+16 : g*16+16]
				d[0] = w & 3
				d[1] = (w >> 2) & 3
				d[2] = (w >> 4) & 3
				d[3] = (w >> 6) & 3
				d[4] = (w >> 8) & 3
				d[5] = (w >> 10) & 3
				d[6] = (w >> 12) & 3
				d[7] = (w >> 14) & 3
				d[8] = (w >> 16) & 3
				d[9] = (w >> 18) & 3
				d[10] = (w >> 20) & 3
				d[11] = (w >> 22) & 3
				d[12] = (w >> 24) & 3
				d[13] = (w >> 26) & 3
				d[14] = (w >> 28) & 3
				d[15] = w >> 30
			}
			i = groups << 4
		}
		for ; i+4 <= n; i += 4 {
			b := uint32(packed[i>>2])
			d := dst[i : i+4 : i+4]
			d[0] = b & 3
			d[1] = (b >> 2) & 3
			d[2] = (b >> 4) & 3
			d[3] = (b >> 6) & 3
		}
		if rem := n - i; rem != 0 {
			b := uint32(packed[i>>2])
			for k := 0; k < rem; k++ {
				dst[i+k] = (b >> uint(k*2)) & 3
			}
		}
		return
	case 4:
		unpackUint32BW4(dst, packed)
		return
	case 8:
		unpackUint32BW8(dst, packed)
		return
	case 16:
		unpackUint32BW16(dst, packed)
		return
	}
	unpackUint32General(dst, packed, bw)
}

func unpackUint32General(dst []uint32, packed []byte, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		clear(dst)
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 32 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2 := bw * 2
		bw3 := bw * 3
		bw4 := bw * 4
		for ; i+4 <= n && bitPos+bw3 < bitLimit; i += 4 {
			bp0 := bitPos
			bp1 := bitPos + bw
			bp2 := bitPos + bw2
			bp3 := bitPos + bw3
			bitPos += bw4
			d := dst[i : i+4 : i+4]
			d[0] = uint32((binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask)
			d[1] = uint32((binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask)
			d[2] = uint32((binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask)
			d[3] = uint32((binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask)
		}
		for ; i < n && bitPos < bitLimit; i++ {
			dst[i] = uint32((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask)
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
		for accBits < ubw {
			acc |= uint64(packed[pos]) << accBits
			pos++
			accBits += 8
		}
		dst[i] = uint32(acc & mask)
		acc >>= ubw
		accBits -= ubw
	}
}

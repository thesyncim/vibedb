package tin

// Fast width-specialized bit-unpacking and prefix-sum kernels for sealed
// 128-row posting blocks. Unpacking into a stack buffer of 128 uint32s
// (512 bytes, stays in L1 and never escapes) eliminates per-value bitReader
// struct overhead and lets SIMD kernels vectorize unpack, +1 adjustment,
// and float64 conversion on arm64 NEON and amd64 AVX2.

// simdPostingsEnabled gates the SIMD block-decode kernels at runtime
// (true unconditionally on arm64 NEON, gated on AVX2 on amd64). Using a
// direct call behind a bool avoids function-variable indirection so stack
// unpack buffers never escape to the heap.
var simdPostingsEnabled bool

// unpackBlock decodes n w-bit unsigned integers from words[off:] into dst[:n].
// Caller guarantees 0 <= w <= 32, len(dst) >= n, and when w > 0 words holds at
// least (n*w+31)/32 words starting at off.
func unpackBlock(words []uint32, off uint32, w uint8, n int, dst []uint32) {
	if n == 0 {
		return
	}
	if w == 0 {
		_ = dst[n-1]
		i := 0
		for ; i+8 <= n; i += 8 {
			d := dst[i : i+8]
			d[0], d[1], d[2], d[3] = 0, 0, 0, 0
			d[4], d[5], d[6], d[7] = 0, 0, 0, 0
		}
		for ; i < n; i++ {
			dst[i] = 0
		}
		return
	}
	src := words[off:]
	_ = dst[n-1]
	switch w {
	case 1:
		i, wi := 0, 0
		for ; i+32 <= n; i += 32 {
			v := src[wi]
			wi++
			d := dst[i : i+32]
			d[0] = v & 1
			d[1] = (v >> 1) & 1
			d[2] = (v >> 2) & 1
			d[3] = (v >> 3) & 1
			d[4] = (v >> 4) & 1
			d[5] = (v >> 5) & 1
			d[6] = (v >> 6) & 1
			d[7] = (v >> 7) & 1
			d[8] = (v >> 8) & 1
			d[9] = (v >> 9) & 1
			d[10] = (v >> 10) & 1
			d[11] = (v >> 11) & 1
			d[12] = (v >> 12) & 1
			d[13] = (v >> 13) & 1
			d[14] = (v >> 14) & 1
			d[15] = (v >> 15) & 1
			d[16] = (v >> 16) & 1
			d[17] = (v >> 17) & 1
			d[18] = (v >> 18) & 1
			d[19] = (v >> 19) & 1
			d[20] = (v >> 20) & 1
			d[21] = (v >> 21) & 1
			d[22] = (v >> 22) & 1
			d[23] = (v >> 23) & 1
			d[24] = (v >> 24) & 1
			d[25] = (v >> 25) & 1
			d[26] = (v >> 26) & 1
			d[27] = (v >> 27) & 1
			d[28] = (v >> 28) & 1
			d[29] = (v >> 29) & 1
			d[30] = (v >> 30) & 1
			d[31] = v >> 31
		}
		if i < n {
			v := src[wi]
			for ; i < n; i++ {
				dst[i] = v & 1
				v >>= 1
			}
		}
		return
	case 2:
		i, wi := 0, 0
		for ; i+16 <= n; i += 16 {
			v := src[wi]
			wi++
			d := dst[i : i+16]
			d[0] = v & 3
			d[1] = (v >> 2) & 3
			d[2] = (v >> 4) & 3
			d[3] = (v >> 6) & 3
			d[4] = (v >> 8) & 3
			d[5] = (v >> 10) & 3
			d[6] = (v >> 12) & 3
			d[7] = (v >> 14) & 3
			d[8] = (v >> 16) & 3
			d[9] = (v >> 18) & 3
			d[10] = (v >> 20) & 3
			d[11] = (v >> 22) & 3
			d[12] = (v >> 24) & 3
			d[13] = (v >> 26) & 3
			d[14] = (v >> 28) & 3
			d[15] = v >> 30
		}
		if i < n {
			v := src[wi]
			for ; i < n; i++ {
				dst[i] = v & 3
				v >>= 2
			}
		}
		return
	case 3:
		unpackBlock3(src, n, dst)
		return
	case 4:
		i, wi := 0, 0
		for ; i+8 <= n; i += 8 {
			v := src[wi]
			wi++
			d := dst[i : i+8]
			d[0] = v & 0xF
			d[1] = (v >> 4) & 0xF
			d[2] = (v >> 8) & 0xF
			d[3] = (v >> 12) & 0xF
			d[4] = (v >> 16) & 0xF
			d[5] = (v >> 20) & 0xF
			d[6] = (v >> 24) & 0xF
			d[7] = v >> 28
		}
		if i < n {
			v := src[wi]
			for ; i < n; i++ {
				dst[i] = v & 0xF
				v >>= 4
			}
		}
		return
	case 5:
		unpackBlock5(src, n, dst)
		return
	case 6:
		unpackBlock6(src, n, dst)
		return
	case 7:
		unpackBlock7(src, n, dst)
		return
	case 8:
		if simdPostingsEnabled && n >= 16 {
			unpackBlock8Wide(src, n, dst)
			return
		}
		i, wi := 0, 0
		for ; i+16 <= n; i += 16 {
			s := src[wi : wi+4]
			wi += 4
			v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
			d := dst[i : i+16]
			_ = d[15]
			d[0] = v0 & 0xFF
			d[1] = (v0 >> 8) & 0xFF
			d[2] = (v0 >> 16) & 0xFF
			d[3] = v0 >> 24
			d[4] = v1 & 0xFF
			d[5] = (v1 >> 8) & 0xFF
			d[6] = (v1 >> 16) & 0xFF
			d[7] = v1 >> 24
			d[8] = v2 & 0xFF
			d[9] = (v2 >> 8) & 0xFF
			d[10] = (v2 >> 16) & 0xFF
			d[11] = v2 >> 24
			d[12] = v3 & 0xFF
			d[13] = (v3 >> 8) & 0xFF
			d[14] = (v3 >> 16) & 0xFF
			d[15] = v3 >> 24
		}
		for ; i+4 <= n; i += 4 {
			v := src[wi]
			wi++
			d := dst[i : i+4]
			_ = d[3]
			d[0] = v & 0xFF
			d[1] = (v >> 8) & 0xFF
			d[2] = (v >> 16) & 0xFF
			d[3] = v >> 24
		}
		if i < n {
			v := src[wi]
			for ; i < n; i++ {
				dst[i] = v & 0xFF
				v >>= 8
			}
		}
		return
	case 9:
		unpackBlock9(src, n, dst)
		return
	case 10:
		unpackBlock10(src, n, dst)
		return
	case 11:
		unpackBlock11(src, n, dst)
		return
	case 12:
		unpackBlock12(src, n, dst)
		return
	case 13:
		unpackBlock13(src, n, dst)
		return
	case 14:
		unpackBlock14(src, n, dst)
		return
	case 15:
		unpackBlock15(src, n, dst)
		return
	case 16:
		if simdPostingsEnabled && n >= 8 {
			unpackBlock16Wide(src, n, dst)
			return
		}
		i, wi := 0, 0
		for ; i+8 <= n; i += 8 {
			s := src[wi : wi+4]
			wi += 4
			v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
			d := dst[i : i+8]
			_ = d[7]
			d[0] = v0 & 0xFFFF
			d[1] = v0 >> 16
			d[2] = v1 & 0xFFFF
			d[3] = v1 >> 16
			d[4] = v2 & 0xFFFF
			d[5] = v2 >> 16
			d[6] = v3 & 0xFFFF
			d[7] = v3 >> 16
		}
		for ; i+2 <= n; i += 2 {
			v := src[wi]
			wi++
			dst[i] = v & 0xFFFF
			dst[i+1] = v >> 16
		}
		if i < n {
			dst[i] = src[wi] & 0xFFFF
		}
		return
	case 20:
		unpackBlock20(src, n, dst)
		return
	case 24:
		unpackBlock24(src, n, dst)
		return
	case 32:
		copy(dst[:n], src[:n])
		return
	}

	// Widths 17..31 (except 24): branchless 4x-unrolled 64-bit word-pair extraction.
	unpackBlockWide17to31(src, w, n, dst)
}

// unpackBlock20 unpacks 8 20-bit values per 5 uint32 words with constant shifts.
func unpackBlock20(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+8 <= n; i += 8 {
		s := src[wi : wi+5]
		wi += 5
		w0, w1, w2, w3, w4 := s[0], s[1], s[2], s[3], s[4]
		d := dst[i : i+8]
		_ = d[7]
		d[0] = w0 & 0xFFFFF
		d[1] = (w0 >> 20) | ((w1 & 0xFF) << 12)
		d[2] = (w1 >> 8) & 0xFFFFF
		d[3] = (w1 >> 28) | ((w2 & 0xFFFF) << 4)
		d[4] = (w2 >> 16) | ((w3 & 0xF) << 16)
		d[5] = (w3 >> 4) & 0xFFFFF
		d[6] = (w3 >> 24) | ((w4 & 0xFFF) << 8)
		d[7] = w4 >> 12
	}
	if i < n {
		unpackBlockTail(src, wi, 20, i, n, dst)
	}
}

// unpackBlock24 unpacks 4 24-bit values per 3 uint32 words with constant shifts.
func unpackBlock24(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+4 <= n; i += 4 {
		s := src[wi : wi+3]
		wi += 3
		w0, w1, w2 := s[0], s[1], s[2]
		d := dst[i : i+4]
		d[0] = w0 & 0xFFFFFF
		d[1] = (w0 >> 24) | ((w1 & 0xFFFF) << 8)
		d[2] = (w1 >> 16) | ((w2 & 0xFF) << 16)
		d[3] = w2 >> 8
	}
	if i < n {
		unpackBlockTail(src, wi, 24, i, n, dst)
	}
}

// unpackBlockTail finishes any remaining n-i values starting at word offset wi
// (guaranteed bit-aligned to word wi).
func unpackBlockTail(src []uint32, wi int, w uint8, i, n int, dst []uint32) {
	mask := (uint64(1) << w) - 1
	wu := uint(w)
	acc := uint64(0)
	fill := uint(0)
	for ; i < n; i++ {
		if fill < wu {
			acc |= uint64(src[wi]) << fill
			wi++
			fill += 32
		}
		dst[i] = uint32(acc & mask)
		acc >>= wu
		fill -= wu
	}
}

// unpackBlock3 unpacks 32 3-bit values per 3 uint32 words with constant shifts.
func unpackBlock3(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+3]
		wi += 3
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 7
		d[1] = uint32(u0>>3) & 7
		d[2] = uint32(u0>>6) & 7
		d[3] = uint32(u0>>9) & 7
		d[4] = uint32(u0>>12) & 7
		d[5] = uint32(u0>>15) & 7
		d[6] = uint32(u0>>18) & 7
		d[7] = uint32(u0>>21) & 7
		d[8] = uint32(u0>>24) & 7
		d[9] = uint32(u0>>27) & 7
		d[10] = uint32(u0>>30) & 7
		d[11] = uint32(u0>>33) & 7
		d[12] = uint32(u0>>36) & 7
		d[13] = uint32(u0>>39) & 7
		d[14] = uint32(u0>>42) & 7
		d[15] = uint32(u0>>45) & 7
		d[16] = uint32(u0>>48) & 7
		d[17] = uint32(u0>>51) & 7
		d[18] = uint32(u0>>54) & 7
		d[19] = uint32(u0>>57) & 7
		d[20] = uint32(u0>>60) & 7
		d[21] = uint32(u1>>31) & 7
		d[22] = uint32(u1>>34) & 7
		d[23] = uint32(u1>>37) & 7
		d[24] = uint32(u1>>40) & 7
		d[25] = uint32(u1>>43) & 7
		d[26] = uint32(u1>>46) & 7
		d[27] = uint32(u1>>49) & 7
		d[28] = uint32(u1>>52) & 7
		d[29] = uint32(u1>>55) & 7
		d[30] = uint32(u1>>58) & 7
		d[31] = uint32(u1 >> 61)
	}
	if i < n {
		unpackBlockTail(src, wi, 3, i, n, dst)
	}
}

// unpackBlock5 unpacks 32 5-bit values per 5 uint32 words with constant shifts.
func unpackBlock5(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+5]
		wi += 5
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 0x1F
		d[1] = uint32(u0>>5) & 0x1F
		d[2] = uint32(u0>>10) & 0x1F
		d[3] = uint32(u0>>15) & 0x1F
		d[4] = uint32(u0>>20) & 0x1F
		d[5] = uint32(u0>>25) & 0x1F
		d[6] = uint32(u0>>30) & 0x1F
		d[7] = uint32(u0>>35) & 0x1F
		d[8] = uint32(u0>>40) & 0x1F
		d[9] = uint32(u0>>45) & 0x1F
		d[10] = uint32(u0>>50) & 0x1F
		d[11] = uint32(u0>>55) & 0x1F
		d[12] = uint32(u1>>28) & 0x1F
		d[13] = uint32(u1>>33) & 0x1F
		d[14] = uint32(u1>>38) & 0x1F
		d[15] = uint32(u1>>43) & 0x1F
		d[16] = uint32(u1>>48) & 0x1F
		d[17] = uint32(u1>>53) & 0x1F
		d[18] = uint32(u1>>58) & 0x1F
		d[19] = uint32(u2>>31) & 0x1F
		d[20] = uint32(u2>>36) & 0x1F
		d[21] = uint32(u2>>41) & 0x1F
		d[22] = uint32(u2>>46) & 0x1F
		d[23] = uint32(u2>>51) & 0x1F
		d[24] = uint32(u2>>56) & 0x1F
		d[25] = uint32(u3>>29) & 0x1F
		d[26] = uint32(u3>>34) & 0x1F
		d[27] = uint32(u3>>39) & 0x1F
		d[28] = uint32(u3>>44) & 0x1F
		d[29] = uint32(u3>>49) & 0x1F
		d[30] = uint32(u3>>54) & 0x1F
		d[31] = uint32(u3 >> 59)
	}
	if i < n {
		unpackBlockTail(src, wi, 5, i, n, dst)
	}
}

// unpackBlock6 unpacks 16 6-bit values per 3 uint32 words with constant shifts.
func unpackBlock6(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+16 <= n; i += 16 {
		s := src[wi : wi+3]
		wi += 3
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		d := dst[i : i+16]
		d[0] = uint32(u0) & 0x3F
		d[1] = uint32(u0>>6) & 0x3F
		d[2] = uint32(u0>>12) & 0x3F
		d[3] = uint32(u0>>18) & 0x3F
		d[4] = uint32(u0>>24) & 0x3F
		d[5] = uint32(u0>>30) & 0x3F
		d[6] = uint32(u0>>36) & 0x3F
		d[7] = uint32(u0>>42) & 0x3F
		d[8] = uint32(u0>>48) & 0x3F
		d[9] = uint32(u0>>54) & 0x3F
		d[10] = uint32(u1>>28) & 0x3F
		d[11] = uint32(u1>>34) & 0x3F
		d[12] = uint32(u1>>40) & 0x3F
		d[13] = uint32(u1>>46) & 0x3F
		d[14] = uint32(u1>>52) & 0x3F
		d[15] = uint32(u1 >> 58)
	}
	if i < n {
		unpackBlockTail(src, wi, 6, i, n, dst)
	}
}

// unpackBlock7 unpacks 32 7-bit values per 7 uint32 words with constant shifts.
func unpackBlock7(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+7]
		wi += 7
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		u4 := uint64(s[4]) | uint64(s[5])<<32
		u5 := uint64(s[5]) | uint64(s[6])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 0x7F
		d[1] = uint32(u0>>7) & 0x7F
		d[2] = uint32(u0>>14) & 0x7F
		d[3] = uint32(u0>>21) & 0x7F
		d[4] = uint32(u0>>28) & 0x7F
		d[5] = uint32(u0>>35) & 0x7F
		d[6] = uint32(u0>>42) & 0x7F
		d[7] = uint32(u0>>49) & 0x7F
		d[8] = uint32(u0>>56) & 0x7F
		d[9] = uint32(u1>>31) & 0x7F
		d[10] = uint32(u1>>38) & 0x7F
		d[11] = uint32(u1>>45) & 0x7F
		d[12] = uint32(u1>>52) & 0x7F
		d[13] = uint32(u2>>27) & 0x7F
		d[14] = uint32(u2>>34) & 0x7F
		d[15] = uint32(u2>>41) & 0x7F
		d[16] = uint32(u2>>48) & 0x7F
		d[17] = uint32(u2>>55) & 0x7F
		d[18] = uint32(u3>>30) & 0x7F
		d[19] = uint32(u3>>37) & 0x7F
		d[20] = uint32(u3>>44) & 0x7F
		d[21] = uint32(u3>>51) & 0x7F
		d[22] = uint32(u4>>26) & 0x7F
		d[23] = uint32(u4>>33) & 0x7F
		d[24] = uint32(u4>>40) & 0x7F
		d[25] = uint32(u4>>47) & 0x7F
		d[26] = uint32(u4>>54) & 0x7F
		d[27] = uint32(u5>>29) & 0x7F
		d[28] = uint32(u5>>36) & 0x7F
		d[29] = uint32(u5>>43) & 0x7F
		d[30] = uint32(u5>>50) & 0x7F
		d[31] = uint32(u5 >> 57)
	}
	if i < n {
		unpackBlockTail(src, wi, 7, i, n, dst)
	}
}

// unpackBlock9 unpacks 32 9-bit values per 9 uint32 words with constant shifts.
func unpackBlock9(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+9]
		wi += 9
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		u4 := uint64(s[4]) | uint64(s[5])<<32
		u5 := uint64(s[5]) | uint64(s[6])<<32
		u6 := uint64(s[6]) | uint64(s[7])<<32
		u7 := uint64(s[7]) | uint64(s[8])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 0x1FF
		d[1] = uint32(u0>>9) & 0x1FF
		d[2] = uint32(u0>>18) & 0x1FF
		d[3] = uint32(u0>>27) & 0x1FF
		d[4] = uint32(u0>>36) & 0x1FF
		d[5] = uint32(u0>>45) & 0x1FF
		d[6] = uint32(u0>>54) & 0x1FF
		d[7] = uint32(u1>>31) & 0x1FF
		d[8] = uint32(u1>>40) & 0x1FF
		d[9] = uint32(u1>>49) & 0x1FF
		d[10] = uint32(u2>>26) & 0x1FF
		d[11] = uint32(u2>>35) & 0x1FF
		d[12] = uint32(u2>>44) & 0x1FF
		d[13] = uint32(u2>>53) & 0x1FF
		d[14] = uint32(u3>>30) & 0x1FF
		d[15] = uint32(u3>>39) & 0x1FF
		d[16] = uint32(u3>>48) & 0x1FF
		d[17] = uint32(u4>>25) & 0x1FF
		d[18] = uint32(u4>>34) & 0x1FF
		d[19] = uint32(u4>>43) & 0x1FF
		d[20] = uint32(u4>>52) & 0x1FF
		d[21] = uint32(u5>>29) & 0x1FF
		d[22] = uint32(u5>>38) & 0x1FF
		d[23] = uint32(u5>>47) & 0x1FF
		d[24] = uint32(u6>>24) & 0x1FF
		d[25] = uint32(u6>>33) & 0x1FF
		d[26] = uint32(u6>>42) & 0x1FF
		d[27] = uint32(u6>>51) & 0x1FF
		d[28] = uint32(u7>>28) & 0x1FF
		d[29] = uint32(u7>>37) & 0x1FF
		d[30] = uint32(u7>>46) & 0x1FF
		d[31] = uint32(u7 >> 55)
	}
	if i < n {
		unpackBlockTail(src, wi, 9, i, n, dst)
	}
}

// unpackBlock10 unpacks 16 10-bit values per 5 uint32 words with constant shifts.
func unpackBlock10(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+16 <= n; i += 16 {
		s := src[wi : wi+5]
		wi += 5
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		d := dst[i : i+16]
		d[0] = uint32(u0) & 0x3FF
		d[1] = uint32(u0>>10) & 0x3FF
		d[2] = uint32(u0>>20) & 0x3FF
		d[3] = uint32(u0>>30) & 0x3FF
		d[4] = uint32(u0>>40) & 0x3FF
		d[5] = uint32(u0>>50) & 0x3FF
		d[6] = uint32(u1>>28) & 0x3FF
		d[7] = uint32(u1>>38) & 0x3FF
		d[8] = uint32(u1>>48) & 0x3FF
		d[9] = uint32(u2>>26) & 0x3FF
		d[10] = uint32(u2>>36) & 0x3FF
		d[11] = uint32(u2>>46) & 0x3FF
		d[12] = uint32(u3>>24) & 0x3FF
		d[13] = uint32(u3>>34) & 0x3FF
		d[14] = uint32(u3>>44) & 0x3FF
		d[15] = uint32(u3 >> 54)
	}
	if i < n {
		unpackBlockTail(src, wi, 10, i, n, dst)
	}
}

// unpackBlock11 unpacks 32 11-bit values per 11 uint32 words with constant shifts.
func unpackBlock11(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+11]
		wi += 11
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		u4 := uint64(s[4]) | uint64(s[5])<<32
		u5 := uint64(s[5]) | uint64(s[6])<<32
		u6 := uint64(s[6]) | uint64(s[7])<<32
		u7 := uint64(s[7]) | uint64(s[8])<<32
		u8 := uint64(s[8]) | uint64(s[9])<<32
		u9 := uint64(s[9]) | uint64(s[10])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 0x7FF
		d[1] = uint32(u0>>11) & 0x7FF
		d[2] = uint32(u0>>22) & 0x7FF
		d[3] = uint32(u0>>33) & 0x7FF
		d[4] = uint32(u0>>44) & 0x7FF
		d[5] = uint32(u1>>23) & 0x7FF
		d[6] = uint32(u1>>34) & 0x7FF
		d[7] = uint32(u1>>45) & 0x7FF
		d[8] = uint32(u2>>24) & 0x7FF
		d[9] = uint32(u2>>35) & 0x7FF
		d[10] = uint32(u2>>46) & 0x7FF
		d[11] = uint32(u3>>25) & 0x7FF
		d[12] = uint32(u3>>36) & 0x7FF
		d[13] = uint32(u3>>47) & 0x7FF
		d[14] = uint32(u4>>26) & 0x7FF
		d[15] = uint32(u4>>37) & 0x7FF
		d[16] = uint32(u4>>48) & 0x7FF
		d[17] = uint32(u5>>27) & 0x7FF
		d[18] = uint32(u5>>38) & 0x7FF
		d[19] = uint32(u5>>49) & 0x7FF
		d[20] = uint32(u6>>28) & 0x7FF
		d[21] = uint32(u6>>39) & 0x7FF
		d[22] = uint32(u6>>50) & 0x7FF
		d[23] = uint32(u7>>29) & 0x7FF
		d[24] = uint32(u7>>40) & 0x7FF
		d[25] = uint32(u7>>51) & 0x7FF
		d[26] = uint32(u8>>30) & 0x7FF
		d[27] = uint32(u8>>41) & 0x7FF
		d[28] = uint32(u8>>52) & 0x7FF
		d[29] = uint32(u9>>31) & 0x7FF
		d[30] = uint32(u9>>42) & 0x7FF
		d[31] = uint32(u9 >> 53)
	}
	if i < n {
		unpackBlockTail(src, wi, 11, i, n, dst)
	}
}

// unpackBlock12 unpacks 8 12-bit values per 3 uint32 words with constant shifts.
func unpackBlock12(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+8 <= n; i += 8 {
		s := src[wi : wi+3]
		wi += 3
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		d := dst[i : i+8]
		d[0] = uint32(u0) & 0xFFF
		d[1] = uint32(u0>>12) & 0xFFF
		d[2] = uint32(u0>>24) & 0xFFF
		d[3] = uint32(u0>>36) & 0xFFF
		d[4] = uint32(u0>>48) & 0xFFF
		d[5] = uint32(u1>>28) & 0xFFF
		d[6] = uint32(u1>>40) & 0xFFF
		d[7] = uint32(u1 >> 52)
	}
	if i < n {
		unpackBlockTail(src, wi, 12, i, n, dst)
	}
}

// unpackBlock13 unpacks 32 13-bit values per 13 uint32 words with constant shifts.
func unpackBlock13(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+13]
		wi += 13
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		u4 := uint64(s[4]) | uint64(s[5])<<32
		u5 := uint64(s[5]) | uint64(s[6])<<32
		u6 := uint64(s[6]) | uint64(s[7])<<32
		u7 := uint64(s[7]) | uint64(s[8])<<32
		u8 := uint64(s[8]) | uint64(s[9])<<32
		u9 := uint64(s[9]) | uint64(s[10])<<32
		u10 := uint64(s[10]) | uint64(s[11])<<32
		u11 := uint64(s[11]) | uint64(s[12])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 0x1FFF
		d[1] = uint32(u0>>13) & 0x1FFF
		d[2] = uint32(u0>>26) & 0x1FFF
		d[3] = uint32(u0>>39) & 0x1FFF
		d[4] = uint32(u1>>20) & 0x1FFF
		d[5] = uint32(u1>>33) & 0x1FFF
		d[6] = uint32(u1>>46) & 0x1FFF
		d[7] = uint32(u2>>27) & 0x1FFF
		d[8] = uint32(u2>>40) & 0x1FFF
		d[9] = uint32(u3>>21) & 0x1FFF
		d[10] = uint32(u3>>34) & 0x1FFF
		d[11] = uint32(u3>>47) & 0x1FFF
		d[12] = uint32(u4>>28) & 0x1FFF
		d[13] = uint32(u4>>41) & 0x1FFF
		d[14] = uint32(u5>>22) & 0x1FFF
		d[15] = uint32(u5>>35) & 0x1FFF
		d[16] = uint32(u5>>48) & 0x1FFF
		d[17] = uint32(u6>>29) & 0x1FFF
		d[18] = uint32(u6>>42) & 0x1FFF
		d[19] = uint32(u7>>23) & 0x1FFF
		d[20] = uint32(u7>>36) & 0x1FFF
		d[21] = uint32(u7>>49) & 0x1FFF
		d[22] = uint32(u8>>30) & 0x1FFF
		d[23] = uint32(u8>>43) & 0x1FFF
		d[24] = uint32(u9>>24) & 0x1FFF
		d[25] = uint32(u9>>37) & 0x1FFF
		d[26] = uint32(u9>>50) & 0x1FFF
		d[27] = uint32(u10>>31) & 0x1FFF
		d[28] = uint32(u10>>44) & 0x1FFF
		d[29] = uint32(u11>>25) & 0x1FFF
		d[30] = uint32(u11>>38) & 0x1FFF
		d[31] = uint32(u11 >> 51)
	}
	if i < n {
		unpackBlockTail(src, wi, 13, i, n, dst)
	}
}

// unpackBlock14 unpacks 16 14-bit values per 7 uint32 words with constant shifts.
func unpackBlock14(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+16 <= n; i += 16 {
		s := src[wi : wi+7]
		wi += 7
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		u4 := uint64(s[4]) | uint64(s[5])<<32
		u5 := uint64(s[5]) | uint64(s[6])<<32
		d := dst[i : i+16]
		d[0] = uint32(u0) & 0x3FFF
		d[1] = uint32(u0>>14) & 0x3FFF
		d[2] = uint32(u0>>28) & 0x3FFF
		d[3] = uint32(u0>>42) & 0x3FFF
		d[4] = uint32(u1>>24) & 0x3FFF
		d[5] = uint32(u1>>38) & 0x3FFF
		d[6] = uint32(u2>>20) & 0x3FFF
		d[7] = uint32(u2>>34) & 0x3FFF
		d[8] = uint32(u2>>48) & 0x3FFF
		d[9] = uint32(u3>>30) & 0x3FFF
		d[10] = uint32(u3>>44) & 0x3FFF
		d[11] = uint32(u4>>26) & 0x3FFF
		d[12] = uint32(u4>>40) & 0x3FFF
		d[13] = uint32(u5>>22) & 0x3FFF
		d[14] = uint32(u5>>36) & 0x3FFF
		d[15] = uint32(u5 >> 50)
	}
	if i < n {
		unpackBlockTail(src, wi, 14, i, n, dst)
	}
}

// unpackBlock15 unpacks 32 15-bit values per 15 uint32 words with constant shifts.
func unpackBlock15(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+32 <= n; i += 32 {
		s := src[wi : wi+15]
		wi += 15
		u0 := uint64(s[0]) | uint64(s[1])<<32
		u1 := uint64(s[1]) | uint64(s[2])<<32
		u2 := uint64(s[2]) | uint64(s[3])<<32
		u3 := uint64(s[3]) | uint64(s[4])<<32
		u4 := uint64(s[4]) | uint64(s[5])<<32
		u5 := uint64(s[5]) | uint64(s[6])<<32
		u6 := uint64(s[6]) | uint64(s[7])<<32
		u7 := uint64(s[7]) | uint64(s[8])<<32
		u8 := uint64(s[8]) | uint64(s[9])<<32
		u9 := uint64(s[9]) | uint64(s[10])<<32
		u10 := uint64(s[10]) | uint64(s[11])<<32
		u11 := uint64(s[11]) | uint64(s[12])<<32
		u12 := uint64(s[12]) | uint64(s[13])<<32
		u13 := uint64(s[13]) | uint64(s[14])<<32
		d := dst[i : i+32]
		d[0] = uint32(u0) & 0x7FFF
		d[1] = uint32(u0>>15) & 0x7FFF
		d[2] = uint32(u0>>30) & 0x7FFF
		d[3] = uint32(u0>>45) & 0x7FFF
		d[4] = uint32(u1>>28) & 0x7FFF
		d[5] = uint32(u1>>43) & 0x7FFF
		d[6] = uint32(u2>>26) & 0x7FFF
		d[7] = uint32(u2>>41) & 0x7FFF
		d[8] = uint32(u3>>24) & 0x7FFF
		d[9] = uint32(u3>>39) & 0x7FFF
		d[10] = uint32(u4>>22) & 0x7FFF
		d[11] = uint32(u4>>37) & 0x7FFF
		d[12] = uint32(u5>>20) & 0x7FFF
		d[13] = uint32(u5>>35) & 0x7FFF
		d[14] = uint32(u6>>18) & 0x7FFF
		d[15] = uint32(u6>>33) & 0x7FFF
		d[16] = uint32(u6>>48) & 0x7FFF
		d[17] = uint32(u7>>31) & 0x7FFF
		d[18] = uint32(u7>>46) & 0x7FFF
		d[19] = uint32(u8>>29) & 0x7FFF
		d[20] = uint32(u8>>44) & 0x7FFF
		d[21] = uint32(u9>>27) & 0x7FFF
		d[22] = uint32(u9>>42) & 0x7FFF
		d[23] = uint32(u10>>25) & 0x7FFF
		d[24] = uint32(u10>>40) & 0x7FFF
		d[25] = uint32(u11>>23) & 0x7FFF
		d[26] = uint32(u11>>38) & 0x7FFF
		d[27] = uint32(u12>>21) & 0x7FFF
		d[28] = uint32(u12>>36) & 0x7FFF
		d[29] = uint32(u13>>19) & 0x7FFF
		d[30] = uint32(u13>>34) & 0x7FFF
		d[31] = uint32(u13 >> 49)
	}
	if i < n {
		unpackBlockTail(src, wi, 15, i, n, dst)
	}
}

// unpackBlockWide17to31 unpacks widths 17..31 using branchless 64-bit word-pair
// extraction, 4x unrolled, with a bounds-safe tail for the final word.
func unpackBlockWide17to31(src []uint32, w uint8, n int, dst []uint32) {
	mask := uint32((uint64(1) << w) - 1)
	wu := int(w)
	srcLen := len(src)
	bit := 0
	i := 0
	// Fast 4x-unrolled loop while all 4 values have wi+1 < srcLen.
	for i+4 <= n && ((bit+3*wu)>>5)+1 < srcLen {
		b0 := bit
		b1 := bit + wu
		b2 := bit + 2*wu
		b3 := bit + 3*wu
		bit += 4 * wu

		w0, s0 := b0>>5, uint(b0&31)
		w1, s1 := b1>>5, uint(b1&31)
		w2, s2 := b2>>5, uint(b2&31)
		w3, s3 := b3>>5, uint(b3&31)

		v0 := uint32((uint64(src[w0])|uint64(src[w0+1])<<32)>>s0) & mask
		v1 := uint32((uint64(src[w1])|uint64(src[w1+1])<<32)>>s1) & mask
		v2 := uint32((uint64(src[w2])|uint64(src[w2+1])<<32)>>s2) & mask
		v3 := uint32((uint64(src[w3])|uint64(src[w3+1])<<32)>>s3) & mask

		d := dst[i : i+4]
		d[0], d[1], d[2], d[3] = v0, v1, v2, v3
		i += 4
	}
	for ; i < n; i++ {
		wi := bit >> 5
		sh := uint(bit & 31)
		bit += wu
		u := uint64(src[wi])
		if wi+1 < srcLen {
			u |= uint64(src[wi+1]) << 32
		}
		dst[i] = uint32(u>>sh) & mask
	}
}

// unpackBlockPlus1 decodes n w-bit unsigned integers from words[off:] into
// dst[:n] and adds 1 to each value (used for tf-1 frequency streams where w==0
// represents all-1s).
func unpackBlockPlus1(words []uint32, off uint32, w uint8, n int, dst []uint32) {
	if n == 0 {
		return
	}
	if w == 0 {
		fillOnesU32(dst[:n])
		return
	}
	unpackBlock(words, off, w, n, dst)
	addOneU32(dst[:n])
}

func fillOnesU32(dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = 1
		dst[i+1] = 1
		dst[i+2] = 1
		dst[i+3] = 1
	}
	for ; i < n; i++ {
		dst[i] = 1
	}
}

func fillOnesF64(dst []float64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = 1
		dst[i+1] = 1
		dst[i+2] = 1
		dst[i+3] = 1
	}
	for ; i < n; i++ {
		dst[i] = 1
	}
}

func fillContigDocIDs(first DocID, dst []DocID) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	id := first
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = id
		dst[i+1] = id + 1
		dst[i+2] = id + 2
		dst[i+3] = id + 3
		id += 4
	}
	for ; i < n; i++ {
		dst[i] = id
		id++
	}
}

func addOneU32Scalar(dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i]++
		dst[i+1]++
		dst[i+2]++
		dst[i+3]++
	}
	for ; i < n; i++ {
		dst[i]++
	}
}

func prefixSumDocIDsScalar(first DocID, deltas []uint32, dst []DocID) {
	n := len(deltas)
	dst[0] = first
	if n == 0 {
		return
	}
	_ = dst[n]
	id := first
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := DocID(deltas[i])
		d1 := DocID(deltas[i+1])
		d2 := DocID(deltas[i+2])
		d3 := DocID(deltas[i+3])
		id += d0
		dst[i+1] = id
		id += d1
		dst[i+2] = id
		id += d2
		dst[i+3] = id
		id += d3
		dst[i+4] = id
	}
	for ; i < n; i++ {
		id += DocID(deltas[i])
		dst[i+1] = id
	}
}

// prefixSumDocIDsPlus1 computes dst[0] = first and
// dst[k] = dst[k-1] + DocID(deltas[k-1]) + 1 for k = 1..len(deltas) using a
// balanced 2-level reduction tree per 4-doc group to halve loop-carried
// dependency latency on id.
func prefixSumDocIDsPlus1(first DocID, deltas []uint32, dst []DocID) {
	n := len(deltas)
	dst[0] = first
	if n == 0 {
		return
	}
	_ = dst[n]
	id := first
	i := 0
	for ; i+4 <= n; i += 4 {
		t0 := DocID(deltas[i]) + 1
		t1 := DocID(deltas[i+1]) + 1
		t2 := DocID(deltas[i+2]) + 1
		t3 := DocID(deltas[i+3]) + 1
		s01 := t0 + t1
		s23 := t2 + t3
		d0 := id + t0
		d1 := id + s01
		d2 := d1 + t2
		d3 := d1 + s23
		dst[i+1] = d0
		dst[i+2] = d1
		dst[i+3] = d2
		dst[i+4] = d3
		id = d3
	}
	for ; i < n; i++ {
		id += DocID(deltas[i]) + 1
		dst[i+1] = id
	}
}

func u32ToF64Scalar(src []uint32, dst []float64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		dst[i] = float64(v)
	}
}

func u32ToF64Plus1Scalar(src []uint32, dst []float64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		dst[i] = float64(v) + 1
	}
}

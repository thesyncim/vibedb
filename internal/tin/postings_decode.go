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

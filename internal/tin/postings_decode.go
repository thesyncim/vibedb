package tin

// Fast width-specialized bit-unpacking and prefix-sum kernels for sealed
// 128-row posting blocks. Unpacking into a stack buffer of 128 uint32s
// (512 bytes, stays in L1 and never escapes) eliminates per-value bitReader
// struct overhead and lets SIMD kernels vectorize prefix-sum and float64
// conversion on arm64 NEON and amd64 AVX2.

// simdPostingsEnabled gates the SIMD block-decode kernels at runtime
// (true unconditionally on arm64 NEON, gated on AVX2 on amd64). Using a
// direct call behind a bool avoids function-variable indirection so stack
// unpack buffers never escape to the heap.
var simdPostingsEnabled bool

// unpackBlock decodes n w-bit unsigned integers from words[off:] into dst[:n].
// Caller guarantees 1 <= w <= 32, len(dst) >= n, and words holds at least
// (n*w+31)/32 words starting at off.
func unpackBlock(words []uint32, off uint32, w uint8, n int, dst []uint32) {
	if n == 0 {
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
	case 8:
		if simdPostingsEnabled && n >= 16 {
			unpackBlock8Wide(src, n, dst)
			return
		}
		i, wi := 0, 0
		for ; i+4 <= n; i += 4 {
			v := src[wi]
			wi++
			d := dst[i : i+4]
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
	case 16:
		if simdPostingsEnabled && n >= 8 {
			unpackBlock16Wide(src, n, dst)
			return
		}
		i, wi := 0, 0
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
	case 32:
		copy(dst[:n], src[:n])
		return
	}

	// General width (3, 5..7, 9..15, 17..31): register-only bit accumulator.
	mask := (uint64(1) << w) - 1
	wu := uint(w)
	acc := uint64(0)
	fill := uint(0)
	wi := 0
	for i := 0; i < n; i++ {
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

func u32ToF64Scalar(src []uint32, dst []float64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		dst[i] = float64(v)
	}
}

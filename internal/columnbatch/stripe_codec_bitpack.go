package columnbatch

import "encoding/binary"

// packedByteLen returns the exact byte length to pack count values of bitWidth bits.
func packedByteLen(count, bitWidth int) int {
	if count == 0 || bitWidth == 0 {
		return 0
	}
	return (count*bitWidth + 7) >> 3
}

func packFORInt64(dst []byte, col *Column, vals []int64, firstVal, base int64, bw int) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	hasNulls := col.hasNulls
	prev := firstVal
	if bw == 64 {
		for i, v := range vals {
			if hasNulls && col.IsNull(i) {
				v = prev
			} else {
				prev = v
			}
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v)-uint64(base))
		}
		return dst
	}
	need := packedByteLen(n, bw)
	var out []byte
	dst, out = extendUninit(dst, need)
	baseU := uint64(base)
	if !hasNulls {
		switch bw {
		case 1:
			fullBytes := n >> 3
			for bi := 0; bi < fullBytes; bi++ {
				w := vals[bi<<3 : (bi<<3)+8 : (bi<<3)+8]
				out[bi] = byte(((uint64(w[0]) - baseU) & 1) | (((uint64(w[1]) - baseU) & 1) << 1) |
					(((uint64(w[2]) - baseU) & 1) << 2) | (((uint64(w[3]) - baseU) & 1) << 3) |
					(((uint64(w[4]) - baseU) & 1) << 4) | (((uint64(w[5]) - baseU) & 1) << 5) |
					(((uint64(w[6]) - baseU) & 1) << 6) | (((uint64(w[7]) - baseU) & 1) << 7))
			}
			if rem := n & 7; rem != 0 {
				var b byte
				baseIdx := fullBytes << 3
				for k := 0; k < rem; k++ {
					b |= byte(((uint64(vals[baseIdx+k]) - baseU) & 1) << uint(k))
				}
				out[fullBytes] = b
			}
			return dst
		case 2:
			fullBytes := n >> 2
			for bi := 0; bi < fullBytes; bi++ {
				w := vals[bi<<2 : (bi<<2)+4 : (bi<<2)+4]
				out[bi] = byte(((uint64(w[0]) - baseU) & 3) | (((uint64(w[1]) - baseU) & 3) << 2) |
					(((uint64(w[2]) - baseU) & 3) << 4) | (((uint64(w[3]) - baseU) & 3) << 6))
			}
			if rem := n & 3; rem != 0 {
				var b byte
				baseIdx := fullBytes << 2
				for k := 0; k < rem; k++ {
					b |= byte(((uint64(vals[baseIdx+k]) - baseU) & 3) << uint(k*2))
				}
				out[fullBytes] = b
			}
			return dst
		case 4:
			fullBytes := n >> 1
			for bi := 0; bi < fullBytes; bi++ {
				j := bi << 1
				out[bi] = byte(((uint64(vals[j]) - baseU) & 0x0f) | (((uint64(vals[j+1]) - baseU) & 0x0f) << 4))
			}
			if n&1 != 0 {
				out[fullBytes] = byte((uint64(vals[n-1]) - baseU) & 0x0f)
			}
			return dst
		case 8:
			_ = out[n-1]
			for i, v := range vals {
				out[i] = byte(uint64(v) - baseU)
			}
			return dst
		case 16:
			_ = out[n*2-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(uint64(v)-baseU))
			}
			return dst
		case 32:
			_ = out[n*4-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(uint64(v)-baseU))
			}
			return dst
		}
		var acc uint64
		var accBits uint
		pos := 0
		ubw := uint(bw)
		for _, v := range vals {
			u := uint64(v) - baseU
			acc |= u << accBits
			accBits += ubw
			if accBits >= 64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
				pos += 8
				accBits -= 64
				if accBits > 0 {
					acc = u >> (ubw - accBits)
				} else {
					acc = 0
				}
			}
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
		if accBits > 0 {
			out[pos] = byte(acc)
		}
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	nulls := col.Nulls
	for i, v := range vals {
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			v = prev
		} else {
			prev = v
		}
		u := uint64(v) - baseU
		acc |= u << accBits
		accBits += ubw
		if accBits >= 64 {
			binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
			pos += 8
			accBits -= 64
			if accBits > 0 {
				acc = u >> (ubw - accBits)
			} else {
				acc = 0
			}
		}
	}
	for accBits >= 8 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func packDeltaInt64(dst []byte, col *Column, vals []int64, firstVal, minDelta int64, bw int) []byte {
	if bw == 0 || len(vals) <= 1 {
		return dst
	}
	hasNulls := col.hasNulls
	prev := vals[0]
	if hasNulls && col.IsNull(0) {
		prev = firstVal
	}
	if bw == 64 {
		for i := 1; i < len(vals); i++ {
			v := vals[i]
			if hasNulls && col.IsNull(i) {
				v = prev
			}
			d := uint64(v) - uint64(prev)
			prev = v
			dst = binary.LittleEndian.AppendUint64(dst, d-uint64(minDelta))
		}
		return dst
	}
	tail := vals[1:]
	m := len(tail)
	need := packedByteLen(m, bw)
	var out []byte
	dst, out = extendUninit(dst, need)
	minU := uint64(minDelta)
	if !hasNulls {
		prevU := uint64(vals[0])
		switch bw {
		case 8:
			_ = out[m-1]
			for i, v := range tail {
				cur := uint64(v)
				out[i] = byte(cur - prevU - minU)
				prevU = cur
			}
			return dst
		case 16:
			_ = out[m*2-1]
			for i, v := range tail {
				cur := uint64(v)
				binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(cur-prevU-minU))
				prevU = cur
			}
			return dst
		case 32:
			_ = out[m*4-1]
			for i, v := range tail {
				cur := uint64(v)
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(cur-prevU-minU))
				prevU = cur
			}
			return dst
		}
		var acc uint64
		var accBits uint
		pos := 0
		ubw := uint(bw)
		for _, v := range tail {
			cur := uint64(v)
			u := cur - prevU - minU
			prevU = cur
			acc |= u << accBits
			accBits += ubw
			if accBits >= 64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
				pos += 8
				accBits -= 64
				if accBits > 0 {
					acc = u >> (ubw - accBits)
				} else {
					acc = 0
				}
			}
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
		if accBits > 0 {
			out[pos] = byte(acc)
		}
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	nulls := col.Nulls
	for i := 1; i < len(vals); i++ {
		v := vals[i]
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			v = prev
		}
		d := uint64(v) - uint64(prev)
		prev = v
		u := d - minU
		acc |= u << accBits
		accBits += ubw
		if accBits >= 64 {
			binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
			pos += 8
			accBits -= 64
			if accBits > 0 {
				acc = u >> (ubw - accBits)
			} else {
				acc = 0
			}
		}
	}
	for accBits >= 8 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func packUint32(dst []byte, vals []uint32, bw int) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	need := packedByteLen(n, bw)
	var out []byte
	dst, out = extendUninit(dst, need)
	switch bw {
	case 1:
		fullBytes := n >> 3
		for bi := 0; bi < fullBytes; bi++ {
			v := vals[bi<<3 : (bi<<3)+8]
			out[bi] = byte((v[0] & 1) | ((v[1] & 1) << 1) | ((v[2] & 1) << 2) | ((v[3] & 1) << 3) |
				((v[4] & 1) << 4) | ((v[5] & 1) << 5) | ((v[6] & 1) << 6) | ((v[7] & 1) << 7))
		}
		if rem := n & 7; rem != 0 {
			var b byte
			base := fullBytes << 3
			for k := 0; k < rem; k++ {
				b |= byte((vals[base+k] & 1) << uint(k))
			}
			out[fullBytes] = b
		}
		return dst
	case 2:
		fullBytes := n >> 2
		for bi := 0; bi < fullBytes; bi++ {
			v := vals[bi<<2 : (bi<<2)+4]
			out[bi] = byte((v[0] & 3) | ((v[1] & 3) << 2) | ((v[2] & 3) << 4) | ((v[3] & 3) << 6))
		}
		if rem := n & 3; rem != 0 {
			var b byte
			base := fullBytes << 2
			for k := 0; k < rem; k++ {
				b |= byte((vals[base+k] & 3) << uint(k*2))
			}
			out[fullBytes] = b
		}
		return dst
	case 4:
		fullBytes := n >> 1
		for bi := 0; bi < fullBytes; bi++ {
			j := bi << 1
			out[bi] = byte((vals[j] & 0x0f) | ((vals[j+1] & 0x0f) << 4))
		}
		if n&1 != 0 {
			out[fullBytes] = byte(vals[n-1] & 0x0f)
		}
		return dst
	case 8:
		_ = out[n-1]
		for i, v := range vals {
			out[i] = byte(v)
		}
		return dst
	case 16:
		_ = out[n*2-1]
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(v))
		}
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	for _, v := range vals {
		u := uint64(v)
		acc |= u << accBits
		accBits += ubw
		if accBits >= 64 {
			binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
			pos += 8
			accBits -= 64
			if accBits > 0 {
				acc = u >> (ubw - accBits)
			} else {
				acc = 0
			}
		}
	}
	for accBits >= 8 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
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
		i := 0
		if n >= 32 {
			groups := n >> 5
			_ = packed[groups*4-1]
			_ = dst[groups*32-1]
			for g := 0; g < groups; g++ {
				w := uint64(binary.LittleEndian.Uint32(packed[g*4 : g*4+4]))
				d := dst[g*32 : g*32+32 : g*32+32]
				for k := range 8 {
					s := k * 4
					b := w >> uint(s)
					d[s] = int64(baseU + (b & 1))
					d[s+1] = int64(baseU + ((b >> 1) & 1))
					d[s+2] = int64(baseU + ((b >> 2) & 1))
					d[s+3] = int64(baseU + ((b >> 3) & 1))
				}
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
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 3
				b0 := b & 1
				b1 := (b >> 1) & 1
				b2 := (b >> 2) & 1
				b3 := (b >> 3) & 1
				b4 := (b >> 4) & 1
				b5 := (b >> 5) & 1
				b6 := (b >> 6) & 1
				b7 := b >> 7
				p01 := b0 + b1
				p23 := b2 + b3
				p45 := b4 + b5
				p67 := b6 + b7
				p03 := p01 + p23
				p05 := p03 + p45
				p07 := p05 + p67
				d := out[j : j+8 : j+8]
				d[0] = int64(prev + step + b0)
				d[1] = int64(prev + step2 + p01)
				d[2] = int64(prev + step3 + p01 + b2)
				d[3] = int64(prev + step4 + p03)
				d[4] = int64(prev + step5 + p03 + b4)
				d[5] = int64(prev + step6 + p05)
				d[6] = int64(prev + step7 + p05 + b6)
				prev += step8 + p07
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
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 2
				s0 := b & 3
				s1 := (b >> 2) & 3
				s2 := (b >> 4) & 3
				s3 := b >> 6
				p01 := s0 + s1
				p23 := s2 + s3
				d := out[j : j+4 : j+4]
				d[0] = int64(prev + step + s0)
				d[1] = int64(prev + step2 + p01)
				d[2] = int64(prev + step3 + p01 + s2)
				prev += step4 + p01 + p23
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
				for k := range 8 {
					s := k * 4
					b := w >> uint(s)
					d[s] = b & 1
					d[s+1] = (b >> 1) & 1
					d[s+2] = (b >> 2) & 1
					d[s+3] = (b >> 3) & 1
				}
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

package columnbatch

import (
	"encoding/binary"
)

// packedByteLen returns the exact byte length to pack count values of bitWidth bits.
func packedByteLen(count, bitWidth int) int {
	if count == 0 || bitWidth == 0 {
		return 0
	}
	return (count*bitWidth + 7) >> 3
}

func (col *Column) packFORInt64(dst []byte, vals []int64, firstVal, base int64, bw int) []byte {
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

func (col *Column) packDeltaInt64(dst []byte, vals []int64, firstVal, minDelta int64, bw int) []byte {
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

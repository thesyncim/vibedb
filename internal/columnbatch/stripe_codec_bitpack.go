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

type bitPacker struct {
	out     []byte
	acc     uint64
	accBits uint
	pos     int
	ubw     uint
}

func (p *bitPacker) push(u uint64) {
	p.acc |= u << p.accBits
	p.accBits += p.ubw
	if p.accBits >= 64 {
		binary.LittleEndian.PutUint64(p.out[p.pos:p.pos+8], p.acc)
		p.pos += 8
		p.accBits -= 64
		if p.accBits > 0 {
			p.acc = u >> (p.ubw - p.accBits)
		} else {
			p.acc = 0
		}
	}
}

func (p *bitPacker) flush() {
	for p.accBits >= 8 {
		p.out[p.pos] = byte(p.acc)
		p.pos++
		p.acc >>= 8
		p.accBits -= 8
	}
	if p.accBits > 0 {
		p.out[p.pos] = byte(p.acc)
	}
}

func packByteWidths[T int64 | uint32](out []byte, vals []T, baseU uint64, bw int) bool {
	n := len(vals)
	switch bw {
	case 1:
		fullBytes := n >> 3
		for bi := range fullBytes {
			w := vals[bi<<3 : (bi<<3)+8 : (bi<<3)+8]
			var b byte
			for k := range 8 {
				b |= byte(((uint64(w[k]) - baseU) & 1) << uint(k))
			}
			out[bi] = b
		}
		if rem := n & 7; rem != 0 {
			var b byte
			for k := range rem {
				b |= byte(((uint64(vals[(fullBytes<<3)+k]) - baseU) & 1) << uint(k))
			}
			out[fullBytes] = b
		}
		return true
	case 2:
		fullBytes := n >> 2
		for bi := range fullBytes {
			w := vals[bi<<2 : (bi<<2)+4 : (bi<<2)+4]
			out[bi] = byte(((uint64(w[0]) - baseU) & 3) | (((uint64(w[1]) - baseU) & 3) << 2) |
				(((uint64(w[2]) - baseU) & 3) << 4) | (((uint64(w[3]) - baseU) & 3) << 6))
		}
		if rem := n & 3; rem != 0 {
			var b byte
			for k := range rem {
				b |= byte(((uint64(vals[(fullBytes<<2)+k]) - baseU) & 3) << uint(k*2))
			}
			out[fullBytes] = b
		}
		return true
	case 4:
		fullBytes := n >> 1
		for bi := range fullBytes {
			j := bi << 1
			out[bi] = byte(((uint64(vals[j]) - baseU) & 0x0f) | (((uint64(vals[j+1]) - baseU) & 0x0f) << 4))
		}
		if n&1 != 0 {
			out[fullBytes] = byte((uint64(vals[n-1]) - baseU) & 0x0f)
		}
		return true
	case 8:
		_ = out[n-1]
		for i, v := range vals {
			out[i] = byte(uint64(v) - baseU)
		}
		return true
	case 16:
		_ = out[n*2-1]
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(uint64(v)-baseU))
		}
		return true
	case 32:
		_ = out[n*4-1]
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(uint64(v)-baseU))
		}
		return true
	default:
		return false
	}
}

func (col *Column) packFORInt64(dst []byte, vals []int64, firstVal, base int64, bw int) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	hasNulls := col.hasNulls
	prev := firstVal
	baseU := uint64(base)
	if bw == 64 {
		for i, v := range vals {
			if hasNulls && col.IsNull(i) {
				v = prev
			} else {
				prev = v
			}
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v)-baseU)
		}
		return dst
	}
	var out []byte
	dst, out = extendUninit(dst, packedByteLen(n, bw))
	if !hasNulls && packByteWidths(out, vals, baseU, bw) {
		return dst
	}
	p := bitPacker{out: out, ubw: uint(bw)}
	nulls := col.Nulls
	for i, v := range vals {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			v = prev
		} else {
			prev = v
		}
		p.push(uint64(v) - baseU)
	}
	p.flush()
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
	minU := uint64(minDelta)
	if bw == 64 {
		for i := 1; i < len(vals); i++ {
			v := vals[i]
			if hasNulls && col.IsNull(i) {
				v = prev
			}
			d := uint64(v) - uint64(prev)
			prev = v
			dst = binary.LittleEndian.AppendUint64(dst, d-minU)
		}
		return dst
	}
	tail := vals[1:]
	m := len(tail)
	var out []byte
	dst, out = extendUninit(dst, packedByteLen(m, bw))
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
	}
	p := bitPacker{out: out, ubw: uint(bw)}
	nulls := col.Nulls
	for i := 1; i < len(vals); i++ {
		v := vals[i]
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			v = prev
		}
		d := uint64(v) - uint64(prev)
		prev = v
		p.push(d - minU)
	}
	p.flush()
	return dst
}

func packUint32(dst []byte, vals []uint32, bw int) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	var out []byte
	dst, out = extendUninit(dst, packedByteLen(n, bw))
	if packByteWidths(out, vals, 0, bw) {
		return dst
	}
	p := bitPacker{out: out, ubw: uint(bw)}
	for _, v := range vals {
		p.push(uint64(v))
	}
	p.flush()
	return dst
}

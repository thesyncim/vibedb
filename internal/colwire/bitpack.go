package colwire

import (
	"encoding/binary"
	"math/bits"
)

// packedLen is the byte length of n values packed at w bits each.
func packedLen(n int, w uint) int {
	return int((uint64(n)*uint64(w) + 7) >> 3)
}

// appendPacked appends uint64(v)-uint64(base) for each v at w bits each, LSB
// first, into exactly packedLen(len(vals), w) bytes. Every value must fit.
func appendPacked(dst []byte, vals []int64, base int64, w uint) []byte {
	if w == 0 || len(vals) == 0 {
		return dst
	}
	at := len(dst)
	dst, out := growOut(dst, packedLen(len(vals), w))
	b := uint64(base)
	switch w {
	case 8:
		for i, v := range vals {
			out[i] = byte(uint64(v) - b)
		}
		return dst[:at+len(vals)]
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[2*i:], uint16(uint64(v)-b))
		}
		return dst[:at+2*len(vals)]
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[4*i:], uint32(uint64(v)-b))
		}
		return dst[:at+4*len(vals)]
	case 64:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(out[8*i:], uint64(v)-b)
		}
		return dst[:at+8*len(vals)]
	}
	// Accumulate into a register word; flush whole words into the
	// pre-grown output (8 bytes of slack let the tail flush be one store).
	var acc uint64
	var nb uint
	o := 0
	for _, v := range vals {
		u := uint64(v) - b
		acc |= u << nb
		nb += w
		if nb >= 64 {
			binary.LittleEndian.PutUint64(out[o:], acc)
			o += 8
			nb -= 64
			acc = u >> (w - nb) // nb < w; shift by w is 0 for nb == 0
			if nb == 0 {
				acc = 0
			}
		}
	}
	binary.LittleEndian.PutUint64(out[o:], acc)
	return dst[:at+packedLen(len(vals), w)]
}

// growOut makes room in dst for n more bytes plus 8 bytes of slack and
// returns dst (length unchanged) and the writable region after it.
func growOut(dst []byte, n int) ([]byte, []byte) {
	at := len(dst)
	if cap(dst)-at < n+8 {
		dst = append(dst[:cap(dst)], make([]byte, n+8+cap(dst)/4)...)[:at]
	}
	return dst, dst[at : at+n+8 : at+n+8]
}

// unpack decodes len(dst) values of w bits from src, adding base. The caller
// guarantees len(src) == packedLen(len(dst), w).
func unpack(dst []int64, src []byte, w uint, base int64) {
	n := len(dst)
	b := uint64(base)
	switch w {
	case 0:
		for i := range dst {
			dst[i] = base
		}
		return
	case 64:
		src = src[:n*8]
		for i := range dst {
			dst[i] = int64(binary.LittleEndian.Uint64(src[i*8:]) + b)
		}
		return
	case 8:
		src = src[:n]
		for i := range dst {
			dst[i] = int64(uint64(src[i]) + b)
		}
		return
	case 16:
		src = src[:n*2]
		for i := range dst {
			dst[i] = int64(uint64(binary.LittleEndian.Uint16(src[i*2:])) + b)
		}
		return
	case 32:
		src = src[:n*4]
		for i := range dst {
			dst[i] = int64(uint64(binary.LittleEndian.Uint32(src[i*4:])) + b)
		}
		return
	}
	mask := uint64(1)<<w - 1
	i := 0
	bit := uint(0)
	if w <= 56 && len(src) >= 8 {
		// Fast path: one unaligned 64-bit load per value while 8 bytes
		// remain; unrolled by four.
		last := uint(len(src)-8) << 3 // the last bit offset with a full load
		for ; i+4 <= n && bit+3*w <= last; i += 4 {
			d := dst[i : i+4 : i+4]
			b0, b1, b2, b3 := bit, bit+w, bit+2*w, bit+3*w
			d[0] = int64(binary.LittleEndian.Uint64(src[b0>>3:])>>(b0&7)&mask + b)
			d[1] = int64(binary.LittleEndian.Uint64(src[b1>>3:])>>(b1&7)&mask + b)
			d[2] = int64(binary.LittleEndian.Uint64(src[b2>>3:])>>(b2&7)&mask + b)
			d[3] = int64(binary.LittleEndian.Uint64(src[b3>>3:])>>(b3&7)&mask + b)
			bit += 4 * w
		}
	}
	for ; i < n; i++ {
		dst[i] = int64(extractBits(src, bit, w) + b)
		bit += w
	}
}

// extractBits reads w (1..63) bits at bit offset off, byte by byte, never
// reading past src.
func extractBits(src []byte, off, w uint) uint64 {
	var v uint64
	got := uint(0)
	p := off >> 3
	sh := off & 7
	for got < w {
		x := uint64(src[p]) >> sh
		v |= x << got
		got += 8 - sh
		sh = 0
		p++
	}
	return v & (uint64(1)<<w - 1)
}

func bitWidth(u uint64) uint { return uint(bits.Len64(u)) }

// bitmapLen is the byte length of an n-bit bitmap.
func bitmapLen(n int) int { return (n + 7) >> 3 }

func bitGet(bm []byte, i int) bool { return bm[i>>3]>>(uint(i)&7)&1 != 0 }

// popcountBytes counts set bits in bm.
func popcountBytes(bm []byte) int {
	c := 0
	for len(bm) >= 8 {
		c += bits.OnesCount64(binary.LittleEndian.Uint64(bm))
		bm = bm[8:]
	}
	for _, x := range bm {
		c += bits.OnesCount8(x)
	}
	return c
}

func uvarintLen(x uint64) int {
	return (bits.Len64(x|1) + 6) / 7
}

func zigzag(v int64) uint64   { return uint64(v<<1) ^ uint64(v>>63) }
func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

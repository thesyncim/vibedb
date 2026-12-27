package storeio

import (
	"encoding/binary"
	"slices"
)

const (
	fsstHashBits = 10
	fsstHashSize = 1 << fsstHashBits
	fsstHashMask = fsstHashSize - 1
)

type fsstTable struct {
	vals  [fsstMaxSymbols]uint64
	masks [fsstMaxSymbols]uint64
	lens  [fsstMaxSymbols]uint8
	count int

	// Fast lookup tables:
	//   short1[b] = code for 1-byte symbol {b}, or 255 if none.
	//   short2[uint16] = code for 2-byte symbol {b0,b1}, or 255 if none.
	//   hash3/hash4/hash5 = length-exact chains for 3-, 4-, 5-byte symbols.
	//   hash6 = length-descending chain for 6..8-byte symbols (keyed on first 6 B).
	// Length stratification eliminates long collision chains from shared 3-byte
	// prefixes across symbols of different lengths.
	short1 [256]uint8
	short2 [65536]uint8
	hash3  [fsstHashSize]uint8
	hash4  [fsstHashSize]uint8
	hash5  [fsstHashSize]uint8
	hash6  [fsstHashSize]uint8
	// Per-bucket chain (descending length for hash6; newest first otherwise).
	next [fsstMaxSymbols]uint8
	// Bitmask of available symbol lengths starting with byte b (bit l-1 set).
	lenMask [256]uint8
	// Track written slots so reset clears only <= 255 entries per table.
	short2Used [fsstMaxSymbols]uint16
	hash3Used  [fsstMaxSymbols]uint16
	hash4Used  [fsstMaxSymbols]uint16
	hash5Used  [fsstMaxSymbols]uint16
	hash6Used  [fsstMaxSymbols]uint16
	short2Len  int
	hash3Len   int
	hash4Len   int
	hash5Len   int
	hash6Len   int
	tablesInit bool
}

var fsstMasks = [9]uint64{
	0,
	0x00000000000000FF,
	0x000000000000FFFF,
	0x0000000000FFFFFF,
	0x00000000FFFFFFFF,
	0x000000FFFFFFFFFF,
	0x0000FFFFFFFFFFFF,
	0x00FFFFFFFFFFFFFF,
	0xFFFFFFFFFFFFFFFF,
}

var fsstAllEscape [65536]uint8

func init() {
	for i := range fsstAllEscape {
		fsstAllEscape[i] = fsstEscapeCode
	}
}

func (t *fsstTable) reset() {
	t.count = 0
	copy(t.short1[:], fsstAllEscape[:len(t.short1)])
	if !t.tablesInit {
		copy(t.short2[:], fsstAllEscape[:])
		copy(t.hash3[:], fsstAllEscape[:len(t.hash3)])
		copy(t.hash4[:], fsstAllEscape[:len(t.hash4)])
		copy(t.hash5[:], fsstAllEscape[:len(t.hash5)])
		copy(t.hash6[:], fsstAllEscape[:len(t.hash6)])
		t.tablesInit = true
	} else {
		for i := range t.short2Len {
			t.short2[t.short2Used[i]] = fsstEscapeCode
		}
		for i := range t.hash3Len {
			t.hash3[t.hash3Used[i]] = fsstEscapeCode
		}
		for i := range t.hash4Len {
			t.hash4[t.hash4Used[i]] = fsstEscapeCode
		}
		for i := range t.hash5Len {
			t.hash5[t.hash5Used[i]] = fsstEscapeCode
		}
		for i := range t.hash6Len {
			t.hash6[t.hash6Used[i]] = fsstEscapeCode
		}
	}
	t.short2Len = 0
	t.hash3Len = 0
	t.hash4Len = 0
	t.hash5Len = 0
	t.hash6Len = 0
	clear(t.lenMask[:])
}

func fsstHash3(v uint64) uint32 {
	k := uint32(v & 0xFFFFFF)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstHash4(v uint64) uint32 {
	k := uint32(v)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstHash5(v uint64) uint32 {
	k := uint32(v) ^ ((uint32(v>>32) & 0xFF) * 0x85EBCA6B)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstHash6(v uint64) uint32 {
	k := uint32(v) ^ ((uint32(v>>32) & 0xFFFF) * 0x85EBCA6B)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstMask(l uint8) uint64 {
	return fsstMasks[l]
}

func (t *fsstTable) add(sym fsstSymbol) bool {
	if t.count >= fsstMaxSymbols || sym.len == 0 || sym.len > fsstMaxSymLen {
		return false
	}
	mask := fsstMasks[sym.len]
	v := sym.val & mask
	code := uint8(t.count)
	t.vals[code] = v
	t.masks[code] = mask
	t.lens[code] = sym.len
	t.next[code] = fsstEscapeCode
	first := byte(v)
	t.lenMask[first] |= 1 << (sym.len - 1)
	switch sym.len {
	case 1:
		t.short1[first] = code
	case 2:
		idx := uint16(v)
		if t.short2[idx] == fsstEscapeCode && t.short2Len < len(t.short2Used) {
			t.short2Used[t.short2Len] = idx
			t.short2Len++
		}
		t.short2[idx] = code
	case 3:
		h := fsstHash3(v)
		head := t.hash3[h]
		if head == fsstEscapeCode && t.hash3Len < len(t.hash3Used) {
			t.hash3Used[t.hash3Len] = uint16(h)
			t.hash3Len++
		}
		t.next[code] = head
		t.hash3[h] = code
	case 4:
		h := fsstHash4(v)
		head := t.hash4[h]
		if head == fsstEscapeCode && t.hash4Len < len(t.hash4Used) {
			t.hash4Used[t.hash4Len] = uint16(h)
			t.hash4Len++
		}
		t.next[code] = head
		t.hash4[h] = code
	case 5:
		h := fsstHash5(v)
		head := t.hash5[h]
		if head == fsstEscapeCode && t.hash5Len < len(t.hash5Used) {
			t.hash5Used[t.hash5Len] = uint16(h)
			t.hash5Len++
		}
		t.next[code] = head
		t.hash5[h] = code
	default:
		// Keep 6..8-byte bucket chains sorted descending by length (ties: newest first)
		// so findLongest returns on the very first match with bit-identical output.
		h := fsstHash6(v)
		head := t.hash6[h]
		if head == fsstEscapeCode && t.hash6Len < len(t.hash6Used) {
			t.hash6Used[t.hash6Len] = uint16(h)
			t.hash6Len++
		}
		if head == fsstEscapeCode || sym.len >= t.lens[head] {
			t.next[code] = head
			t.hash6[h] = code
		} else {
			prev := head
			cur := t.next[prev]
			for cur != fsstEscapeCode && t.lens[cur] > sym.len {
				prev = cur
				cur = t.next[cur]
			}
			t.next[code] = cur
			t.next[prev] = code
		}
	}
	t.count++
	return true
}

func loadUpTo8(src []byte) uint64 {
	if len(src) >= 8 {
		return binary.LittleEndian.Uint64(src)
	}
	var v uint64
	for i, b := range src {
		v |= uint64(b) << (i * 8)
	}
	return v
}

// findLongest returns (code, len). If code == fsstEscapeCode, emit literal src[0].
func (t *fsstTable) findLongest(src []byte) (uint8, int) {
	rem := len(src)
	first := src[0]
	lm := t.lenMask[first]
	if lm == 0 {
		return fsstEscapeCode, 1
	}
	if lm >= 0x04 && rem >= 3 {
		var word uint64
		if rem >= 8 {
			word = binary.LittleEndian.Uint64(src)
		} else {
			word = loadUpTo8(src)
		}
		if lm >= 0x20 && rem >= 6 {
			h := fsstHash6(word)
			for c := t.hash6[h]; c != fsstEscapeCode; c = t.next[c] {
				l := int(t.lens[c])
				if l > rem {
					continue
				}
				if (word & t.masks[c]) == t.vals[c] {
					return c, l
				}
			}
		}
		if lm&0x10 != 0 && rem >= 5 {
			w5 := word & 0xFFFFFFFFFF
			for c := t.hash5[fsstHash5(word)]; c != fsstEscapeCode; c = t.next[c] {
				if t.vals[c] == w5 {
					return c, 5
				}
			}
		}
		if lm&0x08 != 0 && rem >= 4 {
			w4 := uint32(word)
			for c := t.hash4[fsstHash4(word)]; c != fsstEscapeCode; c = t.next[c] {
				if uint32(t.vals[c]) == w4 {
					return c, 4
				}
			}
		}
		if lm&0x04 != 0 {
			w3 := uint32(word & 0xFFFFFF)
			for c := t.hash3[fsstHash3(word)]; c != fsstEscapeCode; c = t.next[c] {
				if uint32(t.vals[c]) == w3 {
					return c, 3
				}
			}
		}
	}
	if lm&0x02 != 0 && rem >= 2 {
		if c := t.short2[binary.LittleEndian.Uint16(src)]; c != fsstEscapeCode {
			return c, 2
		}
	}
	if lm&0x01 != 0 {
		if c := t.short1[first]; c != fsstEscapeCode {
			return c, 1
		}
	}
	return fsstEscapeCode, 1
}

func (t *fsstTable) encodeRow(dst, src []byte) []byte {
	n := len(src)
	// Worst case: every source byte is escaped (2 bytes output per input byte).
	dst = slices.Grow(dst, n*2)
	out := len(dst)
	buf := dst[:cap(dst)]
	i := 0
	for i+8 <= n {
		first := src[i]
		lm := t.lenMask[first]
		if lm == 0 {
			buf[out] = fsstEscapeCode
			buf[out+1] = first
			out += 2
			i++
			continue
		}
		if lm >= 0x04 {
			word := binary.LittleEndian.Uint64(src[i : i+8])
			if lm >= 0x20 {
				for c := t.hash6[fsstHash6(word)]; c != fsstEscapeCode; c = t.next[c] {
					if (word & t.masks[c]) == t.vals[c] {
						buf[out] = c
						out++
						i += int(t.lens[c])
						goto nextByte
					}
				}
			}
			if lm&0x10 != 0 {
				w5 := word & 0xFFFFFFFFFF
				for c := t.hash5[fsstHash5(word)]; c != fsstEscapeCode; c = t.next[c] {
					if t.vals[c] == w5 {
						buf[out] = c
						out++
						i += 5
						goto nextByte
					}
				}
			}
			if lm&0x08 != 0 {
				w4 := uint32(word)
				for c := t.hash4[fsstHash4(word)]; c != fsstEscapeCode; c = t.next[c] {
					if uint32(t.vals[c]) == w4 {
						buf[out] = c
						out++
						i += 4
						goto nextByte
					}
				}
			}
			if lm&0x04 != 0 {
				w3 := uint32(word & 0xFFFFFF)
				for c := t.hash3[fsstHash3(word)]; c != fsstEscapeCode; c = t.next[c] {
					if uint32(t.vals[c]) == w3 {
						buf[out] = c
						out++
						i += 3
						goto nextByte
					}
				}
			}
		}
		if lm&0x02 != 0 {
			if c := t.short2[binary.LittleEndian.Uint16(src[i:i+2])]; c != fsstEscapeCode {
				buf[out] = c
				out++
				i += 2
				continue
			}
		}
		if lm&0x01 != 0 {
			if c := t.short1[first]; c != fsstEscapeCode {
				buf[out] = c
				out++
				i++
				continue
			}
		}
		buf[out] = fsstEscapeCode
		buf[out+1] = first
		out += 2
		i++
	nextByte:
	}
	for i < n {
		code, step := t.findLongest(src[i:])
		if code == fsstEscapeCode {
			buf[out] = fsstEscapeCode
			buf[out+1] = src[i]
			out += 2
			i++
		} else {
			buf[out] = code
			out++
			i += step
		}
	}
	return buf[:out]
}

func (t *fsstTable) contains(sym fsstSymbol) bool {
	v := sym.val & fsstMasks[sym.len]
	switch sym.len {
	case 1:
		return t.short1[byte(v)] != fsstEscapeCode
	case 2:
		return t.short2[uint16(v)] != fsstEscapeCode
	case 3:
		for c := t.hash3[fsstHash3(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.vals[c] == v {
				return true
			}
		}
		return false
	case 4:
		for c := t.hash4[fsstHash4(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.vals[c] == v {
				return true
			}
		}
		return false
	case 5:
		for c := t.hash5[fsstHash5(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.vals[c] == v {
				return true
			}
		}
		return false
	default:
		for c := t.hash6[fsstHash6(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.lens[c] == sym.len && t.vals[c] == v {
				return true
			}
		}
		return false
	}
}

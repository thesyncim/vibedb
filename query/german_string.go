package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
)

const (
	germanInlineLimit = 12
	germanPrefixBytes = 4
	germanTailBytes   = 8
)

// germanString is a pure-Go, zero-unsafe, pointer-free 16-byte Umbra/German
// inline string.
//
// Layout (16 bytes total, zero Go pointers, zero GC scanning):
//   - length: exact byte length (uint32).
//   - prefix: first min(length, 4) bytes, zero-padded on the right.
//   - tail:   for length <= 12, bytes [4:length] stored inline, zero-padded.
//     for length > 12, tail[0:4] stores the arena byte offset (uint32 LE)
//     and tail[4:8] stores arenaOrTag (uint32 LE).
type germanString struct {
	length uint32
	prefix [germanPrefixBytes]byte
	tail   [germanTailBytes]byte
}

// makeGermanString encodes src into a 16-byte germanString. Strings of length
// <= 12 are stored completely inline without touching arena. Strings longer
// than 12 bytes are appended to *arena (if arena != nil) and referenced by
// (offset, arenaTag). It returns false if the length or arena offset overflows
// uint32, or if len(src) > 12 and arena == nil.
func makeGermanString(src []byte, arena *[]byte, arenaTag uint32) (germanString, bool) {
	if uint64(len(src)) > math.MaxUint32 {
		return germanString{}, false
	}
	var g germanString
	g.length = uint32(len(src))
	if len(src) <= germanInlineLimit {
		copy(g.prefix[:], src)
		if len(src) > germanPrefixBytes {
			copy(g.tail[:], src[germanPrefixBytes:])
		}
		return g, true
	}
	if arena == nil {
		return germanString{}, false
	}
	off := uint64(len(*arena))
	if off > math.MaxUint32 || off+uint64(len(src)) > math.MaxUint32 {
		return germanString{}, false
	}
	copy(g.prefix[:], src[:germanPrefixBytes])
	*arena = append(*arena, src...)
	binary.LittleEndian.PutUint32(g.tail[:4], uint32(off))
	binary.LittleEndian.PutUint32(g.tail[4:], arenaTag)
	return g, true
}

// newGermanStringInline encodes src when len(src) <= 12. It returns false for
// strings longer than 12 bytes.
func newGermanStringInline(src []byte) (germanString, bool) {
	if len(src) > germanInlineLimit {
		return germanString{}, false
	}
	var g germanString
	g.length = uint32(len(src))
	copy(g.prefix[:], src)
	if len(src) > germanPrefixBytes {
		copy(g.tail[:], src[germanPrefixBytes:])
	}
	return g, true
}

// newGermanStringAt constructs a germanString referencing bytes already stored
// in a flat contiguous arena at offset (with tag arenaTag). Inline strings
// (len <= 12) ignore offset and arenaTag and store all bytes inline.
func newGermanStringAt(src []byte, offset, arenaTag uint32) (germanString, bool) {
	if uint64(len(src)) > math.MaxUint32 {
		return germanString{}, false
	}
	var g germanString
	g.length = uint32(len(src))
	copy(g.prefix[:], src)
	if len(src) <= germanInlineLimit {
		if len(src) > germanPrefixBytes {
			copy(g.tail[:], src[germanPrefixBytes:])
		}
		return g, true
	}
	binary.LittleEndian.PutUint32(g.tail[:4], offset)
	binary.LittleEndian.PutUint32(g.tail[4:], arenaTag)
	return g, true
}

// newGermanStringHeader stores length, 4-byte prefix, and (when len <= 12) the
// inline tail. For len > 12, tail is left zeroed; callers supply the backing
// byte slice only when length and prefix tie.
func newGermanStringHeader(src []byte) (germanString, bool) {
	return newGermanStringAt(src, 0, 0)
}

func (g germanString) Len() int { return int(g.length) }

func (g germanString) IsInline() bool { return g.length <= germanInlineLimit }

func (g germanString) Offset() uint32 { return binary.LittleEndian.Uint32(g.tail[:4]) }

func (g germanString) Tag() uint32 {
	if g.length <= germanInlineLimit {
		return 0
	}
	return binary.LittleEndian.Uint32(g.tail[4:])
}

func (g germanString) PrefixUint32BE() uint32 { return binary.BigEndian.Uint32(g.prefix[:]) }

func (g germanString) PrefixUint32LE() uint32 { return binary.LittleEndian.Uint32(g.prefix[:]) }

func (g germanString) TailUint64BE() uint64 { return binary.BigEndian.Uint64(g.tail[:]) }

func (g germanString) TailUint64LE() uint64 { return binary.LittleEndian.Uint64(g.tail[:]) }

func (g germanString) inlineBytes() [germanInlineLimit]byte {
	var buf [germanInlineLimit]byte
	copy(buf[:germanPrefixBytes], g.prefix[:])
	copy(buf[germanPrefixBytes:], g.tail[:])
	return buf
}

// ArenaBytes returns the zero-copy arena slice for an out-of-line string
// (len > 12). Inline strings return nil; use AppendTo or inlineBytes instead.
func (g germanString) ArenaBytes(arena []byte) []byte {
	if g.length <= germanInlineLimit {
		return nil
	}
	off := int(g.Offset())
	return arena[off : off+int(g.length)]
}

// AppendTo appends g's exact bytes to dst without heap allocation.
func (g germanString) AppendTo(dst, arena []byte) []byte {
	n := int(g.length)
	if n == 0 {
		return dst
	}
	if n <= germanInlineLimit {
		if n <= germanPrefixBytes {
			return append(dst, g.prefix[:n]...)
		}
		dst = append(dst, g.prefix[:]...)
		return append(dst, g.tail[:n-germanPrefixBytes]...)
	}
	off := int(g.Offset())
	return append(dst, arena[off:off+n]...)
}

// Equal reports whether g (in arenaA) and other (in arenaB) hold identical bytes.
func (g germanString) Equal(other germanString, arenaA, arenaB []byte) bool {
	if g.length != other.length || g.PrefixUint32LE() != other.PrefixUint32LE() {
		return false
	}
	if g.length <= germanInlineLimit {
		return g.TailUint64LE() == other.TailUint64LE()
	}
	n := int(g.length)
	offA := int(g.Offset())
	offB := int(other.Offset())
	return bytes.Equal(
		arenaA[offA+germanPrefixBytes:offA+n],
		arenaB[offB+germanPrefixBytes:offB+n],
	)
}

// EqualSameArena reports whether g and other (both referencing arena) hold
// identical bytes, short-circuiting when they share (offset, tag).
func (g germanString) EqualSameArena(other germanString, arena []byte) bool {
	if g.length != other.length || g.PrefixUint32LE() != other.PrefixUint32LE() {
		return false
	}
	if g.TailUint64LE() == other.TailUint64LE() {
		return true
	}
	if g.length <= germanInlineLimit {
		return false
	}
	n := int(g.length)
	offA := int(g.Offset())
	offB := int(other.Offset())
	return bytes.Equal(
		arena[offA+germanPrefixBytes:offA+n],
		arena[offB+germanPrefixBytes:offB+n],
	)
}

// EqualBytes reports whether g (in arena) equals raw.
func (g germanString) EqualBytes(raw, arena []byte) bool {
	if g.length != uint32(len(raw)) {
		return false
	}
	n := int(g.length)
	if n == 0 {
		return true
	}
	if n >= germanPrefixBytes {
		if g.PrefixUint32LE() != binary.LittleEndian.Uint32(raw[:4]) {
			return false
		}
		if n == germanPrefixBytes {
			return true
		}
		if n == germanInlineLimit {
			return g.TailUint64LE() == binary.LittleEndian.Uint64(raw[4:12])
		}
		if n < germanInlineLimit {
			for i := germanPrefixBytes; i < n; i++ {
				if g.tail[i-germanPrefixBytes] != raw[i] {
					return false
				}
			}
			return true
		}
		off := int(g.Offset())
		return bytes.Equal(arena[off+germanPrefixBytes:off+n], raw[germanPrefixBytes:])
	}
	for i := range n {
		if g.prefix[i] != raw[i] {
			return false
		}
	}
	return true
}

// Compare orders g (in arenaA) against other (in arenaB) identically to
// bytes.Compare, resolving differing 4-byte prefixes and inline 12-byte pairs
// strictly in registers.
func (g germanString) Compare(other germanString, arenaA, arenaB []byte) int {
	pa, pb := g.PrefixUint32BE(), other.PrefixUint32BE()
	if pa != pb {
		if pa < pb {
			return -1
		}
		return 1
	}
	aInline := g.length <= germanInlineLimit
	bInline := other.length <= germanInlineLimit
	if aInline && bInline {
		ta, tb := g.TailUint64BE(), other.TailUint64BE()
		if ta != tb {
			if ta < tb {
				return -1
			}
			return 1
		}
		return cmp.Compare(g.length, other.length)
	}
	if aInline {
		offB := int(other.Offset())
		ta := g.TailUint64BE()
		tb := binary.BigEndian.Uint64(arenaB[offB+germanPrefixBytes : offB+germanInlineLimit])
		if ta < tb {
			return -1
		}
		if ta > tb {
			return 1
		}
		return -1 // g.length <= 12 < other.length, so g is a strict prefix
	}
	if bInline {
		offA := int(g.Offset())
		ta := binary.BigEndian.Uint64(arenaA[offA+germanPrefixBytes : offA+germanInlineLimit])
		tb := other.TailUint64BE()
		if ta < tb {
			return -1
		}
		if ta > tb {
			return 1
		}
		return 1 // other.length <= 12 < g.length, so other is a strict prefix
	}
	offA := int(g.Offset())
	offB := int(other.Offset())
	return bytes.Compare(
		arenaA[offA+germanPrefixBytes:offA+int(g.length)],
		arenaB[offB+germanPrefixBytes:offB+int(other.length)],
	)
}

// CompareSameArena is Compare when both strings reference arena.
func (g germanString) CompareSameArena(other germanString, arena []byte) int {
	if g.length == other.length && g.PrefixUint32LE() == other.PrefixUint32LE() && g.TailUint64LE() == other.TailUint64LE() {
		return 0
	}
	return g.Compare(other, arena, arena)
}

// CompareBytes orders g (in arena) against raw identically to bytes.Compare.
func (g germanString) CompareBytes(raw, arena []byte) int {
	pa := g.PrefixUint32BE()
	var pb uint32
	if len(raw) >= germanPrefixBytes {
		pb = binary.BigEndian.Uint32(raw[:4])
	} else {
		var tmp [germanPrefixBytes]byte
		copy(tmp[:], raw)
		pb = binary.BigEndian.Uint32(tmp[:])
	}
	if pa != pb {
		if pa < pb {
			return -1
		}
		return 1
	}
	if g.length <= germanPrefixBytes || len(raw) <= germanPrefixBytes {
		return cmp.Compare(int(g.length), len(raw))
	}
	if g.length <= germanInlineLimit {
		return bytes.Compare(g.tail[:int(g.length)-germanPrefixBytes], raw[germanPrefixBytes:])
	}
	off := int(g.Offset())
	return bytes.Compare(arena[off+germanPrefixBytes:off+int(g.length)], raw[germanPrefixBytes:])
}

// compareGermanHeader orders two germanString headers whose inline bytes (<=12)
// are embedded and whose >12-byte bodies live in rawA/rawB.
func compareGermanHeader(a, b germanString, rawA, rawB []byte) int {
	pa, pb := a.PrefixUint32BE(), b.PrefixUint32BE()
	if pa != pb {
		if pa < pb {
			return -1
		}
		return 1
	}
	aInline := a.length <= germanInlineLimit
	bInline := b.length <= germanInlineLimit
	if aInline && bInline {
		ta, tb := a.TailUint64BE(), b.TailUint64BE()
		if ta != tb {
			if ta < tb {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.length, b.length)
	}
	if aInline {
		ta := a.TailUint64BE()
		tb := binary.BigEndian.Uint64(rawB[germanPrefixBytes:germanInlineLimit])
		if ta > tb {
			return 1
		}
		return -1
	}
	if bInline {
		ta := binary.BigEndian.Uint64(rawA[germanPrefixBytes:germanInlineLimit])
		tb := b.TailUint64BE()
		if ta < tb {
			return -1
		}
		return 1
	}
	return bytes.Compare(rawA[germanPrefixBytes:], rawB[germanPrefixBytes:])
}

// equalGermanHeader reports whether two germanString headers (with >12-byte
// bodies in rawA/rawB) are byte-equal.
func equalGermanHeader(a, b germanString, rawA, rawB []byte) bool {
	if a.length != b.length || a.PrefixUint32LE() != b.PrefixUint32LE() {
		return false
	}
	if a.length <= germanInlineLimit {
		return a.TailUint64LE() == b.TailUint64LE()
	}
	return bytes.Equal(rawA[germanPrefixBytes:], rawB[germanPrefixBytes:])
}

// Hash computes a deterministic 64-bit hash of g's exact byte content. Inline
// strings hash in registers with zero arena access.
func (g germanString) Hash(arena []byte) uint64 {
	const (
		mul1 uint64 = 0x9E3779B97F4A7C15
		mul2 uint64 = 0xBF58476D1CE4E5B9
		mul3 uint64 = 0x94D049BB133111EB
	)
	h := uint64(g.length)*mul1 ^ uint64(g.PrefixUint32LE())*mul2
	if g.length <= germanInlineLimit {
		h ^= g.TailUint64LE() * mul3
		h = (h ^ (h >> 30)) * mul2
		h = (h ^ (h >> 27)) * mul3
		return h ^ (h >> 31)
	}
	off := int(g.Offset())
	b := arena[off+germanPrefixBytes : off+int(g.length)]
	for ; len(b) >= 8; b = b[8:] {
		h = (h ^ binary.LittleEndian.Uint64(b)) * mul2
		h ^= h >> 29
	}
	for _, c := range b {
		h = (h ^ uint64(c)) * mul1
	}
	h = (h ^ (h >> 30)) * mul2
	h = (h ^ (h >> 27)) * mul3
	return h ^ (h >> 31)
}

// HasPrefixBytes reports whether g begins with pfx, rejecting mismatches via
// the inline 4-byte prefix before touching arena.
func (g germanString) HasPrefixBytes(pfx, arena []byte) bool {
	n := len(pfx)
	if n == 0 {
		return true
	}
	if uint32(n) > g.length {
		return false
	}
	if n >= germanPrefixBytes {
		if g.PrefixUint32LE() != binary.LittleEndian.Uint32(pfx[:4]) {
			return false
		}
		if n == germanPrefixBytes {
			return true
		}
		if g.length <= germanInlineLimit {
			for i := germanPrefixBytes; i < n; i++ {
				if g.tail[i-germanPrefixBytes] != pfx[i] {
					return false
				}
			}
			return true
		}
		off := int(g.Offset())
		return bytes.Equal(arena[off+germanPrefixBytes:off+n], pfx[germanPrefixBytes:])
	}
	for i := range n {
		if g.prefix[i] != pfx[i] {
			return false
		}
	}
	return true
}

// HasSuffixBytes reports whether g ends with sfx without arena access for
// inline strings.
func (g germanString) HasSuffixBytes(sfx, arena []byte) bool {
	n := len(sfx)
	if n == 0 {
		return true
	}
	if uint32(n) > g.length {
		return false
	}
	if g.length <= germanInlineLimit {
		buf := g.inlineBytes()
		return bytesHasSuffix4(buf[:g.length], sfx)
	}
	off := int(g.Offset())
	return bytesHasSuffix4(arena[off:off+int(g.length)], sfx)
}

// ContainsBytes reports whether sub occurs anywhere inside g without arena
// access for inline strings.
func (g germanString) ContainsBytes(sub, arena []byte) bool {
	n := len(sub)
	if n == 0 {
		return true
	}
	if uint32(n) > g.length {
		return false
	}
	if g.length <= germanInlineLimit {
		if n == germanPrefixBytes && g.length == germanPrefixBytes {
			return g.PrefixUint32LE() == binary.LittleEndian.Uint32(sub[:4])
		}
		buf := g.inlineBytes()
		return bytes.Contains(buf[:g.length], sub)
	}
	off := int(g.Offset())
	return textIndex(arena[off:off+int(g.length)], sub) >= 0
}

func bytesEqual4(a, b []byte) bool {
	n := len(a)
	if n != len(b) {
		return false
	}
	if n >= germanPrefixBytes {
		if binary.LittleEndian.Uint32(a[:4]) != binary.LittleEndian.Uint32(b[:4]) {
			return false
		}
		if n == germanPrefixBytes {
			return true
		}
		return bytes.Equal(a[germanPrefixBytes:], b[germanPrefixBytes:])
	}
	return bytes.Equal(a, b)
}

func bytesHasPrefix4(s, pfx []byte) bool {
	n := len(pfx)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	if n >= germanPrefixBytes {
		if binary.LittleEndian.Uint32(s[:4]) != binary.LittleEndian.Uint32(pfx[:4]) {
			return false
		}
		if n == germanPrefixBytes {
			return true
		}
		return bytes.Equal(s[germanPrefixBytes:n], pfx[germanPrefixBytes:])
	}
	return bytes.Equal(s[:n], pfx)
}

func bytesHasSuffix4(s, sfx []byte) bool {
	n := len(sfx)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	off := len(s) - n
	if n >= germanPrefixBytes {
		end := len(s) - germanPrefixBytes
		sfxEnd := n - germanPrefixBytes
		if binary.LittleEndian.Uint32(s[end:]) != binary.LittleEndian.Uint32(sfx[sfxEnd:]) {
			return false
		}
		if n == germanPrefixBytes {
			return true
		}
		return bytes.Equal(s[off:end], sfx[:sfxEnd])
	}
	return bytes.Equal(s[off:], sfx)
}

package tin

// Folding: case folding for ASCII plus accent folding for Latin-1, shared by
// the scalar and vector paths. Bytes >= 0x80 pass the ASCII fold through
// untouched; the tokenizer decodes those UTF-8 sequences on the rune path.

const (
	// simdFoldThreshold gates the vector fold exactly like storeio's size
	// dispatch: short strings stay scalar, bulk documents go wide.
	simdFoldThreshold = 256
	// maxFoldDoc bounds the reused fold scratch against absurd inputs; longer
	// documents scan directly without folding first.
	maxFoldDoc = 1 << 26
)

// foldASCIIImpl is the fold implementation in force: the vector kernel once
// a per-arch enable file selects it (see fold_enable_*.go), the scalar
// spelling everywhere else.
var foldASCIIImpl = foldASCIIScalar

// foldASCII folds src's ASCII uppercase to lowercase into dst, which must
// have at least len(src) bytes. Non-ASCII bytes pass through untouched.
func foldASCII(dst []byte, src string) {
	foldASCIIImpl(dst, src)
}

// foldASCIIBytes is foldASCII over a caller-owned buffer: the byte-first
// fold lane (AddBytes) so buffer owners never convert to string. The impl
// var mirrors foldASCIIImpl and is selected by the same enable files.
var foldASCIIBytesImpl = foldASCIIScalarBytes

// foldASCIIBytes folds src's ASCII uppercase to lowercase into dst, which
// must have at least len(src) bytes.
func foldASCIIBytes(dst, src []byte) {
	foldASCIIBytesImpl(dst, src)
}

const (
	swarHiBits = uint64(0x8080808080808080)
	swarSubA   = uint64(0x4141414141414141) // 'A'
	swarSubZ1  = uint64(0x5B5B5B5B5B5B5B5B) // 'Z' + 1
)

// foldSWAR8 lowercases ASCII 'A'..'Z' across 8 bytes in parallel without
// branches or unsafe. Setting bit 7 in every lane guarantees neither
// subtraction borrows across byte boundaries; masking with &^ w keeps
// bytes >= 0x80 untouched.
func foldSWAR8(w uint64) uint64 {
	a := w | swarHiBits
	geA := (a - swarSubA) & swarHiBits
	geZ1 := (a - swarSubZ1) & swarHiBits
	return w | (((geA &^ geZ1) &^ w) >> 2)
}

// foldASCIIScalarBytes folds src into dst (which must have at least
// len(src) bytes). Uses pure-Go 8-byte SWAR (2x unrolled) on non-SIMD
// builds and serves as the scalar fallback elsewhere.
func foldASCIIScalarBytes(dst, src []byte) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	dst = dst[:n]
	src = src[:n]
	i := 0
	for ; i+16 <= n; i += 16 {
		s := src[i : i+16]
		d := dst[i : i+16]
		w0 := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
			uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
		w1 := uint64(s[8]) | uint64(s[9])<<8 | uint64(s[10])<<16 | uint64(s[11])<<24 |
			uint64(s[12])<<32 | uint64(s[13])<<40 | uint64(s[14])<<48 | uint64(s[15])<<56
		w0 = foldSWAR8(w0)
		w1 = foldSWAR8(w1)
		d[0], d[1], d[2], d[3] = byte(w0), byte(w0>>8), byte(w0>>16), byte(w0>>24)
		d[4], d[5], d[6], d[7] = byte(w0>>32), byte(w0>>40), byte(w0>>48), byte(w0>>56)
		d[8], d[9], d[10], d[11] = byte(w1), byte(w1>>8), byte(w1>>16), byte(w1>>24)
		d[12], d[13], d[14], d[15] = byte(w1>>32), byte(w1>>40), byte(w1>>48), byte(w1>>56)
	}
	for ; i+8 <= n; i += 8 {
		s := src[i : i+8]
		d := dst[i : i+8]
		w := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
			uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
		w = foldSWAR8(w)
		d[0], d[1], d[2], d[3] = byte(w), byte(w>>8), byte(w>>16), byte(w>>24)
		d[4], d[5], d[6], d[7] = byte(w>>32), byte(w>>40), byte(w>>48), byte(w>>56)
	}
	for ; i < n; i++ {
		b := src[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		dst[i] = b
	}
}

// foldByte folds one ASCII byte to lowercase. Non-ASCII bytes pass through
// for the rune path in token.go.
func foldByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

// foldASCIIScalar folds src into dst (which must have at least len(src)
// bytes). Uses pure-Go 8-byte SWAR (2x unrolled) on non-SIMD builds and
// serves as the scalar fallback elsewhere.
func foldASCIIScalar(dst []byte, src string) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	dst = dst[:n]
	i := 0
	for ; i+16 <= n; i += 16 {
		s := src[i : i+16]
		d := dst[i : i+16]
		w0 := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
			uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
		w1 := uint64(s[8]) | uint64(s[9])<<8 | uint64(s[10])<<16 | uint64(s[11])<<24 |
			uint64(s[12])<<32 | uint64(s[13])<<40 | uint64(s[14])<<48 | uint64(s[15])<<56
		w0 = foldSWAR8(w0)
		w1 = foldSWAR8(w1)
		d[0], d[1], d[2], d[3] = byte(w0), byte(w0>>8), byte(w0>>16), byte(w0>>24)
		d[4], d[5], d[6], d[7] = byte(w0>>32), byte(w0>>40), byte(w0>>48), byte(w0>>56)
		d[8], d[9], d[10], d[11] = byte(w1), byte(w1>>8), byte(w1>>16), byte(w1>>24)
		d[12], d[13], d[14], d[15] = byte(w1>>32), byte(w1>>40), byte(w1>>48), byte(w1>>56)
	}
	for ; i+8 <= n; i += 8 {
		s := src[i : i+8]
		d := dst[i : i+8]
		w := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
			uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
		w = foldSWAR8(w)
		d[0], d[1], d[2], d[3] = byte(w), byte(w>>8), byte(w>>16), byte(w>>24)
		d[4], d[5], d[6], d[7] = byte(w>>32), byte(w>>40), byte(w>>48), byte(w>>56)
	}
	for ; i < n; i++ {
		b := src[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		dst[i] = b
	}
}

// latinFold maps Latin-1 supplement rune values (U+00C0..U+00FF) to one ASCII
// fold byte. Zero means "no single-byte fold": the rune falls back to
// unicode.ToLower classification in token.go (×, ÷, and the like), which
// keeps them as token characters or separators by letter/digit property
// rather than by a lossy guess.
var latinFold = [256]byte{
	0xC0: 'a', 0xC1: 'a', 0xC2: 'a', 0xC3: 'a', 0xC4: 'a', 0xC5: 'a',
	0xC6: 'a', // Æ folds to a (single-byte fold keeps positions stable)
	0xC7: 'c',
	0xC8: 'e', 0xC9: 'e', 0xCA: 'e', 0xCB: 'e',
	0xCC: 'i', 0xCD: 'i', 0xCE: 'i', 0xCF: 'i',
	0xD0: 'd', // Ð
	0xD1: 'n',
	0xD2: 'o', 0xD3: 'o', 0xD4: 'o', 0xD5: 'o', 0xD6: 'o',
	0xD8: 'o',
	0xD9: 'u', 0xDA: 'u', 0xDB: 'u', 0xDC: 'u',
	0xDD: 'y',
	0xDE: 't', // Þ
	0xDF: 's', // ß folds to s (single-byte fold keeps positions stable)
	0xE0: 'a', 0xE1: 'a', 0xE2: 'a', 0xE3: 'a', 0xE4: 'a', 0xE5: 'a',
	0xE6: 'a', // æ
	0xE7: 'c',
	0xE8: 'e', 0xE9: 'e', 0xEA: 'e', 0xEB: 'e',
	0xEC: 'i', 0xED: 'i', 0xEE: 'i', 0xEF: 'i',
	0xF0: 'd', // ð
	0xF1: 'n',
	0xF2: 'o', 0xF3: 'o', 0xF4: 'o', 0xF5: 'o', 0xF6: 'o',
	0xF8: 'o',
	0xF9: 'u', 0xFA: 'u', 0xFB: 'u', 0xFC: 'u',
	0xFD: 'y', 0xFE: 't', // þ
	0xFF: 'y', // ÿ
}

// wordClass marks folded ASCII bytes that continue a token: letters, digits,
// and underscore. Everything else — including the hyphen, so "wi-fi" scans
// as two words per TIN's rule — separates tokens.
var wordClass = [256]bool{}

func init() {
	for c := byte('a'); c <= byte('z'); c++ {
		wordClass[c] = true
	}
	for c := byte('0'); c <= byte('9'); c++ {
		wordClass[c] = true
	}
	wordClass['_'] = true
}

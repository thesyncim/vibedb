package ext

import (
	"slices"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	trgmStackInputLimit = 256
	trgmStackBufSize    = 320 // max trigrams for <=256 byte string is 257
)

var asciiAlnumLower = [256]byte{
	'0': '0', '1': '1', '2': '2', '3': '3', '4': '4', '5': '5', '6': '6', '7': '7', '8': '8', '9': '9',
	'A': 'a', 'B': 'b', 'C': 'c', 'D': 'd', 'E': 'e', 'F': 'f', 'G': 'g', 'H': 'h', 'I': 'i', 'J': 'j',
	'K': 'k', 'L': 'l', 'M': 'm', 'N': 'n', 'O': 'o', 'P': 'p', 'Q': 'q', 'R': 'r', 'S': 's', 'T': 't',
	'U': 'u', 'V': 'v', 'W': 'w', 'X': 'x', 'Y': 'y', 'Z': 'z',
	'a': 'a', 'b': 'b', 'c': 'c', 'd': 'd', 'e': 'e', 'f': 'f', 'g': 'g', 'h': 'h', 'i': 'i', 'j': 'j',
	'k': 'k', 'l': 'l', 'm': 'm', 'n': 'n', 'o': 'o', 'p': 'p', 'q': 'q', 'r': 'r', 's': 's', 't': 't',
	'u': 'u', 'v': 'v', 'w': 'w', 'x': 'x', 'y': 'y', 'z': 'z',
}

type runeTrigram [3]rune

func cmpRuneTrigram(a, b runeTrigram) int {
	if a[0] != b[0] {
		if a[0] < b[0] {
			return -1
		}
		return 1
	}
	if a[1] != b[1] {
		if a[1] < b[1] {
			return -1
		}
		return 1
	}
	if a[2] < b[2] {
		return -1
	}
	if a[2] > b[2] {
		return 1
	}
	return 0
}

const trgmMaxPooledCap = 8192

type trgmScratch struct {
	a       []runeTrigram
	b       []runeTrigram
	word    []rune
	matched []bool
	win     []runeTrigram
}

var trgmScratchPool = memlife.NewPool(func() *trgmScratch {
	return &trgmScratch{
		a:    make([]runeTrigram, 0, 512),
		b:    make([]runeTrigram, 0, 512),
		word: make([]rune, 0, 64),
	}
}, (*trgmScratch).resetForPool)

func (sc *trgmScratch) resetForPool() bool {
	sc.a = memlife.ReuseCap(sc.a, trgmMaxPooledCap)
	sc.b = memlife.ReuseCap(sc.b, trgmMaxPooledCap)
	sc.word = memlife.ReuseCap(sc.word, trgmMaxPooledCap)
	sc.matched = memlife.ReuseCap(sc.matched, trgmMaxPooledCap)
	sc.win = memlife.ReuseCap(sc.win, trgmMaxPooledCap)
	return true
}

func packASCIITrigram(b0, b1, b2 byte) uint32 {
	return uint32(b0)<<16 | uint32(b1)<<8 | uint32(b2)
}

// extractASCIITrigrams appends all word-padded trigrams of pure-ASCII s into
// dst (which must have cap >= len(s)+2). Returns the populated slice.
func extractASCIITrigrams(dst []uint32, s []byte) []uint32 {
	n := len(s)
	i := 0
	for i < n {
		// Skip non-alphanumeric separators.
		for i < n && asciiAlnumLower[s[i]] == 0 {
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n && asciiAlnumLower[s[i]] != 0 {
			i++
		}
		wlen := i - start
		// Virtual padded word is "  " + lower(s[start:i]) + " ".
		// Emit wlen+1 trigrams:
		//   k=0: (' ', ' ', w[0])
		//   k=1: (' ', w[0], w[1] or ' ')
		//   k>=2..wlen-1: (w[k-2], w[k-1], w[k])
		//   k=wlen (when wlen>=2): (w[wlen-2], w[wlen-1], ' ')
		w0 := asciiAlnumLower[s[start]]
		dst = append(dst, packASCIITrigram(' ', ' ', w0))
		if wlen == 1 {
			dst = append(dst, packASCIITrigram(' ', w0, ' '))
			continue
		}
		w1 := asciiAlnumLower[s[start+1]]
		dst = append(dst, packASCIITrigram(' ', w0, w1))
		prev2, prev1 := w0, w1
		for j := start + 2; j < i; j++ {
			cur := asciiAlnumLower[s[j]]
			dst = append(dst, packASCIITrigram(prev2, prev1, cur))
			prev2, prev1 = prev1, cur
		}
		dst = append(dst, packASCIITrigram(prev2, prev1, ' '))
	}
	return dst
}

func sortAndDedupUint32(s []uint32) []uint32 {
	if len(s) <= 1 {
		return s
	}
	if len(s) <= 32 {
		// Inline insertion sort for tiny trigram sets (zero overhead).
		for i := 1; i < len(s); i++ {
			v := s[i]
			j := i - 1
			for j >= 0 && s[j] > v {
				s[j+1] = s[j]
				j--
			}
			s[j+1] = v
		}
	} else {
		slices.Sort(s)
	}
	w := 1
	for i := 1; i < len(s); i++ {
		if s[i] != s[w-1] {
			s[w] = s[i]
			w++
		}
	}
	return s[:w]
}

func extractUnicodeTrigrams(dst []runeTrigram, wordBuf []rune, s []byte) ([]runeTrigram, []rune) {
	i := 0
	for i < len(s) {
		wordBuf = wordBuf[:0]
		for i < len(s) {
			var r rune
			var sz int
			if s[i] < utf8.RuneSelf {
				if low := asciiAlnumLower[s[i]]; low != 0 {
					r, sz = rune(low), 1
				} else {
					i++
					if len(wordBuf) > 0 {
						break
					}
					continue
				}
			} else {
				r, sz = utf8.DecodeRune(s[i:])
				if unicode.IsLetter(r) || unicode.IsDigit(r) {
					r = unicode.ToLower(r)
				} else {
					i += sz
					if len(wordBuf) > 0 {
						break
					}
					continue
				}
			}
			wordBuf = append(wordBuf, r)
			i += sz
		}
		wlen := len(wordBuf)
		if wlen == 0 {
			continue
		}
		dst = append(dst, runeTrigram{' ', ' ', wordBuf[0]})
		if wlen == 1 {
			dst = append(dst, runeTrigram{' ', wordBuf[0], ' '})
			continue
		}
		dst = append(dst, runeTrigram{' ', wordBuf[0], wordBuf[1]})
		for j := 2; j < wlen; j++ {
			dst = append(dst, runeTrigram{wordBuf[j-2], wordBuf[j-1], wordBuf[j]})
		}
		dst = append(dst, runeTrigram{wordBuf[wlen-2], wordBuf[wlen-1], ' '})
	}
	return dst, wordBuf
}

func sortAndDedupRuneTrigrams(s []runeTrigram) []runeTrigram {
	if len(s) <= 1 {
		return s
	}
	slices.SortFunc(s, cmpRuneTrigram)
	w := 1
	for i := 1; i < len(s); i++ {
		if s[i] != s[w-1] {
			s[w] = s[i]
			w++
		}
	}
	return s[:w]
}

// Similarity returns PostgreSQL pg_trgm trigram Jaccard similarity in [0, 1].
// Uses stack arrays for ASCII strings <= 256 bytes (0 B/op, 0 allocs/op) and
// pooled scratch buffers for longer or UTF-8 strings (0 allocs/op once warm).
func Similarity(a, b []byte) float64 {
	if len(a) <= trgmStackInputLimit && len(b) <= trgmStackInputLimit && isAllASCII(a) && isAllASCII(b) {
		var bufA [trgmStackBufSize]uint32
		var bufB [trgmStackBufSize]uint32
		ta := sortAndDedupUint32(extractASCIITrigrams(bufA[:0], a))
		tb := sortAndDedupUint32(extractASCIITrigrams(bufB[:0], b))
		if len(ta) == 0 || len(tb) == 0 {
			return 0
		}
		inter := 0
		ia, ib := 0, 0
		for ia < len(ta) && ib < len(tb) {
			if ta[ia] == tb[ib] {
				inter++
				ia++
				ib++
			} else if ta[ia] < tb[ib] {
				ia++
			} else {
				ib++
			}
		}
		union := len(ta) + len(tb) - inter
		if union == 0 {
			return 0
		}
		return float64(inter) / float64(union)
	}

	sc := trgmScratchPool.Get()
	sc.a, sc.word = extractUnicodeTrigrams(sc.a[:0], sc.word[:0], a)
	sc.b, sc.word = extractUnicodeTrigrams(sc.b[:0], sc.word[:0], b)
	ta := sortAndDedupRuneTrigrams(sc.a)
	tb := sortAndDedupRuneTrigrams(sc.b)
	var sim float64
	if len(ta) > 0 && len(tb) > 0 {
		inter := 0
		ia, ib := 0, 0
		for ia < len(ta) && ib < len(tb) {
			c := cmpRuneTrigram(ta[ia], tb[ib])
			if c == 0 {
				inter++
				ia++
				ib++
			} else if c < 0 {
				ia++
			} else {
				ib++
			}
		}
		union := len(ta) + len(tb) - inter
		if union > 0 {
			sim = float64(inter) / float64(union)
		}
	}
	trgmScratchPool.Put(sc)
	return sim
}

func containsSortedUint32(s []uint32, target uint32) bool {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(s) && s[lo] == target
}

func containsSortedRuneTrigram(s []runeTrigram, target runeTrigram) bool {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if cmpRuneTrigram(s[mid], target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(s) && s[lo] == target
}

// WordSimilarity computes PostgreSQL pg_trgm word_similarity(query, text): the
// greatest Jaccard similarity between the trigram set of query and any
// contiguous trigram extent in text. Executes with 0 B/op, 0 allocs/op on
// typical strings <= 256 bytes.
func WordSimilarity(query, text []byte) float64 {
	if len(query) <= trgmStackInputLimit && len(text) <= trgmStackInputLimit && isAllASCII(query) && isAllASCII(text) {
		var bufQ [trgmStackBufSize]uint32
		var bufT [trgmStackBufSize]uint32
		tq := sortAndDedupUint32(extractASCIITrigrams(bufQ[:0], query))
		if len(tq) == 0 {
			return 0
		}
		tt := extractASCIITrigrams(bufT[:0], text)
		if len(tt) == 0 {
			return 0
		}

		// Record positions in tt that belong to tq; only extents starting and
		// ending at matching trigrams can achieve maximum similarity.
		var matchIdx [trgmStackBufSize]int
		nMatch := 0
		for i, g := range tt {
			if containsSortedUint32(tq, g) {
				matchIdx[nMatch] = i
				nMatch++
			}
		}
		if nMatch == 0 {
			return 0
		}

		var winBuf [trgmStackBufSize]uint32
		best := 0.0
		// For each starting match position, expand right through subsequent
		// match positions maintaining unique trigrams in the extent.
		for a := 0; a < nMatch; a++ {
			l := matchIdx[a]
			winLen := 0
			inter := 0
			prevR := l - 1
			for b := a; b < nMatch; b++ {
				r := matchIdx[b]
				for k := prevR + 1; k <= r; k++ {
					g := tt[k]
					// Check if g is already in winBuf[:winLen].
					dup := false
					for w := 0; w < winLen; w++ {
						if winBuf[w] == g {
							dup = true
							break
						}
					}
					if !dup {
						winBuf[winLen] = g
						winLen++
						if containsSortedUint32(tq, g) {
							inter++
						}
					}
				}
				prevR = r
				union := len(tq) + winLen - inter
				if union > 0 {
					sim := float64(inter) / float64(union)
					if sim > best {
						best = sim
						if best == 1.0 {
							return 1.0
						}
					}
				}
			}
		}
		return best
	}

	// General Unicode / long-string path using pooled scratch.
	sc := trgmScratchPool.Get()
	sc.a, sc.word = extractUnicodeTrigrams(sc.a[:0], sc.word[:0], query)
	tq := sortAndDedupRuneTrigrams(sc.a)
	if len(tq) == 0 {
		trgmScratchPool.Put(sc)
		return 0
	}
	sc.b, sc.word = extractUnicodeTrigrams(sc.b[:0], sc.word[:0], text)
	tt := sc.b
	if len(tt) == 0 {
		trgmScratchPool.Put(sc)
		return 0
	}
	if cap(sc.matched) < len(tt) {
		sc.matched = make([]bool, len(tt))
	} else {
		sc.matched = sc.matched[:len(tt)]
	}
	anyMatch := false
	for i, g := range tt {
		m := containsSortedRuneTrigram(tq, g)
		sc.matched[i] = m
		if m {
			anyMatch = true
		}
	}
	if !anyMatch {
		trgmScratchPool.Put(sc)
		return 0
	}
	best := 0.0
	for l := 0; l < len(tt); l++ {
		if !sc.matched[l] {
			continue
		}
		sc.win = sc.win[:0]
		inter := 0
		for r := l; r < len(tt); r++ {
			g := tt[r]
			dup := false
			for w := range sc.win {
				if sc.win[w] == g {
					dup = true
					break
				}
			}
			if !dup {
				sc.win = append(sc.win, g)
				if sc.matched[r] {
					inter++
				}
			}
			if sc.matched[r] {
				union := len(tq) + len(sc.win) - inter
				if union > 0 {
					sim := float64(inter) / float64(union)
					if sim > best {
						best = sim
						if best == 1.0 {
							trgmScratchPool.Put(sc)
							return 1.0
						}
					}
				}
			}
		}
	}
	trgmScratchPool.Put(sc)
	return best
}

// AppendShowTrgm appends PostgreSQL show_trgm(s) formatted as a text array
// (`{"  c"," ca","at ","cat"}`) directly into dst with 0 B/op, 0 allocs/op on
// ASCII strings <= 256 bytes.
func AppendShowTrgm(dst, s []byte) []byte {
	dst = append(dst, '{')
	if len(s) <= trgmStackInputLimit && isAllASCII(s) {
		var buf [trgmStackBufSize]uint32
		ts := sortAndDedupUint32(extractASCIITrigrams(buf[:0], s))
		for i, g := range ts {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, '"', byte(g>>16), byte(g>>8), byte(g), '"')
		}
		return append(dst, '}')
	}

	sc := trgmScratchPool.Get()
	sc.a, sc.word = extractUnicodeTrigrams(sc.a[:0], sc.word[:0], s)
	ts := sortAndDedupRuneTrigrams(sc.a)
	var enc [utf8.UTFMax]byte
	for i, g := range ts {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		for k := 0; k < 3; k++ {
			n := utf8.EncodeRune(enc[:], g[k])
			dst = append(dst, enc[:n]...)
		}
		dst = append(dst, '"')
	}
	trgmScratchPool.Put(sc)
	return append(dst, '}')
}

func evalSimilarity(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("similarity expects 2 text arguments")
	}
	return AppendFloat64(dst, Similarity(args[0].Bytes, args[1].Bytes)), KindFloat64, false, nil
}

func evalWordSimilarity(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("word_similarity expects 2 text arguments")
	}
	return AppendFloat64(dst, WordSimilarity(args[0].Bytes, args[1].Bytes)), KindFloat64, false, nil
}

func evalShowTrgm(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("show_trgm expects 1 text argument")
	}
	return AppendShowTrgm(dst, args[0].Bytes), KindText, false, nil
}

func evalBatchSimilarity(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch similarity expects 2 text columns")
	}
	a, b := &inputs[0], &inputs[1]
	dst := out.ResetFloat64(rows)
	for i := 0; i < rows; i++ {
		if a.IsNull(i) || b.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		dst[i] = Similarity(a.BytesAt(i), b.BytesAt(i))
	}
	return nil
}

func registerPgTrgm() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "pg_trgm",
		Version:     "1.6",
		Comment:     "text similarity measurement and index searching based on trigrams",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "similarity",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalSimilarity),
			},
			{
				Name:       "word_similarity",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalWordSimilarity),
			},
			{
				Name:       "show_trgm",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalShowTrgm),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "similarity",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Func:       BatchFuncFunc(evalBatchSimilarity),
			},
		},
	})
}

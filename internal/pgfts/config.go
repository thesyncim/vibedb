package pgfts

import (
	"bytes"
	"fmt"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/tin"
)

// String returns the canonical PostgreSQL regconfig name for c.
func (c Config) String() string {
	switch c {
	case ConfigSimple:
		return "simple"
	case ConfigEnglish:
		return "english"
	case ConfigPortuguese:
		return "portuguese"
	default:
		return "unknown"
	}
}

// TINAnalyzer returns the corresponding internal/tin.Analyzer for c.
func (c Config) TINAnalyzer() tin.Analyzer {
	switch c {
	case ConfigPortuguese:
		return tin.AnalyzerPortuguese
	default:
		return tin.AnalyzerDefault
	}
}

// ParseConfig resolves a PostgreSQL regconfig name, accepting 'portuguese',
// 'simple', 'english', and their 'pg_catalog.*' schema-qualified aliases
// (case-insensitive, ignoring optional surrounding whitespace or quotes).
func ParseConfig(name string) (Config, error) {
	// Trim whitespace and optional surrounding quotes without allocating.
	s := trimASCIIWS(name)
	if len(s) >= 2 && ((s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"')) {
		s = trimASCIIWS(s[1 : len(s)-1])
	}
	// Strip optional "pg_catalog." prefix (case-insensitive).
	if len(s) > len("pg_catalog.") && eqFoldASCII(s[:len("pg_catalog.")], "pg_catalog.") {
		s = s[len("pg_catalog."):]
	}
	switch {
	case eqFoldASCII(s, "simple"):
		return ConfigSimple, nil
	case eqFoldASCII(s, "english"):
		return ConfigEnglish, nil
	case eqFoldASCII(s, "portuguese"):
		return ConfigPortuguese, nil
	default:
		return ConfigSimple, fmt.Errorf("pgfts: unsupported text search configuration %q", name)
	}
}

func trimASCIIWS(s string) string {
	i, j := 0, len(s)
	for i < j && isASCIIWS(s[i]) {
		i++
	}
	for j > i && isASCIIWS(s[j-1]) {
		j--
	}
	return s[i:j]
}

func isASCIIWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

func eqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// --- Zero-Alloc Folding Tables (exact parity with internal/tin) --------------

var scanTab [256]byte

var latinFold = [256]byte{
	0xC0: 'a', 0xC1: 'a', 0xC2: 'a', 0xC3: 'a', 0xC4: 'a', 0xC5: 'a',
	0xC6: 'a', 0xC7: 'c',
	0xC8: 'e', 0xC9: 'e', 0xCA: 'e', 0xCB: 'e',
	0xCC: 'i', 0xCD: 'i', 0xCE: 'i', 0xCF: 'i',
	0xD0: 'd', 0xD1: 'n',
	0xD2: 'o', 0xD3: 'o', 0xD4: 'o', 0xD5: 'o', 0xD6: 'o', 0xD8: 'o',
	0xD9: 'u', 0xDA: 'u', 0xDB: 'u', 0xDC: 'u',
	0xDD: 'y', 0xDE: 't', 0xDF: 's',
	0xE0: 'a', 0xE1: 'a', 0xE2: 'a', 0xE3: 'a', 0xE4: 'a', 0xE5: 'a',
	0xE6: 'a', 0xE7: 'c',
	0xE8: 'e', 0xE9: 'e', 0xEA: 'e', 0xEB: 'e',
	0xEC: 'i', 0xED: 'i', 0xEE: 'i', 0xEF: 'i',
	0xF0: 'd', 0xF1: 'n',
	0xF2: 'o', 0xF3: 'o', 0xF4: 'o', 0xF5: 'o', 0xF6: 'o', 0xF8: 'o',
	0xF9: 'u', 0xFA: 'u', 0xFB: 'u', 0xFC: 'u',
	0xFD: 'y', 0xFE: 't', 0xFF: 'y',
}

func init() {
	for c := byte('a'); c <= byte('z'); c++ {
		scanTab[c] = c
	}
	for c := byte('A'); c <= byte('Z'); c++ {
		scanTab[c] = c + ('a' - 'A')
	}
	for c := byte('0'); c <= byte('9'); c++ {
		scanTab[c] = c
	}
	scanTab['_'] = '_'
}

func isCombiningMark(r rune) bool {
	return r >= 0x0300 && r <= 0x036F
}

func foldRune(r rune) byte {
	if r < 256 {
		return latinFold[byte(r)]
	}
	return 0
}

// --- Zero-Alloc English Stopword Table (PG english.stop) ---------------------

// englishStopwords is strictly sorted lexicographically for O(log N) zero-alloc
// binary search over []byte.
var englishStopwords = [...][]byte{
	[]byte("a"), []byte("about"), []byte("above"), []byte("after"), []byte("again"),
	[]byte("against"), []byte("all"), []byte("am"), []byte("an"), []byte("and"),
	[]byte("any"), []byte("are"), []byte("as"), []byte("at"), []byte("be"),
	[]byte("because"), []byte("been"), []byte("before"), []byte("being"), []byte("below"),
	[]byte("between"), []byte("both"), []byte("but"), []byte("by"), []byte("can"),
	[]byte("did"), []byte("do"), []byte("does"), []byte("doing"), []byte("don"),
	[]byte("down"), []byte("during"), []byte("each"), []byte("few"), []byte("for"),
	[]byte("from"), []byte("further"), []byte("had"), []byte("has"), []byte("have"),
	[]byte("having"), []byte("he"), []byte("her"), []byte("here"), []byte("hers"),
	[]byte("herself"), []byte("him"), []byte("himself"), []byte("his"), []byte("how"),
	[]byte("i"), []byte("if"), []byte("in"), []byte("into"), []byte("is"),
	[]byte("it"), []byte("its"), []byte("itself"), []byte("just"), []byte("me"),
	[]byte("more"), []byte("most"), []byte("my"), []byte("myself"), []byte("no"),
	[]byte("nor"), []byte("not"), []byte("now"), []byte("of"), []byte("off"),
	[]byte("on"), []byte("once"), []byte("only"), []byte("or"), []byte("other"),
	[]byte("our"), []byte("ours"), []byte("ourselves"), []byte("out"), []byte("over"),
	[]byte("own"), []byte("s"), []byte("same"), []byte("she"), []byte("should"),
	[]byte("so"), []byte("some"), []byte("such"), []byte("t"), []byte("than"),
	[]byte("that"), []byte("the"), []byte("their"), []byte("theirs"), []byte("them"),
	[]byte("themselves"), []byte("then"), []byte("there"), []byte("these"), []byte("they"),
	[]byte("this"), []byte("those"), []byte("through"), []byte("to"), []byte("too"),
	[]byte("under"), []byte("until"), []byte("up"), []byte("very"), []byte("was"),
	[]byte("we"), []byte("were"), []byte("what"), []byte("when"), []byte("where"),
	[]byte("which"), []byte("while"), []byte("who"), []byte("whom"), []byte("why"),
	[]byte("will"), []byte("with"), []byte("you"), []byte("your"), []byte("yours"),
	[]byte("yourself"), []byte("yourselves"),
}

// IsEnglishStopword reports whether foldedWord (lowercase ASCII) is a standard
// PostgreSQL English stopword with 0 allocations.
func IsEnglishStopword(foldedWord []byte) bool {
	if len(foldedWord) == 0 || len(foldedWord) > 10 {
		return false
	}
	lo, hi := 0, len(englishStopwords)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(englishStopwords[mid], foldedWord)
		if cmp == 0 {
			return true
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return false
}

// IsStopword reports whether foldedWord is a stopword under cfg with 0 allocs.
func IsStopword(cfg Config, foldedWord []byte) bool {
	switch cfg {
	case ConfigPortuguese:
		return tin.IsPortugueseStopword(foldedWord)
	case ConfigEnglish:
		return IsEnglishStopword(foldedWord)
	default:
		return false
	}
}

// portugueseStopwordsPrefix is the sorted Portuguese stopword table mirroring
// internal/tin, used solely for O(log N) zero-alloc prefix-collision detection
// in CompileToTINQLInto (e.g. 'd:*' or 'de:*' colliding with stopwords kept by
// tin.AnalyzerPortuguese).
var portugueseStopwordsPrefix = [...][]byte{
	[]byte("a"), []byte("ao"), []byte("aos"), []byte("aquela"), []byte("aquelas"),
	[]byte("aquele"), []byte("aqueles"), []byte("aquilo"), []byte("as"), []byte("ate"),
	[]byte("com"), []byte("como"), []byte("da"), []byte("das"), []byte("de"),
	[]byte("dela"), []byte("delas"), []byte("dele"), []byte("deles"), []byte("depois"),
	[]byte("do"), []byte("dos"), []byte("e"), []byte("ela"), []byte("elas"),
	[]byte("ele"), []byte("eles"), []byte("em"), []byte("entre"), []byte("era"),
	[]byte("eram"), []byte("eramos"), []byte("essa"), []byte("essas"), []byte("esse"),
	[]byte("esses"), []byte("esta"), []byte("estamos"), []byte("estao"), []byte("estas"),
	[]byte("estava"), []byte("estavam"), []byte("estavamos"), []byte("este"), []byte("esteja"),
	[]byte("estejam"), []byte("estejamos"), []byte("estes"), []byte("esteve"), []byte("estive"),
	[]byte("estivemos"), []byte("estiver"), []byte("estivera"), []byte("estiveram"), []byte("estiveramos"),
	[]byte("estiverem"), []byte("estivermos"), []byte("estivesse"), []byte("estivessem"), []byte("estivessemos"),
	[]byte("estou"), []byte("eu"), []byte("foi"), []byte("fomos"), []byte("for"),
	[]byte("fora"), []byte("foram"), []byte("foramos"), []byte("forem"), []byte("formos"),
	[]byte("fosse"), []byte("fossem"), []byte("fossemos"), []byte("fui"), []byte("ha"),
	[]byte("haja"), []byte("hajam"), []byte("hajamos"), []byte("hao"), []byte("havemos"),
	[]byte("hei"), []byte("houve"), []byte("houvemos"), []byte("houver"), []byte("houvera"),
	[]byte("houveram"), []byte("houveramos"), []byte("houverao"), []byte("houverei"), []byte("houverem"),
	[]byte("houveremos"), []byte("houveria"), []byte("houveriam"), []byte("houveriamos"), []byte("houvermos"),
	[]byte("houvesse"), []byte("houvessem"), []byte("houvessemos"), []byte("isso"), []byte("isto"),
	[]byte("ja"), []byte("lhe"), []byte("lhes"), []byte("mais"), []byte("mas"),
	[]byte("me"), []byte("mesmo"), []byte("meu"), []byte("meus"), []byte("minha"),
	[]byte("minhas"), []byte("muito"), []byte("na"), []byte("nao"), []byte("nas"),
	[]byte("nem"), []byte("no"), []byte("nos"), []byte("nossa"), []byte("nossas"),
	[]byte("nosso"), []byte("nossos"), []byte("num"), []byte("numa"), []byte("o"),
	[]byte("os"), []byte("ou"), []byte("para"), []byte("pela"), []byte("pelas"),
	[]byte("pelo"), []byte("pelos"), []byte("por"), []byte("qual"), []byte("quando"),
	[]byte("que"), []byte("quem"), []byte("sao"), []byte("se"), []byte("seja"),
	[]byte("sejam"), []byte("sejamos"), []byte("sem"), []byte("sera"), []byte("serao"),
	[]byte("serei"), []byte("seremos"), []byte("seria"), []byte("seriam"), []byte("seriamos"),
	[]byte("seu"), []byte("seus"), []byte("so"), []byte("somos"), []byte("sou"),
	[]byte("sua"), []byte("suas"), []byte("tambem"), []byte("te"), []byte("tem"),
	[]byte("temos"), []byte("tenha"), []byte("tenham"), []byte("tenhamos"), []byte("tenho"),
	[]byte("tera"), []byte("terao"), []byte("terei"), []byte("teremos"), []byte("teria"),
	[]byte("teriam"), []byte("teriamos"), []byte("teu"), []byte("teus"), []byte("teve"),
	[]byte("tinha"), []byte("tinham"), []byte("tinhamos"), []byte("tive"), []byte("tivemos"),
	[]byte("tiver"), []byte("tivera"), []byte("tiveram"), []byte("tiveramos"), []byte("tiverem"),
	[]byte("tivermos"), []byte("tivesse"), []byte("tivessem"), []byte("tivessemos"), []byte("tu"),
	[]byte("tua"), []byte("tuas"), []byte("um"), []byte("uma"), []byte("voce"),
	[]byte("voces"), []byte("vos"),
}

// hasPortugueseStopwordWithPrefix reports whether any Portuguese stopword
// starts with prefix (0 allocs, O(log N) lower-bound binary search).
func hasPortugueseStopwordWithPrefix(prefix []byte) bool {
	if len(prefix) == 0 || len(prefix) > 12 {
		return false
	}
	lo, hi := 0, len(portugueseStopwordsPrefix)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(portugueseStopwordsPrefix[mid], prefix) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(portugueseStopwordsPrefix) && bytes.HasPrefix(portugueseStopwordsPrefix[lo], prefix)
}

// --- Zero-Alloc English Porter Stemmer ---------------------------------------

func isENConsonant(w []byte, i int) bool {
	switch w[i] {
	case 'a', 'e', 'i', 'o', 'u':
		return false
	case 'y':
		if i == 0 {
			return true
		}
		return !isENConsonant(w, i-1)
	default:
		return true
	}
}

// enMeasure computes Porter's consonant-sequence measure m for w[:end].
func enMeasure(w []byte, end int) int {
	m := 0
	i := 0
	for i < end && isENConsonant(w, i) {
		i++
	}
	for i < end {
		for i < end && !isENConsonant(w, i) {
			i++
		}
		if i >= end {
			break
		}
		for i < end && isENConsonant(w, i) {
			i++
		}
		m++
	}
	return m
}

func enHasVowel(w []byte, end int) bool {
	for i := 0; i < end; i++ {
		if !isENConsonant(w, i) {
			return true
		}
	}
	return false
}

func enDoubleConsonant(w []byte, end int) bool {
	if end < 2 {
		return false
	}
	return w[end-1] == w[end-2] && isENConsonant(w, end-1)
}

// enCVC reports whether w[:end] ends with a short syllable: consonant-vowel-
// consonant (not ending in w, x, y), or a 2-letter vowel-consonant word start
// per Snowball/Porter2 (protecting "ate", "use", "age", "ice" from losing -e).
func enCVC(w []byte, end int) bool {
	if end == 2 {
		return !isENConsonant(w, 0) && isENConsonant(w, 1)
	}
	if end < 3 {
		return false
	}
	if !isENConsonant(w, end-1) || isENConsonant(w, end-2) || !isENConsonant(w, end-3) {
		return false
	}
	c := w[end-1]
	return c != 'w' && c != 'x' && c != 'y'
}

func hasSuffixStr(w []byte, suf string) bool {
	if len(w) < len(suf) {
		return false
	}
	base := len(w) - len(suf)
	for i := 0; i < len(suf); i++ {
		if w[base+i] != suf[i] {
			return false
		}
	}
	return true
}

func replaceSuffix(w []byte, sufLen int, repl string) []byte {
	w = w[:len(w)-sufLen]
	return append(w, repl...)
}

type enStemRule struct {
	suf  string
	repl string
}

var enStep2Rules = [...]enStemRule{
	{"ational", "ate"},
	{"tional", "tion"},
	{"enci", "ence"},
	{"anci", "ance"},
	{"izer", "ize"},
	{"bli", "ble"},
	{"alli", "al"},
	{"entli", "ent"},
	{"eli", "e"},
	{"ousli", "ous"},
	{"ization", "ize"},
	{"ation", "ate"},
	{"ator", "ate"},
	{"alism", "al"},
	{"iveness", "ive"},
	{"fulness", "ful"},
	{"ousness", "ous"},
	{"aliti", "al"},
	{"iviti", "ive"},
	{"biliti", "ble"},
	{"logi", "log"},
}

var enStep3Rules = [...]enStemRule{
	{"icate", "ic"},
	{"ative", ""},
	{"alize", "al"},
	{"iciti", "ic"},
	{"ical", "ic"},
	{"ful", ""},
	{"ness", ""},
}

var enStep4Suffixes = [...]string{
	"al", "ance", "ence", "er", "ic", "able", "ible", "ant",
	"ement", "ment", "ent", "ou", "ism", "ate", "iti", "ous",
	"ive", "ize",
}

// stemEnglishInPlace runs the classic Porter stemmer in place on a lowercase
// ASCII word slice with 0 heap allocations. Numeric/identifier tokens and
// words shorter than 3 bytes pass through untouched.
func stemEnglishInPlace(w []byte) []byte {
	if len(w) < 3 {
		return w
	}
	for _, b := range w {
		if b < 'a' || b > 'z' {
			return w
		}
	}

	// Step 1a: plurals.
	if hasSuffixStr(w, "sses") {
		w = w[:len(w)-2]
	} else if hasSuffixStr(w, "ies") {
		w = w[:len(w)-2]
	} else if !hasSuffixStr(w, "ss") && w[len(w)-1] == 's' {
		w = w[:len(w)-1]
	}

	// Step 1b: -eed, -ed, -ing.
	step1bExtra := false
	if hasSuffixStr(w, "eed") {
		stem := len(w) - 3
		if enMeasure(w, stem) > 0 {
			w = w[:len(w)-1]
		}
	} else if hasSuffixStr(w, "ed") {
		stem := len(w) - 2
		if enHasVowel(w, stem) {
			w = w[:stem]
			step1bExtra = true
		}
	} else if hasSuffixStr(w, "ing") {
		stem := len(w) - 3
		if enHasVowel(w, stem) {
			w = w[:stem]
			step1bExtra = true
		}
	}

	if step1bExtra {
		if hasSuffixStr(w, "at") || hasSuffixStr(w, "bl") || hasSuffixStr(w, "iz") {
			w = append(w, 'e')
		} else if enDoubleConsonant(w, len(w)) {
			last := w[len(w)-1]
			if last != 'l' && last != 's' && last != 'z' {
				w = w[:len(w)-1]
			}
		} else if enMeasure(w, len(w)) == 1 && enCVC(w, len(w)) {
			w = append(w, 'e')
		}
	}

	// Step 1c: trailing -y -> -i when stem contains a vowel.
	if len(w) > 1 && w[len(w)-1] == 'y' && enHasVowel(w, len(w)-1) {
		w[len(w)-1] = 'i'
	}

	// Step 2: double suffixes.
	if len(w) >= 4 {
		for _, rule := range enStep2Rules {
			if hasSuffixStr(w, rule.suf) {
				stem := len(w) - len(rule.suf)
				if enMeasure(w, stem) > 0 {
					w = replaceSuffix(w, len(rule.suf), rule.repl)
				}
				break
			}
		}
	}

	// Step 3: -icate, -ative, -alize, -iciti, -ical, -ful, -ness.
	if len(w) >= 4 {
		for _, rule := range enStep3Rules {
			if hasSuffixStr(w, rule.suf) {
				stem := len(w) - len(rule.suf)
				if enMeasure(w, stem) > 0 {
					w = replaceSuffix(w, len(rule.suf), rule.repl)
				}
				break
			}
		}
	}

	// Step 4: derivational suffixes in m > 1.
	if len(w) >= 4 {
		matched := false
		if hasSuffixStr(w, "ion") {
			stem := len(w) - 3
			if stem > 0 && (w[stem-1] == 's' || w[stem-1] == 't') && enMeasure(w, stem) > 1 {
				w = w[:stem]
			}
			matched = true
		}
		if !matched {
			for _, suf := range enStep4Suffixes {
				if hasSuffixStr(w, suf) {
					stem := len(w) - len(suf)
					if enMeasure(w, stem) > 1 {
						w = w[:stem]
					}
					break
				}
			}
		}
	}

	// Step 5a: trailing -e.
	if len(w) > 1 && w[len(w)-1] == 'e' {
		stem := len(w) - 1
		m := enMeasure(w, stem)
		if m > 1 || (m == 1 && !enCVC(w, stem)) {
			w = w[:stem]
		}
	}

	// Step 5b: -ll -> -l when m > 1.
	if len(w) > 2 && w[len(w)-1] == 'l' && w[len(w)-2] == 'l' && enMeasure(w, len(w)) > 1 {
		w = w[:len(w)-1]
	}

	return w
}

// --- Zero-Alloc Multi-Config Query Tokenizers --------------------------------

// tokenizeQueryText analyzes text under cfg and appends surviving (lexeme, raw,
// 1-based pos) tuples into dst.scratch.toks and dst.Arena with 0 allocs warm.
// When keepStopwords is true, stopwords are retained (used for prefix terms).
func tokenizeQueryText(dst *TSQuery, cfg Config, text string, keepStopwords bool) int {
	start := len(dst.scratch.toks)

	if cfg == ConfigPortuguese {
		// Delegate Portuguese tokenization + stemming directly to internal/tin
		// so stemmer and position numbering match tin.Index bit-for-bit.
		// We scan folded raw words in lockstep so RawOff/RawLen is preserved
		// for CompileToTINQLInto (preventing double-stemming in tin.ParseTINQL).
		var rawBuf [128]byte
		raw := rawBuf[:0]
		var pos uint32

		flush := func() {
			if len(raw) == 0 {
				return
			}
			pos++
			if !keepStopwords && tin.IsPortugueseStopword(raw) {
				raw = raw[:0]
				return
			}
			rawOff := uint32(len(dst.Arena))
			dst.Arena = append(dst.Arena, raw...)
			rawLen := uint32(len(raw))

			// Stem via internal/tin without string allocation: pass raw bytes
			// through PortugueseAnalyzer{RemoveStopwords: false}.TokenizeBytesInto
			// using caller-owned scratch slices.
			dst.scratch.portToks, dst.scratch.portArena = (tin.PortugueseAnalyzer{RemoveStopwords: false}).TokenizeBytesInto(
				dst.Arena[rawOff:rawOff+rawLen], dst.scratch.portToks, dst.scratch.portArena,
			)
			var lexBytes []byte
			if len(dst.scratch.portToks) > 0 {
				pt := dst.scratch.portToks[0]
				lexBytes = dst.scratch.portArena[pt.ArenaOff : pt.ArenaOff+pt.ArenaLen]
			} else {
				lexBytes = dst.Arena[rawOff : rawOff+rawLen]
			}
			lexOff := uint32(len(dst.Arena))
			dst.Arena = append(dst.Arena, lexBytes...)
			dst.scratch.toks = append(dst.scratch.toks, queryTok{
				lexOff: lexOff,
				lexLen: uint32(len(lexBytes)),
				rawOff: rawOff,
				rawLen: rawLen,
				pos:    pos,
			})
			raw = raw[:0]
		}

		for i, n := 0, len(text); i < n; {
			c := text[i]
			if c < utf8.RuneSelf {
				if b := scanTab[c]; b != 0 {
					raw = append(raw, b)
				} else {
					flush()
				}
				i++
				continue
			}
			r, size := utf8.DecodeRuneInString(text[i:])
			i += size
			if isCombiningMark(r) {
				continue
			}
			if f := foldRune(r); f != 0 {
				raw = append(raw, f)
				continue
			}
			if r == utf8.RuneError && size <= 1 {
				flush()
				continue
			}
			l := unicode.ToLower(r)
			if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
				flush()
				continue
			}
			var enc [utf8.UTFMax]byte
			en := utf8.EncodeRune(enc[:], l)
			raw = append(raw, enc[:en]...)
		}
		flush()
		return len(dst.scratch.toks) - start
	}

	// ConfigSimple and ConfigEnglish.
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		pos++
		if cfg == ConfigEnglish && !keepStopwords && IsEnglishStopword(w) {
			w = w[:0]
			return
		}
		rawOff := uint32(len(dst.Arena))
		dst.Arena = append(dst.Arena, w...)
		rawLen := uint32(len(w))

		var lexOff, lexLen uint32
		if cfg == ConfigEnglish {
			stemmed := stemEnglishInPlace(w)
			lexOff = uint32(len(dst.Arena))
			dst.Arena = append(dst.Arena, stemmed...)
			lexLen = uint32(len(stemmed))
		} else {
			// ConfigSimple: lexeme equals folded raw bytes; alias the same arena span.
			lexOff = rawOff
			lexLen = rawLen
		}
		dst.scratch.toks = append(dst.scratch.toks, queryTok{
			lexOff: lexOff,
			lexLen: lexLen,
			rawOff: rawOff,
			rawLen: rawLen,
			pos:    pos,
		})
		w = w[:0]
	}

	for i, n := 0, len(text); i < n; {
		c := text[i]
		if c < utf8.RuneSelf {
			if b := scanTab[c]; b != 0 {
				w = append(w, b)
			} else {
				flush()
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldRune(r); f != 0 {
			w = append(w, f)
			continue
		}
		if r == utf8.RuneError && size <= 1 {
			flush()
			continue
		}
		l := unicode.ToLower(r)
		if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
			flush()
			continue
		}
		var enc [utf8.UTFMax]byte
		en := utf8.EncodeRune(enc[:], l)
		w = append(w, enc[:en]...)
	}
	flush()
	return len(dst.scratch.toks) - start
}

// tokenizeQueryBytes is the []byte twin of tokenizeQueryText (used for unescaped
// quoted lexemes in ToTSQueryInto without allocating a Go string).
func tokenizeQueryBytes(dst *TSQuery, cfg Config, text []byte, keepStopwords bool) int {
	start := len(dst.scratch.toks)

	var rawBuf [128]byte
	raw := rawBuf[:0]
	var pos uint32

	flush := func() {
		if len(raw) == 0 {
			return
		}
		pos++
		if !keepStopwords && IsStopword(cfg, raw) {
			raw = raw[:0]
			return
		}
		rawOff := uint32(len(dst.Arena))
		dst.Arena = append(dst.Arena, raw...)
		rawLen := uint32(len(raw))

		var lexOff, lexLen uint32
		switch cfg {
		case ConfigPortuguese:
			dst.scratch.portToks, dst.scratch.portArena = (tin.PortugueseAnalyzer{RemoveStopwords: false}).TokenizeBytesInto(
				dst.Arena[rawOff:rawOff+rawLen], dst.scratch.portToks, dst.scratch.portArena,
			)
			var lexBytes []byte
			if len(dst.scratch.portToks) > 0 {
				pt := dst.scratch.portToks[0]
				lexBytes = dst.scratch.portArena[pt.ArenaOff : pt.ArenaOff+pt.ArenaLen]
			} else {
				lexBytes = dst.Arena[rawOff : rawOff+rawLen]
			}
			lexOff = uint32(len(dst.Arena))
			dst.Arena = append(dst.Arena, lexBytes...)
			lexLen = uint32(len(lexBytes))
		case ConfigEnglish:
			stemmed := stemEnglishInPlace(raw)
			lexOff = uint32(len(dst.Arena))
			dst.Arena = append(dst.Arena, stemmed...)
			lexLen = uint32(len(stemmed))
		default:
			lexOff = rawOff
			lexLen = rawLen
		}
		dst.scratch.toks = append(dst.scratch.toks, queryTok{
			lexOff: lexOff,
			lexLen: lexLen,
			rawOff: rawOff,
			rawLen: rawLen,
			pos:    pos,
		})
		raw = raw[:0]
	}

	for i, n := 0, len(text); i < n; {
		c := text[i]
		if c < utf8.RuneSelf {
			if b := scanTab[c]; b != 0 {
				raw = append(raw, b)
			} else {
				flush()
			}
			i++
			continue
		}
		r, size := utf8.DecodeRune(text[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldRune(r); f != 0 {
			raw = append(raw, f)
			continue
		}
		if r == utf8.RuneError && size <= 1 {
			flush()
			continue
		}
		l := unicode.ToLower(r)
		if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
			flush()
			continue
		}
		var enc [utf8.UTFMax]byte
		en := utf8.EncodeRune(enc[:], l)
		raw = append(raw, enc[:en]...)
	}
	flush()
	return len(dst.scratch.toks) - start
}

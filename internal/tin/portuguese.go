package tin

import (
	"bytes"
	"unicode"
	"unicode/utf8"
)

// Analyzer selects the text normalization and stemming pipeline used by an Index.
// The zero value (AnalyzerDefault) preserves TIN's exact PlanetScale-compatible
// case- and Latin-1 accent-folding tokenizer with zero overhead.
type Analyzer uint8

const (
	// AnalyzerDefault is TIN's standard case + Latin-1 accent folding tokenizer.
	AnalyzerDefault Analyzer = iota
	// AnalyzerPortuguese applies Portuguese diacritic folding (including NFD
	// combining marks) and Snowball/RSLP Portuguese legal stemming while keeping
	// all words (safe for TINQL phrases and operators).
	AnalyzerPortuguese
	// AnalyzerPortugueseStop applies Portuguese diacritic folding, removes
	// Portuguese stopwords, and applies Snowball/RSLP Portuguese legal stemming.
	AnalyzerPortugueseStop
)

// String returns the canonical name of a.
func (a Analyzer) String() string {
	switch a {
	case AnalyzerDefault:
		return "default"
	case AnalyzerPortuguese:
		return "portuguese"
	case AnalyzerPortugueseStop:
		return "portuguese_stop"
	default:
		return "unknown"
	}
}

// PortToken is one analyzed Portuguese token emitted by PortugueseAnalyzer.
// TextSpan locates the stemmed ASCII token bytes inside the caller's arena slice
// without allocating Go strings.
type PortToken struct {
	Hash     uint64
	Pos      uint32
	ArenaOff uint32
	ArenaLen uint32
}

// PortugueseAnalyzer performs pure-Go, zero-allocation Portuguese diacritic
// folding (áàâã→a, éê→e, í→i, óôõ→o, úü→u, ç→c, plus NFD combining marks),
// optional Portuguese stopword filtering, and Snowball/RSLP suffix stemming.
type PortugueseAnalyzer struct {
	// RemoveStopwords drops common Portuguese function words (de, da, do, que, ...)
	// before stemming.
	RemoveStopwords bool
}

// NewIndexWithAnalyzer returns an empty Index configured to analyze documents
// and queries with a. Passing AnalyzerDefault produces an index identical to
// NewIndex().
func NewIndexWithAnalyzer(a Analyzer) *Index {
	ix := NewIndex()
	ix.analyzer = a
	return ix
}

// Analyzer returns the text analyzer configured on ix.
func (ix *Index) Analyzer() Analyzer {
	return ix.analyzer
}

// FoldTermWithAnalyzer normalizes one query term under a, returning its FNV-1a
// token hash and the number of emitted tokens (0 if empty or dropped stopword).
func FoldTermWithAnalyzer(term string, a Analyzer) (hash uint64, n int) {
	if a == AnalyzerDefault {
		return FoldTerm(term)
	}
	removeStop := a == AnalyzerPortugueseStop
	scanPortugueseString(term, removeStop, nil, func(h uint64, _ uint32, _ []byte) {
		if n == 0 {
			hash = h
		}
		n++
	})
	return hash, n
}

// ParseNaturalQuery builds a BM25 OR query from free-text input using ix's
// configured analyzer (ignoring punctuation and, under AnalyzerPortugueseStop,
// dropping stopwords cleanly). Useful for hybrid retrieval pipelines.
func (ix *Index) ParseNaturalQuery(text string) Query {
	var kids []Query
	if ix.analyzer == AnalyzerDefault {
		scanString(text, func(h uint64, _ uint32) {
			kids = append(kids, Query{Op: OpTerm, Term: h})
		})
	} else {
		removeStop := ix.analyzer == AnalyzerPortugueseStop
		scanPortugueseString(text, removeStop, nil, func(h uint64, _ uint32, _ []byte) {
			kids = append(kids, Query{Op: OpTerm, Term: h})
		})
	}
	switch len(kids) {
	case 0:
		return Query{Op: OpOr}
	case 1:
		return kids[0]
	default:
		return Query{Op: OpOr, Kids: kids}
	}
}

// UnaccentInto appends the lowercased, diacritic-folded ASCII/UTF-8 bytes of src
// into dst with 0 B/op, 0 allocs/op when cap(dst) suffices. Handles both NFC
// precomposed Portuguese runes and NFD combining diacritical marks (U+0300..U+036F).
func UnaccentInto(dst []byte, src string) []byte {
	for i := 0; i < len(src); {
		c := src[i]
		if c < utf8.RuneSelf {
			dst = append(dst, foldByte(c))
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(src[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldPortugueseRune(r); f != 0 {
			dst = append(dst, f)
			continue
		}
		l := unicode.ToLower(r)
		var enc [utf8.UTFMax]byte
		n := utf8.EncodeRune(enc[:], l)
		dst = append(dst, enc[:n]...)
	}
	return dst
}

// StemInto normalizes (lowercases + unaccents) a single Portuguese word and
// appends its Snowball/RSLP stem to dst with 0 B/op, 0 allocs/op when cap(dst) suffices.
func StemInto(dst []byte, word string) []byte {
	var stack [128]byte
	buf := stack[:0]
	for i := 0; i < len(word); {
		c := word[i]
		if c < utf8.RuneSelf {
			if b := foldByte(c); wordClass[b] {
				buf = append(buf, b)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(word[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldPortugueseRune(r); f != 0 {
			buf = append(buf, f)
			continue
		}
		l := unicode.ToLower(r)
		if unicode.IsLetter(l) || unicode.IsDigit(l) {
			var enc [utf8.UTFMax]byte
			n := utf8.EncodeRune(enc[:], l)
			buf = append(buf, enc[:n]...)
		}
	}
	stemmed := stemPortugueseInPlace(buf)
	return append(dst, stemmed...)
}

// TokenizeInto tokenizes text using the Portuguese unaccent + optional stopword
// + Snowball/RSLP stemmer pipeline, appending tokens to dst and their stemmed
// spellings into arena. Warm calls with pre-sized dst and arena execute with
// 0 B/op, 0 allocs/op.
func (a PortugueseAnalyzer) TokenizeInto(text string, dst []PortToken, arena []byte) ([]PortToken, []byte) {
	return a.TokenizeCachedInto(text, dst, arena, nil)
}

// TokenizeCachedInto is TokenizeInto with a caller-owned word cache: each
// distinct word is checked against the stopword list and stemmed once, and
// later occurrences reuse the result. The tokens are identical to
// TokenizeInto's. A nil cache analyses every occurrence.
func (a PortugueseAnalyzer) TokenizeCachedInto(text string, dst []PortToken, arena []byte, cache *PortWordCache) ([]PortToken, []byte) {
	dst = dst[:0]
	arena = arena[:0]
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		if cache != nil && len(w) <= portWordCacheMaxWord {
			stem, h, stop := cache.analyze(w, a.RemoveStopwords)
			if !stop {
				off := uint32(len(arena))
				arena = append(arena, stem...)
				dst = append(dst, PortToken{Hash: h, Pos: pos, ArenaOff: off, ArenaLen: uint32(len(stem))})
			}
			pos++
			w = w[:0]
			return
		}
		if a.RemoveStopwords && IsPortugueseStopword(w) {
			w = w[:0]
			pos++
			return
		}
		stemmed := stemPortugueseInPlace(w)
		off := uint32(len(arena))
		arena = append(arena, stemmed...)
		h := hashBytesFNV1a(stemmed)
		dst = append(dst, PortToken{
			Hash:     h,
			Pos:      pos,
			ArenaOff: off,
			ArenaLen: uint32(len(stemmed)),
		})
		pos++
		w = w[:0]
	}

	i, n := 0, len(text)
	for i < n {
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
		if f := foldPortugueseRune(r); f != 0 {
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
	return dst, arena
}

// TokenizeBytesInto is the []byte twin of TokenizeInto, executing with
// 0 B/op, 0 allocs/op on warm caller-owned buffers.
func (a PortugueseAnalyzer) TokenizeBytesInto(text []byte, dst []PortToken, arena []byte) ([]PortToken, []byte) {
	return a.TokenizeBytesCachedInto(text, dst, arena, nil)
}

// TokenizeBytesCachedInto is the []byte twin of TokenizeCachedInto.
func (a PortugueseAnalyzer) TokenizeBytesCachedInto(text []byte, dst []PortToken, arena []byte, cache *PortWordCache) ([]PortToken, []byte) {
	dst = dst[:0]
	arena = arena[:0]
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		if cache != nil && len(w) <= portWordCacheMaxWord {
			stem, h, stop := cache.analyze(w, a.RemoveStopwords)
			if !stop {
				off := uint32(len(arena))
				arena = append(arena, stem...)
				dst = append(dst, PortToken{Hash: h, Pos: pos, ArenaOff: off, ArenaLen: uint32(len(stem))})
			}
			pos++
			w = w[:0]
			return
		}
		if a.RemoveStopwords && IsPortugueseStopword(w) {
			w = w[:0]
			pos++
			return
		}
		stemmed := stemPortugueseInPlace(w)
		off := uint32(len(arena))
		arena = append(arena, stemmed...)
		h := hashBytesFNV1a(stemmed)
		dst = append(dst, PortToken{
			Hash:     h,
			Pos:      pos,
			ArenaOff: off,
			ArenaLen: uint32(len(stemmed)),
		})
		pos++
		w = w[:0]
	}

	i, n := 0, len(text)
	for i < n {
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
		r, size := utf8.DecodeRune(text[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldPortugueseRune(r); f != 0 {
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
	return dst, arena
}

// scanPortugueseString streams (hash, pos, spelling) pairs for tin.Index.Add
// and query parsing under AnalyzerPortuguese / AnalyzerPortugueseStop.
func scanPortugueseString(text string, removeStop bool, spell *[]byte, emit func(hash uint64, pos uint32, spelling []byte)) {
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		if removeStop && IsPortugueseStopword(w) {
			w = w[:0]
			pos++
			return
		}
		stemmed := stemPortugueseInPlace(w)
		h := hashBytesFNV1a(stemmed)
		var sp []byte
		if spell != nil {
			mark := len(*spell)
			*spell = append(*spell, stemmed...)
			sp = (*spell)[mark:]
		}
		emit(h, pos, sp)
		pos++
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
		if f := foldPortugueseRune(r); f != 0 {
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
}

// scanPortugueseBytes is the []byte twin of scanPortugueseString for tin.Index.AddBytes.
func scanPortugueseBytes(text []byte, removeStop bool, spell *[]byte, emit func(hash uint64, pos uint32, spelling []byte)) {
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		if removeStop && IsPortugueseStopword(w) {
			w = w[:0]
			pos++
			return
		}
		stemmed := stemPortugueseInPlace(w)
		h := hashBytesFNV1a(stemmed)
		var sp []byte
		if spell != nil {
			mark := len(*spell)
			*spell = append(*spell, stemmed...)
			sp = (*spell)[mark:]
		}
		emit(h, pos, sp)
		pos++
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
		r, size := utf8.DecodeRune(text[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldPortugueseRune(r); f != 0 {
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
}

func hashBytesFNV1a(b []byte) uint64 {
	var h uint64 = fnvOffset
	for _, c := range b {
		h = mix(h, c)
	}
	return h
}

func isCombiningMark(r rune) bool {
	return r >= 0x0300 && r <= 0x036F
}

func foldPortugueseRune(r rune) byte {
	if r < 256 {
		return latinFold[byte(r)]
	}
	return 0
}

// --- Zero-Alloc Portuguese Stopword Table ------------------------------------

// portugueseStopwords is sorted lexicographically (unaccented, lowercase ASCII)
// for O(log N) zero-allocation binary search over []byte without string conversion.
var portugueseStopwords = [...][]byte{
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

// IsPortugueseStopword reports whether foldedWord (lowercase, unaccented ASCII)
// is a common Portuguese stopword with 0 allocations.
func IsPortugueseStopword(foldedWord []byte) bool {
	if len(foldedWord) == 0 || len(foldedWord) > 12 {
		return false
	}
	lo, hi := 0, len(portugueseStopwords)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(portugueseStopwords[mid], foldedWord)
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

// --- Zero-Alloc RSLP-Plural + Snowball Portuguese Stemmer --------------------

func isPTVowel(b byte) bool {
	return b == 'a' || b == 'e' || b == 'i' || b == 'o' || b == 'u'
}

func ptRegions(w []byte) (r1, r2, rv int) {
	n := len(w)
	r1, r2, rv = n, n, n

	// R1: after first non-vowel following a vowel.
	for i := 1; i < n; i++ {
		if !isPTVowel(w[i]) && isPTVowel(w[i-1]) {
			r1 = i + 1
			break
		}
	}
	// R2: after first non-vowel following a vowel in R1.
	for i := r1 + 1; i < n; i++ {
		if !isPTVowel(w[i]) && isPTVowel(w[i-1]) {
			r2 = i + 1
			break
		}
	}
	// RV per Snowball Portuguese.
	if n >= 3 {
		if !isPTVowel(w[1]) {
			for i := 2; i < n; i++ {
				if isPTVowel(w[i]) {
					rv = i + 1
					break
				}
			}
		} else if isPTVowel(w[0]) && isPTVowel(w[1]) {
			for i := 2; i < n; i++ {
				if !isPTVowel(w[i]) {
					rv = i + 1
					break
				}
			}
		} else {
			rv = 3
		}
	}
	return r1, r2, rv
}

func hasSuffixBytes(w []byte, suf string) bool {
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

func eqBytesStr(w []byte, s string) bool {
	if len(w) != len(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if w[i] != s[i] {
			return false
		}
	}
	return true
}

func isPluralException(w []byte) bool {
	switch len(w) {
	case 3:
		return eqBytesStr(w, "mes") || eqBytesStr(w, "gas")
	case 4:
		return eqBytesStr(w, "mais") || eqBytesStr(w, "pais") || eqBytesStr(w, "dois") ||
			eqBytesStr(w, "tres") || eqBytesStr(w, "seis") || eqBytesStr(w, "cais") ||
			eqBytesStr(w, "pois") || eqBytesStr(w, "onus")
	case 5:
		return eqBytesStr(w, "menos") || eqBytesStr(w, "antes") || eqBytesStr(w, "atras") ||
			eqBytesStr(w, "lapis") || eqBytesStr(w, "bonus")
	case 6:
		return eqBytesStr(w, "apenas") || eqBytesStr(w, "depois") || eqBytesStr(w, "onibus")
	case 7:
		return eqBytesStr(w, "atraves") || eqBytesStr(w, "simples")
	}
	return false
}

// rslpPluralInPlace performs RSLP Portuguese plural reduction in place on w.
func rslpPluralInPlace(w []byte) []byte {
	n := len(w)
	if n <= 3 || w[n-1] != 's' || isPluralException(w) {
		return w
	}
	// -oes -> -ao (indemnizacoes -> indemnizacao, resolucoes -> resolucao, acoes -> acao)
	if n >= 5 && hasSuffixBytes(w, "oes") {
		w[n-3] = 'a'
		w[n-2] = 'o'
		return w[:n-1]
	}
	// -aes -> -ao (tabeliaes -> tabeliao, caes -> cao)
	if n >= 5 && hasSuffixBytes(w, "aes") {
		w[n-2] = 'o'
		return w[:n-1]
	}
	// -ais -> -al (tribunais -> tribunal, contratuais -> contratual, processuais -> processual)
	if n >= 5 && hasSuffixBytes(w, "ais") {
		w[n-2] = 'l'
		return w[:n-1]
	}
	// -eis -> -el (imoveis -> imovel, responsaveis -> responsavel)
	if n >= 5 && hasSuffixBytes(w, "eis") {
		w[n-2] = 'l'
		return w[:n-1]
	}
	// -ois -> -ol (espanhois -> espanhol, farois -> farol)
	if n >= 5 && hasSuffixBytes(w, "ois") {
		w[n-2] = 'l'
		return w[:n-1]
	}
	// -is -> -il (civis -> civil, fuzis -> fuzil)
	if n >= 5 && hasSuffixBytes(w, "is") && !isPTVowel(w[n-3]) {
		w[n-1] = 'l'
		return w
	}
	// -ns -> -m (bens -> bem, ordens -> ordem, fins -> fim)
	if n >= 4 && hasSuffixBytes(w, "ns") {
		w[n-2] = 'm'
		return w[:n-1]
	}
	// -res / -zes -> -r / -z (credores -> credor, juizes -> juiz, autores -> autor)
	if n >= 5 && (hasSuffixBytes(w, "res") || hasSuffixBytes(w, "zes")) {
		return w[:n-2]
	}
	// -ses (not -sses like interesses) -> -s (meses -> mes, paises -> pais)
	if n >= 5 && hasSuffixBytes(w, "ses") && w[n-4] != 's' {
		return w[:n-2]
	}
	// Generic trailing -s (avoid double -ss or Latin -us nouns).
	if w[n-2] != 's' && w[n-2] != 'u' {
		return w[:n-1]
	}
	return w
}

type stemRule struct {
	suf     string
	repl    string
	region  uint8 // 1=R1, 2=R2, 3=RV
	minStem int
}

// step1NominalRules covers Portuguese nominal, legal, and derivational suffixes
// ordered longest-match-first.
var step1NominalRules = [...]stemRule{
	{"ativamente", "", 1, 3},
	{"avelmente", "", 1, 3},
	{"ivelmente", "", 1, 3},
	{"abilidade", "", 1, 3},
	{"ibilidade", "", 1, 3},
	{"ivamente", "", 1, 3},
	{"amento", "", 1, 3},
	{"imento", "", 1, 3},
	{"amente", "", 1, 3},
	{"adoras", "", 2, 3},
	{"adores", "", 2, 3},
	{"ancias", "", 2, 3},
	{"encias", "", 2, 3},
	{"idades", "", 1, 3},
	{"logias", "log", 2, 3},
	{"mento", "", 1, 3},
	{"mente", "", 1, 3},
	{"idade", "", 1, 3},
	{"adora", "", 2, 3},
	{"ancia", "", 2, 3},
	{"encia", "", 2, 3},
	{"logia", "log", 2, 3},
	{"acao", "", 1, 3},
	{"icao", "", 1, 3},
	{"ucao", "", 1, 3},
	{"ador", "", 2, 3},
	{"ante", "", 2, 3},
	{"avel", "", 2, 3},
	{"ivel", "", 2, 3},
	{"ario", "", 2, 3},
	{"aria", "", 2, 3},
	{"orio", "", 2, 3},
	{"oria", "", 2, 3},
	{"ista", "", 2, 3},
	{"ismo", "", 2, 3},
	{"cao", "", 1, 3},
	{"ivo", "", 2, 3},
	{"iva", "", 2, 3},
	{"oso", "", 2, 3},
	{"osa", "", 2, 3},
	{"ico", "", 2, 3},
	{"ica", "", 2, 3},
	{"eza", "", 2, 3},
	{"ura", "", 2, 3},
	{"ez", "", 2, 3},
}

// step2VerbRules covers Snowball Portuguese verb inflections in RV, ordered
// longest-match-first.
var step2VerbRules = [...]string{
	"ariamos", "eriamos", "iriamos",
	"assemos", "essemos", "issemos",
	"aramos", "eramos", "iramos", "avamos",
	"ariam", "eriam", "iriam",
	"assem", "essem", "issem",
	"armos", "ermos", "irmos",
	"iamos",
	"ando", "endo", "indo",
	"aram", "eram", "iram", "avam",
	"aria", "eria", "iria",
	"asse", "esse", "isse",
	"aste", "este", "iste",
	"amos", "emos", "imos",
	"arei", "erei", "irei",
	"arao", "erao", "irao",
	"ado", "ada", "ido", "ida",
	"ava", "iam", "ara", "era", "ira", "iou", "eou",
	"ar", "er", "ir", "ou", "ia",
}

// stemPortugueseInPlace stems a lowercase, unaccented ASCII Portuguese token in
// place with 0 allocations. Numeric and short (< 4 byte) tokens pass through untouched.
func stemPortugueseInPlace(w []byte) []byte {
	if len(w) < 4 {
		return w
	}
	// Do not stem purely numeric or identifier-like tokens containing digits/underscores.
	for _, b := range w {
		if b < 'a' || b > 'z' {
			return w
		}
	}

	// Step 0: RSLP plural normalization.
	w = rslpPluralInPlace(w)
	if len(w) < 4 {
		return w
	}

	r1, r2, rv := ptRegions(w)

	// Step 1: Nominal & derivational suffixes.
	step1Done := false
	for _, rule := range step1NominalRules {
		if !hasSuffixBytes(w, rule.suf) {
			continue
		}
		stemLen := len(w) - len(rule.suf)
		if stemLen < rule.minStem {
			continue
		}
		var bound int
		switch rule.region {
		case 1:
			bound = r1
		case 2:
			bound = r2
		default:
			bound = rv
		}
		if stemLen < bound {
			continue
		}
		w = w[:stemLen]
		if len(rule.repl) > 0 {
			w = append(w, rule.repl...)
		}
		step1Done = true
		break
	}

	// Step 2: Verb inflections (Snowball PT: only if Step 1 did not fire).
	step2Done := false
	if !step1Done {
		for _, suf := range step2VerbRules {
			if !hasSuffixBytes(w, suf) {
				continue
			}
			stemLen := len(w) - len(suf)
			if stemLen < 3 || stemLen < rv {
				continue
			}
			w = w[:stemLen]
			step2Done = true
			break
		}
	}

	// Step 3: Residual vowel removal in RV (Snowball PT Steps 4 & 5).
	if !step1Done && !step2Done && len(w) >= 4 {
		last := w[len(w)-1]
		if (last == 'a' || last == 'e' || last == 'i' || last == 'o') && len(w)-1 >= rv && len(w)-1 >= 3 {
			w = w[:len(w)-1]
		}
	}

	return w
}

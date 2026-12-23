package pgfts

import (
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

// Zero-pointer stopword tables indexed by first ASCII letter ('a'..'z').
// Eliminates global []byte slice headers and narrows binary search to one letter bucket.
var (
	enStopDataStr string
	enStopCount   int
	enStopOff     [128]uint16
	enStopBucket  [26][2]uint16

	ptStopDataStr string
	ptStopCount   int
	ptStopOff     [203]uint16
	ptStopBucket  [26][2]uint16
)

func initStopwordIndex(words []string, offs []uint16, buckets *[26][2]uint16) (string, int) {
	var total int
	for _, w := range words {
		total += len(w)
	}
	buf := make([]byte, 0, total)
	for i, w := range words {
		offs[i] = uint16(len(buf))
		buf = append(buf, w...)
		b := w[0] - 'a'
		if buckets[b][1] == 0 {
			buckets[b][0] = uint16(i)
		}
		buckets[b][1] = uint16(i + 1)
	}
	offs[len(words)] = uint16(len(buf))
	return string(buf), len(words)
}

func compareStrBytes(s string, b []byte) int {
	n := len(s)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if s[i] != b[i] {
			if s[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	if len(s) < len(b) {
		return -1
	}
	if len(s) > len(b) {
		return 1
	}
	return 0
}

func hasPrefixStrBytes(s string, prefix []byte) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := 0; i < len(prefix); i++ {
		if s[i] != prefix[i] {
			return false
		}
	}
	return true
}

func init() {
	enWords := [...]string{
		"a", "about", "above", "after", "again",
		"against", "all", "am", "an", "and",
		"any", "are", "as", "at", "be",
		"because", "been", "before", "being", "below",
		"between", "both", "but", "by", "can",
		"did", "do", "does", "doing", "don",
		"down", "during", "each", "few", "for",
		"from", "further", "had", "has", "have",
		"having", "he", "her", "here", "hers",
		"herself", "him", "himself", "his", "how",
		"i", "if", "in", "into", "is",
		"it", "its", "itself", "just", "me",
		"more", "most", "my", "myself", "no",
		"nor", "not", "now", "of", "off",
		"on", "once", "only", "or", "other",
		"our", "ours", "ourselves", "out", "over",
		"own", "s", "same", "she", "should",
		"so", "some", "such", "t", "than",
		"that", "the", "their", "theirs", "them",
		"themselves", "then", "there", "these", "they",
		"this", "those", "through", "to", "too",
		"under", "until", "up", "very", "was",
		"we", "were", "what", "when", "where",
		"which", "while", "who", "whom", "why",
		"will", "with", "you", "your", "yours",
		"yourself", "yourselves",
	}
	enStopDataStr, enStopCount = initStopwordIndex(enWords[:], enStopOff[:], &enStopBucket)

	ptWords := [...]string{
		"a", "ao", "aos", "aquela", "aquelas",
		"aquele", "aqueles", "aquilo", "as", "ate",
		"com", "como", "da", "das", "de",
		"dela", "delas", "dele", "deles", "depois",
		"do", "dos", "e", "ela", "elas",
		"ele", "eles", "em", "entre", "era",
		"eram", "eramos", "essa", "essas", "esse",
		"esses", "esta", "estamos", "estao", "estas",
		"estava", "estavam", "estavamos", "este", "esteja",
		"estejam", "estejamos", "estes", "esteve", "estive",
		"estivemos", "estiver", "estivera", "estiveram", "estiveramos",
		"estiverem", "estivermos", "estivesse", "estivessem", "estivessemos",
		"estou", "eu", "foi", "fomos", "for",
		"fora", "foram", "foramos", "forem", "formos",
		"fosse", "fossem", "fossemos", "fui", "ha",
		"haja", "hajam", "hajamos", "hao", "havemos",
		"hei", "houve", "houvemos", "houver", "houvera",
		"houveram", "houveramos", "houverao", "houverei", "houverem",
		"houveremos", "houveria", "houveriam", "houveriamos", "houvermos",
		"houvesse", "houvessem", "houvessemos", "isso", "isto",
		"ja", "lhe", "lhes", "mais", "mas",
		"me", "mesmo", "meu", "meus", "minha",
		"minhas", "muito", "na", "nao", "nas",
		"nem", "no", "nos", "nossa", "nossas",
		"nosso", "nossos", "num", "numa", "o",
		"os", "ou", "para", "pela", "pelas",
		"pelo", "pelos", "por", "qual", "quando",
		"que", "quem", "sao", "se", "seja",
		"sejam", "sejamos", "sem", "sera", "serao",
		"serei", "seremos", "seria", "seriam", "seriamos",
		"seu", "seus", "so", "somos", "sou",
		"sua", "suas", "tambem", "te", "tem",
		"temos", "tenha", "tenham", "tenhamos", "tenho",
		"tera", "terao", "terei", "teremos", "teria",
		"teriam", "teriamos", "teu", "teus", "teve",
		"tinha", "tinham", "tinhamos", "tive", "tivemos",
		"tiver", "tivera", "tiveram", "tiveramos", "tiverem",
		"tivermos", "tivesse", "tivessem", "tivessemos", "tu",
		"tua", "tuas", "um", "uma", "voce",
		"voces", "vos",
	}
	ptStopDataStr, ptStopCount = initStopwordIndex(ptWords[:], ptStopOff[:], &ptStopBucket)
}

// IsEnglishStopword reports whether foldedWord (lowercase ASCII) is a standard
// PostgreSQL English stopword with 0 allocations.
func IsEnglishStopword(foldedWord []byte) bool {
	if len(foldedWord) == 0 || len(foldedWord) > 10 {
		return false
	}
	first := foldedWord[0]
	if first < 'a' || first > 'z' {
		return false
	}
	bucket := enStopBucket[first-'a']
	lo, hi := int(bucket[0]), int(bucket[1])
	if lo == hi {
		return false
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := compareStrBytes(enStopDataStr[enStopOff[mid]:enStopOff[mid+1]], foldedWord)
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

// hasPortugueseStopwordWithPrefix reports whether any Portuguese stopword
// starts with prefix (0 allocs, O(log B) lower-bound binary search within the
// first-letter bucket).
func hasPortugueseStopwordWithPrefix(prefix []byte) bool {
	if len(prefix) == 0 || len(prefix) > 12 {
		return false
	}
	first := prefix[0]
	if first < 'a' || first > 'z' {
		return false
	}
	bucket := ptStopBucket[first-'a']
	lo, hi := int(bucket[0]), int(bucket[1])
	if lo == hi {
		return false
	}
	end := hi
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareStrBytes(ptStopDataStr[ptStopOff[mid]:ptStopOff[mid+1]], prefix) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < end && hasPrefixStrBytes(ptStopDataStr[ptStopOff[lo]:ptStopOff[lo+1]], prefix)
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

	// Step 2: double suffixes (dispatched by final byte).
	if len(w) >= 4 {
		w = enApplyStep2(w)
	}

	// Step 3: -icate, -ative, -alize, -iciti, -ical, -ful, -ness (dispatched by final byte).
	if len(w) >= 4 {
		w = enApplyStep3(w)
	}

	// Step 4: derivational suffixes in m > 1 (dispatched by final byte).
	if len(w) >= 4 {
		w = enApplyStep4(w)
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

func enTryReplaceM0(w []byte, suf, repl string) ([]byte, bool) {
	if !hasSuffixStr(w, suf) {
		return w, false
	}
	if enMeasure(w, len(w)-len(suf)) > 0 {
		return replaceSuffix(w, len(suf), repl), true
	}
	return w, true
}

func enTryStripM1(w []byte, suf string) ([]byte, bool) {
	if !hasSuffixStr(w, suf) {
		return w, false
	}
	if enMeasure(w, len(w)-len(suf)) > 1 {
		return w[:len(w)-len(suf)], true
	}
	return w, true
}

func enApplyStep2(w []byte) []byte {
	switch w[len(w)-1] {
	case 'l':
		if out, ok := enTryReplaceM0(w, "ational", "ate"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "tional", "tion")
		return out
	case 'i':
		if out, ok := enTryReplaceM0(w, "enci", "ence"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "anci", "ance"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "bli", "ble"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "alli", "al"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "entli", "ent"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "eli", "e"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "ousli", "ous"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "aliti", "al"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "iviti", "ive"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "biliti", "ble"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "logi", "log")
		return out
	case 'r':
		if out, ok := enTryReplaceM0(w, "izer", "ize"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ator", "ate")
		return out
	case 'n':
		if out, ok := enTryReplaceM0(w, "ization", "ize"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ation", "ate")
		return out
	case 'm':
		out, _ := enTryReplaceM0(w, "alism", "al")
		return out
	case 's':
		if out, ok := enTryReplaceM0(w, "iveness", "ive"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "fulness", "ful"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ousness", "ous")
		return out
	default:
		return w
	}
}

func enApplyStep3(w []byte) []byte {
	switch w[len(w)-1] {
	case 'e':
		if out, ok := enTryReplaceM0(w, "icate", "ic"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "ative", ""); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "alize", "al")
		return out
	case 'i':
		out, _ := enTryReplaceM0(w, "iciti", "ic")
		return out
	case 'l':
		if out, ok := enTryReplaceM0(w, "ical", "ic"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ful", "")
		return out
	case 's':
		out, _ := enTryReplaceM0(w, "ness", "")
		return out
	default:
		return w
	}
}

func enApplyStep4(w []byte) []byte {
	switch w[len(w)-1] {
	case 'n':
		if hasSuffixStr(w, "ion") {
			stem := len(w) - 3
			if stem > 0 && (w[stem-1] == 's' || w[stem-1] == 't') && enMeasure(w, stem) > 1 {
				return w[:stem]
			}
		}
		return w
	case 'l':
		out, _ := enTryStripM1(w, "al")
		return out
	case 'e':
		if out, ok := enTryStripM1(w, "ance"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ence"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "able"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ible"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ate"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ive"); ok {
			return out
		}
		out, _ := enTryStripM1(w, "ize")
		return out
	case 'r':
		out, _ := enTryStripM1(w, "er")
		return out
	case 'c':
		out, _ := enTryStripM1(w, "ic")
		return out
	case 't':
		if out, ok := enTryStripM1(w, "ant"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ement"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ment"); ok {
			return out
		}
		out, _ := enTryStripM1(w, "ent")
		return out
	case 'u':
		out, _ := enTryStripM1(w, "ou")
		return out
	case 'm':
		out, _ := enTryStripM1(w, "ism")
		return out
	case 'i':
		out, _ := enTryStripM1(w, "iti")
		return out
	case 's':
		out, _ := enTryStripM1(w, "ous")
		return out
	default:
		return w
	}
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

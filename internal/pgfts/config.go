package pgfts

import (
	"fmt"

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

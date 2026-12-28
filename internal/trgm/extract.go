package trgm

import (
	"unicode"
	"unicode/utf8"
)

// asciiLowerWord maps ASCII bytes to their lowercased word byte, or 0 for non-word bytes.
// asciiCaseWord maps ASCII bytes to themselves if alphanumeric, or 0 for non-word bytes.
var (
	asciiLowerWord [128]byte
	asciiCaseWord  [128]byte
)

func init() {
	for b := byte('0'); b <= '9'; b++ {
		asciiLowerWord[b] = b
		asciiCaseWord[b] = b
	}
	for b := byte('a'); b <= 'z'; b++ {
		asciiLowerWord[b] = b
		asciiCaseWord[b] = b
	}
	for b := byte('A'); b <= 'Z'; b++ {
		asciiLowerWord[b] = b + ('a' - 'A')
		asciiCaseWord[b] = b
	}
}

// PackTrigram encodes a 3-rune trigram into a compact uint32 key.
//
// Encoding layout (three disjoint namespaces):
//   - All runes < 0x100 (all ASCII + Latin-1 / Portuguese accented letters):
//     lossless 24-bit packing (r0<<16 | r1<<8 | r2), top byte 0x00, zero collisions.
//   - All runes < 0x400 (Latin Extended-A/B, Greek, IPA):
//     lossless 30-bit packing (0x40000000 | r0<<20 | r1<<10 | r2), zero collisions.
//   - Any rune >= 0x400 (Cyrillic, CJK, Arabic, emoji, etc.):
//     deterministic 31-bit avalanche hash with bit 31 set (0x80000000 | hash31).
func PackTrigram(r0, r1, r2 rune) uint32 {
	or := uint32(r0) | uint32(r1) | uint32(r2)
	if or < 0x100 {
		return uint32(r0)<<16 | uint32(r1)<<8 | uint32(r2)
	}
	if or < 0x400 {
		return 0x40000000 | uint32(r0)<<20 | uint32(r1)<<10 | uint32(r2)
	}
	h := uint64(uint32(r0))*0x9E3779B185EBCA87 ^
		uint64(uint32(r1))*0xC2B2AE3D27D4EB4F ^
		uint64(uint32(r2))*0x165667B19E3779F9
	h ^= h >> 33
	h *= 0xFF51AFD7ED558CCD
	h ^= h >> 33
	h *= 0xC4CEB9FE1A85EC53
	h ^= h >> 33
	return 0x80000000 | uint32(h&0x7FFFFFFF)
}

// unaccentRune folds Latin-1 and Latin Extended-A diacritics (including all Portuguese
// characters such as á, à, â, ã, ç, é, ê, í, ó, ô, õ, ú, ª, º) to their base ASCII letter.
func unaccentRune(r rune) rune {
	if r < 0xAA {
		return r
	}
	switch r {
	case 'À', 'Á', 'Â', 'Ã', 'Ä', 'Å', 'Ā', 'Ă', 'Ą':
		return 'A'
	case 'à', 'á', 'â', 'ã', 'ä', 'å', 'ā', 'ă', 'ą', 'ª':
		return 'a'
	case 'Ç', 'Ć', 'Ĉ', 'Ċ', 'Č':
		return 'C'
	case 'ç', 'ć', 'ĉ', 'ċ', 'č':
		return 'c'
	case 'Ď', 'Đ':
		return 'D'
	case 'ď', 'đ':
		return 'd'
	case 'È', 'É', 'Ê', 'Ë', 'Ē', 'Ĕ', 'Ė', 'Ę', 'Ě':
		return 'E'
	case 'è', 'é', 'ê', 'ë', 'ē', 'ĕ', 'ė', 'ę', 'ě':
		return 'e'
	case 'Ĝ', 'Ğ', 'Ġ', 'Ģ':
		return 'G'
	case 'ĝ', 'ğ', 'ġ', 'ģ':
		return 'g'
	case 'Ĥ', 'Ħ':
		return 'H'
	case 'ĥ', 'ħ':
		return 'h'
	case 'Ì', 'Í', 'Î', 'Ï', 'Ĩ', 'Ī', 'Ĭ', 'Į', 'İ':
		return 'I'
	case 'ì', 'í', 'î', 'ï', 'ĩ', 'ī', 'ĭ', 'į', 'ı':
		return 'i'
	case 'Ĵ':
		return 'J'
	case 'ĵ':
		return 'j'
	case 'Ķ':
		return 'K'
	case 'ķ':
		return 'k'
	case 'Ĺ', 'Ļ', 'Ľ', 'Ŀ', 'Ł':
		return 'L'
	case 'ĺ', 'ļ', 'ľ', 'ŀ', 'ł':
		return 'l'
	case 'Ñ', 'Ń', 'Ņ', 'Ň':
		return 'N'
	case 'ñ', 'ń', 'ņ', 'ň':
		return 'n'
	case 'Ò', 'Ó', 'Ô', 'Õ', 'Ö', 'Ø', 'Ō', 'Ŏ', 'Ő':
		return 'O'
	case 'ò', 'ó', 'ô', 'õ', 'ö', 'ø', 'ō', 'ŏ', 'ő', 'º':
		return 'o'
	case 'Ŕ', 'Ŗ', 'Ř':
		return 'R'
	case 'ŕ', 'ŗ', 'ř':
		return 'r'
	case 'Ś', 'Ŝ', 'Ş', 'Š':
		return 'S'
	case 'ś', 'ŝ', 'ş', 'š':
		return 's'
	case 'Ţ', 'Ť', 'Ŧ':
		return 'T'
	case 'ţ', 'ť', 'ŧ':
		return 't'
	case 'Ù', 'Ú', 'Û', 'Ü', 'Ũ', 'Ū', 'Ŭ', 'Ů', 'Ű', 'Ų':
		return 'U'
	case 'ù', 'ú', 'û', 'ü', 'ũ', 'ū', 'ŭ', 'ů', 'ű', 'ų':
		return 'u'
	case 'Ŵ':
		return 'W'
	case 'ŵ':
		return 'w'
	case 'Ý', 'Ŷ', 'Ÿ':
		return 'Y'
	case 'ý', 'ÿ', 'ŷ':
		return 'y'
	case 'Ź', 'Ż', 'Ž':
		return 'Z'
	case 'ź', 'ż', 'ž':
		return 'z'
	}
	return r
}

// normalizeWordRune returns the normalized rune if r is a pg_trgm word character
// (alphanumeric), or 0 if r is a word separator.
func normalizeWordRune(r rune, opts ExtractOptions) rune {
	if r < 0x80 {
		if opts.CaseSensitive {
			return rune(asciiCaseWord[r])
		}
		return rune(asciiLowerWord[r])
	}
	if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
		return 0
	}
	if !opts.CaseSensitive {
		r = unicode.ToLower(r)
	}
	if opts.Unaccent {
		r = unaccentRune(r)
	}
	return r
}

// Extract extracts deduplicated, sorted PostgreSQL pg_trgm-compatible trigrams from text
// using default options (case-insensitive, accents preserved).
func Extract(text string) []uint32 {
	if len(text) == 0 {
		return nil
	}
	dst := make([]uint32, 0, len(text)+4)
	return ExtractInto(dst, text)
}

// ExtractInto extracts deduplicated, sorted PostgreSQL pg_trgm-compatible trigrams
// from text into dst[:0], achieving 0 allocs/op when cap(dst) is sufficient.
//
// Matches PostgreSQL pg_trgm word-boundary padding: every maximal alphanumeric word w
// is padded as "  w " (two leading spaces, one trailing space) and lowercased.
func ExtractInto(dst []uint32, text string) []uint32 {
	return ExtractWithOptionsInto(dst, text, ExtractOptions{})
}

// ExtractWithOptionsInto extracts deduplicated, sorted trigrams from text into dst[:0]
// according to opts, achieving 0 allocs/op when cap(dst) is sufficient.
func ExtractWithOptionsInto(dst []uint32, text string, opts ExtractOptions) []uint32 {
	dst = dst[:0]
	n := len(text)
	if n == 0 {
		return dst
	}

	var (
		inWord bool
		r0, r1 rune
	)

	// Fast ASCII byte loop with transparent UTF-8 upgrade on any byte >= 0x80.
	asciiTab := &asciiLowerWord
	if opts.CaseSensitive {
		asciiTab = &asciiCaseWord
	}

	i := 0
	var pack uint32 // 0 when r0 or r1 >= 0x100 (or !inWord)
	for i < n {
		b := text[i]
		if b < 0x80 {
			i++
			nb := asciiTab[b]
			if nb != 0 {
				if !inWord {
					pack = uint32(' ')<<16 | uint32(' ')<<8 | uint32(nb)
					dst = append(dst, pack)
					r0, r1 = ' ', rune(nb)
					inWord = true
				} else if pack != 0 {
					pack = ((pack << 8) | uint32(nb)) & 0x00FFFFFF
					dst = append(dst, pack)
					r0, r1 = r1, rune(nb)
				} else {
					dst = append(dst, PackTrigram(r0, r1, rune(nb)))
					r0, r1 = r1, rune(nb)
					if r0 < 0x100 {
						pack = uint32(r0)<<16 | uint32(r1)<<8 | uint32(nb)
					}
				}
			} else if inWord {
				if pack != 0 {
					pack = ((pack << 8) | uint32(' ')) & 0x00FFFFFF
					dst = append(dst, pack)
				} else {
					dst = append(dst, PackTrigram(r0, r1, ' '))
				}
				inWord = false
			}
			continue
		}

		r, sz := utf8.DecodeRuneInString(text[i:])
		i += sz
		nr := normalizeWordRune(r, opts)
		if nr != 0 {
			if !inWord {
				if nr < 0x100 {
					pack = uint32(' ')<<16 | uint32(' ')<<8 | uint32(nr)
					dst = append(dst, pack)
				} else {
					pack = 0
					dst = append(dst, PackTrigram(' ', ' ', nr))
				}
				r0, r1 = ' ', nr
				inWord = true
			} else {
				if (uint32(r0) | uint32(r1) | uint32(nr)) < 0x100 {
					pack = uint32(r0)<<16 | uint32(r1)<<8 | uint32(nr)
					dst = append(dst, pack)
				} else {
					pack = 0
					dst = append(dst, PackTrigram(r0, r1, nr))
				}
				r0, r1 = r1, nr
			}
		} else if inWord {
			if pack != 0 {
				dst = append(dst, ((pack<<8)|uint32(' '))&0x00FFFFFF)
			} else if (uint32(r0) | uint32(r1)) < 0x100 {
				dst = append(dst, uint32(r0)<<16|uint32(r1)<<8|uint32(' '))
			} else {
				dst = append(dst, PackTrigram(r0, r1, ' '))
			}
			inWord = false
		}
	}
	if inWord {
		if pack != 0 {
			dst = append(dst, ((pack<<8)|uint32(' '))&0x00FFFFFF)
		} else if (uint32(r0) | uint32(r1)) < 0x100 {
			dst = append(dst, uint32(r0)<<16|uint32(r1)<<8|uint32(' '))
		} else {
			dst = append(dst, PackTrigram(r0, r1, ' '))
		}
	}

	if len(dst) <= 1 {
		return dst
	}
	sortUint32s(dst)
	return dedupSortedUint32s(dst)
}

// ExtractPatternTrigramsInto extracts all deduplicated, sorted trigrams guaranteed to
// appear in every document matching the SQL LIKE/ILIKE pattern (handling '%', '_', and
// '\' escapes) with zero false negatives, using default pg_trgm options.
//
// Runs with 0 allocs/op when cap(dst) is sufficient.
func ExtractPatternTrigramsInto(dst []uint32, pattern string) []uint32 {
	return ExtractPatternTrigramsWithOptionsInto(dst, pattern, ExtractOptions{})
}

// ExtractPatternTrigramsWithOptionsInto extracts all deduplicated, sorted trigrams
// guaranteed to appear in every document matching the SQL LIKE/ILIKE pattern under opts,
// with zero false negatives and 0 allocs/op when cap(dst) is sufficient.
func ExtractPatternTrigramsWithOptionsInto(dst []uint32, pattern string, opts ExtractOptions) []uint32 {
	dst = dst[:0]
	n := len(pattern)
	if n == 0 {
		return dst
	}

	var (
		inWord     bool
		have       int
		r0, r1     rune
		leftIsWild bool
		escaped    bool
	)

	pushWordRune := func(r rune) {
		if !inWord {
			inWord = true
			if !leftIsWild {
				r0, r1, have = ' ', ' ', 2
			} else {
				have = 0
			}
		}
		switch have {
		case 0:
			r0 = r
			have = 1
		case 1:
			r1 = r
			have = 2
		default:
			dst = append(dst, PackTrigram(r0, r1, r))
			r0, r1 = r1, r
		}
	}

	endWord := func(rightIsWild bool) {
		if inWord {
			if !rightIsWild && have == 2 {
				dst = append(dst, PackTrigram(r0, r1, ' '))
			}
			inWord = false
			have = 0
		}
	}

	asciiTab := &asciiLowerWord
	if opts.CaseSensitive {
		asciiTab = &asciiCaseWord
	}

	i := 0
	for i < n {
		b := pattern[i]
		if b < 0x80 {
			i++
			if !escaped {
				if b == '\\' {
					escaped = true
					continue
				}
				if b == '%' || b == '_' {
					endWord(true)
					leftIsWild = true
					continue
				}
			}
			escaped = false
			if nb := asciiTab[b]; nb != 0 {
				nr := rune(nb)
				if !inWord {
					inWord = true
					if !leftIsWild {
						r0, r1, have = ' ', ' ', 2
					} else {
						have = 0
					}
				}
				switch have {
				case 0:
					r0 = nr
					have = 1
				case 1:
					r1 = nr
					have = 2
				default:
					if (uint32(r0) | uint32(r1) | uint32(nr)) < 0x100 {
						dst = append(dst, uint32(r0)<<16|uint32(r1)<<8|uint32(nr))
					} else {
						dst = append(dst, PackTrigram(r0, r1, nr))
					}
					r0, r1 = r1, nr
				}
				leftIsWild = false
			} else {
				endWord(false)
				leftIsWild = false
			}
			continue
		}

		raw, sz := utf8.DecodeRuneInString(pattern[i:])
		i += sz
		escaped = false

		nr := normalizeWordRune(raw, opts)
		if nr != 0 {
			pushWordRune(nr)
			leftIsWild = false
		} else {
			endWord(false)
			leftIsWild = false
		}
	}
	endWord(false)

	if len(dst) <= 1 {
		return dst
	}
	sortUint32s(dst)
	return dedupSortedUint32s(dst)
}

// Similarity computes the PostgreSQL pg_trgm Jaccard similarity |A ∩ B| / |A ∪ B|
// over two sorted, deduplicated trigram slices. Runs with 0 allocs/op using SIMD
// set intersection when GOEXPERIMENT=simd is enabled.
func Similarity(a, b []uint32) float32 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	inter := IntersectSortedUint32Count(a, b)
	if inter == 0 {
		return 0
	}
	union := len(a) + len(b) - inter
	return float32(inter) / float32(union)
}

// TextSimilarity computes pg_trgm similarity between two strings using opts and an
// optional reusable scratch buffer (0 allocs/op when scratch is non-nil and warm).
func TextSimilarity(a, b string, opts ExtractOptions, scratch *WordScratch) float32 {
	if scratch == nil {
		scratch = &WordScratch{}
	}
	scratch.trgmsA = ExtractWithOptionsInto(scratch.trgmsA, a, opts)
	scratch.trgmsB = ExtractWithOptionsInto(scratch.trgmsB, b, opts)
	return Similarity(scratch.trgmsA, scratch.trgmsB)
}

// WordSimilarity computes PostgreSQL pg_trgm word_similarity(query, text): the greatest
// similarity between the trigram set of query and any contiguous trigram extent in text.
func WordSimilarity(query, text string) float32 {
	var scratch WordScratch
	return WordSimilarityWithOptions(query, text, ExtractOptions{}, &scratch)
}

// WordSimilarityWithOptions computes PostgreSQL pg_trgm word_similarity(query, text)
// using opts and a caller-owned reusable WordScratch (0 allocs/op when warm).
func WordSimilarityWithOptions(query, text string, opts ExtractOptions, scratch *WordScratch) float32 {
	return calcWordSimilarity(query, text, opts, false, scratch)
}

// StrictWordSimilarity computes PostgreSQL pg_trgm strict_word_similarity(query, text):
// the greatest similarity between the trigram set of query and any contiguous sequence
// of whole words in text.
func StrictWordSimilarity(query, text string) float32 {
	var scratch WordScratch
	return StrictWordSimilarityWithOptions(query, text, ExtractOptions{}, &scratch)
}

// StrictWordSimilarityWithOptions computes PostgreSQL pg_trgm strict_word_similarity(query, text)
// using opts and a caller-owned reusable WordScratch (0 allocs/op when warm).
func StrictWordSimilarityWithOptions(query, text string, opts ExtractOptions, scratch *WordScratch) float32 {
	return calcWordSimilarity(query, text, opts, true, scratch)
}

// extractOrderedWordTrigrams extracts ordered (non-deduplicated) trigrams along with
// per-word [start, end] inclusive trigram spans into scratch.
func extractOrderedWordTrigrams(text string, opts ExtractOptions, scratch *WordScratch) {
	scratch.wordTrgms = scratch.wordTrgms[:0]
	scratch.wordStarts = scratch.wordStarts[:0]
	scratch.wordEnds = scratch.wordEnds[:0]
	n := len(text)
	if n == 0 {
		return
	}

	var (
		inWord bool
		r0, r1 rune
	)
	asciiTab := &asciiLowerWord
	if opts.CaseSensitive {
		asciiTab = &asciiCaseWord
	}

	i := 0
	for i < n {
		var nr rune
		b := text[i]
		if b < 0x80 {
			i++
			nr = rune(asciiTab[b])
		} else {
			r, sz := utf8.DecodeRuneInString(text[i:])
			i += sz
			nr = normalizeWordRune(r, opts)
		}

		if nr != 0 {
			if !inWord {
				scratch.wordStarts = append(scratch.wordStarts, len(scratch.wordTrgms))
				scratch.wordTrgms = append(scratch.wordTrgms, PackTrigram(' ', ' ', nr))
				r0, r1 = ' ', nr
				inWord = true
			} else {
				scratch.wordTrgms = append(scratch.wordTrgms, PackTrigram(r0, r1, nr))
				r0, r1 = r1, nr
			}
		} else if inWord {
			scratch.wordTrgms = append(scratch.wordTrgms, PackTrigram(r0, r1, ' '))
			scratch.wordEnds = append(scratch.wordEnds, len(scratch.wordTrgms)-1)
			inWord = false
		}
	}
	if inWord {
		scratch.wordTrgms = append(scratch.wordTrgms, PackTrigram(r0, r1, ' '))
		scratch.wordEnds = append(scratch.wordEnds, len(scratch.wordTrgms)-1)
	}
}

func binarySearchUint32(s []uint32, target uint32) int {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func calcWordSimilarity(query, text string, opts ExtractOptions, strict bool, scratch *WordScratch) float32 {
	if scratch == nil {
		scratch = &WordScratch{}
	}
	scratch.trgmsA = ExtractWithOptionsInto(scratch.trgmsA, query, opts)
	len1 := int64(len(scratch.trgmsA))
	if len1 == 0 {
		return 0
	}

	extractOrderedWordTrigrams(text, opts, scratch)
	n2 := len(scratch.wordTrgms)
	if n2 == 0 {
		return 0
	}

	// Assign compact unique IDs and query membership in one O(n2) pass using a
	// generation-stamped open-addressing table, avoiding sorting and per-position
	// binary searches over sortedU2.
	tabCap := 16
	for tabCap < n2*2 {
		tabCap <<= 1
	}
	if cap(scratch.uidKey) < tabCap {
		scratch.uidKey = make([]uint32, tabCap)
		scratch.uidVal = make([]uint32, tabCap)
		scratch.uidGen = make([]uint32, tabCap)
		scratch.uidEpoch = 0
	} else {
		scratch.uidKey = scratch.uidKey[:tabCap]
		scratch.uidVal = scratch.uidVal[:tabCap]
		scratch.uidGen = scratch.uidGen[:tabCap]
	}
	scratch.uidEpoch++
	if scratch.uidEpoch == 0 {
		clear(scratch.uidGen)
		scratch.uidEpoch = 1
	}
	uidEpoch := scratch.uidEpoch
	uidKey := scratch.uidKey
	uidVal := scratch.uidVal
	uidGen := scratch.uidGen
	mask := uint32(tabCap - 1)

	if cap(scratch.posToUID) < n2 {
		scratch.posToUID = make([]uint32, n2)
	} else {
		scratch.posToUID = scratch.posToUID[:n2]
	}
	if cap(scratch.inQuery) < n2 {
		scratch.inQuery = make([]bool, n2)
	} else {
		scratch.inQuery = scratch.inQuery[:n2]
	}
	posToUID := scratch.posToUID
	inQuery := scratch.inQuery
	trgmsA := scratch.trgmsA

	var totalPossibleMatched int64
	u2 := 0
	for p, t := range scratch.wordTrgms {
		slot := ((t * 0x9E3779B1) >> 16) & mask
		for {
			if uidGen[slot] != uidEpoch {
				uidGen[slot] = uidEpoch
				uidKey[slot] = t
				uid := uint32(u2)
				uidVal[slot] = uid
				posToUID[p] = uid
				idx := binarySearchUint32(trgmsA, t)
				matched := idx < len(trgmsA) && trgmsA[idx] == t
				inQuery[u2] = matched
				if matched {
					totalPossibleMatched++
				}
				u2++
				break
			}
			if uidKey[slot] == t {
				posToUID[p] = uidVal[slot]
				break
			}
			slot = (slot + 1) & mask
		}
	}
	scratch.inQuery = inQuery[:u2]
	if totalPossibleMatched == 0 {
		return 0
	}

	// Ensure generation stamp array covers all u2 unique IDs.
	if cap(scratch.seenGen) < u2 {
		scratch.seenGen = make([]uint32, u2)
		scratch.gen = 0
	} else if len(scratch.seenGen) < u2 {
		oldLen := len(scratch.seenGen)
		scratch.seenGen = scratch.seenGen[:u2]
		clear(scratch.seenGen[oldLen:])
	}
	seenGen := scratch.seenGen

	nextGen := func() uint32 {
		scratch.gen++
		if scratch.gen == 0 {
			clear(scratch.seenGen)
			scratch.gen = 1
		}
		return scratch.gen
	}

	var bestNum, bestDen int64

	if !strict {
		for i := 0; i < n2; i++ {
			if !inQuery[posToUID[i]] {
				continue
			}
			g := nextGen()
			var matched, nonMatched int64
			for j := i; j < n2; j++ {
				uid := posToUID[j]
				if seenGen[uid] != g {
					seenGen[uid] = g
					if inQuery[uid] {
						matched++
						den := len1 + nonMatched
						if bestDen == 0 || matched*bestDen > bestNum*den {
							bestNum = matched
							bestDen = den
						}
					} else {
						nonMatched++
						if bestDen > 0 && totalPossibleMatched*bestDen <= bestNum*(len1+nonMatched) {
							break
						}
					}
				}
			}
		}
	} else {
		numWords := len(scratch.wordStarts)
		wordStarts := scratch.wordStarts
		wordEnds := scratch.wordEnds
		for a := 0; a < numWords; a++ {
			// Skip starting word if it has zero matching trigrams (dropping it cannot hurt similarity).
			hasMatch := false
			for p := wordStarts[a]; p <= wordEnds[a]; p++ {
				if inQuery[posToUID[p]] {
					hasMatch = true
					break
				}
			}
			if !hasMatch {
				continue
			}
			g := nextGen()
			var matched, nonMatched int64
			for b := a; b < numWords; b++ {
				for p := wordStarts[b]; p <= wordEnds[b]; p++ {
					uid := posToUID[p]
					if seenGen[uid] != g {
						seenGen[uid] = g
						if inQuery[uid] {
							matched++
						} else {
							nonMatched++
						}
					}
				}
				den := len1 + nonMatched
				if matched > 0 && (bestDen == 0 || matched*bestDen > bestNum*den) {
					bestNum = matched
					bestDen = den
				}
				if bestDen > 0 && totalPossibleMatched*bestDen <= bestNum*(len1+nonMatched) {
					break
				}
			}
		}
	}

	if bestDen == 0 {
		return 0
	}
	return float32(bestNum) / float32(bestDen)
}

// MatchLikePattern evaluates exact SQL LIKE / ILIKE semantics ('%' matches 0+ runes,
// '_' matches 1 rune, '\' escapes the next rune) on UTF-8 strings with O(1) extra memory
// (zero heap allocations) via classic two-pointer wildcard backtracking.
func MatchLikePattern(text, pattern string, caseInsensitive, unaccent bool) bool {
	normRune := func(r rune) rune {
		if caseInsensitive {
			if r < 0x80 {
				if r >= 'A' && r <= 'Z' {
					r += 'a' - 'A'
				}
			} else {
				r = unicode.ToLower(r)
			}
		}
		if unaccent && r >= 0xAA {
			r = unaccentRune(r)
		}
		return r
	}

	ti, pi := 0, 0
	starPI, starTI := -1, -1
	tn, pn := len(text), len(pattern)

	for ti < tn {
		if pi < pn {
			pb := pattern[pi]
			if pb == '%' {
				// Collapse consecutive '%' wildcards.
				for pi < pn && pattern[pi] == '%' {
					pi++
				}
				starPI = pi
				starTI = ti
				continue
			}
			if pb == '_' {
				_, tsz := utf8.DecodeRuneInString(text[ti:])
				ti += tsz
				pi++
				continue
			}
			nextPI := pi
			if pb == '\\' && pi+1 < pn {
				nextPI++
			}
			pr, psz := utf8.DecodeRuneInString(pattern[nextPI:])
			tr, tsz := utf8.DecodeRuneInString(text[ti:])
			if normRune(tr) == normRune(pr) {
				ti += tsz
				pi = nextPI + psz
				continue
			}
		}
		if starPI >= 0 {
			_, tsz := utf8.DecodeRuneInString(text[starTI:])
			starTI += tsz
			ti = starTI
			pi = starPI
			continue
		}
		return false
	}

	for pi < pn && pattern[pi] == '%' {
		pi++
	}
	return pi == pn
}

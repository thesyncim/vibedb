package pgfts

import (
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/tin"
)

// ToTSVectorInto tokenizes and normalizes text under cfg into dst, returning dst.
// Warm calls reusing dst execute with 0 B/op, 0 allocs/op.
func ToTSVectorInto(dst *TSVector, cfg Config, text string) *TSVector {
	// The byte scanner only reads text, allowing a zero-copy conversion.
	return ToTSVectorBytesInto(dst, cfg, []byte(text))
}

// ToTSVectorBytesInto is the []byte twin of ToTSVectorInto. Warm calls reusing
// dst execute with 0 B/op, 0 allocs/op.
func ToTSVectorBytesInto(dst *TSVector, cfg Config, text []byte) *TSVector {
	if dst == nil {
		dst = &TSVector{}
	}
	dst.Reset()
	dst.rawToks = dst.rawToks[:0]
	dst.rawArena = dst.rawArena[:0]

	if len(text) == 0 {
		return dst
	}

	switch cfg {
	case ConfigPortuguese:
		dst.portToks, dst.rawArena = (tin.PortugueseAnalyzer{RemoveStopwords: true}).TokenizeBytesCachedInto(text, dst.portToks, dst.rawArena, &dst.portWords)
		for _, pt := range dst.portToks {
			dst.rawToks = append(dst.rawToks, rawLexPos{
				off:    pt.ArenaOff,
				length: pt.ArenaLen,
				pos:    vectorPosition(pt.Pos + 1),
			})
		}
	default:
		scanTSVectorBytes(dst, cfg, text)
	}

	finalizeTSVector(dst)
	return dst
}

// Clamp before narrowing long document positions to the packed width.
func vectorPosition(pos uint32) PosEntry {
	return MakePosEntry(uint16(min(pos, uint32(MaxPosition))), WeightD)
}

func scanTSVectorBytes(dst *TSVector, cfg Config, text []byte) {
	rawArena := dst.rawArena
	rawToks := dst.rawToks
	var pos uint32
	isEN := cfg == ConfigEnglish
	tab := &scanTab
	wordStart := len(rawArena)

	// A delimiter and the end of input finish a word in the same place.
	for i, n := 0, len(text); i < n; {
		for i < n {
			c := text[i]
			if c < utf8.RuneSelf {
				if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
					runStart := i
					i++
					for i < n {
						ch := text[i]
						if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' {
							i++
							continue
						}
						break
					}
					rawArena = append(rawArena, text[runStart:i]...)
					continue
				}
				if b := tab[c]; b != 0 {
					rawArena = append(rawArena, b)
					i++
					continue
				}
				i++
			} else {
				r, size := utf8.DecodeRune(text[i:])
				i += size
				if isCombiningMark(r) {
					continue
				}
				if f := foldRune(r); f != 0 {
					rawArena = append(rawArena, f)
					continue
				}
				if !(r == utf8.RuneError && size <= 1) {
					l := unicode.ToLower(r)
					if unicode.IsLetter(l) || unicode.IsDigit(l) {
						rawArena = utf8.AppendRune(rawArena, l)
						continue
					}
				}
			}
			break
		}
		if len(rawArena) > wordStart {
			pos++
			wLen := len(rawArena) - wordStart
			if isEN {
				w := rawArena[wordStart:]
				if IsEnglishStopword(w) {
					rawArena = rawArena[:wordStart]
					continue
				}
				w = stemEnglishInPlace(w)
				wLen = len(w)
				if wLen <= cap(rawArena)-wordStart {
					rawArena = rawArena[:wordStart+wLen]
				} else {
					rawArena = append(rawArena[:wordStart], w...)
				}
			}
			rawToks = append(rawToks, rawLexPos{
				off:    uint32(wordStart),
				length: uint32(wLen),
				pos:    vectorPosition(pos),
			})
			wordStart = len(rawArena)
		}
	}
	dst.rawArena = rawArena
	dst.rawToks = rawToks
}

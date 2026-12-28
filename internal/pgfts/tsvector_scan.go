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
	dst.build(cfg, text)
	return dst
}

func (v *TSVector) resetInput() {
	v.Reset()
	v.rawToks = v.rawToks[:0]
	v.rawArena = v.rawArena[:0]
}

func (v *TSVector) build(cfg Config, text []byte) {
	v.resetInput()

	if len(text) == 0 {
		return
	}

	switch cfg {
	case ConfigPortuguese:
		v.portToks, v.rawArena = (tin.PortugueseAnalyzer{RemoveStopwords: true}).TokenizeBytesCachedInto(text, v.portToks, v.rawArena, &v.portWords)
		for _, pt := range v.portToks {
			v.rawToks = append(v.rawToks, rawLexPos{
				off:    pt.ArenaOff,
				length: pt.ArenaLen,
				pos:    vectorPosition(pt.Pos + 1),
			})
		}
	default:
		v.scanBytes(cfg, text)
	}

	v.finalize()
}

// Clamp before narrowing long document positions to the packed width.
func vectorPosition(pos uint32) PosEntry {
	return MakePosEntry(uint16(min(pos, uint32(MaxPosition))), WeightD)
}

func (v *TSVector) scanBytes(cfg Config, text []byte) {
	rawArena := v.rawArena
	rawToks := v.rawToks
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
	v.rawArena = rawArena
	v.rawToks = rawToks
}

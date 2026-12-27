package pgfts

import (
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/tin"
)

// tokenizeQueryText analyzes text under cfg and appends surviving (lexeme, raw,
// 1-based pos) tuples into dst.scratch.toks and dst.Arena with 0 allocs warm.
// When keepStopwords is true, stopwords are retained (used for prefix terms).
func tokenizeQueryText(dst *TSQuery, cfg Config, text string, keepStopwords bool) int {
	return tokenizeQueryBytes(dst, cfg, []byte(text), keepStopwords)
}

// Keep raw spellings alongside stems so CompileToTINQLInto does not
// stem a second time. Unescaped tokens and string inputs share this walk.
func tokenizeQueryBytes(dst *TSQuery, cfg Config, text []byte, keepStopwords bool) int {
	start := len(dst.scratch.toks)

	var rawBuf [128]byte
	raw := rawBuf[:0]
	var pos uint32

	for i, n := 0, len(text); i < n; {
		raw = raw[:0]
		for i < n {
			c := text[i]
			if c < utf8.RuneSelf {
				i++
				b := scanTab[c]
				if b == 0 {
					break
				}
				raw = append(raw, b)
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
				break
			}
			l := unicode.ToLower(r)
			if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
				break
			}
			raw = utf8.AppendRune(raw, l)
		}
		if len(raw) == 0 {
			continue
		}
		pos++
		if !keepStopwords && IsStopword(cfg, raw) {
			continue
		}
		rawOff := uint32(len(dst.Arena))
		dst.Arena = append(dst.Arena, raw...)
		rawLen := uint32(len(raw))

		var lexOff, lexLen uint32
		switch cfg {
		case ConfigPortuguese:
			// Use the index analyzer with caller-owned token and spelling buffers.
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
	}
	return len(dst.scratch.toks) - start
}

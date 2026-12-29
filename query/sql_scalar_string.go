package query

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibeexpr/sqltext"
	"github.com/thesyncim/vibejson/x/byteview"
)

func isASCII(s string) bool {
	return sqltext.IsASCIIString(s)
}

func runeCountFast(s string) int {
	return sqltext.RuneCountString(s)
}

func appendLower(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	return appendCase(arena, s, true, intermediate, charge)
}

func appendUpper(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	return appendCase(arena, s, false, intermediate, charge)
}

func appendCase(
	arena *[]byte,
	s string,
	lower bool,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if intermediate != nil {
		label := "scalar upper workspace"
		if lower {
			label = "scalar lower workspace"
		}
		var need int64
		if isASCII(s) {
			need = int64(len(s))
		} else {
			mapRune := unicode.ToUpper
			if lower {
				mapRune = unicode.ToLower
			}
			for j := 0; j < len(s); {
				if s[j] < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(mapRune(ch))))
				j += size
			}
		}
		if err := intermediate.reserveScalarArena(charge, arena, need, label); err != nil {
			return "", err
		}
	}
	start := len(*arena)
	var changed bool
	*arena, changed = sqltext.AppendCaseBytes(*arena, byteview.Bytes(s), lower)
	if !changed {
		return s, nil
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

func trimLeftSpaceFast(s string) string {
	return sqltext.TrimLeftSpace(s)
}

func trimRightSpaceFast(s string) string {
	return sqltext.TrimRightSpace(s)
}

func appendReplaceAll(
	arena *[]byte,
	s, oldS, newS string,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (string, error) {
	if oldS == newS {
		return s, nil
	}
	if oldS == "" {
		runes := int64(runeCountFast(s))
		need := saturatedBytes(int64(len(s)), saturatedProduct(saturatedBytes(runes, 1), int64(len(newS))))
		if err := intermediate.reserveScalarArena(charge, arena, need, "scalar replace workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, newS...)
		iter := 0
		for i := 0; i < len(s); {
			if err := cancel.checkpoint(iter); err != nil {
				return "", err
			}
			iter++
			_, size := utf8.DecodeRuneInString(s[i:])
			*arena = append(*arena, s[i:i+size]...)
			*arena = append(*arena, newS...)
			i += size
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	idx := strings.Index(s, oldS)
	if idx < 0 {
		return s, nil
	}
	count := int64(strings.Count(s[idx:], oldS))
	var need int64
	if len(newS) >= len(oldS) {
		need = saturatedBytes(int64(len(s)), saturatedProduct(count, int64(len(newS)-len(oldS))))
	} else {
		need = int64(len(s)) - count*int64(len(oldS)-len(newS))
	}
	if err := intermediate.reserveScalarArena(charge, arena, need, "scalar replace workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	pos := 0
	iter := 0
	for {
		if err := cancel.checkpoint(iter); err != nil {
			return "", err
		}
		iter++
		*arena = append(*arena, s[pos:pos+idx]...)
		*arena = append(*arena, newS...)
		pos += idx + len(oldS)
		idx = strings.Index(s[pos:], oldS)
		if idx < 0 {
			*arena = append(*arena, s[pos:]...)
			break
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func clampFloatToInt(f float64) int {
	return sqltext.ClampFloatToInt(f)
}

func substrSlice(s string, startF float64, hasLen bool, nF float64) string {
	return sqltext.SubstrSlice(s, startF, hasLen, nF)
}

func leftSlice(s string, nF float64) string {
	return sqltext.LeftSlice(s, nF)
}

func rightSlice(s string, nF float64) string {
	return sqltext.RightSlice(s, nF)
}

func splitPartSlice(s, delim string, field int) string {
	return sqltext.SplitPartSlice(s, delim, field)
}

func appendReverse(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if len(s) <= 1 {
		return s, nil
	}
	if err := intermediate.reserveScalarArena(charge, arena, int64(len(s)), "scalar reverse workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = sqltext.AppendReverseBytes(*arena, byteview.Bytes(s))
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendPad(
	arena *[]byte,
	s string,
	n int,
	fill string,
	leftPad bool,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	runeLen := runeCountFast(s)
	if runeLen >= n {
		return leftSlice(s, float64(n)), nil
	}
	if fill == "" {
		return s, nil
	}
	need := n - runeLen
	asciiFill := isASCII(fill)
	var outBytes int64
	var full int
	var remStr string
	if asciiFill {
		outBytes = saturatedBytes(int64(len(s)), int64(need))
	} else {
		fillRunes := runeCountFast(fill)
		full = need / fillRunes
		rem := need % fillRunes
		if rem > 0 {
			remStr = leftSlice(fill, float64(rem))
		}
		outBytes = saturatedBytes(
			saturatedBytes(int64(len(s)), saturatedProduct(int64(full), int64(len(fill)))),
			int64(len(remStr)),
		)
	}
	if err := intermediate.reserveScalarArena(charge, arena, outBytes, "scalar pad workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(outBytes))
	start := len(*arena)
	if !leftPad {
		*arena = append(*arena, s...)
	}
	if asciiFill {
		for need > 0 {
			chunk := len(fill)
			if chunk > need {
				chunk = need
			}
			*arena = append(*arena, fill[:chunk]...)
			need -= chunk
		}
	} else {
		for i := 0; i < full; i++ {
			*arena = append(*arena, fill...)
		}
		if len(remStr) > 0 {
			*arena = append(*arena, remStr...)
		}
	}
	if leftPad {
		*arena = append(*arena, s...)
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendInitcap(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if s == "" {
		return s, nil
	}
	if intermediate != nil {
		var need int64
		if isASCII(s) {
			need = int64(len(s))
		} else {
			scanNewWord := true
			for _, ch := range s {
				if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
					if scanNewWord {
						need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToUpper(ch))))
						scanNewWord = false
					} else {
						need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToLower(ch))))
					}
				} else {
					need = saturatedBytes(need, int64(utf8.RuneLen(ch)))
					scanNewWord = true
				}
			}
		}
		if err := intermediate.reserveScalarArena(charge, arena, need, "scalar initcap workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
	}
	start := len(*arena)
	*arena = sqltext.AppendInitcapBytes(*arena, byteview.Bytes(s))
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func translateRune(ch rune, from, to string) (rune, bool) {
	return sqltext.TranslateRune(ch, from, to)
}

func appendTranslate(
	arena *[]byte,
	s, from, to string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if s == "" || from == "" {
		return s, nil
	}
	if intermediate != nil {
		var need int64
		if isASCII(s) && isASCII(from) && isASCII(to) {
			need = int64(len(s))
		} else {
			for _, ch := range s {
				if out, keep := translateRune(ch, from, to); keep {
					need = saturatedBytes(need, int64(utf8.RuneLen(out)))
				}
			}
		}
		if err := intermediate.reserveScalarArena(charge, arena, need, "scalar translate workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
	}
	start := len(*arena)
	*arena = sqltext.AppendTranslateBytes(*arena, byteview.Bytes(s), byteview.Bytes(from), byteview.Bytes(to))
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

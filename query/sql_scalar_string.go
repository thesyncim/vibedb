package query

import (
	"encoding/binary"
	"math"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	swarHighBits uint64 = 0x8080808080808080
	swarSpaces   uint64 = 0x2020202020202020
)

func isASCII(s string) bool {
	b := byteview.Bytes(s)
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&swarHighBits != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func runeCountFast(s string) int {
	b := byteview.Bytes(s)
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&swarHighBits != 0 {
			for ; i < len(b); i++ {
				if b[i] >= utf8.RuneSelf {
					return i + utf8.RuneCountInString(s[i:])
				}
			}
			return len(b)
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= utf8.RuneSelf {
			return i + utf8.RuneCountInString(s[i:])
		}
	}
	return len(b)
}

func appendLower(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	b := byteview.Bytes(s)
	var orAll, upperMask uint64
	i := 0
	for ; i+16 <= len(b); i += 16 {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		orAll |= w0 | w1
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'A' <= byte <= 'Z'.
		upperMask |= ((w0 + 0x3f3f3f3f3f3f3f3f) ^ (w0 + 0x2525252525252525)) |
			((w1 + 0x3f3f3f3f3f3f3f3f) ^ (w1 + 0x2525252525252525))
	}
	for ; i+8 <= len(b); i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		orAll |= w
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'A' <= byte <= 'Z'.
		upperMask |= (w + 0x3f3f3f3f3f3f3f3f) ^ (w + 0x2525252525252525)
	}
	if orAll&swarHighBits == 0 {
		needsChange := upperMask&swarHighBits != 0
		nonASCIIIdx := -1
		for ; i < len(b); i++ {
			c := b[i]
			if c >= utf8.RuneSelf {
				nonASCIIIdx = i
				break
			}
			if c >= 'A' && c <= 'Z' {
				needsChange = true
			}
		}
		if nonASCIIIdx < 0 {
			if !needsChange {
				return s, nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(b)), "scalar lower workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, len(b))
			start := len(*arena)
			dst := (*arena)[start : start+len(b)]
			j := 0
			for ; j+16 <= len(b); j += 16 {
				w0 := binary.LittleEndian.Uint64(b[j:])
				w1 := binary.LittleEndian.Uint64(b[j+8:])
				m0 := ((w0 + 0x3f3f3f3f3f3f3f3f) ^ (w0 + 0x2525252525252525)) & swarHighBits
				m1 := ((w1 + 0x3f3f3f3f3f3f3f3f) ^ (w1 + 0x2525252525252525)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w0|(m0>>2))
				binary.LittleEndian.PutUint64(dst[j+8:], w1|(m1>>2))
			}
			for ; j+8 <= len(b); j += 8 {
				w := binary.LittleEndian.Uint64(b[j:])
				mask := ((w + 0x3f3f3f3f3f3f3f3f) ^ (w + 0x2525252525252525)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w|(mask>>2))
			}
			for ; j < len(b); j++ {
				c := b[j]
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
				}
				dst[j] = c
			}
			*arena = (*arena)[:start+len(b)]
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
	}
	return appendLowerSlowUTF8(arena, s, intermediate, charge)
}

func appendLowerSlowUTF8(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	needsChange := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			need := int64(i)
			for j := i; j < len(s); {
				b := s[j]
				if b < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToLower(ch))))
				j += size
			}
			if err := reserveScalarArena(intermediate, charge, arena, need, "scalar lower workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, s[:i]...)
			if needsChange {
				dst := (*arena)[start : start+i]
				for j := range dst {
					if dst[j] >= 'A' && dst[j] <= 'Z' {
						dst[j] += 'a' - 'A'
					}
				}
			}
			for i < len(s) {
				b := s[i]
				if b < utf8.RuneSelf {
					if b >= 'A' && b <= 'Z' {
						b += 'a' - 'A'
					}
					*arena = append(*arena, b)
					i++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[i:])
				*arena = utf8.AppendRune(*arena, unicode.ToLower(ch))
				i += size
			}
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		if c >= 'A' && c <= 'Z' {
			needsChange = true
		}
	}
	if !needsChange {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar lower workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = append(*arena, s...)
	dst := (*arena)[start:len(*arena)]
	for i := range dst {
		if dst[i] >= 'A' && dst[i] <= 'Z' {
			dst[i] += 'a' - 'A'
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendUpper(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	b := byteview.Bytes(s)
	var orAll, lowerMask uint64
	i := 0
	for ; i+16 <= len(b); i += 16 {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		orAll |= w0 | w1
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'a' <= byte <= 'z'.
		lowerMask |= ((w0 + 0x1f1f1f1f1f1f1f1f) ^ (w0 + 0x0505050505050505)) |
			((w1 + 0x1f1f1f1f1f1f1f1f) ^ (w1 + 0x0505050505050505))
	}
	for ; i+8 <= len(b); i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		orAll |= w
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'a' <= byte <= 'z'.
		lowerMask |= (w + 0x1f1f1f1f1f1f1f1f) ^ (w + 0x0505050505050505)
	}
	if orAll&swarHighBits == 0 {
		needsChange := lowerMask&swarHighBits != 0
		nonASCIIIdx := -1
		for ; i < len(b); i++ {
			c := b[i]
			if c >= utf8.RuneSelf {
				nonASCIIIdx = i
				break
			}
			if c >= 'a' && c <= 'z' {
				needsChange = true
			}
		}
		if nonASCIIIdx < 0 {
			if !needsChange {
				return s, nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(b)), "scalar upper workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, len(b))
			start := len(*arena)
			dst := (*arena)[start : start+len(b)]
			j := 0
			for ; j+16 <= len(b); j += 16 {
				w0 := binary.LittleEndian.Uint64(b[j:])
				w1 := binary.LittleEndian.Uint64(b[j+8:])
				m0 := ((w0 + 0x1f1f1f1f1f1f1f1f) ^ (w0 + 0x0505050505050505)) & swarHighBits
				m1 := ((w1 + 0x1f1f1f1f1f1f1f1f) ^ (w1 + 0x0505050505050505)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w0&^(m0>>2))
				binary.LittleEndian.PutUint64(dst[j+8:], w1&^(m1>>2))
			}
			for ; j+8 <= len(b); j += 8 {
				w := binary.LittleEndian.Uint64(b[j:])
				mask := ((w + 0x1f1f1f1f1f1f1f1f) ^ (w + 0x0505050505050505)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w&^(mask>>2))
			}
			for ; j < len(b); j++ {
				c := b[j]
				if c >= 'a' && c <= 'z' {
					c -= 'a' - 'A'
				}
				dst[j] = c
			}
			*arena = (*arena)[:start+len(b)]
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
	}
	return appendUpperSlowUTF8(arena, s, intermediate, charge)
}

func appendUpperSlowUTF8(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	needsChange := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			need := int64(i)
			for j := i; j < len(s); {
				b := s[j]
				if b < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToUpper(ch))))
				j += size
			}
			if err := reserveScalarArena(intermediate, charge, arena, need, "scalar upper workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, s[:i]...)
			if needsChange {
				dst := (*arena)[start : start+i]
				for j := range dst {
					if dst[j] >= 'a' && dst[j] <= 'z' {
						dst[j] -= 'a' - 'A'
					}
				}
			}
			for i < len(s) {
				b := s[i]
				if b < utf8.RuneSelf {
					if b >= 'a' && b <= 'z' {
						b -= 'a' - 'A'
					}
					*arena = append(*arena, b)
					i++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[i:])
				*arena = utf8.AppendRune(*arena, unicode.ToUpper(ch))
				i += size
			}
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		if c >= 'a' && c <= 'z' {
			needsChange = true
		}
	}
	if !needsChange {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar upper workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = append(*arena, s...)
	dst := (*arena)[start:len(*arena)]
	for i := range dst {
		if dst[i] >= 'a' && dst[i] <= 'z' {
			dst[i] -= 'a' - 'A'
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

func trimLeftSpaceFast(s string) string {
	b := byteview.Bytes(s)
	i := 0
	if len(b) >= 8 && b[0] == ' ' {
		for i+8 <= len(b) && binary.LittleEndian.Uint64(b[i:]) == swarSpaces {
			i += 8
		}
	}
	for i < len(b) {
		c := b[i]
		if c >= utf8.RuneSelf {
			return strings.TrimLeftFunc(s[i:], unicode.IsSpace)
		}
		if !isASCIISpace(c) {
			return s[i:]
		}
		i++
	}
	return ""
}

func trimRightSpaceFast(s string) string {
	b := byteview.Bytes(s)
	i := len(b)
	if i >= 8 && b[i-1] == ' ' {
		for i >= 8 && binary.LittleEndian.Uint64(b[i-8:]) == swarSpaces {
			i -= 8
		}
	}
	for i > 0 {
		c := b[i-1]
		if c >= utf8.RuneSelf {
			return strings.TrimRightFunc(s[:i], unicode.IsSpace)
		}
		if !isASCIISpace(c) {
			return s[:i]
		}
		i--
	}
	return ""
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
		if err := reserveScalarArena(intermediate, charge, arena, need, "scalar replace workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, newS...)
		iter := 0
		for i := 0; i < len(s); {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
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
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar replace workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	pos := 0
	iter := 0
	for {
		if err := cancellationCheckpoint(cancel, iter); err != nil {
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
	if f >= float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if f <= float64(math.MinInt32) {
		return math.MinInt32
	}
	return int(f)
}

func substrSlice(s string, startF float64, hasLen bool, nF float64) string {
	if s == "" {
		return ""
	}
	start := 0
	if startF > 1 {
		if startF > float64(len(s))+1 {
			return ""
		}
		start = int(startF) - 1
	}
	maxLen := len(s)
	limit := maxLen
	if hasLen {
		if nF <= 0 {
			return ""
		}
		if nF < float64(maxLen) {
			limit = int(nF)
		}
		if start < len(s) {
			end := len(s)
			if start+limit < end {
				end = start + limit
			}
			if isASCII(s[:end]) {
				return s[start:end]
			}
		}
	} else if isASCII(s) {
		if start >= len(s) {
			return ""
		}
		return s[start:]
	}
	runeIdx := 0
	byteStart := -1
	byteEnd := len(s)
	targetEnd := -1
	if hasLen {
		targetEnd = start + limit
	}
	for i := 0; i < len(s); {
		if runeIdx == start {
			byteStart = i
		}
		if targetEnd >= 0 && runeIdx == targetEnd {
			byteEnd = i
			break
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
		runeIdx++
	}
	if byteStart < 0 {
		return ""
	}
	return s[byteStart:byteEnd]
}

func leftSlice(s string, nF float64) string {
	if s == "" {
		return ""
	}
	if isASCII(s) {
		n := clampFloatToInt(nF)
		if n < 0 {
			n = len(s) + n
		}
		if n <= 0 {
			return ""
		}
		if n >= len(s) {
			return s
		}
		return s[:n]
	}
	n := clampFloatToInt(nF)
	if n < 0 {
		n = utf8.RuneCountInString(s) + n
	}
	if n <= 0 {
		return ""
	}
	count := 0
	for i := 0; i < len(s); {
		if count == n {
			return s[:i]
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
		count++
	}
	return s
}

func rightSlice(s string, nF float64) string {
	if s == "" {
		return ""
	}
	if isASCII(s) {
		n := clampFloatToInt(nF)
		if n < 0 {
			n = len(s) + n
		}
		if n <= 0 {
			return ""
		}
		if n >= len(s) {
			return s
		}
		return s[len(s)-n:]
	}
	n := clampFloatToInt(nF)
	if n < 0 {
		n = utf8.RuneCountInString(s) + n
	}
	if n <= 0 {
		return ""
	}
	count := 0
	for i := len(s); i > 0; {
		if count == n {
			return s[i:]
		}
		_, size := utf8.DecodeLastRuneInString(s[:i])
		i -= size
		count++
	}
	return s
}

func splitPartSlice(s, delim string, field int) string {
	if delim == "" {
		total := runeCountFast(s)
		if field < 0 {
			field = total + field + 1
		}
		if field < 1 || field > total {
			return ""
		}
		if isASCII(s) {
			return s[field-1 : field]
		}
		idx := 1
		for i := 0; i < len(s); {
			_, size := utf8.DecodeRuneInString(s[i:])
			if idx == field {
				return s[i : i+size]
			}
			i += size
			idx++
		}
		return ""
	}
	if field < 0 {
		total := strings.Count(s, delim) + 1
		field = total + field + 1
		if field < 1 || field > total {
			return ""
		}
	}
	part := 1
	rem := s
	for {
		idx := strings.Index(rem, delim)
		if idx < 0 {
			if part == field {
				return rem
			}
			return ""
		}
		if part == field {
			return rem[:idx]
		}
		rem = rem[idx+len(delim):]
		part++
	}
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
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar reverse workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	if isASCII(s) {
		*arena = append(*arena, s...)
		dst := (*arena)[start:len(*arena)]
		for i, j := 0, len(dst)-1; i < j; i, j = i+1, j-1 {
			dst[i], dst[j] = dst[j], dst[i]
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	for i := len(s); i > 0; {
		_, size := utf8.DecodeLastRuneInString(s[:i])
		*arena = append(*arena, s[i-size:i]...)
		i -= size
	}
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
	if err := reserveScalarArena(intermediate, charge, arena, outBytes, "scalar pad workspace"); err != nil {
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
		return "", nil
	}
	newWord := true
	if isASCII(s) {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar initcap workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, len(s))
		start := len(*arena)
		*arena = append(*arena, s...)
		dst := (*arena)[start:len(*arena)]
		for i, c := range dst {
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
				if newWord {
					if c >= 'a' && c <= 'z' {
						dst[i] = c - ('a' - 'A')
					}
					newWord = false
				} else if c >= 'A' && c <= 'Z' {
					dst[i] = c + ('a' - 'A')
				}
			} else {
				newWord = true
			}
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	var need int64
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
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar initcap workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	for _, ch := range s {
		if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
			if newWord {
				*arena = utf8.AppendRune(*arena, unicode.ToUpper(ch))
				newWord = false
			} else {
				*arena = utf8.AppendRune(*arena, unicode.ToLower(ch))
			}
		} else {
			*arena = utf8.AppendRune(*arena, ch)
			newWord = true
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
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
	if isASCII(s) && isASCII(from) && isASCII(to) {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar translate workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, len(s))
		start := len(*arena)
		var tbl [128]int16
		for i := range tbl {
			tbl[i] = -1
		}
		for i := 0; i < len(from); i++ {
			ch := from[i]
			if tbl[ch] != -1 {
				continue
			}
			if i < len(to) {
				tbl[ch] = int16(to[i])
			} else {
				tbl[ch] = -2
			}
		}
		for i := 0; i < len(s); i++ {
			mapped := tbl[s[i]]
			if mapped == -2 {
				continue
			}
			if mapped >= 0 {
				*arena = append(*arena, byte(mapped))
			} else {
				*arena = append(*arena, s[i])
			}
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	var need int64
	for _, ch := range s {
		matchIdx := -1
		fi := 0
		for _, fc := range from {
			if fc == ch {
				matchIdx = fi
				break
			}
			fi++
		}
		if matchIdx < 0 {
			need = saturatedBytes(need, int64(utf8.RuneLen(ch)))
			continue
		}
		ti := 0
		for _, tc := range to {
			if ti == matchIdx {
				need = saturatedBytes(need, int64(utf8.RuneLen(tc)))
				break
			}
			ti++
		}
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar translate workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	for _, ch := range s {
		matchIdx := -1
		fi := 0
		for _, fc := range from {
			if fc == ch {
				matchIdx = fi
				break
			}
			fi++
		}
		if matchIdx < 0 {
			*arena = utf8.AppendRune(*arena, ch)
			continue
		}
		ti := 0
		found := false
		for _, tc := range to {
			if ti == matchIdx {
				*arena = utf8.AppendRune(*arena, tc)
				found = true
				break
			}
			ti++
		}
		if !found {
			// Deleted rune (matchIdx >= len(to runes)).
			continue
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

package sqlfunc

import (
	"bytes"
	"fmt"
	"math"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/textscan"
)

// appendLowerUTF8 appends UTF-8 lowercase of src into dst at 0 allocs/op.
func appendLowerUTF8(dst, src []byte) []byte {
	for i := 0; i < len(src); {
		b := src[i]
		if b < utf8.RuneSelf {
			dst = append(dst, textscan.Lower(b))
			i++
			continue
		}
		r, w := utf8.DecodeRune(src[i:])
		dst = utf8.AppendRune(dst, unicode.ToLower(r))
		i += w
	}
	return dst
}

// appendUpperUTF8 appends UTF-8 uppercase of src into dst at 0 allocs/op.
func appendUpperUTF8(dst, src []byte) []byte {
	for i := 0; i < len(src); {
		b := src[i]
		if b < utf8.RuneSelf {
			dst = append(dst, textscan.Upper(b))
			i++
			continue
		}
		r, w := utf8.DecodeRune(src[i:])
		dst = utf8.AppendRune(dst, unicode.ToUpper(r))
		i += w
	}
	return dst
}

func trimSpaceBytes(src []byte, left, right bool) []byte {
	start := 0
	end := len(src)
	if left {
		for start < end {
			if src[start] < utf8.RuneSelf {
				if textscan.IsSpace(src[start]) {
					start++
					continue
				}
				break
			}
			r, w := utf8.DecodeRune(src[start:end])
			if unicode.IsSpace(r) {
				start += w
				continue
			}
			break
		}
	}
	if right {
		for end > start {
			if src[end-1] < utf8.RuneSelf {
				if textscan.IsSpace(src[end-1]) {
					end--
					continue
				}
				break
			}
			r, w := utf8.DecodeLastRune(src[start:end])
			if unicode.IsSpace(r) {
				end -= w
				continue
			}
			break
		}
	}
	return src[start:end]
}

func trimCutsetBytes(src, cutset []byte, left, right bool) []byte {
	if len(src) == 0 || len(cutset) == 0 {
		return src
	}
	var asciiMask [2]uint64
	hasNonASCII := false
	for i := 0; i < len(cutset); i++ {
		b := cutset[i]
		if b < utf8.RuneSelf {
			asciiMask[b>>6] |= 1 << (b & 63)
		} else {
			hasNonASCII = true
		}
	}

	start := 0
	end := len(src)
	if left {
		for start < end {
			b := src[start]
			if b < utf8.RuneSelf {
				if asciiMask[b>>6]&(1<<(b&63)) != 0 {
					start++
					continue
				}
				break
			}
			if !hasNonASCII {
				break
			}
			r, w := utf8.DecodeRune(src[start:end])
			if bytesContainsRune(cutset, r) {
				start += w
				continue
			}
			break
		}
	}
	if right {
		for end > start {
			b := src[end-1]
			if b < utf8.RuneSelf {
				if asciiMask[b>>6]&(1<<(b&63)) != 0 {
					end--
					continue
				}
				break
			}
			if !hasNonASCII {
				break
			}
			r, w := utf8.DecodeLastRune(src[start:end])
			if bytesContainsRune(cutset, r) {
				end -= w
				continue
			}
			break
		}
	}
	return src[start:end]
}

func bytesContainsRune(b []byte, target rune) bool {
	for i := 0; i < len(b); {
		r, w := utf8.DecodeRune(b[i:])
		if r == target {
			return true
		}
		i += w
	}
	return false
}

func runeCountFast(src []byte) int {
	pos := textscan.FindNonASCII(src)
	if pos < 0 {
		return len(src)
	}
	return pos + utf8.RuneCount(src[pos:])
}

func isASCII(src []byte) bool {
	return textscan.FindNonASCII(src) < 0
}

func appendReplaceBytes(dst, src, oldB, newB []byte, idx int) ([]byte, error) {
	startLen := len(dst)
	rest := src
	for idx >= 0 {
		if len(dst)-startLen+idx+len(newB) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, rest[:idx]...)
		dst = append(dst, newB...)
		rest = rest[idx+len(oldB):]
		idx = bytes.Index(rest, oldB)
	}
	if len(dst)-startLen+len(rest) > MaxOutputBytes {
		return dst, ErrOutputLimit
	}
	return append(dst, rest...), nil
}

func evalSplitPart(src, delim []byte, field int64) ([]byte, error) {
	if field == 0 {
		return nil, fmt.Errorf("%w: split_part field position must not be zero", ErrRuntime)
	}
	if len(delim) == 0 {
		if field == 1 || field == -1 {
			return src, nil
		}
		return nil, nil
	}
	if field > 0 {
		rest := src
		var cur int64 = 1
		for {
			idx := bytes.Index(rest, delim)
			if idx < 0 {
				if cur == field {
					return rest, nil
				}
				return nil, nil
			}
			if cur == field {
				return rest[:idx], nil
			}
			rest = rest[idx+len(delim):]
			cur++
		}
	}
	// Negative field: count from the end (PostgreSQL 14+ semantics).
	target := -field
	rest := src
	var cur int64 = 1
	for {
		idx := bytes.LastIndex(rest, delim)
		if idx < 0 {
			if cur == target {
				return rest, nil
			}
			return nil, nil
		}
		if cur == target {
			return rest[idx+len(delim):], nil
		}
		rest = rest[:idx]
		cur++
	}
}

func evalSubstring(src []byte, start int64, hasLen bool, count int64) ([]byte, error) {
	if hasLen && count < 0 {
		return nil, fmt.Errorf("%w: negative substring length not allowed", ErrRuntime)
	}
	if hasLen && count == 0 {
		return nil, nil
	}
	var end int64
	if hasLen {
		if start > 0 && count > math.MaxInt64-start {
			end = math.MaxInt64
		} else {
			end = start + count
		}
		if end <= 1 {
			return nil, nil
		}
	}
	if start < 1 {
		start = 1
	}

	if isASCII(src) {
		n := int64(len(src))
		if start > n {
			return nil, nil
		}
		sIdx := int(start - 1)
		if !hasLen || end > n+1 {
			return src[sIdx:], nil
		}
		eIdx := int(end - 1)
		if eIdx <= sIdx {
			return nil, nil
		}
		return src[sIdx:eIdx], nil
	}

	// UTF-8 rune walk.
	var runeIdx int64 = 1
	byteStart := -1
	byteEnd := len(src)
	for i := 0; i < len(src); {
		if runeIdx == start {
			byteStart = i
			if !hasLen {
				return src[byteStart:], nil
			}
		}
		if hasLen && runeIdx == end {
			byteEnd = i
			break
		}
		_, w := utf8.DecodeRune(src[i:])
		i += w
		runeIdx++
	}
	if byteStart < 0 {
		return nil, nil
	}
	if byteEnd <= byteStart {
		return nil, nil
	}
	return src[byteStart:byteEnd], nil
}

func evalLeft(src []byte, n int64) []byte {
	if n == 0 || len(src) == 0 {
		return nil
	}
	if isASCII(src) {
		total := int64(len(src))
		if n < 0 {
			keep := total + n
			if keep <= 0 {
				return nil
			}
			return src[:int(keep)]
		}
		if n >= total {
			return src
		}
		return src[:int(n)]
	}
	total := int64(runeCountFast(src))
	keep := n
	if n < 0 {
		keep = total + n
	}
	if keep <= 0 {
		return nil
	}
	if keep >= total {
		return src
	}
	byteEnd := 0
	for c := int64(0); c < keep && byteEnd < len(src); c++ {
		_, w := utf8.DecodeRune(src[byteEnd:])
		byteEnd += w
	}
	return src[:byteEnd]
}

func evalRight(src []byte, n int64) []byte {
	if n == 0 || len(src) == 0 {
		return nil
	}
	if isASCII(src) {
		total := int64(len(src))
		if n < 0 {
			skip := -n
			if skip >= total {
				return nil
			}
			return src[int(skip):]
		}
		if n >= total {
			return src
		}
		return src[int(total-n):]
	}
	total := int64(runeCountFast(src))
	var skip int64
	if n < 0 {
		skip = -n
	} else {
		skip = total - n
	}
	if skip <= 0 {
		return src
	}
	if skip >= total {
		return nil
	}
	byteStart := 0
	for c := int64(0); c < skip && byteStart < len(src); c++ {
		_, w := utf8.DecodeRune(src[byteStart:])
		byteStart += w
	}
	return src[byteStart:]
}

func evalStrpos(src, sub []byte) int64 {
	if len(sub) == 0 {
		return 1
	}
	idx := bytes.Index(src, sub)
	if idx < 0 {
		return 0
	}
	return int64(runeCountFast(src[:idx])) + 1
}

func appendPadBytes(dst, src []byte, targetLen int64, fill []byte, padLeft bool) ([]byte, error) {
	if targetLen <= 0 {
		return dst, nil
	}
	if targetLen > MaxOutputBytes {
		return dst, ErrOutputLimit
	}
	srcRunes := int64(runeCountFast(src))
	if srcRunes >= targetLen {
		trunc := evalLeft(src, targetLen)
		if len(trunc) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, trunc...), nil
	}
	if len(fill) == 0 {
		if len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, src...), nil
	}

	need := targetLen - srcRunes
	startLen := len(dst)
	if !padLeft {
		if len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src...)
	}

	// Repeat fill runes until `need` runes have been appended.
	fillPos := 0
	for added := int64(0); added < need; added++ {
		if fillPos >= len(fill) {
			fillPos = 0
		}
		var w int
		if fill[fillPos] < utf8.RuneSelf {
			w = 1
		} else {
			_, w = utf8.DecodeRune(fill[fillPos:])
		}
		if len(dst)-startLen+w > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, fill[fillPos:fillPos+w]...)
		fillPos += w
	}

	if padLeft {
		if len(dst)-startLen+len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src...)
	}
	return dst, nil
}

// matchLike matches text against a PostgreSQL LIKE / ILIKE pattern using
// iterative two-pointer backtracking at 0 B/op, 0 allocs/op.
func matchLike(text, pattern []byte, escape byte, foldCase bool) bool {
	ti, pi := 0, 0
	starPI := -1
	starTI := 0

	for ti < len(text) {
		if pi < len(pattern) {
			pc := pattern[pi]
			if pc == '%' {
				// Collapse consecutive '%' wildcards.
				for pi < len(pattern) && pattern[pi] == '%' {
					pi++
				}
				starPI = pi
				starTI = ti
				continue
			}
			if pc == '_' {
				_, tw := decodeRuneFast(text[ti:])
				ti += tw
				pi++
				continue
			}
			if escape != 0 && pc == escape && pi+1 < len(pattern) {
				pi++
			}
			pr, pw := decodeRuneFast(pattern[pi:])
			tr, tw := decodeRuneFast(text[ti:])
			if runesEqual(tr, pr, foldCase) {
				ti += tw
				pi += pw
				continue
			}
		}
		if starPI >= 0 {
			_, tw := decodeRuneFast(text[starTI:])
			starTI += tw
			ti = starTI
			pi = starPI
			continue
		}
		return false
	}

	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}
	return pi == len(pattern)
}

func decodeRuneFast(b []byte) (rune, int) {
	if b[0] < utf8.RuneSelf {
		return rune(b[0]), 1
	}
	return utf8.DecodeRune(b)
}

func runesEqual(a, b rune, foldCase bool) bool {
	if a == b {
		return true
	}
	if !foldCase {
		return false
	}
	if a < utf8.RuneSelf && b < utf8.RuneSelf {
		if a >= 'A' && a <= 'Z' {
			a += 'a' - 'A'
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		return a == b
	}
	return unicode.ToLower(a) == unicode.ToLower(b)
}

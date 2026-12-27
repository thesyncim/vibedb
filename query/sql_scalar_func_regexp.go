package query

import (
	"math"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/x/byteview"
)

func regexpCount(cr *compiledPGRegexp, src string, cancel *CancelFlag) (int64, error) {
	re := cr.re
	if !cr.hasLeftAnchor {
		if prefix, complete := re.LiteralPrefix(); complete {
			if prefix == "" {
				return int64(runeCountFast(src) + 1), nil
			}
			return int64(strings.Count(src, prefix)), nil
		}
		var count int64
		pos := 0
		prevMatchEnd := -1
		iter := 0
		for pos <= len(src) {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
				return 0, err
			}
			iter++
			loc := re.FindStringIndex(src[pos:])
			if loc == nil {
				break
			}
			m0 := pos + loc[0]
			m1 := pos + loc[1]
			accept := true
			if m1 == pos {
				if m0 == prevMatchEnd {
					accept = false
				}
				if pos < len(src) {
					_, width := utf8.DecodeRuneInString(src[pos:])
					pos += width
				} else {
					pos = len(src) + 1
				}
			} else {
				pos = m1
			}
			prevMatchEnd = m1
			if accept {
				count++
			}
		}
		return count, nil
	}
	if cr.beginTextOnly {
		if re.MatchString(src) {
			return 1, nil
		}
		return 0, nil
	}
	return int64(len(re.FindAllStringIndex(src, -1))), nil
}

func extractRegexpExpandName(str string) (name string, num int, rest string, ok bool) {
	if str == "" {
		return "", 0, "", false
	}
	brace := false
	if str[0] == '{' {
		brace = true
		str = str[1:]
	}
	i := 0
	for i < len(str) {
		r, size := utf8.DecodeRuneInString(str[i:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			break
		}
		i += size
	}
	if i == 0 {
		return "", 0, "", false
	}
	name = str[:i]
	if brace {
		if i >= len(str) || str[i] != '}' {
			return "", 0, "", false
		}
		i++
	}
	num = 0
	for j := 0; j < len(name); j++ {
		if name[j] < '0' || name[j] > '9' || num >= 1e8 {
			num = -1
			break
		}
		num = num*10 + int(name[j]) - '0'
	}
	if name[0] == '0' && len(name) > 1 {
		num = -1
	}
	return name, num, str[i:], true
}

func regexpExpandLen(re *regexp.Regexp, template string, match []int) int64 {
	var total int64
	for len(template) > 0 {
		before, after, ok := strings.Cut(template, "$")
		if !ok {
			total = saturatedBytes(total, int64(len(template)))
			break
		}
		total = saturatedBytes(total, int64(len(before)))
		template = after
		if template != "" && template[0] == '$' {
			total = saturatedBytes(total, 1)
			template = template[1:]
			continue
		}
		name, num, rest, ok := extractRegexpExpandName(template)
		if !ok {
			total = saturatedBytes(total, 1)
			continue
		}
		template = rest
		if num >= 0 {
			if 2*num+1 < len(match) && match[2*num] >= 0 {
				total = saturatedBytes(total, int64(match[2*num+1]-match[2*num]))
			}
		} else if idx := re.SubexpIndex(name); idx >= 0 && 2*idx+1 < len(match) && match[2*idx] >= 0 {
			total = saturatedBytes(total, int64(match[2*idx+1]-match[2*idx]))
		}
	}
	return total
}

func appendRegexpReplace(
	arena *[]byte,
	cr *compiledPGRegexp,
	src, repl string,
	global bool,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (string, error) {
	const resource = "scalar regexp_replace workspace"
	re := cr.re
	hasExpand := strings.IndexByte(repl, '$') >= 0
	if !global || cr.beginTextOnly {
		if !hasExpand {
			loc := re.FindStringIndex(src)
			if loc == nil {
				return src, nil
			}
			need := saturatedBytes(saturatedBytes(int64(loc[0]), int64(len(repl))), int64(len(src)-loc[1]))
			if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, src[:loc[0]]...)
			*arena = append(*arena, repl...)
			*arena = append(*arena, src[loc[1]:]...)
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		loc := re.FindStringSubmatchIndex(src)
		if loc == nil {
			return src, nil
		}
		expanded := regexpExpandLen(re, repl, loc)
		need := saturatedBytes(saturatedBytes(int64(loc[0]), expanded), int64(len(src)-loc[1]))
		if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, src[:loc[0]]...)
		*arena = re.ExpandString(*arena, repl, src, loc)
		*arena = append(*arena, src[loc[1]:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	if !cr.hasLeftAnchor {
		if !hasExpand {
			if prefix, complete := re.LiteralPrefix(); complete {
				return appendReplaceAll(arena, src, prefix, repl, intermediate, charge, cancel)
			}
		}
		var loc []int
		if !hasExpand {
			loc = re.FindStringIndex(src)
		} else {
			loc = re.FindStringSubmatchIndex(src)
		}
		if loc == nil {
			return src, nil
		}
		start := len(*arena)
		lastMatchEnd := 0
		searchPos := 0
		iter := 0
		for {
			if iter > 0 {
				if err := cancellationCheckpoint(cancel, iter); err != nil {
					return "", err
				}
				if searchPos > len(src) {
					break
				}
				if !hasExpand {
					loc = re.FindStringIndex(src[searchPos:])
				} else {
					loc = re.FindStringSubmatchIndex(src[searchPos:])
				}
				if loc == nil {
					break
				}
				for j := range loc {
					if loc[j] >= 0 {
						loc[j] += searchPos
					}
				}
			}
			iter++
			a0, a1 := loc[0], loc[1]
			unmatched := int64(a0 - lastMatchEnd)
			var replLen int64
			doReplace := a1 > lastMatchEnd || a0 == 0
			if doReplace {
				if !hasExpand {
					replLen = int64(len(repl))
				} else {
					replLen = regexpExpandLen(re, repl, loc)
				}
			}
			if err := reserveScalarArena(intermediate, charge, arena, saturatedBytes(unmatched, replLen), resource); err != nil {
				return "", err
			}
			*arena = append(*arena, src[lastMatchEnd:a0]...)
			if doReplace {
				if !hasExpand {
					*arena = append(*arena, repl...)
				} else {
					*arena = re.ExpandString(*arena, repl, src, loc)
				}
			}
			lastMatchEnd = a1
			_, width := utf8.DecodeRuneInString(src[searchPos:])
			if searchPos+width > a1 {
				searchPos += width
			} else if searchPos+1 > a1 {
				searchPos++
			} else {
				searchPos = a1
			}
		}
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(src)-lastMatchEnd), resource); err != nil {
			return "", err
		}
		*arena = append(*arena, src[lastMatchEnd:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	// Left-context anchored global pattern ((?m)^, \b, \B, a|^b).
	if !re.MatchString(src) {
		return src, nil
	}
	maxMatches := -1
	if !hasExpand && len(repl) > 0 {
		rem := intermediate.remaining()
		if rem >= 0 {
			limitMatches := rem/int64(len(repl)) + 2
			if limitMatches < int64(math.MaxInt) {
				maxMatches = int(limitMatches)
			}
		}
	}
	var locs [][]int
	if !hasExpand {
		locs = re.FindAllStringIndex(src, maxMatches)
	} else {
		locs = re.FindAllStringSubmatchIndex(src, maxMatches)
	}
	if len(locs) == 0 {
		return src, nil
	}
	var total int64
	lastEnd := 0
	for i, loc := range locs {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return "", err
		}
		total = saturatedBytes(total, int64(loc[0]-lastEnd))
		if !hasExpand {
			total = saturatedBytes(total, int64(len(repl)))
		} else {
			total = saturatedBytes(total, regexpExpandLen(re, repl, loc))
		}
		lastEnd = loc[1]
	}
	total = saturatedBytes(total, int64(len(src)-lastEnd))
	if err := reserveScalarArena(intermediate, charge, arena, total, resource); err != nil {
		return "", err
	}
	growScalarArena(arena, int(total))
	start := len(*arena)
	lastEnd = 0
	for _, loc := range locs {
		*arena = append(*arena, src[lastEnd:loc[0]]...)
		if !hasExpand {
			*arena = append(*arena, repl...)
		} else {
			*arena = re.ExpandString(*arena, repl, src, loc)
		}
		lastEnd = loc[1]
	}
	*arena = append(*arena, src[lastEnd:]...)
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

package query

import (
	"math"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibeexpr/sqlregex"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (cr *compiledPGRegexp) count(src string, cancel *CancelFlag) (int64, error) {
	var checkCancel func(int) error
	if cancel != nil {
		checkCancel = cancel.checkpoint
	}
	return sqlregex.CountMatches(cr.re, cr.hasLeftAnchor, cr.beginTextOnly, src, checkCancel)
}

func regexpExpandLen(re *regexp.Regexp, template string, match []int) int64 {
	return sqlregex.ExpandLen(re, template, match)
}

func findRegexpOne(re *regexp.Regexp, s string, hasExpand bool) []int {
	if hasExpand {
		return re.FindStringSubmatchIndex(s)
	}
	return re.FindStringIndex(s)
}

func regexpReplLen(re *regexp.Regexp, repl string, loc []int, hasExpand bool) int64 {
	if hasExpand {
		return regexpExpandLen(re, repl, loc)
	}
	return int64(len(repl))
}

func appendRegexpRepl(dst []byte, re *regexp.Regexp, repl, src string, loc []int, hasExpand bool) []byte {
	if hasExpand {
		return re.ExpandString(dst, repl, src, loc)
	}
	return append(dst, repl...)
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
		loc := findRegexpOne(re, src, hasExpand)
		if loc == nil {
			return src, nil
		}
		need := saturatedBytes(saturatedBytes(int64(loc[0]), regexpReplLen(re, repl, loc, hasExpand)), int64(len(src)-loc[1]))
		if err := intermediate.reserveScalarArena(charge, arena, need, resource); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, src[:loc[0]]...)
		*arena = appendRegexpRepl(*arena, re, repl, src, loc, hasExpand)
		*arena = append(*arena, src[loc[1]:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	if !cr.hasLeftAnchor {
		if !hasExpand {
			if prefix, complete := re.LiteralPrefix(); complete {
				return appendReplaceAll(arena, src, prefix, repl, intermediate, charge, cancel)
			}
		}
		loc := findRegexpOne(re, src, hasExpand)
		if loc == nil {
			return src, nil
		}
		start := len(*arena)
		lastMatchEnd, searchPos, iter := 0, 0, 0
		for {
			if iter > 0 {
				if err := cancel.checkpoint(iter); err != nil {
					return "", err
				}
				if searchPos > len(src) {
					break
				}
				if loc = findRegexpOne(re, src[searchPos:], hasExpand); loc == nil {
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
			doReplace := a1 > lastMatchEnd || a0 == 0
			var rl int64
			if doReplace {
				rl = regexpReplLen(re, repl, loc, hasExpand)
			}
			if err := intermediate.reserveScalarArena(charge, arena, saturatedBytes(int64(a0-lastMatchEnd), rl), resource); err != nil {
				return "", err
			}
			*arena = append(*arena, src[lastMatchEnd:a0]...)
			if doReplace {
				*arena = appendRegexpRepl(*arena, re, repl, src, loc, hasExpand)
			}
			lastMatchEnd = a1
			_, width := utf8.DecodeRuneInString(src[searchPos:])
			searchPos = max(searchPos+width, searchPos+1, a1)
		}
		if err := intermediate.reserveScalarArena(charge, arena, int64(len(src)-lastMatchEnd), resource); err != nil {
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
		if rem := intermediate.remaining(); rem >= 0 && rem/int64(len(repl))+2 < int64(math.MaxInt) {
			maxMatches = int(rem/int64(len(repl)) + 2)
		}
	}
	var locs [][]int
	if hasExpand {
		locs = re.FindAllStringSubmatchIndex(src, maxMatches)
	} else {
		locs = re.FindAllStringIndex(src, maxMatches)
	}
	if len(locs) == 0 {
		return src, nil
	}
	var total int64
	lastEnd := 0
	for i, loc := range locs {
		if err := cancel.checkpoint(i); err != nil {
			return "", err
		}
		total = saturatedBytes(saturatedBytes(total, int64(loc[0]-lastEnd)), regexpReplLen(re, repl, loc, hasExpand))
		lastEnd = loc[1]
	}
	total = saturatedBytes(total, int64(len(src)-lastEnd))
	if err := intermediate.reserveScalarArena(charge, arena, total, resource); err != nil {
		return "", err
	}
	growScalarArena(arena, int(total))
	start := len(*arena)
	lastEnd = 0
	for _, loc := range locs {
		*arena = append(*arena, src[lastEnd:loc[0]]...)
		*arena = appendRegexpRepl(*arena, re, repl, src, loc, hasExpand)
		lastEnd = loc[1]
	}
	*arena = append(*arena, src[lastEnd:]...)
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

package planner

import (
	"math"
	"strings"
	"unicode/utf8"
)

func rawLikePattern(pattern string) string {
	if decoded, ok := decodeCanonicalJSONString(pattern); ok {
		return decoded
	}
	return pattern
}

// LikeSelectivityEstimate estimates the selectivity of `col LIKE pattern` using
// MCV matching, equi-depth histogram prefix-range bounds (`'prefix%'`), and
// null-fraction awareness. pattern may be either a canonical JSON string scalar
// (e.g. `"foo%"` or `"null"`) or a raw SQL LIKE pattern string.
func (s ColumnStatistic) LikeSelectivityEstimate(pattern string) Estimate {
	if pattern == "null" {
		return ExactEstimate(0)
	}
	rawPattern := rawLikePattern(pattern)
	kind, literal, litRunes := classifyLikePattern(rawPattern)
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return unknownLikeSelectivity(kind, litRunes)
	}
	entry := s.catalog.columns[s.index]
	nonNull := max(0.0, 1.0-float64(entry.nullFraction))
	if nonNull == 0 {
		return ExactEstimate(0)
	}

	switch kind {
	case likePatternMatchAll:
		return ExactEstimate(nonNull)
	case likePatternExact:
		canon, err := CanonicalStatisticString(literal)
		if err != nil {
			return unknownLikeSelectivity(kind, litRunes)
		}
		return s.EqualitySelectivityEstimate(canon)
	}

	// Sum exact heavy-hitter frequencies whose string value matches rawPattern.
	mcvSum := 0.0
	for i := uint32(0); i < entry.commonCount; i++ {
		vf := s.catalog.common[entry.commonBase+i]
		valJSON := s.catalog.string(vf.value)
		if decoded, ok := decodeCanonicalJSONString(valJSON); ok && sqlLikeMatch(decoded, rawPattern) {
			mcvSum += vf.frequency
		}
	}
	mcvSum = min(nonNull, mcvSum)

	if kind == likePatternPrefix && entry.histCount > 0 {
		if canonLo, err := CanonicalStatisticString(literal); err == nil {
			nextPref, hasHi := nextLexicographicPrefix(literal)
			canonHi := ""
			if hasHi {
				if ch, errHi := CanonicalStatisticString(nextPref); errHi == nil {
					canonHi = ch
				} else {
					hasHi = false
				}
			}
			bounds := scalarRange{hasLo: true, loVal: canonLo, loInc: true, hasHi: hasHi, hiVal: canonHi}
			histEst := bounds.estimate(s, true)
			// Never underestimate below exact matching MCV mass.
			val := min(nonNull, max(histEst.Value, mcvSum))
			lo := min(val, max(histEst.Lower, mcvSum))
			hi := min(nonNull, max(val, histEst.Upper))
			return Estimate{
				Value:      val,
				Lower:      lo,
				Upper:      hi,
				Confidence: histEst.Confidence,
			}.Normalize(val)
		}
	}

	tailMass := max(0.0, nonNull-entry.commonTotal)
	tailNDV := max(1.0, entry.distinct.value-float64(entry.commonCount))
	var tailFactor float64
	if kind == likePatternPrefix {
		tailFactor = math.Pow(0.35, float64(min(litRunes, 6)))
		tailFactor = max(tailFactor, 1.0/tailNDV)
	} else {
		tailFactor = 0.25 * math.Pow(0.7, float64(min(max(0, litRunes-1), 6)))
		tailFactor = max(tailFactor, min(0.05, 1.0/tailNDV))
	}
	val := min(nonNull, mcvSum+tailMass*min(1.0, tailFactor))
	lo := min(val, mcvSum)
	hi := min(nonNull, max(val, mcvSum+tailMass))
	return Estimate{
		Value:      val,
		Lower:      lo,
		Upper:      hi,
		Confidence: float64(entry.distinct.confidence) * 0.5,
	}.Normalize(val)
}

type likePatternKind uint8

const (
	likePatternGeneral likePatternKind = iota
	likePatternMatchAll
	likePatternExact
	likePatternPrefix
)

// classifyLikePattern classifies a SQL LIKE pattern (using `%`, `_`, and `\`
// escape) into match-all, exact literal, pure prefix (`prefix%`), or general
// wildcard, returning the unescaped prefix/literal and total non-wildcard runes.
func classifyLikePattern(pattern string) (kind likePatternKind, literal string, litRunes int) {
	if pattern == "" {
		return likePatternExact, "", 0
	}
	// Fast path without escapes: zero allocations for match-all, exact literal,
	// pure prefix (`prefix%`), and general wildcard patterns.
	if strings.IndexByte(pattern, '\\') < 0 {
		firstPct := -1
		sawUnderscore := false
		sawNonWildAfterPercent := false
		sawAnyLiteral := false
		for i := 0; i < len(pattern); {
			c := pattern[i]
			if c < utf8.RuneSelf {
				i++
				if c == '%' {
					if firstPct < 0 {
						firstPct = i - 1
					}
					continue
				}
				if c == '_' {
					sawUnderscore = true
					if firstPct >= 0 {
						sawNonWildAfterPercent = true
					}
					continue
				}
				sawAnyLiteral = true
				litRunes++
				if firstPct >= 0 {
					sawNonWildAfterPercent = true
				}
				continue
			}
			_, w := utf8.DecodeRuneInString(pattern[i:])
			i += w
			sawAnyLiteral = true
			litRunes++
			if firstPct >= 0 {
				sawNonWildAfterPercent = true
			}
		}
		switch {
		case !sawAnyLiteral && !sawUnderscore && firstPct >= 0:
			return likePatternMatchAll, "", 0
		case firstPct < 0 && !sawUnderscore:
			return likePatternExact, pattern, litRunes
		case firstPct > 0 && !sawUnderscore && !sawNonWildAfterPercent:
			return likePatternPrefix, pattern[:firstPct], litRunes
		default:
			return likePatternGeneral, "", litRunes
		}
	}
	var litBuf strings.Builder
	sawPercent := false
	sawUnderscore := false
	sawNonWildAfterPercent := false
	sawAnyLiteral := false
	escaped := false

	for i := 0; i < len(pattern); {
		r, w := utf8.DecodeRuneInString(pattern[i:])
		i += w
		if escaped {
			escaped = false
			sawAnyLiteral = true
			litRunes++
			if sawPercent {
				sawNonWildAfterPercent = true
			} else if !sawUnderscore {
				litBuf.WriteRune(r)
			}
			continue
		}
		if r == '\\' {
			escaped = true
			continue
		}
		if r == '%' {
			sawPercent = true
			continue
		}
		if r == '_' {
			sawUnderscore = true
			if sawPercent {
				sawNonWildAfterPercent = true
			}
			continue
		}
		sawAnyLiteral = true
		litRunes++
		if sawPercent {
			sawNonWildAfterPercent = true
		} else if !sawUnderscore {
			litBuf.WriteRune(r)
		}
	}
	if escaped {
		// Trailing backslash treated literally.
		sawAnyLiteral = true
		litRunes++
		if sawPercent {
			sawNonWildAfterPercent = true
		} else if !sawUnderscore {
			litBuf.WriteByte('\\')
		}
	}

	switch {
	case !sawAnyLiteral && !sawUnderscore && sawPercent:
		return likePatternMatchAll, "", 0
	case !sawPercent && !sawUnderscore:
		return likePatternExact, litBuf.String(), litRunes
	case sawPercent && !sawUnderscore && !sawNonWildAfterPercent && litBuf.Len() > 0:
		return likePatternPrefix, litBuf.String(), litRunes
	default:
		return likePatternGeneral, "", litRunes
	}
}

func unknownLikeSelectivity(kind likePatternKind, litRunes int) Estimate {
	switch kind {
	case likePatternMatchAll:
		return Estimate{Value: 0.95, Lower: 0, Upper: 1, Confidence: 0}
	case likePatternExact:
		return unknownEqualitySelectivity()
	case likePatternPrefix:
		v := max(0.01, 0.25*math.Pow(0.5, float64(min(max(0, litRunes-1), 4))))
		return Estimate{Value: v, Lower: 0, Upper: 1, Confidence: 0}
	default:
		v := max(0.02, 0.25*math.Pow(0.7, float64(min(max(0, litRunes-1), 5))))
		return Estimate{Value: v, Lower: 0, Upper: 1, Confidence: 0}
	}
}

// nextLexicographicPrefix returns the smallest valid UTF-8 string strictly
// greater than every string starting with prefix, or ("", false) if none exists.
func nextLexicographicPrefix(prefix string) (string, bool) {
	for len(prefix) > 0 {
		r, size := utf8.DecodeLastRuneInString(prefix)
		if r == utf8.RuneError && size == 1 {
			return "", false
		}
		next := r + 1
		if next >= 0xD800 && next <= 0xDFFF {
			next = 0xE000
		}
		if next <= utf8.MaxRune {
			return prefix[:len(prefix)-size] + string(next), true
		}
		prefix = prefix[:len(prefix)-size]
	}
	return "", false
}

// decodeCanonicalJSONString decodes a canonical JSON string scalar without
// allocations when no escape sequences are present.
func decodeCanonicalJSONString(val string) (string, bool) {
	if len(val) < 2 || val[0] != '"' || val[len(val)-1] != '"' {
		return "", false
	}
	inner := val[1 : len(val)-1]
	if strings.IndexByte(inner, '\\') < 0 {
		return inner, true
	}
	var b strings.Builder
	b.Grow(len(inner))
	cur := canonicalStringCursor{value: val, index: 1}
	for {
		r, ok, err := cur.next()
		if err != nil {
			return "", false
		}
		if !ok {
			return b.String(), true
		}
		b.WriteRune(r)
	}
}

// sqlLikeMatch reports whether text matches the SQL LIKE pattern (`%`, `_`, `\`
// escape) using an allocation-free greedy/backtracking rune matcher.
func sqlLikeMatch(text, pattern string) bool {
	ti, pi := 0, 0
	starPi, starTi := -1, 0

	for ti < len(text) {
		if pi < len(pattern) {
			if pattern[pi] == '%' {
				starPi = pi
				pi++
				starTi = ti
				continue
			}
			if pattern[pi] == '_' {
				_, tw := utf8.DecodeRuneInString(text[ti:])
				ti += tw
				pi++
				continue
			}
			esc := false
			pr, pw := utf8.DecodeRuneInString(pattern[pi:])
			if pr == '\\' && pi+1 < len(pattern) {
				esc = true
				pr, pw = utf8.DecodeRuneInString(pattern[pi+1:])
			}
			tr, tw := utf8.DecodeRuneInString(text[ti:])
			if tr == pr {
				ti += tw
				if esc {
					pi += 1 + pw
				} else {
					pi += pw
				}
				continue
			}
		}
		if starPi >= 0 {
			_, tw := utf8.DecodeRuneInString(text[starTi:])
			starTi += tw
			ti = starTi
			pi = starPi + 1
			continue
		}
		return false
	}
	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}
	return pi == len(pattern)
}

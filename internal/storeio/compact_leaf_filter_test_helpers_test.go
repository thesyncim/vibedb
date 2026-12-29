package storeio

import (
	"bytes"
	"cmp"
	"math"

	"github.com/thesyncim/vibecodec/alp"
)

func (p *LeafPredicate) matchesMissing() bool {
	match := !p.Op.RequiresPresence()
	return match != p.Negate
}

func (p *LeafPredicate) numberInIntRange(raw []byte) bool {
	if p.IntLo != math.MinInt64 || !p.LoIncl {
		if c := compareNumberToInt(raw, p.IntLo); c < 0 || c == 0 && !p.LoIncl {
			return false
		}
	}
	if p.IntHi != math.MaxInt64 || !p.HiIncl {
		if c := compareNumberToInt(raw, p.IntHi); c > 0 || c == 0 && !p.HiIncl {
			return false
		}
	}
	return true
}

func (p *LeafPredicate) matchesValue(raw []byte, present bool) bool {
	if !present {
		return p.matchesMissing()
	}
	isNull := bytes.Equal(raw, []byte("null"))
	var hit bool
	switch p.Op {
	case LeafPredIsMissing:
		hit = false
	case LeafPredIsNull:
		hit = isNull
	case LeafPredIsNotNull:
		hit = !isNull
	case LeafPredEqInt:
		if v, ok := CanonicalIntValue(raw); ok {
			hit = v == p.IntLo
		} else if isNumberSpelling(raw) {
			hit = compareNumberToInt(raw, p.IntLo) == 0
		}
	case LeafPredRangeInt:
		if v, ok := CanonicalIntValue(raw); ok {
			hit = (v > p.IntLo || (p.LoIncl && v == p.IntLo)) &&
				(v < p.IntHi || (p.HiIncl && v == p.IntHi))
		} else if isNumberSpelling(raw) {
			hit = p.numberInIntRange(raw)
		}
	case LeafPredEqDecimal:
		if !isNull && len(raw) > 0 && raw[0] != '"' {
			dec := toALPDecimal(p.DecLo)
			hit = alp.DecimalSpellingInRange(raw, dec, dec, true, true)
		}
	case LeafPredRangeDecimal:
		if !isNull && len(raw) > 0 && raw[0] != '"' {
			hit = alp.DecimalSpellingInRange(raw, toALPDecimal(p.DecLo), toALPDecimal(p.DecHi), p.LoIncl, p.HiIncl)
		}
	case LeafPredEqString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.Equal(raw[1:len(raw)-1], p.Str)
		}
	case LeafPredPrefixString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.HasPrefix(raw[1:len(raw)-1], p.Str)
		}
	case LeafPredInStrings:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			inner := raw[1 : len(raw)-1]
			for _, nd := range p.Strs {
				if bytes.Equal(inner, nd) {
					hit = true
					break
				}
			}
		}
	case LeafPredEqTimestamp:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if nanos, _, _, _, ok := parseTimestampStrict(raw[1 : len(raw)-1]); ok {
				hit = nanos == p.TSLo
			}
		}
	case LeafPredRangeTimestamp:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if nanos, _, _, _, ok := parseTimestampStrict(raw[1 : len(raw)-1]); ok {
				hit = (nanos > p.TSLo || (p.LoIncl && nanos == p.TSLo)) &&
					(nanos < p.TSHi || (p.HiIncl && nanos == p.TSHi))
			}
		}
	case LeafPredEqUUID:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			var b [16]byte
			if _, ok := parseUUIDStrict(b[:], raw[1:len(raw)-1]); ok {
				hit = b == p.UUID
			}
		}
	case LeafPredEqIPv4:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if b, ok := parseIPv4Strict(raw[1 : len(raw)-1]); ok {
				hit = b == p.IPv4
			}
		}
	}
	if p.Negate {
		return !hit
	}
	return hit
}

func parseDecimalAtScale(raw []byte, targetScale uint8) (int64, bool) {
	if len(raw) == 0 || targetScale > 18 {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	if i >= len(raw) {
		return 0, false
	}
	var mant uint64
	const limit uint64 = math.MaxInt64
	seenDigit := false
	seenDot := false
	frac := uint8(0)
	for i < len(raw) {
		ch := raw[i]
		if ch == '.' && !seenDot {
			seenDot = true
			i++
			continue
		}
		if ch < '0' || ch > '9' {
			return 0, false
		}
		seenDigit = true
		if seenDot {
			frac++
			if frac > targetScale {
				if ch != '0' {
					return 0, false
				}
				i++
				continue
			}
		}
		if mant > (limit-uint64(ch-'0'))/10 {
			return 0, false
		}
		mant = mant*10 + uint64(ch-'0')
		i++
	}
	if !seenDigit {
		return 0, false
	}
	for frac < targetScale {
		if mant > limit/10 {
			return 0, false
		}
		mant *= 10
		frac++
	}
	if neg {
		return -int64(mant), true
	}
	return int64(mant), true
}

func isNumberSpelling(raw []byte) bool {
	return len(raw) > 0 && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9')
}

func compareNumberToInt(raw []byte, v int64) int {
	digits, negative := raw, raw[0] == '-'
	if negative {
		digits = raw[1:]
	}
	point := 0
	if at := bytes.IndexAny(digits, "eE"); at >= 0 {
		exponent := digits[at+1:]
		digits = digits[:at]
		if len(exponent) == 0 {
			return -1
		}
		down := exponent[0] == '-'
		if down || exponent[0] == '+' {
			exponent = exponent[1:]
		}
		for _, c := range exponent {
			point = min(point*10+int(c-'0'), 1<<20)
		}
		if down {
			point = -point
		}
	}
	if at := bytes.IndexByte(digits, '.'); at >= 0 {
		point += at
	} else {
		point += len(digits)
	}
	var whole uint64
	rest, huge, at := false, false, 0
	for _, c := range digits {
		if c == '.' {
			continue
		}
		if at >= point {
			rest = rest || c != '0'
		} else if huge = huge || whole >= 1e18; !huge {
			whole = whole*10 + uint64(c-'0')
		}
		at++
	}
	for ; at < point && whole != 0 && !huge; at++ {
		if huge = whole >= 1e18; !huge {
			whole *= 10
		}
	}
	order := 0
	switch magnitude := uint64(v); {
	case !huge && !rest && whole == 0:
		return cmp.Compare(0, v)
	case negative != (v < 0):
		order = 1
	case huge:
		order = 1
	default:
		if negative {
			magnitude = -magnitude
		}
		if order = cmp.Compare(whole, magnitude); order == 0 && rest {
			order = 1
		}
	}
	if negative {
		return -order
	}
	return order
}

func testAggregateRaw(sp *LeafAggSpec, raw []byte, acc *LeafAggAcc) bool {
	if bytes.Equal(raw, []byte("null")) {
		return true
	}
	switch sp.Op {
	case LeafAggCount:
		acc.Count++
		return true
	case LeafAggSumInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		acc.HasValue = true
		acc.IntVal += iv
		return true
	case LeafAggMinInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		if !acc.HasValue || iv < acc.IntVal {
			acc.HasValue, acc.IntVal = true, iv
		}
		return true
	case LeafAggMaxInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		if !acc.HasValue || iv > acc.IntVal {
			acc.HasValue, acc.IntVal = true, iv
		}
		return true
	case LeafAggSumDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale, acc.HasValue = sp.Scale, true
		acc.IntVal += m
		return true
	case LeafAggMinDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale = sp.Scale
		if !acc.HasValue || m < acc.IntVal {
			acc.HasValue, acc.IntVal = true, m
		}
		return true
	case LeafAggMaxDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale = sp.Scale
		if !acc.HasValue || m > acc.IntVal {
			acc.HasValue, acc.IntVal = true, m
		}
		return true
	default:
		return false
	}
}

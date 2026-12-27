package tin

import (
	"math"
	"strconv"
)

// parseOr parses A OR B (left associative, flattening unboosted ORs).
func (p *tinParser) parseOr() (Query, error) {
	left, err := p.parseAnd()
	if err != nil {
		return Query{}, err
	}
	for p.acceptKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return Query{}, err
		}
		left = flattenBoolean(OpOr, left, right)
	}
	return left, nil
}

// flattenBoolean merges unboosted children of the same operator in query order.
func flattenBoolean(op Op, left, right Query) Query {
	if left.Op == op && left.Boost == 0 {
		if right.Op == op && right.Boost == 0 {
			left.Kids = append(left.Kids, right.Kids...)
			return left
		}
		left.Kids = append(left.Kids, right)
		return left
	}
	if right.Op == op && right.Boost == 0 {
		right.Kids = append([]Query{left}, right.Kids...)
		return right
	}
	return Query{Op: op, Kids: []Query{left, right}}
}

// parseAnd parses explicit and implicit AND (same level, left associative).
func (p *tinParser) parseAnd() (Query, error) {
	left, err := p.parseAndNot()
	if err != nil {
		return Query{}, err
	}
	for {
		save := p.pos
		p.skipWS()
		w := p.takeWord()
		if w == "AND" {
			if p.acceptKeyword("NOT") {
				// Bind AND NOT tightly even after an implicit AND.
				right, err := p.parseFilter()
				if err != nil {
					return Query{}, err
				}
				left = flattenAndNot(left, right)
				continue
			}
			right, err := p.parseAndNot()
			if err != nil {
				return Query{}, err
			}
			left = flattenBoolean(OpAnd, left, right)
			continue
		}
		p.pos = save
		if p.noImplicit || w == "" || continuationKeyword(w) {
			return left, nil
		}
		p.implicitOperand = true
		right, err := p.parseAndNot()
		p.implicitOperand = false
		if err != nil {
			return Query{}, err
		}
		left = flattenBoolean(OpAnd, left, right)
	}
}

// flattenAndNot collects AND NOT right sides n-ary when unboosted.
func flattenAndNot(left, right Query) Query {
	if left.Op == OpAndNot && left.Boost == 0 {
		left.Kids = append(left.Kids, right)
		return left
	}
	return Query{Op: OpAndNot, Kids: []Query{left, right}}
}

// parseAndNot parses A AND NOT B (left associative, collected n-ary).
func (p *tinParser) parseAndNot() (Query, error) {
	left, err := p.parseFilter()
	if err != nil {
		return Query{}, err
	}
	for {
		save := p.pos
		if !p.acceptKeyword("AND") || !p.acceptKeyword("NOT") {
			// A plain AND belongs to the looser level.
			p.pos = save
			return left, nil
		}
		right, err := p.parseFilter()
		if err != nil {
			return Query{}, err
		}
		left = flattenAndNot(left, right)
	}
}

// parseFilter parses a postfix IN filter.
func (p *tinParser) parseFilter() (Query, error) {
	left, err := p.parseRel()
	if err != nil {
		return Query{}, err
	}
	if !p.acceptKeyword("IN") {
		return left, nil
	}
	spec, err := p.parseFilterSpec()
	if err != nil {
		return Query{}, err
	}
	if err := p.rejectSpanStar(left); err != nil {
		return Query{}, err
	}
	return Query{Op: OpFilter, Kids: []Query{left}, Filter: spec}, nil
}

// parseFilterSpec parses FIRST/LAST/MIDDLE/WORDS windows after IN.
func (p *tinParser) parseFilterSpec() (FilterSpec, error) {
	p.skipWS()
	w, err := p.scanWord()
	if err != nil {
		return FilterSpec{}, err
	}
	switch {
	case w == "FIRST" || w == "LAST":
		first := w == "FIRST"
		n, err := p.scanDigits("count")
		if err != nil {
			return FilterSpec{}, err
		}
		// The reference places % immediately after the number; WORDS
		// keeps the usual whitespace skip.
		if p.pos < len(p.s) && p.s[p.pos] == '%' {
			p.pos++
			if first {
				return FilterSpec{Kind: FilterFirstPct, N: n}, nil
			}
			return FilterSpec{Kind: FilterLastPct, N: n}, nil
		}
		p.skipWS()
		w2, err := p.scanWord()
		if err != nil || w2 != "WORDS" {
			return FilterSpec{}, p.errorf("expected %% or WORDS after IN FIRST/LAST count")
		}
		if first {
			return FilterSpec{Kind: FilterFirstWords, N: n}, nil
		}
		return FilterSpec{Kind: FilterLastWords, N: n}, nil
	case w == "MIDDLE":
		n, err := p.scanDigits("percent")
		if err != nil {
			return FilterSpec{}, err
		}
		if p.pos >= len(p.s) || p.s[p.pos] != '%' {
			return FilterSpec{}, p.errorf("expected %% after IN MIDDLE percent")
		}
		p.pos++
		return FilterSpec{Kind: FilterMiddlePct, N: n}, nil
	case w == "WORDS":
		x, err := p.scanDigits("start")
		if err != nil {
			return FilterSpec{}, err
		}
		p.skipWS()
		w2, err := p.scanWord()
		if err != nil || w2 != "TO" {
			return FilterSpec{}, p.errorf("expected TO in IN WORDS range")
		}
		y, err := p.scanDigits("end")
		if err != nil {
			return FilterSpec{}, err
		}
		// Query positions are 1-based; evaluation windows are 0-based
		// [Lo, Hi+1), so IN WORDS x TO y keeps tokens x-1..y-1. The
		// evaluator clamps both ends into the document.
		return FilterSpec{Kind: FilterWords, Lo: x - 1, Hi: y - 1}, nil
	default:
		return FilterSpec{}, p.errorf("expected FIRST, LAST, MIDDLE, or WORDS after IN")
	}
}

// parseRel parses span relations (left associative).
func (p *tinParser) parseRel() (Query, error) {
	left, err := p.parseProx()
	if err != nil {
		return Query{}, err
	}
	for {
		save := p.pos
		p.skipWS()
		start := p.pos
		w := p.takeWord()
		neg := w == "NOT"
		if neg {
			p.skipWS()
			w, err = p.scanWord()
			if err != nil {
				return Query{}, err
			}
		}

		var op Op
		switch {
		case w == "ENCLOSES":
			op = OpEncloses
		case w == "ENCLOSED":
			p.skipWS()
			if p.takeWord() != "BY" {
				if neg {
					return Query{}, p.errorf("expected BY after NOT ENCLOSED")
				}
				p.pos = start
				return Query{}, p.errorf("expected BY after ENCLOSED")
			}
			op = OpEnclosedBy
		case w == "OVERLAPPING":
			op = OpOverlapping
		case neg:
			return Query{}, p.errorf("NOT combines only with AND, ENCLOSES, ENCLOSED BY, or OVERLAPPING")
		case w == "BEFORE":
			op = OpBefore
		case w == "AFTER":
			op = OpAfter
		default:
			p.pos = save
			return left, nil
		}
		right, err := p.parseProx()
		if err != nil {
			return Query{}, err
		}
		if err := p.rejectSpanStar(left, right); err != nil {
			return Query{}, err
		}
		left = Query{Op: op, Kids: []Query{left, right}, Neg: neg}
	}
}

// splitAttachedProx splits THEN/N and NEAR/N written without spaces (`/`
// stays a word character so `and/or` remains one term). Only an exact
// keyword prefix with an all-digit gap qualifies.
func splitAttachedProx(w string) (ordered bool, n int, ok bool, outOfRange bool) {
	var rest string
	if len(w) > 5 && w[:5] == "THEN/" {
		ordered, rest = true, w[5:]
	} else if len(w) > 5 && w[:5] == "NEAR/" {
		rest = w[5:]
	} else {
		return false, 0, false, false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return false, 0, false, false
		}
	}
	// rest is non-empty all digits: it parses unless it exceeds 32 bits.
	v, err := strconv.ParseUint(rest, 10, 32)
	if err != nil {
		return false, 0, false, true
	}
	return ordered, int(v), true, false
}

// parseProx parses THEN/N and NEAR/N (left associative), attached or spaced.
func (p *tinParser) parseProx() (Query, error) {
	left, err := p.parseWithin()
	if err != nil {
		return Query{}, err
	}
	for {
		save := p.pos
		p.skipWS()
		start := p.pos
		w := p.takeWord()
		ordered := w == "THEN"
		var n int
		if ordered || w == "NEAR" {
			p.skipWS()
			if p.eof() || p.s[p.pos] != '/' {
				return Query{}, p.errorf("expected /N after THEN/NEAR")
			}
			p.pos++
			n, err = p.scanDigits("gap")
			if err != nil {
				return Query{}, err
			}
		} else {
			var ok, overflow bool
			ordered, n, ok, overflow = splitAttachedProx(w)
			if overflow {
				p.pos = start
				return Query{}, p.errorf("bad gap: does not fit in 32 bits")
			}
			if !ok {
				p.pos = save
				return left, nil
			}
		}
		right, err := p.parseWithin()
		if err != nil {
			return Query{}, err
		}
		if err := p.rejectSpanStar(left, right); err != nil {
			return Query{}, err
		}
		if ordered {
			left = Query{Op: OpThen, Kids: []Query{left, right}, Dist: n}
		} else {
			left = Query{Op: OpNear, Kids: []Query{left, right}, Dist: n}
		}
	}
}

// parseWithin parses a postfix WITHIN N.
func (p *tinParser) parseWithin() (Query, error) {
	node, err := p.parseBoost()
	if err != nil {
		return Query{}, err
	}
	if !p.acceptKeyword("WITHIN") {
		return node, nil
	}
	n, err := p.scanDigits("width")
	if err != nil {
		return Query{}, err
	}
	if err := p.rejectSpanStar(node); err != nil {
		return Query{}, err
	}
	return Query{Op: OpWithin, Kids: []Query{node}, Dist: n}, nil
}

// parseBoost parses postfix ^N boosts.
func (p *tinParser) parseBoost() (Query, error) {
	node, err := p.parsePrimary()
	if err != nil {
		return Query{}, err
	}
	for !p.eof() && p.s[p.pos] == '^' {
		p.pos++
		v, err := p.scanBoost()
		if err != nil {
			return Query{}, err
		}
		node.Boost = float32(v)
	}
	return node, nil
}

// scanBoost parses a boost factor in [0.0, 10000.0], accepting decimals
// and scientific notation (`^1.5`, `^1e3`).
func (p *tinParser) scanBoost() (float64, error) {
	p.skipWS()
	start := p.pos
	for p.pos < len(p.s) && (p.s[p.pos] == '.' || (p.s[p.pos] >= '0' && p.s[p.pos] <= '9')) {
		p.pos++
	}
	// An exponent binds only when it is complete (`^1e3` is 1000, while
	// `^1e` leaves a trailing term as before).
	if p.pos < len(p.s) && (p.s[p.pos] == 'e' || p.s[p.pos] == 'E') {
		j := p.pos + 1
		if j < len(p.s) && (p.s[j] == '+' || p.s[j] == '-') {
			j++
		}
		k := j
		for k < len(p.s) && p.s[k] >= '0' && p.s[k] <= '9' {
			k++
		}
		if k > j {
			p.pos = k
		}
	}
	v, err := strconv.ParseFloat(p.s[start:p.pos], 64)
	if err != nil || p.pos == start {
		return 0, p.errorf("expected a boost factor after ^")
	}
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 10000 {
		return 0, p.errorf("boost %v out of range [0.0, 10000.0]", v)
	}
	return v, nil
}

// scanDigits parses a non-negative integer. Every numeric argument fits in
// an unsigned 32-bit integer per the reference (NumberOutOfRange); larger
// values are parse errors on all platforms.
func (p *tinParser) scanDigits(what string) (int, error) {
	p.skipWS()
	start := p.pos
	for p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
		p.pos++
	}
	if p.pos == start {
		return 0, p.errorf("expected %s", what)
	}
	v, err := strconv.ParseUint(p.s[start:p.pos], 10, 32)
	if err != nil {
		return 0, p.errorf("bad %s: does not fit in 32 bits", what)
	}
	return int(v), nil
}

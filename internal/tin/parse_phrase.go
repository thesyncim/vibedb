package tin

import "strings"

// parseAtLeast parses AT LEAST N[%] OF [...].
func (p *tinParser) parseAtLeast() (Query, error) {
	p.skipWS()
	w, err := p.scanWord()
	if err != nil || w != "LEAST" {
		return Query{}, p.errorf("expected LEAST after AT")
	}
	n, err := p.scanDigits("count")
	if err != nil {
		return Query{}, err
	}
	// The reference places % immediately after the number.
	pct := false
	if !p.eof() && p.s[p.pos] == '%' {
		pct = true
		p.pos++
	}
	p.skipWS()
	w, err = p.scanWord()
	if err != nil || w != "OF" {
		return Query{}, p.errorf("expected OF after AT LEAST count")
	}
	alts, err := p.parseBracketed()
	if err != nil {
		return Query{}, err
	}
	// Percentages resolve with 64-bit math, then saturate: any threshold
	// past the list length matches nothing, so capping there keeps the
	// outcome while ruling out overflow entirely.
	threshold := n
	if pct {
		threshold = int(min((uint64(n)*uint64(len(alts))+99)/100, uint64(len(alts)+1)))
	} else if threshold > len(alts)+1 {
		threshold = len(alts) + 1
	}
	return Query{Op: OpAtLeast, Kids: alts, Threshold: threshold}, nil
}

// parseAllOf parses ALL OF [...] as an AND of alternatives.
func (p *tinParser) parseAllOf() (Query, error) {
	p.skipWS()
	w, err := p.scanWord()
	if err != nil || w != "OF" {
		return Query{}, p.errorf("expected OF after ALL")
	}
	alts, err := p.parseBracketed()
	if err != nil {
		return Query{}, err
	}
	if len(alts) == 1 {
		return alts[0], nil
	}
	return Query{Op: OpAnd, Kids: alts}, nil
}

// parseAlternatives parses [a b c] as an OR of whitespace-separated
// alternatives (never implicit AND inside).
func (p *tinParser) parseAlternatives() (Query, error) {
	alts, err := p.parseBracketed()
	if err != nil {
		return Query{}, err
	}
	if len(alts) == 1 {
		return alts[0], nil
	}
	return Query{Op: OpOr, Kids: alts}, nil
}

// parseBracketed parses the alternative list after `[`, `AT LEAST n OF`, or
// `ALL OF`. Empty `[]` is a parse error.
func (p *tinParser) parseBracketed() ([]Query, error) {
	if p.eof() || p.s[p.pos] != '[' {
		p.skipWS()
		if p.eof() || p.s[p.pos] != '[' {
			return nil, p.errorf("expected [")
		}
	}
	p.pos++ // [
	saved := p.noImplicit
	p.noImplicit = true
	defer func() { p.noImplicit = saved }()
	var alts []Query
	for {
		p.skipWS()
		if p.eof() {
			return nil, p.errorf("unclosed [")
		}
		if p.s[p.pos] == ']' {
			p.pos++
			break
		}
		alt, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		alts = append(alts, alt)
		// Commas separate alternatives (`[beer, ale]`); a comma between
		// two digits never reaches here (numeric terms join in
		// scanWord). A trailing comma leaves an empty alternative,
		// which is invalid.
		p.skipWS()
		if !p.eof() && p.s[p.pos] == ',' {
			p.pos++
			p.skipWS()
			if !p.eof() && p.s[p.pos] == ']' {
				return nil, p.errorf("empty alternative in [...]")
			}
		}
	}
	if len(alts) == 0 {
		return nil, p.errorf("empty [] is invalid")
	}
	return alts, nil
}

// parsePhrase parses "words", `_` gaps, `[a b]` per-position alternatives,
// and a trailing ~N tolerance.
func (p *tinParser) parsePhrase() (Query, error) {
	p.pos++ // "
	rawBase := p.pos
	var inner []byte
	// innerRaw maps each inner byte (plus the end) back to its raw
	// offset from rawBase, so [...] re-parses report absolute input
	// bytes even when escapes collapse two raw bytes into one.
	var innerRaw []int
	closed := false
	for p.pos < len(p.s) {
		c := p.s[p.pos]
		if c == '"' {
			closed = true
			break
		}
		if c == '\\' {
			if p.pos+1 >= len(p.s) {
				return Query{}, p.errorf("dangling escape in phrase")
			}
			// `\" \\ \_ \[ \]` resolve to the bare character (with `\ `
			// a literal space); any other `\X` passes X through, so
			// `"a\xb"` reads as the word "axb".
			innerRaw = append(innerRaw, p.pos-rawBase)
			inner = append(inner, p.s[p.pos+1])
			p.pos += 2
			continue
		}
		innerRaw = append(innerRaw, p.pos-rawBase)
		inner = append(inner, c)
		p.pos++
	}
	if !closed {
		return Query{}, p.errorf("unclosed phrase")
	}
	raw := p.s[rawBase:p.pos]
	p.pos++ // "
	innerRaw = append(innerRaw, len(raw))
	if len(inner) == 0 {
		return Query{}, p.errorf("empty \"\" is invalid")
	}
	slots, err := p.phraseSlots(string(inner), raw, rawBase, innerRaw)
	if err != nil {
		return Query{}, err
	}
	slop := 0
	if !p.eof() && p.s[p.pos] == '~' {
		p.pos++
		n, err := p.scanDigits("phrase tolerance")
		if err != nil {
			return Query{}, err
		}
		slop = n
	}
	// Leading and trailing gaps have no neighboring word to anchor to and
	// are ignored; a phrase of only gaps matches nothing.
	for len(slots) > 0 && slots[0].Any {
		slots = slots[1:]
	}
	for len(slots) > 0 && slots[len(slots)-1].Any {
		slots = slots[:len(slots)-1]
	}
	if len(slots) == 0 {
		return Query{Op: OpOr}, nil
	}
	return Query{Op: OpPhrase, Phrase: slots, Slop: slop}, nil
}

// parsePhraseBracketAlts re-parses phrase [...] content as full TINQL
// alternatives and returns each choice with its raw text. Whitespace
// separates choices (never implicit AND), commas stay literal term
// characters, and base pins errors to absolute input bytes.
func (p *tinParser) parsePhraseBracketAlts(raw string, base int) (alts []Query, altRaw []string, err error) {
	sub := &tinParser{ix: p.ix, s: raw, base: base, noImplicit: true, commaInWord: true}
	for {
		sub.skipWS()
		if sub.eof() {
			break
		}
		start := sub.pos
		var alt Query
		alt, err = sub.parseOr()
		if err != nil {
			return nil, nil, err
		}
		if sub.pos == start {
			return nil, nil, sub.errorf("empty alternative in phrase [...]")
		}
		alts = append(alts, alt)
		altRaw = append(altRaw, raw[start:sub.pos])
		sub.skipWS()
	}
	// Dictionary expansions inside brackets resolve against this
	// index's vocabulary just like top-level ones, so they gate
	// segmented search the same way.
	p.expanded = p.expanded || sub.expanded
	return alts, altRaw, nil
}

// lowerPhraseAlt lowers one re-parsed phrase [...] alternative to its
// positional token hashes: one entry per phrase position. Terms,
// implicit phrases, and ORs of those lower exactly; anything needing
// span, document, or positional evaluation (AND, proximity, filters,
// match-all) does not, and neither do non-default boosts. A dictionary
// expansion with no hits lowers to zero positions: the alternative
// matches nothing.
func lowerPhraseAlt(q Query) ([][]uint64, bool) {
	if q.Boost != 0 && q.Boost != 1 {
		return nil, false
	}
	switch q.Op {
	case OpTerm:
		return [][]uint64{{q.Term}}, true
	case OpPhrase:
		if q.Slop != 0 {
			return nil, false
		}
		slots := make([][]uint64, len(q.Phrase))
		for i, slot := range q.Phrase {
			if slot.Any {
				return nil, false
			}
			slots[i] = slot.Alts
		}
		return slots, true
	case OpOr:
		var out [][]uint64
		for _, kid := range q.Kids {
			slots, ok := lowerPhraseAlt(kid)
			if !ok {
				return nil, false
			}
			if len(slots) == 0 {
				continue
			}
			if out == nil {
				out = make([][]uint64, len(slots))
				for i, s := range slots {
					out[i] = append([]uint64(nil), s...)
				}
				continue
			}
			if len(slots) != len(out) {
				return nil, false
			}
			for i := range out {
				out[i] = append(out[i], slots[i]...)
			}
		}
		return out, true
	default:
		return nil, false
	}
}

// phraseSlots splits phrase inner text into positions. Bracket sections
// re-parse as full expressions (see parsePhraseBracketAlts); raw with
// rawBase and innerRaw map the collapsed inner bytes back to absolute
// input offsets for exact error positions.
func (p *tinParser) phraseSlots(inner, raw string, rawBase int, innerRaw []int) ([]PhrasePos, error) {
	var slots []PhrasePos
	i := 0
	skip := func() {
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
	}
	for {
		skip()
		if i >= len(inner) {
			break
		}
		switch inner[i] {
		case '_':
			slots = append(slots, PhrasePos{Any: true})
			i++
		case '[':
			j := -1
			for k := i + 1; k < len(inner); k++ {
				if inner[k] == ']' {
					j = k
					break
				}
			}
			if j == -1 {
				return nil, p.errorf("unclosed [ in phrase")
			}
			seg := inner[i+1 : j]
			// A quote inside brackets is always an escaped
			// literal (an unescaped one ends the phrase), and
			// the reference rejects it there.
			if strings.Contains(seg, "\"") {
				return nil, p.errorf("quote is not allowed inside phrase [...]")
			}
			rawSeg := raw[innerRaw[i+1]:innerRaw[j]]
			alts, altRaw, err := p.parsePhraseBracketAlts(rawSeg, rawBase+innerRaw[i+1])
			if err != nil {
				return nil, err
			}
			if len(alts) == 0 {
				return nil, p.errorf("empty [] in phrase")
			}
			// Alternatives that re-parse to span, document, or
			// positional operators have no positional lowering;
			// refuse them instead of misreading them as terms.
			// Expansions with no dictionary hits match nothing
			// and contribute no hashes to the union.
			type loweredAlt struct {
				slots [][]uint64
				raw   string
			}
			var lists []loweredAlt
			for k, alt := range alts {
				ls, ok := lowerPhraseAlt(alt)
				if !ok {
					return nil, p.errorf("phrase [...] alternatives support terms, not %q", altRaw[k])
				}
				if len(ls) == 0 {
					continue
				}
				lists = append(lists, loweredAlt{slots: ls, raw: altRaw[k]})
			}
			if len(lists) == 0 {
				return nil, p.errorf("phrase [...] alternatives match nothing")
			}
			// A written token the tokenizer splits occupies
			// consecutive positions at its slot; every
			// alternative must span the same width for the
			// phrase to stay aligned.
			width := len(lists[0].slots)
			for _, l := range lists[1:] {
				if len(l.slots) != width {
					return nil, p.errorf("phrase [...] alternatives must align in token count")
				}
			}
			// Splicing several multi-position alternatives with
			// per-position choices over-approximates (cross terms
			// pair up); a lone alternative passes through exactly.
			if len(lists) > 1 && width > 1 {
				for _, l := range lists {
					for _, s := range l.slots {
						if len(s) > 1 {
							return nil, p.errorf("phrase [...] alternative %q spans positions with alternatives", l.raw)
						}
					}
				}
			}
			for k := 0; k < width; k++ {
				var union []uint64
				for _, l := range lists {
					union = append(union, l.slots[k]...)
				}
				slots = append(slots, PhrasePos{Alts: union})
			}
			i = j + 1
		default:
			j := i
			for j < len(inner) && inner[j] != ' ' && inner[j] != '\t' {
				j++
			}
			word := inner[i:j]
			i = j
			// Inside a phrase `*?~^` are literal text: keywords,
			// wildcards, and modifiers keep no special meaning
			// here, so the tokenizer simply folds them away.
			hashes := p.foldTermTokens(word)
			for _, h := range hashes {
				slots = append(slots, PhrasePos{Alts: []uint64{h}})
			}
		}
	}
	if len(slots) == 0 {
		return nil, p.errorf("phrase analyzes to no tokens")
	}
	return slots, nil
}

package tin

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// parseStar handles standalone `*` (match-all) and `* TO B` open ranges.
func (p *tinParser) parseStar() (Query, error) {
	if p.acceptKeyword("TO") {
		hi, err := p.parseRangeBound()
		if err != nil {
			return Query{}, err
		}
		return p.rangeQuery(nil, hi)
	}
	return Query{Op: OpAll}, nil
}

// parseBareTerm handles plain terms, wildcards, fuzzy match, implicit
// phrases (`wi-fi`), and `A TO B` ranges.
func (p *tinParser) parseBareTerm(w string) (Query, error) {
	if p.implicitOperand && strings.HasPrefix(w, ":") {
		return Query{}, p.errorf("a term starting with ':' needs an explicit operator after another expression")
	}
	if _, _, attached, oor := splitAttachedProx(w); oor {
		return Query{}, p.errorf("bad gap: does not fit in 32 bits")
	} else if attached {
		return Query{}, p.errorf("proximity operator needs a left operand")
	}
	if strings.HasPrefix(w, "THEN/") || strings.HasPrefix(w, "NEAR/") {
		return Query{}, p.errorf("malformed proximity gap in %q", w)
	}
	unescaped, sawWild, err := unescapeWord(w)
	if err != nil {
		return Query{}, err
	}
	// A following TO makes this word a range bound, addressed as a
	// dictionary spelling without tokenizing (so `1,000` stays one
	// bound); a wildcard word is refused as a bound here.
	save := p.pos
	p.skipWS()
	start := p.pos
	if p.takeWord() == "TO" {
		if sawWild {
			p.pos = start
			return Query{}, p.errorf("range bounds must be exact terms")
		}
		if _, n := spellOf(unescaped); n == 0 {
			p.pos = start
			return Query{}, p.errorf("range bound %q is erased by the analyzer", w)
		}
		hi, err := p.parseRangeBound()
		if err != nil {
			return Query{}, err
		}
		lo := foldPattern(unescaped)
		return p.rangeQuery(&lo, hi)
	}
	p.pos = save
	if sawWild {
		return p.finishWildcard(unescaped)
	}
	// Most bare terms analyze to a single hash. Preserve the parser's
	// keyword, escaping and expansion checks above, but avoid a heap
	// slice for the common case.
	var single [1]uint64
	hashes := single[:0]
	if p.analyzer == AnalyzerDefault {
		scanString(unescaped, func(h uint64, _ uint32) { hashes = append(hashes, h) })
	} else {
		hashes = p.foldTermTokens(unescaped)
	}
	switch len(hashes) {
	case 0:
		return Query{}, p.errorf("term %q analyzes to no tokens", w)
	case 1:
		term := hashes[0]
		if !p.eof() && p.s[p.pos] == '~' {
			return p.parseFuzzy(term)
		}
		return Query{Op: OpTerm, Term: term}, nil
	default:
		// A trailing ~ fuzzes the last piece of a hyphenated (or
		// otherwise multi-token) word: `e-mail~1` phrases exact `e`
		// with the neighborhood of `mail`.
		if !p.eof() && p.s[p.pos] == '~' {
			if q, ok, err := p.splitFuzzy(hashes, unescaped); err != nil || ok {
				return q, err
			}
		}
		// A hyphenated (or otherwise multi-token) word searches as an
		// implicit adjacent phrase: `wi-fi` is `"wi fi"`.
		slots := make([]PhrasePos, len(hashes))
		for i, h := range hashes {
			slots[i] = PhrasePos{Alts: []uint64{h}}
		}
		return Query{Op: OpPhrase, Phrase: slots}, nil
	}
}

// patternPiece is one tokenizer-boundary run of an unescaped wildcard or
// fuzzy word: `e-mail*` splits into exact `e` and glob `mail*`.
type patternPiece struct {
	text string
	wild bool // holds an unescaped * or ?
}

// splitPattern cuts an unescaped word at tokenizer boundaries for the
// boundary-spanning rewrite. `*` and `?` never split (they are glob
// operators, not text); a backslash always separates, matching FoldTerm,
// which treats every surviving backslash as a boundary. Byte
// classification reuses scanTab and the feed rune rule, so pieces agree
// with the tokenizer by construction.
func splitPattern(unescaped string) []patternPiece {
	var out []patternPiece
	for i := 0; i < len(unescaped); {
		c := unescaped[i]
		if c == '\\' {
			i++
			continue
		}
		if c < utf8.RuneSelf {
			if scanTab[c] == 0 {
				i++
				continue
			}
		} else if word, size := patternWordRune(unescaped[i:]); !word {
			i += size
			continue
		}
		start := i
		wild := false
		for i < len(unescaped) {
			c := unescaped[i]
			if c == '*' || c == '?' {
				wild = true
				i++
				continue
			}
			if c == '\\' {
				break
			}
			if c < utf8.RuneSelf {
				if scanTab[c] == 0 {
					break
				}
				i++
				continue
			}
			word, size := patternWordRune(unescaped[i:])
			if !word {
				break
			}
			i += size
		}
		out = append(out, patternPiece{text: unescaped[start:i], wild: wild})
	}
	return out
}

// patternWordRune mirrors the tokenizer feed rune rule: Latin-1 fold bytes
// and Unicode letters/digits continue a piece, anything else separates.
func patternWordRune(s string) (bool, int) {
	r, size := utf8.DecodeRuneInString(s)
	if r < utf8.RuneSelf {
		return scanTab[byte(r)] != 0, size
	}
	if r < 256 {
		return latinFold[byte(r)] != 0, size
	}
	if r == utf8.RuneError && size <= 1 {
		return false, size
	}
	l := unicode.ToLower(r)
	return unicode.IsLetter(l) || unicode.IsDigit(l), size
}

// finishWildcard expands a bare-term wildcard word. A pattern spanning
// tokenizer boundaries (`e-mail*`) rewrites to an adjacent phrase of exact
// and glob slots per PlanetScale's rule; anything else expands to
// whole-pattern alternatives as before.
func (p *tinParser) finishWildcard(unescaped string) (Query, error) {
	if pieces := splitPattern(unescaped); len(pieces) > 1 {
		p.expanded = true
		slots := make([]PhrasePos, len(pieces))
		for i, pc := range pieces {
			var alts []uint64
			if pc.wild {
				var err error
				alts, err = p.ix.expandWildcard(foldPattern(pc.text))
				if err != nil {
					return Query{}, err
				}
			} else {
				h, n := FoldTermWithAnalyzer(pc.text, p.analyzer)
				if n != 1 {
					// Unreachable: exact pieces hold no glob chars
					// and split at every tokenizer boundary.
					// Keep the whole-pattern expansion instead of
					// guessing a partial phrase.
					return p.wholeWildcard(unescaped)
				}
				alts = []uint64{h}
			}
			if len(alts) == 0 {
				return Query{Op: OpOr}, nil
			}
			slots[i] = PhrasePos{Alts: alts}
		}
		if !p.eof() && p.s[p.pos] == '~' {
			return Query{}, p.errorf("fuzzy ~ needs an exact term, not a wildcard")
		}
		return Query{Op: OpPhrase, Phrase: slots}, nil
	}
	return p.wholeWildcard(unescaped)
}

// wholeWildcard expands one boundary-free pattern to alternatives.
func (p *tinParser) wholeWildcard(unescaped string) (Query, error) {
	p.expanded = true
	hashes, err := p.ix.expandWildcard(foldPattern(unescaped))
	if err != nil {
		return Query{}, err
	}
	if !p.eof() && p.s[p.pos] == '~' {
		return Query{}, p.errorf("fuzzy ~ needs an exact term, not a wildcard")
	}
	return orOf(hashes), nil
}

// splitFuzzy phrases the exact leading pieces of a multi-token word with
// the fuzzy neighborhood of its last piece. It reports ok=false when the
// pieces do not line up one token each, leaving the caller on the implicit
// phrase path (and its trailing-~ error).
func (p *tinParser) splitFuzzy(hashes []uint64, unescaped string) (Query, bool, error) {
	pieces := splitPattern(unescaped)
	if len(pieces) != len(hashes) {
		return Query{}, false, nil
	}
	for _, pc := range pieces {
		if pc.wild {
			return Query{}, false, nil
		}
		if _, n := FoldTerm(pc.text); n != 1 {
			return Query{}, false, nil
		}
	}
	alts, err := p.scanFuzzyHashes(hashes[len(hashes)-1])
	if err != nil {
		return Query{}, true, err
	}
	slots := make([]PhrasePos, len(hashes))
	for i, h := range hashes[:len(hashes)-1] {
		slots[i] = PhrasePos{Alts: []uint64{h}}
	}
	slots[len(slots)-1] = PhrasePos{Alts: alts}
	return Query{Op: OpPhrase, Phrase: slots}, true, nil
}

// parseFuzzy parses ~N and ~P:N after an exact term hash.
func (p *tinParser) parseFuzzy(term uint64) (Query, error) {
	alts, err := p.scanFuzzyHashes(term)
	if err != nil {
		return Query{}, err
	}
	return orOf(alts), nil
}

// scanFuzzyHashes consumes ~N or ~P:N and returns the neighborhood hashes
// of the dictionary spelling of term. A spelling the dictionary does not
// know has no neighborhood and matches nothing.
func (p *tinParser) scanFuzzyHashes(term uint64) ([]uint64, error) {
	prefix, n, err := p.scanFuzzyParams()
	if err != nil {
		return nil, err
	}
	p.expanded = true
	// The dictionary spelling of the exact term anchors the neighborhood.
	spell, ok := p.ix.dictLookup(term)
	if !ok {
		return nil, nil
	}
	return p.ix.expandFuzzy(spell, prefix, n), nil
}

// scanFuzzyParams consumes ~N or ~P:N, returning the prefix length and the
// edit distance.
func (p *tinParser) scanFuzzyParams() (prefix, n int, err error) {
	p.pos++ // ~
	p.skipWS()
	n, err = p.scanDigits("edit distance")
	if err != nil {
		return 0, 0, err
	}
	prefix = 1
	if !p.eof() && p.s[p.pos] == ':' {
		p.pos++
		prefix = n
		n, err = p.scanDigits("edit distance")
		if err != nil {
			return 0, 0, err
		}
	}
	return prefix, n, nil
}

// parseRangeBound parses a range bound word or `*` (open).
func (p *tinParser) parseRangeBound() (*string, error) {
	p.skipWS()
	if p.eof() {
		return nil, p.errorf("expected a range bound")
	}
	if p.s[p.pos] == '*' {
		// A lone `*` opens the range; anything longer stays a wildcard and
		// is refused as a bound.
		w, err := p.scanWord()
		if err != nil {
			return nil, err
		}
		if w == "*" {
			return nil, nil
		}
		return nil, p.errorf("range bounds must be exact terms")
	}
	w, err := p.scanWord()
	if err != nil {
		return nil, err
	}
	unescaped, sawWild, err := unescapeWord(w)
	if err != nil {
		return nil, err
	}
	if sawWild {
		return nil, p.errorf("range bounds must be exact terms")
	}
	// Bounds address dictionary spellings without tokenizing (so
	// `1,000` stays one bound); a bound the analyzer erases entirely
	// is rejected rather than treated as open.
	if _, n := spellOf(unescaped); n == 0 {
		return nil, p.errorf("range bound %q is erased by the analyzer", w)
	}
	s := foldPattern(unescaped)
	return &s, nil
}

// rangeQuery builds an inclusive term-dictionary range; a reversed range
// matches nothing.
func (p *tinParser) rangeQuery(lo, hi *string) (Query, error) {
	p.expanded = true
	if lo != nil && hi != nil && *lo > *hi {
		return Query{Op: OpOr}, nil
	}
	return orOf(p.ix.expandRange(lo, hi)), nil
}

// orOf packs hashes as an OR of terms; empty input matches nothing.
func orOf(hashes []uint64) Query {
	if len(hashes) == 0 {
		return Query{Op: OpOr}
	}
	if len(hashes) == 1 {
		return Query{Op: OpTerm, Term: hashes[0]}
	}
	kids := make([]Query, len(hashes))
	for i, h := range hashes {
		kids[i] = Query{Op: OpTerm, Term: h}
	}
	return Query{Op: OpOr, Kids: kids}
}

// parseMatches parses MATCHES <regex>: a full-term match over spellings,
// unfolded (patterns address the normalized dictionary form). The pattern
// runs to unescaped whitespace; unescaped ) and ] close a group or class
// opened inside the pattern and end it otherwise.
func (p *tinParser) parseMatches() (Query, error) {
	p.skipWS()
	start := p.pos
	var sb []byte
	groups, classes := 0, 0
	for p.pos < len(p.s) {
		c := p.s[p.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			break
		}
		if c == '\\' && p.pos+1 < len(p.s) {
			// `\ ` is a literal space; every other sequence passes
			// through untouched (an escaped bracket never opens or
			// closes a group or class).
			if p.s[p.pos+1] == ' ' {
				sb = append(sb, ' ')
			} else {
				sb = append(sb, '\\', p.s[p.pos+1])
			}
			p.pos += 2
			continue
		}
		switch c {
		case '(':
			if classes == 0 {
				groups++
			}
		case '[':
			if classes == 0 {
				classes++
			}
		case ')':
			if classes == 0 {
				if groups == 0 {
					goto done
				}
				groups--
			}
		case ']':
			if classes == 0 {
				goto done
			}
			classes--
		case '"':
			return Query{}, p.errorf("regex ends at %q; escape whitespace as \\ ", string(c))
		}
		sb = append(sb, c)
		p.pos++
	}
done:
	if p.pos == start {
		return Query{}, p.errorf("expected a pattern after MATCHES")
	}
	p.expanded = true
	re, err := regexp.Compile("^(?:" + string(sb) + ")$")
	if err != nil {
		return Query{}, p.errorf("bad pattern: %v", err)
	}
	hashes, err := p.ix.expandRegexp(re)
	if err != nil {
		return Query{}, err
	}
	return orOf(hashes), nil
}

// parseContains parses CONTAINS <term>: a plain single term.
func (p *tinParser) parseContains() (Query, error) {
	p.skipWS()
	w, err := p.scanWord()
	if err != nil {
		return Query{}, err
	}
	if w == "*" || w == "MATCHES" || w == "CONTAINS" || w == "AT" || w == "ALL" {
		return Query{}, p.errorf("CONTAINS needs a plain term")
	}
	unescaped, sawWild, err := unescapeWord(w)
	if err != nil {
		return Query{}, err
	}
	// CONTAINS takes the same word shapes as a bare term — wildcards and
	// fuzzy included — but never creates a phrase: a wildcard expands to
	// whole-pattern alternatives and a multi-token word stays a single
	// term, which has no spelling in the token dictionary and matches
	// nothing.
	if sawWild {
		return p.wholeWildcard(unescaped)
	}
	hashes := p.foldTermTokens(unescaped)
	switch len(hashes) {
	case 0:
		return Query{}, p.errorf("CONTAINS needs exactly one term")
	case 1:
		term := hashes[0]
		if !p.eof() && p.s[p.pos] == '~' {
			return p.parseFuzzy(term)
		}
		return Query{Op: OpTerm, Term: term}, nil
	default:
		if !p.eof() && p.s[p.pos] == '~' {
			if _, _, err := p.scanFuzzyParams(); err != nil {
				return Query{}, err
			}
		}
		return Query{Op: OpOr}, nil
	}
}

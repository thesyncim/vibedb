package tin

import (
	"fmt"
	"strings"
)

// TINQL surface syntax. ParseTINQL compiles the query language documented by
// PlanetScale's TIN — terms, wildcards, fuzzy match, ranges, MATCHES,
// phrases with gaps and per-position alternatives, boolean operators,
// AT LEAST/ALL OF alternatives, THEN/NEAR/WITHIN proximity, span relations,
// and IN positional filters — down to the evaluator AST.
//
// Grammar notes where TIN leaves room: brackets never admit implicit AND
// (whitespace separates alternatives there); postfix `^`/`~` bind without
// intervening space. Keywords are strictly UPPER CASE, so lowercase spellings stay
// searchable terms. Expansion operators resolve against the
// index dictionary at parse time, so evaluation never sees surface syntax.
// Parsing allocates per query shape; evaluation over the result stays
// steady-state.

// ParseTINQL compiles input to a Query. Inputs that analyze to no tokens
// (empty, whitespace, bare punctuation without syntax) yield an empty OpOr
// that matches nothing, per TIN's rule; explicit empty syntax (`""`, `[]`)
// is a parse error.
func (ix *Index) ParseTINQL(input string) (Query, error) {
	ix.rlockVocab()
	defer ix.mu.RUnlock()
	return parseTINQLWithAnalyzer(ix, input, ix.analyzer)
}

func parseTINQLWithDict(dict dictExpander, input string) (Query, error) {
	return parseTINQLWithAnalyzer(dict, input, AnalyzerDefault)
}

func parseTINQLWithAnalyzer(dict dictExpander, input string, analyzer Analyzer) (Query, error) {
	p := &tinParser{ix: dict, s: input, analyzer: analyzer}
	p.skipWS()
	if p.eof() {
		return Query{Op: OpOr}, nil
	}
	if !hasSyntax(input) {
		var n int
		if analyzer == AnalyzerDefault {
			scanString(input, func(uint64, uint32) { n++ })
		} else {
			scanPortugueseString(input, analyzer == AnalyzerPortugueseStop, nil, func(uint64, uint32, []byte) { n++ })
		}
		if n == 0 {
			return Query{Op: OpOr}, nil
		}
	}
	q, err := p.parseOr()
	if err != nil {
		return Query{}, err
	}
	p.skipWS()
	if !p.eof() {
		return Query{}, p.errorf("unexpected trailing input")
	}
	q.Expanded = p.expanded
	return q, nil
}

// hasSyntax reports whether input holds any TINQL syntax character; without
// one, a token-free input matches nothing instead of erroring. `;` and `,`
// count as syntax: neither ever stands alone validly, so a bare `;` (or
// stray `,`) reaches the real parser and errors instead of leniently
// matching nothing.
func hasSyntax(s string) bool {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"', '(', ')', '[', ']', '~', '^', '*', '?', ';', ',':
			return true
		}
	}
	return false
}

type tinParser struct {
	ix  dictExpander
	s   string
	pos int
	// noImplicit disables juxtaposition-AND inside [...] lists, where
	// whitespace separates alternatives instead.
	noImplicit bool
	// implicitOperand marks the juxtaposition-AND path of parseAnd: the
	// operand arrived with no explicit operator. A term starting with
	// ':' is rejected there (it needs an explicit operator after
	// another expression); explicit positions allow it.
	implicitOperand bool
	// expanded records dictionary expansion: a wildcard, fuzzy,
	// MATCHES, or range operator shaped the query from the index's
	// vocabulary. Segmented search serves only unexpanded queries from
	// one parse, since each shard would expand the pattern differently.
	expanded bool
	// base shifts reported error bytes to the absolute input offset
	// when re-parsing an embedded segment (phrase [...] content).
	base int
	// commaInWord keeps commas inside words for phrase [...] re-parses,
	// where commas are literal term characters rather than alternative
	// separators.
	commaInWord bool
	// analyzer mirrors Index.analyzer so query terms match indexed stems.
	analyzer Analyzer
}

// rejectSpanStar errors when a span, relation, or positional operator
// takes the document-level match-all as a direct operand.
func (p *tinParser) rejectSpanStar(kids ...Query) error {
	for _, k := range kids {
		if k.Op == OpAll {
			return p.errorf("MatchAll (*) is not valid inside a span/positional context")
		}
	}
	return nil
}

func (p *tinParser) errorf(format string, args ...interface{}) error {
	return fmt.Errorf("tinql at byte %d: %s", p.pos+p.base, fmt.Sprintf(format, args...))
}

func (p *tinParser) eof() bool { return p.pos >= len(p.s) }

func (p *tinParser) skipWS() {
	for p.pos < len(p.s) {
		switch p.s[p.pos] {
		case ' ', '\t', '\n', '\r', '\v', '\f':
			p.pos++
		default:
			return
		}
	}
}

// isDelim reports TINQL word boundaries: whitespace, structural characters,
// and the postfix/prefix operators. Slash stays a word character (`and/or`
// is one term), as do `%` and digit-flanked commas (`100%`, `47,000`);
// a bare semicolon is refused outright.
func isDelim(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '\v', '\f', '"', '(', ')', '[', ']', '~', '^', ';':
		return true
	}
	return false
}

// isDigit reports ASCII digits for the numeric-comma rule.
func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// scanWord consumes one raw word with escapes intact.
func (p *tinParser) scanWord() (string, error) {
	if p.eof() {
		return "", p.errorf("expected a term")
	}
	w := p.takeWord()
	if w == "" {
		return "", p.errorf("unexpected %q", string(p.s[p.pos]))
	}
	return w, nil
}

// acceptKeyword consumes one exact, unescaped keyword. On a miss even
// the leading whitespace belongs to the enclosing production.
func (p *tinParser) acceptKeyword(kw string) bool {
	save := p.pos
	p.skipWS()
	if strings.HasPrefix(p.s[p.pos:], kw) && p.takeWord() == kw {
		return true
	}
	p.pos = save
	return false
}

// takeWord leaves the cursor unchanged at a delimiter. Both lookahead
// and consumption must agree on escaped delimiters and numeric commas.
func (p *tinParser) takeWord() string {
	start := p.pos
	for p.pos < len(p.s) && !isDelim(p.s[p.pos]) {
		if p.s[p.pos] == ',' && !p.commaInWord &&
			!(p.pos > start && isDigit(p.s[p.pos-1]) && p.pos+1 < len(p.s) && isDigit(p.s[p.pos+1])) {
			// A comma between two digits is a numeric separator
			// (`47,000`); anywhere else it ends the word (an
			// alternatives separator inside [...], an error outside).
			break
		}
		if p.s[p.pos] == '\\' {
			p.pos++
			if p.pos >= len(p.s) {
				break // trailing backslash stays literal
			}
		}
		p.pos++
	}
	return p.s[start:p.pos]
}

// A continuation keyword cannot begin an implicit AND operand. Compare
// raw words so escaped and lowercase spellings remain searchable.
func continuationKeyword(w string) bool {
	switch w {
	case "OR", "AND", "NOT", "THEN", "NEAR", "WITHIN", "IN", "TO",
		"ENCLOSES", "ENCLOSED", "OVERLAPPING", "BEFORE", "AFTER",
		"OF", "LEAST", "FIRST", "LAST", "MIDDLE", "WORDS":
		return true
	}
	return false
}

// unescapeWord resolves `\` escapes and reports bare (active) `*`/`?`
// markers. A backslash escapes `*`, `?`, and itself; before anything
// else it stays literal (`foo\bar`, `C:\path`). A trailing backslash
// stays literal too.
func unescapeWord(raw string) (unescaped string, sawWild bool, err error) {
	if !strings.Contains(raw, "\\") {
		return raw, strings.ContainsAny(raw, "*?"), nil
	}
	sb := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); {
		c := raw[i]
		if c != '\\' {
			if c == '*' || c == '?' {
				sawWild = true
			}
			sb = append(sb, c)
			i++
			continue
		}
		i++
		if i >= len(raw) {
			sb = append(sb, '\\')
			break
		}
		e := raw[i]
		if e == '*' || e == '?' || e == '\\' {
			sb = append(sb, e)
			i++
			continue
		}
		sb = append(sb, '\\', e)
		i++
	}
	return string(sb), sawWild, nil
}

// foldTokens folds raw term text to its token hashes under AnalyzerDefault.
func foldTokens(raw string) []uint64 {
	var out []uint64
	scanString(raw, func(h uint64, _ uint32) { out = append(out, h) })
	return out
}

func (p *tinParser) foldTermTokens(raw string) []uint64 {
	if p.analyzer == AnalyzerDefault {
		return foldTokens(raw)
	}
	var out []uint64
	scanPortugueseString(raw, p.analyzer == AnalyzerPortugueseStop, nil, func(h uint64, _ uint32, _ []byte) {
		out = append(out, h)
	})
	return out
}

// parsePrimary parses terms, phrases, brackets, groups, MATCHES, CONTAINS,
// AT LEAST/ALL OF, and `*`.
func (p *tinParser) parsePrimary() (Query, error) {
	p.skipWS()
	if p.eof() {
		return Query{}, p.errorf("expected a query term")
	}
	switch p.s[p.pos] {
	case '(':
		p.pos++
		q, err := p.parseOr()
		if err != nil {
			return Query{}, err
		}
		p.skipWS()
		if p.eof() || p.s[p.pos] != ')' {
			return Query{}, p.errorf("expected )")
		}
		p.pos++
		return q, nil
	case '[':
		return p.parseAlternatives()
	case '"':
		return p.parsePhrase()
	case '~', '^', '%', ',', ';', ')', ']':
		return Query{}, p.errorf("unexpected %q", string(p.s[p.pos]))
	}
	w, err := p.scanWord()
	if err != nil {
		return Query{}, err
	}
	switch {
	case w == "*":
		return p.parseStar()
	case w == "MATCHES":
		return p.parseMatches()
	case w == "CONTAINS":
		return p.parseContains()
	case w == "AT":
		return p.parseAtLeast()
	case w == "ALL":
		return p.parseAllOf()
	case continuationKeyword(w):
		return Query{}, p.errorf("unexpected keyword %q here", w)
	default:
		return p.parseBareTerm(w)
	}
}

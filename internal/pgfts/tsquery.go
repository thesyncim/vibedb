package pgfts

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// stopNode is an internal sentinel returned by the recursive-descent parser
// when a lexeme (or compound sub-expression) reduced solely to dropped stopwords.
const stopNode int32 = -2

// ToTSQueryInto parses a PostgreSQL tsquery expression using regconfig cfg
// into dst. Supports &, |, !, <->, <N>, :*, :A..:D weight masks, quoted
// lexemes, and parentheses with exact PostgreSQL precedence (! > <N> > & > |).
// Warm calls reusing dst execute with 0 B/op, 0 allocs/op.
func ToTSQueryInto(dst *TSQuery, cfg Config, expr string) error {
	if dst == nil {
		return fmt.Errorf("pgfts: nil destination TSQuery")
	}
	dst.Reset()
	dst.Config = cfg

	p := tsqParser{
		dst:     dst,
		cfg:     cfg,
		analyze: true,
		s:       expr,
	}
	p.skipWS()
	if p.eof() {
		return nil
	}
	root, _, err := p.parseOr()
	if err != nil {
		dst.Reset()
		return err
	}
	p.skipWS()
	if !p.eof() {
		dst.Reset()
		return fmt.Errorf("pgfts: unexpected token at byte %d in tsquery %q", p.pos, expr)
	}
	if root == stopNode {
		dst.Root = NoNode
		return nil
	}
	dst.Root = root
	return nil
}

// ParseTSQueryInto parses a raw PostgreSQL tsquery literal (equivalent to
// expr::tsquery / tsqueryin, preserving lexemes verbatim without re-stemming or
// stopword removal) into dst. Warm calls reusing dst execute with 0 allocs/op.
func ParseTSQueryInto(dst *TSQuery, expr string) error {
	if dst == nil {
		return fmt.Errorf("pgfts: nil destination TSQuery")
	}
	dst.Reset()
	dst.Config = ConfigSimple

	p := tsqParser{
		dst:     dst,
		cfg:     ConfigSimple,
		analyze: false,
		s:       expr,
	}
	p.skipWS()
	if p.eof() {
		return nil
	}
	root, _, err := p.parseOr()
	if err != nil {
		dst.Reset()
		return err
	}
	p.skipWS()
	if !p.eof() {
		dst.Reset()
		return fmt.Errorf("pgfts: unexpected token at byte %d in tsquery %q", p.pos, expr)
	}
	if root == stopNode {
		dst.Root = NoNode
		return nil
	}
	dst.Root = root
	return nil
}

// PlainToTSQueryInto tokenizes free-text input under cfg and AND-joins all
// surviving stems into dst (PostgreSQL plainto_tsquery). Never returns a syntax
// error. Warm calls reusing dst execute with 0 B/op, 0 allocs/op.
func PlainToTSQueryInto(dst *TSQuery, cfg Config, text string) *TSQuery {
	if dst == nil {
		dst = &TSQuery{}
	}
	dst.Reset()
	dst.Config = cfg
	dst.scratch.toks = dst.scratch.toks[:0]

	n := tokenizeQueryText(dst, cfg, text, false)
	if n == 0 {
		return dst
	}
	root := addLexemeNode(dst, dst.scratch.toks[0], 0, false)
	for i := 1; i < n; i++ {
		right := addLexemeNode(dst, dst.scratch.toks[i], 0, false)
		root = addBinaryNode(dst, OpAnd, root, right, 0)
	}
	dst.Root = root
	return dst
}

// PhraseToTSQueryInto tokenizes text under cfg and joins surviving stems with
// exact positional distances (<-> when adjacent, <N> across dropped stopwords,
// matching PostgreSQL phraseto_tsquery). Never returns a syntax error.
// Warm calls reusing dst execute with 0 B/op, 0 allocs/op.
func PhraseToTSQueryInto(dst *TSQuery, cfg Config, text string) *TSQuery {
	if dst == nil {
		dst = &TSQuery{}
	}
	dst.Reset()
	dst.Config = cfg
	dst.scratch.toks = dst.scratch.toks[:0]

	n := tokenizeQueryText(dst, cfg, text, false)
	if n == 0 {
		return dst
	}
	dst.Root = buildPhraseChain(dst, dst.scratch.toks[:n], 0, false)
	return dst
}

// WebsearchToTSQueryInto parses PostgreSQL 11+ websearch syntax ("exact phrase",
// OR, -excluded, unmatched quotes handled gracefully without syntax error) into
// dst using regconfig cfg. Warm calls reusing dst execute with 0 B/op, 0 allocs/op.
func WebsearchToTSQueryInto(dst *TSQuery, cfg Config, text string) *TSQuery {
	if dst == nil {
		dst = &TSQuery{}
	}
	dst.Reset()
	dst.Config = cfg
	dst.scratch.orNodes = dst.scratch.orNodes[:0]
	dst.scratch.andNodes = dst.scratch.andNodes[:0]

	flushAnd := func() {
		if len(dst.scratch.andNodes) == 0 {
			return
		}
		acc := dst.scratch.andNodes[0]
		for _, id := range dst.scratch.andNodes[1:] {
			acc = addBinaryNode(dst, OpAnd, acc, id, 0)
		}
		dst.scratch.orNodes = append(dst.scratch.orNodes, acc)
		dst.scratch.andNodes = dst.scratch.andNodes[:0]
	}

	i, n := 0, len(text)
	for i < n {
		// Skip whitespace and non-syntax separators.
		for i < n && isASCIIWS(text[i]) {
			i++
		}
		if i >= n {
			break
		}

		// Handle leading '-' negation (only when followed directly by a word or '"').
		negated := false
		if text[i] == '-' {
			// Consume consecutive '-' markers (e.g. '--cat' ignores stray hyphens).
			j := i
			for j < n && text[j] == '-' {
				j++
			}
			if j < n && (text[j] == '"' || isWebWordStart(text[j:])) {
				negated = true
				i = j
			} else {
				// Standalone '-' followed by whitespace/punctuation: ignore.
				i = j
				continue
			}
		}

		// Quoted phrase: "..."
		if text[i] == '"' {
			// Scan ahead for a matching closing quote.
			closeRel := strings.IndexByte(text[i+1:], '"')
			if closeRel < 0 {
				// Unmatched quote: per PG 11+ websearch spec, ignore stray '"'
				// without syntax error and parse remaining words normally.
				i++
				continue
			}
			closeIdx := i + 1 + closeRel
			inner := text[i+1 : closeIdx]
			i = closeIdx + 1
			dst.scratch.toks = dst.scratch.toks[:0]
			cnt := tokenizeQueryText(dst, cfg, inner, false)
			if cnt == 0 {
				continue
			}
			node := buildPhraseChain(dst, dst.scratch.toks[:cnt], 0, false)
			if negated {
				node = addUnaryNode(dst, OpNot, node)
			}
			dst.scratch.andNodes = append(dst.scratch.andNodes, node)
			continue
		}

		// Check standalone case-insensitive OR operator (only when not negated).
		if !negated && i+2 <= n &&
			(text[i] == 'o' || text[i] == 'O') &&
			(text[i+1] == 'r' || text[i+1] == 'R') &&
			(i+2 == n || isWebORBoundary(text[i+2:])) {
			i += 2
			flushAnd()
			continue
		}

		// Scan one unquoted word-run until whitespace, '"', or EOF.
		// Punctuation inside/around the word (including internal hyphens like
		// 'bem-estar') is tokenized naturally under cfg.
		start := i
		for i < n && !isASCIIWS(text[i]) && text[i] != '"' {
			i++
		}
		segment := text[start:i]
		dst.scratch.toks = dst.scratch.toks[:0]
		cnt := tokenizeQueryText(dst, cfg, segment, false)
		if cnt == 0 {
			continue
		}
		var node int32
		if cnt == 1 {
			node = addLexemeNode(dst, dst.scratch.toks[0], 0, false)
		} else {
			// Hyphenated / punctuation-split compound token (e.g. 'bem-estar'):
			// join its analyzed pieces as a phrase, matching PG websearch behavior.
			node = buildPhraseChain(dst, dst.scratch.toks[:cnt], 0, false)
		}
		if negated {
			node = addUnaryNode(dst, OpNot, node)
		}
		dst.scratch.andNodes = append(dst.scratch.andNodes, node)
	}

	flushAnd()
	if len(dst.scratch.orNodes) == 0 {
		dst.Root = NoNode
		return dst
	}
	root := dst.scratch.orNodes[0]
	for _, id := range dst.scratch.orNodes[1:] {
		root = addBinaryNode(dst, OpOr, root, id, 0)
	}
	dst.Root = root
	return dst
}

func isWebWordStart(s string) bool {
	if len(s) == 0 {
		return false
	}
	c := s[0]
	if c < utf8.RuneSelf {
		return scanTab[c] != 0
	}
	r, size := utf8.DecodeRuneInString(s)
	if r == utf8.RuneError && size <= 1 {
		return false
	}
	if isCombiningMark(r) || foldRune(r) != 0 {
		return true
	}
	l := unicode.ToLower(r)
	return unicode.IsLetter(l) || unicode.IsDigit(l)
}

func isWebORBoundary(s string) bool {
	if len(s) == 0 {
		return true
	}
	c := s[0]
	if c < utf8.RuneSelf {
		return isASCIIWS(c) || c == '"'
	}
	return false
}

// --- AST Pool Constructors ---------------------------------------------------

func addLexemeNode(dst *TSQuery, tok queryTok, weightMask uint8, prefix bool) int32 {
	id := int32(len(dst.Nodes))
	dst.Nodes = append(dst.Nodes, QueryNode{
		Op:         OpLexeme,
		WeightMask: weightMask,
		Prefix:     prefix,
		Left:       NoNode,
		Right:      NoNode,
		LexOff:     tok.lexOff,
		LexLen:     tok.lexLen,
		RawOff:     tok.rawOff,
		RawLen:     tok.rawLen,
	})
	return id
}

func addUnaryNode(dst *TSQuery, op QueryOp, child int32) int32 {
	id := int32(len(dst.Nodes))
	dst.Nodes = append(dst.Nodes, QueryNode{
		Op:    op,
		Left:  child,
		Right: NoNode,
	})
	return id
}

func addBinaryNode(dst *TSQuery, op QueryOp, left, right int32, dist uint16) int32 {
	id := int32(len(dst.Nodes))
	dst.Nodes = append(dst.Nodes, QueryNode{
		Op:    op,
		Dist:  dist,
		Left:  left,
		Right: right,
	})
	return id
}

func buildPhraseChain(dst *TSQuery, toks []queryTok, weightMask uint8, prefix bool) int32 {
	root := addLexemeNode(dst, toks[0], weightMask, prefix)
	for i := 1; i < len(toks); i++ {
		d := uint32(1)
		if toks[i].pos >= toks[i-1].pos {
			d = toks[i].pos - toks[i-1].pos
		}
		if d > uint32(MaxPhraseDistance) {
			d = uint32(MaxPhraseDistance)
		}
		right := addLexemeNode(dst, toks[i], weightMask, prefix)
		root = addBinaryNode(dst, OpPhrase, root, right, uint16(d))
	}
	return root
}

// --- Recursive-Descent Parser for ToTSQueryInto & ParseTSQueryInto -----------

type tsqParser struct {
	dst     *TSQuery
	cfg     Config
	analyze bool
	s       string
	pos     int
}

func (p *tsqParser) eof() bool { return p.pos >= len(p.s) }

func (p *tsqParser) skipWS() {
	for p.pos < len(p.s) && isASCIIWS(p.s[p.pos]) {
		p.pos++
	}
}

func (p *tsqParser) parseOr() (int32, uint16, error) {
	left, trailing, err := p.parseAnd()
	if err != nil {
		return NoNode, 0, err
	}
	for {
		p.skipWS()
		if p.eof() || p.s[p.pos] != '|' {
			return left, trailing, nil
		}
		p.pos++
		right, rTrail, err := p.parseAnd()
		if err != nil {
			return NoNode, 0, err
		}
		switch {
		case left == stopNode:
			left, trailing = right, rTrail
		case right == stopNode:
			// Keep left.
		default:
			left = addBinaryNode(p.dst, OpOr, left, right, 0)
			trailing = 0
		}
	}
}

func (p *tsqParser) parseAnd() (int32, uint16, error) {
	left, trailing, err := p.parsePhrase()
	if err != nil {
		return NoNode, 0, err
	}
	for {
		p.skipWS()
		if p.eof() || p.s[p.pos] != '&' {
			return left, trailing, nil
		}
		p.pos++
		right, rTrail, err := p.parsePhrase()
		if err != nil {
			return NoNode, 0, err
		}
		switch {
		case left == stopNode:
			left, trailing = right, rTrail
		case right == stopNode:
			// Keep left.
		default:
			left = addBinaryNode(p.dst, OpAnd, left, right, 0)
			trailing = 0
		}
	}
}

func (p *tsqParser) parsePhrase() (int32, uint16, error) {
	left, trailing, err := p.parseNot()
	if err != nil {
		return NoNode, 0, err
	}
	for {
		p.skipWS()
		if p.eof() || p.s[p.pos] != '<' {
			return left, trailing, nil
		}
		dist, err := p.parsePhraseOp()
		if err != nil {
			return NoNode, 0, err
		}
		right, rTrail, err := p.parseNot()
		if err != nil {
			return NoNode, 0, err
		}
		switch {
		case left == stopNode && right == stopNode:
			sum := uint32(trailing) + uint32(dist) + uint32(rTrail)
			if sum > uint32(MaxPhraseDistance) {
				sum = uint32(MaxPhraseDistance)
			}
			trailing = uint16(sum)
		case left == stopNode:
			left, trailing = right, rTrail
		case right == stopNode:
			sum := uint32(trailing) + uint32(dist) + uint32(rTrail)
			if sum > uint32(MaxPhraseDistance) {
				sum = uint32(MaxPhraseDistance)
			}
			trailing = uint16(sum)
		default:
			sum := uint32(trailing) + uint32(dist)
			if sum > uint32(MaxPhraseDistance) {
				sum = uint32(MaxPhraseDistance)
			}
			left = addBinaryNode(p.dst, OpPhrase, left, right, uint16(sum))
			trailing = rTrail
		}
	}
}

func (p *tsqParser) parsePhraseOp() (uint16, error) {
	start := p.pos
	p.pos++ // '<'
	p.skipWS()
	if p.eof() {
		return 0, fmt.Errorf("pgfts: unclosed phrase operator at byte %d", start)
	}
	if p.s[p.pos] == '-' {
		p.pos++
		p.skipWS()
		if p.eof() || p.s[p.pos] != '>' {
			return 0, fmt.Errorf("pgfts: expected '>' in '<->' at byte %d", p.pos)
		}
		p.pos++
		return 1, nil
	}
	if p.s[p.pos] < '0' || p.s[p.pos] > '9' {
		return 0, fmt.Errorf("pgfts: expected distance or '-' in phrase operator at byte %d", p.pos)
	}
	var val uint32
	for !p.eof() && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
		if val <= uint32(MaxPhraseDistance)+1 {
			val = val*10 + uint32(p.s[p.pos]-'0')
		}
		p.pos++
	}
	if val > uint32(MaxPhraseDistance) {
		return 0, fmt.Errorf("pgfts: phrase distance %d exceeds maximum %d", val, MaxPhraseDistance)
	}
	p.skipWS()
	if p.eof() || p.s[p.pos] != '>' {
		return 0, fmt.Errorf("pgfts: expected '>' closing phrase operator at byte %d", p.pos)
	}
	p.pos++
	return uint16(val), nil
}

func (p *tsqParser) parseNot() (int32, uint16, error) {
	p.skipWS()
	if !p.eof() && p.s[p.pos] == '!' {
		p.pos++
		child, trail, err := p.parseNot()
		if err != nil {
			return NoNode, 0, err
		}
		if child == stopNode {
			return stopNode, trail, nil
		}
		return addUnaryNode(p.dst, OpNot, child), 0, nil
	}
	return p.parsePrimary()
}

func (p *tsqParser) parsePrimary() (int32, uint16, error) {
	p.skipWS()
	if p.eof() {
		return NoNode, 0, fmt.Errorf("pgfts: expected operand at byte %d", p.pos)
	}
	switch p.s[p.pos] {
	case '(':
		p.pos++
		inner, trail, err := p.parseOr()
		if err != nil {
			return NoNode, 0, err
		}
		p.skipWS()
		if p.eof() || p.s[p.pos] != ')' {
			return NoNode, 0, fmt.Errorf("pgfts: expected ')' at byte %d", p.pos)
		}
		p.pos++
		return inner, trail, nil
	case '&', '|', ')', '<', '>', ':':
		return NoNode, 0, fmt.Errorf("pgfts: unexpected %q at byte %d", p.s[p.pos], p.pos)
	default:
		return p.parseLexeme()
	}
}

func isTSQueryOpChar(c byte) bool {
	switch c {
	case '&', '|', '!', '(', ')', '<', '>', ':', '\'':
		return true
	}
	return false
}

func (p *tsqParser) parseLexeme() (int32, uint16, error) {
	p.dst.scratch.wordBuf = p.dst.scratch.wordBuf[:0]
	quoted := false
	rawStart := p.pos
	hasEscape := false

	if p.s[p.pos] == '\'' {
		quoted = true
		p.pos++
		rawStart = p.pos
		closed := false
		for !p.eof() {
			c := p.s[p.pos]
			if c == '\'' {
				if p.pos+1 < len(p.s) && p.s[p.pos+1] == '\'' {
					hasEscape = true
					p.dst.scratch.wordBuf = append(p.dst.scratch.wordBuf, '\'')
					p.pos += 2
					continue
				}
				closed = true
				p.pos++
				break
			}
			if c == '\\' {
				if p.pos+1 >= len(p.s) {
					return NoNode, 0, fmt.Errorf("pgfts: trailing backslash in quoted lexeme at byte %d", p.pos)
				}
				hasEscape = true
				p.dst.scratch.wordBuf = append(p.dst.scratch.wordBuf, p.s[p.pos+1])
				p.pos += 2
				continue
			}
			p.dst.scratch.wordBuf = append(p.dst.scratch.wordBuf, c)
			p.pos++
		}
		if !closed {
			return NoNode, 0, fmt.Errorf("pgfts: unclosed single quote in tsquery")
		}
		if len(p.dst.scratch.wordBuf) == 0 {
			return NoNode, 0, fmt.Errorf("pgfts: empty lexeme in tsquery")
		}
	} else {
		for !p.eof() && !isASCIIWS(p.s[p.pos]) && !isTSQueryOpChar(p.s[p.pos]) {
			c := p.s[p.pos]
			if c == '\\' {
				if p.pos+1 >= len(p.s) {
					return NoNode, 0, fmt.Errorf("pgfts: trailing backslash in tsquery at byte %d", p.pos)
				}
				hasEscape = true
				p.dst.scratch.wordBuf = append(p.dst.scratch.wordBuf, p.s[p.pos+1])
				p.pos += 2
				continue
			}
			p.dst.scratch.wordBuf = append(p.dst.scratch.wordBuf, c)
			p.pos++
		}
		if len(p.dst.scratch.wordBuf) == 0 {
			return NoNode, 0, fmt.Errorf("pgfts: expected lexeme at byte %d", p.pos)
		}
	}

	rawEnd := p.pos
	if quoted {
		rawEnd-- // exclude closing quote
	}

	// Optional :weight/prefix modifiers immediately after lexeme (no space).
	var weightMask uint8
	var prefix bool
	if !p.eof() && p.s[p.pos] == ':' {
		p.pos++
		modCount := 0
		for !p.eof() && !isASCIIWS(p.s[p.pos]) && !isTSQueryOpChar(p.s[p.pos]) {
			c := p.s[p.pos]
			switch c {
			case '*':
				prefix = true
			case 'A', 'a':
				weightMask |= WeightMaskA
			case 'B', 'b':
				weightMask |= WeightMaskB
			case 'C', 'c':
				weightMask |= WeightMaskC
			case 'D', 'd':
				weightMask |= WeightMaskD
			default:
				return NoNode, 0, fmt.Errorf("pgfts: invalid lexeme modifier %q at byte %d", c, p.pos)
			}
			modCount++
			p.pos++
		}
		if modCount == 0 {
			return NoNode, 0, fmt.Errorf("pgfts: expected modifier after ':' at byte %d", p.pos)
		}
	}

	// Raw tsquery literal mode (ParseTSQueryInto): keep verbatim bytes.
	if !p.analyze {
		off := uint32(len(p.dst.Arena))
		p.dst.Arena = append(p.dst.Arena, p.dst.scratch.wordBuf...)
		tok := queryTok{
			lexOff: off,
			lexLen: uint32(len(p.dst.scratch.wordBuf)),
			rawOff: off,
			rawLen: uint32(len(p.dst.scratch.wordBuf)),
		}
		return addLexemeNode(p.dst, tok, weightMask, prefix), 0, nil
	}

	// Analyzed mode (ToTSQueryInto): tokenize under cfg.
	// Per PostgreSQL spec, prefix lexemes (e.g. 'a':*) skip stopword removal.
	p.dst.scratch.toks = p.dst.scratch.toks[:0]
	var cnt int
	if !hasEscape {
		cnt = tokenizeQueryText(p.dst, p.cfg, p.s[rawStart:rawEnd], prefix)
	} else {
		cnt = tokenizeQueryBytes(p.dst, p.cfg, p.dst.scratch.wordBuf, prefix)
	}
	if cnt == 0 {
		return stopNode, 0, nil
	}
	if cnt == 1 {
		return addLexemeNode(p.dst, p.dst.scratch.toks[0], weightMask, prefix), 0, nil
	}
	return buildPhraseChain(p.dst, p.dst.scratch.toks[:cnt], weightMask, prefix), 0, nil
}

// --- PostgreSQL Text Output (FormatTSQueryAppend) ----------------------------

// FormatTSQueryAppend appends the canonical PostgreSQL text representation of q
// to dst and returns the extended slice. Warm calls with sufficient dst capacity
// execute with 0 B/op, 0 allocs/op.
func FormatTSQueryAppend(dst []byte, q *TSQuery) []byte {
	if q == nil || q.Empty() {
		return dst
	}
	return formatTSQueryNode(dst, q, q.Root, 0, false)
}

// String returns the canonical PostgreSQL text representation of q.
func (q *TSQuery) String() string {
	if q == nil || q.Empty() {
		return ""
	}
	buf := make([]byte, 0, len(q.Arena)+len(q.Nodes)*6)
	return string(FormatTSQueryAppend(buf, q))
}

func opPrecedence(op QueryOp) int {
	switch op {
	case OpOr:
		return 1
	case OpAnd:
		return 2
	case OpPhrase:
		return 3
	case OpNot:
		return 4
	case OpLexeme:
		return 5
	default:
		return 0
	}
}

func formatTSQueryNode(dst []byte, q *TSQuery, idx int32, parentPrec int, isRightChild bool) []byte {
	n := q.Nodes[idx]
	prec := opPrecedence(n.Op)
	needParens := prec < parentPrec || (isRightChild && prec == parentPrec && n.Op == OpPhrase)
	if needParens {
		dst = append(dst, '(')
	}
	switch n.Op {
	case OpLexeme:
		dst = appendPGQuotedLexeme(dst, q.Arena[n.LexOff:n.LexOff+n.LexLen])
		if n.Prefix || n.WeightMask != 0 {
			dst = append(dst, ':')
			if n.Prefix {
				dst = append(dst, '*')
			}
			if n.WeightMask&WeightMaskA != 0 {
				dst = append(dst, 'A')
			}
			if n.WeightMask&WeightMaskB != 0 {
				dst = append(dst, 'B')
			}
			if n.WeightMask&WeightMaskC != 0 {
				dst = append(dst, 'C')
			}
			if n.WeightMask&WeightMaskD != 0 {
				dst = append(dst, 'D')
			}
		}
	case OpNot:
		dst = append(dst, '!')
		dst = formatTSQueryNode(dst, q, n.Left, prec, false)
	case OpPhrase:
		dst = formatTSQueryNode(dst, q, n.Left, prec, false)
		if n.Dist == 1 {
			dst = append(dst, " <-> "...)
		} else {
			dst = append(dst, " <"...)
			dst = strconv.AppendUint(dst, uint64(n.Dist), 10)
			dst = append(dst, "> "...)
		}
		dst = formatTSQueryNode(dst, q, n.Right, prec, true)
	case OpAnd:
		dst = formatTSQueryNode(dst, q, n.Left, prec, false)
		dst = append(dst, " & "...)
		dst = formatTSQueryNode(dst, q, n.Right, prec, true)
	case OpOr:
		dst = formatTSQueryNode(dst, q, n.Left, prec, false)
		dst = append(dst, " | "...)
		dst = formatTSQueryNode(dst, q, n.Right, prec, true)
	}
	if needParens {
		dst = append(dst, ')')
	}
	return dst
}

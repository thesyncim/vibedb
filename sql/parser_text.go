package sql

import (
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/textscan"
)

// matchASCII returns a canonical spelling from a list of ASCII literals.
func matchASCII(s string, names ...string) string {
	for _, name := range names {
		if equalFoldASCII(s, name) {
			return name
		}
	}
	return ""
}

// appendLowerName folds a decoded identifier into parser scratch. Non-ASCII
// runes can change width, so only the finished spelling is interned.
func (p *Parser) appendLowerName(dst []byte, name string) []byte {
	for i, next := 0, 0; i < len(name); {
		if p.cancel != nil && i >= next {
			if p.checkCancellation() != nil {
				break
			}
			next = i + parserCancelByteInterval
		}
		if name[i] < utf8.RuneSelf {
			dst = append(dst, textscan.Lower(name[i]))
			i++
		} else {
			r, n := utf8.DecodeRuneInString(name[i:])
			dst = utf8.AppendRune(dst, unicode.ToLower(r))
			i += n
		}
	}
	return dst
}

func (p *Parser) internLowerToken(t token) string {
	name := t.text
	if t.esc {
		name = p.internToken(t)
	}
	p.tmp = p.appendLowerName(p.tmp[:0], name)
	return p.intern(p.tmp)
}

// internTableToken folds unquoted identifiers to lowercase to match PostgreSQL
// relation naming while preserving quoted identifiers verbatim.
func (p *Parser) internTableToken(t token) string {
	if t.kind != tokIdent {
		return p.internToken(t)
	}
	for i := 0; i < len(t.text); i++ {
		c := t.text[i]
		if (c >= 'A' && c <= 'Z') || c >= utf8.RuneSelf {
			return p.internLowerToken(t)
		}
	}
	return p.internToken(t)
}

func (p *Parser) qualifiedName(schema, name string, foldName bool) string {
	buf := append(p.tmp[:0], schema...)
	buf = append(buf, '.')
	if foldName {
		buf = p.appendLowerName(buf, name)
	} else {
		buf = append(buf, name...)
	}
	p.tmp = buf
	return p.intern(buf)
}

// intern copies b into the text arena and returns it as a string. The copy is
// what lets a statement retain a name read out of the caller's source text or
// out of the shared decoding scratch: both may be gone or overwritten by the
// time the statement is lowered.
func (p *Parser) intern(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	dst := p.text.allocDirty(len(b))
	if p.cancel == nil {
		copy(dst, b)
		return byteview.String(dst)
	}
	return p.internBytesCancel(dst, b)
}

func (p *Parser) internBytesCancel(dst, b []byte) string {
	all := dst
	for len(b) > 0 {
		if p.checkCancellation() != nil {
			break
		}
		chunk := min(len(b), parserCancelByteInterval)
		copy(dst, b[:chunk])
		dst, b = dst[chunk:], b[chunk:]
	}
	return byteview.String(all)
}

func (p *Parser) internString(s string) string {
	if len(s) == 0 {
		return ""
	}
	dst := p.text.allocDirty(len(s))
	if p.cancel == nil {
		copy(dst, s)
		return byteview.String(dst)
	}
	return p.internStringCancel(dst, s)
}

func (p *Parser) internStringCancel(dst []byte, s string) string {
	all := dst
	for len(s) > 0 {
		if p.checkCancellation() != nil {
			break
		}
		chunk := min(len(s), parserCancelByteInterval)
		copy(dst, s[:chunk])
		dst, s = dst[chunk:], s[chunk:]
	}
	return byteview.String(all)
}

// internToken interns a token's text, collapsing the doubled quotes of a
// quoted token on the way. Only a token the lexer flagged is decoded, so the
// overwhelmingly common literal without an embedded quote is a straight copy.
func (p *Parser) internToken(t token) string {
	if !t.esc {
		return p.internString(t.text)
	}
	quote := byte('\'')
	if t.kind == tokQuotedIdent {
		quote = '"'
	}
	buf := p.tmp[:0]
	for i := 0; i < len(t.text); i++ {
		if p.cancel != nil && i%parserCancelByteInterval == 0 &&
			p.checkCancellation() != nil {
			break
		}
		buf = append(buf, t.text[i])
		if t.text[i] == quote {
			i++ // skip the second half of the doubled quote
		}
	}
	p.tmp = buf
	return p.intern(buf)
}

func (p *Parser) internLowerASCII(s string) string {
	dst := p.text.allocDirty(len(s))
	for i := 0; i < len(s); i++ {
		dst[i] = textscan.Lower(s[i])
	}
	return byteview.String(dst)
}

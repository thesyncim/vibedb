package sql

// SplitStatements returns the top-level statements of a bounded script in
// source order, each without its terminator or surrounding whitespace and
// comments. It runs the statement lexer, so a semicolon inside a string, a
// quoted identifier, a dollar string, or a comment never separates two
// statements. Every returned text still goes through [ParseStatement]; the
// split grants no grammar of its own.
//
// An empty statement is an error: a separator is meaningful only between two
// declarations, and one optional trailing semicolon is the only terminator a
// script may carry.
func SplitStatements(src string) ([]string, error) {
	lx := lexer{src: src}
	var statements []string
	start, end := -1, 0
	for {
		tok := lx.next()
		switch tok.kind {
		case tokError:
			return nil, newParseError(src, tok.pos, tok.text)
		case tokSemicolon, tokEOF:
			if start < 0 {
				if tok.kind == tokEOF && len(statements) != 0 {
					return statements, nil
				}
				return nil, newParseError(src, tok.pos, "empty statement")
			}
			statements = append(statements, src[start:end])
			start = -1
			if tok.kind == tokEOF {
				return statements, nil
			}
			continue
		}
		if start < 0 {
			start = tok.pos
		}
		end = lx.pos
	}
}

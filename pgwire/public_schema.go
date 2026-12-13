package pgwire

import (
	"fmt"
	"strings"
)

// Public is the single wire-protocol namespace. Lower only table positions,
// before the ordinary parser prepares a statement. String contents, field
// paths, aliases and error byte positions are preserved. Unknown namespaces
// remain unsupported; this is not general schema resolution.
func lowerPublicRelations(text string, check func() error) (string, bool, error) {
	s := newScanner(text, check)
	var lowered []byte
	expectTable := false
	ddl, indexDDL := false, false
	firstWord := true
	for s.pos < len(text) {
		s.skip()
		if s.cancelErr != nil {
			return "", false, s.cancelErr
		}
		if s.malformed || s.pos >= len(text) {
			break
		}
		start := s.pos
		word := ""
		quoted := false
		if text[s.pos] == '\'' || text[s.pos] == '"' {
			quote := text[s.pos]
			end, ok, err := skipQuotedCheckedCancelable(text, s.pos, quote, check)
			if err != nil {
				return "", false, err
			}
			if !ok {
				return "", false, nil
			}
			s.pos = end
			if quote == '\'' {
				expectTable = false
				continue
			}
			word = text[start+1 : end-1]
			quoted = true
		} else if text[s.pos] == '$' {
			end, isDollar, err := skipDollarQuotedCancelable(text, s.pos, check)
			if err != nil {
				return "", false, err
			}
			if isDollar {
				s.pos = end
				expectTable = false
				continue
			}
			s.pos++
			expectTable = false
			continue
		} else {
			word = s.word()
			if word == "" {
				s.pos++
				expectTable = false
				continue
			}
		}
		if expectTable && ((quoted && word == "public") || (!quoted && strings.EqualFold(word, "public"))) {
			end := s.pos
			if s.symbol('.') {
				if lowered == nil {
					lowered = []byte(text)
				}
				for i := start; i < end; i++ {
					lowered[i] = ' '
				}
				lowered[s.pos-1] = ' '
			}
		}
		if firstWord {
			ddl = !quoted && (strings.EqualFold(word, "CREATE") || strings.EqualFold(word, "DROP") || strings.EqualFold(word, "ALTER") || strings.EqualFold(word, "TRUNCATE"))
			firstWord = false
		}
		if ddl && !quoted && strings.EqualFold(word, "INDEX") {
			indexDDL = true
		}
		// Optional DDL guards do not consume the following object-name slot.
		if ddl && expectTable && !quoted && (strings.EqualFold(word, "IF") || strings.EqualFold(word, "NOT") || strings.EqualFold(word, "EXISTS") || strings.EqualFold(word, "ONLY") || strings.EqualFold(word, "CONCURRENTLY")) {
			continue
		}
		expectTable = !quoted && (strings.EqualFold(word, "FROM") || strings.EqualFold(word, "JOIN") || strings.EqualFold(word, "UPDATE") || strings.EqualFold(word, "INTO") || strings.EqualFold(word, "USING") ||
			ddl && (strings.EqualFold(word, "TABLE") || strings.EqualFold(word, "TRUNCATE") || strings.EqualFold(word, "INDEX") || strings.EqualFold(word, "SEQUENCE") || strings.EqualFold(word, "REFERENCES") || indexDDL && strings.EqualFold(word, "ON")))
	}
	if lowered == nil {
		return text, false, nil
	}
	return string(lowered), true, nil
}

// skipDollarQuotedCancelable skips a PostgreSQL dollar-quoted string literal
// (`$$...$$` or `$tag$...$tag$`) starting at src[start] == '$'. When src[start:]
// does not start a valid dollar-quote tag (e.g. positional parameter `$1`), it
// returns (start, false, nil).
func skipDollarQuotedCancelable(src string, start int, check func() error) (int, bool, error) {
	if start >= len(src) || src[start] != '$' {
		return start, false, nil
	}
	j := start + 1
	if j >= len(src) {
		return start, false, nil
	}
	if src[j] != '$' {
		c := src[j]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0x80) {
			return start, false, nil
		}
		j++
		for j < len(src) {
			c = src[j]
			if c == '$' {
				break
			}
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c >= 0x80) {
				return start, false, nil
			}
			j++
		}
		if j >= len(src) || src[j] != '$' {
			return start, false, nil
		}
	}
	tag := src[start : j+1]
	n, err := indexStringCancelable(src[j+1:], tag, check)
	if err != nil {
		return start, true, err
	}
	if n < 0 {
		return len(src), true, nil
	}
	return j + 1 + n + len(tag), true, nil
}

func requirePublicSearchPath(v string) error {
	v = strings.TrimSpace(v)
	if v == "" || v == "''" || v == `""` {
		return nil
	}
	for _, part := range strings.Split(v, ",") {
		p := strings.TrimSpace(part)
		p = strings.Trim(p, `"'`)
		if p == "" || strings.EqualFold(p, "public") || strings.EqualFold(p, "pg_catalog") || strings.EqualFold(p, "$user") {
			continue
		}
		return fmt.Errorf("only the public search_path is supported")
	}
	return nil
}

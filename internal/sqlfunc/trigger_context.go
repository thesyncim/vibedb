package sqlfunc

import "strings"

// TriggerContext binds PostgreSQL's per-trigger constants. Bind leaves
// TG_OP intact until the event is known for a multi-event trigger.
type TriggerContext struct {
	Name, Table, Operation string
	Statement, After       bool
}

func (c TriggerContext) value(t token) (string, bool) {
	switch {
	case t.isKeyword("TG_OP"):
		return c.Operation, true
	case t.isKeyword("TG_NAME"):
		return c.Name, true
	case t.isKeyword("TG_TABLE_NAME"):
		return c.Table, true
	case t.isKeyword("TG_LEVEL"):
		if c.Statement {
			return "STATEMENT", true
		}
		return "ROW", true
	case t.isKeyword("TG_WHEN"):
		if c.After {
			return "AFTER", true
		}
		return "BEFORE", true
	}
	return "", false
}

// Bind rewrites only standalone VALUES operands of a validated static action.
// Identifiers, comments, quoted values and image field names stay untouched.
func (c TriggerContext) Bind(body string) (string, error) {
	var out strings.Builder
	lex := lexer{src: body}
	start := 0
	var prev token
	values := false
	for {
		t, err := lex.next()
		if err != nil {
			return "", err
		}
		if t.kind == tokEOF {
			break
		}
		if t.kind == tokLParen && prev.isKeyword("VALUES") {
			values = true
		}
		if t.kind == tokRParen {
			values = false
		}
		if values && (prev.kind == tokLParen || prev.kind == tokComma) {
			if v, ok := c.value(t); ok && v != "" {
				out.WriteString(body[start:t.start])
				out.WriteByte(39)
				out.WriteString(strings.ReplaceAll(v, "'", "''"))
				out.WriteByte(39)
				start = t.end
			}
		}
		prev = t
	}
	if start == 0 {
		return body, nil
	}
	out.WriteString(body[start:])
	return out.String(), nil
}

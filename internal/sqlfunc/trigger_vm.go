package sqlfunc

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// TriggerVM uses the bounded procedure VM for programs with locals and loops.
// Image fields occupy named frame slots. Values are never spliced into SQL.
type TriggerVM struct {
	Program    *CompiledFunc
	Inserts    []TriggerInsert
	HasDynamic bool
}

type TriggerInsert struct {
	Text  string
	Order []int
}

const triggerSlotPrefix = "__vdb_image_"

func hasTriggerSlotPrefix(s string) bool {
	i := 0
	for _, r := range s {
		if unicode.ToLower(r) != rune(triggerSlotPrefix[i]) {
			return false
		}
		i++
		if i == len(triggerSlotPrefix) {
			return true
		}
	}
	return false
}

func compileTriggerVM(body string) (*Trigger, error) {
	p := triggerParser{lexer: lexer{src: body}}
	tr := &Trigger{Body: body, VM: &TriggerVM{}}
	spec := FuncSpec{Name: "row_action", Language: "plpgsql", ReturnType: "void"}
	var src strings.Builder
	last := 0
	result := ""
	p.advance()
	for p.err == nil && p.tok.kind != tokEOF {
		if p.tok.isKeyword("RETURN") {
			// In an outer EXCEPTION block the successful path returns
			// before the handler clauses. Preserve that early return.
			look := p
			look.advance()
			if !look.tok.isKeyword("NULL") {
				break
			}
			look.advance()
			if look.tok.kind != tokSemi {
				break
			}
			look.advance()
			if !look.tok.isKeyword("EXCEPTION") && !look.tok.isKeyword("WHEN") {
				break
			}
			src.WriteString(body[last:p.tok.start])
			src.WriteString("RETURN; ")
			last = look.tok.start
			p = look
			tr.ReturnNull = true
			continue
		}
		if p.tok.kind == tokParam || p.tok.kind == tokIdent && hasTriggerSlotPrefix(p.tok.lit) {
			return nil, p.expected("local variable or image field")
		}
		if !p.tok.isKeyword("NEW") && !p.tok.isKeyword("OLD") {
			p.advance()
			continue
		}
		old := p.tok.isKeyword("OLD")
		src.WriteString(body[last:p.tok.start])
		p.advance()
		if p.tok.kind != tokDot {
			return nil, p.expected("image field")
		}
		p.advance()
		last = p.tok.end
		col := p.identifier()
		if p.err != nil {
			return nil, p.err
		}
		slot := 0
		for slot < len(tr.Columns) && (tr.Columns[slot] != col || tr.OldColumns[slot] != old) {
			slot++
		}
		if slot == len(tr.Columns) {
			tr.Columns = append(tr.Columns, col)
			tr.OldColumns = append(tr.OldColumns, old)
			tr.UsesOld = tr.UsesOld || old
			spec.Params = append(spec.Params, ParamSpec{Name: triggerSlotPrefix + strconv.Itoa(slot), Type: "text"})
		}
		name := spec.Params[slot].Name
		src.WriteString(name)
		if p.tok.kind == tokAssign {
			if old || result != "" && name != result {
				return nil, p.expected("assignment to one NEW column")
			}
			tr.RewriteColumn = col
			result = name
		}
	}
	if p.err != nil {
		return nil, p.err
	}
	src.WriteString(body[last:p.tok.start])
	p.require("RETURN")
	switch {
	case p.tok.isKeyword("NULL"):
		tr.ReturnNull = true
		p.advance()
	case tr.ReturnNull:
		return nil, p.expected("consistent RETURN NULL in exception handler")
	case p.tok.isKeyword("OLD"):
		tr.ReturnOld = true
		p.advance()
	default:
		p.require("NEW")
	}
	p.semi()
	p.require("END")
	if p.tok.kind == tokSemi {
		p.advance()
	}
	if p.err != nil {
		return nil, p.err
	}
	if p.tok.kind != tokEOF {
		return nil, p.expected("end of trigger function")
	}
	if result != "" {
		if tr.ReturnNull || tr.ReturnOld {
			return nil, p.expected("RETURN NEW after rewrite")
		}
		src.WriteString("RETURN " + result + "; ")
		spec.ReturnType = "text"
	}
	src.WriteString("END;")
	spec.Body = src.String()
	hasExec := hasTriggerExecute(body)
	code, err := compileProgram(spec, func(text string, order []int) error {
		if text == "" {
			tr.VM.HasDynamic = true
			tr.Steps = append(tr.Steps, TriggerStep{Action: &Trigger{}})
			tr.VM.Inserts = append(tr.VM.Inserts, TriggerInsert{Text: "", Order: order})
			return nil
		}
		q := triggerParser{lexer: lexer{src: text}}
		q.advance()
		if hasExec && (q.tok.isKeyword("UPDATE") || q.tok.isKeyword("DELETE")) {
			tr.VM.HasDynamic = true
			tr.Steps = append(tr.Steps, TriggerStep{Action: &Trigger{}})
			tr.VM.Inserts = append(tr.VM.Inserts, TriggerInsert{Text: text, Order: order})
			return nil
		}
		q.require("INSERT", "INTO")
		target := q.identifier()
		if q.err != nil || target == "" || result != "" || q.tok.kind != tokLParen {
			return p.expected("static INSERT with explicit columns")
		}
		if tr.InsertTable == "" {
			tr.InsertTable = target
		}
		tr.Steps = append(tr.Steps, TriggerStep{Action: &Trigger{InsertTable: target}})
		tr.VM.Inserts = append(tr.VM.Inserts, TriggerInsert{Text: text, Order: order})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCompile, err)
	}
	if len(code.userCalls) != 0 {
		return nil, p.expected("built-in expression")
	}
	for _, ins := range code.code {
		if ins.op == opStoreLocal && int(ins.arg) < len(spec.Params) && spec.Params[ins.arg].Name != result {
			return nil, p.expected(":= assignment to NEW field")
		}
	}
	tr.VM.Program = code
	return tr, nil
}

// ReleaseFrame drops borrowed procedure and trigger values before a runner
// returns to its pool. Do not retain a large temporary result.
func (s *EvalScratch) ReleaseFrame() {
	clear(s.locals[:cap(s.locals)])
	clear(s.stack[:cap(s.stack)])
	// A single wide expression must not pin its full capture matrix
	// across unrelated calls on the pooled runner.
	if s.regexMaxCap > 16 {
		s.regex = pikeScratch{}
		s.regexMaxCap = 0
	}
	if cap(s.arena) > 64<<10 {
		s.arena = nil
	}
}

func hasTriggerHandler(body string) bool {
	l := lexer{src: body}
	prev := false
	for {
		t, err := l.next()
		if err != nil || t.kind == tokEOF {
			return false
		}
		if prev && t.isKeyword("WHEN") {
			return true
		}
		prev = t.isKeyword("EXCEPTION")
	}
}

func hasTriggerExecute(body string) bool {
	l := lexer{src: body}
	for {
		t, err := l.next()
		if err != nil || t.kind == tokEOF {
			return false
		}
		if t.isKeyword("EXECUTE") {
			return true
		}
	}
}

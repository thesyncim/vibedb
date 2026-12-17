package sqlfunc

import (
	"fmt"
	"strconv"
	"strings"
)

// TriggerVM uses the bounded procedure VM for programs with locals and loops.
// Image fields occupy named frame slots. Values are never spliced into SQL.
type TriggerVM struct {
	Program *CompiledFunc
	Inserts []TriggerInsert
}

type TriggerInsert struct {
	Text  string
	Order []int
}

const triggerSlotPrefix = "__vdb_image_"

func compileTriggerVM(body string) (*Trigger, error) {
	p := triggerParser{lexer: lexer{src: body}}
	tr := &Trigger{Body: body, VM: &TriggerVM{}}
	spec := FuncSpec{Name: "row_action", Language: "plpgsql", ReturnType: "void"}
	var src strings.Builder
	last := 0
	result := ""
	p.advance()
	for p.err == nil && p.tok.kind != tokEOF && !p.tok.isKeyword("RETURN") {
		if p.tok.kind == tokParam || p.tok.kind == tokIdent && strings.HasPrefix(strings.ToLower(p.tok.lit), triggerSlotPrefix) {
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
	code, err := compileProgram(spec, func(text string, order []int) error {
		q := triggerParser{lexer: lexer{src: text}}
		q.advance()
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
	if len(code.regions) > 0 && len(tr.VM.Inserts) > 0 {
		return nil, p.expected("trigger inserts outside exception blocks")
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

// ReleaseTriggerRows drops borrowed row values before a runner returns
// to the schema cache. Do not retain a large temporary result.
func (s *EvalScratch) ReleaseTriggerRows() {
	clear(s.locals[:cap(s.locals)])
	clear(s.stack[:cap(s.stack)])
	if cap(s.arena) > 64<<10 {
		s.arena = nil
	}
}

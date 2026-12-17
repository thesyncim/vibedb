package driver

import (
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// BindRowTrigger produces the same immutable binding on a local database
// and at the gateway. Zero Events preserves legacy dual-event validators.
func BindRowTrigger(s *ast.CreateTriggerStmt, fn *sqlfunc.Trigger, pk string, keys []string, generated bool) (TriggerInfo, error) {
	t := TriggerInfo{Name: strings.Clone(s.Name), Function: strings.Clone(s.Function), Predicate: fn.Predicate, Message: fn.Message, Body: fn.Body, After: s.After, Events: uint8(s.Events)}
	if s.Events == ast.TriggerInsert|ast.TriggerUpdate {
		t.Events = 0
	}
	if fn.InsertSQL != "" && (!s.After || fn.InsertTable == s.Table) {
		return TriggerInfo{}, &wasmFuncError{"0A000", "trigger INSERT requires AFTER and a different target table"}
	}
	if fn.RewriteColumn != "" {
		if s.After || generated {
			return TriggerInfo{}, &wasmFuncError{"0A000", "rewrite requires BEFORE on a table without generated columns"}
		}
		path := "/" + strings.ReplaceAll(strings.ReplaceAll(fn.RewriteColumn, "~", "~0"), "/", "~1")
		if pk == path || slices.Contains(keys, path) {
			return TriggerInfo{}, &wasmFuncError{"0A000", "trigger cannot rewrite primary key"}
		}
	}
	var check compiledCheckConstraint
	compileRowTrigger(&check, t)
	return t, check.runner.compileErr
}

func (t TriggerInfo) special() bool { return t.After || t.Events != 0 || t.Body != "" }

// An optional fifth catalog field encodes the event mask in bits 0–1,
// AFTER in bit 2 and the original action body after the flag digit.
// Legacy four-field entries keep their original wire bytes and digest.
func (t TriggerInfo) options() string {
	if !t.special() {
		return ""
	}
	flags := t.Events
	if t.After {
		flags |= 4
	}
	return string('0'+flags) + t.Body
}
func (t *TriggerInfo) readOptions(s string) bool {
	if len(s) == 0 || s[0] < '0' || s[0] > '6' || s[0] == '3' {
		return false
	}
	flags := s[0] - '0'
	t.Events, t.After, t.Body = flags&3, flags&4 != 0, s[1:]
	return t.special()
}

// Each runner is borrowed by exactly one invocation. Keep buffers out of
// the common CHECK and DEFAULT runners and release references after emit.
type triggerScratch struct {
	encoded [64]byte
	integer [32]byte
	args    []any
	slots   []triggerSlot
}

// Slots are borrowed by the synchronous INSERT. Pointers avoid allocating
// an interface box for each key outside the runtime's small integer cache.
type triggerSlot struct {
	integer int64
	text    string
	number  query.Number
}

type triggerProgram struct {
	fn     *sqlfunc.Trigger
	insert *ast.Statement
}

func compileRowTrigger(check *compiledCheckConstraint, t TriggerInfo) {
	if t.Body == "" {
		initCompiledStmtPool(&check.runner, triggerQuery(t.Predicate))
		return
	}
	fn, err := sqlfunc.CompileTrigger(t.Body)
	if err != nil {
		check.runner.compileErr = err
		return
	}
	a := &triggerProgram{fn: fn}
	check.action = a
	if fn.RewriteColumn != "" {
		initCompiledStmtPool(&check.runner, "SELECT "+fn.RewriteExpr+" FROM _check")
		return
	}
	fn.InsertSQL, _, _, err = rewriteDriverNumberedParameters(fn.InsertSQL)
	if err != nil {
		check.runner.compileErr = err
		return
	}
	a.insert, err = ast.ParseStatement(fn.InsertSQL)
	if err != nil {
		check.runner.compileErr = err
		return
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	if len(fn.Columns) == 0 {
		b.WriteString("1")
	}
	for i, col := range fn.Columns {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		b.WriteString(strings.ReplaceAll(col, `"`, `""`))
		b.WriteByte('"')
	}
	b.WriteString(" FROM _check")
	initCompiledStmtPool(&check.runner, b.String())
}
func hasTriggerActions(m *tableMeta) bool {
	if m != nil {
		for _, t := range m.Triggers {
			if t.special() {
				return true
			}
		}
	}
	return false
}
func hasAfterTriggers(m *tableMeta) bool {
	if m != nil {
		for _, t := range m.Triggers {
			if t.After {
				return true
			}
		}
	}
	return false
}

type triggerEmitter = func(*ast.Statement, string, []any) error

func runRowTrigger(dst []byte, c *compiledCheckConstraint, t TriggerInfo, doc []byte, maxBytes int, emit triggerEmitter) ([]byte, error) {
	r, err := c.runner.acquire()
	if err != nil {
		return nil, err
	}
	defer c.runner.release(r)
	r.rawSrc.Bind(doc)
	cur, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	if err != nil {
		return nil, err
	}
	if c.action == nil {
		if cur.Next() {
			return nil, &wasmFuncError{"P0001", t.Message}
		}
		return doc, nil
	}
	if !cur.Next() {
		return nil, errors.New("trigger projection returned no row")
	}
	if r.trigger == nil {
		r.trigger = &triggerScratch{}
	}
	fn := c.action.fn
	if fn.RewriteColumn != "" {
		cell := cur.Cell(0)

		raw := cell.Payload()
		if raw == nil {
			raw = cell.AppendJSON(r.trigger.encoded[:0])
		}
		if cell.IsNull() {
			raw = jsonNullBytes
		}

		if cell.Kind() == query.TypeNumber {
			if n, ok := canonicalComputedIntegerInto(r.trigger.integer[:0], raw, maxBytes); ok {
				raw = n
			}
		}
		return patchJSONObjectInto(dst, doc, []jsonObjectPatch{{column: fn.RewriteColumn, value: raw}}, maxBytes)
	}
	if emit == nil {
		return nil, errors.New("missing transactional trigger execution context")
	}
	if cap(r.trigger.args) < len(fn.Columns) {
		r.trigger.args = make([]any, len(fn.Columns))
		r.trigger.slots = make([]triggerSlot, len(fn.Columns))
	}
	args, slots := r.trigger.args, r.trigger.slots
	defer clear(args)
	defer clear(slots)
	for i := range args {
		cell := cur.Cell(i)
		slot := &slots[i]
		switch cell.Kind() {
		case query.TypeNumber:
			if n, ok := cell.Int64(); ok {
				slot.integer = n
				args[i] = &slot.integer
			} else {
				slot.number = query.Number(byteview.String(cell.JSON()))
				args[i] = &slot.number
			}
		case query.TypeString:
			slot.text, _ = cell.Text()
			args[i] = &slot.text
		case query.TypeBool:
			args[i], _ = cell.Bool()
		case query.TypeNull:
			args[i] = nil
		default:
			return nil, &wasmFuncError{"0A000", "trigger INSERT requires scalar NEW fields"}
		}
	}
	return doc, emit(c.action.insert, fn.InsertSQL, args)
}
func rowTriggers(dst []byte, m *tableMeta, doc []byte, update, after bool, maxBytes int, emit triggerEmitter) ([]byte, error) {
	if !hasTriggerActions(m) {
		return doc, nil
	}
	event := ast.TriggerInsert
	if update {
		event = ast.TriggerUpdate
	}
	cc := m.compiledConstraintsFor()
	for i, t := range m.Triggers {
		if t.After != after || t.Events != 0 && t.Events&uint8(event) == 0 {
			continue
		}
		var err error
		doc, err = runRowTrigger(dst, &cc.checks[i], t, doc, maxBytes, emit)
		if err != nil {
			return nil, err
		}
		// A later assignment must read the preceding result unmodified.
		if t.Body != "" {
			dst = nil
		}
	}
	return doc, nil
}

func rewriteTriggerRowInto(dst []byte, m *tableMeta, doc []byte, update bool, maxBytes int) ([]byte, error) {
	return rowTriggers(dst, m, doc, update, false, maxBytes, nil)
}
func rewriteTriggerRow(m *tableMeta, doc []byte, update bool, maxBytes int) ([]byte, error) {
	return rewriteTriggerRowInto(nil, m, doc, update, maxBytes)
}
func fireAfterTriggers(m *tableMeta, doc []byte, update bool, emit triggerEmitter) error {
	_, err := rowTriggers(nil, m, doc, update, true, 0, emit)
	return err
}

// HasRowActions reports whether the statement needs the transactional row
// hooks in addition to the generic constraint checker.
func (c *ClusterTableConstraints) HasRowActions() bool { return c != nil && hasTriggerActions(c.meta) }

// BeforeRow applies ordered BEFORE programs. ValidateCheck must follow on
// the returned row before staging it in the transaction.
func (c *ClusterTableConstraints) BeforeRow(doc []byte, event ast.TriggerEvent, maxBytes int) ([]byte, error) {
	if c == nil {
		return doc, nil
	}
	return rewriteTriggerRow(c.meta, doc, event == ast.TriggerUpdate, maxBytes)
}

// AfterRow runs after staging. Emit must execute synchronously in the
// caller's transaction and must not retain or modify the statement or args.
func (c *ClusterTableConstraints) AfterRow(doc []byte, event ast.TriggerEvent, emit triggerEmitter) error {
	if c == nil {
		return nil
	}
	return fireAfterTriggers(c.meta, doc, event == ast.TriggerUpdate, emit)
}

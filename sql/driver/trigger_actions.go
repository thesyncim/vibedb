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
	t := TriggerInfo{Name: strings.Clone(s.Name), Function: strings.Clone(s.Function), Predicate: fn.Predicate, Message: fn.Message, Body: fn.Body, After: s.After, Statement: s.Statement, Events: uint8(s.Events)}
	if s.Events == ast.TriggerInsert|ast.TriggerUpdate {
		t.Events = 0
	}
	if fn.Transition != "" {
		old := fn.Transition == s.OldTable
		var right string
		if fn.Join != nil {
			right = fn.Join.Right
		} else if fn.Query != nil {
			right = fn.Query.Right
		}
		if right != "" {
			other := s.OldTable
			if old {
				other = s.NewTable
			}
			if s.Events != ast.TriggerUpdate || right != other {
				return TriggerInfo{}, &wasmFuncError{"0A000", "transition join requires both OLD TABLE and NEW TABLE for UPDATE"}
			}
		}
		if (!old && fn.Transition != s.NewTable) || !s.Statement || !s.After || !fn.ReturnNull || !transitionEvent(uint8(s.Events), old) {
			return TriggerInfo{}, &wasmFuncError{"0A000", "transition projection requires a matching AFTER statement binding and RETURN NULL"}
		}
		t.Transition = true
		t.Body = fn.BindTransition(old)
	} else if s.Statement && !validStatementProgram(fn) {
		return TriggerInfo{}, &wasmFuncError{"0A000", "statement triggers require RETURN NULL and cannot reference OLD or NEW"}
	}
	if !s.Statement && !s.After && (fn.ReturnOld && s.Events != ast.TriggerDelete || !fn.ReturnOld && s.Events&ast.TriggerDelete != 0) {
		return TriggerInfo{}, &wasmFuncError{"0A000", "BEFORE DELETE requires RETURN OLD and a separate binding"}
	}
	if !s.Statement && !s.After && fn.ReturnNull {
		return TriggerInfo{}, &wasmFuncError{"0A000", "RETURN NULL requires AFTER"}
	}
	for _, step := range fn.Steps {
		if a := step.Action; a != nil {
			if a.InsertTable != "" && a.InsertTable == s.Table {
				return TriggerInfo{}, &wasmFuncError{"0A000", "trigger INSERT requires a different target table"}
			}
			if a.RewriteColumn != "" && triggerRewritesKey(a.RewriteColumn, pk, keys) {
				return TriggerInfo{}, &wasmFuncError{"0A000", "trigger cannot rewrite primary key"}
			}
		}
	}
	if fn.InsertTable != "" && (!s.Statement && !s.After || fn.InsertTable == s.Table) {
		return TriggerInfo{}, &wasmFuncError{"0A000", "trigger INSERT requires AFTER and a different target table"}
	}
	if fn.RewriteColumn != "" {
		if s.After || generated || s.Events&ast.TriggerDelete != 0 {
			return TriggerInfo{}, &wasmFuncError{"0A000", "rewrite requires BEFORE on a table without generated columns"}
		}
		if triggerRewritesKey(fn.RewriteColumn, pk, keys) {
			return TriggerInfo{}, &wasmFuncError{"0A000", "trigger cannot rewrite primary key"}
		}
	}
	if t.Body != "" && fn.InsertTable != "" && fn.VM == nil {
		context := sqlfunc.TriggerContext{Name: s.Name, Table: s.Table, Statement: s.Statement, After: s.After}
		var err error
		t.Body, err = context.Bind(t.Body)
		if err != nil {
			return TriggerInfo{}, err
		}
	}
	var check compiledCheckConstraint
	compileRowTrigger(&check, t, nil)
	return t, check.runner.compileErr
}

func (t TriggerInfo) special() bool { return t.Statement || t.After || t.Events != 0 || t.Body != "" }

// An optional fifth catalog field encodes the event mask in bits 0–1,
// AFTER in bit 2, DELETE in bit 3 and statement scope in bit 4.
// Legacy four-field entries keep their original wire bytes and digest.
func (t TriggerInfo) options() string {
	if !t.special() {
		return ""
	}
	return string(t.optionFlag()) + t.Body
}

func (t TriggerInfo) optionFlag() byte {
	flags := t.Events&3 | (t.Events&4)<<1
	if t.After {
		flags |= 4
	}
	if t.Transition {
		flags |= 32
	} else if t.Statement {
		flags |= 16
	}
	return triggerOptionDigits[flags]
}

const triggerOptionDigits = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKL"

func (t *TriggerInfo) readOptions(s string) bool {
	if len(s) == 0 {
		return false
	}
	bit := strings.IndexByte(triggerOptionDigits, s[0])
	if bit < 0 || bit&15 == 3 || bit&15 == 7 {
		return false
	}
	flags := uint8(bit)
	t.Transition = flags&32 != 0
	t.Statement = flags&16 != 0 || t.Transition
	t.Events, t.After, t.Body = flags&3|(flags&8)>>1, flags&4 != 0, s[1:]
	return t.special()
}

// Each runner is borrowed by exactly one invocation. Keep buffers out of
// the common CHECK and DEFAULT runners and release references after emit.
type triggerScratch struct {
	vm      *triggerVMFrame
	images  []byte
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
	pair       *transitionPair
	transition *transitionQueryPlan
	variants   *[3]*compiledCheckConstraint
	inserts    []*ast.Statement
	block      *compiledTriggerBlock
	fn         *sqlfunc.Trigger
	insert     *ast.Statement
	// rewriteJSON marks an assignment to a JSON or JSONB column.
	rewriteJSON bool
}

// compileRowTrigger compiles one trigger. table types the NEW and OLD columns
// its expressions read; validation before the table is known passes nil.
func compileRowTrigger(check *compiledCheckConstraint, t TriggerInfo, table *tableMeta) {
	if t.Body == "" {
		initCompiledStmtPool(&check.runner, triggerQuery(t.Predicate), table)
		return
	}
	fn, err := sqlfunc.CompileTrigger(t.Body)
	if err != nil {
		check.runner.compileErr = err
		return
	}
	var pair *transitionPair
	if fn.Join != nil {
		pair, fn, err = compileTransitionPair(fn, t)
		if err != nil {
			check.runner.compileErr = err
			return
		}
	}
	a := &triggerProgram{fn: fn, pair: pair}
	if table != nil && fn.RewriteColumn != "" {
		// The table's compiled constraints are being built here.
		for _, column := range compileJSONColumns(table) {
			a.rewriteJSON = a.rewriteJSON || column.key == fn.RewriteColumn
		}
	}
	check.action = a
	if fn.Query != nil {
		if !validTransitionQuery(fn, t) {
			check.runner.compileErr = ErrReplicatedShardStoreProfile
			return
		}
		check.runner.compileErr = compileTransitionQuery(check, a)
		return
	}
	if len(fn.Aggregates) != 0 {
		compileAggregate(check, a)
		return
	}
	if fn.InsertTable != "" && fn.VM == nil {
		// Specialize only programs that use TG_OP. A normal trigger keeps a
		// single compiled plan, regardless of the number of registered events.
		for i, name := range [...]string{"INSERT", "UPDATE", "DELETE"} {
			if !t.matchesEvent(ast.TriggerEvent(1 << i)) {
				continue
			}
			body, e := (sqlfunc.TriggerContext{Operation: name}).Bind(t.Body)
			if e != nil {
				check.runner.compileErr = e
				return
			}
			if body == t.Body {
				break
			}
			if a.variants == nil {
				a.variants = new([3]*compiledCheckConstraint)
			}
			v := new(compiledCheckConstraint)
			variant := t
			variant.Body = body
			compileRowTrigger(v, variant, table)
			if v.runner.compileErr != nil {
				check.runner.compileErr = v.runner.compileErr
				return
			}
			a.variants[i] = v
		}
		if a.variants != nil {
			return
		}
	}
	if fn.VM != nil {
		if err := a.compileTriggerInserts(); err != nil {
			check.runner.compileErr = err
			return
		}
		initImageProjection(check, fn)
		return
	}
	if len(fn.Steps) != 0 {
		a.block, check.runner.compileErr = compileTriggerBlock(fn, table)
		return
	}
	if fn.Predicate != "" {
		initCompiledStmtPool(&check.runner, triggerQuery(fn.Predicate), table)
		return
	}
	if fn.RewriteColumn != "" {
		initCompiledStmtPool(&check.runner, "SELECT "+fn.RewriteExpr+" FROM _check", table)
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
	if len(fn.Columns) != 0 {
		initImageProjection(check, fn)
	}
}
func initImageProjection(check *compiledCheckConstraint, fn *sqlfunc.Trigger) {
	var b strings.Builder
	b.WriteString("SELECT ")
	if len(fn.Columns) == 0 {
		b.WriteString("1")
	}
	for i, col := range fn.Columns {
		if i > 0 {
			b.WriteByte(',')
		}
		if fn.UsesOld {
			if fn.OldColumns[i] {
				b.WriteString("__old.")
			} else {
				b.WriteString("__new.")
			}
		}
		b.WriteByte('"')
		b.WriteString(strings.ReplaceAll(col, `"`, `""`))
		b.WriteByte('"')
	}
	b.WriteString(" FROM _check")
	initCompiledStmtPool(&check.runner, b.String(), nil)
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
			if t.After && (!t.Statement || t.Transition) {
				return true
			}
		}
	}
	return false
}

type triggerEmitter = func(*ast.Statement, string, []any) error

func triggerForEvent(c *compiledCheckConstraint, event ast.TriggerEvent) *compiledCheckConstraint {
	if c.action == nil || c.action.variants == nil {
		return c
	}
	switch event {
	case ast.TriggerInsert:
		return c.action.variants[0]
	case ast.TriggerUpdate:
		return c.action.variants[1]
	case ast.TriggerDelete:
		return c.action.variants[2]
	}
	return c
}

func runRowTrigger(dst []byte, c *compiledCheckConstraint, t TriggerInfo, doc, old []byte, maxBytes int, emit triggerEmitter, tx ...TriggerTransaction) ([]byte, error) {
	if c == nil {
		return nil, errTriggerShape
	}
	if a := c.action; a != nil && a.insert != nil && len(a.fn.Columns) == 0 {
		if emit == nil {
			return nil, errTriggerShape
		}
		return doc, emit(a.insert, a.fn.InsertSQL, nil)
	}
	if c.action != nil && c.action.block != nil {
		return c.action.block.run(dst, doc, old, maxBytes, emit)
	}
	r, err := c.runner.acquire()
	if err != nil {
		return nil, err
	}
	defer c.runner.release(r)
	bindTriggerImages(r, doc, old, c.action != nil && c.action.fn.UsesOld)
	cur, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	if err != nil {
		return nil, err
	}
	if c.action == nil || c.action.fn.Predicate != "" {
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
	if fn.VM != nil {
		return runTriggerVM(c.action, r.trigger, cur, dst, doc, maxBytes, emit, tx...)
	}
	if fn.RewriteColumn != "" {
		cell := cur.Cell(0)

		raw := cell.Payload()
		if raw == nil {
			raw = cell.AppendJSON(r.trigger.encoded[:0])
		}
		if cell.IsNull() {
			raw = sqlNullJSON(c.action.rewriteJSON)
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
func rowTriggers(dst []byte, m *tableMeta, doc, old []byte, event ast.TriggerEvent, after bool, maxBytes int, emit triggerEmitter, tx ...TriggerTransaction) ([]byte, error) {
	if !hasTriggerActions(m) {
		return doc, nil
	}

	cc := m.compiledConstraintsFor()
	for i, t := range m.Triggers {
		if t.Statement && (!t.Transition || aggregateProgram(m, i) != nil || queryTransition(m, i)) || t.After != after || !t.matchesEvent(event) {
			continue
		}
		var err error
		check := triggerForEvent(&cc.checks[i], event)
		if check != nil && check.action != nil && check.action.pair != nil {
			if !check.action.pair.direct(m, old, doc) {
				continue
			}
		}
		doc, err = runRowTrigger(dst, check, t, doc, old, maxBytes, emit, tx...)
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
	event := ast.TriggerInsert
	if update {
		event = ast.TriggerUpdate
	}
	return rewriteTriggerImagesInto(dst, m, doc, nil, event, maxBytes)
}
func rewriteTriggerRow(m *tableMeta, doc []byte, update bool, maxBytes int) ([]byte, error) {
	return rewriteTriggerRowInto(nil, m, doc, update, maxBytes)
}
func fireAfterTriggers(m *tableMeta, doc []byte, update bool, emit triggerEmitter) error {
	event := ast.TriggerInsert
	if update {
		event = ast.TriggerUpdate
	}
	return fireAfterImages(m, doc, nil, event, emit)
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
	return c.BeforeImages(doc, nil, event, maxBytes)
}

// AfterRow runs after staging. Emit must execute synchronously in the
// caller's transaction and must not retain or modify the statement or args.
func (c *ClusterTableConstraints) AfterRow(doc []byte, event ast.TriggerEvent, emit triggerEmitter) error {
	if c == nil {
		return nil
	}
	return c.AfterImages(doc, nil, event, emit)
}

func rewriteTriggerImagesInto(dst []byte, m *tableMeta, doc, old []byte, event ast.TriggerEvent, maxBytes int) ([]byte, error) {
	return rowTriggers(dst, m, doc, old, event, false, maxBytes, nil)
}
func fireAfterImages(m *tableMeta, doc, old []byte, event ast.TriggerEvent, emit triggerEmitter, tx ...TriggerTransaction) error {
	_, err := rowTriggers(nil, m, doc, old, event, true, 0, emit, tx...)
	return err
}
func (c *ClusterTableConstraints) BeforeImages(doc, old []byte, event ast.TriggerEvent, maxBytes int) ([]byte, error) {
	if c == nil {
		return doc, nil
	}
	return rewriteTriggerImagesInto(nil, c.meta, doc, old, event, maxBytes)
}
func (c *ClusterTableConstraints) AfterImages(doc, old []byte, event ast.TriggerEvent, emit triggerEmitter, tx ...TriggerTransaction) error {
	if c == nil {
		return nil
	}
	return fireAfterImages(c.meta, doc, old, event, emit, tx...)
}

var missingTriggerImage = []byte("{}")

// Pair validated images only for programs that reference OLD. Keep the
// envelope private to its borrowed runner and bound its retained capacity.
func bindTriggerImages(r *compiledStmtRunner, doc, old []byte, paired bool) {
	if len(doc) == 0 {
		doc = missingTriggerImage
	}
	if !paired {
		r.rawSrc.Bind(doc)
		return
	}
	if len(old) == 0 {
		old = missingTriggerImage
	}
	if r.trigger == nil {
		r.trigger = &triggerScratch{}
	}
	n := len(doc) + len(old) + 32
	b := r.trigger.images[:0]
	if cap(b) < n {
		b = make([]byte, 0, n)
	}
	b = append(b, `{"__new":`...)
	b = append(b, doc...)
	b = append(b, `,"__old":`...)
	b = append(b, old...)
	b = append(b, '}')
	if cap(b) <= 64<<10 {
		r.trigger.images = b[:0]
	}
	r.rawSrc.Bind(b)
}

func triggerRewritesKey(column, pk string, keys []string) bool {
	path := "/" + strings.ReplaceAll(strings.ReplaceAll(column, "~", "~0"), "/", "~1")
	return pk == path || slices.Contains(keys, path)
}

package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/thesyncim/vibejson/x/byteview"

	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// MergeColumn is one top-level column of MERGE's target, in declared order.
type MergeColumn struct {
	Name      string
	Generated bool
}

// MergeTable is what compiling a MERGE needs to know of its target. No
// columns stand for a table that declares none.
type MergeTable struct {
	Columns []MergeColumn
}

func (meta *tableMeta) mergeTable() (t MergeTable) {
	if meta.Schema == nil {
		return t
	}
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if name := strings.TrimPrefix(f.Path, "/"); name != "" && !strings.Contains(name, "/") {
			t.Columns = append(t.Columns, MergeColumn{Name: name, Generated: f.GeneratedExpr != ""})
		}
	}
	return t
}

// column returns the named column, or nil. It fails for a table that declares
// its columns and lacks this one.
func (t *MergeTable) column(table, name string, pos int) (*MergeColumn, error) {
	for i := range t.Columns {
		if t.Columns[i].Name == name {
			return &t.Columns[i], nil
		}
	}
	if len(t.Columns) != 0 {
		return nil, &query.RelationColumnError{Relation: table, Column: name, Pos: pos}
	}
	return nil, nil
}

// MergePlan is one compiled MERGE, the same for every engine: the join that
// decides each source row's action, and each WHEN clause's action expressions.
type MergePlan struct {
	merge                    *sqlast.MergeStmt
	targetAlias, sourceAlias string
	// decide reads the source LEFT JOIN the target on the MERGE condition.
	// It projects the target document (with its physical key), the source
	// document, and the index of the WHEN clause that wins, or -1. Each
	// clause condition runs only for rows of its kind and only until one
	// holds, as in PostgreSQL.
	decide     *query.Statement
	decideArgs []mergeArgSpan
	clauses    []mergeClausePlan
	returning  *query.Statement
}

type mergeArgSpan struct{ base, count int }

type mergeClausePlan struct {
	// project evaluates the clause's non-DEFAULT action expressions over the
	// winning row: UPDATE over the target and source, INSERT over the
	// source alone.
	project     *query.Statement
	updates     []sqlast.UpdateAssignment
	insertField []mergeInsertField
}

type mergeInsertField struct {
	key   []byte // JSON member name and colon
	value int    // projected column, or -1 for DEFAULT
}

// Returning is the statement that projects RETURNING over the written rows,
// or nil.
func (p *MergePlan) Returning() *query.Statement { return p.returning }

// Parameters visits every parameter an expression of the plan reads: at is its
// place in the MERGE statement and i its place in st.
func (p *MergePlan) Parameters(visit func(st *query.Statement, i, at int)) {
	each := func(st *query.Statement, spans ...mergeArgSpan) {
		i := 0
		for _, span := range spans {
			for at := span.base; at < span.base+span.count; at++ {
				if st != nil && i < st.NumParams() {
					visit(st, i, at)
				}
				i++
			}
		}
	}
	each(p.decide, p.decideArgs...)
	for i := range p.clauses {
		cl := &p.merge.Clauses[i]
		each(p.clauses[i].project, mergeArgSpan{cl.ActionParamBase, cl.ActionParamCount})
	}
	each(p.returning, mergeArgSpan{p.merge.ReturningParamBase, p.merge.ReturningParamCount})
}

// Release frees the plan's statements.
func (p *MergePlan) Release() {
	if p == nil {
		return
	}
	for _, st := range []*query.Statement{p.decide, p.returning} {
		if st != nil {
			st.Release()
		}
	}
	for i := range p.clauses {
		if p.clauses[i].project != nil {
			p.clauses[i].project.Release()
		}
	}
}

// CompileMerge compiles m. types resolves the target alias, its first entry,
// and the source alias. params has one type per parameter of the statement; the
// expressions fill in those the client left open. declared are the client's own
// parameter types, or nil.
func CompileMerge(m *sqlast.MergeStmt, table MergeTable, types RelationTypes, params []sqlast.SQLType, declared []query.ParameterType, now time.Time) (_ *MergePlan, err error) {
	targetAlias, sourceAlias := types[0].Name, types[1].Name
	p := &MergePlan{merge: m, targetAlias: targetAlias, sourceAlias: sourceAlias, clauses: make([]mergeClausePlan, len(m.Clauses))}
	defer func() {
		if err != nil {
			p.Release()
		}
	}()
	qt, qs := quoteSQLIdent(targetAlias), quoteSQLIdent(sourceAlias)
	var sb strings.Builder
	sb.WriteString("SELECT ")
	sb.WriteString(qt)
	sb.WriteString(".*, ")
	sb.WriteString(qs)
	sb.WriteString(".*, CASE WHEN ")
	sb.WriteString(qt)
	sb.WriteString(`."$doc" IS NULL THEN `)
	p.writeChoice(&sb, m, false)
	sb.WriteString(" ELSE ")
	p.writeChoice(&sb, m, true)
	sb.WriteString(" END FROM ")
	sb.WriteString(qs)
	sb.WriteString(" LEFT JOIN ")
	sb.WriteString(qt)
	sb.WriteString(" ON (")
	sb.WriteString(m.OnCondSQL)
	sb.WriteByte(')')
	p.decideArgs = append(p.decideArgs, mergeArgSpan{m.OnParamBase, m.OnParamCount})
	tree, err := parseMergeSelect(sb.String(), types, params, p.decideArgs, now)
	if err == nil {
		p.decide, err = query.PrepareMutationJoin(sb.String(), tree, mergeParameterTypes(declared, p.decideArgs))
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile MERGE ON condition: %w", err)
	}

	for i := range m.Clauses {
		cl := &m.Clauses[i]
		cp := &p.clauses[i]
		sb.Reset()
		sb.WriteString("SELECT ")
		n := 0
		item := func(expr string) {
			if n > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('(')
			sb.WriteString(expr)
			sb.WriteByte(')')
			n++
		}
		switch cl.Action {
		case sqlast.MergeActionUpdate:
			cp.updates = make([]sqlast.UpdateAssignment, len(cl.Assignments))
			for j := range cl.Assignments {
				a := &cl.Assignments[j]
				column, err := table.column(m.TargetTable, a.Column, a.Pos)
				if err != nil {
					return nil, err
				}
				if column != nil && column.Generated && !a.IsDefault {
					return nil, fmt.Errorf("%w: column %q can only be updated to DEFAULT", ErrGeneratedColumnWrite, a.Column)
				}
				cp.updates[j] = sqlast.UpdateAssignment{Column: a.Column, Pos: a.Pos}
				if a.IsDefault {
					cp.updates[j].Value.Kind = sqlast.OperandDefault
					continue
				}
				item(a.ExprSQL)
			}
			if n > 0 {
				sb.WriteString(" FROM ")
				sb.WriteString(qt)
				sb.WriteString(" CROSS JOIN ")
				sb.WriteString(qs)
			}
		case sqlast.MergeActionInsert:
			if cl.DefaultValues {
				continue
			}
			cols := cl.Columns
			if len(cols) == 0 {
				if len(table.Columns) == 0 {
					return nil, errors.New("vibedb: MERGE INSERT without column list requires a declared table schema")
				}
				if len(table.Columns) != len(cl.ValueSQLs) {
					return nil, fmt.Errorf("vibedb: MERGE INSERT has %d target columns but %d values", len(table.Columns), len(cl.ValueSQLs))
				}
				for j := range table.Columns {
					cols = append(cols, table.Columns[j].Name)
				}
			}
			cp.insertField = make([]mergeInsertField, len(cols))
			for j, col := range cols {
				column, err := table.column(m.TargetTable, col, cl.Pos)
				if err != nil {
					return nil, err
				}
				f := &cp.insertField[j]
				f.key = append(appendJSONString(nil, col), ':')
				f.value = -1
				if j < len(cl.ValueIsDefault) && cl.ValueIsDefault[j] {
					continue
				}
				if column != nil && column.Generated {
					return nil, fmt.Errorf("%w: column %q can only be inserted as DEFAULT", ErrGeneratedColumnWrite, col)
				}
				f.value = n
				item(cl.ValueSQLs[j])
			}
			if n > 0 {
				sb.WriteString(" FROM ")
				sb.WriteString(qs)
			}
		}
		if n > 0 {
			span := []mergeArgSpan{{cl.ActionParamBase, cl.ActionParamCount}}
			if tree, err = parseMergeSelect(sb.String(), types, params, span, now); err == nil {
				cp.project, err = query.PrepareParsedStatementWithParameterTypes(sb.String(), tree, mergeParameterTypes(declared, span))
			}
			if err != nil {
				return nil, fmt.Errorf("vibedb: compile MERGE action expressions: %w", err)
			}
		}
	}

	if m.Returning != nil {
		// MERGE exposes one whole target document for a bare star.
		returningSQL := m.ReturningSQL
		if len(m.Returning.Columns) == 1 {
			col := &m.Returning.Columns[0]
			if col.Path != nil && len(col.Path.Segments) == 0 && col.Alias == "" {
				returningSQL = `"$doc" AS "*"`
			}
		}
		from := quoteSQLIdent(m.TargetTable)
		if m.TargetAlias != "" {
			from += " AS " + quoteSQLIdent(m.TargetAlias)
		}
		text := "SELECT " + returningSQL + " FROM " + from
		returning := RelationTypes{{Name: m.TargetTable, Table: types[0].Table, Columns: types[0].Columns}}
		span := []mergeArgSpan{{m.ReturningParamBase, m.ReturningParamCount}}
		if tree, err = parseMergeSelect(text, returning, params, span, now); err != nil {
			return nil, err
		}
		if p.returning, err = query.PrepareParsedStatementWithParameterTypes(text, tree, mergeParameterTypes(declared, span)); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// mergeParameterTypes picks the declared types of the parameters in spans.
func mergeParameterTypes(declared []query.ParameterType, spans []mergeArgSpan) (types []query.ParameterType) {
	typed := false
	for _, s := range spans {
		for i := s.base; i < s.base+s.count; i++ {
			t := query.ParameterTypeUnspecified
			if i < len(declared) {
				t = declared[i]
			}
			typed = typed || t != query.ParameterTypeUnspecified
			types = append(types, t)
		}
	}
	if !typed {
		return nil
	}
	return types
}

// parseMergeSelect parses one of a plan's statements and binds its types. The
// statement's parameters are the spans of MERGE's own, in order.
func parseMergeSelect(text string, types RelationTypes, params []sqlast.SQLType, spans []mergeArgSpan, now time.Time) (*sqlast.SelectStmt, error) {
	var local []sqlast.SQLType
	for _, s := range spans {
		local = append(local, params[s.base:s.base+s.count]...)
	}
	tree, err := ParseTypedSelect(text, types, local, now, nil)
	for _, s := range spans {
		copy(params[s.base:s.base+s.count], local)
		local = local[s.count:]
	}
	return tree, err
}

// writeChoice writes the CASE that picks the first WHEN clause of one kind
// whose condition holds. Its parameters bind in text order.
func (p *MergePlan) writeChoice(sb *strings.Builder, m *sqlast.MergeStmt, matched bool) {
	n := 0
	for i := range m.Clauses {
		cl := &m.Clauses[i]
		if cl.Matched != matched {
			continue
		}
		if n == 0 {
			sb.WriteString("CASE")
		}
		n++
		sb.WriteString(" WHEN ")
		if cl.ConditionSQL == "" {
			sb.WriteString("TRUE")
		} else {
			sb.WriteByte('(')
			sb.WriteString(cl.ConditionSQL)
			sb.WriteByte(')')
			p.decideArgs = append(p.decideArgs, mergeArgSpan{cl.CondParamBase, cl.CondParamCount})
		}
		fmt.Fprintf(sb, " THEN %d", i)
	}
	if n == 0 {
		sb.WriteString("-1")
		return
	}
	sb.WriteString(" ELSE -1 END")
}

// mergeTriggers selects MERGE's trigger work: the events its WHEN clauses
// name, in INSERT, UPDATE, DELETE order. DO NOTHING names none.
func (owner *stmt) mergeTriggers(meta *tableMeta, m *sqlast.MergeStmt) dmlTriggers {
	if !meta.hasTriggerActions() {
		return dmlTriggers{owner: owner, meta: meta}
	}
	var events [3]sqlast.TriggerEvent
	n := 0
	m.Events(func(event sqlast.TriggerEvent) {
		events[n] = event
		n++
	})
	return newEventTriggers(owner, meta, events[:n]...)
}

// mergeFired is one written row's AFTER row trigger input, kept for
// commitTxStagedWithFK's signature.
type mergeFired struct {
	doc, old []byte
	event    sqlast.TriggerEvent
}

// runMergeWithSource executes a compiled MERGE on memory or file tables using
// the shared MergeSource and stmt.Write loop so all three engines check keys
// and unique values row by row in PostgreSQL 16 source order.
func (c *conn) runMergeWithSource(
	ctx context.Context,
	owner *stmt,
	m *sqlast.MergeStmt,
	plan *MergePlan,
	targetMeta *tableMeta,
	limits durable.Options,
	sourceDocs [][]byte,
	args []any,
	triggers *dmlTriggers,
	wantReturning bool,
) (int64, [][]byte, error) {
	ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	execOpts := c.exec.Options
	execOpts.Clock = c.sqlClock()
	env := c.exprEnv()
	if temp := c.lookupTempTable(m.TargetTable); temp != nil {
		return c.runMemoryMerge(ctx, owner, plan, temp, limits, sourceDocs, args, execOpts, env, triggers, wantReturning)
	}
	return c.runFileMerge(ctx, owner, m, plan, targetMeta, sourceDocs, args, execOpts, env, triggers, wantReturning)
}

func (c *conn) runMemoryMerge(
	ctx context.Context,
	owner *stmt,
	plan *MergePlan,
	tbl *tempTable,
	limits durable.Options,
	sourceDocs [][]byte,
	args []any,
	execOpts query.ExecOptions,
	env ExprEnv,
	triggers *dmlTriggers,
	wantReturning bool,
) (int64, [][]byte, error) {
	c.temps.beforeWrite()
	staged := tbl.cloneRows()
	w := memoryMergeWriter{
		c:      c,
		owner:  owner,
		tbl:    tbl,
		staged: staged,
		unique: hasUniqueIndex(staged.meta.Indexes),
	}
	if tbl.incoming > 0 || len(tbl.fks) != 0 {
		w.plan = c.memoryFKPlan()
		defer w.plan.close()
		w.plan.triggerOwner = owner
	}
	source := MergeSource{
		Plan: plan, Args: args, Rows: sourceDocs, Exec: execOpts,
		Target: func(visit func(key, doc []byte) error) error {
			for key, doc := range tbl.rows.all {
				if err := visit(byteview.Bytes(key), doc); err != nil {
					return err
				}
			}
			return nil
		},
		Key: func(dst, doc, old []byte) ([]byte, error) {
			if old != nil && staged.syntheticPK {
				return append(dst, old...), nil
			}
			key, err := staged.documentKey(doc, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			return append(dst, key...), nil
		},
	}
	source.into(tbl.meta, staged.schema, env, limits.MaxDocumentBytes)

	var after [1]dml.After
	mc := memoryMergeCommit{w: &w, triggers: triggers}
	if !triggers.afterRows && !triggers.afterStatement && w.plan == nil && !wantReturning {
		after[0] = &mc
	} else {
		var log dml.Log
		defer func() { _ = log.Close() }()
		log.Readers = append(log.Readers, &mc)
		var trigReader mergeTriggerReader
		if triggers.afterRows || triggers.afterStatement {
			trigReader = mergeTriggerReader{dmlTriggers: *triggers}
			log.Readers = append(log.Readers, &trigReader)
		}
		casc := memoryMergeCascade{mc: &mc}
		if w.plan != nil {
			log.Readers = append(log.Readers, &casc)
		}
		var ret mergeImageCollector
		if wantReturning {
			log.Readers = append(log.Readers, &ret)
		}
		after[0] = &log
		var write dml.Write
		affected, err := write.Run(ctx, &source, dml.Target{Writer: &w, After: after[:]})
		if err != nil {
			return 0, nil, err
		}
		return affected, ret.images, nil
	}
	var write dml.Write
	affected, err := write.Run(ctx, &source, dml.Target{Writer: &w, After: after[:]})
	if err != nil {
		return 0, nil, err
	}
	return affected, nil, nil
}

type memoryMergeCommit struct {
	w            *memoryMergeWriter
	triggers     *dmlTriggers
	deferCascade bool
}

func (mc *memoryMergeCommit) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (mc *memoryMergeCommit) Done(ctx context.Context) error {
	w := mc.w
	if w.plan != nil {
		for i := range w.deleted {
			if err := w.plan.propagateDelete(ctx, w.tbl.name, w.deleted[i], 0); err != nil {
				return err
			}
		}
		if len(w.updates) > 0 && w.tbl.incoming > 0 {
			if err := w.plan.propagateUpdateBatch(ctx, w.tbl.name, w.updates, 0); err != nil {
				return err
			}
		}
		if w.plan.actions != nil && (mc.triggers.afterRows || mc.triggers.afterStatement) {
			if err := w.plan.stageTriggeredMemory(ctx, w.owner); err != nil {
				return err
			}
			mc.deferCascade = true
		} else if err := w.plan.commitMemory(ctx); err != nil {
			return err
		}
		w.tbl.nextRowID = w.staged.nextRowID
		return nil
	}
	w.c.temps.tables.set(w.tbl.name, w.staged)
	return nil
}

type memoryMergeCascade struct{ mc *memoryMergeCommit }

func (c *memoryMergeCascade) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (c *memoryMergeCascade) Done(ctx context.Context) error {
	if c.mc == nil || !c.mc.deferCascade {
		return nil
	}
	c.mc.deferCascade = false
	return c.mc.w.plan.actions.fire(ctx, c.mc.w.owner, true)
}

func (c *conn) runFileMerge(
	ctx context.Context,
	owner *stmt,
	m *sqlast.MergeStmt,
	plan *MergePlan,
	targetMeta *tableMeta,
	sourceDocs [][]byte,
	args []any,
	execOpts query.ExecOptions,
	env ExprEnv,
	triggers *dmlTriggers,
	wantReturning bool,
) (int64, [][]byte, error) {
	t := c.tx
	if t.done {
		return 0, nil, errors.New("vibedb: transaction is finished")
	}
	if t.refusesWrites() {
		return 0, nil, ErrReadOnlyTransaction
	}
	if err := t.refreshStatementCut(ctx, m.TargetTable, nil, nil); err != nil {
		return 0, nil, err
	}
	if t.isolation == IsolationSerializable {
		t.markSerializableRead(m.TargetTable)
	}
	state, ok := t.tables.find(m.TargetTable)
	if !ok || !t.shadowTableExists(m.TargetTable) {
		return 0, nil, fmt.Errorf("%w: %q", ErrTableNotFound, m.TargetTable)
	}
	meta := targetMeta
	if state.incarnation != nil {
		meta = state.incarnation.meta
	}
	outgoing, incoming := t.foreignKeysOf(m.TargetTable, meta)
	hasTrig := triggers.afterRows || triggers.afterStatement
	deferCascade := hasTrig && incoming

	w := txMergeWriter{t: t, state: state, table: m.TargetTable}
	source := MergeSource{
		Plan: plan, Args: args, Rows: sourceDocs, Exec: execOpts,
		Target: func(visit func(key, doc []byte) error) error {
			return t.rangeVisible(ctx, state, visit)
		},
		Key: func(dst, doc, old []byte) ([]byte, error) {
			if old != nil && isSyntheticRowID(state.primaryKey) {
				return append(dst, old...), nil
			}
			var key string
			var err error
			if state.incarnation != nil && len(state.incarnation.primaries) > 1 {
				key, err = state.incarnation.documentKey(doc, state.limits.MaxKeyBytes)
			} else {
				key, err = documentKey(doc, state.primaryKey, state.primary, state.limits.MaxKeyBytes)
			}
			if err != nil {
				return nil, err
			}
			return append(dst, key...), nil
		},
	}
	source.into(meta, state.schema, env, state.limits.MaxDocumentBytes)

	var log dml.Log
	defer func() { _ = log.Close() }()
	var fk mergeTXForeignKeys
	defer func() {
		if fk.pending != nil {
			fk.pending.close()
			fk.pending = nil
		}
	}()
	if outgoing || incoming {
		fk = mergeTXForeignKeys{
			t: t, owner: owner, table: m.TargetTable,
			incoming: incoming, deferCascade: deferCascade,
		}
		log.Readers = append(log.Readers, &fk)
	}
	var trigReader mergeTriggerReader
	if hasTrig {
		trigReader = mergeTriggerReader{dmlTriggers: *triggers}
		log.Readers = append(log.Readers, &trigReader)
	}
	var casc mergeTXCascade
	if deferCascade {
		casc = mergeTXCascade{fk: &fk}
		log.Readers = append(log.Readers, &casc)
	}
	var ret mergeImageCollector
	if wantReturning {
		log.Readers = append(log.Readers, &ret)
	}
	target := dml.Target{Writer: &w}
	var after [1]dml.After
	if len(log.Readers) == 1 {
		after[0] = log.Readers[0]
		target.After = after[:]
	} else if len(log.Readers) > 1 {
		after[0] = &log
		target.After = after[:]
	}
	var write dml.Write
	affected, err := write.Run(ctx, &source, target)
	if err != nil {
		return 0, nil, err
	}
	return affected, ret.images, nil
}

// memoryMergeWriter applies MERGE changes row by row to a staged copy of a
// memory or temporary table, checking primary key and unique rules after each
// row so error ordering matches PostgreSQL 16 and cluster MERGE.
type memoryMergeWriter struct {
	c       *conn
	owner   *stmt
	tbl     *tempTable
	staged  *tempTable
	unique  bool
	plan    *fkMutationPlan
	deleted [][]byte
	updates []fkRowUpdate
}

func (w *memoryMergeWriter) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	staged := w.staged
	for i := range c.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		oldKey, old := c.Old(i)
		newKey, doc := c.New(i)
		switch c.Kind(i) {
		case tableaccess.Delete:
			okStr := byteview.String(oldKey)
			staged.rows.remove(okStr)
			if w.plan != nil {
				oldCopy := bytes.Clone(old)
				w.plan.recordEdit(w.tbl.name, string(oldKey), oldCopy, nil, true, true)
				w.deleted = append(w.deleted, oldCopy)
			}
		case tableaccess.Insert:
			nkStr := byteview.String(newKey)
			if staged.rows.get(nkStr) != nil {
				return i, w.c.duplicateKey(string(newKey))
			}
			var dir *uniqueDirectory
			if w.unique {
				var err error
				if dir, err = staged.rows.openUnique(ctx, staged.meta.Indexes); err != nil {
					return i, err
				}
				if err := dir.check(&staged.rows, nkStr, doc, -1); err != nil {
					return i, err
				}
				dir.keep = true
			}
			key, owned := staged.rows.insert(string(newKey), doc)
			if dir != nil {
				dir.keep = false
			}
			if w.plan != nil {
				live := w.tbl.rows.get(key)
				w.plan.recordEdit(w.tbl.name, key, live, owned, false, live != nil)
			}
		case tableaccess.Update:
			okStr := byteview.String(oldKey)
			nkStr := byteview.String(newKey)
			moves := c.Moves(i)
			row := -1
			if moves {
				staged.rows.remove(okStr)
				if w.plan != nil {
					w.plan.recordEdit(w.tbl.name, string(oldKey), bytes.Clone(old), nil, true, true)
				}
				if staged.rows.get(nkStr) != nil {
					return i, w.c.duplicateKey(string(newKey))
				}
			} else {
				row, _ = staged.rows.readKey(nkStr, nil)
			}
			var dir *uniqueDirectory
			if w.unique {
				var err error
				if dir, err = staged.rows.openUnique(ctx, staged.meta.Indexes); err != nil {
					return i, err
				}
				if err := dir.check(&staged.rows, nkStr, doc, row); err != nil {
					return i, err
				}
				dir.keep = true
			}
			var key string
			var owned []byte
			if moves {
				key, owned = staged.rows.insert(string(newKey), doc)
			} else {
				key, owned = staged.rows.put(nkStr, doc)
			}
			if dir != nil {
				dir.keep = false
			}
			if w.plan != nil {
				live := w.tbl.rows.get(key)
				w.plan.recordEdit(w.tbl.name, key, live, owned, false, live != nil)
				w.updates = append(w.updates, fkRowUpdate{oldDoc: bytes.Clone(old), newDoc: owned})
			}
		}
	}
	return c.Len(), nil
}

func (w *memoryMergeWriter) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return nil
}

// txMergeWriter applies MERGE changes row by row to a durable transaction
// overlay, checking primary key, unique index, and exclusion rules after each
// row so error ordering matches PostgreSQL 16 and cluster MERGE.
type txMergeWriter struct {
	t      *tx
	state  *txTable
	table  string
	staged [2]stagedTxMutation
	guard  [1]string
}

func (w *txMergeWriter) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	t, state := w.t, w.state
	if err := t.spillFailure(); err != nil {
		return 0, err
	}
	for i := range c.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		oldKey, _ := c.Old(i)
		newKey, doc := c.New(i)
		var batch []stagedTxMutation
		switch c.Kind(i) {
		case tableaccess.Delete:
			okStr := string(oldKey)
			w.guard[0] = okStr
			if err := t.consumePrimaryMutationGuard(w.table, w.guard[:]); err != nil {
				return i, err
			}
			w.staged[0] = stagedTxMutation{key: okStr, remove: true, existed: true}
			batch = w.staged[:1]
		case tableaccess.Insert:
			nkStr := string(newKey)
			present, err := state.contains(nkStr)
			if err != nil {
				return i, err
			}
			if present {
				return i, t.conn.duplicateKey(nkStr)
			}
			w.staged[0] = stagedTxMutation{key: nkStr, document: bytes.Clone(doc), existed: false}
			batch = w.staged[:1]
		case tableaccess.Update:
			okStr := string(oldKey)
			w.guard[0] = okStr
			if err := t.consumePrimaryMutationGuard(w.table, w.guard[:]); err != nil {
				return i, err
			}
			if c.Moves(i) {
				nkStr := string(newKey)
				present, err := state.contains(nkStr)
				if err != nil {
					return i, err
				}
				if present {
					return i, t.conn.duplicateKey(nkStr)
				}
				w.staged[0] = stagedTxMutation{key: okStr, remove: true, existed: true}
				w.staged[1] = stagedTxMutation{key: nkStr, document: bytes.Clone(doc), existed: false}
				batch = w.staged[:2]
			} else {
				w.staged[0] = stagedTxMutation{key: okStr, document: bytes.Clone(doc), existed: true}
				batch = w.staged[:1]
			}
		}
		if err := t.admitStagedMutations(w.table, state, batch); err != nil {
			return i, err
		}
		if err := t.resolveStagedMutationsContext(ctx, state, batch); err != nil {
			return i, err
		}
		if err := checkTransactionUnique(ctx, state, batch); err != nil {
			return i, err
		}
		if err := t.conn.db.validateTxExcludeLocked(state.name, state, batch); err != nil {
			return i, err
		}
		if err := t.applyResolvedMutations(state, batch); err != nil {
			return i, err
		}
	}
	return c.Len(), nil
}

func (w *txMergeWriter) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return nil
}

type mergeTriggerReader struct{ dmlTriggers }

func (d *mergeTriggerReader) Changed(ctx context.Context, c *tableaccess.Changes) error {
	if !d.afterRows {
		return nil
	}
	for i := range c.Len() {
		var doc, old []byte
		event := sqlast.TriggerInsert
		switch c.Kind(i) {
		case tableaccess.Insert:
			_, doc = c.New(i)
		case tableaccess.Update:
			event = sqlast.TriggerUpdate
			_, doc = c.New(i)
			_, old = c.Old(i)
		case tableaccess.Delete:
			event = sqlast.TriggerDelete
			_, old = c.Old(i)
		}
		if err := d.fireRow(ctx, doc, old, event); err != nil {
			return err
		}
	}
	return nil
}

func (d *mergeTriggerReader) Done(ctx context.Context) error { return d.fireAfter(ctx) }

type mergeImageCollector struct{ images [][]byte }

func (r *mergeImageCollector) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		_, doc := c.New(i)
		if c.Kind(i) == tableaccess.Delete {
			_, doc = c.Old(i)
		}
		r.images = append(r.images, bytes.Clone(doc))
	}
	return nil
}

func (r *mergeImageCollector) Done(context.Context) error { return nil }

type mergeTXForeignKeys struct {
	t            *tx
	owner        *stmt
	table        string
	incoming     bool
	deferCascade bool
	pending      *fkMutationPlan
	changes      []keptChange
	arena        []byte
}

func (k *mergeTXForeignKeys) keep(b []byte) []byte {
	start := len(k.arena)
	k.arena = append(k.arena, b...)
	return k.arena[start:len(k.arena):len(k.arena)]
}

func (k *mergeTXForeignKeys) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		var kept keptChange
		switch c.Kind(i) {
		case tableaccess.Delete:
			oldKey, old := c.Old(i)
			kept.oldKey, kept.old = k.keep(oldKey), k.keep(old)
		case tableaccess.Update:
			oldKey, old := c.Old(i)
			key, doc := c.New(i)
			kept.oldKey, kept.old = k.keep(oldKey), k.keep(old)
			kept.key, kept.doc = k.keep(key), k.keep(doc)
		case tableaccess.Insert:
			key, doc := c.New(i)
			kept.key, kept.doc = k.keep(key), k.keep(doc)
		}
		k.changes = append(k.changes, kept)
	}
	return nil
}

func (k *mergeTXForeignKeys) Done(ctx context.Context) error {
	if len(k.changes) == 0 {
		return nil
	}
	db := k.t.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	plan := newFKMutationPlan(db, k.t, k.t.conn.exprEnv())
	keepPlan := false
	defer func() {
		if !keepPlan {
			plan.close()
		}
	}()
	plan.triggerOwner = k.owner
	var updated []fkRowUpdate
	for i := range k.changes {
		ch := &k.changes[i]
		oldKey, key := byteview.String(ch.oldKey), byteview.String(ch.key)
		switch {
		case ch.doc == nil:
			plan.recordStoredEdit(k.table, oldKey, ch.old, nil, true, true)
		case ch.old == nil:
			plan.recordStoredEdit(k.table, key, nil, ch.doc, false, false)
		case oldKey != key:
			plan.recordStoredEdit(k.table, oldKey, ch.old, nil, true, true)
			plan.recordStoredEdit(k.table, key, nil, ch.doc, false, false)
			updated = append(updated, fkRowUpdate{oldDoc: ch.old, newDoc: ch.doc})
		default:
			plan.recordStoredEdit(k.table, key, ch.old, ch.doc, false, true)
			updated = append(updated, fkRowUpdate{oldDoc: ch.old, newDoc: ch.doc})
		}
	}
	if k.incoming {
		for i := range k.changes {
			if ch := &k.changes[i]; ch.doc == nil {
				if err := plan.propagateDelete(ctx, k.table, ch.old, 0); err != nil {
					return err
				}
			}
		}
		if len(updated) > 0 {
			if err := plan.propagateUpdateBatch(ctx, k.table, updated, 0); err != nil {
				return err
			}
		}
	}
	if plan.actions != nil {
		if k.deferCascade {
			if err := plan.stageTriggeredTx(ctx, k.owner); err != nil {
				return err
			}
			k.pending = plan
			keepPlan = true
			return nil
		}
		return plan.applyTriggeredTx(ctx)
	}
	return plan.applyToTx(ctx)
}

type mergeTXCascade struct{ fk *mergeTXForeignKeys }

func (c *mergeTXCascade) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (c *mergeTXCascade) Done(ctx context.Context) error {
	if c.fk == nil || c.fk.pending == nil {
		return nil
	}
	plan := c.fk.pending
	c.fk.pending = nil
	defer plan.close()
	db := c.fk.t.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	return plan.finishCascadeTx(ctx, c.fk.owner)
}

// mergeReturning projects RETURNING over each written row's image, in action
// order.
func (c *conn) mergeReturning(plan *MergePlan, images [][]byte, args []any) ([]string, [][]query.Cell, error) {
	cols := append([]string(nil), plan.returning.Columns()...)
	if len(images) == 0 {
		return cols, nil, nil
	}
	c.pointDocs.Reset()
	for _, doc := range images {
		if _, err := c.pointDocs.Append(doc); err != nil {
			return nil, nil, err
		}
	}
	var exec query.Exec
	exec.Options = c.exec.Options
	defer exec.Release()
	cur, err := plan.returning.RunInto(&exec, query.FromSegment(&c.pointDocs), args)
	if err != nil {
		return nil, nil, err
	}
	var out [][]query.Cell
	for cur.Next() {
		row := make([]query.Cell, len(cols))
		for ci := range cols {
			cell, err := cloneMergeCell(cur.Cell(ci))
			if err != nil {
				return nil, nil, err
			}
			row[ci] = cell
		}
		out = append(out, row)
	}
	return cols, out, nil
}

package driver

import (
	"context"

	"errors"
	"fmt"
	"strings"
	"time"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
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

func mergeTableOf(meta *tableMeta) (t MergeTable) {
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
func mergeTriggers(owner *stmt, meta *tableMeta, m *sqlast.MergeStmt) dmlTriggers {
	if !hasTriggerActions(meta) {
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

// mergeRows are the rows that take an action, in source order. Documents
// live in one arena owned by the MERGE.
type mergeRows struct {
	arena []byte
	rows  []mergeRow
}

type mergeRow struct {
	clause         int
	key            string
	target, source [2]int
}

func (r *mergeRows) doc(span [2]int) []byte {
	if span[0] == span[1] {
		return nil
	}
	return r.arena[span[0]:span[1]:span[1]]
}

func (r *mergeRows) add(b []byte) [2]int {
	start := len(r.arena)
	r.arena = append(r.arena, b...)
	return [2]int{start, len(r.arena)}
}

// decideMerge decides MERGE over the target rows the transaction sees,
// read under their physical keys.
func (t *tx) decideMerge(
	ctx context.Context,
	m *sqlast.MergeStmt,
	plan *MergePlan,
	sourceDocs [][]byte,
	args []any,
) (mergeRows, error) {
	if t.done {
		return mergeRows{}, errors.New("vibedb: transaction is finished")
	}
	if t.refusesWrites() {
		return mergeRows{}, ErrReadOnlyTransaction
	}
	if err := t.refreshStatementCut(ctx, m.TargetTable, nil, nil); err != nil {
		return mergeRows{}, err
	}
	if t.isolation == IsolationSerializable {
		t.markSerializableRead(m.TargetTable)
	}
	state, ok := t.tables[m.TargetTable]
	if !ok || !t.shadowTableExists(m.TargetTable) {
		return mergeRows{}, fmt.Errorf("%w: %q", ErrTableNotFound, m.TargetTable)
	}
	return t.conn.decideMerge(ctx, m, plan, sourceDocs, args, func(visit func(key, doc []byte) error) error {
		return t.rangeVisible(ctx, state, visit)
	})
}

// decideMerge runs MERGE's join once: the source, in order, LEFT JOIN the
// target rows that targetRows visits. Every matched row carries its target's
// physical key, so a table with no declared key, or with byte-identical
// rows, is written exactly where it matched.
func (c *conn) decideMerge(
	ctx context.Context,
	m *sqlast.MergeStmt,
	plan *MergePlan,
	sourceDocs [][]byte,
	args []any,
	targetRows func(visit func(key, doc []byte) error) error,
) (mergeRows, error) {
	deps := []physicalDependency{{name: plan.sourceAlias}, {name: plan.targetAlias}}
	src, err := c.materializeJoinRows(deps, plan.sourceAlias, func(visit joinRowVisitor) error {
		var key [8]byte
		for i, doc := range sourceDocs {
			// Big-endian ordinals keep the source in order.
			for b := range key {
				key[b] = byte(uint64(i) >> (56 - 8*b))
			}
			if err := visit(plan.sourceAlias, key[:], doc); err != nil {
				return err
			}
		}
		return targetRows(func(k, doc []byte) error {
			return visit(plan.targetAlias, k, doc)
		})
	})
	if err != nil {
		return mergeRows{}, err
	}
	var decideArgs []any
	for _, span := range plan.decideArgs {
		decideArgs = append(decideArgs, sliceMergeArgs(args, span.base, span.count)...)
	}
	var exec query.Exec
	exec.Options = c.exec.Options
	defer exec.Release()
	cur, err := plan.decide.RunWithRelationKeysInto(&exec, src, decideArgs, plan.targetAlias)
	if err != nil {
		return mergeRows{}, err
	}
	var out mergeRows
	affected := make(map[string]struct{})
	for cur.Next() {
		if err := contextCheckpoint(ctx); err != nil {
			return mergeRows{}, err
		}
		choice, ok := cur.Cell(2).Int64()
		if !ok || choice < 0 {
			continue
		}
		cl := &m.Clauses[choice]
		if cl.Action == sqlast.MergeActionDoNothing {
			continue
		}
		row := mergeRow{clause: int(choice), source: out.add(cur.Cell(1).JSON())}
		if cl.Matched {
			key := cur.TargetKey()
			if key == "" {
				return mergeRows{}, errors.New("vibedb: missing physical key for MERGE target row")
			}
			if _, dup := affected[key]; dup {
				return mergeRows{}, ErrMergeCardinality
			}
			row.key = strings.Clone(key)
			affected[row.key] = struct{}{}
			row.target = out.add(cur.Cell(0).Payload())
		}
		out.rows = append(out.rows, row)
	}
	return out, nil
}

// mergeAction is one row action: UPDATE and DELETE name the matched target
// row by physical key; UPDATE and INSERT carry the new document before row
// triggers, generated columns and validation.
type mergeAction struct {
	event sqlast.TriggerEvent
	key   string
	old   []byte
	doc   []byte
	// updates are the UPDATE clause's assignments, for DEFAULT.
	updates []sqlast.UpdateAssignment
}

// buildMergeActions evaluates each winning clause's expressions in source
// order.
func (c *conn) buildMergeActions(
	ctx context.Context,
	m *sqlast.MergeStmt,
	plan *MergePlan,
	rows *mergeRows,
	meta *tableMeta,
	limits durable.Options,
	args []any,
) ([]mergeAction, error) {
	var exec query.Exec
	exec.Options = c.exec.Options
	defer exec.Release()
	var pair store.Database
	pairTarget, err := pair.CreateTable(plan.targetAlias, store.Options{})
	if err != nil {
		return nil, err
	}
	pairSource, err := pair.CreateTable(plan.sourceAlias, store.Options{})
	if err != nil {
		return nil, err
	}
	var raw query.ValidatedRawSource
	actions := make([]mergeAction, 0, len(rows.rows))
	var patches []jsonObjectPatch
	for i := range rows.rows {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		row := &rows.rows[i]
		cl := &m.Clauses[row.clause]
		cp := &plan.clauses[row.clause]
		source := rows.doc(row.source)
		var cur query.Cursor
		if cp.project != nil {
			var src query.Source
			if cl.Matched {
				if _, err := pairTarget.Put("0", rows.doc(row.target)); err != nil {
					return nil, err
				}
				if _, err := pairSource.Put("0", source); err != nil {
					return nil, err
				}
				src = query.FromDatabase(pair.Snapshot(), plan.targetAlias)
			} else {
				raw.Bind(source)
				src = query.FromValidatedRaw(&raw)
			}
			cur, err = cp.project.RunInto(&exec, src, sliceMergeArgs(args, cl.ActionParamBase, cl.ActionParamCount))
			if err != nil {
				return nil, err
			}
			if !cur.Next() {
				return nil, errors.New("vibedb: MERGE action expressions returned no row")
			}
		}
		switch cl.Action {
		case sqlast.MergeActionDelete:
			actions = append(actions, mergeAction{event: sqlast.TriggerDelete, key: row.key, old: rows.doc(row.target)})
		case sqlast.MergeActionUpdate:
			old := rows.doc(row.target)
			patches = patches[:0]
			v := 0
			for _, a := range cp.updates {
				if a.Value.Kind == sqlast.OperandDefault {
					continue
				}
				patches = append(patches, jsonObjectPatch{column: a.Column, value: mergeCellValue(cur.Cell(v), limits.MaxDocumentBytes)})
				v++
			}
			doc, err := patchJSONObject(old, patches, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			actions = append(actions, mergeAction{event: sqlast.TriggerUpdate, key: row.key, old: old, doc: doc, updates: cp.updates})
		case sqlast.MergeActionInsert:
			doc := []byte{'{'}
			for _, f := range cp.insertField {
				if f.value < 0 {
					continue
				}
				if len(doc) > 1 {
					doc = append(doc, ',')
				}
				doc = append(doc, f.key...)
				doc = append(doc, mergeCellValue(cur.Cell(f.value), limits.MaxDocumentBytes)...)
			}
			doc = append(doc, '}')
			actions = append(actions, mergeAction{event: sqlast.TriggerInsert, doc: doc})
		}
	}
	return actions, nil
}

// mergeFired is one written row's AFTER row trigger input.
type mergeFired struct {
	doc, old []byte
	event    sqlast.TriggerEvent
}

// applyMerge writes MERGE's row actions to a durable target in one staged
// batch, by physical key, and fires each row's AFTER triggers in action
// order. It returns each row's RETURNING image when keep is set.
func (t *tx) applyMerge(
	ctx context.Context,
	owner *stmt,
	table string,
	actions []mergeAction,
	triggers *dmlTriggers,
	keep bool,
) ([][]byte, error) {
	ctx = withCooperativeCancellation(ctx, t.conn.exec.Options.Cancel)
	state := t.tables[table]
	limits := state.limits
	var meta *tableMeta
	if state.incarnation != nil {
		meta = state.incarnation.meta
	}
	rewrite := hasTriggerActions(meta)
	env := t.conn.exprEnv()
	inserts := newInsertRows(0, meta, state.schema, sqlast.InsertOverridingNone, env, limits.MaxDocumentBytes, &state.validationTape)

	clear(t.staged)
	staged := t.staged[:0]
	defer func() {
		clear(staged)
		t.staged = staged[:0]
	}()
	// slot maps a key to its staged mutation, so a key deleted and then
	// inserted again by one MERGE stages once, as its final state.
	slot := make(map[string]int, len(actions))
	stage := func(key string, doc []byte, remove bool) {
		if i, ok := slot[key]; ok {
			staged[i] = stagedTxMutation{key: key, document: doc, remove: remove}
			return
		}
		slot[key] = len(staged)
		staged = append(staged, stagedTxMutation{key: key, document: doc, remove: remove})
	}
	exists := func(key string) (bool, error) {
		if i, ok := slot[key]; ok {
			return !staged[i].remove, nil
		}
		return state.contains(key)
	}
	var selected []string
	var fired []mergeFired
	var images [][]byte
	for i := range actions {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		a := &actions[i]
		switch a.event {
		case sqlast.TriggerDelete:
			if rewrite {
				if _, err := rewriteTriggerImagesInto(nil, meta, nil, a.old, a.event, limits.MaxDocumentBytes); err != nil {
					return nil, err
				}
			}
			selected = append(selected, a.key)
			stage(a.key, nil, true)
			fired = append(fired, mergeFired{old: a.old, event: a.event})
			if keep {
				images = append(images, a.old)
			}
			continue
		case sqlast.TriggerUpdate:
			doc, err := applyUpdateAssignmentDefaults(a.doc, a.updates, meta, limits.MaxDocumentBytes, env)
			if err != nil {
				return nil, err
			}
			if rewrite {
				if doc, err = rewriteTriggerImagesInto(nil, meta, doc, a.old, a.event, limits.MaxDocumentBytes); err != nil {
					return nil, err
				}
			}
			if doc, err = applyGeneratedColumns(doc, meta, limits.MaxDocumentBytes, false); err != nil {
				return nil, err
			}
			a.doc = doc
		case sqlast.TriggerInsert:
			doc, err := inserts.rewrite(a.doc)
			if err != nil {
				return nil, err
			}
			a.doc = doc
		}
		if err := validateDocument(state.schema, a.doc, limits.MaxDocumentBytes, &state.validationTape); err != nil {
			return nil, err
		}
		if err := validateAfterBeforeRow(meta, a.doc, t.conn.sqlClock()); err != nil {
			return nil, err
		}
		key := a.key
		if a.event == sqlast.TriggerInsert || !isSyntheticRowID(state.primaryKey) {
			var err error
			if state.incarnation != nil && len(state.incarnation.primaries) > 1 {
				key, err = tableDocumentKey(state.incarnation, a.doc, limits.MaxKeyBytes)
			} else {
				key, err = documentKey(a.doc, state.primaryKey, state.primary, limits.MaxKeyBytes)
			}
			if err != nil {
				return nil, err
			}
		}
		if a.event == sqlast.TriggerUpdate {
			selected = append(selected, a.key)
			if key != a.key {
				// A new primary key moves the row, as PostgreSQL's
				// UPDATE does.
				stage(a.key, nil, true)
			}
		}
		if a.event == sqlast.TriggerInsert || key != a.key {
			present, err := exists(key)
			if err != nil {
				return nil, err
			}
			if present {
				return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
			}
		}
		stage(key, a.doc, false)
		fired = append(fired, mergeFired{doc: a.doc, old: a.old, event: a.event})
		if keep {
			images = append(images, a.doc)
		}
	}
	if err := t.consumePrimaryMutationGuard(table, selected); err != nil {
		return nil, err
	}
	if err := t.admitStagedMutations(table, state, staged); err != nil {
		return nil, err
	}
	if err := t.resolveStagedMutationsContext(ctx, state, staged); err != nil {
		return nil, err
	}
	if err := validateTransactionUniqueStatement(ctx, state, staged); err != nil {
		return nil, err
	}
	handled, err := t.commitTxStagedWithFK(ctx, table, state, staged, nil, fired, owner)
	if err == nil && !handled {
		err = t.applyResolvedMutations(state, staged)
	}
	if err != nil {
		return nil, err
	}
	if triggers.afterRows {
		for _, row := range fired {
			if err := triggers.fireRow(ctx, row.doc, row.old, row.event); err != nil {
				return nil, err
			}
		}
	}
	return images, nil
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

// applyMergeTemp writes MERGE's row actions to a temporary or memory-session
// table by physical key: every row is staged on a private copy of the table,
// foreign keys and unique keys are checked over the statement's final rows,
// and the copy replaces the table. AFTER row triggers then fire in action
// order.
func (c *conn) applyMergeTemp(
	ctx context.Context,
	owner *stmt,
	table string,
	actions []mergeAction,
	triggers *dmlTriggers,
	keep bool,
) ([][]byte, error) {
	tbl, _, _ := c.temps.lookup(table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, table)
	}
	c.temps.beforeWrite()
	limits := tempMutationLimits()
	env := c.exprEnv()
	meta := tbl.meta
	rewrite := hasTriggerActions(meta)
	staged := tbl.cloneRows()
	var plan *fkMutationPlan
	var updates []fkRowUpdate
	if tbl.incoming > 0 || len(tbl.fks) != 0 {
		plan = c.memoryFKPlan()
		defer plan.close()
		plan.triggerOwner = owner
	}
	inserts := newInsertRows(0, meta, staged.schema, sqlast.InsertOverridingNone, env, limits.MaxDocumentBytes, &c.insertTape)
	inserts.image = &c.triggerScratch
	var tape []vibejson.IndexEntry
	var fired []mergeFired
	var images [][]byte
	var deleted []mergeAction
	for i := range actions {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		a := &actions[i]
		var err error
		switch a.event {
		case sqlast.TriggerDelete:
			if rewrite {
				if _, err := rewriteTriggerImagesInto(nil, meta, nil, a.old, a.event, limits.MaxDocumentBytes); err != nil {
					return nil, err
				}
			}
			staged.rows.remove(a.key)
			if plan != nil {
				plan.recordEdit(tbl.name, a.key, a.old, nil, true, true)
				deleted = append(deleted, *a)
			}
			fired = append(fired, mergeFired{old: a.old, event: a.event})
			if keep {
				images = append(images, a.old)
			}
			continue
		case sqlast.TriggerUpdate:
			if a.doc, err = applyUpdateAssignmentDefaults(a.doc, a.updates, meta, limits.MaxDocumentBytes, env); err != nil {
				return nil, err
			}
			if rewrite {
				if a.doc, err = c.rewriteMemoryRow(meta, a.doc, a.old, a.event, limits.MaxDocumentBytes); err != nil {
					return nil, err
				}
			}
			if a.doc, err = applyGeneratedColumns(a.doc, meta, limits.MaxDocumentBytes, false); err != nil {
				return nil, err
			}
		case sqlast.TriggerInsert:
			if a.doc, err = inserts.rewrite(a.doc); err != nil {
				return nil, err
			}
		}
		if err := validateDocument(staged.schema, a.doc, limits.MaxDocumentBytes, &tape); err != nil {
			return nil, err
		}
		if err := validateAfterBeforeRow(meta, a.doc, c.sqlClock()); err != nil {
			return nil, err
		}
		key := a.key
		if a.event == sqlast.TriggerInsert || !staged.syntheticPK {
			if key, err = staged.documentKey(a.doc, limits.MaxKeyBytes); err != nil {
				return nil, err
			}
		}
		if a.event == sqlast.TriggerUpdate && key != a.key {
			// A new primary key moves the row, as PostgreSQL's UPDATE does.
			staged.rows.remove(a.key)
			if plan != nil {
				plan.recordEdit(tbl.name, a.key, a.old, nil, true, true)
			}
		}
		if (a.event == sqlast.TriggerInsert || key != a.key) && staged.rows.get(key) != nil {
			return nil, c.duplicateKey(key)
		}
		var doc []byte
		if a.event == sqlast.TriggerInsert {
			key, doc = staged.rows.insert(key, a.doc)
		} else {
			key, doc = staged.rows.put(key, a.doc)
		}
		if plan != nil {
			live := tbl.rows.get(key)
			plan.recordEdit(tbl.name, key, live, doc, false, live != nil)
			if a.event == sqlast.TriggerUpdate {
				updates = append(updates, fkRowUpdate{oldDoc: a.old, newDoc: doc})
			}
		}
		fired = append(fired, mergeFired{doc: doc, old: a.old, event: a.event})
		if keep {
			images = append(images, doc)
		}
	}
	if len(staged.meta.Indexes) > 0 && len(actions) > 0 {
		if err := validateTempUniqueIndexOverDocs(staged, staged.meta.Indexes, &staged.rows); err != nil {
			return nil, err
		}
	}
	if plan != nil {
		for i := range deleted {
			if err := plan.propagateDelete(ctx, tbl.name, deleted[i].old, 0); err != nil {
				return nil, err
			}
		}
		if err := plan.stageMemoryRows(ctx, tbl, updates); err != nil {
			return nil, err
		}
		tbl.nextRowID = staged.nextRowID
	} else {
		c.temps.tables[tbl.name] = staged
	}
	if triggers.afterRows {
		for _, row := range fired {
			if err := triggers.fireRow(ctx, row.doc, row.old, row.event); err != nil {
				return nil, err
			}
		}
	}
	return images, nil
}

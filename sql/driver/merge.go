package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrMergeCardinality reports that a single MERGE command attempted to update
// or delete the same target row more than once (PostgreSQL SQLSTATE 21000).
var ErrMergeCardinality = errors.New("vibedb: MERGE command cannot affect row a second time")

func (c *conn) execMergeContext(
	ctx context.Context,
	m *sqlast.MergeStmt,
	args []any,
) (sqldriver.Result, error) {
	affected, _, _, err := c.runMergeInternal(ctx, m, args, false)
	if err != nil {
		return nil, err
	}
	return result{affected: affected}, nil
}

func prepareMergeReturningQuery(m *sqlast.MergeStmt) (*query.Statement, error) {
	if m == nil || m.Returning == nil {
		return nil, errors.New("vibedb: MERGE statement has no RETURNING clause")
	}
	fromClause := quoteSQLIdent(m.TargetTable)
	if m.TargetAlias != "" {
		fromClause += " AS " + quoteSQLIdent(m.TargetAlias)
	}
	return query.PrepareStatement(fmt.Sprintf("SELECT %s FROM %s", m.ReturningSQL, fromClause))
}

func (c *conn) queryMergeReturningCursor(
	ctx context.Context,
	m *sqlast.MergeStmt,
	args []any,
	fallbackCols []string,
) (query.Cursor, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return query.Cursor{}, err
	}
	_, cols, cellRows, err := c.runMergeInternal(ctx, m, args, true)
	if err != nil {
		return query.Cursor{}, err
	}
	if len(cols) == 0 {
		cols = fallbackCols
	}
	res := &query.Result{
		Columns:  make([]query.ResultColumn, len(cols)),
		RowCount: len(cellRows),
	}
	for ci, name := range cols {
		cells := make([]query.Cell, len(cellRows))
		for ri, row := range cellRows {
			if ci < len(row) {
				cells[ri] = row[ci]
			} else {
				cells[ri] = query.NullCell()
			}
		}
		res.Columns[ci] = query.ResultColumn{
			Header: name,
			Cells:  cells,
		}
	}
	return query.NewResultCursor(res)
}

func cloneMergeCell(cell query.Cell) (query.Cell, error) {
	if cell.IsNull() {
		return query.NullCell(), nil
	}
	raw := cell.AppendJSON(nil)
	return query.ParseJSONCell(raw)
}

type compiledMergeClause struct {
	condStmt *query.Statement
	projStmt *query.Statement
	nonDef   int
}

func (c *conn) runMergeInternal(
	ctx context.Context,
	m *sqlast.MergeStmt,
	args []any,
	wantReturning bool,
) (int64, []string, [][]query.Cell, error) {
	if m == nil {
		return 0, nil, nil, errors.New("vibedb: MERGE statement is nil")
	}
	// Outer MERGE execution has already enforced RBAC (target INSERT/UPDATE/DELETE
	// per WHEN clause + SELECT on source). Suspend activeRole for internal
	// target/source scan and row-mutation sub-statements executed on c.
	savedRole := c.activeRole
	c.activeRole = ""
	defer func() { c.activeRole = savedRole }()
	// Copy args because nested QueryContext/ExecContext calls on c reuse and
	// clear c.args.
	if len(args) > 0 {
		argsCopy := make([]any, len(args))
		copy(argsCopy, args)
		args = argsCopy
	}

	// MERGE has its own projection. It still exposes one whole target
	// document for a bare star. Its internal INSERT/UPDATE/DELETE must
	// request that document explicitly so row widths match the prepared
	// result even when the target has declared columns.
	returningSQL := m.ReturningSQL
	if wantReturning && m.Returning != nil && len(m.Returning.Columns) == 1 {
		col := &m.Returning.Columns[0]
		if col.Path != nil && len(col.Path.Segments) == 0 && col.Alias == "" {
			returningSQL = `"$doc" AS "*"`
		}
	}
	targetAlias := m.TargetAlias
	if targetAlias == "" {
		targetAlias = m.TargetTable
	}
	sourceAlias := m.SourceAlias
	if sourceAlias == "" {
		sourceAlias = m.SourceTable
	}
	if targetAlias == sourceAlias {
		return 0, nil, nil, fmt.Errorf("vibedb: MERGE target and source cannot share the same name or alias %q", targetAlias)
	}

	targetTbl, limits, srcIsTable, err := c.resolveMergeRelations(m)
	if err != nil {
		return 0, nil, nil, err
	}
	targetMeta := targetTbl.meta

	// Validate MERGE UPDATE clauses upfront against target table metadata.
	for i := range m.Clauses {
		cl := &m.Clauses[i]
		if cl.Action == sqlast.MergeActionUpdate {
			for j := range cl.Assignments {
				a := &cl.Assignments[j]
				if targetMeta.Schema != nil && !declaredTopLevelColumn(targetMeta, a.Column) {
					return 0, nil, nil, &query.RelationColumnError{
						Relation: m.TargetTable,
						Column:   a.Column,
						Pos:      a.Pos,
					}
				}
				if isGeneratedColumn(targetMeta, a.Column) && !a.IsDefault {
					return 0, nil, nil, fmt.Errorf(
						"%w: column %q can only be updated to DEFAULT",
						ErrGeneratedColumnWrite, a.Column,
					)
				}
			}
		}
	}

	// Guarantee atomic execution via an internal transaction (autocommit) or
	// an internal savepoint (when already inside a user transaction).
	startedTx := false
	var internalTx sqldriver.Tx
	const internalSP = "__vibedb_merge_internal_sp"
	if !c.inActiveTx() {
		var txErr error
		internalTx, txErr = c.BeginTx(ctx, sqldriver.TxOptions{})
		if txErr != nil {
			return 0, nil, nil, txErr
		}
		startedTx = true
	} else {
		if err := c.execSavepointTree(&sqlast.Statement{
			Kind:      sqlast.KindSavepoint,
			Savepoint: &sqlast.SavepointStmt{Name: internalSP},
		}); err != nil {
			return 0, nil, nil, err
		}
	}

	rollbackMerge := func() {
		if startedTx {
			_ = internalTx.Rollback()
		} else {
			_ = c.execSavepointTree(&sqlast.Statement{
				Kind:                sqlast.KindRollbackToSavepoint,
				RollbackToSavepoint: &sqlast.SavepointStmt{Name: internalSP},
			})
			_ = c.execSavepointTree(&sqlast.Statement{
				Kind:             sqlast.KindReleaseSavepoint,
				ReleaseSavepoint: &sqlast.SavepointStmt{Name: internalSP},
			})
		}
	}

	// MERGE is one statement. As in PostgreSQL its BEFORE statement triggers
	// fire before the source is read, once for each action type a WHEN
	// clause names, in INSERT, UPDATE, DELETE order; the row actions below
	// fire none of their own.
	statementTriggers, err := mergeStatementTriggers(&stmt{conn: c}, targetMeta, m)
	if err != nil {
		rollbackMerge()
		return 0, nil, nil, err
	}
	for i := range statementTriggers {
		if err := statementTriggers[i].fireBefore(ctx); err != nil {
			rollbackMerge()
			return 0, nil, nil, err
		}
	}

	// 1. Materialize source rows before mutating target.
	srcArgs := sliceMergeArgs(args, m.SourceParamBase, m.SourceParamCount)
	sourceDocs, err := c.materializeMergeSource(ctx, m, srcIsTable, srcArgs)
	if err != nil {
		rollbackMerge()
		return 0, nil, nil, err
	}

	// 2. Materialize target snapshot as of the start of MERGE (seeing tx overlay).
	targetDocs, err := c.materializeTableDocs(ctx, m.TargetTable)
	if err != nil {
		rollbackMerge()
		return 0, nil, nil, err
	}

	// Build in-memory store.Database for ON join_cond matching.
	var memDB store.Database
	targetCol, err := memDB.CreateTable(targetAlias, store.Options{})
	if err != nil {
		rollbackMerge()
		return 0, nil, nil, err
	}
	sourceCol, err := memDB.CreateTable(sourceAlias, store.Options{})
	if err != nil {
		rollbackMerge()
		return 0, nil, nil, err
	}
	for i, doc := range targetDocs {
		k := strconv.Itoa(i)
		if _, err := targetCol.Put(k, doc); err != nil {
			rollbackMerge()
			return 0, nil, nil, err
		}
	}

	// 3. Pre-compile ON predicate and WHEN clause conditions & projections.
	qTargetAlias := quoteSQLIdent(targetAlias)
	qSourceAlias := quoteSQLIdent(sourceAlias)

	onSQL := fmt.Sprintf(`SELECT %s.* FROM %s CROSS JOIN %s WHERE %s`, qTargetAlias, qTargetAlias, qSourceAlias, m.OnCondSQL)
	onStmt, err := query.PrepareStatement(onSQL)
	if err != nil {
		rollbackMerge()
		return 0, nil, nil, fmt.Errorf("vibedb: compile MERGE ON condition: %w", err)
	}
	defer onStmt.Release()

	compiled := make([]compiledMergeClause, len(m.Clauses))
	defer func() {
		for i := range compiled {
			if compiled[i].condStmt != nil {
				compiled[i].condStmt.Release()
			}
			if compiled[i].projStmt != nil {
				compiled[i].projStmt.Release()
			}
		}
	}()

	for i := range m.Clauses {
		cl := &m.Clauses[i]
		if cl.ConditionSQL != "" {
			var condSQL string
			if cl.Matched {
				condSQL = fmt.Sprintf("SELECT 1 FROM %s CROSS JOIN %s WHERE %s", qTargetAlias, qSourceAlias, cl.ConditionSQL)
			} else {
				condSQL = fmt.Sprintf("SELECT 1 FROM %s WHERE %s", qSourceAlias, cl.ConditionSQL)
			}
			st, cErr := query.PrepareStatement(condSQL)
			if cErr != nil {
				rollbackMerge()
				return 0, nil, nil, fmt.Errorf("vibedb: compile MERGE WHEN condition: %w", cErr)
			}
			compiled[i].condStmt = st
		}

		switch cl.Action {
		case sqlast.MergeActionUpdate:
			var sb strings.Builder
			sb.WriteString("SELECT ")
			nonDef := 0
			for j := range cl.Assignments {
				if cl.Assignments[j].IsDefault {
					continue
				}
				if nonDef > 0 {
					sb.WriteString(", ")
				}
				sb.WriteByte('(')
				sb.WriteString(cl.Assignments[j].ExprSQL)
				sb.WriteByte(')')
				nonDef++
			}
			compiled[i].nonDef = nonDef
			if nonDef > 0 {
				sb.WriteString(" FROM ")
				sb.WriteString(qTargetAlias)
				sb.WriteString(" CROSS JOIN ")
				sb.WriteString(qSourceAlias)
				st, pErr := query.PrepareStatement(sb.String())
				if pErr != nil {
					rollbackMerge()
					return 0, nil, nil, fmt.Errorf("vibedb: compile MERGE UPDATE expressions: %w", pErr)
				}
				compiled[i].projStmt = st
			}

		case sqlast.MergeActionInsert:
			if !cl.DefaultValues {
				var sb strings.Builder
				sb.WriteString("SELECT ")
				nonDef := 0
				for j := range cl.ValueSQLs {
					if cl.ValueIsDefault[j] {
						continue
					}
					if nonDef > 0 {
						sb.WriteString(", ")
					}
					sb.WriteByte('(')
					sb.WriteString(cl.ValueSQLs[j])
					sb.WriteByte(')')
					nonDef++
				}
				compiled[i].nonDef = nonDef
				if nonDef > 0 {
					sb.WriteString(" FROM ")
					sb.WriteString(qSourceAlias)
					st, pErr := query.PrepareStatement(sb.String())
					if pErr != nil {
						rollbackMerge()
						return 0, nil, nil, fmt.Errorf("vibedb: compile MERGE INSERT expressions: %w", pErr)
					}
					compiled[i].projStmt = st
				}
			}
		}
	}

	// Resolve primary key column names for target table.
	pkCols := mergeTargetPKColumns(targetMeta)
	qTargetTable := quoteSQLIdent(m.TargetTable)

	var exec query.Exec
	exec.Options.Sequences = &c.seqSession
	exec.Options.Clock = c.sqlClock()
	defer exec.Release()

	affectedTargetKeys := make(map[string]struct{})
	var affected int64
	var retCols []string
	var retRows [][]query.Cell

	// 4. Process each source row.
	for _, srcDoc := range sourceDocs {
		if err := contextCheckpoint(ctx); err != nil {
			rollbackMerge()
			return 0, nil, nil, err
		}
		if _, err := sourceCol.Put("0", srcDoc); err != nil {
			rollbackMerge()
			return 0, nil, nil, err
		}
		snap := memDB.Snapshot()
		onSrc := query.FromDatabase(snap, targetAlias)
		onArgs := sliceMergeArgs(args, m.OnParamBase, m.OnParamCount)
		cur, err := onStmt.RunInto(&exec, onSrc, onArgs)
		if err != nil {
			rollbackMerge()
			return 0, nil, nil, err
		}
		var matchedDocs [][]byte
		for cur.Next() {
			cell := cur.Cell(0)
			raw := cell.JSON()
			cp := make([]byte, len(raw))
			copy(cp, raw)
			matchedDocs = append(matchedDocs, cp)
		}

		if len(matchedDocs) > 0 {
			for _, targetDoc := range matchedDocs {
				targetKey, keyErr := tableDocumentKey(targetTbl, targetDoc, limits.MaxKeyBytes)
				if keyErr != nil {
					rollbackMerge()
					return 0, nil, nil, keyErr
				}
				// Build 2-row pair DB for WHEN MATCHED condition & UPDATE expressions.
				var pairDB store.Database
				pTarget, _ := pairDB.CreateTable(targetAlias, store.Options{})
				pSource, _ := pairDB.CreateTable(sourceAlias, store.Options{})
				_, _ = pTarget.Put("0", targetDoc)
				_, _ = pSource.Put("0", srcDoc)
				pairSrc := query.FromDatabase(pairDB.Snapshot(), targetAlias)

				for ci := range m.Clauses {
					cl := &m.Clauses[ci]
					if !cl.Matched {
						continue
					}
					if compiled[ci].condStmt != nil {
						condArgs := sliceMergeArgs(args, cl.CondParamBase, cl.CondParamCount)
						ccur, cerr := compiled[ci].condStmt.RunInto(&exec, pairSrc, condArgs)
						if cerr != nil {
							rollbackMerge()
							return 0, nil, nil, cerr
						}
						if !ccur.Next() {
							continue
						}
					}
					// First matching WHEN MATCHED clause wins!
					switch cl.Action {
					case sqlast.MergeActionDoNothing:
						// No-op; does not affect row count or cardinality.
					case sqlast.MergeActionDelete:
						if _, dup := affectedTargetKeys[targetKey]; dup {
							rollbackMerge()
							return 0, nil, nil, ErrMergeCardinality
						}
						affectedTargetKeys[targetKey] = struct{}{}
						pkVals, pkErr := extractPKValuesFromDoc(targetDoc, pkCols)
						if pkErr != nil {
							rollbackMerge()
							return 0, nil, nil, pkErr
						}
						delSQL := buildMergeDeleteSQL(qTargetTable, m.TargetAlias, pkCols, wantReturning, returningSQL)
						cols, rows, execErr := c.execMergeSubStmt(ctx, delSQL, pkVals, wantReturning)
						if execErr != nil {
							rollbackMerge()
							return 0, nil, nil, execErr
						}
						if wantReturning {
							if len(retCols) == 0 {
								retCols = cols
							}
							retRows = append(retRows, rows...)
						}
						affected++
					case sqlast.MergeActionUpdate:
						if _, dup := affectedTargetKeys[targetKey]; dup {
							rollbackMerge()
							return 0, nil, nil, ErrMergeCardinality
						}
						affectedTargetKeys[targetKey] = struct{}{}
						var evalVals []any
						if compiled[ci].projStmt != nil {
							actArgs := sliceMergeArgs(args, cl.ActionParamBase, cl.ActionParamCount)
							pcur, perr := compiled[ci].projStmt.RunInto(&exec, pairSrc, actArgs)
							if perr != nil {
								rollbackMerge()
								return 0, nil, nil, perr
							}
							if !pcur.Next() {
								rollbackMerge()
								return 0, nil, nil, errors.New("vibedb: MERGE UPDATE projection returned no row")
							}
							evalVals = make([]any, compiled[ci].nonDef)
							for vi := 0; vi < compiled[ci].nonDef; vi++ {
								evalVals[vi] = mergeCellToGoArg(pcur.Cell(vi), limits.MaxDocumentBytes)
							}
						}
						pkVals, pkErr := extractPKValuesFromDoc(targetDoc, pkCols)
						if pkErr != nil {
							rollbackMerge()
							return 0, nil, nil, pkErr
						}
						updSQL := buildMergeUpdateSQL(qTargetTable, m.TargetAlias, cl.Assignments, pkCols, wantReturning, returningSQL)
						subArgs := append(evalVals, pkVals...)
						cols, rows, execErr := c.execMergeSubStmt(ctx, updSQL, subArgs, wantReturning)
						if execErr != nil {
							rollbackMerge()
							return 0, nil, nil, execErr
						}
						if wantReturning {
							if len(retCols) == 0 {
								retCols = cols
							}
							retRows = append(retRows, rows...)
						}
						affected++
					}
					break
				}
			}
		} else {
			// WHEN NOT MATCHED
			var rawSrc query.ValidatedRawSource
			rawSrc.Bind(srcDoc)
			srcOnly := query.FromValidatedRaw(&rawSrc)

			for ci := range m.Clauses {
				cl := &m.Clauses[ci]
				if cl.Matched {
					continue
				}
				if compiled[ci].condStmt != nil {
					condArgs := sliceMergeArgs(args, cl.CondParamBase, cl.CondParamCount)
					ccur, cerr := compiled[ci].condStmt.RunInto(&exec, srcOnly, condArgs)
					if cerr != nil {
						rollbackMerge()
						return 0, nil, nil, cerr
					}
					if !ccur.Next() {
						continue
					}
				}
				// First matching WHEN NOT MATCHED clause wins!
				switch cl.Action {
				case sqlast.MergeActionDoNothing:
					// No-op; does not affect row count.
				case sqlast.MergeActionInsert:
					var insSQL string
					var evalVals []any
					if cl.DefaultValues {
						insSQL = "INSERT INTO " + qTargetTable
						if m.TargetAlias != "" {
							insSQL += " AS " + quoteSQLIdent(m.TargetAlias)
						}
						insSQL += " DEFAULT VALUES"
						if wantReturning {
							insSQL += " RETURNING " + returningSQL
						}
					} else {
						insertCols := cl.Columns
						if len(insertCols) == 0 {
							if targetMeta.Schema == nil || len(targetMeta.Schema.Fields) == 0 {
								rollbackMerge()
								return 0, nil, nil, errors.New("vibedb: MERGE INSERT without column list requires a declared table schema")
							}
							insertCols = make([]string, 0, len(targetMeta.Schema.Fields))
							for _, f := range targetMeta.Schema.Fields {
								name := strings.TrimPrefix(f.Path, "/")
								if name != "" && !strings.Contains(name, "/") {
									insertCols = append(insertCols, name)
								}
							}
							if len(insertCols) != len(cl.ValueSQLs) {
								rollbackMerge()
								return 0, nil, nil, fmt.Errorf("vibedb: MERGE INSERT has %d target columns but %d values", len(insertCols), len(cl.ValueSQLs))
							}
						}
						if compiled[ci].projStmt != nil {
							actArgs := sliceMergeArgs(args, cl.ActionParamBase, cl.ActionParamCount)
							pcur, perr := compiled[ci].projStmt.RunInto(&exec, srcOnly, actArgs)
							if perr != nil {
								rollbackMerge()
								return 0, nil, nil, perr
							}
							if !pcur.Next() {
								rollbackMerge()
								return 0, nil, nil, errors.New("vibedb: MERGE INSERT projection returned no row")
							}
							evalVals = make([]any, compiled[ci].nonDef)
							for vi := 0; vi < compiled[ci].nonDef; vi++ {
								evalVals[vi] = mergeCellToGoArg(pcur.Cell(vi), limits.MaxDocumentBytes)
							}
						}
						insSQL = buildMergeInsertSQL(qTargetTable, m.TargetAlias, insertCols, cl.ValueIsDefault, wantReturning, returningSQL)
					}
					cols, rows, execErr := c.execMergeSubStmt(ctx, insSQL, evalVals, wantReturning)
					if execErr != nil {
						rollbackMerge()
						return 0, nil, nil, execErr
					}
					if wantReturning {
						if len(retCols) == 0 {
							retCols = cols
						}
						retRows = append(retRows, rows...)
					}
					affected++
				}
				break
			}
		}
	}

	// AFTER statement triggers fire in the reverse order.
	for i := len(statementTriggers) - 1; i >= 0; i-- {
		if err := statementTriggers[i].fireAfter(ctx); err != nil {
			rollbackMerge()
			return 0, nil, nil, err
		}
	}

	// Commit internal transaction or release internal savepoint.
	if startedTx {
		if err := internalTx.Commit(); err != nil {
			return 0, nil, nil, err
		}
	} else if err := c.execSavepointTree(&sqlast.Statement{
		Kind:             sqlast.KindReleaseSavepoint,
		ReleaseSavepoint: &sqlast.SavepointStmt{Name: internalSP},
	}); err != nil {
		return 0, nil, nil, err
	}

	// If RETURNING was requested but 0 rows were affected, resolve column names
	// from a zero-row SELECT so Rows.Columns() is accurate.
	if wantReturning && len(retCols) == 0 {
		fromClause := qTargetTable
		if m.TargetAlias != "" {
			fromClause += " AS " + quoteSQLIdent(m.TargetAlias)
		}
		probeSQL := fmt.Sprintf("SELECT %s FROM %s WHERE FALSE", returningSQL, fromClause)
		if probeStmt, pErr := c.prepareContext(ctx, probeSQL); pErr == nil {
			if pr, qErr := probeStmt.QueryContext(ctx, nil); qErr == nil {
				retCols = append([]string(nil), pr.Columns()...)
				_ = pr.Close()
			}
			_ = probeStmt.Close()
		}
	}

	return affected, retCols, retRows, nil
}

// resolveMergeRelations finds MERGE's target in the session's temporary or
// memory tables first, as name resolution does, then in the file catalog.
// It reports the target, its write limits and whether the source names a
// table.
func (c *conn) resolveMergeRelations(m *sqlast.MergeStmt) (*table, durable.Options, bool, error) {
	if temp := c.lookupTempTable(m.TargetTable); temp != nil {
		if temp.materialization != nil {
			return nil, durable.Options{}, false, mergeIntoMaterializedView(m)
		}
		if temp.syntheticPK {
			return nil, durable.Options{}, false, fmt.Errorf("%w: MERGE target %q has no primary key", ErrInvalidTableDefinition, m.TargetTable)
		}
		return temp.asTableWrapper(), tempMutationLimits(), c.mergeSourceIsTable(m), nil
	}
	if c.memory != nil {
		if c.temps.views[m.TargetTable] != nil {
			return nil, durable.Options{}, false, mergeIntoView(m)
		}
		return nil, durable.Options{}, false, fmt.Errorf("%w: %q", ErrTableNotFound, m.TargetTable)
	}
	c.db.mu.RLock()
	targetTbl := c.db.tables[m.TargetTable]
	isView := c.db.catalog.Views[m.TargetTable] != nil
	c.db.mu.RUnlock()
	if isView {
		return nil, durable.Options{}, false, mergeIntoView(m)
	}
	if targetTbl == nil {
		return nil, durable.Options{}, false, fmt.Errorf("%w: %q", ErrTableNotFound, m.TargetTable)
	}
	if targetTbl.meta.isMaterializedView() {
		return nil, durable.Options{}, false, mergeIntoMaterializedView(m)
	}
	limits, err := durable.NormalizeOptions(durableOptions(targetTbl))
	if err != nil {
		return nil, durable.Options{}, false, err
	}
	return targetTbl, limits, c.mergeSourceIsTable(m), nil
}

func (c *conn) mergeSourceIsTable(m *sqlast.MergeStmt) bool {
	if m.SourceTable == "" {
		return false
	}
	if c.lookupTempTable(m.SourceTable) != nil {
		return true
	}
	if c.db == nil {
		return false
	}
	c.db.mu.RLock()
	defer c.db.mu.RUnlock()
	return c.db.tables[m.SourceTable] != nil
}

func mergeIntoView(m *sqlast.MergeStmt) error {
	return &wrongObjectTypeError{
		operation: "MERGE",
		name:      m.TargetTable,
		hint:      "merge into a base table instead; views are read-only",
		pos:       m.Pos,
	}
}

func mergeIntoMaterializedView(m *sqlast.MergeStmt) error {
	return &wrongObjectTypeError{
		operation: "MERGE",
		name:      m.TargetTable,
		actual:    "materialized view",
		expected:  "table",
		hint:      "materialized views are read-only; use REFRESH MATERIALIZED VIEW to update their contents",
		pos:       m.Pos,
	}
}

func (c *conn) materializeMergeSource(
	ctx context.Context,
	m *sqlast.MergeStmt,
	srcIsTable bool,
	args []any,
) ([][]byte, error) {
	if m.SourceTable != "" && srcIsTable {
		return c.materializeTableDocs(ctx, m.SourceTable)
	}
	var srcSQL string
	var namedArgs []sqldriver.NamedValue
	if m.SourceQuery != nil {
		srcSQL = m.SourceSQL
		if m.SourceQuery.Params > 0 && len(args) > 0 {
			n := m.SourceQuery.Params
			if n > len(args) {
				n = len(args)
			}
			namedArgs = make([]sqldriver.NamedValue, n)
			for i := 0; i < n; i++ {
				namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: args[i]}
			}
		}
	} else {
		srcSQL = "SELECT * FROM " + quoteSQLIdent(m.SourceTable)
	}
	subStmt, err := c.prepareContext(ctx, srcSQL)
	if err != nil {
		return nil, fmt.Errorf("vibedb: prepare MERGE USING source: %w", err)
	}
	defer subStmt.Close()
	r, err := subStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	cols := append([]string(nil), r.Columns()...)
	if len(m.SourceColumns) > 0 {
		if len(cols) != len(m.SourceColumns) {
			return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", len(cols), len(m.SourceColumns))
		}
		cols = m.SourceColumns
	}
	unwrapDoc := len(m.SourceColumns) == 0 && len(cols) == 1 && (cols[0] == "*" || cols[0] == sqlast.DocumentColumn)
	var docs [][]byte
	if vr, ok := r.(*rows); ok {
		for !vr.closed && vr.cursor.Next() {
			if unwrapDoc {
				cell := vr.cursor.Cell(0)
				if !cell.IsNull() {
					raw := cell.JSON()
					if len(raw) > 0 && raw[0] == '{' {
						cp := make([]byte, len(raw))
						copy(cp, raw)
						docs = append(docs, cp)
						continue
					}
				}
			}
			out := make([]byte, 0, 128)
			out = append(out, '{')
			for i, col := range cols {
				if i > 0 {
					out = append(out, ',')
				}
				out = appendJSONString(out, col)
				out = append(out, ':')
				cell := vr.cursor.Cell(i)
				if cell.IsNull() {
					out = append(out, "null"...)
				} else {
					out = append(out, cell.JSON()...)
				}
			}
			out = append(out, '}')
			docs = append(docs, out)
		}
		return docs, nil
	}
	for {
		row := make([]sqldriver.Value, len(cols))
		nErr := r.Next(row)
		if nErr == io.EOF {
			break
		}
		if nErr != nil {
			return nil, nErr
		}
		doc, encErr := encodeMergeSourceRowJSON(cols, row)
		if encErr != nil {
			return nil, encErr
		}
		docs = append(docs, doc)
	}
	return docs, nil
}

func (c *conn) materializeTableDocs(ctx context.Context, tableName string) ([][]byte, error) {
	subStmt, err := c.prepareContext(ctx, fmt.Sprintf(`SELECT "$doc" FROM %s`, quoteSQLIdent(tableName)))
	if err != nil {
		return nil, err
	}
	defer subStmt.Close()
	r, err := subStmt.QueryContext(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var docs [][]byte
	row := make([]sqldriver.Value, 1)
	for {
		nErr := r.Next(row)
		if nErr == io.EOF {
			break
		}
		if nErr != nil {
			return nil, nErr
		}
		switch v := row[0].(type) {
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			docs = append(docs, cp)
		case string:
			docs = append(docs, []byte(v))
		default:
			return nil, fmt.Errorf("vibedb: unexpected document cell type %T in %q", v, tableName)
		}
	}
	return docs, nil
}

// mergeStatementTriggers returns the statement trigger work of each action
// type MERGE's WHEN clauses name, in INSERT, UPDATE, DELETE order.
func mergeStatementTriggers(owner *stmt, meta *tableMeta, m *sqlast.MergeStmt) ([]dmlTriggers, error) {
	var named sqlast.TriggerEvent
	for i := range m.Clauses {
		switch m.Clauses[i].Action {
		case sqlast.MergeActionInsert:
			named |= sqlast.TriggerInsert
		case sqlast.MergeActionUpdate:
			named |= sqlast.TriggerUpdate
		case sqlast.MergeActionDelete:
			named |= sqlast.TriggerDelete
		}
	}
	var out []dmlTriggers
	for _, event := range [...]sqlast.TriggerEvent{sqlast.TriggerInsert, sqlast.TriggerUpdate, sqlast.TriggerDelete} {
		if named&event == 0 || !hasStatementTriggers(meta, event) {
			continue
		}
		for i := range meta.Triggers {
			if tr := &meta.Triggers[i]; tr.Transition && tr.matchesEvent(event) {
				return nil, sqlast.NewFeatureNotSupportedError("", -1,
					"MERGE into a table whose triggers reference transition tables is not supported")
			}
		}
		out = append(out, newDMLTriggers(owner, meta, event, false))
	}
	return out, nil
}

func (c *conn) execMergeSubStmt(
	ctx context.Context,
	sqlText string,
	args []any,
	wantReturning bool,
) ([]string, [][]query.Cell, error) {
	subStmt, err := c.prepareContext(ctx, sqlText)
	if err != nil {
		return nil, nil, err
	}
	defer subStmt.Close()
	subStmt.mergeAction = true
	namedArgs := make([]sqldriver.NamedValue, len(args))
	for i := range args {
		namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: args[i]}
	}
	if !wantReturning {
		_, err := subStmt.ExecContext(ctx, namedArgs)
		return nil, nil, err
	}
	r, err := subStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	rs, ok := r.(*rows)
	if !ok {
		return nil, nil, errors.New("vibedb: MERGE RETURNING sub-statement did not return a driver cursor")
	}
	cols := append([]string(nil), rs.Columns()...)
	var out [][]query.Cell
	for rs.cursor.Next() {
		row := make([]query.Cell, len(cols))
		for ci := range cols {
			cell, cellErr := cloneMergeCell(rs.cursor.Cell(ci))
			if cellErr != nil {
				return nil, nil, cellErr
			}
			row[ci] = cell
		}
		out = append(out, row)
	}
	return cols, out, nil
}

func mergeTargetPKColumns(meta *tableMeta) []string {
	if len(meta.PrimaryKeys) > 0 {
		out := make([]string, len(meta.PrimaryKeys))
		for i, p := range meta.PrimaryKeys {
			out[i] = strings.TrimPrefix(p, "/")
		}
		return out
	}
	return []string{strings.TrimPrefix(meta.PrimaryKey, "/")}
}

func extractPKValuesFromDoc(doc []byte, pkCols []string) ([]any, error) {
	idx, poolBuf, err := buildPooledJSONIndex(doc)
	if err != nil {
		return nil, err
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	vals := make([]any, len(pkCols))
	for i, col := range pkCols {
		node, ok := root.Get(col)
		if !ok {
			return nil, fmt.Errorf("vibedb: target row missing primary key column %q", col)
		}
		v, convErr := jsonNodeToGoArg(node)
		if convErr != nil {
			return nil, convErr
		}
		vals[i] = v
	}
	return vals, nil
}

func jsonNodeToGoArg(node vibejson.Node) (any, error) {
	switch node.Kind() {
	case jsondoc.Null:
		return nil, nil
	case jsondoc.Bool:
		b, ok := node.Bool()
		if !ok {
			return nil, errors.New("vibedb: invalid JSON boolean in primary key")
		}
		return b, nil
	case jsondoc.Number:
		if i, ok := node.Int64(); ok {
			return i, nil
		}
		f, ok := node.Float64()
		if !ok {
			return nil, errors.New("vibedb: invalid JSON number in primary key")
		}
		return f, nil
	case jsondoc.String:
		if raw, clean := node.StringBytes(); clean {
			return string(raw), nil
		}
		text, ok := node.AppendText(nil)
		if !ok {
			return nil, errors.New("vibedb: invalid JSON string in primary key")
		}
		return string(text), nil
	default:
		return string(node.Raw().Src), nil
	}
}

func mergeCellToGoArg(cell query.Cell, maxDocumentBytes int) any {
	if cell.IsNull() {
		return nil
	}
	switch cell.Kind() {
	case query.TypeBool:
		b, _ := cell.Bool()
		return b
	case query.TypeString:
		if s, ok := cell.Text(); ok {
			return s
		}
		return cell.String()
	case query.TypeNumber:
		raw := cell.JSON()
		if integer, ok := canonicalComputedInteger(raw, maxDocumentBytes); ok {
			if v, err := strconv.ParseInt(string(integer), 10, 64); err == nil {
				return v
			}
		}
		if v, err := strconv.ParseFloat(string(raw), 64); err == nil {
			return v
		}
		return string(raw)
	default:
		return string(cell.JSON())
	}
}

func encodeMergeSourceRowJSON(cols []string, row []sqldriver.Value) ([]byte, error) {
	out := make([]byte, 0, 128)
	out = append(out, '{')
	for i, col := range cols {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, col)
		out = append(out, ':')
		switch v := row[i].(type) {
		case nil:
			out = append(out, "null"...)
		case bool:
			if v {
				out = append(out, "true"...)
			} else {
				out = append(out, "false"...)
			}
		case int64:
			out = strconv.AppendInt(out, v, 10)
		case float64:
			out = strconv.AppendFloat(out, v, 'g', -1, 64)
		case query.Number:
			out = append(out, v...)
		case string:
			out = appendJSONString(out, v)
		case []byte:
			// If it is valid JSON object/array/scalar, embed raw; otherwise quote as string.
			if len(v) > 0 && (v[0] == '{' || v[0] == '[') {
				out = append(out, v...)
			} else {
				out = appendJSONString(out, string(v))
			}
		case time.Time:
			out = appendJSONString(out, v.UTC().Format(time.RFC3339Nano))
		default:
			out = appendJSONString(out, fmt.Sprint(v))
		}
	}
	out = append(out, '}')
	return out, nil
}

func sliceMergeArgs(args []any, base, count int) []any {
	if count <= 0 || base < 0 || base >= len(args) {
		return nil
	}
	end := base + count
	if end > len(args) {
		end = len(args)
	}
	return args[base:end]
}

func buildMergeDeleteSQL(qTargetTable, targetAlias string, pkCols []string, wantReturning bool, returningSQL string) string {
	var sb strings.Builder
	sb.WriteString("DELETE FROM ")
	sb.WriteString(qTargetTable)
	if targetAlias != "" {
		sb.WriteString(" AS ")
		sb.WriteString(quoteSQLIdent(targetAlias))
	}
	sb.WriteString(" WHERE ")
	for i, col := range pkCols {
		if i > 0 {
			sb.WriteString(" AND ")
		}
		sb.WriteString(quoteSQLIdent(col))
		sb.WriteString(" = ?")
	}
	if wantReturning {
		sb.WriteString(" RETURNING ")
		sb.WriteString(returningSQL)
	}
	return sb.String()
}

func buildMergeUpdateSQL(
	qTargetTable string,
	targetAlias string,
	assignments []sqlast.MergeAssignment,
	pkCols []string,
	wantReturning bool,
	returningSQL string,
) string {
	var sb strings.Builder
	sb.WriteString("UPDATE ")
	sb.WriteString(qTargetTable)
	if targetAlias != "" {
		sb.WriteString(" AS ")
		sb.WriteString(quoteSQLIdent(targetAlias))
	}
	sb.WriteString(" SET ")
	for i := range assignments {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(quoteSQLIdent(assignments[i].Column))
		if assignments[i].IsDefault {
			sb.WriteString(" = DEFAULT")
		} else {
			sb.WriteString(" = ?")
		}
	}
	sb.WriteString(" WHERE ")
	for i, col := range pkCols {
		if i > 0 {
			sb.WriteString(" AND ")
		}
		sb.WriteString(quoteSQLIdent(col))
		sb.WriteString(" = ?")
	}
	if wantReturning {
		sb.WriteString(" RETURNING ")
		sb.WriteString(returningSQL)
	}
	return sb.String()
}

func buildMergeInsertSQL(
	qTargetTable string,
	targetAlias string,
	cols []string,
	isDefault []bool,
	wantReturning bool,
	returningSQL string,
) string {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	sb.WriteString(qTargetTable)
	if targetAlias != "" {
		sb.WriteString(" AS ")
		sb.WriteString(quoteSQLIdent(targetAlias))
	}
	sb.WriteString(" (")
	for i, col := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(quoteSQLIdent(col))
	}
	sb.WriteString(") VALUES (")
	for i := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		if i < len(isDefault) && isDefault[i] {
			sb.WriteString("DEFAULT")
		} else {
			sb.WriteByte('?')
		}
	}
	sb.WriteByte(')')
	if wantReturning {
		sb.WriteString(" RETURNING ")
		sb.WriteString(returningSQL)
	}
	return sb.String()
}

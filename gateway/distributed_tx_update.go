package gateway

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibekit/bytemap"
)

var updateRowKey = []byte("row")

// distributedCandidateRow is a row a statement selected. Its stored key is
// the table's prefix and the primary key's ordered tuple, so stored keys of
// one table sort in primary-key order.
type distributedCandidateRow struct {
	groupID         uint64
	key             []byte
	pk              []byte
	doc             []byte
	returningValues []byte // comma-prefixed JSON values for joined ReturningSources
}

func captureReturningSources(cursor *query.Cursor, offset int, sources []sqlast.PathExpr) []byte {
	if len(sources) == 0 {
		return nil
	}
	var buf []byte
	for i := range sources {
		buf = append(buf, ',')
		buf = cursor.Cell(offset + i).AppendJSON(buf)
	}
	return buf
}

func formatReturningDocument(targetDoc, returningValues []byte) []byte {
	if len(returningValues) == 0 {
		return targetDoc
	}
	buf := make([]byte, 0, len(targetDoc)+len(returningValues)+2)
	buf = append(buf, '[')
	buf = append(buf, targetDoc...)
	buf = append(buf, returningValues...)
	return append(buf, ']')
}

func (s *DistributedTxSession) execUpdateRows(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
	aggregate *driver.TransitionAggregates,
) (driver.Result, [][]byte, error) {
	update := parsed.Update
	if update == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointers, pkCols, maxDocBytes := snap.tableMeta(table)

	if err := constraints.ValidateUpdateAssignments(update.Assignments); err != nil {
		return driver.Result{}, nil, err
	}
	globalIndexes, err := snap.compileTableGlobalIndexes(table)
	if err != nil {
		return driver.Result{}, nil, err
	}

	// Rows change in primary-key order when the order can be told: shards are
	// read side by side, so those rows wait in pending. Any other row is
	// staged as it is read. Foreign keys, AFTER ROW triggers and RETURNING
	// keep only what they need, and only when the table has them.
	var (
		affected      int64
		returningDocs [][]byte
		pairs         []parentUpdateDocs
		foreignKeys   = len(constraints.ForeignKeys()) != 0 || len(snap.referencingForeignKeys(table)) != 0
		rowActions    = constraints.HasRowActions()
		wantReturning = parsed.ReturnsRows()
		gidx          = globalIndexUpdates{table: table, programs: globalIndexes}
		pending       []distributedRowUpdate
		selected      = len(update.OrderBy) != 0 || update.Limit != nil
		ordered       = len(globalIndexes) > 0 || rowActions || wantReturning ||
			constraints.HasGenerated() || assignsColumn(update.Assignments, pkCols)
	)
	account := func(row distributedCandidateRow, newDoc []byte) {
		if foreignKeys || rowActions {
			pairs = append(pairs, parentUpdateDocs{oldDoc: bytes.Clone(row.doc), newDoc: newDoc})
		}
		if wantReturning {
			returningDocs = append(returningDocs, formatReturningDocument(newDoc, row.returningValues))
		}
		affected++
	}
	stage := func(row distributedCandidateRow, newDoc []byte) error {
		if err := s.putRow(ctx, constraints, row.groupID, row.key, newDoc); err != nil {
			return wrapDistributedTxError(err)
		}
		account(row, newDoc)
		return nil
	}

	// refused is the error of the first row that broke a rule. The rows before
	// it are written first, so a duplicate among them is reported instead.
	var refused error

	isJoinUpdate := update.Filter != nil && (len(update.Filter.From) > 1 || update.Filter.With != nil)
	if isJoinUpdate && len(update.Assignments) > 0 {
		pending, err = s.evalDistributedUpdateFromJoin(
			ctx, snap, table, pkPointers, maxDocBytes, update, text, args, constraints,
		)
		if err != nil {
			return driver.Result{}, nil, err
		}
		if !selected {
			slices.SortFunc(pending, func(a, b distributedRowUpdate) int { return bytes.Compare(a.row.key, b.row.key) })
		}
	} else {
		dml, prepErr := query.PrepareParsedDML(text, parsed)
		if prepErr != nil {
			return driver.Result{}, nil, prepErr
		}
		defer dml.Release()

		var exprExec *query.Exec
		if dml.HasUpdateExpressions() {
			exprExec = &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
			defer exprExec.Release()
		}

		apply := func(row distributedCandidateRow) error {
			var (
				doc    []byte
				docErr error
			)
			switch {
			case len(update.Assignments) == 0:
				doc, docErr = dml.Document(update.Doc, args)
			case exprExec != nil:
				doc, docErr = driver.MaterializePreparedUpdateAssignmentsWithDefaults(dml, exprExec, row.doc, args, maxDocBytes, constraints, sqlExprEnv(ctx, s.executor.clusterIDGen()))
			default:
				doc, docErr = driver.ApplyColumnAssignmentsWithDefaults(row.doc, update.Assignments, args, maxDocBytes, constraints, sqlExprEnv(ctx, s.executor.clusterIDGen()))
			}
			if docErr != nil {
				return docErr
			}
			if constraints.HasGenerated() || constraints.HasJSONColumns() {
				if doc, docErr = constraints.ApplyGenerated(doc, maxDocBytes); docErr != nil {
					return docErr
				}
			}
			newDoc, docErr := vibejson.AppendCanonicalize(nil, doc)
			if docErr != nil {
				return docErr
			}
			if rowActions {
				if newDoc, docErr = constraints.BeforeImages(newDoc, row.doc, sqlast.TriggerUpdate, maxDocBytes); docErr != nil {
					return docErr
				}
			}
			newOrderedKey, _, pkErr := extractDistributedPrimaryKey(newDoc, pkPointers)
			if pkErr != nil {
				return pkErr
			}
			if constraints.HasSchema() {
				if schemaErr := constraints.ValidateSchema(newDoc, maxDocBytes); schemaErr != nil {
					return schemaErr
				}
			}
			if constraints.HasChecks() {
				if chkErr := constraints.ValidateCheck(newDoc, sqlClockFrom(ctx)); chkErr != nil {
					return chkErr
				}
			}
			samePK := len(row.pk) == len(newOrderedKey)+1 && row.pk[0] == 0 && bytes.Equal(row.pk[1:], newOrderedKey)
			if !samePK {
				if len(update.Assignments) == 0 {
					// A whole-document replacement names no key column.
					return driver.ErrUpdatePrimaryKey
				}
			}
			if ordered || !samePK {
				if samePK {
					newOrderedKey = nil
				}
				if !ordered {
					// An assignment above the key's own path moved the row.
					row = row.clone()
				}
				pending = append(pending, distributedRowUpdate{row: row, newDoc: newDoc, newOrderedKey: newOrderedKey})
				return nil
			}
			return stage(row, newDoc)
		}

		if mutationNeedsSelect(dml, update.OrderBy, update.Limit) {
			matched, err := s.selectDistributedMutationCandidates(
				ctx, snap, table, pkPointers, text, update.Pos,
				update.Filter, update.OrderBy, update.Limit, update.ReturningSources, args,
			)
			if err != nil {
				return driver.Result{}, nil, err
			}
			refused = applyInKeyOrder(matched, selected, apply)
		} else {
			// The filter runs on its own prepared statement: a Filter
			// belongs to the DMLStatement that made it, and dml evaluates
			// the assignments while the filter is mid-pass.
			filterDML, prepErr := query.PrepareParsedDML(text, parsed)
			if prepErr != nil {
				return driver.Result{}, nil, prepErr
			}
			defer filterDML.Release()
			visit := apply
			var matched []distributedCandidateRow
			if ordered {
				visit = func(row distributedCandidateRow) error {
					matched = append(matched, row.clone())
					return nil
				}
			}
			if err := s.forEachDMLTarget(ctx, snap, table, pkPointers, pkCols, update.Filter, filterDML, args, visit); err != nil {
				return driver.Result{}, nil, err
			}
			refused = applyInKeyOrder(matched, false, apply)
		}
	}

	if err := s.stageRowUpdates(ctx, snap, table, constraints, pending, &gidx); err != nil {
		return driver.Result{}, nil, err
	}
	if refused != nil {
		return driver.Result{}, nil, refused
	}
	for i := range pending {
		account(pending[i].row, pending[i].newDoc)
	}
	if affected == 0 {
		return driver.Result{}, nil, nil
	}
	if foreignKeys {
		var written tableaccess.Changes
		for _, u := range pairs {
			written.Update(nil, u.oldDoc, nil, u.newDoc)
		}
		if err := s.enforceForeignKeys(ctx, snap, table, &written); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if rowActions {
		for _, u := range pairs {
			if err := s.observeAfterTriggerImages(ctx, snap, constraints, u.newDoc, u.oldDoc, sqlast.TriggerUpdate, aggregate); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

// assignsColumn reports whether an UPDATE sets one of columns.
func assignsColumn(assignments []sqlast.UpdateAssignment, columns []string) bool {
	return slices.ContainsFunc(assignments, func(a sqlast.UpdateAssignment) bool {
		return slices.Contains(columns, a.Column)
	})
}

// applyInKeyOrder calls apply for each row in primary-key order, or in the
// order given when the statement's own ORDER BY chose it.
func applyInKeyOrder(rows []distributedCandidateRow, given bool, apply func(distributedCandidateRow) error) error {
	if !given {
		slices.SortFunc(rows, func(a, b distributedCandidateRow) int { return bytes.Compare(a.key, b.key) })
	}
	for i := range rows {
		if err := apply(rows[i]); err != nil {
			return err
		}
	}
	return nil
}

// filterDistributedCandidates returns the candidates an UPDATE or DELETE
// selects. The candidates are the whole target table, held in memory because
// the transaction created or altered it.
func filterDistributedCandidates(
	dml *query.DMLStatement,
	candidates []distributedCandidateRow,
	args []any,
	clock query.Clock,
) ([]distributedCandidateRow, error) {
	if tree := dml.Tree(); tree.Update != nil && tree.Update.Limit != nil ||
		tree.Delete != nil && tree.Delete.Limit != nil {
		return nil, sqlast.NewFeatureNotSupportedError("", 0,
			"a write to a table created or altered in this transaction cannot have a LIMIT")
	}
	switch sel := dml.RowSelection(); sel {
	case query.SelectsEveryRow:
		return candidates, nil
	case query.SelectsByRowFilter:
	case query.SelectsByStatement:
		return selectDistributedCandidates(dml, candidates, args, clock)
	default:
		return nil, errUnfilteredMutation(sel)
	}
	var byPK bytemap.Table[uint32]
	if len(candidates) > 0 {
		byPK.Reserve(len(candidates))
	}
	for i := range candidates {
		byPK.Put(candidates[i].pk, uint32(i))
	}
	exec := &query.Exec{Options: query.ExecOptions{Clock: clock}}
	defer exec.Release()
	matched := make([]distributedCandidateRow, 0, len(candidates))
	f, err := dml.Filter(exec, args, func(key, _ []byte) error {
		if idx, ok := byPK.Get(key); ok {
			matched = append(matched, candidates[idx])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, c := range candidates {
		if err := f.Add(c.pk, c.doc); err != nil {
			return nil, err
		}
	}
	if err := f.Done(); err != nil {
		return nil, err
	}
	return matched, nil
}

// selectDistributedCandidates runs the statement's own SELECT over the
// candidates, for a WHERE that computes over the table's columns. One that
// reads another relation is refused: only the candidates are at hand.
func selectDistributedCandidates(
	dml *query.DMLStatement,
	candidates []distributedCandidateRow,
	args []any,
	clock query.Clock,
) ([]distributedCandidateRow, error) {
	var where *sqlast.SelectStmt
	switch tree := dml.Tree(); tree.Kind {
	case sqlast.KindUpdate:
		where = tree.Update.Filter
	case sqlast.KindDelete:
		where = tree.Delete.Filter
	}
	if where == nil || len(where.From) != 1 || where.With != nil || dmlExprHasSubquery(where.Where) {
		return nil, sqlast.NewFeatureNotSupportedError("", 0,
			"a write to a table created or altered in this transaction cannot read another relation in its WHERE")
	}
	// Each candidate is tested alone, so a match needs no key to find its row.
	rows := dml.JoinFilter()
	var db store.Database
	col, err := db.CreateTable(rows.Table(), store.Options{})
	if err != nil {
		return nil, err
	}
	exec := &query.Exec{Options: query.ExecOptions{Clock: clock}}
	defer exec.Release()
	matched := make([]distributedCandidateRow, 0, len(candidates))
	for i := range candidates {
		if _, err := col.Put(updateRowKey, candidates[i].doc); err != nil {
			return nil, err
		}
		cursor, err := rows.RunInto(exec, query.FromDatabase(db.Snapshot(), rows.Table()), args)
		if err != nil {
			return nil, err
		}
		if cursor.Next() {
			matched = append(matched, candidates[i])
		}
	}
	return matched, nil
}

// distributedRowUpdate is one row an UPDATE changes. newOrderedKey is set
// when the row's primary key changes, which moves it, possibly to another
// shard.
type distributedRowUpdate struct {
	row           distributedCandidateRow
	newDoc        []byte
	newOrderedKey []byte
	newGroupID    uint64
	newKey        []byte
}

// stageRowUpdates stages updates in order. Like PostgreSQL's immediate
// checks, each row gives up its key and its unique values and then needs its
// new ones to be free at that moment. Whether a moved row's new key exists is
// read once per destination group before any row; the statement's own moves
// are tracked here.
func (s *DistributedTxSession) stageRowUpdates(
	ctx context.Context,
	snap *Snapshot,
	table string,
	constraints *driver.ClusterTableConstraints,
	updates []distributedRowUpdate,
	gidx *globalIndexUpdates,
) error {
	return s.batchReadAndStageUpdates(ctx, snap, table, constraints, updates, gidx.programs)
}

// mutationNeedsSelect reports whether an UPDATE or DELETE chooses its rows by
// running a SELECT over its WHERE rather than by filtering a table scan.
func mutationNeedsSelect(dml *query.DMLStatement, orderBy []sqlast.OrderTerm, limit *sqlast.Operand) bool {
	return len(orderBy) != 0 || limit != nil || dml.RowSelection() == query.SelectsByStatement
}

func (s *DistributedTxSession) buildMutationTargetSelect(
	table string,
	pos int,
	filter *sqlast.SelectStmt,
	orderBy []sqlast.OrderTerm,
	limit *sqlast.Operand,
	assignments []sqlast.UpdateAssignment,
	returningSources []sqlast.PathExpr,
	paramCount int,
) sqlast.SelectStmt {
	var proj sqlast.SelectStmt
	if filter != nil {
		proj = *filter
	} else {
		proj.From = []sqlast.TableRef{{
			Kind:  sqlast.RelationTable,
			Name:  table,
			Alias: table,
			Pos:   pos,
		}}
	}
	cols := make([]sqlast.ResultColumn, 0, 1+len(assignments)+len(returningSources))
	cols = append(cols, sqlast.ResultColumn{
		Path: &sqlast.PathExpr{Source: 0, Pos: pos},
		Pos:  pos,
	})
	for i := range assignments {
		a := &assignments[i]
		switch {
		case a.Expr != nil:
			cols = append(cols, sqlast.ResultColumn{Scalar: a.Expr, Pos: a.Pos})
		case a.Value.Kind == sqlast.OperandNull || a.Value.Kind == sqlast.OperandDefault:
			cols = append(cols, sqlast.ResultColumn{
				Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarNull, Pos: a.Pos},
				Pos:    a.Pos,
			})
		default:
			cols = append(cols, sqlast.ResultColumn{
				Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: a.Value, Pos: a.Pos},
				Pos:    a.Pos,
			})
		}
	}
	for i := range returningSources {
		path := &returningSources[i]
		cols = append(cols, sqlast.ResultColumn{Path: path, Pos: path.Pos})
	}
	proj.Columns = cols
	proj.OrderBy = orderBy
	proj.Limit = limit
	proj.ParamBase = 0
	proj.Params = paramCount
	return proj
}

// selectDistributedMutationCandidates evaluates a general UPDATE or DELETE
// selector (supporting FROM/USING joins, WITH CTEs, subqueries in WHERE,
// ORDER BY, and LIMIT) against the transaction's live RYOW snapshot and returns
// deduplicated target rows in deterministic selection order.
func (s *DistributedTxSession) selectDistributedMutationCandidates(
	ctx context.Context,
	snap *Snapshot,
	table string,
	pkPointers []string,
	text string,
	pos int,
	filter *sqlast.SelectStmt,
	orderBy []sqlast.OrderTerm,
	limit *sqlast.Operand,
	returningSources []sqlast.PathExpr,
	args []any,
) ([]distributedCandidateRow, error) {
	proj := s.buildMutationTargetSelect(table, pos, filter, orderBy, limit, nil, returningSources, len(args))
	compiled, err := query.PrepareParsedStatement(text, &proj)
	if err != nil {
		return nil, err
	}
	defer compiled.Release()

	cursor, release, err := s.QueryPrepared(ctx, compiled, &proj, args, query.ExecOptions{Clock: sqlClockFrom(ctx)})
	if err != nil {
		return nil, err
	}
	defer func() {
		if release != nil {
			_ = release()
		}
	}()

	var seen bytemap.Table[uint32]
	var rows []distributedCandidateRow
	for cursor.Next() {
		rawDoc := cursor.Cell(0).Payload()
		orderedKey, pkKey, pkErr := extractDistributedPrimaryKey(rawDoc, pkPointers)
		if pkErr != nil {
			return nil, pkErr
		}
		if _, dup := seen.PutString(pkKey, 1); dup {
			continue
		}
		doc := bytes.Clone(rawDoc)
		retVals := captureReturningSources(&cursor, 1, returningSources)
		groupID, _, routeErr := snap.routeTableKey(table, orderedKey)
		if routeErr != nil {
			return nil, routeErr
		}
		distKey, _, keyErr := encodeTableDistributedKey(table, orderedKey)
		if keyErr != nil {
			return nil, keyErr
		}
		rows = append(rows, distributedCandidateRow{
			groupID:         groupID,
			key:             distKey,
			pk:              distKey[len(table)+1:],
			doc:             doc,
			returningValues: retVals,
		})
	}
	return rows, nil
}

// evalDistributedUpdateFromJoin evaluates UPDATE ... FROM (with joined source
// columns bound directly into SET expressions, optional CTEs, subqueries,
// ORDER BY, and LIMIT) against the transaction's RYOW snapshot and returns the
// deduplicated staged row updates.
func (s *DistributedTxSession) evalDistributedUpdateFromJoin(
	ctx context.Context,
	snap *Snapshot,
	table string,
	pkPointers []string,
	maxDocBytes int,
	update *sqlast.UpdateStmt,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
) ([]distributedRowUpdate, error) {
	proj := s.buildMutationTargetSelect(table, update.Pos, update.Filter, update.OrderBy, update.Limit, update.Assignments, update.ReturningSources, len(args))
	compiled, err := query.PrepareParsedStatement(text, &proj)
	if err != nil {
		return nil, err
	}
	defer compiled.Release()

	cursor, release, err := s.QueryPrepared(ctx, compiled, &proj, args, query.ExecOptions{Clock: sqlClockFrom(ctx)})
	if err != nil {
		return nil, err
	}
	defer func() {
		if release != nil {
			_ = release()
		}
	}()

	var seen bytemap.Table[uint32]
	patches := make([]interactiveJSONPatch, len(update.Assignments))
	var staged []distributedRowUpdate
	for cursor.Next() {
		rawDoc := cursor.Cell(0).Payload()
		orderedKey, pkKey, pkErr := extractDistributedPrimaryKey(rawDoc, pkPointers)
		if pkErr != nil {
			return nil, pkErr
		}
		if _, dup := seen.PutString(pkKey, 1); dup {
			continue
		}
		oldDoc := bytes.Clone(rawDoc)
		retVals := captureReturningSources(&cursor, 1+len(update.Assignments), update.ReturningSources)

		for i := range update.Assignments {
			a := &update.Assignments[i]
			var val []byte
			if a.Value.Kind == sqlast.OperandDefault {
				var defErr error
				val, defErr = resolveInteractiveDefaultJSON(a.Column, maxDocBytes, constraints, sqlExprEnv(ctx, s.executor.clusterIDGen()))
				if defErr != nil {
					return nil, defErr
				}
			} else {
				cell := cursor.Cell(1 + i)
				val = interactiveCellJSONBytes(cell, maxDocBytes)
				kind := (vibejson.RawValue{Src: val}).Kind()
				if a.Expr != nil && (kind == jsondoc.Object || kind == jsondoc.Array) &&
					a.Expr.Kind != sqlast.ScalarFunc && a.Expr.Kind != sqlast.ScalarCast {
					return nil, &query.ScalarTypeError{
						Pos:       a.Expr.Pos,
						Operation: "UPDATE SET",
						Left:      cell.Kind(),
						Right:     query.TypeAny,
					}
				}
			}
			patches[i] = interactiveJSONPatch{column: a.Column, value: val}
		}

		newDoc, patchErr := patchInteractiveJSONObject(oldDoc, patches, maxDocBytes)
		if patchErr != nil {
			return nil, patchErr
		}
		if constraints.HasGenerated() || constraints.HasJSONColumns() {
			newDoc, patchErr = constraints.ApplyGenerated(newDoc, maxDocBytes)
			if patchErr != nil {
				return nil, patchErr
			}
		}
		newDoc, patchErr = vibejson.AppendCanonicalize(nil, newDoc)
		if patchErr != nil {
			return nil, patchErr
		}
		if len(newDoc) > maxDocBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		if constraints.HasRowActions() {
			rewritten, err := constraints.BeforeImages(newDoc, oldDoc, sqlast.TriggerUpdate, maxDocBytes)
			if err != nil {
				return nil, err
			}
			newDoc = rewritten
		}
		newOrderedKey, newPK, newPKErr := extractDistributedPrimaryKey(newDoc, pkPointers)
		if newPKErr != nil {
			return nil, newPKErr
		}
		if newPK == pkKey {
			newOrderedKey = nil
		}
		if constraints.HasSchema() {
			if schemaErr := constraints.ValidateSchema(newDoc, maxDocBytes); schemaErr != nil {
				return nil, schemaErr
			}
		}
		if constraints.HasChecks() {
			if checkErr := constraints.ValidateCheck(newDoc, sqlClockFrom(ctx)); checkErr != nil {
				return nil, checkErr
			}
		}
		groupID, _, routeErr := snap.routeTableKey(table, orderedKey)
		if routeErr != nil {
			return nil, routeErr
		}
		distKey, _, keyErr := encodeTableDistributedKey(table, orderedKey)
		if keyErr != nil {
			return nil, keyErr
		}
		staged = append(staged, distributedRowUpdate{
			row: distributedCandidateRow{
				groupID:         groupID,
				key:             distKey,
				pk:              distKey[len(table)+1:],
				doc:             oldDoc,
				returningValues: retVals,
			},
			newDoc:        newDoc,
			newOrderedKey: newOrderedKey,
		})
	}
	return staged, nil
}

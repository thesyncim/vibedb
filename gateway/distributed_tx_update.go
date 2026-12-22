package gateway

import (
	"bytes"
	"context"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

type distributedCandidateRow struct {
	groupID uint64
	key     []byte
	pk      string
	doc     []byte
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
	pkPointers, pkCols, maxDocBytes := s.tableMeta(snap, table)

	if err := constraints.ValidateUpdateAssignments(update.Assignments); err != nil {
		return driver.Result{}, nil, err
	}
	globalIndexes, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return driver.Result{}, nil, err
	}

	// Rows are staged as they are read. Work that must see the whole
	// statement (global index claims, foreign keys, AFTER ROW triggers,
	// RETURNING) keeps only what it needs, and only when the table has it.
	var (
		affected          int64
		returningDocs     [][]byte
		updatedDocs       [][]byte
		pairs             []parentUpdateDocs
		hasOutgoingFKs    = len(constraints.ForeignKeys()) != 0
		hasReferencingFKs = len(snap.referencingForeignKeys(table)) != 0
		rowActions        = constraints.HasRowActions()
		wantReturning     = parsed.ReturnsRows()
		gidx              = globalIndexUpdates{table: table, programs: globalIndexes}
		moves             []distributedRowMove
	)
	account := func(row distributedCandidateRow, newDoc []byte) {
		if hasOutgoingFKs {
			updatedDocs = append(updatedDocs, newDoc)
		}
		if hasReferencingFKs || rowActions {
			pairs = append(pairs, parentUpdateDocs{oldDoc: bytes.Clone(row.doc), newDoc: newDoc})
		}
		if wantReturning {
			returningDocs = append(returningDocs, newDoc)
		}
		affected++
	}
	stage := func(row distributedCandidateRow, newDoc []byte) error {
		if len(globalIndexes) > 0 {
			if err := gidx.release(ctx, s, row.doc, newDoc); err != nil {
				return err
			}
		}
		if err := s.putRow(ctx, constraints, row.groupID, row.key, newDoc); err != nil {
			return wrapDistributedTxError(err)
		}
		account(row, newDoc)
		return nil
	}

	isJoinUpdate := update.Filter != nil && (len(update.Filter.From) > 1 || update.Filter.With != nil)
	if isJoinUpdate && len(update.Assignments) > 0 {
		stagedUpdates, err := s.evalDistributedUpdateFromJoin(
			ctx, snap, table, pkPointers, maxDocBytes, update, text, args, constraints,
		)
		if err != nil {
			return driver.Result{}, nil, err
		}
		for _, u := range stagedUpdates {
			if err := stage(u.row, u.newDoc); err != nil {
				return driver.Result{}, nil, err
			}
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
				doc, docErr = driver.MaterializePreparedUpdateAssignmentsWithDefaults(dml, exprExec, row.doc, args, maxDocBytes, constraints, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
			default:
				doc, docErr = driver.ApplyColumnAssignmentsWithDefaults(row.doc, update.Assignments, args, maxDocBytes, constraints, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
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
			newOrderedKey, newPK, pkErr := extractDistributedPrimaryKey(newDoc, pkPointers)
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
			if newPK != row.pk {
				if len(update.Assignments) == 0 {
					// A whole-document replacement names no key column.
					return driver.ErrUpdatePrimaryKey
				}
				// A primary-key change moves the row, possibly to another
				// shard. Moves are applied after the scan so the scan never
				// sees a row it already moved.
				// The scan lends row's buffers only for this call.
				row.doc, row.key, row.pk = bytes.Clone(row.doc), bytes.Clone(row.key), strings.Clone(row.pk)
				moves = append(moves, distributedRowMove{
					row: row, newDoc: newDoc, newOrderedKey: newOrderedKey,
				})
				return nil
			}
			return stage(row, newDoc)
		}

		if mutationNeedsSelect(dml, update.OrderBy, update.Limit) {
			matched, err := s.selectDistributedMutationCandidates(
				ctx, snap, table, pkPointers, text, update.Pos,
				update.Filter, update.OrderBy, update.Limit, args,
			)
			if err != nil {
				return driver.Result{}, nil, err
			}
			for _, row := range matched {
				if err := apply(row); err != nil {
					return driver.Result{}, nil, err
				}
			}
		} else {
			// The filter runs on its own prepared statement: a Filter
			// belongs to the DMLStatement that made it, and dml evaluates
			// the assignments while the filter is mid-pass.
			filterDML, prepErr := query.PrepareParsedDML(text, parsed)
			if prepErr != nil {
				return driver.Result{}, nil, prepErr
			}
			defer filterDML.Release()
			if err := s.forEachDMLTarget(ctx, snap, table, pkPointers, pkCols, update.Filter, filterDML, args, apply); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}

	if len(moves) > 0 {
		if err := s.applyRowMoves(ctx, snap, table, moves, len(globalIndexes) > 0, &gidx); err != nil {
			return driver.Result{}, nil, err
		}
		for i := range moves {
			account(moves[i].row, moves[i].newDoc)
		}
	}
	if affected == 0 {
		return driver.Result{}, nil, nil
	}
	if len(globalIndexes) > 0 {
		if err := gidx.claim(ctx, s); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if len(updatedDocs) > 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, updatedDocs); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if hasReferencingFKs && len(pairs) > 0 {
		if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, pairs, 0); err != nil {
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
	byPK := make(map[string]distributedCandidateRow, len(candidates))
	for _, c := range candidates {
		byPK[c.pk] = c
	}
	exec := &query.Exec{Options: query.ExecOptions{Clock: clock}}
	defer exec.Release()
	matched := make([]distributedCandidateRow, 0, len(candidates))
	f, err := dml.Filter(exec, args, func(key, _ []byte) error {
		if row, ok := byPK[string(key)]; ok {
			matched = append(matched, row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, c := range candidates {
		if err := f.Add([]byte(c.pk), c.doc); err != nil {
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
		if _, err := col.Put("row", candidates[i].doc); err != nil {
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

// distributedRowMove is an UPDATE whose new image has a different primary key.
type distributedRowMove struct {
	row           distributedCandidateRow
	newDoc        []byte
	newOrderedKey []byte
	newGroupID    uint64
	newKey        []byte
}

// applyRowMoves stages primary-key changes in scan order, like the local
// engine and PostgreSQL's immediate primary-key check: each move deletes its
// old key and claims its new one, and a new key that is still live at that
// point is a duplicate. Existence is read once per destination group before
// any move; the statement's own moves are tracked locally.
func (s *DistributedTxSession) applyRowMoves(
	ctx context.Context,
	snap *Snapshot,
	table string,
	moves []distributedRowMove,
	globalIndexes bool,
	gidx *globalIndexUpdates,
) error {
	byGroup := make(map[uint64][]int, 4)
	for i := range moves {
		mv := &moves[i]
		groupID, _, err := s.routeTableKey(snap, table, mv.newOrderedKey)
		if err != nil {
			return err
		}
		key, _, err := encodeTableDistributedKey(table, mv.newOrderedKey)
		if err != nil {
			return err
		}
		mv.newGroupID, mv.newKey = groupID, key
		byGroup[groupID] = append(byGroup[groupID], i)
	}
	existedBefore := make([]bool, len(moves))
	keys := make([][]byte, 0, len(moves))
	for groupID, idxs := range byGroup {
		keys = keys[:0]
		for _, i := range idxs {
			keys = append(keys, moves[i].newKey)
		}
		_, found, err := s.txn.ReadBatch(ctx, groupID, keys)
		if err != nil {
			return wrapDistributedTxError(err)
		}
		for j, i := range idxs {
			existedBefore[i] = found[j]
		}
	}
	rowID := func(groupID uint64, key []byte) string {
		return strconv.FormatUint(groupID, 16) + "\x00" + string(key)
	}
	live := make(map[string]bool, 2*len(moves))
	for i := range moves {
		mv := &moves[i]
		live[rowID(mv.row.groupID, mv.row.key)] = false
		newID := rowID(mv.newGroupID, mv.newKey)
		exists, tracked := live[newID]
		if !tracked {
			exists = existedBefore[i]
		}
		if exists {
			return driver.ErrDuplicatePrimaryKey
		}
		live[newID] = true
		if globalIndexes {
			if err := gidx.release(ctx, s, mv.row.doc, mv.newDoc); err != nil {
				return err
			}
		}
		if err := s.txn.Delete(ctx, mv.row.groupID, mv.row.key); err != nil {
			return wrapDistributedTxError(err)
		}
		if err := s.putRow(ctx, snap.declaredTableConstraints(table), mv.newGroupID, mv.newKey, mv.newDoc); err != nil {
			return wrapDistributedTxError(err)
		}
	}
	return nil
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
	cols := make([]sqlast.ResultColumn, 0, 1+len(assignments))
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
	args []any,
) ([]distributedCandidateRow, error) {
	proj := s.buildMutationTargetSelect(table, pos, filter, orderBy, limit, nil, len(args))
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

	seen := make(map[string]struct{})
	var rows []distributedCandidateRow
	for cursor.Next() {
		doc := bytes.Clone(cursor.Cell(0).Payload())
		orderedKey, pkKey, pkErr := extractDistributedPrimaryKey(doc, pkPointers)
		if pkErr != nil {
			return nil, pkErr
		}
		if _, dup := seen[pkKey]; dup {
			continue
		}
		seen[pkKey] = struct{}{}
		groupID, _, routeErr := s.routeTableKey(snap, table, orderedKey)
		if routeErr != nil {
			return nil, routeErr
		}
		distKey, _, keyErr := encodeTableDistributedKey(table, orderedKey)
		if keyErr != nil {
			return nil, keyErr
		}
		rows = append(rows, distributedCandidateRow{
			groupID: groupID,
			key:     distKey,
			pk:      pkKey,
			doc:     doc,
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
) ([]stagedRowUpdate, error) {
	proj := s.buildMutationTargetSelect(table, update.Pos, update.Filter, update.OrderBy, update.Limit, update.Assignments, len(args))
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

	seen := make(map[string]struct{})
	patches := make([]interactiveJSONPatch, len(update.Assignments))
	var staged []stagedRowUpdate
	for cursor.Next() {
		oldDoc := bytes.Clone(cursor.Cell(0).Payload())
		orderedKey, pkKey, pkErr := extractDistributedPrimaryKey(oldDoc, pkPointers)
		if pkErr != nil {
			return nil, pkErr
		}
		if _, dup := seen[pkKey]; dup {
			continue
		}
		seen[pkKey] = struct{}{}

		for i := range update.Assignments {
			a := &update.Assignments[i]
			var val []byte
			if a.Value.Kind == sqlast.OperandDefault {
				var defErr error
				val, defErr = resolveInteractiveDefaultJSON(a.Column, maxDocBytes, constraints, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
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
		_, newPK, newPKErr := extractDistributedPrimaryKey(newDoc, pkPointers)
		if newPKErr != nil {
			return nil, newPKErr
		}
		if newPK != pkKey {
			return nil, driver.ErrUpdatePrimaryKey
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
		groupID, _, routeErr := s.routeTableKey(snap, table, orderedKey)
		if routeErr != nil {
			return nil, routeErr
		}
		distKey, _, keyErr := encodeTableDistributedKey(table, orderedKey)
		if keyErr != nil {
			return nil, keyErr
		}
		staged = append(staged, stagedRowUpdate{
			row: distributedCandidateRow{
				groupID: groupID,
				key:     distKey,
				pk:      pkKey,
				doc:     oldDoc,
			},
			newDoc: newDoc,
		})
	}
	return staged, nil
}

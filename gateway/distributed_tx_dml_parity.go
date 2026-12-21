package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

type distributedConflictTargetKind uint8

const (
	distributedConflictTargetImplicit distributedConflictTargetKind = iota
	distributedConflictTargetPrimaryKey
	distributedConflictTargetUniqueIndex
)

type distributedConflictTarget struct {
	kind          distributedConflictTargetKind
	uniqueProgram GlobalIndexProgram
}

func resolveDistributedConflictTarget(
	table string,
	pkPointers []string,
	insert *sqlast.InsertStmt,
	programs []GlobalIndexProgram,
) (distributedConflictTarget, error) {
	if insert == nil || !insert.HasConflictAction() {
		return distributedConflictTarget{}, nil
	}
	targets := insert.ConflictTargets
	if len(targets) == 0 && insert.ConflictTarget != nil {
		targets = []*sqlast.PathExpr{insert.ConflictTarget}
	}
	if len(targets) == 0 {
		return distributedConflictTarget{kind: distributedConflictTargetImplicit}, nil
	}
	targetPtrs := make([]string, len(targets))
	for i, path := range targets {
		if path == nil {
			return distributedConflictTarget{}, sqlStateError{
				code: "42P10",
				msg:  fmt.Sprintf("invalid ON CONFLICT target on table %q", table),
			}
		}
		targetPtrs[i] = string(path.AppendPointer(nil))
	}
	if len(targetPtrs) == len(pkPointers) && matchPointerSets(pkPointers, targetPtrs) {
		return distributedConflictTarget{kind: distributedConflictTargetPrimaryKey}, nil
	}
	for i := range programs {
		prog := programs[i]
		if prog.metadata.Flags&IndexUnique == 0 || int(prog.metadata.PathCount) != len(targetPtrs) {
			continue
		}
		if matchPointerSets(prog.metadata.Paths[:prog.metadata.PathCount], targetPtrs) {
			return distributedConflictTarget{
				kind:          distributedConflictTargetUniqueIndex,
				uniqueProgram: prog,
			}, nil
		}
	}
	return distributedConflictTarget{}, sqlStateError{
		code: "42P10",
		msg:  fmt.Sprintf("there is no unique or exclusion constraint matching the ON CONFLICT specification on table %q", table),
	}
}

func matchPointerSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range a {
		found := false
		for _, y := range b {
			if x == y {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// materializeInteractiveInsertSelectDocs evaluates INSERT ... SELECT inside an
// active DistributedTxSession (observing uncommitted RYOW writes at the
// transaction's HLC ReadCut) and returns canonicalized, default-applied,
// CHECK-validated candidate documents.
func (s *DistributedTxSession) materializeInteractiveInsertSelectDocs(
	ctx context.Context,
	dml *query.DMLStatement,
	insert *sqlast.InsertStmt,
	args []any,
	maxDocBytes int,
	constraints *driver.ClusterTableConstraints,
) ([][]byte, error) {
	sourceStmt := dml.InsertSource()
	if sourceStmt == nil || insert == nil || insert.Source == nil {
		return nil, ErrPlanParameters
	}
	sourceArgs := args
	if insert.Source.Params < len(sourceArgs) {
		sourceArgs = args[:insert.Source.Params]
	}
	cursor, release, err := s.QueryPrepared(ctx, sourceStmt, insert.Source, sourceArgs, query.ExecOptions{Clock: sqlClockFrom(ctx)})
	if err != nil {
		return nil, err
	}
	defer func() {
		if release != nil {
			_ = release()
		}
	}()

	var colKeyJSON [][]byte
	if len(insert.Columns) > 0 {
		colKeyJSON = make([][]byte, len(insert.Columns))
		for i, col := range insert.Columns {
			if col == nil || len(col.Segments) != 1 || col.Segments[0].IsIndex || col.Segments[0].Key == "" {
				return nil, fmt.Errorf("gateway: INSERT column %d must be a top-level column", i)
			}
			colKeyJSON[i] = strconv.AppendQuote(nil, col.Segments[0].Key)
		}
	}

	var (
		docs      [][]byte
		rowDocBuf []byte
		rowNum    int
	)
	for cursor.Next() {
		var raw []byte
		if len(colKeyJSON) > 0 {
			rowDocBuf = append(rowDocBuf[:0], '{')
			for ci, keyBytes := range colKeyJSON {
				if ci > 0 {
					rowDocBuf = append(rowDocBuf, ',')
				}
				rowDocBuf = append(rowDocBuf, keyBytes...)
				rowDocBuf = append(rowDocBuf, ':')
				cell := cursor.Cell(ci)
				rowDocBuf = appendInteractiveCellJSON(rowDocBuf, cell, maxDocBytes)
				if len(rowDocBuf) > maxDocBytes {
					return nil, durable.ErrDocumentTooLarge
				}
			}
			rowDocBuf = append(rowDocBuf, '}')
			raw = bytes.Clone(rowDocBuf)
		} else {
			cell := cursor.Cell(0)
			if cell.Kind() != query.TypeJSON {
				return nil, &query.InsertSelectShapeError{
					Pos:     insert.SourcePos,
					Columns: 1,
					Type:    cell.Kind(),
					Row:     rowNum,
				}
			}
			raw = bytes.Clone(cell.Payload())
			if len(raw) > maxDocBytes {
				return nil, durable.ErrDocumentTooLarge
			}
		}
		if constraints.HasDefaults() {
			raw, err = constraints.ApplyDefaultsWithIdentity(raw, maxDocBytes, insert.Overriding, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
			if err != nil {
				return nil, err
			}
		} else if constraints.HasJSONColumns() {
			raw, err = constraints.CoerceJSONColumns(raw, maxDocBytes)
			if err != nil {
				return nil, err
			}
		}
		doc, err := vibejson.AppendCanonicalize(nil, raw)
		if err != nil {
			return nil, err
		}
		if len(doc) > maxDocBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		if constraints.HasRowActions() {
			rewritten, err := constraints.BeforeRow(doc, sqlast.TriggerInsert, maxDocBytes)
			if err != nil {
				return nil, err
			}
			doc = rewritten
		}
		if constraints.HasSchema() {
			if err := constraints.ValidateSchema(doc, maxDocBytes); err != nil {
				return nil, err
			}
		}
		if constraints.HasChecks() {
			if err := constraints.ValidateCheck(doc, sqlClockFrom(ctx)); err != nil {
				return nil, err
			}
		}
		docs = append(docs, doc)
		rowNum++
	}
	return docs, nil
}

// materializeInteractiveConflictUpdate evaluates an INSERT ... ON CONFLICT DO
// UPDATE action over (existingDoc, candidateDoc), including optional conflict
// WHERE filtering, EXCLUDED references, computed SET expressions, DEFAULT,
// GENERATED ALWAYS STORED columns, and CHECK constraints.
func materializeInteractiveConflictUpdate(
	dml *query.DMLStatement,
	exprExec *query.Exec,
	action *sqlast.InsertConflictUpdate,
	existingDoc []byte,
	candidateDoc []byte,
	args []any,
	maxDocBytes int,
	constraints *driver.ClusterTableConstraints,
	env driver.ExprEnv,
) (updatedDoc []byte, matched bool, err error) {
	if action == nil {
		return nil, false, errors.New("gateway: missing ON CONFLICT DO UPDATE action")
	}
	var evaluated *query.Cursor
	if dml != nil && dml.HasConflictUpdateExpressions() {
		cursor, evalErr := dml.EvaluateConflictUpdateExpressions(exprExec, existingDoc, candidateDoc, args, maxDocBytes)
		if evalErr != nil {
			return nil, false, evalErr
		}
		if exprExec.Result.RowCount == 0 {
			return existingDoc, false, nil
		}
		if dml.ConflictUpdateExpressionCount() != 0 {
			if !cursor.Next() {
				return nil, false, fmt.Errorf("gateway: ON CONFLICT expression returned no row: %w", query.ErrScalarResultShape)
			}
			evaluated = &cursor
		}
	}

	var doc []byte
	if action.WholeDocument() {
		doc = bytes.Clone(candidateDoc)
	} else {
		patches := make([]interactiveJSONPatch, len(action.Assignments))
		exprIdx := 0
		for i := range action.Assignments {
			a := &action.Assignments[i]
			var val []byte
			switch {
			case a.Expr != nil:
				if evaluated == nil {
					return nil, false, fmt.Errorf("gateway: ON CONFLICT assignment %q missing evaluated expression", a.Column)
				}
				cell := evaluated.Cell(exprIdx)
				exprIdx++
				val = interactiveCellJSONBytes(cell, maxDocBytes)
				kind := (vibejson.RawValue{Src: val}).Kind()
				if (kind == jsondoc.Object || kind == jsondoc.Array) &&
					a.Expr.Kind != sqlast.ScalarFunc && a.Expr.Kind != sqlast.ScalarCast {
					return nil, false, &query.ScalarTypeError{
						Pos:       a.Expr.Pos,
						Operation: "UPDATE SET",
						Left:      cell.Kind(),
						Right:     query.TypeAny,
					}
				}
			case a.Value.Kind == sqlast.OperandExcluded:
				var exErr error
				allowJSON := constraints.IsJSONColumn(a.Value.Text) || constraints.IsJSONColumn(a.Column)
				val, exErr = extractInteractiveExcludedScalar(candidateDoc, a.Value.Text, allowJSON)
				if exErr != nil {
					return nil, false, exErr
				}
			case a.Value.Kind == sqlast.OperandDefault:
				var defErr error
				val, defErr = resolveInteractiveDefaultJSON(a.Column, maxDocBytes, constraints, env)
				if defErr != nil {
					return nil, false, defErr
				}
			default:
				var encErr error
				val, encErr = resolveInteractiveDirectAssignmentJSON(*a, args, maxDocBytes, constraints, env.Clock)
				if encErr != nil {
					return nil, false, encErr
				}
			}
			patches[i] = interactiveJSONPatch{column: a.Column, value: val}
		}
		var patchErr error
		doc, patchErr = patchInteractiveJSONObject(existingDoc, patches, maxDocBytes)
		if patchErr != nil {
			return nil, false, patchErr
		}
	}

	if constraints.HasGenerated() || constraints.HasJSONColumns() {
		doc, err = constraints.ApplyGenerated(doc, maxDocBytes)
		if err != nil {
			return nil, false, err
		}
	}
	doc, err = vibejson.AppendCanonicalize(nil, doc)
	if err != nil {
		return nil, false, err
	}
	if len(doc) > maxDocBytes {
		return nil, false, durable.ErrDocumentTooLarge
	}
	if constraints.HasRowActions() {
		rewritten, err := constraints.BeforeImages(doc, existingDoc, sqlast.TriggerUpdate, maxDocBytes)
		if err != nil {
			return nil, false, err
		}
		doc = rewritten
	}
	if constraints.HasSchema() {
		if err := constraints.ValidateSchema(doc, maxDocBytes); err != nil {
			return nil, false, err
		}
	}
	if constraints.HasChecks() {
		if err := constraints.ValidateCheck(doc, env.Clock); err != nil {
			return nil, false, err
		}
	}
	return doc, true, nil
}

func updateNeedsSelectEvaluation(update *sqlast.UpdateStmt) bool {
	if update == nil {
		return false
	}
	if len(update.OrderBy) != 0 || update.Limit != nil {
		return true
	}
	if update.Filter == nil {
		return false
	}
	return len(update.Filter.From) > 1 || update.Filter.With != nil || dmlExprHasSubquery(update.Filter.Where)
}

func deleteNeedsSelectEvaluation(del *sqlast.DeleteStmt) bool {
	if del == nil {
		return false
	}
	if len(del.OrderBy) != 0 || del.Limit != nil {
		return true
	}
	if del.Filter == nil {
		return false
	}
	return len(del.Filter.From) > 1 || del.Filter.With != nil || dmlExprHasSubquery(del.Filter.Where)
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
		scalars, orderedKey, pkKey, pkErr := extractDistributedPrimaryTuple(doc, pkPointers)
		if pkErr != nil {
			return nil, pkErr
		}
		if _, dup := seen[pkKey]; dup {
			continue
		}
		seen[pkKey] = struct{}{}
		groupID, _, routeErr := s.routeTableTuple(snap, table, scalars)
		if routeErr != nil {
			return nil, routeErr
		}
		distKey, _, keyErr := encodeTableDistributedKey(table, scalars, orderedKey)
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
		scalars, orderedKey, pkKey, pkErr := extractDistributedPrimaryTuple(oldDoc, pkPointers)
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
		_, _, newPK, newPKErr := extractDistributedPrimaryTuple(newDoc, pkPointers)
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
		groupID, _, routeErr := s.routeTableTuple(snap, table, scalars)
		if routeErr != nil {
			return nil, routeErr
		}
		distKey, _, keyErr := encodeTableDistributedKey(table, scalars, orderedKey)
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

type interactiveJSONPatch struct {
	column string
	value  []byte
}

func patchInteractiveJSONObject(doc []byte, patches []interactiveJSONPatch, maxBytes int) ([]byte, error) {
	if len(patches) == 0 {
		return bytes.Clone(doc), nil
	}
	parsed, err := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("gateway: column UPDATE requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("gateway: column UPDATE requires an object document")
	}

	type patchEntry struct {
		keyJSON    []byte
		value      []byte
		lastMember int
	}
	entries := make([]patchEntry, len(patches))
	byColumn := make(map[string]int, len(patches))
	for i, p := range patches {
		entries[i] = patchEntry{
			keyJSON:    strconv.AppendQuote(nil, p.column),
			value:      p.value,
			lastMember: -1,
		}
		byColumn[p.column] = i
	}

	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for member := 0; ; member++ {
		key, _, hasNext := iter.Next()
		if !hasNext {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			keyText, _ = key.AppendText(keyText[:0])
			keyBytes = keyText
		}
		if idx, assigned := byColumn[string(keyBytes)]; assigned {
			entries[idx].lastMember = member
		}
	}

	replacementAt := make(map[int]int, len(entries))
	for i := range entries {
		if entries[i].lastMember >= 0 {
			replacementAt[entries[i].lastMember] = i
		}
	}

	out := make([]byte, 0, len(doc)+32)
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = key.AppendJSON(out)
		out = append(out, ':')
		if idx, replace := replacementAt[member]; replace {
			out = append(out, entries[idx].value...)
		} else {
			out = value.AppendJSON(out)
		}
		if len(out) > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		wrote++
	}
	for i := range entries {
		if entries[i].lastMember >= 0 {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, entries[i].keyJSON...)
		out = append(out, ':')
		out = append(out, entries[i].value...)
		if len(out) > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		wrote++
	}
	out = append(out, '}')
	if len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func extractInteractiveExcludedScalar(candidateDoc []byte, column string, allowJSON bool) ([]byte, error) {
	parsed, err := vibejson.ParseOptions(candidateDoc, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("gateway: EXCLUDED requires an object document: %w", err)
	}
	iter, ok := parsed.Node().ObjectIter()
	if !ok {
		return nil, errors.New("gateway: EXCLUDED requires an object document")
	}
	var (
		keyScratch [64]byte
		keyText    = keyScratch[:0]
		matchedVal []byte
		found      bool
	)
	for {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("gateway: decode EXCLUDED column name: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == column {
			matchedVal = value.Bytes()
			found = true
		}
	}
	if !found {
		return []byte("null"), nil
	}
	if !allowJSON {
		kind := (vibejson.RawValue{Src: matchedVal}).Kind()
		if kind == jsondoc.Object || kind == jsondoc.Array {
			return nil, fmt.Errorf("gateway: EXCLUDED column %q is not a scalar", column)
		}
	}
	return bytes.Clone(matchedVal), nil
}

func resolveInteractiveDefaultJSON(
	column string,
	maxBytes int,
	constraints *driver.ClusterTableConstraints,
	env driver.ExprEnv,
) ([]byte, error) {
	patched, err := driver.ApplyColumnAssignmentsWithDefaults(
		[]byte("{}"),
		[]sqlast.UpdateAssignment{{Column: column, Value: sqlast.Operand{Kind: sqlast.OperandDefault}}},
		nil, maxBytes, constraints, env,
	)
	if err != nil {
		return nil, err
	}
	return extractSingleObjectFieldRaw(patched, column)
}

func resolveInteractiveDirectAssignmentJSON(
	assignment sqlast.UpdateAssignment,
	args []any,
	maxBytes int,
	constraints *driver.ClusterTableConstraints,
	clock query.Clock,
) ([]byte, error) {
	patched, err := driver.ApplyColumnAssignmentsWithDefaults(
		[]byte("{}"),
		[]sqlast.UpdateAssignment{assignment},
		args, maxBytes, constraints, driver.ExprEnv{Clock: clock},
	)
	if err != nil {
		return nil, err
	}
	return extractSingleObjectFieldRaw(patched, assignment.Column)
}

func extractSingleObjectFieldRaw(doc []byte, column string) ([]byte, error) {
	raw, found, err := vibejson.GetRaw(doc, columnToJSONPointer(column))
	if err != nil {
		return nil, err
	}
	if !found {
		return []byte("null"), nil
	}
	return bytes.Clone(raw.Bytes()), nil
}

func appendInteractiveCellJSON(dst []byte, cell query.Cell, maxBytes int) []byte {
	if cell.IsNull() {
		return append(dst, "null"...)
	}
	raw := cell.JSON()
	if len(raw) == 0 {
		return append(dst, "null"...)
	}
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalInteractiveInteger(raw, maxBytes); ok {
			return append(dst, integer...)
		}
	}
	return append(dst, raw...)
}

func interactiveCellJSONBytes(cell query.Cell, maxBytes int) []byte {
	if cell.IsNull() {
		return []byte("null")
	}
	raw := cell.JSON()
	if len(raw) == 0 {
		return []byte("null")
	}
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalInteractiveInteger(raw, maxBytes); ok {
			return integer
		}
	}
	return bytes.Clone(raw)
}

// canonicalInteractiveInteger converts an exact JSON number whose mathematical
// value is integral into an exponent-free integer spelling (matching
// sql/driver's canonicalComputedInteger for INTEGER column compatibility).
func canonicalInteractiveInteger(value []byte, maxBytes int) ([]byte, bool) {
	if len(value) == 0 || maxBytes <= 0 {
		return nil, false
	}
	index := 0
	negative := false
	if value[index] == '-' {
		negative = true
		index++
		if index == len(value) {
			return nil, false
		}
	}
	integerStart := index
	for index < len(value) && value[index] >= '0' && value[index] <= '9' {
		index++
	}
	integerEnd := index
	if integerEnd == integerStart {
		return nil, false
	}
	fractionStart, fractionEnd := index, index
	if index < len(value) && value[index] == '.' {
		index++
		fractionStart = index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		fractionEnd = index
		if fractionEnd == fractionStart {
			return nil, false
		}
	}
	exponent := int64(0)
	if index < len(value) && (value[index] == 'e' || value[index] == 'E') {
		index++
		start := index
		if index < len(value) && (value[index] == '+' || value[index] == '-') {
			index++
		}
		digits := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if digits == index {
			return nil, false
		}
		parsed, err := strconv.ParseInt(string(value[start:index]), 10, 64)
		if err != nil {
			return nil, false
		}
		exponent = parsed
	}
	if index != len(value) {
		return nil, false
	}
	fractionDigits := fractionEnd - fractionStart
	if exponent < math.MinInt64+int64(fractionDigits) {
		return nil, false
	}
	scale := exponent - int64(fractionDigits)
	totalDigits := integerEnd - integerStart + fractionDigits
	digitAt := func(ordinal int) byte {
		integerDigits := integerEnd - integerStart
		if ordinal < integerDigits {
			return value[integerStart+ordinal]
		}
		return value[fractionStart+ordinal-integerDigits]
	}
	nonzero := false
	for ordinal := 0; ordinal < totalDigits; ordinal++ {
		if digitAt(ordinal) != '0' {
			nonzero = true
			break
		}
	}
	if !nonzero {
		return []byte{'0'}, true
	}
	outputDigits := totalDigits
	zeros := int64(0)
	if scale < 0 {
		if scale == math.MinInt64 {
			return nil, false
		}
		remove := -scale
		if remove >= int64(totalDigits) {
			return nil, false
		}
		outputDigits -= int(remove)
		for ordinal := outputDigits; ordinal < totalDigits; ordinal++ {
			if digitAt(ordinal) != '0' {
				return nil, false
			}
		}
	} else {
		zeros = scale
	}
	first := 0
	for first < outputDigits && digitAt(first) == '0' {
		first++
	}
	if first == outputDigits {
		return []byte{'0'}, true
	}
	width := int64(outputDigits-first) + zeros
	if negative {
		width++
	}
	if width <= 0 || width > int64(maxBytes) || width > int64(^uint(0)>>1) {
		return nil, false
	}
	integer := make([]byte, 0, int(width))
	if negative {
		integer = append(integer, '-')
	}
	for ordinal := first; ordinal < outputDigits; ordinal++ {
		integer = append(integer, digitAt(ordinal))
	}
	for ; zeros > 0; zeros-- {
		integer = append(integer, '0')
	}
	return integer, true
}

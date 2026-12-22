package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Borrow immutable profile fields from the pinned snapshot.
func distributedInsertMeta(snap *Snapshot, table string) ([]string, int) {
	pointers, limit := fallbackPrimaryPointers, defaultDistributedMaxDocBytes
	if entry, ok := snap.replicatedTableAtBytes(byteview.Bytes(table)); ok {
		if p, ok := snap.replicatedTableProfileAt(entry); ok {
			if len(p.PrimaryKeys) > 0 {
				pointers = p.PrimaryKeys
			}
			if p.MaxDocumentBytes > 0 {
				limit = int(p.MaxDocumentBytes)
			}
		}
	}
	return pointers, limit
}

func distributedRowHasRawJSON(row *sqlast.InsertRow, args []any) bool {
	for i := range row.Values {
		op := row.Values[i]
		if op.Kind == sqlast.OperandParam && op.Ordinal < len(args) {
			if rv, ok := args[op.Ordinal].(vibejson.RawValue); ok {
				if _, isNum := rv.NumberBytes(); !isNum {
					return true
				}
			}
		}
	}
	return false
}

func (s *DistributedTxSession) execInsertRows(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
	aggregate, onConflict *driver.TransitionAggregates,
	image *returningImage,
) (driver.Result, [][]byte, error) {
	insert := parsed.Insert
	if insert == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointers, maxDocBytes := distributedInsertMeta(snap, table)

	globalIndexes, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return driver.Result{}, nil, err
	}
	arbiter, err := resolveDistributedConflictTarget(table, pkPointers, insert, globalIndexes)
	if err != nil {
		return driver.Result{}, nil, err
	}

	var dml *query.DMLStatement
	if insert.Source != nil || len(insert.Columns) == 0 || insert.OnConflictUpdate != nil {
		dml, err = query.PrepareParsedDML(text, parsed)
		if err != nil {
			return driver.Result{}, nil, err
		}
		defer dml.Release()
	}
	if insert.OnConflictUpdate != nil {
		if err := constraints.ValidateUpdateAssignments(insert.OnConflictUpdate.Assignments); err != nil {
			return driver.Result{}, nil, err
		}
		if err := dml.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return driver.Result{}, nil, err
		}
	}

	env := sqlExprEnv(ctx, s.executor.clusterIDGen())
	var docs [][]byte
	plain := !insert.HasConflictAction()
	scratch := insertBuffers.Get().(*distributedInsertBuffer)
	defer scratch.release()
	rows := constraints.InsertRows(len(insert.Rows), insert.Overriding, env, maxDocBytes, &scratch.tape)
	// refused is the first row that broke NOT NULL or CHECK. Rows before it
	// still look for duplicate keys, which are reported first.
	var refused error
	var earlier [][]byte
	if s.triggerDepth == 0 { // a trigger's INSERT has rows of its own
		earlier = keptInsertRowsFrom(ctx).rows(snap, table)
	}
	switch {
	case earlier != nil:
		docs = make([][]byte, 0, len(earlier))
		for _, doc := range earlier {
			if doc, err = rows.Restore(doc); err != nil {
				if !plain || !rows.Refused() {
					return driver.Result{}, nil, err
				}
				refused = err
				break
			}
			docs = append(docs, doc)
		}
	case insert.Source != nil:
		docs, err = s.materializeInteractiveInsertSelectDocs(ctx, dml, insert, args, maxDocBytes, constraints)
		if err != nil {
			return driver.Result{}, nil, err
		}
	case len(insert.Columns) != 0:
		var layout query.InsertFlatLayout
		fields := &layout
		if plain && len(insert.Columns) <= 128 {
			fields = &scratch.layout
		}
		// RETURNING hands the documents to the caller, past this statement.
		// A single returned row lives in the caller's own image instead.
		imaged := image != nil && parsed.ReturnsRows() && len(insert.Rows) == 1
		pooled := plain && (imaged || !parsed.ReturnsRows())
		var docArena []byte
		if pooled {
			docs, docArena = scratch.docs[:0], scratch.doc[:0]
		} else {
			docs = make([][]byte, 0, len(insert.Rows))
			if len(insert.Rows) > 1 {
				docArena = make([]byte, 0, min(len(insert.Rows)*128, 32<<10))
			}
		}
		encoder := driver.NewFlatInsertEncoder(fields, insert, constraints)
		encoder.BindExpressions(text, sqlExprEnv(ctx, s.executor.clusterIDGen()))
		for i := range insert.Rows {
			var (
				doc    []byte
				rowErr error
			)
			if imaged {
				doc, rowErr = encoder.EncodeInto(image.buf[:0], &insert.Rows[i], args, maxDocBytes)
				image.buf = doc[:0]
			} else {
				start := len(docArena)
				docArena, rowErr = encoder.EncodeInto(docArena, &insert.Rows[i], args, maxDocBytes)
				if rowErr == nil {
					doc = docArena[start:len(docArena):len(docArena)]
				}
			}
			if rowErr != nil {
				return driver.Result{}, nil, rowErr
			}
			// The flat encoder writes canonical form except for raw JSON
			// arguments. Rows with expressions take another encoder.
			canonical := len(insert.Rows[i].Exprs) == 0 && !distributedRowHasRawJSON(&insert.Rows[i], args)
			if doc, rowErr = rows.Prepare(doc, canonical); rowErr != nil {
				if !rows.Refused() {
					return driver.Result{}, nil, rowErr
				}
				refused = rowErr
				break
			}
			docs = append(docs, doc)
		}
		if pooled {
			scratch.docs, scratch.doc = docs, docArena
		}
	default:
		docs = make([][]byte, 0, len(insert.Rows))
		for i := range insert.Rows {
			if len(insert.Rows[i].Values) != 1 {
				return driver.Result{}, nil, ErrPlanParameters
			}
			doc, rowErr := dml.Document(insert.Rows[i].Values[0], args)
			if rowErr != nil {
				return driver.Result{}, nil, rowErr
			}
			if doc, rowErr = rows.Prepare(doc, false); rowErr != nil {
				if !rows.Refused() {
					return driver.Result{}, nil, rowErr
				}
				refused = rowErr
				break
			}
			docs = append(docs, doc)
		}
	}
	if len(docs) == 0 {
		return driver.Result{}, nil, refused
	}
	if plain {
		err := s.insertPreparedRows(ctx, snap, table, pkPointers, globalIndexes, docs, scratch)
		if err == nil {
			err = refused
		}
		if err != nil {
			return driver.Result{}, nil, err
		}
		if len(constraints.ForeignKeys()) != 0 {
			if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, docs); err != nil {
				return driver.Result{}, nil, err
			}
		}
		if constraints.HasRowActions() {
			for _, doc := range docs {
				if err := s.observeAfterTriggerImages(ctx, snap, constraints, doc, nil, sqlast.TriggerInsert, aggregate); err != nil {
					return driver.Result{}, nil, err
				}
			}
		}
		res := driver.Result{RowsAffected: int64(len(docs))}
		if !parsed.ReturnsRows() {
			return res, nil, nil
		}
		if image != nil && len(docs) == 1 {
			return res, append(image.row[:0], docs[0]), nil
		}
		return res, docs, nil
	}

	effects := &upsertEffects{
		s: s, snap: snap, table: table, constraints: constraints,
		inserted: aggregate, updated: onConflict,
		children:  len(constraints.ForeignKeys()) != 0,
		parents:   insert.OnConflictUpdate != nil && len(snap.referencingForeignKeys(table)) != 0,
		actions:   constraints.HasRowActions(),
		returning: parsed.ReturnsRows(),
	}
	if image != nil && effects.returning && len(docs) == 1 {
		effects.docs = image.row[:0]
	}
	if !effects.needed() {
		effects = nil
	}
	var update *clusterConflictUpdate
	if insert.OnConflictUpdate != nil {
		update = &clusterConflictUpdate{
			dml: dml, action: insert.OnConflictUpdate, args: args,
			maxDocBytes: maxDocBytes, constraints: constraints, env: env,
		}
		if dml.HasConflictUpdateExpressions() {
			update.exec = &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
			defer update.exec.Release()
		}
	}
	affected, err := s.upsertPreparedRows(ctx, snap, table, pkPointers, globalIndexes, docs, scratch, arbiter, update, effects)
	if err == nil {
		err = refused
	}
	if err != nil {
		return driver.Result{}, nil, err
	}
	res := driver.Result{RowsAffected: affected}
	if !parsed.ReturnsRows() {
		return res, nil, nil
	}
	return res, effects.docs, nil
}

// resolveDistributedConflictTarget names the unique index an ON CONFLICT
// target infers, "" for the primary key. Without a target, DO NOTHING takes
// every unique index and DO UPDATE the primary key.
func resolveDistributedConflictTarget(
	table string,
	pkPointers []string,
	insert *sqlast.InsertStmt,
	programs []GlobalIndexProgram,
) (string, error) {
	if !insert.HasConflictAction() {
		return "", nil
	}
	targets := insert.ConflictTargets
	if len(targets) == 0 && insert.ConflictTarget != nil {
		targets = []*sqlast.PathExpr{insert.ConflictTarget}
	}
	if len(targets) == 0 {
		if insert.OnConflictDoNothing {
			return tableaccess.AnyIndex, nil
		}
		return "", nil
	}
	// A column may repeat: PostgreSQL infers from the set of columns.
	pointers := make([]string, 0, len(targets))
	for _, path := range targets {
		if path == nil {
			return "", sqlStateError{
				code: "42P10",
				msg:  fmt.Sprintf("invalid ON CONFLICT target on table %q", table),
			}
		}
		if p := string(path.AppendPointer(nil)); !slices.Contains(pointers, p) {
			pointers = append(pointers, p)
		}
	}
	if matchPointerSets(pkPointers, pointers) {
		return "", nil
	}
	for i := range programs {
		m := &programs[i].metadata
		if m.Flags&IndexUnique != 0 && matchPointerSets(m.Paths[:m.PathCount], pointers) {
			return m.Name, nil
		}
	}
	return "", sqlStateError{
		code: "42P10",
		msg:  "there is no unique or exclusion constraint matching the ON CONFLICT specification",
	}
}

func matchPointerSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range a {
		if !slices.Contains(b, x) {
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
	rows := constraints.InsertRows(len(insert.Rows), insert.Overriding,
		sqlExprEnv(ctx, s.executor.clusterIDGen()), maxDocBytes, nil)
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
		doc, err := rows.Prepare(raw, false)
		if err != nil {
			return nil, err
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

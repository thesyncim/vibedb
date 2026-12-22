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
	conflictTarget, err := resolveDistributedConflictTarget(table, pkPointers, insert, globalIndexes)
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

	env := driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)}
	var docs [][]byte
	plain := !insert.HasConflictAction()
	scratch := insertBuffers.Get().(*distributedInsertBuffer)
	defer scratch.release()
	rows := constraints.InsertRows(insert.Overriding, env, maxDocBytes, &scratch.tape)
	// refused is the first row that broke NOT NULL or CHECK. Rows before it
	// still look for duplicate keys, which are reported first.
	var refused error
	switch {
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
				if !plain || !rows.Refused() {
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
				if !plain || !rows.Refused() {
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

	type preparedInsertRow struct {
		groupID uint64
		key     []byte
		pk      string
		doc     []byte
		end     int // key's end in the key arena
	}
	preparedRows := make([]preparedInsertRow, 0, len(docs))
	// Every row's stored key (table, NUL, NUL, tuple) goes into one arena;
	// rows slice it once it stops growing.
	arena := make([]byte, 0, len(docs)*(len(table)+2+16))
	keyEnc, err := borrowRowKey(pkPointers)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer releaseRowKey(keyEnc)
	for _, doc := range docs {
		start := len(arena)
		arena = append(append(arena, table...), 0, 0)
		var err error
		if arena, err = keyEnc.Append(arena, doc, math.MaxInt); err != nil {
			return driver.Result{}, nil, err
		}
		group, _, err := s.routeTableKey(snap, table, arena[start+len(table)+2:])
		if err != nil {
			return driver.Result{}, nil, err
		}
		preparedRows = append(preparedRows, preparedInsertRow{groupID: group, end: len(arena), doc: doc})
	}
	for i, start := 0, 0; i < len(preparedRows); i++ {
		r := &preparedRows[i]
		r.key = arena[start:r.end:r.end]
		r.pk = byteview.String(r.key[len(table)+1:])
		start = r.end
	}

	var (
		affected          int64
		returningDocs     [][]byte
		fkCheckDocs       [][]byte
		parentUpdates     []parentUpdateDocs
		gidxWS            *GlobalIndexWorkspace
		wantReturning     = parsed.ReturnsRows()
		hasOutgoingFKs    = len(constraints.ForeignKeys()) != 0
		hasReferencingFKs = len(snap.referencingForeignKeys(table)) != 0
	)

	if len(globalIndexes) > 0 {
		gidxWS = new(GlobalIndexWorkspace)
	}

	if image != nil && wantReturning && len(preparedRows) == 1 {
		returningDocs = image.row[:0]
	}

	// Queue only successful writes, in row order. Both input arrays are
	// consumed by value. Compacting their document slots at or behind
	// the current row needs no per-row allocation, even for mixed upserts.
	// The prepared slot retains OLD for an update. Inserts leave it nil.
	actions := constraints.HasRowActions()
	queueAfter := func(current, old []byte) {
		if actions {
			docs[affected] = current
			preparedRows[affected].doc = old
		}
	}
	if insert.OnConflictDoNothing {
		for _, r := range preparedRows {
			switch conflictTarget.kind {
			case distributedConflictTargetImplicit:
				_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					continue
				}
				if len(globalIndexes) > 0 {
					uqConflict, uqErr := s.anyUniqueGlobalIndexConflict(ctx, table, globalIndexes, r.doc, gidxWS)
					if uqErr != nil {
						return driver.Result{}, nil, uqErr
					}
					if uqConflict {
						continue
					}
				}
			case distributedConflictTargetPrimaryKey:
				_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					continue
				}
			case distributedConflictTargetUniqueIndex:
				_, _, uqConflict, uqErr := s.findUniqueGlobalIndexConflict(ctx, table, conflictTarget.uniqueProgram, r.doc, gidxWS)
				if uqErr != nil {
					return driver.Result{}, nil, uqErr
				}
				if uqConflict {
					continue
				}
				_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
				}
			}
			if len(globalIndexes) > 0 {
				if gErr := s.stageGlobalIndexInsert(ctx, table, globalIndexes, r.doc, gidxWS); gErr != nil {
					return driver.Result{}, nil, gErr
				}
			}
			if putErr := s.putRow(ctx, constraints, r.groupID, r.key, r.doc); putErr != nil {
				return driver.Result{}, nil, wrapDistributedTxError(putErr)
			}
			if hasOutgoingFKs {
				fkCheckDocs = append(fkCheckDocs, r.doc)
			}
			if wantReturning {
				returningDocs = append(returningDocs, r.doc)
			}
			queueAfter(r.doc, nil)
			affected++
		}
	} else if insert.OnConflictUpdate != nil {
		var exprExec *query.Exec
		if dml != nil && dml.HasConflictUpdateExpressions() {
			exprExec = &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
			defer exprExec.Release()
		}
		touchedPKs := make(map[string]struct{}, len(preparedRows))
		for _, r := range preparedRows {
			var (
				isConflict    bool
				targetGroupID uint64
				targetKey     []byte
				targetPK      string
				existingDoc   []byte
			)
			if conflictTarget.kind == distributedConflictTargetUniqueIndex {
				existOrderedKey, existPK, uqHit, uqErr := s.findUniqueGlobalIndexConflict(ctx, table, conflictTarget.uniqueProgram, r.doc, gidxWS)
				if uqErr != nil {
					return driver.Result{}, nil, uqErr
				}
				if uqHit {
					existGroupID, _, routeErr := s.routeTableKey(snap, table, existOrderedKey)
					if routeErr != nil {
						return driver.Result{}, nil, routeErr
					}
					existKey, _, keyErr := encodeTableDistributedKey(table, existOrderedKey)
					if keyErr != nil {
						return driver.Result{}, nil, keyErr
					}
					existDoc, existFound, readErr := s.txn.Read(ctx, existGroupID, existKey)
					if readErr != nil {
						return driver.Result{}, nil, wrapDistributedTxError(readErr)
					}
					if existFound {
						isConflict = true
						targetGroupID = existGroupID
						targetKey = existKey
						targetPK = existPK
						existingDoc = existDoc
					}
				}
				if !isConflict {
					_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
					if readErr != nil {
						return driver.Result{}, nil, wrapDistributedTxError(readErr)
					}
					if pkExists {
						return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
					}
				}
			} else {
				existDoc, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					isConflict = true
					targetGroupID = r.groupID
					targetKey = r.key
					targetPK = r.pk
					existingDoc = existDoc
				}
			}

			if isConflict {
				if _, dup := touchedPKs[targetPK]; dup {
					return driver.Result{}, nil, driver.ErrUpsertCardinality
				}
				updatedDoc, matched, matErr := materializeInteractiveConflictUpdate(
					dml, exprExec, insert.OnConflictUpdate,
					existingDoc, r.doc, args, maxDocBytes,
					constraints, env,
				)
				if matErr != nil {
					return driver.Result{}, nil, matErr
				}
				if !matched {
					continue
				}
				_, updatedPK, pkErr := extractDistributedPrimaryKey(updatedDoc, pkPointers)
				if pkErr != nil {
					return driver.Result{}, nil, pkErr
				}
				if updatedPK != targetPK {
					return driver.Result{}, nil, driver.ErrUpdatePrimaryKey
				}
				if len(globalIndexes) > 0 {
					updRow := stagedRowUpdate{
						row: distributedCandidateRow{
							groupID: targetGroupID,
							key:     targetKey,
							pk:      targetPK,
							doc:     existingDoc,
						},
						newDoc: updatedDoc,
					}
					if gErr := s.stageGlobalIndexUpdates(ctx, table, globalIndexes, []stagedRowUpdate{updRow}); gErr != nil {
						return driver.Result{}, nil, gErr
					}
				}
				if putErr := s.putRow(ctx, constraints, targetGroupID, targetKey, updatedDoc); putErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(putErr)
				}
				touchedPKs[targetPK] = struct{}{}
				if hasOutgoingFKs {
					fkCheckDocs = append(fkCheckDocs, updatedDoc)
				}
				if hasReferencingFKs {
					parentUpdates = append(parentUpdates, parentUpdateDocs{oldDoc: existingDoc, newDoc: updatedDoc})
				}
				if wantReturning {
					returningDocs = append(returningDocs, updatedDoc)
				}
				queueAfter(updatedDoc, existingDoc)
				affected++
			} else {
				if _, dup := touchedPKs[r.pk]; dup {
					return driver.Result{}, nil, driver.ErrUpsertCardinality
				}
				if len(globalIndexes) > 0 {
					if gErr := s.stageGlobalIndexInsert(ctx, table, globalIndexes, r.doc, gidxWS); gErr != nil {
						return driver.Result{}, nil, gErr
					}
				}
				if putErr := s.putRow(ctx, constraints, r.groupID, r.key, r.doc); putErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(putErr)
				}
				touchedPKs[r.pk] = struct{}{}
				if hasOutgoingFKs {
					fkCheckDocs = append(fkCheckDocs, r.doc)
				}
				if wantReturning {
					returningDocs = append(returningDocs, r.doc)
				}
				queueAfter(r.doc, nil)
				affected++
			}
		}
	}

	if len(fkCheckDocs) > 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, fkCheckDocs); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if len(parentUpdates) > 0 {
		if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, parentUpdates, 0); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if actions {
		for i, doc := range docs[:affected] {
			event := sqlast.TriggerInsert
			old := preparedRows[i].doc
			state := aggregate
			if old != nil {
				state = onConflict
				event = sqlast.TriggerUpdate
			}
			if err := s.observeAfterTriggerImages(ctx, snap, constraints, doc, old, event, state); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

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
	rows := constraints.InsertRows(insert.Overriding,
		driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)}, maxDocBytes, nil)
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

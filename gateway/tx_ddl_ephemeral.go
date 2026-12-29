package gateway

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
)

// --- Ephemeral Shadow Table DML & RYOW Execution ---

func (e *ephemeralClusterTable) checkUniqueConstraint(name string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	ptrs := make([]vibejson.CompiledPointer, len(paths))
	for i, p := range paths {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return err
		}
		ptrs[i] = cp
	}
	seen := bytemap.NewSet(e.rowCount())
	var tupleBuf []byte
	for _, idx := range e.order {
		doc := e.docAtEntry(idx)
		var ok bool
		var err error
		tupleBuf, ok, err = appendEphemeralUniqueTuple(tupleBuf[:0], doc, ptrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if !seen.Add(tupleBuf) {
			return fmt.Errorf("%w: index %q duplicate value", driver.ErrUniqueConstraint, name)
		}
	}
	return nil
}

func (e *ephemeralClusterTable) checkAllUniqueConstraintsForRow(pk, doc []byte) error {
	var candBuf, otherBuf [128]byte
	for idx, paths := range e.uniqueConstraints {
		ptrs := make([]vibejson.CompiledPointer, len(paths))
		for i, p := range paths {
			cp, err := vibejson.CompilePointer(p)
			if err != nil {
				return err
			}
			ptrs[i] = cp
		}
		cand, ok, err := appendEphemeralUniqueTuple(candBuf[:0], doc, ptrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		for _, otherIdx := range e.order {
			if bytes.Equal(e.keys.get(otherIdx), pk) {
				continue
			}
			other, otherOK, oerr := appendEphemeralUniqueTuple(otherBuf[:0], e.docAtEntry(otherIdx), ptrs)
			if oerr != nil {
				return oerr
			}
			if otherOK && bytes.Equal(other, cand) {
				return fmt.Errorf("%w: unique constraint %d on %q", driver.ErrUniqueConstraint, idx+1, e.name)
			}
		}
	}
	return nil
}

func appendEphemeralUniqueTuple(dst, doc []byte, ptrs []vibejson.CompiledPointer) ([]byte, bool, error) {
	buf := dst
	for _, cp := range ptrs {
		val, found, err := cp.GetRaw(doc)
		if err != nil {
			return buf, false, err
		}
		if !found || val.IsNull() {
			return buf, false, nil
		}
		var ok bool
		switch val.Kind() {
		case jsondoc.Bool:
			b, _ := val.Bool()
			buf, ok = orderedkey.AppendBool(buf, b, orderedkey.Ascending)
		case jsondoc.Number:
			num, _ := val.NumberBytes()
			buf, ok = orderedkey.AppendNumber(buf, num, orderedkey.Ascending)
		case jsondoc.String:
			buf, ok = orderedkey.AppendJSONString(buf, val.Bytes(), orderedkey.Ascending)
		default:
			return buf, false, store.ErrIndexScalar
		}
		if !ok {
			return buf, false, store.ErrIndexScalar
		}
	}
	return buf, true, nil
}

func (e *ephemeralClusterTable) putDoc(pk, doc []byte) {
	if e.rows == nil {
		e.rows = bytemap.NewTable[uint32](16)
	}
	docIdx := e.docs.append(doc)
	if idx, exists := e.rows.Get(pk); exists {
		e.docOf[idx] = docIdx
	} else {
		idx = e.keys.append(pk)
		e.docOf = append(e.docOf, docIdx)
		e.rows.Put(pk, idx)
		e.order = append(e.order, idx)
	}
	if e.deleted != nil {
		e.deleted.Delete(pk)
	}
}

func (e *ephemeralClusterTable) deleteDoc(pk []byte) bool {
	if e.rows == nil {
		if e.deleted == nil {
			e.deleted = bytemap.NewSet(8)
		}
		e.deleted.Add(pk)
		return false
	}
	idx, exists := e.rows.Delete(pk)
	if !exists {
		if e.deleted == nil {
			e.deleted = bytemap.NewSet(8)
		}
		e.deleted.Add(pk)
		return false
	}
	e.docOf[idx] = ephemeralDocDeleted
	for i, k := range e.order {
		if k == idx {
			e.order = append(e.order[:i], e.order[i+1:]...)
			break
		}
	}
	if e.deleted == nil {
		e.deleted = bytemap.NewSet(8)
	}
	e.deleted.Add(pk)
	return true
}

func (e *ephemeralClusterTable) populateStoreDB(db *store.Database) error {
	col, err := db.CreateTable(e.name, store.Options{})
	if err != nil {
		return err
	}
	for _, idx := range e.order {
		if _, err := col.Put(e.keys.get(idx), e.docAtEntry(idx)); err != nil {
			return err
		}
	}
	return nil
}

// txDDLQueryTables checks whether a SELECT inside a tx with staged DDL hits any
// dropped table (returning 42P01) or any shadow-managed table (created,
// truncated, or overlaid altered table) requiring session-local merged execution.
func (s *postgresSession) txDDLQueryTables(tree *sqlast.SelectStmt) (tables []string, localNeeded bool, err error) {
	if s.txDDL == nil || tree == nil {
		return nil, false, nil
	}
	refs := collectSelectPhysicalTables(tree)
	for _, name := range refs {
		e, ok := s.txDDL.tableEntry(name)
		if !ok {
			continue
		}
		if e.flags&ddlTblDropped != 0 {
			return nil, false, fmt.Errorf("%w: %q", driver.ErrTableNotFound, name)
		}
		if e.flags&(ddlTblCreated|ddlTblTruncated) != 0 || e.alteredOverlay != nil || e.renamedFrom != "" {
			localNeeded = true
		}
	}
	return refs, localNeeded, nil
}

// queryTxDDLLocalInto executes a SELECT referencing one or more shadow-managed
// tables (created/truncated/altered/renamed in this tx) by building a merged
// in-memory store.Database containing ephemeral rows + committed rows of any
// joined existing tables.
func (s *postgresSession) queryTxDDLLocalInto(
	ctx context.Context,
	p *postgresStatement,
	args []any,
	rows *pgwire.BackendRows,
) error {
	var db store.Database
	refs := collectSelectPhysicalTables(p.tree)
	for _, name := range refs {
		e, _ := s.txDDL.tableEntry(name)
		if e != nil && e.newTable != nil {
			if err := e.newTable.populateStoreDB(&db); err != nil {
				return err
			}
			continue
		}
		if e != nil && e.flags&ddlTblTruncated != 0 {
			if e.alteredOverlay != nil {
				if err := e.alteredOverlay.populateStoreDB(&db); err != nil {
					return err
				}
			} else {
				if _, err := db.CreateTable(name, store.Options{}); err != nil {
					return err
				}
			}
			continue
		}
		// Pre-existing table (possibly altered or renamed): load committed docs
		// and overlay any alteredOverlay edits!
		sourceTable := name
		if e != nil && e.renamedFrom != "" {
			sourceTable = e.renamedFrom
		}
		col, err := db.CreateTable(name, store.Options{})
		if err != nil {
			return err
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return err
		}
		var ov *ephemeralClusterTable
		var pkPtrs []string
		if e != nil {
			ov = e.alteredOverlay
			if e.flags&ddlTblShadow != 0 {
				pkPtrs = tableInfoPrimaryKeys(e.shadowInfo)
			}
		}
		var pkBuf [128]byte
		for i, doc := range committedDocs {
			var pk []byte
			if len(pkPtrs) > 0 {
				if extracted, pkErr := appendEphemeralPK(pkBuf[:0], doc, pkPtrs); pkErr == nil {
					pk = extracted
				}
			}
			if pk == nil {
				pk = strconv.AppendInt(pkBuf[:0], int64(i), 10)
			}
			if ov != nil {
				if ov.isDeleted(pk) {
					continue
				}
				if repl, shadowed := ov.getDoc(pk); shadowed {
					doc = repl
				}
			}
			if _, err := col.Put(pk, doc); err != nil {
				return err
			}
		}
		if ov != nil {
			for _, idx := range ov.order {
				if _, err := col.Put(ov.keys.get(idx), ov.docAtEntry(idx)); err != nil {
					return err
				}
			}
		}
	}

	driving := p.compiled.Table()
	if driving == "" && len(refs) > 0 {
		driving = refs[0]
	}
	exec := &query.Exec{Options: query.ExecOptions{
		Clock:             s.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		ResultRows:        s.rows,
		ResultBytes:       s.bytes,
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Sequences:         s.sequenceSession(),
		Extensions:        s.queryExtensions(),
		Settings:          s.settings,
	}}
	cursor, err := p.compiled.RunInto(exec, query.FromDatabase(db.Snapshot(), driving), args)
	if err != nil {
		exec.Release()
		return err
	}
	if setErr := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); setErr != nil {
		exec.Release()
		return setErr
	}
	return nil
}

func (s *postgresSession) fetchTableDocsForShadowQuery(ctx context.Context, tableName string) ([][]byte, error) {
	if s.backend == nil || s.backend.Executor == nil {
		return nil, nil
	}
	selectSQL := `SELECT "$doc" FROM ` + quoteSQLIdentifier(tableName)
	if s.distTx != nil {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, selectSQL); err != nil {
			return nil, err
		}
		compiled, err := query.PrepareParsedStatement(selectSQL, parsed.Select)
		if err != nil {
			return nil, err
		}
		defer compiled.Release()
		cursor, release, err := s.distTx.QueryPrepared(ctx, compiled, parsed.Select, nil, query.ExecOptions{
			Clock:  s.clock.current,
			Cancel: s.flag, ResultRows: s.rows, ResultBytes: s.bytes, Extensions: s.queryExtensions(),
		})
		if err != nil {
			return nil, err
		}
		var docs [][]byte
		for cursor.Next() {
			cell := cursor.Cell(0)
			if !cell.IsNull() {
				docs = append(docs, bytes.Clone(cell.Payload()))
			}
		}
		if release != nil {
			_ = release()
		}
		return docs, nil
	}
	res, err := s.backend.Executor.queryForMutation(ctx, Query{SQL: selectSQL, Class: ClassBatch})
	if err != nil {
		return nil, err
	}
	docs := make([][]byte, 0, res.Rows.Len())
	if res.Rows.Columns() > 0 {
		for _, cell := range res.Rows.Column(0) {
			if !cell.IsNull() {
				docs = append(docs, cell.AppendJSON(nil))
			}
		}
	}
	return docs, nil
}

// execTxDDLWrite executes INSERT/UPDATE/DELETE targeting a table created,
// altered, or truncated inside the current cluster transaction.
func (s *postgresSession) execTxDDLWrite(
	ctx context.Context,
	p *postgresWriteStatement,
	args []any,
) (*Result, error) {
	if s.txReadOnly {
		return nil, driver.ErrReadOnlyTransaction
	}
	if s.txDDL == nil {
		return nil, driver.ErrTransactionFailed
	}
	table := p.table
	tblEntry := s.txDDL.ensureTableEntry(table)
	if tblEntry.flags&ddlTblDropped != 0 {
		return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	if len(args) != p.params {
		return nil, ErrPlanParameters
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, p.text); err != nil {
		return nil, err
	}
	types := make([]sqlast.SQLType, parsed.Params())
	if err := (gatewayColumnResolver{session: s}).bindTypes(ctx, &parsed, types); err != nil {
		return nil, err
	}
	args, err := coerceStatementArgs(ctx, args, types)
	if err != nil {
		return nil, err
	}

	isNew := tblEntry.flags&ddlTblCreated != 0
	var target *ephemeralClusterTable
	if isNew {
		target = tblEntry.newTable
	} else {
		// Pre-existing altered/truncated table: ensure an overlay exists for RYOW
		// and validate against constraints; also record a deferred write to
		// replay after DDLBatch at COMMIT!
		target = tblEntry.alteredOverlay
		if target == nil {
			target = &ephemeralClusterTable{
				name:        table,
				primaryKeys: tableInfoPrimaryKeys(tblEntry.shadowInfo),
				info:        cloneTableInfo(tblEntry.shadowInfo),
				constraints: tblEntry.constraints,
				truncated:   tblEntry.flags&ddlTblTruncated != 0,
			}
			tblEntry.alteredOverlay = target
		} else {
			target.constraints = tblEntry.constraints
		}
	}

	var res *Result
	switch parsed.Kind {
	case sqlast.KindInsert:
		res, err = s.execEphemeralInsert(ctx, target, p.text, &parsed, args, isNew)
	case sqlast.KindUpdate:
		res, err = s.execEphemeralUpdate(ctx, target, p.text, &parsed, args, isNew)
	case sqlast.KindDelete:
		res, err = s.execEphemeralDelete(ctx, target, p.text, &parsed, args, isNew)
	default:
		return nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "unsupported DML on transactional DDL table")
	}
	if err != nil {
		return nil, err
	}
	if !isNew {
		// Record deferred write with owned parameter copies to replay after DDLBatch!
		var paramBuf []byte
		ownedParams := make([]shardservice.Param, len(args))
		for i, v := range args {
			param, perr := postgresWriteParamInto(v, p.ParamKind(i) == driver.ParamDocument, &paramBuf)
			if perr != nil {
				return nil, perr
			}
			if (param.Kind == shardservice.ParamString || param.Kind == shardservice.ParamDocument) && len(param.Bytes) > 0 {
				start := len(paramBuf)
				paramBuf = append(paramBuf, param.Bytes...)
				param.Bytes = paramBuf[start:len(paramBuf):len(paramBuf)]
			}
			ownedParams[i] = param
		}
		s.txDDL.alteredDeferredWrites = append(s.txDDL.alteredDeferredWrites, deferredClusterWrite{
			sql:        p.text,
			table:      table,
			params:     ownedParams,
			paramTypes: slices.Clone(p.paramTypes),
		})
	}
	return res, nil
}

func (s *postgresSession) execEphemeralInsert(
	ctx context.Context,
	target *ephemeralClusterTable,
	text string,
	parsed *sqlast.Statement,
	args []any,
	isNew bool,
) (*Result, error) {
	insert := parsed.Insert
	if insert == nil {
		return nil, ErrMalformedRequest
	}
	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return nil, err
	}
	defer dml.Release()

	constraints := target.constraints
	seqProv := driver.ExprEnv{Sequences: s.sequenceSession(), Clock: s.clock.current}
	rows := constraints.InsertRows(len(insert.Rows), insert.Overriding, seqProv, defaultClusterEphemeralDocBytes, nil)
	var docs [][]byte
	switch {
	case len(insert.Columns) > 0:
		encoder, encErr := constraints.PrepareFlatInsertEncoder(insert)
		if encErr != nil {
			return nil, encErr
		}
		encoder.BindExpressions(text, seqProv)
		for i := range insert.Rows {
			doc, rowErr := encoder.Encode(&insert.Rows[i], args, defaultClusterEphemeralDocBytes)
			if rowErr != nil {
				return nil, rowErr
			}
			if doc, rowErr = rows.Prepare(doc, false); rowErr != nil {
				return nil, rowErr
			}
			docs = append(docs, doc)
		}
	default:
		for i := range insert.Rows {
			if len(insert.Rows[i].Values) != 1 {
				return nil, ErrPlanParameters
			}
			doc, rowErr := dml.Document(insert.Rows[i].Values[0], args)
			if rowErr != nil {
				return nil, rowErr
			}
			if doc, rowErr = rows.Prepare(doc, false); rowErr != nil {
				return nil, rowErr
			}
			docs = append(docs, doc)
		}
	}

	// Stage on a temporary copy first so statement-level failure is atomic!
	stage := target.clone()
	var returningDocs [][]byte
	var affected int64
	var pkBuf [128]byte
	for _, doc := range docs {
		if stage.rowCount() >= maxClusterTxEphemeralRows {
			return nil, fmt.Errorf("%w: ephemeral table %q exceeds %d rows", driver.ErrTransactionTooLarge, target.name, maxClusterTxEphemeralRows)
		}
		pk, pkErr := appendEphemeralPK(pkBuf[:0], doc, stage.primaryKeys)
		if pkErr != nil {
			return nil, pkErr
		}
		if stage.hasRow(pk) {
			if insert.OnConflictDoNothing {
				continue
			}
			return nil, driver.ErrDuplicatePrimaryKey
		}
		if isNew {
			if err := stage.checkAllUniqueConstraintsForRow(pk, doc); err != nil {
				if insert.OnConflictDoNothing {
					continue
				}
				return nil, err
			}
		}
		stage.putDoc(pk, doc)
		if parsed.ReturnsRows() {
			returningDocs = append(returningDocs, doc)
		}
		affected++
	}
	*target = *stage
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  affected,
		ReturningDocs: returningDocs,
	}, nil
}

func (s *postgresSession) execEphemeralUpdate(
	ctx context.Context,
	target *ephemeralClusterTable,
	text string,
	parsed *sqlast.Statement,
	args []any,
	isNew bool,
) (*Result, error) {
	update := parsed.Update
	if update == nil {
		return nil, ErrMalformedRequest
	}
	constraints := target.constraints
	if constraints != nil && len(update.Assignments) > 0 {
		if err := constraints.ValidateUpdateAssignments(update.Assignments); err != nil {
			return nil, err
		}
	}
	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return nil, err
	}
	defer dml.Release()

	// Build candidate list from ephemeral rows (plus committed rows if existing non-truncated).
	candidates := make([]distributedCandidateRow, 0, len(target.order))
	if !isNew && !target.truncated {
		sourceTable := target.name
		if e, ok := s.txDDL.tableEntry(target.name); ok && e.renamedFrom != "" {
			sourceTable = e.renamedFrom
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return nil, err
		}
		var pkBuf [128]byte
		for _, doc := range committedDocs {
			pk, pkErr := appendEphemeralPK(pkBuf[:0], doc, target.primaryKeys)
			if pkErr != nil {
				continue
			}
			if target.isDeleted(pk) {
				continue
			}
			if target.hasRow(pk) {
				continue
			}
			candidates = append(candidates, distributedCandidateRow{pk: bytes.Clone(pk), doc: doc})
		}
	}
	for _, idx := range target.order {
		candidates = append(candidates, distributedCandidateRow{pk: bytes.Clone(target.keys.get(idx)), doc: target.docAtEntry(idx)})
	}
	matched, err := filterDistributedCandidates(dml, candidates, args, s.clock.current)
	if err != nil {
		return nil, err
	}
	if len(matched) == 0 {
		return &Result{Kind: shardservice.ResponseCompletion}, nil
	}

	var exprExec *query.Exec
	if dml.HasUpdateExpressions() {
		exprExec = &query.Exec{Options: query.ExecOptions{Clock: s.clock.current}}
		defer exprExec.Release()
	}
	seqProv := driver.ExprEnv{Sequences: s.sequenceSession(), Clock: s.clock.current}
	stage := target.clone()
	var returningDocs [][]byte
	var pkBuf [128]byte
	for _, row := range matched {
		var newDoc []byte
		if len(update.Assignments) == 0 {
			doc, docErr := dml.Document(update.Doc, args)
			if docErr != nil {
				return nil, docErr
			}
			newDoc = doc
		} else if exprExec != nil {
			doc, docErr := driver.MaterializePreparedUpdateAssignmentsWithDefaults(dml, exprExec, row.doc, args, defaultClusterEphemeralDocBytes, constraints, seqProv)
			if docErr != nil {
				return nil, docErr
			}
			newDoc = doc
		} else {
			doc, docErr := driver.ApplyColumnAssignmentsWithDefaults(row.doc, update.Assignments, args, defaultClusterEphemeralDocBytes, constraints, seqProv)
			if docErr != nil {
				return nil, docErr
			}
			newDoc = doc
		}
		if constraints != nil && constraints.HasGenerated() {
			var gErr error
			newDoc, gErr = constraints.ApplyGenerated(newDoc, defaultClusterEphemeralDocBytes)
			if gErr != nil {
				return nil, gErr
			}
		}
		var cErr error
		newDoc, cErr = vibejson.AppendCanonicalize(nil, newDoc)
		if cErr != nil {
			return nil, cErr
		}
		newPK, pkErr := appendEphemeralPK(pkBuf[:0], newDoc, stage.primaryKeys)
		if pkErr != nil {
			return nil, pkErr
		}
		if !bytes.Equal(newPK, row.pk) {
			return nil, driver.ErrUpdatePrimaryKey
		}
		if constraints != nil && constraints.HasSchema() {
			if err := constraints.ValidateSchema(newDoc, defaultClusterEphemeralDocBytes); err != nil {
				return nil, err
			}
		}
		if constraints != nil && constraints.HasChecks() {
			if err := constraints.ValidateCheck(newDoc, sqlClockFrom(ctx)); err != nil {
				return nil, err
			}
		}
		if isNew {
			if err := stage.checkAllUniqueConstraintsForRow(newPK, newDoc); err != nil {
				return nil, err
			}
		}
		stage.putDoc(newPK, newDoc)
		if parsed.ReturnsRows() {
			returningDocs = append(returningDocs, newDoc)
		}
	}
	*target = *stage
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  int64(len(matched)),
		ReturningDocs: returningDocs,
	}, nil
}

func (s *postgresSession) execEphemeralDelete(
	ctx context.Context,
	target *ephemeralClusterTable,
	text string,
	parsed *sqlast.Statement,
	args []any,
	isNew bool,
) (*Result, error) {
	if parsed.Delete == nil {
		return nil, ErrMalformedRequest
	}
	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return nil, err
	}
	defer dml.Release()

	candidates := make([]distributedCandidateRow, 0, len(target.order))
	if !isNew && !target.truncated {
		sourceTable := target.name
		if e, ok := s.txDDL.tableEntry(target.name); ok && e.renamedFrom != "" {
			sourceTable = e.renamedFrom
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return nil, err
		}
		var pkBuf [128]byte
		for _, doc := range committedDocs {
			pk, pkErr := appendEphemeralPK(pkBuf[:0], doc, target.primaryKeys)
			if pkErr != nil {
				continue
			}
			if target.isDeleted(pk) {
				continue
			}
			if target.hasRow(pk) {
				continue
			}
			candidates = append(candidates, distributedCandidateRow{pk: bytes.Clone(pk), doc: doc})
		}
	}
	for _, idx := range target.order {
		candidates = append(candidates, distributedCandidateRow{pk: bytes.Clone(target.keys.get(idx)), doc: target.docAtEntry(idx)})
	}
	matched, err := filterDistributedCandidates(dml, candidates, args, s.clock.current)
	if err != nil {
		return nil, err
	}
	var returningDocs [][]byte
	for _, row := range matched {
		target.deleteDoc(row.pk)
		if parsed.ReturnsRows() {
			returningDocs = append(returningDocs, row.doc)
		}
	}
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  int64(len(matched)),
		ReturningDocs: returningDocs,
	}, nil
}

// --- Cluster-Coordinated Atomic Commit of Transactional DDL ---

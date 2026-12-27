package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type hybridPermBatchScratch struct {
	cols     [][]query.Cell
	arena    []byte
	decoded  []byte
	pointers []vibejson.CompiledPointer
	names    []string
}

func (sc *hybridPermBatchScratch) ensureCols(cols []string) error {
	if len(sc.names) == len(cols) && slices.Equal(sc.names, cols) {
		return nil
	}
	sc.names = append(sc.names[:0], cols...)
	if cap(sc.cols) < len(cols) {
		sc.cols = make([][]query.Cell, len(cols))
	} else {
		sc.cols = sc.cols[:len(cols)]
	}
	if cap(sc.pointers) < len(cols) {
		sc.pointers = make([]vibejson.CompiledPointer, len(cols))
	} else {
		sc.pointers = sc.pointers[:len(cols)]
	}
	var ptrBuf []byte
	for i, name := range cols {
		ptrBuf = append(ptrBuf[:0], '/')
		for j := 0; j < len(name); j++ {
			switch name[j] {
			case '~':
				ptrBuf = append(ptrBuf, '~', '0')
			case '/':
				ptrBuf = append(ptrBuf, '~', '1')
			default:
				ptrBuf = append(ptrBuf, name[j])
			}
		}
		ptr, err := vibejson.CompilePointer(string(ptrBuf))
		if err != nil {
			sc.names = nil
			return err
		}
		sc.pointers[i] = ptr
	}
	return nil
}

type gatewayHybridSelectStatement struct {
	session     *postgresSession
	compiled    *query.Statement
	tempRefs    []string
	permRefs    []string
	tempCols    [][]string
	permCols    [][]string
	permSQL     []string
	tempScratch []driver.TempTableBatchScratch
	permBatches []hybridPermBatchScratch
	permColBuf  [][][]query.Cell
	batches     []query.TableBatch
	exec        query.Exec
	execInUse   bool
	releaseFn   func() error
	explain     bool
	analyze     bool
	paramTypes  []driver.ParamType
	// columnTypes is as in postgresStatement.
	columnTypes []sqlast.SQLType
	named       []query.NamedSnapshot
	permScratch []byte
	closed      bool
}

func (s *postgresSession) prepareHybridSelect(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	tempRefs, permRefs []string,
	queryParameterTypes []query.ParameterType,
	columnTypes []sqlast.SQLType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	// Validate explicit pg_temp references exist.
	for _, ref := range tempRefs {
		if s.tempSession == nil || !s.tempSession.HasTempTable(ref) {
			return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, ref)
		}
	}
	// Validate permanent cluster tables exist in catalog (refreshing on miss).
	if err := s.validatePermanentTablesExist(ctx, permRefs); err != nil {
		return nil, err
	}
	tree := parsed.Select
	var (
		compiled    *query.Statement
		tempCols    [][]string
		permCols    [][]string
		permSQL     []string
		tempScratch []driver.TempTableBatchScratch
		permBatches []hybridPermBatchScratch
		permColBuf  [][][]query.Cell
		err         error
	)
	if live := coordinatorLiveColumns(tree); live != nil && allHybridTablesInLive(tempRefs, permRefs, live) {
		liveMap := make(map[string][]string, len(live))
		for i := range live {
			liveMap[live[i].table] = live[i].cols
		}
		compiled, err = query.PrepareTableBatchJoin(text, tree, queryParameterTypes, liveMap)
		if err != nil {
			return nil, err
		}
		if compiled.ReadsTableBatches() {
			tempCols = make([][]string, len(tempRefs))
			for i, ref := range tempRefs {
				tempCols[i] = liveMap[ref]
			}
			permCols = make([][]string, len(permRefs))
			tempScratch = make([]driver.TempTableBatchScratch, len(tempRefs))
			permBatches = make([]hybridPermBatchScratch, len(permRefs))
			permColBuf = make([][][]query.Cell, len(permRefs))
			permSQL = make([]string, len(permRefs))
			for i, permRef := range permRefs {
				cols := liveMap[permRef]
				permCols[i] = cols
				permSQL[i] = buildHybridPermSelectSQL(permRef, cols)
			}
		}
	}
	if compiled == nil {
		if len(queryParameterTypes) == 0 {
			compiled, err = query.PrepareParsedStatement(text, tree)
		} else {
			compiled, err = query.PrepareParsedStatementWithParameterTypes(text, tree, queryParameterTypes)
		}
		if err != nil {
			return nil, err
		}
	}
	st := &gatewayHybridSelectStatement{
		session:     s,
		compiled:    compiled,
		tempRefs:    tempRefs,
		permRefs:    permRefs,
		tempCols:    tempCols,
		permCols:    permCols,
		permSQL:     permSQL,
		tempScratch: tempScratch,
		permBatches: permBatches,
		permColBuf:  permColBuf,
		explain:     parsed.Explain,
		analyze:     parsed.Analyze,
		paramTypes:  postgresSelectParameterTypes(compiled),

		columnTypes: inferredParameterTypes(columnTypes),
	}
	st.releaseFn = func() error {
		st.execInUse = false
		if st.closed {
			st.exec.Release()
		}
		return nil
	}
	s.statements[st] = struct{}{}
	return st, nil
}

func allHybridTablesInLive(tempRefs, permRefs []string, live []coordinatorLiveTable) bool {
	for _, name := range tempRefs {
		if _, ok := lookupCoordinatorLiveTable(live, name); !ok {
			return false
		}
	}
	for _, name := range permRefs {
		if _, ok := lookupCoordinatorLiveTable(live, name); !ok {
			return false
		}
	}
	return true
}

func buildHybridPermSelectSQL(tableName string, cols []string) string {
	var b strings.Builder
	b.WriteString("SELECT ")
	if len(cols) == 0 {
		b.WriteString("NULL")
	} else {
		for i, col := range cols {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(quoteSQLIdentifier(col))
		}
	}
	b.WriteString(" FROM ")
	b.WriteString(quoteSQLIdentifier(tableName))
	return b.String()
}

func (s *postgresSession) validatePermanentTablesExist(ctx context.Context, permRefs []string) error {
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return ErrNoCatalog
	}
	check := func(snap *Snapshot) error {
		if snap == nil {
			return ErrNoCatalog
		}
		for _, tbl := range permRefs {
			if _, _, _, ok := snap.plannerTableFor(tbl); !ok {
				return &PlanError{
					Table:  tbl,
					Reason: "no placement in pinned catalog generation",
					cause:  ErrTableNotPlaced,
				}
			}
		}
		return nil
	}
	snap := s.backend.Executor.catalog.Current()
	err := check(snap)
	if err == nil || !errors.Is(err, ErrTableNotPlaced) {
		return err
	}
	staleGen := snap.Generation()
	profile := s.backend.Executor.profileFor(ClassInteractive)
	opctx, cancel := context.WithTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	if refreshErr := s.backend.Executor.refreshAfterCatalogMiss(opctx, staleGen); refreshErr != nil {
		return preserveCatalogMiss(err, refreshErr)
	}
	return check(s.backend.Executor.catalog.Current())
}

func (p *gatewayHybridSelectStatement) Kind() sqlast.Kind { return sqlast.KindSelect }
func (p *gatewayHybridSelectStatement) ReturnsRows() bool { return true }
func (p *gatewayHybridSelectStatement) NumParams() int    { return p.compiled.NumParams() }
func (p *gatewayHybridSelectStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.NumParams() {
		return driver.ParamInvalid
	}
	return driver.ParamScalar
}
func (p *gatewayHybridSelectStatement) ParamPosition(int) int { return 0 }
func (p *gatewayHybridSelectStatement) ParamType(i int) driver.ParamType {
	if p == nil || p.compiled == nil || i < 0 || i >= p.NumParams() {
		return driver.ParamTypeInvalid
	}
	if i >= len(p.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}
func (p *gatewayHybridSelectStatement) ParamTypePosition(i int) int {
	if p == nil || p.compiled == nil {
		return -1
	}
	return p.compiled.ParameterTypePosition(i)
}
func (p *gatewayHybridSelectStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.compiled != nil && p.compiled.ParameterTypeTargetDefault(i)
}
func (p *gatewayHybridSelectStatement) Columns() []string {
	if p.explain {
		return []string{"QUERY PLAN"}
	}
	return p.compiled.Columns()
}
func (p *gatewayHybridSelectStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.explain {
		return append(dst, query.OutputColumn{
			Header:         "QUERY PLAN",
			Type:           query.TypeString,
			Representation: query.OutputSQLText,
		})
	}
	return p.compiled.AppendSchema(dst)
}
func (p *gatewayHybridSelectStatement) SessionLocal() bool     { return true }
func (p *gatewayHybridSelectStatement) ReusableForParse() bool { return false }
func (p *gatewayHybridSelectStatement) Exec(context.Context, []any) (driver.Result, error) {
	return driver.Result{}, ErrExecRequiresMutation
}
func (p *gatewayHybridSelectStatement) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	if p.compiled != nil {
		p.compiled.Release()
		p.compiled = nil
	}
	if !p.execInUse {
		p.exec.Release()
	}
	delete(p.session.statements, p)
	return nil
}

func (p *gatewayHybridSelectStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) (err error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.flag.Canceled() {
		return query.ErrCanceled
	}
	if args, err = coerceStatementArgs(ctx, args, p.columnTypes); err != nil {
		return err
	}
	if s.activeRole != "" && len(p.permRefs) > 0 {
		var checkStack [8]driver.RBACRequirement
		var checks []driver.RBACRequirement
		if len(p.permRefs) <= len(checkStack) {
			checks = checkStack[:len(p.permRefs)]
		} else {
			checks = make([]driver.RBACRequirement, len(p.permRefs))
		}
		for i, tbl := range p.permRefs {
			checks[i] = driver.RBACRequirement{Table: tbl, Priv: uint8(sqlast.PrivSelect)}
		}
		if err := s.checkSelectRBAC(ctx, checks); err != nil {
			return err
		}
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return err
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()

	if p.explain && !p.analyze {
		plan, planErr := p.compiled.ExplainBoundWith(args, query.ExplainOptions{})
		if planErr != nil {
			return planErr
		}
		return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}

	started := time.Now()
	var src query.Source
	if p.tempCols != nil || p.permCols != nil {
		batches := p.batches[:0]
		for i, tempRef := range p.tempRefs {
			batch, ok, batchErr := s.tempSession.TempTableBatchInto(ctx, tempRef, p.tempCols[i], &p.tempScratch[i])
			if batchErr != nil {
				return batchErr
			}
			if !ok {
				return fmt.Errorf("%w: %q", driver.ErrTableNotFound, tempRef)
			}
			batches = append(batches, batch)
		}
		for i, permRef := range p.permRefs {
			batch, fetchErr := s.buildPermanentTableBatchInto(ctx, permRef, p.permSQL[i], p.permCols[i], &p.permBatches[i], &p.permColBuf[i])
			if fetchErr != nil {
				return fetchErr
			}
			batches = append(batches, batch)
		}
		p.batches = batches
		src = query.FromTableBatches(batches)
	} else {
		named := p.named[:0]
		for _, tempRef := range p.tempRefs {
			snap, ok, snapErr := s.tempSession.TempTableSnapshot(ctx, tempRef)
			if snapErr != nil {
				return snapErr
			}
			if !ok {
				return fmt.Errorf("%w: %q", driver.ErrTableNotFound, tempRef)
			}
			named = append(named, query.NamedSnapshot{Name: tempRef, Snapshot: snap})
		}
		for _, permRef := range p.permRefs {
			var snap store.Snapshot
			var fetchErr error
			snap, p.permScratch, fetchErr = s.buildPermanentTableSnapshotInto(ctx, permRef, p.permScratch)
			if fetchErr != nil {
				return fetchErr
			}
			named = append(named, query.NamedSnapshot{Name: permRef, Snapshot: snap})
		}
		p.named = named
		driving := p.compiled.Table()
		if driving == "" {
			if len(p.permRefs) > 0 {
				driving = p.permRefs[0]
			} else if len(p.tempRefs) > 0 {
				driving = p.tempRefs[0]
			}
		}
		src = query.FromNamedSnapshots(named, driving)
	}

	var exec *query.Exec
	var release func() error
	if !p.execInUse {
		p.execInUse = true
		exec = &p.exec
		release = p.releaseFn
	} else {
		exec = &query.Exec{}
		release = func() error { exec.Release(); return nil }
	}
	exec.Options = query.ExecOptions{
		Clock:             p.session.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		ResultRows:        s.rows,
		ResultBytes:       s.bytes,
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Sequences:         s.sequenceSession(),
		Extensions:        s.queryExtensions(),
	}
	cursor, runErr := p.compiled.RunInto(exec, src, args)
	if runErr != nil {
		_ = release()
		return runErr
	}
	if p.explain && p.analyze {
		returned := 0
		for cursor.Next() {
			returned++
		}
		stats := exec.Stats
		_ = release()
		plan, planErr := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
			ElapsedNanoseconds: time.Since(started).Nanoseconds(),
			Rows:               returned,
			ActualAccessPath:   "hybrid-temp-cluster-join",
			Stats:              stats,
		})
		if planErr != nil {
			return planErr
		}
		return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}
	if setErr := rows.SetMaterialized(cursor, release); setErr != nil {
		_ = release()
		return setErr
	}
	return nil
}

// buildPermanentTableBatchInto reads only the live projected columns of a
// permanent RF3 cluster table directly into a query.TableBatch without building
// a store.Builder or store.Table snapshot.
func (s *postgresSession) buildPermanentTableBatchInto(
	ctx context.Context,
	tableName string,
	scanSQL string,
	cols []string,
	scratch *hybridPermBatchScratch,
	colBuf *[][]query.Cell,
) (query.TableBatch, error) {
	var totalBytes int64
	budget := s.intermediate
	if budget == 0 {
		budget = query.DefaultIntermediateBytes
	}

	if s.distTx != nil || (s.backend != nil && s.backend.DistributedTxn != nil && s.backend.Write == nil) {
		if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
			return query.TableBatch{}, ErrNoCatalog
		}
		catalogSnap := s.backend.Executor.catalog.Current()
		if catalogSnap == nil {
			return query.TableBatch{}, ErrNoCatalog
		}
		if err := scratch.ensureCols(cols); err != nil {
			return query.TableBatch{}, err
		}
		for c := range cols {
			scratch.cols[c] = scratch.cols[c][:0]
		}
		scratch.arena = scratch.arena[:0]
		scratch.decoded = scratch.decoded[:0]
		dtx := s.distTx
		if dtx == nil {
			var beginErr error
			dtx, beginErr = s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: true})
			if beginErr != nil {
				return query.TableBatch{}, beginErr
			}
			defer func() { _ = dtx.Rollback(ctx) }()
		}
		token := dtx.txn.EnterStatement()
		defer endDistributedStatement(ctx, dtx.txn, token)
		nrows := 0
		scanErr := dtx.scanTable(ctx, catalogSnap, tableName, nil, func(_ uint64, _ int, b *tableaccess.RowBatch) error {
			for i := range b.Len() {
				doc := b.Doc(i)
				for c := range cols {
					raw, ok, err := scratch.pointers[c].GetRawTrusted(doc)
					if err != nil {
						return err
					}
					if !ok {
						scratch.cols[c] = append(scratch.cols[c], query.Cell{})
						continue
					}
					rb := raw.Bytes()
					if err := admitHybridDocBytes(&totalBytes, budget, len(rb)); err != nil {
						return err
					}
					start := len(scratch.arena)
					scratch.arena = append(scratch.arena, rb...)
					cell, parseErr := query.ParseJSONCellInto(scratch.arena[start:len(scratch.arena):len(scratch.arena)], &scratch.decoded)
					if parseErr != nil {
						return parseErr
					}
					scratch.cols[c] = append(scratch.cols[c], cell)
				}
				nrows++
			}
			return nil
		})
		if scanErr != nil {
			return query.TableBatch{}, scanErr
		}
		return query.TableBatch{Table: tableName, Rows: nrows, Columns: scratch.cols}, nil
	}

	res, qErr := s.backend.Executor.queryForMutation(ctx, Query{
		SQL:   scanSQL,
		Class: ClassBatch,
	})
	if qErr != nil {
		return query.TableBatch{}, postgresReadFailure(ctx, qErr)
	}
	nrows := res.Rows.Len()
	if cap(*colBuf) < len(cols) {
		*colBuf = make([][]query.Cell, len(cols))
	} else {
		*colBuf = (*colBuf)[:len(cols)]
	}
	outCols := *colBuf
	if nrows > 0 && len(cols) > 0 {
		if res.Rows.Columns() < len(cols) {
			return query.TableBatch{}, ErrMalformedRequest
		}
		for c := range cols {
			column := res.Rows.Column(c)
			outCols[c] = column
			for r := range column {
				if err := admitHybridDocBytes(&totalBytes, budget, query.CellPayloadSize(&column[r])); err != nil {
					return query.TableBatch{}, err
				}
			}
		}
	} else {
		clear(outCols)
	}
	return query.TableBatch{Table: tableName, Rows: nrows, Columns: outCols}, nil
}

func admitHybridDocBytes(totalBytes *int64, budget int64, docLen int) error {
	if budget > 0 {
		*totalBytes += int64(docLen) + 64
		if *totalBytes > budget {
			return &query.IntermediateBudgetError{
				Resource: "hybrid cluster temporary table join materialization",
				Bytes:    *totalBytes,
				Limit:    budget,
			}
		}
	}
	return nil
}

// buildPermanentTableSnapshotInto streams every visible document of a permanent
// RF3 cluster table directly into an immutable heap snapshot via store.Builder,
// reusing scratch across calls. Interactive and read-only paths scan shards in
// parallel through the tableaccess contract without re-parsing SQL.
func (s *postgresSession) buildPermanentTableSnapshotInto(ctx context.Context, tableName string, scratch []byte) (store.Snapshot, []byte, error) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		return store.Snapshot{}, scratch, err
	}
	var totalBytes int64
	budget := s.intermediate
	if budget == 0 {
		budget = query.DefaultIntermediateBytes
	}

	if s.distTx != nil || (s.backend != nil && s.backend.DistributedTxn != nil && s.backend.Write == nil) {
		if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
			return store.Snapshot{}, scratch, ErrNoCatalog
		}
		catalogSnap := s.backend.Executor.catalog.Current()
		if catalogSnap == nil {
			return store.Snapshot{}, scratch, ErrNoCatalog
		}
		dtx := s.distTx
		if dtx == nil {
			var beginErr error
			dtx, beginErr = s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: true})
			if beginErr != nil {
				return store.Snapshot{}, scratch, beginErr
			}
			defer func() { _ = dtx.Rollback(ctx) }()
		}
		token := dtx.txn.EnterStatement()
		defer endDistributedStatement(ctx, dtx.txn, token)
		scanErr := dtx.scanTable(ctx, catalogSnap, tableName, nil, func(_ uint64, _ int, b *tableaccess.RowBatch) error {
			for i := range b.Len() {
				doc := b.Doc(i)
				if err := admitHybridDocBytes(&totalBytes, budget, len(doc)); err != nil {
					return err
				}
				if err := builder.Append(byteview.String(b.Key(i)), doc); err != nil {
					return err
				}
			}
			return nil
		})
		if scanErr != nil {
			return store.Snapshot{}, scratch, scanErr
		}
	} else {
		scanSQL := `SELECT "$doc" FROM ` + quoteSQLIdentifier(tableName)
		res, qErr := s.backend.Executor.queryForMutation(ctx, Query{
			SQL:   scanSQL,
			Class: ClassBatch,
		})
		if qErr != nil {
			return store.Snapshot{}, scratch, postgresReadFailure(ctx, qErr)
		}
		if res.Rows.Columns() != 0 {
			var keyBuf [24]byte
			var rowIdx uint64
			for _, cell := range res.Rows.Column(0) {
				if cell.IsNull() {
					continue
				}
				scratch = cell.AppendJSON(scratch[:0])
				if err := admitHybridDocBytes(&totalBytes, budget, len(scratch)); err != nil {
					return store.Snapshot{}, scratch, err
				}
				rowIdx++
				key := byteview.String(strconv.AppendUint(keyBuf[:0], rowIdx, 10))
				if err := builder.Append(key, scratch); err != nil {
					return store.Snapshot{}, scratch, err
				}
			}
		}
	}
	if builder.Len() == 0 {
		tbl, err := store.New(store.Options{})
		if err != nil {
			return store.Snapshot{}, scratch, err
		}
		snap, err := tbl.Snapshot()
		return snap, scratch, err
	}
	tbl, err := builder.Build()
	if err != nil {
		return store.Snapshot{}, scratch, err
	}
	snap, err := tbl.Snapshot()
	return snap, scratch, err
}

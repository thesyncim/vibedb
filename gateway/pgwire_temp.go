package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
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

// --- Session-scoped temporary table lifecycle hooks on postgresSession -------

func (s *postgresSession) hasActiveTempTables() bool {
	return s != nil && s.tempSession != nil && s.tempSession.HasAnyTempTables()
}

func (s *postgresSession) tempCatalogEpoch() uint64 {
	if s == nil || s.tempSession == nil {
		return 0
	}
	return s.tempSession.TempEpoch()
}

func (s *postgresSession) invalidateCachesOnTempChange() {
	s.releaseReadCache()
	s.writeCache = postgresWriteCache{}
	s.writeCacheExtra = [15]postgresWriteCache{}
}

// ensureTempSession lazily initializes this session's isolated, purely
// in-memory temporary database with zero Raft or disk overhead. If called
// mid-transaction, it opens a matching transaction and replays any active
// savepoints so ROLLBACK and ROLLBACK TO SAVEPOINT undo temp tables created
// after BEGIN/SAVEPOINT.
func (s *postgresSession) ensureTempSession(ctx context.Context) (*driver.Session, error) {
	if s.tempSession != nil {
		return s.tempSession, nil
	}
	ts := driver.NewTempSession()
	if s.flag != nil {
		_ = ts.SetCancelFlag(s.flag)
	}
	if s.rows > 0 || s.bytes > 0 {
		_ = ts.SetResultLimits(s.rows, s.bytes)
	}
	if s.intermediate > 0 {
		_ = ts.SetIntermediateLimit(s.intermediate)
	}
	if s.state == driver.SessionInTransaction {
		if err := ts.Begin(ctx, driver.TxOptions{ReadOnly: s.txBeganReadOnly}); err != nil {
			_ = ts.Close()
			return nil, err
		}
		if s.txReadOnly != s.txBeganReadOnly {
			if err := ts.SetTransactionReadOnly(s.txReadOnly); err != nil {
				_ = ts.Close()
				return nil, err
			}
		}
		for _, sp := range s.tempSavepointNames {
			if err := ts.Savepoint(ctx, sp); err != nil {
				_ = ts.Close()
				return nil, err
			}
		}
	}
	s.tempSession = ts
	return ts, nil
}

func (s *postgresSession) beginTempTx(ctx context.Context, options driver.TxOptions) error {
	s.tempSavepointNames = s.tempSavepointNames[:0]
	if s.tempSession == nil {
		return nil
	}
	return s.tempSession.Begin(ctx, driver.TxOptions{ReadOnly: options.ReadOnly})
}

func (s *postgresSession) commitTempTx(ctx context.Context) {
	s.tempSavepointNames = resetSavepointStack(s.tempSavepointNames)
	if s.tempSession == nil {
		return
	}
	before := s.tempSession.TempEpoch()
	if s.tempSession.State() != driver.SessionIdle {
		_ = s.tempSession.Commit(ctx)
	}
	if s.tempSession.TempEpoch() != before {
		s.invalidateCachesOnTempChange()
	}
}

func (s *postgresSession) rollbackTempTx(ctx context.Context) {
	s.tempSavepointNames = resetSavepointStack(s.tempSavepointNames)
	if s.tempSession == nil {
		return
	}
	before := s.tempSession.TempEpoch()
	if s.tempSession.State() != driver.SessionIdle {
		_ = s.tempSession.Rollback(ctx)
	}
	if s.tempSession.TempEpoch() != before {
		s.invalidateCachesOnTempChange()
	}
}

func (s *postgresSession) savepointTempTx(ctx context.Context, name string) error {
	s.tempSavepointNames = append(s.tempSavepointNames, name)
	if s.tempSession == nil {
		return nil
	}
	return s.tempSession.Savepoint(ctx, name)
}

func (s *postgresSession) releaseSavepointTempTx(ctx context.Context, name string) {
	for i := len(s.tempSavepointNames) - 1; i >= 0; i-- {
		if s.tempSavepointNames[i] == name {
			s.tempSavepointNames = s.tempSavepointNames[:i]
			break
		}
	}
	if s.tempSession == nil {
		return
	}
	_ = s.tempSession.ReleaseSavepoint(ctx, name)
}

func (s *postgresSession) rollbackToTempTx(ctx context.Context, name string) {
	for i := len(s.tempSavepointNames) - 1; i >= 0; i-- {
		if s.tempSavepointNames[i] == name {
			s.tempSavepointNames = s.tempSavepointNames[:i+1]
			break
		}
	}
	if s.tempSession == nil {
		return
	}
	before := s.tempSession.TempEpoch()
	_ = s.tempSession.RollbackTo(ctx, name)
	if s.tempSession.TempEpoch() != before {
		s.invalidateCachesOnTempChange()
	}
}

func (s *postgresSession) closeTempSession() {
	s.tempSavepointNames = nil
	if s.tempSession != nil {
		_ = s.tempSession.Close()
		s.tempSession = nil
	}
}

// DiscardTemp implements pgwire.BackendSessionTempDiscarder for DISCARD ALL.
func (s *postgresSession) DiscardTemp() {
	s.liveGraphs.close()
	s.liveGraphs = nil
	if s.tempSession != nil {
		s.tempSession.DiscardTemp()
		s.invalidateCachesOnTempChange()
	}
}

func (s *postgresSession) mergeTempTableInfos(ctx context.Context, perm []driver.TableInfo) []driver.TableInfo {
	if s == nil || s.tempSession == nil || !s.tempSession.HasAnyTempTables() {
		return perm
	}
	tempInfos, err := s.tempSession.Tables(ctx)
	if err != nil || len(tempInfos) == 0 {
		return perm
	}
	return mergeTempTableInfosList(perm, tempInfos)
}

func mergeTempTableInfosList(perm, tempInfos []driver.TableInfo) []driver.TableInfo {
	merged := make([]driver.TableInfo, 0, len(perm)+len(tempInfos))
	if len(tempInfos) <= 16 {
		for i := range perm {
			name := perm[i].Name
			shadowed := false
			for j := range tempInfos {
				if tempInfos[j].Name == name {
					shadowed = true
					break
				}
			}
			if !shadowed {
				merged = append(merged, perm[i])
			}
		}
	} else {
		shadowed := bytemap.NewSet(len(tempInfos))
		for i := range tempInfos {
			shadowed.AddString(tempInfos[i].Name)
		}
		for i := range perm {
			if shadowed.HasString(perm[i].Name) {
				continue
			}
			merged = append(merged, perm[i])
		}
	}
	merged = append(merged, tempInfos...)
	slices.SortFunc(merged, func(a, b driver.TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return merged
}

func (s *postgresSession) isTempTableRef(name string) bool {
	if name == "" {
		return false
	}
	if strings.HasPrefix(name, "pg_temp.") {
		return true
	}
	return s.tempSession != nil && s.tempSession.HasTempTable(name)
}

func (s *postgresSession) partitionSelectRefs(sel *sqlast.SelectStmt) (tempRefs, permRefs []string) {
	if sel == nil {
		return nil, nil
	}
	all := collectSelectPhysicalTables(sel)
	for _, name := range all {
		if s.isTempTableRef(name) {
			tempRefs = append(tempRefs, name)
		} else {
			permRefs = append(permRefs, name)
		}
	}
	return tempRefs, permRefs
}

// tryPrepareTemp intercepts SQL statements that create, mutate, or read
// session-scoped temporary tables (including hybrid queries that combine
// session temp tables with permanent RF3 cluster tables).
func (s *postgresSession) tryPrepareTemp(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
	queryParameterTypes []query.ParameterType,
	columnTypes []sqlast.SQLType,
) (pgwire.BackendStatement, bool, error) {
	if parsed == nil {
		return nil, false, nil
	}
	switch parsed.Kind {
	case sqlast.KindCreateTable:
		if parsed.CreateTable == nil || !parsed.CreateTable.Temporary {
			return nil, false, nil
		}
		if parsed.CreateTable.AsQuery != nil {
			_, permRefs := s.partitionSelectRefs(parsed.CreateTable.AsQuery)
			if len(permRefs) > 0 {
				st, err := s.prepareHybridTempCTAS(ctx, text, parsed.CreateTable, parameterTypes)
				return st, true, err
			}
		}
		st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
		return st, true, err

	case sqlast.KindDropTable:
		if parsed.DropTable != nil && s.isTempTableRef(parsed.DropTable.Table) {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		return nil, false, nil

	case sqlast.KindTruncate:
		if parsed.Truncate == nil {
			return nil, false, nil
		}
		tables := parsed.Truncate.Tables
		if len(tables) == 0 && parsed.Truncate.Table != "" {
			tables = []string{parsed.Truncate.Table}
		}
		tempCount := 0
		for _, name := range tables {
			if s.isTempTableRef(name) {
				tempCount++
			}
		}
		if tempCount == 0 {
			return nil, false, nil
		}
		if tempCount != len(tables) {
			return nil, true, errors.New("gateway: TRUNCATE cannot mix permanent and temporary tables in one statement")
		}
		st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
		return st, true, err

	case sqlast.KindAlterTable:
		if parsed.AlterTable != nil && s.isTempTableRef(parsed.AlterTable.Table) {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		return nil, false, nil

	case sqlast.KindCreateIndex:
		if parsed.CreateIndex != nil && s.isTempTableRef(parsed.CreateIndex.Table) {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		return nil, false, nil

	case sqlast.KindDropIndex:
		if parsed.DropIndex != nil &&
			((s.tempSession != nil && s.tempSession.HasTempIndex(parsed.DropIndex.Name, parsed.DropIndex.Table)) ||
				strings.HasPrefix(parsed.DropIndex.Table, "pg_temp.")) {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		return nil, false, nil

	case sqlast.KindInsert:
		if parsed.Insert == nil {
			return nil, false, nil
		}
		targetTemp := s.isTempTableRef(parsed.Insert.Table)
		if parsed.Insert.Source == nil {
			if !targetTemp {
				return nil, false, nil
			}
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		srcTemp, srcPerm := s.partitionSelectRefs(parsed.Insert.Source)
		if targetTemp && len(srcPerm) == 0 {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		if targetTemp && len(srcPerm) > 0 {
			st, err := s.prepareHybridInsertToTemp(ctx, text, parsed, parameterTypes)
			return st, true, err
		}
		if !targetTemp && len(srcTemp) > 0 {
			st, err := s.prepareHybridInsertToPerm(ctx, text, parsed, parameterTypes)
			return st, true, err
		}
		return nil, false, nil

	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return nil, false, nil
		}
		targetTemp := s.isTempTableRef(parsed.Update.Table)
		if !targetTemp {
			return nil, false, nil
		}
		_, fltPerm := s.partitionSelectRefs(parsed.Update.Filter)
		if len(fltPerm) == 0 {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		return nil, true, sqlast.NewFeatureNotSupportedError(text, 0, "UPDATE on a temporary table referencing permanent cluster tables is not supported")

	case sqlast.KindDelete:
		if parsed.Delete == nil {
			return nil, false, nil
		}
		targetTemp := s.isTempTableRef(parsed.Delete.Table)
		if !targetTemp {
			return nil, false, nil
		}
		_, fltPerm := s.partitionSelectRefs(parsed.Delete.Filter)
		if len(fltPerm) == 0 {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		return nil, true, sqlast.NewFeatureNotSupportedError(text, 0, "DELETE on a temporary table referencing permanent cluster tables is not supported")

	case sqlast.KindSelect:
		if parsed.Select == nil {
			return nil, false, nil
		}
		tempRefs, permRefs := s.partitionSelectRefs(parsed.Select)
		if len(tempRefs) == 0 {
			return nil, false, nil
		}
		if len(permRefs) == 0 {
			st, err := s.prepareDirectTemp(ctx, text, parameterTypes)
			return st, true, err
		}
		st, err := s.prepareHybridSelect(ctx, text, parsed, tempRefs, permRefs, queryParameterTypes, columnTypes)
		return st, true, err
	}
	return nil, false, nil
}

// --- 1. Direct Session-Private Temp Statement --------------------------------

type gatewayTempDirectStatement struct {
	session  *postgresSession
	prepared *driver.Prepared
	closed   bool
}

func (s *postgresSession) prepareDirectTemp(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	ts, err := s.ensureTempSession(ctx)
	if err != nil {
		return nil, err
	}
	var prep *driver.Prepared
	if len(parameterTypes) != 0 {
		prep, err = ts.PrepareWithParameterTypes(ctx, text, parameterTypes)
	} else {
		prep, err = ts.Prepare(ctx, text)
	}
	if err != nil {
		return nil, err
	}
	st := &gatewayTempDirectStatement{session: s, prepared: prep}
	s.statements[st] = struct{}{}
	return st, nil
}

func (p *gatewayTempDirectStatement) Kind() sqlast.Kind { return p.prepared.Kind() }
func (p *gatewayTempDirectStatement) ReturnsRows() bool { return p.prepared.ReturnsRows() }
func (p *gatewayTempDirectStatement) NumParams() int    { return p.prepared.NumParams() }
func (p *gatewayTempDirectStatement) ParamKind(i int) driver.ParamKind {
	return p.prepared.ParamKind(i)
}
func (p *gatewayTempDirectStatement) ParamPosition(i int) int { return p.prepared.ParamPosition(i) }
func (p *gatewayTempDirectStatement) ParamType(i int) driver.ParamType {
	return p.prepared.ParamType(i)
}
func (p *gatewayTempDirectStatement) ParamTypePosition(i int) int {
	return p.prepared.ParamTypePosition(i)
}
func (p *gatewayTempDirectStatement) ParamTypeTargetDefault(i int) bool {
	return p.prepared.ParamTypeTargetDefault(i)
}
func (p *gatewayTempDirectStatement) Columns() []string { return p.prepared.Columns() }
func (p *gatewayTempDirectStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return p.prepared.AppendSchema(dst)
}
func (p *gatewayTempDirectStatement) SessionLocal() bool     { return true }
func (p *gatewayTempDirectStatement) ReusableForParse() bool { return false }

func (p *gatewayTempDirectStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, distributedtxn.ErrTransactionExpired
	}
	before := s.tempCatalogEpoch()
	res, err := p.prepared.Exec(ctx, args)
	if s.tempCatalogEpoch() != before {
		s.invalidateCachesOnTempChange()
	}
	return res, err
}

func (p *gatewayTempDirectStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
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
	before := s.tempCatalogEpoch()
	cur, err := p.prepared.Query(ctx, args)
	if s.tempCatalogEpoch() != before {
		s.invalidateCachesOnTempChange()
	}
	if err != nil {
		return err
	}
	if err := rows.SetMaterialized(cur.Snapshot(), cur.Close); err != nil {
		_ = cur.Close()
		return err
	}
	return nil
}

func (p *gatewayTempDirectStatement) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	delete(p.session.statements, p)
	if p.prepared != nil {
		err := p.prepared.Close()
		p.prepared = nil
		return err
	}
	return nil
}

// --- 2. Hybrid SELECT (JOIN / Subquery / CTE across RF3 perm + temp) ---------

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
	tree        *sqlast.SelectStmt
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
				tempCols[i], _ = lookupCoordinatorLiveTable(live, ref)
			}
			permCols = make([][]string, len(permRefs))
			tempScratch = make([]driver.TempTableBatchScratch, len(tempRefs))
			permBatches = make([]hybridPermBatchScratch, len(permRefs))
			permColBuf = make([][][]query.Cell, len(permRefs))
			permSQL = make([]string, len(permRefs))
			for i, permRef := range permRefs {
				cols, _ := lookupCoordinatorLiveTable(live, permRef)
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
		tree:        tree,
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

// --- 3. Hybrid INSERT INTO perm SELECT ... FROM temp (Staging ETL) -----------

type gatewayHybridInsertStatement struct {
	session          *postgresSession
	text             string
	targetTable      string
	targetIsTemp     bool
	insertColumns    []string
	sourceSQL        string
	sourceStmt       pgwire.BackendStatement
	onConflictClause string
	returningClause  string
	returningStmt    *query.Statement
	params           int
	argScratch       []any
	sqlScratch       []byte
	closed           bool
}

func (s *postgresSession) prepareHybridInsertToPerm(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
		return nil, err
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if err := s.validatePermanentTablesExist(ctx, []string{parsed.Insert.Table}); err != nil {
		return nil, err
	}
	return s.buildHybridInsertStatement(ctx, text, parsed, parameterTypes, false)
}

func (s *postgresSession) prepareHybridInsertToTemp(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if s.tempSession == nil || !s.tempSession.HasTempTable(parsed.Insert.Table) {
		return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, parsed.Insert.Table)
	}
	return s.buildHybridInsertStatement(ctx, text, parsed, parameterTypes, true)
}

func (s *postgresSession) buildHybridInsertStatement(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
	targetIsTemp bool,
) (pgwire.BackendStatement, error) {
	ins := parsed.Insert
	sourceSQL, err := extractInsertSelectSource(text, ins)
	if err != nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "INSERT ... SELECT source could not be extracted")
	}
	srcStmt, err := s.prepare(ctx, sourceSQL, parameterTypes)
	if err != nil {
		return nil, err
	}
	var retStmt *query.Statement
	if parsed.ReturnsRows() {
		retStmt, err = query.PrepareParsedStatement(text, statementReturningSelect(parsed))
		if err != nil {
			_ = srcStmt.Close()
			return nil, err
		}
	}
	var insertCols []string
	if len(ins.Columns) > 0 {
		insertCols = make([]string, len(ins.Columns))
		for i, c := range ins.Columns {
			insertCols[i] = strings.Clone(c.Spec())
		}
	}
	var onConflictClause, returningClause string
	if ins.Returning != nil {
		if retIdx := findTopLevelKeyword(strings.ToUpper(text[ins.SourcePos:]), "RETURNING"); retIdx >= 0 {
			returningClause = strings.TrimSuffix(strings.TrimSpace(text[ins.SourcePos+retIdx:]), ";")
		}
	}
	if ins.OnConflictPos > 0 && ins.OnConflictPos < len(text) {
		end := len(text)
		if ins.Returning != nil {
			if retIdx := findTopLevelKeyword(strings.ToUpper(text[ins.OnConflictPos:]), "RETURNING"); retIdx >= 0 {
				end = ins.OnConflictPos + retIdx
			}
		}
		onConflictClause = strings.TrimSuffix(strings.TrimSpace(text[ins.OnConflictPos:end]), ";")
	}

	st := &gatewayHybridInsertStatement{
		session:          s,
		text:             text,
		targetTable:      ins.Table,
		targetIsTemp:     targetIsTemp,
		insertColumns:    insertCols,
		sourceSQL:        sourceSQL,
		sourceStmt:       srcStmt,
		onConflictClause: onConflictClause,
		returningClause:  returningClause,
		returningStmt:    retStmt,
		params:           parsed.Params(),
	}
	s.statements[st] = struct{}{}
	return st, nil
}

func (p *gatewayHybridInsertStatement) Kind() sqlast.Kind { return sqlast.KindInsert }
func (p *gatewayHybridInsertStatement) ReturnsRows() bool { return p.returningStmt != nil }
func (p *gatewayHybridInsertStatement) NumParams() int    { return p.params }
func (p *gatewayHybridInsertStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.params {
		return driver.ParamInvalid
	}
	return p.sourceStmt.ParamKind(i)
}
func (p *gatewayHybridInsertStatement) ParamPosition(i int) int { return p.sourceStmt.ParamPosition(i) }
func (p *gatewayHybridInsertStatement) Columns() []string {
	if p.returningStmt == nil {
		return nil
	}
	return p.returningStmt.Columns()
}
func (p *gatewayHybridInsertStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.returningStmt == nil {
		return dst
	}
	return p.returningStmt.AppendSchema(dst)
}
func (p *gatewayHybridInsertStatement) SessionLocal() bool     { return true }
func (p *gatewayHybridInsertStatement) ReusableForParse() bool { return false }
func (p *gatewayHybridInsertStatement) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	if p.sourceStmt != nil {
		_ = p.sourceStmt.Close()
		p.sourceStmt = nil
	}
	if p.returningStmt != nil {
		p.returningStmt.Release()
		p.returningStmt = nil
	}
	delete(p.session.statements, p)
	return nil
}

func (p *gatewayHybridInsertStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if p.returningStmt != nil {
		return driver.Result{}, errors.New("gateway: INSERT RETURNING returns rows; use QueryInto")
	}
	return p.run(ctx, args, nil)
}

func (p *gatewayHybridInsertStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if p.returningStmt == nil {
		return errors.New("gateway: INSERT returns no rows; use Exec")
	}
	_, err := p.run(ctx, args, rows)
	return err
}

func (p *gatewayHybridInsertStatement) run(ctx context.Context, args []any, retRows *pgwire.BackendRows) (driver.Result, error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, distributedtxn.ErrTransactionExpired
	}

	var srcRows pgwire.BackendRows
	if err := p.sourceStmt.QueryInto(ctx, args, &srcRows); err != nil {
		return driver.Result{}, err
	}
	srcCols := p.sourceStmt.Columns()
	ncols := len(srcCols)
	if len(p.insertColumns) > 0 && ncols != len(p.insertColumns) {
		_ = srcRows.Close()
		return driver.Result{}, fmt.Errorf("gateway: INSERT column count (%d) does not match SELECT column count (%d)", len(p.insertColumns), ncols)
	}
	wholeDoc := len(p.insertColumns) == 0 && ncols == 1 && srcCols[0] == sqlast.DocumentColumn
	var numRows int
	var err error
	numRows, p.argScratch, err = collectHybridQueryArgsInto(p.argScratch[:0], &srcRows, ncols, wholeDoc)
	if err != nil {
		return driver.Result{}, err
	}
	flatArgs := p.argScratch

	if numRows == 0 {
		if retRows != nil {
			empty := &query.Result{Columns: make([]query.ResultColumn, len(p.returningStmt.Columns()))}
			for i, col := range p.returningStmt.Columns() {
				empty.Columns[i] = query.ResultColumn{Header: col}
			}
			cur, err := query.NewResultCursor(empty)
			if err != nil {
				return driver.Result{}, err
			}
			if err := retRows.SetMaterialized(cur, nil); err != nil {
				return driver.Result{}, err
			}
		}
		return driver.Result{RowsAffected: 0}, nil
	}

	p.sqlScratch = appendParameterizedInsertSQL(p.sqlScratch[:0], p.targetTable, p.insertColumns, numRows, ncols, p.onConflictClause, p.returningClause)
	builtSQL := byteview.String(p.sqlScratch)
	var targetStmt pgwire.BackendStatement
	if p.targetIsTemp {
		targetStmt, err = s.prepareDirectTemp(ctx, builtSQL, nil)
	} else {
		targetStmt, err = s.prepare(ctx, builtSQL, nil)
	}
	if err != nil {
		return driver.Result{}, err
	}
	defer targetStmt.Close()

	if retRows != nil {
		if err := targetStmt.QueryInto(ctx, flatArgs, retRows); err != nil {
			return driver.Result{}, err
		}
		return driver.Result{RowsAffected: int64(numRows)}, nil
	}
	return targetStmt.Exec(ctx, flatArgs)
}

// --- 4. Hybrid CREATE TEMP TABLE ... AS SELECT ... FROM perm -----------------

type gatewayHybridTempCTASStatement struct {
	session    *postgresSession
	ct         *sqlast.CreateTableStmt
	sourceStmt pgwire.BackendStatement
	params     int
	argScratch []any
	sqlScratch []byte
	closed     bool
}

func (s *postgresSession) prepareHybridTempCTAS(
	ctx context.Context,
	text string,
	ct *sqlast.CreateTableStmt,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if ct == nil || ct.AsQuerySQL == "" {
		return nil, errors.New("gateway: CREATE TEMP TABLE AS requires a SELECT query")
	}
	srcStmt, err := s.prepare(ctx, ct.AsQuerySQL, parameterTypes)
	if err != nil {
		return nil, err
	}
	ctCopy := *ct
	ctCopy.Table = strings.Clone(ct.Table)
	ctCopy.AsQuerySQL = strings.Clone(ct.AsQuerySQL)
	st := &gatewayHybridTempCTASStatement{
		session:    s,
		ct:         &ctCopy,
		sourceStmt: srcStmt,
		params:     srcStmt.NumParams(),
	}
	s.statements[st] = struct{}{}
	return st, nil
}

func (p *gatewayHybridTempCTASStatement) Kind() sqlast.Kind { return sqlast.KindCreateTable }
func (p *gatewayHybridTempCTASStatement) ReturnsRows() bool { return false }
func (p *gatewayHybridTempCTASStatement) NumParams() int    { return p.params }
func (p *gatewayHybridTempCTASStatement) ParamKind(i int) driver.ParamKind {
	return p.sourceStmt.ParamKind(i)
}
func (p *gatewayHybridTempCTASStatement) ParamPosition(i int) int {
	return p.sourceStmt.ParamPosition(i)
}
func (p *gatewayHybridTempCTASStatement) Columns() []string { return nil }
func (p *gatewayHybridTempCTASStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return dst
}
func (p *gatewayHybridTempCTASStatement) SessionLocal() bool     { return true }
func (p *gatewayHybridTempCTASStatement) ReusableForParse() bool { return false }
func (p *gatewayHybridTempCTASStatement) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return errors.New("gateway: CREATE TEMP TABLE AS returns no rows; use Exec")
}
func (p *gatewayHybridTempCTASStatement) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	if p.sourceStmt != nil {
		_ = p.sourceStmt.Close()
		p.sourceStmt = nil
	}
	delete(p.session.statements, p)
	return nil
}

func (p *gatewayHybridTempCTASStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.txReadOnly && s.state == driver.SessionInTransaction {
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	ts, err := s.ensureTempSession(ctx)
	if err != nil {
		return driver.Result{}, err
	}
	if ts.HasTempTable(p.ct.Table) {
		if p.ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, p.ct.Table)
	}

	var srcRows pgwire.BackendRows
	if err := p.sourceStmt.QueryInto(ctx, args, &srcRows); err != nil {
		return driver.Result{}, err
	}
	cols := p.sourceStmt.Columns()
	if len(cols) == 0 {
		_ = srcRows.Close()
		return driver.Result{}, errors.New("gateway: CREATE TEMP TABLE AS SELECT produced no columns")
	}
	wholeDoc := len(cols) == 1 && cols[0] == sqlast.DocumentColumn
	var numRows int
	numRows, p.argScratch, err = collectHybridQueryArgsInto(p.argScratch[:0], &srcRows, len(cols), wholeDoc)
	if err != nil {
		return driver.Result{}, err
	}
	flatArgs := p.argScratch

	// Build CREATE TEMP TABLE statement. If autocommit & ON COMMIT DROP,
	// apply directly (no rows survive anyway).
	var createSB strings.Builder
	createSB.WriteString("CREATE TEMP TABLE ")
	if p.ct.IfNotExists {
		createSB.WriteString("IF NOT EXISTS ")
	}
	createSB.WriteString(quoteSQLIdentifier(p.ct.Table))
	if !wholeDoc {
		createSB.WriteString(" (")
		for i, col := range cols {
			if i > 0 {
				createSB.WriteString(", ")
			}
			createSB.WriteString(quoteSQLIdentifier(col))
			createSB.WriteString(" ANY")
		}
		createSB.WriteByte(')')
	}
	if p.ct.OnCommit != sqlast.OnCommitPreserveRows {
		createSB.WriteString(" ON COMMIT ")
		createSB.WriteString(p.ct.OnCommit.String())
	}

	createPrep, err := ts.Prepare(ctx, createSB.String())
	if err != nil {
		return driver.Result{}, err
	}
	_, err = createPrep.Exec(ctx, nil)
	_ = createPrep.Close()
	if err != nil {
		return driver.Result{}, err
	}
	s.invalidateCachesOnTempChange()

	if numRows == 0 || !ts.HasTempTable(p.ct.Table) {
		return driver.Result{RowsAffected: int64(numRows)}, nil
	}

	var insCols []string
	if !wholeDoc {
		insCols = cols
	}
	p.sqlScratch = appendParameterizedInsertSQL(p.sqlScratch[:0], p.ct.Table, insCols, numRows, len(cols), "", "")
	insPrep, err := ts.Prepare(ctx, byteview.String(p.sqlScratch))
	if err != nil {
		return driver.Result{}, err
	}
	res, err := insPrep.Exec(ctx, flatArgs)
	_ = insPrep.Close()
	return res, err
}

func collectHybridQueryArgsInto(dst []any, rows *pgwire.BackendRows, ncols int, wholeDoc bool) (int, []any, error) {
	flat := dst[:0]
	count := 0
	for rows.Next() {
		for ci := 0; ci < ncols; ci++ {
			val, err := queryCellToDriverArg(rows.Cell(ci), wholeDoc)
			if err != nil {
				_ = rows.Close()
				return 0, flat, err
			}
			flat = append(flat, val)
		}
		count++
	}
	if err := rows.Close(); err != nil {
		return 0, flat, err
	}
	return count, flat, nil
}

func appendParameterizedInsertSQL(dst []byte, targetTable string, cols []string, numRows, ncols int, onConflict, returning string) []byte {
	dst = append(dst[:0], "INSERT INTO "...)
	if strings.HasPrefix(targetTable, "pg_temp.") {
		dst = append(dst, "pg_temp."...)
		dst = appendQuotedSQLIdentifier(dst, strings.TrimPrefix(targetTable, "pg_temp."))
	} else {
		dst = appendQuotedSQLIdentifier(dst, targetTable)
	}
	if len(cols) > 0 {
		dst = append(dst, " ("...)
		for i, col := range cols {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			dst = appendQuotedSQLIdentifier(dst, col)
		}
		dst = append(dst, ')')
	}
	dst = append(dst, " VALUES "...)
	for ri := 0; ri < numRows; ri++ {
		if ri > 0 {
			dst = append(dst, ", "...)
		}
		dst = append(dst, '(')
		for ci := 0; ci < ncols; ci++ {
			if ci > 0 {
				dst = append(dst, ", "...)
			}
			dst = append(dst, '?')
		}
		dst = append(dst, ')')
	}
	if onConflict != "" {
		dst = append(dst, ' ')
		dst = append(dst, onConflict...)
	}
	if returning != "" {
		dst = append(dst, ' ')
		dst = append(dst, returning...)
	}
	return dst
}

func appendQuotedSQLIdentifier(dst []byte, name string) []byte {
	dst = append(dst, '"')
	for i := 0; i < len(name); i++ {
		if name[i] == '"' {
			dst = append(dst, '"', '"')
		} else {
			dst = append(dst, name[i])
		}
	}
	return append(dst, '"')
}

func queryCellToDriverArg(cell query.Cell, wholeDoc bool) (any, error) {
	if cell.IsNull() {
		return nil, nil
	}
	if wholeDoc {
		return append([]byte(nil), cell.JSON()...), nil
	}
	switch cell.Kind() {
	case query.TypeNull:
		return nil, nil
	case query.TypeBool:
		b, _ := cell.Bool()
		return b, nil
	case query.TypeNumber:
		return query.Number(string(cell.JSON())), nil
	case query.TypeString:
		var s string
		if err := vibejson.Unmarshal(cell.JSON(), &s); err != nil {
			return nil, err
		}
		return s, nil
	case query.TypeJSON:
		return vibejson.RawValue{Src: append([]byte(nil), cell.JSON()...)}, nil
	default:
		return string(cell.JSON()), nil
	}
}

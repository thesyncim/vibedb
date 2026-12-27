package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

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
				st, err := s.prepareHybridTempCTAS(ctx, parsed.CreateTable, parameterTypes)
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

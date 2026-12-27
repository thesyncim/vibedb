package gateway

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

type postgresAnalyzeStatement struct {
	session *postgresSession
	table   string
	columns []string
	closed  bool
}

// Resolve again at execution because a view can change after prepare.
func (b *PostgreSQLBackend) analyzeTarget(table string, columns []string) (string, error) {
	if b == nil || table == "" {
		return table, nil
	}
	info, ok := b.viewRegistry().lookupRelation(table)
	if !ok {
		return table, nil
	}
	if !info.Materialized {
		return "", fmt.Errorf("%w: cannot analyze view %q", driver.ErrWrongObjectType, table)
	}
	if !info.Populated {
		return "", fmt.Errorf("%w: materialized view %q has not been populated", driver.ErrMaterializedViewNotPopulated, table)
	}
	for _, col := range columns {
		if col == clusterMatViewRowIDColumn {
			return "", fmt.Errorf("%w: column %q of relation %q does not exist", query.ErrUndefinedColumn, col, table)
		}
	}
	return info.BackingTable, nil
}

func (s *postgresSession) prepareAnalyze(
	ctx context.Context,
	stmt *sqlast.AnalyzeStmt,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead | serviceauthz.CapabilitySchema); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, ErrMalformedRequest
	}
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil, ErrNoCatalog
	}
	if stmt.Table != "" {
		analyzeTarget, err := s.backend.analyzeTarget(stmt.Table, stmt.Columns)
		if err != nil {
			return nil, err
		}
		snap, err := s.backend.Executor.snapshotForTableWithRefresh(ctx, analyzeTarget)
		if err != nil {
			return nil, err
		}
		if err := validateClusterAnalyzeColumns(snap, analyzeTarget, stmt.Columns); err != nil {
			return nil, err
		}
	}
	cols := make([]string, len(stmt.Columns))
	for i, c := range stmt.Columns {
		cols[i] = strings.Clone(c)
	}
	p := &postgresAnalyzeStatement{
		session: s,
		table:   strings.Clone(stmt.Table),
		columns: cols,
	}
	s.statements[p] = struct{}{}
	return p, nil
}

func (e *Executor) snapshotForTableWithRefresh(ctx context.Context, table string) (*Snapshot, error) {
	if e == nil || e.catalog == nil {
		return nil, ErrNoCatalog
	}
	snap := e.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	if _, _, _, ok := snap.plannerTableFor(table); ok {
		return snap, nil
	}
	if e.refresh != nil {
		refreshCtx, cancel := tightenTimeout(ctx, e.profileFor(ClassBatch).GlobalDeadline)
		refreshErr := e.refreshAfterCatalogMiss(refreshCtx, snap.Generation())
		cancel()
		if refreshErr == nil {
			if refreshed := e.catalog.Current(); refreshed != nil {
				if _, _, _, ok := refreshed.plannerTableFor(table); ok {
					return refreshed, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
}

func (p *postgresAnalyzeStatement) Kind() sqlast.Kind               { return sqlast.KindAnalyze }
func (p *postgresAnalyzeStatement) ReturnsRows() bool               { return false }
func (p *postgresAnalyzeStatement) NumParams() int                  { return 0 }
func (p *postgresAnalyzeStatement) ParamKind(int) driver.ParamKind  { return driver.ParamInvalid }
func (p *postgresAnalyzeStatement) ParamPosition(int) int           { return 0 }
func (p *postgresAnalyzeStatement) ParamType(int) driver.ParamType  { return driver.ParamTypeInvalid }
func (p *postgresAnalyzeStatement) ParamTypePosition(int) int       { return -1 }
func (p *postgresAnalyzeStatement) ParamTypeTargetDefault(int) bool { return false }
func (p *postgresAnalyzeStatement) ReusableForParse() bool          { return false }
func (p *postgresAnalyzeStatement) Columns() []string               { return nil }
func (p *postgresAnalyzeStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return dst
}
func (p *postgresAnalyzeStatement) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return fmt.Errorf("gateway: ANALYZE returns no rows")
}

func (p *postgresAnalyzeStatement) Close() error {
	p.closed = true
	if p.session != nil {
		delete(p.session.statements, p)
	}
	return nil
}

func (p *postgresAnalyzeStatement) Exec(ctx context.Context, args []any) (result driver.Result, resultErr error) {
	s := p.session
	if p.closed || s == nil || s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.txReadOnly || (s.distTx != nil && s.distTx.ReadOnly()) {
		return driver.Result{}, fmt.Errorf("%w: cannot execute ANALYZE in a read-only transaction", driver.ErrReadOnlyTransaction)
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, driver.ErrDDLInTransaction
	}
	if len(args) != 0 {
		return driver.Result{}, ErrPlanParameters
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, err
	}
	if s.flag.Canceled() {
		return driver.Result{}, query.ErrCanceled
	}
	jobCtx, j, startErr := s.backend.jobs.Begin(ctx, s.sessionUser, p.table, "ANALYZE")
	if startErr != nil {
		return driver.Result{}, startErr
	}
	ctx = jobCtx
	defer func() { resultErr = j.Complete(ctx, resultErr) }()
	if e := SealSchemaJob(ctx); e != nil {
		return driver.Result{}, e
	}
	analyzeTarget, err := s.backend.analyzeTarget(p.table, nil)
	if err != nil {
		return driver.Result{}, err
	}

	stmtCtx, err := s.beginStatement(ctx)
	if err != nil {
		return driver.Result{}, err
	}
	defer s.endStatement()

	if _, err := s.backend.Executor.Analyze(stmtCtx, analyzeTarget, p.columns); err != nil {
		return driver.Result{}, s.statementError(postgresReadFailure(stmtCtx, err))
	}
	if s.backend.StatsStore != nil {
		if saveErr := s.backend.StatsStore.Save(stmtCtx, s.backend.Executor.catalog.LiveStatisticsDescriptors()); saveErr != nil {
			return driver.Result{}, s.statementError(saveErr)
		}
	}
	return driver.Result{}, nil
}

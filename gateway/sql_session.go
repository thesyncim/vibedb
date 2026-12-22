package gateway

import (
	"context"
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

// SQLSession runs the gateway's authorized SQL plans directly. It owns a
// single result lease. Like an embedded session, use it from one goroutine.
type SQLSession struct {
	session       *postgresSession
	plans         map[*sqlPlan]struct{}
	current, last *sqlPlan
	lastText      string
}

// OpenSession opens a native SQL session on this coordinator. The caller must
// authenticate identity before passing it here. Authorization, routing and
// transaction policy are identical to the gateway backend's NewSession.
func (b *PostgreSQLBackend) OpenSession(ctx context.Context, id pgwire.SessionIdentity) (*SQLSession, error) {
	session, err := b.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	p := session.(*postgresSession)
	p.exclusive = true
	return &SQLSession{session: p, plans: make(map[*sqlPlan]struct{})}, nil
}

// SetIntermediateLimit configures the same byte budget used by embedded
// sessions. Zero restores the default and -1 disables the session limit.
func (s *SQLSession) SetIntermediateLimit(bytes int64) error {
	if s.State() == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.current != nil {
		return driver.ErrCursorOpen
	}
	if s.State() != driver.SessionIdle {
		return driver.ErrTransactionActive
	}
	if bytes < -1 {
		return ErrResultLimit
	}
	s.session.intermediate = bytes
	return nil
}

func (s *SQLSession) State() driver.SessionState {
	if s == nil || s.session == nil {
		return driver.SessionClosed
	}
	return s.session.State()
}

func (s *SQLSession) ready(ctx context.Context) error {
	if s.State() == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.current != nil {
		return driver.ErrCursorOpen
	}
	if ctx == nil {
		return errors.New("vibedb: nil context")
	}
	return ctx.Err()
}

func (s *SQLSession) Close() error {
	if s.State() == driver.SessionClosed {
		return nil
	}
	var err error
	for p := range s.plans {
		if e := p.handle.Close(); e != nil {
			err = errors.Join(err, e)
		}
	}
	err = errors.Join(err, s.session.Close())
	s.session = nil
	return err
}

func (s *SQLSession) Prepare(ctx context.Context, text string) (*driver.Prepared, error) {
	p, err := s.prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	return p.handle, nil
}

func (s *SQLSession) prepare(ctx context.Context, text string) (*sqlPlan, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	statement, err := s.session.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	p := &sqlPlan{BackendStatement: statement, owner: s}
	p.handle = driver.NewBackendPrepared(p)
	s.plans[p] = struct{}{}
	return p, nil
}

func (s *SQLSession) PrepareInsert(ctx context.Context, table string, cols ...string) (*driver.Prepared, error) {
	text, err := driver.InsertSQL(table, cols...)
	if err != nil {
		return nil, err
	}
	return s.Prepare(ctx, text)
}

func (s *SQLSession) Exec(ctx context.Context, text string, args ...any) (driver.Result, error) {
	p, err := s.Prepare(ctx, text)
	if err != nil {
		return driver.Result{}, err
	}
	res, err := p.Exec(ctx, args)
	if e := p.Close(); e != nil {
		err = errors.Join(err, e)
	}
	return res, err
}

func (s *SQLSession) Query(ctx context.Context, text string, args ...any) (*driver.Cursor, error) {
	c := new(driver.Cursor)
	if err := s.QueryInto(ctx, text, args, c); err != nil {
		return nil, err
	}
	return c, nil
}

func (s *SQLSession) QueryInto(ctx context.Context, text string, args []any, dst *driver.Cursor) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if p := s.last; p != nil {
		if s.lastText == text && p.reusable() {
			return p.handle.QueryInto(ctx, args, dst)
		}
		if err := p.handle.Close(); err != nil {
			return err
		}
	}
	p, err := s.prepare(ctx, text)
	if err != nil {
		return err
	}
	if len(text) <= 2048 && p.reusable() {
		s.last, s.lastText = p, strings.Clone(text)
	} else {
		p.once = true
	}
	if err = p.handle.QueryInto(ctx, args, dst); err != nil {
		if e := p.handle.Close(); e != nil {
			return errors.Join(err, e)
		}
	}
	return err
}

type sqlPlan struct {
	sets []string
	pgwire.BackendStatement
	owner  *SQLSession
	handle *driver.Prepared
	rows   pgwire.BackendRows
	once   bool
}

func (p *sqlPlan) reusable() bool {
	if p.owner.State() != driver.SessionIdle {
		return false
	}
	st, ok := planOf(p.BackendStatement).(*postgresStatement)
	return ok && (st.ReusableForParse() || st.local && !st.explain && !st.txDDLLocal && len(st.virtualCatalogDeps) == 0)
}

func (p *sqlPlan) QuerySnapshot(ctx context.Context, args []any) (query.Cursor, error) {
	if err := p.owner.ready(ctx); err != nil {
		return query.Cursor{}, err
	}
	mark := p.owner.session.portals.Mark()
	if err := p.BackendStatement.QueryInto(ctx, args, &p.rows); err != nil {
		return query.Cursor{}, err
	}
	if p.owner.session.portals.Mark() > mark {
		p.sets = p.owner.session.portals.AppendBorrowedNamesSince(p.sets[:0], mark)
	}
	p.owner.current = p
	return p.rows.Snapshot(), nil
}

func (p *sqlPlan) PendingResultSets() []string { return p.sets }

func (p *sqlPlan) FetchResultSet(ctx context.Context, name string) (query.Cursor, []string, []query.OutputColumn, error) {
	if err := p.rows.Close(); err != nil {
		return query.Cursor{}, nil, nil, err
	}
	// The outstanding result holds SQLSession.current until ReleaseRows.
	// No command can close or replace these portals while the caller reads
	// them, so no prepared FETCH plan or copies of its metadata are needed.
	s := p.owner.session
	cmd := driver.PortalCommand{Name: name, All: true}
	cols, err := cmd.Columns(&s.portals)
	if err != nil {
		return query.Cursor{}, nil, nil, err
	}
	f := postgresPortal{session: s, cmd: cmd, columns: cols, schema: cmd.Schema(&s.portals)}
	if err = f.QueryInto(ctx, nil, &p.rows); err != nil {
		return query.Cursor{}, nil, nil, err
	}
	return p.rows.Snapshot(), f.columns, f.schema, nil
}

func (p *sqlPlan) ReleaseRows() error {
	clear(p.sets)
	p.sets = p.sets[:0]
	p.owner.current = nil
	err := p.rows.Close()
	if p.once {
		p.once = false
		if e := p.handle.Close(); e != nil {
			err = errors.Join(err, e)
		}
	}
	return err
}

func (p *sqlPlan) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if err := p.owner.ready(ctx); err != nil {
		return driver.Result{}, err
	}
	return p.BackendStatement.Exec(ctx, args)
}
func (p *sqlPlan) Close() error {
	if p.owner.last == p {
		p.owner.last, p.owner.lastText = nil, ""
	}
	delete(p.owner.plans, p)
	return p.BackendStatement.Close()
}
func (p *sqlPlan) ParamType(i int) driver.ParamType {
	if i < 0 || i >= p.NumParams() {
		return driver.ParamTypeInvalid
	}
	if t, ok := p.BackendStatement.(pgwire.BackendStatementParamTyper); ok {
		return t.ParamType(i)
	}
	return driver.ParamTypeUnspecified
}
func (p *sqlPlan) ParamTypePosition(i int) int {
	if t, ok := p.BackendStatement.(pgwire.BackendStatementParamTypePositioner); ok {
		return t.ParamTypePosition(i)
	}
	return -1
}
func (p *sqlPlan) ParamTypeTargetDefault(i int) bool {
	if t, ok := p.BackendStatement.(pgwire.BackendStatementParamTypeTargetDefaulter); ok {
		return t.ParamTypeTargetDefault(i)
	}
	return false
}
func (s *SQLSession) Begin(ctx context.Context, opts driver.TxOptions) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.session.Begin(ctx, opts)
}
func (s *SQLSession) Commit(ctx context.Context) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.session.Commit(ctx)
}
func (s *SQLSession) Rollback(ctx context.Context) error {
	if s.State() == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if ctx == nil {
		return errors.New("vibedb: nil context")
	}
	if plan := s.current; plan != nil {
		if err := plan.handle.CloseCursor(); err != nil {
			return errors.Join(err, s.session.Rollback(context.WithoutCancel(ctx)))
		}
	}
	return s.session.Rollback(context.WithoutCancel(ctx))
}
func (s *SQLSession) Savepoint(ctx context.Context, name string) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.session.Savepoint(ctx, name)
}
func (s *SQLSession) ReleaseSavepoint(ctx context.Context, name string) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.session.ReleaseSavepoint(ctx, name)
}
func (s *SQLSession) RollbackTo(ctx context.Context, name string) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.session.RollbackTo(ctx, name)
}
func (s *SQLSession) Tables(ctx context.Context) ([]driver.TableInfo, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	return s.session.Tables(ctx)
}

func (s *SQLSession) Jobs(ctx context.Context) ([]driver.JobInfo, error) {
	if s == nil || s.session == nil {
		return nil, driver.ErrSessionClosed
	}
	if ctx == nil {
		return nil, errors.New("vibedb: nil context")
	}
	return s.session.Jobs(ctx)
}
func (s *SQLSession) CancelJob(ctx context.Context, id uint64) (bool, error) {
	if s == nil || s.session == nil {
		return false, driver.ErrSessionClosed
	}
	if ctx == nil {
		return false, errors.New("vibedb: nil context")
	}
	return s.session.CancelJob(ctx, id)
}
func (s *postgresSession) Jobs(ctx context.Context) ([]driver.JobInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.backend.jobs.InspectWithBackups(ctx, s.sessionUser, s.capabilities&serviceauthz.CapabilityBackup != 0)
}
func (s *postgresSession) CancelJob(ctx context.Context, id uint64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.backend.jobs.CancelWithBackups(ctx, s.sessionUser, id, s.capabilities&serviceauthz.CapabilityBackup != 0)
}

func (s *postgresSession) BeginImport(ctx context.Context, table string) (context.Context, dbjob.Handle, error) {
	return s.backend.jobs.BeginDirect(ctx, s.sessionUser, dbjob.Spec{Kind: dbjob.Import, Table: table, Operation: "COPY FROM"})
}

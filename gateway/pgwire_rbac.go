package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	rbacCASMaxRetries     = 32
	rbacAuthLookupTimeout = 5 * time.Second
)

// clusterRBACManager coordinates durable CAS-backed SQL RBAC state and a
// lock-free immutable compiled evaluation cache across sessions and gateways.
type clusterRBACManager struct {
	store       driver.RBACStore
	sharedStore bool
	hasState    atomic.Bool
	compiled    atomic.Pointer[driver.CompiledRBAC]
	refreshMu   sync.Mutex
	now         func() time.Time
}

func newClusterRBACManager(store driver.RBACStore) *clusterRBACManager {
	shared := store != nil
	if store == nil {
		store = driver.NewMemoryRBACStore()
	}
	m := &clusterRBACManager{
		store:       store,
		sharedStore: shared,
		now:         func() time.Time { return time.Now().UTC() },
	}
	m.compiled.Store(driver.CompileRBAC(driver.RBACCatalogSnapshot{}))
	if shared {
		m.hasState.Store(true)
	}
	return m
}

func (b *PostgreSQLBackend) rbacManager() *clusterRBACManager {
	if b == nil {
		return nil
	}
	b.rbacOnce.Do(func() {
		b.rbac = newClusterRBACManager(b.RBACStore)
	})
	return b.rbac
}

// rbacEnabled reports whether RBAC wrapping/tracking is active on this backend
// (either a durable/replicated RBACStore was configured or at least one RBAC
// mutation has been applied in memory).
func (b *PostgreSQLBackend) rbacEnabled() bool {
	if b == nil {
		return false
	}
	if b.RBACStore != nil {
		return true
	}
	if b.rbac == nil {
		return false
	}
	return b.rbac.hasState.Load()
}

func (m *clusterRBACManager) currentTime() time.Time {
	if m != nil && m.now != nil {
		return m.now()
	}
	return time.Now().UTC()
}

// sync ensures m.compiled reflects the latest persisted generation in m.store.
// When backed by a shared/replicated store, it checks Generation(ctx) first
// and only reloads+recompiles when the CAS generation actually moved.
func (m *clusterRBACManager) sync(ctx context.Context) (*driver.CompiledRBAC, error) {
	if m == nil {
		return nil, nil
	}
	if !m.sharedStore {
		return m.compiled.Load(), nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	gen, err := m.store.Generation(ctx)
	if err != nil {
		return nil, err
	}
	if cur := m.compiled.Load(); cur != nil && cur.Generation() == gen {
		return cur, nil
	}
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if cur := m.compiled.Load(); cur != nil && cur.Generation() == gen {
		return cur, nil
	}
	snap, err := m.store.Load(ctx)
	if err != nil {
		return nil, err
	}
	compiled := driver.CompileRBAC(snap)
	m.compiled.Store(compiled)
	if compiled.HasRoles() || snap.Generation > 0 {
		m.hasState.Store(true)
	}
	return compiled, nil
}

// mutate runs fn against the latest persisted RBACCatalogSnapshot inside a
// bounded CAS retry loop, updating the local compiled cache immediately on
// commit.
func (m *clusterRBACManager) mutate(
	ctx context.Context,
	fn func(cur driver.RBACCatalogSnapshot) (driver.RBACCatalogSnapshot, bool, error),
) error {
	if m == nil {
		return errors.New("gateway: RBAC manager is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; attempt < rbacCASMaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		cur, err := m.store.Load(ctx)
		if err != nil {
			return err
		}
		next, changed, err := fn(cur)
		if err != nil {
			m.publishIfNewer(cur)
			return err
		}
		if !changed {
			m.publishIfNewer(cur)
			return nil
		}
		saved, casErr := m.store.SaveCAS(ctx, cur.Generation, next)
		if errors.Is(casErr, driver.ErrRBACCASConflict) {
			if saved.Generation > 0 {
				m.publishIfNewer(saved)
			}
			continue
		}
		if casErr != nil {
			return casErr
		}
		m.publish(saved)
		return nil
	}
	return fmt.Errorf("%w: exceeded %d retries", driver.ErrRBACCASConflict, rbacCASMaxRetries)
}

func (m *clusterRBACManager) publish(snap driver.RBACCatalogSnapshot) {
	compiled := driver.CompileRBAC(snap)
	m.compiled.Store(compiled)
	m.hasState.Store(true)
}

func (m *clusterRBACManager) publishIfNewer(snap driver.RBACCatalogSnapshot) {
	cur := m.compiled.Load()
	if cur != nil && cur.Generation() >= snap.Generation {
		return
	}
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	cur = m.compiled.Load()
	if cur != nil && cur.Generation() >= snap.Generation {
		return
	}
	m.compiled.Store(driver.CompileRBAC(snap))
	if snap.Generation > 0 {
		m.hasState.Store(true)
	}
}

// RBACSnapshot returns the latest durable RBACCatalogSnapshot from b's RBACStore.
func (b *PostgreSQLBackend) RBACSnapshot(ctx context.Context) (driver.RBACCatalogSnapshot, error) {
	if b == nil {
		return driver.RBACCatalogSnapshot{}, nil
	}
	compiled, err := b.rbacManager().sync(ctx)
	if err != nil {
		return driver.RBACCatalogSnapshot{}, err
	}
	if compiled == nil {
		return driver.RBACCatalogSnapshot{}, nil
	}
	return compiled.Snapshot(), nil
}

// SCRAMVerifierLookup returns a pgwire.SCRAM verifier lookup backed directly by
// this backend's cluster RBAC catalog (refreshing immediately from RBACStore).
func (b *PostgreSQLBackend) SCRAMVerifierLookup() func(user string) (pgwire.Verifier, bool) {
	return b.SCRAMVerifierLookupWithFallback(nil)
}

// SCRAMVerifierLookupWithFallback resolves SCRAM-SHA-256 verifiers from the
// live cluster RBAC catalog first, falling back to fallback for static
// non-RBAC users (such as operator-configured bootstrap accounts). If a role
// exists in the RBAC catalog but is NOLOGIN, expired, or has no password,
// authentication is refused without falling back.
func (b *PostgreSQLBackend) SCRAMVerifierLookupWithFallback(
	fallback func(user string) (pgwire.Verifier, bool),
) func(user string) (pgwire.Verifier, bool) {
	return func(user string) (pgwire.Verifier, bool) {
		if b != nil && user != "" {
			mgr := b.rbacManager()
			ctx, cancel := context.WithTimeout(context.Background(), rbacAuthLookupTimeout)
			compiled, err := mgr.sync(ctx)
			cancel()
			if err == nil && compiled != nil {
				if _, exists := compiled.Role(user); exists {
					hash, ok := compiled.CanAuthenticate(user, mgr.currentTime())
					if !ok {
						return pgwire.Verifier{}, false
					}
					v, perr := pgwire.ParseVerifier(hash)
					if perr != nil || !v.Valid() {
						return pgwire.Verifier{}, false
					}
					return v, true
				}
			}
		}
		if fallback != nil {
			return fallback(user)
		}
		return pgwire.Verifier{}, false
	}
}

// HasLoginRole reports whether user is an active, non-expired LOGIN role in
// this backend's cluster RBAC catalog.
func (b *PostgreSQLBackend) HasLoginRole(ctx context.Context, user string) bool {
	if b == nil || user == "" {
		return false
	}
	mgr := b.rbacManager()
	compiled, err := mgr.sync(ctx)
	if err != nil || compiled == nil {
		return false
	}
	r, ok := compiled.Role(user)
	if !ok || !r.CanLogin {
		return false
	}
	if r.ValidUntil != nil && mgr.currentTime().After(*r.ValidUntil) {
		return false
	}
	return true
}

func (b *PostgreSQLBackend) initSessionRole(ctx context.Context, user string) (loginRole, activeRole string, err error) {
	if b == nil || user == "" || !b.rbacEnabled() {
		return "", "", nil
	}
	mgr := b.rbacManager()
	compiled, err := mgr.sync(ctx)
	if err != nil {
		return "", "", err
	}
	if compiled == nil {
		return "", "", nil
	}
	if _, exists := compiled.Role(user); exists {
		return user, user, nil
	}
	return "", "", nil
}

// --- BackendSession optional RBAC interfaces ---------------------------------

// Roles implements pgwire.BackendRoleLister so pg_catalog.pg_roles and psql \du
// reflect the live cluster RBAC catalog.
func (s *postgresSession) Roles(ctx context.Context) ([]driver.RoleInfo, error) {
	if s == nil || s.state == driver.SessionClosed {
		return nil, driver.ErrSessionClosed
	}
	if s.backend == nil || !s.backend.rbacEnabled() {
		return nil, nil
	}
	compiled, err := s.backend.rbacManager().sync(ctx)
	if err != nil {
		return nil, err
	}
	if compiled == nil {
		return nil, nil
	}
	return compiled.RoleInfos(), nil
}

// ActiveRole implements pgwire.BackendActiveRoleProvider so SELECT current_user
// and direct-pipeline safety observe the session's active SQL role.
func (s *postgresSession) ActiveRole() string {
	if s == nil {
		return ""
	}
	return s.activeRole
}

// CheckTablePrivilege implements pgwire.BackendPrivilegeChecker for COPY
// preflight enforcement before entering CopyIn/CopyOut streaming mode.
func (s *postgresSession) CheckTablePrivilege(ctx context.Context, table string, priv sqlast.TablePrivilege) error {
	if s == nil || s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.activeRole == "" {
		return nil
	}
	compiled, err := s.backend.rbacManager().sync(ctx)
	if err != nil {
		return err
	}
	return compiled.CheckTablePrivilege(s.activeRole, table, uint8(priv))
}

func (s *postgresSession) checkSelectRBAC(ctx context.Context, checks []driver.RBACRequirement) error {
	if s == nil || s.activeRole == "" || len(checks) == 0 {
		return nil
	}
	compiled, err := s.backend.rbacManager().sync(ctx)
	if err != nil {
		return err
	}
	for _, req := range checks {
		if err := compiled.CheckTablePrivilege(s.activeRole, req.Table, req.Priv); err != nil {
			return err
		}
	}
	return nil
}

func (s *postgresSession) checkPlanRBAC(ctx context.Context, plan driver.StatementRBACPlan) error {
	if s == nil || s.activeRole == "" {
		return nil
	}
	compiled, err := s.backend.rbacManager().sync(ctx)
	if err != nil {
		return err
	}
	if plan.Superuser {
		if err := compiled.CheckSuperuser(s.activeRole, plan.Action); err != nil {
			// Permit CREATE TABLE / CREATE VIEW / CREATE SEQUENCE in schema public
			// when the role explicitly holds CREATE privilege on SCHEMA public.
			isSchemaCreate := plan.Action == sqlast.KindCreateTable.String() ||
				plan.Action == sqlast.KindCreateView.String() ||
				plan.Action == sqlast.KindCreateSequence.String()
			if !isSchemaCreate || compiled.CheckObjectPrivilege(s.activeRole, driver.RBACObjectSchema, "public", uint8(sqlast.PrivCreate)) != nil {
				return err
			}
		}
	}
	for _, req := range plan.Checks {
		if err := compiled.CheckTablePrivilege(s.activeRole, req.Table, req.Priv); err != nil {
			return err
		}
	}
	return nil
}

func (s *postgresSession) clearWriteCache() {
	s.writeCache = postgresWriteCache{}
	s.writeCacheExtra = [15]postgresWriteCache{}
}

// --- Cluster RBAC SQL statements (CREATE/ALTER/DROP ROLE, GRANT/REVOKE, SET/RESET ROLE) ---

func isClusterRBACStatementKind(kind sqlast.Kind) bool {
	switch kind {
	case sqlast.KindCreateRole, sqlast.KindAlterRole, sqlast.KindDropRole,
		sqlast.KindGrant, sqlast.KindRevoke,
		sqlast.KindSetRole, sqlast.KindResetRole, sqlast.KindAlterSetting:
		return true
	default:
		return false
	}
}

type postgresRBACControlStatement struct {
	session *postgresSession
	text    string
	kind    sqlast.Kind
	closed  bool
}

func (s *postgresSession) prepareRBAC(
	_ context.Context,
	text string,
	parsed *sqlast.Statement,
) (pgwire.BackendStatement, error) {
	if parsed.Kind != sqlast.KindSetRole && parsed.Kind != sqlast.KindResetRole {
		if err := s.requireCapability(serviceauthz.CapabilitySchema); err != nil {
			return nil, err
		}
	}
	stmt := &postgresRBACControlStatement{
		session: s,
		text:    strings.Clone(text),
		kind:    parsed.Kind,
	}
	s.statements[stmt] = struct{}{}
	return stmt, nil
}

func (p *postgresRBACControlStatement) Kind() sqlast.Kind              { return p.kind }
func (p *postgresRBACControlStatement) ReturnsRows() bool              { return false }
func (p *postgresRBACControlStatement) NumParams() int                 { return 0 }
func (p *postgresRBACControlStatement) ParamKind(int) driver.ParamKind { return driver.ParamInvalid }
func (p *postgresRBACControlStatement) ParamPosition(int) int          { return 0 }
func (p *postgresRBACControlStatement) Columns() []string              { return nil }
func (p *postgresRBACControlStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return dst
}
func (p *postgresRBACControlStatement) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return fmt.Errorf("gateway: %s returns no rows; use Exec", p.kind)
}
func (p *postgresRBACControlStatement) Close() error {
	if !p.closed {
		p.closed = true
		delete(p.session.statements, p)
	}
	return nil
}

func (p *postgresRBACControlStatement) Exec(ctx context.Context, args []any) (result driver.Result, resultErr error) {
	s := p.session
	if p.closed || s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if len(args) != 0 {
		return driver.Result{}, ErrPlanParameters
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, err
	}
	var parser sqlast.Parser
	var tree sqlast.Statement
	if err := parser.ParseStatement(&tree, p.text); err != nil {
		return driver.Result{}, err
	}
	if tree.Kind != sqlast.KindSetRole && tree.Kind != sqlast.KindResetRole {
		jobCtx, j, startErr := s.backend.jobs.Begin(ctx, s.sessionUser, "", tree.Kind.String())
		if startErr != nil {
			return driver.Result{}, startErr
		}
		ctx = jobCtx
		defer func() { resultErr = j.Complete(ctx, resultErr) }()
		if e := SealSchemaJob(ctx); e != nil {
			return driver.Result{}, e
		}
	}
	mgr := s.backend.rbacManager()

	switch tree.Kind {
	case sqlast.KindSetRole:
		if tree.SetRole == nil {
			return driver.Result{}, errors.New("gateway: internal SET ROLE statement is nil")
		}
		if tree.SetRole.None {
			s.activeRole = s.loginRole
			s.clearWriteCache()
			return driver.Result{}, nil
		}
		compiled, err := mgr.sync(ctx)
		if err != nil {
			return driver.Result{}, err
		}
		if err := compiled.CanSetRole(s.activeRole, s.loginRole, tree.SetRole.Role); err != nil {
			return driver.Result{}, err
		}
		s.activeRole = strings.Clone(tree.SetRole.Role)
		s.clearWriteCache()
		return driver.Result{}, nil

	case sqlast.KindResetRole:
		s.activeRole = s.loginRole
		s.clearWriteCache()
		return driver.Result{}, nil
	}

	if s.state != driver.SessionIdle {
		return driver.Result{}, driver.ErrDDLInTransaction
	}

	validator := driver.RBACObjectValidator{
		RelationExists: s.hasClusterRelation,
		SequenceExists: func(name string) bool {
			return s.backend != nil && s.backend.sequenceManager().Exists(name)
		},
		SchemaExists: func(name string) bool {
			return strings.EqualFold(name, "public")
		},
		DatabaseExists: func(name string) bool {
			if s.database == "" {
				return name != ""
			}
			return name == s.database
		},
	}

	err := mgr.mutate(ctx, func(cur driver.RBACCatalogSnapshot) (driver.RBACCatalogSnapshot, bool, error) {
		compiled := driver.CompileRBAC(cur)
		switch tree.Kind {
		case sqlast.KindCreateRole:
			touchesSuper := tree.CreateRole != nil && tree.CreateRole.Superuser
			if err := compiled.CheckRoleAdmin(s.activeRole, touchesSuper, "CREATE ROLE"); err != nil {
				return cur, false, err
			}
			return driver.ApplyCreateRole(cur, tree.CreateRole)
		case sqlast.KindAlterRole:
			touchesSuper := false
			if tree.AlterRole != nil {
				if tree.AlterRole.HasSuperuser {
					touchesSuper = true
				} else if existing, ok := compiled.Role(tree.AlterRole.Name); ok && existing.Superuser {
					touchesSuper = true
				}
			}
			if err := compiled.CheckRoleAdmin(s.activeRole, touchesSuper, "ALTER ROLE"); err != nil {
				return cur, false, err
			}
			return driver.ApplyAlterRole(cur, tree.AlterRole)
		case sqlast.KindAlterSetting:
			return driver.ApplyAlterSetting(cur, tree.AlterSetting, s.activeRole, validator.DatabaseExists)
		case sqlast.KindDropRole:
			touchesSuper := false
			if tree.DropRole != nil {
				if existing, ok := compiled.Role(tree.DropRole.Name); ok && existing.Superuser {
					touchesSuper = true
				}
			}
			if err := compiled.CheckRoleAdmin(s.activeRole, touchesSuper, "DROP ROLE"); err != nil {
				return cur, false, err
			}
			return driver.ApplyDropRole(cur, tree.DropRole, s.activeRole)
		case sqlast.KindGrant:
			if err := compiled.CheckSuperuser(s.activeRole, "GRANT"); err != nil {
				return cur, false, err
			}
			return driver.ApplyGrant(cur, tree.Grant, validator)
		case sqlast.KindRevoke:
			if err := compiled.CheckSuperuser(s.activeRole, "REVOKE"); err != nil {
				return cur, false, err
			}
			return driver.ApplyRevoke(cur, tree.Revoke, validator)
		default:
			return cur, false, fmt.Errorf("gateway: unsupported RBAC statement %s", tree.Kind)
		}
	})
	if err != nil {
		return driver.Result{}, err
	}
	s.clearWriteCache()
	return driver.Result{}, nil
}

// --- RBAC Enforcement Wrapper for Cluster DML/DDL/ANALYZE Statements ---------

type rbacPostDDLCleanup struct {
	kind     driver.RBACObjectKind
	dropName string
	oldName  string
	newName  string
}

func extractRBACPostDDLCleanup(parsed *sqlast.Statement) rbacPostDDLCleanup {
	if parsed == nil {
		return rbacPostDDLCleanup{}
	}
	switch parsed.Kind {
	case sqlast.KindDropTable:
		if parsed.DropTable != nil {
			return rbacPostDDLCleanup{kind: driver.RBACObjectTable, dropName: strings.Clone(parsed.DropTable.Table)}
		}
	case sqlast.KindDropView:
		if parsed.DropView != nil {
			return rbacPostDDLCleanup{kind: driver.RBACObjectTable, dropName: strings.Clone(parsed.DropView.Name)}
		}
	case sqlast.KindDropSequence:
		if parsed.DropSequence != nil {
			return rbacPostDDLCleanup{kind: driver.RBACObjectSequence, dropName: strings.Clone(parsed.DropSequence.Name)}
		}
	case sqlast.KindAlterTable:
		if parsed.AlterTable != nil && parsed.AlterTable.Action == sqlast.AlterRenameTable {
			return rbacPostDDLCleanup{
				kind:    driver.RBACObjectTable,
				oldName: strings.Clone(parsed.AlterTable.Table),
				newName: strings.Clone(parsed.AlterTable.NewName),
			}
		}
	}
	return rbacPostDDLCleanup{}
}

type postgresRBACStatement struct {
	session *postgresSession
	inner   pgwire.BackendStatement
	plan    driver.StatementRBACPlan
	cleanup rbacPostDDLCleanup
}

func (s *postgresSession) wrapRBACStatement(
	inner pgwire.BackendStatement,
	parsed *sqlast.Statement,
	plan driver.StatementRBACPlan,
) pgwire.BackendStatement {
	if inner == nil || s == nil || s.backend == nil || !s.backend.rbacEnabled() {
		return inner
	}
	if len(plan.Checks) == 0 && !plan.Superuser {
		cleanup := extractRBACPostDDLCleanup(parsed)
		if cleanup.dropName == "" && cleanup.oldName == "" {
			return inner
		}
	}
	return &postgresRBACStatement{
		session: s,
		inner:   inner,
		plan:    plan,
		cleanup: extractRBACPostDDLCleanup(parsed),
	}
}

func (p *postgresRBACStatement) Kind() sqlast.Kind                { return p.inner.Kind() }
func (p *postgresRBACStatement) ReturnsRows() bool                { return p.inner.ReturnsRows() }
func (p *postgresRBACStatement) NumParams() int                   { return p.inner.NumParams() }
func (p *postgresRBACStatement) ParamKind(i int) driver.ParamKind { return p.inner.ParamKind(i) }
func (p *postgresRBACStatement) ParamPosition(i int) int          { return p.inner.ParamPosition(i) }
func (p *postgresRBACStatement) Columns() []string                { return p.inner.Columns() }
func (p *postgresRBACStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return p.inner.AppendSchema(dst)
}
func (p *postgresRBACStatement) Close() error { return p.inner.Close() }

func (p *postgresRBACStatement) ReusableForParse() bool {
	if r, ok := p.inner.(pgwire.BackendStatementParseReuser); ok {
		return r.ReusableForParse()
	}
	return false
}

func (p *postgresRBACStatement) ParamType(i int) driver.ParamType {
	if t, ok := p.inner.(pgwire.BackendStatementParamTyper); ok {
		return t.ParamType(i)
	}
	return driver.ParamTypeUnspecified
}

func (p *postgresRBACStatement) ParamTypePosition(i int) int {
	if t, ok := p.inner.(pgwire.BackendStatementParamTypePositioner); ok {
		return t.ParamTypePosition(i)
	}
	return -1
}

func (p *postgresRBACStatement) ParamTypeTargetDefault(i int) bool {
	if t, ok := p.inner.(pgwire.BackendStatementParamTypeTargetDefaulter); ok {
		return t.ParamTypeTargetDefault(i)
	}
	return false
}

func (p *postgresRBACStatement) SessionLocal() bool {
	if p == nil || p.inner == nil {
		return false
	}
	sl, ok := p.inner.(pgwire.BackendStatementSessionLocal)
	return ok && sl.SessionLocal()
}

// RetainedBytes forwards the inner statement's exact retained-byte contract
// plus an upper bound on this RBAC wrapper's owned metadata so RBAC-enabled
// gateways preserve pgwire's exact prepared-input accounting for large VALUES
// writes instead of falling back to the generic SQL*128 multiplier.
func (p *postgresRBACStatement) RetainedBytes() (int, bool) {
	if p == nil || p.inner == nil {
		return 0, false
	}
	reporter, ok := p.inner.(pgwire.BackendStatementRetainedBytes)
	if !ok {
		return 0, false
	}
	innerBytes, ok := reporter.RetainedBytes()
	if !ok || innerBytes < 0 {
		return 0, false
	}
	const maxInt = int(^uint(0) >> 1)
	const fixedBytes = 256
	const checkSlotBytes = 32
	add := func(total, n int) (int, bool) {
		if n < 0 || total > maxInt-n {
			return 0, false
		}
		return total + n, true
	}
	total, ok := add(innerBytes, fixedBytes)
	if !ok {
		return 0, false
	}
	if cap(p.plan.Checks) > (maxInt-total)/checkSlotBytes {
		return 0, false
	}
	total += cap(p.plan.Checks) * checkSlotBytes
	for _, check := range p.plan.Checks {
		total, ok = add(total, len(check.Table))
		if !ok {
			return 0, false
		}
	}
	for _, s := range [...]string{p.plan.Action, p.cleanup.dropName, p.cleanup.oldName, p.cleanup.newName} {
		total, ok = add(total, len(s))
		if !ok {
			return 0, false
		}
	}
	return total, true
}

func (p *postgresRBACStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if err := p.session.checkPlanRBAC(ctx, p.plan); err != nil {
		return driver.Result{}, err
	}
	res, err := p.inner.Exec(ctx, args)
	if err != nil {
		return res, err
	}
	p.applyPostDDLCleanup(ctx)
	return res, nil
}

func (p *postgresRBACStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if err := p.session.checkPlanRBAC(ctx, p.plan); err != nil {
		return err
	}
	return p.inner.QueryInto(ctx, args, rows)
}

func (p *postgresRBACStatement) applyPostDDLCleanup(ctx context.Context) {
	if p.cleanup.dropName == "" && p.cleanup.oldName == "" {
		return
	}
	if p.session == nil || p.session.backend == nil || !p.session.backend.rbacEnabled() {
		return
	}
	mgr := p.session.backend.rbacManager()
	_ = mgr.mutate(ctx, func(cur driver.RBACCatalogSnapshot) (driver.RBACCatalogSnapshot, bool, error) {
		if p.cleanup.dropName != "" {
			next, changed := driver.ApplyRemoveObjectGrants(cur, p.cleanup.kind, p.cleanup.dropName)
			return next, changed, nil
		}
		if p.cleanup.oldName != "" && p.cleanup.newName != "" {
			next, changed := driver.ApplyRenameObjectGrants(cur, p.cleanup.kind, p.cleanup.oldName, p.cleanup.newName)
			return next, changed, nil
		}
		return cur, false, nil
	})
}

func cloneRBACRequirements(src []driver.RBACRequirement) []driver.RBACRequirement {
	if len(src) == 0 {
		return nil
	}
	return slices.Clone(src)
}

// SessionDefaults implements pgwire.BackendSessionDefaults: the ALTER SYSTEM,
// ALTER DATABASE and ALTER ROLE ... SET defaults for this session's database
// and login user. NewSession has just synced the catalog, so this reads the
// compiled snapshot without another round trip.
func (s *postgresSession) SessionDefaults(context.Context) ([]settings.Applied, error) {
	if s == nil || s.backend == nil || !s.backend.rbacEnabled() {
		return nil, nil
	}
	return s.backend.rbacManager().compiled.Load().SettingDefaults(s.database, s.sessionUser), nil
}

// ConnectionLimit implements pgwire.BackendSessionConnectionLimit from the
// login role's CONNECTION LIMIT. A superuser, or a session with no catalog
// role, has none.
func (s *postgresSession) ConnectionLimit() int {
	if s == nil || s.backend == nil || !s.backend.rbacEnabled() || s.sessionUser == "" {
		return -1
	}
	role, ok := s.backend.rbacManager().compiled.Load().Role(s.sessionUser)
	if !ok || role.Superuser {
		return -1
	}
	return int(role.ConnLimit)
}

// IsSuperuser implements pgwire.BackendSessionSuperuser for the session's
// current role. Without roles, the single user is the administrator.
func (s *postgresSession) IsSuperuser() bool {
	if s == nil || s.backend == nil || !s.backend.rbacEnabled() {
		return true
	}
	return s.backend.rbacManager().compiled.Load().IsSuperuser(s.activeRole)
}

// SettingCatalog implements pgwire.BackendSettingCatalog for
// pg_db_role_setting.
func (s *postgresSession) SettingCatalog(ctx context.Context) (settings.Catalog, error) {
	if s == nil || s.backend == nil || !s.backend.rbacEnabled() {
		return settings.Catalog{}, nil
	}
	compiled, err := s.backend.rbacManager().sync(ctx)
	if err != nil {
		return settings.Catalog{}, err
	}
	return compiled.Snapshot().Settings, nil
}

// SetTransactionWriteLimits implements pgwire.BackendSessionWriteLimits: the
// vibedb.max_transaction_write_keys and _bytes limits applied to every
// transaction this session begins, explicit or autocommit.
func (s *postgresSession) SetTransactionWriteLimits(keys, bytes int64) error {
	s.txWriteKeys, s.txWriteBytes = keys, bytes
	if s.distTx != nil {
		s.distTx.SetWriteLimits(keys, bytes)
	}
	return nil
}

func (s *postgresSession) applyWriteLimits(opts *driver.TxOptions) {
	if opts.MaxWriteKeys == 0 {
		opts.MaxWriteKeys = s.txWriteKeys
	}
	if opts.MaxWriteBytes == 0 {
		opts.MaxWriteBytes = s.txWriteBytes
	}
}

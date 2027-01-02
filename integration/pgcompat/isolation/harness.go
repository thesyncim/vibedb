// Package isolation provides a deterministic lock-step multi-session runner
// over the PostgreSQL v3 wire protocol for Hermitage isolation anomaly tests,
// row-locking matrix checks, EPQ re-evaluation, savepoint contention, and
// deadlock cycle verification against both VibeDB and live PostgreSQL 18.6.
package isolation

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

// TargetKind identifies the engine under test.
type TargetKind string

const (
	TargetVibeDB   TargetKind = "vibedb"
	TargetPostgres TargetKind = "postgres"
)

// Target describes a wire-protocol database endpoint to test.
type Target struct {
	Kind TargetKind
	Name string
	DSN  string
}

// Status summarizes the outcome of a single isolation or concurrency test case.
type Status string

const (
	StatusPass     Status = "PASS"
	StatusFail     Status = "FAIL"
	StatusKnownGap Status = "KNOWN_GAP"
	StatusFixed    Status = "FIXED"
)

// CaseResult records one test case's outcome for exact PASS vs FAIL reporting.
type CaseResult struct {
	ID        string
	Target    string
	Layer     string
	Category  string
	Isolation string
	Status    Status
	Expected  string
	Actual    string
	Detail    string
}

// SuiteReport aggregates CaseResults across a test run.
type SuiteReport struct {
	mu      sync.Mutex
	Results []CaseResult
}

// Record appends a CaseResult safely from any goroutine or subtest.
func (r *SuiteReport) Record(cr CaseResult) {
	r.mu.Lock()
	r.Results = append(r.Results, cr)
	r.mu.Unlock()
}

// FormatMarkdown renders a deterministic Markdown table of all recorded results.
func (r *SuiteReport) FormatMarkdown() string {
	r.mu.Lock()
	rows := make([]CaseResult, len(r.Results))
	copy(rows, r.Results)
	r.mu.Unlock()

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Target != rows[j].Target {
			return rows[i].Target < rows[j].Target
		}
		if rows[i].Layer != rows[j].Layer {
			return rows[i].Layer < rows[j].Layer
		}
		if rows[i].Category != rows[j].Category {
			return rows[i].Category < rows[j].Category
		}
		if rows[i].ID != rows[j].ID {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Isolation < rows[j].Isolation
	})

	var b strings.Builder
	b.WriteString("| Target | Layer | Category | Case | Isolation | Status | Expected | Actual | Detail |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, cr := range rows {
		layer := cr.Layer
		if layer == "" {
			layer = "document"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			mdCell(cr.Target),
			mdCell(layer),
			mdCell(cr.Category),
			mdCell(cr.ID),
			mdCell(cr.Isolation),
			cr.Status,
			mdCell(cr.Expected),
			mdCell(cr.Actual),
			mdCell(cr.Detail),
		)
	}
	return b.String()
}

func mdCell(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.TrimSpace(s)
}

var seqCounter atomic.Uint64

// Session wraps a single PostgreSQL v3 wire connection with a unique
// application_name so PostgreSQL's pg_stat_activity can detect lock waits.
type Session struct {
	Name    string
	AppName string
	client  *pgdiff.Client
	mu      sync.Mutex
	closed  bool
}

// Pending represents an asynchronously dispatched SQL query expected to block
// or race with another session.
type Pending struct {
	Session *Session
	SQL     string
	done    chan pendingOutcome
	once    sync.Once
	outcome pendingOutcome
}

type pendingOutcome struct {
	res pgdiff.QueryResult
	err error
}

func (p *Pending) poll() (pendingOutcome, bool) {
	select {
	case out := <-p.done:
		p.once.Do(func() { p.outcome = out })
		return p.outcome, true
	default:
		return pendingOutcome{}, false
	}
}

// IsDone reports whether the pending query has already completed without blocking.
func (p *Pending) IsDone() bool {
	_, ok := p.poll()
	return ok
}

// Wait blocks until the pending query finishes or timeout expires.
func (p *Pending) Wait(timeout time.Duration) (pgdiff.QueryResult, bool, error) {
	if out, ok := p.poll(); ok {
		return out.res, true, out.err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case out := <-p.done:
		p.once.Do(func() { p.outcome = out })
		return p.outcome.res, true, p.outcome.err
	case <-timer.C:
		return pgdiff.QueryResult{}, false, nil
	}
}

// Exec runs SQL synchronously on the session with a default timeout.
func (s *Session) Exec(ctx context.Context, sql string) (pgdiff.QueryResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return pgdiff.QueryResult{}, fmt.Errorf("session %s is closed", s.Name)
	}
	return s.client.Exec(ctx, sql)
}

// ExecAsync launches SQL on a goroutine and returns a Pending handle.
// Callers must not issue another Exec on the same Session until Wait returns.
func (s *Session) ExecAsync(ctx context.Context, sql string) *Pending {
	p := &Pending{
		Session: s,
		SQL:     sql,
		done:    make(chan pendingOutcome, 1),
	}
	go func() {
		res, err := s.Exec(ctx, sql)
		p.done <- pendingOutcome{res: res, err: err}
	}()
	return p
}

// Close closes the underlying wire connection. Closing a session unblocks any
// pending query waiting on a lock held by another connection.
func (s *Session) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	c := s.client
	s.mu.Unlock()
	return c.Close()
}

// Runner coordinates multiple deterministic wire sessions for one test case.
type Runner struct {
	Target   Target
	Prefix   string
	Timeout  time.Duration
	t        *testing.T
	admin    *Session
	observer *Session
	sessions []*Session
	tables   []string
	mu       sync.Mutex
	closed   bool
}

// NewRunner constructs a Runner for one isolated test case and registers t.Cleanup.
func NewRunner(t *testing.T, target Target, caseID string) *Runner {
	t.Helper()
	seq := seqCounter.Add(1)
	safeID := sanitizeIdent(caseID)
	if len(safeID) > 20 {
		safeID = safeID[:20]
	}
	prefix := fmt.Sprintf("iso_%s_%d", safeID, seq)
	r := &Runner{
		Target:  target,
		Prefix:  prefix,
		Timeout: 10 * time.Second,
		t:       t,
	}
	admin, err := r.dialSession("admin")
	if err != nil {
		t.Fatalf("connect admin session (%s): %v", target.Name, err)
	}
	r.admin = admin
	if target.Kind == TargetPostgres {
		obs, err := r.dialSession("observer")
		if err != nil {
			_ = admin.Close()
			t.Fatalf("connect observer session (%s): %v", target.Name, err)
		}
		r.observer = obs
	}
	t.Cleanup(r.Cleanup)
	return r
}

func (r *Runner) dialSession(name string) (*Session, error) {
	seq := seqCounter.Add(1)
	appName := fmt.Sprintf("vdb_iso_%s_%d", sanitizeIdent(name), seq)
	dsn := withApplicationName(r.Target.DSN, appName)
	ctx, cancel := context.WithTimeout(context.Background(), r.Timeout)
	defer cancel()
	c, err := pgdiff.Dial(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &Session{
		Name:    name,
		AppName: appName,
		client:  c,
	}, nil
}

// Session opens and tracks a new named wire connection for this test case.
func (r *Runner) Session(name string) *Session {
	r.t.Helper()
	s, err := r.dialSession(name)
	if err != nil {
		r.t.Fatalf("open session %s (%s): %v", name, r.Target.Name, err)
	}
	r.mu.Lock()
	r.sessions = append(r.sessions, s)
	r.mu.Unlock()
	return s
}

// Table returns a unique table identifier scoped to this Runner and registers it
// for automatic teardown.
func (r *Runner) Table(suffix string) string {
	name := fmt.Sprintf("%s_%s", r.Prefix, sanitizeIdent(suffix))
	r.mu.Lock()
	r.tables = append(r.tables, name)
	r.mu.Unlock()
	return name
}

// ExecAdmin runs SQL on the admin connection with Timeout.
func (r *Runner) ExecAdmin(sql string) pgdiff.QueryResult {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), r.Timeout)
	defer cancel()
	res, err := r.admin.Exec(ctx, sql)
	if err != nil {
		r.t.Fatalf("admin exec %q failed: %v", sql, err)
	}
	return res
}

// MustExecAdmin runs SQL on the admin connection and fails if SQL errors.
func (r *Runner) MustExecAdmin(sql string) pgdiff.QueryResult {
	r.t.Helper()
	res := r.ExecAdmin(sql)
	if res.Err != nil {
		r.t.Fatalf("admin SQL %q failed: %s", sql, res.Err)
	}
	return res
}

// Exec runs SQL synchronously on session s with Timeout, failing on transport error.
func (r *Runner) Exec(s *Session, sql string) pgdiff.QueryResult {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), r.Timeout)
	defer cancel()
	res, err := s.Exec(ctx, sql)
	if err != nil {
		r.t.Fatalf("%s exec %q transport error: %v", s.Name, sql, err)
	}
	return res
}

// ExecAsync launches SQL on session s with a cancellable context bounded by Timeout.
func (r *Runner) ExecAsync(s *Session, sql string) *Pending {
	ctx, cancel := context.WithTimeout(context.Background(), r.Timeout)
	p := &Pending{
		Session: s,
		SQL:     sql,
		done:    make(chan pendingOutcome, 1),
	}
	go func() {
		defer cancel()
		res, err := s.Exec(ctx, sql)
		p.done <- pendingOutcome{res: res, err: err}
	}()
	return p
}

// Begin starts a transaction on s and optionally sets its isolation level.
func (r *Runner) Begin(s *Session, isolation string) pgdiff.QueryResult {
	r.t.Helper()
	if res := r.Exec(s, "BEGIN"); res.Err != nil {
		return res
	}
	if isolation == "" {
		return pgdiff.QueryResult{CommandTag: "BEGIN"}
	}
	return r.Exec(s, "SET TRANSACTION ISOLATION LEVEL "+isolation)
}

// WaitBlocked detects whether an async query p has entered a lock wait.
// On PostgreSQL, it polls pg_stat_activity for wait_event_type = 'Lock' matching
// the session's unique application_name. On VibeDB, it waits briefly to verify
// the query did not complete or abort eagerly.
// Returns (true, zero, nil) if blocked; (false, result, err) if it finished early.
func (r *Runner) WaitBlocked(p *Pending, timeout time.Duration) (bool, pgdiff.QueryResult, error) {
	if out, ok := p.poll(); ok {
		return false, out.res, out.err
	}
	if r.Target.Kind == TargetPostgres && r.observer != nil {
		deadline := time.Now().Add(timeout)
		q := fmt.Sprintf(
			"SELECT wait_event_type, wait_event FROM pg_stat_activity WHERE application_name = '%s' AND state = 'active'",
			strings.ReplaceAll(p.Session.AppName, "'", "''"),
		)
		for time.Now().Before(deadline) {
			if out, ok := p.poll(); ok {
				return false, out.res, out.err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			res, err := r.observer.Exec(ctx, q)
			cancel()
			if err == nil && res.Err == nil && len(res.Rows) > 0 && !res.Rows[0][0].Null {
				if string(res.Rows[0][0].Raw) == "Lock" {
					return true, pgdiff.QueryResult{}, nil
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		if out, ok := p.poll(); ok {
			return false, out.res, out.err
		}
		return false, pgdiff.QueryResult{}, nil
	}

	// Non-PG fallback (VibeDB standalone / cluster): confirm query remains in flight
	// across a bounded settle window rather than eagerly returning or aborting.
	settle := min(timeout, 180*time.Millisecond)
	timer := time.NewTimer(settle)
	defer timer.Stop()
	select {
	case out := <-p.done:
		p.once.Do(func() { p.outcome = out })
		return false, p.outcome.res, p.outcome.err
	case <-timer.C:
		return true, pgdiff.QueryResult{}, nil
	}
}

// Cleanup rolls back and closes all sessions and drops all registered tables.
func (r *Runner) Cleanup() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	sessions := r.sessions
	tables := r.tables
	r.mu.Unlock()

	for _, s := range sessions {
		_ = s.Close()
	}
	if r.observer != nil {
		_ = r.observer.Close()
	}
	if r.admin != nil {
		// Drop in reverse registration order to respect foreign keys.
		for i := len(tables) - 1; i >= 0; i-- {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = r.admin.Exec(ctx, "DROP TABLE IF EXISTS "+tables[i])
			cancel()
		}
		_ = r.admin.Close()
	}
}

// CellText renders a single wire DataRow cell as a compact string for assertions.
func CellText(res pgdiff.QueryResult, row, col int) string {
	if row >= len(res.Rows) || col >= len(res.Rows[row]) {
		return "<missing>"
	}
	c := res.Rows[row][col]
	if c.Null {
		return "NULL"
	}
	return string(c.Raw)
}

// SQLState returns the error SQLSTATE code or "" if res succeeded.
func SQLState(res pgdiff.QueryResult) string {
	if res.Err == nil {
		return ""
	}
	return res.Err.Code
}

// OutcomeSummary formats a QueryResult briefly for diagnostic tables.
func OutcomeSummary(res pgdiff.QueryResult) string {
	if res.Err != nil {
		if res.Err.Code != "" {
			return "ERR(" + res.Err.Code + ")"
		}
		return "ERR(" + res.Err.Message + ")"
	}
	if len(res.Rows) > 0 {
		var rows []string
		for _, row := range res.Rows {
			vals := make([]string, len(row))
			for j, c := range row {
				if c.Null {
					vals[j] = "NULL"
				} else {
					vals[j] = string(c.Raw)
				}
			}
			rows = append(rows, "["+strings.Join(vals, ",")+"]")
		}
		return fmt.Sprintf("OK(%s %s)", res.CommandTag, strings.Join(rows, ","))
	}
	return "OK(" + res.CommandTag + ")"
}

func withApplicationName(dsn, appName string) string {
	trimmed := strings.TrimSpace(dsn)
	if strings.HasPrefix(trimmed, "postgres://") || strings.HasPrefix(trimmed, "postgresql://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return trimmed
		}
		q := u.Query()
		q.Set("application_name", appName)
		u.RawQuery = q.Encode()
		return u.String()
	}
	return trimmed + " application_name=" + appName
}

func sanitizeIdent(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteByte(ch)
		} else if ch >= 'A' && ch <= 'Z' {
			b.WriteByte(ch + ('a' - 'A'))
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "t"
	}
	return out
}

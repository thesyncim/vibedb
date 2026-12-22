package gateway

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestPostgreSQLDDLRejectsUniqueIndexBeforeStatementOrDispatch(t *testing.T) {
	executor, transport := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	dispatches := 0
	backend := &PostgreSQLBackend{
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDL: func(context.Context, serviceauthz.Authority, string) error {
			dispatches++
			return nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	prepared, err := session.Prepare(
		context.Background(), `CREATE UNIQUE INDEX employees_email_active ON employees (email) WHERE active = true`,
	)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Prepare error = %T %v, want *sql.FeatureNotSupportedError", err, err)
	}
	if prepared != nil {
		t.Fatal("refused partial unique index returned a prepared statement")
	}
	if dispatches != 0 || transport.queries != 0 {
		t.Fatalf("refused unique index dispatched DDL=%d queries=%d", dispatches, transport.queries)
	}
	if len(session.(*postgresSession).statements) != 0 {
		t.Fatal("refused unique index leaked a session statement")
	}

	// Single- and multi-column (1..4) exact scalar CREATE UNIQUE INDEX are accepted and dispatched on Exec.
	for i, ddl := range []string{
		`CREATE UNIQUE INDEX employees_email ON employees (email)`,
		`CREATE UNIQUE INDEX employees_email_city ON employees (email, city)`,
	} {
		idxPrepared, err := session.Prepare(context.Background(), ddl)
		if err != nil {
			t.Fatalf("Prepare %q = %v", ddl, err)
		}
		if dispatches != i {
			t.Fatalf("Prepare dispatched DDL=%d, want %d", dispatches, i)
		}
		if _, err := idxPrepared.Exec(context.Background(), nil); err != nil {
			t.Fatalf("Exec %q = %v", ddl, err)
		}
		if dispatches != i+1 {
			t.Fatalf("Exec dispatched DDL=%d, want %d", dispatches, i+1)
		}
		if err := idxPrepared.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPostgreSQLDDLUsesCoordinatorOnlyAtExecution(t *testing.T) {
	executor, transport := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	var calls []string
	var failure error
	backend := &PostgreSQLBackend{Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDL: func(ctx context.Context, got serviceauthz.Authority, sql string) error {
			if got != authority || ctx.Err() != nil {
				t.Fatal("lost DDL authority/context")
			}
			calls = append(calls, sql)
			return failure
		},
	}
	ctx := context.Background()
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, text := range []string{
		`CREATE TABLE employees (id TEXT PRIMARY KEY, name TEXT NOT NULL, team TEXT NOT NULL, city TEXT, score INTEGER NOT NULL, active BOOLEAN NOT NULL)`,
		`CREATE INDEX employees_city ON employees (city)`,
		`DROP INDEX employees_city ON employees`,
		`DROP INDEX IF EXISTS public.employees_city`,
		`TRUNCATE TABLE employees`,
		`DROP TABLE employees`,
	} {
		before := len(calls)
		p, err := s.Prepare(ctx, text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		if len(calls) != before || transport.queries != 0 {
			t.Fatal("prepare executed DDL")
		}
		if p.ReturnsRows() || p.NumParams() != 0 {
			t.Fatal("invalid DDL description")
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if len(calls) != before+1 || calls[before] != text {
			t.Fatal("DDL not dispatched exactly once")
		}
		failure = durable.ErrCommitOutcomeUnknown
		if _, err := p.Exec(ctx, nil); !errors.Is(err, failure) {
			t.Fatalf("lost uncertain outcome: %v", err)
		}
		failure = nil
		// READ ONLY transaction refuses every DDL statement with 25006 and never dispatches.
		if err := s.Begin(ctx, driver.TxOptions{ReadOnly: true}); err != nil {
			t.Fatal(err)
		}
		before = len(calls)
		if _, err := p.Exec(ctx, nil); !errors.Is(err, driver.ErrReadOnlyTransaction) {
			t.Fatalf("read-only transactional %s = %v, want ErrReadOnlyTransaction", text, err)
		}
		if len(calls) != before {
			t.Fatal("read-only transactional DDL dispatched")
		}
		if err := s.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Exec(ctx, nil); !errors.Is(err, driver.ErrSessionClosed) {
			t.Fatal(err)
		}
	}
	// Read-write transaction stages DDL without dispatching until COMMIT, and
	// discards staged DDL with zero dispatches on ROLLBACK.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	beforeTx := len(calls)
	pCreate, err := s.Prepare(ctx, `CREATE TABLE tx_tmp (id TEXT PRIMARY KEY, v INTEGER)`)
	if err != nil {
		t.Fatalf("Prepare transactional CREATE TABLE: %v", err)
	}
	if _, err := pCreate.Exec(ctx, nil); err != nil {
		t.Fatalf("Exec transactional CREATE TABLE: %v", err)
	}
	_ = pCreate.Close()
	if len(calls) != beforeTx {
		t.Fatalf("transactional CREATE TABLE dispatched before COMMIT: got %d calls", len(calls)-beforeTx)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if len(calls) != beforeTx {
		t.Fatalf("rolled-back transactional DDL dispatched: got %d calls", len(calls)-beforeTx)
	}
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	pCreate2, err := s.Prepare(ctx, `CREATE TABLE tx_tmp (id TEXT PRIMARY KEY, v INTEGER)`)
	if err != nil {
		t.Fatalf("Prepare transactional CREATE TABLE for commit: %v", err)
	}
	if _, err := pCreate2.Exec(ctx, nil); err != nil {
		t.Fatalf("Exec transactional CREATE TABLE for commit: %v", err)
	}
	_ = pCreate2.Close()
	if len(calls) != beforeTx {
		t.Fatalf("transactional CREATE TABLE dispatched before COMMIT")
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT transactional DDL: %v", err)
	}
	if len(calls) != beforeTx+1 || calls[beforeTx] != `CREATE TABLE tx_tmp (id TEXT PRIMARY KEY, v INTEGER)` {
		t.Fatalf("COMMIT did not dispatch staged DDL once: calls=%v", calls[beforeTx:])
	}
	if transport.queries != 0 {
		t.Fatal("DDL reached row query path")
	}
	if len(s.(*postgresSession).statements) != 0 {
		t.Fatal("DDL statement leaked")
	}
}

// Every constraint a cluster write would not enforce, and every ALTER action
// the declaration rewrite would misread as ADD COLUMN, is refused at Prepare
// with 0A000 before the DDL coordinator sees it. The accepted forms are the
// ones the cluster enforces: column types, NOT NULL, and one placement key.
func TestPostgreSQLClusterDDLAcceptsOnlyEnforcedDeclarations(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	var dispatched []string
	backend := &PostgreSQLBackend{
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDL: func(_ context.Context, _ serviceauthz.Authority, text string) error {
			dispatched = append(dispatched, text)
			return nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	accepted := []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER NOT NULL, s TEXT, amount NUMERIC)`,
		`CREATE TABLE t (id TEXT, n INTEGER, PRIMARY KEY (id))`,
		`CREATE TABLE t (a TEXT, b INTEGER, PRIMARY KEY (a, b))`,
		`CREATE TABLE t (a TEXT, b INTEGER, c TEXT, d BIGINT, v TEXT, PRIMARY KEY (a, b, c, d))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER NOT NULL) USING columnar`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, s TEXT DEFAULT 'x')`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, s INTEGER DEFAULT nextval('t_s_seq'))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, c INTEGER CHECK (c > 0))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, c INTEGER DEFAULT 10, CHECK (c > 0))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER, g INTEGER GENERATED ALWAYS AS (n * 2) STORED)`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, p TEXT, FOREIGN KEY (p) REFERENCES parent (id) ON DELETE CASCADE)`,
		`CREATE TABLE t (id SERIAL PRIMARY KEY, v TEXT)`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, n SERIAL)`,
		`CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY)`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, e TEXT UNIQUE)`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, e TEXT, UNIQUE (e))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, UNIQUE (a, b))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, UNIQUE (a, b, c))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES parent (x, y) ON DELETE CASCADE)`,
		`ALTER TABLE t ADD COLUMN c TEXT`,
		`ALTER TABLE t ADD COLUMN IF NOT EXISTS c INTEGER`,
		`ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'x'`,
		`ALTER TABLE t ADD COLUMN c TEXT NOT NULL DEFAULT 'x'`,
		`ALTER TABLE t DROP COLUMN c`,
		`ALTER TABLE t DROP COLUMN IF EXISTS c`,
		`ALTER TABLE t ALTER COLUMN c SET NOT NULL`,
		`ALTER TABLE t ALTER COLUMN c DROP NOT NULL`,
		`ALTER TABLE t ALTER COLUMN c SET DEFAULT 'x'`,
		`ALTER TABLE t ALTER COLUMN c DROP DEFAULT`,
		`ALTER TABLE t ALTER COLUMN c TYPE TEXT`,
		`ALTER TABLE t ALTER COLUMN c SET DATA TYPE INTEGER USING CAST(c AS INTEGER)`,
		`ALTER TABLE t ADD CONSTRAINT k CHECK (c > 0)`,
		`ALTER TABLE t DROP CONSTRAINT k`,
		`ALTER TABLE t RENAME CONSTRAINT k TO k2`,
		`ALTER TABLE t RENAME COLUMN c TO d`,
		`ALTER TABLE t RENAME TO u`,
		`CREATE UNIQUE INDEX uq_c ON t (c)`,
		`CREATE UNIQUE INDEX uq_ab ON t (a, b)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c ON t (c)`,
	}
	refused := []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, s INTEGER DEFAULT currval('t_s_seq'))`,
		`CREATE TABLE t (a TEXT, b TEXT, c TEXT, d TEXT, e TEXT, PRIMARY KEY (a, b, c, d, e))`,
		`CREATE TABLE t (id BOOLEAN PRIMARY KEY)`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT) USING hash`,
		`CREATE TABLE t (id TEXT)`,
		`CREATE UNIQUE INDEX uq_part ON t (a) WHERE a > 0`,
		`CREATE UNIQUE INDEX uq_inc ON t (a) INCLUDE (b)`,
		`CREATE UNIQUE INDEX uq_tin ON t USING tin (a)`,
		`CREATE UNIQUE INDEX uq_expr ON t (lower(a))`,
		`CREATE UNIQUE INDEX uq_expr ON t (b, (a || 'x'))`,
		`CREATE UNIQUE INDEX uq_nulls ON t (a) NULLS NOT DISTINCT`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES parent (x, y) ON DELETE SET DEFAULT)`,
		`ALTER TABLE t DROP COLUMN c CASCADE`,
		`ALTER TABLE t ALTER COLUMN a.b TYPE TEXT`,
		`ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES parent (id)`,
		`ALTER TABLE t ADD COLUMN c INTEGER NOT NULL`,
		`ALTER TABLE t ADD COLUMN c INTEGER DEFAULT nextval('t_c_seq')`,
		`ALTER TABLE t ADD COLUMN c INTEGER CHECK (c > 0)`,
		`ALTER TABLE t ADD COLUMN c TEXT UNIQUE`,
		`ALTER TABLE t ADD COLUMN c SERIAL`,
		`ALTER TABLE t ADD COLUMN c TIMESTAMPTZ DEFAULT now()`,
		`ALTER TABLE t ADD COLUMN c UUID DEFAULT gen_random_uuid()`,
		`ALTER TABLE t ADD COLUMN c DATE DEFAULT 'today'`,
		`ALTER TABLE t ALTER COLUMN c TYPE TEXT USING now()::text`,
	}
	for _, text := range accepted {
		statement, err := session.Prepare(context.Background(), text)
		if err != nil {
			t.Fatalf("%s: Prepare = %v, want accepted", text, err)
		}
		if _, err := statement.Exec(context.Background(), nil); err != nil {
			t.Fatalf("%s: Exec = %v", text, err)
		}
		_ = statement.Close()
	}
	for _, text := range refused {
		statement, err := session.Prepare(context.Background(), text)
		var unsupported *sqlast.FeatureNotSupportedError
		if !errors.As(err, &unsupported) {
			if statement != nil {
				_ = statement.Close()
			}
			t.Errorf("%s: Prepare error = %T %v, want a named 0A000 refusal", text, err, err)
		}
	}
	if len(dispatched) != len(accepted) {
		t.Fatalf("dispatched %d statements, want only the %d accepted: %q", len(dispatched), len(accepted), dispatched)
	}
}

func TestSchemaJobsParallelAndCancel(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	auth := serviceauthz.Authority{Generation: 1}
	auth.Node[0] = 1
	started := make(chan struct{}, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	backend := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil },
		DDL: func(ctx context.Context, _ serviceauthz.Authority, text string) error {
			if strings.Contains(text, "employees") {
				started <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}}
	open := func() *SQLSession {
		s, err := backend.OpenSession(ctx, pgwire.SessionIdentity{User: "alice"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	first, second, inspector := open(), open(), open()
	done := make(chan error, 2)
	run := func(s *SQLSession) {
		_, err := s.Exec(ctx, "CREATE INDEX employees_city ON employees (city)")
		done <- err
	}
	go run(first)
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("first: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go run(second)
	var queued, running uint64
	for queued == 0 {
		jobs, err := inspector.Jobs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, job := range jobs {
			if job.State == "queued" {
				queued = job.ID
			}
			if job.State == "running" {
				running = job.ID
			}
		}
		runtime.Gosched()
	}
	if _, err := inspector.Exec(ctx, "CREATE TABLE other (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{queued, running} {
		if ok, err := inspector.CancelJob(ctx, id); err != nil || !ok {
			t.Fatalf("cancel %d: %v %v", id, ok, err)
		}
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation: %v", err)
		}
	}
	if len(started) != 0 {
		t.Fatal("cancelled waiter executed")
	}
}

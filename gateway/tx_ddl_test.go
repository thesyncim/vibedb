package gateway

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func execPGStmt(t *testing.T, ctx context.Context, s pgwire.BackendSession, sqlText string, args ...any) (driver.Result, error) {
	t.Helper()
	stmt, err := s.Prepare(ctx, sqlText)
	if err != nil {
		return driver.Result{}, err
	}
	defer stmt.Close()
	return stmt.Exec(ctx, args)
}

func queryPGRows(t *testing.T, ctx context.Context, s pgwire.BackendSession, sqlText string, args ...any) ([][]string, error) {
	t.Helper()
	stmt, err := s.Prepare(ctx, sqlText)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	var rows pgwire.BackendRows
	if err := stmt.QueryInto(ctx, args, &rows); err != nil {
		return nil, err
	}
	defer rows.Close()
	ncols := len(stmt.Columns())
	var out [][]string
	for rows.Next() {
		row := make([]string, ncols)
		for i := 0; i < ncols; i++ {
			cell := rows.Cell(i)
			if cell.IsNull() {
				row[i] = "<NULL>"
			} else if txt, ok := cell.Text(); ok {
				row[i] = txt
			} else {
				row[i] = cell.String()
			}
		}
		out = append(out, row)
	}
	return out, nil
}

func TestTxDDLClusterCreateInsertSelectCommitAndIsolation(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	var batchCalls [][]string
	var batchGens []uint64
	var writeBatchCalls [][]Query

	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(_ context.Context, got serviceauthz.Authority, expectedGen uint64, stmts []string) error {
			if got != authority {
				t.Errorf("DDLBatch authority mismatch")
			}
			batchGens = append(batchGens, expectedGen)
			batchCalls = append(batchCalls, slices.Clone(stmts))
			return nil
		},
		WriteBatch: func(_ context.Context, _ serviceauthz.Authority, queries []Query) (*Result, error) {
			writeBatchCalls = append(writeBatchCalls, slices.Clone(queries))
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: int64(len(queries))}, nil
		},
	}

	s1, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()

	s2, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if err := s1.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s1, `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL, qty INTEGER)`); err != nil {
		t.Fatalf("CREATE TABLE in tx: %v", err)
	}
	if _, err := execPGStmt(t, ctx, s1, `INSERT INTO items VALUES ('{"id":"1","name":"alpha","qty":10}')`); err != nil {
		t.Fatalf("INSERT doc into uncommitted cluster table: %v", err)
	}
	if _, err := execPGStmt(t, ctx, s1, `INSERT INTO items (id, name, qty) VALUES ('2', 'beta', 20)`); err != nil {
		t.Fatalf("INSERT flat into uncommitted cluster table: %v", err)
	}

	// Read-your-own-DDL + DML works inside s1!
	got, err := queryPGRows(t, ctx, s1, `SELECT id, name, qty FROM items ORDER BY id`)
	if err != nil {
		t.Fatalf("RYOW SELECT: %v", err)
	}
	if len(got) != 2 || got[0][0] != "1" || got[0][1] != "alpha" || got[1][0] != "2" || got[1][1] != "beta" {
		t.Fatalf("RYOW rows = %v, want [[1 alpha 10] [2 beta 20]]", got)
	}

	// UPDATE + DELETE on ephemeral table works inside s1!
	if _, err := execPGStmt(t, ctx, s1, `UPDATE items SET qty = 15 WHERE id = '1'`); err != nil {
		t.Fatalf("UPDATE uncommitted cluster table: %v", err)
	}
	got2, err := queryPGRows(t, ctx, s1, `SELECT qty FROM items WHERE id = '1'`)
	if err != nil {
		t.Fatal(err)
	}
	if len(got2) != 1 || got2[0][0] != "15" {
		t.Fatalf("updated qty = %v, want [[15]]", got2)
	}

	// Shadow catalog introspection sees items in s1, invisible in s2!
	s1Tables, err := s1.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	hasItems := func(list []driver.TableInfo) bool {
		for _, tbl := range list {
			if tbl.Name == "items" {
				return true
			}
		}
		return false
	}
	if !hasItems(s1Tables) {
		t.Fatalf("s1.Tables() before commit missing 'items': %+v", s1Tables)
	}
	// pg_catalog query in s1 also sees 'items'!
	pgRows, err := queryPGRows(t, ctx, s1, `SELECT tablename FROM pg_catalog.pg_tables WHERE tablename = 'items'`)
	if err != nil {
		t.Fatalf("pg_catalog query in tx: %v", err)
	}
	if len(pgRows) != 1 || pgRows[0][0] != "items" {
		t.Fatalf("pg_catalog.pg_tables rows = %v, want [[items]]", pgRows)
	}

	s2Tables, err := s2.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if hasItems(s2Tables) {
		t.Fatalf("uncommitted table leaked to s2.Tables(): %+v", s2Tables)
	}
	if len(batchCalls) != 0 || len(writeBatchCalls) != 0 {
		t.Fatalf("RPCs dispatched before COMMIT: ddl=%d writes=%d", len(batchCalls), len(writeBatchCalls))
	}

	// COMMIT dispatches DDLBatch + atomic row replay!
	if err := s1.Commit(ctx); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}
	if len(batchCalls) != 1 || len(batchCalls[0]) != 1 {
		t.Fatalf("DDLBatch calls = %v, want 1 batch of 1 stmt", batchCalls)
	}
	if batchGens[0] != executor.catalog.Current().Generation() {
		t.Fatalf("expectedCatalogGen = %d, want %d", batchGens[0], executor.catalog.Current().Generation())
	}
	if len(writeBatchCalls) != 1 || len(writeBatchCalls[0]) != 1 || len(writeBatchCalls[0][0].Params) != 2 {
		t.Fatalf("row replay WriteBatch = %+v, want 1 batched INSERT of 2 docs", writeBatchCalls)
	}
}

func TestTxDDLClusterCreateInsertRollbackZeroRPCs(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	ddlCalls := 0
	writeCalls := 0
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(context.Context, serviceauthz.Authority, uint64, []string) error {
			ddlCalls++
			return nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			writeCalls++
			return &Result{Kind: shardservice.ResponseCompletion}, nil
		},
	}

	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE ephemeral (id TEXT PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO ephemeral (id, v) VALUES ('k1', 42)`); err != nil {
		t.Fatal(err)
	}
	rows, err := queryPGRows(t, ctx, s, `SELECT v FROM ephemeral WHERE id = 'k1'`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0][0] != "42" {
		t.Fatalf("rows before rollback = %v, want [[42]]", rows)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if ddlCalls != 0 || writeCalls != 0 {
		t.Fatalf("ROLLBACK issued RPCs: ddl=%d write=%d", ddlCalls, writeCalls)
	}
	tables, err := s.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tbl := range tables {
		if tbl.Name == "ephemeral" {
			t.Fatal("rolled-back table remained visible in Tables()")
		}
	}
}

func TestTxDDLClusterSavepointNestedRollbackAndCommit(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	var dispatchedDDL []string
	var replayedRows int
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(_ context.Context, _ serviceauthz.Authority, _ uint64, stmts []string) error {
			dispatchedDDL = append(dispatchedDDL, stmts...)
			return nil
		},
		WriteBatch: func(_ context.Context, _ serviceauthz.Authority, queries []Query) (*Result, error) {
			for _, q := range queries {
				replayedRows += len(q.Params)
			}
			return &Result{Kind: shardservice.ResponseCompletion}, nil
		},
	}

	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE t1 (id TEXT PRIMARY KEY, a TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO t1 (id, a) VALUES ('1', 'keep')`); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE t2 (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE t1 ADD COLUMN b INTEGER`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO t1 (id, a, b) VALUES ('2', 'drop', 99)`); err != nil {
		t.Fatal(err)
	}
	if err := s.RollbackTo(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	// Verify t2 is gone and t1 has only row 1 without column b before COMMIT.
	rows, err := queryPGRows(t, ctx, s, `SELECT id, a FROM t1`)
	if err != nil {
		t.Fatalf("SELECT t1 after ROLLBACK TO sp1: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != "1" || rows[0][1] != "keep" {
		t.Fatalf("t1 rows after ROLLBACK TO sp1 = %v, want [[1 keep]]", rows)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}
	if len(dispatchedDDL) != 1 || dispatchedDDL[0] != `CREATE TABLE t1 (id TEXT PRIMARY KEY, a TEXT)` {
		t.Fatalf("dispatched DDL = %v, want only CREATE TABLE t1", dispatchedDDL)
	}
	if replayedRows != 1 {
		t.Fatalf("replayedRows = %d, want 1", replayedRows)
	}
}

func TestTxDDLClusterCreateThenDropCoalescesNoOp(t *testing.T) {
	// Direct coalescer unit check including RENAME chain.
	eff, created, err := CoalesceClusterDDLBatch([]string{
		`CREATE TABLE a (id TEXT PRIMARY KEY)`,
		`ALTER TABLE a ADD COLUMN x INTEGER`,
		`ALTER TABLE a RENAME TO b`,
		`CREATE INDEX b_x ON b (x)`,
		`DROP TABLE b`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(eff) != 0 || len(created) != 0 {
		t.Fatalf("coalesced = (%v, %v), want empty", eff, created)
	}

	// End-to-end session check.
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	ddlCalls := 0
	writeCalls := 0
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(context.Context, serviceauthz.Authority, uint64, []string) error {
			ddlCalls++
			return nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			writeCalls++
			return &Result{Kind: shardservice.ResponseCompletion}, nil
		},
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE scratch (id TEXT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO scratch (id, v) VALUES ('1', 'temp')`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP TABLE scratch`); err != nil {
		t.Fatal(err)
	}
	// Querying dropped table inside tx immediately returns 42P01 (ErrTableNotFound).
	if _, err := s.Prepare(ctx, `SELECT * FROM scratch`); !errors.Is(err, driver.ErrTableNotFound) {
		t.Fatalf("SELECT dropped scratch = %v, want ErrTableNotFound", err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT coalesced no-op: %v", err)
	}
	if ddlCalls != 0 || writeCalls != 0 {
		t.Fatalf("coalesced no-op dispatched RPCs: ddl=%d write=%d", ddlCalls, writeCalls)
	}
}

func TestTxDDLClusterAlterAndCreateIndexCommitAndRollback(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	var batches [][]string
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(_ context.Context, _ serviceauthz.Authority, _ uint64, stmts []string) error {
			batches = append(batches, slices.Clone(stmts))
			return nil
		},
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Rollback path.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE messages ADD COLUMN email TEXT`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE INDEX messages_email_idx ON messages (email)`); err != nil {
		t.Fatal(err)
	}
	// Shadow Tables() reflects both the added column and the added index.
	tables, err := s.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundCol, foundIdx := false, false
	for _, tbl := range tables {
		if tbl.Name != "messages" {
			continue
		}
		for _, c := range tbl.Columns {
			if c.Path == "/email" {
				foundCol = true
			}
		}
		for _, idx := range tbl.Indexes {
			if idx.Name == "messages_email_idx" {
				foundIdx = true
			}
		}
	}
	if !foundCol || !foundIdx {
		t.Fatalf("shadow catalog missing altered col=%v or index=%v", foundCol, foundIdx)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 0 {
		t.Fatalf("rolled-back ALTER+INDEX dispatched %d batches", len(batches))
	}

	// Commit path.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE messages ADD COLUMN email TEXT`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE INDEX messages_email_idx ON messages (email)`); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT ALTER+INDEX: %v", err)
	}
	if len(batches) != 1 || len(batches[0]) != 2 {
		t.Fatalf("batches = %v, want 1 batch of 2 statements", batches)
	}
}

func TestTxDDLClusterValidationErrorsAndSavepointRecovery(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch:  func(context.Context, serviceauthz.Authority, uint64, []string) error { return nil },
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE valid_t (id TEXT PRIMARY KEY, c INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "ok"); err != nil {
		t.Fatal(err)
	}
	// Duplicate table -> ErrTableExists (42P07) and failed tx state.
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE valid_t (id TEXT PRIMARY KEY)`); !errors.Is(err, driver.ErrTableExists) {
		t.Fatalf("duplicate table = %v, want ErrTableExists", err)
	}
	if s.State() != driver.SessionFailedTransaction {
		t.Fatalf("state after DDL error = %v, want SessionFailedTransaction", s.State())
	}
	// Subsequent command must fail with ErrTransactionFailed (25P02).
	if _, err := s.Prepare(ctx, `SELECT 1`); !errors.Is(err, driver.ErrTransactionFailed) {
		t.Fatalf("command in failed tx = %v, want ErrTransactionFailed", err)
	}
	// Recover cleanly via ROLLBACK TO SAVEPOINT!
	if err := s.RollbackTo(ctx, "ok"); err != nil {
		t.Fatal(err)
	}
	if s.State() != driver.SessionInTransaction {
		t.Fatalf("state after ROLLBACK TO = %v, want SessionInTransaction", s.State())
	}
	// Duplicate column -> ErrColumnExists (42701).
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE valid_t ADD COLUMN c TEXT`); !errors.Is(err, driver.ErrColumnExists) {
		t.Fatalf("duplicate column = %v, want ErrColumnExists", err)
	}
	_ = s.RollbackTo(ctx, "ok")
	// Undefined column -> ErrUndefinedColumn (42703).
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE valid_t DROP COLUMN missing`); !errors.Is(err, query.ErrUndefinedColumn) {
		t.Fatalf("drop missing column = %v, want ErrUndefinedColumn", err)
	}
	_ = s.RollbackTo(ctx, "ok")
	// Drop primary key -> ErrDependentObjects (2BP01).
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE valid_t DROP COLUMN id`); !errors.Is(err, driver.ErrDependentObjects) {
		t.Fatalf("drop PK column = %v, want ErrDependentObjects", err)
	}
	_ = s.Rollback(ctx)
}

func TestTxDDLClusterConcurrentConflictAndReadOnlyRefusal(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(_ context.Context, _ serviceauthz.Authority, expectedGen uint64, _ []string) error {
			return driver.ErrTransactionConflict
		},
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Concurrent DDL conflict surfaces ErrTransactionConflict (40001).
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE messages ADD COLUMN tag TEXT`); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); !errors.Is(err, driver.ErrTransactionConflict) {
		t.Fatalf("concurrent DDL conflict = %v, want ErrTransactionConflict", err)
	}

	// READ ONLY refuses all DDL with ErrReadOnlyTransaction (25006).
	stmts := []string{
		`CREATE TABLE ro_t (id TEXT PRIMARY KEY)`,
		`ALTER TABLE messages ADD COLUMN ro_c TEXT`,
		`CREATE INDEX ro_idx ON messages (body)`,
		`TRUNCATE messages`,
		`DROP TABLE messages`,
		`CREATE VIEW ro_v AS SELECT id FROM messages`,
		`CREATE SEQUENCE ro_seq`,
	}
	for _, q := range stmts {
		if err := s.Begin(ctx, driver.TxOptions{ReadOnly: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := execPGStmt(t, ctx, s, q); !errors.Is(err, driver.ErrReadOnlyTransaction) {
			t.Fatalf("READ ONLY %q = %v, want ErrReadOnlyTransaction", q, err)
		}
		_ = s.Rollback(ctx)
	}
}

func TestTxDDLClusterViewsAndSequencesCommitRollbackAndSavepoint(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		ViewStore:      &memoryViews{},
		Executor:       executor,
		ProcedureStore: new(procedureTestStore),
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch:       func(context.Context, serviceauthz.Authority, uint64, []string) error { return nil },
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Rollback view + sequence DDL leaves zero committed objects.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE VIEW emp_v AS SELECT id, name FROM employees`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE SEQUENCE tx_seq START 50 INCREMENT 10`); err != nil {
		t.Fatal(err)
	}
	rows, err := queryPGRows(t, ctx, s, `SELECT nextval('tx_seq')`)
	if err != nil || len(rows) != 1 || rows[0][0] != "50" {
		t.Fatalf("nextval uncommitted sequence = (%v, %v), want [[50]]", rows, err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	ps := s.(*postgresSession)
	if views, _ := ps.Views(ctx); len(views) != 0 {
		t.Fatalf("rolled-back view leaked: %v", views)
	}
	if seqs, _ := ps.Sequences(ctx); len(seqs) != 0 {
		t.Fatalf("rolled-back sequence leaked: %v", seqs)
	}

	// Commit with savepoint rollback of DROP VIEW.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE VIEW emp_v AS SELECT id, name FROM employees`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE SEQUENCE tx_seq START 100 INCREMENT 5`); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "keep_v"); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP VIEW emp_v`); err != nil {
		t.Fatal(err)
	}
	if err := s.RollbackTo(ctx, "keep_v"); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT view + sequence: %v", err)
	}
	if views, _ := ps.Views(ctx); len(views) != 1 || views[0].Name != "emp_v" {
		t.Fatalf("committed views = %v, want [emp_v]", views)
	}
	rows, err = queryPGRows(t, ctx, s, `SELECT nextval('tx_seq')`)
	if err != nil || len(rows) != 1 || rows[0][0] != "100" {
		t.Fatalf("committed nextval = (%v, %v), want [[100]]", rows, err)
	}

	// A replacement masks the committed sequence for both lookup and listing.
	// Restoring the savepoint must discard the replacement and the added name.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "before_replace"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"CREATE SEQUENCE added_seq START 1",
		"DROP SEQUENCE tx_seq",
		"CREATE SEQUENCE tx_seq START 7",
	} {
		if _, err := execPGStmt(t, ctx, s, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if seqs, err := ps.Sequences(ctx); err != nil || len(seqs) != 2 || seqs[0].Name != "added_seq" ||
		seqs[1].Name != "tx_seq" || seqs[1].Start != 7 {
		t.Fatalf("staged sequences = %v, %v", seqs, err)
	}
	if err := s.RollbackTo(ctx, "before_replace"); err != nil {
		t.Fatal(err)
	}
	if seqs, err := ps.Sequences(ctx); err != nil || len(seqs) != 1 || seqs[0].Name != "tx_seq" || seqs[0].Start != 100 {
		t.Fatalf("restored sequences = %v, %v", seqs, err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTxDDLStatementLimitIncludesViewsAndSequences(t *testing.T) {
	ctx := t.Context()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: executor, ViewStore: &memoryViews{}, ProcedureStore: new(procedureTestStore),
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch:  func(context.Context, serviceauthz.Authority, uint64, []string) error { return nil },
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := range maxClusterTxDDLStatements {
		stmt := "ALTER SEQUENCE seq_limit RESTART WITH 10"
		switch i {
		case 0:
			stmt = "CREATE TABLE limit_t (id BIGINT PRIMARY KEY)"
		case 1:
			stmt = "CREATE VIEW limit_v AS SELECT id FROM limit_t"
		case 2:
			stmt = "CREATE SEQUENCE seq_limit"
		}
		if _, err := execPGStmt(t, ctx, s, stmt); err != nil {
			t.Fatalf("statement %d: %v", i+1, err)
		}
	}
	if _, err := execPGStmt(t, ctx, s, "DROP VIEW limit_v"); !errors.Is(err, driver.ErrTransactionTooLarge) {
		t.Fatalf("over limit: %v", err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTxDDLClusterActiveTransactionInvariantAndCompensatingRollback(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: distributedtxn.NewMemoryParticipantStore(),
	})
	if err != nil {
		t.Fatal(err)
	}

	var observedActiveAtDDL int
	var ddlLog [][]string
	backend := &PostgreSQLBackend{
		ViewStore:      &memoryViews{},
		Executor:       executor,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DistributedTxn: coord,
		DDLBatch: func(_ context.Context, _ serviceauthz.Authority, _ uint64, stmts []string) error {
			observedActiveAtDDL = coord.ActiveTxnCount()
			ddlLog = append(ddlLog, slices.Clone(stmts))
			return nil
		},
	}

	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Pure DDL inside BEGIN with DistributedTxn active: coordinator must have
	// ActiveTxnCount == 0 when DDLBatch runs (obeying schema-transition=refused-over-active-transaction)!
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount inside BEGIN = %d, want 1", coord.ActiveTxnCount())
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE clean_t (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT pure DDL with DistributedTxn: %v", err)
	}
	if observedActiveAtDDL != 0 {
		t.Fatalf("ActiveTxnCount during DDLBatch = %d, want 0 (violates schema-transition=refused-over-active-transaction)", observedActiveAtDDL)
	}
	if coord.ActiveTxnCount() != 0 {
		t.Fatalf("ActiveTxnCount after COMMIT = %d, want 0", coord.ActiveTxnCount())
	}
	if len(ddlLog) != 1 || len(ddlLog[0]) != 1 || ddlLog[0][0] != `CREATE TABLE clean_t (id TEXT PRIMARY KEY)` {
		t.Fatalf("ddlLog = %v", ddlLog)
	}

	// Compensating DROP TABLE IF EXISTS when row replay fails after DDLBatch!
	ddlLog = nil
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE fail_replay_t (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO fail_replay_t (id) VALUES ('r1')`); err != nil {
		t.Fatal(err)
	}
	// Commit will run DDLBatch (mocked no-op so fail_replay_t is not in real catalog)
	// and then replay will fail with ErrTableNotFound, triggering compensating DROP!
	if err := s.Commit(ctx); err == nil {
		t.Fatal("expected replay failure when mocked DDLBatch did not publish table")
	}
	if len(ddlLog) != 2 || len(ddlLog[1]) != 1 || ddlLog[1][0] != `DROP TABLE IF EXISTS "fail_replay_t"` {
		t.Fatalf("expected compensating DROP TABLE IF EXISTS, got ddlLog = %v", ddlLog)
	}
}

func TestTxDDLClusterMultiTableAtomicAdditionBatch(t *testing.T) {
	_, _, current := newCatalogAuthorityFixture(t)

	makeAddition := func(distName, tableName string, xorByte byte) *Snapshot {
		config, endpoints, descriptor, profile := testReplicatedTableInput(t)
		dn := distribution.DistributionName(distName)
		config.Distributions[0].Name = dn
		config.Placements[0].Distribution = dn
		config.Placements[0].Table = tableName
		profile.Table = tableName
		manifest, err := distribution.NewManifest(dn, 3, []distribution.Shard{{
			ID: "all", AllocationGeneration: 1,
			Range: distribution.KeyRange{
				Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Max: true},
			},
			Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}, Epoch: 7,
		}})
		if err != nil {
			t.Fatal(err)
		}
		config.Manifests[0] = manifest
		descriptor.Distribution = dn
		descriptor.Group.GroupID[0] ^= xorByte
		descriptor.Group.ShardIncarnation[0] ^= xorByte
		add, err := NewSnapshotWithReplicatedTableMetadata(
			config, endpoints, 1, nil, nil,
			[]ReplicatedShardDescriptor{descriptor},
			[]ReplicatedTableProfile{profile},
			[]ReplicatedTableDeclaration{{Table: tableName, CreateTable: "CREATE TABLE " + tableName + " (id TEXT PRIMARY KEY)"}},
		)
		if err != nil {
			t.Fatal(err)
		}
		return add
	}

	add1 := makeAddition("dist_batch_a", "batch_tbl_a", 0x41)
	add2 := makeAddition("dist_batch_b", "batch_tbl_b", 0x42)

	next, err := BuildReplicatedTableAdditionBatch(current, []*Snapshot{add1, add2})
	if err != nil {
		t.Fatalf("BuildReplicatedTableAdditionBatch: %v", err)
	}
	if next.Generation() != current.Generation()+1 {
		t.Fatalf("generation = %d, want %d (single atomic catalog cut)", next.Generation(), current.Generation()+1)
	}
	if _, ok := next.Placement("batch_tbl_a"); !ok {
		t.Fatal("batch_tbl_a missing from atomic catalog batch")
	}
	if _, ok := next.Placement("batch_tbl_b"); !ok {
		t.Fatal("batch_tbl_b missing from atomic catalog batch")
	}
}

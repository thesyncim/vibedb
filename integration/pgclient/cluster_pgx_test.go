package pgclient_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestPGXClusterEndpoint drives the cluster's PostgreSQL endpoint, served by
// `vibedb cluster dev --pg-listen` (three RF3 shard processes and a gateway),
// with pgx over loopback TCP. It is the real-driver counterpart of
// TestPostgreSQLClients, which covers only the embedded server. It needs the
// repository's commands built, so it runs when VIBEDB_TEST_CLUSTER_PGX=1.
func TestPGXClusterEndpoint(t *testing.T) {
	if os.Getenv("VIBEDB_TEST_CLUSTER_PGX") != "1" {
		t.Skip("set VIBEDB_TEST_CLUSTER_PGX=1 to start a development cluster and run pgx against it")
	}
	dsn, log := startDevCluster(t)
	// The statement budget starts once the commands are built and the
	// cluster is ready.
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx connect: %v", err)
	}
	defer conn.Close(context.Background())

	mustExec(t, ctx, conn, `CREATE TABLE accounts (id TEXT PRIMARY KEY, owner TEXT NOT NULL, balance INTEGER NOT NULL)`)
	mustExec(t, ctx, conn, `CREATE TABLE ledger (id TEXT PRIMARY KEY, account TEXT NOT NULL, amount INTEGER NOT NULL)`)
	// Each cluster table is provisioned as its own RF3 group, so a block that
	// writes both tables commits across two shard groups.
	for _, table := range []string{"accounts", "ledger"} {
		if !log.contains(fmt.Sprintf(`development DDL prepared table=%q`, table)) {
			t.Fatalf("table %s was not provisioned as its own group:\n%s", table, log.String())
		}
	}

	// DDL the cluster cannot enforce is refused by name before provisioning,
	// so it neither half-creates a table nor blocks the DDL that follows.
	for _, refused := range []string{
		`CREATE TABLE bad (id TEXT PRIMARY KEY, a TEXT) USING hash`,
		`CREATE TABLE bad (id TEXT PRIMARY KEY, s INTEGER DEFAULT currval('s'))`,
		`CREATE TABLE bad (a TEXT, b TEXT, c TEXT, d TEXT, e TEXT, PRIMARY KEY (a, b, c, d, e))`,
		`CREATE TABLE bad (id BOOLEAN PRIMARY KEY)`,
		`CREATE UNIQUE INDEX uq_accounts_partial ON accounts (owner) WHERE balance > 0`,
		`ALTER TABLE accounts DROP COLUMN owner CASCADE`,
		`ALTER TABLE accounts ADD CONSTRAINT fk_acct FOREIGN KEY (owner) REFERENCES ledger (id)`,
		`ALTER TABLE accounts ADD COLUMN region TEXT NOT NULL`,
	} {
		_, err := conn.Exec(ctx, refused)
		expectCode(t, refused, "0A000", err)
	}
	// Newly supported cluster DDL: single-column UNIQUE (lowered to a global
	// unique index), literal DEFAULT, and CHECK constraints enforce end-to-end
	// over pgx across the RF3 cluster.
	mustExec(t, ctx, conn, `CREATE TABLE uq_profiles (id TEXT PRIMARY KEY, email TEXT UNIQUE, note TEXT DEFAULT 'hi', age INTEGER CHECK (age > 0))`)
	mustExec(t, ctx, conn, `INSERT INTO uq_profiles (id, email, age) VALUES ($1, $2, $3)`, "u-1", "a@example.com", int64(30))
	var defaultNote string
	if err := conn.QueryRow(ctx, `SELECT note FROM uq_profiles WHERE id = $1`, "u-1").Scan(&defaultNote); err != nil || defaultNote != `"hi"` {
		t.Fatalf("DEFAULT note = %q, %v; want \"hi\"", defaultNote, err)
	}
	_, err = conn.Exec(ctx, `INSERT INTO uq_profiles (id, email, age) VALUES ($1, $2, $3)`, "u-2", "a@example.com", int64(25))
	expectCode(t, "duplicate UNIQUE email", "23505", err)
	_, err = conn.Exec(ctx, `INSERT INTO uq_profiles (id, email, age) VALUES ($1, $2, $3)`, "u-3", "b@example.com", int64(-1))
	expectCode(t, "CHECK violation", "23514", err)

	// Composite PRIMARY KEY (k1..k4) enforces end-to-end over pgx across the RF3 cluster.
	mustExec(t, ctx, conn, `CREATE TABLE comp_edges (src TEXT, dst TEXT, weight INTEGER NOT NULL, PRIMARY KEY (src, dst))`)
	mustExec(t, ctx, conn, `INSERT INTO comp_edges (src, dst, weight) VALUES ($1, $2, $3)`, "n1", "n2", int64(42))
	var weight int64
	if err := conn.QueryRow(ctx, `SELECT weight FROM comp_edges WHERE src = $1 AND dst = $2`, "n1", "n2").Scan(&weight); err != nil || weight != 42 {
		t.Fatalf("composite PK SELECT = %d, %v; want 42", weight, err)
	}
	_, err = conn.Exec(ctx, `INSERT INTO comp_edges (src, dst, weight) VALUES ($1, $2, $3)`, "n1", "n2", int64(99))
	expectCode(t, "duplicate composite PK", "23505", err)

	mustExec(t, ctx, conn, `ALTER TABLE accounts ADD COLUMN region TEXT`)
	_, err = conn.Exec(ctx, `ALTER TABLE accounts ADD COLUMN region TEXT`)
	expectCode(t, "duplicate ADD COLUMN", "42701", err)
	mustExec(t, ctx, conn, `ALTER TABLE accounts ADD COLUMN IF NOT EXISTS region TEXT`)
	// The declarations rewritten by ADD COLUMN keep NOT NULL: a row without
	// owner is still refused, as a NOT NULL violation.
	_, err = conn.Exec(ctx, `INSERT INTO accounts (id, balance) VALUES ($1, $2)`, "no-owner", int64(1))
	expectCode(t, "NOT NULL after ADD COLUMN", "23502", err)
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM accounts`, 0)
	// A refused DDL statement leaves no table behind and does not block the
	// next one on the same connection.
	_, err = conn.Exec(ctx, `CREATE TABLE bad (a TEXT, b TEXT, c TEXT, d TEXT, e TEXT, PRIMARY KEY (a, b, c, d, e))`)
	expectCode(t, "refused CREATE TABLE", "0A000", err)
	mustExec(t, ctx, conn, `CREATE TABLE audit (id TEXT PRIMARY KEY, note TEXT)`)
	mustExec(t, ctx, conn, `INSERT INTO audit (id, note) VALUES ($1, $2)`, "a-1", "after a refused DDL")
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM audit`, 1)
	// The refused table does not exist: reading or writing it is 42P01, as on
	// the embedded endpoint.
	_, err = conn.Exec(ctx, `SELECT 1 FROM bad`)
	expectCode(t, "SELECT from a refused table", "42P01", err)
	_, err = conn.Exec(ctx, `INSERT INTO bad (id) VALUES ($1)`, "b-1")
	expectCode(t, "INSERT into a refused table", "42P01", err)
	_, err = conn.Prepare(ctx, "select_bad", `SELECT id FROM bad WHERE id = $1`)
	expectCode(t, "prepare against a refused table", "42P01", err)

	// Extended protocol, prepared statements, typed parameters.
	if _, err := conn.Prepare(ctx, "insert_account", `INSERT INTO accounts (id, owner, balance) VALUES ($1, $2, $3)`); err != nil {
		t.Fatalf("prepare insert: %v", err)
	}
	for i, owner := range []string{"ada", "brian", "carol"} {
		tag, err := conn.Exec(ctx, "insert_account", fmt.Sprintf("acct-%d", i), owner, int64(100*(i+1)))
		if err != nil || tag.String() != "INSERT 0 1" {
			t.Fatalf("prepared insert %d: tag=%q err=%v", i, tag, err)
		}
	}
	var owner string
	var balance int64
	if err := conn.QueryRow(ctx, `SELECT owner, balance FROM accounts WHERE id = $1`, "acct-1").Scan(&owner, &balance); err != nil {
		t.Fatalf("typed SELECT: %v", err)
	}
	// A plain projection of a declared column is typed json on the cluster
	// endpoint, so a text value arrives as its JSON string literal.
	if owner != `"brian"` || balance != 200 {
		t.Fatalf("typed SELECT = %q %d, want \"brian\" 200", owner, balance)
	}
	tag, err := conn.Exec(ctx, `UPDATE accounts SET balance = balance + $1 WHERE id = $2`, int64(5), "acct-0")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("UPDATE: tag=%q err=%v", tag, err)
	}
	var returned int64
	if err := conn.QueryRow(ctx, `INSERT INTO accounts (id, owner, balance) VALUES ($1, $2, $3) RETURNING balance`, "acct-3", "dora", int64(7)).Scan(&returned); err != nil || returned != 7 {
		t.Fatalf("INSERT ... RETURNING = %d, %v; want 7", returned, err)
	}
	mustExec(t, ctx, conn, `DELETE FROM accounts WHERE id = $1`, "acct-3")
	if err := conn.QueryRow(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = $1 RETURNING balance`, "acct-0").Scan(&returned); err != nil || returned != 106 {
		t.Fatalf("UPDATE ... RETURNING = %d, %v; want 106", returned, err)
	}
	if err := conn.QueryRow(ctx, `DELETE FROM accounts WHERE id = $1 RETURNING owner`, "acct-2").Scan(&owner); err != nil || owner != `"carol"` {
		t.Fatalf("DELETE ... RETURNING = %q, %v; want carol", owner, err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM accounts`, 2)
	scanned, err := conn.Query(ctx, `UPDATE accounts SET balance = balance + 0 WHERE balance > $1 RETURNING id`, int64(0))
	if err != nil {
		t.Fatal(err)
	}
	var updated int
	for scanned.Next() {
		updated++
	}
	if scanned.Close(); scanned.Err() != nil || updated != 2 {
		t.Fatalf("non-key UPDATE ... RETURNING rows = %d, %v; want 2", updated, scanned.Err())
	}

	// A standalone write the shard refuses for its data reports the
	// violation, at once and without retries: the same write fails the same
	// way every time, so it is never a retryable 40001.
	started := time.Now()
	_, err = conn.Exec(ctx, `INSERT INTO accounts (id, owner, balance) VALUES ($1, $2, $3)`, "acct-0", "dup", int64(1))
	expectCode(t, "standalone duplicate key", "23505", err)
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("standalone duplicate key took %s; a data refusal must not be retried", elapsed)
	}
	_, err = conn.Exec(ctx, `INSERT INTO accounts (id, owner, balance) VALUES ('typed', 'x', 'not a number')`)
	expectCode(t, "standalone column type", "23514", err)
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM accounts WHERE id = 'typed'`, 0)

	// 23505: a duplicate primary key inside a block.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO accounts (id, owner, balance) VALUES ($1, $2, $3)`, "acct-0", "dup", int64(1))
	expectCode(t, "duplicate key", "23505", err)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// A statement inside a block that violates NOT NULL fails immediately at
	// Exec with 23502, rolls back with nothing written, and leaves the
	// connection usable.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, tx, `INSERT INTO ledger (id, account, amount) VALUES ($1, $2, $3)`, "blk-1", "acct-0", int64(1))
	_, err = tx.Exec(ctx, `INSERT INTO accounts (id, balance) VALUES ($1, $2)`, "blk-no-owner", int64(1))
	expectCode(t, "NOT NULL inside BEGIN", "23502", err)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger WHERE id = 'blk-1'`, 0)
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM accounts WHERE id = 'blk-no-owner'`, 0)

	// BEGIN / COMMIT across both groups.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, tx, `UPDATE accounts SET balance = balance - 10 WHERE id = $1`, "acct-0")
	mustTxExec(t, ctx, tx, `INSERT INTO ledger (id, account, amount) VALUES ($1, $2, $3)`, "entry-1", "acct-0", int64(-10))
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("COMMIT across two groups: %v", err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 1)
	if err := conn.QueryRow(ctx, `SELECT balance FROM accounts WHERE id = $1`, "acct-0").Scan(&balance); err != nil || balance != 96 {
		t.Fatalf("balance after commit = %d, %v; want 96", balance, err)
	}

	// BEGIN / ROLLBACK across both groups leaves neither write.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, tx, `UPDATE accounts SET balance = 0 WHERE id = $1`, "acct-0")
	mustTxExec(t, ctx, tx, `INSERT INTO ledger (id, account, amount) VALUES ($1, $2, $3)`, "entry-2", "acct-0", int64(-96))
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 1)
	if err := conn.QueryRow(ctx, `SELECT balance FROM accounts WHERE id = $1`, "acct-0").Scan(&balance); err != nil || balance != 96 {
		t.Fatalf("balance after rollback = %d, %v; want 96", balance, err)
	}

	// 40001: two blocks write the same row; the second COMMIT loses.
	other, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(context.Background())
	first, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := other.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, first, `UPDATE accounts SET balance = 1 WHERE id = $1`, "acct-1")
	mustTxExec(t, ctx, second, `UPDATE accounts SET balance = 2 WHERE id = $1`, "acct-1")
	if err := first.Commit(ctx); err != nil {
		t.Fatalf("first COMMIT: %v", err)
	}
	expectCode(t, "conflicting COMMIT", "40001", second.Commit(ctx))

	// Interactive INSERT ... SELECT inside BEGIN stages rows atomically and
	// discards them cleanly on ROLLBACK.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, tx, `INSERT INTO ledger (id, account, amount) SELECT id, id, balance FROM accounts`)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 1)

	// Transactional DDL inside BEGIN stages cleanly and is discarded on ROLLBACK.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, tx, `INSERT INTO ledger (id, account, amount) VALUES ($1, $2, $3)`, "entry-3", "acct-1", int64(7))
	mustTxExec(t, ctx, tx, `CREATE TABLE tx_rolled_back (id TEXT PRIMARY KEY)`)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 1)

	// 0A000 inside BEGIN: the block fails, nothing commits, and the next
	// statement reports 25P02 until ROLLBACK. FOR UPDATE with DISTINCT is
	// permanently refused with 0A000 per PostgreSQL semantics.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustTxExec(t, ctx, tx, `INSERT INTO ledger (id, account, amount) VALUES ($1, $2, $3)`, "entry-3", "acct-1", int64(7))
	_, err = tx.Exec(ctx, `SELECT DISTINCT id FROM accounts FOR UPDATE`)
	expectCode(t, "FOR UPDATE with DISTINCT inside BEGIN", "0A000", err)
	_, err = tx.Exec(ctx, `SELECT 1 FROM accounts`)
	expectCode(t, "statement after a refused one", "25P02", err)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 1)

	// Distributed pessimistic row locks: FOR UPDATE / NOWAIT / SKIP LOCKED work
	// both standalone and inside interactive transactions across cluster connections.
	var lockedID string
	if err := conn.QueryRow(ctx, `SELECT id FROM accounts WHERE id = $1 FOR UPDATE`, "acct-0").Scan(&lockedID); err != nil || lockedID != `"acct-0"` {
		t.Fatalf("standalone FOR UPDATE: id=%q err=%v", lockedID, err)
	}
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, `SELECT id FROM accounts WHERE id = $1 FOR UPDATE`, "acct-0").Scan(&lockedID); err != nil || lockedID != `"acct-0"` {
		t.Fatalf("tx FOR UPDATE: id=%q err=%v", lockedID, err)
	}
	conn2, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx connect second session: %v", err)
	}
	defer conn2.Close(ctx)
	_, err = conn2.Exec(ctx, `SELECT id FROM accounts WHERE id = $1 FOR UPDATE NOWAIT`, "acct-0")
	expectCode(t, "concurrent FOR UPDATE NOWAIT", "55P03", err)
	var skippedID string
	if err := conn2.QueryRow(ctx, `SELECT id FROM accounts ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&skippedID); err != nil || skippedID != `"acct-1"` {
		t.Fatalf("concurrent FOR UPDATE SKIP LOCKED: id=%q err=%v, want \"acct-1\"", skippedID, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := conn2.QueryRow(ctx, `SELECT id FROM accounts WHERE id = $1 FOR UPDATE NOWAIT`, "acct-0").Scan(&lockedID); err != nil || lockedID != `"acct-0"` {
		t.Fatalf("FOR UPDATE NOWAIT after rollback: id=%q err=%v", lockedID, err)
	}

	// COPY FROM is atomic: a failing row commits nothing, and a load larger
	// than one replicated command commits whole as a paged target.
	copyText := func(sql string, data string) error {
		_, err := conn.PgConn().CopyFrom(ctx, strings.NewReader(data), sql)
		return err
	}
	expectCode(t, "COPY with a bad row", "22P02",
		copyText(`COPY ledger (id, account, amount) FROM STDIN`, "c-1\tacct-0\t1\nc-2\tacct-0\tbad\n"))
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 1)
	var big strings.Builder
	// Exceed replicatedstate.MaxDistinctMutations (256), the mutation bound of
	// one replicated command, by one row.
	for i := 0; i < 257; i++ {
		fmt.Fprintf(&big, "big-%03d\tacct-0\t%d\n", i, i)
	}
	if err := copyText(`COPY ledger (id, account, amount) FROM STDIN`, big.String()); err != nil {
		t.Fatalf("COPY past one command's mutation bound: %v", err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 258)
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger WHERE id LIKE 'big-%'`, 257)
	if err := copyText(`COPY ledger (id, account, amount) FROM STDIN`, "c-1\tacct-0\t1\nc-2\tacct-1\t2\n"); err != nil {
		t.Fatalf("COPY of two rows: %v", err)
	}
	expectRows(t, ctx, conn, `SELECT COUNT(*) FROM ledger`, 260)
}

func mustExec(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func mustTxExec(t *testing.T, ctx context.Context, tx pgx.Tx, sql string, args ...any) {
	t.Helper()
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func expectRows(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string, want int64) {
	t.Helper()
	var got int64
	if err := conn.QueryRow(ctx, sql).Scan(&got); err != nil || got != want {
		t.Fatalf("%s = %d, %v; want %d", sql, got, err, want)
	}
}

func expectCode(t *testing.T, what, code string, err error) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("%s: error %v, want SQLSTATE %s", what, err, code)
	}
}

type processLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *processLog) add(line string) {
	l.mu.Lock()
	l.lines = append(l.lines, line)
	l.mu.Unlock()
}

func (l *processLog) contains(fragment string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, fragment) {
			return true
		}
	}
	return false
}

func (l *processLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

// startDevCluster builds the cluster commands from this repository and runs
// `vibedb cluster dev` with a PostgreSQL listener, returning a pgx DSN.
func startDevCluster(t *testing.T) (string, *processLog) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	// The cluster keeps Unix sockets under its root; keep the path short.
	root, err := os.MkdirTemp("/tmp", "vdb-pgx-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	bin := filepath.Join(root, "bin")
	repository, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"vibedb", "vibedb-shard", "vibedb-gateway"} {
		build := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", filepath.Join(bin, command), "./cmd/"+command)
		build.Dir = repository
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", command, err, out)
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()

	clusterArgs := []string{"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address}
	// VIBEDB_TEST_CLUSTER_ARGS appends flags, for example the node disk
	// reserve flags on a nearly full development disk.
	clusterArgs = append(clusterArgs, strings.Fields(os.Getenv("VIBEDB_TEST_CLUSTER_ARGS"))...)
	cluster := exec.Command(filepath.Join(bin, "vibedb"), clusterArgs...)
	output, err := cluster.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cluster.Stderr = cluster.Stdout
	if err := cluster.Start(); err != nil {
		t.Fatal(err)
	}
	log := &processLog{}
	ready := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(output)
		signalled := false
		for scanner.Scan() {
			line := scanner.Text()
			log.add(line)
			if !signalled && strings.Contains(line, "VibeDB development RF3 physical cluster ready:") {
				signalled = true
				close(ready)
			}
		}
	}()
	t.Cleanup(func() {
		_ = cluster.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = cluster.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			_ = cluster.Process.Kill()
			<-done
		}
		if t.Failed() {
			t.Log(log.String())
		}
	})
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatalf("cluster did not become ready:\n%s", log.String())
	}
	return fmt.Sprintf("postgres://local@%s/vibedb?sslmode=disable", address), log
}

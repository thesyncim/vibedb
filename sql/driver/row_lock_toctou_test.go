package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

// TestRowLockReadCommittedSnapshotToAcquireTOCTOU deterministically reproduces
// the lost-update window where a concurrent writer commits and releases its row
// lock between beginQueryStatement and rowLocks.acquire (so acquire returns
// waited == false). Under Read Committed, FOR UPDATE / NOWAIT / SKIP LOCKED
// must still refresh against the post-commit snapshot while holding the lock.
func TestRowLockReadCommittedSnapshotToAcquireTOCTOU(t *testing.T) {
	lockClauses := []string{
		"FOR UPDATE",
		"FOR UPDATE NOWAIT",
		"FOR UPDATE SKIP LOCKED",
	}
	for _, lockClause := range lockClauses {
		t.Run(lockClause, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rc_toctou.vdb")
			db, connector := openConnectorDB(t, path)
			db.SetMaxOpenConns(4)

			if _, err := db.Exec(`
				CREATE TABLE accounts (
					id INTEGER PRIMARY KEY,
					balance BIGINT NOT NULL
				)
			`); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO accounts (id, balance) VALUES (1, 1000), (2, 1000)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			ctx := context.Background()
			tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx tx1: %v", err)
			}
			defer func() { _ = tx1.Rollback() }()

			fired := false
			var hookErr error
			rowLockBeforeAcquireHook = func(table string, attempt int, candidatePKs []string) {
				if table != "accounts" || attempt != 0 || fired {
					return
				}
				fired = true
				// Commit a concurrent transfer of 19 from account 1 to account 2
				// and release all locks BEFORE tx1 calls rowLocks.acquire, so
				// tx1's acquire returns waited == false.
				tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					hookErr = fmt.Errorf("BeginTx tx2: %w", err)
					return
				}
				if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance - 19 WHERE id = 1`); err != nil {
					_ = tx2.Rollback()
					hookErr = fmt.Errorf("tx2 debit: %w", err)
					return
				}
				if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance + 19 WHERE id = 2`); err != nil {
					_ = tx2.Rollback()
					hookErr = fmt.Errorf("tx2 credit: %w", err)
					return
				}
				if err := tx2.Commit(); err != nil {
					hookErr = fmt.Errorf("tx2 commit: %w", err)
					return
				}
			}
			defer func() { rowLockBeforeAcquireHook = nil }()

			var bal1 int64
			q := fmt.Sprintf(`SELECT balance FROM accounts WHERE id = 1 %s`, lockClause)
			if err := tx1.QueryRowContext(ctx, q).Scan(&bal1); err != nil {
				t.Fatalf("tx1 %s: %v", lockClause, err)
			}
			if hookErr != nil {
				t.Fatalf("concurrent tx2 in hook failed: %v", hookErr)
			}
			if !fired {
				t.Fatal("rowLockBeforeAcquireHook did not fire")
			}
			if bal1 != 981 {
				t.Fatalf("tx1 observed stale balance=%d after concurrent commit (want 981)", bal1)
			}

			// Complete tx1's transfer of 10 from account 1 to account 2 using
			// the value read under FOR UPDATE and confirm strict conservation.
			var bal2 int64
			q2 := fmt.Sprintf(`SELECT balance FROM accounts WHERE id = 2 %s`, lockClause)
			if err := tx1.QueryRowContext(ctx, q2).Scan(&bal2); err != nil {
				t.Fatalf("tx1 lock account 2: %v", err)
			}
			if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = ? WHERE id = 1`, bal1-10); err != nil {
				t.Fatalf("tx1 debit: %v", err)
			}
			if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = ? WHERE id = 2`, bal2+10); err != nil {
				t.Fatalf("tx1 credit: %v", err)
			}
			if err := tx1.Commit(); err != nil {
				t.Fatalf("tx1 commit: %v", err)
			}

			var sumBal int64
			if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&sumBal); err != nil {
				t.Fatalf("SUM(balance): %v", err)
			}
			if sumBal != 2000 {
				t.Fatalf("CONSERVATION VIOLATION: SUM(balance)=%d, want 2000", sumBal)
			}
			assertZeroLeakedRowLocks(t, connector)
		})
	}
}

// TestRowLockRepeatableReadSnapshotToAcquireTOCTOU verifies that under
// REPEATABLE READ (and SERIALIZABLE), FOR UPDATE / NOWAIT / SKIP LOCKED report
// ErrTransactionConflict when a concurrent transaction committed an update to
// the target row after our snapshot began, even when lock acquisition does not
// block (waited == false).
func TestRowLockRepeatableReadSnapshotToAcquireTOCTOU(t *testing.T) {
	lockClauses := []string{
		"FOR UPDATE",
		"FOR UPDATE NOWAIT",
		"FOR UPDATE SKIP LOCKED",
	}
	for _, lockClause := range lockClauses {
		t.Run(lockClause, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rr_toctou.vdb")
			db, connector := openConnectorDB(t, path)
			db.SetMaxOpenConns(4)

			if _, err := db.Exec(`
				CREATE TABLE accounts (
					id INTEGER PRIMARY KEY,
					balance BIGINT NOT NULL
				)
			`); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO accounts (id, balance) VALUES (1, 1000), (2, 1000)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			ctx := context.Background()
			tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTx tx1: %v", err)
			}
			defer func() { _ = tx1.Rollback() }()

			// Pin tx1's REPEATABLE READ snapshot on account 1.
			var bal1 int64
			if err := tx1.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&bal1); err != nil {
				t.Fatalf("tx1 pin snapshot: %v", err)
			}

			// Concurrently modify and commit account 2, releasing any locks so
			// tx1's subsequent lock acquisition on account 2 does not block.
			if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = 981 WHERE id = 2`); err != nil {
				t.Fatalf("concurrent update account 2: %v", err)
			}

			var bal2 int64
			q := fmt.Sprintf(`SELECT balance FROM accounts WHERE id = 2 %s`, lockClause)
			err = tx1.QueryRowContext(ctx, q).Scan(&bal2)
			if !errors.Is(err, ErrTransactionConflict) {
				t.Fatalf("tx1 %s on concurrently updated row = (bal=%d, err=%v), want ErrTransactionConflict", lockClause, bal2, err)
			}
			if err := tx1.Rollback(); err != nil {
				t.Fatalf("tx1 rollback: %v", err)
			}
			assertZeroLeakedRowLocks(t, connector)
		})
	}
}

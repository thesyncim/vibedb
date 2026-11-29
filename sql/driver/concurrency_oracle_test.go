package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func isExpectedConcurrencyRetryErr(err error) bool {
	if err == nil {
		return false
	}
	var lockErr *LockNotAvailableError
	if errors.As(err, &lockErr) {
		return true
	}
	if errors.Is(err, ErrTransactionConflict) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "could not obtain lock") ||
		strings.Contains(msg, "concurrent") ||
		strings.Contains(msg, "serialization") ||
		strings.Contains(msg, "write conflict")
}

func assertZeroLeakedRowLocks(t *testing.T, connector *dbConnector) {
	t.Helper()
	connector.db.rowLocks.mu.Lock()
	leaked := len(connector.db.rowLocks.entries)
	connector.db.rowLocks.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("leaked %d row lock entries after all transactions completed", leaked)
	}
}

// TestConcurrencyOracleBankTransferConservation is a Jepsen/Elle-style
// randomized multi-worker concurrency checker under -race. It exercises:
//   - 10 concurrent transfer workers + 2 concurrent snapshot auditors (12 conns)
//   - Mixed isolation levels (READ COMMITTED / REPEATABLE READ / SERIALIZABLE)
//   - SELECT ... FOR UPDATE / FOR UPDATE NOWAIT / FOR UPDATE SKIP LOCKED
//   - SAVEPOINT / ROLLBACK TO SAVEPOINT, random ROLLBACK and COMMIT
//   - Strict conservation: SUM(balance) == initialSum at EVERY snapshot & end
//   - Zero lost updates: SUM(version) == 2 * committedTransfers
//   - Zero leaked row locks in db.rowLocks
func TestConcurrencyOracleBankTransferConservation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bank_oracle.vdb")
	db, connector := openConnectorDB(t, path)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	if _, err := db.Exec(`
		CREATE TABLE accounts (
			id INTEGER PRIMARY KEY,
			balance BIGINT NOT NULL,
			version BIGINT NOT NULL
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", err)
	}

	const (
		numAccounts     = 8
		initialBalance  = int64(1000)
		initialSum      = numAccounts * initialBalance
		numWorkers      = 10
		txsPerWorker    = 25
		numAuditors     = 2
	)

	for id := 1; id <= numAccounts; id++ {
		if _, err := db.Exec(`INSERT INTO accounts (id, balance, version) VALUES (?, ?, 0)`, id, initialBalance); err != nil {
			t.Fatalf("seed account %d: %v", id, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	var (
		committedTransfers atomic.Int64
		rolledBackTxs      atomic.Int64
		lockConflicts      atomic.Int64
		txConflicts        atomic.Int64
		auditSnapshots     atomic.Int64
		stopAuditors       atomic.Bool
		errOnce            sync.Once
		firstErr           error
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	levels := []stdsql.IsolationLevel{
		stdsql.LevelReadCommitted,
		stdsql.LevelRepeatableRead,
		stdsql.LevelSerializable,
	}

	var auditWG sync.WaitGroup
	for a := 0; a < numAuditors; a++ {
		auditWG.Add(1)
		go func(auditorID int) {
			defer auditWG.Done()
			rng := rand.New(rand.NewSource(int64(0xa0d17000) + int64(auditorID)))
			for !stopAuditors.Load() && ctx.Err() == nil {
				lvl := levels[rng.Intn(len(levels))]
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: lvl, ReadOnly: true})
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("auditor %d begin (%v): %w", auditorID, lvl, err))
					return
				}
				var sumBal, cnt int64
				err = tx.QueryRowContext(ctx, `SELECT SUM(balance), COUNT(*) FROM accounts`).Scan(&sumBal, &cnt)
				_ = tx.Rollback()
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if isExpectedConcurrencyRetryErr(err) {
						continue
					}
					recordErr(fmt.Errorf("auditor %d query (%v): %w", auditorID, lvl, err))
					return
				}
				if cnt != numAccounts || sumBal != initialSum {
					recordErr(fmt.Errorf(
						"CONSERVATION VIOLATION in auditor %d (%v): SUM(balance)=%d (want %d), COUNT=%d (want %d)",
						auditorID, lvl, sumBal, initialSum, cnt, numAccounts,
					))
					return
				}
				auditSnapshots.Add(1)
				runtime.Gosched()
			}
		}(a)
	}

	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(0xba4c0000) + int64(workerID)))
			for iter := 0; iter < txsPerWorker && ctx.Err() == nil; iter++ {
				lvl := levels[rng.Intn(len(levels))]
				fromID := 1 + rng.Intn(numAccounts)
				toID := 1 + rng.Intn(numAccounts)
				if toID == fromID {
					toID = (fromID % numAccounts) + 1
				}
				amount := int64(1 + rng.Intn(50))

				lockMode := rng.Intn(3) // 0: FOR UPDATE, 1: FOR UPDATE NOWAIT, 2: FOR UPDATE SKIP LOCKED
				lockClause := "FOR UPDATE"
				firstID, secondID := fromID, toID
				switch lockMode {
				case 0:
					// Canonical lock ordering prevents application-level AB/BA deadlock on blocking FOR UPDATE.
					if firstID > secondID {
						firstID, secondID = secondID, firstID
					}
				case 1:
					lockClause = "FOR UPDATE NOWAIT"
				case 2:
					lockClause = "FOR UPDATE SKIP LOCKED"
				}

				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: lvl})
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d iter %d begin: %w", workerID, iter, err))
					return
				}

				readLocked := func(id int) (bal, ver int64, skipped bool, err error) {
					q := fmt.Sprintf(`SELECT balance, version FROM accounts WHERE id = ? %s`, lockClause)
					err = tx.QueryRowContext(ctx, q, id).Scan(&bal, &ver)
					if errors.Is(err, stdsql.ErrNoRows) && lockMode == 2 {
						return 0, 0, true, nil
					}
					return bal, ver, false, err
				}

				bal1, ver1, skip1, err := readLocked(firstID)
				if err != nil || skip1 {
					_ = tx.Rollback()
					if skip1 {
						lockConflicts.Add(1)
						continue
					}
					if isExpectedConcurrencyRetryErr(err) {
						lockConflicts.Add(1)
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d iter %d lock(%d, %s): %w", workerID, iter, firstID, lockClause, err))
					return
				}

				bal2, ver2, skip2, err := readLocked(secondID)
				if err != nil || skip2 {
					_ = tx.Rollback()
					if skip2 {
						lockConflicts.Add(1)
						continue
					}
					if isExpectedConcurrencyRetryErr(err) {
						lockConflicts.Add(1)
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d iter %d lock(%d, %s): %w", workerID, iter, secondID, lockClause, err))
					return
				}

				var fromBal, fromVer, toBal, toVer int64
				if firstID == fromID {
					fromBal, fromVer, toBal, toVer = bal1, ver1, bal2, ver2
				} else {
					fromBal, fromVer, toBal, toVer = bal2, ver2, bal1, ver1
				}

				// Randomly exercise SAVEPOINT / ROLLBACK TO SAVEPOINT with a bogus unbalanced debit.
				if rng.Intn(3) == 0 {
					if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_transfer`); err != nil {
						_ = tx.Rollback()
						recordErr(fmt.Errorf("worker %d SAVEPOINT: %w", workerID, err))
						return
					}
					if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - 999999, version = version + 77 WHERE id = ?`, fromID); err != nil {
						_ = tx.Rollback()
						if isExpectedConcurrencyRetryErr(err) {
							txConflicts.Add(1)
							continue
						}
						recordErr(fmt.Errorf("worker %d bogus savepoint update: %w", workerID, err))
						return
					}
					if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_transfer`); err != nil {
						_ = tx.Rollback()
						recordErr(fmt.Errorf("worker %d ROLLBACK TO SAVEPOINT: %w", workerID, err))
						return
					}
				}

				// Perform read-modify-write using the exact values read under FOR UPDATE.
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = ?, version = ? WHERE id = ?`, fromBal-amount, fromVer+1, fromID); err != nil {
					_ = tx.Rollback()
					if isExpectedConcurrencyRetryErr(err) {
						txConflicts.Add(1)
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d debit: %w", workerID, err))
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = ?, version = ? WHERE id = ?`, toBal+amount, toVer+1, toID); err != nil {
					_ = tx.Rollback()
					if isExpectedConcurrencyRetryErr(err) {
						txConflicts.Add(1)
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d credit: %w", workerID, err))
					return
				}

				// Randomly roll back ~20% of transactions.
				if rng.Intn(5) == 0 {
					if err := tx.Rollback(); err != nil {
						recordErr(fmt.Errorf("worker %d rollback: %w", workerID, err))
						return
					}
					rolledBackTxs.Add(1)
					continue
				}

				if err := tx.Commit(); err != nil {
					if isExpectedConcurrencyRetryErr(err) {
						txConflicts.Add(1)
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d commit (%v): %w", workerID, lvl, err))
					return
				}
				committedTransfers.Add(1)
			}
		}(w)
	}

	wg.Wait()
	stopAuditors.Store(true)
	auditWG.Wait()

	if firstErr != nil {
		t.Fatal(firstErr)
	}
	if committedTransfers.Load() == 0 {
		t.Fatalf("expected committed transfers > 0 (lockConflicts=%d, txConflicts=%d, rollbacks=%d)",
			lockConflicts.Load(), txConflicts.Load(), rolledBackTxs.Load())
	}

	var finalSum, finalVersionSum, finalCount int64
	if err := db.QueryRow(`SELECT SUM(balance), SUM(version), COUNT(*) FROM accounts`).Scan(&finalSum, &finalVersionSum, &finalCount); err != nil {
		t.Fatalf("final check: %v", err)
	}
	if finalCount != numAccounts {
		t.Fatalf("final account count = %d, want %d", finalCount, numAccounts)
	}
	if finalSum != initialSum {
		t.Fatalf("FINAL CONSERVATION VIOLATION: SUM(balance) = %d, want %d", finalSum, initialSum)
	}
	wantVersionSum := 2 * committedTransfers.Load()
	if finalVersionSum != wantVersionSum {
		t.Fatalf("LOST UPDATE DETECTED: SUM(version) = %d, want %d (committedTransfers=%d)",
			finalVersionSum, wantVersionSum, committedTransfers.Load())
	}

	assertZeroLeakedRowLocks(t, connector)
	t.Logf("bank oracle passed: committed=%d rollbacks=%d lockConflicts=%d txConflicts=%d auditSnapshots=%d",
		committedTransfers.Load(), rolledBackTxs.Load(), lockConflicts.Load(), txConflicts.Load(), auditSnapshots.Load())
}

// TestConcurrencyOracleJobQueueSkipLockedStress stresses 12 concurrent workers
// claiming & deleting/updating jobs with SELECT ... LIMIT 1 FOR UPDATE SKIP LOCKED
// under -race, asserting every job is claimed by exactly 1 worker (zero duplicates,
// zero starvation, zero leaked row locks).
func TestConcurrencyOracleJobQueueSkipLockedStress(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job_queue_oracle.vdb")
	db, connector := openConnectorDB(t, path)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	if _, err := db.Exec(`
		CREATE TABLE jobs (
			id INTEGER PRIMARY KEY,
			status TEXT NOT NULL,
			worker INTEGER NOT NULL,
			attempts INTEGER NOT NULL
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE jobs: %v", err)
	}

	const (
		numJobs    = 60
		numWorkers = 12
	)
	for id := 1; id <= numJobs; id++ {
		if _, err := db.Exec(`INSERT INTO jobs (id, status, worker, attempts) VALUES (?, 'pending', 0, 0)`, id); err != nil {
			t.Fatalf("seed job %d: %v", id, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	var (
		mu             sync.Mutex
		claimedBy      = make(map[int]int, numJobs)
		deletedCount   atomic.Int64
		updatedCount   atomic.Int64
		abortedClaims  atomic.Int64
		errOnce        sync.Once
		firstErr       error
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(0x90b00000) + int64(workerID)))
			for ctx.Err() == nil {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d begin: %w", workerID, err))
					return
				}

				// Randomly exercise SAVEPOINT before FOR UPDATE SKIP LOCKED + ROLLBACK TO SAVEPOINT
				// to verify row locks acquired after a savepoint are released cleanly with zero starvation.
				useSavepoint := rng.Intn(8) == 0
				if useSavepoint {
					if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_claim`); err != nil {
						_ = tx.Rollback()
						recordErr(fmt.Errorf("worker %d savepoint: %w", workerID, err))
						return
					}
				}

				var jobID int
				err = tx.QueryRowContext(ctx, `SELECT id FROM jobs WHERE status = 'pending' ORDER BY id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&jobID)
				if errors.Is(err, stdsql.ErrNoRows) {
					_ = tx.Rollback()
					// Check whether any pending jobs still exist (possibly locked by another worker).
					var remaining int64
					if qErr := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE status = 'pending'`).Scan(&remaining); qErr != nil {
						if ctx.Err() != nil {
							return
						}
						recordErr(fmt.Errorf("worker %d check remaining: %w", workerID, qErr))
						return
					}
					if remaining == 0 {
						return
					}
					time.Sleep(time.Millisecond)
					continue
				}
				if err != nil {
					_ = tx.Rollback()
					if isExpectedConcurrencyRetryErr(err) {
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d claim: %w", workerID, err))
					return
				}

				if useSavepoint {
					if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_claim`); err != nil {
						_ = tx.Rollback()
						recordErr(fmt.Errorf("worker %d rollback to savepoint: %w", workerID, err))
						return
					}
					_ = tx.Commit()
					abortedClaims.Add(1)
					runtime.Gosched()
					continue
				}

				// Randomly abort ~15% of claims to verify lock release & zero starvation.
				if rng.Intn(7) == 0 {
					_ = tx.Rollback()
					abortedClaims.Add(1)
					runtime.Gosched()
					continue
				}

				// Half of claimed jobs are deleted; half are updated to 'done'.
				doDelete := rng.Intn(2) == 0
				var res stdsql.Result
				if doDelete {
					res, err = tx.ExecContext(ctx, `DELETE FROM jobs WHERE id = ? AND status = 'pending'`, jobID)
				} else {
					res, err = tx.ExecContext(ctx, `UPDATE jobs SET status = 'done', worker = ?, attempts = attempts + 1 WHERE id = ? AND status = 'pending'`, workerID+1, jobID)
				}
				if err != nil {
					_ = tx.Rollback()
					if isExpectedConcurrencyRetryErr(err) {
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d process job %d: %w", workerID, jobID, err))
					return
				}
				affected, _ := res.RowsAffected()
				if affected != 1 {
					_ = tx.Rollback()
					recordErr(fmt.Errorf("DUPLICATE/STALE CLAIM: worker %d claimed job %d under FOR UPDATE SKIP LOCKED, but DML affected %d rows (want 1)", workerID, jobID, affected))
					return
				}
				if err := tx.Commit(); err != nil {
					if isExpectedConcurrencyRetryErr(err) {
						continue
					}
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("worker %d commit job %d: %w", workerID, jobID, err))
					return
				}

				mu.Lock()
				claimedBy[jobID]++
				count := claimedBy[jobID]
				mu.Unlock()
				if count != 1 {
					recordErr(fmt.Errorf("DUPLICATE JOB CLAIM: job %d committed %d times", jobID, count))
					return
				}
				if doDelete {
					deletedCount.Add(1)
				} else {
					updatedCount.Add(1)
				}
			}
		}(w)
	}

	wg.Wait()
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	if ctx.Err() != nil {
		t.Fatalf("job queue timed out (possible deadlock or starvation): %v", ctx.Err())
	}

	for id := 1; id <= numJobs; id++ {
		if claimedBy[id] != 1 {
			t.Fatalf("job %d claimed %d times, want exactly 1", id, claimedBy[id])
		}
	}
	var pendingCnt, badAttempts int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM jobs WHERE status = 'pending'`).Scan(&pendingCnt); err != nil {
		t.Fatalf("check pending: %v", err)
	}
	if pendingCnt != 0 {
		t.Fatalf("pending jobs remaining = %d, want 0", pendingCnt)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM jobs WHERE status = 'done' AND attempts <> 1`).Scan(&badAttempts); err != nil {
		t.Fatalf("check attempts: %v", err)
	}
	if badAttempts != 0 {
		t.Fatalf("done jobs with attempts <> 1 = %d, want 0", badAttempts)
	}

	assertZeroLeakedRowLocks(t, connector)
	t.Logf("job queue oracle passed: total=%d deleted=%d updated=%d abortedClaims=%d",
		numJobs, deletedCount.Load(), updatedCount.Load(), abortedClaims.Load())
}

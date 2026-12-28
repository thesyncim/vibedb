package isolation_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

type lockModeSpec struct {
	name   string
	clause string
}

var pgLockModes = []lockModeSpec{
	{"FOR KEY SHARE", "FOR KEY SHARE"},
	{"FOR SHARE", "FOR SHARE"},
	{"FOR NO KEY UPDATE", "FOR NO KEY UPDATE"},
	{"FOR UPDATE", "FOR UPDATE"},
}

// PostgreSQL 18.6 row-level lock compatibility matrix (true = conflicts / blocks).
func lockModesConflict(a, b string) bool {
	switch a {
	case "FOR KEY SHARE":
		return b == "FOR UPDATE"
	case "FOR SHARE":
		return b == "FOR NO KEY UPDATE" || b == "FOR UPDATE"
	case "FOR NO KEY UPDATE":
		return b == "FOR SHARE" || b == "FOR NO KEY UPDATE" || b == "FOR UPDATE"
	case "FOR UPDATE":
		return true
	default:
		return true
	}
}

// TestLockingAndConcurrency verifies PostgreSQL row-level locking semantics,
// NOWAIT, SKIP LOCKED, READ COMMITTED EPQ re-evaluation, savepoint contention
// and lock release, and 2-way / 3-way deadlock detection (SQLSTATE 40P01).
func TestLockingAndConcurrency(t *testing.T) {
	targets := activeTargets(t)
	report := &isolation.SuiteReport{}
	t.Cleanup(func() {
		t.Log("\n" + report.FormatMarkdown())
	})

	for _, target := range targets {
		t.Run(target.Name, func(t *testing.T) {
			runLockCompatibilityMatrix(t, target, report)
			runNowaitTests(t, target, report)
			runSkipLockedTest(t, target, report)
			runEPQTests(t, target, report)
			runSavepointContentionTests(t, target, report)
			runDeadlock2WayTest(t, target, report)
			runDeadlock3WayTest(t, target, report)
		})
	}
}

func runLockCompatibilityMatrix(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("LockMatrix", func(t *testing.T) {
		for _, m1 := range pgLockModes {
			for _, m2 := range pgLockModes {
				caseID := fmt.Sprintf("matrix_%s_vs_%s", strings.ReplaceAll(m1.name, " ", "_"), strings.ReplaceAll(m2.name, " ", "_"))
				wantConflict := lockModesConflict(m1.clause, m2.clause)
				t.Run(caseID, func(t *testing.T) {
					r := isolation.NewRunner(t, target, caseID)
					tbl := setupKV(r, [2]int{1, 10})
					s1, s2 := r.Session("t1"), r.Session("t2")

					r.Begin(s1, "READ COMMITTED")
					r.Begin(s2, "READ COMMITTED")

					l1 := r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 %s", tbl, m1.clause))
					if l1.Err != nil {
						recordAndCheck(t, report, target, isolation.CaseResult{
							ID: caseID, Category: "lock_matrix", Isolation: "READ COMMITTED",
							Status: isolation.StatusFail, Expected: fmt.Sprintf("conflict=%v", wantConflict),
							Actual: isolation.OutcomeSummary(l1), Detail: "t1 lock failed",
						}, false)
						return
					}

					l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 %s NOWAIT", tbl, m2.clause))
					gotConflict := isolation.SQLState(l2) == "55P03"
					r.Exec(s1, "ROLLBACK")
					r.Exec(s2, "ROLLBACK")

					status := isolation.StatusPass
					if gotConflict != wantConflict {
						status = isolation.StatusFail
					}
					expected := "compatible (OK)"
					if wantConflict {
						expected = "conflict (55P03)"
					}
					recordAndCheck(t, report, target, isolation.CaseResult{
						ID: caseID, Category: "lock_matrix", Isolation: "READ COMMITTED",
						Status: status, Expected: expected, Actual: isolation.OutcomeSummary(l2),
					}, false)
				})
			}
		}
	})
}

func runNowaitTests(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("NOWAIT", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "nowait")
		tbl := setupKV(r, [2]int{1, 10})
		s1, s2 := r.Session("t1"), r.Session("t2")

		r.Begin(s1, "READ COMMITTED")
		r.Begin(s2, "READ COMMITTED")
		r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE", tbl))
		l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE NOWAIT", tbl))
		r.Exec(s1, "ROLLBACK")
		r.Exec(s2, "ROLLBACK")

		status := isolation.StatusPass
		if isolation.SQLState(l2) != "55P03" {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "NOWAIT_FOR_UPDATE", Category: "locking", Isolation: "READ COMMITTED",
			Status: status, Expected: "ERR(55P03)", Actual: isolation.OutcomeSummary(l2),
		}, false)
	})
}

func runSkipLockedTest(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("SKIP_LOCKED", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "skip_locked")
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20}, [2]int{3, 30})
		s1, s2 := r.Session("t1"), r.Session("t2")

		r.Begin(s1, "READ COMMITTED")
		r.Begin(s2, "READ COMMITTED")
		r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE", tbl))
		l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s ORDER BY id FOR UPDATE SKIP LOCKED", tbl))
		r.Exec(s1, "ROLLBACK")
		r.Exec(s2, "ROLLBACK")

		var ids []string
		for i := range l2.Rows {
			ids = append(ids, isolation.CellText(l2, i, 0))
		}
		got := strings.Join(ids, ",")
		status := isolation.StatusPass
		if l2.Err != nil || got != "2,3" {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "SKIP_LOCKED", Category: "locking", Isolation: "READ COMMITTED",
			Status: status, Expected: "ids=[2,3]", Actual: fmt.Sprintf("ids=[%s] (%s)", got, isolation.OutcomeSummary(l2)),
		}, false)
	})
}

func runEPQTests(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("EPQ", func(t *testing.T) {
		// Case 1: updated row STILL matches WHERE predicate after T1 commits.
		t.Run("update_still_matches", func(t *testing.T) {
			r := isolation.NewRunner(t, target, "epq_match")
			tbl := setupKV(r, [2]int{1, 10})
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = value + 5 WHERE id = 1", tbl))
			p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = value + 100 WHERE value >= 10", tbl))
			blocked, early, err := r.WaitBlocked(p2, 2*time.Second)
			if err != nil {
				t.Fatalf("wait error: %v", err)
			}
			r.Exec(s1, "COMMIT")
			t2Res := early
			if blocked {
				var ok bool
				t2Res, ok, err = p2.Wait(5 * time.Second)
				if err != nil || !ok {
					recordAndCheck(t, report, target, isolation.CaseResult{
						ID: "EPQ_update_still_matches", Category: "epq", Isolation: "READ COMMITTED",
						Status: isolation.StatusFail, Expected: "UPDATE 1, value=115", Actual: "timeout",
					}, false)
					return
				}
			}
			r.Exec(s2, "COMMIT")
			after := r.ExecAdmin(fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
			val := isolation.CellText(after, 0, 0)
			status := isolation.StatusPass
			if t2Res.Err != nil || t2Res.CommandTag != "UPDATE 1" || val != "115" {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "EPQ_update_still_matches", Category: "epq", Isolation: "READ COMMITTED",
				Status: status, Expected: "UPDATE 1 value=115", Actual: fmt.Sprintf("%s value=%s", isolation.OutcomeSummary(t2Res), val),
				Detail: fmt.Sprintf("blocked=%v", blocked),
			}, true) // Known standalone gap: uncommitted UPDATE does not hold cross-session row lock / run EPQ.
		})

		// Case 2: updated row NO LONGER matches WHERE predicate after T1 commits.
		t.Run("update_no_longer_matches", func(t *testing.T) {
			r := isolation.NewRunner(t, target, "epq_nomatch")
			tbl := r.Table("jobs")
			r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, status TEXT, value INTEGER)", tbl))
			r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, status, value) VALUES (1, 'open', 10)", tbl))
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET status = 'closed', value = 20 WHERE id = 1", tbl))
			p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 999 WHERE status = 'open'", tbl))
			blocked, early, err := r.WaitBlocked(p2, 2*time.Second)
			if err != nil {
				t.Fatalf("wait error: %v", err)
			}
			r.Exec(s1, "COMMIT")
			t2Res := early
			if blocked {
				var ok bool
				t2Res, ok, err = p2.Wait(5 * time.Second)
				if err != nil || !ok {
					recordAndCheck(t, report, target, isolation.CaseResult{
						ID: "EPQ_update_no_longer_matches", Category: "epq", Isolation: "READ COMMITTED",
						Status: isolation.StatusFail, Expected: "UPDATE 0 value=20", Actual: "timeout",
					}, false)
					return
				}
			}
			r.Exec(s2, "COMMIT")
			after := r.ExecAdmin(fmt.Sprintf("SELECT status, value FROM %s WHERE id = 1", tbl))
			st := isolation.CellText(after, 0, 0)
			val := isolation.CellText(after, 0, 1)
			status := isolation.StatusPass
			if t2Res.Err != nil || t2Res.CommandTag != "UPDATE 0" || st != "closed" || val != "20" {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "EPQ_update_no_longer_matches", Category: "epq", Isolation: "READ COMMITTED",
				Status: status, Expected: "UPDATE 0 status=closed value=20",
				Actual: fmt.Sprintf("%s status=%s value=%s", isolation.OutcomeSummary(t2Res), st, val),
				Detail: fmt.Sprintf("blocked=%v", blocked),
			}, true) // Known standalone gap: uncommitted UPDATE does not hold cross-session row lock / run EPQ.
		})

		// Case 3: SELECT ... FOR UPDATE re-evaluates predicate after T1 commits.
		t.Run("select_for_update_recheck", func(t *testing.T) {
			r := isolation.NewRunner(t, target, "epq_sfu")
			tbl := r.Table("jobs")
			r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, status TEXT, value INTEGER)", tbl))
			r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, status, value) VALUES (1, 'open', 10)", tbl))
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET status = 'closed', value = 55 WHERE id = 1", tbl))
			p2 := r.ExecAsync(s2, fmt.Sprintf("SELECT id, value FROM %s WHERE status = 'open' FOR UPDATE", tbl))
			blocked, early, err := r.WaitBlocked(p2, 2*time.Second)
			if err != nil {
				t.Fatalf("wait error: %v", err)
			}
			r.Exec(s1, "COMMIT")
			t2Res := early
			if blocked {
				var ok bool
				t2Res, ok, err = p2.Wait(5 * time.Second)
				if err != nil || !ok {
					recordAndCheck(t, report, target, isolation.CaseResult{
						ID: "EPQ_select_for_update_recheck", Category: "epq", Isolation: "READ COMMITTED",
						Status: isolation.StatusFail, Expected: "0 rows", Actual: "timeout",
					}, false)
					return
				}
			}
			r.Exec(s2, "COMMIT")
			status := isolation.StatusPass
			if t2Res.Err != nil || len(t2Res.Rows) != 0 {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "EPQ_select_for_update_recheck", Category: "epq", Isolation: "READ COMMITTED",
				Status: status, Expected: "0 rows", Actual: isolation.OutcomeSummary(t2Res),
				Detail: fmt.Sprintf("blocked=%v", blocked),
			}, true) // Known standalone gap: SELECT FOR UPDATE does not wait on uncommitted UPDATE / re-eval EPQ.
		})
	})
}

func runSavepointContentionTests(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("Savepoints", func(t *testing.T) {
		t.Run("error_recovery_and_nested_release", func(t *testing.T) {
			r := isolation.NewRunner(t, target, "sp_nested")
			tbl := setupKV(r, [2]int{1, 10})
			s1 := r.Session("t1")

			r.Begin(s1, "READ COMMITTED")
			r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (2, 20)", tbl))
			r.Exec(s1, "SAVEPOINT sp1")
			r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (3, 30)", tbl))
			r.Exec(s1, "SAVEPOINT sp2")
			errRes := r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (1, 999)", tbl))
			r.Exec(s1, "ROLLBACK TO SAVEPOINT sp2")
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 33 WHERE id = 3", tbl))
			r.Exec(s1, "RELEASE SAVEPOINT sp1")
			c1 := r.Exec(s1, "COMMIT")

			rows := r.ExecAdmin(fmt.Sprintf("SELECT id, value FROM %s ORDER BY id", tbl))
			summary := isolation.OutcomeSummary(rows)
			want := "OK(SELECT 3 [1,10],[2,20],[3,33])"
			status := isolation.StatusPass
			if errRes.Err == nil || c1.Err != nil || summary != want {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "SAVEPOINT_nested_recovery", Category: "savepoint", Isolation: "READ COMMITTED",
				Status: status, Expected: want, Actual: summary,
				Detail: fmt.Sprintf("dup_err=%s commit=%s", isolation.OutcomeSummary(errRes), isolation.OutcomeSummary(c1)),
			}, false)
		})

		t.Run("nowait_contention_recovery", func(t *testing.T) {
			r := isolation.NewRunner(t, target, "sp_lock")
			tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE", tbl))

			r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tbl))
			r.Exec(s2, "SAVEPOINT before_lock")
			l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE NOWAIT", tbl))
			r.Exec(s2, "ROLLBACK TO SAVEPOINT before_lock")
			c2 := r.Exec(s2, "COMMIT")
			r.Exec(s1, "ROLLBACK")

			after := r.ExecAdmin(fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tbl))
			val := isolation.CellText(after, 0, 0)
			status := isolation.StatusPass
			if isolation.SQLState(l2) != "55P03" || c2.Err != nil || val != "22" {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "SAVEPOINT_nowait_recovery", Category: "savepoint", Isolation: "READ COMMITTED",
				Status: status, Expected: "ERR(55P03) then commit value=22",
				Actual: fmt.Sprintf("lock=%s commit=%s value=%s", isolation.OutcomeSummary(l2), isolation.OutcomeSummary(c2), val),
			}, false)
		})

		t.Run("rollback_to_savepoint_releases_lock", func(t *testing.T) {
			r := isolation.NewRunner(t, target, "sp_rel")
			tbl := setupKV(r, [2]int{1, 10})
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			r.Exec(s1, "SAVEPOINT sp_lock")
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 99 WHERE id = 1", tbl))
			// While sp_lock is active, t2 cannot lock row 1 with NOWAIT.
			blockedBefore := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE NOWAIT", tbl))
			r.Exec(s2, "ROLLBACK")
			r.Exec(s1, "ROLLBACK TO SAVEPOINT sp_lock")
			// After rolling back to savepoint, t2 should acquire lock immediately.
			r.Begin(s2, "READ COMMITTED")
			afterSP := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE NOWAIT", tbl))
			r.Exec(s2, "ROLLBACK")
			r.Exec(s1, "ROLLBACK")

			status := isolation.StatusPass
			if isolation.SQLState(blockedBefore) != "55P03" || afterSP.Err != nil {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "SAVEPOINT_releases_row_lock", Category: "savepoint", Isolation: "READ COMMITTED",
				Status: status, Expected: "before=ERR(55P03) after=OK",
				Actual: fmt.Sprintf("before=%s after=%s", isolation.OutcomeSummary(blockedBefore), isolation.OutcomeSummary(afterSP)),
			}, true) // Known standalone gap: uncommitted UPDATE inside SAVEPOINT does not block FOR UPDATE NOWAIT.
		})
	})
}

func runDeadlock2WayTest(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("Deadlock_2way", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "dl2")
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
		s1, s2 := r.Session("t1"), r.Session("t2")

		r.Begin(s1, "READ COMMITTED")
		r.Begin(s2, "READ COMMITTED")
		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tbl))

		p1 := r.ExecAsync(s1, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 2", tbl))
		blocked1, early1, err := r.WaitBlocked(p1, 2*time.Second)
		if err != nil {
			t.Fatalf("p1 wait err: %v", err)
		}

		// Trigger cycle from t2 -> row 1 asynchronously so whichever session PG
		// picks as victim can be rolled back immediately to unblock the survivor.
		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 21 WHERE id = 1", tbl))
		pending := []*isolation.Pending{p1, p2}
		results := make([]pgdiffResult, 2)
		done := make([]bool, 2)
		if !blocked1 {
			results[0] = pgdiffResult{res: early1, ok: true}
			done[0] = true
		}

		deadline := time.Now().Add(6 * time.Second)
		for (!done[0] || !done[1]) && time.Now().Before(deadline) {
			for i, p := range pending {
				if done[i] {
					continue
				}
				res, ok, werr := p.Wait(50 * time.Millisecond)
				if werr != nil {
					t.Fatalf("deadlock wait err on session %d: %v", i, werr)
				}
				if ok {
					results[i] = pgdiffResult{res: res, ok: true}
					done[i] = true
					if res.Err != nil {
						r.Exec(p.Session, "ROLLBACK")
					} else {
						r.Exec(p.Session, "COMMIT")
					}
				}
			}
		}

		t1Res, t2Res := results[0].res, results[1].res
		if !done[0] || !done[1] {
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "Deadlock_2way", Category: "deadlock", Isolation: "READ COMMITTED",
				Status: isolation.StatusFail, Expected: "one aborts with 40P01", Actual: "timeout",
				Detail: fmt.Sprintf("done=[%v,%v] t1=%s t2=%s", done[0], done[1], isolation.OutcomeSummary(t1Res), isolation.OutcomeSummary(t2Res)),
			}, false)
			return
		}
		if !blocked1 {
			if t1Res.Err != nil {
				r.Exec(s1, "ROLLBACK")
			} else {
				r.Exec(s1, "COMMIT")
			}
		}

		deadlockSeen := isolation.SQLState(t1Res) == "40P01" || isolation.SQLState(t2Res) == "40P01"
		survivorOK := (t1Res.Err == nil && isolation.SQLState(t2Res) == "40P01") ||
			(t2Res.Err == nil && isolation.SQLState(t1Res) == "40P01")

		status := isolation.StatusPass
		if !deadlockSeen || !survivorOK {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "Deadlock_2way", Category: "deadlock", Isolation: "READ COMMITTED",
			Status: status, Expected: "one ERR(40P01), one OK",
			Actual: fmt.Sprintf("t1=%s t2=%s", isolation.OutcomeSummary(t1Res), isolation.OutcomeSummary(t2Res)),
			Detail: fmt.Sprintf("t1_blocked=%v", blocked1),
		}, true) // Known standalone gap: uncommitted UPDATEs do not block/deadlock (cluster mode uses Wait-Die eager abort).
	})
}

func runDeadlock3WayTest(t *testing.T, target isolation.Target, report *isolation.SuiteReport) {
	t.Run("Deadlock_3way", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "dl3")
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20}, [2]int{3, 30})
		s1, s2, s3 := r.Session("t1"), r.Session("t2"), r.Session("t3")

		r.Begin(s1, "READ COMMITTED")
		r.Begin(s2, "READ COMMITTED")
		r.Begin(s3, "READ COMMITTED")

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tbl))
		r.Exec(s3, fmt.Sprintf("UPDATE %s SET value = 33 WHERE id = 3", tbl))

		p1 := r.ExecAsync(s1, fmt.Sprintf("UPDATE %s SET value = 102 WHERE id = 2", tbl))
		b1, e1, _ := r.WaitBlocked(p1, 2*time.Second)

		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 203 WHERE id = 3", tbl))
		b2, e2, _ := r.WaitBlocked(p2, 2*time.Second)

		// Closing edge t3 -> row 1 dispatched asynchronously so any victim is rolled back cleanly.
		p3 := r.ExecAsync(s3, fmt.Sprintf("UPDATE %s SET value = 301 WHERE id = 1", tbl))

		pending := []*isolation.Pending{p1, p2, p3}
		results := make([]pgdiffResult, 3)
		done := make([]bool, 3)
		if !b1 {
			results[0] = pgdiffResult{res: e1, ok: true}
			done[0] = true
			if e1.Err != nil {
				r.Exec(s1, "ROLLBACK")
			} else {
				r.Exec(s1, "COMMIT")
			}
		}
		if !b2 {
			results[1] = pgdiffResult{res: e2, ok: true}
			done[1] = true
			if e2.Err != nil {
				r.Exec(s2, "ROLLBACK")
			} else {
				r.Exec(s2, "COMMIT")
			}
		}

		deadline := time.Now().Add(8 * time.Second)
		for (!done[0] || !done[1] || !done[2]) && time.Now().Before(deadline) {
			for i, p := range pending {
				if done[i] {
					continue
				}
				res, ok, werr := p.Wait(50 * time.Millisecond)
				if werr != nil {
					t.Fatalf("3-way deadlock wait err on session %d: %v", i, werr)
				}
				if ok {
					results[i] = pgdiffResult{res: res, ok: true}
					done[i] = true
					if res.Err != nil {
						r.Exec(p.Session, "ROLLBACK")
					} else {
						r.Exec(p.Session, "COMMIT")
					}
				}
			}
		}

		t1Res, t2Res, t3Res := results[0].res, results[1].res, results[2].res
		deadlockCount := 0
		for _, res := range results {
			if res.ok && isolation.SQLState(res.res) == "40P01" {
				deadlockCount++
			}
		}

		status := isolation.StatusPass
		if !done[0] || !done[1] || !done[2] || deadlockCount < 1 {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "Deadlock_3way", Category: "deadlock", Isolation: "READ COMMITTED",
			Status: status, Expected: ">=1 ERR(40P01)",
			Actual: fmt.Sprintf("t1=%s t2=%s t3=%s", isolation.OutcomeSummary(t1Res), isolation.OutcomeSummary(t2Res), isolation.OutcomeSummary(t3Res)),
			Detail: fmt.Sprintf("b1=%v b2=%v done=%v deadlocks=%d", b1, b2, done, deadlockCount),
		}, true) // Known standalone gap: uncommitted UPDATEs do not block/deadlock (cluster mode uses Wait-Die eager abort).
	})
}

type pgdiffResult struct {
	res pgdiff.QueryResult
	ok  bool
}

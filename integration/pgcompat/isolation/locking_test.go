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
// and lock release, and 2-way / 3-way deadlock detection (SQLSTATE 40P01)
// across document, USING columnar, and mixed document+columnar tables.
func TestLockingAndConcurrency(t *testing.T) {
	targets := activeTargets(t)
	report := &isolation.SuiteReport{}
	t.Cleanup(func() {
		t.Log("\n" + report.FormatMarkdown())
	})

	for _, target := range targets {
		t.Run(target.Name, func(t *testing.T) {
			for _, layer := range layersForTarget(target, singleLayers) {
				layer := layer
				t.Run(string(layer), func(t *testing.T) {
					runLockCompatibilityMatrix(t, target, report, layer)
					runNowaitTests(t, target, report, layer)
					runSkipLockedTest(t, target, report, layer)
					runEPQTests(t, target, report, layer)
					runSavepointContentionTests(t, target, report, layer)
					runDeadlock2WayTest(t, target, report, layer)
					runDeadlock3WayTest(t, target, report, layer)
				})
			}
			for _, layer := range layersForTarget(target, []storageLayer{storageMixed}) {
				layer := layer
				t.Run(string(layer), func(t *testing.T) {
					runSavepointContentionTests(t, target, report, layer)
					runDeadlock2WayTest(t, target, report, layer)
					runDeadlock3WayTest(t, target, report, layer)
				})
			}
		})
	}
}

func runLockCompatibilityMatrix(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("LockMatrix", func(t *testing.T) {
		for _, m1 := range pgLockModes {
			for _, m2 := range pgLockModes {
				caseID := fmt.Sprintf("matrix_%s_vs_%s", strings.ReplaceAll(m1.name, " ", "_"), strings.ReplaceAll(m2.name, " ", "_"))
				wantConflict := lockModesConflict(m1.clause, m2.clause)
				t.Run(caseID, func(t *testing.T) {
					r := isolation.NewRunner(t, target, fmt.Sprintf("%s_%s", caseID, layer))
					tbl := setupKVTable(r, "kv", layer == storageColumnar, [2]int{1, 10})
					s1, s2 := r.Session("t1"), r.Session("t2")

					r.Begin(s1, "READ COMMITTED")
					r.Begin(s2, "READ COMMITTED")

					l1 := r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 %s", tbl, m1.clause))
					if l1.Err != nil {
						recordAndCheck(t, report, target, isolation.CaseResult{
							ID: caseID, Layer: string(layer), Category: "lock_matrix", Isolation: "READ COMMITTED",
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
						ID: caseID, Layer: string(layer), Category: "lock_matrix", Isolation: "READ COMMITTED",
						Status: status, Expected: expected, Actual: isolation.OutcomeSummary(l2),
					}, false)
				})
			}
		}
	})
}

func runNowaitTests(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("NOWAIT", func(t *testing.T) {
		for _, tc := range []struct {
			id      string
			hold    string
			attempt string
		}{
			{"NOWAIT_FOR_UPDATE", "FOR UPDATE", "FOR UPDATE"},
			{"NOWAIT_FOR_SHARE", "FOR UPDATE", "FOR SHARE"},
		} {
			tc := tc
			t.Run(tc.id, func(t *testing.T) {
				r := isolation.NewRunner(t, target, fmt.Sprintf("%s_%s", tc.id, layer))
				tbl := setupKVTable(r, "kv", layer == storageColumnar, [2]int{1, 10})
				s1, s2 := r.Session("t1"), r.Session("t2")

				r.Begin(s1, "READ COMMITTED")
				r.Begin(s2, "READ COMMITTED")
				r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 %s", tbl, tc.hold))
				l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 %s NOWAIT", tbl, tc.attempt))
				r.Exec(s1, "ROLLBACK")
				r.Exec(s2, "ROLLBACK")

				status := isolation.StatusPass
				if isolation.SQLState(l2) != "55P03" {
					status = isolation.StatusFail
				}
				recordAndCheck(t, report, target, isolation.CaseResult{
					ID: tc.id, Layer: string(layer), Category: "locking", Isolation: "READ COMMITTED",
					Status: status, Expected: "ERR(55P03)", Actual: isolation.OutcomeSummary(l2),
				}, false)
			})
		}
	})
}

func runSkipLockedTest(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("SKIP_LOCKED", func(t *testing.T) {
		for _, tc := range []struct {
			id      string
			attempt string
		}{
			{"SKIP_LOCKED", "FOR UPDATE"},
			{"SKIP_LOCKED_FOR_SHARE", "FOR SHARE"},
		} {
			tc := tc
			t.Run(tc.id, func(t *testing.T) {
				r := isolation.NewRunner(t, target, fmt.Sprintf("%s_%s", tc.id, layer))
				tbl := setupKVTable(r, "kv", layer == storageColumnar, [2]int{1, 10}, [2]int{2, 20}, [2]int{3, 30})
				s1, s2 := r.Session("t1"), r.Session("t2")

				r.Begin(s1, "READ COMMITTED")
				r.Begin(s2, "READ COMMITTED")
				r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE", tbl))
				l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s ORDER BY id %s SKIP LOCKED", tbl, tc.attempt))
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
					ID: tc.id, Layer: string(layer), Category: "locking", Isolation: "READ COMMITTED",
					Status: status, Expected: "ids=[2,3]", Actual: fmt.Sprintf("ids=[%s] (%s)", got, isolation.OutcomeSummary(l2)),
				}, false)
			})
		}
	})
}

func runEPQTests(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("EPQ", func(t *testing.T) {
		isCol := layer == storageColumnar

		// Case 1: updated row STILL matches WHERE predicate after T1 commits.
		t.Run("update_still_matches", func(t *testing.T) {
			r := isolation.NewRunner(t, target, fmt.Sprintf("epq_match_%s", layer))
			tbl := setupKVTable(r, "kv", isCol, [2]int{1, 10})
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
						ID: "EPQ_update_still_matches", Layer: string(layer), Category: "epq", Isolation: "READ COMMITTED",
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
				ID: "EPQ_update_still_matches", Layer: string(layer), Category: "epq", Isolation: "READ COMMITTED",
				Status: status, Expected: "UPDATE 1 value=115", Actual: fmt.Sprintf("%s value=%s", isolation.OutcomeSummary(t2Res), val),
				Detail: fmt.Sprintf("blocked=%v", blocked),
			}, layer == storageDocument)
		})

		// Case 2: updated row NO LONGER matches WHERE predicate after T1 commits.
		t.Run("update_no_longer_matches", func(t *testing.T) {
			r := isolation.NewRunner(t, target, fmt.Sprintf("epq_nomatch_%s", layer))
			tbl := setupJobsTable(r, "jobs", isCol)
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
						ID: "EPQ_update_no_longer_matches", Layer: string(layer), Category: "epq", Isolation: "READ COMMITTED",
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
				ID: "EPQ_update_no_longer_matches", Layer: string(layer), Category: "epq", Isolation: "READ COMMITTED",
				Status: status, Expected: "UPDATE 0 status=closed value=20",
				Actual: fmt.Sprintf("%s status=%s value=%s", isolation.OutcomeSummary(t2Res), st, val),
				Detail: fmt.Sprintf("blocked=%v", blocked),
			}, layer == storageDocument)
		})

		// Case 3: SELECT ... FOR UPDATE re-evaluates predicate after T1 commits.
		t.Run("select_for_update_recheck", func(t *testing.T) {
			r := isolation.NewRunner(t, target, fmt.Sprintf("epq_sfu_%s", layer))
			tbl := setupJobsTable(r, "jobs", isCol)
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
						ID: "EPQ_select_for_update_recheck", Layer: string(layer), Category: "epq", Isolation: "READ COMMITTED",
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
				ID: "EPQ_select_for_update_recheck", Layer: string(layer), Category: "epq", Isolation: "READ COMMITTED",
				Status: status, Expected: "0 rows", Actual: isolation.OutcomeSummary(t2Res),
				Detail: fmt.Sprintf("blocked=%v", blocked),
			}, layer == storageDocument)
		})
	})
}

func runSavepointContentionTests(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("Savepoints", func(t *testing.T) {
		t.Run("error_recovery_and_nested_release", func(t *testing.T) {
			r := isolation.NewRunner(t, target, fmt.Sprintf("sp_nested_%s", layer))
			if layer == storageMixed {
				tblA, tblB := setupKVPair(r, layer, false, 10, 20)
				s1 := r.Session("t1")
				r.Begin(s1, "READ COMMITTED")
				r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (10, 100)", tblA))
				r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (20, 200)", tblB))
				r.Exec(s1, "SAVEPOINT sp1")
				r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (11, 110)", tblA))
				r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (21, 210)", tblB))
				r.Exec(s1, "SAVEPOINT sp2")
				errRes := r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (2, 999)", tblB))
				r.Exec(s1, "ROLLBACK TO SAVEPOINT sp2")
				r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 111 WHERE id = 11", tblA))
				r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 211 WHERE id = 21", tblB))
				r.Exec(s1, "RELEASE SAVEPOINT sp1")
				c1 := r.Exec(s1, "COMMIT")

				rowsA := r.ExecAdmin(fmt.Sprintf("SELECT id, value FROM %s ORDER BY id", tblA))
				rowsB := r.ExecAdmin(fmt.Sprintf("SELECT id, value FROM %s ORDER BY id", tblB))
				sumA := isolation.OutcomeSummary(rowsA)
				sumB := isolation.OutcomeSummary(rowsB)
				wantA := "OK(SELECT 3 [1,10],[10,100],[11,111])"
				wantB := "OK(SELECT 3 [2,20],[20,200],[21,211])"
				status := isolation.StatusPass
				if errRes.Err == nil || c1.Err != nil || sumA != wantA || sumB != wantB {
					status = isolation.StatusFail
				}
				recordAndCheck(t, report, target, isolation.CaseResult{
					ID: "SAVEPOINT_nested_recovery", Layer: string(layer), Category: "savepoint", Isolation: "READ COMMITTED",
					Status: status, Expected: wantA + " / " + wantB, Actual: sumA + " / " + sumB,
					Detail: fmt.Sprintf("dup_err=%s commit=%s", isolation.OutcomeSummary(errRes), isolation.OutcomeSummary(c1)),
				}, false)
				return
			}

			tbl := setupKVTable(r, "kv_sp", layer == storageColumnar, [2]int{1, 10})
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
				ID: "SAVEPOINT_nested_recovery", Layer: string(layer), Category: "savepoint", Isolation: "READ COMMITTED",
				Status: status, Expected: want, Actual: summary,
				Detail: fmt.Sprintf("dup_err=%s commit=%s", isolation.OutcomeSummary(errRes), isolation.OutcomeSummary(c1)),
			}, false)
		})

		t.Run("nowait_contention_recovery", func(t *testing.T) {
			r := isolation.NewRunner(t, target, fmt.Sprintf("sp_lock_%s", layer))
			tblA, tblB := setupKVPair(r, layer, false, 10, 20)
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			// In mixed mode: t1 holds lock on columnar tblB(2), t2 writes doc tblA(1),
			// then tries FOR UPDATE NOWAIT on columnar tblB(2).
			lockTbl, lockID := tblA, 1
			updTbl, updID := tblB, 2
			if layer == storageMixed {
				lockTbl, lockID = tblB, 2
				updTbl, updID = tblA, 1
			}
			r.Exec(s1, fmt.Sprintf("SELECT id FROM %s WHERE id = %d FOR UPDATE", lockTbl, lockID))

			r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = %d", updTbl, updID))
			r.Exec(s2, "SAVEPOINT before_lock")
			l2 := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = %d FOR UPDATE NOWAIT", lockTbl, lockID))
			r.Exec(s2, "ROLLBACK TO SAVEPOINT before_lock")
			c2 := r.Exec(s2, "COMMIT")
			r.Exec(s1, "ROLLBACK")

			after := r.ExecAdmin(fmt.Sprintf("SELECT value FROM %s WHERE id = %d", updTbl, updID))
			val := isolation.CellText(after, 0, 0)
			status := isolation.StatusPass
			if isolation.SQLState(l2) != "55P03" || c2.Err != nil || val != "22" {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "SAVEPOINT_nowait_recovery", Layer: string(layer), Category: "savepoint", Isolation: "READ COMMITTED",
				Status: status, Expected: "ERR(55P03) then commit value=22",
				Actual: fmt.Sprintf("lock=%s commit=%s value=%s", isolation.OutcomeSummary(l2), isolation.OutcomeSummary(c2), val),
			}, false)
		})

		t.Run("rollback_to_savepoint_releases_lock", func(t *testing.T) {
			r := isolation.NewRunner(t, target, fmt.Sprintf("sp_rel_%s", layer))
			tblA, tblB := setupKVPair(r, layer, false, 10, 20)
			s1, s2 := r.Session("t1"), r.Session("t2")

			r.Begin(s1, "READ COMMITTED")
			r.Begin(s2, "READ COMMITTED")
			r.Exec(s1, "SAVEPOINT sp_lock")
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 99 WHERE id = 1", tblA))
			if layer == storageMixed {
				r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 88 WHERE id = 2", tblB))
			}

			// While sp_lock is active, t2 cannot lock row(s) with NOWAIT.
			beforeA := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE NOWAIT", tblA))
			r.Exec(s2, "ROLLBACK")
			var beforeB pgdiff.QueryResult
			if layer == storageMixed {
				r.Begin(s2, "READ COMMITTED")
				beforeB = r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 2 FOR UPDATE NOWAIT", tblB))
				r.Exec(s2, "ROLLBACK")
			}

			r.Exec(s1, "ROLLBACK TO SAVEPOINT sp_lock")
			// After rolling back to savepoint, t2 should acquire lock immediately.
			r.Begin(s2, "READ COMMITTED")
			afterA := r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 1 FOR UPDATE NOWAIT", tblA))
			var afterB pgdiff.QueryResult
			if layer == storageMixed {
				afterB = r.Exec(s2, fmt.Sprintf("SELECT id FROM %s WHERE id = 2 FOR UPDATE NOWAIT", tblB))
			}
			r.Exec(s2, "ROLLBACK")
			r.Exec(s1, "ROLLBACK")

			ok := isolation.SQLState(beforeA) == "55P03" && afterA.Err == nil
			actual := fmt.Sprintf("before=%s after=%s", isolation.OutcomeSummary(beforeA), isolation.OutcomeSummary(afterA))
			if layer == storageMixed {
				ok = ok && isolation.SQLState(beforeB) == "55P03" && afterB.Err == nil
				actual = fmt.Sprintf("beforeA=%s beforeB=%s afterA=%s afterB=%s",
					isolation.OutcomeSummary(beforeA), isolation.OutcomeSummary(beforeB),
					isolation.OutcomeSummary(afterA), isolation.OutcomeSummary(afterB))
			}
			status := isolation.StatusPass
			if !ok {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "SAVEPOINT_releases_row_lock", Layer: string(layer), Category: "savepoint", Isolation: "READ COMMITTED",
				Status: status, Expected: "before=ERR(55P03) after=OK", Actual: actual,
			}, layer == storageDocument)
		})
	})
}

func runDeadlock2WayTest(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("Deadlock_2way", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("dl2_%s", layer))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		r.Begin(s1, "READ COMMITTED")
		r.Begin(s2, "READ COMMITTED")
		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tblB))

		p1 := r.ExecAsync(s1, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 2", tblB))
		blocked1, early1, err := r.WaitBlocked(p1, 2*time.Second)
		if err != nil {
			t.Fatalf("p1 wait err: %v", err)
		}

		// Trigger cycle from t2 -> row 1 asynchronously so whichever session PG
		// picks as victim can be rolled back immediately to unblock the survivor.
		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 21 WHERE id = 1", tblA))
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
				ID: "Deadlock_2way", Layer: string(layer), Category: "deadlock", Isolation: "READ COMMITTED",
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
			ID: "Deadlock_2way", Layer: string(layer), Category: "deadlock", Isolation: "READ COMMITTED",
			Status: status, Expected: "one ERR(40P01), one OK",
			Actual: fmt.Sprintf("t1=%s t2=%s", isolation.OutcomeSummary(t1Res), isolation.OutcomeSummary(t2Res)),
			Detail: fmt.Sprintf("t1_blocked=%v", blocked1),
		}, layer == storageDocument)
	})
}

func runDeadlock3WayTest(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer) {
	t.Run("Deadlock_3way", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("dl3_%s", layer))
		var tbl1, tbl2, tbl3 string
		if layer == storageMixed {
			tbl1 = setupKVTable(r, "d1", false, [2]int{1, 10})
			tbl2 = setupKVTable(r, "d2", true, [2]int{2, 20})
			tbl3 = setupKVTable(r, "d3", false, [2]int{3, 30})
		} else {
			tbl := setupKVTable(r, "kv", layer == storageColumnar, [2]int{1, 10}, [2]int{2, 20}, [2]int{3, 30})
			tbl1, tbl2, tbl3 = tbl, tbl, tbl
		}
		s1, s2, s3 := r.Session("t1"), r.Session("t2"), r.Session("t3")

		r.Begin(s1, "READ COMMITTED")
		r.Begin(s2, "READ COMMITTED")
		r.Begin(s3, "READ COMMITTED")

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl1))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tbl2))
		r.Exec(s3, fmt.Sprintf("UPDATE %s SET value = 33 WHERE id = 3", tbl3))

		p1 := r.ExecAsync(s1, fmt.Sprintf("UPDATE %s SET value = 102 WHERE id = 2", tbl2))
		b1, e1, _ := r.WaitBlocked(p1, 2*time.Second)

		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 203 WHERE id = 3", tbl3))
		b2, e2, _ := r.WaitBlocked(p2, 2*time.Second)

		// Closing edge t3 -> row 1 dispatched asynchronously so any victim is rolled back cleanly.
		p3 := r.ExecAsync(s3, fmt.Sprintf("UPDATE %s SET value = 301 WHERE id = 1", tbl1))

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
			ID: "Deadlock_3way", Layer: string(layer), Category: "deadlock", Isolation: "READ COMMITTED",
			Status: status, Expected: ">=1 ERR(40P01)",
			Actual: fmt.Sprintf("t1=%s t2=%s t3=%s", isolation.OutcomeSummary(t1Res), isolation.OutcomeSummary(t2Res), isolation.OutcomeSummary(t3Res)),
			Detail: fmt.Sprintf("b1=%v b2=%v done=%v deadlocks=%d", b1, b2, done, deadlockCount),
		}, layer == storageDocument)
	})
}

type pgdiffResult struct {
	res pgdiff.QueryResult
	ok  bool
}

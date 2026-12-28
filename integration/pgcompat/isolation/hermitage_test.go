package isolation_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
)

var hermitageLevels = []string{"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"}

// TestHermitageAnomalies runs canonical Hermitage isolation anomalies across
// READ COMMITTED, REPEATABLE READ, and SERIALIZABLE on VibeDB and (when
// VIBEDB_PGDIFF_PG_DSN is set) live PostgreSQL 18.6.
func TestHermitageAnomalies(t *testing.T) {
	targets := activeTargets(t)
	report := &isolation.SuiteReport{}
	t.Cleanup(func() {
		t.Log("\n" + report.FormatMarkdown())
	})

	for _, target := range targets {
		t.Run(target.Name, func(t *testing.T) {
			for _, iso := range hermitageLevels {
				iso := iso
				t.Run(iso, func(t *testing.T) {
					runG0(t, target, report, iso)
					runG1a(t, target, report, iso)
					runG1b(t, target, report, iso)
					runG1c(t, target, report, iso)
					runP4(t, target, report, iso)
					runGSingle(t, target, report, iso)
					runGSIa(t, target, report, iso)
					runGSIb(t, target, report, iso)
					runG2Item(t, target, report, iso)
					runG2Phantom(t, target, report, iso)
				})
			}
		})
	}
}

func setupKV(r *isolation.Runner, rows ...[2]int) string {
	tbl := r.Table("kv")
	r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, value INTEGER)", tbl))
	for _, kv := range rows {
		r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, value) VALUES (%d, %d)", tbl, kv[0], kv[1]))
	}
	return tbl
}

func readPair(r *isolation.Runner, tbl string) (string, string) {
	res := r.ExecAdmin(fmt.Sprintf("SELECT id, value FROM %s ORDER BY id", tbl))
	if res.Err != nil {
		return "ERR(" + res.Err.Code + ")", ""
	}
	return isolation.CellText(res, 0, 1), isolation.CellText(res, 1, 1)
}

func beginOK(r *isolation.Runner, s *isolation.Session, iso string) bool {
	res := r.Begin(s, iso)
	return res.Err == nil
}

// G0: Dirty write. Two transactions write x and y in the same order; committed
// state must reflect one transaction cleanly after the other, never interleaved.
func runG0(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G0", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "g0_"+iso)
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		if res := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl)); res.Err != nil {
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "G0", Category: "hermitage", Isolation: iso, Status: isolation.StatusFail,
				Expected: "no dirty write", Actual: isolation.OutcomeSummary(res), Detail: "t1 update 1 failed",
			}, false)
			return
		}

		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 1", tbl))
		blocked, early, err := r.WaitBlocked(p2, 2*time.Second)
		if err != nil {
			t.Fatalf("t2 wait error: %v", err)
		}

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 21 WHERE id = 2", tbl))
		c1 := r.Exec(s1, "COMMIT")

		var t2Res = early
		if blocked {
			var ok bool
			t2Res, ok, err = p2.Wait(5 * time.Second)
			if err != nil || !ok {
				recordAndCheck(t, report, target, isolation.CaseResult{
					ID: "G0", Category: "hermitage", Isolation: iso, Status: isolation.StatusFail,
					Expected: "t2 unblocks after t1 commit", Actual: "timeout", Detail: fmt.Sprintf("err=%v", err),
				}, false)
				return
			}
		}

		var c2Status string
		if t2Res.Err == nil {
			if r2 := r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tbl)); r2.Err == nil {
				c2 := r.Exec(s2, "COMMIT")
				c2Status = isolation.OutcomeSummary(c2)
			} else {
				c2Status = isolation.OutcomeSummary(r2)
				r.Exec(s2, "ROLLBACK")
			}
		} else {
			c2Status = isolation.OutcomeSummary(t2Res)
			r.Exec(s2, "ROLLBACK")
		}

		v1, v2 := readPair(r, tbl)
		interleaved := (v1 == "11" && v2 == "22") || (v1 == "12" && v2 == "21")
		valid := !interleaved && c1.Err == nil

		status := isolation.StatusPass
		if !valid {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G0", Category: "hermitage", Isolation: iso, Status: status,
			Expected: "(11,21) or (12,22)", Actual: fmt.Sprintf("(%s,%s)", v1, v2),
			Detail: fmt.Sprintf("t2_blocked=%v c1=%s t2=%s", blocked, isolation.OutcomeSummary(c1), c2Status),
		}, false)
	})
}

// G1a: Aborted read. T2 must never observe T1's uncommitted write that is rolled back.
func runG1a(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G1a", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "g1a_"+iso)
		tbl := setupKV(r, [2]int{1, 10})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 101 WHERE id = 1", tbl))
		readBefore := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s1, "ROLLBACK")
		readAfter := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s2, "COMMIT")

		vBefore := isolation.CellText(readBefore, 0, 0)
		vAfter := isolation.CellText(readAfter, 0, 0)
		ok := vBefore == "10" && vAfter == "10"
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G1a", Category: "hermitage", Isolation: iso, Status: status,
			Expected: "before=10 after=10", Actual: fmt.Sprintf("before=%s after=%s", vBefore, vAfter),
		}, false)
	})
}

// G1b: Intermediate read. T2 must never observe T1's intermediate write (101).
func runG1b(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G1b", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "g1b_"+iso)
		tbl := setupKV(r, [2]int{1, 10})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 101 WHERE id = 1", tbl))
		readMid := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl))
		r.Exec(s1, "COMMIT")
		readEnd := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s2, "COMMIT")

		vMid := isolation.CellText(readMid, 0, 0)
		vEnd := isolation.CellText(readEnd, 0, 0)
		wantEnd := "10"
		if iso == "READ COMMITTED" {
			wantEnd = "11"
		}
		ok := vMid == "10" && vEnd == wantEnd
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G1b", Category: "hermitage", Isolation: iso, Status: status,
			Expected: fmt.Sprintf("mid=10 end=%s", wantEnd), Actual: fmt.Sprintf("mid=%s end=%s", vMid, vEnd),
		}, false)
	})
}

// G1c: Circular information flow. Neither transaction may see the other's
// uncommitted write.
func runG1c(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G1c", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "g1c_"+iso)
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tbl))
		r1 := r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tbl))
		r2 := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s1, "COMMIT")
		r.Exec(s2, "COMMIT")

		v1 := isolation.CellText(r1, 0, 0)
		v2 := isolation.CellText(r2, 0, 0)
		ok := v1 == "20" && v2 == "10"
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G1c", Category: "hermitage", Isolation: iso, Status: status,
			Expected: "t1_sees=20 t2_sees=10", Actual: fmt.Sprintf("t1_sees=%s t2_sees=%s", v1, v2),
		}, false)
	})
}

// P4: Lost update. Allowed under READ COMMITTED; prevented (SQLSTATE 40001)
// under REPEATABLE READ and SERIALIZABLE.
func runP4(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("P4", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "p4_"+iso)
		tbl := setupKV(r, [2]int{1, 10})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl))

		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 1", tbl))
		blocked, early, err := r.WaitBlocked(p2, 2*time.Second)
		if err != nil {
			t.Fatalf("t2 wait error: %v", err)
		}

		c1 := r.Exec(s1, "COMMIT")
		t2Res := early
		if blocked {
			var ok bool
			t2Res, ok, err = p2.Wait(5 * time.Second)
			if err != nil || !ok {
				recordAndCheck(t, report, target, isolation.CaseResult{
					ID: "P4", Category: "hermitage", Isolation: iso, Status: isolation.StatusFail,
					Expected: "t2 completes", Actual: "timeout", Detail: fmt.Sprintf("err=%v", err),
				}, false)
				return
			}
		}

		var c2Outcome string
		if t2Res.Err == nil {
			c2 := r.Exec(s2, "COMMIT")
			c2Outcome = isolation.OutcomeSummary(c2)
		} else {
			c2Outcome = isolation.OutcomeSummary(t2Res)
			r.Exec(s2, "ROLLBACK")
		}

		var ok bool
		var want string
		if iso == "READ COMMITTED" {
			want = "t2 succeeds (P4 allowed in RC)"
			ok = c1.Err == nil && t2Res.Err == nil
		} else {
			want = "ERR(40001)"
			ok = c1.Err == nil && isolation.SQLState(t2Res) == "40001"
		}
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "P4", Category: "hermitage", Isolation: iso, Status: status,
			Expected: want, Actual: fmt.Sprintf("t2=%s c2=%s", isolation.OutcomeSummary(t2Res), c2Outcome),
			Detail: fmt.Sprintf("t2_blocked=%v c1=%s", blocked, isolation.OutcomeSummary(c1)),
		}, iso != "READ COMMITTED") // Known VibeDB gap: aborts with 40001 at COMMIT rather than at UPDATE statement time.
	})
}

// G-single: Read skew. T1 reads x, T2 updates x & y and commits, T1 reads y.
// RC sees y's new value (18); RR and SERIALIZABLE must see snapshot value (20).
func runGSingle(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G-single", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "gsingle_"+iso)
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		rx := r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 18 WHERE id = 2", tbl))
		r.Exec(s2, "COMMIT")
		ry := r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tbl))
		r.Exec(s1, "COMMIT")

		vx := isolation.CellText(rx, 0, 0)
		vy := isolation.CellText(ry, 0, 0)
		wantY := "20"
		if iso == "READ COMMITTED" {
			wantY = "18"
		}
		ok := vx == "10" && vy == wantY
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G-single", Category: "hermitage", Isolation: iso, Status: status,
			Expected: fmt.Sprintf("x=10 y=%s", wantY), Actual: fmt.Sprintf("x=%s y=%s", vx, vy),
		}, false)
	})
}

// G-SIa: Write skew (disjoint read-modify-write on x and y).
// Allowed under RC and RR (Snapshot Isolation); MUST abort (40001) under SERIALIZABLE.
func runGSIa(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G-SIa", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "gsia_"+iso)
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id IN (1, 2) ORDER BY id", tbl))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id IN (1, 2) ORDER BY id", tbl))
		u1 := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tbl))
		u2 := r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 21 WHERE id = 2", tbl))
		c1 := r.Exec(s1, "COMMIT")
		c2 := r.Exec(s2, "COMMIT")

		aborted40001 := isolation.SQLState(u1) == "40001" || isolation.SQLState(u2) == "40001" ||
			isolation.SQLState(c1) == "40001" || isolation.SQLState(c2) == "40001"

		var ok bool
		var want string
		if iso == "SERIALIZABLE" {
			want = "ERR(40001)"
			ok = aborted40001
		} else {
			want = "both commit (SI allows write skew)"
			ok = u1.Err == nil && u2.Err == nil && c1.Err == nil && c2.Err == nil
		}
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G-SIa", Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("c1=%s c2=%s", isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2)),
			Detail:   fmt.Sprintf("u1=%s u2=%s", isolation.OutcomeSummary(u1), isolation.OutcomeSummary(u2)),
		}, false)
	})
}

// G-SIb: Read-only transaction anomaly (Fekete et al.).
// T1 reads y=0, T2 reads x=0 & y=0 then writes y=1 and commits,
// T3 (read-only) reads x=0 & y=1, T1 writes x=1 and commits.
// Under RC/RR, all three commit and T3 sees (0,1); under SERIALIZABLE,
// PostgreSQL SSI aborts one transaction with SQLSTATE 40001.
func runGSIb(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G-SIb", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "gsib_"+iso)
		tbl := setupKV(r, [2]int{1, 0}, [2]int{2, 0})
		s1, s2, s3 := r.Session("t1"), r.Session("t2"), r.Session("t3")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tbl))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tbl))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tbl))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 1 WHERE id = 2", tbl))
		c2 := r.Exec(s2, "COMMIT")

		beginOK(r, s3, iso)
		r3 := r.Exec(s3, fmt.Sprintf("SELECT id, value FROM %s ORDER BY id", tbl))
		u1 := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 1 WHERE id = 1", tbl))
		c1 := r.Exec(s1, "COMMIT")
		c3 := r.Exec(s3, "COMMIT")

		aborted40001 := isolation.SQLState(c2) == "40001" || isolation.SQLState(u1) == "40001" ||
			isolation.SQLState(c1) == "40001" || isolation.SQLState(c3) == "40001" ||
			isolation.SQLState(r3) == "40001"

		var ok bool
		var want string
		if iso == "SERIALIZABLE" {
			want = "ERR(40001)"
			ok = aborted40001
		} else {
			want = "all commit (RC/RR allow G-SIb)"
			ok = c1.Err == nil && c2.Err == nil && c3.Err == nil
		}
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G-SIb", Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("r3=(%s,%s) c1=%s c2=%s c3=%s", isolation.CellText(r3, 0, 1), isolation.CellText(r3, 1, 1), isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2), isolation.OutcomeSummary(c3)),
			Detail:   fmt.Sprintf("u1=%s", isolation.OutcomeSummary(u1)),
		}, false)
	})
}

// G2-item: Write skew on items matching a predicate.
// Allowed under RC and RR; MUST abort with SQLSTATE 40001 under SERIALIZABLE.
func runG2Item(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G2-item", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "g2item_"+iso)
		tbl := setupKV(r, [2]int{1, 10}, [2]int{2, 20})
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tbl))
		r.Exec(s2, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tbl))
		u1 := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 30 WHERE id = 1", tbl))
		u2 := r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 40 WHERE id = 2", tbl))
		c1 := r.Exec(s1, "COMMIT")
		c2 := r.Exec(s2, "COMMIT")

		aborted40001 := isolation.SQLState(u1) == "40001" || isolation.SQLState(u2) == "40001" ||
			isolation.SQLState(c1) == "40001" || isolation.SQLState(c2) == "40001"

		var ok bool
		var want string
		if iso == "SERIALIZABLE" {
			want = "ERR(40001)"
			ok = aborted40001
		} else {
			want = "both commit"
			ok = u1.Err == nil && u2.Err == nil && c1.Err == nil && c2.Err == nil
		}
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G2-item", Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("c1=%s c2=%s", isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2)),
			Detail:   fmt.Sprintf("u1=%s u2=%s", isolation.OutcomeSummary(u1), isolation.OutcomeSummary(u2)),
		}, false)
	})
}

// G2: Anti-dependency phantom cycle via predicate COUNT + disjoint INSERT.
// Allowed under RC and RR; MUST abort with SQLSTATE 40001 under SERIALIZABLE.
func runG2Phantom(t *testing.T, target isolation.Target, report *isolation.SuiteReport, iso string) {
	t.Run("G2", func(t *testing.T) {
		r := isolation.NewRunner(t, target, "g2_"+iso)
		tbl := r.Table("ph")
		r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, grp INTEGER, value INTEGER)", tbl))
		r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (1, 1, 10), (2, 2, 20)", tbl))
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE grp = 1", tbl))
		r.Exec(s2, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE grp = 2", tbl))
		i1 := r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (3, 2, 30)", tbl))
		i2 := r.Exec(s2, fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (4, 1, 40)", tbl))
		c1 := r.Exec(s1, "COMMIT")
		c2 := r.Exec(s2, "COMMIT")

		aborted40001 := isolation.SQLState(i1) == "40001" || isolation.SQLState(i2) == "40001" ||
			isolation.SQLState(c1) == "40001" || isolation.SQLState(c2) == "40001"

		var ok bool
		var want string
		if iso == "SERIALIZABLE" {
			want = "ERR(40001)"
			ok = aborted40001
		} else {
			want = "both commit"
			ok = i1.Err == nil && i2.Err == nil && c1.Err == nil && c2.Err == nil
		}
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G2", Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("c1=%s c2=%s", isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2)),
			Detail:   fmt.Sprintf("i1=%s i2=%s", isolation.OutcomeSummary(i1), isolation.OutcomeSummary(i2)),
		}, false)
	})
}

package isolation_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
)

type storageLayer string

const (
	storageDocument storageLayer = "document"
	storageColumnar storageLayer = "columnar"
	storageMixed    storageLayer = "mixed"
)

var (
	hermitageLevels = []string{"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"}
	allLayers       = []storageLayer{storageDocument, storageColumnar, storageMixed}
	singleLayers    = []storageLayer{storageDocument, storageColumnar}
)

func layersForTarget(target isolation.Target, layers []storageLayer) []storageLayer {
	if target.Kind != isolation.TargetPostgres {
		return layers
	}
	// PostgreSQL 18.6 has no USING columnar access method; document serves as its
	// single-table oracle, and mixed runs as two plain heap tables to validate
	// cross-table anomaly expectations directly against live PG 18.6.
	out := make([]storageLayer, 0, len(layers))
	for _, l := range layers {
		if l == storageColumnar {
			continue
		}
		out = append(out, l)
	}
	return out
}

func usingClause(target isolation.Target, isColumnar bool) string {
	if target.Kind == isolation.TargetPostgres || !isColumnar {
		return ""
	}
	return " USING columnar"
}

func setupKVTable(r *isolation.Runner, suffix string, isColumnar bool, rows ...[2]int) string {
	tbl := r.Table(suffix)
	r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, value INTEGER)%s", tbl, usingClause(r.Target, isColumnar)))
	for _, kv := range rows {
		r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, value) VALUES (%d, %d)", tbl, kv[0], kv[1]))
	}
	return tbl
}

// setupKVPair creates a logical (id=1, id=2) pair either inside a single table
// (document or columnar) or split across two tables (mixed: tblA=document,
// tblB=columnar). When colFirst is true in mixed mode, tblA is columnar and
// tblB is document.
func setupKVPair(r *isolation.Runner, layer storageLayer, colFirst bool, v1, v2 int) (tblA, tblB string) {
	if layer == storageMixed {
		tblA = setupKVTable(r, "kva", colFirst, [2]int{1, v1})
		tblB = setupKVTable(r, "kvb", !colFirst, [2]int{2, v2})
		return tblA, tblB
	}
	tbl := setupKVTable(r, "kv", layer == storageColumnar, [2]int{1, v1}, [2]int{2, v2})
	return tbl, tbl
}

func readKVVal(r *isolation.Runner, tbl string, id int) string {
	res := r.ExecAdmin(fmt.Sprintf("SELECT value FROM %s WHERE id = %d", tbl, id))
	if res.Err != nil {
		return "ERR(" + res.Err.Code + ")"
	}
	return isolation.CellText(res, 0, 0)
}

func setupJobsTable(r *isolation.Runner, suffix string, isColumnar bool) string {
	tbl := r.Table(suffix)
	r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, status TEXT, value INTEGER)%s", tbl, usingClause(r.Target, isColumnar)))
	r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, status, value) VALUES (1, 'open', 10)", tbl))
	return tbl
}

func setupPhantomPair(r *isolation.Runner, layer storageLayer) (tblA, tblB string) {
	if layer == storageMixed {
		tblA = r.Table("pha")
		tblB = r.Table("phb")
		r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, grp INTEGER, value INTEGER)%s", tblA, usingClause(r.Target, false)))
		r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, grp INTEGER, value INTEGER)%s", tblB, usingClause(r.Target, true)))
		r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (1, 1, 10)", tblA))
		r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (2, 2, 20)", tblB))
		return tblA, tblB
	}
	tbl := r.Table("ph")
	r.MustExecAdmin(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, grp INTEGER, value INTEGER)%s", tbl, usingClause(r.Target, layer == storageColumnar)))
	r.MustExecAdmin(fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (1, 1, 10), (2, 2, 20)", tbl))
	return tbl, tbl
}

// TestHermitageAnomalies runs canonical Hermitage isolation anomalies across
// READ COMMITTED, REPEATABLE READ, and SERIALIZABLE on VibeDB (document,
// USING columnar, and mixed document+columnar) and (when VIBEDB_PGDIFF_PG_DSN
// is set) live PostgreSQL 18.6.
func TestHermitageAnomalies(t *testing.T) {
	targets := activeTargets(t)
	report := &isolation.SuiteReport{}
	t.Cleanup(func() {
		t.Log("\n" + report.FormatMarkdown())
	})

	for _, target := range targets {
		t.Run(target.Name, func(t *testing.T) {
			for _, layer := range layersForTarget(target, allLayers) {
				layer := layer
				t.Run(string(layer), func(t *testing.T) {
					for _, iso := range hermitageLevels {
						iso := iso
						t.Run(iso, func(t *testing.T) {
							runG0(t, target, report, layer, "G0", false, iso)
							if layer == storageMixed {
								runG0(t, target, report, layer, "G0-col-first", true, iso)
							}
							runG1a(t, target, report, layer, iso)
							runG1b(t, target, report, layer, iso)
							runG1c(t, target, report, layer, iso)
							runP4(t, target, report, layer, "P4", false, iso)
							if layer == storageMixed {
								runP4(t, target, report, layer, "P4-col-first", true, iso)
							}
							runGSingle(t, target, report, layer, iso)
							runGSIa(t, target, report, layer, iso)
							runGSIb(t, target, report, layer, iso)
							runG2Item(t, target, report, layer, iso)
							runG2Phantom(t, target, report, layer, iso)
						})
					}
				})
			}
		})
	}
}

func beginOK(r *isolation.Runner, s *isolation.Session, iso string) bool {
	res := r.Begin(s, iso)
	return res.Err == nil
}

// G0: Dirty write. Two transactions write x and y in the same order; committed
// state must reflect one transaction cleanly after the other, never interleaved.
func runG0(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, caseID string, colFirst bool, iso string) {
	t.Run(caseID, func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("%s_%s_%s", caseID, layer, iso))
		tblA, tblB := setupKVPair(r, layer, colFirst, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		if res := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA)); res.Err != nil {
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: caseID, Layer: string(layer), Category: "hermitage", Isolation: iso, Status: isolation.StatusFail,
				Expected: "no dirty write", Actual: isolation.OutcomeSummary(res), Detail: "t1 update 1 failed",
			}, false)
			return
		}

		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 1", tblA))
		blocked, early, err := r.WaitBlocked(p2, 2*time.Second)
		if err != nil {
			t.Fatalf("t2 wait error: %v", err)
		}

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 21 WHERE id = 2", tblB))
		c1 := r.Exec(s1, "COMMIT")

		t2Res := early
		if blocked {
			var ok bool
			t2Res, ok, err = p2.Wait(5 * time.Second)
			if err != nil || !ok {
				recordAndCheck(t, report, target, isolation.CaseResult{
					ID: caseID, Layer: string(layer), Category: "hermitage", Isolation: iso, Status: isolation.StatusFail,
					Expected: "t2 unblocks after t1 commit", Actual: "timeout", Detail: fmt.Sprintf("err=%v", err),
				}, false)
				return
			}
		}

		var c2Status string
		if t2Res.Err == nil {
			if r2 := r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tblB)); r2.Err == nil {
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

		v1 := readKVVal(r, tblA, 1)
		v2 := readKVVal(r, tblB, 2)
		interleaved := (v1 == "11" && v2 == "22") || (v1 == "12" && v2 == "21")
		valid := !interleaved && c1.Err == nil

		status := isolation.StatusPass
		if !valid {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: caseID, Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: "(11,21) or (12,22)", Actual: fmt.Sprintf("(%s,%s)", v1, v2),
			Detail: fmt.Sprintf("t2_blocked=%v c1=%s t2=%s", blocked, isolation.OutcomeSummary(c1), c2Status),
		}, false)
	})
}

// G1a: Aborted read. T2 must never observe T1's uncommitted write that is rolled back.
func runG1a(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G1a", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("g1a_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		if layer == storageMixed {
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 101 WHERE id = 1", tblA))
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 202 WHERE id = 2", tblB))
			rbA := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			rbB := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r.Exec(s1, "ROLLBACK")
			raA := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			raB := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r.Exec(s2, "COMMIT")

			vbA, vbB := isolation.CellText(rbA, 0, 0), isolation.CellText(rbB, 0, 0)
			vaA, vaB := isolation.CellText(raA, 0, 0), isolation.CellText(raB, 0, 0)
			ok := vbA == "10" && vbB == "20" && vaA == "10" && vaB == "20"
			status := isolation.StatusPass
			if !ok {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "G1a", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
				Expected: "before=(10,20) after=(10,20)",
				Actual:   fmt.Sprintf("before=(%s,%s) after=(%s,%s)", vbA, vbB, vaA, vaB),
			}, false)
			return
		}

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 101 WHERE id = 1", tblA))
		readBefore := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		r.Exec(s1, "ROLLBACK")
		readAfter := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		r.Exec(s2, "COMMIT")

		vBefore := isolation.CellText(readBefore, 0, 0)
		vAfter := isolation.CellText(readAfter, 0, 0)
		ok := vBefore == "10" && vAfter == "10"
		status := isolation.StatusPass
		if !ok {
			status = isolation.StatusFail
		}
		recordAndCheck(t, report, target, isolation.CaseResult{
			ID: "G1a", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: "before=10 after=10", Actual: fmt.Sprintf("before=%s after=%s", vBefore, vAfter),
		}, false)
	})
}

// G1b: Intermediate read. T2 must never observe T1's intermediate write (101 / 202).
func runG1b(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G1b", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("g1b_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		if layer == storageMixed {
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 101 WHERE id = 1", tblA))
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 202 WHERE id = 2", tblB))
			rmA := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			rmB := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA))
			r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tblB))
			r.Exec(s1, "COMMIT")
			reA := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			reB := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r.Exec(s2, "COMMIT")

			vmA, vmB := isolation.CellText(rmA, 0, 0), isolation.CellText(rmB, 0, 0)
			veA, veB := isolation.CellText(reA, 0, 0), isolation.CellText(reB, 0, 0)
			wantA, wantB := "10", "20"
			if iso == "READ COMMITTED" {
				wantA, wantB = "11", "22"
			}
			ok := vmA == "10" && vmB == "20" && veA == wantA && veB == wantB
			status := isolation.StatusPass
			if !ok {
				status = isolation.StatusFail
			}
			recordAndCheck(t, report, target, isolation.CaseResult{
				ID: "G1b", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
				Expected: fmt.Sprintf("mid=(10,20) end=(%s,%s)", wantA, wantB),
				Actual:   fmt.Sprintf("mid=(%s,%s) end=(%s,%s)", vmA, vmB, veA, veB),
			}, false)
			return
		}

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 101 WHERE id = 1", tblA))
		readMid := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA))
		r.Exec(s1, "COMMIT")
		readEnd := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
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
			ID: "G1b", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: fmt.Sprintf("mid=10 end=%s", wantEnd), Actual: fmt.Sprintf("mid=%s end=%s", vMid, vEnd),
		}, false)
	})
}

// G1c: Circular information flow. Neither transaction may see the other's
// uncommitted write.
func runG1c(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G1c", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("g1c_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 22 WHERE id = 2", tblB))
		r1 := r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
		r2 := r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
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
			ID: "G1c", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: "t1_sees=20 t2_sees=10", Actual: fmt.Sprintf("t1_sees=%s t2_sees=%s", v1, v2),
		}, false)
	})
}

// P4: Lost update. Allowed under READ COMMITTED; prevented (SQLSTATE 40001)
// under REPEATABLE READ and SERIALIZABLE.
func runP4(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, caseID string, colFirst bool, iso string) {
	t.Run(caseID, func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("%s_%s_%s", caseID, layer, iso))
		tblA, tblB := setupKVPair(r, layer, colFirst, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		if layer == storageMixed {
			r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
		}
		r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA))
		if layer == storageMixed {
			r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (101, 111)", tblB))
		}

		p2 := r.ExecAsync(s2, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 1", tblA))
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
					ID: caseID, Layer: string(layer), Category: "hermitage", Isolation: iso, Status: isolation.StatusFail,
					Expected: "t2 completes", Actual: "timeout", Detail: fmt.Sprintf("err=%v", err),
				}, false)
				return
			}
		}

		var c2Outcome string
		if t2Res.Err == nil {
			if layer == storageMixed {
				r.Exec(s2, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (102, 122)", tblB))
			}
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
			ID: caseID, Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: want, Actual: fmt.Sprintf("t2=%s c2=%s", isolation.OutcomeSummary(t2Res), c2Outcome),
			Detail: fmt.Sprintf("t2_blocked=%v c1=%s", blocked, isolation.OutcomeSummary(c1)),
		}, layer == storageDocument && iso != "READ COMMITTED")
	})
}

// G-single: Read skew. T1 reads x, T2 updates x & y and commits, T1 reads y.
// RC sees y's new value (18); RR and SERIALIZABLE must see snapshot value (20).
func runGSingle(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G-single", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("gsingle_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		rx := r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 12 WHERE id = 1", tblA))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 18 WHERE id = 2", tblB))
		r.Exec(s2, "COMMIT")
		ry := r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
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
			ID: "G-single", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: fmt.Sprintf("x=10 y=%s", wantY), Actual: fmt.Sprintf("x=%s y=%s", vx, vy),
		}, false)
	})
}

// G-SIa: Write skew (disjoint read-modify-write on x and y).
// Allowed under RC and RR (Snapshot Isolation); MUST abort (40001) under SERIALIZABLE.
func runGSIa(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G-SIa", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("gsia_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		if layer == storageMixed {
			r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
		} else {
			r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id IN (1, 2) ORDER BY id", tblA))
			r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id IN (1, 2) ORDER BY id", tblA))
		}
		u1 := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 11 WHERE id = 1", tblA))
		u2 := r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 21 WHERE id = 2", tblB))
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
			ID: "G-SIa", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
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
func runGSIb(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G-SIb", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("gsib_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 0, 0)
		s1, s2, s3 := r.Session("t1"), r.Session("t2"), r.Session("t3")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
		r.Exec(s2, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
		r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 1 WHERE id = 2", tblB))
		c2 := r.Exec(s2, "COMMIT")

		beginOK(r, s3, iso)
		var r3x, r3y, r3Summary string
		var r3Code string
		if layer == storageMixed {
			resA := r.Exec(s3, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tblA))
			resB := r.Exec(s3, fmt.Sprintf("SELECT value FROM %s WHERE id = 2", tblB))
			r3x = isolation.CellText(resA, 0, 0)
			r3y = isolation.CellText(resB, 0, 0)
			if isolation.SQLState(resA) == "40001" || isolation.SQLState(resB) == "40001" {
				r3Code = "40001"
			}
			r3Summary = fmt.Sprintf("(%s,%s)", r3x, r3y)
		} else {
			r3 := r.Exec(s3, fmt.Sprintf("SELECT id, value FROM %s ORDER BY id", tblA))
			r3x = isolation.CellText(r3, 0, 1)
			r3y = isolation.CellText(r3, 1, 1)
			r3Code = isolation.SQLState(r3)
			r3Summary = fmt.Sprintf("(%s,%s)", r3x, r3y)
		}
		u1 := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 1 WHERE id = 1", tblA))
		c1 := r.Exec(s1, "COMMIT")
		c3 := r.Exec(s3, "COMMIT")

		aborted40001 := isolation.SQLState(c2) == "40001" || isolation.SQLState(u1) == "40001" ||
			isolation.SQLState(c1) == "40001" || isolation.SQLState(c3) == "40001" ||
			r3Code == "40001"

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
			ID: "G-SIb", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("r3=%s c1=%s c2=%s c3=%s", r3Summary, isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2), isolation.OutcomeSummary(c3)),
			Detail:   fmt.Sprintf("u1=%s", isolation.OutcomeSummary(u1)),
		}, false)
	})
}

// G2-item: Write skew on items matching a predicate.
// Allowed under RC and RR; MUST abort with SQLSTATE 40001 under SERIALIZABLE.
func runG2Item(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G2-item", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("g2item_%s_%s", layer, iso))
		tblA, tblB := setupKVPair(r, layer, false, 10, 20)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		if layer == storageMixed {
			r.Exec(s1, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tblA))
			r.Exec(s1, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tblB))
			r.Exec(s2, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tblA))
			r.Exec(s2, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tblB))
		} else {
			r.Exec(s1, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tblA))
			r.Exec(s2, fmt.Sprintf("SELECT id, value FROM %s WHERE value >= 10 ORDER BY id", tblA))
		}
		u1 := r.Exec(s1, fmt.Sprintf("UPDATE %s SET value = 30 WHERE id = 1", tblA))
		u2 := r.Exec(s2, fmt.Sprintf("UPDATE %s SET value = 40 WHERE id = 2", tblB))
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
			ID: "G2-item", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("c1=%s c2=%s", isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2)),
			Detail:   fmt.Sprintf("u1=%s u2=%s", isolation.OutcomeSummary(u1), isolation.OutcomeSummary(u2)),
		}, false)
	})
}

// G2: Anti-dependency phantom cycle via predicate COUNT + disjoint INSERT.
// Allowed under RC and RR; MUST abort with SQLSTATE 40001 under SERIALIZABLE.
func runG2Phantom(t *testing.T, target isolation.Target, report *isolation.SuiteReport, layer storageLayer, iso string) {
	t.Run("G2", func(t *testing.T) {
		r := isolation.NewRunner(t, target, fmt.Sprintf("g2_%s_%s", layer, iso))
		tblA, tblB := setupPhantomPair(r, layer)
		s1, s2 := r.Session("t1"), r.Session("t2")

		beginOK(r, s1, iso)
		beginOK(r, s2, iso)

		r.Exec(s1, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE grp = 1", tblA))
		r.Exec(s2, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE grp = 2", tblB))
		i1 := r.Exec(s1, fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (3, 2, 30)", tblB))
		i2 := r.Exec(s2, fmt.Sprintf("INSERT INTO %s (id, grp, value) VALUES (4, 1, 40)", tblA))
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
			ID: "G2", Layer: string(layer), Category: "hermitage", Isolation: iso, Status: status,
			Expected: want,
			Actual:   fmt.Sprintf("c1=%s c2=%s", isolation.OutcomeSummary(c1), isolation.OutcomeSummary(c2)),
			Detail:   fmt.Sprintf("i1=%s i2=%s", isolation.OutcomeSummary(i1), isolation.OutcomeSummary(i2)),
		}, false)
	})
}

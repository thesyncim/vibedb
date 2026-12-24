package driver

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/exprjit"
)

func seedVRS1JITDB(t *testing.T, dir string, rows int) (*Database, *sql.DB) {
	t.Helper()
	db, err := Open(filepath.Join(dir, "jit.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	if _, err := sqlDB.Exec(`CREATE TABLE metrics (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		val BIGINT NOT NULL,
		score DOUBLE PRECISION,
		label TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	tx, err := sqlDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= rows; i++ {
		var sc any = float64(i) * 0.5
		if i%13 == 0 {
			sc = nil
		}
		if _, err := tx.Exec("INSERT INTO metrics (id, grp, val, score, label) VALUES (?, ?, ?, ?, ?)",
			int64(i), int64(i%16), int64((i*37)%1000-200), sc, fmt.Sprintf("lbl-%d", i%8)); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return db, sqlDB
}

func TestVRS1JITParityAndMutations(t *testing.T) {
	const rows = 512
	db, sqlDB := seedVRS1JITDB(t, t.TempDir(), rows)

	idx, err := db.RefreshTableVRS1("metrics")
	if err != nil || idx == nil {
		t.Fatalf("RefreshTableVRS1: (%v, %v)", idx, err)
	}

	verify := func(phase string) {
		t.Helper()
		// 1. Ungrouped COUNT / SUM / AVG / MIN / MAX
		var wantCnt, wantSum, wantMin, wantMax int64
		var wantAvg float64
		if err := sqlDB.QueryRow("SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) FROM metrics").
			Scan(&wantCnt, &wantSum, &wantAvg, &wantMin, &wantMax); err != nil {
			t.Fatalf("%s ungrouped agg: %v", phase, err)
		}
		// Cross-check against a non-VRS1 query (ORDER BY id+0 forces generic engine or verify via exact table scan).
		checkR, err := sqlDB.Query("SELECT id, grp, val, score FROM metrics")
		if err != nil {
			t.Fatalf("%s scan: %v", phase, err)
		}
		var expCnt, expSum, expMin, expMax int64
		expGrpSum := make(map[int64]int64)
		expGrpCnt := make(map[int64]int64)
		var expFiltCnt, expFiltSum int64
		for checkR.Next() {
			var id, grp, val int64
			var sc sql.NullFloat64
			if err := checkR.Scan(&id, &grp, &val, &sc); err != nil {
				_ = checkR.Close()
				t.Fatal(err)
			}
			if expCnt == 0 {
				expMin, expMax = val, val
			} else {
				if val < expMin {
					expMin = val
				}
				if val > expMax {
					expMax = val
				}
			}
			expCnt++
			expSum += val
			expGrpSum[grp] += val
			expGrpCnt[grp]++
			if val >= 100 && val <= 500 {
				expFiltCnt++
				expFiltSum += val
			}
		}
		_ = checkR.Close()
		expAvg := float64(expSum) / float64(expCnt)
		if wantCnt != expCnt || wantSum != expSum || wantMin != expMin || wantMax != expMax || math.Abs(wantAvg-expAvg) > 1e-9 {
			t.Fatalf("%s ungrouped mismatch: got=(%d,%d,%v,%d,%d) want=(%d,%d,%v,%d,%d)",
				phase, wantCnt, wantSum, wantAvg, wantMin, wantMax, expCnt, expSum, expAvg, expMin, expMax)
		}

		// 2. Filtered ungrouped COUNT / SUM
		var filtCnt, filtSum int64
		if err := sqlDB.QueryRow("SELECT COUNT(val), SUM(val) FROM metrics WHERE val BETWEEN 100 AND 500").
			Scan(&filtCnt, &filtSum); err != nil {
			t.Fatalf("%s filtered agg: %v", phase, err)
		}
		if filtCnt != expFiltCnt || filtSum != expFiltSum {
			t.Fatalf("%s filtered agg mismatch: got=(%d,%d) want=(%d,%d)", phase, filtCnt, filtSum, expFiltCnt, expFiltSum)
		}

		// 3. GROUP BY grp SUM / AVG / COUNT
		gr, err := sqlDB.Query("SELECT grp, SUM(val), AVG(val), COUNT(val) FROM metrics GROUP BY grp ORDER BY grp")
		if err != nil {
			t.Fatalf("%s group by: %v", phase, err)
		}
		seen := 0
		for gr.Next() {
			var g, gs, gc int64
			var ga float64
			if err := gr.Scan(&g, &gs, &ga, &gc); err != nil {
				_ = gr.Close()
				t.Fatal(err)
			}
			wantS, ok := expGrpSum[g]
			wantC := expGrpCnt[g]
			if !ok || gs != wantS || gc != wantC || math.Abs(ga-float64(wantS)/float64(wantC)) > 1e-9 {
				_ = gr.Close()
				t.Fatalf("%s grp=%d mismatch: got=(%d,%v,%d) want=(%d,%v,%d)",
					phase, g, gs, ga, gc, wantS, float64(wantS)/float64(wantC), wantC)
			}
			seen++
		}
		_ = gr.Close()
		if seen != len(expGrpSum) {
			t.Fatalf("%s group count mismatch: got=%d want=%d", phase, seen, len(expGrpSum))
		}

		// 4. FilterScan (SinkFilterIndices)
		fr, err := sqlDB.Query("SELECT id, val FROM metrics WHERE val BETWEEN 100 AND 500")
		if err != nil {
			t.Fatalf("%s filter scan: %v", phase, err)
		}
		fRows := int64(0)
		var fSum int64
		for fr.Next() {
			var id, val int64
			if err := fr.Scan(&id, &val); err != nil {
				_ = fr.Close()
				t.Fatal(err)
			}
			if val < 100 || val > 500 {
				_ = fr.Close()
				t.Fatalf("%s filter scan row out of range: id=%d val=%d", phase, id, val)
			}
			fRows++
			fSum += val
		}
		_ = fr.Close()
		if fRows != expFiltCnt || fSum != expFiltSum {
			t.Fatalf("%s filter scan mismatch: got=(%d,%d) want=(%d,%d)", phase, fRows, fSum, expFiltCnt, expFiltSum)
		}

		// 5. Filtered float64 IS NULL predicate
		var nullScoreCnt int64
		if err := sqlDB.QueryRow("SELECT COUNT(*) FROM metrics WHERE score IS NULL").Scan(&nullScoreCnt); err != nil {
			t.Fatalf("%s null score count: %v", phase, err)
		}
		checkN, err := sqlDB.Query("SELECT score FROM metrics")
		if err != nil {
			t.Fatal(err)
		}
		var expNulls int64
		for checkN.Next() {
			var sc sql.NullFloat64
			if err := checkN.Scan(&sc); err != nil {
				_ = checkN.Close()
				t.Fatal(err)
			}
			if !sc.Valid {
				expNulls++
			}
		}
		_ = checkN.Close()
		if nullScoreCnt != expNulls {
			t.Fatalf("%s null score count mismatch: got=%d want=%d", phase, nullScoreCnt, expNulls)
		}
	}

	verify("base")

	// Post-INSERT (including a brand new group grp=99).
	if _, err := sqlDB.Exec("INSERT INTO metrics (id, grp, val, score, label) VALUES (600, 99, 450, NULL, 'new1')"); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("INSERT INTO metrics (id, grp, val, score, label) VALUES (601, 5, -999, 1.5, 'new2')"); err != nil {
		t.Fatal(err)
	}
	verify("post-insert")

	// Post-UPDATE (change group and value, move min/max).
	if _, err := sqlDB.Exec("UPDATE metrics SET grp = 77, val = 50000 WHERE id = 10"); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("UPDATE metrics SET val = 250 WHERE id = 600"); err != nil {
		t.Fatal(err)
	}
	verify("post-update")

	// Post-DELETE (delete sole row of group 77 and row with min val).
	if _, err := sqlDB.Exec("DELETE FROM metrics WHERE id IN (10, 601)"); err != nil {
		t.Fatal(err)
	}
	verify("post-delete")

	t.Logf("exprjit native supported=%v cached entries=%d bytes=%d",
		exprjit.NativeJITSupported(), getVRS1JITCache().EntryCount(), getVRS1JITCache().UsedBytes())
}

func TestVRS1JITZeroAllocsWarm(t *testing.T) {
	if raceDetectorEnabled() {
		t.Skip("exact zero-alloc gates run without -race")
	}
	db, sqlDB := seedVRS1JITDB(t, t.TempDir(), 1024)
	if _, err := db.RefreshTableVRS1("metrics"); err != nil {
		t.Fatal(err)
	}
	_ = sqlDB
	ctx := context.Background()
	rawConn, err := db.connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	c := rawConn.(*conn)

	queries := []struct {
		name string
		sql  string
	}{
		{"ungrouped_sum_avg", "SELECT SUM(val), AVG(val), COUNT(val) FROM metrics"},
		{"group_by_sum_avg", "SELECT grp, SUM(val), AVG(val) FROM metrics GROUP BY grp ORDER BY grp"},
		{"filtered_sum", "SELECT SUM(val), COUNT(val) FROM metrics WHERE val BETWEEN 100 AND 500"},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			ds, err := c.PrepareContext(ctx, tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			s := ds.(*stmt)
			run := func() {
				r, ok, err := s.tryExecVRS1Query(ctx, nil)
				if err != nil || !ok {
					t.Fatalf("expected handled=true, got ok=%v err=%v", ok, err)
				}
				_ = r.Close()
			}
			run() // warmup compile & cache
			run()
			allocs := testing.AllocsPerRun(50, run)
			if allocs != 0 {
				t.Fatalf("%s: got %.2f allocs/run warm, want 0", tc.name, allocs)
			}
		})
	}
}

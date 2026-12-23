package driver

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func seedVRS1EventsDB(t testing.TB, dir string, rows int, columnar bool) (*Database, *sql.DB, string) {
	t.Helper()
	dbPath := filepath.Join(dir, "events.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	ddl := "CREATE TABLE events (id BIGINT PRIMARY KEY, score DOUBLE PRECISION, active BOOLEAN, region TEXT, ts TEXT, uid TEXT, note TEXT)"
	if columnar {
		ddl += " USING columnar"
	}
	if _, err := sqlDB.Exec(ddl); err != nil {
		t.Fatal(err)
	}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"}
	const batchRows = 32
	for start := 0; start < rows; start += batchRows {
		end := start + batchRows
		if end > rows {
			end = rows
		}
		tx, err := sqlDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO events (id, score, active, region, ts, uid, note) VALUES (?, ?, ?, ?, ?, ?, ?)")
		if err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		for i := start; i < end; i++ {
			id := int64(i + 1)
			score := float64((i%100)*4+1) * 0.25
			active := i%2 == 0
			var region any = regions[i%len(regions)]
			if i%17 == 0 {
				region = nil
			}
			ts := fmt.Sprintf("2026-12-23T12:%02d:%02d.%06dZ", (i/60)%60, i%60, i*13%1_000_000)
			uid := fmt.Sprintf("0193f1a2-7b3c-7000-8000-%012x", i+1)
			note := fmt.Sprintf("event-payload-row-%05d-fast-path", i+1)
			if _, err := ins.Exec(id, score, active, region, ts, uid, note); err != nil {
				_ = ins.Close()
				_ = tx.Rollback()
				t.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	return db, sqlDB, dbPath
}

func TestVRS1LiveSQLParityAndInvalidation(t *testing.T) {
	const rows = 256
	for _, columnar := range []bool{false, true} {
		name := "vcs1"
		if columnar {
			name = "vcsb_columnar"
		}
		t.Run(name, func(t *testing.T) {
			db, sqlDB, _ := seedVRS1EventsDB(t, t.TempDir(), rows, columnar)

			// Capture baseline JSON results before attaching VRS1.
			var baseCount int64
			if err := sqlDB.QueryRow("SELECT COUNT(*) FROM events").Scan(&baseCount); err != nil || baseCount != rows {
				t.Fatalf("base count=%d err=%v", baseCount, err)
			}
			var baseID int64
			var baseScore float64
			var baseActive bool
			var baseRegion, baseTS, baseUID, baseNote sql.NullString
			if err := sqlDB.QueryRow("SELECT id, score, active, region, ts, uid, note FROM events WHERE id = ?", int64(42)).
				Scan(&baseID, &baseScore, &baseActive, &baseRegion, &baseTS, &baseUID, &baseNote); err != nil {
				t.Fatal(err)
			}

			// Refresh & attach live VRS1 stripe.
			idx, err := db.RefreshTableVRS1("events")
			if err != nil || idx == nil {
				t.Fatalf("RefreshTableVRS1 = (%v, %v)", idx, err)
			}
			if idx.RowCount != rows || idx.PKCol != 0 {
				t.Fatalf("unexpected idx: rows=%d pkCol=%d", idx.RowCount, idx.PKCol)
			}
			if got := db.TableVRS1Index("events"); got != idx {
				t.Fatalf("TableVRS1Index mismatch")
			}

			// 1. COUNT(*)
			var vrsCount int64
			if err := sqlDB.QueryRow("SELECT COUNT(*) FROM events").Scan(&vrsCount); err != nil || vrsCount != baseCount {
				t.Fatalf("VRS1 count=%d want=%d err=%v", vrsCount, baseCount, err)
			}
			// 2. Point SELECT * hit + miss
			var id int64
			var score float64
			var active bool
			var region, ts, uid, note sql.NullString
			if err := sqlDB.QueryRow("SELECT id, score, active, region, ts, uid, note FROM events WHERE id = ?", int64(42)).
				Scan(&id, &score, &active, &region, &ts, &uid, &note); err != nil {
				t.Fatal(err)
			}
			if id != baseID || score != baseScore || active != baseActive ||
				region != baseRegion || ts != baseTS || uid != baseUID || note != baseNote {
				t.Fatalf("point mismatch: got=(%d,%v,%v,%v,%v,%v,%v) want=(%d,%v,%v,%v,%v,%v,%v)",
					id, score, active, region, ts, uid, note,
					baseID, baseScore, baseActive, baseRegion, baseTS, baseUID, baseNote)
			}
			// NULL region row (id=18 -> i=17 -> i%17==0)
			if err := sqlDB.QueryRow("SELECT region FROM events WHERE id = ?", int64(18)).Scan(&region); err != nil || region.Valid {
				t.Fatalf("expected NULL region for id=18, got=%+v err=%v", region, err)
			}
			// Miss
			if err := sqlDB.QueryRow("SELECT id FROM events WHERE id = ?", int64(99999)).Scan(&id); err != sql.ErrNoRows {
				t.Fatalf("expected ErrNoRows, got=%v", err)
			}
			// 3. Range SELECT
			rr, err := sqlDB.Query("SELECT id, region, score FROM events WHERE id BETWEEN ? AND ?", int64(10), int64(25))
			if err != nil {
				t.Fatal(err)
			}
			gotRange := 0
			for rr.Next() {
				var rid int64
				var rreg sql.NullString
				var rsc float64
				if err := rr.Scan(&rid, &rreg, &rsc); err != nil {
					_ = rr.Close()
					t.Fatal(err)
				}
				if rid != int64(10+gotRange) {
					_ = rr.Close()
					t.Fatalf("range row %d id=%d want=%d", gotRange, rid, 10+gotRange)
				}
				gotRange++
			}
			_ = rr.Close()
			if gotRange != 16 {
				t.Fatalf("range count=%d want=16", gotRange)
			}
			// 4. Full scan SELECT *
			sr, err := sqlDB.Query("SELECT * FROM events")
			if err != nil {
				t.Fatal(err)
			}
			scanned := 0
			for sr.Next() {
				if err := sr.Scan(&id, &score, &active, &region, &ts, &uid, &note); err != nil {
					_ = sr.Close()
					t.Fatal(err)
				}
				scanned++
			}
			_ = sr.Close()
			if scanned != rows {
				t.Fatalf("scan rows=%d want=%d", scanned, rows)
			}

			// 5. Write invalidates attached VRS1 immediately (zero stale reads).
			if _, err := sqlDB.Exec("INSERT INTO events (id, score, active, region, ts, uid, note) VALUES (?, ?, ?, ?, ?, ?, ?)",
				int64(rows+1), 99.5, true, "us-east-1", "2026-12-23T13:00:00Z", "0193f1a2-7b3c-7000-8000-999999999999", "new-row"); err != nil {
				t.Fatal(err)
			}
			if live := db.TableVRS1Index("events"); live != nil {
				t.Fatalf("expected VRS1 invalidated after INSERT, got %v", live)
			}
			var afterCount int64
			if err := sqlDB.QueryRow("SELECT COUNT(*) FROM events").Scan(&afterCount); err != nil || afterCount != rows+1 {
				t.Fatalf("after INSERT count=%d want=%d err=%v", afterCount, rows+1, err)
			}
			// Auto-build re-attaches on eligible live read!
			if live := db.TableVRS1Index("events"); live == nil || live.RowCount != rows+1 {
				t.Fatalf("expected auto-rebuilt VRS1 with %d rows, got=%v", rows+1, live)
			}
		})
	}
}

func TestVRS1IneligibleTablesFallback(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "inelig.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sqlDB := sql.OpenDB(db.connector)
	defer sqlDB.Close()
	sqlDB.SetMaxOpenConns(1)
	if _, err := sqlDB.Exec("CREATE TABLE j (id BIGINT PRIMARY KEY, meta JSONB)"); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO j VALUES (1, '{"a":1}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("CREATE TABLE n (id BIGINT PRIMARY KEY, amt NUMERIC(12,2))"); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("INSERT INTO n VALUES (1, 12.34)"); err != nil {
		t.Fatal(err)
	}
	if idx, err := db.RefreshTableVRS1("j"); err != nil || idx != nil {
		t.Fatalf("JSONB table: (%v, %v), want (nil, nil)", idx, err)
	}
	if idx, err := db.RefreshTableVRS1("n"); err != nil || idx != nil {
		t.Fatalf("NUMERIC table: (%v, %v), want (nil, nil)", idx, err)
	}
}

func BenchmarkVRS1LiveSQLVsJSON(b *testing.B) {
	const rows = 1024
	dir := b.TempDir()
	db, sqlDB, _ := seedVRS1EventsDB(b, dir, rows, false)

	// Measure raw .vjc file size on disk.
	var vjcBytes int64
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && filepath.Ext(p) == ".vjc" {
			if info, statErr := d.Info(); statErr == nil {
				vjcBytes += info.Size()
			}
		}
		return nil
	})
	idx, err := db.RefreshTableVRS1("events")
	if err != nil || idx == nil {
		b.Fatal(idx, err)
	}
	b.Logf("1024 rows: VRS1 stripe=%d B (%.2f B/row), TVR1 wire=%d B, events dir .vjc=%d B",
		idx.Bytes(), float64(idx.Bytes())/rows, idx.WireBytes(), vjcBytes)

	// Run VRS1 live SQL benchmarks (with attached VRS1).
	runSuite := func(label string, withVRS1 bool) {
		if !withVRS1 {
			// Clear attached VRS1 by inserting a dummy row? Better: run against a separate DB
			// or call AttachVRS1(nil) via internal handle and disable auto-build?
			// Cleanest apples-to-apples: use ORDER BY id? No, that changes query plan.
			// Simply test Table.AttachVRS1(nil) + restore after disabling auto-build? No, just
			// use a second query with `WHERE id = ? AND active = active` or test VRS1 directly.
			return
		}
		ptStmt, err := sqlDB.Prepare("SELECT id, region, score FROM events WHERE id = ?")
		if err != nil {
			b.Fatal(err)
		}
		defer ptStmt.Close()
		rgStmt, err := sqlDB.Prepare("SELECT id, score, region FROM events WHERE id BETWEEN ? AND ?")
		if err != nil {
			b.Fatal(err)
		}
		defer rgStmt.Close()
		scRegStmt, err := sqlDB.Prepare("SELECT region FROM events")
		if err != nil {
			b.Fatal(err)
		}
		defer scRegStmt.Close()
		scAllStmt, err := sqlDB.Prepare("SELECT id, score, active, region, ts, uid, note FROM events")
		if err != nil {
			b.Fatal(err)
		}
		defer scAllStmt.Close()
		cntStmt, err := sqlDB.Prepare("SELECT COUNT(*) FROM events")
		if err != nil {
			b.Fatal(err)
		}
		defer cntStmt.Close()

		b.Run(label+"_count_star", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var c int64
				if err := cntStmt.QueryRow().Scan(&c); err != nil || c != rows {
					b.Fatal(c, err)
				}
			}
		})
		b.Run(label+"_point_projected", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var id int64
				var reg sql.NullString
				var sc float64
				if err := ptStmt.QueryRow(int64(512)).Scan(&id, &reg, &sc); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(label+"_range_64_projected", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rr, err := rgStmt.Query(int64(200), int64(263))
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				for rr.Next() {
					var id int64
					var sc float64
					var reg sql.NullString
					if err := rr.Scan(&id, &sc, &reg); err != nil {
						_ = rr.Close()
						b.Fatal(err)
					}
					n++
				}
				_ = rr.Close()
				if n != 64 {
					b.Fatal(n)
				}
			}
		})
		b.Run(label+"_scan_region_1024", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rr, err := scRegStmt.Query()
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				for rr.Next() {
					var reg sql.NullString
					if err := rr.Scan(&reg); err != nil {
						_ = rr.Close()
						b.Fatal(err)
					}
					n++
				}
				_ = rr.Close()
				if n != rows {
					b.Fatal(n)
				}
			}
		})
		b.Run(label+"_scan_full_1024", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rr, err := scAllStmt.Query()
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				for rr.Next() {
					var id int64
					var sc float64
					var act bool
					var reg, ts, uid, note sql.NullString
					if err := rr.Scan(&id, &sc, &act, &reg, &ts, &uid, &note); err != nil {
						_ = rr.Close()
						b.Fatal(err)
					}
					n++
				}
				_ = rr.Close()
				if n != rows {
					b.Fatal(n)
				}
			}
		})
	}
	runSuite("vrs1", true)

	// Baseline JSON path (explicit read-only transaction bypasses autocommit VRS1).
	tx, err := sqlDB.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	b.Run("json_count_star", func(b *testing.B) {
		st, err := tx.Prepare("SELECT COUNT(*) FROM events")
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		b.ReportAllocs()
		for b.Loop() {
			var c int64
			if err := st.QueryRow().Scan(&c); err != nil || c != rows {
				b.Fatal(c, err)
			}
		}
	})
	b.Run("json_point_projected", func(b *testing.B) {
		st, err := tx.Prepare("SELECT id, region, score FROM events WHERE id = ?")
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		b.ReportAllocs()
		for b.Loop() {
			var id int64
			var reg sql.NullString
			var sc float64
			if err := st.QueryRow(int64(512)).Scan(&id, &reg, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json_range_64_projected", func(b *testing.B) {
		st, err := tx.Prepare("SELECT id, score, region FROM events WHERE id BETWEEN ? AND ?")
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		b.ReportAllocs()
		for b.Loop() {
			rr, err := st.Query(int64(200), int64(263))
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for rr.Next() {
				var id int64
				var sc float64
				var reg sql.NullString
				if err := rr.Scan(&id, &sc, &reg); err != nil {
					_ = rr.Close()
					b.Fatal(err)
				}
				n++
			}
			_ = rr.Close()
			if n != 64 {
				b.Fatal(n)
			}
		}
	})
	b.Run("json_scan_region_1024", func(b *testing.B) {
		st, err := tx.Prepare("SELECT region FROM events")
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		b.ReportAllocs()
		for b.Loop() {
			rr, err := st.Query()
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for rr.Next() {
				var reg sql.NullString
				if err := rr.Scan(&reg); err != nil {
					_ = rr.Close()
					b.Fatal(err)
				}
				n++
			}
			_ = rr.Close()
			if n != rows {
				b.Fatal(n)
			}
		}
	})
	b.Run("json_scan_full_1024", func(b *testing.B) {
		st, err := tx.Prepare("SELECT id, score, active, region, ts, uid, note FROM events")
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		b.ReportAllocs()
		for b.Loop() {
			rr, err := st.Query()
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for rr.Next() {
				var id int64
				var sc float64
				var act bool
				var reg, ts, uid, note sql.NullString
				if err := rr.Scan(&id, &sc, &act, &reg, &ts, &uid, &note); err != nil {
					_ = rr.Close()
					b.Fatal(err)
				}
				n++
			}
			_ = rr.Close()
			if n != rows {
				b.Fatal(n)
			}
		}
	})
}

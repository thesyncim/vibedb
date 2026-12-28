package driver

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/query"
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
			// COUNT(*) runs in O(1) via col.Len() without triggering a VRS1
			// rebuild; issue a point read so columnar mode exercises auto-rebuild.
			var checkID int64
			if err := sqlDB.QueryRow("SELECT id FROM events WHERE id = ?", int64(rows+1)).Scan(&checkID); err != nil || checkID != rows+1 {
				t.Fatalf("after INSERT point id=%d want=%d err=%v", checkID, rows+1, err)
			}
			// Live VRS1 stays active via delta overlay (vcs1) or auto-rebuilt base (columnar).
			db.connector.db.mu.RLock()
			col := db.connector.db.tables.get("events").collection
			db.connector.db.mu.RUnlock()
			liveIdx, liveDelta, liveOK := col.AttachedVRS1LiveWithDelta()
			liveRows := 0
			if liveOK && liveIdx != nil {
				if liveDelta != nil {
					liveRows = liveDelta.EffectiveRowCount
				} else {
					liveRows = liveIdx.RowCount
				}
			}
			if !liveOK || liveRows != rows+1 {
				t.Fatalf("expected live VRS1 with %d rows, got ok=%v idx=%v delta=%v rows=%d", rows+1, liveOK, liveIdx, liveDelta, liveRows)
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

func TestVRS1RangePKOrderByAscDescParityAndZeroAllocs(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "vrs1_range_ord.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, body TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := -20; i < 200; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf("INSERT INTO items (id, val, body) VALUES (%d, %d, 'row-%d')", i, i*11+3, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RefreshTableVRS1("items"); err != nil {
		t.Fatal(err)
	}

	queries := []struct {
		name string
		sql  string
		want vrs1QueryShape
		asc  bool
		lim  int
	}{
		{"implicit_asc", "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id", vrs1ShapeRangePK, true, 0},
		{"explicit_asc", "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id ASC", vrs1ShapeRangePK, true, 0},
		{"explicit_desc", "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id DESC", vrs1ShapeRangePK, false, 0},
		{"asc_limit_10", "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id ASC LIMIT 10", vrs1ShapeOrderLimit, true, 10},
		{"desc_limit_10", "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id DESC LIMIT 10", vrs1ShapeOrderLimit, false, 10},
	}

	bounds := [][2]any{
		{int64(10), int64(73)},
		{int64(-15), int64(-5)},
		{int64(42), int64(42)},
		{int64(100), int64(50)},
		{nil, int64(50)},
		{int64(10), nil},
	}

	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			p, err := sess.Prepare(ctx, q.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var cur Cursor
			for _, bnd := range bounds {
				if err := p.QueryInto(ctx, []any{bnd[0], bnd[1]}, &cur); err != nil {
					t.Fatalf("QueryInto(%v): %v", bnd, err)
				}
				var got [][2]int64
				rc := cur.Runs()
				if rc != nil {
					for {
						n, err := rc.NextRun(1024, nil)
						if err != nil {
							t.Fatal(err)
						}
						if n == 0 {
							break
						}
						c0 := rc.RunCells(0, n)
						c1 := rc.RunCells(1, n)
						for i := range n {
							id, ok0 := query.CellInt64(&c0[i])
							val, ok1 := query.CellInt64(&c1[i])
							if !ok0 || !ok1 {
								t.Fatalf("non-int64 cell at %d", i)
							}
							got = append(got, [2]int64{id, val})
						}
					}
				}
				_ = cur.Close()

				// Verify plan shape routed to vrs1ShapeRangePK for non-LIMIT queries.
				if p.statement.vrs1Cache == nil || !p.statement.vrs1Cache.eligible || p.statement.vrs1Cache.plan.shape != q.want {
					t.Fatalf("unexpected vrs1 plan cache: %+v (want shape %d)", p.statement.vrs1Cache, q.want)
				}

				// Compute exact expected rows.
				var want [][2]int64
				if bnd[0] != nil && bnd[1] != nil {
					lo, hi := bnd[0].(int64), bnd[1].(int64)
					if q.asc {
						for i := max(lo, int64(-20)); i <= min(hi, int64(199)); i++ {
							want = append(want, [2]int64{i, i*11 + 3})
						}
					} else {
						for i := min(hi, int64(199)); i >= max(lo, int64(-20)); i-- {
							want = append(want, [2]int64{i, i*11 + 3})
						}
					}
					if q.lim > 0 && len(want) > q.lim {
						want = want[:q.lim]
					}
				}
				if len(got) != len(want) {
					t.Fatalf("bounds %v: got %d rows, want %d", bnd, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("bounds %v row %d: got %v, want %v", bnd, i, got[i], want[i])
					}
				}
			}

			// Warm zero-alloc gate on 64-row range query.
			if q.want == vrs1ShapeRangePK && q.asc {
				args := []any{int64(10), int64(73)}
				if err := p.QueryInto(ctx, args, &cur); err != nil {
					t.Fatal(err)
				}
				_ = cur.Close()
				if a := testing.AllocsPerRun(100, func() {
					if err := p.QueryInto(ctx, args, &cur); err != nil {
						t.Fatal(err)
					}
					rc := cur.Runs()
					if rc != nil {
						if _, err := rc.NextRun(1024, nil); err != nil {
							t.Fatal(err)
						}
					}
					_ = cur.Close()
				}); a != 0 {
					t.Fatalf("%s warm allocs/run = %.2f, want 0", q.name, a)
				}
			}
		})
	}
}

func BenchmarkVRS1RangePKOrderBy64r(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "bench_vrs1_rng_ord.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, body TEXT NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= 10000; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf("INSERT INTO items (id, val, body) VALUES (%d, %d, 'row-%d')", i, i*7, i)); err != nil {
			b.Fatal(err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	if _, err := db.RefreshTableVRS1("items"); err != nil {
		b.Fatal(err)
	}
	p, err := sess.Prepare(ctx, "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var cur Cursor
	args := []any{int64(100), int64(163)}
	for range 16 {
		if err := p.QueryInto(ctx, args, &cur); err != nil {
			b.Fatal(err)
		}
		if _, err := cur.Runs().NextRun(1024, nil); err != nil {
			b.Fatal(err)
		}
		_ = cur.Close()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := p.QueryInto(ctx, args, &cur); err != nil {
			b.Fatal(err)
		}
		rc := cur.Runs()
		n, err := rc.NextRun(1024, nil)
		if err != nil || n != 64 {
			b.Fatalf("n=%d err=%v", n, err)
		}
		_ = cur.Close()
	}
}

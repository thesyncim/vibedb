package driver

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"
)

func seedInMemSQLPair(t testing.TB, rows int) (fastDB *stdsql.DB, cat *InMemColumnarCatalog, stdDB *stdsql.DB) {
	t.Helper()
	var err error
	fastDB, cat, err = OpenInMemColumnarDB()
	if err != nil {
		t.Fatalf("OpenInMemColumnarDB: %v", err)
	}
	stdDB, err = stdsql.Open("vibedb", ":memory:")
	if err != nil {
		_ = fastDB.Close()
		t.Fatalf("sql.Open(:memory:): %v", err)
	}

	ddl := `CREATE TABLE metrics (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, region TEXT NOT NULL)`
	for _, db := range []*stdsql.DB{fastDB, stdDB} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
	}

	regions := []string{"us-east", "us-west", "eu-west", "eu-central", "ap-south", "ap-east", "sa-east", "ca-central"}
	const batch = 250
	var sb strings.Builder
	for start := 1; start <= rows; start += batch {
		end := start + batch - 1
		if end > rows {
			end = rows
		}
		sb.Reset()
		sb.WriteString("INSERT INTO metrics (id, grp, val, region) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, '%s')", id, id%100, (id*17)%10000, regions[(id-1)%len(regions)])
		}
		q := sb.String()
		for _, db := range []*stdsql.DB{fastDB, stdDB} {
			if _, err := db.Exec(q); err != nil {
				t.Fatalf("INSERT batch %d..%d: %v", start, end, err)
			}
		}
	}
	return fastDB, cat, stdDB
}

func TestInMemColumnarSQLParityAndCOW(t *testing.T) {
	const rows = 5_000
	fastDB, cat, stdDB := seedInMemSQLPair(t, rows)
	defer fastDB.Close()
	defer stdDB.Close()

	// 1. Point PK lookup parity.
	for _, id := range []int64{1, 42, 2500, 5000} {
		var fid, fgrp, fval int64
		var freg string
		var sid, sgrp, sval int64
		var sreg string
		if err := fastDB.QueryRow("SELECT id, grp, val, region FROM metrics WHERE id = $1", id).Scan(&fid, &fgrp, &fval, &freg); err != nil {
			t.Fatalf("fast PK %d: %v", id, err)
		}
		if err := stdDB.QueryRow("SELECT id, grp, val, region FROM metrics WHERE id = $1", id).Scan(&sid, &sgrp, &sval, &sreg); err != nil {
			t.Fatalf("std PK %d: %v", id, err)
		}
		if fid != sid || fgrp != sgrp || fval != sval || freg != sreg {
			t.Fatalf("PK %d mismatch: fast=(%d,%d,%d,%q) std=(%d,%d,%d,%q)", id, fid, fgrp, fval, freg, sid, sgrp, sval, sreg)
		}
	}

	// 2. Filter + SUM + COUNT parity (BETWEEN and >= AND <=).
	var fc, fs, sc, ss int64
	if err := fastDB.QueryRow("SELECT COUNT(*), SUM(val) FROM metrics WHERE grp BETWEEN $1 AND $2", int64(10), int64(59)).Scan(&fc, &fs); err != nil {
		t.Fatalf("fast FilterSum: %v", err)
	}
	if err := stdDB.QueryRow("SELECT COUNT(*), SUM(val) FROM metrics WHERE grp BETWEEN $1 AND $2", int64(10), int64(59)).Scan(&sc, &ss); err != nil {
		t.Fatalf("std FilterSum: %v", err)
	}
	if fc != sc || fs != ss {
		t.Fatalf("FilterSum mismatch: fast=(%d,%d) std=(%d,%d)", fc, fs, sc, ss)
	}

	// 3. GroupByDictSum parity (multi-stripe uniform order hits GroupByDictSumInt64).
	readGB := func(db *stdsql.DB) []string {
		r, err := db.Query("SELECT region, COUNT(*), SUM(val) FROM metrics GROUP BY region ORDER BY region")
		if err != nil {
			t.Fatalf("GROUP BY: %v", err)
		}
		defer r.Close()
		var out []string
		for r.Next() {
			var reg string
			var cnt, sum int64
			if err := r.Scan(&reg, &cnt, &sum); err != nil {
				t.Fatalf("scan: %v", err)
			}
			out = append(out, fmt.Sprintf("%s:%d:%d", reg, cnt, sum))
		}
		if err := r.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		return out
	}
	fgb := readGB(fastDB)
	sgb := readGB(stdDB)
	if strings.Join(fgb, ",") != strings.Join(sgb, ",") {
		t.Fatalf("GROUP BY mismatch:\nfast=%v\nstd =%v", fgb, sgb)
	}

	// 4. Instant COW snapshot isolation across DELETE.
	snapBefore, ok := cat.TableSnapshot("metrics")
	if !ok {
		t.Fatal("expected snapshot for metrics")
	}
	if _, ok := snapBefore.LookupInt64PK(100); !ok {
		t.Fatal("expected pk=100 in snapshot before DELETE")
	}
	res, err := fastDB.Exec("DELETE FROM metrics WHERE id = $1", int64(100))
	if err != nil {
		t.Fatalf("fast DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DELETE rows affected=%d, want 1", n)
	}
	if _, err := stdDB.Exec("DELETE FROM metrics WHERE id = $1", int64(100)); err != nil {
		t.Fatalf("std DELETE: %v", err)
	}
	// Old snapshot MUST still see pk=100.
	if _, ok := snapBefore.LookupInt64PK(100); !ok {
		t.Fatal("COW snapshot mutated by DELETE")
	}
	// New query MUST NOT see pk=100.
	var tmp int64
	if err := fastDB.QueryRow("SELECT id FROM metrics WHERE id = $1", int64(100)).Scan(&tmp); err != stdsql.ErrNoRows {
		t.Fatalf("expected ErrNoRows after DELETE, got %v", err)
	}

	// 5. Stats check: compact columnar footprint & confirm zero fallback used so far.
	if tbl := cat.lookup("metrics"); tbl == nil || tbl.fallbackSynced {
		t.Fatalf("expected metrics to stay strictly on InMemColumnarTable fast path (no fallback), got synced=%v", tbl != nil && tbl.fallbackSynced)
	}
	st, ok := cat.TableStats("metrics")
	if !ok {
		t.Fatal("expected stats")
	}
	t.Logf("InMemColumnar metrics (%d live/%d total): data=%d B (%.2f B/row), idx=%d B, total=%d B, ratio=%.2fx vs raw JSON",
		st.LiveRows, st.Rows, st.DataBytes, float64(st.DataBytes)/float64(st.Rows), st.IndexBytes, st.TotalBytes, st.CompressionRatio)

	// 6. Safe fallback for unsupported query shape (ORDER BY ... LIMIT 5).
	var fidTop, sidTop int64
	if err := fastDB.QueryRow("SELECT id FROM metrics ORDER BY val DESC LIMIT 1").Scan(&fidTop); err != nil {
		t.Fatalf("fast fallback query: %v", err)
	}
	if err := stdDB.QueryRow("SELECT id FROM metrics ORDER BY val DESC LIMIT 1").Scan(&sidTop); err != nil {
		t.Fatalf("std fallback query: %v", err)
	}
	if fidTop != sidTop {
		t.Fatalf("fallback ORDER BY DESC LIMIT 1 mismatch: fast=%d std=%d", fidTop, sidTop)
	}
}

func TestInMemColumnarSQLMultiStripeDictFallback(t *testing.T) {
	fastDB, cat, stdDB := OpenInMemColumnarDBAndStd(t)
	defer fastDB.Close()
	defer stdDB.Close()

	// Insert 1,200 rows where stripe 1 starts with a different dict order ("zzz" first).
	ddl := `CREATE TABLE logs (id INT PRIMARY KEY, tag TEXT NOT NULL, cost INT NOT NULL)`
	for _, db := range []*stdsql.DB{fastDB, stdDB} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	var sb strings.Builder
	for start := 1; start <= 1200; start += 200 {
		sb.Reset()
		sb.WriteString("INSERT INTO logs (id, tag, cost) VALUES ")
		for id := start; id < start+200; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			tag := "alpha"
			if id > 1024 {
				tag = "zzz"
				if id%2 == 0 {
					tag = "alpha"
				}
			} else if id%2 == 0 {
				tag = "zzz"
			}
			fmt.Fprintf(&sb, "(%d, '%s', %d)", id, tag, id%10)
		}
		for _, db := range []*stdsql.DB{fastDB, stdDB} {
			if _, err := db.Exec(sb.String()); err != nil {
				t.Fatal(err)
			}
		}
	}

	read := func(db *stdsql.DB) string {
		r, err := db.Query("SELECT tag, COUNT(*), SUM(cost) FROM logs GROUP BY tag ORDER BY tag")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		var out []string
		for r.Next() {
			var tag string
			var cnt, sum int64
			if err := r.Scan(&tag, &cnt, &sum); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%s:%d:%d", tag, cnt, sum))
		}
		return strings.Join(out, ",")
	}
	if f, s := read(fastDB), read(stdDB); f != s {
		t.Fatalf("multi-stripe dict mismatch: fast=%s std=%s", f, s)
	}
	if tbl := cat.lookup("logs"); tbl == nil || tbl.fallbackSynced {
		t.Fatalf("expected logs to stay zero-JSON without fallback")
	}
}

func OpenInMemColumnarDBAndStd(t *testing.T) (*stdsql.DB, *InMemColumnarCatalog, *stdsql.DB) {
	t.Helper()
	fdb, cat, err := OpenInMemColumnarDB()
	if err != nil {
		t.Fatal(err)
	}
	sdb, err := stdsql.Open("vibedb", ":memory:")
	if err != nil {
		_ = fdb.Close()
		t.Fatal(err)
	}
	return fdb, cat, sdb
}

func BenchmarkInMemColumnarSQL(b *testing.B) {
	const rows = 20_000
	fastDB, cat, stdDB := seedInMemSQLPair(b, rows)
	defer fastDB.Close()
	defer stdDB.Close()

	st, _ := cat.TableStats("metrics")
	b.Logf("Footprint (%d rows): data=%d B (%.2f B/row), idx=%d B, total=%d B, ratio=%.2fx vs raw JSON",
		st.Rows, st.DataBytes, float64(st.DataBytes)/float64(st.Rows), st.IndexBytes, st.TotalBytes, st.CompressionRatio)

	ctx := context.Background()
	fPK, err := fastDB.PrepareContext(ctx, "SELECT id, grp, val, region FROM metrics WHERE id = $1")
	if err != nil {
		b.Fatal(err)
	}
	defer fPK.Close()
	sPK, err := stdDB.PrepareContext(ctx, "SELECT id, grp, val, region FROM metrics WHERE id = $1")
	if err != nil {
		b.Fatal(err)
	}
	defer sPK.Close()

	fFS, err := fastDB.PrepareContext(ctx, "SELECT COUNT(*), SUM(val) FROM metrics WHERE grp BETWEEN $1 AND $2")
	if err != nil {
		b.Fatal(err)
	}
	defer fFS.Close()
	sFS, err := stdDB.PrepareContext(ctx, "SELECT COUNT(*), SUM(val) FROM metrics WHERE grp BETWEEN $1 AND $2")
	if err != nil {
		b.Fatal(err)
	}
	defer sFS.Close()

	fGB, err := fastDB.PrepareContext(ctx, "SELECT region, COUNT(*), SUM(val) FROM metrics GROUP BY region ORDER BY region")
	if err != nil {
		b.Fatal(err)
	}
	defer fGB.Close()
	sGB, err := stdDB.PrepareContext(ctx, "SELECT region, COUNT(*), SUM(val) FROM metrics GROUP BY region ORDER BY region")
	if err != nil {
		b.Fatal(err)
	}
	defer sGB.Close()

	runPK := func(b *testing.B, stmt *stdsql.Stmt) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := int64((i % rows) + 1)
			var oid, grp, val int64
			var reg string
			if err := stmt.QueryRowContext(ctx, id).Scan(&oid, &grp, &val, &reg); err != nil {
				b.Fatal(err)
			}
		}
	}
	runFS := func(b *testing.B, stmt *stdsql.Stmt) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var cnt, sum int64
			if err := stmt.QueryRowContext(ctx, int64(10), int64(59)).Scan(&cnt, &sum); err != nil {
				b.Fatal(err)
			}
		}
	}
	runGB := func(b *testing.B, stmt *stdsql.Stmt) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r, err := stmt.QueryContext(ctx)
			if err != nil {
				b.Fatal(err)
			}
			for r.Next() {
				var reg string
				var cnt, sum int64
				if err := r.Scan(&reg, &cnt, &sum); err != nil {
					b.Fatal(err)
				}
			}
			_ = r.Close()
		}
	}

	b.Run("PointPK/InMemColumnar", func(b *testing.B) { runPK(b, fPK) })
	b.Run("PointPK/StandardMem", func(b *testing.B) { runPK(b, sPK) })
	b.Run("FilterSum/InMemColumnar", func(b *testing.B) { runFS(b, fFS) })
	b.Run("FilterSum/StandardMem", func(b *testing.B) { runFS(b, sFS) })
	b.Run("GroupByDict/InMemColumnar", func(b *testing.B) { runGB(b, fGB) })
	b.Run("GroupByDict/StandardMem", func(b *testing.B) { runGB(b, sGB) })
}

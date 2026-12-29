package driver

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestMatViewIVMRefreshEndToEndParity(t *testing.T) {
	db, err := OpenPool(filepath.Join(t.TempDir(), "ivm_wire.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	refreshExec(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)")
	refreshExec(t, db, "INSERT INTO src VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5)")
	refreshExec(t, db, "CREATE MATERIALIZED VIEW mv_agg AS SELECT k, COUNT(*) AS cnt, SUM(v) AS total, MIN(v) AS lo, MAX(v) AS hi FROM src GROUP BY k")
	refreshExec(t, db, "CREATE MATERIALIZED VIEW mv_dist AS SELECT DISTINCT k FROM src")

	sc, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sc.Close() }()

	base := query.NewZSet(4)
	defer base.Close()
	base.Apply(query.ZRow{Key: 1, Val: 10}, 1)
	base.Apply(query.ZRow{Key: 1, Val: 20}, 1)
	base.Apply(query.ZRow{Key: 2, Val: 5}, 1)

	delta := query.NewZSet(4)
	defer delta.Close()
	delta.Apply(query.ZRow{Key: 1, Val: 20}, -1)
	delta.Apply(query.ZRow{Key: 1, Val: 30}, 1)
	delta.Apply(query.ZRow{Key: 3, Val: 7}, 1)

	var aggTracker, distTracker *MatViewIVMTracker
	if err := sc.Raw(func(raw any) error {
		c := raw.(*conn)
		var err error
		if aggTracker, err = c.RegisterMatViewIVM("mv_agg", base); err != nil {
			return err
		}
		if distTracker, err = c.RegisterMatViewIVM("mv_dist", nil); err != nil {
			return err
		}
		if err := c.QueueMatViewIVMDelta("mv_agg", delta, nil); err != nil {
			return err
		}
		return c.QueueMatViewIVMDelta("mv_dist", delta, nil)
	}); err != nil {
		t.Fatal(err)
	}

	// Mutate base table identically to delta, then run real REFRESH MATERIALIZED VIEW.
	refreshExec(t, db, "DELETE FROM src WHERE id = 2")
	refreshExec(t, db, "INSERT INTO src VALUES (4, 1, 30), (5, 3, 7)")
	refreshExec(t, db, "REFRESH MATERIALIZED VIEW mv_agg")
	refreshExec(t, db, "REFRESH MATERIALIZED VIEW mv_dist")

	if st := aggTracker.Stats(); st.DeltasApplied != 1 || st.NeedsFullRefresh {
		t.Fatalf("expected incremental refresh on mv_agg, got stats=%+v", st)
	}
	if st := distTracker.Stats(); st.DeltasApplied != 0 || st.FullRefreshes != 1 {
		t.Fatalf("expected fallback full refresh on mv_dist, got stats=%+v", st)
	}

	type aggRow struct{ k, cnt, sum, mn, mx int64 }
	readAgg := func(q string) []aggRow {
		t.Helper()
		rows, err := db.QueryContext(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var out []aggRow
		for rows.Next() {
			var r aggRow
			if err := rows.Scan(&r.k, &r.cnt, &r.sum, &r.mn, &r.mx); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}

	got := readAgg("SELECT k, cnt, total, lo, hi FROM mv_agg ORDER BY k")
	want := readAgg("SELECT k, COUNT(*), SUM(v), MIN(v), MAX(v) FROM src GROUP BY k ORDER BY k")
	if len(got) != len(want) {
		t.Fatalf("mv_agg row count mismatch: got=%+v want=%+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("mv_agg[%d] mismatch: got=%+v want=%+v", i, got[i], want[i])
		}
	}

	// Unsupported DISTINCT view still refreshes cleanly with exact parity.
	var distCnt int
	if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM mv_dist").Scan(&distCnt); err != nil {
		t.Fatal(err)
	}
	if distCnt != 3 {
		t.Fatalf("mv_dist count = %d, want 3", distCnt)
	}

	// Subsequent REFRESH without a queued delta falls back cleanly to full refresh.
	refreshExec(t, db, "INSERT INTO src VALUES (6, 4, 99)")
	refreshExec(t, db, "REFRESH MATERIALIZED VIEW mv_agg")
	if st := aggTracker.Stats(); st.FullRefreshes != 1 || !st.NeedsFullRefresh {
		t.Fatalf("expected full refresh invalidation after unqueued refresh, got stats=%+v", st)
	}
	got = readAgg("SELECT k, cnt, total, lo, hi FROM mv_agg ORDER BY k")
	want = readAgg("SELECT k, COUNT(*), SUM(v), MIN(v), MAX(v) FROM src GROUP BY k ORDER BY k")
	if len(got) != len(want) {
		t.Fatalf("after fallback mv_agg row count mismatch: got=%+v want=%+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("after fallback mv_agg[%d] mismatch: got=%+v want=%+v", i, got[i], want[i])
		}
	}
}

package driver

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibekit/pageio"
)

func TestExecDirectPGv3Int64ParityDeclineAndZeroAllocs(t *testing.T) {
	ctx := context.Background()
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	dbPath := filepath.Join(t.TempDir(), "fast_upd.db")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	exec := func(sql string) {
		t.Helper()
		p, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer p.Close()
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}
	exec(`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`)
	exec(`CREATE INDEX items_grp_idx ON items (grp)`)
	exec(`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`)
	exec(`INSERT INTO items (id, grp, val, body) VALUES (1, 10, 100, 'consensus raft'),(2, 20, 200, 'columnar simd')`)

	// Eligible: unindexed NOT NULL int column with literal delta.
	updAdd1, err := sess.Prepare(ctx, `UPDATE items SET val = val + 1 WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer updAdd1.Close()

	affected, handled, err := updAdd1.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
	if err != nil || !handled || affected != 1 {
		t.Fatalf("updAdd1: affected=%d handled=%v err=%v", affected, handled, err)
	}
	// Missing key -> handled=true, affected=0.
	affected, handled, err = updAdd1.ExecDirectPGv3Int64(ctx, [2]int64{999, 0}, 1)
	if err != nil || !handled || affected != 0 {
		t.Fatalf("updAdd1 miss: affected=%d handled=%v err=%v", affected, handled, err)
	}

	// Eligible: parameterized SET val = $1 WHERE id = $2.
	updSet, err := sess.Prepare(ctx, `UPDATE items SET val = $1 WHERE id = $2`)
	if err != nil {
		t.Fatal(err)
	}
	defer updSet.Close()
	affected, handled, err = updSet.ExecDirectPGv3Int64(ctx, [2]int64{500, 2}, 2)
	if err != nil || !handled || affected != 1 {
		t.Fatalf("updSet: affected=%d handled=%v err=%v", affected, handled, err)
	}

	// Eligible: parameterized delta SET val = val + $1 WHERE id = $2.
	updAddP, err := sess.Prepare(ctx, `UPDATE items SET val = val + $1 WHERE id = $2`)
	if err != nil {
		t.Fatal(err)
	}
	defer updAddP.Close()
	affected, handled, err = updAddP.ExecDirectPGv3Int64(ctx, [2]int64{25, 2}, 2)
	if err != nil || !handled || affected != 1 {
		t.Fatalf("updAddP: affected=%d handled=%v err=%v", affected, handled, err)
	}

	// Ineligible: indexed column grp must decline cleanly.
	updIdx, err := sess.Prepare(ctx, `UPDATE items SET grp = grp + 1 WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer updIdx.Close()
	if _, handled, err := updIdx.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1); err != nil || handled {
		t.Fatalf("indexed col must decline: handled=%v err=%v", handled, err)
	}

	// Ineligible: open explicit transaction must decline cleanly.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, handled, err := updAdd1.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1); err != nil || handled {
		t.Fatalf("in-tx must decline: handled=%v err=%v", handled, err)
	}
	_ = sess.Rollback(ctx)

	// Prove 0.00 allocs/run warm on updAdd1.
	a0, h0, uerr0 := updAdd1.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
	if uerr0 != nil || !h0 || a0 != 1 {
		t.Fatalf("pre-warm ExecDirectPGv3Int64: a=%d h=%v err=%v state=%v tx=%v depth=%d",
			a0, h0, uerr0, sess.state, sess.conn.tx != nil, sess.conn.clock.depth)
	}
	i := 0
	allocs := testing.AllocsPerRun(20, func() {
		i++
		a, h, uerr := updAdd1.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
		if uerr != nil || !h || a != 1 {
			c := sess.conn.db.tables.get("items").collection
			t.Fatalf("warm iter=%d: a=%d h=%v err=%v stats=%+v", i, a, h, uerr, c.Stats())
		}
	})
	if allocs != 0 {
		t.Fatalf("ExecDirectPGv3Int64 warm allocs = %.2f, want 0", allocs)
	}

	// Read back before close and after reopen (verify durability + exact values).
	readVal := func(s *Session, id int64) int64 {
		t.Helper()
		p, err := s.Prepare(ctx, `SELECT val FROM items WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		var cur Cursor
		if err := p.QueryInto(ctx, []any{id}, &cur); err != nil {
			t.Fatal(err)
		}
		defer cur.Close()
		if !cur.Next() {
			t.Fatalf("row %d missing", id)
		}
		v, ok := cur.Cell(0).Int64()
		if !ok {
			t.Fatalf("row %d cell not int64: %v", id, cur.Cell(0))
		}
		return v
	}
	want1 := readVal(sess, 1)
	if want1 != 123 { // 100 + 1 + 1 (pre-warm) + 1 (AllocsPerRun warmup) + 20 (AllocsPerRun)
		t.Fatalf("id=1 val=%d, want 123", want1)
	}
	if got2 := readVal(sess, 2); got2 != 525 {
		t.Fatalf("id=2 val=%d, want 525", got2)
	}
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	if got1 := readVal(sess2, 1); got1 != want1 {
		t.Fatalf("after reopen id=1 val=%d, want %d", got1, want1)
	}
	if got2 := readVal(sess2, 2); got2 != 525 {
		t.Fatalf("after reopen id=2 val=%d, want 525", got2)
	}
}

func TestExecDirectPGv3Int64Batch(t *testing.T) {
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "upd_batch.db")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	execOne := func(q string) {
		t.Helper()
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	execOne(`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`)
	execOne(`CREATE INDEX items_grp_idx ON items (grp)`)
	for i := 1; i <= 16; i++ {
		execOne(fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'row %d')`, i, i%4, i*10, i))
	}

	updAdd1, err := sess.Prepare(ctx, `UPDATE items SET val = val + 1 WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer updAdd1.Close()

	// Multi-key batch including duplicate id=1 and missing id=999.
	params := [][2]int64{
		{1, 0},
		{2, 0},
		{1, 0}, // duplicate key folded in FIFO order
		{3, 0},
		{4, 0},
		{5, 0},
		{6, 0},
		{999, 0}, // missing row
	}
	out := make([]int64, len(params))
	sess.conn.db.mu.RLock()
	col := sess.conn.db.tables.get("items").collection
	sess.conn.db.mu.RUnlock()

	before := col.Stats()
	errs := make([]error, 16)
	handled := updAdd1.ExecDirectPGv3Int64Batch(ctx, params, 1, out, errs)
	err = errors.Join(errs...)
	if err != nil || !handled {
		t.Fatalf("batch: handled=%v err=%v", handled, err)
	}
	after := col.Stats()
	if syncs := journalSyncs(after) - journalSyncs(before); syncs != 1 {
		t.Fatalf("ExecDirectPGv3Int64Batch syncs = %d, want 1", syncs)
	}
	wantAff := []int64{1, 1, 1, 1, 1, 1, 1, 0}
	for i, w := range wantAff {
		if out[i] != w {
			t.Fatalf("out[%d] = %d, want %d", i, out[i], w)
		}
	}

	// Prove 0.00 allocs/run warm for K=8.
	warmParams := [][2]int64{{1, 0}, {2, 0}, {3, 0}, {4, 0}, {5, 0}, {6, 0}, {7, 0}, {8, 0}}
	warmOut := make([]int64, len(warmParams))
	if h := updAdd1.ExecDirectPGv3Int64Batch(ctx, warmParams, 1, warmOut, errs); errs[0] != nil || !h {
		t.Fatalf("pre-warm batch: h=%v err=%v", h, errs[0])
	}
	allocs := testing.AllocsPerRun(20, func() {
		h := updAdd1.ExecDirectPGv3Int64Batch(ctx, warmParams, 1, warmOut, errs)
		werr := errs[0]
		if werr != nil || !h {
			t.Fatalf("warm batch: h=%v err=%v", h, werr)
		}
	})
	if allocs != 0 {
		t.Fatalf("ExecDirectPGv3Int64Batch(K=8) warm allocs = %.2f, want 0", allocs)
	}

	// The driver also accepts batches larger than the wire's usual 16.
	// Cross the retention cap and reuse a smaller batch after discarding it.
	for _, n := range []int{17, 256, 257, 17} {
		params := make([][2]int64, n)
		for i := range params {
			params[i][0] = 999
		}
		params[n-1][0] = 16
		affected, errs := make([]int64, n), make([]error, n)
		if !updAdd1.ExecDirectPGv3Int64Batch(ctx, params, 1, affected, errs) {
			t.Fatalf("batch of %d declined", n)
		}
		for i := range n {
			if errs[i] != nil || affected[i] != 0 && i < n-1 || affected[i] != 1 && i == n-1 {
				t.Fatalf("batch of %d row %d affected %d, err %v", n, i, affected[i], errs[i])
			}
		}
	}

	// Verify exact values before and after reopen.
	readVal := func(s *Session, id int64) int64 {
		t.Helper()
		p, err := s.Prepare(ctx, `SELECT val FROM items WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		var cur Cursor
		if err := p.QueryInto(ctx, []any{id}, &cur); err != nil {
			t.Fatal(err)
		}
		defer cur.Close()
		if !cur.Next() {
			t.Fatalf("row %d missing", id)
		}
		v, ok := cur.Cell(0).Int64()
		if !ok {
			t.Fatalf("row %d cell not int64", id)
		}
		return v
	}
	want1 := int64(10 + 2 + 1 + 1 + 20) // initial 10 + 2 (dup) + 1 (pre-warm) + 1 (AllocsPerRun warmup) + 20
	if got1 := readVal(sess, 1); got1 != want1 {
		t.Fatalf("id=1 val=%d, want %d", got1, want1)
	}
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	if got1 := readVal(sess2, 1); got1 != want1 {
		t.Fatalf("after reopen id=1 val=%d, want %d", got1, want1)
	}
}

func TestFastIntUpdateStmtPlanCacheAndFKInvalidation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "upd_plan_cache.db")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	for _, q := range []string{
		`CREATE TABLE parent (id INT PRIMARY KEY, val INT2 NOT NULL)`,
		`INSERT INTO parent (id, val) VALUES (1, 10)`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	updAdd, err := sess.Prepare(ctx, `UPDATE parent SET val = val + 1 WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer updAdd.Close()
	updSet, err := sess.Prepare(ctx, `UPDATE parent SET val = $1 WHERE id = $2`)
	if err != nil {
		t.Fatal(err)
	}
	defer updSet.Close()

	aff, ok, err := updAdd.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
	if err != nil || !ok || aff != 1 {
		t.Fatalf("first updAdd = (%d, %v, %v), want (1, true, nil)", aff, ok, err)
	}
	pl1 := updAdd.statement.fastUpd
	if pl1 == nil || !pl1.eligible {
		t.Fatalf("expected eligible cached plan on stmt, got %+v", pl1)
	}
	epoch1 := pl1.entry.epoch
	if string(pl1.entry.fieldKey) != "\"val\":" || &pl1.entry.fieldKey[0] != &pl1.key[0] {
		t.Fatal("direct field key is not stored in the statement plan")
	}
	assertZeroAllocs(t, "validate direct int update on a cold epoch", 100, func() {
		entry, ok := validateFastIntUpdateCol("parent", "VAL", pl1.entry.tbl, epoch1)
		if !ok || entry.colPath != "/val" {
			t.Fatal("failed to reuse canonical column path")
		}
	})

	// Repeated call reuses the same cached plan pointer with 0 allocs.
	allocs := testing.AllocsPerRun(10, func() {
		a, h, e := updAdd.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
		if e != nil || !h || a != 1 {
			t.Fatalf("warm updAdd = (%d, %v, %v)", a, h, e)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm updAdd allocs = %.2f, want 0", allocs)
	}
	if updAdd.statement.fastUpd != pl1 {
		t.Fatal("expected stmt.fastUpd pointer reuse across calls in same epoch")
	}

	// Batch INT2 SET overflow must still decline via rawOp check.
	out := make([]int64, 2)
	errs := make([]error, 2)
	if handled := updSet.ExecDirectPGv3Int64Batch(ctx, [][2]int64{{100, 1}, {40000, 1}}, 2, out, errs); handled {
		t.Fatal("expected INT2 SET batch overflow to decline")
	}

	// Adding a referencing FK bumps layoutEpoch and invalidates cached plan.
	if _, err := sess.Exec(ctx, `CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id))`); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := updAdd.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1); err != nil || ok {
		t.Fatalf("updAdd with referencing FK = (%v, %v), want (false, nil)", ok, err)
	}
	if updAdd.statement.fastUpd == nil || updAdd.statement.fastUpd.eligible || updAdd.statement.fastUpd.entry.epoch == epoch1 {
		t.Fatalf("expected ineligible refreshed plan after FK add, got %+v", updAdd.statement.fastUpd)
	}

	// Dropping the child table re-enables the direct plan on the next epoch.
	if _, err := sess.Exec(ctx, `DROP TABLE child`); err != nil {
		t.Fatal(err)
	}
	aff, ok, err = updAdd.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
	if err != nil || !ok || aff != 1 {
		t.Fatalf("updAdd after FK drop = (%d, %v, %v), want (1, true, nil)", aff, ok, err)
	}
	if !updAdd.statement.fastUpd.eligible {
		t.Fatal("expected eligible plan after FK drop")
	}

	// Close must clear the cached plan so closed statements retain nothing.
	st := updAdd.statement
	if err := updAdd.Close(); err != nil {
		t.Fatal(err)
	}
	if st.fastUpd != nil {
		t.Fatal("expected stmt.fastUpd cleared on Close")
	}
}

func BenchmarkExecDirectPGv3Int64(b *testing.B) {
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		b.Fatal(err)
	}
	defer func() { _ = pageio.SetDefaultWALSyncMethod(prev) }()

	ctx := context.Background()
	dbPath := filepath.Join(b.TempDir(), "upd_bench.db")
	db, err := Open(dbPath)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	for _, q := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`,
		`CREATE INDEX items_grp_idx ON items (grp)`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	for i := 1; i <= 16; i++ {
		if _, ok, err := sess.TryExecSimpleInsert(ctx, fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, 0, 'seed')`, i, i&3)); !ok || err != nil {
			b.Fatalf("seed %d: (%v, %v)", i, ok, err)
		}
	}
	upd, err := sess.Prepare(ctx, `UPDATE items SET val = val + 1 WHERE id = $1`)
	if err != nil {
		b.Fatal(err)
	}
	defer upd.Close()

	b.Run("K=1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			aff, ok, uerr := upd.ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
			if uerr != nil || !ok || aff != 1 {
				b.Fatalf("update: (%d, %v, %v)", aff, ok, uerr)
			}
		}
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	})

	b.Run("K=16", func(b *testing.B) {
		var params [16][2]int64
		for i := range params {
			params[i] = [2]int64{int64(i + 1), 0}
		}
		var out [16]int64
		var errs [16]error
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if !upd.ExecDirectPGv3Int64Batch(ctx, params[:], 1, out[:], errs[:]) || errs[0] != nil {
				b.Fatalf("batch update failed: %v", errs[0])
			}
		}
		b.ReportMetric(float64(b.N*16)/b.Elapsed().Seconds(), "rows/s")
	})
}

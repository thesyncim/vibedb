package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestWaveLAnalyzeColumnarParityAndSelective(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "wave_l_analyze.vdb")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQL := func(sql string, args ...any) {
		t.Helper()
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, args); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	execSQL(`CREATE TABLE metrics (
		id INTEGER PRIMARY KEY,
		val INTEGER,
		score DOUBLE PRECISION,
		active BOOLEAN,
		region TEXT,
		note TEXT,
		price NUMERIC(12, 2)
	) USING columnar`)

	ins, err := sess.Prepare(ctx, `INSERT INTO metrics (id, val, score, active, region, note, price) VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()

	longStr := strings.Repeat("x", 1100)
	boundaryEsc := strings.Repeat(`a`, 1020) + `"` + `b` // 1022 raw, 1025 JSON-quoted (> 1024)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 500; i++ {
		var val any = int64(i*7 - 500)
		var score any = float64(i) * 0.25
		var active any = i%3 == 0
		var region any = fmt.Sprintf("reg-%02d", i%5)
		var note any = fmt.Sprintf("line\n%03d\"q", i)
		var price any = float64(i*125) / 100.0
		if i%17 == 0 {
			val, score, active, region, note, price = nil, nil, nil, nil, nil, nil
		} else if i == 8 {
			score = math.Copysign(0, -1)
		} else if i == 11 {
			note = longStr
		} else if i == 12 {
			note = boundaryEsc
		}
		if _, err := ins.Exec(ctx, []any{int64(i), val, score, active, region, note, price}); err != nil {
			_ = sess.Rollback(ctx)
			t.Fatal(err)
		}
		if i%200 == 0 && i < 500 {
			if err := sess.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Compare direct zero-JSON analyzeColumnarSnapshot against legacy scanColumnarSnapshotDocs.
	compareStats := func(selected ...string) {
		t.Helper()
		rawDB := db.connector.db
		rawDB.mu.RLock()
		tbl, ok := rawDB.tables.find("metrics")
		if !ok {
			rawDB.mu.RUnlock()
			t.Fatal("missing table metrics")
		}
		meta := tbl.meta
		snap, err := tbl.collection.Snapshot()
		rawDB.mu.RUnlock()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()

		gotStats, gotVCS1, err := computeTableStats(ctx, meta, snap, selected...)
		if err != nil {
			t.Fatalf("computeTableStats(%v): %v", selected, err)
		}

		// Legacy reference using scanColumnarSnapshotDocs.
		refMeta := *meta
		refMeta.Columnar = false
		refStats, refVCS1, err := func() (*TableStats, []byte, error) {
			// Run legacy JSON path directly against snapshot docs.
			var cols []colStatsAccumulator
			var colIndex = make(map[string]int)
			restrict := len(selected) > 0
			addCol := func(name string, prior uint64) int {
				if idx, ok := colIndex[name]; ok {
					return idx
				}
				idx := len(cols)
				acc := colStatsAccumulator{name: name, nullCount: prior}
				acc.vcs1Spec.NullCount = prior
				cols = append(cols, acc)
				colIndex[name] = idx
				return idx
			}
			if restrict {
				for _, c := range selected {
					addCol(c, 0)
				}
			} else {
				for i := range meta.Schema.Fields {
					addCol(meta.Schema.Fields[i].Path[1:], 0)
				}
			}
			var rowCount uint64
			var seen [2]uint64
			err := scanColumnarSnapshotDocs(snap, func(doc []byte) error {
				seen[0], seen[1] = 0, 0
				scanTopLevelJSONObject(doc, func(key, rawVal []byte, kind byte) {
					idx, ok := colIndex[string(key)]
					if !ok {
						if restrict {
							return
						}
						idx = addCol(string(key), rowCount)
					}
					seen[idx>>6] |= 1 << (uint(idx) & 63)
					cols[idx].observeValue(rawVal, kind, rowCount)
				})
				for i := range cols {
					if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
						cols[i].nullCount++
						if !cols[i].vcs1Invalid {
							cols[i].vcs1Spec.AddNull()
						}
					}
				}
				rowCount++
				return nil
			})
			if err != nil {
				return nil, nil, err
			}
			stats := &TableStats{RowCount: rowCount}
			for i := range cols {
				for j := i + 1; j < len(cols); j++ {
					if cols[j].name < cols[i].name {
						cols[i], cols[j] = cols[j], cols[i]
					}
				}
			}
			var b storeio.VCS1Builder
			b.Reset(0, rowCount)
			for i := range cols {
				if !cols[i].vcs1Invalid && uint64(len(cols[i].vcs1Spec.Values)) == cols[i].nonNullCount {
					cols[i].vcs1Spec.ColID = uint32(len(b.Cols))
					b.Cols = append(b.Cols, cols[i].vcs1Spec)
				}
			}
			var enc []byte
			if len(b.Cols) > 0 {
				if rowCount > 1 && len(b.Cols) <= vcs1CorrMaxCols {
					b.Corrs = computeVCS1Correlations(b.Cols, rowCount)
				}
				enc, _ = b.AppendInto(nil)
			}
			var view storeio.VCS1StatsView
			hasV := enc != nil && storeio.OpenVCS1Into(enc, &view) == nil
			stats.Columns = make([]ColumnStats, len(cols))
			for i := range cols {
				acc := &cols[i]
				var ndv uint64
				if hasV && i < view.ColCount {
					ndv = view.ColumnAt(i).NDV
				} else if !acc.vcs1Invalid {
					ndv = clampHLL(acc.vcs1Spec.HLL.Estimate(), acc.nonNullCount)
				} else {
					ndv = clampHLL(acc.hll.Estimate(), acc.nonNullCount)
				}
				cs := ColumnStats{
					Name:             acc.name,
					NullCount:        acc.nullCount,
					NonNullCount:     acc.nonNullCount,
					DistinctEstimate: ndv,
				}
				if acc.hasMinMax {
					cs.MinJSON = acc.minVal.jsonString()
					cs.MaxJSON = acc.maxVal.jsonString()
				}
				stats.Columns[i] = cs
			}
			return stats, enc, nil
		}()
		_ = refMeta
		if err != nil {
			t.Fatal(err)
		}
		if gotStats.RowCount != refStats.RowCount {
			t.Fatalf("RowCount got=%d ref=%d", gotStats.RowCount, refStats.RowCount)
		}
		if len(gotStats.Columns) != len(refStats.Columns) {
			t.Fatalf("Columns len got=%d ref=%d", len(gotStats.Columns), len(refStats.Columns))
		}
		for i := range gotStats.Columns {
			g, r := gotStats.Columns[i], refStats.Columns[i]
			if g.Name != r.Name || g.NullCount != r.NullCount || g.NonNullCount != r.NonNullCount ||
				g.MinJSON != r.MinJSON || g.MaxJSON != r.MaxJSON || g.DistinctEstimate != r.DistinctEstimate {
				t.Fatalf("selected=%v col %s mismatch:\n  got=%+v\n  ref=%+v", selected, g.Name, g, r)
			}
		}
		if len(gotVCS1) == 0 && len(refVCS1) == 0 {
			return
		}
		var gv, rv storeio.VCS1StatsView
		if err := storeio.OpenVCS1Into(gotVCS1, &gv); err != nil {
			t.Fatalf("OpenVCS1Into got: %v", err)
		}
		if err := storeio.OpenVCS1Into(refVCS1, &rv); err != nil {
			t.Fatalf("OpenVCS1Into ref: %v", err)
		}
		if gv.ColCount != rv.ColCount || gv.CorrCount != rv.CorrCount {
			t.Fatalf("VCS1 header mismatch: got=(cols=%d corrs=%d) ref=(cols=%d corrs=%d)",
				gv.ColCount, gv.CorrCount, rv.ColCount, rv.CorrCount)
		}
		for i := range gv.ColCount {
			gc, rc := gv.ColumnAt(i), rv.ColumnAt(i)
			if gc.NDV != rc.NDV || gc.NullCount != rc.NullCount || gc.NonNullCount != rc.NonNullCount ||
				gc.Kind != rc.Kind || gc.AvgWidth != rc.AvgWidth {
				t.Fatalf("VCS1 col %d mismatch:\n  got=%+v\n  ref=%+v", i, gc, rc)
			}
		}
	}

	compareStats()
	compareStats("region", "val")
	compareStats("price", "note")
	// Verify SQL ANALYZE command end-to-end.
	execSQL(`ANALYZE metrics (id, region, score)`)
	execSQL(`ANALYZE metrics`)

	// Verify NaN/+Inf/-Inf parity via PutColumnarBatches (counted as NULL).
	t.Run("NonFiniteFloat64NullParity", func(t *testing.T) {
		execSQL(`CREATE TABLE nf (id INTEGER PRIMARY KEY, x DOUBLE PRECISION) USING columnar`)
		execSQL(`INSERT INTO nf (id, x) VALUES (1, 1.5)`)
		rawDB := db.connector.db
		rawDB.mu.RLock()
		tbl, _ := rawDB.tables.find("nf")
		meta := tbl.meta
		col := tbl.collection
		specs := tbl.columnarCols
		rawDB.mu.RUnlock()

		batch := &columnbatch.Batch{}
		batch.Cols = make([]columnbatch.Column, len(specs))
		for i := range specs {
			batch.Cols[i].Init(specs[i])
		}
		vals := []float64{math.NaN(), math.Inf(1), math.Inf(-1), -2.5, 4.0}
		keys := make([][]byte, len(vals))
		for i, v := range vals {
			var k [16]byte
			keys[i] = bytes.Clone(encodeBenchInt64Key(k[:0], int64(i+2)))
			batch.Cols[0].AppendInt64(int64(i + 2))
			batch.Cols[1].AppendFloat64(v)
			batch.Rows++
		}
		if err := col.PutColumnarBatches(keys, []*columnbatch.Batch{batch}); err != nil {
			t.Fatal(err)
		}
		snap, err := col.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		stats, _, err := computeTableStats(ctx, meta, snap)
		if err != nil {
			t.Fatal(err)
		}
		var xCol ColumnStats
		for _, c := range stats.Columns {
			if c.Name == "x" {
				xCol = c
			}
		}
		if xCol.NullCount != 3 || xCol.NonNullCount != 3 || xCol.MinJSON != "-2.5" || xCol.MaxJSON != "4" {
			t.Fatalf("NaN/Inf parity mismatch: %+v", xCol)
		}
	})
}

func TestWaveLColumnarFKActionsAndComposite(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "wave_l_fk.vdb")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQL := func(sql string, args ...any) {
		t.Helper()
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, args); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}
	execExpectErr := func(sql string, args ...any) {
		t.Helper()
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, args); err == nil {
			t.Fatalf("expected error for %q", sql)
		}
	}

	execSQL(`CREATE TABLE parents (
		id INTEGER PRIMARY KEY,
		tenant TEXT NOT NULL,
		code TEXT NOT NULL,
		UNIQUE (tenant, code)
	) USING columnar`)
	execSQL(`CREATE TABLE children_restrict (
		id INTEGER PRIMARY KEY,
		tenant TEXT NOT NULL,
		code TEXT NOT NULL,
		payload TEXT NOT NULL,
		FOREIGN KEY (tenant, code) REFERENCES parents (tenant, code) ON DELETE RESTRICT
	) USING columnar`)
	execSQL(`CREATE TABLE children_cascade (
		id INTEGER PRIMARY KEY,
		tenant TEXT,
		code TEXT,
		payload TEXT NOT NULL,
		FOREIGN KEY (tenant, code) REFERENCES parents (tenant, code) ON DELETE CASCADE ON UPDATE CASCADE
	) USING columnar`)

	execSQL(`INSERT INTO parents (id, tenant, code) VALUES (1, 'acme', 'A1'), (2, 'acme', 'B2'), (3, 'beta', 'C3')`)
	execSQL(`INSERT INTO children_restrict (id, tenant, code, payload) VALUES (10, 'acme', 'A1', 'keep')`)
	execSQL(`INSERT INTO children_cascade (id, tenant, code, payload) VALUES (20, 'acme', 'B2', 'move'), (21, 'beta', 'C3', 'gone')`)

	// Impossible child FK insert fails.
	execExpectErr(`INSERT INTO children_restrict (id, tenant, code, payload) VALUES (99, 'missing', 'Z9', 'nope')`)
	// RESTRICT blocks deleting parent 1.
	execExpectErr(`DELETE FROM parents WHERE id = 1`)
	// CASCADE deletes child 21 when deleting parent 3.
	execSQL(`DELETE FROM parents WHERE id = 3`)
	// CASCADE updates child 20 when updating parent 2.
	execSQL(`UPDATE parents SET code = 'B2-NEW' WHERE id = 2`)

	// Verify child 20 updated and child 21 deleted.
	q, err := sess.Prepare(ctx, `SELECT code FROM children_cascade WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	rows, err := q.Query(ctx, []any{int64(20)})
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		rows.Close()
		t.Fatal("expected child 20")
	}
	gotCode, _ := rows.Cell(0).Text()
	rows.Close()
	if gotCode != "B2-NEW" {
		t.Fatalf("child 20 code=%q, want B2-NEW", gotCode)
	}

	rows, err = q.Query(ctx, []any{int64(21)})
	if err != nil {
		t.Fatal(err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("expected child 21 deleted")
	}
	rows.Close()

	// Shadowed delete in TX allows parent delete.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	execSQL(`DELETE FROM children_restrict WHERE id = 10`)
	execSQL(`DELETE FROM parents WHERE id = 1`)
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("commit after deleting child then parent: %v", err)
	}
}

func TestWaveLWidePointTxPointAndMultiIn(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "wave_l_point.vdb")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	var colsDef []string
	var colNames []string
	var placeholders []string
	colsDef = append(colsDef, "id INTEGER PRIMARY KEY")
	colNames = append(colNames, "id")
	placeholders = append(placeholders, "?")
	for i := 1; i < 32; i++ {
		name := fmt.Sprintf("c%d", i)
		colsDef = append(colsDef, name+" INTEGER")
		colNames = append(colNames, name)
		placeholders = append(placeholders, "?")
	}
	createSQL := fmt.Sprintf("CREATE TABLE wide32 (%s) USING columnar", strings.Join(colsDef, ", "))
	stCreate, err := sess.Prepare(ctx, createSQL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stCreate.Exec(ctx, nil); err != nil {
		t.Fatal(err)
	}
	stCreate.Close()

	insSQL := fmt.Sprintf("INSERT INTO wide32 (%s) VALUES (%s)", strings.Join(colNames, ", "), strings.Join(placeholders, ", "))
	ins, err := sess.Prepare(ctx, insSQL)
	if err != nil {
		t.Fatal(err)
	}
	for row := int64(1); row <= 20; row++ {
		args := make([]any, 32)
		args[0] = row
		for i := 1; i < 32; i++ {
			args[i] = row*100 + int64(i)
		}
		if _, err := ins.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
	}
	ins.Close()

	// 1. Wide 32-column DirectPoint lookup + 0 warm allocs/op.
	sel32SQL := fmt.Sprintf("SELECT %s FROM wide32 WHERE id = ?", strings.Join(colNames, ", "))
	sel32, err := sess.Prepare(ctx, sel32SQL)
	if err != nil {
		t.Fatal(err)
	}
	defer sel32.Close()

	if !sel32.statement.query.IsDirectPoint() {
		t.Fatalf("expected 32-col query to compile DirectPoint")
	}
	checkRow := func(id int64, offset int64) {
		t.Helper()
		r, err := sel32.Query(ctx, []any{id})
		if err != nil {
			t.Fatal(err)
		}
		if !r.Next() {
			r.Close()
			t.Fatalf("missing row %d", id)
		}
		gotID, ok := r.Cell(0).Int64()
		if !ok || gotID != id {
			r.Close()
			t.Fatalf("id got=%d ok=%v want=%d", gotID, ok, id)
		}
		for i := 1; i < 32; i++ {
			v, ok := r.Cell(i).Int64()
			want := id*100 + int64(i) + offset
			if !ok || v != want {
				r.Close()
				t.Fatalf("col %d got=%d ok=%v want=%d", i, v, ok, want)
			}
		}
		r.Close()
	}
	checkRow(7, 0)
	checkRow(19, 0)

	// 2. Transactional columnar point lookups (clean hit, miss, shadowed UPDATE, shadowed DELETE).
	for _, iso := range []IsolationLevel{IsolationReadCommitted, IsolationSerializable} {
		if err := sess.Begin(ctx, TxOptions{Isolation: iso}); err != nil {
			t.Fatal(err)
		}
		checkRow(5, 0)
		// Miss inside TX.
		r, err := sel32.Query(ctx, []any{int64(999)})
		if err != nil {
			t.Fatal(err)
		}
		if r.Next() {
			r.Close()
			t.Fatal("expected empty miss in TX")
		}
		r.Close()
		// Shadowed UPDATE.
		up, err := sess.Prepare(ctx, `UPDATE wide32 SET c31 = ? WHERE id = ?`)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := up.Exec(ctx, []any{int64(7777), int64(5)}); err != nil {
			t.Fatal(err)
		}
		up.Close()
		r, err = sel32.Query(ctx, []any{int64(5)})
		if err != nil {
			t.Fatal(err)
		}
		if !r.Next() {
			r.Close()
			t.Fatal("shadowed TX update missing row 5")
		}
		got31, ok31 := r.Cell(31).Int64()
		r.Close()
		if !ok31 || got31 != 7777 {
			t.Fatalf("shadowed TX update mismatch: c31=%d ok=%v", got31, ok31)
		}
		// Shadowed DELETE.
		del, err := sess.Prepare(ctx, `DELETE FROM wide32 WHERE id = ?`)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := del.Exec(ctx, []any{int64(6)}); err != nil {
			t.Fatal(err)
		}
		del.Close()
		r, err = sel32.Query(ctx, []any{int64(6)})
		if err != nil {
			t.Fatal(err)
		}
		if r.Next() {
			r.Close()
			t.Fatal("expected shadowed TX delete to hide row 6")
		}
		r.Close()
		if err := sess.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// 3. Multi-key IN columnar lookup (unsorted, duplicates, misses, NULL).
	inStmt, err := sess.Prepare(ctx, `SELECT id, c5, c31 FROM wide32 WHERE id IN (?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer inStmt.Close()
	r, err := inStmt.Query(ctx, []any{int64(12), int64(3), int64(12), int64(999), nil})
	if err != nil {
		t.Fatal(err)
	}
	var gotIDs []int64
	for r.Next() {
		id, _ := r.Cell(0).Int64()
		c5, _ := r.Cell(1).Int64()
		c31, _ := r.Cell(2).Int64()
		if c5 != id*100+5 || c31 != id*100+31 {
			r.Close()
			t.Fatalf("IN row %d mismatch: c5=%d c31=%d", id, c5, c31)
		}
		gotIDs = append(gotIDs, id)
	}
	r.Close()
	if len(gotIDs) != 2 || gotIDs[0] != 3 || gotIDs[1] != 12 {
		t.Fatalf("IN gotIDs=%v, want [3 12]", gotIDs)
	}

	// 4. Warm zero-alloc checks for 32-col DirectPoint and clean TX point hit/miss.
	var cur Cursor
	hitArgs := []any{int64(7)}
	missArgs := []any{int64(999)}
	if allocs := alloctest.PerRun(100, func() {
		if err := sel32.QueryInto(ctx, hitArgs, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("missing row 7")
		}
		_ = cur.Close()
	}); allocs != 0 {
		t.Fatalf("32-col columnar QueryInto allocated %.2f allocs/run", allocs)
	}
	if err := sess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
		t.Fatal(err)
	}
	if allocs := alloctest.PerRun(100, func() {
		if err := sel32.QueryInto(ctx, hitArgs, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("missing TX row 7")
		}
		_ = cur.Close()
	}); allocs != 0 {
		_ = sess.Rollback(ctx)
		t.Fatalf("TX columnar point hit QueryInto allocated %.2f allocs/run", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		if err := sel32.QueryInto(ctx, missArgs, &cur); err != nil {
			t.Fatal(err)
		}
		if cur.Next() {
			t.Fatal("unexpected TX miss row")
		}
		_ = cur.Close()
	}); allocs != 0 {
		_ = sess.Rollback(ctx)
		t.Fatalf("TX columnar point miss QueryInto allocated %.2f allocs/run", allocs)
	}
	if err := sess.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWaveLUnquoteJSONStringBytesParityAndZeroAlloc(t *testing.T) {
	validCases := []string{
		`""`,
		`"hello world"`,
		`"a\"b\\c\/d\be\ff\ng\rh\ti"`,
		`"\u0041\u00e9"`,
		`"\uD83D\uDE00"`,
	}
	var buf [128]byte
	for _, raw := range validCases {
		var want string
		if err := json.Unmarshal([]byte(raw), &want); err != nil {
			t.Fatalf("stdlib failed on %s: %v", raw, err)
		}
		got, ok, err := unquoteJSONStringBytes([]byte(raw), buf[:0])
		if err != nil || !ok || string(got) != want {
			t.Fatalf("unquoteJSONStringBytes(%s) = (%q, %v, %v), want %q", raw, got, ok, err, want)
		}
	}
	invalidCases := []string{
		`"unterminated`,
		`"\x"`,
		`"\u123"`,
		`"\u123g"`,
		"\"bad\nctrl\"",
		`"trail\"`,
	}
	for _, raw := range invalidCases {
		if _, _, err := unquoteJSONStringBytes([]byte(raw), buf[:0]); err == nil {
			t.Fatalf("expected error for malformed JSON string %q", raw)
		}
	}
	raw := []byte(`"line1\nline2\t\"ok\"\u0041"`)
	if allocs := alloctest.PerRun(100, func() {
		out, ok, err := unquoteJSONStringBytes(raw, buf[:0])
		if err != nil || !ok || len(out) == 0 {
			t.Fatalf("unexpected error: ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("unquoteJSONStringBytes allocated %.2f allocs/run", allocs)
	}
}

func BenchmarkAnalyzeColumnarZeroJSON(b *testing.B) {
	ctx := context.Background()
	path := filepath.Join(b.TempDir(), "bench_analyze.vdb")
	db, err := Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()

	const nCols = 32
	const nRows = 10000
	defs := make([]string, nCols)
	names := make([]string, nCols)
	defs[0] = "id INTEGER PRIMARY KEY"
	names[0] = "id"
	for i := 1; i < nCols; i++ {
		names[i] = fmt.Sprintf("c%d", i)
		switch i % 4 {
		case 0:
			defs[i] = names[i] + " TEXT"
		case 1:
			defs[i] = names[i] + " INTEGER"
		case 2:
			defs[i] = names[i] + " DOUBLE PRECISION"
		case 3:
			defs[i] = names[i] + " BOOLEAN"
		}
	}
	st, err := sess.Prepare(ctx, fmt.Sprintf("CREATE TABLE bench_col (%s) USING columnar", strings.Join(defs, ", ")))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	st.Close()

	// Seed 1 row via SQL so durable table collection is initialized.
	seedPlaceholders := strings.TrimSuffix(strings.Repeat("?,", nCols), ",")
	seedStmt, err := sess.Prepare(ctx, fmt.Sprintf("INSERT INTO bench_col (%s) VALUES (%s)", strings.Join(names, ", "), seedPlaceholders))
	if err != nil {
		b.Fatal(err)
	}
	seedArgs := make([]any, nCols)
	seedArgs[0] = int64(1)
	for i := 1; i < nCols; i++ {
		switch i % 4 {
		case 0:
			seedArgs[i] = "region-00"
		case 1:
			seedArgs[i] = int64(7)
		case 2:
			seedArgs[i] = float64(0)
		case 3:
			seedArgs[i] = true
		}
	}
	if _, err := seedStmt.Exec(ctx, seedArgs); err != nil {
		b.Fatal(err)
	}
	seedStmt.Close()

	// Bulk load via durable columnar batch for fast setup.
	rawDB := db.connector.db
	rawDB.mu.RLock()
	tbl, _ := rawDB.tables.find("bench_col")
	meta := tbl.meta
	col := tbl.collection
	specs := tbl.columnarCols
	rawDB.mu.RUnlock()

	const chunkRows = columnbatch.MaxBatchRows
	var batches []*columnbatch.Batch
	var keys [][]byte
	for start := 0; start < nRows; start += chunkRows {
		end := min(start+chunkRows, nRows)
		batch := &columnbatch.Batch{}
		batch.Cols = make([]columnbatch.Column, nCols)
		for i := range nCols {
			batch.Cols[i].Init(specs[i])
		}
		for r := start; r < end; r++ {
			var k [16]byte
			keys = append(keys, bytes.Clone(encodeBenchInt64Key(k[:0], int64(r+1))))
			batch.Cols[0].AppendInt64(int64(r + 1))
			for i := 1; i < nCols; i++ {
				switch i % 4 {
				case 0:
					batch.Cols[i].AppendString(fmt.Sprintf("region-%02d", r%8))
				case 1:
					batch.Cols[i].AppendInt64(int64(r*i + 7))
				case 2:
					batch.Cols[i].AppendFloat64(float64(r) * 0.125)
				case 3:
					batch.Cols[i].AppendBool(r%2 == 0)
				}
			}
			batch.Rows++
		}
		batches = append(batches, batch)
	}
	if err := col.PutColumnarBatches(keys, batches); err != nil {
		b.Fatal(err)
	}
	snap, err := col.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	b.Run("ZeroJSON_All32Cols", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, err := computeTableStats(ctx, meta, snap); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ZeroJSON_2Cols", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, err := computeTableStats(ctx, meta, snap, "c1", "c4"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("LegacyJSON_All32Cols", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var rows uint64
			if err := scanColumnarSnapshotDocs(snap, func(doc []byte) error {
				scanTopLevelJSONObject(doc, func(k, v []byte, kind byte) {
					_ = kind
				})
				rows++
				return nil
			}); err != nil || rows != nRows {
				b.Fatalf("err=%v rows=%d", err, rows)
			}
		}
	})
}

func encodeBenchInt64Key(dst []byte, v int64) []byte {
	out, _, _ := encodeDirectPointScalarKey(dst, v, 64)
	return out
}

func BenchmarkFKColumnarChildRestrict(b *testing.B) {
	ctx := context.Background()
	path := filepath.Join(b.TempDir(), "bench_fk.vdb")
	db, err := Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()

	execSQL := func(sql string) {
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := st.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		st.Close()
	}
	execSQL(`CREATE TABLE p (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE) USING columnar`)
	execSQL(`CREATE TABLE c (id INTEGER PRIMARY KEY, code TEXT NOT NULL, pad1 TEXT, pad2 TEXT, pad3 TEXT, pad4 TEXT, pad5 TEXT, pad6 TEXT, FOREIGN KEY (code) REFERENCES p(code) ON DELETE RESTRICT) USING columnar`)
	execSQL(`INSERT INTO p (id, code) VALUES (1, 'hot'), (2, 'miss')`)
	execSQL(`INSERT INTO c (id, code, pad1, pad2, pad3, pad4, pad5, pad6) VALUES (1, 'hot', 'p', 'p', 'p', 'p', 'p', 'p')`)

	rawDB := db.connector.db
	rawDB.mu.RLock()
	ct, _ := rawDB.tables.find("c")
	col := ct.collection
	specs := ct.columnarCols
	rawDB.mu.RUnlock()

	const nRows = 10000
	const chunkRows = columnbatch.MaxBatchRows
	var batches []*columnbatch.Batch
	var keys [][]byte
	pad := strings.Repeat("p", 32)
	for start := 0; start < nRows; start += chunkRows {
		end := min(start+chunkRows, nRows)
		batch := &columnbatch.Batch{}
		batch.Cols = make([]columnbatch.Column, len(specs))
		for i := range specs {
			batch.Cols[i].Init(specs[i])
		}
		for r := start; r < end; r++ {
			var k [16]byte
			keys = append(keys, bytes.Clone(encodeBenchInt64Key(k[:0], int64(r+1))))
			batch.Cols[0].AppendInt64(int64(r + 1))
			batch.Cols[1].AppendString("hot")
			for i := 2; i < len(specs); i++ {
				batch.Cols[i].AppendString(pad)
			}
			batch.Rows++
		}
		batches = append(batches, batch)
	}
	if err := col.PutColumnarBatches(keys, batches); err != nil {
		b.Fatal(err)
	}
	snap, err := col.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	rawMiss := [][]byte{[]byte(`"miss"`)}
	rawHit := [][]byte{[]byte(`"hot"`)}
	b.Run("ProjectedDictSkip_Miss", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			found, handled, err := columnarTupleExistsInSnapshot(ctx, ct, snap, []string{"/code"}, nil, rawMiss, nil)
			if err != nil || !handled || found {
				b.Fatalf("found=%v handled=%v err=%v", found, handled, err)
			}
		}
	})
	b.Run("ProjectedZeroJSON_Hit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			found, handled, err := columnarTupleExistsInSnapshot(ctx, ct, snap, []string{"/code"}, nil, rawHit, nil)
			if err != nil || !handled || !found {
				b.Fatalf("found=%v handled=%v err=%v", found, handled, err)
			}
		}
	})
	_ = durable.ErrClosed
	_ = query.ExplainEngineDirectPoint
}

func BenchmarkWaveLPointAndMultiIn(b *testing.B) {
	ctx := context.Background()
	path := filepath.Join(b.TempDir(), "bench_point_in.vdb")
	db, err := Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()

	const nCols = 32
	const nRows = 10000
	defs := make([]string, nCols)
	names := make([]string, nCols)
	defs[0] = "id INTEGER PRIMARY KEY"
	names[0] = "id"
	for i := 1; i < nCols; i++ {
		names[i] = fmt.Sprintf("c%d", i)
		defs[i] = names[i] + " INTEGER"
	}
	st, err := sess.Prepare(ctx, fmt.Sprintf("CREATE TABLE wide_b (%s) USING columnar", strings.Join(defs, ", ")))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	st.Close()

	seedArgs := make([]any, nCols)
	seedArgs[0] = int64(1)
	for i := 1; i < nCols; i++ {
		seedArgs[i] = int64(i)
	}
	seedSt, err := sess.Prepare(ctx, fmt.Sprintf("INSERT INTO wide_b (%s) VALUES (%s)", strings.Join(names, ", "), strings.TrimSuffix(strings.Repeat("?,", nCols), ",")))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := seedSt.Exec(ctx, seedArgs); err != nil {
		b.Fatal(err)
	}
	seedSt.Close()

	rawDB := db.connector.db
	rawDB.mu.RLock()
	tbl, _ := rawDB.tables.find("wide_b")
	col := tbl.collection
	specs := tbl.columnarCols
	rawDB.mu.RUnlock()

	const chunkRows = columnbatch.MaxBatchRows
	var batches []*columnbatch.Batch
	var keys [][]byte
	for start := 0; start < nRows; start += chunkRows {
		end := min(start+chunkRows, nRows)
		batch := &columnbatch.Batch{}
		batch.Cols = make([]columnbatch.Column, nCols)
		for i := range nCols {
			batch.Cols[i].Init(specs[i])
		}
		for r := start; r < end; r++ {
			var k [16]byte
			keys = append(keys, bytes.Clone(encodeBenchInt64Key(k[:0], int64(r+1))))
			batch.Cols[0].AppendInt64(int64(r + 1))
			for i := 1; i < nCols; i++ {
				batch.Cols[i].AppendInt64(int64(r*100 + i))
			}
			batch.Rows++
		}
		batches = append(batches, batch)
	}
	if err := col.PutColumnarBatches(keys, batches); err != nil {
		b.Fatal(err)
	}

	sel32, err := sess.Prepare(ctx, fmt.Sprintf("SELECT %s FROM wide_b WHERE id = ?", strings.Join(names, ", ")))
	if err != nil {
		b.Fatal(err)
	}
	defer sel32.Close()

	inSt, err := sess.Prepare(ctx, "SELECT id, c5, c15, c31 FROM wide_b WHERE id IN (?, ?, ?, ?)")
	if err != nil {
		b.Fatal(err)
	}
	defer inSt.Close()

	var cur Cursor
	ptArgs := []any{int64(5432)}
	inArgs := []any{int64(9001), int64(1234), int64(5432), int64(42)}

	b.Run("Wide32Col_Point", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := sel32.QueryInto(ctx, ptArgs, &cur); err != nil {
				b.Fatal(err)
			}
			_ = cur.Close()
		}
	})
	b.Run("Wide32Col_TxPoint", func(b *testing.B) {
		if err := sess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
			b.Fatal(err)
		}
		defer func() { _ = sess.Rollback(ctx) }()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := sel32.QueryInto(ctx, ptArgs, &cur); err != nil {
				b.Fatal(err)
			}
			_ = cur.Close()
		}
	})
	b.Run("MultiIn4Keys_ZeroJSON", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := inSt.QueryInto(ctx, inArgs, &cur); err != nil {
				b.Fatal(err)
			}
			_ = cur.Close()
		}
	})
}

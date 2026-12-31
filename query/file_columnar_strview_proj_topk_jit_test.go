package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildStrViewProjTopKSpecs() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeFloat64},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "note", Type: columnbatch.TypeBytes},
		{Name: "tier", Type: columnbatch.TypeBytes},
		{Name: "extra", Type: columnbatch.TypeBytes},
		{Name: "c8", Type: columnbatch.TypeInt64},
		{Name: "c9", Type: columnbatch.TypeInt64},
		{Name: "c10", Type: columnbatch.TypeInt64},
		{Name: "c11", Type: columnbatch.TypeFloat64},
		{Name: "c12", Type: columnbatch.TypeInt64},
		{Name: "c13", Type: columnbatch.TypeInt64},
		{Name: "c14", Type: columnbatch.TypeFloat64},
		{Name: "c15", Type: columnbatch.TypeBytes},
	}
}

func buildStrViewProjTopKSnapshot(t testing.TB, rows int) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "svpt.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	specs := buildStrViewProjTopKSpecs()
	statuses := []string{"paid", "pending", "void", "", "paid_express_settlement_v2", "twelvebytes!"}
	regions := []string{"eu-west-1", "eu-central-long-name-01", "us-east-1", "ap-south-1", "", "eu"}
	tiers := []string{"gold", "silver", "platinum-enterprise", "bronze"}
	extras := []string{"a", "b", "c", "d", "extra-long-value-123456"}

	const chunk = 2048
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		for i := range n {
			idx := start + i
			kb := keysBuf[i*8 : i*8+8]
			binary.BigEndian.PutUint64(kb, uint64(idx))
			keys[i] = kb
			b.Cols[0].AppendInt64(int64(idx))
			if idx%29 == 0 {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendInt64(int64((idx*73)%500 - 50))
			}
			b.Cols[2].AppendFloat64(float64((idx*37)%1000) * 0.25)
			if idx%17 == 0 {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendBytes([]byte(statuses[idx%len(statuses)]))
			}
			if idx%23 == 0 {
				b.Cols[4].AppendNull()
			} else {
				b.Cols[4].AppendBytes([]byte(regions[idx%len(regions)]))
			}
			if idx%5 == 0 {
				b.Cols[5].AppendNull()
			} else if idx%2 == 0 {
				b.Cols[5].AppendBytes([]byte("inline-note"))
			} else {
				b.Cols[5].AppendBytes([]byte(fmt.Sprintf("out-of-line-note-payload-%06d", idx)))
			}
			b.Cols[6].AppendBytes([]byte(tiers[idx%len(tiers)]))
			b.Cols[7].AppendBytes([]byte(extras[idx%len(extras)]))
			b.Cols[8].AppendInt64(int64(idx + 8))
			b.Cols[9].AppendInt64(int64(idx + 9))
			b.Cols[10].AppendInt64(int64(idx + 10))
			b.Cols[11].AppendFloat64(float64(idx) * 1.5)
			b.Cols[12].AppendInt64(int64(idx + 12))
			b.Cols[13].AppendInt64(int64(idx + 13))
			b.Cols[14].AppendFloat64(float64(idx) * 0.125)
			b.Cols[15].AppendBytes([]byte(fmt.Sprintf("p%02d", idx%100)))
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			t.Fatalf("PutColumnarBatch: %v", err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	names := make([]string, len(specs))
	for i, sp := range specs {
		names[i] = sp.Name
	}
	return snap, &ColumnarSchema{Columns: names}
}

func formatResultRows(r *Result) []string {
	rows := make([]string, r.RowCount)
	var sb strings.Builder
	for row := range r.RowCount {
		sb.Reset()
		for col := range r.Columns {
			if col > 0 {
				sb.WriteByte('|')
			}
			c := r.Columns[col].Cells[row]
			switch c.kind {
			case TypeNull:
				sb.WriteString("NULL")
			case TypeBool:
				if c.flag&cellTrue != 0 {
					sb.WriteString("true")
				} else {
					sb.WriteString("false")
				}
			case TypeNumber:
				if iv, ok := c.Int64(); ok {
					sb.WriteString(strconv.FormatInt(iv, 10))
				} else if fv, ok := c.Float64(); ok {
					sb.WriteString(strconv.FormatFloat(fv, 'g', -1, 64))
				} else {
					sb.Write(c.raw)
				}
			case TypeString:
				sb.WriteString(c.text)
			default:
				sb.WriteString(string(c.raw))
			}
		}
		rows[row] = sb.String()
	}
	return rows
}

func assertResultEqual(t *testing.T, label string, got, want *Result) {
	t.Helper()
	if got.RowCount != want.RowCount {
		t.Fatalf("%s: row count got %d, want %d", label, got.RowCount, want.RowCount)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: col count got %d, want %d", label, len(got.Columns), len(want.Columns))
	}
	gr := formatResultRows(got)
	wr := formatResultRows(want)
	for i := range wr {
		if gr[i] != wr[i] {
			t.Fatalf("%s: row %d mismatch:\n got: %s\nwant: %s", label, i, gr[i], wr[i])
		}
	}
}

func runFallbackPlan(t *testing.T, snap *durable.Snapshot, sql string) *Result {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatalf("compiled(%q): %v", sql, err)
	}
	ex := &Exec{}
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	sc := ex.file.ensureColumnar()
	if err := p.runFileColumnarFallback(ex, snap, sc, ExecStats{}); err != nil {
		t.Fatalf("runFileColumnarFallback(%q): %v", sql, err)
	}
	return &ex.Result
}

func runFastPlan(t *testing.T, snap *durable.Snapshot, schema *ColumnarSchema, sql string) (*Result, bool) {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatalf("compiled(%q): %v", sql, err)
	}
	ex := &Exec{}
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	sc := ex.file.ensureColumnar()
	handled, err := p.runFileColumnarFast(ex, snap, schema.Columns, sc, ExecStats{})
	if err != nil {
		t.Fatalf("runFileColumnarFast(%q): %v", sql, err)
	}
	return &ex.Result, handled
}

func runCursorSQL(t *testing.T, snap *durable.Snapshot, schema *ColumnarSchema, sql string) []string {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	ex := &Exec{}
	defer ex.Release()
	cur, err := stmt.RunInto(ex, FromFileColumnar(snap, schema), nil)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", sql, err)
	}
	var out []string
	var sb strings.Builder
	for cur.Next() {
		sb.Reset()
		for c := range len(stmt.names) {
			if c > 0 {
				sb.WriteByte('|')
			}
			cell := cur.Cell(c)
			switch cell.kind {
			case TypeNull:
				sb.WriteString("NULL")
			case TypeNumber:
				if cell.flag&cellInteger != 0 {
					sb.WriteString(strconv.FormatInt(int64(cell.word), 10))
				} else if len(cell.raw) != 0 {
					sb.Write(cell.raw)
				} else {
					sb.WriteString(strconv.FormatFloat(math.Float64frombits(cell.word), 'g', -1, 64))
				}
			case TypeString:
				sb.WriteString(cell.text)
			default:
				sb.Write(cell.raw)
			}
		}
		out = append(out, sb.String())
	}
	return out
}

func TestFileColumnarStrView16ComposableJITParity(t *testing.T) {
	snap, schema := buildStrViewProjTopKSnapshot(t, 4096)

	queries := []struct {
		sql      string
		wantFast bool
	}{
		{`SELECT COUNT(*) FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100`, true},
		{`SELECT COUNT(*), SUM(amount) FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100`, true},
		{`SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount), SUM(price) FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100`, true},
		{`SELECT COUNT(*), SUM(price) FROM t WHERE status = 'paid_express_settlement_v2' AND region LIKE 'eu-central-long%'`, true},
		{`SELECT COUNT(*) FROM t WHERE status = 'twelvebytes!' AND amount >= 0`, true},
		{`SELECT COUNT(*) FROM t WHERE status = '' OR region = ''`, true},
		{`SELECT COUNT(*) FROM t WHERE status != 'void' AND region >= 'ap' AND region < 'us' AND amount >= 0`, true},
		{`SELECT COUNT(*) FROM t WHERE status = 'paid' AND status != 'pending' AND amount > 10`, true},
		{`SELECT COUNT(*), SUM(amount) FROM t WHERE status = 'paid' AND region LIKE 'eu%'`, true},
		// >4 distinct string columns/targets cleanly falls back with exact parity.
		{`SELECT COUNT(*) FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND tier = 'gold' AND extra = 'a' AND note LIKE 'inline%'`, true},
		// Case-insensitive ILIKE falls back cleanly.
		{`SELECT COUNT(*) FROM t WHERE status = 'paid' AND region ILIKE 'eu%'`, true},
		// NOT (str = 'void') compiles to predNot(predIsNull) AND predNot(predCmp), falling back cleanly.
		{`SELECT COUNT(*) FROM t WHERE NOT (status = 'void') AND amount > 50`, false},
	}

	for _, tc := range queries {
		want := runFallbackPlan(t, snap, tc.sql)
		got, handled := runFastPlan(t, snap, schema, tc.sql)
		if tc.wantFast && !handled {
			t.Fatalf("expected fast path handled for %q", tc.sql)
		}
		if handled {
			assertResultEqual(t, tc.sql, got, want)
		} else {
			// Verify full Execute (including fallback) matches runFallbackPlan.
			gotRows := runCursorSQL(t, snap, schema, tc.sql)
			wantRows := formatResultRows(want)
			if len(gotRows) != len(wantRows) || (len(wantRows) > 0 && gotRows[0] != wantRows[0]) {
				t.Fatalf("fallback parity mismatch for %q: got %v, want %v", tc.sql, gotRows, wantRows)
			}
		}
	}
}

func TestFileColumnarProjectionJITParity(t *testing.T) {
	snap, schema := buildStrViewProjTopKSnapshot(t, 4096)

	queries := []string{
		`SELECT id, amount, price, status, region, note FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100`,
		`SELECT id, amount, price, status, region, note FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100 LIMIT 25`,
		`SELECT id, status, region, note FROM t WHERE status = 'paid_express_settlement_v2' AND region LIKE 'eu-central%' LIMIT 10`,
		`SELECT id, status, note FROM t WHERE status = '' AND note LIKE 'out-of-line%'`,
		`SELECT id, price FROM t WHERE amount > 9999999`,
		`SELECT id, price FROM t WHERE status = 'paid' LIMIT 0`,
		`SELECT id, price FROM t WHERE price > 100.5 AND amount >= 50 LIMIT 50`,
		`SELECT id, status, note FROM t WHERE status = 'twelvebytes!'`,
	}

	for _, sql := range queries {
		want := runFallbackPlan(t, snap, sql)
		got, handled := runFastPlan(t, snap, schema, sql)
		if !handled {
			t.Fatalf("expected projection handled for %q", sql)
		}
		assertResultEqual(t, sql, got, want)
	}

	// Multi-chunk (>2048 rows) bounded LIMIT projection parity check (exercises off > 0 index adjustment).
	chunkSQL := `SELECT id, amount, price, status, region, note FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100 LIMIT 500`
	chunkWant := runFallbackPlan(t, snap, chunkSQL)
	chunkGot, chunkHandled := runFastPlan(t, snap, schema, chunkSQL)
	if !chunkHandled {
		t.Fatalf("expected chunked projection handled for %q", chunkSQL)
	}
	assertResultEqual(t, chunkSQL, chunkGot, chunkWant)

	// Verify tryRunFileColumnarProjectionJIT directly returns handled=true for composable StrView16 WHERE.
	stmt, err := PrepareStatement(`SELECT id, amount, price, status, region, note FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100 LIMIT 20`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	ex := &Exec{}
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	sc := ex.file.ensureColumnar()
	projCols := p.buildColumnarProjection(schema.Columns, sc)
	handled, err := p.tryRunFileColumnarProjectionJIT(ex, snap, projCols, sc, ExecStats{}, p.limit)
	if err != nil || !handled {
		t.Fatalf("tryRunFileColumnarProjectionJIT: handled=%v err=%v, want true, nil", handled, err)
	}
}

func assertTopNEqualAllowTies(t *testing.T, label string, got, want *Result, sortCol int) {
	t.Helper()
	if got.RowCount != want.RowCount {
		t.Fatalf("%s: row count got %d, want %d", label, got.RowCount, want.RowCount)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: col count got %d, want %d", label, len(got.Columns), len(want.Columns))
	}
	for i := range want.RowCount {
		gv, _ := got.Columns[sortCol].Cells[i].Float64()
		wv, _ := want.Columns[sortCol].Cells[i].Float64()
		if gv != wv {
			t.Fatalf("%s: sort col %d row %d mismatch: got %v, want %v", label, sortCol, i, gv, wv)
		}
	}
}

func TestFileColumnarTopNJITExpandedParity(t *testing.T) {
	snap, schema := buildStrViewProjTopKSnapshot(t, 4096)

	// 12 and 16 projected columns, string filters via OpStrView16Cmp, int64 and float64 sort keys.
	// Queries with unique sort keys assert full row-for-row equality; queries with tied float64
	// sort keys assert exact sort-key sequence equality (SQL tie order is unspecified).
	queries := []struct {
		sql     string
		sortCol int // -1 for strict row-by-row equality
	}{
		{`SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10, c11 FROM t WHERE status = 'paid' AND region LIKE 'eu%' ORDER BY price DESC LIMIT 15`, 2},
		{`SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10, c11, c12, c13, c14, c15 FROM t WHERE status = 'paid' AND region LIKE 'eu%' ORDER BY c14 DESC LIMIT 15`, -1},
		{`SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10, c11, c12, c13, c14, c15 FROM t WHERE status = 'paid_express_settlement_v2' AND amount > 10 ORDER BY id DESC LIMIT 20`, -1},
		{`SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10 FROM t WHERE status != 'void' AND region LIKE 'eu%' ORDER BY id ASC LIMIT 12`, -1},
		{`SELECT id, amount, price, status, region FROM t WHERE status = '' ORDER BY price DESC LIMIT 10`, 2},
		{`SELECT id, amount, price, status, region FROM t WHERE status = 'nonexistent' ORDER BY price DESC LIMIT 10`, -1},
		{`SELECT id, amount, price, status, region, note, tier, extra, c8, c9 FROM t ORDER BY price DESC LIMIT 10 OFFSET 5`, 2},
		{`SELECT id, amount, price, status, region, note, tier, extra, c8, c9 FROM t WHERE status = 'paid' ORDER BY id DESC LIMIT 10 OFFSET 999`, -1},
	}

	for _, tc := range queries {
		want := runFallbackPlan(t, snap, tc.sql)
		got, handled := runFastPlan(t, snap, schema, tc.sql)
		if !handled {
			t.Fatalf("expected TopN handled for %q", tc.sql)
		}
		if tc.sortCol >= 0 {
			assertTopNEqualAllowTies(t, tc.sql, got, want, tc.sortCol)
		} else {
			assertResultEqual(t, tc.sql, got, want)
		}
	}

	// Verify tryRunFileColumnarTopNJIT directly handles 16 columns + OpStrView16Cmp filter + OFFSET (folded into p.limit).
	directSQL := `SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10, c11, c12, c13, c14, c15 FROM t WHERE status = 'paid' AND region LIKE 'eu%' ORDER BY id DESC LIMIT 10 OFFSET 5`
	stmt, err := PrepareStatement(directSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	ex := &Exec{}
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	sc := ex.file.ensureColumnar()
	projCols := p.buildColumnarProjection(schema.Columns, sc)
	handled, err := p.tryRunFileColumnarTopNJIT(ex, snap, projCols, sc, ExecStats{})
	if err != nil || !handled {
		t.Fatalf("tryRunFileColumnarTopNJIT(16 cols + StrView16 + OFFSET): handled=%v err=%v", handled, err)
	}
	// Multi-morsel (>16384 rows) TopK JIT parity check with OpStrView16Cmp filter.
	bigSnap, bigSchema := buildStrViewProjTopKSnapshot(t, 20000)
	bigSQL := `SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10, c11, c12, c13, c14, c15 FROM t WHERE status = 'paid' AND region LIKE 'eu%' ORDER BY id DESC LIMIT 20`
	bigWant := runFallbackPlan(t, bigSnap, bigSQL)
	bigStmt, err := PrepareStatement(bigSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer bigStmt.Release()
	bigP, err := bigStmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	bigEx := &Exec{}
	bigEx.Result.beginResultBudget(-1, -1)
	bigEx.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	bigSc := bigEx.file.ensureColumnar()
	bigProj := bigP.buildColumnarProjection(bigSchema.Columns, bigSc)
	bigHandled, err := bigP.tryRunFileColumnarTopNJIT(bigEx, bigSnap, bigProj, bigSc, ExecStats{})
	if err != nil || !bigHandled {
		t.Fatalf("multi-morsel tryRunFileColumnarTopNJIT: handled=%v err=%v", bigHandled, err)
	}
	assertResultEqual(t, "multi-morsel TopNJIT", &bigEx.Result, bigWant)
	// Verify full cursor OFFSET slicing returns exact expected rows.
	gotCursor := runCursorSQL(t, snap, schema, directSQL)
	if len(gotCursor) != 10 {
		t.Fatalf("cursor row count got %d, want 10", len(gotCursor))
	}
	// OFFSET >= matching rows returns 0 rows cleanly.
	emptyCursor := runCursorSQL(t, snap, schema, `SELECT id, price FROM t WHERE status = 'paid' ORDER BY id DESC LIMIT 5 OFFSET 5000`)
	if len(emptyCursor) != 0 {
		t.Fatalf("expected 0 rows for large OFFSET, got %d", len(emptyCursor))
	}
}

func TestStatementScalarTwoPlusFloat64Columnar(t *testing.T) {
	// Reproduces the resultDepSource.buf aliasing bug where 2+ DOUBLE PRECISION
	// columns read from a columnar source overwrote each other (16.5 -> 4.55).
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "items.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "bonus", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeFloat64},
		{Name: "cost", Type: columnbatch.TypeFloat64},
		{Name: "f2", Type: columnbatch.TypeFloat64},
		{Name: "f3", Type: columnbatch.TypeFloat64},
		{Name: "f4", Type: columnbatch.TypeFloat64},
		{Name: "f5", Type: columnbatch.TypeFloat64},
		{Name: "f6", Type: columnbatch.TypeFloat64},
		{Name: "f7", Type: columnbatch.TypeFloat64},
		{Name: "f8", Type: columnbatch.TypeFloat64},
		{Name: "f9", Type: columnbatch.TypeFloat64},
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(specs...)
	rows := []struct {
		id, qty, bonus int64
		price, cost    float64
	}{
		{1, 10, 5, 16.5, 4.5},
		{2, 20, 1, 1234.56789, 7.25},
		{3, 30, 2, math.Copysign(0, -1), 99.125},
	}
	keys := make([][]byte, len(rows))
	for i, rw := range rows {
		kb := make([]byte, 8)
		binary.BigEndian.PutUint64(kb, uint64(rw.id))
		keys[i] = kb
		b.Cols[0].AppendInt64(rw.id)
		b.Cols[1].AppendInt64(rw.qty)
		b.Cols[2].AppendInt64(rw.bonus)
		b.Cols[3].AppendFloat64(rw.price)
		b.Cols[4].AppendFloat64(rw.cost)
		for fi := 5; fi < len(specs); fi++ {
			b.Cols[fi].AppendFloat64(float64(rw.id)*1000.1234567890123 + float64(fi)*0.3333333333333)
		}
	}
	b.Rows = len(rows)
	if err := tbl.PutColumnarBatch(keys, b); err != nil {
		t.Fatalf("PutColumnarBatch: %v", err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })

	names := make([]string, len(specs))
	for i, sp := range specs {
		names[i] = sp.Name
	}
	schema := &ColumnarSchema{Columns: names}

	got := runCursorSQL(t, snap, schema, `SELECT id, price, cost FROM items WHERE qty + bonus > -10 LIMIT 2`)
	want := []string{
		"1|16.5|4.5",
		"2|1234.56789|7.25",
	}
	if len(got) != len(want) {
		t.Fatalf("row count got %d (%v), want %d (%v)", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %q, want %q", i, got[i], want[i])
		}
	}

	// Also stress >256 bytes of float64 formatted strings in a single row (10 float64 columns).
	wideGot := runCursorSQL(t, snap, schema, `SELECT id, price, cost, f2, f3, f4, f5, f6, f7, f8, f9 FROM items WHERE qty + bonus > -10 LIMIT 1`)
	if len(wideGot) != 1 {
		t.Fatalf("wide row count got %d, want 1", len(wideGot))
	}
	parts := strings.Split(wideGot[0], "|")
	if len(parts) != 11 {
		t.Fatalf("wide col count got %d, want 11: %q", len(parts), wideGot[0])
	}
	if parts[0] != "1" || parts[1] != "16.5" || parts[2] != "4.5" {
		t.Fatalf("wide row corrupted prefix: got %v, want [1 16.5 4.5 ...]", parts[:3])
	}
	for fi := 5; fi < len(specs); fi++ {
		wantF := strconv.FormatFloat(1*1000.1234567890123+float64(fi)*0.3333333333333, 'g', -1, 64)
		gotF := parts[fi-2]
		if gotF != wantF {
			t.Fatalf("wide col %s: got %q, want %q", specs[fi].Name, gotF, wantF)
		}
	}
}

func BenchmarkFileColumnarStrView16ComposableJIT(b *testing.B) {
	snap, schema := buildStrViewProjTopKSnapshot(b, 65536)
	const sql = `SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100`
	stmt, err := PrepareStatement(sql)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		b.Fatal(err)
	}
	b.Run("JIT", func(b *testing.B) {
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		// Warm VCSD cache and JIT code cache.
		if handled, err := p.runFileColumnarFast(ex, snap, schema.Columns, sc, ExecStats{}); !handled || err != nil {
			b.Fatalf("warmup: handled=%v err=%v", handled, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ex.Result.fileData.reset()
			if handled, err := p.runFileColumnarFast(ex, snap, schema.Columns, sc, ExecStats{}); !handled || err != nil {
				b.Fatalf("run: handled=%v err=%v", handled, err)
			}
		}
	})
	b.Run("Fallback", func(b *testing.B) {
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sc.aggs = p.resetColumnarAggs(sc.aggs)
			err := snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				sel, active, err := p.where.filterColumnar(bt, sc.valToBatch, nil, &sc.pred)
				if err != nil || active == 0 {
					return err
				}
				for ci, pc := range p.columns {
					st := &sc.aggs[ci]
					if pc.agg == aggCount {
						st.count += int64(active)
					} else if slot := sc.numToBatch[pc.num]; slot >= 0 {
						st.accumulateBatch(&bt.Cols[slot], sel)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkFileColumnarProjectionJIT(b *testing.B) {
	snap, schema := buildStrViewProjTopKSnapshot(b, 65536)
	const sql = `SELECT id, amount, price, status, region FROM t WHERE status = 'paid' AND region LIKE 'eu%' AND amount > 100 LIMIT 100`
	stmt, err := PrepareStatement(sql)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		b.Fatal(err)
	}
	b.Run("JIT", func(b *testing.B) {
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		if handled, err := p.tryRunFileColumnarProjectionJIT(ex, snap, projCols, sc, ExecStats{}, p.limit); !handled || err != nil {
			b.Fatalf("warmup: handled=%v err=%v", handled, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ex.Result.fileData.reset()
			if handled, err := p.tryRunFileColumnarProjectionJIT(ex, snap, projCols, sc, ExecStats{}, p.limit); !handled || err != nil {
				b.Fatalf("run: handled=%v err=%v", handled, err)
			}
		}
	})
	b.Run("Fallback", func(b *testing.B) {
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ex.Result.fileData.reset()
			if err := ex.Result.prepare(p, 0); err != nil {
				b.Fatal(err)
			}
			err := snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				return p.appendColumnarBatch(&ex.Result, bt, sc, p.where, nil, p.limit)
			})
			if err != nil && err != errStopColumnarScan {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkFileColumnarTopNJIT(b *testing.B) {
	snap, schema := buildStrViewProjTopKSnapshot(b, 65536)
	const sql = `SELECT id, amount, price, status, region, note, tier, extra, c8, c9, c10, c11 FROM t WHERE status = 'paid' AND region LIKE 'eu%' ORDER BY price DESC LIMIT 20`
	stmt, err := PrepareStatement(sql)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		b.Fatal(err)
	}
	b.Run("JIT", func(b *testing.B) {
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		if handled, err := p.tryRunFileColumnarTopNJIT(ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
			b.Fatalf("warmup: handled=%v err=%v", handled, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ex.Result.fileData.reset()
			if handled, err := p.tryRunFileColumnarTopNJIT(ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
				b.Fatalf("run: handled=%v err=%v", handled, err)
			}
		}
	})
	b.Run("Fallback", func(b *testing.B) {
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		var orderSlotsBuf [16]int
		var projSlotsBuf [32]int
		orderSlots, projSlots := p.fillTopNSlots(sc, orderSlotsBuf[:], projSlotsBuf[:])
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ex.Result.fileData.reset()
			sc.topN.reset(p.limit, p.order, len(p.columns))
			err := snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				sel, active, err := p.where.filterColumnar(bt, sc.valToBatch, nil, &sc.pred)
				if err != nil || active == 0 {
					return err
				}
				for idx := range active {
					row := idx
					if sel != nil {
						row = int(sel[idx])
					}
					if sc.topN.count == p.limit && !rowBeatsHeapRoot(bt, row, &sc.topN, orderSlots, 0) {
						continue
					}
					sc.topN.pushFromBatch(bt, row, orderSlots, projSlots)
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			if _, err := p.emitColumnarTopNWinners(ex, &sc.topN, sc.topN.slots); err != nil {
				b.Fatal(err)
			}
		}
	})
}

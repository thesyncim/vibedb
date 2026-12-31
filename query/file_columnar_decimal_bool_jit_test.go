package query

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func buildDecimalBoolSnapshot(t testing.TB, rows int) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "db_jit.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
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
		{Name: "is_active", Type: columnbatch.TypeBool},
		{Name: "opt_flag", Type: columnbatch.TypeBool},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "amount", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "price_tier", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "price_s3", Type: columnbatch.TypeDecimal, Scale: 3},
		{Name: "opt_price", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "zero_scale", Type: columnbatch.TypeDecimal, Scale: 0},
	}
	statuses := []string{"paid", "pending", "refunded", "cancelled_long_status"}
	tiers := []int64{-500, -50, 0, 50, 100, 500, 1000, 1999, 2500, 5000, 7500, 10000}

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
			b.Cols[1].AppendBool(idx%3 != 0)
			if idx%7 == 0 {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendBool(idx%2 == 0)
			}
			b.Cols[3].AppendBytes([]byte(statuses[idx%len(statuses)]))
			// Include exact boundary values around 19.99, 20.00, -0.05, -0.06, -19.99, -20.00.
			var price int64
			switch idx % 10 {
			case 0:
				price = -2000 // -20.00
			case 1:
				price = -1999 // -19.99
			case 2:
				price = -6 // -0.06
			case 3:
				price = -5 // -0.05
			case 4:
				price = 0 // 0.00
			case 5:
				price = 1999 // 19.99
			case 6:
				price = 2000 // 20.00
			default:
				price = int64((idx%500)-100) * 17
			}
			b.Cols[4].AppendDecimal(price)
			if idx%11 == 0 {
				b.Cols[5].AppendNull()
			} else {
				b.Cols[5].AppendDecimal(int64((idx%1000)-200) * 3)
			}
			b.Cols[6].AppendDecimal(tiers[idx%len(tiers)])
			b.Cols[7].AppendDecimal(price * 10)
			if idx%9 == 0 {
				b.Cols[8].AppendNull()
			} else {
				b.Cols[8].AppendDecimal(price)
			}
			b.Cols[9].AppendDecimal(int64(idx%40 - 10))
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

func buildDecimalOverflowSnapshot(t testing.TB, rows int) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "db_ovf.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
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
		{Name: "huge", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "is_active", Type: columnbatch.TypeBool},
	}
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
			b.Cols[1].AppendDecimal(math.MaxInt64 / 4)
			b.Cols[2].AppendBool(idx%2 == 0)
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
	return snap, &ColumnarSchema{Columns: []string{"id", "huge", "is_active"}}
}

func buildDecimalDenseGroupSnapshot(t testing.TB, rows int) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "db_dense.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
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
		{Name: "tier", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "amt", Type: columnbatch.TypeDecimal, Scale: 2},
	}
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
			b.Cols[0].AppendDecimal(int64((idx % 12) * 50)) // 0.00..5.50 (unscaled 0..550 < 1024)
			if idx%9 == 0 {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendDecimal(int64((idx%200)-50) * 7)
			}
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
	return snap, &ColumnarSchema{Columns: []string{"tier", "amt"}}
}

func runDecimalBoolFallback(t *testing.T, snap *durable.Snapshot, sql string) *Exec {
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
	ex.Options.Workers = 1
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	var sc fileColumnarScratch
	if err := p.runFileColumnarFallback(ex, snap, &sc, ExecStats{Workers: 1, RowsTotal: snap.Len()}); err != nil {
		ex.Release()
		t.Fatalf("runFileColumnarFallback(%q): %v", sql, err)
	}
	return ex
}

func assertDecimalBoolCellsExact(t *testing.T, sql string, got, want *Result) {
	t.Helper()
	if got.RowCount != want.RowCount {
		t.Fatalf("%s: RowCount got=%d want=%d", sql, got.RowCount, want.RowCount)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: Columns len got=%d want=%d", sql, len(got.Columns), len(want.Columns))
	}
	for ci := range want.Columns {
		for r := range want.RowCount {
			gc, wc := got.Columns[ci].Cells[r], want.Columns[ci].Cells[r]
			if !cellsEqual(gc, wc) {
				t.Fatalf("%s: cell[%d][%d] mismatch: got=%v (kind=%v raw=%q flag=%d) want=%v (kind=%v raw=%q flag=%d)\ngot rows=%v\nwant rows=%v",
					sql, r, ci, gc, gc.kind, gc.raw, gc.flag, wc, wc.kind, wc.raw, wc.flag, formatResultRows(got), formatResultRows(want))
			}
			if gc.kind == TypeNumber && len(wc.raw) > 0 && len(gc.raw) > 0 && !bytes.Equal(gc.raw, wc.raw) {
				t.Fatalf("%s: decimal raw[%d][%d] mismatch: got=%q want=%q", sql, r, ci, gc.raw, wc.raw)
			}
		}
	}
}

func TestDecimalLitToScaledI64(t *testing.T) {
	numLit := func(s string) scalar { return scalar{kind: kindNumber, num: []byte(s)} }
	intLit := func(v int64) scalar { return scalar{kind: kindNumber, isInt: true, ival: v} }

	tests := []struct {
		name   string
		lit    scalar
		scale  int8
		op     Op
		wantV  int64
		wantOp exprjit.Op
		wantOK bool
	}{
		{"exact_pos", numLit("19.99"), 2, Eq, 1999, exprjit.OpEq, true},
		{"exact_trailing_zeros", numLit("19.9900"), 2, Eq, 1999, exprjit.OpEq, true},
		{"exact_int", intLit(20), 2, Ge, 2000, exprjit.OpGe, true},
		{"exact_neg", numLit("-0.05"), 2, Le, -5, exprjit.OpLe, true},
		{"exact_neg_zero", numLit("-0.00"), 2, Eq, 0, exprjit.OpEq, true},
		{"exact_leading_dot", numLit(".5"), 2, Eq, 50, exprjit.OpEq, true},
		{"exact_neg_leading_dot", numLit("-.5"), 2, Eq, -50, exprjit.OpEq, true},
		{"frac_pos_gt", numLit("19.995"), 2, Gt, 2000, exprjit.OpGe, true},
		{"frac_pos_ge", numLit("19.995"), 2, Ge, 2000, exprjit.OpGe, true},
		{"frac_pos_lt", numLit("19.995"), 2, Lt, 1999, exprjit.OpLe, true},
		{"frac_pos_le", numLit("19.995"), 2, Le, 1999, exprjit.OpLe, true},
		{"frac_pos_eq_fallback", numLit("19.995"), 2, Eq, 0, exprjit.OpInvalid, false},
		{"frac_pos_ne_fallback", numLit("19.995"), 2, Ne, 0, exprjit.OpInvalid, false},
		{"frac_neg_gt", numLit("-19.995"), 2, Gt, -1999, exprjit.OpGe, true},
		{"frac_neg_ge", numLit("-19.995"), 2, Ge, -1999, exprjit.OpGe, true},
		{"frac_neg_lt", numLit("-19.995"), 2, Lt, -2000, exprjit.OpLe, true},
		{"frac_neg_le", numLit("-19.995"), 2, Le, -2000, exprjit.OpLe, true},
		{"frac_neg_small_lt", numLit("-0.051"), 2, Lt, -6, exprjit.OpLe, true},
		{"frac_neg_small_gt", numLit("-0.051"), 2, Gt, -5, exprjit.OpGe, true},
		{"frac_scale0_pos_gt", numLit("0.5"), 0, Gt, 1, exprjit.OpGe, true},
		{"frac_scale0_pos_lt", numLit("0.5"), 0, Lt, 0, exprjit.OpLe, true},
		{"frac_scale0_neg_gt", numLit("-0.5"), 0, Gt, 0, exprjit.OpGe, true},
		{"frac_scale0_neg_lt", numLit("-0.5"), 0, Lt, -1, exprjit.OpLe, true},
		{"frac_neg_zero_gt", numLit("-0.0001"), 2, Gt, 0, exprjit.OpGe, true},
		{"frac_neg_zero_lt", numLit("-0.0001"), 2, Lt, -1, exprjit.OpLe, true},
		{"max_int64_exact", numLit("92233720368547758.07"), 2, Eq, math.MaxInt64, exprjit.OpEq, true},
		{"min_int64_exact", numLit("-92233720368547758.08"), 2, Eq, math.MinInt64, exprjit.OpEq, true},
		{"max_int64_frac_le", numLit("92233720368547758.075"), 2, Le, math.MaxInt64, exprjit.OpLe, true},
		{"max_int64_frac_gt_ovf", numLit("92233720368547758.075"), 2, Gt, 0, exprjit.OpInvalid, false},
		{"min_int64_frac_ge", numLit("-92233720368547758.081"), 2, Ge, math.MinInt64, exprjit.OpGe, true},
		{"min_int64_frac_lt_ovf", numLit("-92233720368547758.081"), 2, Lt, 0, exprjit.OpInvalid, false},
		{"min_int64_m1_frac_le", numLit("-92233720368547758.079"), 2, Le, math.MinInt64, exprjit.OpLe, true},
		{"overflow_pos", numLit("92233720368547758.08"), 2, Eq, 0, exprjit.OpInvalid, false},
		{"overflow_int", intLit(math.MaxInt64), 1, Eq, 0, exprjit.OpInvalid, false},
		{"overflow_neg_int", intLit(math.MinInt64), 1, Eq, 0, exprjit.OpInvalid, false},
		{"neg_scale_fallback", intLit(10), -1, Eq, 0, exprjit.OpInvalid, false},
		{"huge_scale_fallback", intLit(10), 19, Eq, 0, exprjit.OpInvalid, false},
		{"sci_notation_fallback", numLit("1.5e2"), 2, Eq, 0, exprjit.OpInvalid, false},
		{"non_number_fallback", scalar{kind: kindString, sval: "10"}, 2, Eq, 0, exprjit.OpInvalid, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotV, gotOp, gotOK := decimalLitToScaledI64(tc.lit, tc.scale, tc.op)
			if gotOK != tc.wantOK || gotV != tc.wantV || gotOp != tc.wantOp {
				t.Fatalf("got (%d, %v, %v), want (%d, %v, %v)", gotV, gotOp, gotOK, tc.wantV, tc.wantOp, tc.wantOK)
			}
		})
	}
}

func TestFileColumnarDecimalBoolJITParity(t *testing.T) {
	snap, schema := buildDecimalBoolSnapshot(t, 4096)

	runFilterAgg := func(sql string) (bool, *Exec) {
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
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		var sc fileColumnarScratch
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		ok, err := p.tryRunFileColumnarFilterAggJIT(ex, snap, projCols, &sc, ExecStats{Workers: 1, RowsTotal: snap.Len()})
		if err != nil {
			ex.Release()
			t.Fatalf("FilterAggJIT(%q): %v", sql, err)
		}
		if !ok {
			ex.Release()
			return false, nil
		}
		return true, ex
	}

	runMultiAgg := func(sql string) (bool, *Exec) {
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
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		var sc fileColumnarScratch
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		ok, err := p.tryRunFileColumnarMultiAggJIT(ex, snap, projCols, &sc, ExecStats{Workers: 1, RowsTotal: snap.Len()})
		if err != nil {
			ex.Release()
			t.Fatalf("MultiAggJIT(%q): %v", sql, err)
		}
		if !ok {
			ex.Release()
			return false, nil
		}
		return true, ex
	}

	runTopN := func(sql string) (bool, *Exec) {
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
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		var sc fileColumnarScratch
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		ok, err := p.tryRunFileColumnarTopNJIT(ex, snap, projCols, &sc, ExecStats{Workers: 1, RowsTotal: snap.Len()})
		if err != nil {
			ex.Release()
			t.Fatalf("TopNJIT(%q): %v", sql, err)
		}
		if !ok {
			ex.Release()
			return false, nil
		}
		return true, ex
	}

	runProj := func(sql string, limit int) (bool, *Exec) {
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
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		var sc fileColumnarScratch
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		ok, err := p.tryRunFileColumnarProjectionJIT(ex, snap, projCols, &sc, ExecStats{Workers: 1, RowsTotal: snap.Len()}, limit)
		if err != nil {
			ex.Release()
			t.Fatalf("ProjectionJIT(%q): %v", sql, err)
		}
		if !ok {
			ex.Release()
			return false, nil
		}
		return true, ex
	}

	t.Run("FilterAgg_And_MultiAgg", func(t *testing.T) {
		queries := []string{
			`SELECT COUNT(*), SUM(price) FROM t WHERE is_active IN (true)`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE opt_flag IN (false)`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE opt_flag IN (true, false)`,
			`SELECT COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM t WHERE price >= 19.99`,
			`SELECT COUNT(*), SUM(price), AVG(price), MIN(price), MAX(price) FROM t WHERE price > 19.995`,
			`SELECT COUNT(*), SUM(price), AVG(price), MIN(price), MAX(price) FROM t WHERE price < 19.995`,
			`SELECT COUNT(*), SUM(price), AVG(price) FROM t WHERE price >= -0.05 AND price <= 19.99`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price < -19.995`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price > -19.995`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price = -0.05`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price IN (-0.05, 0.00, 19.99, 20.00)`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price IN (-20.00, 19.99, 25.00, 50.00)`,
			`SELECT COUNT(*), SUM(price), AVG(price), MIN(price), MAX(price) FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99`,
			`SELECT COUNT(*), SUM(amount), AVG(amount) FROM t WHERE is_active = false AND price <= -0.05`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE opt_flag != true`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE opt_flag = false`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE NOT (opt_flag = true)`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE NOT (opt_flag = true AND price >= 19.99)`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE opt_flag IS NULL`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE opt_flag IS NOT NULL`,
			`SELECT COUNT(*), SUM(opt_price), AVG(opt_price) FROM t WHERE opt_price IS NOT NULL`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price = opt_price`,
			`SELECT COUNT(*), SUM(price) FROM t WHERE price < amount`,
			`SELECT COUNT(*), SUM(zero_scale), AVG(zero_scale) FROM t WHERE zero_scale >= 5 AND is_active = true`,
		}
		for _, sql := range queries {
			want := runDecimalBoolFallback(t, snap, sql)
			okM, gotM := runMultiAgg(sql)
			if !okM {
				want.Release()
				t.Fatalf("MultiAggJIT declined: %s", sql)
			}
			assertDecimalBoolCellsExact(t, "MultiAgg "+sql, &gotM.Result, &want.Result)
			gotM.Release()
			want.Release()
		}

		filterQueries := []string{
			`SELECT SUM(price), AVG(price), MIN(price), MAX(price) FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99`,
			`SELECT COUNT(*) FROM t WHERE price = 19.99`,
			`SELECT COUNT(*) FROM t WHERE price > 19.995`,
			`SELECT COUNT(*) FROM t WHERE price < -0.051`,
			`SELECT COUNT(*) FROM t WHERE status = 'paid'`,
			`SELECT SUM(price), AVG(price), MIN(price), MAX(price) FROM t WHERE status = 'paid'`,
			`SELECT SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM t WHERE opt_flag = true AND amount >= 0.00`,
		}
		for _, sql := range filterQueries {
			want := runDecimalBoolFallback(t, snap, sql)
			okF, gotF := runFilterAgg(sql)
			if !okF {
				want.Release()
				t.Fatalf("FilterAggJIT declined: %s", sql)
			}
			assertDecimalBoolCellsExact(t, "FilterAgg "+sql, &gotF.Result, &want.Result)
			gotF.Release()
			want.Release()
		}

		// Clean fallbacks.
		fallbacks := []string{
			`SELECT COUNT(*) FROM t WHERE price = 19.995`,
			`SELECT COUNT(*) FROM t WHERE price != 19.995`,
			`SELECT COUNT(*) FROM t WHERE price = price_s3`,
			`SELECT COUNT(*) FROM t WHERE price IN (19.99, 19.995)`,
			`SELECT COUNT(*) FROM t WHERE price = 92233720368547758.08`,
		}
		for _, sql := range fallbacks {
			if ok, ex := runMultiAgg(sql); ok {
				ex.Release()
				t.Fatalf("expected MultiAggJIT fallback for: %s", sql)
			}
			if ok, ex := runFilterAgg(sql); ok {
				ex.Release()
				t.Fatalf("expected FilterAggJIT fallback for: %s", sql)
			}
		}
	})

	t.Run("GroupMultiAgg", func(t *testing.T) {
		queries := []string{
			`SELECT is_active, COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM t GROUP BY is_active ORDER BY is_active ASC`,
			`SELECT is_active, COUNT(*), SUM(price), AVG(price) FROM t GROUP BY is_active ORDER BY is_active DESC`,
			`SELECT is_active, COUNT(*), SUM(amount) FROM t WHERE price >= 19.99 GROUP BY is_active ORDER BY is_active ASC`,
			`SELECT price_tier, COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM t GROUP BY price_tier ORDER BY SUM(amount) DESC, price_tier ASC LIMIT 10`,
			`SELECT price_tier, COUNT(*), SUM(amount), AVG(amount) FROM t WHERE is_active = true GROUP BY price_tier ORDER BY AVG(amount) ASC, price_tier ASC LIMIT 8`,
			`SELECT price_tier, is_active, COUNT(*), SUM(amount) FROM t GROUP BY price_tier, is_active ORDER BY SUM(amount) DESC, price_tier ASC LIMIT 10`,
		}
		for _, sql := range queries {
			want := runScalarGroupAgg(t, snap, schema, sql)
			stmt, err := PrepareStatement(sql)
			if err != nil {
				want.Release()
				t.Fatalf("PrepareStatement(%q): %v", sql, err)
			}
			okG, gotG := runGroupJITDirect(t, stmt, snap, schema)
			stmt.Release()
			if !okG {
				want.Release()
				t.Fatalf("GroupMultiAggJIT declined: %s", sql)
			}
			assertDecimalBoolCellsExact(t, "GroupJIT "+sql, &gotG.Result, &want.Result)
			gotG.Release()
			want.Release()
		}

		// Verify dense TypeDecimal group key (all unscaled values in [0, 1024)).
		denseSnap, denseSchema := buildDecimalDenseGroupSnapshot(t, 2048)
		denseSQL := `SELECT tier, COUNT(*), SUM(amt), AVG(amt) FROM t GROUP BY tier ORDER BY SUM(amt) DESC LIMIT 5`
		denseWant := runScalarGroupAgg(t, denseSnap, denseSchema, denseSQL)
		denseStmt, err := PrepareStatement(denseSQL)
		if err != nil {
			denseWant.Release()
			t.Fatal(err)
		}
		okD, denseGot := runGroupJITDirect(t, denseStmt, denseSnap, denseSchema)
		denseStmt.Release()
		if !okD {
			denseWant.Release()
			t.Fatalf("GroupMultiAggJIT declined dense TypeDecimal group key")
		}
		assertDecimalBoolCellsExact(t, "DenseDecimalGroup "+denseSQL, &denseGot.Result, &denseWant.Result)
		denseGot.Release()
		denseWant.Release()

		// Nullable bool group key must fall back cleanly.
		stmt, err := PrepareStatement(`SELECT opt_flag, COUNT(*) FROM t GROUP BY opt_flag`)
		if err != nil {
			t.Fatal(err)
		}
		if ok, ex := runGroupJITDirect(t, stmt, snap, schema); ok {
			ex.Release()
			stmt.Release()
			t.Fatalf("expected GroupMultiAggJIT fallback for nullable bool group key")
		}
		stmt.Release()
	})

	t.Run("TopK", func(t *testing.T) {
		queries := []string{
			`SELECT id, price, is_active, opt_flag, status FROM t ORDER BY price DESC LIMIT 20`,
			`SELECT id, price, is_active, opt_flag, status FROM t ORDER BY price ASC LIMIT 20`,
			`SELECT id, price, amount, is_active, status FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99 ORDER BY price DESC LIMIT 20`,
			`SELECT id, price, is_active, opt_flag FROM t WHERE opt_flag = false AND price <= 20.00 ORDER BY price ASC LIMIT 15`,
		}
		for _, sql := range queries {
			want := runDecimalBoolFallback(t, snap, sql)
			okT, gotT := runTopN(sql)
			if !okT {
				want.Release()
				t.Fatalf("TopNJIT declined: %s", sql)
			}
			assertDecimalBoolCellsExact(t, "TopK "+sql, &gotT.Result, &want.Result)
			gotT.Release()
			want.Release()
		}
	})

	t.Run("Projection", func(t *testing.T) {
		cases := []struct {
			sql   string
			limit int
		}{
			{`SELECT id, price, amount, is_active, opt_flag, opt_price, status FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99`, -1},
			{`SELECT id, price, amount, is_active, opt_flag, opt_price FROM t WHERE is_active = false AND price <= -0.05 LIMIT 50`, 50},
			{`SELECT id, price, opt_flag, opt_price FROM t WHERE opt_flag IS NULL OR opt_price IS NULL`, -1},
			{`SELECT id, price, is_active FROM t WHERE price > 19.995 AND NOT (opt_flag = true) LIMIT 25`, 25},
		}
		for _, tc := range cases {
			want := runDecimalBoolFallback(t, snap, tc.sql)
			okP, gotP := runProj(tc.sql, tc.limit)
			if !okP {
				want.Release()
				t.Fatalf("ProjectionJIT declined: %s", tc.sql)
			}
			assertDecimalBoolCellsExact(t, "Projection "+tc.sql, &gotP.Result, &want.Result)
			gotP.Release()
			want.Release()
		}
	})

	t.Run("OverflowFallback", func(t *testing.T) {
		ovfSnap, ovfSchema := buildDecimalOverflowSnapshot(t, 2048)
		stmt, err := PrepareStatement(`SELECT SUM(huge), AVG(huge) FROM t WHERE is_active = true`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		ex := &Exec{}
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		var sc fileColumnarScratch
		projCols := p.buildColumnarProjection(ovfSchema.Columns, &sc)
		if ok, _ := p.tryRunFileColumnarFilterAggJIT(ex, ovfSnap, projCols, &sc, ExecStats{Workers: 1}); ok {
			ex.Release()
			t.Fatalf("expected FilterAggJIT overflow fallback")
		}
		if ok, _ := p.tryRunFileColumnarMultiAggJIT(ex, ovfSnap, projCols, &sc, ExecStats{Workers: 1}); ok {
			ex.Release()
			t.Fatalf("expected MultiAggJIT overflow fallback")
		}
		ex.Release()
	})
}

func BenchmarkFileColumnarDecimalBoolJIT(b *testing.B) {
	const rows = 65536
	snap, schema := buildDecimalBoolSnapshot(b, rows)

	benchPair := func(name, sql string, runJIT func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) (bool, error), runFB func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) error) {
		b.Run(name, func(b *testing.B) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				b.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			p, err := stmt.q.compiled()
			if err != nil {
				b.Fatalf("compiled: %v", err)
			}
			ex := &Exec{}
			ex.Options.Workers = 1
			ex.Result.beginResultBudget(-1, -1)
			ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
			defer ex.Release()
			var sc fileColumnarScratch
			projCols := p.buildColumnarProjection(schema.Columns, &sc)

			b.Run("JIT", func(b *testing.B) {
				// Warm VCSD cache + compiled kernel.
				ok, err := runJIT(p, ex, &sc, projCols)
				if err != nil || !ok {
					b.Fatalf("JIT warm failed: ok=%v err=%v", ok, err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					ex.Result.RowCount = 0
					ex.Result.fileData.reset()
					ok, err := runJIT(p, ex, &sc, projCols)
					if err != nil || !ok {
						b.Fatalf("JIT failed: ok=%v err=%v", ok, err)
					}
				}
			})

			b.Run("Fallback", func(b *testing.B) {
				if err := runFB(p, ex, &sc, projCols); err != nil {
					b.Fatalf("Fallback warm failed: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					ex.Result.RowCount = 0
					ex.Result.fileData.reset()
					if err := runFB(p, ex, &sc, projCols); err != nil {
						b.Fatalf("Fallback failed: %v", err)
					}
				}
			})
		})
	}

	stats := ExecStats{Workers: 1, RowsTotal: snap.Len()}
	defaultFB := func(p *plan, ex *Exec, sc *fileColumnarScratch, _ []int) error {
		return p.runFileColumnarFallback(ex, snap, sc, stats)
	}
	benchPair("MultiAgg",
		`SELECT COUNT(*), SUM(amount), AVG(amount), MIN(price), MAX(price) FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99`,
		func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) (bool, error) {
			return p.tryRunFileColumnarMultiAggJIT(ex, snap, projCols, sc, stats)
		},
		defaultFB,
	)
	benchPair("GroupBy",
		`SELECT price_tier, COUNT(*), SUM(amount), AVG(amount) FROM t WHERE is_active = true GROUP BY price_tier ORDER BY SUM(amount) DESC LIMIT 10`,
		func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) (bool, error) {
			return p.tryRunFileColumnarGroupMultiAggJIT(ex, snap, projCols, sc, stats)
		},
		func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) error {
			sc.groups.reset()
			err := snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				return p.processColumnarGroupBatch(sc, bt, &sc.groups, p.where, &sc.pred, nil, &sc.hashes, &sc.aggOps)
			})
			if err != nil {
				return err
			}
			_, err = p.materializeColumnarGroups(ex, sc)
			return err
		},
	)
	benchPair("TopK",
		`SELECT id, price, amount, is_active, status FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99 ORDER BY price DESC LIMIT 20`,
		func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) (bool, error) {
			return p.tryRunFileColumnarTopNJIT(ex, snap, projCols, sc, stats)
		},
		defaultFB,
	)
	benchPair("Projection",
		`SELECT id, price, amount, is_active, opt_flag, status FROM t WHERE is_active = true AND status = 'paid' AND price >= 19.99 LIMIT 100`,
		func(p *plan, ex *Exec, sc *fileColumnarScratch, projCols []int) (bool, error) {
			return p.tryRunFileColumnarProjectionJIT(ex, snap, projCols, sc, stats, 100)
		},
		defaultFB,
	)
}

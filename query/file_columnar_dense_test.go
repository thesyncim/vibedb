package query_test

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestFileColumnarLocalDenseAndPostOrderEdgeCases(t *testing.T) {
	colFile, err := os.OpenFile(filepath.Join(t.TempDir(), "orders_col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("os.OpenFile(col): %v", err)
	}
	t.Cleanup(func() { _ = colFile.Close() })
	colColl, err := durable.Create(colFile, durable.Options{})
	if err != nil {
		t.Fatalf("durable.Create(col): %v", err)
	}
	t.Cleanup(func() { _ = colColl.Close() })

	docFile, err := os.OpenFile(filepath.Join(t.TempDir(), "orders_doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("os.OpenFile(doc): %v", err)
	}
	t.Cleanup(func() { _ = docFile.Close() })
	docColl, err := durable.Create(docFile, durable.Options{})
	if err != nil {
		t.Fatalf("durable.Create(doc): %v", err)
	}
	t.Cleanup(func() { _ = docColl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "customer_id", Type: columnbatch.TypeInt64},
		{Name: "sparse_id", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeFloat64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "flag", Type: columnbatch.TypeBool},
	}

	// Build 2 batches with different local region dictionaries, negative int64
	// status keys, NULL keys, and NULL aggregate values so both local-dense and
	// post-order dense/sparse/general paths are exercised thoroughly.
	batchRegions := [][]string{
		{"us-east", "eu-west", "ap-south"},
		{"eu-west", "ca-central", "sa-east"},
	}

	const rowsPerBatch = 150
	var docKeys [][]byte
	var docVals [][]byte
	for bi, regs := range batchRegions {
		b := columnbatch.GetBatch()
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			id := int64(bi*rowsPerBatch + i + 1)
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(id))
			keys = append(keys, append([]byte(nil), kb[:]...))

			b.Cols[0].AppendInt64(id)
			var statusJSON, regionJSON, custJSON, sparseJSON, amtJSON, qtyJSON, flagJSON string
			if i%23 == 0 {
				b.Cols[1].AppendNull()
				statusJSON = "null"
			} else {
				st := int64((i % 7) - 3) // -3 .. +3
				b.Cols[1].AppendInt64(st)
				statusJSON = fmt.Sprintf("%d", st)
			}
			if i%19 == 0 {
				b.Cols[2].AppendNull()
				regionJSON = "null"
			} else {
				rg := regs[i%len(regs)]
				b.Cols[2].AppendString(rg)
				regionJSON = fmt.Sprintf("%q", rg)
			}
			if i%29 == 0 {
				b.Cols[3].AppendNull()
				b.Cols[4].AppendNull()
				custJSON = "null"
				sparseJSON = "null"
			} else {
				cid := int64(i % 25)
				sid := cid * 50000 // span > columnarDenseMaxSpan -> sparse path
				b.Cols[3].AppendInt64(cid)
				b.Cols[4].AppendInt64(sid)
				custJSON = fmt.Sprintf("%d", cid)
				sparseJSON = fmt.Sprintf("%d", sid)
			}
			if i%31 == 0 {
				b.Cols[5].AppendNull()
				amtJSON = "null"
			} else {
				amt := float64((i*37+bi*13)%500+1) / 4.0 // exact binary fractions (.0, .25, .5, .75)
				b.Cols[5].AppendFloat64(amt)
				amtJSON = fmt.Sprintf("%g", amt)
			}
			if i%37 == 0 {
				b.Cols[6].AppendNull()
				qtyJSON = "null"
			} else {
				qty := int64((i%11 + 1) * (bi + 1))
				b.Cols[6].AppendInt64(qty)
				qtyJSON = fmt.Sprintf("%d", qty)
			}
			fl := i%2 == 0
			b.Cols[7].AppendBool(fl)
			if fl {
				flagJSON = "true"
			} else {
				flagJSON = "false"
			}

			doc := fmt.Sprintf(
				`{"id":%d,"status":%s,"region":%s,"customer_id":%s,"sparse_id":%s,"amount":%s,"qty":%s,"flag":%s}`,
				id, statusJSON, regionJSON, custJSON, sparseJSON, amtJSON, qtyJSON, flagJSON,
			)
			docKeys = append(docKeys, append([]byte(nil), kb[:]...))
			docVals = append(docVals, []byte(doc))
		}
		b.Rows = rowsPerBatch
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatches(%d): %v", bi, err)
		}
		columnbatch.PutBatch(b)
	}
	for start := 0; start < len(docKeys); start += 64 {
		end := start + 64
		if end > len(docKeys) {
			end = len(docKeys)
		}
		if err := docColl.Update(func(wb *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				if err := wb.Put(docKeys[i], docVals[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("docColl.Update(%d..%d): %v", start, end, err)
		}
	}

	colSnap, err := colColl.Snapshot()
	if err != nil {
		t.Fatalf("colColl.Snapshot: %v", err)
	}
	defer func() { _ = colSnap.Close() }()
	docSnap, err := docColl.Snapshot()
	if err != nil {
		t.Fatalf("docColl.Snapshot: %v", err)
	}
	defer func() { _ = docSnap.Close() }()

	schema := &query.ColumnarSchema{
		Columns: []string{"id", "status", "region", "customer_id", "sparse_id", "amount", "qty", "flag"},
	}
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	formatResult := func(r *query.Result) (string, [][]string) {
		hdr := ""
		for ci, c := range r.Columns {
			if ci > 0 {
				hdr += ","
			}
			hdr += c.Header
		}
		rows := make([][]string, r.RowCount)
		for row := 0; row < r.RowCount; row++ {
			line := make([]string, len(r.Columns))
			for ci := range r.Columns {
				cell := r.Columns[ci].Cells[row]
				line[ci] = cell.String()
			}
			rows[row] = line
		}
		return hdr, rows
	}

	queries := []struct {
		name string
		sql  string
		args []any
	}{
		{"LowCardStatusRegion", `SELECT status, region, COUNT(*), SUM(amount), AVG(qty), MIN(qty), MAX(qty) FROM orders GROUP BY status, region ORDER BY status, region`, nil},
		{"LowCardFiltered", `SELECT status, region, COUNT(*), SUM(amount), AVG(qty) FROM orders WHERE status >= -1 AND flag = true GROUP BY status, region ORDER BY status, region`, nil},
		{"LowCardPostOrderTop5", `SELECT status, region, COUNT(*), SUM(amount) FROM orders GROUP BY status, region ORDER BY SUM(amount) DESC, status ASC, region ASC LIMIT 5`, nil},
		{"LowCardPostOrderOffset", `SELECT status, region, COUNT(*), SUM(amount) FROM orders GROUP BY status, region ORDER BY SUM(amount) DESC, status ASC, region ASC LIMIT 5 OFFSET 4`, nil},
		{"LowCardAvgI64Order", `SELECT status, region, AVG(qty) FROM orders GROUP BY status, region ORDER BY AVG(qty) DESC, status ASC, region ASC LIMIT 6`, nil},
		{"DensePostOrderTop5", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 5`, nil},
		{"DensePostOrderAsc", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) ASC, customer_id DESC LIMIT 5`, nil},
		{"DensePostOrderCount", `SELECT customer_id, COUNT(*) FROM orders GROUP BY customer_id ORDER BY COUNT(*) DESC, customer_id ASC LIMIT 5`, nil},
		{"DensePostOrderLimit0", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 0`, nil},
		{"DensePostOrderOffsetPastEnd", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 5 OFFSET 999`, nil},
		{"DensePostOrderNullsFirst", `SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC NULLS FIRST, customer_id ASC NULLS FIRST LIMIT 6`, nil},
		{"DensePostOrderAliasHeaders", `SELECT customer_id AS cid, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY total DESC, cid ASC LIMIT 5`, nil},
		{"SparsePostOrderTop5", `SELECT sparse_id, COUNT(*), SUM(amount) FROM orders GROUP BY sparse_id ORDER BY SUM(amount) DESC, sparse_id ASC LIMIT 5`, nil},
		{"SparsePostOrderOffset", `SELECT sparse_id, COUNT(*), SUM(amount) FROM orders GROUP BY sparse_id ORDER BY SUM(amount) DESC, sparse_id ASC LIMIT 4 OFFSET 3`, nil},
		{"ParamLimitOffset1", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT ? OFFSET ?`, []any{int64(4), int64(2)}},
		{"HavingNotPushedDown", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id HAVING COUNT(*) > 5 ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 5`, nil},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			var colExec, docExec query.Exec
			defer colExec.Release()
			defer docExec.Release()
			colExec.Options.Workers = 4

			if _, err := stmt.RunInto(&colExec, colSrc, tc.args); err != nil {
				t.Fatalf("col RunInto: %v", err)
			}
			if _, err := stmt.RunInto(&docExec, docSrc, tc.args); err != nil {
				t.Fatalf("doc RunInto: %v", err)
			}
			colHdr, colRows := formatResult(&colExec.Result)
			docHdr, docRows := formatResult(&docExec.Result)
			if colHdr != docHdr {
				t.Fatalf("headers mismatch: col=%q doc=%q", colHdr, docHdr)
			}
			if len(colRows) != len(docRows) {
				t.Fatalf("row count mismatch: col=%d doc=%d", len(colRows), len(docRows))
			}
			for i := range colRows {
				for j := range colRows[i] {
					// amount is a float64 column, so its SUM is float8 there and
					// numeric over the JSON documents: equal values, different
					// display scales.
					if colRows[i][j] != docRows[i][j] &&
						!(amountColumn(strings.Split(colHdr, ",")[j]) &&
							sameDecimalValue(colRows[i][j], docRows[i][j])) {
						t.Fatalf("row %d col %d mismatch: col=%q doc=%q\ncolRow=%v\ndocRow=%v",
							i, j, colRows[i][j], docRows[i][j], colRows[i], docRows[i])
					}
				}
			}
		})
	}

	// Verify ResultRows budget enforcement on post-ordered columnar result.
	t.Run("PostOrderResultRowsBudget", func(t *testing.T) {
		stmt, err := query.PrepareStatement(`SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 10`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var exec query.Exec
		defer exec.Release()
		exec.Options.ResultRows = 3
		_, err = stmt.RunInto(&exec, colSrc, nil)
		if err == nil {
			t.Fatalf("expected ResultBudgetError when ResultRows=3 and LIMIT=10")
		}
	})

	// Regression test: reusing the same Exec + prepared Statement across a
	// post-ordered columnar source followed by a non-columnar FromFile source
	// must NOT leak Workspace.columnarGroupOrdered into the second run.
	t.Run("ExecReuseColumnarThenDoc", func(t *testing.T) {
		stmt, err := query.PrepareStatement(`SELECT customer_id AS cid, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY total DESC, cid ASC LIMIT 5`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var sharedExec query.Exec
		defer sharedExec.Release()
		sharedExec.Options.Workers = 4

		if _, err := stmt.RunInto(&sharedExec, colSrc, nil); err != nil {
			t.Fatalf("col RunInto: %v", err)
		}
		colHdr, colRows := formatResult(&sharedExec.Result)

		if _, err := stmt.RunInto(&sharedExec, docSrc, nil); err != nil {
			t.Fatalf("doc RunInto on reused Exec: %v", err)
		}
		docHdr, docRows := formatResult(&sharedExec.Result)

		if colHdr != docHdr {
			t.Fatalf("headers mismatch after Exec reuse: col=%q doc=%q", colHdr, docHdr)
		}
		if len(colRows) != len(docRows) {
			t.Fatalf("row count mismatch after Exec reuse: col=%d doc=%d", len(colRows), len(docRows))
		}
		for i := range colRows {
			for j := range colRows[i] {
				// Column 2 is SUM(amount), float8 over the columnar source.
				if colRows[i][j] != docRows[i][j] && !(j == 2 && sameDecimalValue(colRows[i][j], docRows[i][j])) {
					t.Fatalf("row %d col %d mismatch after Exec reuse: col=%q doc=%q", i, j, colRows[i][j], docRows[i][j])
				}
			}
		}
	})
}

func TestFileColumnarLocalDenseOverflowAndFloatSpecials(t *testing.T) {
	t.Run("Int64OverflowSingleAndCrossBatch", func(t *testing.T) {
		dir := t.TempDir()
		colFile, err := os.OpenFile(filepath.Join(dir, "col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		defer func() { _ = colFile.Close() }()
		colColl, err := durable.Create(colFile, durable.Options{})
		if err != nil {
			t.Fatalf("create col: %v", err)
		}
		defer func() { _ = colColl.Close() }()

		docFile, err := os.OpenFile(filepath.Join(dir, "doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open doc: %v", err)
		}
		defer func() { _ = docFile.Close() }()
		docColl, err := durable.Create(docFile, durable.Options{})
		if err != nil {
			t.Fatalf("create doc: %v", err)
		}
		defer func() { _ = docColl.Close() }()

		specs := []columnbatch.ColSpec{
			{Name: "status", Type: columnbatch.TypeInt64},
			{Name: "region", Type: columnbatch.TypeBytes},
			{Name: "qty", Type: columnbatch.TypeInt64},
		}

		type rowSpec struct {
			status int64
			region string
			qty    int64
		}
		batches := [][]rowSpec{
			// Batch 0: group (1, "us") overflows within a single batch; group (2, "eu")
			// stays within int64 in batch 0 and overflows on cross-batch merge in batch 1.
			{
				{1, "us", math.MaxInt64 - 10},
				{1, "us", 100},
				{2, "eu", math.MaxInt64 - 5},
				{3, "ap", 42},
			},
			{
				{2, "eu", 50},
				{3, "ap", 58},
			},
		}

		id := uint64(1)
		for bi, rows := range batches {
			b := columnbatch.GetBatch()
			b.ResetSchema(specs...)
			keys := make([][]byte, 0, len(rows))
			if err := docColl.Update(func(wb *durable.WriteBatch) error {
				for _, r := range rows {
					var kb [8]byte
					binary.BigEndian.PutUint64(kb[:], id)
					id++
					keys = append(keys, append([]byte(nil), kb[:]...))
					b.Cols[0].AppendInt64(r.status)
					b.Cols[1].AppendBytes([]byte(r.region))
					b.Cols[2].AppendInt64(r.qty)
					doc := fmt.Sprintf(`{"status":%d,"region":%q,"qty":%d}`, r.status, r.region, r.qty)
					if err := wb.Put(kb[:], []byte(doc)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				columnbatch.PutBatch(b)
				t.Fatalf("doc update(%d): %v", bi, err)
			}
			b.Rows = len(rows)
			if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
				columnbatch.PutBatch(b)
				t.Fatalf("PutColumnarBatches(%d): %v", bi, err)
			}
			columnbatch.PutBatch(b)
		}

		colSnap, err := colColl.Snapshot()
		if err != nil {
			t.Fatalf("colSnap: %v", err)
		}
		defer func() { _ = colSnap.Close() }()
		docSnap, err := docColl.Snapshot()
		if err != nil {
			t.Fatalf("docSnap: %v", err)
		}
		defer func() { _ = docSnap.Close() }()

		schema := &query.ColumnarSchema{Columns: []string{"status", "region", "qty"}}
		stmt, err := query.PrepareStatement(`SELECT status, region, COUNT(*), SUM(qty) FROM orders GROUP BY status, region ORDER BY status ASC, region ASC`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var colExec, docExec query.Exec
		defer colExec.Release()
		defer docExec.Release()
		colExec.Options.Workers = 2

		if _, err := stmt.RunInto(&colExec, query.FromFileColumnar(colSnap, schema), nil); err != nil {
			t.Fatalf("col RunInto: %v", err)
		}
		if _, err := stmt.RunInto(&docExec, query.FromFile(docSnap), nil); err != nil {
			t.Fatalf("doc RunInto: %v", err)
		}
		if colExec.Result.RowCount != docExec.Result.RowCount {
			t.Fatalf("row count mismatch: col=%d doc=%d", colExec.Result.RowCount, docExec.Result.RowCount)
		}
		for row := 0; row < colExec.Result.RowCount; row++ {
			for ci := range colExec.Result.Columns {
				got := colExec.Result.Columns[ci].Cells[row].String()
				want := docExec.Result.Columns[ci].Cells[row].String()
				if got != want {
					t.Fatalf("row %d col %d mismatch: col=%q doc=%q", row, ci, got, want)
				}
			}
		}
	})

	t.Run("PostOrderFloatNaNInfNegZero", func(t *testing.T) {
		dir := t.TempDir()
		colFile, err := os.OpenFile(filepath.Join(dir, "col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		defer func() { _ = colFile.Close() }()
		colColl, err := durable.Create(colFile, durable.Options{})
		if err != nil {
			t.Fatalf("create col: %v", err)
		}
		defer func() { _ = colColl.Close() }()

		specs := []columnbatch.ColSpec{
			{Name: "customer_id", Type: columnbatch.TypeInt64},
			{Name: "amount", Type: columnbatch.TypeFloat64},
		}
		rows := []struct {
			cid int64
			amt float64
		}{
			{1, math.Copysign(0, -1)}, // -0.0
			{2, 0.0},                  // +0.0
			{3, math.Inf(1)},          // +Inf
			{4, math.Inf(-1)},         // -Inf
			{5, math.NaN()},           // NaN (sorts greatest in ASC, first in DESC)
			{6, 100.5},
		}
		b := columnbatch.GetBatch()
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, len(rows))
		for i, r := range rows {
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(i+1))
			keys = append(keys, append([]byte(nil), kb[:]...))
			b.Cols[0].AppendInt64(r.cid)
			b.Cols[1].AppendFloat64(r.amt)
		}
		b.Rows = len(rows)
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatches: %v", err)
		}
		columnbatch.PutBatch(b)

		colSnap, err := colColl.Snapshot()
		if err != nil {
			t.Fatalf("colSnap: %v", err)
		}
		defer func() { _ = colSnap.Close() }()
		schema := &query.ColumnarSchema{Columns: []string{"customer_id", "amount"}}

		// DESC LIMIT 3 exercises fastSumDesc fast-reject against NaN / +Inf / finite.
		// Expected DESC order: cid 5 (NaN), cid 3 (+Inf), cid 6 (100.5).
		stmtDesc, err := query.PrepareStatement(`SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 3`)
		if err != nil {
			t.Fatalf("PrepareStatement DESC: %v", err)
		}
		var exec query.Exec
		defer exec.Release()
		if _, err := stmtDesc.RunInto(&exec, query.FromFileColumnar(colSnap, schema), nil); err != nil {
			t.Fatalf("RunInto DESC: %v", err)
		}
		wantDesc := []string{"5", "3", "6"}
		if exec.Result.RowCount != len(wantDesc) {
			t.Fatalf("DESC row count=%d, want %d", exec.Result.RowCount, len(wantDesc))
		}
		for i, want := range wantDesc {
			if got := exec.Result.Columns[0].Cells[i].String(); got != want {
				t.Fatalf("DESC row %d cid=%q, want %q", i, got, want)
			}
		}

		// ASC LIMIT 3: expected cid 4 (-Inf), cid 1 (-0.0, tie-broken by cid ASC), cid 2 (+0.0).
		stmtAsc, err := query.PrepareStatement(`SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) ASC, customer_id ASC LIMIT 3`)
		if err != nil {
			t.Fatalf("PrepareStatement ASC: %v", err)
		}
		if _, err := stmtAsc.RunInto(&exec, query.FromFileColumnar(colSnap, schema), nil); err != nil {
			t.Fatalf("RunInto ASC: %v", err)
		}
		wantAsc := []string{"4", "1", "2"}
		if exec.Result.RowCount != len(wantAsc) {
			t.Fatalf("ASC row count=%d, want %d", exec.Result.RowCount, len(wantAsc))
		}
		for i, want := range wantAsc {
			if got := exec.Result.Columns[0].Cells[i].String(); got != want {
				t.Fatalf("ASC row %d cid=%q, want %q", i, got, want)
			}
		}
	})
}

// amountColumn reports a SUM over the float64 amount column, by header or
// by its alias.
func amountColumn(header string) bool {
	return strings.Contains(header, "amount") || header == "total"
}

func sameDecimalValue(a, b string) bool {
	x, okA := new(big.Rat).SetString(a)
	y, okB := new(big.Rat).SetString(b)
	return okA && okB && x.Cmp(y) == 0
}

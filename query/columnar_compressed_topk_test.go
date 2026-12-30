package query

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func makeTopKTestSnap(t testing.TB, name string, n int) (*durable.Snapshot, *ColumnarSchema, *store.Segment, func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".vjc")
	spec := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "score_for", Type: columnbatch.TypeInt64},
		{Name: "ts_dod", Type: columnbatch.TypeInt64},
		{Name: "price_alp", Type: columnbatch.TypeFloat64},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "payload", Type: columnbatch.TypeBytes},
	}
	tbl, f := openExecTestTable(t, path, spec)
	statuses := []string{"paid", "pending", "refunded", "paid"}
	regions := []string{"eu-west", "eu-central", "us-east", "ap-south", "sa-east", "af-south"}
	var seg store.Segment

	stripeSize := n
	dod := int64(1_700_000_000_000)
	for start := 0; start < n; start += stripeSize {
		end := min(start+stripeSize, n)
		cnt := end - start
		var wb columnbatch.WideBatch
		wb.ResetSchema(spec...)
		nw := columnbatch.NullWords(cnt)
		for ci := range wb.Cols {
			wb.Cols[ci].Nulls = make([]uint64, nw)
			wb.Cols[ci].Rows = cnt
			switch spec[ci].Type {
			case columnbatch.TypeInt64:
				wb.Cols[ci].I64 = make([]int64, cnt)
			case columnbatch.TypeFloat64:
				wb.Cols[ci].F64 = make([]float64, cnt)
			case columnbatch.TypeBytes:
				wb.Cols[ci].Refs = make([]uint64, cnt)
			}
		}
		wb.Rows = cnt
		rowKeys := make([][]byte, cnt)
		setStr := func(ci, lr int, s string) {
			off := len(wb.Cols[ci].Arena)
			wb.Cols[ci].Arena = append(wb.Cols[ci].Arena, s...)
			wb.Cols[ci].Refs[lr] = columnbatch.PackRef(off, len(s))
		}
		for lr := range cnt {
			g := start + lr
			rk := make([]byte, 8)
			binary.BigEndian.PutUint64(rk, uint64(g+1))
			rowKeys[lr] = rk

			st := statuses[g%len(statuses)]
			sc := int64(100 + (uint64(g)*2654435761)%9000)
			dod += 10_000_000 + int64(g%5)
			if g%1000 == 500 {
				dod += 1_000_000_000_000
			}
			pr := float64((uint64(g)*2654435761)%5000) * 0.25
			reg := regions[int((uint64(g)*2654435761)%uint64(len(regions)))]
			pay := "payload-row"

			wb.Cols[0].I64[lr] = int64(g + 1)
			setStr(1, lr, st)
			wb.Cols[2].I64[lr] = sc
			wb.Cols[3].I64[lr] = dod
			wb.Cols[4].F64[lr] = pr
			setStr(5, lr, reg)
			setStr(6, lr, pay)

			doc := map[string]any{
				"id":        int64(g + 1),
				"status":    st,
				"score_for": sc,
				"ts_dod":    dod,
				"price_alp": pr,
				"region":    reg,
				"payload":   pay,
			}
			if g%19 == 0 {
				wb.Cols[2].SetNull(lr)
				doc["score_for"] = nil
			}
			if g%23 == 0 {
				wb.Cols[4].SetNull(lr)
				doc["price_alp"] = nil
			}
			if g%29 == 0 {
				wb.Cols[5].SetNull(lr)
				doc["region"] = nil
			}
			if g == 73 {
				wb.Cols[4].F64[lr] = math.Inf(1)
			}
			if g == 109 {
				wb.Cols[4].F64[lr] = math.Inf(-1)
			}
			if g != 73 && g != 109 {
				raw, err := json.Marshal(doc)
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				if _, err := seg.Append(raw); err != nil {
					t.Fatalf("append: %v", err)
				}
			}
		}
		if err := tbl.PutColumnarWideBatch(rowKeys, &wb, nil, nil); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatalf("put %s: %v", name, err)
		}
	}
	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("snapshot %s: %v", name, err)
	}
	schema := &ColumnarSchema{
		Columns: []string{"id", "status", "score_for", "ts_dod", "price_alp", "region", "payload"},
		Types: []columnbatch.ColType{
			columnbatch.TypeInt64,
			columnbatch.TypeBytes,
			columnbatch.TypeInt64,
			columnbatch.TypeInt64,
			columnbatch.TypeFloat64,
			columnbatch.TypeBytes,
			columnbatch.TypeBytes,
		},
	}
	return snap, schema, &seg, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func topKCollectRows(t *testing.T, cur Cursor, nCols int) [][]Cell {
	t.Helper()
	var out [][]Cell
	for cur.Next() {
		row := make([]Cell, nCols)
		for i := range row {
			c := cur.Cell(i)
			if c.kind == TypeString {
				row[i] = Cell{kind: TypeString, text: string([]byte(c.text))}
			} else {
				row[i] = c
			}
		}
		out = append(out, row)
	}
	return out
}

func topKCellEqual(a, b Cell) bool {
	if a.kind != b.kind {
		return false
	}
	switch a.kind {
	case TypeNull:
		return true
	case TypeBool:
		return a.word == b.word
	case TypeString:
		return a.text == b.text
	case TypeNumber:
		ai, aok := a.Int64()
		bi, bok := b.Int64()
		if aok && bok {
			return ai == bi
		}
		af, afo := a.Float64()
		bf, bfo := b.Float64()
		if !afo || !bfo {
			return false
		}
		if math.IsNaN(af) && math.IsNaN(bf) {
			return true
		}
		return af == bf
	default:
		return a.text == b.text && a.word == b.word
	}
}

func TestCompressedTopKParity(t *testing.T) {
	snap, schema, seg, closeSnap := makeTopKTestSnap(t, "topk_parity", 12288)
	defer closeSnap()

	// Reference comparison against decoded store.Segment.
	queries := []string{
		`SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for DESC LIMIT 10`,
		`SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for ASC LIMIT 10`,
		`SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for DESC NULLS FIRST LIMIT 10`,
		`SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for ASC NULLS LAST LIMIT 10`,
		`SELECT id, ts_dod, payload FROM t WHERE status = 'paid' ORDER BY ts_dod DESC LIMIT 10`,
		`SELECT id, ts_dod, payload FROM t WHERE status = 'paid' ORDER BY ts_dod ASC LIMIT 10`,
		`SELECT id, region, payload FROM t WHERE status = 'paid' ORDER BY region DESC LIMIT 10`,
		`SELECT id, region, payload FROM t WHERE status = 'paid' ORDER BY region ASC NULLS FIRST LIMIT 10`,
		`SELECT id, score_for, payload FROM t ORDER BY score_for DESC LIMIT 10`,
		`SELECT id, ts_dod, payload FROM t ORDER BY ts_dod DESC LIMIT 10`,
		`SELECT id, price_alp, payload FROM t WHERE status = 'refunded' ORDER BY price_alp DESC LIMIT 10`,
		`SELECT id, price_alp, payload FROM t WHERE status = 'refunded' ORDER BY price_alp ASC LIMIT 10`,
		`SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for DESC LIMIT 1`,
		`SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for DESC LIMIT 64`,
	}

	for _, sqlText := range queries {
		t.Run(sqlText, func(t *testing.T) {
			q, err := PrepareStatement(sqlText)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			var execCol, execRef Exec
			curCol, err := q.RunInto(&execCol, FromFileColumnar(snap, schema), nil)
			if err != nil {
				t.Fatalf("columnar run: %v", err)
			}
			got := topKCollectRows(t, curCol, 3)
			cs := execCol.ColumnarCompressedStats()
			if cs.FullColumnsDecoded != 0 || (cs.DirectEncodedAggStripes == 0 && cs.BlocksSkippedMinMax == 0) {
				t.Fatalf("expected compressed Top-K fast path (FullColumnsDecoded==0), got %+v", cs)
			}

			curRef, err := q.RunInto(&execRef, FromSegment(seg), nil)
			if err != nil {
				t.Fatalf("ref run: %v", err)
			}
			want := topKCollectRows(t, curRef, 3)
			if len(got) != len(want) {
				t.Fatalf("row count got=%d want=%d", len(got), len(want))
			}
			for i := range got {
				if !topKCellEqual(got[i][1], want[i][1]) {
					t.Fatalf("row %d key mismatch: got=%v want=%v", i, got[i][1], want[i][1])
				}
			}
		})
	}
}

func BenchmarkCompressedTopK(b *testing.B) {
	var tb testing.T
	snap, schema, _, closeSnap := makeTopKTestSnap(&tb, "bench_topk", 16384)
	defer closeSnap()

	cases := []struct {
		name string
		sql  string
	}{
		{"Filtered_DeltaFOR_Limit10", `SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for DESC LIMIT 10`},
		{"Filtered_DoD_Limit10", `SELECT id, ts_dod, payload FROM t WHERE status = 'paid' ORDER BY ts_dod DESC LIMIT 10`},
		{"Filtered_DictBytes_Limit10", `SELECT id, region, payload FROM t WHERE status = 'paid' ORDER BY region DESC LIMIT 10`},
		{"Filtered_ALP_Limit10", `SELECT id, price_alp, payload FROM t WHERE status = 'paid' ORDER BY price_alp DESC LIMIT 10`},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			var exec Exec
			exec.Options.Workers = 1
			if _, err := q.RunInto(&exec, FromFileColumnar(snap, schema), nil); err != nil {
				b.Fatal(err)
			}
			cs := exec.ColumnarCompressedStats()
			if cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
				b.Fatalf("expected compressed Top-K, got %+v", cs)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for b.Loop() {
				cur, err := q.RunInto(&exec, FromFileColumnar(snap, schema), nil)
				if err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
			}
		})
	}
}

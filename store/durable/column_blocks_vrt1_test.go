package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/orderedkey"
)

func TestVisitVRT1FixedInt64ColumnsParityAndZeroAllocs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vrt1_planes.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{
		Durability:        DurabilitySync,
		RecoveryJournal:   true,
		MaxBatchDocuments: 256,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "grp", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
		{Name: "body", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	tbl.SetTypedTupleSchema(schema)

	const totalRows = 1024
	type seedRow struct {
		key []byte
		doc []byte
	}
	rows := make([]seedRow, totalRows)
	wantGrp := make([]int64, totalRows)
	wantVal := make([]int64, totalRows)
	wantValNull := make([]bool, totalRows)
	var encBuf []byte
	for i := range totalRows {
		id := int64(i + 1)
		grp := id % 16
		val := id * 37
		isNull := i%17 == 0
		wantGrp[i] = grp
		wantVal[i] = val
		wantValNull[i] = isNull
		body := fmt.Sprintf("row-%06d-payload-alpha-beta-gamma-%d", id, id%7)
		vals := []TypedValue{
			{Kind: TypedColInt64, Int64: id},
			{Kind: TypedColInt64, Int64: grp},
			{Kind: TypedColInt64, Int64: val, Null: isNull},
			{Kind: TypedColText, Text: []byte(body)},
		}
		enc, eerr := EncodeTypedTupleInto(encBuf[:0], schema, vals)
		if eerr != nil {
			t.Fatal(eerr)
		}
		encBuf = enc
		rows[i] = seedRow{
			key: orderedkey.AppendInt64Ascending(nil, id),
			doc: append([]byte(nil), enc...),
		}
	}
	for start := 0; start < totalRows; start += 128 {
		end := min(start+128, totalRows)
		if err := PutBatch(tbl, rows[start:end], func(r seedRow) ([]byte, []byte) { return r.key, r.doc }); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	var sc VRT1PlaneStreamScratch
	colIdxs := []int{1, 2} // grp, val
	seen := 0
	gotRows, handled, err := snap.VisitVRT1FixedInt64Columns(
		schema, colIdxs, &sc,
		func(n int, cols [][]int64, nulls [][]bool) error {
			for r := range n {
				idx := seen + r
				if nulls[0][r] {
					return fmt.Errorf("row %d grp unexpectedly null", idx)
				}
				if cols[0][r] != wantGrp[idx] {
					return fmt.Errorf("row %d grp got=%d want=%d", idx, cols[0][r], wantGrp[idx])
				}
				if nulls[1][r] != wantValNull[idx] {
					return fmt.Errorf("row %d val null got=%v want=%v", idx, nulls[1][r], wantValNull[idx])
				}
				if !nulls[1][r] && cols[1][r] != wantVal[idx] {
					return fmt.Errorf("row %d val got=%d want=%d", idx, cols[1][r], wantVal[idx])
				}
			}
			seen += n
			return nil
		},
	)
	if err != nil {
		t.Fatalf("VisitVRT1FixedInt64Columns err: %v", err)
	}
	if !handled || gotRows != totalRows || seen != totalRows {
		t.Fatalf("VisitVRT1FixedInt64Columns handled=%v gotRows=%d seen=%d want=%d", handled, gotRows, seen, totalRows)
	}

	// Warm streaming must allocate 0 B/0.
	var totalSum int64
	if a := alloctest.PerRun(20, func() {
		totalSum = 0
		r, h, verr := snap.VisitVRT1FixedInt64Columns(
			schema, colIdxs, &sc,
			func(n int, cols [][]int64, nulls [][]bool) error {
				for i := range n {
					if !nulls[1][i] {
						totalSum += cols[1][i]
					}
				}
				return nil
			},
		)
		if verr != nil || !h || r != totalRows {
			t.Fatalf("warm visit: r=%d h=%v err=%v", r, h, verr)
		}
	}); a != 0 {
		t.Fatalf("VisitVRT1FixedInt64Columns warm allocs = %.2f, want 0", a)
	}
	if totalSum == 0 {
		t.Fatal("expected non-zero sum")
	}
}

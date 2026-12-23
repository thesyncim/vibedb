package driver

import (
	sqldriver "database/sql/driver"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestSota4ClosedSnapSet(t *testing.T) {
	snaps := make([]*durable.Snapshot, 20)
	for i := range snaps {
		snaps[i] = new(durable.Snapshot)
	}
	var set closedSnapSet
	for i, s := range snaps {
		if !set.add(s) {
			t.Fatalf("snap %d reported duplicate on first insert", i)
		}
		if set.add(s) {
			t.Fatalf("snap %d not detected as duplicate", i)
		}
	}
	for i, s := range snaps {
		if set.add(s) {
			t.Fatalf("snap %d re-inserted after overflow", i)
		}
	}
}

func TestSota4ReleaseSnapshotsZeroAllocs(t *testing.T) {
	for _, n := range []int{1, 4, 8} {
		snaps := make([]*durable.Snapshot, n)
		tables := make(map[string]*txTable, n)
		entries := make([]*txTable, n)
		for i := range n {
			snaps[i] = new(durable.Snapshot)
			tbl := &txTable{name: fmt.Sprintf("t%d", i), refreshSnapshot: snaps[i]}
			tables[tbl.name] = tbl
			entries[i] = tbl
		}
		tr := &tx{
			borrowedSnapshots: true,
			tables:            tables,
		}
		allocs := testing.AllocsPerRun(100, func() {
			tr.shellsKept = false
			for i, tbl := range entries {
				tbl.refreshSnapshot = snaps[i]
			}
			tr.releaseSnapshots()
		})
		if allocs != 0 {
			t.Fatalf("releaseSnapshots(%d tables) allocs = %v, want 0", n, allocs)
		}
	}
}

func TestSota4InlineSeenStrings(t *testing.T) {
	keys := make([]string, 40)
	for i := range keys {
		keys[i] = fmt.Sprintf("k-%d", i)
	}
	var set inlineSeenStrings
	for i, k := range keys {
		if !set.add(k) {
			t.Fatalf("key %d reported duplicate on first insert", i)
		}
		if set.add(k) {
			t.Fatalf("key %d not detected as duplicate", i)
		}
	}
	for i, k := range keys {
		if set.add(k) {
			t.Fatalf("key %d re-inserted after overflow", i)
		}
	}

	inline := keys[:16]
	allocs := testing.AllocsPerRun(100, func() {
		var s inlineSeenStrings
		for _, k := range inline {
			if !s.add(k) {
				t.Fatal("unexpected duplicate")
			}
		}
		for _, k := range inline {
			if s.add(k) {
				t.Fatal("missed duplicate")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("inlineSeenStrings(16 keys) allocs = %v, want 0", allocs)
	}
}

func TestSota4MergeSourceRowsAndEncode(t *testing.T) {
	cols := []string{"id", "name", "payload", "flag"}
	row := []sqldriver.Value{int64(42), "widget", []byte("plain-bytes-value"), true}
	got, err := encodeMergeSourceRowJSON(cols, row)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":42,"name":"widget","payload":"plain-bytes-value","flag":true}`
	if string(got) != want {
		t.Fatalf("encodeMergeSourceRowJSON = %s, want %s", got, want)
	}
	buf := make([]byte, 0, 128)
	allocs := testing.AllocsPerRun(100, func() {
		var err error
		buf, err = appendMergeSourceRowJSON(buf[:0], cols, row)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm appendMergeSourceRowJSON allocs = %v, want 0", allocs)
	}

	// Verify MergeSourceRows returns independent slices in exact order for both
	// field-built and whole-document rows.
	res := &query.Result{
		Columns:  make([]query.ResultColumn, 2),
		RowCount: 3,
	}
	idCells := make([]query.Cell, 3)
	nameCells := make([]query.Cell, 3)
	for i := range 3 {
		idCells[i], _ = query.ParseJSONCell([]byte(fmt.Sprint(i + 1)))
		nameCells[i], _ = query.ParseJSONCell([]byte(fmt.Sprintf(`"n%d"`, i+1)))
	}
	res.Columns[0] = query.ResultColumn{Header: "id", Cells: idCells}
	res.Columns[1] = query.ResultColumn{Header: "name", Cells: nameCells}
	cur, err := query.NewResultCursor(res)
	if err != nil {
		t.Fatal(err)
	}
	docs, err := MergeSourceRows(&cur, []string{"id", "name"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 3 {
		t.Fatalf("got %d docs, want 3", len(docs))
	}
	for i, d := range docs {
		expected := fmt.Sprintf(`{"id":%d,"name":"n%d"}`, i+1, i+1)
		if string(d) != expected {
			t.Fatalf("doc[%d] = %s, want %s", i, d, expected)
		}
		if cap(d) != len(d) {
			t.Fatalf("doc[%d] cap %d != len %d (must be capped)", i, cap(d), len(d))
		}
	}
}

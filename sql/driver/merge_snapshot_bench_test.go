package driver

import (
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func BenchmarkSota4ReleaseSnapshots1Table(b *testing.B) {
	snaps := []*durable.Snapshot{new(durable.Snapshot)}
	t := &tx{
		borrowedSnapshots: true,
		tables: testNameTable(map[string]*txTable{
			"t1": {name: "t1", refreshSnapshot: snaps[0]},
		}),
	}
	b.ReportAllocs()
	for b.Loop() {
		t.shellsKept = false
		t.tables.get("t1").refreshSnapshot = snaps[0]
		t.releaseSnapshots()
	}
}

func BenchmarkSota4ReleaseSnapshots4Tables(b *testing.B) {
	var snaps [4]*durable.Snapshot
	tables := newNameTable[*txTable](4)
	for i := range snaps {
		snaps[i] = new(durable.Snapshot)
		name := fmt.Sprintf("t%d", i)
		tables.set(name, &txTable{name: name, refreshSnapshot: snaps[i]})
	}
	t := &tx{
		borrowedSnapshots: true,
		tables:            tables,
	}
	b.ReportAllocs()
	for b.Loop() {
		t.shellsKept = false
		for i := range snaps {
			tables.get(fmt.Sprintf("t%d", i)).refreshSnapshot = snaps[i]
		}
		t.releaseSnapshots()
	}
}

func BenchmarkSota4MergeSourceRows100(b *testing.B) {
	cols := []string{"id", "name", "qty", "note"}
	res := &query.Result{
		Columns:  make([]query.ResultColumn, len(cols)),
		RowCount: 100,
	}
	for ci, name := range cols {
		cells := make([]query.Cell, 100)
		for ri := range 100 {
			switch ci {
			case 0:
				cells[ri], _ = query.ParseJSONCell([]byte(fmt.Sprint(ri + 1)))
			case 1:
				cells[ri], _ = query.ParseJSONCell([]byte(fmt.Sprintf(`"item-%d"`, ri)))
			case 2:
				cells[ri], _ = query.ParseJSONCell([]byte(fmt.Sprint((ri * 7) % 100)))
			case 3:
				cells[ri], _ = query.ParseJSONCell([]byte(`"ok"`))
			}
		}
		res.Columns[ci] = query.ResultColumn{Header: name, Cells: cells}
	}
	b.ReportAllocs()
	for b.Loop() {
		cur, err := query.NewResultCursor(res)
		if err != nil {
			b.Fatal(err)
		}
		docs, err := MergeSourceRows(&cur, cols, nil)
		if err != nil || len(docs) != 100 {
			b.Fatal(len(docs), err)
		}
	}
}

func BenchmarkSota4EncodeMergeSourceRowJSON(b *testing.B) {
	cols := []string{"id", "name", "payload", "flag"}
	row := []sqldriver.Value{int64(42), "widget", []byte("plain-bytes-value"), true}
	b.ReportAllocs()
	for b.Loop() {
		doc, err := encodeMergeSourceRowJSON(cols, row)
		if err != nil || len(doc) == 0 {
			b.Fatal(len(doc), err)
		}
	}
}

func BenchmarkSota4ExecPermUpdateWithTempDep(b *testing.B) {
	db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "bench.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE TABLE perm_u (id INTEGER PRIMARY KEY, val INTEGER, tag TEXT)",
		"INSERT INTO perm_u VALUES (1,10,'a'),(2,20,'b'),(3,30,'c'),(4,40,'d'),(5,50,'e'),(6,60,'f'),(7,70,'g'),(8,80,'h')",
		"CREATE TEMP TABLE tmp_u (id INTEGER PRIMARY KEY, delta INTEGER)",
		"INSERT INTO tmp_u VALUES (1,1),(3,2),(5,3),(7,4)",
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	stmt, err := db.Prepare("UPDATE perm_u SET val = val + 1 WHERE id IN (SELECT id FROM tmp_u)")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := stmt.Exec()
		if err != nil {
			b.Fatal(err)
		}
		if n, _ := res.RowsAffected(); n != 4 {
			b.Fatal("affected", n)
		}
	}
}

func BenchmarkSota4ExecPermDeleteWithTempDep(b *testing.B) {
	db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "bench.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE TABLE perm_d (id INTEGER PRIMARY KEY, val INTEGER)",
		"INSERT INTO perm_d VALUES (1,10),(2,20),(3,30),(4,40),(5,50),(6,60)",
		"CREATE TEMP TABLE tmp_d (id INTEGER PRIMARY KEY)",
		"INSERT INTO tmp_d VALUES (999)",
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	stmt, err := db.Prepare("DELETE FROM perm_d WHERE id IN (SELECT id FROM tmp_d)")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := stmt.Exec()
		if err != nil {
			b.Fatal(err)
		}
		if n, _ := res.RowsAffected(); n != 0 {
			b.Fatal("affected", n)
		}
	}
}

func BenchmarkSota4MergeTableSource100(b *testing.B) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE mt (id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE ms (id INTEGER PRIMARY KEY, v INTEGER)",
		"INSERT INTO ms SELECT g, g * 2 FROM generate_series(1, 100) AS g",
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	stmt, err := db.Prepare("MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET v = ms.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (ms.id, ms.v)")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := stmt.Exec(); err != nil {
			b.Fatal(err)
		}
	}
}

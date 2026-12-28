package driver

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"
)

func tempReadSessions(t testing.TB) map[string]*Session {
	db, err := Open(filepath.Join(t.TempDir(), "read.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	file, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	memory := NewMemorySession()
	t.Cleanup(func() { _ = memory.Close(); _ = file.Close(); _ = db.Close() })
	return map[string]*Session{"memory": memory, "temp": file}
}

func tempReadExec(s *Session, sql string) error {
	p, err := s.Prepare(context.Background(), sql)
	if err != nil {
		return err
	}
	defer p.Close()
	_, err = p.Exec(context.Background(), nil)
	return err
}

func tempReadRows(t testing.TB, s *Session, sql string) string {
	t.Helper()
	var cur Cursor
	if err := s.QueryInto(context.Background(), sql, nil, &cur); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	defer cur.Close()
	var b strings.Builder
	for cur.Next() {
		for i := range cur.Columns() {
			b.Write(cur.Cell(i).JSON())
			b.WriteByte(' ')
		}
		b.WriteByte(';')
	}
	return b.String()
}

// checkHeapCopies fails when a table's kept copy differs from its rows.
func checkHeapCopies(t *testing.T, s *Session, after string) (kept int) {
	t.Helper()
	for name, table := range s.conn.temps.tables.all {
		if table.rows.heap == nil {
			continue
		}
		kept++
		snapshot := table.rows.heap.snapshot
		if snapshot.Len() != table.rows.count {
			t.Fatalf("after %q: %s keeps a copy of %d rows, has %d", after, name, snapshot.Len(), table.rows.count)
		}
		var order []string
		snapshot.Range(func(key []byte, value vibejson.RawValue) bool {
			order = append(order, string(key)+" "+string(value.Src))
			return true
		})
		at := 0
		for key, doc := range table.rows.all {
			if got, want := order[at], key+" "+string(doc); got != want {
				t.Fatalf("after %q: %s row %d is kept as %q, is %q", after, name, at, got, want)
			}
			at++
		}
	}
	return kept
}

// Every way to change rows must drop the copy that reads use: mix them at
// random, read both tables between any two, and compare copy and rows.
func TestTempReadCopyFollowsEveryWrite(t *testing.T) {
	for name, s := range tempReadSessions(t) {
		t.Run(name, func(t *testing.T) {
			temp := map[string]string{"temp": "TEMP ", "memory": ""}[name]
			for _, sql := range []string{
				"CREATE %sTABLE a (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)",
				"CREATE %sTABLE ints (id INTEGER PRIMARY KEY, n INTEGER)",
				"CREATE %sTABLE b (id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id) ON DELETE CASCADE, note TEXT)",
			} {
				if name == "temp" { // temporary tables take no foreign keys
					sql = strings.Replace(sql, " REFERENCES a(id) ON DELETE CASCADE", "", 1)
				}
				if err := tempReadExec(s, fmt.Sprintf(sql, temp)); err != nil {
					t.Fatal(err)
				}
			}
			rng := rand.New(rand.NewPCG(7, 11))
			tables := []string{"a", "ints", "b"}
			reads, kept := 0, 0
			for step := range 3000 {
				id, n, table := rng.IntN(60), rng.IntN(1000), tables[rng.IntN(3)]
				value := "n"
				if table == "b" {
					value = "a_id"
				}
				var sql string
				switch rng.IntN(17) {
				case 0, 1, 2:
					sql = fmt.Sprintf("INSERT INTO %s (id, %s) VALUES (%d, %d)", table, value, id, n%60)
				case 3:
					sql = fmt.Sprintf("INSERT INTO %s (id, %s) VALUES (%d, 1), (%d, 2), (%d, 3)", table, value, id, id+100, id+1)
				case 4:
					sql = fmt.Sprintf("INSERT INTO %s (id, %s) VALUES (%d, 1) ON CONFLICT (id) DO UPDATE SET %s = 5", table, value, id, value)
				case 5:
					sql = fmt.Sprintf("UPDATE %s SET %s = %d WHERE id = %d", table, value, n%60, id)
				case 6:
					sql = fmt.Sprintf("UPDATE %s SET %s = %s + 1 WHERE id = %d", table, value, value, id)
				case 7:
					sql = fmt.Sprintf("UPDATE %s SET id = id + 1000 WHERE id = %d", table, id)
				case 8:
					sql = fmt.Sprintf("UPDATE a SET note = '%s' WHERE id < %d", strings.Repeat("x", n%50), id)
				case 9:
					sql = fmt.Sprintf("DELETE FROM %s WHERE id = %d", table, id)
				case 10:
					sql = fmt.Sprintf("DELETE FROM %s WHERE id > %d", table, 20+id)
				case 11:
					if n < 100 {
						sql = "TRUNCATE ints"
					} else if n < 200 {
						sql = "DELETE FROM " + table
					} else {
						sql = fmt.Sprintf("INSERT INTO ints SELECT id + 200, n FROM ints WHERE id < %d", id)
					}
				case 12:
					sql = fmt.Sprintf("MERGE INTO a USING ints ON a.id = ints.id WHEN MATCHED THEN UPDATE SET n = ints.n WHEN NOT MATCHED THEN INSERT (id, n) VALUES (ints.id, %d)", n)
				case 13:
					sql = "BEGIN"
				case 14:
					sql = "SAVEPOINT p"
				case 15:
					sql = []string{"ROLLBACK TO SAVEPOINT p", "ROLLBACK"}[n%2]
				case 16:
					sql = "COMMIT"
				}
				// A refused statement must leave the copy as good as an
				// accepted one.
				switch sql {
				case "BEGIN":
					_ = s.Begin(t.Context(), TxOptions{})
				case "COMMIT":
					_ = s.Commit(t.Context())
				case "ROLLBACK":
					_ = s.Rollback(t.Context())
				default:
					if tempReadExec(s, sql) != nil && s.conn.inActiveTx() {
						_ = s.Rollback(t.Context())
					}
				}
				checkHeapCopies(t, s, sql)
				if step%3 != 0 {
					for _, table := range tables {
						tempReadRows(t, s, "SELECT * FROM "+table)
						reads++
					}
					kept += checkHeapCopies(t, s, "SELECT")
				}
			}
			if kept < reads/2 {
				t.Fatalf("only %d of %d reads left a copy: the test compares nothing", kept, reads)
			}
		})
	}
}

func TestTempReadStatementSeesOneSnapshot(t *testing.T) {
	for name, s := range tempReadSessions(t) {
		t.Run(name, func(t *testing.T) {
			temp := map[string]string{"temp": "TEMP ", "memory": ""}[name]
			run := func(sql string) {
				t.Helper()
				if err := tempReadExec(s, sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			run("CREATE " + temp + "TABLE t (id INTEGER PRIMARY KEY, note TEXT)")
			for i := range 100 {
				run(fmt.Sprintf("INSERT INTO t VALUES (%d, 'note %d')", i, i))
			}
			const count = "SELECT COUNT(*), MAX(id) FROM t"
			expect := func(want string) {
				t.Helper()
				if got := tempReadRows(t, s, count); got != want {
					t.Fatalf("%s = %q, want %q", count, got, want)
				}
			}
			expect("100 99 ;")
			run("INSERT INTO t SELECT id + 100, note FROM t")
			expect("200 199 ;")
			if err := s.Begin(t.Context(), TxOptions{}); err != nil {
				t.Fatal(err)
			}
			run("DELETE FROM t WHERE id >= 50")
			expect("50 49 ;")
			run("INSERT INTO t SELECT id + 1000, note FROM t")
			expect("100 1049 ;")
			if err := s.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			expect("200 199 ;")

			// A finished statement's rows stay readable while nothing else
			// runs, and a write after Close does not reach them.
			var cur Cursor
			if err := s.QueryInto(t.Context(), "SELECT id, note FROM t", nil, &cur); err != nil {
				t.Fatal(err)
			}
			read := 0
			for cur.Next() {
				if text, _ := cur.Cell(1).Text(); text != fmt.Sprintf("note %d", read%100) {
					t.Fatalf("row %d reads %q", read, text)
				}
				read++
			}
			if err := cur.Close(); err != nil || read != 200 {
				t.Fatalf("read %d rows: %v", read, err)
			}
		})
	}
}

// Reading one table and writing another must not copy the first again.
func TestTempReadKeepsUnchangedTables(t *testing.T) {
	for name, s := range tempReadSessions(t) {
		t.Run(name, func(t *testing.T) {
			temp := map[string]string{"temp": "TEMP ", "memory": ""}[name]
			for _, sql := range []string{"CREATE " + temp + "TABLE big (id INTEGER PRIMARY KEY, note TEXT)", "CREATE " + temp + "TABLE log (id INTEGER PRIMARY KEY)", "INSERT INTO big VALUES (1, 'a'), (2, 'b')"} {
				if err := tempReadExec(s, sql); err != nil {
					t.Fatal(err)
				}
			}
			tempReadRows(t, s, "SELECT * FROM big")
			first := s.conn.temps.tables.get("big").rows.heap
			if first == nil {
				t.Fatal("the read left no copy")
			}
			for i := range 3 {
				if err := tempReadExec(s, fmt.Sprintf("INSERT INTO log VALUES (%d)", i)); err != nil {
					t.Fatal(err)
				}
				tempReadRows(t, s, "SELECT * FROM log")
				tempReadRows(t, s, "SELECT * FROM big")
			}
			if s.conn.temps.tables.get("big").rows.heap != first {
				t.Fatal("an unchanged table was copied again")
			}
		})
	}
}

// Tables of increasing integer keys keep typed columns, which have their own
// write paths. The mixed workload rarely leaves a table in that form.
func TestTempReadCopyFollowsColumnWrites(t *testing.T) {
	s := tempReadSessions(t)["memory"]
	columnar := 0
	for _, setup := range []string{"CREATE TABLE c (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)", "INSERT INTO c (id, n, note) VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'a')"} {
		if err := tempReadExec(s, setup); err != nil {
			t.Fatal(err)
		}
	}
	for _, sql := range []string{
		"INSERT INTO c (id, n, note) VALUES (4, 40, 'c')",
		"UPDATE c SET n = 21 WHERE id = 2",
		"UPDATE c SET note = 'd' WHERE id = 3",
		"UPDATE c SET n = n + 1 WHERE id = 1",
		"INSERT INTO c (id, n, note) VALUES (9, 90, 'e'), (9, 91, 'f')",
		"UPDATE c SET n = 7",
		"DELETE FROM c WHERE id = 2",
		"TRUNCATE c",
		"INSERT INTO c (id, n, note) VALUES (1, 1, 'z')",
	} {
		tempReadRows(t, s, "SELECT * FROM c")
		if s.conn.temps.tables.get("c").rows.columns != nil {
			columnar++
		}
		_ = tempReadExec(s, sql)
		checkHeapCopies(t, s, sql)
	}
	if columnar < 5 {
		t.Fatalf("the table kept typed columns for only %d writes", columnar)
	}
}

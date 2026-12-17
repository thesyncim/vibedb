package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

const readIntoProc = `CREATE PROCEDURE read_into(k INTEGER, cmd TEXT) LANGUAGE plpgsql AS $$
 DECLARE n INTEGER := 77; v TEXT := 'unchanged';
 BEGIN
 EXECUTE cmd INTO STRICT n,v USING k;
 INSERT INTO history(id,label) VALUES(n,v);
 END; $$`

func TestProcedureExecuteInto(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "post.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range []string{
				"CREATE TABLE messages(id INTEGER PRIMARY KEY, label TEXT)",
				"CREATE TABLE history(id INTEGER PRIMARY KEY, label TEXT)",
				"INSERT INTO messages(id,label) VALUES(1,'first'),(2,'second'),(3,'third')",
				readIntoProc,
				`CREATE PROCEDURE read_first(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE v TEXT := 'unchanged';
 BEGIN
 EXECUTE 'SELECT label FROM messages WHERE id >= $1 ORDER BY id' USING k INTO v;
 INSERT INTO history(id,label) VALUES(k,v);
 END; $$`,
				"CALL read_into(1,'SELECT id,label FROM messages WHERE id=$1')",
				"CALL read_into(2,'DELETE FROM messages WHERE id=$1 RETURNING id,label')",
				"CALL read_first(0)",
				"CALL read_first(4)",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			for _, tc := range []struct{ q, state string }{
				{"CALL read_into(2,'SELECT id,label FROM messages WHERE id=$1')", "P0002"},
				{"CALL read_into(0,'DELETE FROM messages WHERE id>$1 RETURNING id,label')", "P0003"},
				{"CALL read_into(1,'DELETE FROM messages WHERE id=$1')", "0A000"},
			} {
				_, err := db.Exec(tc.q)
				var state interface{ SQLState() string }
				if !errors.As(err, &state) || state.SQLState() != tc.state {
					t.Fatalf("%s: %v want %s", tc.q, err, tc.state)
				}
			}
			var n int
			if err := db.QueryRow("SELECT count(*) FROM messages").Scan(&n); err != nil || n != 2 {
				t.Fatalf("rollback: %d %v", n, err)
			}
			for _, tc := range []struct {
				id    int
				label string
			}{{0, "first"}, {1, "first"}, {2, "second"}, {4, ""}} {
				var got sql.NullString
				if err := db.QueryRow("SELECT label FROM history WHERE id=?", tc.id).Scan(&got); err != nil || got.String != tc.label || got.Valid != (tc.id != 4) {
					t.Fatalf("id %d got %+v err %v", tc.id, got, err)
				}
			}
		})
	}
}

func BenchmarkProcedureExecuteInto(b *testing.B) {
	db := OpenMemory()
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, ddl := range []string{
		"CREATE TABLE messages(id INTEGER PRIMARY KEY,label TEXT)",
		"INSERT INTO messages(id,label) VALUES(1,'first')",
		`CREATE PROCEDURE lookup_static(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE n INTEGER;
 BEGIN SELECT id INTO STRICT n FROM messages WHERE id=$1;
 IF n <> k THEN RAISE EXCEPTION 'bad'; END IF;
 END; $$`,
		`CREATE PROCEDURE lookup_dynamic(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE n INTEGER;
 BEGIN EXECUTE 'SELECT id FROM messages WHERE id=$1' INTO STRICT n USING k;
 IF n <> k THEN RAISE EXCEPTION 'bad'; END IF;
 END; $$`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			b.Fatal(err)
		}
	}
	for _, name := range []string{"static", "dynamic"} {
		b.Run(name, func(b *testing.B) {
			st, err := db.Prepare("CALL lookup_" + name + "(?)")
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			if _, err := st.Exec(1); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := st.Exec(1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

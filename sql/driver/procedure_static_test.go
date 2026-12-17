package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestProcedureStaticInto(t *testing.T) {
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
				`CREATE PROCEDURE copy_note(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE n INTEGER; v TEXT;
 BEGIN
 SELECT id,label INTO STRICT n,v FROM messages WHERE id=$1;
 INSERT INTO history(id,label) VALUES(n,v) RETURNING label INTO STRICT v;
 UPDATE messages SET label='copied' WHERE id=copy_note.k RETURNING id INTO n;
 END; $$`,
				`CREATE PROCEDURE erase_notes(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE n INTEGER; v TEXT;
 BEGIN
 DELETE FROM messages WHERE id >= $1 RETURNING id,label INTO n,v;
 INSERT INTO history(id,label) VALUES($1,v);
 END; $$`,
				"CALL copy_note(1)",
				"CALL erase_notes(4)",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			for _, tc := range []struct{ q, state string }{
				{"CALL copy_note(4)", "P0002"},
				{"CALL erase_notes(2)", "P0003"},
			} {
				_, err := db.Exec(tc.q)
				var state interface{ SQLState() string }
				if !errors.As(err, &state) || state.SQLState() != tc.state {
					t.Fatalf("%s: %v want %s", tc.q, err, tc.state)
				}
			}
			var n int
			if err := db.QueryRow("SELECT count(*) FROM messages").Scan(&n); err != nil || n != 3 {
				t.Fatalf("rollback: %d %v", n, err)
			}
			for _, tc := range []struct{ q, want string }{
				{"SELECT label FROM history WHERE id=1", "first"},
				{"SELECT label FROM history WHERE id=4", ""},
				{"SELECT label FROM messages WHERE id=1", "copied"},
			} {
				var got sql.NullString
				if err := db.QueryRow(tc.q).Scan(&got); err != nil || got.String != tc.want || got.Valid != (tc.want != "") {
					t.Fatalf("%s: got %+v err %v", tc.q, got, err)
				}
			}
		})
	}
}

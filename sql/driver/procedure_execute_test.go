package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestProcedureExecute(t *testing.T) {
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
				`CREATE PROCEDURE post_using(a INTEGER,b TEXT,replace_row BOOLEAN) LANGUAGE plpgsql AS $$
 BEGIN
 EXECUTE CASE WHEN replace_row THEN 'UPDATE messages SET label=$1 WHERE id=$2'
 ELSE 'INSERT INTO messages(id,label) VALUES($2,$1)' END USING b,a+1;
 END; $$`,
				"CALL post_using(1,'first',false)",
				"CALL post_using(1,'x''; DELETE FROM messages; --',true)",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			var got string
			if err := db.QueryRow("SELECT label FROM messages WHERE id=2").Scan(&got); err != nil || got != "x'; DELETE FROM messages; --" {
				t.Fatalf("got %q, err %v", got, err)
			}
		})
	}
}

func TestProcedureDynamic(t *testing.T) {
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
				`CREATE PROCEDURE run_action(cmd TEXT,k INTEGER,v TEXT) LANGUAGE plpgsql AS $$
 DECLARE q TEXT := cmd || ' /* chosen */';
 BEGIN
 EXECUTE q USING v,k+1;
 END; $$`,
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			stmt, err := db.Prepare("CALL run_action(?,?,?)")
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			insert := "INSERT INTO messages(id,label) VALUES($2,$1);"
			for i := 1; i < 4; i++ {
				if _, err := stmt.Exec(insert, i, "first"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := stmt.Exec("UPDATE messages SET label=$1 WHERE id=$2", 1, "x'; DELETE FROM messages; --"); err != nil {
				t.Fatal(err)
			}
			if _, err := stmt.Exec("DELETE FROM messages WHERE id=$2", 3, "unused"); err != nil {
				t.Fatal(err)
			}
			for _, bad := range []any{nil, "", "DELETE FROM messages; DELETE FROM messages", "DELETE FROM messages WHERE id=$3", "DROP TABLE messages", "BEGIN", "SELECT 1", "DELETE FROM messages RETURNING id", "DELETE FROM messages WHERE id=?"} {
				if _, err := stmt.Exec(bad, 1, "bad"); err == nil {
					t.Fatalf("accepted %v", bad)
				}
			}
			var got string
			if err := db.QueryRow("SELECT label FROM messages WHERE id=2").Scan(&got); err != nil || got != "x'; DELETE FROM messages; --" {
				t.Fatalf("got %q, err %v", got, err)
			}
		})
	}
}

// Compare identical prepared calls including the transaction and empty write.
// The dynamic arm reads its command from a procedure local on every execution.
func BenchmarkProcedureDynamic(b *testing.B) {
	db := OpenMemory()
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, ddl := range []string{
		"CREATE TABLE t(id INTEGER PRIMARY KEY)",
		`CREATE PROCEDURE post_static(k INTEGER) LANGUAGE plpgsql AS $$
 BEGIN EXECUTE 'DELETE FROM t WHERE id=$1' USING k; END; $$`,
		`CREATE PROCEDURE post_dynamic(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE q TEXT := 'DELETE FROM t WHERE id=$1';
 BEGIN EXECUTE q USING k; END; $$`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			b.Fatal(err)
		}
	}
	for _, variant := range []string{"static", "dynamic"} {
		b.Run(variant, func(b *testing.B) {
			st, err := db.Prepare("CALL post_" + variant + "(?)")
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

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

package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestProcedureRecord(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "record.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range []string{
				"CREATE TABLE messages(id INTEGER PRIMARY KEY, label TEXT)",
				"INSERT INTO messages(id,label) VALUES(1,'first'),(2,'second')",
				`CREATE PROCEDURE copy_record(k INTEGER) LANGUAGE plpgsql AS $$
      DECLARE r RECORD;
      BEGIN
       SELECT label,id INTO STRICT r FROM messages WHERE id=$1;
       ASSERT r.label='first';
       BEGIN
        SELECT id,label INTO STRICT r FROM messages;
       EXCEPTION WHEN TOO_MANY_ROWS THEN
        ASSERT r.label='first';
       END;
       INSERT INTO messages(id,label) VALUES(r.id+10,r.label) RETURNING id INTO r;
       ASSERT r.id=11;
       EXECUTE 'SELECT label AS copy FROM messages WHERE id=$1' INTO STRICT r USING r.id;
       ASSERT r.copy='first';
       SELECT label INTO r FROM messages WHERE id=123;
       ASSERT r.label IS NULL;
      END $$`,
				"CALL copy_record(1)",
				`CREATE PROCEDURE bad_record(k INTEGER) LANGUAGE plpgsql AS $$
      DECLARE r RECORD;
      BEGIN
       IF k>0 THEN SELECT id INTO r FROM messages; END IF;
       ASSERT r.missing IS NULL;
      END $$`,
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			for _, tc := range []struct{ q, state string }{{"CALL bad_record(1)", "42703"}, {"CALL bad_record(0)", "55000"}} {
				_, err := db.Exec(tc.q)
				requireExtSQLState(t, err, tc.state)
			}
		})
	}
}

package driver

import "testing"

func TestProcedureMemoryDeferredRollback(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	db.SetMaxOpenConns(1)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		"CREATE TABLE work_items(id INTEGER PRIMARY KEY, n INTEGER)",
		"CREATE TABLE audit_log(id INTEGER PRIMARY KEY)",
		"INSERT INTO work_items(id,n) VALUES (1,7)",
		`CREATE PROCEDURE attempt(cmd TEXT) LANGUAGE plpgsql AS $$
 BEGIN
 DELETE FROM work_items WHERE id=99;
 EXECUTE cmd;
 RAISE EXCEPTION 'undo changes';
 END; $$`,
	} {
		exec(q)
	}
	check := func(cmd string) {
		t.Helper()
		if _, err := db.Exec("CALL attempt(?)", cmd); err == nil || err.Error() != "undo changes" {
			t.Fatalf("%s: expected exception, got %v", cmd, err)
		}
		for _, test := range []struct {
			q    string
			want int
		}{
			{"SELECT count(*) FROM work_items", 1},
			{"SELECT n FROM work_items WHERE id=1", 7},
			{"SELECT count(*) FROM audit_log", 0},
		} {
			var got int
			if err := db.QueryRow(test.q).Scan(&got); err != nil || got != test.want {
				t.Fatalf("%s after %s: %d %v", test.q, cmd, got, err)
			}
		}
	}
	check("DELETE FROM work_items WHERE id=2")
	check("DELETE FROM work_items WHERE id=1")
	check("INSERT INTO work_items(id,n) VALUES (3,1)")
	check("UPDATE work_items SET n=10 WHERE id=1")
	exec("CREATE FUNCTION note_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log(id) VALUES(1); RETURN NULL; END; $$")
	exec("CREATE TRIGGER mark_delete AFTER DELETE ON work_items FOR EACH STATEMENT EXECUTE FUNCTION note_delete()")
	// The first DELETE matches no rows but still appends a statement log.
	check("UPDATE work_items SET n=11 WHERE id=1")
}

func TestMemoryNestedMarksBeforeFirstWrite(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE tickets(id INTEGER PRIMARY KEY, label TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO tickets(id,label) VALUES (1,'original')"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(q string) {
		t.Helper()
		if _, err := tx.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	check := func(want string) {
		t.Helper()
		var value string
		if err := tx.QueryRow("SELECT label FROM tickets WHERE id=1").Scan(&value); err != nil || value != want {
			t.Fatalf("got %q want %q err %v", value, want, err)
		}
	}
	exec("SAVEPOINT first_mark")
	check("original")
	exec("SAVEPOINT second_mark")
	exec("ROLLBACK TO second_mark")
	exec("UPDATE tickets SET label='changed' WHERE id=1")
	check("changed")
	exec("SAVEPOINT written")
	exec("TRUNCATE tickets")
	exec("ROLLBACK TO written")
	check("changed")
	exec("ROLLBACK TO second_mark")
	check("original")
	exec("DELETE FROM tickets WHERE id=1")
	exec("ROLLBACK TO second_mark")
	check("original")
	exec("DROP TABLE tickets")
	exec("ROLLBACK TO first_mark")
	check("original")
	exec("UPDATE tickets SET label='new' WHERE id=1")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var value string
	if err := db.QueryRow("SELECT label FROM tickets WHERE id=1").Scan(&value); err != nil || value != "original" {
		t.Fatalf("got %q err %v", value, err)
	}
}

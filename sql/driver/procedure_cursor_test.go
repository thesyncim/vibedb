package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestProcedureCursorSnapshot(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "cursor.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range []string{
				"CREATE TABLE notes(id INTEGER PRIMARY KEY, label TEXT)",
				"INSERT INTO notes(id,label) VALUES(1,'first'),(2,'second'),(3,'third')",
				`CREATE PROCEDURE scroll_notes(k INTEGER) LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; d REFCURSOR; n INTEGER; v TEXT;
 BEGIN
 OPEN c FOR SELECT id,label FROM notes ORDER BY id;
 UPDATE notes SET label='updated' WHERE id=2;
 OPEN d FOR EXECUTE 'SELECT label FROM notes WHERE id=$1' USING k;
 FETCH NEXT FROM c INTO n,v;
 ASSERT FOUND AND n=1 AND v='first';
 FETCH d INTO v;
 ASSERT FOUND AND v='updated';
 CLOSE d;
 FETCH ABSOLUTE 2 FROM c INTO n,v;
 ASSERT FOUND AND n=2 AND v='second';
 FETCH LAST FROM c INTO n,v;
 ASSERT FOUND AND n=3;
 FETCH NEXT FROM c INTO n,v;
 ASSERT NOT FOUND AND n IS NULL AND v IS NULL;
 FETCH PRIOR FROM c INTO n,v;
 ASSERT FOUND AND n=3;
 CLOSE c;
 END; $$`,
				"CALL scroll_notes(2)",
				`CREATE PROCEDURE shift_notes() LANGUAGE plpgsql AS $$
 DECLARE q SCROLL CURSOR (min_id INTEGER) FOR SELECT id FROM notes WHERE id >= min_id ORDER BY id; v INTEGER;
 BEGIN
 OPEN q(2);
 MOVE FORWARD ALL FROM q;
 ASSERT FOUND;
 FETCH PRIOR FROM q INTO v;
 ASSERT FOUND AND v=3;
 FETCH FIRST FROM q INTO v;
 ASSERT FOUND AND v=2;
 CLOSE q;
 END; $$`,
				"CALL shift_notes()",
				`CREATE PROCEDURE unwind() LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; n INTEGER;
 BEGIN
 BEGIN
 OPEN c FOR SELECT id FROM notes;
 RAISE EXCEPTION 'discard portal';
 EXCEPTION WHEN OTHERS THEN NULL; END;
 OPEN c FOR SELECT id FROM notes;
 FETCH c INTO n;
 ASSERT FOUND;
 END; $$`,
				"CALL unwind()", "CALL unwind()",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
		})
	}
}

func prepareCursorScan(b testing.TB) func() {
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE notes(id INTEGER PRIMARY KEY)", "INSERT INTO notes(id) VALUES(1),(2),(3)", `CREATE PROCEDURE scan_notes() LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; n INTEGER; total INTEGER := 0;
 BEGIN
 OPEN c FOR SELECT id FROM notes;
 LOOP
 FETCH c INTO n;
 EXIT WHEN NOT FOUND;
 total:=total+n;
 END LOOP;
 CLOSE c;
 ASSERT total=6;
 END; $$`} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	st, err := s.Prepare(ctx, "CALL scan_notes()")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = st.Close() })
	return func() {
		if _, err := st.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcedureCursor(b *testing.B) {
	run := prepareCursorScan(b)
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestProcedureCursorErrors(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	memoryViewExec(t, s,
		"CREATE TABLE notes(id INTEGER PRIMARY KEY)",
		"INSERT INTO notes(id) VALUES(1)",
		`CREATE PROCEDURE broken_cursor(kind INTEGER) LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; n INTEGER;
 BEGIN
 IF kind=1 THEN
   OPEN c FOR SELECT id FROM notes;
   OPEN c FOR SELECT id FROM notes;
 ELSIF kind=2 THEN
   FETCH c INTO n;
 ELSIF kind=3 THEN
   OPEN c FOR EXECUTE 'DELETE FROM notes RETURNING id';
 ELSE
   OPEN c FOR SELECT id FROM notes;
   FETCH c INTO n;
   ASSERT n=1;
 END IF;
 END; $$`)
	st, err := s.Prepare(ctx, "CALL broken_cursor(?)")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for i, code := range []string{"42P03", "34000", "0A000"} {
		_, err = st.Exec(ctx, []any{int64(i + 1)})
		requireExtSQLState(t, err, code)
		if _, err = st.Exec(ctx, []any{int64(0)}); err != nil {
			t.Fatalf("reuse: %v", err)
		}
	}
}

func TestProcedureCursorWarm(t *testing.T) {
	run := prepareCursorScan(t)
	run()
	assertZeroAllocs(t, "cursor", 1000, run)
}

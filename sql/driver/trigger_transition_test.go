package driver

import (
	"database/sql"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

const transitionBody = "BEGIN INSERT INTO archive(id,n) SELECT gone.id,n FROM gone; RETURN NULL; END;"

func TestTriggerTransition(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			var path string
			if mode == "memory" {
				db = OpenMemory()
				defer db.Close()
			} else {
				db, path = openFKTestDB(t)
			}
			exec := func(q string) { t.Helper(); mustExecFK(t, db, q) }
			check := func(q string, want int) {
				t.Helper()
				var n int
				if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
					t.Fatalf("%s got %d want %d err %v", q, n, want, err)
				}
			}
			exec("CREATE TABLE source_rows(id INTEGER PRIMARY KEY,n INTEGER)")
			exec("CREATE TABLE archive(id INTEGER PRIMARY KEY,n INTEGER)")
			exec("CREATE TABLE latest(id INTEGER PRIMARY KEY,n INTEGER)")
			exec("CREATE FUNCTION save_old() RETURNS trigger LANGUAGE plpgsql AS $$ " + transitionBody + " $$")
			exec("CREATE FUNCTION save_new() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO latest(id,n) SELECT id,n FROM added; RETURN NULL; END; $$")
			exec("CREATE TRIGGER copy_old AFTER UPDATE ON source_rows REFERENCING OLD TABLE AS gone FOR EACH STATEMENT EXECUTE FUNCTION save_old()")
			exec("CREATE TRIGGER copy_new AFTER UPDATE ON source_rows REFERENCING NEW TABLE added EXECUTE FUNCTION save_new()")
			if path != "" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				var err error
				db, err = sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
			}
			exec("INSERT INTO source_rows(id,n) VALUES (1,9),(2,10)")
			exec("UPDATE source_rows SET n=100 WHERE id=42")
			check("SELECT count(*) FROM archive", 0)
			exec("INSERT INTO latest(id,n) VALUES (2,1)")
			if _, err := db.Exec("UPDATE source_rows SET n=100"); err == nil {
				t.Fatal("missing audit conflict")
			}
			check("SELECT n FROM source_rows WHERE id=1", 9)
			check("SELECT count(*) FROM archive", 0)
			check("SELECT count(*) FROM latest", 1)
			exec("DELETE FROM latest")
			exec("UPDATE source_rows SET n=100")
			check("SELECT count(*) FROM archive", 2)
			check("SELECT n FROM archive WHERE id=2", 10)
			check("SELECT count(*) FROM latest", 2)
			check("SELECT n FROM latest WHERE id=1", 100)
			exec("CREATE TABLE counts(id INTEGER PRIMARY KEY)")
			exec("CREATE FUNCTION nested_stmt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO counts(id) VALUES(1); RETURN NULL; END; $$")
			exec("CREATE TRIGGER nested AFTER INSERT ON latest FOR EACH STATEMENT EXECUTE FUNCTION nested_stmt()")
			exec("UPDATE source_rows SET n=1 WHERE id=42")
			check("SELECT count(*) FROM counts", 1)
			exec("DELETE FROM latest")
			exec("DELETE FROM archive")
			if _, err := db.Exec("UPDATE source_rows SET n=2"); err == nil {
				t.Fatal("missing nested trigger conflict")
			}
			check("SELECT count(*) FROM latest", 0)
			check("SELECT n FROM source_rows WHERE id=1", 100)
			exec("DELETE FROM counts")
			exec("UPDATE source_rows SET n=2")
			check("SELECT count(*) FROM latest", 2)
			check("SELECT count(*) FROM counts", 1)
		})
	}
}

func transitionBinding(t testing.TB) TriggerInfo {
	fn, err := sqlfunc.CompileTrigger(transitionBody)
	if err != nil {
		t.Fatal(err)
	}
	s := ast.CreateTriggerStmt{Name: "copy_old", Table: "source_rows", Events: ast.TriggerDelete, After: true, Statement: true, Function: "save_old", OldTable: "gone"}
	tr, err := BindRowTrigger(&s, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	name, pred, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := ParseReplicatedTriggerCheck(name, pred)
	if err != nil || !ok || got != tr || !got.Transition || !got.Statement {
		t.Fatal(got, ok, err)
	}
	s.OldTable = "other"
	if _, err := BindRowTrigger(&s, fn, "/id", nil, false); err == nil {
		t.Fatal("unbound source")
	}
	return tr
}

func TestTriggerTransitionCodec(t *testing.T) {
	transitionBinding(t)
	for _, spec := range []string{"BEFORE UPDATE ON t REFERENCING NEW TABLE added", "AFTER DELETE ON t REFERENCING NEW TABLE added", "AFTER UPDATE ON t REFERENCING OLD TABLE gone NEW TABLE gone", "AFTER INSERT OR UPDATE ON t REFERENCING NEW TABLE added", "AFTER INSERT ON t REFERENCING NEW TABLE added FOR EACH ROW"} {
		if _, err := ast.ParseStatement("CREATE TRIGGER tr " + spec + " EXECUTE FUNCTION save_new()"); err == nil {
			t.Fatal(spec)
		}
	}
}

func BenchmarkTriggerTransitionProjection(b *testing.B) {
	m := &tableMeta{Triggers: []TriggerInfo{transitionBinding(b)}}
	old := []byte(`{"id":12,"n":34}`)
	count := 0
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if len(args) != 2 {
			b.Fatal(args)
		}
		count++
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := fireAfterImages(m, nil, old, ast.TriggerDelete, emit); err != nil {
			b.Fatal(err)
		}
	}
	if count != b.N {
		b.Fatal(count)
	}
}

func TestTriggerTransitionNestedCounts(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		for _, shape := range []struct {
			name, selectSQL string
			want            int
		}{
			{"join", "SELECT a.id FROM added a JOIN gone o ON o.id=a.id", 3},
			{"hash_join", "SELECT a.id FROM added a JOIN gone o ON o.id=a.n", 3},
			{"group", "SELECT MIN(id) FROM added GROUP BY n", 2},
		} {
			t.Run(mode+"/"+shape.name, func(t *testing.T) {
				var db *sql.DB
				if mode == "memory" {
					db = OpenMemory()
					defer db.Close()
				} else {
					db, _ = openFKTestDB(t)
				}
				exec := func(q string) { t.Helper(); mustExecFK(t, db, q) }
				exec("CREATE TABLE source_rows(id INTEGER PRIMARY KEY,n INTEGER)")
				exec("CREATE TABLE delta(id INTEGER PRIMARY KEY)")
				exec("CREATE TABLE counts(id INTEGER PRIMARY KEY)")
				exec("CREATE FUNCTION summarize() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO delta(id) " + shape.selectSQL + "; RETURN NULL; END; $$")
				exec(transitionJoinDDL)
				exec("CREATE FUNCTION count_delta() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO counts(id) SELECT COUNT(*) FROM batch; RETURN NULL; END; $$")
				exec("CREATE TRIGGER count_batch AFTER INSERT ON delta REFERENCING NEW TABLE AS batch FOR EACH STATEMENT EXECUTE FUNCTION count_delta()")
				exec("INSERT INTO source_rows(id,n) VALUES (1,1),(2,2),(3,2)")
				exec("UPDATE source_rows SET n=1 WHERE id=99")
				exec("UPDATE source_rows SET n=n")
				if got := mustCountFK(t, db, "delta"); got != shape.want {
					t.Fatalf("delta %d", got)
				}
				if got := mustCountFK(t, db, "counts"); got != 2 {
					t.Fatalf("batches %d", got)
				}
				var sum int
				if err := db.QueryRow("SELECT SUM(id) FROM counts").Scan(&sum); err != nil || sum != shape.want {
					t.Fatalf("count sum %d, err=%v", sum, err)
				}
			})
		}
	}
}

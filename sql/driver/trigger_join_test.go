package driver

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

const transitionJoinBody = "BEGIN INSERT INTO delta(id,prior,current_n) SELECT o.id,o.n,a.n FROM added AS a INNER JOIN gone o ON o.id=a.id; RETURN NULL; END;"
const transitionJoinDDL = "CREATE TRIGGER copy_delta AFTER UPDATE ON source_rows REFERENCING OLD TABLE AS gone NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION summarize()"

func TestTriggerTransitionJoin(t *testing.T) {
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
			exec("CREATE TABLE delta(id INTEGER PRIMARY KEY,prior INTEGER,current_n INTEGER)")
			exec("CREATE FUNCTION summarize() RETURNS trigger LANGUAGE plpgsql AS $$ " + transitionJoinBody + " $$")
			exec(transitionJoinDDL)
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
			check("SELECT count(*) FROM delta", 0)
			exec("INSERT INTO delta(id,prior,current_n) VALUES (2,1,1)")
			if _, err := db.Exec("UPDATE source_rows SET n=100"); err == nil {
				t.Fatal("missing audit conflict")
			}
			check("SELECT n FROM source_rows WHERE id=1", 9)
			check("SELECT count(*) FROM delta", 1)
			exec("DELETE FROM delta")
			exec("UPDATE source_rows SET n=n+1")
			check("SELECT count(*) FROM delta", 2)
			check("SELECT prior FROM delta WHERE id=2", 10)
			check("SELECT current_n FROM delta WHERE id=1", 10)
		})
	}
}

func joinMeta(t testing.TB) *tableMeta {
	fn, err := sqlfunc.CompileTrigger("BEGIN INSERT INTO delta(id,prior,current_n) SELECT id,gone.n,added.n FROM gone JOIN added USING(id); RETURN NULL; END;")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ast.ParseStatement(transitionJoinDDL)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := BindRowTrigger(s.CreateTrigger, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BindRowTrigger(s.CreateTrigger, fn, "/n", nil, false); err == nil {
		t.Fatal("non-key")
	}
	if _, err := BindRowTrigger(s.CreateTrigger, fn, "/id", []string{"/id", "/n"}, false); err == nil {
		t.Fatal("partial key")
	}
	name, pred, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := ParseReplicatedTriggerCheck(name, pred)
	if err != nil || !ok || got != tr {
		t.Fatal(got, ok, err)
	}
	return &tableMeta{PrimaryKey: "/id", Triggers: []TriggerInfo{tr}}
}

func TestTriggerTransitionJoinGuard(t *testing.T) {
	m := joinMeta(t)
	if err := fireAfterImages(m, []byte(`{"id":2}`), []byte(`{"id":1}`), ast.TriggerUpdate, nil); !errors.Is(err, ErrUpdatePrimaryKey) {
		t.Fatal(err)
	}
	for _, projection := range []string{
		"id FROM gone JOIN added ON gone.id=added.id",
		"gone.id FROM gone JOIN added ON gone.id=gone.id",
		"gone.id FROM gone JOIN added ON gone.id=added.n",
		"gone.id FROM gone JOIN added ON gone.id=added.id WHERE gone.id=1",
		"gone.id FROM gone JOIN added USING(id,n)",
		"gone.id FROM gone LEFT JOIN added USING(id)",
	} {
		if _, err := sqlfunc.CompileTrigger("BEGIN INSERT INTO delta(id) SELECT " + projection + "; RETURN NULL; END;"); err == nil {
			t.Fatal(projection)
		}
	}
}

func BenchmarkTriggerTransitionJoin(b *testing.B) {
	m := joinMeta(b)
	old := []byte(`{"id":12,"n":34}`)
	doc := []byte(`{"id":12,"n":35}`)
	count := 0
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if len(args) != 3 {
			b.Fatal(args)
		}
		count++
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := fireAfterImages(m, doc, old, ast.TriggerUpdate, emit); err != nil {
			b.Fatal(err)
		}
	}
	if count != b.N {
		b.Fatal(count)
	}
}

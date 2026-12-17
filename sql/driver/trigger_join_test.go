package driver

import (
	"database/sql"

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
	for _, projection := range []string{
		"id FROM gone JOIN added ON gone.id=added.id",
		"gone.id FROM gone JOIN added ON gone.id=gone.id",
		"gone.id FROM gone JOIN added ON gone.id=added.id WHERE wrong.id=1",
		"gone.id FROM gone JOIN added USING(id,)",
		"gone.id FROM gone LEFT JOIN added ON gone.id=unknown.id",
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

func TestTriggerTransitionJoinNonUnique(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
				defer db.Close()
			} else {
				db, _ = openFKTestDB(t)
			}
			exec := func(q string) { t.Helper(); mustExecFK(t, db, q) }
			check := func(q string, want int) {
				t.Helper()
				var n int
				if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
					t.Fatalf("%s got %d want %d err %v", q, n, want, err)
				}
			}
			exec("CREATE TABLE source_rows(id INTEGER PRIMARY KEY,n INTEGER,k INTEGER)")
			exec("CREATE TABLE delta(prior INTEGER,current_n INTEGER,PRIMARY KEY(prior,current_n))")
			exec("CREATE FUNCTION summarize() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO delta(prior,current_n) SELECT o.id,a.id FROM added a JOIN gone o ON o.n=a.k; RETURN NULL; END; $$")
			exec(transitionJoinDDL)
			exec("INSERT INTO source_rows(id,n,k) VALUES (1,9,10),(2,9,10),(3,10,9),(4,10,9),(5,NULL,NULL)")
			exec("UPDATE source_rows SET k=8 WHERE id=99")
			check("SELECT count(*) FROM delta", 0)
			exec("INSERT INTO delta(prior,current_n) VALUES (4,2)")
			if _, err := db.Exec("UPDATE source_rows SET n=100"); err == nil {
				t.Fatal("missing audit conflict")
			}
			check("SELECT n FROM source_rows WHERE id=1", 9)
			check("SELECT count(*) FROM delta", 1)
			exec("DELETE FROM delta")
			exec("UPDATE source_rows SET n=100")
			check("SELECT count(*) FROM delta", 8)
			check("SELECT count(*) FROM delta WHERE prior=1 AND current_n=3", 1)
			check("SELECT count(*) FROM delta WHERE prior=5", 0)
		})
	}
}

func TestTriggerTransitionJoinMovedKeys(t *testing.T) {
	m := joinMeta(t)
	var agg TransitionAggregates
	for _, pair := range [][2]string{{`{"id":1,"n":11}`, `{"id":2,"n":22}`}, {`{"id":2,"n":33}`, `{"id":1,"n":44}`}} {
		if err := agg.observe(m, ast.TriggerUpdate, []byte(pair[1]), []byte(pair[0])); err != nil {
			t.Fatal(err)
		}
	}
	count := 0
	emit := func(_ *ast.Statement, _ string, args []any) error {
		id, prior, now := *args[0].(*int64), *args[1].(*int64), *args[2].(*int64)
		if !(id == 1 && prior == 11 && now == 44 || id == 2 && prior == 33 && now == 22) {
			t.Fatal(id, prior, now)
		}
		count++
		return nil
	}
	if err := agg.joins.emit(m, 0, emit); err != nil || count != 2 {
		t.Fatal(err, count)
	}
}

func BenchmarkTriggerTransitionHashJoin(b *testing.B) {
	m := joinMeta(b)
	m.PrimaryKey = "/other"
	var agg TransitionAggregates
	old := []byte(`{"id":12,"n":34}`)
	doc := []byte(`{"id":12,"n":35}`)
	count := 0
	emit := func(_ *ast.Statement, _ string, args []any) error { count++; return nil }
	b.ReportAllocs()
	for b.Loop() {
		agg.Reset()
		if err := agg.observe(m, ast.TriggerUpdate, doc, old); err != nil {
			b.Fatal(err)
		}
		if err := agg.joins.emit(m, 0, emit); err != nil {
			b.Fatal(err)
		}
	}
	if count != b.N {
		b.Fatal(count)
	}
}

func orderedJoinMeta(t testing.TB, op string) *tableMeta {
	t.Helper()
	fn, err := sqlfunc.CompileTrigger("BEGIN INSERT INTO delta(prior,current_n) SELECT o.id,n.id FROM added n JOIN gone o ON o.n " + op + " n.n; RETURN NULL; END;")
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
	return &tableMeta{PrimaryKey: "/id", Triggers: []TriggerInfo{tr}}
}

func TestTriggerTransitionJoinComparison(t *testing.T) {
	for _, op := range []string{"<", "<=", ">", ">=", "<>", "!=", "="} {
		m := orderedJoinMeta(t, op)
		var agg TransitionAggregates
		rows := []string{`{"id":1,"n":1}`, `{"id":2,"n":2}`, `{"id":3,"n":2}`, `{"id":4,"n":null}`}
		for _, doc := range rows {
			if err := agg.observe(m, ast.TriggerUpdate, []byte(doc), []byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
		var got [5][5]int
		emit := func(_ *ast.Statement, _ string, args []any) error {
			a, b := *args[0].(*int64), *args[1].(*int64)
			got[a][b]++
			return nil
		}
		if err := agg.joins.emit(m, 0, emit); err != nil {
			t.Fatal(err)
		}
		vals := []int{0, 1, 2, 2, 0}
		for i := 1; i <= 4; i++ {
			for j := 1; j <= 4; j++ {
				a, b := vals[i], vals[j]
				want := 0
				if i != 4 && j != 4 && (op == "<" && a < b || op == "<=" && a <= b || op == ">" && a > b || op == ">=" && a >= b || (op == "<>" || op == "!=") && a != b || op == "=" && a == b) {
					want = 1
				}
				if got[i][j] != want {
					t.Fatalf("%d%s%d got %d want %d", i, op, j, got[i][j], want)
				}
			}
		}
	}
}

func BenchmarkTriggerTransitionOrderedJoin(b *testing.B) {
	m := orderedJoinMeta(b, "<")
	var agg TransitionAggregates
	old := []byte(`{"id":12,"n":34}`)
	doc := []byte(`{"id":12,"n":35}`)
	count := 0
	emit := func(_ *ast.Statement, _ string, args []any) error { count++; return nil }
	b.ReportAllocs()
	for b.Loop() {
		agg.Reset()
		if err := agg.observe(m, ast.TriggerUpdate, doc, old); err != nil {
			b.Fatal(err)
		}
		if err := agg.joins.emit(m, 0, emit); err != nil {
			b.Fatal(err)
		}
	}
	if count != b.N {
		b.Fatal(count)
	}
}

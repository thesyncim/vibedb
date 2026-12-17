package driver

import (
	"database/sql"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

const aggregateTriggerBody = "BEGIN INSERT INTO totals(id,n,total,lo,hi,mean) SELECT COUNT(*),COUNT(qty),SUM(qty),MIN(qty),MAX(qty),AVG(qty) FROM changed; RETURN NULL; END;"

func TestTriggerTransitionAggregates(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			var path string
			if mode == "memory" {
				db = OpenMemory()
			} else {
				db, path = openFKTestDB(t)
			}
			defer func() { db.Close() }()
			exec := func(q string) { t.Helper(); mustExecFK(t, db, q) }
			exec("CREATE TABLE source_rows(id INTEGER PRIMARY KEY,qty INTEGER)")
			exec("CREATE TABLE totals(id INTEGER PRIMARY KEY,n INTEGER,total INTEGER,lo INTEGER,hi INTEGER,mean DOUBLE PRECISION)")
			exec("CREATE TABLE marks(id INTEGER PRIMARY KEY)")
			exec("CREATE FUNCTION mark_summary() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO marks(id) VALUES(1); RETURN NULL; END; $$")
			exec("CREATE TRIGGER mark AFTER INSERT ON totals EXECUTE FUNCTION mark_summary()")
			exec("CREATE FUNCTION summarize() RETURNS trigger LANGUAGE plpgsql AS $$ " + aggregateTriggerBody + " $$")
			exec("CREATE TRIGGER collect AFTER DELETE ON source_rows REFERENCING OLD TABLE AS changed EXECUTE FUNCTION summarize()")
			if path != "" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				var err error
				db, err = sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
			}
			exec("INSERT INTO source_rows(id,qty) VALUES(1,2),(2,NULL),(3,7)")
			exec("DELETE FROM source_rows WHERE id=18")
			var n int
			var total, lo, hi, mean sql.NullFloat64
			if err := db.QueryRow("SELECT n,total,lo,hi,mean FROM totals WHERE id=0").Scan(&n, &total, &lo, &hi, &mean); err != nil || n != 0 || total.Valid || lo.Valid || hi.Valid || mean.Valid {
				t.Fatalf("empty aggregate %d %v %v %v %v %v", n, total, lo, hi, mean, err)
			}
			if _, err := db.Exec("DELETE FROM source_rows"); err == nil {
				t.Fatal("expected nested conflict")
			}
			if err := db.QueryRow("SELECT COUNT(*) FROM source_rows").Scan(&n); err != nil || n != 3 {
				t.Fatal(n, err)
			}
			if err := db.QueryRow("SELECT COUNT(*) FROM totals").Scan(&n); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			exec("DELETE FROM marks")
			exec("DELETE FROM source_rows")
			if err := db.QueryRow("SELECT n,total,lo,hi,mean FROM totals WHERE id=3").Scan(&n, &total, &lo, &hi, &mean); err != nil || n != 2 || total.Float64 != 9 || lo.Float64 != 2 || hi.Float64 != 7 || mean.Float64 != 4.5 {
				t.Fatalf("aggregate %d %v %v %v %v %v", n, total, lo, hi, mean, err)
			}
		})
	}
}

func BenchmarkTriggerTransitionAggregate(b *testing.B) {
	fn, err := sqlfunc.CompileTrigger(aggregateTriggerBody)
	if err != nil {
		b.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "collect", Table: "source_rows", Events: ast.TriggerInsert, After: true, Statement: true, Function: "summarize", NewTable: "changed"}, fn, "/id", nil, false)
	if err != nil {
		b.Fatal(err)
	}
	c := &ClusterTableConstraints{meta: &tableMeta{Triggers: []TriggerInfo{tr}}}
	var a TransitionAggregates
	doc := []byte(`{"id":1234,"qty":456}`)
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if *args[0].(*int64) != 1 || *args[2].(*int64) != 456 {
			b.Fatal("bad aggregate")
		}
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		a.Reset()
		if err := a.Observe(c, ast.TriggerInsert, doc, nil); err != nil {
			b.Fatal(err)
		}
		if err := c.FireStatementTriggers(ast.TriggerInsert, true, emit, &a); err != nil {
			b.Fatal(err)
		}
	}
}

func TestTriggerTransitionAggregateReset(t *testing.T) {
	var a TransitionAggregates
	a.slots = make([]transitionValue, 65)
	a.args = make([]any, 65)
	a.Reset()
	if cap(a.slots) != 0 || cap(a.args) != 0 {
		t.Fatal("oversized aggregate retained")
	}
	a.values(0, 1)[0].count = 9
	a.Reset()
	if a.values(0, 1)[0].count != 0 {
		t.Fatal("failed aggregate state leaked")
	}
}

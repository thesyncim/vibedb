package driver

import (
	"database/sql"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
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

const groupedTriggerBody = "BEGIN INSERT INTO totals(id,region,n,total) SELECT MIN(id),region,COUNT(*),SUM(qty) FROM changed c GROUP BY c.region,c.team; RETURN NULL; END;"

func TestTriggerTransitionGrouped(t *testing.T) {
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
			exec("CREATE TABLE source_rows(id INTEGER PRIMARY KEY, region TEXT, team INTEGER, qty INTEGER)")
			exec("CREATE TABLE totals(id INTEGER PRIMARY KEY,region TEXT,n INTEGER,total INTEGER)")
			exec("CREATE FUNCTION summarize() RETURNS trigger LANGUAGE plpgsql AS $$ " + groupedTriggerBody + " $$")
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
			exec("INSERT INTO source_rows(id,region,team,qty) VALUES(1,'west',1,5),(2,NULL,2,9),(3,'west',2,NULL),(4,'west',1,2),(5,NULL,2,NULL)")
			exec("DELETE FROM source_rows WHERE id=19")
			check := func(q string, want int) {
				t.Helper()
				var n int
				if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
					t.Fatalf("%s got %d want %d, %v", q, n, want, err)
				}
			}
			check("SELECT COUNT(*) FROM totals", 0)
			exec("INSERT INTO totals(id,n) VALUES(3,10)")
			if _, err := db.Exec("DELETE FROM source_rows"); err == nil {
				t.Fatal("missing grouped conflict")
			}
			check("SELECT COUNT(*) FROM source_rows", 5)
			check("SELECT COUNT(*) FROM totals", 1)
			exec("DELETE FROM totals")
			exec("DELETE FROM source_rows")
			check("SELECT COUNT(*) FROM totals", 3)
			check("SELECT COUNT(*) FROM totals WHERE id=1 AND region='west' AND n=2 AND total=7", 1)
			check("SELECT COUNT(*) FROM totals WHERE id=2 AND region IS NULL AND n=2 AND total=9", 1)
			check("SELECT COUNT(*) FROM totals WHERE id=3 AND region='west' AND n=1 AND total IS NULL", 1)
		})
	}
}

func BenchmarkTriggerTransitionGrouped(b *testing.B) {
	fn, err := sqlfunc.CompileTrigger(groupedTriggerBody)
	if err != nil {
		b.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "collect", Table: "source_rows", Events: ast.TriggerInsert, After: true, Statement: true, Function: "summarize", NewTable: "changed"}, fn, "/id", nil, false)
	if err != nil {
		b.Fatal(err)
	}
	c := &ClusterTableConstraints{meta: &tableMeta{Triggers: []TriggerInfo{tr}}}
	var a TransitionAggregates
	docs := [][]byte{[]byte(`{"id":123,"qty":456,"region":"west","team":1}`), []byte(`{"id":124,"qty":456,"region":"east","team":2}`)}
	emitted := 0
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if *args[2].(*int64) != 4 || *args[3].(*int64) != 4*456 {
			b.Fatal("bad group")
		}
		emitted++
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		a.Reset()
		emitted = 0
		for i := range 8 {
			if err := a.Observe(c, ast.TriggerInsert, docs[i%2], nil); err != nil {
				b.Fatal(err)
			}
		}
		if err := c.FireStatementTriggers(ast.TriggerInsert, true, emit, &a); err != nil || emitted != 2 {
			b.Fatal(err, emitted)
		}
	}
}

func TestTriggerTransitionGroupedIdentity(t *testing.T) {
	fn, err := sqlfunc.CompileTrigger("BEGIN INSERT INTO totals(id,n) SELECT team,COUNT(*) FROM changed GROUP BY team; RETURN NULL; END;")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "collect", Table: "source_rows", Events: ast.TriggerInsert, After: true, Statement: true, Function: "summarize", NewTable: "changed"}, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	c := &ClusterTableConstraints{meta: &tableMeta{Triggers: []TriggerInfo{tr}}}
	var a TransitionAggregates
	input := []byte(`{"team":9007199254740992}`)
	if err := a.Observe(c, ast.TriggerInsert, input, nil); err != nil {
		t.Fatal(err)
	}
	clear(input)
	for _, doc := range []string{`{"team":9007199254740993}`, `{"team":9007199254740992.0}`, `{"team":9007199254740992e0}`} {
		if err := a.Observe(c, ast.TriggerInsert, []byte(doc), nil); err != nil {
			t.Fatal(err)
		}
	}
	groups := 0
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if groups >= 2 || *args[1].(*int64) != []int64{3, 1}[groups] {
			t.Fatalf("bad group %d count %d", groups, *args[1].(*int64))
		}
		groups++
		return nil
	}
	if err := c.FireStatementTriggers(ast.TriggerInsert, true, emit, &a); err != nil || groups != 2 {
		t.Fatal(err, groups)
	}
	a.Reset()
	a.groupBytes = query.NoByteLimit
	if err := a.Observe(c, ast.TriggerInsert, []byte(`{"team":1}`), nil); err != errGroupBudget {
		t.Fatalf("budget: %v", err)
	}
	a.groups[0].arena = make([]byte, 65537)
	a.Reset()
	if a.groups != nil || a.groupBytes != 0 {
		t.Fatal("oversized group retained")
	}
}

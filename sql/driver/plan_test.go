package driver

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/plan"
	"github.com/thesyncim/vibedb/store/durable"
)

func planDDL(t testing.TB, p *plan.Program, name string, replace bool) string {
	t.Helper()
	ddl, err := p.SQL(name, replace)
	if err != nil {
		t.Fatal(err)
	}
	return ddl
}

func factorPlan(t testing.TB, factor int64) *plan.Program {
	t.Helper()
	p, err := plan.Unary(func(x plan.Value[int64]) plan.Value[int64] { return x.Mul(x.Const(factor)) })
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func execPlanSQL(t testing.TB, db *sql.DB, sqls ...string) {
	t.Helper()
	for _, s := range sqls {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

func planDB(t testing.TB, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestPlanLifecycle(t *testing.T) {
	for _, memory := range []bool{false, true} {
		t.Run(fmt.Sprintf("memory=%v", memory), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "plans.vdb")
			var db *sql.DB
			if memory {
				db = OpenMemory()
				db.SetMaxIdleConns(0)
				defer db.Close()
			} else {
				db = planDB(t, path)
			}
			p := factorPlan(t, 3)
			f, err := plan.Unary(func(x plan.Value[float64]) plan.Value[float64] { return x.Mul(x.Const(1.5)) })
			if err != nil {
				t.Fatal(err)
			}
			diff, err := plan.Binary(func(x, y plan.Value[int64]) plan.Value[int64] { return x.Sub(y) })
			if err != nil {
				t.Fatal(err)
			}
			create := planDDL(t, p, "triple_val", false)
			execPlanSQL(t, db, create, planDDL(t, f, "boost_val", false), planDDL(t, diff, "sub_val", false),
				"CREATE TABLE items (id INTEGER PRIMARY KEY, val BIGINT, weight DOUBLE)",
				"INSERT INTO items (id,val,weight) VALUES (1,9,0.5),(2,10,1.5),(3,NULL,NULL)")
			for _, bad := range []string{create, strings.Replace(create, "BIGINT", "TEXT", 1), planDDL(t, f, "triple_val", true), planDDL(t, p, "abs", false),
				"CREATE FUNCTION bad(x BIGINT) RETURNS BIGINT LANGUAGE plan AS 'x'",
				"DROP FUNCTION triple_val(TEXT)",
				strings.Replace(planDDL(t, p, "bad", false), "STRICT", "CALLED ON NULL INPUT", 1)} {
				if _, err := db.Exec(bad); err == nil {
					t.Fatalf("accepted %q", bad)
				}
			}
			rows, err := db.Query("SELECT id, triple_val(val), sub_val(val,id), boost_val(weight) FROM items WHERE id >= 2")
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for rows.Next() {
				var id int64
				var x, y sql.NullInt64
				var f sql.NullFloat64
				if err := rows.Scan(&id, &x, &y, &f); err != nil {
					t.Fatal(err)
				}
				if id == 2 && (x.Int64 != 30 || y.Int64 != 8 || f.Float64 != 2.25) || id == 3 && (x.Valid || y.Valid || f.Valid) {
					t.Fatal(id, x, y, f)
				}
				count++
			}
			if rows.Err() != nil || count != 2 {
				t.Fatal(rows.Err(), count)
			}
			rows.Close()
			if !memory {
				execPlanSQL(t, db, "CREATE FUNCTION sql_inc(x BIGINT) RETURNS BIGINT LANGUAGE sql AS 'SELECT x + 1'")
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = planDB(t, path)
				var v int64
				if err := db.QueryRow("SELECT sql_inc(3)").Scan(&v); err != nil || v != 4 {
					t.Fatal(v, err)
				}
			}
			var got int64
			if err := db.QueryRow("SELECT triple_val(4)").Scan(&got); err != nil || got != 12 {
				t.Fatal(got, err)
			}
			prep, err := db.Prepare("SELECT triple_val(4)")
			if err != nil {
				t.Fatal(err)
			}
			defer prep.Close()
			execPlanSQL(t, db, planDDL(t, factorPlan(t, 4), "triple_val", true))
			if err := prep.QueryRow().Scan(&got); err != nil || got != 16 {
				t.Fatal(got, err)
			}
			execPlanSQL(t, db, "DROP FUNCTION triple_val(BIGINT)", "DROP FUNCTION IF EXISTS triple_val")
			if err := db.QueryRow("SELECT triple_val(4)").Scan(&got); err == nil {
				t.Fatal("function survived drop")
			}
		})
	}
}

func TestPlanGraphVisibility(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graph.vdb")
	db := planDB(t, path)
	p, _ := plan.CommonFollowers("social")
	q, _ := plan.ShareFollower("social")
	execPlanSQL(t, db,
		"CREATE TABLE people (id INTEGER PRIMARY KEY)",
		"CREATE TABLE follows (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES people(id), dst INTEGER NOT NULL REFERENCES people(id))",
		"CREATE INDEX outgoing ON follows(src)", "CREATE INDEX incoming ON follows(dst)",
		"INSERT INTO people (id) VALUES (1),(2),(3),(4)",
		"INSERT INTO follows (id,src,dst) VALUES (1,3,1),(2,3,2),(3,3,1),(4,4,1)",
		"CREATE PROPERTY GRAPH social VERTEX TABLES (people) EDGE TABLES (follows SOURCE KEY (src) REFERENCES people DESTINATION KEY (dst) REFERENCES people)",
		planDDL(t, p, "common_followers", false), planDDL(t, q, "shared_follower", false))
	db.Close()
	db = planDB(t, path)
	const stmt = "SELECT common_followers(1,2), shared_follower(1,2)"
	check := func(row *sql.Row, want int64) {
		t.Helper()
		var got int64
		var any bool
		if err := row.Scan(&got, &any); err != nil || got != want || any != (want != 0) {
			t.Fatalf("want %d got %d,%v err %v", want, got, any, err)
		}
	}
	check(db.QueryRow(stmt), 1)
	execPlanSQL(t, db, "CREATE ROLE vertex_reader", "GRANT SELECT ON people TO vertex_reader")
	cn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cn.ExecContext(t.Context(), "SET ROLE vertex_reader"); err != nil {
		t.Fatal(err)
	}
	var hidden int64
	err = cn.QueryRowContext(t.Context(), "SELECT common_followers(1,2)").Scan(&hidden)
	assertPermissionDenied(t, "graph plan with no SELECT on edges", err)
	if _, err := cn.ExecContext(t.Context(), "RESET ROLE"); err != nil {
		t.Fatal(err)
	}
	cn.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO follows (id,src,dst) VALUES (5,4,2)"); err != nil {
		t.Fatal(err)
	}
	check(tx.QueryRow(stmt), 2)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check(db.QueryRow(stmt), 1)
	execPlanSQL(t, db, "DELETE FROM follows WHERE id=2")
	check(db.QueryRow(stmt), 0)
	execPlanSQL(t, db, "DROP PROPERTY GRAPH social")
	var n int
	if err := db.QueryRow("SELECT common_followers(1,2)").Scan(&n); err == nil {
		t.Fatal("used dropped graph")
	}
}

func TestPlanCatalogIntegrity(t *testing.T) {
	d := &database{dataDir: t.TempDir()}
	p := factorPlan(t, 3)
	if err := d.persistPlansLocked([]compiledPlan{{"scale_x", p}}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(d.dataDir, planCatalogFile))
	if err != nil {
		t.Fatal(err)
	}
	r := newFunctionRegistry()
	defer r.CloseAll()
	for i := range raw {
		if _, err := d.decodePlansLocked(r, raw[:i]); !errors.Is(err, errPlanCatalog) {
			t.Fatal(i, err)
		}
		raw[i] ^= 1
		if _, err := d.decodePlansLocked(r, raw); !errors.Is(err, errPlanCatalog) {
			t.Fatal(i, err)
		}
		raw[i] ^= 1
	}
}

func TestPlanConcurrentReplace(t *testing.T) {
	r := newFunctionRegistry()
	defer r.CloseAll()
	var snaps [2]*functionSnapshot
	for i := range snaps {
		p, err := r.bindPlan(factorPlan(t, int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		snaps[i] = buildFunctionSnapshot([]compiledPlan{{"scale_x", p}}, nil)
	}
	r.snap.Store(snaps[0])
	held := r.SnapshotFunctions()
	r.snap.Store(snaps[1])
	if a, _ := held.LookupCustomFunc("scale_x"); a != snaps[0].plans[0].fn {
		t.Fatal("read crossed catalog generations")
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			var buf [8]byte
			args := []ext.Arg{ext.Int64Arg(11)}
			for range 1000 {
				fn, ok := r.LookupCustomFunc("scale_x")
				if !ok {
					t.Error("missing plan")
					return
				}
				raw, _, _, err := fn.EvalInto(buf[:0], args)
				if n := ext.DecodeInt64(raw); err != nil || n != 11 && n != 22 {
					t.Error(n, err)
					return
				}
			}
		})
	}
	for i := range 1000 {
		r.snap.Store(snaps[i%2])
	}
	wg.Wait()
}

func TestPlanCatalogSyncFailure(t *testing.T) {
	fault := errors.New("directory sync failed")
	d := &database{dataDir: t.TempDir(), syncDir: func(string) error { return fault }}
	p := factorPlan(t, 3)
	if err := d.persistPlansLocked([]compiledPlan{{"scale_x", p}}); !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, fault) || !d.tableDirFencePending {
		t.Fatalf("missing fence after rename: %v", err)
	}
	d.syncDir = nil
	if err := d.retryNamespaceFencesLocked(); err != nil || d.tableDirFencePending {
		t.Fatal(err)
	}
	reg, err := d.functionRegistryLocked()
	if err != nil {
		t.Fatal(err)
	}
	defer reg.CloseAll()
	if !reg.HasFunc("scale_x") {
		t.Fatal("missing published plan")
	}
}

func TestPlanGeneratedColumnReplacement(t *testing.T) {
	db := planDB(t, filepath.Join(t.TempDir(), "generated.vdb"))
	execPlanSQL(t, db,
		planDDL(t, factorPlan(t, 2), "double_points", false),
		"CREATE TABLE rewards (id INTEGER PRIMARY KEY, credits BIGINT, points BIGINT GENERATED ALWAYS AS (double_points(credits)) STORED)",
		"INSERT INTO rewards (id,credits) VALUES (1,7)",
		planDDL(t, factorPlan(t, 3), "double_points", true),
		"INSERT INTO rewards (id,credits) VALUES (2,7)")
	for id, want := range []int64{14, 21} {
		var v int64
		if err := db.QueryRow("SELECT points FROM rewards WHERE id=?", id+1).Scan(&v); err != nil || v != want {
			t.Fatal(v, want, err)
		}
	}
}

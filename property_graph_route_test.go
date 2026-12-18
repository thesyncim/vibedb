package vibedb_test

import (
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

// Keep the benchmark fixture and the executable example identical.
func airportStatements(t testing.TB) []string {
	t.Helper()
	data, err := os.ReadFile("examples/graph/airport.sql")
	if err != nil {
		t.Fatal(err)
	}
	var result []string
	for part := range strings.SplitSeq(string(data), ";") {
		q := strings.TrimSpace(part)
		for strings.HasPrefix(q, "--") {
			_, q, _ = strings.Cut(q, "\n")
			q = strings.TrimSpace(q)
		}
		if q != "" {
			result = append(result, q)
		}
	}
	return result
}

func TestAirportSQL(t *testing.T) {
	for _, mode := range []string{"memory", "file", "tcp-memory", "tcp-file"} {
		t.Run(mode, func(t *testing.T) {
			db := openRail(t, mode)
			ctx := t.Context()
			want := [][]string{{"[1,4]", "25"}, {"[1,2,3,4]", "12"}, {"[1,3,4]", "14"}, {"null"}, {"[1,2,3,4]", "12"}, {"[1,2,3,4]", "[10,20,30]", "12"}}
			for _, q := range airportStatements(t) {
				if !strings.HasPrefix(q, "SELECT") {
					if _, err := db.Exec(ctx, q); err != nil {
						t.Fatal(q, err)
					}
					continue
				}
				var rows vibedb.Cursor
				if err := db.QueryInto(ctx, q, nil, &rows); err != nil {
					t.Fatal(q, err)
				}
				if !rows.Next() {
					t.Fatal(q)
				}
				for i, v := range want[0] {
					if got := string(rows.Cell(i).JSON()); got != v {
						t.Fatalf("%s got %s want %s", q, got, v)
					}
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				want = want[1:]
			}
			if len(want) != 0 {
				t.Fatal("missing example queries")
			}
		})
	}
}

const routeSQL = "SELECT graph_path('rail',10,30,'minutes'),graph_cost('rail',10,30,'minutes')"

func TestRailRoute(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openRail(t, mode)
			ctx := t.Context()
			check := func(sql string, want ...string) {
				t.Helper()
				var rows vibedb.Cursor
				if err := db.QueryInto(ctx, sql, nil, &rows); err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				if !rows.Next() {
					t.Fatal("no row")
				}
				for i, v := range want {
					if got := string(rows.Cell(i).JSON()); got != v {
						t.Fatalf("%s got %s want %s", sql, got, v)
					}
				}
			}
			check(routeSQL, "[10,20,30]", "125")
			check("SELECT graph_path('rail',4294967295,4294967295),graph_path('rail',30,10),graph_cost('rail',11,11)", "[4294967295]", "null", "null")
			if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := db.Savepoint(ctx, "trip"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, "UPDATE services SET destination=30, minutes=0 WHERE id=1"); err != nil {
				t.Fatal(err)
			}
			check(routeSQL, "[10,30]", "0")
			if err := db.RollbackTo(ctx, "trip"); err != nil {
				t.Fatal(err)
			}
			check(routeSQL, "[10,20,30]", "125")
			if err := db.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, "UPDATE services SET minutes=-1 WHERE id=1"); err != nil {
				t.Fatal(err)
			}
			for _, q := range []string{routeSQL, "SELECT graph_path('rail',10,30,'bad')", "SELECT graph_path('rail',10,30,'minutes','origin','metro')", "SELECT graph_path('rail',10)"} {
				var rows vibedb.Cursor
				if err := db.QueryInto(ctx, q, nil, &rows); err == nil {
					rows.Close()
					t.Fatal("accepted", q)
				}
			}
		})
	}
}

func BenchmarkAirportRoute(b *testing.B) {
	const sql = "SELECT graph_path('airport',1,4,'minutes','mode',?),graph_cost('airport',1,4,'minutes','mode',?)"
	for _, mode := range []string{"memory", "file", "tcp-memory", "tcp-file"} {
		b.Run(mode, func(b *testing.B) {
			db := openRail(b, mode)
			ctx := b.Context()
			for _, q := range airportStatements(b) {
				if strings.HasPrefix(q, "SELECT") {
					break
				}
				if _, err := db.Exec(ctx, q); err != nil {
					b.Fatal(q, err)
				}
			}
			args := []any{"metro", "metro"}
			p, err := db.Prepare(ctx, sql)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			run := func() {
				if err := p.QueryInto(ctx, args, &rows); err != nil {
					b.Fatal(err)
				}
				if !rows.Next() || string(rows.Cell(0).Payload()) != "[1,2,3,4]" {
					b.Fatal("bad path")
				}
				if n, ok := rows.Cell(1).Int64(); !ok || n != 12 {
					b.Fatal(n)
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

func TestGraphEdgePredicates(t *testing.T) {
	for _, mode := range []string{"memory", "file", "tcp-memory", "tcp-file"} {
		t.Run(mode, func(t *testing.T) {
			db := openRail(t, mode)
			ctx := t.Context()
			exec := func(q string) {
				t.Helper()
				if _, err := db.Exec(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			exec("CREATE TEMP PROPERTY GRAPH limited VERTEX TABLES (cities) EDGE TABLES (services WHERE (minutes BETWEEN 40 AND 80 OR id = 2) AND origin <> 30 SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)")
			p, err := db.Prepare(ctx, "SELECT graph_path('limited',10,30,'minutes'),graph_edges('limited',10,30,'minutes'),graph_cost('limited',10,30,'minutes'),graph_distance('limited',10,30)")
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			check := func(want ...string) {
				t.Helper()
				var rows vibedb.Cursor
				if err := p.QueryInto(ctx, nil, &rows); err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				if !rows.Next() {
					t.Fatal("no route row")
				}
				for i, v := range want {
					if got := string(rows.Cell(i).JSON()); got != v {
						t.Fatalf("column %d got %s want %s", i, got, v)
					}
				}
			}
			check("[10,20,30]", "[1,4]", "125", "2")
			exec("INSERT INTO services (id,origin,destination,minutes) VALUES (-5000000000,20,30,50),(20,10,30,100)")
			check("[10,20,30]", "[1,-5000000000]", "125", "2")
			exec("UPDATE services SET minutes=25 WHERE id=1")
			check("null", "null", "null", "null")
			exec("UPDATE services SET minutes=40 WHERE id=20")
			check("[10,30]", "[20]", "40", "1")
			var rows vibedb.Cursor
			if err := db.QueryInto(ctx, "SELECT graph_edges('limited',10,10)", nil, &rows); err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			if !rows.Next() || string(rows.Cell(0).JSON()) != "[]" {
				t.Fatal("expected empty edge path")
			}
		})
	}
}

func BenchmarkGraphEdgePredicates(b *testing.B) {
	for _, mode := range []string{"memory", "file"} {
		b.Run(mode, func(b *testing.B) {
			db := openRail(b, mode)
			ctx := b.Context()
			if _, err := db.Exec(ctx, "CREATE TEMP PROPERTY GRAPH limited VERTEX TABLES (cities) EDGE TABLES (services WHERE minutes BETWEEN 40 AND 80 AND origin <> 30 SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)"); err != nil {
				b.Fatal(err)
			}
			p, err := db.Prepare(ctx, "SELECT graph_edges('limited',10,30,'minutes'),graph_cost('limited',10,30,'minutes')")
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			run := func() {
				if err := p.QueryInto(ctx, nil, &rows); err != nil {
					b.Fatal(err)
				}
				if !rows.Next() || string(rows.Cell(0).Payload()) != "[1,4]" {
					b.Fatal("bad edges")
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

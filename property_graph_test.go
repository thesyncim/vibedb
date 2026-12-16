package vibedb_test

import (
	"testing"

	"github.com/thesyncim/vibedb"
)

const railGraph = `CREATE TEMP PROPERTY GRAPH rail
	VERTEX TABLES (cities KEY (id))
	EDGE TABLES (services KEY (id)
		SOURCE KEY (origin) REFERENCES cities (id)
		DESTINATION KEY (destination) REFERENCES cities (id))`

func openRail(t testing.TB, mode string) vibedb.DB {
	t.Helper()
	path := ":memory:"
	if mode == "file" || mode == "tcp-file" {
		path = t.TempDir() + "/rail.vdb"
	}
	s, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var db vibedb.DB = s
	if mode == "tcp-memory" || mode == "tcp-file" {
		db = nativeTCP(t, s)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, q := range []string{
		"CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL)",
		"CREATE TABLE services (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL REFERENCES cities(id), destination INTEGER NOT NULL REFERENCES cities(id), minutes INTEGER NOT NULL)",
		"CREATE INDEX outgoing ON services(origin)",
		railGraph,
		"INSERT INTO cities (id,name) VALUES (10,'Porto'),(20,'Coimbra'),(30,'Lisbon'),(4294967295,'Island')",
		"INSERT INTO services (id,origin,destination,minutes) VALUES (1,10,20,75),(2,20,30,100),(3,20,10,75),(4,20,30,50)",
	} {
		if _, err := db.Exec(t.Context(), q); err != nil {
			t.Fatal(q, err)
		}
	}
	return db
}

const railDistance = "SELECT graph_distance('rail', ?, ?)"

func TestRailGraph(t *testing.T) {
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
			p, err := db.Prepare(ctx, railDistance)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			check := func(from, to any, want int64) {
				t.Helper()
				if err := p.QueryInto(ctx, []any{from, to}, &rows); err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				if !rows.Next() {
					t.Fatal("no row")
				}
				got, ok := rows.Cell(0).Int64()
				if want < 0 && !rows.Cell(0).IsNull() || want >= 0 && (!ok || got != want) {
					t.Fatalf("%v to %v: got %d,%t want %d", from, to, got, ok, want)
				}
			}
			check(10, 30, 2)
			check(30, 10, -1)
			check(11, 11, -1)
			check(10, nil, -1)
			check(int64(4294967295), int64(4294967295), 0)
			check(10, int64(4294967295), -1)
			if err := db.QueryInto(ctx, "SELECT graph_node_count('rail'),graph_reachable('rail',10,30),graph_reachable('rail',30,10)", nil, &rows); err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				t.Fatal("no graph result")
			}
			if n, ok := rows.Cell(0).Int64(); !ok || n != 4 {
				t.Fatal(n, ok)
			}
			if v, ok := rows.Cell(1).Bool(); !ok || !v {
				t.Fatal(v, ok)
			}
			if v, ok := rows.Cell(2).Bool(); !ok || v {
				t.Fatal(v, ok)
			}
			rows.Close()
			if err = db.Begin(ctx, vibedb.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if err = db.Savepoint(ctx, "route"); err != nil {
				t.Fatal(err)
			}
			exec("UPDATE services SET destination=30, minutes=160 WHERE id=1")
			check(10, 30, 1)
			check(10, 20, -1)
			if err = db.RollbackTo(ctx, "route"); err != nil {
				t.Fatal(err)
			}
			check(10, 30, 2)
			if err = db.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			exec("UPDATE services SET origin=30 WHERE id=1")
			check(10, 30, -1)
			check(30, 10, 2)
			exec("DELETE FROM services WHERE id=1")
			check(30, 10, -1)
			exec("DROP PROPERTY GRAPH rail")
			if err := p.QueryInto(ctx, []any{10, 30}, &rows); err == nil {
				t.Fatal("read dropped graph")
			}
			exec(railGraph)
			check(20, 30, 1)
		})
	}
}

func BenchmarkRailGraph(b *testing.B) {
	for _, mode := range []string{"memory", "file", "tcp-memory", "tcp-file"} {
		b.Run(mode, func(b *testing.B) {
			db := openRail(b, mode)
			ctx := b.Context()
			p, err := db.Prepare(ctx, railDistance)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			args := []any{10, 30}
			run := func() {
				if err := p.QueryInto(ctx, args, &rows); err != nil {
					b.Fatal(err)
				}
				if !rows.Next() {
					b.Fatal("no row")
				}
				if n, ok := rows.Cell(0).Int64(); !ok || n != 2 {
					b.Fatal(n, ok)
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

func TestSessionGraphInvalidation(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openRail(t, mode)
			ctx := t.Context()
			for _, q := range []string{
				railGraph,
				"CREATE TEMP PROPERTY GRAPH broken VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (minutes) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)",
				"CREATE TEMP PROPERTY GRAPH broken VERTEX TABLES (cities WHERE id=20) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)",
			} {
				if _, err := db.Exec(ctx, q); err == nil {
					t.Fatalf("invalid graph accepted: %s", q)
				}
			}
			if p, err := db.Prepare(ctx, "SELECT graph_distance(?,10,30)"); err == nil {
				p.Close()
				t.Fatal("dynamic graph name accepted")
			}
			p, err := db.Prepare(ctx, railDistance)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			q := "DROP TABLE services"
			if mode == "file" {
				q = "DROP INDEX outgoing"
			}
			if _, err := db.Exec(ctx, q); err != nil {
				t.Fatal(q, err)
			}
			var rows vibedb.Cursor
			if err := p.QueryInto(ctx, []any{10, 30}, &rows); err == nil {
				t.Fatal("stale graph plan silently ran after DDL")
			}
		})
	}
}

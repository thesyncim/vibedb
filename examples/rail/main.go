// A graph that is just two tables. Cities are vertices, train services are
// edges, and every route query reads the rows as they are right now.
//
// Run with go run ./examples/rail.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func run(out io.Writer) error {
	db := vibedb.OpenMemory()
	defer db.Close()
	return routes(context.Background(), db, out)
}

func routes(ctx context.Context, db vibedb.DB, out io.Writer) error {
	for _, statement := range []string{
		"CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL)",
		// A service is one directed edge. Both ends are foreign keys.
		`CREATE TABLE services (
			id INTEGER PRIMARY KEY,
			origin INTEGER NOT NULL REFERENCES cities(id),
			destination INTEGER NOT NULL REFERENCES cities(id)
		)`,
		// A file-backed session needs this index to expand a city's
		// outgoing services. Memory can use the foreign key directly.
		"CREATE INDEX outgoing ON services(origin)",
		// The graph is a session-scoped name for the two tables.
		`CREATE TEMP PROPERTY GRAPH rail
			VERTEX TABLES (cities)
			EDGE TABLES (services
				SOURCE KEY (origin) REFERENCES cities
				DESTINATION KEY (destination) REFERENCES cities)`,
		"INSERT INTO cities (id, name) VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon')",
	} {
		if _, err := db.Exec(ctx, statement); err != nil {
			return err
		}
	}

	// PrepareInsert names the table and columns once. Service 1 runs
	// Porto to Coimbra and service 2 runs Coimbra to Lisbon.
	insert, err := db.PrepareInsert(ctx, "services", "id", "origin", "destination")
	if err != nil {
		return err
	}
	defer insert.Close()
	for _, service := range [][]any{{1, 10, 20}, {2, 20, 30}} {
		if _, err := insert.Exec(ctx, service); err != nil {
			return err
		}
	}

	// One prepared query answers after every change. graph_distance counts
	// hops and returns NULL when there is no route.
	distance, err := db.Prepare(ctx, "SELECT graph_distance('rail', ?, ?)")
	if err != nil {
		return err
	}
	defer distance.Close()
	porto, lisbon := 10, 30
	var rows vibedb.Cursor
	show := func(event string) error {
		if err := distance.QueryInto(ctx, []any{porto, lisbon}, &rows); err != nil {
			return err
		}
		if !rows.Next() {
			return errors.Join(errors.New("missing distance result"), rows.Close())
		}
		if rows.Cell(0).IsNull() {
			fmt.Fprintf(out, "%s: no route\n", event)
		} else {
			hops, _ := rows.Cell(0).Int64()
			unit := "hops"
			if hops == 1 {
				unit = "hop"
			}
			fmt.Fprintf(out, "%s: %d %s\n", event, hops, unit)
		}
		return rows.Close()
	}

	if err := show("Porto to Lisbon via Coimbra"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "UPDATE services SET destination = ? WHERE id = ?", lisbon, 1); err != nil {
		return err
	}
	if err := show("Service 1 now runs direct"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "DELETE FROM services WHERE id = ?", 1); err != nil {
		return err
	}
	return show("Service 1 is withdrawn")
}

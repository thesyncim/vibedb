// Run with go run ./examples/rail.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := routes(context.Background(), db); err != nil {
		log.Fatal(err)
	}
}

func routes(ctx context.Context, db vibedb.DB) error {
	for _, q := range []string{
		"CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL)",
		`CREATE TABLE services (
			id INTEGER PRIMARY KEY,
			origin INTEGER NOT NULL REFERENCES cities(id),
			destination INTEGER NOT NULL REFERENCES cities(id)
		)`,
		"CREATE INDEX outgoing ON services(origin)",
		`CREATE TEMP PROPERTY GRAPH rail
			VERTEX TABLES (cities)
			EDGE TABLES (services
				SOURCE KEY (origin) REFERENCES cities
				DESTINATION KEY (destination) REFERENCES cities)`,
		"INSERT INTO cities (id,name) VALUES (10,'Porto'),(20,'Coimbra'),(30,'Lisbon')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			return err
		}
	}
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

	distance, err := db.Prepare(ctx, "SELECT graph_distance('rail', ?, ?)")
	if err != nil {
		return err
	}
	defer distance.Close()
	args := []any{10, 30}
	var rows vibedb.Cursor
	show := func() error {
		if err := distance.QueryInto(ctx, args, &rows); err != nil {
			return err
		}
		if !rows.Next() {
			rows.Close()
			return errors.New("missing distance result")
		}
		if rows.Cell(0).IsNull() {
			fmt.Println("No route")
		} else {
			hops, _ := rows.Cell(0).Int64()
			fmt.Println("Porto to Lisbon, hops =", hops)
		}
		return rows.Close()
	}
	if err := show(); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "UPDATE services SET destination=? WHERE id=?", 30, 1); err != nil {
		return err
	}
	if err := show(); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "DELETE FROM services WHERE id=?", 1); err != nil {
		return err
	}
	return show()
}

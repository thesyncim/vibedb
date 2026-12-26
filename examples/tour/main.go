// One database, two ordinary tables, five kinds of question: relational
// SQL, full-text search, vector similarity, graph routing and a transaction
// that changes what all of them see.
//
// Run with go run ./examples/tour.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// The whole schema. Stops are graph vertices, legs are directed edges, and
// both stay plain tables you can join, index and update.
var schema = []string{
	"CREATE EXTENSION vector",
	`CREATE TABLE stops (
		id INTEGER PRIMARY KEY,
		name TEXT NOT NULL,
		guide TEXT NOT NULL,  -- searched as text
		vibe VECTOR(3)        -- [sea air, food, quiet], ranked by similarity
	)`,
	`CREATE TABLE legs (
		id INTEGER PRIMARY KEY,
		origin INTEGER NOT NULL REFERENCES stops(id),
		destination INTEGER NOT NULL REFERENCES stops(id),
		mode TEXT NOT NULL,
		minutes INTEGER NOT NULL
	)`,
	"CREATE INDEX legs_outgoing ON legs(origin)",
	"CREATE INDEX stops_guide ON stops(guide) USING tin",
	// The graph is a name for the two tables. It copies nothing.
	`CREATE TEMP PROPERTY GRAPH city
		VERTEX TABLES (stops)
		EDGE TABLES (legs SOURCE KEY (origin) REFERENCES stops
		                  DESTINATION KEY (destination) REFERENCES stops)`,
	`INSERT INTO stops (id, name, guide, vibe) VALUES
		(1, 'Harbor',  'Ferry terminal with a fish market and sea views',   '[0.9, 0.4, 0.1]'),
		(2, 'Market',  'Street food, a covered market and late cafés',      '[0.1, 0.9, 0.1]'),
		(3, 'Central', 'Main hall with luggage lockers and a quiet lounge', '[0.0, 0.5, 0.3]'),
		(4, 'Airport', 'Terminal link with luggage trolleys and a lounge',  '[0.2, 0.2, 0.6]')`,
	// Harbor --metro--> Market --metro--> Central --metro--> Airport
	//    +------------------------ferry------------------------^
	`INSERT INTO legs (id, origin, destination, mode, minutes) VALUES
		(10, 1, 2, 'metro', 4), (20, 2, 3, 'metro', 4),
		(30, 3, 4, 'metro', 4), (40, 1, 4, 'ferry', 25)`,
}

const (
	harbor  = 1
	airport = 4
)

func run(out io.Writer) error {
	db := vibedb.OpenMemory()
	defer db.Close()
	return tour(context.Background(), db, out)
}

func tour(ctx context.Context, db vibedb.DB, out io.Writer) error {
	for _, statement := range schema {
		if _, err := db.Exec(ctx, statement); err != nil {
			return err
		}
	}

	// 1. Relational SQL: a join with a filter and an order.
	const departures = `SELECT l.mode, s.name, l.minutes
		FROM legs l JOIN stops s ON s.id = l.destination
		WHERE l.origin = ? ORDER BY l.minutes`
	leaving, err := list(ctx, db, departures, []any{harbor}, func(row *vibedb.Cursor) string {
		mode, _ := row.Cell(0).Text()
		name, _ := row.Cell(1).Text()
		minutes, _ := row.Cell(2).Int64()
		return fmt.Sprintf("%s to %s (%d min)", mode, name, minutes)
	})
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "SQL      Leaving Harbor:", strings.Join(leaving, ", "))

	// 2. Full-text search: "==>" matches, SCORE() ranks with BM25.
	const lounges = `SELECT id, name, SCORE() FROM stops
		WHERE guide ==> ? ORDER BY SCORE() DESC, id`
	var withLounge []int64
	scored, err := list(ctx, db, lounges, []any{"lounge"}, func(row *vibedb.Cursor) string {
		id, _ := row.Cell(0).Int64()
		withLounge = append(withLounge, id)
		name, _ := row.Cell(1).Text()
		score, _ := row.Cell(2).Float64()
		return fmt.Sprintf("%s (%.2f)", name, score)
	})
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "Search   Guides that mention a lounge:", strings.Join(scored, ", "))

	// 3. Vector similarity: "<=>" is cosine distance, smaller is closer.
	// In memory this ranks by an exact scan. See examples/vectors for an
	// HNSW index on a file catalog.
	const similar = "SELECT name, vibe <=> ? FROM stops ORDER BY vibe <=> ? LIMIT 2"
	const seafood = "[1, 1, 0]"
	closest, err := list(ctx, db, similar, []any{seafood, seafood}, func(row *vibedb.Cursor) string {
		name, _ := row.Cell(0).Text()
		distance, _ := row.Cell(1).Float64()
		return fmt.Sprintf("%s (%.2f)", name, distance)
	})
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "Vectors  Closest to food by the sea:", strings.Join(closest, ", "))

	// 4. Graph: the fastest route, weighted by the minutes column.
	names, err := stopNames(ctx, db)
	if err != nil {
		return err
	}
	fastest, err := route(ctx, db, names)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "Graph    Harbor to Airport:", fastest)

	// 5. Together: feed the search hits to the router.
	cost, err := db.Prepare(ctx, "SELECT graph_cost('city', ?, ?, 'minutes')")
	if err != nil {
		return err
	}
	defer cost.Close()
	var reach []string
	var row vibedb.Cursor
	for _, stop := range withLounge {
		if err := cost.QueryInto(ctx, []any{harbor, stop}, &row); err != nil {
			return err
		}
		if row.Next() && !row.Cell(0).IsNull() {
			minutes, _ := row.Cell(0).Int64()
			reach = append(reach, fmt.Sprintf("%s in %d min", names[stop], minutes))
		}
		if err := row.Close(); err != nil {
			return err
		}
	}
	fmt.Fprintln(out, "Together A lounge from Harbor:", strings.Join(reach, ", "))

	// Track repairs close the first metro leg. One transaction reroutes it
	// as a bus and rewrites Market's guide. Try it, look, then roll back.
	fmt.Fprintln(out, "\nTrack repairs: reroute leg 10 as a bus to Central, in a transaction.")
	repairs := []string{
		"UPDATE legs SET destination = 3, mode = 'bus', minutes = 10 WHERE id = 10",
		"UPDATE stops SET guide = 'Closed for track repairs' WHERE id = 2",
	}
	if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
		return err
	}
	for _, statement := range repairs {
		if _, err := db.Exec(ctx, statement); err != nil {
			return errors.Join(err, db.Rollback(ctx))
		}
	}
	inside, err := route(ctx, db, names)
	if err != nil {
		return errors.Join(err, db.Rollback(ctx))
	}
	fmt.Fprintln(out, "  Inside the transaction:", inside)
	if err := db.Rollback(ctx); err != nil {
		return err
	}
	after, err := route(ctx, db, names)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "  After ROLLBACK:        ", after)

	// Now for real. WithTx commits both updates together.
	err = vibedb.WithTx(ctx, db, vibedb.TxOptions{}, func(tx vibedb.DB) error {
		for _, statement := range repairs {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	committed, err := route(ctx, db, names)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "  After COMMIT:          ", committed)

	closed, err := list(ctx, db, "SELECT name FROM stops WHERE guide ==> ?", []any{"closed"}, func(row *vibedb.Cursor) string {
		name, _ := row.Cell(0).Text()
		return name
	})
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "  Search for closed:     ", strings.Join(closed, ", "))
	return nil
}

// list runs a query and formats each row. It closes the cursor before it
// returns, because a session serves one open result at a time.
func list(ctx context.Context, db vibedb.DB, query string, args []any, format func(*vibedb.Cursor) string) ([]string, error) {
	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var lines []string
	for rows.Next() {
		lines = append(lines, format(rows))
	}
	return lines, rows.Close()
}

// stopNames loads the id to name mapping used to print routes.
func stopNames(ctx context.Context, db vibedb.DB) (map[int64]string, error) {
	rows, err := db.Query(ctx, "SELECT id, name FROM stops")
	if err != nil {
		return nil, err
	}
	names := make(map[int64]string)
	for rows.Next() {
		id, _ := rows.Cell(0).Int64()
		name, _ := rows.Cell(1).Text()
		// A text cell borrows from the cursor. Copy it to keep it.
		names[id] = strings.Clone(name)
	}
	return names, rows.Close()
}

// route asks for the fastest path from Harbor to Airport. graph_path returns
// the stop ids as a JSON array, and graph_cost the total of the weight column.
// Both projections share one search.
func route(ctx context.Context, db vibedb.DB, names map[int64]string) (summary string, err error) {
	const fastest = `SELECT graph_path('city', ?, ?, 'minutes'),
		graph_cost('city', ?, ?, 'minutes')`
	rows, err := db.Query(ctx, fastest, harbor, airport, harbor, airport)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	if !rows.Next() || rows.Cell(0).IsNull() {
		return "no route", nil
	}
	var ids []int64
	if err := json.Unmarshal(rows.Cell(0).JSON(), &ids); err != nil {
		return "", err
	}
	minutes, _ := rows.Cell(1).Int64()
	stops := make([]string, len(ids))
	for i, id := range ids {
		stops[i] = names[id]
	}
	return fmt.Sprintf("%s (%d min)", strings.Join(stops, " > "), minutes), nil
}

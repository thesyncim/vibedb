// Full-text search over a station guide. A tin index on an ordinary text
// column ranks matches with BM25 and follows every write to the table.
//
// Run with go run ./examples/search.
package main

import (
	"context"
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

func run(out io.Writer) error {
	ctx := context.Background()
	db := vibedb.OpenMemory()
	defer db.Close()

	for _, statement := range []string{
		"CREATE TABLE stations (id INTEGER PRIMARY KEY, name TEXT NOT NULL, guide TEXT NOT NULL)",
		`INSERT INTO stations (id, name, guide) VALUES
			(1, 'Harbor',  'Ferry terminal with a fish market and sea views'),
			(2, 'Market',  'Street food, a covered market and late cafés'),
			(3, 'Central', 'Main hall with luggage lockers and a quiet lounge'),
			(4, 'Airport', 'Terminal link with luggage trolleys and a lounge')`,
		// The index covers one text column. Rows already in the table are indexed.
		"CREATE INDEX stations_guide ON stations(guide) USING tin",
	} {
		if _, err := db.Exec(ctx, statement); err != nil {
			return err
		}
	}

	// "==>" tests a search expression. SCORE() is the BM25 relevance of the
	// row, and it is higher for stronger matches. The whole expression is
	// one bound string, so user input never becomes SQL.
	search, err := db.Prepare(ctx, `SELECT name, SCORE() FROM stations
		WHERE guide ==> ? ORDER BY SCORE() DESC, id LIMIT 5`)
	if err != nil {
		return err
	}
	defer search.Close()

	var rows vibedb.Cursor
	show := func(expression string) error {
		if err := search.QueryInto(ctx, []any{expression}, &rows); err != nil {
			return err
		}
		var hits []string
		for rows.Next() {
			name, _ := rows.Cell(0).Text()
			score, _ := rows.Cell(1).Float64()
			hits = append(hits, fmt.Sprintf("%s (%.2f)", name, score))
		}
		if len(hits) == 0 {
			hits = []string{"no match"}
		}
		fmt.Fprintf(out, "%-20s -> %s\n", expression, strings.Join(hits, ", "))
		return rows.Close()
	}

	for _, expression := range []string{
		`lounge`,               // two guides mention a lounge
		`cafes`,                // the analyzer folds the accent in "cafés"
		`market AND NOT ferry`, // operators are uppercase
		`"luggage lockers"`,    // a phrase: these words, in this order
		`ferr*`,                // a prefix
		`escalator`,            // nobody has one
	} {
		if err := show(expression); err != nil {
			return err
		}
	}

	// The index follows the table. There is nothing to refresh or rebuild.
	const renovate = "UPDATE stations SET guide = 'Street food, a covered market and a new lounge' WHERE id = 2"
	if _, err := db.Exec(ctx, renovate); err != nil {
		return err
	}
	fmt.Fprintln(out, "Market opens a lounge with one UPDATE.")
	return show(`lounge`)
}

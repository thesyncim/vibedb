// A reservation survives a restart. Train 7 has two seats, and each "run"
// below opens the database, sells one seat and closes it again, the way
// three separate processes would.
//
// Run with go run ./examples/restart.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func run(out io.Writer) (err error) {
	// The example cleans up after itself. A real application keeps the
	// directory: the catalog file and its siblings are the database.
	dir, err := os.MkdirTemp("", "vibedb-restart-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	catalog := filepath.Join(dir, "rail.vdb")

	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		result, err := sell(ctx, catalog)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Run %d: %s\n", i, result)
	}

	files, err := list(dir)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "On disk:", strings.Join(files, "  "))
	return nil
}

// sell is one whole program run: open, sell a seat, close.
func sell(ctx context.Context, catalog string) (result string, err error) {
	// Open creates the catalog if it is absent and takes its writer lease.
	// Close releases the lease so the next run can open the same files.
	db, err := vibedb.Open(catalog)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	// Both statements are safe to repeat. The table is created once, and
	// ON CONFLICT DO NOTHING keeps the seat count from an earlier run.
	if _, err := db.Exec(ctx, "CREATE TABLE IF NOT EXISTS trains (id INTEGER PRIMARY KEY, seats INTEGER NOT NULL)"); err != nil {
		return "", err
	}
	if _, err := db.Exec(ctx, "INSERT INTO trains (id, seats) VALUES (?, ?) ON CONFLICT DO NOTHING", 7, 2); err != nil {
		return "", err
	}

	var rows vibedb.Cursor
	const reserve = "UPDATE trains SET seats = seats - 1 WHERE id = ? AND seats > 0 RETURNING seats"
	if err := db.QueryInto(ctx, reserve, []any{7}, &rows); err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	if !rows.Next() {
		return "sold out", nil
	}
	left, ok := rows.Cell(0).Int64()
	if !ok {
		return "", errors.New("expected an integer seat count")
	}
	return fmt.Sprintf("sold a seat, %d left", left), nil
}

// list names what the database left in its directory, marking directories.
// os.ReadDir already returns entries sorted by name.
func list(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			name += "/"
		}
		names = append(names, name)
	}
	return names, nil
}

// Nearest-neighbor search with an HNSW index. Each station gets a hand-made
// three-number "vibe" so you can check the answers by eye. A real
// application stores embeddings from a model in the same kind of column.
//
// Run with go run ./examples/vectors.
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

// "<=>" is cosine distance: 0 means the same direction, and smaller ranks
// first. The query vector is bound twice, once to print the distance and
// once to rank by it.
const nearest = `SELECT name, vibe <=> ? FROM stations
	ORDER BY vibe <=> ? LIMIT 2`

// Vectors are bound as bracketed text. The coordinates mean
// [sea air, food, quiet], so this asks for food by the sea.
const seafood = "[1, 1, 0]"

func run(out io.Writer) (err error) {
	// An HNSW index needs a file catalog, so this example works in a
	// temporary directory and removes it when it finishes.
	dir, err := os.MkdirTemp("", "vibedb-vectors-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	catalog := filepath.Join(dir, "stations.vdb")

	ctx := context.Background()
	if err := build(ctx, catalog, out); err != nil {
		return err
	}
	return reopen(ctx, catalog, out)
}

// build creates the table and its index, then asks three questions.
func build(ctx context.Context, catalog string, out io.Writer) (err error) {
	db, err := vibedb.Open(catalog)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	for _, statement := range []string{
		"CREATE EXTENSION vector",
		// VECTOR(3) fixes the number of coordinates in every row.
		"CREATE TABLE stations (id INTEGER PRIMARY KEY, name TEXT NOT NULL, vibe VECTOR(3))",
		`INSERT INTO stations (id, name, vibe) VALUES
			(1, 'Harbor',  '[0.9, 0.4, 0.1]'),
			(2, 'Market',  '[0.1, 0.9, 0.1]'),
			(3, 'Central', '[0.0, 0.5, 0.3]'),
			(4, 'Airport', '[0.2, 0.2, 0.6]')`,
		`CREATE INDEX stations_vibe ON stations (vibe) USING hnsw
			WITH (metric = 'cosine', quantization = 'f32')`,
	} {
		if _, err := db.Exec(ctx, statement); err != nil {
			return err
		}
	}
	if err := show(ctx, db, out, "Food by the sea", nearest); err != nil {
		return err
	}

	// An ordinary WHERE clause narrows the candidates.
	const elsewhere = `SELECT name, vibe <=> ? FROM stations
		WHERE name <> 'Harbor' ORDER BY vibe <=> ? LIMIT 2`
	if err := show(ctx, db, out, "Not Harbor again", elsewhere); err != nil {
		return err
	}

	// New rows join the index as they are written.
	const pier = "INSERT INTO stations (id, name, vibe) VALUES (5, 'Pier', '[0.7, 0.7, 0.0]')"
	if _, err := db.Exec(ctx, pier); err != nil {
		return err
	}
	return show(ctx, db, out, "After Pier opens", nearest)
}

// reopen shows that the index is part of the database on disk.
func reopen(ctx context.Context, catalog string, out io.Writer) (err error) {
	db, err := vibedb.Open(catalog)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return show(ctx, db, out, "After a restart", nearest)
}

// show runs one ranked query and prints each name with its distance.
func show(ctx context.Context, db vibedb.DB, out io.Writer, label, query string) error {
	rows, err := db.Query(ctx, query, seafood, seafood)
	if err != nil {
		return err
	}
	var hits []string
	for rows.Next() {
		name, _ := rows.Cell(0).Text()
		distance, _ := rows.Cell(1).Float64()
		hits = append(hits, fmt.Sprintf("%s (%.2f)", name, distance))
	}
	fmt.Fprintf(out, "%-17s %s\n", label+":", strings.Join(hits, ", "))
	return rows.Close()
}

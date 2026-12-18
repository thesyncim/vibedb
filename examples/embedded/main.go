// The smallest complete program: create a table, write one row with a
// prepared insert and read it back as typed Go values.
//
// Run with go run ./examples/embedded.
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
	ctx := context.Background()
	db := vibedb.OpenMemory()
	defer db.Close()

	if _, err := db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team STRING)"); err != nil {
		return err
	}

	// PrepareInsert names the table and columns once. Each Exec binds one row.
	insert, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
	if err != nil {
		return err
	}
	defer insert.Close()
	if _, err := insert.Exec(ctx, []any{1, 42, "blue"}); err != nil {
		return err
	}

	// QueryInto fills a cursor you own, so a loop can reuse it. A cell
	// accessor reports false when the stored value has another type.
	var rows vibedb.Cursor
	const lookup = "SELECT score, team FROM scores WHERE id = ?"
	if err := db.QueryInto(ctx, lookup, []any{1}, &rows); err != nil {
		return err
	}
	if rows.Next() {
		score, isNumber := rows.Cell(0).Int64()
		team, isText := rows.Cell(1).Text()
		if !isNumber || !isText {
			return errors.Join(errors.New("unexpected score or team type"), rows.Close())
		}
		fmt.Fprintln(out, team, score)
	}
	return rows.Close()
}

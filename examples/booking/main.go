// Two people try to book the last seat on a train. Exactly one gets it.
//
// Run with go run ./examples/booking.
package main

import (
	"context"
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
	// An in-memory database is private to this session and needs no files.
	db := vibedb.OpenMemory()
	defer db.Close()
	return book(context.Background(), db, out)
}

// book takes the vibedb.DB interface, so the same code runs unchanged on a
// local file (vibedb.Open) or a remote session (vibedb.OpenRemote).
func book(ctx context.Context, db vibedb.DB, out io.Writer) error {
	if _, err := db.Exec(ctx, "CREATE TABLE trains (id INTEGER PRIMARY KEY, seats INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "INSERT INTO trains (id, seats) VALUES (?, ?)", 7, 1); err != nil {
		return err
	}
	fmt.Fprintln(out, "Train 7 has 1 seat left.")

	// The check and the decrement are one statement, so there is no gap
	// between "is a seat free?" and "take it". RETURNING reports the new
	// count without a second read.
	reserve, err := db.Prepare(ctx, `UPDATE trains SET seats = seats - 1
		WHERE id = ? AND seats > 0 RETURNING seats`)
	if err != nil {
		return err
	}
	defer reserve.Close()

	// One cursor serves every execution. Close it before the next call.
	var rows vibedb.Cursor
	for _, name := range []string{"Ana", "Sam"} {
		if err := reserve.QueryInto(ctx, []any{7}, &rows); err != nil {
			return err
		}
		if rows.Next() {
			left, _ := rows.Cell(0).Int64()
			fmt.Fprintf(out, "%s books a seat: confirmed, %d left\n", name, left)
		} else {
			// No row matched "seats > 0", so nothing changed.
			fmt.Fprintf(out, "%s books a seat: sold out\n", name)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

package main

import (
	"context"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	db := vibedb.OpenMemory()
	defer db.Close()
	return book(context.Background(), db)
}

func book(ctx context.Context, db vibedb.DB) error {
	if _, err := db.Exec(ctx, "CREATE TABLE trains (id INTEGER PRIMARY KEY, seats INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "INSERT INTO trains (id, seats) VALUES (?, ?)", 7, 1); err != nil {
		return err
	}

	reserve, err := db.Prepare(ctx, `UPDATE trains SET seats = seats - 1
		WHERE id = ? AND seats > 0 RETURNING seats`)
	if err != nil {
		return err
	}
	defer reserve.Close()

	var rows vibedb.Cursor
	for _, name := range []string{"Ana", "Sam"} {
		if err := reserve.QueryInto(ctx, []any{7}, &rows); err != nil {
			return err
		}
		booked := rows.Next()
		if err := rows.Close(); err != nil {
			return err
		}
		fmt.Println(name, booked)
	}
	return nil
}

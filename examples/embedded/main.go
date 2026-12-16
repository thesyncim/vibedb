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
	ctx := context.Background()
	db := vibedb.OpenMemory()
	defer db.Close()

	if _, err := db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, profile JSON)"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "INSERT INTO scores (id, score, profile) VALUES (?, ?, ?)", 1, 42, []byte(`{"team":"blue"}`)); err != nil {
		return err
	}

	var rows vibedb.Cursor
	const lookup = "SELECT score, profile.team FROM scores WHERE id = ?"
	if err := db.QueryInto(ctx, lookup, []any{1}, &rows); err != nil {
		return err
	}
	if rows.Next() {
		score, number := rows.Cell(0).Int64()
		team, text := rows.Cell(1).Text()
		if !number || !text {
			rows.Close()
			return fmt.Errorf("unexpected score or team type")
		}
		fmt.Println(team, score)
	}
	return rows.Close()
}

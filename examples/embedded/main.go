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

	if _, err := db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team STRING)"); err != nil {
		return err
	}
	insert, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
	if err != nil {
		return err
	}
	defer insert.Close()
	if _, err := insert.Exec(ctx, []any{1, 42, "blue"}); err != nil {
		return err
	}

	var rows vibedb.Cursor
	const lookup = "SELECT score, team FROM scores WHERE id = ?"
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

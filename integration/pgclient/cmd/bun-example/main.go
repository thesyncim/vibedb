// Command bun-example uses Bun's PostgreSQL dialect with a private VibeDB database.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

type Book struct {
	ID    int64  `bun:",pk,autoincrement"`
	Title string `bun:",notnull"`
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) (err error) {
	db := bun.NewDB(driver.OpenMemory(), pgdialect.New())
	defer func() { err = errors.Join(err, db.Close()) }()

	if _, err := db.NewCreateTable().Model((*Book)(nil)).Exec(ctx); err != nil {
		return err
	}
	book := Book{Title: "The Left Hand of Darkness"}
	if _, err := db.NewInsert().Model(&book).Exec(ctx); err != nil {
		return err
	}

	var found Book
	if err := db.NewSelect().Model(&found).Where("id = ?", book.ID).Scan(ctx); err != nil {
		return err
	}
	fmt.Println(found.ID, found.Title)
	return nil
}

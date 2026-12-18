// The standard library's database/sql on top of VibeDB: a departures board,
// then a booking that must not oversell. Use this API when you want a
// connection pool, an ORM or code that already speaks database/sql.
//
// Run with go run ./examples/databasesql.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"github.com/thesyncim/vibedb/sql/driver"
)

func main() {
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}

var errSoldOut = errors.New("sold out")

func run(out io.Writer) (err error) {
	ctx := context.Background()

	// OpenMemory returns an ordinary *sql.DB. For a file, use
	// driver.OpenPool("rail.vdb") or sql.Open("vibedb", "rail.vdb").
	db := driver.OpenMemory()
	defer func() { err = errors.Join(err, db.Close()) }()

	for _, statement := range []string{
		`CREATE TABLE trains (
			id INTEGER PRIMARY KEY,
			destination TEXT NOT NULL,
			departs TEXT NOT NULL,
			seats INTEGER NOT NULL
		)`,
		`CREATE TABLE bookings (
			id INTEGER PRIMARY KEY,
			train INTEGER NOT NULL REFERENCES trains(id),
			passenger TEXT NOT NULL,
			seats INTEGER NOT NULL
		)`,
		`INSERT INTO trains (id, destination, departs, seats) VALUES
			(7, 'Lisbon', '09:00', 2), (12, 'Braga', '09:30', 40), (3, 'Faro', '08:15', 0)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}

	fmt.Fprintln(out, "Departures with free seats")
	if err := board(ctx, db, out); err != nil {
		return err
	}

	if err := book(ctx, db, 1, 7, "Ana", 2); err != nil {
		return err
	}
	fmt.Fprintln(out, "Ana books 2 seats to Lisbon.")

	// Sam's booking fails after the seat check. The transaction rolls back,
	// so no booking row is left behind.
	if err := book(ctx, db, 2, 7, "Sam", 1); !errors.Is(err, errSoldOut) {
		return fmt.Errorf("expected sold out, got %v", err)
	}
	fmt.Fprintln(out, "Sam asks for 1 seat to Lisbon: sold out.")

	var bookings, seats int64
	const totals = "SELECT COUNT(*), SUM(seats) FROM bookings"
	if err := db.QueryRowContext(ctx, totals).Scan(&bookings, &seats); err != nil {
		return err
	}
	fmt.Fprintf(out, "Recorded: %d booking, %d seats\n", bookings, seats)

	fmt.Fprintln(out, "Departures with free seats")
	return board(ctx, db, out)
}

// board lists the trains that still have seats, earliest first.
func board(ctx context.Context, db *sql.DB, out io.Writer) (err error) {
	const query = "SELECT departs, destination, id, seats FROM trains WHERE seats > 0 ORDER BY departs"
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var departs, destination string
		var id, seats int64
		if err := rows.Scan(&departs, &destination, &id, &seats); err != nil {
			return err
		}
		fmt.Fprintf(out, "  %s  %-7s train %-3d %d seats\n", departs, destination, id, seats)
	}
	return rows.Err()
}

// book records a booking and takes the seats in one transaction.
// driver.WithTx commits when the callback returns nil and rolls back otherwise.
func book(ctx context.Context, db *sql.DB, id, train int64, passenger string, seats int64) error {
	return driver.WithTx(ctx, db, nil, func(tx *sql.Tx) error {
		const record = "INSERT INTO bookings (id, train, passenger, seats) VALUES (?, ?, ?, ?)"
		if _, err := tx.ExecContext(ctx, record, id, train, passenger, seats); err != nil {
			return err
		}
		const take = "UPDATE trains SET seats = seats - ? WHERE id = ? AND seats >= ?"
		taken, err := tx.ExecContext(ctx, take, seats, train, seats)
		if err != nil {
			return err
		}
		if n, err := taken.RowsAffected(); err != nil {
			return err
		} else if n != 1 {
			return errSoldOut
		}
		return nil
	})
}

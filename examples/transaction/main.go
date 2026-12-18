// Ana wants to move from the 09:00 train to the 10:00. Rebooking touches
// three rows, and a transaction makes them change together or not at all.
//
// Run with go run ./examples/transaction.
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

var errTrainFull = errors.New("train is full")

func run(out io.Writer) error {
	db := vibedb.OpenMemory()
	defer db.Close()
	return story(context.Background(), db, out)
}

// story takes the vibedb.DB interface. The same transaction code runs on an
// in-memory, file-backed or remote session.
func story(ctx context.Context, db vibedb.DB, out io.Writer) error {
	for _, statement := range []string{
		"CREATE TABLE trains (id INTEGER PRIMARY KEY, departs TEXT NOT NULL, seats INTEGER NOT NULL)",
		`CREATE TABLE tickets (
			passenger TEXT PRIMARY KEY,
			train INTEGER NOT NULL REFERENCES trains(id)
		)`,
		"INSERT INTO trains (id, departs, seats) VALUES (7, '09:00', 0), (9, '10:00', 0)",
		"INSERT INTO tickets (passenger, train) VALUES ('Ana', 7), ('Sam', 9)",
	} {
		if _, err := db.Exec(ctx, statement); err != nil {
			return err
		}
	}
	if err := report(ctx, db, out, "Start"); err != nil {
		return err
	}

	// The 10:00 is full. The callback frees Ana's old seat first, then fails
	// to take a new one. WithTx rolls back, so the freed seat is not lost.
	err := rebook(ctx, db, "Ana", 7, 9)
	if !errors.Is(err, errTrainFull) {
		return fmt.Errorf("expected a full train, got %v", err)
	}
	fmt.Fprintln(out, "Rebook Ana: the 10:00 is full, rolled back")
	if err := report(ctx, db, out, "After rollback"); err != nil {
		return err
	}

	// Sam cancels. His ticket and the seat count change in one commit.
	err = vibedb.WithTx(ctx, db, vibedb.TxOptions{}, func(tx vibedb.DB) error {
		if _, err := tx.Exec(ctx, "DELETE FROM tickets WHERE passenger = ?", "Sam"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE trains SET seats = seats + 1 WHERE id = ?", 9)
		return err
	})
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "Sam cancels his 10:00 ticket")

	if err := rebook(ctx, db, "Ana", 7, 9); err != nil {
		return err
	}
	fmt.Fprintln(out, "Rebook Ana: committed")
	return report(ctx, db, out, "End")
}

// rebook moves one passenger between trains. WithTx begins the transaction,
// commits if the callback returns nil and rolls back if it returns an error.
// Every statement must use tx, the session passed to the callback.
func rebook(ctx context.Context, db vibedb.DB, passenger string, from, to int) error {
	opts := vibedb.TxOptions{Isolation: vibedb.IsolationSerializable}
	return vibedb.WithTx(ctx, db, opts, func(tx vibedb.DB) error {
		if _, err := tx.Exec(ctx, "UPDATE trains SET seats = seats + 1 WHERE id = ?", from); err != nil {
			return err
		}
		taken, err := tx.Exec(ctx, "UPDATE trains SET seats = seats - 1 WHERE id = ? AND seats > 0", to)
		if err != nil {
			return err
		}
		if taken.RowsAffected != 1 {
			return errTrainFull
		}
		moved, err := tx.Exec(ctx, "UPDATE tickets SET train = ? WHERE passenger = ? AND train = ?", to, passenger, from)
		if err != nil {
			return err
		}
		if moved.RowsAffected != 1 {
			return fmt.Errorf("%s has no ticket for train %d", passenger, from)
		}
		return nil
	})
}

// report prints the free seats on each train and the train Ana holds.
func report(ctx context.Context, db vibedb.DB, out io.Writer, label string) error {
	const board = `SELECT t.departs, t.seats, k.passenger
		FROM trains t LEFT JOIN tickets k ON k.train = t.id AND k.passenger = 'Ana'
		ORDER BY t.id`
	rows, err := db.Query(ctx, board)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%-15s", label+":")
	for rows.Next() {
		departs, _ := rows.Cell(0).Text()
		seats, _ := rows.Cell(1).Int64()
		fmt.Fprintf(out, " %s has %d free", departs, seats)
		if !rows.Cell(2).IsNull() {
			fmt.Fprint(out, " (Ana)")
		}
		fmt.Fprint(out, ".")
	}
	fmt.Fprintln(out)
	return rows.Close()
}

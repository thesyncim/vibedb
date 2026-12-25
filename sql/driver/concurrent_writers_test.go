package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

// TestConcurrentWritersLoseNothing runs clients that contend for the same rows
// with every kind of single-table statement and checks that each acknowledged
// change took effect once, is seen by its own client at once, never goes back
// for a reader, and survives a reopen.
func TestConcurrentWritersLoseNothing(t *testing.T) {
	const clients, rounds, hot = 8, 120, 5
	path := filepath.Join(t.TempDir(), "db")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, ddl := range []string{
		`CREATE TABLE counters (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, note TEXT)`,
		`CREATE INDEX counters_v ON counters (v)`,
		`CREATE TABLE plain (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)`,
		`CREATE TABLE claims (id BIGINT PRIMARY KEY, u BIGINT NOT NULL UNIQUE)`,
		`CREATE TABLE parents (id BIGINT PRIMARY KEY)`,
		`CREATE TABLE children (id BIGINT PRIMARY KEY, p BIGINT NOT NULL REFERENCES parents (id))`,
		`INSERT INTO parents VALUES (0), (1), (2), (3), (4)`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for id := range hot {
		for _, table := range []string{"counters (id, v)", "plain (id, v)"} {
			if _, err := db.ExecContext(ctx, "INSERT INTO "+table+" VALUES ($1, 0)", id); err != nil {
				t.Fatal(err)
			}
		}
	}

	var counted, plain [hot]atomic.Int64
	var claimed, private, children, parentsGone atomic.Int64
	var claimedBy [rounds]atomic.Int64
	client := func(c int) error {
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		rng := rand.New(rand.NewPCG(uint64(c), 7))
		exec := func(query string, args ...any) (int64, error) {
			res, err := conn.ExecContext(ctx, query, args...)
			if err != nil {
				return 0, err
			}
			return res.RowsAffected()
		}
		var seen [hot]int64
		for round := range rounds {
			id := rng.IntN(hot)
			own := int64(1000 + c*rounds + round)
			var before, after int64
			counter := func() error {
				return conn.QueryRowContext(ctx, `SELECT v FROM counters WHERE id = $1`, id).Scan(&after)
			}
			if err := counter(); err != nil {
				return err
			}
			if before = after; before < seen[id] {
				return fmt.Errorf("counter %d went from %d to %d", id, seen[id], before)
			}
			switch round % 4 {
			case 3: // a transaction that reads what it writes, then tries again
				for {
					tx, err := conn.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					var v int64
					if err = tx.QueryRowContext(ctx, `SELECT v FROM counters WHERE id = $1`, id).Scan(&v); err == nil {
						_, err = tx.ExecContext(ctx, `UPDATE counters SET v = v + 1 WHERE id = $1`, id)
					}
					if err == nil && round%8 == 3 {
						if _, err = tx.ExecContext(ctx, `UPDATE plain SET v = v + 1 WHERE id = $1`, id); err == nil {
							_, err = tx.ExecContext(ctx, `INSERT INTO claims VALUES ($1, $1)`, -own)
						}
					}
					if err == nil {
						err = tx.Commit()
					} else {
						err = errors.Join(err, tx.Rollback())
					}
					if errors.Is(err, ErrTransactionConflict) {
						continue
					} else if err != nil {
						return fmt.Errorf("transaction: %w", err)
					}
					if round%8 == 3 {
						plain[id].Add(1)
						private.Add(1)
					}
					break
				}
			case 0:
				if n, err := exec(`UPDATE counters SET v = v + 1 WHERE id = $1`, id); err != nil || n != 1 {
					return fmt.Errorf("update: %d %w", n, err)
				}
			case 1:
				if _, err := exec(`INSERT INTO counters (id, v) VALUES ($1, 0) ON CONFLICT (id) DO UPDATE SET v = counters.v + 1`, id); err != nil {
					return fmt.Errorf("upsert: %w", err)
				}
			case 2:
				var v int64
				if err := conn.QueryRowContext(ctx, `UPDATE counters SET v = v + 1, note = $2 WHERE id = $1 RETURNING v`, id, fmt.Sprint(own)).Scan(&v); err != nil {
					return fmt.Errorf("returning: %w", err)
				} else if v <= before {
					return fmt.Errorf("returned %d after %d", v, before)
				}
			}
			counted[id].Add(1)
			if err := counter(); err != nil {
				return err
			}
			if after <= before {
				return fmt.Errorf("counter %d is %d after a change of %d", id, after, before)
			}
			seen[id] = after

			update := `UPDATE plain SET v = v + 1 WHERE id = $1`
			if round%2 == 0 {
				update = `UPDATE plain SET v = v + 1 WHERE id = $1 AND v >= 0`
			}
			if n, err := exec(update, id); err != nil || n != 1 {
				return fmt.Errorf("plain update: %d %w", n, err)
			}
			plain[id].Add(1)

			// Every client wants this value, and one may have it.
			switch _, err := exec(`INSERT INTO claims VALUES ($1, $2)`, own, round); {
			case err == nil:
				claimed.Add(1)
				if claimedBy[round].Add(1) != 1 {
					return fmt.Errorf("unique value %d claimed twice", round)
				}
			case !errors.Is(err, ErrUniqueConstraint):
				return fmt.Errorf("claim: %w", err)
			}

			// A parent that goes takes no child with it.
			parent := rng.IntN(5)
			switch _, err := exec(`INSERT INTO children VALUES ($1, $2)`, own, parent); {
			case err == nil:
				children.Add(1)
				if round%4 == 0 {
					if n, err := exec(`DELETE FROM children WHERE id = $1`, own); err != nil || n != 1 {
						return fmt.Errorf("delete child: %d %w", n, err)
					}
					children.Add(-1)
				}
			case !errors.Is(err, ErrForeignKeyViolation):
				return fmt.Errorf("child: %w", err)
			}
			if round > rounds*3/4 {
				n, err := exec(`DELETE FROM parents WHERE id = $1`, parent)
				if err != nil && !errors.Is(err, ErrForeignKeyViolation) {
					return fmt.Errorf("delete parent: %w", err)
				}
				parentsGone.Add(n)
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	errs := make([]error, clients)
	for c := range clients {
		wg.Go(func() { errs[c] = client(c) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}

	check := func(when string) {
		t.Helper()
		one := func(want int64, query string, args ...any) {
			t.Helper()
			var got int64
			if err := db.QueryRowContext(ctx, query, args...).Scan(&got); err != nil || got != want {
				t.Fatalf("%s: %s %v = %d %v, want %d", when, query, args, got, err, want)
			}
		}
		for id := range hot {
			one(counted[id].Load(), `SELECT v FROM counters WHERE id = $1`, id)
			one(plain[id].Load(), `SELECT v FROM plain WHERE id = $1`, id)
		}
		one(rounds, `SELECT COUNT(*) FROM claims WHERE id > 0`)
		one(claimed.Load(), `SELECT COUNT(*) FROM claims WHERE id > 0`)
		one(private.Load(), `SELECT COUNT(*) FROM claims WHERE u < 0`)
		one(children.Load(), `SELECT COUNT(*) FROM children`)
		one(5-parentsGone.Load(), `SELECT COUNT(*) FROM parents`)
		one(children.Load(), `SELECT COUNT(*) FROM children c JOIN parents p ON p.id = c.p`)
	}
	check("before reopening")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = sql.Open("vibedb", path); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check("after reopening")
}

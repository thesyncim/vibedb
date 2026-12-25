package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// Statements that wait for the lock are run by whichever connection has it.
// Each must still get its own result, error and rows.
func TestQueuedWritesKeepTheirResults(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, ddl := range []string{
		"CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT)",
		"CREATE TABLE b (id BIGINT PRIMARY KEY, v BIGINT UNIQUE)",
		"INSERT INTO a VALUES (0, 0)",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	const clients, rounds = 12, 60
	var wg sync.WaitGroup
	for client := range clients {
		wg.Go(func() {
			ctx := context.Background()
			if client%2 == 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
			}
			for round := range rounds {
				id := int64(1 + client*rounds + round)
				if res, err := db.ExecContext(ctx, "INSERT INTO a VALUES (?, ?)", id, id); err != nil {
					t.Errorf("insert a: %v", err)
				} else if n, _ := res.RowsAffected(); n != 1 {
					t.Errorf("insert a changed %d rows", n)
				}
				if _, err := db.ExecContext(ctx, "INSERT INTO a VALUES (?, ?)", id, id); !errors.Is(err, ErrDuplicatePrimaryKey) {
					t.Errorf("duplicate insert: %v", err)
				}
				var got int64
				if err := db.QueryRowContext(ctx, "INSERT INTO b VALUES (?, ?) RETURNING id", id, -id).Scan(&got); err != nil || got != id {
					t.Errorf("returning gave %d, %v; want %d", got, err, id)
				}
				if res, err := db.ExecContext(ctx, "UPDATE a SET v = v + 1 WHERE id = 0"); err != nil {
					t.Errorf("update: %v", err)
				} else if n, _ := res.RowsAffected(); n != 1 {
					t.Errorf("update changed %d rows", n)
				}
				// Not brief: it looks at every row.
				if round%20 == 0 {
					if _, err := db.ExecContext(ctx, "UPDATE a SET v = v WHERE v = ?", id); err != nil {
						t.Errorf("scan update: %v", err)
					}
				}
			}
		})
	}
	wg.Wait()
	var rows, count int64
	if err := db.QueryRow("SELECT COUNT(*) FROM a").Scan(&rows); err != nil || rows != 1+clients*rounds {
		t.Errorf("a has %d rows, %v; want %d", rows, err, 1+clients*rounds)
	}
	if err := db.QueryRow("SELECT v FROM a WHERE id = 0").Scan(&count); err != nil || count != clients*rounds {
		t.Errorf("counter is %d, %v; want %d", count, err, clients*rounds)
	}
}

// A statement can be cancelled while it waits in the queue, and those behind it
// still get their turns.
func TestQueuedWriteCancels(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT)"); err != nil {
		t.Fatal(err)
	}
	var core *database
	client, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Raw(func(c any) error { core = c.(*conn).db; return nil }); err != nil {
		t.Fatal(err)
	}
	client.Close()

	errs, statements := make([]chan error, 4), make([]*sql.Stmt, 4)
	for i := range statements {
		client, err := db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if statements[i], err = client.PrepareContext(t.Context(), "INSERT INTO a VALUES (?, 1)"); err != nil {
			t.Fatal(err)
		}
	}
	core.mu.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	for i := range errs {
		errs[i] = make(chan error, 1)
		execCtx := ctx
		if i%2 == 1 {
			execCtx = context.Background()
		}
		go func() {
			_, err := statements[i].ExecContext(execCtx, i)
			errs[i] <- err
		}()
		for deadline := time.Now().Add(10 * time.Second); core.turns.waiting() != i; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				core.mu.Unlock()
				t.Fatalf("statement %d is not in the queue", i)
			}
		}
	}
	cancel()
	for i := 0; i < len(errs); i += 2 {
		if err := <-errs[i]; !errors.Is(err, context.Canceled) && !errors.Is(err, query.ErrCanceled) {
			t.Errorf("cancelled statement %d: %v", i, err)
		}
	}
	core.mu.Unlock()
	for i := 1; i < len(errs); i += 2 {
		if err := <-errs[i]; err != nil {
			t.Errorf("statement %d: %v", i, err)
		}
	}
}

func (q *writeTurns) waiting() (n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.led {
		return -1
	}
	for t := q.head; t != nil; t = t.next {
		n++
	}
	return n
}

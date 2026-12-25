package driver

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

// Statements that share a journal sync still see each other's unique values:
// one of the inserts of a value wins, and no upsert loses an update.
func TestConcurrentWritesOfUniqueValues(t *testing.T) {
	db, _ := openConnectorDB(t, filepath.Join(t.TempDir(), "catalog.vdb"))
	db.SetMaxOpenConns(8)
	for _, ddl := range []string{
		`CREATE TABLE won (id BIGINT PRIMARY KEY, v BIGINT UNIQUE)`,
		`CREATE TABLE counted (id BIGINT PRIMARY KEY, v BIGINT UNIQUE, n BIGINT)`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	const workers, rounds, values = 8, 300, 25
	var won atomic.Int64
	var wait sync.WaitGroup
	for worker := range workers {
		wait.Go(func() {
			for round := range rounds {
				id := worker*rounds + round
				if _, err := db.Exec(`INSERT INTO won VALUES ($1, $2)`, id, round); err == nil {
					won.Add(1)
				}
				if _, err := db.Exec(
					`INSERT INTO counted VALUES ($1, $2, 1) ON CONFLICT (v) DO UPDATE SET n = counted.n + 1`,
					id, round%values,
				); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wait.Wait()
	var rows, distinct, total int
	if err := db.QueryRow(`SELECT COUNT(*), COUNT(DISTINCT v) FROM won`).Scan(&rows, &distinct); err != nil {
		t.Fatal(err)
	}
	if rows != rounds || distinct != rounds || won.Load() != rounds {
		t.Errorf("%d rows, %d values, %d successes, want %d", rows, distinct, won.Load(), rounds)
	}
	if err := db.QueryRow(`SELECT COUNT(*), SUM(n) FROM counted`).Scan(&rows, &total); err != nil {
		t.Fatal(err)
	}
	if rows != values || total != workers*rounds {
		t.Errorf("%d rows counting %d, want %d counting %d", rows, total, values, workers*rounds)
	}
}

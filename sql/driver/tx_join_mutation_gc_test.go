//go:build unix

package driver

import (
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

// TestTxJoinMutationSurvivesCollection runs transaction DML that reads its
// target through a materialized join source (predicates the scan cannot
// push down, subqueries, joins) while another goroutine collects garbage
// continuously. The source's documents live in anonymous blocks that are
// unmapped once their owner is unreachable, so a row read after the source
// was dropped faults. Every statement must see its rows intact.
func TestTxJoinMutationSurvivesCollection(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	poisonRetiredSpill(t)
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			runtime.GC()
		}
	}()
	t.Cleanup(func() { stop.Store(true); <-done })

	db := openStagedTestDB(t, filepath.Join(t.TempDir(), "catalog.vdb"))
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE r (id INTEGER PRIMARY KEY, g INTEGER, v TEXT)",
		"CREATE TABLE s (id INTEGER PRIMARY KEY, w TEXT)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 20; i++ {
		if _, err := db.Exec("INSERT INTO s VALUES (?, ?)", i*5, fmt.Sprintf("s%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	pad := strings.Repeat("y", 200)
	const rows = 1500
	for round := 0; round < 3; round++ {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < rows; i++ {
			if _, err := tx.Exec("INSERT INTO r VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
				i, i%10, fmt.Sprintf("n%d-%s", i, pad)); err != nil {
				t.Fatal(err)
			}
		}
		live := rows
		for _, step := range []struct {
			sql     string
			removed func(id int) bool
		}{
			{"UPDATE r SET v = 'u' || v WHERE id % 3 = 1", nil},
			{"UPDATE r SET v = s.w FROM s WHERE r.id = s.id", nil},
			{"DELETE FROM r WHERE id % 7 = 0", func(id int) bool { return id%7 == 0 }},
			{"DELETE FROM r WHERE id IN (SELECT id + 1 FROM s)", func(id int) bool { return id%7 != 0 && id%5 == 1 && id <= 96 }},
			{"UPDATE r SET g = g + 1 WHERE v IN (SELECT DISTINCT w FROM s)", nil},
		} {
			res, err := tx.Exec(step.sql)
			if err != nil {
				t.Fatalf("%s: %v", step.sql, err)
			}
			if step.removed != nil {
				want := 0
				for id := 0; id < rows; id++ {
					if step.removed(id) {
						want++
					}
				}
				if n, _ := res.RowsAffected(); n != int64(want) {
					t.Fatalf("%s: affected %d, want %d", step.sql, n, want)
				}
				live -= want
			}
		}
		// Each statement materializes a fresh source and drops it; repeat
		// the scan-heavy shape so collections land inside its row loop.
		for k := 1; k < 7; k++ {
			for again := 0; again < 4; again++ {
				if _, err := tx.Exec(fmt.Sprintf("UPDATE r SET g = g WHERE id %% 7 = %d", k)); err != nil {
					t.Fatal(err)
				}
			}
		}
		var n int
		var bad int
		if err := tx.QueryRow("SELECT count(*), count(*) FILTER (WHERE v NOT LIKE 'n%' AND v NOT LIKE 'un%' AND v NOT LIKE 's%') FROM r").Scan(&n, &bad); err != nil {
			t.Fatal(err)
		}
		if n != live || bad != 0 {
			t.Fatalf("round %d: %d rows (%d damaged), want %d", round, n, bad, live)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}

// poisonRetiredSpill makes every spill mapping retired during t unreadable,
// so a key or document view that outlives its transaction faults.
func poisonRetiredSpill(t *testing.T) {
	old := txspill.PoisonRetired
	txspill.PoisonRetired = true
	t.Cleanup(func() { txspill.PoisonRetired = old })
}

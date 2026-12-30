//go:build unix

package driver

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

// TestTxStageSortedIngest commits a spilled transaction that writes an
// unindexed table in random key order, so COMMIT sorts it externally in
// several runs, and kills apply at every segment boundary. Each reopen must
// finish with exactly the committed rows.
func TestTxStageSortedIngest(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	poisonRetiredSpill(t)
	oldFence, oldRun := txStageFenceBytes, txspill.StageSortRunRecords
	txStageFenceBytes, txspill.StageSortRunRecords = 16<<10, 700
	t.Cleanup(func() { txStageFenceBytes, txspill.StageSortRunRecords = oldFence, oldRun })
	for kill := 0; kill <= 6; kill++ {
		t.Run(fmt.Sprintf("kill-after-%d", kill), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.vdb")
			db := openStagedTestDB(t, path)
			if _, err := db.Exec("CREATE TABLE r (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
				t.Fatal(err)
			}
			want := make(map[int]string)
			for i := 0; i < 1000; i += 2 {
				v := fmt.Sprintf("seed-%d", i)
				if _, err := db.Exec("INSERT INTO r VALUES (?, ?)", i, v); err != nil {
					t.Fatal(err)
				}
				want[i] = v
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(7, uint64(kill)))
			pad := strings.Repeat("y", 200)
			for _, i := range rng.Perm(4000) {
				v := fmt.Sprintf("n%d-%s", i, pad)
				if _, err := tx.Exec("INSERT INTO r VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET v = excluded.v", i, v); err != nil {
					t.Fatal(err)
				}
				want[i] = v
			}
			if _, err := tx.Exec("DELETE FROM r WHERE id % 7 = 0"); err != nil {
				t.Fatal(err)
			}
			for i := range want {
				if i%7 == 0 {
					delete(want, i)
				}
			}
			interrupt := errors.New("injected crash")
			segments := 0
			stagedChunkAppliedHook = func() error {
				if segments++; kill != 0 && segments == kill {
					return interrupt
				}
				return nil
			}
			err = tx.Commit()
			stagedChunkAppliedHook = nil
			if err != nil && (!errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, interrupt)) {
				t.Fatalf("commit: %v", err)
			}
			_ = db.Close()
			db = openStagedTestDB(t, path)
			defer db.Close()
			rows, err := db.Query("SELECT id, v FROM r ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			got := 0
			for rows.Next() {
				var id int
				var v string
				if err := rows.Scan(&id, &v); err != nil {
					t.Fatal(err)
				}
				if want[id] != v {
					t.Fatalf("row %d = %q, want %q", id, v, want[id])
				}
				got++
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if got != len(want) {
				t.Fatalf("rows = %d, want %d", got, len(want))
			}
			if kill == 0 && segments < 3 {
				t.Fatalf("sorted apply ran %d segments, want several", segments)
			}
		})
	}
}

// TestTxStageSortedIngestIndexed commits a spilled transaction into a table
// with a unique and a secondary index through sorted ingest: unique values
// rotate between keys, rows are inserted in random order and deleted, and
// apply is killed at every segment boundary. Each reopen must hold exactly
// the committed rows, answer index lookups from them, and still enforce the
// unique index.
func TestTxStageSortedIngestIndexed(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	poisonRetiredSpill(t)
	oldFence, oldRun := txStageFenceBytes, txspill.StageSortRunRecords
	txStageFenceBytes, txspill.StageSortRunRecords = 32<<10, 700
	t.Cleanup(func() { txStageFenceBytes, txspill.StageSortRunRecords = oldFence, oldRun })
	type row struct {
		u int
		v string
	}
	for kill := 0; kill <= 4; kill++ {
		t.Run(fmt.Sprintf("kill-after-%d", kill), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.vdb")
			db := openStagedTestDB(t, path)
			for _, ddl := range []string{
				"CREATE TABLE r (id INTEGER PRIMARY KEY, u INTEGER, v TEXT)",
				"CREATE UNIQUE INDEX r_u ON r(u)",
				"CREATE INDEX r_v ON r(v)",
			} {
				if _, err := db.Exec(ddl); err != nil {
					t.Fatal(err)
				}
			}
			want := make(map[int]row)
			for i := 0; i < 600; i++ {
				r := row{u: i, v: fmt.Sprintf("seed-%d", i%13)}
				if _, err := db.Exec("INSERT INTO r VALUES (?, ?, ?)", i, r.u, r.v); err != nil {
					t.Fatal(err)
				}
				want[i] = r
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			// Rotate unique values among the seed keys: each value moves
			// to a key on the other side of the key space. They pass through
			// free values, because unique values are checked row by row.
			for _, stmt := range []string{
				"UPDATE r SET u = -1 - (u + 300) % 600",
				"UPDATE r SET u = -1 - u",
			} {
				if _, err := tx.Exec(stmt); err != nil {
					t.Fatal(err)
				}
			}
			for i := range want {
				r := want[i]
				r.u = (r.u + 300) % 600
				want[i] = r
			}
			rng := rand.New(rand.NewPCG(9, uint64(kill)))
			pad := strings.Repeat("z", 200)
			for _, i := range rng.Perm(3000) {
				id := 1000 + i
				r := row{u: 10000 + i, v: fmt.Sprintf("n%d-%s", i%17, pad)}
				if _, err := tx.Exec("INSERT INTO r VALUES (?, ?, ?)", id, r.u, r.v); err != nil {
					t.Fatal(err)
				}
				want[id] = r
			}
			if _, err := tx.Exec("DELETE FROM r WHERE id % 7 = 0"); err != nil {
				t.Fatal(err)
			}
			for id := range want {
				if id%7 == 0 {
					delete(want, id)
				}
			}
			interrupt := errors.New("injected crash")
			segments := 0
			stagedChunkAppliedHook = func() error {
				if segments++; kill != 0 && segments == kill {
					return interrupt
				}
				return nil
			}
			err = tx.Commit()
			stagedChunkAppliedHook = nil
			if err != nil && (!errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, interrupt)) {
				t.Fatalf("commit: %v", err)
			}
			if kill == 0 && segments < 2 {
				t.Fatalf("sorted apply ran %d segments, want several", segments)
			}
			_ = db.Close()
			db = openStagedTestDB(t, path)
			defer db.Close()
			got := 0
			rows, err := db.Query("SELECT id, u, v FROM r ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var id int
				var r row
				if err := rows.Scan(&id, &r.u, &r.v); err != nil {
					t.Fatal(err)
				}
				if want[id] != r {
					t.Fatalf("row %d = %+v, want %+v", id, r, want[id])
				}
				got++
			}
			rows.Close()
			if got != len(want) {
				t.Fatalf("rows = %d, want %d", got, len(want))
			}
			for id, r := range want {
				if id%97 != 1 {
					continue
				}
				var byU int
				if err := db.QueryRow("SELECT id FROM r WHERE u = ?", r.u).Scan(&byU); err != nil || byU != id {
					t.Fatalf("lookup u=%d = %d (%v), want %d", r.u, byU, err, id)
				}
				var n int
				if err := db.QueryRow("SELECT count(*) FROM r WHERE v = ?", r.v).Scan(&n); err != nil || n == 0 {
					t.Fatalf("lookup v=%q = %d (%v)", r.v, n, err)
				}
			}
			dup := -1
			for _, r := range want {
				dup = r.u
				break
			}
			if _, err := db.Exec("INSERT INTO r VALUES (?, ?, 'dup')", 999999, dup); err == nil {
				t.Fatalf("duplicate u=%d accepted after ingest", dup)
			}
		})
	}
}

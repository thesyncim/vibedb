//go:build unix

package driver

import (
	"errors"
	"fmt"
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
	oldFence, oldRun := txStageFenceBytes, txStageSortRunRecords
	txStageFenceBytes, txStageSortRunRecords = 16<<10, 700
	t.Cleanup(func() { txStageFenceBytes, txStageSortRunRecords = oldFence, oldRun })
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

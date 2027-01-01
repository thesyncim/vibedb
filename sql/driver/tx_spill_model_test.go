//go:build unix

package driver

import (
	"bytes"
	stdsql "database/sql"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"
)

// TestTxSpillSetModel drives one spilled set with random writes, overwrites,
// removals, truncations and reads against a map model, with the resident set
// trimmed every few pages. It covers the ascending (hash-free) phase, the
// switch to a hash table, table growth, the append buffers, and views taken
// before later writes. Every view must keep its bytes until the end.
func TestTxSpillSetModel(t *testing.T) {
	requireTxSpill(t)
	oldTrim := txspill.TrimBytes
	txspill.TrimBytes = 64 << 10
	t.Cleanup(func() { txspill.TrimBytes = oldTrim })
	for seed := uint64(1); seed <= 3; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			sp, err := openTxSpill(filepath.Join(t.TempDir(), "catalog.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer sp.Close()
			set, err := sp.NewSet()
			if err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(seed, 9))
			type row struct {
				doc    string
				remove bool
			}
			model := map[string]row{}
			var order []string
			type view struct{ doc []byte }
			var views []view
			doc := func(k string, n int) string {
				return fmt.Sprintf("%s:%d:%s", k, n, bytes.Repeat([]byte{'d'}, rng.IntN(600)))
			}
			check := func(k string) {
				m, ok := set.Get(k)
				want, present := model[k]
				if ok != present || (ok && (m.Remove != want.remove || string(m.Bytes) != want.doc)) {
					t.Fatalf("get(%q) = %v %v %q, want %v %+v", k, ok, m.Remove, m.Bytes, present, want)
				}
			}
			next := 0
			for step := 0; step < 60000; step++ {
				switch op := rng.IntN(100); {
				case op < 55 || len(order) == 0:
					// New key: ascending during the first phase, then random.
					var k string
					if step < 20000 {
						k = fmt.Sprintf("k%09d", next)
						next++
					} else {
						k = fmt.Sprintf("k%09d", rng.IntN(1<<30))
					}
					if _, ok := model[k]; ok {
						continue
					}
					d := doc(k, step)
					if _, _, err := set.Put(k, []byte(d), false, false, 0); err != nil {
						t.Fatal(err)
					}
					model[k] = row{doc: d}
					order = append(order, k)
				case op < 75:
					k := order[rng.IntN(len(order))]
					d := doc(k, step)
					check(k)
					if _, ok, err := set.Put(k, []byte(d), false, false, 0); err != nil || !ok {
						t.Fatalf("overwrite %q: %v %v", k, ok, err)
					}
					model[k] = row{doc: d}
				case op < 82:
					k := order[rng.IntN(len(order))]
					if _, _, err := set.Put(k, nil, true, false, 0); err != nil {
						t.Fatal(err)
					}
					model[k] = row{remove: true}
				case op < 84:
					n := len(order) - rng.IntN(min(len(order), 50))
					if err := set.Truncate(uint64(n)); err != nil {
						t.Fatal(err)
					}
					for _, k := range order[n:] {
						delete(model, k)
					}
					order = order[:n]
					// A view of a dropped entry may now see later bytes.
					views = views[:0]
				case op < 90:
					k := order[rng.IntN(len(order))]
					if m, ok := set.Get(k); ok && !m.Remove {
						views = append(views, view{doc: m.Bytes})
					}
				default:
					check(order[rng.IntN(len(order))])
				}
			}
			if set.Ascending() || set.TableRegion().Mem == nil {
				t.Fatal("set never switched to hashing")
			}
			if err := set.Flush(); err != nil {
				t.Fatal(err)
			}
			for k := range model {
				check(k)
			}
			for i, k := range order {
				key, _ := set.At(i)
				if key != k {
					t.Fatalf("entry %d = %q, want %q", i, key, k)
				}
			}
			// Every view is still mapped and readable. (An in-place overwrite
			// of the same entry may change its bytes, as with the heap set.)
			sum := 0
			for _, v := range views {
				for _, b := range v.doc {
					sum += int(b)
				}
			}
			_ = sum
			if err := sp.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestTxSpillPutAllocs pins the spilled write path at zero allocations per
// row, for ascending keys (no hash table) and random keys (hash table),
// once the append buffers exist.
func TestTxSpillPutAllocs(t *testing.T) {
	requireTxSpill(t)
	for _, random := range []bool{false, true} {
		t.Run(fmt.Sprint("random=", random), func(t *testing.T) {
			sp, err := openTxSpill(filepath.Join(t.TempDir(), "catalog.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer sp.Close()
			set, err := sp.NewSet()
			if err != nil {
				t.Fatal(err)
			}
			const n = 12000
			keys := make([]string, n)
			for i := range keys {
				keys[i] = fmt.Sprintf("k%09d", i)
			}
			if random {
				rand.New(rand.NewPCG(3, 3)).Shuffle(n, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
			}
			doc := bytes.Repeat([]byte{'v'}, 200)
			// Warm up: buffers, first regions, and the hash table.
			for _, k := range keys[:1000] {
				if _, _, err := set.Put(k, doc, false, false, 0); err != nil {
					t.Fatal(err)
				}
			}
			next := 1000
			allocs := testing.AllocsPerRun(10, func() {
				for range 1000 {
					if _, _, err := set.Put(keys[next], doc, false, false, 0); err != nil {
						panic(err)
					}
					next++
				}
			})
			// Region and table growth allocate once per doubling, not per row.
			if perRow := allocs / 1000; perRow > 0.002 {
				t.Fatalf("put allocated %.3f times per row", perRow)
			}
		})
	}
}

// TestTxSpillCommitConflicts checks that a spilled write set still sees
// commits made by others after BEGIN. COMMIT skips per-key validation only
// while the table's conflict revision is unchanged; a concurrent insert of a
// key the transaction also inserts, or a concurrent delete of a key it
// updates, must still fail it. An untouched table must commit.
func TestTxSpillCommitConflicts(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	db := openStagedTestDB(t, filepath.Join(t.TempDir(), "catalog.vdb"))
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (-1, 'base')"); err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("p", 200)
	const rows = 2000
	fill := func(tx *stdsql.Tx, from int) {
		t.Helper()
		stmt, err := tx.Prepare("INSERT INTO t VALUES (?, ?)")
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Close()
		for i := from; i < from+rows; i++ {
			if _, err := stmt.Exec(i, pad); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		name       string
		other      string
		own        string
		otherFirst bool
	}{
		{"concurrent insert of a written key", "INSERT INTO t VALUES (500000, 'x')", "INSERT INTO t VALUES (500000, 'y')", false},
		{"concurrent delete of an updated key", "DELETE FROM t WHERE id = -1", "UPDATE t SET v = 'z' WHERE id = -1", true},
		{"concurrent insert of an unrelated key", "INSERT INTO t VALUES (600000, 'x')", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txOpts := &stdsql.TxOptions{}
			if tc.otherFirst {
				txOpts.Isolation = stdsql.LevelRepeatableRead
			}
			tx, err := db.BeginTx(t.Context(), txOpts)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			fill(tx, 1_000_000)
			if tc.otherFirst {
				if _, err := db.Exec(tc.other); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(tc.own); err != nil {
					if !errors.Is(err, ErrTransactionConflict) {
						t.Fatalf("exec error = %v, want ErrTransactionConflict", err)
					}
					return
				}
			} else {
				if tc.own != "" {
					if _, err := tx.Exec(tc.own); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := db.Exec(tc.other); err != nil {
					t.Fatal(err)
				}
			}
			err = tx.Commit()
			if tc.own == "" {
				if err != nil {
					t.Fatalf("commit with an unrelated concurrent write: %v", err)
				}
				if _, err := db.Exec("DELETE FROM t WHERE id >= 1000000"); err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.Is(err, ErrTransactionConflict) {
				t.Fatalf("commit error = %v, want ErrTransactionConflict", err)
			}
		})
	}
	// With no concurrent writer the skip path commits every row.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	fill(tx, 2_000_000)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t WHERE id >= 2000000").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != rows {
		t.Fatalf("committed %d rows, want %d", n, rows)
	}
}

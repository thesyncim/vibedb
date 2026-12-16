package documents

import (
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func assertUpdateClosureShardsClean(t *testing.T, db *Database) {
	t.Helper()
	for i := range db.updateDepth {
		s := &db.updateDepth[i]
		s.mu.Lock()
		n := len(s.active)
		c := cap(s.active)
		inlineCap := len(s.inline)
		s.mu.Unlock()
		if n != 0 {
			t.Fatalf("updateDepth shard %d retained %d active entries, want 0", i, n)
		}
		if c > inlineCap {
			t.Fatalf("updateDepth shard %d retained heap slice cap=%d > inline=%d", i, c, inlineCap)
		}
	}
}

func TestUpdateClosureReentrancyAllCombinations(t *testing.T) {
	t.Parallel()
	db := openSerializableMemoryDB(t)
	defer db.Close()
	if _, err := db.Collection("c").Put("k", []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		outer func(func(*Tx) error) error
		inner func(func(*Tx) error) error
	}{
		{name: "UpdateInUpdate", outer: db.Update, inner: db.Update},
		{name: "ViewInUpdate", outer: db.Update, inner: db.View},
		{name: "UpdateInView", outer: db.View, inner: db.Update},
		{name: "ViewInView", outer: db.View, inner: db.View},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var innerErr error
			outerErr := tc.outer(func(tx *Tx) error {
				innerErr = tc.inner(func(*Tx) error { return nil })
				// Outer closure must remain intact after inner refusal.
				got, ok, err := tx.Collection("c").Get("k")
				if err != nil || !ok || len(got) == 0 {
					return fmt.Errorf("outer Get after nested refusal: ok=%v err=%v", ok, err)
				}
				return nil
			})
			if !errors.Is(innerErr, ErrTxNested) {
				t.Fatalf("%s inner err = %v, want ErrTxNested", tc.name, innerErr)
			}
			if outerErr != nil {
				t.Fatalf("%s outer err = %v, want nil", tc.name, outerErr)
			}
		})
	}
	assertUpdateClosureShardsClean(t, db)
}

func TestUpdateClosureShardSpillAndReclaimConcurrent(t *testing.T) {
	t.Parallel()
	db := openSerializableMemoryDB(t)
	defer db.Close()
	if _, err := db.Collection("c").Put("k", []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}

	// 96 goroutines across 16 shards guarantees multiple shards exceed their
	// 4-slot inline capacity and spill to heap, then snap back on drain.
	const workers = 96
	entered := make(chan struct{}, workers)
	release := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			run := db.View
			if idx%2 == 0 {
				run = db.Update
			}
			err := run(func(tx *Tx) error {
				entered <- struct{}{}
				<-release
				if nested := db.View(func(*Tx) error { return nil }); !errors.Is(nested, ErrTxNested) {
					return fmt.Errorf("worker %d nested View = %v, want ErrTxNested", idx, nested)
				}
				if nested := db.Update(func(*Tx) error { return nil }); !errors.Is(nested, ErrTxNested) {
					return fmt.Errorf("worker %d nested Update = %v, want ErrTxNested", idx, nested)
				}
				_, _, err := tx.Collection("c").Get("k")
				return err
			})
			if err != nil {
				errs <- err
			}
		}(i)
	}
	for range workers {
		<-entered
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	assertUpdateClosureShardsClean(t, db)
	if active := db.txnActiveCount.Load(); active != 0 {
		t.Fatalf("txnActiveCount = %d, want 0", active)
	}
}

func TestUpdateAndViewPanicAndGoexitSurvivability(t *testing.T) {
	t.Parallel()
	for _, profile := range []Durability{Memory, Buffered, Durable} {
		profile := profile
		t.Run(fmt.Sprint(profile), func(t *testing.T) {
			t.Parallel()
			db := openSerializableDB(t, profile)
			if _, err := db.Collection("a").Put("k", []byte(`{"v":1}`)); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("b").Put("k", []byte(`{"v":1}`)); err != nil {
				t.Fatal(err)
			}

			// 1. Panic inside Update after reading a and writing a+b.
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				_ = db.Update(func(tx *Tx) error {
					if _, _, err := tx.Collection("a").Get("k"); err != nil {
						return err
					}
					if _, err := tx.Collection("a").Put("k", []byte(`{"v":99}`)); err != nil {
						return err
					}
					if _, err := tx.Collection("b").Put("k", []byte(`{"v":99}`)); err != nil {
						return err
					}
					panic("update-boom")
				})
			}()
			if recovered != "update-boom" {
				t.Fatalf("update panic recovered = %v, want update-boom", recovered)
			}
			// Must NOT be stuck in updateDepth, and writes must be rolled back.
			if err := db.View(func(tx *Tx) error {
				gotA, okA, err := tx.Collection("a").Get("k")
				if err != nil || !okA || string(gotA) != `{"v":1}` {
					return fmt.Errorf("a after panic = %q,%v,%v", gotA, okA, err)
				}
				gotB, okB, err := tx.Collection("b").Get("k")
				if err != nil || !okB || string(gotB) != `{"v":1}` {
					return fmt.Errorf("b after panic = %q,%v,%v", gotB, okB, err)
				}
				return nil
			}); err != nil {
				t.Fatalf("View after Update panic failed: %v", err)
			}

			// 2. Panic inside View holding durable cut leases.
			recovered = nil
			func() {
				defer func() { recovered = recover() }()
				_ = db.View(func(tx *Tx) error {
					if _, _, err := tx.Collection("a").Get("k"); err != nil {
						return err
					}
					panic("view-boom")
				})
			}()
			if recovered != "view-boom" {
				t.Fatalf("view panic recovered = %v, want view-boom", recovered)
			}

			// 3. runtime.Goexit inside Update and View on spawned goroutines.
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = db.Update(func(tx *Tx) error {
					_, _ = tx.Collection("a").Put("k", []byte(`{"v":77}`))
					runtime.Goexit()
					return nil
				})
			}()
			<-done

			doneView := make(chan struct{})
			go func() {
				defer close(doneView)
				_ = db.View(func(tx *Tx) error {
					_, _, _ = tx.Collection("a").Get("k")
					runtime.Goexit()
					return nil
				})
			}()
			<-doneView

			// Verify data intact, closure shards empty, clock quiescent, and
			// Close succeeds (proving zero leaked snapshot leases!).
			got, ok, err := db.Collection("a").Get("k")
			if err != nil || !ok || string(got) != `{"v":1}` {
				t.Fatalf("a after Goexit = %q,%v,%v", got, ok, err)
			}
			assertUpdateClosureShardsClean(t, db)
			if db.txnActiveCount.Load() != 0 || db.txnActiveEntriesForTest() != 0 {
				t.Fatalf("clock leaked holders: count=%d entries=%d",
					db.txnActiveCount.Load(), db.txnActiveEntriesForTest())
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close after panics/Goexit failed (leaked lease?): %v", err)
			}
		})
	}
}

func TestUpdateAndViewConcurrentPanicAndReentrancyRace(t *testing.T) {
	t.Parallel()
	for _, profile := range []Durability{Memory, Buffered} {
		profile := profile
		t.Run(fmt.Sprint(profile), func(t *testing.T) {
			t.Parallel()
			db := openSerializableDB(t, profile)
			for i := range 8 {
				if _, err := db.Collection("items").Put(
					fmt.Sprintf("k%d", i), []byte(`{"n":0}`),
				); err != nil {
					t.Fatal(err)
				}
			}

			const workers = 12
			const iters = 30
			errs := make(chan error, workers)
			var wg sync.WaitGroup
			for w := range workers {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					key := fmt.Sprintf("k%d", worker%8)
					dst := make([]byte, 0, 64)
					for i := range iters {
						switch i % 4 {
						case 0:
							// Panic inside Update
							var p any
							func() {
								defer func() { p = recover() }()
								_ = db.Update(func(tx *Tx) error {
									_, _ = tx.Collection("items").Put(key, []byte(`{"n":-1}`))
									panic("stress-panic")
								})
							}()
							if p != "stress-panic" {
								errs <- fmt.Errorf("worker %d iter %d: lost panic %v", worker, i, p)
								return
							}
						case 1:
							// Panic inside View
							var p any
							func() {
								defer func() { p = recover() }()
								_ = db.View(func(tx *Tx) error {
									_, _, _ = tx.Collection("items").Append(dst[:0], key)
									panic("view-panic")
								})
							}()
							if p != "view-panic" {
								errs <- fmt.Errorf("worker %d iter %d: lost view panic %v", worker, i, p)
								return
							}
						case 2:
							// Normal Update with nested refusal check
							err := db.Update(func(tx *Tx) error {
								if nested := db.Update(func(*Tx) error { return nil }); !errors.Is(nested, ErrTxNested) {
									return fmt.Errorf("expected ErrTxNested, got %v", nested)
								}
								_, err := tx.Collection("items").Put(key, []byte(fmt.Sprintf(`{"n":%d}`, i)))
								return err
							})
							if err != nil && !errors.Is(err, ErrTxConflict) {
								errs <- fmt.Errorf("worker %d iter %d update: %v", worker, i, err)
								return
							}
						case 3:
							// Normal View
							if err := db.View(func(tx *Tx) error {
								out, ok, err := tx.Collection("items").Append(dst[:0], key)
								if err != nil {
									return err
								}
								if !ok || len(out) == 0 {
									return fmt.Errorf("missing key %s", key)
								}
								dst = out
								return nil
							}); err != nil {
								errs <- fmt.Errorf("worker %d iter %d view: %v", worker, i, err)
								return
							}
						}
					}
				}(w)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			assertUpdateClosureShardsClean(t, db)
			if db.txnActiveCount.Load() != 0 || db.txnActiveEntriesForTest() != 0 {
				t.Fatalf("leaked clock entries: count=%d entries=%d",
					db.txnActiveCount.Load(), db.txnActiveEntriesForTest())
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close after concurrent panic stress: %v", err)
			}
		})
	}
}

func TestTxInlineToMapPromotionAndLazySnapOverlay(t *testing.T) {
	t.Parallel()
	for _, profile := range []Durability{Memory, Buffered} {
		profile := profile
		t.Run(fmt.Sprint(profile), func(t *testing.T) {
			t.Parallel()
			db := openSerializableDB(t, profile)
			defer db.Close()

			// Seed 4 keys before transaction.
			for i := range 4 {
				if _, err := db.Collection("c").Put(
					fmt.Sprintf("seed-%02d", i), []byte(fmt.Sprintf(`{"v":%d}`, i)),
				); err != nil {
					t.Fatal(err)
				}
			}

			// 1. Small transaction (<= txInlineKeys): Range uses bitmask fast path.
			if err := db.Update(func(tx *Tx) error {
				c := tx.Collection("c")
				if _, err := c.Put("seed-00", []byte(`{"v":100}`)); err != nil {
					return err
				}
				if _, err := c.Delete("seed-01"); err != nil {
					return err
				}
				if _, err := c.Put("new-00", []byte(`{"v":200}`)); err != nil {
					return err
				}
				seen := map[string]string{}
				if err := c.Range(func(k string, doc []byte) error {
					seen[string(append([]byte(nil), k...))] = string(append([]byte(nil), doc...))
					return nil
				}); err != nil {
					return err
				}
				if len(seen) != 4 || seen["seed-00"] != `{"v":100}` || seen["new-00"] != `{"v":200}` {
					return fmt.Errorf("inline Range = %v", seen)
				}
				if _, exists := seen["seed-01"]; exists {
					return fmt.Errorf("deleted key visible in inline Range")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// 2. Large transaction (> txInlineKeys): promotes inline pending & readOrder to maps.
			if err := db.Update(func(tx *Tx) error {
				c := tx.Collection("c")
				for i := range 20 {
					key := fmt.Sprintf("bulk-%02d", i)
					if _, err := c.Put(key, []byte(fmt.Sprintf(`{"v":%d}`, i))); err != nil {
						return err
					}
				}
				// Delete one newly staged and one pre-existing key.
				if _, err := c.Delete("bulk-19"); err != nil {
					return err
				}
				if _, err := c.Delete("seed-02"); err != nil {
					return err
				}
				// Verify promoted Range sees all expected rows.
				count := 0
				if err := c.Range(func(k string, doc []byte) error {
					count++
					return nil
				}); err != nil {
					return err
				}
				// 4 existing (seed-00, seed-02, seed-03, new-00) - 1 (seed-02) + 19 (bulk-00..18) = 22.
				if count != 22 {
					return fmt.Errorf("promoted Range count = %d, want 22", count)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// 3. Put followed by concurrent external delete followed by Run on Buffered:
			// overlay must still agree with lazy snapshot, and Commit must conflict.
			if profile == Buffered {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				c := tx.Collection("c")
				if _, err := c.Put("seed-00", []byte(`{"v":999}`)); err != nil {
					_ = tx.Rollback()
					t.Fatal(err)
				}
				// Concurrent direct delete changes generation before Run captures diskSnap.
				if _, err := db.Collection("c").Delete("seed-00"); err != nil {
					_ = tx.Rollback()
					t.Fatal(err)
				}
				q := query.Select(query.Path("v")).Where(query.Cmp("v", query.Eq, 999))
				res, err := c.Run(q)
				if err != nil {
					_ = tx.Rollback()
					t.Fatal(err)
				}
				if res.RowCount != 1 {
					res.Release()
					_ = tx.Rollback()
					t.Fatalf("Run after concurrent delete RowCount = %d, want 1", res.RowCount)
				}
				res.Release()
				if err := tx.Commit(); !errors.Is(err, ErrTxConflict) {
					t.Fatalf("Commit after concurrent delete = %v, want ErrTxConflict", err)
				}
			}
		})
	}
}

func TestTxnActiveShardSpillAndCleanup(t *testing.T) {
	t.Parallel()
	db := openSerializableMemoryDB(t)
	defer db.Close()

	// Open 256 transactions on distinct revisions so every shard exceeds its
	// 2-slot inline capacity and spills to its map cleanly.
	const count = 256
	txs := make([]*Tx, count)
	for i := range count {
		db.txnRevision.Store(uint64(i + 1))
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txs[i] = tx
	}
	if got := db.txnActiveEntriesForTest(); got != count {
		t.Fatalf("active entries = %d, want %d", got, count)
	}
	if got := db.txnOldestScannedForTest(); got != 1 {
		t.Fatalf("oldest scanned = %d, want 1", got)
	}
	for i := count - 1; i >= 0; i-- {
		if err := txs[i].Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	if db.txnActiveCount.Load() != 0 || db.txnActiveEntriesForTest() != 0 {
		t.Fatalf("after cleanup: count=%d entries=%d",
			db.txnActiveCount.Load(), db.txnActiveEntriesForTest())
	}
}

func TestTxCollectionZeroAllocPooledCloseSafety(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "pooled-close.vdb")
	db, err := Open(path, WithDurability(Durable))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("a").Put("k", []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("b").Put("k", []byte(`{"n":2}`)); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if err := db.View(func(tx *Tx) error {
			if _, ok, err := tx.Collection("a").Get("k"); err != nil || !ok {
				return fmt.Errorf("a: ok=%v err=%v", ok, err)
			}
			if _, ok, err := tx.Collection("b").Get("k"); err != nil || !ok {
				return fmt.Errorf("b: ok=%v err=%v", ok, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close with pooled View snapshots failed: %v", err)
	}
}

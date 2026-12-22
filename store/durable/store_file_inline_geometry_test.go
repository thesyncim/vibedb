package durable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// outOfLineValues counts the rows stored outside their leaves, and the leaves.
func outOfLineValues(t *testing.T, c *Table) (values, leaves int) {
	t.Helper()
	router := c.primaryRouter.Load()
	for rank := range router.Len() {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			t.Fatalf("route %d", rank)
		}
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			t.Fatal(err)
		}
		view, ok := storeio.AdmittedCompactPrimaryStripe(
			lease.Page(), c.state.Load().root.StoreID, route.Bucket)
		if !ok {
			t.Fatalf("leaf %d is not a compact stripe", rank)
		}
		for row := range view.Len() {
			if view.IsOverflow(row) {
				values++
			}
		}
		lease.Release()
	}
	return values, router.Len()
}

// inlineGeometryDocument is a canonical document of exactly size bytes whose
// text does not compress.
func inlineGeometryDocument(r *rand.Rand, size int) []byte {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-_"
	doc := make([]byte, 0, size)
	doc = append(doc, `{"v":"`...)
	for len(doc) < size-2 {
		doc = append(doc, letters[r.Intn(len(letters))])
	}
	return append(doc, `"}`...)
}

// TestInlineLimitFollowsPageGeometry replaces rows back and forth across the
// default inline limit, through leaf splits, and checks after each round that
// exactly the values too long for a page are out of line. In the synchronous
// lane every round also reopens a copy of the files taken without a close, as
// a crash leaves them.
func TestInlineLimitFollowsPageGeometry(t *testing.T) {
	for _, durability := range []DurabilityMode{DurabilitySync, DurabilityBufferedVisible} {
		t.Run(fmt.Sprint(durability), func(t *testing.T) {
			options := Options{Backend: BackendPortable, Durability: durability, MaxDocumentBytes: 256 << 10}
			dir := t.TempDir()
			path := filepath.Join(dir, "db")
			file, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			c, err := Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			limit := c.options.InlineValueBytes
			if want := c.options.PageSize - primaryOverflowPageOverhead; limit != want {
				t.Fatalf("inline limit = %d, want one page's payload %d", limit, want)
			}
			sizes := []int{40, 600, limit - 1, limit, limit + 1, 2 * limit, 200 << 10}
			r := rand.New(rand.NewSource(7))
			model := map[string][]byte{}
			check := func(c *Table, crashed bool) {
				t.Helper()
				for key, want := range model {
					requirePrimaryBatchRaw(t, c, key, want)
				}
				if err := c.Flush(); err != nil {
					t.Fatal(err)
				}
				want := 0
				for _, value := range model {
					if len(value) > limit {
						want++
					}
				}
				if got, _ := outOfLineValues(t, c); got != want {
					t.Fatalf("%d values out of line, want %d (crashed copy: %t)", got, want, crashed)
				}
			}
			for round := range 6 {
				for range 96 {
					key := fmt.Sprintf("k%03d", r.Intn(160))
					if _, held := model[key]; held && r.Intn(8) == 0 {
						if removed, err := c.Delete([]byte(key)); err != nil || !removed {
							t.Fatalf("Delete(%s) = %t, %v", key, removed, err)
						}
						delete(model, key)
						continue
					}
					value := inlineGeometryDocument(r, sizes[r.Intn(len(sizes))])
					if _, err := c.Put([]byte(key), value); err != nil {
						t.Fatalf("Put %d bytes: %v", len(value), err)
					}
					model[key] = value
				}
				if durability == DurabilitySync {
					crash := filepath.Join(dir, fmt.Sprintf("crash%d", round))
					copyFileForCrash(t, path, crash)
					copyFileForCrash(t, RecoveryJournalPath(path), RecoveryJournalPath(crash))
					copied, err := os.OpenFile(crash, os.O_RDWR, 0)
					if err != nil {
						t.Fatal(err)
					}
					recovered, err := Open(copied, options)
					if err != nil {
						t.Fatalf("round %d: recover: %v", round, err)
					}
					check(recovered, true)
					if err := recovered.Close(); err != nil {
						t.Fatal(err)
					}
					_ = copied.Close()
				}
				check(c, false)
			}
			if _, leaves := outOfLineValues(t, c); leaves < 2 {
				t.Fatalf("%d leaf: the workload never split one", leaves)
			}
		})
	}
}

// TestInlineLimitKeepsSmallTableMemory: raising the limit must not raise what
// a table of small rows reserves.
func TestInlineLimitKeepsSmallTableMemory(t *testing.T) {
	reserved := func(inline int) (journal, scratch uint64) {
		file, err := os.Create(filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		c, err := Create(file, Options{Backend: BackendPortable, Durability: DurabilitySync, InlineValueBytes: inline})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Put([]byte("k"), []byte(`{"a":1}`)); err != nil {
			t.Fatal(err)
		}
		return c.journal.Header().Capacity, c.Stats().PrimaryMutationScratchBytes
	}
	journal, scratch := reserved(0)
	if wantJournal, wantScratch := reserved(ordinaryValueBytes); journal != wantJournal || scratch != wantScratch {
		t.Fatalf("journal %d and scratch %d bytes, want %d and %d", journal, scratch, wantJournal, wantScratch)
	}
}

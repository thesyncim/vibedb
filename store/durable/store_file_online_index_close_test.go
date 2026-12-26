package durable

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func onlineIndexCloseFixture(t *testing.T, rows int, existing ...store.IndexDefinition) (*os.File, *Table) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "online-close-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	c, err := Create(file, Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability: DurabilityBufferedVisible,
		Indexes:    existing,
	})
	if err != nil {
		t.Fatal(err)
	}
	for row := range rows {
		if _, err := c.Put(
			[]byte(fmt.Sprintf("k%06d", row)),
			fmt.Appendf(nil, `{"id":%d,"group":"g%03d"}`, row, row%97),
		); err != nil {
			t.Fatal(err)
		}
	}
	return file, c
}

func setOnlineIndexHooks(t *testing.T, after func(), closeHook func(int, int, int)) {
	t.Helper()
	prevAfter, prevClose := onlineIndexAfterPrepareHook, onlineIndexCloseHook
	onlineIndexAfterPrepareHook, onlineIndexCloseHook = after, closeHook
	t.Cleanup(func() {
		onlineIndexAfterPrepareHook, onlineIndexCloseHook = prevAfter, prevClose
	})
}

// A build whose base is overtaken by many writes between preparation and
// publication closes with the delta, never by retrying the whole build, and
// the published index answers exactly like the rows. The writes exceed one
// overlay window, so the closing step folds its private epoch mid-delta.
func TestOnlineCreateIndexClosesWithTheDeltaAfterPrepare(t *testing.T) {
	t.Run("first-index", func(t *testing.T) { testOnlineIndexCloseDelta(t) })
	t.Run("beside-existing", func(t *testing.T) {
		testOnlineIndexCloseDelta(t, store.IndexDefinition{
			Name: "by_id", Paths: []string{"/id"},
		})
	})
}

func testOnlineIndexCloseDelta(t *testing.T, existing ...store.IndexDefinition) {
	const rows = 20_000
	file, c := onlineIndexCloseFixture(t, rows, existing...)
	groups := make(map[string]int)
	for row := range rows {
		groups[fmt.Sprintf("g%03d", row%97)]++
	}
	fired := false
	setOnlineIndexHooks(t, func() {
		if fired {
			return
		}
		fired = true
		// Rewrite every third row into a new group, delete every seventh and
		// append new rows: moved buckets everywhere, slots freed and reused.
		for row := 0; row < rows; row += 3 {
			old := fmt.Sprintf("g%03d", row%97)
			next := fmt.Sprintf("w%02d", row%13)
			if _, err := c.Put(
				[]byte(fmt.Sprintf("k%06d", row)),
				fmt.Appendf(nil, `{"id":%d,"group":"%s"}`, row, next),
			); err != nil {
				panic(err)
			}
			groups[old]--
			groups[next]++
		}
		for row := 1; row < rows; row += 7 {
			if row%3 == 0 {
				continue
			}
			if _, err := c.Delete([]byte(fmt.Sprintf("k%06d", row))); err != nil {
				panic(err)
			}
			groups[fmt.Sprintf("g%03d", row%97)]--
		}
		for row := rows; row < rows+2_000; row++ {
			if _, err := c.Put(
				[]byte(fmt.Sprintf("k%06d", row)),
				fmt.Appendf(nil, `{"id":%d,"group":"n%d"}`, row, row%5),
			); err != nil {
				panic(err)
			}
			groups[fmt.Sprintf("n%d", row%5)]++
		}
	}, nil)
	var changed, folds int
	onlineIndexCloseHook = func(c, f, _ int) { changed, folds = c, f }

	if _, err := c.CreateIndex(store.IndexDefinition{
		Name: "by_group", Paths: []string{"/group"},
	}); err != nil {
		t.Fatal(err)
	}
	if !fired || changed == 0 || folds == 0 {
		t.Fatalf("closing step: fired=%v changed=%d folds=%d, want a folded delta",
			fired, changed, folds)
	}
	verify := func(c *Table) {
		t.Helper()
		for group, want := range groups {
			needle := primaryExactTestNeedle(t, fmt.Sprintf("%q", group))
			if got := len(primaryExactTestKeys(t, c, "by_group", needle)); got != want {
				t.Fatalf("group %s: index rows %d, want %d", group, got, want)
			}
		}
	}
	verify(c)
	// Later writes maintain the published index from its folded base.
	if _, err := c.Put([]byte("k000000"), []byte(`{"id":0,"group":"late"}`)); err != nil {
		t.Fatal(err)
	}
	groups[fmt.Sprintf("w%02d", 0)]--
	groups["late"]++
	verify(c)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability: DurabilityBufferedVisible,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	verify(reopened)
}

// A duplicate introduced after the unique check but before publication is
// caught by the closing step's delta check.
func TestOnlineCreateUniqueIndexRejectsADuplicateWrittenAfterPrepare(t *testing.T) {
	_, c := onlineIndexCloseFixture(t, 5_000, store.IndexDefinition{
		Name: "by_group", Paths: []string{"/group"},
	})
	defer c.Close()
	setOnlineIndexHooks(t, func() {
		if _, err := c.Put([]byte("k999999"), []byte(`{"id":17,"group":"dup"}`)); err != nil {
			panic(err)
		}
	}, nil)
	_, err := c.CreateUniqueIndex(store.IndexDefinition{
		Name: "by_id", Paths: []string{"/id"},
	})
	if !errors.Is(err, store.ErrUniqueIndexViolation) {
		t.Fatalf("CreateUniqueIndex = %v, want %v", err, store.ErrUniqueIndexViolation)
	}
}

// A bucket whose interned terms exceed one overlay window's byte budget is
// written across windows with liveness moved through the union of the old
// and new live words, so every intermediate fold admits every posting.
func TestOnlineCreateIndexClosesABucketLargerThanOneWindow(t *testing.T) {
	lowerExactWindow(t)
	file, err := os.CreateTemp(t.TempDir(), "online-close-big-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	c, err := Create(file, Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability: DurabilityBufferedVisible,
		Indexes:    []store.IndexDefinition{{Name: "by_id", Paths: []string{"/id"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	big := func(row int, tag string) string {
		return fmt.Sprintf("%s-%06d-%s", tag, row, strings.Repeat("x", 3000))
	}
	const rows = 1_024
	for row := range rows {
		if _, err := c.Put([]byte(fmt.Sprintf("k%06d", row)),
			fmt.Appendf(nil, `{"id":%d,"big":%q}`, row, big(row, "a"))); err != nil {
			t.Fatal(err)
		}
	}
	fired := false
	setOnlineIndexHooks(t, func() {
		if fired {
			return
		}
		fired = true
		for row := range rows {
			if _, err := c.Put([]byte(fmt.Sprintf("k%06d", row)),
				fmt.Appendf(nil, `{"id":%d,"big":%q}`, row, big(row, "b"))); err != nil {
				panic(err)
			}
		}
	}, nil)
	var folds, spanning int
	onlineIndexCloseHook = func(_, f, s int) { folds, spanning = f, s }
	if _, err := c.CreateIndex(store.IndexDefinition{
		Name: "by_big", Paths: []string{"/big"},
	}); err != nil {
		t.Fatal(err)
	}
	if !fired || folds < 2 || spanning == 0 {
		t.Fatalf("fired=%v folds=%d spanning=%d, want buckets spanning windows",
			fired, folds, spanning)
	}
	for _, row := range []int{0, 255, 511, rows - 1} {
		for tag, want := range map[string]int{"a": 0, "b": 1} {
			needle := primaryExactTestNeedle(t, fmt.Sprintf("%q", big(row, tag)))
			if got := len(primaryExactTestKeys(t, c, "by_big", needle)); got != want {
				t.Fatalf("row %d tag %s: %d rows, want %d", row, tag, got, want)
			}
		}
	}
}

// The closing step's unique delta builds on the delta the first catch-up
// accepted: a term first written before that catch-up and again before the
// close is a duplicate, and a term whose holder was deleted before the
// catch-up may be written again before the close.
func TestOnlineCreateUniqueIndexChecksTheCloseAgainstTheFirstCatchUp(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second func(c *Table) error
		wantViolation bool
		wantKeysFor17 int
	}{
		{
			name: "duplicate-across-catch-ups",
			first: func(c *Table) error {
				_, err := c.Put([]byte("x000001"), []byte(`{"id":900001}`))
				return err
			},
			second: func(c *Table) error {
				_, err := c.Put([]byte("y000001"), []byte(`{"id":900001}`))
				return err
			},
			wantViolation: true,
		},
		{
			name: "holder-deleted-then-rewritten",
			first: func(c *Table) error {
				_, err := c.Delete([]byte("k000017"))
				return err
			},
			second: func(c *Table) error {
				_, err := c.Put([]byte("y000017"), []byte(`{"id":17}`))
				return err
			},
			wantKeysFor17: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c := onlineIndexCloseFixture(t, 5_000)
			defer c.Close()
			var firstDone, secondDone bool
			prevValidate := onlineIndexAfterValidateHook
			t.Cleanup(func() { onlineIndexAfterValidateHook = prevValidate })
			onlineIndexAfterValidateHook = func() {
				if !firstDone {
					firstDone = true
					if err := tc.first(c); err != nil {
						panic(err)
					}
				}
			}
			setOnlineIndexHooks(t, func() {
				if !secondDone {
					secondDone = true
					if err := tc.second(c); err != nil {
						panic(err)
					}
				}
			}, nil)
			_, err := c.CreateUniqueIndex(store.IndexDefinition{
				Name: "by_id", Paths: []string{"/id"},
			})
			if tc.wantViolation {
				if !errors.Is(err, store.ErrUniqueIndexViolation) {
					t.Fatalf("CreateUniqueIndex = %v, want %v", err, store.ErrUniqueIndexViolation)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			needle := primaryExactTestNeedle(t, "17")
			if keys := primaryExactTestKeys(t, c, "by_id", needle); len(keys) != tc.wantKeysFor17 ||
				keys[0] != "y000017" {
				t.Fatalf("id 17 keys = %v", keys)
			}
		})
	}
}

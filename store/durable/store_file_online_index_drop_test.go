package durable

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// Dropping indexes one at a time keeps every remaining index exact through
// later writes and a reopen: an alias drop is catalog-only, the last alias of
// a physical index drops its pages, and dropping the last index leaves a
// plain table. The last tin declaration clears the root flag.
func TestOnlineDropIndexKeepsRemainingIndexesExact(t *testing.T) {
	const rows = 6_000
	file, c := onlineIndexCloseFixture(t, rows,
		store.IndexDefinition{Name: "by_group", Paths: []string{"/group"}},
		store.IndexDefinition{Name: "by_id", Paths: []string{"/id"}},
		store.IndexDefinition{Name: "group_alias", Paths: []string{"/group"}},
		store.IndexDefinition{Name: "group_tin", Paths: []string{"/group"}, Kind: store.IndexTin},
	)
	groups := make(map[string]int)
	for row := range rows {
		groups[fmt.Sprintf("g%03d", row%97)]++
	}
	verifyGroups := func(c *Table, index string) {
		t.Helper()
		for g, want := range groups {
			needle := primaryExactTestNeedle(t, fmt.Sprintf("%q", g))
			if got := len(primaryExactTestKeys(t, c, index, needle)); got != want {
				t.Fatalf("%s %s: %d rows, want %d", index, g, got, want)
			}
		}
	}
	ctx := context.Background()
	if err := c.DropIndexContext(ctx, "missing"); !errors.Is(err, store.ErrIndexNotFound) {
		t.Fatalf("drop missing = %v", err)
	}
	if err := c.DropIndexContext(ctx, "group_alias"); err != nil {
		t.Fatalf("drop alias: %v", err)
	}
	verifyGroups(c, "by_group")
	if err := c.DropIndexContext(ctx, "by_id"); err != nil {
		t.Fatalf("drop physical: %v", err)
	}
	verifyGroups(c, "by_group")
	if c.declaresIndexName("by_id") || c.declaresIndexName("group_alias") {
		t.Fatal("dropped names still declared")
	}
	// Writes after the drop maintain the remaining index.
	for row := 0; row < rows; row += 5 {
		if _, err := c.Put([]byte(fmt.Sprintf("k%06d", row)),
			fmt.Appendf(nil, `{"id":%d,"group":"moved"}`, row)); err != nil {
			t.Fatal(err)
		}
		groups[fmt.Sprintf("g%03d", row%97)]--
		groups["moved"]++
	}
	verifyGroups(c, "by_group")
	if err := c.DropIndexContext(ctx, "group_tin"); err != nil {
		t.Fatalf("drop tin: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	options := Options{Backend: BackendPortable, ResidentBytes: 64 << 20, Durability: DurabilityBufferedVisible}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen after drops: %v", err)
	}
	verifyGroups(reopened, "by_group")
	if reopened.HasTinIndexes() || reopened.declaresIndexName("by_id") {
		t.Fatal("reopened catalog still declares dropped indexes")
	}
	if err := reopened.DropIndexContext(ctx, "by_group"); err != nil {
		t.Fatalf("drop last: %v", err)
	}
	if reopened.HasIndexes() {
		t.Fatal("last drop left an index")
	}
	if _, err := reopened.Put([]byte("k999999"), []byte(`{"id":1,"group":"x"}`)); err != nil {
		t.Fatal(err)
	}
	// The index can be built again over the plain table.
	if _, err := reopened.CreateIndex(store.IndexDefinition{Name: "by_group", Paths: []string{"/group"}}); err != nil {
		t.Fatalf("rebuild after drop: %v", err)
	}
	groups["x"]++
	verifyGroups(reopened, "by_group")
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen after last drop and rebuild: %v", err)
	}
	defer again.Close()
	verifyGroups(again, "by_group")
}

// A member drop is device-silent. Applies after the drop reuse the dropped
// index's retired extents and may force checkpoints that move the durable
// cut, so a crash image reopens at some applied index A with the rows at A;
// if the drop is not yet durable there, the index must still be present and
// exact at A, which proves its pages were not reused before the checkpoint
// that made the drop durable. The replayed drop succeeds either way, and a
// checkpointed drop survives reopen.
func TestCheckpointGroupDropMemberIndexCrashSweep(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	w := newMemberIndexWorkload(t, sys, user, group)
	const rows = 6_000
	for first := 0; first < rows; first += 400 {
		if err := w.apply(first, 400, func(row int) string { return fmt.Sprintf("g%02d", row%31) }); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	definition := store.IndexDefinition{Name: "by_group", Paths: []string{"/group"}}
	if _, err := group.CreateMemberIndex(ctx, "user", definition); err != nil {
		t.Fatal(err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := group.DropMemberIndex(ctx, "user", "by_group"); err != nil {
		t.Fatalf("DropMemberIndex: %v", err)
	}
	dropped := w.applied
	for round := 0; round < 40; round++ {
		if err := w.apply((round*151)%rows, 64, func(row int) string { return fmt.Sprintf("late%d", row%7) }); err != nil {
			t.Fatal(err)
		}
	}
	crash := t.TempDir()
	copyDirFiles(t, dir, crash)
	if err := group.DropMemberIndex(ctx, "user", "by_group"); err != nil {
		t.Fatalf("replayed DropMemberIndex: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	cleanup()

	_, reopened, _, _, cleanup2 := reopenWALBackedTestGroup(t, dir, 1<<20)
	if reopened.declaresIndexName("by_group") {
		t.Fatal("checkpointed drop did not survive reopen")
	}
	cleanup2()

	_, crashed, _, group3, cleanup3 := reopenWALBackedTestGroup(t, crash, 1<<20)
	defer cleanup3()
	applied := group3.AppliedIndex()
	check := newMemberIndexWorkload(t, nil, crashed, group3)
	check.rows = w.rowsAt(applied)
	present := crashed.declaresIndexName("by_group")
	t.Logf("crash image: applied %d (dropped at %d), index present %v", applied, dropped, present)
	if present {
		check.verify(crashed, "by_group")
	} else if applied < dropped {
		t.Fatalf("crash image at applied %d lost the index dropped at %d", applied, dropped)
	}
	if err := group3.DropMemberIndex(ctx, "user", "by_group"); err != nil {
		t.Fatalf("drop replay after crash: %v", err)
	}
	if crashed.declaresIndexName("by_group") {
		t.Fatal("replayed drop left the index")
	}
}

// declaresIndexName reports whether c's catalog names an exact or tin index.
func (c *Table) declaresIndexName(name string) bool {
	c.writer.Lock()
	defer c.writer.Unlock()
	if _, ok := lookupIndexNameID(c.options.indexNameIDs, name); ok {
		return true
	}
	return slices.ContainsFunc(c.options.tinIndexes, func(d store.IndexDefinition) bool {
		return d.Name == name
	})
}

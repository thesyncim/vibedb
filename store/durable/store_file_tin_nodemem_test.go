package durable

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/store"
)

func TestTinBuildAccountsMemoryInNodeLedger(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	opts := testDatabaseOptions()
	opts.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	col, err := db.CreateCollection("docs", opts)
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 400; i++ {
		mustPut(t, col, fmt.Sprintf("k-%04d", i), fmt.Sprintf(`{"id":"k-%04d","body":"distributed database search memory plan entry %04d"}`, i, i))
	}

	// Install a tiny node memory ledger whose query share cannot fit the full scan build.
	prev := nodemem.Installed()
	tinyLedger := nodemem.NewLedger(nodemem.PlanFor(64 << 10)) // 35% query share ~ 22 KiB
	nodemem.Install(tinyLedger)
	defer nodemem.Install(prev)

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	_, err = col.TinSearch(snap, "/body", "distributed", 10)
	if !errors.Is(err, nodemem.ErrQueryMemory) {
		t.Fatalf("TinSearch under tight nodemem ledger err = %v, want ErrQueryMemory", err)
	}
	if used := tinyLedger.Query.Used(); used != 0 {
		t.Fatalf("tinyLedger.Query.Used() = %d after failed build, want 0 (leaked reservation)", used)
	}

	// Install a roomy ledger: build succeeds and releases its reservation cleanly.
	roomyLedger := nodemem.NewLedger(nodemem.PlanFor(64 << 20))
	nodemem.Install(roomyLedger)
	hits, err := col.TinSearch(snap, "/body", "distributed", 10)
	if err != nil {
		t.Fatalf("TinSearch under roomy nodemem ledger: %v", err)
	}
	if len(hits) != 10 {
		t.Fatalf("TinSearch hits = %d, want 10", len(hits))
	}
	if used := roomyLedger.Query.Used(); used != 0 {
		t.Fatalf("roomyLedger.Query.Used() = %d after build, want 0 (leaked reservation)", used)
	}
}

package durable

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// TestOnlineExactIndexShiftRepacksPackPages verifies that adding an online
// exact index whose canonical path sorts lexicographically before an existing
// exact index (shifting oldID -> candidateID) repacks affected PagePrimaryExactPack
// pages with the new indexID so Verify() and post-reopen writes succeed cleanly.
func TestOnlineExactIndexShiftRepacksPackPages(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "shift.vjc")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Durability: DurabilitySync}
	col, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := col.Update(func(wb *WriteBatch) error {
		for i := 1; i <= 32; i++ {
			doc := fmt.Sprintf(`{"id":%d,"eli":"eli/%d","canonical_ref":"ref/%d"}`, i, i, i)
			if err := wb.Put([]byte(fmt.Sprintf("%04d", i)), []byte(doc)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed update: %v", err)
	}

	// Create index on /eli first (canonical indexID = 0).
	if _, err := col.CreateUniqueIndexContext(ctx, store.IndexDefinition{
		Name: "idx_eli_unique", Paths: []string{"/eli"}, Unique: true,
	}); err != nil {
		t.Fatalf("CreateUniqueIndex(/eli): %v", err)
	}
	// Create index on /canonical_ref second: sorts before /eli, shifting /eli to indexID = 1!
	if _, err := col.CreateIndexContext(ctx, store.IndexDefinition{
		Name: "idx_canonical_ref", Paths: []string{"/canonical_ref"},
	}); err != nil {
		t.Fatalf("CreateIndex(/canonical_ref): %v", err)
	}

	if err := col.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	_ = f.Close()

	// Reopen and verify structural integrity + post-reopen write into both indexes.
	rf, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	report, err := Verify(rf)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if !report.OK() {
		t.Fatalf("Verify findings: %+v", report.Findings)
	}
	reopened, err := Open(rf, Options{
		Durability: DurabilitySync,
		Indexes: []store.IndexDefinition{
			{Name: "idx_eli_unique", Paths: []string{"/eli"}, Unique: true},
			{Name: "idx_canonical_ref", Paths: []string{"/canonical_ref"}},
		},
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if err := reopened.Update(func(wb *WriteBatch) error {
		return wb.Put([]byte("0033"), []byte(`{"id":33,"eli":"eli/33","canonical_ref":"ref/33"}`))
	}); err != nil {
		t.Fatalf("post-reopen Put: %v", err)
	}
	// Duplicate /eli must still be rejected cleanly.
	if err := reopened.Update(func(wb *WriteBatch) error {
		return wb.Put([]byte("0034"), []byte(`{"id":34,"eli":"eli/1","canonical_ref":"ref/34"}`))
	}); err == nil {
		t.Fatal("expected unique violation on duplicate /eli after reopen")
	}
}

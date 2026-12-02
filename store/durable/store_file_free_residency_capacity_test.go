package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestFreeLogSealedCapacityServesWritesFromNonResidentSegments fills 97% of
// a sealed store, frees half its rows, and reopens it with a one-segment
// residency budget, so nearly all of its free space lives only on nonresident
// free-log segments. It then inserts rows needing far more than the 3% left
// below the ceiling: a write that cannot append and finds no fit in memory
// must promote a segment rather than report the store full.
func TestFreeLogSealedCapacityServesWritesFromNonResidentSegments(t *testing.T) {
	options := retireFixture{durability: DurabilityAsyncVisible}.options()
	options.PhysicalCapacityBytes = 24 << 20
	path := filepath.Join(t.TempDir(), "sealed.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	fs, err := Create(file, options)
	if err != nil {
		if strings.Contains(err.Error(), "strict physical allocation proof is unsupported") {
			t.Skipf("sealed capacity needs strict allocation proofs: %v", err)
		}
		t.Fatal(err)
	}
	if err := fs.EnsurePhysicalAllocation(options.PhysicalCapacityBytes); err != nil {
		t.Fatal(err)
	}
	// Fill to most of the ceiling, leaving room for deletes, which are
	// copy-on-write too.
	rows := 0
	for ; fs.state.Load().fileEnd < options.PhysicalCapacityBytes*97/100; rows++ {
		key, value := fmt.Sprintf("k%05d", rows), retireFixtureDoc(0, rows)
		if _, err := fs.Put([]byte(key), []byte(value)); err != nil {
			t.Fatalf("fill row %d: %v", rows, err)
		}
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	file, fs = openRetireFixture(t, path, options)
	freed := 0
	for i := 1; i < rows-1; i += 2 {
		if _, err := fs.Delete([]byte(fmt.Sprintf("k%05d", i))); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
		freed++
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	file, fs = openRetireFixture(t, path, options)
	if fs.freeLoaded {
		t.Fatal("open replayed the free log before the residency budget was set")
	}
	fs.freeResidentBudget = 1
	// Insert new rows of the same size until 90% of the space the deletes
	// released is used again. That is far more than the space left below the
	// ceiling, so most pages must come from the free set, which lives almost
	// entirely on nonresident segments.
	nonResident, inserted, atCeiling := 0, 0, false
	startEnd := fs.state.Load().fileEnd
	for ; inserted < freed*9/10; inserted++ {
		i := rows + inserted
		key, value := fmt.Sprintf("k%05d", i), retireFixtureDoc(1, i)
		if _, err := fs.Put([]byte(key), []byte(value)); err != nil {
			t.Fatalf("insert %d of %d after freeing %d rows (ceiling reached %v, %d nonresident segments): %v",
				inserted, freed*9/10, freed, atCeiling, fs.freeNonResident, err)
		}
		nonResident = max(nonResident, fs.freeNonResident)
		atCeiling = atCeiling || fs.state.Load().fileEnd == options.PhysicalCapacityBytes
		if inserted%64 == 0 {
			if err := fs.Flush(); err != nil {
				t.Fatalf("flush after %d inserts: %v", inserted, err)
			}
			assertFreeOwnershipExclusive(t, fs, fmt.Sprintf("after %d inserts", inserted))
		}
	}
	// The rows inserted need far more than the space left below the
	// ceiling, so most of them came out of the freed space, which the
	// reopen left almost entirely on nonresident segments.
	grown := fs.state.Load().fileEnd - startEnd
	needed := uint64(inserted) * uint64(len(retireFixtureDoc(1, rows)))
	if headroom := options.PhysicalCapacityBytes - startEnd; needed <= headroom {
		t.Fatalf("%d inserts need %d bytes, within the %d left below the ceiling; the test exercises nothing",
			inserted, needed, headroom)
	}
	t.Logf("inserted %d rows (about %d bytes) and the file grew %d bytes; ceiling reached %v",
		inserted, needed, grown, atCeiling)
	rewrites := inserted
	if nonResident == 0 {
		t.Fatalf("no segment was ever nonresident (%d rows, %d freed); the test exercises nothing", rows, freed)
	}
	t.Logf("%d rows filled the ceiling, %d freed, %d rewritten, at most %d nonresident segments",
		rows, freed, rewrites, nonResident)
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if report, err := Verify(file); err != nil || !report.OK() {
		t.Fatalf("verify: %v %+v", err, report.Findings)
	}
}

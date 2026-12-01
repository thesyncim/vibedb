package storeio

import (
	"errors"
	"os"
	"testing"
)

func TestNormalizeGenerationMigrationRetirementsMergesAndRejectsOverlap(t *testing.T) {
	merged, err := NormalizeGenerationMigrationRetirements([]FreeExtent{
		{Offset: 12288, Length: 4096}, {Offset: 4096, Length: 4096},
		{Offset: 8192, Length: 4096}, {Offset: 32768, Length: 8192},
	}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(merged) != 2 || merged[0] != (FreeExtent{Offset: 4096, Length: 12288}) ||
		merged[1] != (FreeExtent{Offset: 32768, Length: 8192}) {
		t.Fatalf("merged = %+v", merged)
	}
	if _, err := NormalizeGenerationMigrationRetirements([]FreeExtent{
		{Offset: 4096, Length: 8192}, {Offset: 8192, Length: 4096},
	}, 4096); !errors.Is(err, ErrGenerationMigrationManifestCorrupt) {
		t.Fatalf("overlap error = %v", err)
	}
	if _, err := NormalizeGenerationMigrationRetirements([]FreeExtent{{Offset: 4097, Length: 4096}}, 4096); err == nil {
		t.Fatal("unaligned extent accepted")
	}
}

// writeTestRetirementList writes entries through a chained sink into a temp
// file and returns the manifest that names the list.
func writeTestRetirementList(t *testing.T, entries []FreeExtent) (*os.File, GenerationMigrationManifest) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "retirement-list-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	const pageSize = uint32(4096)
	start := uint64(1 << 20)
	nextOffset, nextLogical := start, uint64(100)
	sink, err := NewGenerationMigrationChainedSink(
		file, testStoreID, 8, pageSize, 16<<10, 4, make([]byte, pageSize),
		func(bytes, logicalIDs uint64) (UnrootedGenerationReservation, GenerationMigrationManifest, error) {
			r := UnrootedGenerationReservation{Offset: nextOffset, Length: bytes, FirstLogicalID: nextLogical, LogicalIDCount: logicalIDs}
			nextOffset += bytes
			nextLogical += logicalIDs
			return r, GenerationMigrationManifest{TargetFileEnd: nextOffset}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	migrationID := [16]byte{7}
	head, err := WriteGenerationMigrationRetirementList(sink, migrationID, pageSize, start, entries)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Sync(); err != nil {
		t.Fatal(err)
	}
	return file, GenerationMigrationManifest{
		StoreID: testStoreID, MigrationID: migrationID, TargetGeneration: 8,
		RetirementList: head, RetirementCursor: GenerationMigrationRetirementCursor{Page: head.Tail},
	}
}

func TestGenerationMigrationRetirementListRoundTripsInBatches(t *testing.T) {
	capacity := GenerationMigrationRetirementListCapacity(4096)
	entries := make([]FreeExtent, 2*capacity+17)
	for i := range entries {
		entries[i] = FreeExtent{Offset: uint64(i+1) * 8192, Length: 4096}
	}
	file, manifest := writeTestRetirementList(t, entries)
	if manifest.RetirementList.Pages != 3 || manifest.RetirementList.Entries != uint64(len(entries)) {
		t.Fatalf("head = %+v", manifest.RetirementList)
	}
	seen := map[uint64]bool{}
	cursor := manifest.RetirementCursor
	scratch := make([]byte, 4096)
	for batches := 0; cursor.Page != (PageRef{}); batches++ {
		if batches > len(entries) {
			t.Fatal("cursor does not advance")
		}
		var batch []FreeExtent
		var err error
		batch, cursor, err = AppendGenerationMigrationRetirementBatch(nil, file, manifest, cursor, 100, scratch)
		if err != nil {
			t.Fatal(err)
		}
		if len(batch) == 0 || len(batch) > 100 {
			t.Fatalf("batch of %d", len(batch))
		}
		for _, extent := range batch {
			if seen[extent.Offset] {
				t.Fatalf("entry %d delivered twice", extent.Offset)
			}
			seen[extent.Offset] = true
		}
	}
	if len(seen) != len(entries) {
		t.Fatalf("delivered %d of %d entries", len(seen), len(entries))
	}
	// Another migration's identity, or a tail that disagrees with the
	// manifest's counts, is refused.
	other := manifest
	other.MigrationID = [16]byte{8}
	if _, _, err := AppendGenerationMigrationRetirementBatch(nil, file, other, other.RetirementCursor, 1, scratch); !errors.Is(err, ErrGenerationMigrationManifestCorrupt) {
		t.Fatalf("foreign migration error = %v", err)
	}
	short := manifest
	short.RetirementList.Entries--
	if _, _, err := AppendGenerationMigrationRetirementBatch(nil, file, short, short.RetirementCursor, 1, scratch); !errors.Is(err, ErrGenerationMigrationManifestCorrupt) {
		t.Fatalf("omitted entry error = %v", err)
	}
}

package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
)

// The batch that finds the journal full checkpoints the table. Its own rows
// then wait for the next checkpoint like those of any other batch, and don't
// rewrite the leaves that the checkpoint has just written.
func TestBatchWaitsAfterItsCheckpoint(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	f, err := os.OpenFile(filepath.Join(t.TempDir(), "batch.db"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{
		Durability: DurabilitySync, RecoveryJournal: true, SealedRecoveryJournalBytes: 1 << 20,
		PortableSealedCapacity: true, InlineValueBytes: 1 << 10, MaxDocumentBytes: 1 << 10,
		MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const (
		rows     = 4
		mostRows = 1 << 17
		wanted   = 2
	)
	// The keys arrive in no order, so that they spread over the leaves.
	key := func(id int64) []byte {
		return orderedkey.AppendInt64Ascending(nil, id*0x9e3779b97f4a7c1)
	}
	doc := func(id int64) []byte {
		return fmt.Appendf(nil, `{"body":"%x","id":%d,"val":%d}`, uint64(id)*0x9e3779b97f4a7c15, id, id*3)
	}
	entries := make([]TypedInsertEntry, rows)
	published, errs := make([]bool, rows), make([]error, rows)
	checkpoints, last := 0, int64(0)
	for last < mostRows && checkpoints < wanted {
		before, generation := tbl.automaticCheckpoints.Load(), tbl.Generation()
		for i := range entries {
			last++
			entries[i] = TypedInsertEntry{
				Key: key(last), Doc: doc(last), Before: generation,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, published, errs)
		for i := range entries {
			if !published[i] || errs[i] != nil {
				t.Fatalf("row %d: published %v, %v", last-rows+int64(i)+1, published[i], errs[i])
			}
		}
		if tbl.automaticCheckpoints.Load() == before {
			continue
		}
		checkpoints++
		if !tbl.overlay().hasPending() {
			t.Fatalf("rows up to %d rewrote leaves after checkpoint %d", last, checkpoints)
		}
	}
	if checkpoints < wanted {
		t.Fatalf("%d checkpoints in %d rows, want %d", checkpoints, last, wanted)
	}
	var got []byte
	for id := int64(1); id <= last; id++ {
		var ok bool
		got, ok, err = tbl.AppendRaw(got[:0], key(id))
		if err != nil || !ok || string(got) != string(doc(id)) {
			t.Fatalf("row %d = %q, %v, %v", id, got, ok, err)
		}
	}
}

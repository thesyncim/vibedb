package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

// spreadRows inserts size rows in one batch, with keys that arrive in no order.
func spreadRows(t *testing.T, c *Table, last *int64, size int) {
	t.Helper()
	entries := make([]TypedInsertEntry, size)
	published, errs := make([]bool, size), make([]error, size)
	generation := c.Generation()
	for i := range entries {
		*last++
		entries[i] = TypedInsertEntry{
			Key:    orderedkey.AppendInt64Ascending(nil, *last*0x9e3779b97f4a7c1),
			Doc:    fmt.Appendf(nil, `{"body":"%x","id":%d}`, uint64(*last)*0x9e3779b97f4a7c15, *last),
			Before: generation,
		}
	}
	c.SubmitTypedInsertBatch(entries, published, errs)
	for i := range entries {
		if !published[i] || errs[i] != nil {
			t.Fatalf("row %d: published %v, %v", *last-int64(size-i-1), published[i], errs[i])
		}
	}
}

func spreadTable(t *testing.T) *Table {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "spread.db"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := Create(f, Options{
		Backend: BackendPortable, Durability: DurabilitySync, RecoveryJournal: true,
		InlineValueBytes: 1 << 10, MaxDocumentBytes: 8 << 10, MaxBatchDocuments: 64, MaxBatchBytes: 1 << 20,
		ResidentBytes: 128 << 20,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// A batch with a row that doesn't fit in a leaf rewrites its leaves, which then
// wait for their parents. The next batch that finds a leaf full writes those
// parents, and doesn't rewrite its own leaves as well.
func TestFullLeafWritesWaitingParents(t *testing.T) {
	c, last := spreadTable(t), int64(0)
	for range 100 {
		spreadRows(t, c, &last, 64)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(func(batch *WriteBatch) error {
		for id := range int64(2) {
			long := fmt.Appendf(nil, `{"body":"%s"}`, strings.Repeat("long", 1<<10))
			if err := batch.Put(orderedkey.AppendInt64Ascending(nil, id), long); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !c.awaitsParentsLocked() {
		t.Fatal("a batch with long rows rewrote no leaf")
	}
	for range 200 {
		spreadRows(t, c, &last, 64)
	}
	if leaves := len(c.primaryPendingParents); c.awaitsParentsLocked() {
		t.Fatalf("%d leaves still wait for their parents", leaves)
	}
	if !c.overlay().hasPending() {
		t.Fatal("batches still rewrite their leaves")
	}
}

// Batches and single rows take the slot of a waiting row from the bucket, which
// has to know the slots of all its waiting rows.
func TestBatchKeepsUsedSlots(t *testing.T) {
	c, last := spreadTable(t), int64(0)
	for round := range 300 {
		spreadRows(t, c, &last, 1+round%3*7)
		overlay := c.overlay()
		folded := overlay.folded.Load()
		for i := range overlay.buckets {
			bucket := &overlay.buckets[i]
			var waiting [4]uint64
			for head := bucket.head.Load(); head != 0; {
				record := &overlay.records[head-1]
				if record.generation <= folded {
					break
				}
				waiting[record.slot>>6] |= 1 << (record.slot & 63)
				head = record.bucketPrevious
			}
			if waiting == ([4]uint64{}) {
				continue
			}
			if bucket.usedSlotsEpoch.Load() != folded+1 {
				t.Fatalf("round %d: bucket %d doesn't know its slots", round, i)
			}
			for word := range waiting {
				if used := bucket.usedSlots[word].Load(); used != waiting[word] {
					t.Fatalf("round %d: bucket %d has slots %x, want %x", round, i, used, waiting[word])
				}
			}
		}
	}
}

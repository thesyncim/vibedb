package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func deviceAndJournalSyncs(s Stats) uint64 {
	return s.DeviceDataBarrierSyncs + s.DeviceRootSyncs +
		s.JournalRecordSyncs + s.JournalHeaderSyncs
}

// TestDeferSyncsSkipsBarriersAndResumeFences drives a journal-backed
// synchronous collection through enough batches to fill and split leaves.
// While deferred no barrier is issued at all; ResumeSyncs issues the fence and
// the reopened file holds every acknowledged row.
func TestDeferSyncsSkipsBarriersAndResumeFences(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deferred.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, err := Create(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := coll.DeferSyncs(); err != nil {
		t.Fatal(err)
	}
	if !coll.SyncsDeferred() {
		t.Fatal("SyncsDeferred = false after DeferSyncs")
	}
	before := deviceAndJournalSyncs(coll.Stats())
	const batches, perBatch = 80, 50
	for b := range batches {
		if err := coll.Update(func(w *WriteBatch) error {
			for i := range perBatch {
				n := b*perBatch + i
				if err := w.Put(
					fmt.Appendf(nil, "k%08d", n),
					primaryStructuralSplitValue(n),
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("Update batch %d: %v", b, err)
		}
	}
	if got := deviceAndJournalSyncs(coll.Stats()) - before; got != 0 {
		t.Fatalf("deferred collection issued %d barriers over %d batches", got, batches)
	}
	if coll.DeferredSyncsSkipped() < batches {
		t.Fatalf("DeferredSyncsSkipped = %d, want >= %d", coll.DeferredSyncsSkipped(), batches)
	}
	journalBefore := coll.Stats().JournalRecordSyncs
	if err := coll.ResumeSyncs(); err != nil {
		t.Fatalf("ResumeSyncs: %v", err)
	}
	if coll.ResumeFences() != 1 || coll.Stats().JournalRecordSyncs == journalBefore {
		t.Fatalf("ResumeSyncs fences: store=%d journal syncs %d -> %d",
			coll.ResumeFences(), journalBefore, coll.Stats().JournalRecordSyncs)
	}
	if coll.SyncsDeferred() {
		t.Fatal("SyncsDeferred = true after ResumeSyncs")
	}
	// Barriers are back for ordinary acknowledgements.
	resumed := deviceAndJournalSyncs(coll.Stats())
	if _, err := coll.Put([]byte("after"), []byte(`{"id":-1}`)); err != nil {
		t.Fatal(err)
	}
	if deviceAndJournalSyncs(coll.Stats()) == resumed {
		t.Fatal("Put after ResumeSyncs issued no barrier")
	}
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()

	file, err = os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reopened, err := Open(file, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if got, want := reopened.Len(), uint64(batches*perBatch+1); got != want {
		t.Fatalf("reopened Len = %d, want %d", got, want)
	}
	if reopened.SyncsDeferred() {
		t.Fatal("deferral persisted across reopen")
	}
}

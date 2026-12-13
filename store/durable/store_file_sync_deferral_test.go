package durable

import (
	"bytes"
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
	recordsBefore := coll.Stats().JournalStrictRecords
	journalSize := fileSize(t, RecoveryJournalPath(path))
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
	// Nothing written while deferred is ever recovered, so no batch writes a
	// recovery record and the journal never grows. The checkpoints that leaf
	// splits and cache pressure still force skip their own barriers.
	if got := coll.Stats().JournalStrictRecords - recordsBefore; got != 0 {
		t.Fatalf("deferred collection appended %d recovery records over %d batches", got, batches)
	}
	if got := fileSize(t, RecoveryJournalPath(path)); got != journalSize {
		t.Fatalf("recovery journal grew from %d to %d bytes while deferred", journalSize, got)
	}
	if coll.DeferredSyncsSkipped() == 0 {
		t.Fatal("DeferredSyncsSkipped = 0: no deferred checkpoint ran")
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

// deferralOverflowValue is a document whose body is well past the default
// inline budget, so it is stored as an out-of-line chain. Even rows repeat a
// short phrase (LZ4-compressed pieces); odd rows are pseudo-random letters
// (raw pieces). Keys are in the store's canonical order, so a read returns the
// same bytes.
func deferralOverflowValue(i int) []byte {
	value := []byte(`{"body":"`)
	x := uint64(i+1) * 0x9e3779b97f4a7c15
	for j := range 6000 {
		if i%2 == 0 {
			value = append(value, "lorem ipsum "[j%12])
			continue
		}
		x ^= x << 7
		x ^= x >> 9
		x ^= x << 8
		value = append(value, byte('a'+x%26))
	}
	return fmt.Appendf(value, `","id":%d}`, i)
}

// TestDeferSyncsWritesNoRecoveryRecordsOrHolePunches loads out-of-line values
// through enough batches to force several checkpoints while deferred. No
// recovery record is appended, the journal never grows, and no checkpoint
// punches a hole. ResumeSyncs folds the bypassed window before records resume:
// a copy of the files taken after one more journaled Put, with no Close,
// reopens with every row.
func TestDeferSyncsWritesNoRecoveryRecordsOrHolePunches(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bypass.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	// A small page cache makes dirty pressure force checkpoints within a few
	// megabytes, as a large load does with the default cache.
	options := Options{ResidentBytes: 24 << 20}
	coll, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := coll.DeferSyncs(); err != nil {
		t.Fatal(err)
	}
	start := coll.Stats()
	journalSize := fileSize(t, RecoveryJournalPath(path))
	const batches, perBatch = 120, 30
	// Every batch replaces the previous batch's keys once, so checkpoints free
	// superseded leaves and chains the punch scheduler would otherwise release.
	for b := range batches {
		if err := coll.Update(func(w *WriteBatch) error {
			for i := range perBatch {
				n := b*perBatch + i
				if err := w.Put(fmt.Appendf(nil, "k%08d", n), deferralOverflowValue(n)); err != nil {
					return err
				}
				if b > 0 {
					old := (b-1)*perBatch + i
					if err := w.Put(fmt.Appendf(nil, "k%08d", old), deferralOverflowValue(old+1)); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("Update batch %d: %v", b, err)
		}
	}
	deferred := coll.Stats()
	if deferred.AutomaticCheckpoints == start.AutomaticCheckpoints {
		t.Fatal("no checkpoint ran while deferred; the load is too small to exercise the bypass")
	}
	if got := deferred.JournalStrictRecords - start.JournalStrictRecords; got != 0 {
		t.Fatalf("deferred collection appended %d recovery records", got)
	}
	if got := deferred.JournalAcks - start.JournalAcks; got != 0 {
		t.Fatalf("deferred collection acknowledged %d mutations through the journal", got)
	}
	if got := fileSize(t, RecoveryJournalPath(path)); got != journalSize {
		t.Fatalf("recovery journal grew from %d to %d bytes while deferred", journalSize, got)
	}
	if got := deferred.HolePunchRanges - start.HolePunchRanges; got != 0 {
		t.Fatalf("deferred checkpoints punched %d ranges", got)
	}
	if err := coll.ResumeSyncs(); err != nil {
		t.Fatalf("ResumeSyncs: %v", err)
	}
	resumed := coll.Stats()
	if _, err := coll.Put([]byte("after"), []byte(`{"id":-1}`)); err != nil {
		t.Fatal(err)
	}
	if got := coll.Stats().JournalStrictRecords - resumed.JournalStrictRecords; got != 1 {
		t.Fatalf("Put after ResumeSyncs appended %d recovery records, want 1", got)
	}
	// A crash now: copy the files without Close and recover from the copies.
	crashPath := filepath.Join(dir, "crash.vibe")
	copyFileForCrash(t, path, crashPath)
	copyFileForCrash(t, RecoveryJournalPath(path), RecoveryJournalPath(crashPath))
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	crashFile, err := os.OpenFile(crashPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer crashFile.Close()
	reopened, err := Open(crashFile, options)
	if err != nil {
		t.Fatalf("reopen crash copy: %v", err)
	}
	defer reopened.Close()
	if got, want := reopened.Len(), uint64(batches*perBatch+1); got != want {
		t.Fatalf("crash copy Len = %d, want %d", got, want)
	}
	for n := range batches * perBatch {
		want := deferralOverflowValue(n)
		if n < (batches-1)*perBatch {
			want = deferralOverflowValue(n + 1)
		}
		got, ok, err := reopened.AppendRaw(nil, fmt.Appendf(nil, "k%08d", n))
		if err != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("crash copy row %d: ok=%v err=%v equal=%v", n, ok, err, bytes.Equal(got, want))
		}
	}
	if _, ok, err := reopened.AppendRaw(nil, []byte("after")); err != nil || !ok {
		t.Fatalf("crash copy lost the journaled Put: ok=%v err=%v", ok, err)
	}
}

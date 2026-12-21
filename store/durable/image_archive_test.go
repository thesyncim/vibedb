package durable

import (
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func splitArchiveFixture(b testing.TB) (*Table, storeio.RecoveryPosition) {
	b.Helper()
	f, err := os.CreateTemp(b.TempDir(), "archive")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { f.Close() })
	r, err := storeio.CreateRecoveryJournal(f, storeio.RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PageSize: 4096, SectorSize: storeio.RecoveryJournalMinSectorSize, BaseGeneration: 1, Capacity: 1 << 20})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { r.Close() })
	p := r.Position()
	for i := 0; i < 32; i++ {
		if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte("k"), Value: make([]byte, 900)}}); err != nil {
			b.Fatal(err)
		}
	}
	if err = r.Sync(false); err != nil {
		b.Fatal(err)
	}
	var live storeio.ImageSplit
	live.Acknowledge(p)
	live.Anchor(p, [32]byte{})
	gen := r.LiveEndGeneration()
	live.Capture(r, gen)
	if err = r.Recycle(gen+1, false); err != nil {
		b.Fatal(err)
	}
	live.Confirm(r, gen+1)
	live.Close()
	return &Table{file: f, journal: r}, p
}

func TestPublisherSplitArchiveRepair(t *testing.T) {
	table, p := splitArchiveFixture(t)
	key := [32]byte{1}
	if !table.PreserveImageFold(key, p.Header.BaseGeneration, p.Header.BaseSequence, 0) {
		t.Fatal("initial retention")
	}
	s := table.imageSplit.Load()
	defer s.Close()
	j := table.journal
	if _, err := j.AppendBatch(j.LiveEndGeneration()+1, []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte("late"), Value: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(false); err != nil {
		t.Fatal(err)
	}
	gen := j.LiveEndGeneration()
	s.Capture(j, gen)
	if err := j.Recycle(gen+1, false); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := table.splitArchiveBase(j.Header()); ok {
		t.Fatal("fixture did not leave stale archive")
	}
	// Reopen without Confirm, as after process death. The repaired file
	// must then work even after the journal bytes have been reused.
	path := table.file.Name()
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		r, err := storeio.OpenRecoveryJournal(f)
		if err != nil {
			t.Fatal(err)
		}
		recovered := Table{file: f, journal: r}
		if !recovered.PreserveImageFold(key, p.Header.BaseGeneration, p.Header.BaseSequence, 0) {
			t.Fatal("lost archive", i)
		}
		if _, _, ok := recovered.splitArchiveBase(r.Header()); !ok {
			t.Fatal("missing replacement", i)
		}
		tracker := recovered.imageSplit.Load()
		var buf [64 << 10]byte
		if !tracker.RecoverRotation(r, p, p.PendingRotation(r.Header(), [32]byte{}), buf[:]) {
			t.Fatal("wrong proof", i)
		}
		tracker.Close()
		if i == 0 {
			if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte("overwrite"), Value: []byte("y")}}); err != nil {
				t.Fatal(err)
			}
			if err = r.Sync(false); err != nil {
				t.Fatal(err)
			}
		}
		if err = r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Force replacement on every save by alternating valid bindings. Measure
// the actual sync and rename, separate from the split itself.
func BenchmarkPublisherSplitArchive(b *testing.B) {
	table, p := splitArchiveFixture(b)
	r := table.journal
	var parked [2]storeio.ImageSplit
	for i := range parked {
		s := &parked[i]
		defer s.Close()
		if !s.PreserveFold(r, p.Header.BaseGeneration, p.Header.BaseSequence, 0) || !s.Park([32]byte{byte(i + 1)}) {
			b.Fatal("park")
		}
	}
	b.Run("save", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			table.saveSplitArchive(&parked[i])
			i ^= 1
		}
		raw := table.splitArchive()
		if _, _, ok := storeio.SplitArchiveBase(raw, r.Header()); !ok || raw[8] != byte((i^1)+1) {
			b.Fatal("archive missing")
		}
	})
	table.saveSplitArchive(&parked[0])
	b.Run("hint", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, ok := table.splitArchiveBase(r.Header()); !ok {
				b.Fatal("bad hint")
			}
		}
	})
	b.Run("read", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			raw := table.splitArchive()
			if _, _, ok := storeio.SplitArchiveBase(raw, r.Header()); !ok {
				b.Fatal("invalid")
			}
		}
	})
}

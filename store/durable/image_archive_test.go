package durable

import (
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Force replacement on every save by alternating valid bindings. Measure
// the actual sync and rename, separate from the split itself.
func BenchmarkPublisherSplitArchive(b *testing.B) {
	f, err := os.CreateTemp(b.TempDir(), "archive")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	r, err := storeio.CreateRecoveryJournal(f, storeio.RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PageSize: 4096, SectorSize: storeio.RecoveryJournalMinSectorSize, BaseGeneration: 1, Capacity: 1 << 20})
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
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
	table := Table{file: f, journal: r}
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

package durable

import (
	"os"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const SplitArchiveSuffix = ".vsplit"

// Inspect the retention hint without keeping a second copy of the
// record payload around when recovery opens the table.
func (t *Table) splitArchiveBase(h storeio.RecoveryJournalHeader) (uint64, uint64, bool) {
	block := imageblock.Borrow()
	defer block.Release()
	raw, _ := dbimage.ReadInto(t.file.Name()+SplitArchiveSuffix, storeio.SplitArchiveLimit, block[:])
	return storeio.SplitArchiveBase(raw, h)
}

func (t *Table) splitArchive() []byte {
	raw, _ := dbimage.ReadInto(t.file.Name()+SplitArchiveSuffix, storeio.SplitArchiveLimit, nil)
	return raw
}

func (t *Table) confirmImageSplit(s *storeio.ImageSplit, generation uint64) {
	if s.Confirm(t.journal, generation) {
		t.saveSplitArchive(s)
	}
}

func (t *Table) saveSplitArchive(s *storeio.ImageSplit) {
	block := imageblock.Borrow()
	defer block.Release()
	if raw := s.AppendSplitArchive(block[:0], t.journal.Header()); len(raw) != 0 {
		// A failed optional cache write can require reseeding, but can never
		// change the outcome of an already committed table operation.
		_ = dbimage.Replace(t.file.Name()+SplitArchiveSuffix, raw)
	}
}

func (t *Table) ReleaseSplitArchive(s *storeio.ImageSplit, base uint64) {
	if t.imageSplit.Load() == s && s.TakeArchive(base) {
		_ = os.Remove(t.file.Name() + SplitArchiveSuffix)
	}
}

package durable

import (
	"errors"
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
	raw, err := t.splitArchive(block[:])
	if !errors.Is(err, dbimage.ErrInvalidFile) {
		return storeio.SplitArchiveBase(raw, h)
	}
	f, n, err := dbimage.OpenRegular(t.file.Name()+SplitArchiveSuffix, storeio.SplitArchiveFileLimit)
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	return storeio.SplitArchiveFileBase(f, n, h)
}

func (t *Table) splitArchive(buf []byte) ([]byte, error) {
	return dbimage.ReadInto(t.file.Name()+SplitArchiveSuffix, storeio.SplitArchiveLimit, buf)
}

// The first result indicates retained history. The second means it is
// already durable at the current journal generation.
func (t *Table) loadSplitArchive(s *storeio.ImageSplit, key [32]byte, base, seq, offset uint64) (bool, bool) {
	raw, err := t.splitArchive(nil)
	if s.RestoreSplitArchive(raw, t.journal.Header(), key, base, seq) {
		return true, true
	}
	if errors.Is(err, dbimage.ErrInvalidFile) {
		f, n, openErr := dbimage.OpenRegular(t.file.Name()+SplitArchiveSuffix, storeio.SplitArchiveFileLimit)
		if openErr == nil {
			defer f.Close()
			if ok, current := s.RestoreArchiveChain(f, nil, n, t.journal, key, base, seq); ok || s.HasArchiveSpill() {
				return ok, current
			}
		}
	}
	if len(raw) > 0 {
		if ok, current := s.RestoreArchiveChain(nil, raw, len(raw), t.journal, key, base, seq); ok {
			return true, current
		}
	}
	return s.PreserveFold(t.journal, base, seq, offset), false
}

func (t *Table) confirmImageSplit(s *storeio.ImageSplit, generation uint64) {
	if s.Confirm(t.journal, generation) && !t.appendSplitArchive(s) {
		// If even replacement fails, never append past the missing window.
		s.RecordArchive(1)
		t.saveSplitArchive(s)
	}
}

func (t *Table) appendSplitArchive(s *storeio.ImageSplit) bool {
	size := s.ArchiveSize()
	if size <= 1 {
		return false
	}
	f, err := dbimage.OpenAppend(t.file.Name()+SplitArchiveSuffix, size)
	if err != nil {
		return false
	}
	block := imageblock.Borrow()
	next, err := s.AppendArchiveWindow(f, t.journal.Header(), block[:])
	block.Release()
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err != nil || closeErr != nil {
		return false
	}
	s.RecordArchive(next)
	return true
}

func (t *Table) saveSplitArchive(s *storeio.ImageSplit) {
	block := imageblock.Borrow()
	defer block.Release()
	if raw := s.AppendSplitArchive(block[:0], t.journal.Header()); len(raw) != 0 {
		// A failed optional cache write can require reseeding, but can never
		// change the outcome of an already committed table operation.
		if dbimage.Replace(t.file.Name()+SplitArchiveSuffix, raw) == nil {
			s.RecordArchive(len(raw))
		}
	} else if s.HasArchiveSpill() {
		var size int64
		err := dbimage.ReplaceStream(t.file.Name()+SplitArchiveSuffix, func(f *os.File) error {
			if err := s.WriteArchiveSpill(f, t.journal.Header(), block[:]); err != nil {
				return err
			}
			var err error
			size, err = f.Seek(0, 1)
			return err
		})
		if err == nil {
			s.RecordArchive(int(size))
		}
	}
}

func (t *Table) ReleaseSplitArchive(s *storeio.ImageSplit, base uint64) {
	if t.imageSplit.Load() == s && s.TakeArchive(base) {
		_ = os.Remove(t.file.Name() + SplitArchiveSuffix)
	}
}

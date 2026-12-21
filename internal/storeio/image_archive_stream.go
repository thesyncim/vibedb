package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"os"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/spill"
)

// HasArchiveSpill is a hint only. WriteArchiveSpill checks ownership again.
func (s *ImageSplit) HasArchiveSpill() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file != nil && !s.closed && s.startup
}

// WriteArchiveSpill serializes the live interval of the scratch ring in
// logical order. The caller publishes the temporary file only on success.
func (s *ImageSplit) WriteArchiveSpill(f *os.File, h RecoveryJournalHeader, buf []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || s.tail <= s.head || s.tail-s.head > MaxImageDelta || len(buf) == 0 || !s.archiveReady(h) {
		return ErrJournalGap
	}
	prefix := s.archivePrefix(buf[:0], h)
	if len(prefix) == 0 || len(prefix) > archiveHeader+splitRetentionBytes {
		return ErrJournalGap
	}
	digest := sha256.New()
	digest.Write(prefix)
	if _, err := f.Write(prefix); err != nil {
		return err
	}
	for at := s.head; at < s.tail; {
		chunk := buf[:min(len(buf), s.tail-at)]
		if err := readImageSpill(s.file, chunk, int64(at)); err != nil {
			return err
		}
		digest.Write(chunk)
		if _, err := f.Write(chunk); err != nil {
			return err
		}
		at += len(chunk)
	}
	_, err := f.Write(digest.Sum(buf[:0]))
	return err
}

// readArchiveSpill checks the entire checksum before exposing any records.
// Hints only need the first descriptor. A restore owns all descriptors and
// an unlinked scratch file, never a payload-sized Go slice.
func readArchiveSpill(f *os.File, size int, dst *spill.Scratch) ([]byte, int, bool) {
	if size <= SplitArchiveLimit || size > SplitArchiveFileLimit {
		return nil, 0, false
	}
	block := imageblock.Borrow()
	defer block.Release()
	var first [archiveHeader + 48]byte
	if _, err := f.ReadAt(first[:], 0); err != nil || string(first[:4]) != "VSP1" {
		return nil, 0, false
	}
	count := binary.LittleEndian.Uint32(first[4:])
	if count == 0 || count > uint32((splitRetentionBytes-imageblock.Size)/48) {
		return nil, 0, false
	}
	start := archiveHeader + int(count)*48
	payload := size - start - sha256.Size
	if payload <= 0 || payload > MaxImageDelta {
		return nil, 0, false
	}
	digest := sha256.New()
	prefix := first[:]
	if dst != nil && len(prefix) < start {
		prefix = make([]byte, start)
		copy(prefix, first[:])
		if _, err := f.ReadAt(prefix[len(first):], int64(len(first))); err != nil {
			return nil, 0, false
		}
	}
	digest.Write(prefix)
	for at := len(prefix); at < size-sha256.Size; {
		chunk := block[:min(len(block), size-sha256.Size-at)]
		if _, err := f.ReadAt(chunk, int64(at)); err != nil {
			return nil, 0, false
		}
		digest.Write(chunk)
		if dst != nil {
			if _, err := dst.WriteAt(chunk, int64(at-start)); err != nil {
				return nil, 0, false
			}
		}
		at += len(chunk)
	}
	var sum [sha256.Size]byte
	if _, err := f.ReadAt(sum[:], int64(size-len(sum))); err != nil || sum != [32]byte(digest.Sum(block[:0])) {
		return nil, 0, false
	}
	return prefix, payload, true
}

func SplitArchiveFileBase(f *os.File, size int, h RecoveryJournalHeader) (uint64, uint64, bool) {
	prefix, _, ok := readArchiveSpill(f, size, nil)
	if !ok {
		return 0, 0, false
	}
	return archiveBase(prefix, h)
}

// RestoreArchiveSpill returns whether a usable chain was loaded and whether
// it already matches the current header (no replacement needed).
func (s *ImageSplit) RestoreArchiveSpill(f *os.File, size int, r *RecoveryJournal, key [32]byte, base, seq uint64) (bool, bool) {
	tmp, err := spill.OpenScratch("")
	if err != nil {
		return false, false
	}
	adopted := false
	defer func() {
		if !adopted {
			tmp.Close()
		}
	}()
	prefix, n, ok := readArchiveSpill(f, size, &tmp)
	if !ok || key == [32]byte{} || [32]byte(prefix[8:40]) != key {
		return false, false
	}
	h := r.Header()
	b, q, current := archiveBase(prefix, h)
	if !current {
		if r.cursor != 0 {
			return false, false
		}
		h, ok = r.PreviousImageWindow()
		if !ok {
			return false, false
		}
		b, q, ok = archiveBase(prefix, h)
		if !ok {
			return false, false
		}
	}
	if b != base || q != seq || h.SectorSize == 0 || !s.restoreWindows(prefix, h, (len(prefix)-archiveHeader)/48, n) {
		return false, false
	}
	s.scratch = tmp
	s.file = &s.scratch
	s.tail = n
	adopted = true
	return current || s.extendArchive(r, h), current
}

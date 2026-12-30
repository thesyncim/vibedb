package storeio

import (
	"crypto/sha256"
	"io"
	"os"
)

// HasArchiveSpill is a hint only. WriteArchiveSpill checks ownership again.
func (s *ImageSplit) HasArchiveSpill() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.startup && (s.file != nil || len(s.windows)*48+len(s.raw) > splitRetentionBytes)
}

// WriteArchiveSpill streams both disk-backed history and in-memory
// history whose expanded VSP1 descriptors exceed the inline archive limit.
func (s *ImageSplit) WriteArchiveSpill(f *os.File, h RecoveryJournalHeader, buf []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(buf) < archiveHeader || len(s.windows) > maxArchiveWindows || !s.archiveReady(h) {
		return ErrJournalGap
	}
	n := len(s.raw)
	if s.file != nil {
		n = s.tail - s.head
	}
	if n < 0 || n > splitSpillBytes {
		return ErrJournalGap
	}
	prefix := s.archiveHeader(buf[:0], h, len(s.windows))
	return writeArchiveRange(s, f, prefix, buf, n, s.windows)
}

func writeArchiveRange[W io.Writer](s *ImageSplit, f W, prefix, buf []byte, n int, windows []splitWindow) error {
	digest := sha256.New()
	digest.Write(prefix)
	if _, err := f.Write(prefix); err != nil {
		return err
	}
	// The prefix has already been consumed. Reuse its buffer for complete
	// descriptors, then for payload reads and the digest.
	for len(windows) > 0 {
		count := min(len(windows), len(buf)/48)
		chunk := appendArchiveWindows(buf[:0], windows[:count])
		digest.Write(chunk)
		if _, err := f.Write(chunk); err != nil {
			return err
		}
		windows = windows[count:]
	}
	if s.file == nil {
		if n > len(s.raw) {
			return ErrJournalGap
		}
		data := s.raw[len(s.raw)-n:]
		digest.Write(data)
		if _, err := f.Write(data); err != nil {
			return err
		}
	} else {
		if n > s.tail-s.head {
			return ErrJournalGap
		}
		for at := s.tail - n; at < s.tail; {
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
	}
	_, err := f.Write(digest.Sum(buf[:0]))
	return err
}

// RecordArchive enables incremental writes only after a successful sync
// or a verified restore. A failed append forces an atomic replacement.
func (s *ImageSplit) RecordArchive(size int) { s.archive.Store(uint32(size)) }
func (s *ImageSplit) ArchiveSize() int       { return int(s.archive.Load()) }

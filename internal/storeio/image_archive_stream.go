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
	return s.file != nil && !s.closed && s.startup
}

// WriteArchiveSpill serializes the live interval of the scratch ring in
// logical order. The caller publishes the temporary file only on success.
func (s *ImageSplit) WriteArchiveSpill(f *os.File, h RecoveryJournalHeader, buf []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || s.tail <= s.head || s.tail-s.head > splitSpillBytes || len(buf) == 0 || !s.archiveReady(h) {
		return ErrJournalGap
	}
	prefix := s.archivePrefix(buf[:0], h, s.windows)
	if len(prefix) == 0 || len(prefix) > archiveHeader+splitRetentionBytes {
		return ErrJournalGap
	}
	return writeArchiveRange(s, f, prefix, buf, s.tail-s.head)
}

func writeArchiveRange[W io.Writer](s *ImageSplit, f W, prefix, buf []byte, n int) error {
	digest := sha256.New()
	digest.Write(prefix)
	if _, err := f.Write(prefix); err != nil {
		return err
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

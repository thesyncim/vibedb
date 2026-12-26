package storeio

import (
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// ErrImageOverflow requests another capture under the same writer gates.
// Invalid records and missing history must never select this path.
var ErrImageOverflow = errors.New("journal group exceeds in-memory frame")

// ImageSpool holds a single oversized cut. Write first and map read-only
// so space exhaustion returns an I/O error instead of faulting a writer.
type ImageSpool struct {
	file    *os.File
	data    []byte
	handle  mmapPlatformHandle
	trackID uint64
}

func NewImageSpool() (*ImageSpool, error) {
	f, err := os.CreateTemp("", "vibedb-image-*")
	if err != nil {
		return nil, err
	}
	if err = os.Remove(f.Name()); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return &ImageSpool{file: f}, nil
}

func (s *ImageSpool) WriteAt(data []byte, off int64) error {
	_, err := s.file.WriteAt(data, off)
	return err
}

func (s *ImageSpool) Map(size int) ([]byte, error) {
	info, err := s.file.Stat()
	if err != nil {
		return nil, err
	}
	if size <= 0 || info.Size() != int64(size) || s.data != nil {
		return nil, ErrJournalGap
	}
	s.data, s.handle, err = mmapFileReadOnly(s.file, size)
	if err != nil {
		return nil, err
	}
	if s.handle.isOSMapped() && cap(s.data) > 0 {
		s.trackID = memlife.RecordAlloc(memlife.TagSpill, uint64(cap(s.data)))
	}
	return s.data, nil
}

func (s *ImageSpool) Close() {
	if s == nil {
		return
	}
	if len(s.data) > 0 {
		if err := munmapRegion(s.data, s.handle); err != nil {
			if s.file != nil {
				_ = s.file.Close()
				s.file = nil
			}
			return
		}
		if s.handle.isOSMapped() && cap(s.data) > 0 {
			memlife.RecordFree(memlife.TagSpill, s.trackID, uint64(cap(s.data)))
		}
		s.data = nil
		s.handle = mmapPlatformHandle{}
		s.trackID = 0
	}
	if s.file != nil {
		_ = s.file.Close()
	}
	*s = ImageSpool{}
}

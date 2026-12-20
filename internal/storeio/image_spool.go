package storeio

import (
	"errors"
	"os"
)

// ErrImageOverflow requests another capture under the same writer gates.
// Invalid records and missing history must never select this path.
var ErrImageOverflow = errors.New("journal group exceeds in-memory frame")

// ImageSpool holds a single oversized cut. Write first and map read-only
// so space exhaustion returns an I/O error instead of faulting a writer.
type ImageSpool struct {
	file   *os.File
	data   []byte
	handle mmapPlatformHandle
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
	return s.data, err
}

func (s *ImageSpool) Close() {
	if s == nil || s.file == nil {
		return
	}
	if len(s.data) > 0 {
		_ = munmapRegion(s.data, s.handle)
	}
	s.file.Close()
	*s = ImageSpool{}
}

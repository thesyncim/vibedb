//go:build !unix

package spill

import "os"

type Scratch struct{ *os.File }

func OpenScratch(dir string) (Scratch, error) {
	f, err := os.CreateTemp(dir, "vibedb-split-*")
	if err != nil {
		return Scratch{}, err
	}
	if err = os.Remove(f.Name()); err != nil {
		f.Close()
		os.Remove(f.Name())
		return Scratch{}, err
	}
	return Scratch{f}, nil
}

func (s *Scratch) Close() error {
	if s.File == nil {
		return nil
	}
	err := s.File.Close()
	s.File = nil
	return err
}

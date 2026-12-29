package main

import (
	"bytes"
	"errors"
	"os"
)

// receiptMu serializes all archive writers in an inventory. A single
// name lets restart discard an interrupted transfer without a directory
// scan, even if the operation is never retried.
const receiptStageName = "split-receipts.tmp"

func discardReceiptStage(root *os.Root) error {
	info, err := root.Lstat(receiptStageName)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errRF3Serving
	}
	if err := root.Remove(receiptStageName); err != nil {
		return err
	}
	return syncRF3TemplateDirectory(root)
}

// Compare against the immutable published file while the normal writer
// checks every incoming record. Create a replacement only on divergence.
type receiptStage struct {
	root          *os.Root
	prior, next   *os.File
	matched, size int64
	temporary     bool
	buf           [32 << 10]byte
}

func (s *receiptStage) open(root *os.Root, name string) error {
	s.root = root
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errRF3Serving
	}
	s.size = info.Size()
	s.prior, err = root.Open(name)
	return err
}

func (s *receiptStage) start() error {
	f, err := s.root.OpenFile(receiptStageName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	s.next = f
	s.temporary = true
	for off := int64(0); off < s.matched; {
		p := s.buf[:min(int64(len(s.buf)), s.matched-off)]
		if _, err := s.prior.ReadAt(p, off); err != nil {
			return err
		}
		if _, err := f.Write(p); err != nil {
			return err
		}
		off += int64(len(p))
	}
	return nil
}

func (s *receiptStage) Write(p []byte) (int, error) {
	n := 0
	for s.next == nil && s.prior != nil && len(p) > 0 {
		buf := s.buf[:min(len(p), len(s.buf))]
		if _, err := s.prior.ReadAt(buf, s.matched); err != nil || !bytes.Equal(buf, p[:len(buf)]) {
			break
		}
		s.matched += int64(len(buf))
		n += len(buf)
		p = p[len(buf):]
	}
	if len(p) == 0 {
		return n, nil
	}
	if s.next == nil {
		if err := s.start(); err != nil {
			return n, err
		}
	}
	written, err := s.next.Write(p)
	return n + written, err
}

func (s *receiptStage) finish() (bool, error) {
	if s.next == nil {
		if s.prior != nil && s.matched == s.size {
			// A prior rename may have succeeded before its directory sync.
			return false, syncRF3TemplateDirectory(s.root)
		}
		// Empty first publication or a strict prefix of the old archive.
		if err := s.start(); err != nil {
			return false, err
		}
	}
	err := errors.Join(s.next.Sync(), s.next.Close())
	s.next = nil
	return true, err
}

func (s *receiptStage) close() error {
	var err error
	if s.prior != nil {
		_ = s.prior.Close()
	}
	if s.next != nil {
		_ = s.next.Close()
	}
	if s.temporary {
		err = s.root.Remove(receiptStageName)
		s.temporary = false
	}
	s.root, s.prior, s.next = nil, nil, nil
	s.size, s.matched = 0, 0
	return err
}

package main

import (
	"archive/tar"
	"encoding/binary"
	"errors"
	"io"
	"os"
)

// Only retry streams negotiate offsets. The sender hashes every byte,
// including skipped prefixes, so a stale or damaged prefix cannot publish.
const voterResumeThreshold = 64 << 10

type voterSeedWriter struct {
	*tar.Writer
	retry *voterSuffix
}

type voterSuffix struct {
	wire    io.Writer
	offsets io.Reader
	skip    int64
}

func (s *voterSuffix) Write(p []byte) (int, error) {
	n := min(int64(len(p)), s.skip)
	s.skip -= n
	if int(n) == len(p) {
		return len(p), nil
	}
	written, err := s.wire.Write(p[n:])
	return int(n) + written, err
}

func (w *voterSeedWriter) WriteHeader(h *tar.Header) error {
	if err := w.Writer.WriteHeader(h); err != nil {
		return err
	}
	if w.retry != nil && h.Size >= voterResumeThreshold {
		var b [8]byte
		if _, err := io.ReadFull(w.retry.offsets, b[:]); err != nil {
			return err
		}
		offset := binary.BigEndian.Uint64(b[:])
		if offset > uint64(h.Size) {
			return errors.New("invalid voter resume offset")
		}
		w.retry.skip = int64(offset)
	}
	return nil
}

// Insert the retained bytes before the network suffix, upstream of both
// the tar decoder and digest. Keep the old directory outside the new seed.
type voterPrefix struct {
	wire     io.Reader
	offsets  io.Writer
	previous *os.Root
	file     *os.File
	left     int64
}

func (p *voterPrefix) Read(b []byte) (int, error) {
	if p.left == 0 {
		return p.wire.Read(b)
	}
	n, err := p.file.Read(b[:min(int64(len(b)), p.left)])
	p.left -= int64(n)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (p *voterPrefix) offer(name string, size int64) error {
	info, err := p.previous.Lstat(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil && info.Mode().IsRegular() && info.Size() > 0 && info.Size() <= size {
		f, e := p.previous.Open(name)
		if e != nil {
			return e
		}
		p.file = f
		p.left = info.Size()
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(p.left))
	_, err = p.offsets.Write(b[:])
	return err
}

func (p *voterPrefix) finish(name string, ok bool) error {
	if p.file == nil {
		return nil
	}
	err := p.file.Close()
	p.file = nil
	if err == nil && ok {
		return p.previous.Remove(name)
	}
	return err
}

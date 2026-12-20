package main

import (
	"archive/tar"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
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
	copyOnly bool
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

func (p *voterPrefix) offer(name, path string, size int64) error {
	info, err := p.previous.Lstat(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil && info.Mode().IsRegular() && info.Size() > 0 && info.Size() <= size {
		if _, e := os.Lstat(path); !errors.Is(e, os.ErrNotExist) {
			return errors.New("duplicate voter member")
		}
		p.copyOnly = !privateVoterFile(info)
		flags := os.O_RDWR
		if p.copyOnly {
			flags = os.O_RDONLY
		}
		f, e := p.previous.OpenFile(name, flags, 0)
		if e != nil {
			return e
		}
		actual, e := f.Stat()
		if e != nil || !os.SameFile(info, actual) || actual.Size() != info.Size() || (!p.copyOnly && !privateVoterFile(actual)) {
			f.Close()
			return errors.New("voter prefix changed")
		}
		if !p.copyOnly {
			e = os.Rename(filepath.Join(p.previous.Name(), name), path)
		}
		if e != nil {
			f.Close()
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

// Replaying the prefix through tar advances the same descriptor to
// the append position. Only suffix bytes are written to the filesystem.
func (p *voterPrefix) resume(tr *tar.Reader, name, path string, size int64, buf []byte) (bool, error) {
	err := p.offer(name, path, size)
	if p.file == nil {
		return false, err
	}
	f := p.file
	// Shared files and platforms without link counts must be copied.
	if p.copyOnly {
		if err == nil {
			err = extractVoterFile(path, tr, buf)
		}
		p.file = nil
		err = errors.Join(err, f.Close())
		if err == nil {
			err = p.previous.Remove(name)
		}
		return true, err
	}
	for err == nil && p.left > 0 {
		_, err = io.ReadFull(tr, buf[:min(int64(len(buf)), p.left)])
	}
	if err == nil {
		_, err = io.CopyBuffer(struct{ io.Writer }{f}, tr, buf)
	}
	if err == nil {
		err = f.Sync()
	}
	p.file = nil
	return true, errors.Join(err, f.Close())
}

// A second interruption can leave files in both scratch trees. Under the
// workspace lock, reconcile them before constructing a fresh publish tree.
// No symlink or special file may participate in a path-based rename.
func rotateVoterStage(stage, previous string) error {
	check := func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && !d.Type().IsRegular() {
			return errors.New("invalid voter scratch entry")
		}
		return nil
	}
	exists := func(dir string) (bool, error) {
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() {
			return false, errors.New("invalid voter stage")
		}
		return true, nil
	}
	old, err := exists(previous)
	if err != nil {
		return err
	}
	current, err := exists(stage)
	if err != nil {
		return err
	}
	if !old {
		if !current {
			return nil
		}
		if err = os.Rename(stage, previous); err != nil {
			return err
		}
		return filepath.WalkDir(previous, check)
	}
	if err = filepath.WalkDir(previous, check); err != nil || !current {
		return err
	}
	err = filepath.WalkDir(stage, func(path string, d os.DirEntry, e error) error {
		if e = check(path, d, e); e != nil {
			return e
		}
		if d.IsDir() {
			return nil
		}
		rel, e := filepath.Rel(stage, path)
		if e != nil {
			return e
		}
		dst := filepath.Join(previous, rel)
		info, e := d.Info()
		if e != nil {
			return e
		}
		if prior, e := os.Lstat(dst); e == nil {
			if prior.Size() >= info.Size() {
				return nil
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		if e = os.MkdirAll(filepath.Dir(dst), 0700); e != nil {
			return e
		}
		return os.Rename(path, dst)
	})
	if err != nil {
		return err
	}
	return os.RemoveAll(stage)
}

//go:build !norepl

package main

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"io"

	"github.com/thesyncim/vibedb/internal/scratchlease"
)

type voterSeedWriter struct {
	out       io.Writer
	extended  *tar.Writer
	header    [512]byte
	remaining int64
	pad       int
	offset    [8]byte
	retry     *voterSuffix
}

// A seed uses only private files and directories, with zero timestamps,
// owner IDs and device numbers. Emit their canonical USTAR blocks directly.
// At the first extended entry hand the rest of the stream, including its
// trailer blocks, to archive/tar. Switching only at a block boundary keeps
// resume offsets and the authenticated byte stream identical.
func (w *voterSeedWriter) member(name string, size int64, dir bool) error {
	if w.extended == nil {
		if err := w.flush(); err != nil {
			return err
		}
		if !w.encode(name, size, dir) {
			w.extended = tar.NewWriter(w.out)
		}
	}
	if w.extended != nil {
		h := tar.Header{Name: name, Mode: 0600, Size: size}
		if dir {
			h.Typeflag = tar.TypeDir
			h.Mode = 0700
		}
		if err := w.extended.WriteHeader(&h); err != nil {
			return err
		}
	} else {
		if _, err := w.out.Write(w.header[:]); err != nil {
			return err
		}
		w.remaining = size
		w.pad = int(-size & 511)
	}
	if w.retry != nil && size >= voterResumeThreshold {
		b := w.offset[:]
		if _, err := io.ReadFull(w.retry.offsets, b); err != nil {
			return err
		}
		offset := binary.BigEndian.Uint64(b)
		if offset > uint64(size) {
			return errors.New("invalid voter resume offset")
		}
		w.retry.skip = int64(offset)
	}
	return nil
}

func (w *voterSeedWriter) encode(name string, size int64, dir bool) bool {
	if len(name) == 0 || len(name) > 100 || name[len(name)-1] == '/' || size < 0 || size >= 1<<33 || dir && size != 0 {
		return false
	}
	for i := range len(name) {
		if name[i] == 0 || name[i] >= 128 {
			return false
		}
	}
	b := w.header[:]
	clear(b)
	copy(b, name)
	mode := int64(0600)
	b[156] = tar.TypeReg
	if dir {
		mode = 0700
		b[156] = tar.TypeDir
	}
	// Each octal field ends in a NUL. The checksum uses six digits,
	// then a NUL and a space, and counts all eight bytes as spaces.
	voterOctal(b[100:107], mode)
	voterOctal(b[108:115], 0) // uid
	voterOctal(b[116:123], 0) // gid
	voterOctal(b[124:135], size)
	voterOctal(b[136:147], 0) // mtime
	copy(b[148:156], "        ")
	copy(b[257:263], "ustar")
	copy(b[263:265], "00")
	voterOctal(b[329:336], 0) // device major
	voterOctal(b[337:344], 0) // device minor
	var sum int64
	for _, c := range b {
		sum += int64(c)
	}
	voterOctal(b[148:154], sum)
	b[154] = 0
	return true
}

func voterOctal(dst []byte, n int64) {
	for i := len(dst) - 1; i >= 0; i-- {
		dst[i] = '0' + byte(n&7)
		n >>= 3
	}
}

var voterZeros [1024]byte

func (w *voterSeedWriter) flush() error {
	if w.remaining != 0 {
		return io.ErrUnexpectedEOF
	}
	if w.pad == 0 {
		return nil
	}
	_, err := w.out.Write(voterZeros[:w.pad])
	w.pad = 0
	return err
}

func (w *voterSeedWriter) Write(p []byte) (int, error) {
	if w.extended != nil {
		return w.extended.Write(p)
	}
	if int64(len(p)) > w.remaining {
		return 0, tar.ErrWriteTooLong
	}
	n, err := w.out.Write(p)
	w.remaining -= int64(n)
	return n, err
}

func (w *voterSeedWriter) Close() error {
	if w.extended != nil {
		return w.extended.Close()
	}
	if err := w.flush(); err != nil {
		return err
	}
	_, err := w.out.Write(voterZeros[:])
	return err
}

// Keep the hash behind the suffix filter so it covers the complete seed,
// including bytes the receiver supplied from a previous attempt.
type voterSeedSession struct {
	stream  voterSeedWriter
	suffix  voterSuffix
	digest  hash.Hash
	trailer [sha256.Size]byte
}

var voterSeedSessions scratchlease.Pool[voterSeedSession]

func borrowVoterSeed(w io.Writer, offsets io.Reader) *voterSeedSession {
	s := voterSeedSessions.Get()
	if s == nil {
		s = &voterSeedSession{digest: sha256.New()}
		s.stream.out = io.MultiWriter(&s.suffix, s.digest)
	}
	s.suffix = voterSuffix{wire: w, offsets: offsets}
	if offsets != nil {
		s.stream.retry = &s.suffix
	}
	return s
}

func (s *voterSeedSession) release() {
	// Detach the connection, offset reader, any extended tar state and
	// partial member length even when a transfer failed midway.
	s.suffix = voterSuffix{}
	s.stream = voterSeedWriter{out: s.stream.out}
	s.digest.Reset()
	voterSeedSessions.Put(s)
}

func (s *voterSeedSession) finish() error {
	if err := s.stream.Close(); err != nil {
		return err
	}
	n, err := s.suffix.wire.Write(s.digest.Sum(s.trailer[:0]))
	if err == nil && n != len(s.trailer) {
		return io.ErrShortWrite
	}
	return err
}

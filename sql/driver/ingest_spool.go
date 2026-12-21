package driver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/thesyncim/vibedb/internal/spill"
)

// ingestSpool is a first-in first-out queue of records in bounded memory. A
// streamed statement queues its AFTER ROW events and its RETURNING rows here
// and replays them once its source is drained. Records collect in one buffer
// that is appended to an unlinked scratch file whenever it passes
// ingestSpoolBuffer; replay reads the file back sequentially.
type ingestSpool struct {
	buf  []byte
	file spill.Scratch
	open bool
	end  int64
	n    int64
	// spillLimit bounds the scratch file in bytes; zero or less is
	// unlimited.
	spillLimit int64

	reading bool
	roff    int64
	lo, hi  int
	err     error
}

const ingestSpoolBuffer = 1 << 20

// ingestSpoolLimit is ingestSpoolBuffer; tests lower it to force the file.
var ingestSpoolLimit = ingestSpoolBuffer

func (s *ingestSpool) reset(spillLimit int64) {
	s.close()
	s.buf = s.buf[:0]
	s.end, s.n, s.spillLimit = 0, 0, spillLimit
	s.reading, s.roff, s.lo, s.hi, s.err = false, 0, 0, 0, nil
}

func (s *ingestSpool) close() {
	if s.open {
		_ = s.file.Close()
		s.open = false
	}
	if cap(s.buf) > 2*ingestSpoolBuffer {
		s.buf = nil
	}
}

func (s *ingestSpool) len() int64 { return s.n }

func (s *ingestSpool) fail(err error) error {
	if s.err == nil {
		s.err = err
	}
	return s.err
}

// add queues one record made of the concatenation of parts.
func (s *ingestSpool) add(parts ...[]byte) error {
	if s.err != nil {
		return s.err
	}
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	if uint64(n) > 1<<32-1 {
		return s.fail(errors.New("vibedb: spooled record is too large"))
	}
	if len(s.buf)+4+n > ingestSpoolLimit && len(s.buf) > 0 {
		if err := s.flush(); err != nil {
			return err
		}
	}
	s.buf = binary.LittleEndian.AppendUint32(s.buf, uint32(n))
	for _, p := range parts {
		s.buf = append(s.buf, p...)
	}
	s.n++
	return nil
}

func (s *ingestSpool) flush() error {
	if len(s.buf) == 0 {
		return nil
	}
	if !s.open {
		f, err := spill.OpenScratch("")
		if err != nil {
			return s.fail(fmt.Errorf("vibedb: open statement spool: %w", err))
		}
		s.file, s.open = f, true
	}
	if s.spillLimit > 0 && s.end+int64(len(s.buf)) > s.spillLimit {
		return s.fail(fmt.Errorf("%w: statement spool would exceed the %d-byte temp file limit",
			ErrTransactionTooLarge, s.spillLimit))
	}
	if _, err := s.file.WriteAt(s.buf, s.end); err != nil {
		return s.fail(fmt.Errorf("vibedb: write statement spool: %w", err))
	}
	s.end += int64(len(s.buf))
	s.buf = s.buf[:0]
	return nil
}

// rewind ends queuing and starts replay from the first record.
func (s *ingestSpool) rewind() error {
	if s.err != nil {
		return s.err
	}
	if s.open {
		if err := s.flush(); err != nil {
			return err
		}
	}
	s.reading, s.roff = true, 0
	s.lo, s.hi = 0, 0
	if !s.open {
		s.hi = len(s.buf)
	}
	return nil
}

// next returns the next record. It is valid until the next call.
func (s *ingestSpool) next() ([]byte, bool, error) {
	if s.err != nil {
		return nil, false, s.err
	}
	if !s.reading {
		return nil, false, errors.New("vibedb: internal statement spool read before rewind")
	}
	if s.hi-s.lo < 4 {
		if !s.open || s.roff >= s.end && s.lo == s.hi {
			return nil, false, nil
		}
		if err := s.fill(4); err != nil {
			return nil, false, err
		}
	}
	n := int(binary.LittleEndian.Uint32(s.buf[s.lo:]))
	if s.hi-s.lo < 4+n {
		if !s.open {
			return nil, false, s.fail(errors.New("vibedb: statement spool is truncated"))
		}
		if err := s.fill(4 + n); err != nil {
			return nil, false, err
		}
	}
	rec := s.buf[s.lo+4 : s.lo+4+n]
	s.lo += 4 + n
	return rec, true, nil
}

func (s *ingestSpool) fill(need int) error {
	if s.lo > 0 {
		copy(s.buf, s.buf[s.lo:s.hi])
		s.hi -= s.lo
		s.lo = 0
	}
	want := max(need, ingestSpoolBuffer)
	if cap(s.buf) < want {
		grown := make([]byte, want)
		copy(grown, s.buf[:s.hi])
		s.buf = grown
	}
	s.buf = s.buf[:cap(s.buf)]
	for s.hi < need && s.roff < s.end {
		n := min(int64(len(s.buf)-s.hi), s.end-s.roff)
		m, err := s.file.ReadAt(s.buf[s.hi:s.hi+int(n)], s.roff)
		s.hi += m
		s.roff += int64(m)
		if err != nil && !(err == io.EOF && m == int(n)) {
			return s.fail(fmt.Errorf("vibedb: read statement spool: %w", err))
		}
	}
	if s.hi < need {
		return s.fail(errors.New("vibedb: statement spool is truncated"))
	}
	return nil
}

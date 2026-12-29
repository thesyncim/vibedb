package pgwirecluster

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/pgwire"
)

// ColwireBatchStream delivers decoded colwire batches directly to
// ColwireSource without materializing query.Cell slices. The returned decoder
// remains valid until the next call or Close.
type ColwireBatchStream interface {
	NextColwireBatch() (dec *colwire.Decoder, ok bool, err error)
	Close() error
}

// ColwireSource implements pgwire.DirectBatchSource for single decoded colwire
// batches and forward-only colwire batch streams. Embed or reuse one instance
// per session for zero warm heap allocations.
type ColwireSource struct {
	writer  ColwireDataRowWriter
	batch   *colwire.Decoder
	stream  ColwireBatchStream
	release func() error
	pos     int
	done    bool
}

// ResetBatch configures s to encode one decoded colwire batch directly into
// PostgreSQL v3 DataRow frames.
func (s *ColwireSource) ResetBatch(dec *colwire.Decoder, release func() error) error {
	if dec == nil {
		return errors.New("pgwirecluster: nil colwire batch")
	}
	s.batch = dec
	s.stream = nil
	s.release = release
	s.pos = 0
	s.done = false
	return nil
}

// ResetStream configures s to encode a forward-only stream of decoded colwire
// batches directly into PostgreSQL v3 DataRow frames.
func (s *ColwireSource) ResetStream(stream ColwireBatchStream) error {
	if stream == nil {
		return errors.New("pgwirecluster: nil colwire stream")
	}
	s.batch = nil
	s.stream = stream
	s.release = nil
	s.pos = 0
	s.done = false
	return nil
}

func (s *ColwireSource) NextBatch(limit int, cols []pgwire.DirectColumn, formats []int16) (pgwire.DirectBatchWriter, int, int, bool, error) {
	for {
		if s.batch == nil || s.pos >= s.batch.Rows() {
			if s.stream == nil || s.done {
				return nil, 0, 0, true, nil
			}
			dec, ok, err := s.stream.NextColwireBatch()
			if err != nil {
				return nil, 0, 0, false, err
			}
			if !ok || dec == nil {
				s.done = true
				return nil, 0, 0, true, nil
			}
			s.batch = dec
			s.pos = 0
			s.writer.Release()
		}
		if s.batch.Rows() == 0 {
			s.pos = 0
			if s.stream == nil {
				return nil, 0, 0, true, nil
			}
			s.batch = nil
			continue
		}
		if s.writer.dec != s.batch {
			if err := s.writer.beginBatch(s.batch, cols, formats); err != nil {
				return nil, 0, 0, false, err
			}
			if s.pos > 0 {
				var scratch [256]byte
				if err := s.writer.skipTo(s.pos, scratch[:0]); err != nil {
					return nil, 0, 0, false, err
				}
			}
		}
		from := s.pos
		avail := min(limit, s.batch.Rows()-s.pos)
		s.pos += avail
		last := s.pos >= s.batch.Rows() && s.stream == nil
		return &s.writer, from, avail, last, nil
	}
}

func (s *ColwireSource) Close() error {
	s.writer.Release()
	s.batch = nil
	s.pos = 0
	s.done = false
	if s.stream != nil {
		st := s.stream
		s.stream = nil
		return st.Close()
	}
	release := s.release
	s.release = nil
	if release != nil {
		return release()
	}
	return nil
}

// CWPTSource implements pgwire.DirectBatchSource for one or more consecutive
// CWPT passthrough or adaptive CSBA frames. Embed or reuse one instance per
// session for zero warm heap allocations.
type CWPTSource struct {
	writer    ColwireDataRowWriter
	dec       colwire.PassthroughDecoder
	rest      []byte
	curCSBA   []byte
	loaded    bool
	planned   bool
	pos       int
	csbaFrame bool
	csbaRows  int
	release   func() error
}

// Reset configures s to decode and emit consecutive CWPT or CSBA frames from
// data directly into PostgreSQL v3 DataRow messages.
func (s *CWPTSource) Reset(data []byte, release func() error) error {
	if len(data) == 0 || (!colwire.IsPassthrough(data) && !IsCSBA(data)) {
		return errors.New("pgwirecluster: invalid CWPT stream")
	}
	s.rest = data
	s.curCSBA = nil
	s.loaded = false
	s.planned = false
	s.pos = 0
	s.csbaFrame = false
	s.csbaRows = 0
	s.release = release
	return nil
}

func (s *CWPTSource) NextBatch(limit int, cols []pgwire.DirectColumn, formats []int16) (pgwire.DirectBatchWriter, int, int, bool, error) {
	for {
		curRows := s.dec.Rows()
		if s.csbaFrame {
			curRows = s.csbaRows
		}
		if !s.loaded || s.pos >= curRows {
			if len(s.rest) == 0 {
				return nil, 0, 0, true, nil
			}
			if IsCSBA(s.rest) {
				frame := s.rest
				rest, n, err := s.writer.cwpt.beginCSBA(frame, cols, formats)
				if err != nil {
					return nil, 0, 0, false, err
				}
				s.writer.fallback = false
				s.writer.cwptActive = true
				s.curCSBA = frame
				s.rest = rest
				s.loaded = true
				s.planned = true
				s.csbaFrame = true
				s.csbaRows = n
				s.pos = 0
				curRows = n
			} else {
				rest, err := s.dec.Decode(s.rest)
				if err != nil {
					return nil, 0, 0, false, err
				}
				s.curCSBA = nil
				s.rest = rest
				s.loaded = true
				s.planned = false
				s.csbaFrame = false
				s.csbaRows = 0
				s.pos = 0
				curRows = s.dec.Rows()
			}
		}
		if curRows == 0 {
			s.loaded = false
			continue
		}
		// Re-plan after portal suspension released writer state between Execute calls.
		if !s.planned || !s.writer.cwptActive {
			if s.csbaFrame {
				if _, _, err := s.writer.cwpt.beginCSBA(s.curCSBA, cols, formats); err != nil {
					return nil, 0, 0, false, err
				}
				s.writer.fallback = false
				s.writer.cwptActive = true
			} else {
				if err := s.writer.beginCWPTBatch(&s.dec, cols, formats); err != nil {
					return nil, 0, 0, false, err
				}
			}
			s.planned = true
		}
		from := s.pos
		avail := min(limit, curRows-s.pos)
		s.pos += avail
		last := s.pos >= curRows && len(s.rest) == 0
		return &s.writer, from, avail, last, nil
	}
}

func (s *CWPTSource) Close() error {
	s.writer.Release()
	s.rest = nil
	s.curCSBA = nil
	s.loaded = false
	s.planned = false
	s.pos = 0
	s.csbaFrame = false
	s.csbaRows = 0
	s.dec.Release()
	release := s.release
	s.release = nil
	if release != nil {
		return release()
	}
	return nil
}

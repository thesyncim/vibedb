package driver

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/spill"
)

// ingestSorter sorts variable-length records by key in bounded memory.
//
// Records accumulate in one arena. When the arena passes runBytes its
// records are sorted and written to an unlinked scratch file as one run, and
// the arena is reused. Reading merges the runs in one k-way pass with a
// buffered reader per run, or, when nothing spilled, walks the sorted arena
// directly. Memory is the arena plus one read buffer per run.
//
// A record is u32 key length | u32 payload length | key | payload. Records
// with equal keys come out adjacent, in no particular order.
type ingestSorter struct {
	arena    []byte
	offs     []uint32
	runBytes int
	// spillLimit bounds the scratch file in bytes; zero or less is
	// unlimited.
	spillLimit int64

	file  spill.Scratch
	open  bool
	end   int64
	runs  []ingestSortRun
	wbuf  []byte
	err   error
	merge ingestSortMerge
	pos   int
}

type ingestSortRun struct{ off, len int64 }

const (
	ingestSortHeader = 8
	// ingestSortRunBytes is the default arena size before a run spills.
	ingestSortRunBytes = 16 << 20
	// ingestSortReadBytes is the read buffer of one run during the merge.
	ingestSortReadBytes = 64 << 10
)

// ingestSortRunLimit is ingestSortRunBytes; tests lower it to force runs.
var ingestSortRunLimit = ingestSortRunBytes

// reset prepares the sorter for a new set of records, keeping its buffers.
func (s *ingestSorter) reset(spillLimit int64) {
	s.close()
	s.arena = s.arena[:0]
	s.offs = s.offs[:0]
	s.runBytes = ingestSortRunLimit
	s.spillLimit = spillLimit
	s.end = 0
	s.runs = s.runs[:0]
	s.err = nil
	s.pos = 0
}

// close releases the scratch file and drops oversized buffers.
func (s *ingestSorter) close() {
	if s.open {
		_ = s.file.Close()
		s.open = false
	}
	s.merge.release()
	if cap(s.arena) > 2*ingestSortRunBytes {
		s.arena = nil
	}
	if cap(s.offs) > ingestSortRunBytes/16 {
		s.offs = nil
	}
}

// len reports whether any record was added.
func (s *ingestSorter) empty() bool { return len(s.offs) == 0 && len(s.runs) == 0 }

// add appends one record. key and payload are copied.
func (s *ingestSorter) add(key, payload []byte) error {
	if s.err != nil {
		return s.err
	}
	n := ingestSortHeader + len(key) + len(payload)
	if len(s.arena)+n > s.runBytes && len(s.offs) > 0 {
		if err := s.spillRun(); err != nil {
			return err
		}
	}
	if uint64(len(s.arena))+uint64(n) > math.MaxUint32 {
		return s.fail(errors.New("vibedb: ingest sort record is too large"))
	}
	s.offs = append(s.offs, uint32(len(s.arena)))
	s.arena = binary.LittleEndian.AppendUint32(s.arena, uint32(len(key)))
	s.arena = binary.LittleEndian.AppendUint32(s.arena, uint32(len(payload)))
	s.arena = append(s.arena, key...)
	s.arena = append(s.arena, payload...)
	return nil
}

func (s *ingestSorter) fail(err error) error {
	if s.err == nil {
		s.err = err
	}
	return s.err
}

func ingestSortRecord(arena []byte, off uint32) (key, payload []byte) {
	kl := binary.LittleEndian.Uint32(arena[off:])
	pl := binary.LittleEndian.Uint32(arena[off+4:])
	k := off + ingestSortHeader
	return arena[k : k+kl], arena[k+kl : k+kl+pl]
}

func (s *ingestSorter) sortArena() {
	arena := s.arena
	slices.SortFunc(s.offs, func(a, b uint32) int {
		ka, _ := ingestSortRecord(arena, a)
		kb, _ := ingestSortRecord(arena, b)
		return bytes.Compare(ka, kb)
	})
}

// spillRun sorts the arena and writes it to the scratch file as a run.
func (s *ingestSorter) spillRun() error {
	if !s.open {
		f, err := spill.OpenScratch("")
		if err != nil {
			return s.fail(fmt.Errorf("vibedb: open ingest sort scratch: %w", err))
		}
		s.file, s.open = f, true
	}
	s.sortArena()
	start := s.end
	w := s.wbuf[:0]
	for _, off := range s.offs {
		key, payload := ingestSortRecord(s.arena, off)
		n := ingestSortHeader + len(key) + len(payload)
		if len(w)+n > ingestSortReadBytes*4 && len(w) > 0 {
			if err := s.write(w); err != nil {
				return err
			}
			w = w[:0]
		}
		w = append(w, s.arena[off:int(off)+n]...)
	}
	if len(w) > 0 {
		if err := s.write(w); err != nil {
			return err
		}
	}
	s.wbuf = w[:0]
	s.runs = append(s.runs, ingestSortRun{off: start, len: s.end - start})
	s.arena = s.arena[:0]
	s.offs = s.offs[:0]
	return nil
}

func (s *ingestSorter) write(b []byte) error {
	if s.spillLimit > 0 && s.end+int64(len(b)) > s.spillLimit {
		return s.fail(fmt.Errorf("%w: statement sort would exceed the %d-byte temp file limit",
			ErrTransactionTooLarge, s.spillLimit))
	}
	if _, err := s.file.WriteAt(b, s.end); err != nil {
		return s.fail(fmt.Errorf("vibedb: write ingest sort run: %w", err))
	}
	s.end += int64(len(b))
	return nil
}

// finish sorts what remains and prepares next.
func (s *ingestSorter) finish() error {
	if s.err != nil {
		return s.err
	}
	s.pos = 0
	if len(s.runs) == 0 {
		s.sortArena()
		return nil
	}
	if len(s.offs) > 0 {
		if err := s.spillRun(); err != nil {
			return err
		}
	}
	return s.merge.start(s)
}

// next returns the next record in key order. The slices are valid until
// the next call.
func (s *ingestSorter) next() (key, payload []byte, ok bool, err error) {
	if s.err != nil {
		return nil, nil, false, s.err
	}
	if len(s.runs) == 0 {
		if s.pos >= len(s.offs) {
			return nil, nil, false, nil
		}
		key, payload = ingestSortRecord(s.arena, s.offs[s.pos])
		s.pos++
		return key, payload, true, nil
	}
	key, payload, ok, err = s.merge.next()
	if err != nil {
		s.fail(err)
	}
	return key, payload, ok, err
}

// ingestSortReader reads one run.
type ingestSortReader struct {
	file      *spill.Scratch
	off, end  int64
	buf       []byte
	lo, hi    int
	key, pay  []byte
	exhausted bool
}

func (r *ingestSortReader) fill(need int) error {
	if r.lo > 0 {
		copy(r.buf, r.buf[r.lo:r.hi])
		r.hi -= r.lo
		r.lo = 0
	}
	if need > len(r.buf) {
		grown := make([]byte, max(need, 2*len(r.buf)))
		copy(grown, r.buf[:r.hi])
		r.buf = grown
	}
	for r.hi < need && r.off < r.end {
		n := min(int64(len(r.buf)-r.hi), r.end-r.off)
		m, err := r.file.ReadAt(r.buf[r.hi:r.hi+int(n)], r.off)
		r.hi += m
		r.off += int64(m)
		if err != nil && !(err == io.EOF && m == int(n)) {
			return fmt.Errorf("vibedb: read ingest sort run: %w", err)
		}
	}
	if r.hi < need {
		return errors.New("vibedb: ingest sort run is truncated")
	}
	return nil
}

// advance loads the run's next record into key and pay.
func (r *ingestSortReader) advance() error {
	if r.hi-r.lo < ingestSortHeader {
		if r.lo == r.hi && r.off >= r.end {
			r.exhausted = true
			return nil
		}
		if err := r.fill(ingestSortHeader); err != nil {
			return err
		}
	}
	kl := int(binary.LittleEndian.Uint32(r.buf[r.lo:]))
	pl := int(binary.LittleEndian.Uint32(r.buf[r.lo+4:]))
	n := ingestSortHeader + kl + pl
	if r.hi-r.lo < n {
		if err := r.fill(n); err != nil {
			return err
		}
	}
	k := r.lo + ingestSortHeader
	r.key = r.buf[k : k+kl]
	r.pay = r.buf[k+kl : k+kl+pl]
	r.lo += n
	return nil
}

type ingestSortMerge struct {
	readers []ingestSortReader
	heap    ingestSortHeap
	last    *ingestSortReader
}

type ingestSortHeap []*ingestSortReader

func (h ingestSortHeap) Len() int           { return len(h) }
func (h ingestSortHeap) Less(i, j int) bool { return bytes.Compare(h[i].key, h[j].key) < 0 }
func (h ingestSortHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *ingestSortHeap) Push(x any)        { *h = append(*h, x.(*ingestSortReader)) }
func (h *ingestSortHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func (m *ingestSortMerge) start(s *ingestSorter) error {
	if cap(m.readers) < len(s.runs) {
		m.readers = make([]ingestSortReader, len(s.runs))
	}
	m.readers = m.readers[:len(s.runs)]
	m.heap = m.heap[:0]
	m.last = nil
	for i, run := range s.runs {
		r := &m.readers[i]
		buf := r.buf
		if len(buf) < ingestSortReadBytes {
			buf = make([]byte, ingestSortReadBytes)
		}
		*r = ingestSortReader{file: &s.file, off: run.off, end: run.off + run.len, buf: buf}
		if err := r.advance(); err != nil {
			return err
		}
		if !r.exhausted {
			m.heap = append(m.heap, r)
		}
	}
	heap.Init(&m.heap)
	return nil
}

func (m *ingestSortMerge) next() ([]byte, []byte, bool, error) {
	if m.last != nil {
		// The previous record's slices are released only now.
		if err := m.last.advance(); err != nil {
			return nil, nil, false, err
		}
		if m.last.exhausted {
			heap.Pop(&m.heap)
		} else {
			heap.Fix(&m.heap, 0)
		}
		m.last = nil
	}
	if len(m.heap) == 0 {
		return nil, nil, false, nil
	}
	r := m.heap[0]
	m.last = r
	return r.key, r.pay, true, nil
}

func (m *ingestSortMerge) release() {
	for i := range m.readers {
		m.readers[i] = ingestSortReader{buf: m.readers[i].buf}
	}
	if len(m.readers) > 16 {
		m.readers = nil
	}
	m.heap = m.heap[:0]
	m.last = nil
}

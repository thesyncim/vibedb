package gateway

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/spill"
)

// spanRowSortRunBytes is the heap one range-check build holds for rows: past
// it, sorted runs move to a scratch file and are merged back in one pass.
// Validation memory therefore stays flat however many rows the spans hold.
var spanRowSortRunBytes = 4 << 20

// spanRowHeaderBytes is a sorted row's header: span ordinal u32, order
// length u16, value length u64, value digest; the order bytes follow.
const spanRowHeaderBytes = 4 + 2 + 8 + 32

// spanRowRecord is one row inside a read span, keyed by (span, order).
type spanRowRecord struct {
	span   uint32
	order  []byte
	length uint64
	hash   [32]byte
}

func appendSpanRowRecord(dst []byte, r spanRowRecord) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, r.span)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(r.order)))
	dst = binary.LittleEndian.AppendUint64(dst, r.length)
	dst = append(dst, r.hash[:]...)
	return append(dst, r.order...)
}

// openSpanRowRecord decodes the record at the head of src and returns its
// size. The order aliases src.
func openSpanRowRecord(src []byte) (spanRowRecord, int) {
	n := int(binary.LittleEndian.Uint16(src[4:6]))
	r := spanRowRecord{
		span:   binary.LittleEndian.Uint32(src[0:4]),
		length: binary.LittleEndian.Uint64(src[6:14]),
		order:  src[spanRowHeaderBytes : spanRowHeaderBytes+n : spanRowHeaderBytes+n],
	}
	copy(r.hash[:], src[14:spanRowHeaderBytes])
	return r, spanRowHeaderBytes + n
}

func compareSpanRows(a, b spanRowRecord) int {
	switch {
	case a.span < b.span:
		return -1
	case a.span > b.span:
		return 1
	}
	return bytes.Compare(a.order, b.order)
}

// spanRowSorter orders span rows by (span, order) in bounded heap: rows
// collect in one run buffer; a full run is sorted and appended to a scratch
// file, and the runs merge in one streaming pass. A build that fits one run
// never touches disk.
type spanRowSorter struct {
	dir  string
	buf  []byte
	offs []uint32
	// run is the reused buffer a sorted run is laid out in before it is
	// appended, so a build holds at most two run buffers of heap.
	run  []byte
	file *spill.File
	log  *spill.Log
	runs []spill.Ref
}

func (s *spanRowSorter) add(r spanRowRecord) error {
	if len(s.buf) != 0 && len(s.buf)+spanRowHeaderBytes+len(r.order) > spanRowSortRunBytes {
		if err := s.spillRun(); err != nil {
			return err
		}
	}
	s.offs = append(s.offs, uint32(len(s.buf)))
	s.buf = appendSpanRowRecord(s.buf, r)
	return nil
}

func (s *spanRowSorter) sortRun() {
	buf := s.buf
	slices.SortFunc(s.offs, func(a, b uint32) int {
		ra, _ := openSpanRowRecord(buf[a:])
		rb, _ := openSpanRowRecord(buf[b:])
		return compareSpanRows(ra, rb)
	})
}

func (s *spanRowSorter) spillRun() error {
	if s.file == nil {
		file, err := spill.Create(s.dir)
		if err != nil {
			return err
		}
		s.file, s.log = file, spill.NewLog(file)
	}
	s.sortRun()
	run := s.run[:0]
	for _, off := range s.offs {
		_, n := openSpanRowRecord(s.buf[off:])
		run = append(run, s.buf[off:int(off)+n]...)
	}
	s.run = run
	ref, err := s.log.Append(run)
	if err != nil {
		return err
	}
	s.runs = append(s.runs, ref)
	s.buf, s.offs = s.buf[:0], s.offs[:0]
	return nil
}

// forEach visits every row in (span, order) order. The order is valid during
// fn only.
func (s *spanRowSorter) forEach(fn func(spanRowRecord) error) error {
	if len(s.runs) == 0 {
		s.sortRun()
		for _, off := range s.offs {
			r, _ := openSpanRowRecord(s.buf[off:])
			if err := fn(r); err != nil {
				return err
			}
		}
		return nil
	}
	if len(s.offs) != 0 {
		if err := s.spillRun(); err != nil {
			return err
		}
	}
	// k-way merge over the runs with a binary min-heap of cursors.
	type cursor struct {
		src []byte
		cur spanRowRecord
	}
	heap := make([]cursor, 0, len(s.runs))
	less := func(i, j int) bool { return compareSpanRows(heap[i].cur, heap[j].cur) < 0 }
	down := func(i int) {
		for {
			l := 2*i + 1
			if l >= len(heap) {
				return
			}
			m := l
			if r := l + 1; r < len(heap) && less(r, l) {
				m = r
			}
			if !less(m, i) {
				return
			}
			heap[i], heap[m] = heap[m], heap[i]
			i = m
		}
	}
	for _, ref := range s.runs {
		src := s.log.Get(ref)
		if len(src) == 0 {
			continue
		}
		r, n := openSpanRowRecord(src)
		heap = append(heap, cursor{src: src[n:], cur: r})
	}
	if err := s.file.Err(); err != nil {
		return err
	}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		down(i)
	}
	for len(heap) != 0 {
		if err := fn(heap[0].cur); err != nil {
			return err
		}
		if len(heap[0].src) == 0 {
			last := len(heap) - 1
			heap[0] = heap[last]
			heap = heap[:last]
		} else {
			r, n := openSpanRowRecord(heap[0].src)
			heap[0].cur, heap[0].src = r, heap[0].src[n:]
		}
		down(0)
	}
	return nil
}

// spilled reports whether any run left the heap.
func (s *spanRowSorter) spilled() bool { return len(s.runs) != 0 }

func (s *spanRowSorter) close() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file, s.log, s.runs, s.run = nil, nil, nil, nil
	return err
}

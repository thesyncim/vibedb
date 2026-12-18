package query

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// PortalSpool is an append-then-read snapshot for scrollable cursors.
// Fixed-width disk offsets support arbitrary seeks without retaining one
// pointer per row. Both files reuse their write buffers as read windows.
type PortalSpool struct {
	data, index portalFile
	row         []byte
	cells       []Cell
	count       int
	maxRow      int
	sealed      bool
}

type portalFile struct {
	f      *os.File
	linked bool
	buf    []byte
	offset int64
}

func (f *portalFile) open(size int) error {
	file, err := os.CreateTemp("", "vibedb-portal-*")
	if err != nil {
		return err
	}
	f.f = file
	// Unlink on open where possible to release disk even on process exit.
	f.linked = os.Remove(file.Name()) != nil
	f.buf = make([]byte, 0, size)
	return nil
}

func (f *portalFile) close() error {
	if f.f == nil {
		return nil
	}
	err := f.f.Close()
	if f.linked {
		if e := os.Remove(f.f.Name()); e != nil && !errors.Is(e, os.ErrNotExist) {
			err = errors.Join(err, e)
		}
	}
	f.f = nil
	return err
}

func (f *portalFile) flush() error {
	if len(f.buf) == 0 {
		return nil
	}
	if _, err := f.f.Write(f.buf); err != nil {
		return err
	}
	f.offset += int64(len(f.buf))
	f.buf = f.buf[:0]
	return nil
}

func (f *portalFile) write(b []byte) error {
	if len(b) > cap(f.buf)-len(f.buf) {
		if err := f.flush(); err != nil {
			return err
		}
		if len(b) > cap(f.buf) {
			_, err := f.f.Write(b)
			f.offset += int64(len(b))
			return err
		}
	}
	f.buf = append(f.buf, b...)
	return nil
}

func (f *portalFile) read(offset int64, n int) ([]byte, error) {
	if offset < f.offset || offset-f.offset+int64(n) > int64(len(f.buf)) {
		if n > cap(f.buf) {
			f.buf = make([]byte, n)
		}
		f.offset = offset
		if n > cap(f.buf)/2 {
			f.buf = f.buf[:n]
		} else {
			f.buf = f.buf[:cap(f.buf)]
			f.offset -= offset % int64(cap(f.buf)/2)
		}
		got, err := f.f.ReadAt(f.buf, f.offset)
		f.buf = f.buf[:got]
		if int64(got) < offset-f.offset+int64(n) {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	pos := offset - f.offset
	return f.buf[pos : pos+int64(n)], nil
}

// NewPortalSpool creates private temporary storage owned by the caller.
func NewPortalSpool(width int) (*PortalSpool, error) {
	if width <= 0 {
		return nil, errors.New("query: invalid portal width")
	}
	s := &PortalSpool{cells: make([]Cell, width)}
	if err := s.data.open(32 << 10); err != nil {
		return nil, err
	}
	if err := s.index.open(8 << 10); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *PortalSpool) Close() error {
	err := errors.Join(s.data.close(), s.index.close())
	*s = PortalSpool{sealed: true}
	return err
}

// Append preserves the original numeric spelling, flags and decoded text.
func (s *PortalSpool) Append(cells []Cell) error {
	if s.sealed || len(cells) != len(s.cells) {
		return errors.New("query: invalid portal append")
	}
	b := s.row[:0]
	for _, c := range cells {
		b = binary.LittleEndian.AppendUint16(b, uint16(c.kind))
		b = append(b, byte(c.flag))
		b = binary.LittleEndian.AppendUint64(b, c.word)
		b = appendSpillBytes(b, c.raw)
		b = appendSpillString(b, c.text)
	}
	s.row = b
	s.maxRow = max(s.maxRow, len(b))
	var entry [20]byte
	binary.LittleEndian.PutUint64(entry[:], uint64(s.data.offset)+uint64(len(s.data.buf)))
	binary.LittleEndian.PutUint64(entry[8:], uint64(len(b)))
	binary.LittleEndian.PutUint32(entry[16:], crc32.ChecksumIEEE(b))
	if err := s.index.write(entry[:]); err != nil {
		return err
	}
	if err := s.data.write(b); err != nil {
		return err
	}
	s.count++
	return nil
}

// Seal flushes pending writes before any reader can see the snapshot.
func (s *PortalSpool) Seal() error {
	if s.sealed {
		return nil
	}
	s.row = nil
	if err := s.data.flush(); err != nil {
		return err
	}
	if err := s.index.flush(); err != nil {
		return err
	}
	s.sealed = true
	return nil
}

// Row borrows one row until the next seek.
func (s *PortalSpool) Row(i int) ([]Cell, error) {
	if !s.sealed || i < 0 || i >= s.count {
		return nil, errors.New("query: invalid portal position")
	}
	entry, err := s.index.read(int64(i)*20, 20)
	if err != nil {
		return nil, err
	}
	offset := int64(binary.LittleEndian.Uint64(entry))
	n := binary.LittleEndian.Uint64(entry[8:])
	if offset < 0 || n > uint64(s.maxRow) || offset > 1<<63-1-int64(n) {
		return nil, ErrSpillCorrupt
	}
	b, err := s.data.read(offset, int(n))
	if err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(b) != binary.LittleEndian.Uint32(entry[16:]) {
		return nil, ErrSpillCorrupt
	}
	d := spillDecoder{b: b}
	for j := range s.cells {
		if len(b)-d.pos < 11 {
			return nil, ErrSpillCorrupt
		}
		c := Cell{kind: ValueType(binary.LittleEndian.Uint16(b[d.pos:])), flag: cellFlag(b[d.pos+2]), word: binary.LittleEndian.Uint64(b[d.pos+3:])}
		d.pos += 11
		if c.raw, err = d.readBytes(); err != nil {
			return nil, err
		}
		if c.text, err = d.readString(); err != nil {
			return nil, err
		}
		s.cells[j] = c
	}
	if d.pos != len(b) {
		return nil, ErrSpillCorrupt
	}
	return s.cells, nil
}

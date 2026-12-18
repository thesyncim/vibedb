package query

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sync"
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
	inlineRow   [128]byte
	inlineCells [2]Cell
}

// Full prefix blocks contain no pointers into source rows. Each window is
// separately owned until close or migration to disk.
const portalBlockSize = 16 << 10

type portalBlock [portalBlockSize]byte

var portalBlocks = sync.Pool{New: func() any { return new(portalBlock) }}

type portalFile struct {
	blocks []*portalBlock
	// 20 blocks hold the entire index for 16,384 one-column rows
	// before the shared 1 MiB logical allowance triggers migration.
	first  [20]*portalBlock
	window *portalBlock
	f      *os.File
	dir    string
	linked bool
	buf    []byte
	offset int64
}

// Keep at most one snapshot's worth of anonymous, empty files per
// process. Concurrent spills never wait for a handle. Files that cannot
// be unlinked while open always take the close-and-remove path.
type portalHandle struct {
	file *os.File
	dir  string
}

var idlePortalFiles = make(chan portalHandle, 2)

func (f *portalFile) open() error {
	f.dir = os.TempDir()
	select {
	case h := <-idlePortalFiles:
		if h.dir == f.dir {
			f.f = h.file
		} else if err := h.file.Close(); err != nil {
			return err
		}
	default:
	}
	if f.f == nil {
		file, err := os.CreateTemp(f.dir, "vibedb-portal-*")
		if err != nil {
			return err
		}
		f.f = file
		f.linked = os.Remove(file.Name()) != nil
	}
	for _, b := range f.blocks {
		if _, err := f.f.Write(b[:]); err != nil {
			return err
		}
	}
	f.releaseBlocks()
	if f.window == nil {
		f.startBlock()
	}
	return nil
}

func (f *portalFile) startBlock() {
	f.window = portalBlocks.Get().(*portalBlock)
	f.buf = f.window[:0]
}

func (f *portalFile) releaseBlocks() {
	for _, b := range f.blocks {
		portalBlocks.Put(b)
	}
	clear(f.first[:])
	f.blocks = nil
}

func (f *portalFile) close() error {
	f.releaseBlocks()
	if f.window != nil {
		portalBlocks.Put(f.window)
		f.window = nil
	}
	f.buf = nil
	if f.f == nil {
		return nil
	}
	file := f.f
	f.f = nil
	if !f.linked {
		if err := file.Truncate(0); err != nil {
			return errors.Join(err, file.Close())
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return errors.Join(err, file.Close())
		}
		select {
		case idlePortalFiles <- portalHandle{file, f.dir}:
			return nil
		default:
			return file.Close()
		}
	}
	err := file.Close()
	if e := os.Remove(file.Name()); e != nil && !errors.Is(e, os.ErrNotExist) {
		err = errors.Join(err, e)
	}
	return err
}

func (f *portalFile) flush() error {
	if len(f.buf) == 0 || f.f == nil {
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
	if f.f == nil {
		for len(b) > 0 {
			if f.window == nil {
				f.startBlock()
			}
			if len(f.buf) == portalBlockSize {
				if f.blocks == nil {
					f.blocks = f.first[:0]
				}
				f.blocks = append(f.blocks, f.window)
				f.offset += portalBlockSize
				f.startBlock()
			}
			n := min(len(b), portalBlockSize-len(f.buf))
			f.buf = append(f.buf, b[:n]...)
			b = b[n:]
		}
		return nil
	}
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

func (f *portalFile) read(offset int64, n int, scratch *[]byte) ([]byte, error) {
	if f.f == nil {
		if offset < 0 || offset+int64(n) > f.offset+int64(len(f.buf)) {
			return nil, ErrSpillCorrupt
		}
		var dst []byte
		for n > 0 {
			block := f.window
			if offset < f.offset {
				block = f.blocks[offset/portalBlockSize]
			}
			src := block[offset%portalBlockSize:]
			if dst == nil && n <= len(src) {
				return src[:n], nil
			}
			if dst == nil {
				dst = (*scratch)[:0]
			}
			take := min(n, len(src))
			dst = append(dst, src[:take]...)
			n -= take
			offset += int64(take)
		}
		*scratch = dst
		return dst, nil
	}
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
	s, err := NewBufferedPortalSpool(width)
	if err != nil {
		return nil, err
	}
	if err = s.Spill(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// NewBufferedPortalSpool stages rows in compact blocks. The caller must
// invoke Spill when the aggregate memory allowance runs out.
func NewBufferedPortalSpool(width int) (*PortalSpool, error) {
	s := new(PortalSpool)
	if err := s.Init(width); err != nil {
		return nil, err
	}
	return s, nil
}

// Init starts a new buffered snapshot on a zero or closed spool.
// Close releases all references to the previous snapshot's blocks.
func (s *PortalSpool) Init(width int) error {
	if width <= 0 || s.cells != nil {
		return errors.New("query: invalid portal initialization")
	}
	s.sealed = false
	s.row = s.inlineRow[:0]
	if width <= len(s.inlineCells) {
		s.cells = s.inlineCells[:width]
	} else {
		s.cells = make([]Cell, width)
	}
	return nil
}

// Spilled reports whether the snapshot is backed by temporary files.
func (s *PortalSpool) Spilled() bool { return s.data.f != nil }

// Spill drains the existing prefix and routes subsequent rows to disk.
func (s *PortalSpool) Spill() error {
	if s.sealed || s.Spilled() {
		return errors.New("query: invalid portal spill")
	}
	if err := s.data.open(); err != nil {
		return err
	}
	return s.index.open()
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
	s.row = s.inlineRow[:0]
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
	entry, err := s.index.read(int64(i)*20, 20, &s.row)
	if err != nil {
		return nil, err
	}
	offset := int64(binary.LittleEndian.Uint64(entry))
	n := binary.LittleEndian.Uint64(entry[8:])
	// Both files may assemble a block-straddling read into s.row.
	checksum := binary.LittleEndian.Uint32(entry[16:])
	if offset < 0 || n > uint64(s.maxRow) || offset > 1<<63-1-int64(n) {
		return nil, ErrSpillCorrupt
	}
	b, err := s.data.read(offset, int(n), &s.row)
	if err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(b) != checksum {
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

package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
)

// PortalSpool is an append-then-read snapshot for scrollable cursors.
// Fixed-width disk offsets support arbitrary seeks without retaining one
// pointer per row. Both files reuse their write buffers as read windows.
type PortalSpool struct {
	data, index portalFile
	row         []byte
	cells       []Cell
	count       int
	fixed       int // number of leading integer rows stored at a constant stride
	wordBytes   int
	rawMask     []byte // one bit per column with a canonical decimal spelling
	inlineMask  [8]byte
	scratch     *portalRowScratch
	maxRow      int
	sealed      bool
	entry       [20]byte
	inlineRow   [128]byte
	inlineCells [2]Cell
}

// A wide snapshot borrows a single working row for encoding, reads
// crossing a block boundary and reconstruction of canonical integers.
// No source references survive Close. Discard outlier backing arrays.
type portalRowScratch struct {
	cells     []Cell
	row, mask []byte
}

var idlePortalRows scratchlease.Pool[portalRowScratch]

func (s *PortalSpool) borrowScratch() {
	b := idlePortalRows.Get()
	if b == nil {
		b = new(portalRowScratch)
	}
	s.scratch = b
	if cap(b.row) > len(s.inlineRow) {
		s.row = b.row[:0]
	}
}

func (s *PortalSpool) releaseScratch() {
	b := s.scratch
	if b == nil {
		return
	}
	clear(b.cells)
	if cap(b.cells) > 512 {
		b.cells = nil
	}
	if cap(b.mask) > 64 {
		b.mask = nil
	}
	b.row = nil
	if cap(s.row) > len(s.inlineRow) && cap(s.row) <= 64<<10 {
		clear(s.row[:cap(s.row)])
		b.row = s.row[:0]
	}
	idlePortalRows.Put(b)
}

// Full prefix blocks contain no pointers into source rows. Each window is
// separately owned until close or migration to disk.
const portalBlockSize = 16 << 10

type portalBlock [portalBlockSize]byte

// Grow long prefixes four blocks at a time. The first block doubles as
// the read window after migration. Keep only a bounded idle working set.
type portalCluster [4]portalBlock

// A single narrow projection can reach the 1 MiB logical spill boundary
// using 128 KiB of compact rows. Lease pointer-free, demand-paged storage
// for that case. No contents are touched until a caller writes a row.
// Wider or concurrent spools use GC-reclaimable blocks.
var firstPortalWindow portalBlock
var firstPortalClusters [2]portalCluster
var firstPortalWindowBusy atomic.Bool
var firstPortalClusterBusy [2]atomic.Bool
var portalBlocks scratchlease.Pool[portalBlock]
var portalClusters scratchlease.Pool[portalCluster]

func putPortalBlock(b *portalBlock) {
	clear(b[:])
	if b == &firstPortalWindow {
		firstPortalWindowBusy.Store(false)
	} else {
		portalBlocks.Put(b)
	}
}
func getPortalCluster() *portalCluster {
	for i := range firstPortalClusters {
		if firstPortalClusterBusy[i].CompareAndSwap(false, true) {
			return &firstPortalClusters[i]
		}
	}
	if c := portalClusters.Get(); c != nil {
		return c
	}
	return new(portalCluster)
}
func putPortalCluster(c *portalCluster) {
	clear(c[:])
	for i := range firstPortalClusters {
		if c == &firstPortalClusters[i] {
			firstPortalClusterBusy[i].Store(false)
			return
		}
	}
	portalClusters.Put(c)
}

type portalFile struct {
	blocks   []*portalBlock
	clusters []*portalCluster
	local    [5]*portalCluster
	// 20 blocks hold the entire index for 16,384 one-column rows
	// before the shared 1 MiB logical allowance triggers migration.
	first  [20]*portalBlock
	window *portalBlock
	f      portalDisk
	dir    string
	linked bool
	buf    []byte
	offset int64
}

// Files that cannot be unlinked while open always take the
// close-and-remove path.
type portalDisk interface {
	io.Writer
	io.ReaderAt
	io.Seeker
	io.Closer
	Truncate(int64) error
}

type portalHandle struct {
	file portalDisk
	dir  string
}

// One data and offset handle per overlapping snapshot. The cache
// holds only truncated, unlinked files and opens nothing at startup.
const maxIdlePortalFiles = 16

var idlePortalFiles = make(chan portalHandle, maxIdlePortalFiles)

func (f *portalFile) open() error { return f.openIn("") }

// Explicit spill directories can be moved or replaced between queries.
// Always resolve them on open and never cache their handles.
func (f *portalFile) openIn(dir string) error {
	f.dir, f.linked = "", false
	if dir == "" {
		dir = os.TempDir()
		f.dir = dir
		select {
		case h := <-idlePortalFiles:
			if h.dir == dir {
				f.f = h.file
			} else if err := h.file.Close(); err != nil {
				return err
			}
		default:
		}
	}
	if f.f == nil {
		file, err := anonymousPortalFile(dir)
		if err != nil {
			return err
		}
		f.f = file
	}
	if f.f == nil {
		file, err := os.CreateTemp(dir, "vibedb-portal-*")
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
	if len(f.blocks) > 0 {
		// Keep the first block, releasing all clusters once written.
		f.window = f.blocks[0]
		f.buf = append(f.window[:0], f.buf...)
		f.releaseBlocks()
	}
	if f.window == nil {
		f.startBlock()
	}
	return nil
}

func (f *portalFile) startBlock() {
	if len(f.blocks) == 0 {
		if firstPortalWindowBusy.CompareAndSwap(false, true) {
			f.window = &firstPortalWindow
		} else {
			f.window = portalBlocks.Get()
			if f.window == nil {
				f.window = new(portalBlock)
			}
		}
	} else {
		i := (len(f.blocks) - 1) % len(portalCluster{})
		if i == 0 {
			cluster := getPortalCluster()
			if f.clusters == nil {
				f.clusters = f.local[:0]
			}
			f.clusters = append(f.clusters, cluster)
		}
		f.window = &f.clusters[len(f.clusters)-1][i]
	}
	f.buf = f.window[:0]
}

func (f *portalFile) releaseBlocks() {
	for _, c := range f.clusters {
		putPortalCluster(c)
	}
	clear(f.local[:])
	f.clusters = nil
	clear(f.first[:])
	f.blocks = nil
}

func (f *portalFile) close() error {
	if len(f.blocks) > 0 {
		f.window = f.blocks[0]
	}
	f.releaseBlocks()
	if f.window != nil {
		putPortalBlock(f.window)
		f.window = nil
	}
	f.buf = nil
	if f.f == nil {
		return nil
	}
	file := f.f
	f.f = nil
	if !f.linked {
		if f.dir == "" {
			return file.Close()
		}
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
	if e := os.Remove(file.(*os.File).Name()); e != nil && !errors.Is(e, os.ErrNotExist) {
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
			// Read an oversized record into the same row used for append.
			// Preserve the smaller cached file window for adjacent rows.
			*scratch = slices.Grow((*scratch)[:0], n)[:n]
			_, err := f.f.ReadAt(*scratch, offset)
			return *scratch, err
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
	s.rawMask = s.inlineMask[:]
	s.sealed = false
	s.row = s.inlineRow[:0]
	if width <= len(s.inlineCells) {
		s.cells = s.inlineCells[:width]
	} else {
		s.borrowScratch()
		b := s.scratch
		if cap(b.cells) < width {
			b.cells = make([]Cell, width)
		}
		b.cells = b.cells[:width]
		s.cells = b.cells
		if width > 8*len(s.inlineMask) {
			n := (width + 7) / 8
			if cap(b.mask) < n {
				b.mask = make([]byte, n)
			}
			b.mask = b.mask[:n]
			clear(b.mask)
			s.rawMask = b.mask
		}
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
	// Integer-only prefixes need no offsets. Delay the second handle
	// until the first variable-width row.
	if s.fixed > 0 && s.fixed == s.count {
		return nil
	}
	return s.index.open()
}

func (s *PortalSpool) Close() error {
	err := errors.Join(s.data.close(), s.index.close())
	s.releaseScratch()
	*s = PortalSpool{sealed: true}
	return err
}

// Consecutive integer rows have implicit offsets. Store the words and
// one checksum per row. Fall back permanently on a shape change or on
// noncanonical JSON (including -0), preserving the exact original bytes.
func (s *PortalSpool) appendFixed(cells []Cell) (bool, error) {
	var raw [20]byte
	b := s.row[:0]
	width := s.wordBytes
	if width == 0 {
		width = 4
		for _, c := range cells {
			if int64(int32(c.word)) != int64(c.word) {
				width = 8
				break
			}
		}
	}
	for i, c := range cells {
		if c.kind != TypeNumber || c.flag != cellInteger || c.text != "" {
			return false, nil
		}
		if c.raw != nil {
			if !bytes.Equal(c.raw, strconv.AppendInt(raw[:0], int64(c.word), 10)) {
				return false, nil
			}
			if s.fixed == 0 {
				s.rawMask[i/8] |= 1 << uint(i%8)
			}
		}
		if s.fixed > 0 && (c.raw != nil) != (s.rawMask[i/8]&(1<<uint(i%8)) != 0) {
			return false, nil
		}
		if width == 4 {
			if int64(int32(c.word)) != int64(c.word) {
				return false, nil
			}
			b = binary.LittleEndian.AppendUint32(b, uint32(c.word))
		} else {
			b = binary.LittleEndian.AppendUint64(b, c.word)
		}
	}
	b = binary.LittleEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	if err := s.data.write(b); err != nil {
		return false, err
	}
	s.wordBytes = width
	s.row = b[:0]
	s.fixed++
	s.count++
	return true, nil
}

func (s *PortalSpool) fixedRow(i int) ([]Cell, error) {
	stride := s.wordBytes*len(s.cells) + 4
	b, err := s.data.read(int64(i)*int64(stride), stride, &s.row)
	if err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(b[:stride-4]) != binary.LittleEndian.Uint32(b[stride-4:]) {
		return nil, ErrSpillCorrupt
	}
	// A cross-block read can alias s.row. Decode words before formatting.
	for k := range s.cells {
		var value uint64
		if s.wordBytes == 4 {
			value = uint64(int32(binary.LittleEndian.Uint32(b[k*4:])))
		} else {
			value = binary.LittleEndian.Uint64(b[k*8:])
		}
		s.cells[k] = Cell{kind: TypeNumber, flag: cellInteger, word: value}
	}
	dst := s.row[:0]
	for k := range s.cells {
		if s.rawMask[k/8]&(1<<uint(k%8)) != 0 {
			start := len(dst)
			dst = strconv.AppendInt(dst, int64(s.cells[k].word), 10)
			s.cells[k].raw = dst[start:len(dst):len(dst)]
		}
	}
	s.row = dst[:0]
	return s.cells, nil
}

// Append preserves the original numeric spelling, flags and decoded text.
func (s *PortalSpool) Append(cells []Cell) error {
	if s.sealed || len(cells) != len(s.cells) {
		return errors.New("query: invalid portal append")
	}
	if s.count == s.fixed {
		if ok, err := s.appendFixed(cells); ok || err != nil {
			return err
		}
	}
	if s.data.f != nil && s.index.f == nil {
		if err := s.index.open(); err != nil {
			return err
		}
	}
	if s.scratch == nil {
		// Up to two narrow cells. Include the maximum varint overhead.
		for _, c := range cells {
			if len(c.raw)+len(c.text) > len(s.inlineRow)/len(cells)-31 {
				s.borrowScratch()
				break
			}
		}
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
	entry := &s.entry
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
	s.row = s.row[:0]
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
	if i < s.fixed {
		return s.fixedRow(i)
	}
	entry, err := s.index.read(int64(i-s.fixed)*20, 20, &s.row)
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

package driver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibejson/x/byteview"
)

// Spilled transaction write sets.
//
// A table's write set starts on the heap (txWriteSet's map and order slice).
// Once its estimated heap footprint passes txSpillThreshold it moves, whole,
// into a scratch file beside the catalog and stays there until the
// transaction ends. Nothing per row remains on the Go heap:
//
//	data log    key and document bytes, appended; a rewrite that fits the
//	            previous slot overwrites it in place (the heap set's
//	            append(buf[:0], ...) aliasing, unchanged)
//	entry array one fixed-width entry per distinct key, in first-write order
//	hash index  open addressing with linear probing; a slot holds the key's
//	            hash and entry ordinal; doubled when half full
//
// Every byte is written with pwrite and read through a read-only shared
// mapping, so a full disk is a clean write error and never a fault, and a
// returned key or document stays valid until the transaction ends. Mapped
// pages are trimmed back out of the resident set as reads accumulate, so a
// write set of any size runs in bounded memory; the kernel page cache, not the
// process, holds the working set.
//
// Any spill I/O failure poisons the transaction: the failing statement and
// every later one report it, COMMIT rolls back, and ROLLBACK succeeds. The
// file is created with O_EXCL under a name unique to the process, removed when
// the transaction finishes, and any left by a crash are removed when the
// database is opened, after its file lock is held.

const (
	txSpillSuffix = ".txspill-"

	// txSpillEntryBytes is one entry:
	//	hash u64 | data region u64 | data offset u64 | doc len u64 |
	//	doc capacity u64 | conflict revision u64 | key len u32 | flags u32 |
	//	image crc32c u32 | reserved u32
	// The image checksum covers the key, the document and the entry's
	// lengths and flags, so a committed stage detects a damaged record or a
	// damaged entry without a pass over the file.
	txSpillEntryBytes = 64
	// txSpillEntryBase is the entry count of entry region 0; region k holds
	// txSpillEntryBase<<k entries.
	txSpillEntryBase = 16384
	txSpillSlotBytes = 16
	// txSpillMinSlots is the initial hash table size.
	txSpillMinSlots = 1 << 16
	// txSpillDataMin and txSpillDataMax bound one data region; a record
	// larger than txSpillDataMax gets a region of its own size.
	txSpillDataMin = 1 << 20
	txSpillDataMax = 1 << 30
	// txSpillAlign aligns every region's file offset and length to the largest
	// page size of a supported platform.
	txSpillAlign = 64 << 10

	txSpillFlagRemove  = 1
	txSpillFlagExisted = 2
)

// txSpillTrimBytes bounds the mapped bytes a write set may fault in between
// trims of the resident set. Random accesses are charged a whole page each.
// Tests lower it.
var txSpillTrimBytes uint64 = 64 << 20

// txSpillThreshold is the estimated heap bytes at which a table's write set
// moves to disk. Tests lower it.
var txSpillThreshold = 64 << 20

// txSpillHeapBytesPerKey estimates the heap cost of one key in the heap set
// beyond its key and document bytes: the pending map entry, the mutation
// struct, and the order slot (measured by TestOverlayFootprint).
const txSpillHeapBytesPerKey = 128

var txSpillSequence atomic.Uint64

// txSpillPageBytes is the resident cost charged for one random access.
var txSpillPageBytes = uint64(os.Getpagesize())

// txSpillWriteHook, when set by a test, replaces every spill pwrite.
var txSpillWriteHook func(file *os.File, b []byte, off int64) (int, error)

// txSpill is one transaction's scratch file. Its tables' spilled write sets
// allocate regions from it.
type txSpill struct {
	path    string
	file    *os.File
	end     uint64
	free    map[uint64][]uint64
	regions []txSpillMapping
	touched uint64
	// dirty holds freed ranges that could not be punched: they hold stale
	// bytes and are cleared before reuse as a hash table.
	dirty map[uint64]bool
	err   error
	// keep is set once the file is a committed stage: closing it then
	// leaves the file for apply or recovery to remove.
	keep bool
	// sets tracks write sets allocated on this spill so close returns any
	// unflushed append buffers to the shared pools.
	sets []*txSpillSet
}

func txSpillPath(catalog string) string {
	return fmt.Sprintf("%s%s%d-%d", catalog, txSpillSuffix, os.Getpid(), txSpillSequence.Add(1))
}

func openTxSpill(catalog string) (*txSpill, error) {
	path := txSpillPath(catalog)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("vibedb: create transaction spill file: %w", err)
	}
	// The first txSpillAlign bytes are the stage header page (tx_stage.go).
	return &txSpill{path: path, file: file, end: txSpillAlign}, nil
}

// removeStaleTxSpills deletes spill files a crashed process left beside
// catalog. The caller holds the database file lock, so no live transaction
// can own one.
func removeStaleTxSpills(catalog string) error {
	dir, base := filepath.Split(catalog)
	if dir == "" {
		dir = "."
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	prefix := base + txSpillSuffix
	var errs error
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}
		if _, err := strconv.ParseUint(strings.ReplaceAll(entry.Name()[len(prefix):], "-", ""), 10, 64); err != nil {
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil && !os.IsNotExist(err) {
			errs = errors.Join(errs, err)
		}
	}
	return errs
}

// close retires every mapping and removes the file.
func (s *txSpill) close() error {
	if s == nil || s.file == nil {
		return nil
	}
	for _, set := range s.sets {
		set.releaseBuffers()
	}
	s.sets = nil
	for _, region := range s.regions {
		retireSpillRegion(region.mem)
	}
	s.regions = nil
	err := s.file.Close()
	if !s.keep {
		if removeErr := os.Remove(s.path); removeErr != nil && !os.IsNotExist(removeErr) {
			err = errors.Join(err, removeErr)
		}
	}
	s.file = nil
	return err
}

func (s *txSpill) fail(err error) error {
	if s.err == nil {
		s.err = fmt.Errorf("vibedb: transaction spill: %w", err)
	}
	return s.err
}

func (s *txSpill) writeAt(b []byte, off uint64) error {
	if s.err != nil {
		return s.err
	}
	for len(b) > 0 {
		var n int
		var err error
		if txSpillWriteHook != nil {
			n, err = txSpillWriteHook(s.file, b, int64(off))
		} else {
			n, err = s.file.WriteAt(b, int64(off))
		}
		if err != nil {
			return s.fail(err)
		}
		if n <= 0 {
			return s.fail(io.ErrShortWrite)
		}
		b, off = b[n:], off+uint64(n)
	}
	return nil
}

// region allocates and maps size bytes (a multiple of txSpillAlign) read-only,
// reusing a freed range of the same size when one exists.
func (s *txSpill) region(size uint64) (uint64, []byte, error) {
	return s.mapRange(size, false)
}

// tableRegion allocates size bytes of zeros mapped writable, for a hash table.
// Its blocks are allocated up front, so writing through the mapping can never
// meet a full disk.
func (s *txSpill) tableRegion(size uint64) (uint64, []byte, error) {
	return s.mapRange(size, true)
}

func (s *txSpill) mapRange(size uint64, writable bool) (uint64, []byte, error) {
	if s.err != nil {
		return 0, nil, s.err
	}
	if size == 0 || size%txSpillAlign != 0 || size > uint64(maxInt) {
		return 0, nil, s.fail(fmt.Errorf("region of %d bytes", size))
	}
	var off uint64
	if list := s.free[size]; len(list) > 0 {
		// A freed range was punched when it was released (releaseTable),
		// so it reads as zeros unless the file system cannot punch.
		off = list[len(list)-1]
		s.free[size] = list[:len(list)-1]
	} else {
		off = s.end
		end, carry := bits.Add64(off, size, 0)
		if carry != 0 || end > uint64(maxInt64) {
			return 0, nil, s.fail(errors.New("file offset overflow"))
		}
		if err := s.file.Truncate(int64(end)); err != nil {
			return 0, nil, s.fail(err)
		}
		s.end = end
	}
	if writable {
		if err := s.allocate(off, size); err != nil {
			s.release(off, size)
			return 0, nil, err
		}
	}
	mem, err := mapSpillRegion(s.file, off, int(size), writable)
	if err != nil {
		s.release(off, size)
		return 0, nil, s.fail(err)
	}
	if writable && s.dirty[off] {
		clear(mem)
	}
	delete(s.dirty, off)
	s.regions = append(s.regions, txSpillMapping{off: off, mem: mem, writable: writable})
	return off, mem, nil
}

// allocate gives [off, off+size) real blocks holding zeros. Where the file
// system cannot allocate a range directly, zeros are written in large
// chunks; either way a later write through a mapping overwrites allocated
// blocks.
func (s *txSpill) allocate(off, size uint64) error {
	if allocateSpill(s.file, off, size) == nil {
		return nil
	}
	for pos := uint64(0); pos < size; pos += uint64(len(spillZeros)) {
		if err := s.writeAt(spillZeros[:min(uint64(len(spillZeros)), size-pos)], off+pos); err != nil {
			return err
		}
	}
	return nil
}

// mapExisting maps an existing range of a stage file read back for recovery.
func (s *txSpill) mapExisting(off, size uint64) ([]byte, error) {
	mem, err := mapSpillRegion(s.file, off, int(size), false)
	if err != nil {
		return nil, s.fail(err)
	}
	s.regions = append(s.regions, txSpillMapping{off: off, mem: mem})
	return mem, nil
}

// unmap retires one region's mapping and returns its file range for reuse.
// Only regions the write set never exposes to callers (hash tables, sort
// runs) are released before the transaction ends.
func (s *txSpill) unmap(off uint64, mem []byte) {
	for i, region := range s.regions {
		if len(region.mem) != 0 && &region.mem[0] == &mem[0] {
			s.regions[i] = s.regions[len(s.regions)-1]
			s.regions = s.regions[:len(s.regions)-1]
			break
		}
	}
	retireSpillRegion(mem)
	s.release(off, uint64(len(mem)))
}

// releaseTable retires a hash table. Its dirty pages are scratch: they are
// discarded rather than written back, and its blocks are deallocated so the
// range reads as zeros when it is reused. It reports whether the file system
// deallocated the range.
func (s *txSpill) releaseTable(off uint64, mem []byte) bool {
	discardSpillPages(mem)
	if punchSpill(s.file, off, uint64(len(mem))) != nil {
		// Without hole punching the next user clears the range itself.
		s.unmapDirty(off, mem)
		return false
	}
	s.unmap(off, mem)
	return true
}

func (s *txSpill) unmapDirty(off uint64, mem []byte) {
	s.unmap(off, mem)
	if s.dirty == nil {
		s.dirty = make(map[uint64]bool)
	}
	s.dirty[off] = true
}

func (s *txSpill) release(off, size uint64) {
	if s.free == nil {
		s.free = make(map[uint64][]uint64)
	}
	s.free[size] = append(s.free[size], off)
}

// touch accounts mapped bytes read and trims the resident set once enough
// have accumulated. Trimming never invalidates a mapping or a view, and
// never evicts the pages from the page cache.
func (s *txSpill) touch(n uint64) {
	s.touched += n
	if s.touched < txSpillTrimBytes || s.err != nil {
		return
	}
	s.touched = 0
	for _, region := range s.regions {
		if err := trimSpillRegion(s.file, region); err != nil {
			// The region may be unmapped: no later write or commit
			// may trust the spill.
			s.fail(fmt.Errorf("trim spill region: %w", err))
			return
		}
	}
}

// txSpillMapping is one live mapping of the file. Only hash tables are mapped
// writable: their blocks are allocated before the mapping is written, so a
// full disk is still a clean error from the allocation, never a fault.
type txSpillMapping struct {
	off      uint64
	mem      []byte
	writable bool
}

const (
	maxInt   = int(^uint(0) >> 1)
	maxInt64 = 1<<63 - 1
)

func alignSpill(n uint64) uint64 {
	return (n + txSpillAlign - 1) &^ (txSpillAlign - 1)
}

type txSpillRegion struct {
	off uint64
	mem []byte
}

// txSpillSet is one table's write set on disk. See the package comment above.
type txSpillSet struct {
	sp   *txSpill
	seed maphash.Seed

	data     []txSpillRegion
	dataTail uint64
	// dataLast[r] is one past the highest entry ordinal whose image was ever
	// written into data region r. A committed stage releases region r once
	// apply passes it.
	dataLast []uint64

	entries []txSpillRegion
	count   uint64
	// ascending is set while every new key arrived above the previous new
	// key, so first-write order is key order. An ascending set needs no
	// hash table: a key above the last one is new, and any other key is
	// found by binary search. The table is built when order first breaks.
	ascending bool

	table     txSpillRegion
	slots     uint64
	slotShift uint

	// Appends are staged in two reused buffers and written in large
	// chunks: dbuf holds data region bytes [dbufAt, dataTail) of the last
	// data region, ebuf holds the entries from ordinal ebufFirst. A read
	// that hands out a view of buffered bytes writes them first; reads that
	// only compare or decode use the buffer directly.
	dbuf       []byte
	dbufAt     uint64
	dbufHolder *txSpillBuf
	ebuf       []byte
	ebufFirst  uint64
	ebufHolder *txSpillBuf

	scratch [txSpillEntryBytes]byte
}

type txSpillBuf struct {
	b []byte
}

var (
	txSpillDataBufPool  sync.Pool
	txSpillEntryBufPool sync.Pool
)

// txSpillDataBuffer and txSpillEntryBuffer cap the append buffers: large
// enough that the file system allocates and writes in big extents, small
// enough to stay a fixed cost per spilled table. Buffers start smaller and
// double on demand so small batches avoid pinning full-sized slabs.
const (
	txSpillDataInit    = 64 << 10
	txSpillDataBuffer  = 1 << 20
	txSpillEntryInit   = 512 * txSpillEntryBytes
	txSpillEntryBuffer = 4096 * txSpillEntryBytes
)

func (w *txSpillSet) acquireDataBuf(need int) {
	if p, ok := txSpillDataBufPool.Get().(*txSpillBuf); ok {
		w.dbufHolder = p
		w.dbuf = p.b[:0]
		return
	}
	size := txSpillDataInit
	if need > size {
		size = min(need, txSpillDataBuffer)
	}
	h := &txSpillBuf{b: make([]byte, 0, size)}
	w.dbufHolder = h
	w.dbuf = h.b
}

func (w *txSpillSet) ensureDataBufCap(need int) {
	if need <= cap(w.dbuf) {
		return
	}
	size := cap(w.dbuf) * 2
	if size < need {
		size = need
	}
	if size > txSpillDataBuffer {
		size = txSpillDataBuffer
	}
	grown := make([]byte, len(w.dbuf), size)
	copy(grown, w.dbuf)
	w.dbuf = grown
	w.dbufHolder.b = grown
}

func (w *txSpillSet) acquireEntryBuf() {
	if p, ok := txSpillEntryBufPool.Get().(*txSpillBuf); ok {
		w.ebufHolder = p
		w.ebuf = p.b[:0]
		return
	}
	h := &txSpillBuf{b: make([]byte, 0, txSpillEntryInit)}
	w.ebufHolder = h
	w.ebuf = h.b
}

func (w *txSpillSet) ensureEntryBufCap(need int) {
	if need <= cap(w.ebuf) {
		return
	}
	size := cap(w.ebuf) * 2
	if size < need {
		size = need
	}
	if size > txSpillEntryBuffer {
		size = txSpillEntryBuffer
	}
	grown := make([]byte, len(w.ebuf), size)
	copy(grown, w.ebuf)
	w.ebuf = grown
	w.ebufHolder.b = grown
}

func (w *txSpillSet) releaseBuffers() {
	if w.dbufHolder != nil {
		if cap(w.dbuf) <= txSpillDataBuffer {
			w.dbufHolder.b = w.dbuf[:0]
			txSpillDataBufPool.Put(w.dbufHolder)
		}
		w.dbufHolder = nil
		w.dbuf = nil
	}
	if w.ebufHolder != nil {
		if cap(w.ebuf) <= txSpillEntryBuffer {
			w.ebufHolder.b = w.ebuf[:0]
			txSpillEntryBufPool.Put(w.ebufHolder)
		}
		w.ebufHolder = nil
		w.ebuf = nil
	}
}

type txSpillEntry struct {
	hash, region, off, docLen, docCap, rev uint64
	keyLen, flags, sum                     uint32
}

func newTxSpillSet(sp *txSpill) (*txSpillSet, error) {
	set := &txSpillSet{sp: sp, seed: maphash.MakeSeed(), ascending: true}
	if sp != nil {
		sp.sets = append(sp.sets, set)
	}
	return set, sp.err
}

// Every region is a multiple of txSpillAlign. Shared read-only source for pwrite.
var spillZeros [txSpillAlign]byte

func (w *txSpillSet) allocTable(slots uint64) error {
	off, mem, err := w.sp.tableRegion(slots * txSpillSlotBytes)
	if err != nil {
		return err
	}
	w.table = txSpillRegion{off: off, mem: mem}
	w.slots = slots
	w.slotShift = uint(64 - bits.TrailingZeros64(slots))
	return nil
}

func (w *txSpillSet) hash(key string) uint64 {
	return maphash.String(w.seed, key)
}

func (w *txSpillSet) home(h uint64) uint64 { return h >> w.slotShift }

func (w *txSpillSet) slotAt(pos uint64) (hash, ordinal uint64) {
	b := w.table.mem[pos*txSpillSlotBytes:]
	return binary.LittleEndian.Uint64(b), binary.LittleEndian.Uint64(b[8:])
}

func (w *txSpillSet) writeSlot(pos, hash, ordinal uint64) {
	b := w.table.mem[pos*txSpillSlotBytes : pos*txSpillSlotBytes+txSpillSlotBytes]
	binary.LittleEndian.PutUint64(b, hash)
	binary.LittleEndian.PutUint64(b[8:], ordinal)
}

// entryLocation maps an ordinal to its entry region and byte offset.
func entryLocation(i uint64) (region int, offset uint64) {
	q := i/txSpillEntryBase + 1
	k := 63 - bits.LeadingZeros64(q)
	first := uint64(txSpillEntryBase) * ((uint64(1) << k) - 1)
	return k, (i - first) * txSpillEntryBytes
}

func (w *txSpillSet) entry(i uint64) txSpillEntry {
	var b []byte
	if at := (i - w.ebufFirst) * txSpillEntryBytes; i >= w.ebufFirst && at < uint64(len(w.ebuf)) {
		b = w.ebuf[at : at+txSpillEntryBytes]
	} else {
		region, offset := entryLocation(i)
		b = w.entries[region].mem[offset : offset+txSpillEntryBytes]
		w.sp.touch(txSpillEntryBytes)
	}
	return txSpillEntry{
		hash:   binary.LittleEndian.Uint64(b[0:]),
		region: binary.LittleEndian.Uint64(b[8:]),
		off:    binary.LittleEndian.Uint64(b[16:]),
		docLen: binary.LittleEndian.Uint64(b[24:]),
		docCap: binary.LittleEndian.Uint64(b[32:]),
		rev:    binary.LittleEndian.Uint64(b[40:]),
		keyLen: binary.LittleEndian.Uint32(b[48:]),
		flags:  binary.LittleEndian.Uint32(b[52:]),
		sum:    binary.LittleEndian.Uint32(b[56:]),
	}
}

func (w *txSpillSet) writeEntry(i uint64, e txSpillEntry) error {
	region, offset := entryLocation(i)
	for region >= len(w.entries) {
		size := uint64(txSpillEntryBase) << len(w.entries) * txSpillEntryBytes
		off, mem, err := w.sp.region(size)
		if err != nil {
			return err
		}
		w.entries = append(w.entries, txSpillRegion{off: off, mem: mem})
	}
	var b []byte
	switch at := (i - w.ebufFirst) * txSpillEntryBytes; {
	case i >= w.ebufFirst && at < uint64(len(w.ebuf)):
		b = w.ebuf[at : at+txSpillEntryBytes]
	case i >= w.ebufFirst && at == uint64(len(w.ebuf)):
		// The next append. The buffer holds one region's entries only.
		if len(w.ebuf) == txSpillEntryBuffer || (len(w.ebuf) != 0 && region != w.ebufRegion()) {
			if err := w.flushEntries(); err != nil {
				return err
			}
		}
		if w.ebuf == nil {
			w.acquireEntryBuf()
		} else {
			w.ensureEntryBufCap(len(w.ebuf) + txSpillEntryBytes)
		}
		if len(w.ebuf) == 0 {
			w.ebufFirst = i
		}
		w.ebuf = w.ebuf[:len(w.ebuf)+txSpillEntryBytes]
		b = w.ebuf[len(w.ebuf)-txSpillEntryBytes:]
	default:
		b = w.scratch[:]
	}
	binary.LittleEndian.PutUint64(b[0:], e.hash)
	binary.LittleEndian.PutUint64(b[8:], e.region)
	binary.LittleEndian.PutUint64(b[16:], e.off)
	binary.LittleEndian.PutUint64(b[24:], e.docLen)
	binary.LittleEndian.PutUint64(b[32:], e.docCap)
	binary.LittleEndian.PutUint64(b[40:], e.rev)
	binary.LittleEndian.PutUint32(b[48:], e.keyLen)
	binary.LittleEndian.PutUint32(b[52:], e.flags)
	binary.LittleEndian.PutUint32(b[56:], e.sum)
	binary.LittleEndian.PutUint32(b[60:], 0)
	if &b[0] == &w.scratch[0] {
		return w.sp.writeAt(b, w.entries[region].off+offset)
	}
	return nil
}

func (w *txSpillSet) ebufRegion() int {
	region, _ := entryLocation(w.ebufFirst)
	return region
}

// flushEntries writes the buffered entries with one write.
func (w *txSpillSet) flushEntries() error {
	if len(w.ebuf) == 0 {
		return w.sp.err
	}
	region, offset := entryLocation(w.ebufFirst)
	if err := w.sp.writeAt(w.ebuf, w.entries[region].off+offset); err != nil {
		return err
	}
	w.ebufFirst += uint64(len(w.ebuf)) / txSpillEntryBytes
	w.ebuf = w.ebuf[:0]
	return nil
}

// flushData writes the buffered data bytes with one write.
func (w *txSpillSet) flushData() error {
	if len(w.dbuf) == 0 {
		return w.sp.err
	}
	region := &w.data[len(w.data)-1]
	if err := w.sp.writeAt(w.dbuf, region.off+w.dbufAt); err != nil {
		return err
	}
	w.dbufAt += uint64(len(w.dbuf))
	w.dbuf = w.dbuf[:0]
	return nil
}

// flush writes every buffered append, so the file holds the whole set, and
// returns the staging buffers to the shared pools.
func (w *txSpillSet) flush() error {
	if err := w.flushData(); err != nil {
		return err
	}
	if err := w.flushEntries(); err != nil {
		return err
	}
	w.releaseBuffers()
	return nil
}

// bytesAt returns n bytes of data region r at off without writing buffered
// bytes out. The slice may alias the append buffer: callers only compare
// or checksum it and never retain it.
func (w *txSpillSet) bytesAt(r, off, n uint64) []byte {
	if len(w.dbuf) != 0 && r == uint64(len(w.data)-1) && off >= w.dbufAt {
		at := off - w.dbufAt
		return w.dbuf[at : at+n : at+n]
	}
	w.sp.touch(n)
	mem := w.data[r].mem
	return mem[off : off+n : off+n]
}

// viewAt returns n bytes of data region r at off as a view that stays valid
// until the transaction ends, writing buffered bytes out first if needed.
func (w *txSpillSet) viewAt(r, off, n uint64) []byte {
	if len(w.dbuf) != 0 && r == uint64(len(w.data)-1) && off+n > w.dbufAt {
		// A failed write poisons the transaction; the view then reads
		// zeros and nothing built from it can commit.
		_ = w.flushData()
	}
	w.sp.touch(n)
	mem := w.data[r].mem
	return mem[off : off+n : off+n]
}

func (w *txSpillSet) keyOf(e txSpillEntry) string {
	return byteview.String(w.viewAt(e.region, e.off, uint64(e.keyLen)))
}

// keyBytes is e's key for comparison only; it may alias the append buffer.
func (w *txSpillSet) keyBytes(e txSpillEntry) string {
	return byteview.String(w.bytesAt(e.region, e.off, uint64(e.keyLen)))
}

func (w *txSpillSet) mutationOf(e txSpillEntry) txMutation {
	m := txMutation{
		remove:           e.flags&txSpillFlagRemove != 0,
		existed:          e.flags&txSpillFlagExisted != 0,
		conflictRevision: e.rev,
	}
	if !m.remove {
		m.bytes = w.viewAt(e.region, e.off+uint64(e.keyLen), e.docLen)
	}
	return m
}

// find returns key's ordinal and, for a hashed set, its slot position.
func (w *txSpillSet) find(key string, h uint64) (ordinal, pos uint64, ok bool) {
	if w.table.mem == nil {
		return w.search(key)
	}
	mask := w.slots - 1
	for pos = w.home(h); ; pos = (pos + 1) & mask {
		w.sp.touch(txSpillPageBytes)
		slotHash, slotOrdinal := w.slotAt(pos)
		if slotOrdinal == 0 {
			return 0, pos, false
		}
		if slotHash == h {
			// The entry and its key are two more random pages.
			w.sp.touch(2 * txSpillPageBytes)
			if w.keyBytes(w.entry(slotOrdinal-1)) == key {
				return slotOrdinal - 1, pos, true
			}
		}
	}
}

// search finds key in an ascending set without a hash table: entries are in
// key order, so a key above the last is absent and any other is found by
// binary search.
func (w *txSpillSet) search(key string) (ordinal, pos uint64, ok bool) {
	if w.count == 0 || key > w.keyBytes(w.entry(w.count-1)) {
		return w.count, 0, false
	}
	lo, hi := uint64(0), w.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		w.sp.touch(2 * txSpillPageBytes)
		switch k := w.keyBytes(w.entry(mid)); {
		case k == key:
			return mid, 0, true
		case k < key:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return lo, 0, false
}

func (w *txSpillSet) get(key string) (txMutation, bool) {
	i, _, ok := w.find(key, w.hash(key))
	if !ok {
		return txMutation{}, false
	}
	w.sp.touch(txSpillPageBytes)
	return w.mutationOf(w.entry(i)), true
}

func (w *txSpillSet) at(i int) (string, txMutation) {
	e := w.entry(uint64(i))
	return w.keyOf(e), w.mutationOf(e)
}

// appendData writes key and doc as one record with capacity docCap and
// returns its location. Records are staged in the append buffer and written
// in large chunks.
func (w *txSpillSet) appendData(ordinal uint64, key string, doc []byte, docCap uint64) (uint64, uint64, error) {
	need := uint64(len(key)) + docCap
	if len(w.data) == 0 || uint64(len(w.data[len(w.data)-1].mem))-w.dataTail < need {
		if err := w.flushData(); err != nil {
			return 0, 0, err
		}
		size := uint64(txSpillDataMin) << min(len(w.data), 10)
		if size > txSpillDataMax {
			size = txSpillDataMax
		}
		if need > size {
			size = alignSpill(need)
		}
		off, mem, err := w.sp.region(size)
		if err != nil {
			return 0, 0, err
		}
		w.data = append(w.data, txSpillRegion{off: off, mem: mem})
		w.dataLast = append(w.dataLast, 0)
		w.dataTail, w.dbufAt = 0, 0
	}
	region := uint64(len(w.data) - 1)
	at := w.dataTail
	if need > txSpillDataBuffer {
		if err := w.flushData(); err != nil {
			return 0, 0, err
		}
		base := w.data[region].off + at
		if err := w.sp.writeAt(byteview.Bytes(key), base); err != nil {
			return 0, 0, err
		}
		if err := w.sp.writeAt(doc, base+uint64(len(key))); err != nil {
			return 0, 0, err
		}
		w.dbufAt = at + need
	} else {
		if uint64(len(w.dbuf))+need > txSpillDataBuffer {
			if err := w.flushData(); err != nil {
				return 0, 0, err
			}
		}
		if w.dbuf == nil {
			w.acquireDataBuf(int(need))
		} else {
			w.ensureDataBufCap(len(w.dbuf) + int(need))
		}
		w.dbuf = append(w.dbuf, key...)
		w.dbuf = append(w.dbuf, doc...)
		w.dbuf = w.dbuf[:uint64(len(w.dbuf))+docCap-uint64(len(doc))]
	}
	w.dataTail += need
	w.dataLast[region] = max(w.dataLast[region], ordinal+1)
	return region, at, w.sp.err
}

func spillFlags(remove, existed bool) uint32 {
	var flags uint32
	if remove {
		flags |= txSpillFlagRemove
	}
	if existed {
		flags |= txSpillFlagExisted
	}
	return flags
}

// put stores key's entry. A new key is appended in first-write order with
// existed and rev; an existing key keeps its existed flag and revision and
// takes the new image. It returns the previous entry when there was one.
func (w *txSpillSet) put(key string, doc []byte, remove, existed bool, rev uint64) (txMutation, bool, error) {
	// Keys are bounded by the store far below 4 GiB; the u32 width is a
	// per-entry field, never a total.
	if uint64(len(key)) > math.MaxUint32 {
		return txMutation{}, false, fmt.Errorf("transaction spill: key of %d bytes", len(key))
	}
	h := w.hash(key)
	i, pos, ok := w.find(key, h)
	if ok {
		e := w.entry(i)
		previous := w.mutationOf(e)
		e.flags = spillFlags(remove, e.flags&txSpillFlagExisted != 0)
		if err := w.storeImage(i, &e, key, doc, remove); err != nil {
			return previous, true, err
		}
		return previous, true, w.writeEntry(i, e)
	}
	switch {
	case w.table.mem == nil && i != w.count:
		// The first key below the last one: from here on lookups hash.
		w.ascending = false
		if err := w.rehash(txSpillMinSlots); err != nil {
			return txMutation{}, false, err
		}
		_, pos, _ = w.find(key, h)
	case w.table.mem != nil && (w.count+1)*2 > w.slots:
		if err := w.rehash(w.slots * 2); err != nil {
			return txMutation{}, false, err
		}
		_, pos, _ = w.find(key, h)
	}
	e := txSpillEntry{hash: h, rev: rev, keyLen: uint32(len(key)), flags: spillFlags(remove, existed)}
	region, off, err := w.appendData(w.count, key, doc, uint64(len(doc)))
	if err != nil {
		return txMutation{}, false, err
	}
	e.region, e.off, e.docLen, e.docCap = region, off, uint64(len(doc)), uint64(len(doc))
	if remove {
		e.docLen = 0
	}
	e.sum = w.spillImageSum(key, doc[:e.docLen], e.flags)
	if err := w.writeEntry(w.count, e); err != nil {
		return txMutation{}, false, err
	}
	if w.table.mem != nil {
		w.writeSlot(pos, h, w.count+1)
	}
	w.count++
	return txMutation{}, false, nil
}

// storeImage writes doc for existing entry i, in place when it fits the
// entry's slot and appended otherwise, and reseals the entry's checksum over
// its flags, which the caller has already set.
func (w *txSpillSet) storeImage(i uint64, e *txSpillEntry, key string, doc []byte, remove bool) error {
	switch {
	case remove:
		e.docLen = 0
		doc = nil
	case uint64(len(doc)) <= e.docCap:
		if err := w.writeData(e.region, e.off+uint64(e.keyLen), doc); err != nil {
			return err
		}
		e.docLen = uint64(len(doc))
	default:
		region, off, err := w.appendData(i, key, doc, uint64(len(doc)))
		if err != nil {
			return err
		}
		e.region, e.off, e.docLen, e.docCap = region, off, uint64(len(doc)), uint64(len(doc))
	}
	e.sum = w.spillImageSum(key, doc, e.flags)
	return nil
}

// spillImageSum is the CRC-32C of one entry's key, document, lengths and
// flags.
func (w *txSpillSet) spillImageSum(key string, doc []byte, flags uint32) uint32 {
	tail := w.scratch[:16]
	binary.LittleEndian.PutUint32(tail[0:], uint32(len(key)))
	binary.LittleEndian.PutUint64(tail[4:], uint64(len(doc)))
	binary.LittleEndian.PutUint32(tail[12:], flags)
	sum := crc32.Update(0, stagedCRCTable, byteview.Bytes(key))
	sum = crc32.Update(sum, stagedCRCTable, doc)
	return crc32.Update(sum, stagedCRCTable, tail[:])
}

// restore replaces key's entry with m wholesale (savepoint rollback).
func (w *txSpillSet) restore(key string, m txMutation) error {
	i, _, ok := w.find(key, w.hash(key))
	if !ok {
		return nil
	}
	e := w.entry(i)
	e.flags, e.rev = spillFlags(m.remove, m.existed), m.conflictRevision
	if err := w.storeImage(i, &e, key, m.bytes, m.remove); err != nil {
		return err
	}
	return w.writeEntry(i, e)
}

// writeData overwrites bytes of a record already appended, in the append
// buffer when they are still there.
func (w *txSpillSet) writeData(r, off uint64, b []byte) error {
	if len(w.dbuf) != 0 && r == uint64(len(w.data)-1) && off >= w.dbufAt {
		copy(w.dbuf[off-w.dbufAt:], b)
		return w.sp.err
	}
	return w.sp.writeAt(b, w.data[r].off+off)
}

// rehash moves the set into a fresh hash table of at least slots slots
// holding every entry, and releases the old one.
func (w *txSpillSet) rehash(slots uint64) error {
	for (w.count+1)*2 > slots {
		if slots > math.MaxUint64/2/txSpillSlotBytes {
			return w.sp.fail(errors.New("hash index size overflow"))
		}
		slots *= 2
	}
	old := w.table
	if err := w.allocTable(slots); err != nil {
		return err
	}
	mask := w.slots - 1
	for i := uint64(0); i < w.count; i++ {
		h := w.entry(i).hash
		pos := w.home(h)
		for {
			w.sp.touch(txSpillPageBytes)
			if _, ordinal := w.slotAt(pos); ordinal == 0 {
				break
			}
			pos = (pos + 1) & mask
		}
		w.writeSlot(pos, h, i+1)
	}
	if old.mem != nil {
		w.sp.releaseTable(old.off, old.mem)
	}
	return nil
}

// truncate drops every entry at or after ordinal n. Data bytes of dropped
// entries stay as dead space until the transaction ends.
func (w *txSpillSet) truncate(n uint64) error {
	for w.count > n {
		i := w.count - 1
		if w.table.mem != nil {
			if err := w.deleteSlot(w.entry(i).hash, i+1); err != nil {
				return err
			}
		}
		w.count--
	}
	if end := w.ebufFirst + uint64(len(w.ebuf))/txSpillEntryBytes; n < end {
		if n > w.ebufFirst {
			w.ebuf = w.ebuf[:(n-w.ebufFirst)*txSpillEntryBytes]
		} else {
			w.ebuf, w.ebufFirst = w.ebuf[:0], n
		}
	} else if len(w.ebuf) == 0 {
		w.ebufFirst = n
	}
	return nil
}

// deleteSlot removes the slot holding ordinal with backward-shift deletion,
// so no tombstones accumulate.
func (w *txSpillSet) deleteSlot(h, ordinal uint64) error {
	mask := w.slots - 1
	pos := w.home(h)
	for {
		w.sp.touch(txSpillPageBytes)
		_, slotOrdinal := w.slotAt(pos)
		if slotOrdinal == ordinal {
			break
		}
		if slotOrdinal == 0 {
			return w.sp.fail(errors.New("hash index lost an entry"))
		}
		pos = (pos + 1) & mask
	}
	hole := pos
	for next := (hole + 1) & mask; ; next = (next + 1) & mask {
		slotHash, slotOrdinal := w.slotAt(next)
		if slotOrdinal == 0 {
			break
		}
		home := w.home(slotHash)
		// Move next into hole unless its home lies cyclically in (hole, next].
		if (next-home)&mask >= (next-hole)&mask {
			w.writeSlot(hole, slotHash, slotOrdinal)
			hole = next
		}
	}
	w.writeSlot(hole, 0, 0)
	return nil
}

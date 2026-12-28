package driver

import (
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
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

type txSpillFreeBucket struct {
	size uint64
	offs []uint64
}

// txSpill is one transaction's scratch file. Its tables' spilled write sets
// allocate regions from it.
type txSpill struct {
	path    string
	file    *os.File
	end     uint64
	free    []txSpillFreeBucket
	regions []txSpillMapping
	touched uint64
	// dirty holds freed ranges that could not be punched: they hold stale
	// bytes and are cleared before reuse as a hash table.
	dirty uint64Set
	err   error
	// keep is set once the file is a committed stage: closing it then
	// leaves the file for apply or recovery to remove.
	keep bool
	// sets tracks write sets allocated on this spill so close returns any
	// unflushed append buffers to the shared pools.
	sets []*txSpillSet
}

func txSpillPath(catalog string) string {
	return catalog + txSpillSuffix + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatUint(txSpillSequence.Add(1), 10)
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
	reused := false
	for i := range s.free {
		if s.free[i].size == size && len(s.free[i].offs) > 0 {
			// A freed range was punched when it was released (releaseTable),
			// so it reads as zeros unless the file system cannot punch.
			last := len(s.free[i].offs) - 1
			off = s.free[i].offs[last]
			s.free[i].offs = s.free[i].offs[:last]
			reused = true
			break
		}
	}
	if !reused {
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
	if writable && s.dirty.has(off) {
		clear(mem)
	}
	s.dirty.delete(off)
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
	s.dirty.add(off)
}

func (s *txSpill) release(off, size uint64) {
	for i := range s.free {
		if s.free[i].size == size {
			s.free[i].offs = append(s.free[i].offs, off)
			return
		}
	}
	s.free = append(s.free, txSpillFreeBucket{size: size, offs: []uint64{off}})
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

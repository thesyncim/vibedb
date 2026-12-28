// Package spill holds a transaction's working set in a scratch file so that
// its size is limited by disk, not by the Go heap.
//
// A File is one scratch file. Log, Array and Index allocate regions from it:
//
//	Log    append-only bytes; a returned slice stays valid until Close
//	Array  fixed-width records, appended, rewritten and truncated in place
//	Index  open-addressing hash from a 64-bit hash to an ordinal
//
// Every byte is written with pwrite and read through a read-only shared
// mapping, so a full disk is a clean write error and never a fault. Mapped
// pages are trimmed back out of the resident set as reads accumulate: the
// kernel page cache, not the process, holds the working set, and the
// process's resident memory stays bounded however large the file grows.
//
// Any I/O failure poisons the File: that call and every later one return
// the error. Close removes the file. A File is not safe for concurrent use, except that reads (Get, Find)
// may run concurrently while nothing writes.
package spill

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// align is every region's file offset and length granularity: the
	// largest page size of a supported platform.
	align = 64 << 10
	// trimBytes bounds the mapped bytes read between trims of the
	// resident set. Random accesses are charged a whole page each.
	trimBytes = 32 << 20
	// logRegionMin and logRegionMax bound one Log region; a record larger
	// than logRegionMax gets a region of its own size.
	logRegionMin = 1 << 20
	logRegionMax = 1 << 30
	// arrayRegionRecords is the record count of Array region 0; region k
	// holds arrayRegionRecords<<k records, up to arrayRegionMaxBytes.
	arrayRegionRecords  = 4096
	arrayRegionMaxBytes = 1 << 30
	// indexMinSlots is the initial Index size.
	indexMinSlots = 1 << 12
	slotBytes     = 16
	// writeBufBytes is the target coalesced write buffer size for Log and Array.
	// writeBufMaxBytes caps buffers retained by spillWritePool.
	writeBufBytes    = 256 << 10
	writeBufMaxBytes = 1 << 20
)

var spillWritePool = memlife.NewBytePool(writeBufBytes, writeBufMaxBytes)

// Supported reports whether this platform can back a working set with a
// file. Callers keep their heap representation elsewhere.
const Supported = supported

// ErrUnsupported is returned by Create where Supported is false.
var ErrUnsupported = errors.New("spill: not supported on this platform")

var sequence atomic.Uint64

// pageBytes is the resident cost charged for one random access.
var pageBytes = uint64(os.Getpagesize())

// writeHook, when set by a test, replaces every pwrite.
var writeHook func(file *fileHandle, b []byte, off int64) (int, error)

// File owns one scratch descriptor. Always Close it before reuse or
// disposal. Do not copy a File after first use.
type File struct {
	file     *fileHandle
	handle   fileHandle
	end      uint64
	regions  []mapping
	touched  atomic.Uint64
	trimming atomic.Bool
	err      atomic.Pointer[error]
}

const filePrefix = "vibedb-spill-"

// mapping is one live region and the file offset it maps.
type mapping struct {
	off     uint64
	mem     []byte
	trackID uint64
}

// Create makes a scratch file in dir (os.TempDir when empty). The file is
// unlinked as soon as it is open, so it occupies disk only while the File
// lives and nothing is left behind when the process dies.
func Create(dir string) (*File, error) {
	f := new(File)
	if err := f.Create(dir); err != nil {
		return nil, err
	}
	return f, nil
}

// Create opens a fresh unlinked file in a zero or closed File. Callers must
// have finished using the old log, arrays, indexes and all borrowed data.
func (f *File) Create(dir string) error {
	if f.file != nil {
		return os.ErrExist
	}
	if !Supported {
		return ErrUnsupported
	}
	if err := f.handle.create(dir); err != nil {
		return err
	}
	f.file = &f.handle
	f.err.Store(nil)
	f.end = 0
	f.touched.Store(0)
	f.trimming.Store(false)
	return nil
}

// Err reports the error that poisoned the file, if any.
func (f *File) Err() error {
	if f == nil {
		return nil
	}
	if p := f.err.Load(); p != nil {
		return *p
	}
	return nil
}

// Size reports the file's length in bytes.
func (f *File) Size() uint64 {
	if f == nil {
		return 0
	}
	return f.end
}

// Close retires every mapping and releases the file's disk space. Slices returned by its
// structures must not be used afterwards, as addresses may be reused.
func (f *File) Close() error {
	if f == nil || f.file == nil {
		return nil
	}
	for _, region := range f.regions {
		if retireRegion(region.mem) {
			memlife.RecordFree(memlife.TagSpill, region.trackID, uint64(len(region.mem)))
		}
	}
	// Keep only small descriptor lists, never file mappings or handles.
	f.regions = resetRegions(f.regions)
	err := f.file.Close()
	f.file = nil
	return err
}

func resetRegions[T any](regions []T) []T {
	if cap(regions) > 64 {
		return nil
	}
	clear(regions)
	return regions[:0]
}

func (f *File) fail(err error) error {
	if p := f.err.Load(); p != nil {
		return *p
	}
	wrapped := fmt.Errorf("spill: %w", err)
	if f.err.CompareAndSwap(nil, &wrapped) {
		return wrapped
	}
	return *f.err.Load()
}

func (f *File) writeAt(b []byte, off uint64) error {
	if p := f.err.Load(); p != nil {
		return *p
	}
	if f.file == nil {
		return f.fail(os.ErrClosed)
	}
	for len(b) > 0 {
		var n int
		var err error
		if writeHook != nil {
			n, err = writeHook(f.file, b, int64(off))
		} else {
			n, err = f.file.WriteAt(b, int64(off))
		}
		if err != nil {
			return f.fail(err)
		}
		if n <= 0 {
			return f.fail(io.ErrShortWrite)
		}
		b, off = b[n:], off+uint64(n)
	}
	return nil
}

// region allocates and maps size fresh, zeroed bytes (a multiple of align)
// at the end of the file. Ranges are never reused, so a new region always
// reads zeros until written: the file is sparse.
func (f *File) region(size uint64) (uint64, []byte, error) {
	if p := f.err.Load(); p != nil {
		return 0, nil, *p
	}
	if f.file == nil {
		return 0, nil, f.fail(os.ErrClosed)
	}
	if size == 0 || size%align != 0 || size > math.MaxInt {
		return 0, nil, f.fail(fmt.Errorf("region of %d bytes", size))
	}
	off := f.end
	end, carry := bits.Add64(off, size, 0)
	if carry != 0 || end > math.MaxInt64 {
		return 0, nil, f.fail(errors.New("file offset overflow"))
	}
	if err := f.file.Truncate(int64(end)); err != nil {
		return 0, nil, f.fail(err)
	}
	f.end = end
	mem, err := mapRegion(f.file, off, int(size))
	if err != nil {
		return 0, nil, f.fail(err)
	}
	id := memlife.RecordAlloc(memlife.TagSpill, uint64(len(mem)))
	f.regions = append(f.regions, mapping{off: off, mem: mem, trackID: id})
	return off, mem, nil
}

// unmap retires a region nobody else references. Its file range stays
// allocated: an Index's old tables sum to less than its current one.
func (f *File) unmap(mem []byte) {
	var trackID uint64
	var found bool
	for i, region := range f.regions {
		if len(region.mem) != 0 && &region.mem[0] == &mem[0] {
			trackID = region.trackID
			found = true
			f.regions[i] = f.regions[len(f.regions)-1]
			f.regions[len(f.regions)-1] = mapping{}
			f.regions = f.regions[:len(f.regions)-1]
			break
		}
	}
	if !found {
		memlife.RecordDoubleFree(memlife.TagSpill)
		return
	}
	if retireRegion(mem) {
		memlife.RecordFree(memlife.TagSpill, trackID, uint64(len(mem)))
	}
}

// touch accounts mapped bytes read and trims the resident set once enough
// have accumulated. Trimming never invalidates a mapping.
func (f *File) touch(n uint64) {
	if f.touched.Add(n) < trimBytes {
		return
	}
	if !f.trimming.CompareAndSwap(false, true) {
		return
	}
	defer f.trimming.Store(false)
	f.touched.Store(0)
	// Only live regions of an open file are trimmed: a closed file's
	// descriptor may already name another file, and a retired region's
	// address may already back another mapping.
	if f.file == nil {
		return
	}
	for _, region := range f.regions {
		if err := trimRegion(f.file, region.off, region.mem); err != nil {
			_ = f.fail(err)
			return
		}
	}
}

func alignUp(n uint64) (uint64, bool) {
	sum, carry := bits.Add64(n, align-1, 0)
	if carry != 0 {
		return 0, false
	}
	return sum &^ (align - 1), true
}

// Ref names a Log record.
type Ref struct {
	Region uint32
	Len    uint32
	Off    uint64
}

// MaxRecordBytes is the largest Log record.
const MaxRecordBytes = math.MaxUint32

// Log is append-only bytes in a File.
type Log struct {
	file       *File
	regions    []logRegion
	bytes      uint64
	wbuf       *[]byte
	wbufRegion uint32
	wbufOff    uint64
}

type logRegion struct {
	fileOff uint64
	mem     []byte
	used    uint64
}

// NewLog returns an empty Log in f.
func NewLog(f *File) *Log { return &Log{file: f} }

// Reset starts a fresh log after all uses of the previous log have ended.
// Its old regions remain owned by their original File until Close.
// Any buffered bytes are discarded and the write buffer is returned to the pool.
func (l *Log) Reset(f *File) {
	if l.wbuf != nil {
		spillWritePool.Put(l.wbuf)
		l.wbuf = nil
	}
	*l = Log{file: f, regions: resetRegions(l.regions)}
}

// Flush writes any buffered bytes to the underlying File in a single transfer.
func (l *Log) Flush() error {
	if l.wbuf == nil || len(*l.wbuf) == 0 {
		return l.file.Err()
	}
	if l.file == nil {
		return os.ErrClosed
	}
	region := &l.regions[l.wbufRegion]
	if err := l.file.writeAt(*l.wbuf, region.fileOff+l.wbufOff); err != nil {
		return err
	}
	*l.wbuf = (*l.wbuf)[:0]
	return nil
}

// Bytes reports the record bytes appended so far.
func (l *Log) Bytes() uint64 { return l.bytes }

// Append writes b and returns its Ref. An empty b needs no space.
// Small appends are coalesced into a pooled contiguous write buffer and flushed
// when full, on region rollover, on Flush, or before Get reads back data.
func (l *Log) Append(b []byte) (Ref, error) {
	if err := l.file.Err(); err != nil {
		return Ref{}, err
	}
	if len(b) == 0 {
		return Ref{}, nil
	}
	if uint64(len(b)) > MaxRecordBytes {
		return Ref{}, l.file.fail(fmt.Errorf("record of %d bytes", len(b)))
	}
	need := uint64(len(b))
	if n := len(l.regions); n == 0 || uint64(len(l.regions[n-1].mem))-l.regions[n-1].used < need {
		if err := l.Flush(); err != nil {
			return Ref{}, err
		}
		size := uint64(logRegionMin)
		if n != 0 {
			size = min(uint64(len(l.regions[n-1].mem))*2, logRegionMax)
		}
		if need > size {
			var ok bool
			if size, ok = alignUp(need); !ok {
				return Ref{}, l.file.fail(errors.New("record size overflow"))
			}
		}
		if uint64(len(l.regions)) >= math.MaxUint32 {
			return Ref{}, l.file.fail(errors.New("too many log regions"))
		}
		off, mem, err := l.file.region(size)
		if err != nil {
			return Ref{}, err
		}
		l.regions = append(l.regions, logRegion{fileOff: off, mem: mem})
	}
	index := len(l.regions) - 1
	region := &l.regions[index]
	if need >= writeBufBytes {
		if err := l.Flush(); err != nil {
			return Ref{}, err
		}
		if err := l.file.writeAt(b, region.fileOff+region.used); err != nil {
			return Ref{}, err
		}
	} else {
		if l.wbuf == nil {
			l.wbuf = spillWritePool.Get(writeBufBytes)
		}
		if len(*l.wbuf) > 0 && (l.wbufRegion != uint32(index) || len(*l.wbuf)+len(b) > writeBufBytes) {
			if err := l.Flush(); err != nil {
				return Ref{}, err
			}
		}
		if len(*l.wbuf) == 0 {
			l.wbufRegion = uint32(index)
			l.wbufOff = region.used
		}
		*l.wbuf = append(*l.wbuf, b...)
	}
	ref := Ref{Region: uint32(index), Len: uint32(len(b)), Off: region.used}
	region.used += need
	l.bytes += need
	return ref, nil
}

// Get returns the bytes of ref. The slice is read-only and stays valid
// until the File closes.
func (l *Log) Get(ref Ref) []byte {
	if ref.Len == 0 {
		return nil
	}
	if l.wbuf != nil && len(*l.wbuf) > 0 {
		_ = l.Flush()
	}
	l.file.touch(max(uint64(ref.Len), pageBytes))
	mem := l.regions[ref.Region].mem
	return mem[ref.Off : ref.Off+uint64(ref.Len) : ref.Off+uint64(ref.Len)]
}

// Array is fixed-width records in a File.
type Array struct {
	file       *File
	width      uint64
	regions    []arrayRegion
	len        uint64
	wbuf       *[]byte
	wbufRegion uint32
	wbufOff    uint64
}

type arrayRegion struct {
	fileOff uint64
	mem     []byte
	first   uint64
	count   uint64
}

// NewArray returns an empty Array of width-byte records in f.
func NewArray(f *File, width int) *Array {
	a := new(Array)
	a.Reset(f, width)
	return a
}

// Reset starts an empty array after all uses of the previous array have ended.
// Any buffered bytes are discarded and the write buffer is returned to the pool.
func (a *Array) Reset(f *File, width int) {
	if width <= 0 || width > align {
		panic("spill: array record width out of range")
	}
	if a.wbuf != nil {
		spillWritePool.Put(a.wbuf)
		a.wbuf = nil
	}
	*a = Array{file: f, width: uint64(width), regions: resetRegions(a.regions)}
}

// Flush writes any buffered records to the underlying File in a single transfer.
func (a *Array) Flush() error {
	if a.wbuf == nil || len(*a.wbuf) == 0 {
		return a.file.Err()
	}
	if a.file == nil {
		return os.ErrClosed
	}
	region := &a.regions[a.wbufRegion]
	if err := a.file.writeAt(*a.wbuf, region.fileOff+a.wbufOff); err != nil {
		return err
	}
	*a.wbuf = (*a.wbuf)[:0]
	return nil
}

// Len reports the record count.
func (a *Array) Len() uint64 { return a.len }

func (a *Array) locateIndex(i uint64) (uint32, *arrayRegion, uint64) {
	// Regions double, so a linear scan from the end touches few of them.
	for r := len(a.regions) - 1; r >= 0; r-- {
		region := &a.regions[r]
		if i >= region.first {
			return uint32(r), region, (i - region.first) * a.width
		}
	}
	panic("spill: array index out of range")
}

func (a *Array) locate(i uint64) (*arrayRegion, uint64) {
	_, region, at := a.locateIndex(i)
	return region, at
}

// Append adds rec (exactly the record width) and returns its index.
// Records are coalesced into a pooled contiguous write buffer and flushed when
// full, on region rollover, on Flush, or before Get/Set reads back data.
func (a *Array) Append(rec []byte) (uint64, error) {
	if err := a.file.Err(); err != nil {
		return 0, err
	}
	if uint64(len(rec)) != a.width {
		return 0, a.file.fail(fmt.Errorf("record of %d bytes, want %d", len(rec), a.width))
	}
	n := len(a.regions)
	if n == 0 || a.len == a.regions[n-1].first+a.regions[n-1].count {
		if err := a.Flush(); err != nil {
			return 0, err
		}
		count := uint64(arrayRegionRecords)
		if n != 0 {
			count = a.regions[n-1].count * 2
		}
		maxCount := max(uint64(arrayRegionMaxBytes)/a.width, 1)
		count = min(count, maxCount)
		size, ok := alignUp(count * a.width)
		if !ok {
			return 0, a.file.fail(errors.New("array region overflow"))
		}
		count = size / a.width
		off, mem, err := a.file.region(size)
		if err != nil {
			return 0, err
		}
		a.regions = append(a.regions, arrayRegion{fileOff: off, mem: mem, first: a.len, count: count})
	}
	index, region, at := a.locateIndex(a.len)
	if a.width >= writeBufBytes {
		if err := a.Flush(); err != nil {
			return 0, err
		}
		if err := a.file.writeAt(rec, region.fileOff+at); err != nil {
			return 0, err
		}
	} else {
		if a.wbuf == nil {
			a.wbuf = spillWritePool.Get(writeBufBytes)
		}
		if len(*a.wbuf) > 0 && (a.wbufRegion != index || len(*a.wbuf)+len(rec) > writeBufBytes) {
			if err := a.Flush(); err != nil {
				return 0, err
			}
		}
		if len(*a.wbuf) == 0 {
			a.wbufRegion = index
			a.wbufOff = at
		}
		*a.wbuf = append(*a.wbuf, rec...)
	}
	a.len++
	return a.len - 1, nil
}

// Get returns record i. The slice is read-only and changes if Set rewrites
// the record.
func (a *Array) Get(i uint64) []byte {
	if i >= a.len {
		panic("spill: array index out of range")
	}
	if a.wbuf != nil && len(*a.wbuf) > 0 {
		_ = a.Flush()
	}
	region, at := a.locate(i)
	a.file.touch(max(a.width, pageBytes))
	return region.mem[at : at+a.width : at+a.width]
}

// Set rewrites record i.
func (a *Array) Set(i uint64, rec []byte) error {
	if i >= a.len {
		return a.file.fail(errors.New("array index out of range"))
	}
	if uint64(len(rec)) != a.width {
		return a.file.fail(fmt.Errorf("record of %d bytes, want %d", len(rec), a.width))
	}
	if err := a.Flush(); err != nil {
		return err
	}
	region, at := a.locate(i)
	return a.file.writeAt(rec, region.fileOff+at)
}

// Truncate drops every record at index n and above.
func (a *Array) Truncate(n uint64) {
	if n < a.len {
		if a.wbuf != nil && len(*a.wbuf) > 0 {
			firstBuffered := a.regions[a.wbufRegion].first + a.wbufOff/a.width
			if n <= firstBuffered {
				*a.wbuf = (*a.wbuf)[:0]
			} else {
				*a.wbuf = (*a.wbuf)[:(n-firstBuffered)*a.width]
			}
		}
		a.len = n
	}
}

// Index maps 64-bit hashes to ordinals. Several ordinals may share a hash;
// Find asks the caller which one matches.
type Index struct {
	file    *File
	fileOff uint64
	mem     []byte
	slots   uint64
	used    uint64 // live and deleted slots
	live    uint64
	slot    [slotBytes]byte
}

// NewIndex returns an empty Index in f.
func NewIndex(f *File) *Index { return &Index{file: f} }

// Reset starts an empty index after all uses of the previous index have ended.
func (x *Index) Reset(f *File) { *x = Index{file: f} }

// Len reports the live entries.
func (x *Index) Len() uint64 { return x.live }

const (
	slotEmpty   = 0
	slotDeleted = math.MaxUint64
)

func (x *Index) slotAt(i uint64) (hash, ord uint64) {
	at := i * slotBytes
	b := x.mem[at : at+slotBytes]
	return binary.LittleEndian.Uint64(b), binary.LittleEndian.Uint64(b[8:])
}

func (x *Index) writeSlot(i, hash, ord uint64) error {
	binary.LittleEndian.PutUint64(x.slot[:8], hash)
	binary.LittleEndian.PutUint64(x.slot[8:], ord)
	return x.file.writeAt(x.slot[:], x.fileOff+i*slotBytes)
}

// Find returns the ordinal stored under hash for which match reports true.
func (x *Index) Find(hash uint64, match func(ord uint64) bool) (uint64, bool) {
	if x.slots == 0 {
		return 0, false
	}
	mask := x.slots - 1
	var probes uint64
	for i := hash & mask; ; i = (i + 1) & mask {
		probes++
		h, stored := x.slotAt(i)
		switch {
		case stored == slotEmpty:
			x.file.touch(probes * pageBytes)
			return 0, false
		case stored == slotDeleted || h != hash:
			continue
		case match(stored - 1):
			x.file.touch(probes * pageBytes)
			return stored - 1, true
		}
	}
}

// Insert stores ord under hash. The caller ensures no equal entry exists.
func (x *Index) Insert(hash, ord uint64) error {
	if ord >= slotDeleted-1 {
		return x.file.fail(errors.New("index ordinal out of range"))
	}
	if (x.used+1)*2 > x.slots {
		if err := x.grow(); err != nil {
			return err
		}
	}
	mask := x.slots - 1
	for i := hash & mask; ; i = (i + 1) & mask {
		_, stored := x.slotAt(i)
		if stored == slotEmpty {
			x.used++
			x.live++
			return x.writeSlot(i, hash, ord+1)
		}
	}
}

// Delete removes the entry for ord under hash, if present.
func (x *Index) Delete(hash, ord uint64) error {
	if x.slots == 0 {
		return nil
	}
	mask := x.slots - 1
	for i := hash & mask; ; i = (i + 1) & mask {
		h, stored := x.slotAt(i)
		switch {
		case stored == slotEmpty:
			return nil
		case stored == ord+1 && h == hash:
			x.live--
			return x.writeSlot(i, 0, slotDeleted)
		}
	}
}

func (x *Index) grow() error {
	slots := uint64(indexMinSlots)
	for slots < (x.live+1)*4 {
		if slots > math.MaxUint64/2 {
			return x.file.fail(errors.New("index size overflow"))
		}
		slots *= 2
	}
	size, ok := alignUp(slots * slotBytes)
	if !ok {
		return x.file.fail(errors.New("index size overflow"))
	}
	off, mem, err := x.file.region(size)
	if err != nil {
		return err
	}
	next := Index{file: x.file, fileOff: off, mem: mem, slots: slots}
	// The new region reads zeros, so every slot starts empty. Rehash slot
	// by slot rather than staging the table on the heap.
	for i := uint64(0); i < x.slots; i++ {
		h, stored := x.slotAt(i)
		if stored == slotEmpty || stored == slotDeleted {
			continue
		}
		mask := next.slots - 1
		for j := h & mask; ; j = (j + 1) & mask {
			_, s := next.slotAt(j)
			if s == slotEmpty {
				// Reuse the old index's write buffer. The candidate stays on
				// the stack even though File.writeAt can call a test hook.
				binary.LittleEndian.PutUint64(x.slot[:8], h)
				binary.LittleEndian.PutUint64(x.slot[8:], stored)
				if err := x.file.writeAt(x.slot[:], off+j*slotBytes); err != nil {
					return err
				}
				break
			}
		}
		if i%(1<<14) == 0 {
			x.file.touch(trimBytes / 4)
		}
	}
	if x.mem != nil {
		x.file.unmap(x.mem)
	}
	x.fileOff, x.mem, x.slots, x.used = off, mem, slots, x.live
	return nil
}

func (f *fileHandle) create(dir string) error {
	if dir == "" {
		dir = os.TempDir()
	}
	if !f.openAnonymous(dir) {
		var buf [512]byte
		name := append(buf[:0], dir...)
		if len(name) == 0 || name[len(name)-1] != os.PathSeparator {
			name = append(name, os.PathSeparator)
		}
		name = append(name, filePrefix...)
		name = strconv.AppendInt(name, int64(os.Getpid()), 10)
		name = append(name, '-')
		name = strconv.AppendUint(name, sequence.Add(1), 10)
		if err := f.openScratch(name); err != nil {
			return err
		}
	}
	return nil
}

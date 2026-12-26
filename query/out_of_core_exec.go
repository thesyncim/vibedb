package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/pierrec/lz4/v4"
)

const (
	vsp1Magic0 = 'V'
	vsp1Magic1 = 'S'
	vsp1Magic2 = 'P'
	vsp1Magic3 = '1'
	vsp1Ver    = 1
	vsp1HdrLen = 32
	vsp1HdrCRC = 20 // Castagnoli CRC32C over bytes 0..19
	vsp1CRCLen = 4

	vsp1CodecRaw uint8 = 0
	vsp1CodecLZ4 uint8 = 1

	vsp1KindKV64     uint8 = 1
	vsp1KindAgg64    uint8 = 2
	vsp1KindSortI64  uint8 = 3
	vsp1KindSortGStr uint8 = 4

	// Cap single spill block size so corrupt headers can never trigger OOM
	// (safe on both 64-bit and 32-bit linux/386).
	oocMaxSpillBlockBytes = 64 << 20
	oocMinBudgetBytes     = 64 << 10
	oocDefaultBlockBytes  = 128 << 10
	oocMaxRadixDepth      = 4
)

var (
	oocCRCTable = crc32c.Table

	// ErrOOCBudgetExceeded is returned when a hard memory reservation is denied.
	ErrOOCBudgetExceeded = errors.New("query: out-of-core memory budget exceeded")
	// ErrOOCSpillCorrupt is returned when a VSP1 spill block fails magic, version,
	// header CRC32C, body CRC32C, bounds, or LZ4 validation.
	ErrOOCSpillCorrupt = errors.New("query: corrupt VSP1 spill block")
	// ErrOOCSpillTruncated is returned when a VSP1 spill block ends prematurely.
	ErrOOCSpillTruncated = errors.New("query: truncated VSP1 spill block")
	// ErrOOCClosed is returned on operations against a closed OOCSpillStore.
	ErrOOCClosed = errors.New("query: out-of-core spill store closed")
)

// --- 1. OOCMemoryBudget ------------------------------------------------------

// OOCMemoryBudget enforces a hard, lock-free atomic RAM cap across spilling
// operators (join, group-by, external sort, and spill store buffers).
type OOCMemoryBudget struct {
	used   atomic.Int64
	peak   atomic.Int64
	spills atomic.Uint64
	limit  int64
}

// NewOOCMemoryBudget creates a budget enforcing limitBytes (floored at 64 KiB).
func NewOOCMemoryBudget(limitBytes int64) *OOCMemoryBudget {
	if limitBytes < oocMinBudgetBytes {
		limitBytes = oocMinBudgetBytes
	}
	return &OOCMemoryBudget{limit: limitBytes}
}

// Limit returns the configured hard memory limit in bytes.
func (b *OOCMemoryBudget) Limit() int64 { return b.limit }

// Used returns the currently reserved byte count.
func (b *OOCMemoryBudget) Used() int64 { return b.used.Load() }

// Peak returns the high-water mark of reserved bytes observed.
func (b *OOCMemoryBudget) Peak() int64 { return b.peak.Load() }

// Spills returns the total number of spill events recorded against this budget.
func (b *OOCMemoryBudget) Spills() uint64 { return b.spills.Load() }

// ResetPeak resets Peak to the current Used count.
func (b *OOCMemoryBudget) ResetPeak() { b.peak.Store(b.used.Load()) }

// RecordSpill increments the spill counter.
func (b *OOCMemoryBudget) RecordSpill() { b.spills.Add(1) }

// Reserve atomically reserves n bytes if used+n <= limit. Returns true on success.
func (b *OOCMemoryBudget) Reserve(n int64) bool {
	if n <= 0 {
		return true
	}
	if n > b.limit {
		return false
	}
	for {
		cur := b.used.Load()
		if cur > b.limit-n {
			return false
		}
		next := cur + n
		if b.used.CompareAndSwap(cur, next) {
			for {
				p := b.peak.Load()
				if next <= p || b.peak.CompareAndSwap(p, next) {
					break
				}
			}
			return true
		}
	}
}

// Release releases n previously reserved bytes.
func (b *OOCMemoryBudget) Release(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := b.used.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if b.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

// --- 2. OOCSpillStore & VSP1 LZ4 + Castagnoli CRC32C Columnar Spill Blocks ---

// OOCSpillStats reports spill compression and temp-file lifecycle telemetry.
type OOCSpillStats struct {
	RawBytes      uint64
	StoredBytes   uint64
	BlocksWritten uint64
	BlocksRead    uint64
	FilesCreated  uint64
	FilesRemoved  uint64
	ActiveFiles   int
}

// CompressionRatio returns RawBytes / StoredBytes (0 if no bytes written).
func (s OOCSpillStats) CompressionRatio() float64 {
	if s.StoredBytes == 0 {
		return 0
	}
	return float64(s.RawBytes) / float64(s.StoredBytes)
}

// OOCSpillStore manages LZ4-compressed, Castagnoli CRC32C-authenticated VSP1
// spill files with guaranteed zero temp-file leaks on Close or error.
type OOCSpillStore struct {
	rawBytes      atomic.Uint64
	storedBytes   atomic.Uint64
	blocksWritten atomic.Uint64
	blocksRead    atomic.Uint64
	filesCreated  atomic.Uint64
	filesRemoved  atomic.Uint64

	dir    string
	budget *OOCMemoryBudget

	mu     sync.Mutex
	closed bool
	files  *bytemap.Table[*os.File]
}

// NewOOCSpillStore creates a spill store inside dir (or os.TempDir() if empty).
func NewOOCSpillStore(dir string, budget *OOCMemoryBudget) (*OOCSpillStore, error) {
	if dir == "" {
		dir = os.TempDir()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if budget == nil {
		budget = NewOOCMemoryBudget(16 << 20)
	}
	return &OOCSpillStore{
		dir:    dir,
		budget: budget,
		files:  bytemap.NewTable[*os.File](8),
	}, nil
}

// Dir returns the directory holding spill files.
func (s *OOCSpillStore) Dir() string { return s.dir }

// Budget returns the associated memory budget.
func (s *OOCSpillStore) Budget() *OOCMemoryBudget { return s.budget }

// Stats returns a snapshot of spill telemetry.
func (s *OOCSpillStore) Stats() OOCSpillStats {
	s.mu.Lock()
	active := 0
	if s.files != nil {
		active = s.files.Len()
	}
	s.mu.Unlock()
	return OOCSpillStats{
		RawBytes:      s.rawBytes.Load(),
		StoredBytes:   s.storedBytes.Load(),
		BlocksWritten: s.blocksWritten.Load(),
		BlocksRead:    s.blocksRead.Load(),
		FilesCreated:  s.filesCreated.Load(),
		FilesRemoved:  s.filesRemoved.Load(),
		ActiveFiles:   active,
	}
}

// OOCSpillFile is one sequential VSP1 spill file tracked by OOCSpillStore.
type OOCSpillFile struct {
	store  *OOCSpillStore
	path   string
	file   *os.File
	rows   uint64
	blocks uint64
	bytes  int64

	mu      sync.Mutex
	removed bool
	comp    *lz4.Compressor
	compBuf []byte
	hdrBuf  [vsp1HdrLen]byte
	crcBuf  [vsp1CRCLen]byte
}

// CreateFile creates and tracks a new unique VSP1 spill file.
func (s *OOCSpillStore) CreateFile() (*OOCSpillFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrOOCClosed
	}
	f, err := os.CreateTemp(s.dir, "ooc-spill-*.vsp1")
	if err != nil {
		return nil, err
	}
	path := f.Name()
	s.files.PutString(path, f)
	s.filesCreated.Add(1)
	return &OOCSpillFile{
		store: s,
		path:  path,
		file:  f,
	}, nil
}

// Path returns the underlying temp file path.
func (f *OOCSpillFile) Path() string { return f.path }

// Rows returns the total number of rows written to f.
func (f *OOCSpillFile) Rows() uint64 { return f.rows }

// Blocks returns the number of VSP1 blocks written to f.
func (f *OOCSpillFile) Blocks() uint64 { return f.blocks }

// SizeBytes returns the serialized byte size written to f.
func (f *OOCSpillFile) SizeBytes() int64 { return f.bytes }

type oocSpillWriteScratch struct {
	comp    lz4.Compressor
	compBuf []byte
}

// WriteBlock encodes raw as a VSP1 block (LZ4 if smaller, else raw) protected
// by header and body Castagnoli CRC32C checksums, and appends it to f.
func (f *OOCSpillFile) WriteBlock(kind uint8, rows uint32, raw []byte) error {
	if uint64(len(raw)) > oocMaxSpillBlockBytes {
		return ErrOOCSpillCorrupt
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removed || f.file == nil {
		return ErrOOCClosed
	}

	codec := vsp1CodecRaw
	payload := raw
	if len(raw) >= 64 {
		bound := lz4.CompressBlockBound(len(raw))
		if cap(f.compBuf) < bound {
			f.compBuf = make([]byte, bound)
		} else {
			f.compBuf = f.compBuf[:bound]
		}
		if f.comp == nil {
			f.comp = new(lz4.Compressor)
		}
		n, err := f.comp.CompressBlock(raw, f.compBuf)
		if err == nil && n > 0 && n < len(raw) {
			codec = vsp1CodecLZ4
			payload = f.compBuf[:n]
		}
	}
	return f.writeBlockPayloadLocked(kind, codec, rows, uint32(len(raw)), payload)
}

func (f *OOCSpillFile) writeBlockScratch(kind uint8, rows uint32, raw []byte, ws *oocSpillWriteScratch) error {
	if ws == nil {
		return f.WriteBlock(kind, rows, raw)
	}
	if uint64(len(raw)) > oocMaxSpillBlockBytes {
		return ErrOOCSpillCorrupt
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removed || f.file == nil {
		return ErrOOCClosed
	}

	codec := vsp1CodecRaw
	payload := raw
	if len(raw) >= 64 {
		bound := lz4.CompressBlockBound(len(raw))
		if cap(ws.compBuf) < bound {
			ws.compBuf = make([]byte, bound)
		} else {
			ws.compBuf = ws.compBuf[:bound]
		}
		n, err := ws.comp.CompressBlock(raw, ws.compBuf)
		if err == nil && n > 0 && n < len(raw) {
			codec = vsp1CodecLZ4
			payload = ws.compBuf[:n]
		}
	}
	return f.writeBlockPayloadLocked(kind, codec, rows, uint32(len(raw)), payload)
}

func (f *OOCSpillFile) writeBlockPayloadLocked(kind, codec uint8, rows, rawLen uint32, payload []byte) error {
	hdr := &f.hdrBuf
	clear(hdr[:])
	hdr[0], hdr[1], hdr[2], hdr[3] = vsp1Magic0, vsp1Magic1, vsp1Magic2, vsp1Magic3
	hdr[4] = vsp1Ver
	hdr[5] = kind
	hdr[6] = codec
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], rows)
	binary.LittleEndian.PutUint32(hdr[12:16], rawLen)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(payload)))
	hdrCRC := crc32.Checksum(hdr[:vsp1HdrCRC], oocCRCTable)
	binary.LittleEndian.PutUint32(hdr[20:24], hdrCRC)

	bodyCRC := crc32.Update(0, oocCRCTable, hdr[:])
	bodyCRC = crc32.Update(bodyCRC, oocCRCTable, payload)
	binary.LittleEndian.PutUint32(f.crcBuf[:], bodyCRC)

	if err := oocWriteAll(f.file, hdr[:]); err != nil {
		return err
	}
	if err := oocWriteAll(f.file, payload); err != nil {
		return err
	}
	if err := oocWriteAll(f.file, f.crcBuf[:]); err != nil {
		return err
	}

	written := int64(vsp1HdrLen) + int64(len(payload)) + int64(vsp1CRCLen)
	f.rows += uint64(rows)
	f.blocks++
	f.bytes += written
	f.store.rawBytes.Add(uint64(rawLen))
	f.store.storedBytes.Add(uint64(written))
	f.store.blocksWritten.Add(1)
	return nil
}

// OpenReader rewinds f and returns a sequential fail-closed VSP1 block reader.
func (f *OOCSpillFile) OpenReader() (*oocBlockReader, error) {
	var rd oocBlockReader
	if err := f.resetReader(&rd); err != nil {
		return nil, err
	}
	return &rd, nil
}

func (f *OOCSpillFile) resetReader(rd *oocBlockReader) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removed || f.file == nil {
		return ErrOOCClosed
	}
	if _, err := f.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	rd.file = f.file
	rd.store = f.store
	return nil
}

// Remove closes and unlinks f immediately, releasing its tracking entry.
func (f *OOCSpillFile) Remove() error {
	f.mu.Lock()
	if f.removed {
		f.mu.Unlock()
		return nil
	}
	f.removed = true
	osFile := f.file
	f.file = nil
	f.comp = nil
	f.compBuf = nil
	f.mu.Unlock()

	f.store.mu.Lock()
	_, tracked := f.store.files.DeleteString(f.path)
	f.store.mu.Unlock()

	var firstErr error
	if osFile != nil {
		if err := osFile.Close(); err != nil {
			firstErr = err
		}
	}
	if tracked {
		if err := os.Remove(f.path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		f.store.filesRemoved.Add(1)
	}
	return firstErr
}

// Close closes and removes every tracked spill file (guaranteed 0 leaks).
func (s *OOCSpillStore) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	toClose := make([]struct {
		path string
		f    *os.File
	}, 0, s.files.Len())
	s.files.Iterate(func(key []byte, f *os.File) bool {
		toClose = append(toClose, struct {
			path string
			f    *os.File
		}{string(key), f})
		return true
	})
	s.files.Reset()
	s.mu.Unlock()

	var firstErr error
	for _, entry := range toClose {
		if entry.f != nil {
			if err := entry.f.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if err := os.Remove(entry.path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		s.filesRemoved.Add(1)
	}
	return firstErr
}

type oocBlockReader struct {
	file   *os.File
	store  *OOCSpillStore
	hdrBuf [vsp1HdrLen]byte
	crcBuf [vsp1CRCLen]byte
	rawBuf []byte
	decBuf []byte
}

// ReadNext reads and strictly validates the next VSP1 block into a slice
// aliasing the reader's reusable buffers. Returns io.EOF at clean end-of-file.
func (r *oocBlockReader) ReadNext(expectedKind uint8) (rows uint32, data []byte, err error) {
	_, err = io.ReadFull(r.file, r.hdrBuf[:])
	if errors.Is(err, io.EOF) {
		return 0, nil, io.EOF
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return 0, nil, ErrOOCSpillTruncated
	}
	if err != nil {
		return 0, nil, err
	}
	hdr := r.hdrBuf[:]
	if hdr[0] != vsp1Magic0 || hdr[1] != vsp1Magic1 || hdr[2] != vsp1Magic2 || hdr[3] != vsp1Magic3 {
		return 0, nil, ErrOOCSpillCorrupt
	}
	if hdr[4] != vsp1Ver || hdr[7] != 0 {
		return 0, nil, ErrOOCSpillCorrupt
	}
	kind := hdr[5]
	codec := hdr[6]
	if (expectedKind != 0 && kind != expectedKind) || (codec != vsp1CodecRaw && codec != vsp1CodecLZ4) {
		return 0, nil, ErrOOCSpillCorrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(hdr[20:24])
	if crc32.Checksum(hdr[:vsp1HdrCRC], oocCRCTable) != wantHdrCRC {
		return 0, nil, ErrOOCSpillCorrupt
	}
	if binary.LittleEndian.Uint64(hdr[24:32]) != 0 {
		return 0, nil, ErrOOCSpillCorrupt
	}
	rows = binary.LittleEndian.Uint32(hdr[8:12])
	rawLenU := uint64(binary.LittleEndian.Uint32(hdr[12:16]))
	storedLenU := uint64(binary.LittleEndian.Uint32(hdr[16:20]))
	if rawLenU > oocMaxSpillBlockBytes || storedLenU > oocMaxSpillBlockBytes {
		return 0, nil, ErrOOCSpillCorrupt
	}
	if rawLenU > uint64(math.MaxInt32) || storedLenU > uint64(math.MaxInt32) {
		return 0, nil, ErrOOCSpillCorrupt
	}
	rawLen := int(rawLenU)
	storedLen := int(storedLenU)

	if cap(r.rawBuf) < storedLen {
		r.rawBuf = make([]byte, storedLen)
	} else {
		r.rawBuf = r.rawBuf[:storedLen]
	}
	if storedLen > 0 {
		if _, err := io.ReadFull(r.file, r.rawBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, nil, ErrOOCSpillTruncated
			}
			return 0, nil, err
		}
	}
	if _, err := io.ReadFull(r.file, r.crcBuf[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, nil, ErrOOCSpillTruncated
		}
		return 0, nil, err
	}
	bodyCRC := crc32.Update(0, oocCRCTable, hdr)
	bodyCRC = crc32.Update(bodyCRC, oocCRCTable, r.rawBuf)
	if bodyCRC != binary.LittleEndian.Uint32(r.crcBuf[:]) {
		return 0, nil, ErrOOCSpillCorrupt
	}
	r.store.blocksRead.Add(1)

	if codec == vsp1CodecRaw {
		if storedLen != rawLen {
			return 0, nil, ErrOOCSpillCorrupt
		}
		return rows, r.rawBuf, nil
	}
	if cap(r.decBuf) < rawLen {
		r.decBuf = make([]byte, rawLen)
	} else {
		r.decBuf = r.decBuf[:rawLen]
	}
	n, derr := lz4.UncompressBlock(r.rawBuf, r.decBuf)
	if derr != nil || n != rawLen {
		return 0, nil, ErrOOCSpillCorrupt
	}
	return rows, r.decBuf, nil
}

func oocWriteAll(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// --- Shared columnar codecs & hash mixing ------------------------------------

// OOCRowKV is a compact (int64 key, int64 payload) tuple for joins, group-by,
// and external sorting.
type OOCRowKV struct {
	Key int64
	Val int64
}

// OOCAggRow is the exact output row of OOCGroupBy.
type OOCAggRow struct {
	Key   int64
	Count int64
	Sum   int64
	Min   int64
	Max   int64
}

// OOCExecStats reports execution telemetry for join, group-by, or sort.
type OOCExecStats struct {
	Spilled        bool
	MaxDepth       int
	MergePasses    int
	SpillBytesRaw  uint64
	SpillBytesDisk uint64
	PeakBudgetUsed int64
	BudgetLimit    int64
	ActiveFiles    int
	RowsIn         uint64
	RowsOut        uint64
}

func oocRadixHash(key int64, level int) uint64 {
	x := uint64(key) ^ (uint64(level+1) * 0x9e3779b97f4a7c15)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func oocEncodeKVColumnar(dst []byte, keys, vals []int64) []byte {
	n := len(keys)
	need := n * 16
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	off := 0
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(keys[i]))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(vals[i]))
		off += 8
	}
	return dst
}

func oocDecodeKVColumnar(src []byte, rows uint32, keys, vals *[]int64) error {
	n := int(rows)
	if uint64(n)*16 != uint64(len(src)) {
		return ErrOOCSpillCorrupt
	}
	k := (*keys)[:0]
	v := (*vals)[:0]
	if cap(k) < n {
		k = make([]int64, n)
	} else {
		k = k[:n]
	}
	if cap(v) < n {
		v = make([]int64, n)
	} else {
		v = v[:n]
	}
	off := 0
	for i := range n {
		k[i] = int64(binary.LittleEndian.Uint64(src[off:]))
		off += 8
	}
	for i := range n {
		v[i] = int64(binary.LittleEndian.Uint64(src[off:]))
		off += 8
	}
	*keys = k
	*vals = v
	return nil
}

func oocChooseFanout(budgetLimit int64) (fanout int, partRows int) {
	// Keep all fanout build+probe write buffers comfortably inside <= 50% of budget.
	// Each buffered row = 16 bytes (key + val).
	usable := budgetLimit / 2
	fanout = 16
	if budgetLimit >= 4<<20 {
		fanout = 32
	}
	perPartBytes := usable / int64(fanout)
	// Clamp per-partition buffer between 8 KiB (512 rows) and 64 KiB (4096 rows).
	if perPartBytes > 64<<10 {
		perPartBytes = 64 << 10
	}
	if perPartBytes < 8<<10 {
		fanout = 8
		perPartBytes = usable / int64(fanout)
	}
	partRows = int(perPartBytes / 16)
	if partRows < 64 {
		partRows = 64
	}
	return fanout, partRows
}

// --- 3. OOCHashJoin (Grace / Radix + Recursive Skew Sub-Partitioning) --------

type oocKVPartBuf struct {
	file *OOCSpillFile
	keys []int64
	vals []int64
}

func (p *oocKVPartBuf) add(store *OOCSpillStore, k, v int64, limit int, kind uint8, raw *[]byte, ws *oocSpillWriteScratch) error {
	p.keys = append(p.keys, k)
	p.vals = append(p.vals, v)
	if len(p.keys) >= limit {
		return p.flush(store, kind, raw, ws)
	}
	return nil
}

func (p *oocKVPartBuf) flush(store *OOCSpillStore, kind uint8, raw *[]byte, ws *oocSpillWriteScratch) error {
	if len(p.keys) == 0 {
		return nil
	}
	if p.file == nil {
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		p.file = f
	}
	*raw = oocEncodeKVColumnar((*raw)[:0], p.keys, p.vals)
	if err := p.file.writeBlockScratch(kind, uint32(len(p.keys)), *raw, ws); err != nil {
		return err
	}
	p.keys = p.keys[:0]
	p.vals = p.vals[:0]
	return nil
}

type oocJoinScratch struct {
	bKeys []int64
	bVals []int64
	tk    []int64
	tv    []int64
	pk    []int64
	pv    []int64
	ht    oocJoinHT
	rd    oocBlockReader
	raw   []byte
	ws    oocSpillWriteScratch
}

// oocJoinHT is a pointer-free chained hash table supporting duplicate keys
// with exact multi-match parity.
type oocJoinHT struct {
	buckets []int32 // -1 = empty; else 0-based index into keys/vals/next
	keys    []int64
	vals    []int64
	next    []int32
	mask    uint64
}

func oocJoinHTBytes(n int) int64 {
	// buckets (pow2 >= 2n, 4B each) + keys (8B) + vals (8B) + next (4B) ≈ 28-36 B/row.
	sz := 16
	for sz < n*2 {
		sz <<= 1
	}
	return int64(sz)*4 + int64(n)*20
}

func (ht *oocJoinHT) build(keys, vals []int64) {
	n := len(keys)
	sz := 16
	for sz < n*2 {
		sz <<= 1
	}
	if cap(ht.buckets) < sz {
		ht.buckets = make([]int32, sz)
	} else {
		ht.buckets = ht.buckets[:sz]
	}
	for i := range sz {
		ht.buckets[i] = -1
	}
	ht.mask = uint64(sz - 1)
	ht.keys = keys
	ht.vals = vals
	if cap(ht.next) < n {
		ht.next = make([]int32, n)
	} else {
		ht.next = ht.next[:n]
	}
	for i := range n {
		b := oocRadixHash(keys[i], 0) & ht.mask
		ht.next[i] = ht.buckets[b]
		ht.buckets[b] = int32(i)
	}
}

func (ht *oocJoinHT) probe(key, probeVal int64, emit func(k, buildVal, probeVal int64)) uint64 {
	var hits uint64
	for idx := ht.buckets[oocRadixHash(key, 0)&ht.mask]; idx >= 0; idx = ht.next[idx] {
		if ht.keys[idx] == key {
			emit(key, ht.vals[idx], probeVal)
			hits++
		}
	}
	return hits
}

// OOCHashJoin executes an exact inner equi-join over buildStream and probeStream.
// When buildStream fits inside budget it executes zero-spill in RAM; otherwise
// it performs Grace/radix partitioning with recursive skew sub-partitioning
// and a bounded-RAM block-nested-loop fallback for extreme single-key skew.
func OOCHashJoin(
	store *OOCSpillStore,
	buildStream func(yield func(OOCRowKV) bool) error,
	probeStream func(yield func(OOCRowKV) bool) error,
	emit func(key, buildVal, probeVal int64),
) (st OOCExecStats, err error) {
	budget := store.budget
	st.BudgetLimit = budget.Limit()
	rawBefore := store.rawBytes.Load()
	diskBefore := store.storedBytes.Load()
	defer func() {
		st.SpillBytesRaw = store.rawBytes.Load() - rawBefore
		st.SpillBytesDisk = store.storedBytes.Load() - diskBefore
		st.PeakBudgetUsed = budget.Peak()
		st.ActiveFiles = store.Stats().ActiveFiles
	}()

	// Try in-RAM fast path strictly capped at 80% of budget (leaving headroom).
	maxFastRows := int((budget.Limit() * 4 / 5) / 36)
	if maxFastRows < 16 {
		maxFastRows = 16
	}
	fastCapBytes := oocJoinHTBytes(maxFastRows)
	var reserved int64
	releaseReserved := func() {
		if reserved > 0 {
			budget.Release(reserved)
			reserved = 0
		}
	}
	defer releaseReserved()

	bKeys := make([]int64, 0, min(maxFastRows, 1024))
	bVals := make([]int64, 0, min(maxFastRows, 1024))
	// Reserve up-front for initial slice; grow reservations strictly inside budget.
	chunkStep := 256
	spilled := false
	fanout, partRows := oocChooseFanout(budget.Limit())
	var buildParts []*OOCSpillFile
	var probeParts []*OOCSpillFile
	cleanupParts := func() {
		for _, f := range buildParts {
			if f != nil {
				_ = f.Remove()
			}
		}
		for _, f := range probeParts {
			if f != nil {
				_ = f.Remove()
			}
		}
		buildParts = nil
		probeParts = nil
	}
	defer cleanupParts()

	var jsc oocJoinScratch
	var bBufs []oocKVPartBuf
	var pBufs []oocKVPartBuf
	var partReserve int64
	initSpill := func() error {
		budget.RecordSpill()
		st.Spilled = true
		spilled = true
		// Release the in-RAM build reservation before reserving radix write
		// buffers so live tracked bytes never momentarily overshoot budget.Limit().
		releaseReserved()
		partReserve = int64(fanout) * int64(partRows) * 16
		if partReserve > budget.Limit()/2 {
			partReserve = budget.Limit() / 2
		}
		if !budget.Reserve(partReserve) {
			return ErrOOCBudgetExceeded
		}
		bBufs = make([]oocKVPartBuf, fanout)
		pBufs = make([]oocKVPartBuf, fanout)
		keySlab := make([]int64, fanout*partRows)
		valSlab := make([]int64, fanout*partRows)
		for i := range fanout {
			off := i * partRows
			bBufs[i].keys = keySlab[off : off : off+partRows]
			bBufs[i].vals = valSlab[off : off : off+partRows]
		}
		// Spill already-buffered build rows!
		mask := uint64(fanout - 1)
		for i := range bKeys {
			p := oocRadixHash(bKeys[i], 0) & mask
			if err := bBufs[p].add(store, bKeys[i], bVals[i], partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
				return err
			}
		}
		bKeys = nil
		bVals = nil
		return nil
	}

	var spillErr error
	err = buildStream(func(row OOCRowKV) bool {
		st.RowsIn++
		if spilled {
			p := oocRadixHash(row.Key, 0) & uint64(fanout-1)
			if e := bBufs[p].add(store, row.Key, row.Val, partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); e != nil {
				spillErr = e
				return false
			}
			return true
		}
		if len(bKeys) >= maxFastRows {
			if e := initSpill(); e != nil {
				spillErr = e
				return false
			}
			p := oocRadixHash(row.Key, 0) & uint64(fanout-1)
			if e := bBufs[p].add(store, row.Key, row.Val, partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); e != nil {
				spillErr = e
				return false
			}
			return true
		}
		if len(bKeys)%chunkStep == 0 {
			need := oocJoinHTBytes(len(bKeys) + chunkStep)
			if need > fastCapBytes || !budget.Reserve(need-reserved) {
				if e := initSpill(); e != nil {
					spillErr = e
					return false
				}
				p := oocRadixHash(row.Key, 0) & uint64(fanout-1)
				if e := bBufs[p].add(store, row.Key, row.Val, partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); e != nil {
					spillErr = e
					return false
				}
				return true
			}
			reserved = need
		}
		bKeys = append(bKeys, row.Key)
		bVals = append(bVals, row.Val)
		return true
	})
	if err != nil {
		if partReserve > 0 {
			budget.Release(partReserve)
		}
		return st, err
	}
	if spillErr != nil {
		if partReserve > 0 {
			budget.Release(partReserve)
		}
		return st, spillErr
	}

	// Zero-spill in-RAM fast path.
	if !spilled {
		var ht oocJoinHT
		if len(bKeys) > 0 {
			need := oocJoinHTBytes(len(bKeys))
			if need > reserved {
				if !budget.Reserve(need - reserved) {
					if e := initSpill(); e != nil {
						if partReserve > 0 {
							budget.Release(partReserve)
						}
						return st, e
					}
					goto spilledProbe
				}
				reserved = need
			}
			ht.build(bKeys, bVals)
		}
		err = probeStream(func(row OOCRowKV) bool {
			st.RowsIn++
			if len(bKeys) > 0 {
				st.RowsOut += ht.probe(row.Key, row.Val, emit)
			}
			return true
		})
		return st, err
	}

spilledProbe:
	// Flush remaining build partition buffers and reuse their slab for probe buffers.
	buildParts = make([]*OOCSpillFile, fanout)
	for i := range fanout {
		if err := bBufs[i].flush(store, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
			budget.Release(partReserve)
			return st, err
		}
		buildParts[i] = bBufs[i].file
		pBufs[i].keys = bBufs[i].keys[:0]
		pBufs[i].vals = bBufs[i].vals[:0]
		bBufs[i].keys, bBufs[i].vals = nil, nil
	}
	bBufs = nil

	// Partition probe stream into matching fanout buckets.
	mask := uint64(fanout - 1)
	var pErr error
	err = probeStream(func(row OOCRowKV) bool {
		st.RowsIn++
		p := oocRadixHash(row.Key, 0) & mask
		if buildParts[p] == nil {
			return true // free prune: empty build partition!
		}
		if e := pBufs[p].add(store, row.Key, row.Val, partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); e != nil {
			pErr = e
			return false
		}
		return true
	})
	if err != nil {
		budget.Release(partReserve)
		return st, err
	}
	if pErr != nil {
		budget.Release(partReserve)
		return st, pErr
	}
	probeParts = make([]*OOCSpillFile, fanout)
	for i := range fanout {
		if err := pBufs[i].flush(store, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
			budget.Release(partReserve)
			return st, err
		}
		probeParts[i] = pBufs[i].file
		pBufs[i].keys, pBufs[i].vals = nil, nil
	}
	pBufs = nil
	budget.Release(partReserve)
	partReserve = 0

	// Join each partition recursively (with skew sub-partitioning & BNL fallback).
	for i := range fanout {
		bf := buildParts[i]
		pf := probeParts[i]
		buildParts[i] = nil
		probeParts[i] = nil
		if bf == nil || pf == nil {
			if bf != nil {
				_ = bf.Remove()
			}
			if pf != nil {
				_ = pf.Remove()
			}
			continue
		}
		if err := oocJoinPartition(store, bf, pf, 1, emit, &st, &jsc); err != nil {
			return st, err
		}
	}
	return st, nil
}

func oocJoinPartition(
	store *OOCSpillStore,
	bf, pf *OOCSpillFile,
	level int,
	emit func(key, buildVal, probeVal int64),
	st *OOCExecStats,
	jsc *oocJoinScratch,
) error {
	defer func() {
		if bf != nil {
			_ = bf.Remove()
		}
		if pf != nil {
			_ = pf.Remove()
		}
	}()
	if level > st.MaxDepth {
		st.MaxDepth = level
	}
	budget := store.budget
	bRows := int(bf.Rows())
	need := oocJoinHTBytes(bRows)

	// Fast case: build partition fits inside budget -> load & probe in RAM.
	if bRows > 0 && need <= budget.Limit()-budget.Used() && budget.Reserve(need) {
		defer budget.Release(need)
		bKeys := jsc.bKeys[:0]
		bVals := jsc.bVals[:0]
		if cap(bKeys) < bRows {
			bKeys = make([]int64, 0, bRows)
			bVals = make([]int64, 0, bRows)
		}
		if err := bf.resetReader(&jsc.rd); err != nil {
			return err
		}
		for {
			cnt, data, rerr := jsc.rd.ReadNext(vsp1KindKV64)
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				return rerr
			}
			if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
				return err
			}
			bKeys = append(bKeys, jsc.tk...)
			bVals = append(bVals, jsc.tv...)
		}
		jsc.bKeys = bKeys
		jsc.bVals = bVals
		jsc.ht.build(bKeys, bVals)

		if err := pf.resetReader(&jsc.rd); err != nil {
			return err
		}
		for {
			cnt, data, rerr := jsc.rd.ReadNext(vsp1KindKV64)
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				return rerr
			}
			if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
				return err
			}
			for i := range jsc.tk {
				st.RowsOut += jsc.ht.probe(jsc.tk[i], jsc.tv[i], emit)
			}
		}
		return nil
	}

	// Detect extreme single-key skew or max radix depth -> bounded-RAM BNL join!
	if level >= oocMaxRadixDepth || oocIsSingleKeyFile(bf, jsc) {
		return oocBlockNestedLoopJoin(store, bf, pf, emit, st, jsc)
	}

	// Recursive radix sub-partitioning with independent hash seed at `level`.
	budget.RecordSpill()
	fanout, partRows := oocChooseFanout(budget.Limit())
	partReserve := int64(fanout) * int64(partRows) * 16
	if partReserve > budget.Limit()/2 {
		partReserve = budget.Limit() / 2
	}
	if !budget.Reserve(partReserve) {
		return oocBlockNestedLoopJoin(store, bf, pf, emit, st, jsc)
	}
	subB := make([]oocKVPartBuf, fanout)
	subP := make([]oocKVPartBuf, fanout)
	keySlab := make([]int64, fanout*partRows)
	valSlab := make([]int64, fanout*partRows)
	for i := range fanout {
		off := i * partRows
		subB[i].keys = keySlab[off : off : off+partRows]
		subB[i].vals = valSlab[off : off : off+partRows]
	}
	cleanupSub := func() {
		for i := range subB {
			if subB[i].file != nil {
				_ = subB[i].file.Remove()
			}
		}
		for i := range subP {
			if subP[i].file != nil {
				_ = subP[i].file.Remove()
			}
		}
	}
	defer cleanupSub()

	mask := uint64(fanout - 1)

	if err := bf.resetReader(&jsc.rd); err != nil {
		budget.Release(partReserve)
		return err
	}
	for {
		cnt, data, rerr := jsc.rd.ReadNext(vsp1KindKV64)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			budget.Release(partReserve)
			return rerr
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			budget.Release(partReserve)
			return err
		}
		for i := range jsc.tk {
			p := oocRadixHash(jsc.tk[i], level) & mask
			if err := subB[p].add(store, jsc.tk[i], jsc.tv[i], partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
				budget.Release(partReserve)
				return err
			}
		}
	}
	for i := range fanout {
		if err := subB[i].flush(store, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
			budget.Release(partReserve)
			return err
		}
		subP[i].keys = subB[i].keys[:0]
		subP[i].vals = subB[i].vals[:0]
		subB[i].keys, subB[i].vals = nil, nil
	}
	// Release original build file early before reading probe!
	_ = bf.Remove()
	bf = nil

	if err := pf.resetReader(&jsc.rd); err != nil {
		budget.Release(partReserve)
		return err
	}
	for {
		cnt, data, rerr := jsc.rd.ReadNext(vsp1KindKV64)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			budget.Release(partReserve)
			return rerr
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			budget.Release(partReserve)
			return err
		}
		for i := range jsc.tk {
			p := oocRadixHash(jsc.tk[i], level) & mask
			if subB[p].file == nil {
				continue
			}
			if err := subP[p].add(store, jsc.tk[i], jsc.tv[i], partRows, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
				budget.Release(partReserve)
				return err
			}
		}
	}
	for i := range fanout {
		if err := subP[i].flush(store, vsp1KindKV64, &jsc.raw, &jsc.ws); err != nil {
			budget.Release(partReserve)
			return err
		}
		subP[i].keys, subP[i].vals = nil, nil
	}
	_ = pf.Remove()
	pf = nil
	budget.Release(partReserve)

	for i := range fanout {
		sbf := subB[i].file
		spf := subP[i].file
		subB[i].file = nil
		subP[i].file = nil
		if sbf == nil || spf == nil {
			if sbf != nil {
				_ = sbf.Remove()
			}
			if spf != nil {
				_ = spf.Remove()
			}
			continue
		}
		if err := oocJoinPartition(store, sbf, spf, level+1, emit, st, jsc); err != nil {
			return err
		}
	}
	return nil
}

func oocIsSingleKeyFile(bf *OOCSpillFile, jsc *oocJoinScratch) bool {
	if err := bf.resetReader(&jsc.rd); err != nil {
		return false
	}
	first := true
	var key0 int64
	for {
		cnt, data, rerr := jsc.rd.ReadNext(vsp1KindKV64)
		if errors.Is(rerr, io.EOF) {
			return true
		}
		if rerr != nil {
			return false
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			return false
		}
		for _, k := range jsc.tk {
			if first {
				key0 = k
				first = false
			} else if k != key0 {
				return false
			}
		}
	}
}

func oocBlockNestedLoopJoin(
	store *OOCSpillStore,
	bf, pf *OOCSpillFile,
	emit func(key, buildVal, probeVal int64),
	st *OOCExecStats,
	jsc *oocJoinScratch,
) error {
	budget := store.budget
	chunkRows := max(64, int((budget.Limit()/2)/36))
	chunkBytes := oocJoinHTBytes(chunkRows)
	if !budget.Reserve(chunkBytes) {
		return ErrOOCBudgetExceeded
	}
	defer budget.Release(chunkBytes)

	if err := bf.resetReader(&jsc.rd); err != nil {
		return err
	}
	cKeys := jsc.bKeys[:0]
	cVals := jsc.bVals[:0]
	if cap(cKeys) < chunkRows {
		cKeys = make([]int64, 0, chunkRows)
		cVals = make([]int64, 0, chunkRows)
	}
	var pRD oocBlockReader

	flushChunk := func() error {
		if len(cKeys) == 0 {
			return nil
		}
		jsc.ht.build(cKeys, cVals)
		if perr := pf.resetReader(&pRD); perr != nil {
			return perr
		}
		for {
			pc, pdata, prerr := pRD.ReadNext(vsp1KindKV64)
			if errors.Is(prerr, io.EOF) {
				break
			}
			if prerr != nil {
				return prerr
			}
			if err := oocDecodeKVColumnar(pdata, pc, &jsc.pk, &jsc.pv); err != nil {
				return err
			}
			for i := range jsc.pk {
				st.RowsOut += jsc.ht.probe(jsc.pk[i], jsc.pv[i], emit)
			}
		}
		cKeys = cKeys[:0]
		cVals = cVals[:0]
		return nil
	}

	for {
		cnt, data, rerr := jsc.rd.ReadNext(vsp1KindKV64)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			return err
		}
		for i := range jsc.tk {
			cKeys = append(cKeys, jsc.tk[i])
			cVals = append(cVals, jsc.tv[i])
			if len(cKeys) >= chunkRows {
				if err := flushChunk(); err != nil {
					return err
				}
			}
		}
	}
	jsc.bKeys = cKeys[:0]
	jsc.bVals = cVals[:0]
	return flushChunk()
}

// --- 4. OOCGroupBy (Radix Spill + Recursive Sub-Partitioning) ----------------

type oocAggSlot struct {
	key  int64
	cnt  int64
	sum  int64
	min  int64
	max  int64
	used bool
}

type oocAggHT struct {
	slots []oocAggSlot
	mask  uint64
	count int
}

const oocAggSlotBytes = 48

func newOOCAggHT(capHint int) oocAggHT {
	sz := 32
	for sz < capHint*2 {
		sz <<= 1
	}
	return oocAggHT{
		slots: make([]oocAggSlot, sz),
		mask:  uint64(sz - 1),
	}
}

func (ht *oocAggHT) merge(key, cnt, sum, minV, maxV int64, level int) bool {
	if (ht.count+1)*10 >= len(ht.slots)*7 {
		return false // full -> caller must grow or spill
	}
	idx := oocRadixHash(key, level) & ht.mask
	for {
		s := &ht.slots[idx]
		if !s.used {
			*s = oocAggSlot{key: key, cnt: cnt, sum: sum, min: minV, max: maxV, used: true}
			ht.count++
			return true
		}
		if s.key == key {
			s.cnt += cnt
			s.sum += sum
			if minV < s.min {
				s.min = minV
			}
			if maxV > s.max {
				s.max = maxV
			}
			return true
		}
		idx = (idx + 1) & ht.mask
	}
}

func oocEncodeAggColumnar(dst []byte, rows []OOCAggRow) []byte {
	n := len(rows)
	need := n * 40
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	off := 0
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Key))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Count))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Sum))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Min))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Max))
		off += 8
	}
	return dst
}

func oocDecodeAggColumnar(src []byte, rows uint32, dst *[]OOCAggRow) error {
	n := int(rows)
	if uint64(n)*40 != uint64(len(src)) {
		return ErrOOCSpillCorrupt
	}
	out := (*dst)[:0]
	if cap(out) < n {
		out = make([]OOCAggRow, n)
	} else {
		out = out[:n]
	}
	kOff, cOff, sOff, mnOff, mxOff := 0, n*8, n*16, n*24, n*32
	for i := range n {
		out[i] = OOCAggRow{
			Key:   int64(binary.LittleEndian.Uint64(src[kOff+i*8:])),
			Count: int64(binary.LittleEndian.Uint64(src[cOff+i*8:])),
			Sum:   int64(binary.LittleEndian.Uint64(src[sOff+i*8:])),
			Min:   int64(binary.LittleEndian.Uint64(src[mnOff+i*8:])),
			Max:   int64(binary.LittleEndian.Uint64(src[mxOff+i*8:])),
		}
	}
	*dst = out
	return nil
}

type oocAggPartBuf struct {
	file *OOCSpillFile
	rows []OOCAggRow
}

func (p *oocAggPartBuf) add(store *OOCSpillStore, row OOCAggRow, limit int, raw *[]byte, ws *oocSpillWriteScratch) error {
	p.rows = append(p.rows, row)
	if len(p.rows) >= limit {
		return p.flush(store, raw, ws)
	}
	return nil
}

func (p *oocAggPartBuf) flush(store *OOCSpillStore, raw *[]byte, ws *oocSpillWriteScratch) error {
	if len(p.rows) == 0 {
		return nil
	}
	if p.file == nil {
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		p.file = f
	}
	*raw = oocEncodeAggColumnar((*raw)[:0], p.rows)
	if err := p.file.writeBlockScratch(vsp1KindAgg64, uint32(len(p.rows)), *raw, ws); err != nil {
		return err
	}
	p.rows = p.rows[:0]
	return nil
}

type oocGroupByScratch struct {
	slots []oocAggSlot
	batch []OOCAggRow
	rd    oocBlockReader
	raw   []byte
	ws    oocSpillWriteScratch
}

func (g *oocGroupByScratch) takeSlots(sz int) []oocAggSlot {
	if cap(g.slots) < sz {
		g.slots = make([]oocAggSlot, sz)
	} else {
		g.slots = g.slots[:sz]
		clear(g.slots)
	}
	return g.slots
}

// OOCGroupBy computes exact COUNT/SUM/MIN/MAX grouped by Key strictly within
// store.Budget(). Uses a zero-spill in-RAM hash table fast path when distinct
// keys fit; spills partial aggregates into radix partitions with recursive
// skew sub-partitioning otherwise.
func OOCGroupBy(
	store *OOCSpillStore,
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCAggRow),
) (st OOCExecStats, err error) {
	budget := store.budget
	st.BudgetLimit = budget.Limit()
	rawBefore := store.rawBytes.Load()
	diskBefore := store.storedBytes.Load()
	defer func() {
		st.SpillBytesRaw = store.rawBytes.Load() - rawBefore
		st.SpillBytesDisk = store.storedBytes.Load() - diskBefore
		st.PeakBudgetUsed = budget.Peak()
		st.ActiveFiles = store.Stats().ActiveFiles
	}()

	// Reserve up to 75% of budget for the initial hash table (leaves room for spill buffers).
	maxSlots := int((budget.Limit() * 3 / 4) / oocAggSlotBytes)
	sz := 64
	for sz*2 <= maxSlots {
		sz <<= 1
	}
	if sz > maxSlots {
		sz = 64
	}
	htBytes := int64(sz) * oocAggSlotBytes
	if !budget.Reserve(htBytes) {
		return st, ErrOOCBudgetExceeded
	}
	var gsc oocGroupByScratch
	ht := oocAggHT{
		slots: gsc.takeSlots(sz),
		mask:  uint64(sz - 1),
	}
	htHeld := true
	releaseHT := func() {
		if htHeld {
			budget.Release(htBytes)
			ht.slots = nil
			htHeld = false
		}
	}
	defer releaseHT()

	spilled := false
	fanout := 32
	if budget.Limit() < 2<<20 {
		fanout = 16
	}
	partLimit := max(32, int((budget.Limit()/2)/int64(fanout)/40))
	var parts []oocAggPartBuf
	cleanupParts := func() {
		for i := range parts {
			if parts[i].file != nil {
				_ = parts[i].file.Remove()
			}
		}
	}
	defer cleanupParts()

	mask := uint64(fanout - 1)
	var partReserve int64
	flushHTToSpill := func() error {
		budget.RecordSpill()
		if !spilled {
			spilled = true
			st.Spilled = true
			// Release HT reservation first so spill buffers stay strictly under cap.
			partReserve = int64(fanout) * int64(partLimit) * 40
			if partReserve > budget.Limit()/2 {
				partReserve = budget.Limit() / 2
			}
			parts = make([]oocAggPartBuf, fanout)
			rowSlab := make([]OOCAggRow, fanout*partLimit)
			for i := range fanout {
				off := i * partLimit
				parts[i].rows = rowSlab[off : off : off+partLimit]
			}
		}
		for i := range ht.slots {
			s := &ht.slots[i]
			if !s.used {
				continue
			}
			p := oocRadixHash(s.key, 0) & mask
			if err := parts[p].add(store, OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max}, partLimit, &gsc.raw, &gsc.ws); err != nil {
				return err
			}
			*s = oocAggSlot{}
		}
		ht.count = 0
		return nil
	}

	var spErr error
	err = stream(func(row OOCRowKV) bool {
		st.RowsIn++
		if !ht.merge(row.Key, 1, row.Val, row.Val, row.Val, 0) {
			if e := flushHTToSpill(); e != nil {
				spErr = e
				return false
			}
			// Retry into freshly emptied combining table.
			_ = ht.merge(row.Key, 1, row.Val, row.Val, row.Val, 0)
		}
		return true
	})
	if err != nil {
		return st, err
	}
	if spErr != nil {
		return st, spErr
	}

	// Zero-spill fast path!
	if !spilled {
		for i := range ht.slots {
			s := &ht.slots[i]
			if s.used {
				emit(OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max})
				st.RowsOut++
			}
		}
		return st, nil
	}

	// Flush final combining HT entries into radix partitions, then release HT.
	if err := flushHTToSpill(); err != nil {
		return st, err
	}
	releaseHT()
	for i := range fanout {
		if err := parts[i].flush(store, &gsc.raw, &gsc.ws); err != nil {
			return st, err
		}
		parts[i].rows = nil
	}

	for i := range fanout {
		f := parts[i].file
		parts[i].file = nil
		if f == nil {
			continue
		}
		if err := oocGroupByPartition(store, f, 1, emit, &st, &gsc); err != nil {
			return st, err
		}
	}
	return st, nil
}

func oocGroupByPartition(
	store *OOCSpillStore,
	f *OOCSpillFile,
	level int,
	emit func(OOCAggRow),
	st *OOCExecStats,
	gsc *oocGroupByScratch,
) error {
	defer func() {
		if f != nil {
			_ = f.Remove()
		}
	}()
	if level > st.MaxDepth {
		st.MaxDepth = level
	}
	budget := store.budget
	maxSlots := int((budget.Limit() * 3 / 4) / oocAggSlotBytes)
	sz := 64
	for sz*2 <= maxSlots {
		sz <<= 1
	}
	if sz > maxSlots {
		sz = 64
	}
	htBytes := int64(sz) * oocAggSlotBytes
	if !budget.Reserve(htBytes) {
		return ErrOOCBudgetExceeded
	}
	ht := oocAggHT{
		slots: gsc.takeSlots(sz),
		mask:  uint64(sz - 1),
	}
	htHeld := true
	releaseHT := func() {
		if htHeld {
			budget.Release(htBytes)
			ht.slots = nil
			htHeld = false
		}
	}
	defer releaseHT()

	var subParts []oocAggPartBuf
	spilled := false
	fanout := 16
	mask := uint64(fanout - 1)
	partLimit := max(32, int((budget.Limit()/2)/int64(fanout)/40))
	defer func() {
		for i := range subParts {
			if subParts[i].file != nil {
				_ = subParts[i].file.Remove()
			}
		}
	}()

	flushSub := func() error {
		budget.RecordSpill()
		if !spilled {
			spilled = true
			subParts = make([]oocAggPartBuf, fanout)
			rowSlab := make([]OOCAggRow, fanout*partLimit)
			for i := range fanout {
				off := i * partLimit
				subParts[i].rows = rowSlab[off : off : off+partLimit]
			}
		}
		for i := range ht.slots {
			s := &ht.slots[i]
			if !s.used {
				continue
			}
			p := oocRadixHash(s.key, level) & mask
			if err := subParts[p].add(store, OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max}, partLimit, &gsc.raw, &gsc.ws); err != nil {
				return err
			}
			*s = oocAggSlot{}
		}
		ht.count = 0
		return nil
	}

	if err := f.resetReader(&gsc.rd); err != nil {
		return err
	}
	for {
		cnt, data, rerr := gsc.rd.ReadNext(vsp1KindAgg64)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
		if err := oocDecodeAggColumnar(data, cnt, &gsc.batch); err != nil {
			return err
		}
		for _, ar := range gsc.batch {
			if !ht.merge(ar.Key, ar.Count, ar.Sum, ar.Min, ar.Max, level) {
				if err := flushSub(); err != nil {
					return err
				}
				_ = ht.merge(ar.Key, ar.Count, ar.Sum, ar.Min, ar.Max, level)
			}
		}
	}
	_ = f.Remove()
	f = nil

	if !spilled {
		for i := range ht.slots {
			s := &ht.slots[i]
			if s.used {
				emit(OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max})
				st.RowsOut++
			}
		}
		return nil
	}
	if err := flushSub(); err != nil {
		return err
	}
	releaseHT()
	for i := range fanout {
		if err := subParts[i].flush(store, &gsc.raw, &gsc.ws); err != nil {
			return err
		}
		subParts[i].rows = nil
	}
	for i := range fanout {
		sf := subParts[i].file
		subParts[i].file = nil
		if sf == nil {
			continue
		}
		if err := oocGroupByPartition(store, sf, level+1, emit, st, gsc); err != nil {
			return err
		}
	}
	return nil
}

// --- 5. OOCExternalSort (int64 & German Strings + K-Way Loser-Tree Merge) ----

// OOCGermanRow pairs a German-style prefix-normalized string key with an int64
// payload value. Comparing Prefix4 resolves ~98% of string compares in 1 CPU
// instruction before touching full UTF-8 bytes.
type OOCGermanRow struct {
	Prefix4 uint32 // big-endian first 4 bytes (zero-padded)
	Key     string
	Val     int64
}

// MakeOOCGermanRow builds an OOCGermanRow computing the normalized big-endian Prefix4.
func MakeOOCGermanRow(key string, val int64) OOCGermanRow {
	var p [4]byte
	copy(p[:], key)
	return OOCGermanRow{
		Prefix4: binary.BigEndian.Uint32(p[:]),
		Key:     key,
		Val:     val,
	}
}

func compareOOCGermanRow(a, b OOCGermanRow) int {
	if a.Prefix4 != b.Prefix4 {
		if a.Prefix4 < b.Prefix4 {
			return -1
		}
		return 1
	}
	if c := bytes.Compare([]byte(a.Key), []byte(b.Key)); c != 0 {
		return c
	}
	if a.Val < b.Val {
		return -1
	}
	if a.Val > b.Val {
		return 1
	}
	return 0
}

func oocEncodeGStrColumnar(dst []byte, rows []OOCGermanRow) []byte {
	n := len(rows)
	strBytes := 0
	for i := range n {
		strBytes += len(rows[i].Key)
	}
	// Layout: len(u32)[n] | prefix4(u32)[n] | val(i64)[n] | strBytes
	need := n*16 + strBytes
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	lOff, pOff, vOff, sOff := 0, n*4, n*8, n*16
	for i := range n {
		binary.LittleEndian.PutUint32(dst[lOff+i*4:], uint32(len(rows[i].Key)))
		binary.LittleEndian.PutUint32(dst[pOff+i*4:], rows[i].Prefix4)
		binary.LittleEndian.PutUint64(dst[vOff+i*8:], uint64(rows[i].Val))
		sOff += copy(dst[sOff:], rows[i].Key)
	}
	return dst
}

func oocDecodeGStrColumnar(src []byte, rows uint32, dst *[]OOCGermanRow) error {
	n := int(rows)
	hdr := uint64(n) * 16
	if hdr > uint64(len(src)) {
		return ErrOOCSpillCorrupt
	}
	out := (*dst)[:0]
	if cap(out) < n {
		out = make([]OOCGermanRow, n)
	} else {
		out = out[:n]
	}
	lOff, pOff, vOff, sOff := 0, n*4, n*8, int(hdr)
	for i := range n {
		sLen := int(binary.LittleEndian.Uint32(src[lOff+i*4:]))
		if sLen < 0 || sOff+sLen > len(src) {
			return ErrOOCSpillCorrupt
		}
		out[i] = OOCGermanRow{
			Prefix4: binary.LittleEndian.Uint32(src[pOff+i*4:]),
			Key:     string(src[sOff : sOff+sLen]),
			Val:     int64(binary.LittleEndian.Uint64(src[vOff+i*8:])),
		}
		sOff += sLen
	}
	if sOff != len(src) {
		return ErrOOCSpillCorrupt
	}
	*dst = out
	return nil
}

// oocLoserTree is a power-of-two Knuth tournament loser tree for O(log k)
// k-way streaming merge (tree[0] holds the current winner index; -1 represents
// an exhausted run that always loses). Zero rebuilds needed on exhaustion.
type oocLoserTree struct {
	tree []int
	less func(i, j int) bool
	k    int
	m    int // smallest power of 2 >= k
}

func newOOCLoserTree(k int, less func(i, j int) bool) oocLoserTree {
	m := 1
	for m < k {
		m <<= 1
	}
	lt := oocLoserTree{
		tree: make([]int, m),
		less: less,
		k:    k,
		m:    m,
	}
	for i := range m {
		lt.tree[i] = -1
	}
	return lt
}

func (lt *oocLoserTree) init(active []bool) {
	if lt.k == 0 {
		lt.tree[0] = -1
		return
	}
	if lt.k == 1 {
		if active[0] {
			lt.tree[0] = 0
		} else {
			lt.tree[0] = -1
		}
		return
	}
	w := make([]int, lt.m*2)
	for i := range lt.m {
		if i < lt.k && active[i] {
			w[lt.m+i] = i
		} else {
			w[lt.m+i] = -1
		}
	}
	for p := lt.m - 1; p >= 1; p-- {
		a, b := w[p*2], w[p*2+1]
		if a == -1 {
			w[p] = b
			lt.tree[p] = -1
		} else if b == -1 {
			w[p] = a
			lt.tree[p] = -1
		} else if lt.less(a, b) {
			w[p] = a
			lt.tree[p] = b
		} else {
			w[p] = b
			lt.tree[p] = a
		}
	}
	lt.tree[0] = w[1]
}

func (lt *oocLoserTree) adjust(s int, isActive bool) {
	winner := -1
	if isActive {
		winner = s
	}
	if lt.k <= 1 {
		lt.tree[0] = winner
		return
	}
	t := (s + lt.m) >> 1
	for t > 0 {
		occ := lt.tree[t]
		if winner == -1 || (occ != -1 && lt.less(occ, winner)) {
			winner, lt.tree[t] = occ, winner
		}
		t >>= 1
	}
	lt.tree[0] = winner
}

func (lt *oocLoserTree) winner() int {
	if len(lt.tree) == 0 {
		return -1
	}
	return lt.tree[0]
}

// OOCExternalSortInt64 sorts an arbitrary-size stream of OOCRowKV ascending by
// (Key, Val) strictly inside store.Budget(), using a zero-spill fast path for
// single runs and multi-pass k-way loser-tree merge over VSP1 runs otherwise.
func OOCExternalSortInt64(
	store *OOCSpillStore,
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCRowKV),
) (st OOCExecStats, err error) {
	budget := store.budget
	st.BudgetLimit = budget.Limit()
	rawBefore := store.rawBytes.Load()
	diskBefore := store.storedBytes.Load()
	defer func() {
		st.SpillBytesRaw = store.rawBytes.Load() - rawBefore
		st.SpillBytesDisk = store.storedBytes.Load() - diskBefore
		st.PeakBudgetUsed = budget.Peak()
		st.ActiveFiles = store.Stats().ActiveFiles
	}()

	runRows := max(128, int((budget.Limit()*3/4)/16))
	runBytes := int64(runRows) * 16
	if !budget.Reserve(runBytes) {
		return st, ErrOOCBudgetExceeded
	}
	runHeld := true
	releaseRun := func() {
		if runHeld {
			budget.Release(runBytes)
			runHeld = false
		}
	}
	defer releaseRun()

	buf := make([]OOCRowKV, 0, runRows)
	var runs []*OOCSpillFile
	defer func() {
		for _, f := range runs {
			if f != nil {
				_ = f.Remove()
			}
		}
	}()

	sortBuf := func() {
		slices.SortFunc(buf, func(a, b OOCRowKV) int {
			if a.Key != b.Key {
				if a.Key < b.Key {
					return -1
				}
				return 1
			}
			if a.Val < b.Val {
				return -1
			}
			if a.Val > b.Val {
				return 1
			}
			return 0
		})
	}
	var ws oocSpillWriteScratch
	var runKS, runVS []int64
	var runRaw []byte
	flushRun := func() error {
		if len(buf) == 0 {
			return nil
		}
		budget.RecordSpill()
		st.Spilled = true
		sortBuf()
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		const blockRows = 4096
		for s := 0; s < len(buf); s += blockRows {
			e := min(s+blockRows, len(buf))
			n := e - s
			runKS = runKS[:0]
			runVS = runVS[:0]
			for i := s; i < e; i++ {
				runKS = append(runKS, buf[i].Key)
				runVS = append(runVS, buf[i].Val)
			}
			runRaw = oocEncodeKVColumnar(runRaw[:0], runKS, runVS)
			if err := f.writeBlockScratch(vsp1KindSortI64, uint32(n), runRaw, &ws); err != nil {
				_ = f.Remove()
				return err
			}
		}
		runs = append(runs, f)
		buf = buf[:0]
		return nil
	}

	var spErr error
	err = stream(func(row OOCRowKV) bool {
		st.RowsIn++
		buf = append(buf, row)
		if len(buf) >= runRows {
			if e := flushRun(); e != nil {
				spErr = e
				return false
			}
		}
		return true
	})
	if err != nil {
		return st, err
	}
	if spErr != nil {
		return st, spErr
	}

	// Single-run zero-spill fast path.
	if !st.Spilled {
		sortBuf()
		for _, r := range buf {
			emit(r)
			st.RowsOut++
		}
		return st, nil
	}

	if err := flushRun(); err != nil {
		return st, err
	}
	buf = nil
	releaseRun()

	// Multi-pass k-way loser-tree merge strictly within budget.
	maxFanIn := max(2, min(64, int(budget.Limit()/(oocDefaultBlockBytes))))
	for len(runs) > maxFanIn {
		st.MergePasses++
		group := runs[:maxFanIn]
		runs = runs[maxFanIn:]
		outFile, err := store.CreateFile()
		if err != nil {
			for _, f := range group {
				_ = f.Remove()
			}
			return st, err
		}
		const blockRows = 4096
		runKS = runKS[:0]
		runVS = runVS[:0]
		var wErr error
		mErr := oocMergeKVRuns(store, group, func(r OOCRowKV) {
			if wErr != nil {
				return
			}
			runKS = append(runKS, r.Key)
			runVS = append(runVS, r.Val)
			if len(runKS) >= blockRows {
				runRaw = oocEncodeKVColumnar(runRaw[:0], runKS, runVS)
				wErr = outFile.writeBlockScratch(vsp1KindSortI64, uint32(len(runKS)), runRaw, &ws)
				runKS = runKS[:0]
				runVS = runVS[:0]
			}
		})
		for _, f := range group {
			_ = f.Remove()
		}
		if mErr != nil || wErr != nil {
			_ = outFile.Remove()
			if mErr != nil {
				return st, mErr
			}
			return st, wErr
		}
		if len(runKS) > 0 {
			runRaw = oocEncodeKVColumnar(runRaw[:0], runKS, runVS)
			if err := outFile.writeBlockScratch(vsp1KindSortI64, uint32(len(runKS)), runRaw, &ws); err != nil {
				_ = outFile.Remove()
				return st, err
			}
		}
		runs = append(runs, outFile)
	}

	st.MergePasses++
	mErr := oocMergeKVRuns(store, runs, func(r OOCRowKV) {
		emit(r)
		st.RowsOut++
	})
	for i, f := range runs {
		if f != nil {
			_ = f.Remove()
			runs[i] = nil
		}
	}
	return st, mErr
}

func oocMergeKVRuns(store *OOCSpillStore, runs []*OOCSpillFile, emit func(OOCRowKV)) error {
	k := len(runs)
	if k == 0 {
		return nil
	}
	type runCursor struct {
		rd   oocBlockReader
		keys []int64
		vals []int64
		pos  int
		done bool
	}
	mem := int64(k) * 64 << 10
	if mem > store.budget.Limit() {
		mem = store.budget.Limit()
	}
	if !store.budget.Reserve(mem) {
		return ErrOOCBudgetExceeded
	}
	defer store.budget.Release(mem)

	cursors := make([]runCursor, k)
	active := make([]bool, k)
	refill := func(i int) error {
		c := &cursors[i]
		cnt, data, err := c.rd.ReadNext(vsp1KindSortI64)
		if errors.Is(err, io.EOF) {
			c.done = true
			active[i] = false
			return nil
		}
		if err != nil {
			return err
		}
		if err := oocDecodeKVColumnar(data, cnt, &c.keys, &c.vals); err != nil {
			return err
		}
		c.pos = 0
		active[i] = len(c.keys) > 0
		c.done = !active[i]
		return nil
	}
	for i, f := range runs {
		if err := f.resetReader(&cursors[i].rd); err != nil {
			return err
		}
		if err := refill(i); err != nil {
			return err
		}
	}

	// Standard Knuth loser tree over current head of each active run.
	lt := newOOCLoserTree(k, func(i, j int) bool {
		ci, cj := &cursors[i], &cursors[j]
		ki, kj := ci.keys[ci.pos], cj.keys[cj.pos]
		if ki != kj {
			return ki < kj
		}
		return ci.vals[ci.pos] < cj.vals[cj.pos]
	})
	lt.init(active)

	for {
		w := lt.winner()
		if w < 0 {
			return nil
		}
		c := &cursors[w]
		emit(OOCRowKV{Key: c.keys[c.pos], Val: c.vals[c.pos]})
		c.pos++
		if c.pos >= len(c.keys) {
			if err := refill(w); err != nil {
				return err
			}
			if c.done {
				lt.adjust(w, false)
				continue
			}
		}
		lt.adjust(w, true)
	}
}

// OOCExternalSortGermanStrings sorts an arbitrary-size stream of prefix-normalized
// German strings strictly inside store.Budget(), using VSP1 runs and a k-way
// loser-tree streaming merge.
func OOCExternalSortGermanStrings(
	store *OOCSpillStore,
	stream func(yield func(OOCGermanRow) bool) error,
	emit func(OOCGermanRow),
) (st OOCExecStats, err error) {
	budget := store.budget
	st.BudgetLimit = budget.Limit()
	rawBefore := store.rawBytes.Load()
	diskBefore := store.storedBytes.Load()
	defer func() {
		st.SpillBytesRaw = store.rawBytes.Load() - rawBefore
		st.SpillBytesDisk = store.storedBytes.Load() - diskBefore
		st.PeakBudgetUsed = budget.Peak()
		st.ActiveFiles = store.Stats().ActiveFiles
	}()

	runLimitBytes := (budget.Limit() * 3) / 4
	if !budget.Reserve(runLimitBytes) {
		return st, ErrOOCBudgetExceeded
	}
	runHeld := true
	releaseRun := func() {
		if runHeld {
			budget.Release(runLimitBytes)
			runHeld = false
		}
	}
	defer releaseRun()

	buf := make([]OOCGermanRow, 0, 1024)
	var bufBytes int64
	var runs []*OOCSpillFile
	defer func() {
		for _, f := range runs {
			if f != nil {
				_ = f.Remove()
			}
		}
	}()

	var ws oocSpillWriteScratch
	var runRaw []byte
	flushRun := func() error {
		if len(buf) == 0 {
			return nil
		}
		budget.RecordSpill()
		st.Spilled = true
		slices.SortFunc(buf, compareOOCGermanRow)
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		const blockRows = 2048
		for s := 0; s < len(buf); s += blockRows {
			e := min(s+blockRows, len(buf))
			runRaw = oocEncodeGStrColumnar(runRaw[:0], buf[s:e])
			if err := f.writeBlockScratch(vsp1KindSortGStr, uint32(e-s), runRaw, &ws); err != nil {
				_ = f.Remove()
				return err
			}
		}
		runs = append(runs, f)
		buf = buf[:0]
		bufBytes = 0
		return nil
	}

	var spErr error
	err = stream(func(row OOCGermanRow) bool {
		st.RowsIn++
		est := int64(32 + len(row.Key))
		if len(buf) > 0 && bufBytes+est > runLimitBytes {
			if e := flushRun(); e != nil {
				spErr = e
				return false
			}
		}
		buf = append(buf, row)
		bufBytes += est
		return true
	})
	if err != nil {
		return st, err
	}
	if spErr != nil {
		return st, spErr
	}

	if !st.Spilled {
		slices.SortFunc(buf, compareOOCGermanRow)
		for _, r := range buf {
			emit(r)
			st.RowsOut++
		}
		return st, nil
	}

	if err := flushRun(); err != nil {
		return st, err
	}
	buf = nil
	releaseRun()

	maxFanIn := max(2, min(48, int(budget.Limit()/oocDefaultBlockBytes)))
	for len(runs) > maxFanIn {
		st.MergePasses++
		group := runs[:maxFanIn]
		runs = runs[maxFanIn:]
		outFile, err := store.CreateFile()
		if err != nil {
			for _, f := range group {
				_ = f.Remove()
			}
			return st, err
		}
		var chunk []OOCGermanRow
		var wErr error
		mErr := oocMergeGStrRuns(store, group, func(r OOCGermanRow) {
			if wErr != nil {
				return
			}
			chunk = append(chunk, r)
			if len(chunk) >= 2048 {
				runRaw = oocEncodeGStrColumnar(runRaw[:0], chunk)
				wErr = outFile.writeBlockScratch(vsp1KindSortGStr, uint32(len(chunk)), runRaw, &ws)
				chunk = chunk[:0]
			}
		})
		for _, f := range group {
			_ = f.Remove()
		}
		if mErr != nil || wErr != nil {
			_ = outFile.Remove()
			if mErr != nil {
				return st, mErr
			}
			return st, wErr
		}
		if len(chunk) > 0 {
			runRaw = oocEncodeGStrColumnar(runRaw[:0], chunk)
			if err := outFile.writeBlockScratch(vsp1KindSortGStr, uint32(len(chunk)), runRaw, &ws); err != nil {
				_ = outFile.Remove()
				return st, err
			}
		}
		runs = append(runs, outFile)
	}

	st.MergePasses++
	mErr := oocMergeGStrRuns(store, runs, func(r OOCGermanRow) {
		emit(r)
		st.RowsOut++
	})
	for i, f := range runs {
		if f != nil {
			_ = f.Remove()
			runs[i] = nil
		}
	}
	return st, mErr
}

func oocMergeGStrRuns(store *OOCSpillStore, runs []*OOCSpillFile, emit func(OOCGermanRow)) error {
	k := len(runs)
	if k == 0 {
		return nil
	}
	type gCursor struct {
		rd   oocBlockReader
		rows []OOCGermanRow
		pos  int
		done bool
	}
	mem := int64(k) * 64 << 10
	if mem > store.budget.Limit() {
		mem = store.budget.Limit()
	}
	if !store.budget.Reserve(mem) {
		return ErrOOCBudgetExceeded
	}
	defer store.budget.Release(mem)

	cursors := make([]gCursor, k)
	active := make([]bool, k)
	refill := func(i int) error {
		c := &cursors[i]
		cnt, data, err := c.rd.ReadNext(vsp1KindSortGStr)
		if errors.Is(err, io.EOF) {
			c.done = true
			active[i] = false
			return nil
		}
		if err != nil {
			return err
		}
		if err := oocDecodeGStrColumnar(data, cnt, &c.rows); err != nil {
			return err
		}
		c.pos = 0
		active[i] = len(c.rows) > 0
		c.done = !active[i]
		return nil
	}
	for i, f := range runs {
		if err := f.resetReader(&cursors[i].rd); err != nil {
			return err
		}
		if err := refill(i); err != nil {
			return err
		}
	}
	lt := newOOCLoserTree(k, func(i, j int) bool {
		return compareOOCGermanRow(cursors[i].rows[cursors[i].pos], cursors[j].rows[cursors[j].pos]) < 0
	})
	lt.init(active)
	for {
		w := lt.winner()
		if w < 0 {
			return nil
		}
		c := &cursors[w]
		emit(c.rows[c.pos])
		c.pos++
		if c.pos >= len(c.rows) {
			if err := refill(w); err != nil {
				return err
			}
			if c.done {
				lt.adjust(w, false)
				continue
			}
		}
		lt.adjust(w, true)
	}
}

// VerifyZeroSpillFiles reports the number of remaining ooc-spill-*.vsp1 files in dir.
func OOCRemainingTempFiles(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, e := range entries {
		name := e.Name()
		if filepath.Ext(name) == ".vsp1" && bytes.HasPrefix([]byte(name), []byte("ooc-spill-")) {
			count++
		}
	}
	return count, nil
}

var _ = fmt.Sprintf

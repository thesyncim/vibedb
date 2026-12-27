package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/crc32c"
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

// OOCRemainingTempFiles reports the number of remaining ooc-spill-*.vsp1 files in dir.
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

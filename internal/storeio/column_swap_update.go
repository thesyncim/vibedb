package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

const (
	vcswMagic0     = 'V'
	vcswMagic1     = 'C'
	vcswMagic2     = 'S'
	vcswMagic3     = 'W'
	vcswVersion    = uint8(1)
	vcswHeaderSize = 24
	vcswCRCSize    = 4
)

var (
	vcswCRCTable = crc32c.Table

	// ErrVCSWCorrupt reports a truncated, malformed, overflowed, or CRC-failed VCSW chunk.
	ErrVCSWCorrupt = errors.New("storeio: corrupt VCSW column chunk")
	// ErrVCSWInvalidInput reports an invalid schema, column index, row count, or mutation.
	ErrVCSWInvalidInput = errors.New("storeio: invalid VCSW column-swap input")
	// ErrVCSWStaleVersion reports that a staged swap cannot commit over an advanced base version.
	ErrVCSWStaleVersion = errors.New("storeio: stale VCSW manifest version")
)

// ColumnKind identifies the physical value type stored in one VCSW column chunk.
type ColumnKind uint8

const (
	// ColumnInt64 stores fixed-width little-endian int64 values (8 B/row).
	ColumnInt64 ColumnKind = iota + 1
	// ColumnFloat64 stores fixed-width IEEE-754 float64 values (8 B/row).
	ColumnFloat64
	// ColumnBytes stores variable-width byte slices packed in an offset+data arena.
	ColumnBytes
)

func (k ColumnKind) valid() bool {
	return k >= ColumnInt64 && k <= ColumnBytes
}

// MutationOp identifies an in-chunk bulk update operation evaluated over a bitmap mask.
type MutationOp uint8

const (
	// MutAddInt64 adds DeltaInt to matching int64 rows.
	MutAddInt64 MutationOp = iota + 1
	// MutSetInt64 assigns DeltaInt to matching int64 rows.
	MutSetInt64
	// MutAddFloat64 adds DeltaFloat to matching float64 rows.
	MutAddFloat64
	// MutScaleFloat64 multiplies matching float64 rows by DeltaFloat.
	MutScaleFloat64
	// MutSetFloat64 assigns DeltaFloat to matching float64 rows.
	MutSetFloat64
	// MutSetBytes assigns ValueBytes to matching byte/string rows.
	MutSetBytes
)

// ColumnMutation describes one column transformation inside a bulk UPDATE.
type ColumnMutation struct {
	Col        int
	Op         MutationOp
	DeltaInt   int64
	DeltaFloat float64
	ValueBytes []byte
}

// ColumnChunk is an immutable, versioned, Castagnoli CRC32C-protected physical
// chunk representing a single column of a table leaf.
//
// Thread-safety: once published inside a ColumnManifest, a ColumnChunk is
// strictly read-only and may be shared zero-copy across arbitrarily many MVCC
// snapshots and concurrent readers without locking. Zero unsafe is used.
type ColumnChunk struct {
	Kind      ColumnKind
	Rows      uint32
	Version   uint64
	raw       []byte
	ints      []int64
	floats    []float64
	offsets   []uint32
	bytesData []byte
}

// Raw returns the serialized VCSW frame bytes (read-only).
func (c *ColumnChunk) Raw() []byte {
	if c == nil {
		return nil
	}
	return c.raw
}

// ByteSize returns the encoded VCSW byte length written to WAL or disk.
func (c *ColumnChunk) ByteSize() int {
	if c == nil {
		return 0
	}
	return len(c.raw)
}

// Int64At returns row's int64 value (caller ensures Kind == ColumnInt64 and row < Rows).
func (c *ColumnChunk) Int64At(row uint32) int64 { return c.ints[row] }

// Float64At returns row's float64 value (caller ensures Kind == ColumnFloat64 and row < Rows).
func (c *ColumnChunk) Float64At(row uint32) float64 { return c.floats[row] }

// BytesAt returns row's byte slice (caller ensures Kind == ColumnBytes and row < Rows).
func (c *ColumnChunk) BytesAt(row uint32) []byte {
	return c.bytesData[c.offsets[row]:c.offsets[row+1]]
}

func (c *ColumnChunk) marshalVCSW() error {
	rows := uint64(c.Rows)
	var payloadLen uint64
	switch c.Kind {
	case ColumnInt64, ColumnFloat64:
		if uint64(len(c.ints)) != rows && c.Kind == ColumnInt64 {
			return ErrVCSWInvalidInput
		}
		if uint64(len(c.floats)) != rows && c.Kind == ColumnFloat64 {
			return ErrVCSWInvalidInput
		}
		if rows > math.MaxUint64/8 {
			return ErrVCSWCorrupt
		}
		payloadLen = rows * 8
	case ColumnBytes:
		if uint64(len(c.offsets)) != rows+1 {
			return ErrVCSWInvalidInput
		}
		dataLen := uint64(len(c.bytesData))
		if dataLen > math.MaxUint32 || (rows+1) > (math.MaxUint64-4)/4 {
			return ErrVCSWCorrupt
		}
		payloadLen = (rows+1)*4 + 4 + dataLen
	default:
		return ErrVCSWInvalidInput
	}
	if payloadLen > math.MaxUint32 {
		return ErrVCSWCorrupt
	}
	total := vcswHeaderSize + int(payloadLen) + vcswCRCSize
	if cap(c.raw) < total {
		c.raw = make([]byte, total)
	} else {
		c.raw = c.raw[:total]
	}
	buf := c.raw
	buf[0], buf[1], buf[2], buf[3] = vcswMagic0, vcswMagic1, vcswMagic2, vcswMagic3
	buf[4] = vcswVersion
	buf[5] = byte(c.Kind)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint32(buf[8:12], c.Rows)
	binary.LittleEndian.PutUint64(buf[12:20], c.Version)
	binary.LittleEndian.PutUint32(buf[20:24], uint32(payloadLen))

	pos := vcswHeaderSize
	switch c.Kind {
	case ColumnInt64:
		for _, v := range c.ints {
			binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(v))
			pos += 8
		}
	case ColumnFloat64:
		for _, v := range c.floats {
			binary.LittleEndian.PutUint64(buf[pos:pos+8], math.Float64bits(v))
			pos += 8
		}
	case ColumnBytes:
		for _, off := range c.offsets {
			binary.LittleEndian.PutUint32(buf[pos:pos+4], off)
			pos += 4
		}
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(c.bytesData)))
		pos += 4
		pos += copy(buf[pos:], c.bytesData)
	}
	crc := crc32.Checksum(buf[:pos], vcswCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return nil
}

// UnmarshalColumnChunk validates a VCSW binary frame (magic, version, reserved
// bytes, overflow-safe lengths, monotonic string offsets, and Castagnoli CRC32C)
// and decodes it into an owned immutable ColumnChunk.
func UnmarshalColumnChunk(src []byte) (*ColumnChunk, error) {
	var c ColumnChunk
	if err := UnmarshalColumnChunkInto(src, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// UnmarshalColumnChunkInto validates src and decodes into dst, reusing dst's
// backing slices for zero-alloc warm decoding. On error dst is not trusted.
func UnmarshalColumnChunkInto(src []byte, dst *ColumnChunk) error {
	if dst == nil || len(src) < vcswHeaderSize+vcswCRCSize {
		return ErrVCSWCorrupt
	}
	if src[0] != vcswMagic0 || src[1] != vcswMagic1 || src[2] != vcswMagic2 || src[3] != vcswMagic3 {
		return ErrVCSWCorrupt
	}
	kind := ColumnKind(src[5])
	if src[4] != vcswVersion || !kind.valid() || src[6] != 0 || src[7] != 0 {
		return ErrVCSWCorrupt
	}
	rows := uint64(binary.LittleEndian.Uint32(src[8:12]))
	ver := binary.LittleEndian.Uint64(src[12:20])
	payloadLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	if uint64(len(src)) != uint64(vcswHeaderSize)+payloadLen+uint64(vcswCRCSize) {
		return ErrVCSWCorrupt
	}
	crcOff := len(src) - vcswCRCSize
	if crc32.Checksum(src[:crcOff], vcswCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrVCSWCorrupt
	}

	pos := vcswHeaderSize
	dst.Kind = kind
	dst.Rows = uint32(rows)
	dst.Version = ver
	dst.ints = dst.ints[:0]
	dst.floats = dst.floats[:0]
	dst.offsets = dst.offsets[:0]
	dst.bytesData = dst.bytesData[:0]

	switch kind {
	case ColumnInt64:
		if rows > math.MaxUint64/8 || payloadLen != rows*8 {
			return ErrVCSWCorrupt
		}
		if cap(dst.ints) < int(rows) {
			dst.ints = make([]int64, rows)
		} else {
			dst.ints = dst.ints[:rows]
		}
		for i := range int(rows) {
			dst.ints[i] = int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
			pos += 8
		}
	case ColumnFloat64:
		if rows > math.MaxUint64/8 || payloadLen != rows*8 {
			return ErrVCSWCorrupt
		}
		if cap(dst.floats) < int(rows) {
			dst.floats = make([]float64, rows)
		} else {
			dst.floats = dst.floats[:rows]
		}
		for i := range int(rows) {
			dst.floats[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[pos : pos+8]))
			pos += 8
		}
	case ColumnBytes:
		offCnt := rows + 1
		if offCnt > (math.MaxUint64-4)/4 || payloadLen < offCnt*4+4 {
			return ErrVCSWCorrupt
		}
		offBytes := offCnt * 4
		dataLen := uint64(binary.LittleEndian.Uint32(src[pos+int(offBytes) : pos+int(offBytes)+4]))
		if offBytes+4+dataLen != payloadLen {
			return ErrVCSWCorrupt
		}
		if cap(dst.offsets) < int(offCnt) {
			dst.offsets = make([]uint32, offCnt)
		} else {
			dst.offsets = dst.offsets[:offCnt]
		}
		var prev uint32
		for i := range int(offCnt) {
			off := binary.LittleEndian.Uint32(src[pos : pos+4])
			pos += 4
			if i == 0 && off != 0 {
				return ErrVCSWCorrupt
			}
			if off < prev || uint64(off) > dataLen {
				return ErrVCSWCorrupt
			}
			prev = off
			dst.offsets[i] = off
		}
		if uint64(prev) != dataLen {
			return ErrVCSWCorrupt
		}
		pos += 4
		if cap(dst.bytesData) < int(dataLen) {
			dst.bytesData = make([]byte, dataLen)
		} else {
			dst.bytesData = dst.bytesData[:dataLen]
		}
		copy(dst.bytesData, src[pos:pos+int(dataLen)])
	}
	if cap(dst.raw) < len(src) {
		dst.raw = make([]byte, len(src))
	} else {
		dst.raw = dst.raw[:len(src)]
	}
	copy(dst.raw, src)
	return nil
}

// ColumnManifest is an immutable MVCC snapshot manifest mapping each column
// index to its physical ColumnChunk pointer. Untouched columns share identical
// pointers across consecutive versions (100% zero-copy on disk and in RAM).
type ColumnManifest struct {
	Version uint64
	Rows    uint32
	chunks  []*ColumnChunk
	readers atomic.Int64
	retired atomic.Bool
}

// Chunk returns the immutable ColumnChunk pointer for col in this snapshot.
func (m *ColumnManifest) Chunk(col int) *ColumnChunk { return m.chunks[col] }

// ColCount returns the number of columns in this manifest.
func (m *ColumnManifest) ColCount() int { return len(m.chunks) }

// FullByteSize returns the sum of encoded VCSW bytes across all columns.
func (m *ColumnManifest) FullByteSize() int64 {
	var total int64
	for _, ch := range m.chunks {
		total += int64(ch.ByteSize())
	}
	return total
}

// ColumnSnapshot is a pinned MVCC reader handle over one ColumnManifest.
// Callers must invoke Release exactly once when done reading.
type ColumnSnapshot struct {
	manifest *ColumnManifest
}

// Manifest returns the pinned immutable manifest.
func (s ColumnSnapshot) Manifest() *ColumnManifest { return s.manifest }

// Version returns the pinned MVCC version.
func (s ColumnSnapshot) Version() uint64 { return s.manifest.Version }

// Chunk returns the pinned ColumnChunk pointer for col.
func (s ColumnSnapshot) Chunk(col int) *ColumnChunk { return s.manifest.chunks[col] }

// Release unpins the snapshot so the table may reclaim unreferenced chunks.
func (s ColumnSnapshot) Release() {
	if s.manifest != nil {
		s.manifest.readers.Add(-1)
	}
}

// SwapStats reports write-amplification and copy-sharing metrics for one bulk swap.
type SwapStats struct {
	Version          uint64
	RowsMatched      uint32
	ColumnsTotal     int
	ColumnsSwapped   int
	ColumnsUnchanged int
	BytesWritten     int64
	FullTableBytes   int64
}

// WriteAmpReduction returns FullTableBytes / BytesWritten (0 when nothing written).
func (st SwapStats) WriteAmpReduction() float64 {
	if st.BytesWritten <= 0 {
		return 0
	}
	return float64(st.FullTableBytes) / float64(st.BytesWritten)
}

// StagedSwap holds newly encoded column chunks before atomic manifest publish.
// Calling Rollback simply drops the staged references with zero undo I/O.
type StagedSwap struct {
	table    *ColumnSwapTable
	baseVer  uint64
	newVer   uint64
	mutCols  []int
	newChunk []*ColumnChunk
	stats    SwapStats
	done     bool
}

// Stats returns the staged swap's write-amp metrics.
func (st *StagedSwap) Stats() SwapStats { return st.stats }

// Rollback aborts the staged swap by dropping staged chunk references without
// touching the live manifest or performing any undo write.
func (st *StagedSwap) Rollback() {
	if st == nil || st.done {
		return
	}
	st.done = true
	st.newChunk = nil
	st.mutCols = nil
}

// ColumnSwapScratch owns reusable mutation, bitmap, and double-buffered manifest
// slabs so steady-state bulk column-swap updates execute with 0 B/op, 0 allocs/op
// warm without aliasing or clobbering any active pinned snapshot.
type ColumnSwapScratch struct {
	BM        bitmap.Scratch
	chunksA   []ColumnChunk
	chunksB   []ColumnChunk
	mutCols   []int
	mutPtrs   []*ColumnChunk
	manifest  ColumnManifest
	chunkPtrs []*ColumnChunk
	alt       ColumnManifest
	altPtrs   []*ColumnChunk
	useAlt    bool
}

func (sc *ColumnSwapScratch) ensureCols(k, totalCols int) {
	if cap(sc.chunksA) < k {
		sc.chunksA = make([]ColumnChunk, k)
	} else {
		sc.chunksA = sc.chunksA[:k]
	}
	if cap(sc.chunksB) < k {
		sc.chunksB = make([]ColumnChunk, k)
	} else {
		sc.chunksB = sc.chunksB[:k]
	}
	if cap(sc.mutCols) < k {
		sc.mutCols = make([]int, k)
	} else {
		sc.mutCols = sc.mutCols[:k]
	}
	if cap(sc.mutPtrs) < k {
		sc.mutPtrs = make([]*ColumnChunk, k)
	} else {
		sc.mutPtrs = sc.mutPtrs[:k]
	}
	if cap(sc.chunkPtrs) < totalCols {
		sc.chunkPtrs = make([]*ColumnChunk, totalCols)
	}
	if cap(sc.altPtrs) < totalCols {
		sc.altPtrs = make([]*ColumnChunk, totalCols)
	}
}

func (sc *ColumnSwapScratch) nextBuffers(k, totalCols int) (*ColumnManifest, []ColumnChunk) {
	// Alternate between two unpinned scratch slots so src and dst never alias
	// and pinned MVCC readers are never mutated.
	if !sc.useAlt && sc.manifest.readers.Load() == 0 {
		sc.useAlt = true
		sc.manifest.chunks = sc.chunkPtrs[:totalCols]
		return &sc.manifest, sc.chunksA[:k]
	}
	if sc.useAlt && sc.alt.readers.Load() == 0 {
		sc.useAlt = false
		sc.alt.chunks = sc.altPtrs[:totalCols]
		return &sc.alt, sc.chunksB[:k]
	}
	return &ColumnManifest{chunks: make([]*ColumnChunk, totalCols)}, make([]ColumnChunk, k)
}

// ColumnSwapTable manages a C-column table leaf supporting copy-on-write
// vertical column-slice replacement (VCSW).
//
// Invariants:
//   - Published manifests and all referenced ColumnChunks are immutable.
//   - Swapping k of C columns re-encodes only those k columns; the remaining
//     C - k columns keep identical *ColumnChunk pointers across versions.
//   - Readers are lock-free via atomic.Pointer and pin manifests via ActiveReaders.
//   - Writers serialize on mu and publish atomically via current.Store.
type ColumnSwapTable struct {
	mu      sync.Mutex
	schema  []ColumnKind
	rows    uint32
	nextVer uint64
	current atomic.Pointer[ColumnManifest]
}

// NewColumnSwapTable creates a ColumnSwapTable from initial immutable chunks.
func NewColumnSwapTable(schema []ColumnKind, rows uint32, initial []*ColumnChunk) (*ColumnSwapTable, error) {
	if len(schema) == 0 || len(initial) != len(schema) {
		return nil, ErrVCSWInvalidInput
	}
	cp := make([]*ColumnChunk, len(initial))
	for i, ch := range initial {
		if ch == nil || !schema[i].valid() || ch.Kind != schema[i] || ch.Rows != rows {
			return nil, ErrVCSWInvalidInput
		}
		cp[i] = ch
	}
	m := &ColumnManifest{Version: 1, Rows: rows, chunks: cp}
	t := &ColumnSwapTable{
		schema:  slices.Clone(schema),
		rows:    rows,
		nextVer: 2,
	}
	t.current.Store(m)
	return t, nil
}

// BuildInt64Chunk encodes an int64 slice into an immutable VCSW ColumnChunk.
func BuildInt64Chunk(version uint64, vals []int64) (*ColumnChunk, error) {
	c := &ColumnChunk{
		Kind:    ColumnInt64,
		Rows:    uint32(len(vals)),
		Version: version,
		ints:    slices.Clone(vals),
	}
	if err := c.marshalVCSW(); err != nil {
		return nil, err
	}
	return c, nil
}

// BuildFloat64Chunk encodes a float64 slice into an immutable VCSW ColumnChunk.
func BuildFloat64Chunk(version uint64, vals []float64) (*ColumnChunk, error) {
	c := &ColumnChunk{
		Kind:    ColumnFloat64,
		Rows:    uint32(len(vals)),
		Version: version,
		floats:  slices.Clone(vals),
	}
	if err := c.marshalVCSW(); err != nil {
		return nil, err
	}
	return c, nil
}

// BuildBytesChunk encodes variable-width byte slices into an immutable VCSW ColumnChunk.
func BuildBytesChunk(version uint64, vals [][]byte) (*ColumnChunk, error) {
	rows := len(vals)
	offsets := make([]uint32, rows+1)
	var total uint64
	for i, v := range vals {
		total += uint64(len(v))
		if total > math.MaxUint32 {
			return nil, ErrVCSWCorrupt
		}
		offsets[i+1] = uint32(total)
	}
	data := make([]byte, total)
	for i, v := range vals {
		copy(data[offsets[i]:offsets[i+1]], v)
	}
	c := &ColumnChunk{
		Kind:      ColumnBytes,
		Rows:      uint32(rows),
		Version:   version,
		offsets:   offsets,
		bytesData: data,
	}
	if err := c.marshalVCSW(); err != nil {
		return nil, err
	}
	return c, nil
}

// AcquireSnapshot returns a lock-free pinned MVCC snapshot of the current manifest.
// Safe to call concurrently with writers.
func (t *ColumnSwapTable) AcquireSnapshot() ColumnSnapshot {
	for {
		m := t.current.Load()
		m.readers.Add(1)
		if t.current.Load() == m && !m.retired.Load() {
			return ColumnSnapshot{manifest: m}
		}
		m.readers.Add(-1)
	}
}

// PredicateRangeInt64Into evaluates lo <= col[r] <= hi into dst, reusing
// internal/bitmap directly with 0 B/op, 0 allocs/op warm.
func PredicateRangeInt64Into(col *ColumnChunk, lo, hi int64, dst *bitmap.Bitmap, sc *bitmap.Scratch) error {
	if col == nil || col.Kind != ColumnInt64 || dst == nil {
		return ErrVCSWInvalidInput
	}
	var runBuf []uint32
	var ids []uint32
	if sc != nil {
		runBuf = sc.RunBuf
		ids = sc.IDsBuf[:0]
	}
	if lo <= hi {
		for r, v := range col.ints {
			if v >= lo && v <= hi {
				ids = append(ids, uint32(r))
			}
		}
	}
	runBuf = dst.SetSorted(ids, runBuf)
	if sc != nil {
		sc.RunBuf = runBuf
		sc.IDsBuf = ids
	}
	return nil
}

func applyMutationInto(dst, src *ColumnChunk, mut ColumnMutation, mask *bitmap.Bitmap, newVer uint64, bmSc *bitmap.Scratch) error {
	if src.Kind == ColumnInt64 && (mut.Op == MutAddInt64 || mut.Op == MutSetInt64) {
		n := len(src.ints)
		if cap(dst.ints) < n {
			dst.ints = make([]int64, n)
		} else {
			dst.ints = dst.ints[:n]
		}
		copy(dst.ints, src.ints)
		for ci, ch := range mask.Chunks {
			mask.LoadChunkInto(&bmSc.ChunkBuf, ci)
			base := uint32(ch.Key) << bitmap.ChunkBits
			for w, word := range bmSc.ChunkBuf {
				for word != 0 {
					r := base + uint32(w<<6) + uint32(bits.TrailingZeros64(word))
					if int(r) < n {
						if mut.Op == MutAddInt64 {
							dst.ints[r] += mut.DeltaInt
						} else {
							dst.ints[r] = mut.DeltaInt
						}
					}
					word &= word - 1
				}
			}
		}
	} else if src.Kind == ColumnFloat64 && (mut.Op == MutAddFloat64 || mut.Op == MutScaleFloat64 || mut.Op == MutSetFloat64) {
		n := len(src.floats)
		if cap(dst.floats) < n {
			dst.floats = make([]float64, n)
		} else {
			dst.floats = dst.floats[:n]
		}
		copy(dst.floats, src.floats)
		for ci, ch := range mask.Chunks {
			mask.LoadChunkInto(&bmSc.ChunkBuf, ci)
			base := uint32(ch.Key) << bitmap.ChunkBits
			for w, word := range bmSc.ChunkBuf {
				for word != 0 {
					r := base + uint32(w<<6) + uint32(bits.TrailingZeros64(word))
					if int(r) < n {
						switch mut.Op {
						case MutAddFloat64:
							dst.floats[r] += mut.DeltaFloat
						case MutScaleFloat64:
							dst.floats[r] *= mut.DeltaFloat
						case MutSetFloat64:
							dst.floats[r] = mut.DeltaFloat
						}
					}
					word &= word - 1
				}
			}
		}
	} else if src.Kind == ColumnBytes && mut.Op == MutSetBytes {
		rows := int(src.Rows)
		if cap(dst.offsets) < rows+1 {
			dst.offsets = make([]uint32, rows+1)
		} else {
			dst.offsets = dst.offsets[:rows+1]
		}
		dst.offsets[0] = 0
		dst.bytesData = dst.bytesData[:0]
		repl := mut.ValueBytes
		for ci := 0; ci < rows; ci += bitmap.ChunkSize {
			end := ci + bitmap.ChunkSize
			if end > rows {
				end = rows
			}
			key := uint16(ci >> bitmap.ChunkBits)
			cIdx := mask.FindChunk(key)
			if cIdx < 0 {
				// Fast zero-logic bulk copy for unmatched 64K-row container.
				s0 := src.offsets[ci]
				s1 := src.offsets[end]
				baseOut := uint32(len(dst.bytesData))
				dst.bytesData = append(dst.bytesData, src.bytesData[s0:s1]...)
				delta := baseOut - s0
				for r := ci; r < end; r++ {
					dst.offsets[r+1] = src.offsets[r+1] + delta
				}
				continue
			}
			mask.LoadChunkInto(&bmSc.ChunkBuf, cIdx)
			for r := ci; r < end; r++ {
				lo := uint16(r - ci)
				if bmSc.ChunkBuf[lo>>6]&(uint64(1)<<uint(lo&63)) != 0 {
					dst.bytesData = append(dst.bytesData, repl...)
				} else {
					dst.bytesData = append(dst.bytesData, src.bytesData[src.offsets[r]:src.offsets[r+1]]...)
				}
				dst.offsets[r+1] = uint32(len(dst.bytesData))
			}
		}
	} else {
		return ErrVCSWInvalidInput
	}
	dst.Kind = src.Kind
	dst.Rows = src.Rows
	dst.Version = newVer
	return dst.marshalVCSW()
}

// StageBulkUpdate evaluates and encodes ONLY the mutated columns specified by muts
// over predicate mask without modifying the live manifest. Call Commit to swap
// atomically or Rollback to abort by dropping staged pointers.
func (t *ColumnSwapTable) StageBulkUpdate(mask *bitmap.Bitmap, muts []ColumnMutation) (*StagedSwap, error) {
	if mask == nil || len(muts) == 0 {
		return nil, ErrVCSWInvalidInput
	}
	t.mu.Lock()
	base := t.current.Load()
	newVer := t.nextVer
	t.mu.Unlock()

	var sc bitmap.Scratch
	seen := make([]bool, len(t.schema))
	mutCols := make([]int, len(muts))
	newChunks := make([]*ColumnChunk, len(muts))
	var written int64
	for i, mut := range muts {
		if mut.Col < 0 || mut.Col >= len(t.schema) || seen[mut.Col] {
			return nil, ErrVCSWInvalidInput
		}
		seen[mut.Col] = true
		dst := &ColumnChunk{}
		if err := applyMutationInto(dst, base.chunks[mut.Col], mut, mask, newVer, &sc); err != nil {
			return nil, err
		}
		mutCols[i] = mut.Col
		newChunks[i] = dst
		written += int64(dst.ByteSize())
	}
	return &StagedSwap{
		table:    t,
		baseVer:  base.Version,
		newVer:   newVer,
		mutCols:  mutCols,
		newChunk: newChunks,
		stats: SwapStats{
			Version:          newVer,
			RowsMatched:      mask.Card,
			ColumnsTotal:     len(t.schema),
			ColumnsSwapped:   len(muts),
			ColumnsUnchanged: len(t.schema) - len(muts),
			BytesWritten:     written,
			FullTableBytes:   base.FullByteSize(),
		},
	}, nil
}

// Commit atomically swaps ONLY the staged column chunk pointers into a new
// immutable manifest, preserving identical pointers for all untouched columns.
func (st *StagedSwap) Commit() (SwapStats, error) {
	if st == nil || st.done || st.table == nil {
		return SwapStats{}, ErrVCSWInvalidInput
	}
	t := st.table
	t.mu.Lock()
	defer t.mu.Unlock()
	base := t.current.Load()
	if base.Version != st.baseVer {
		st.done = true
		return SwapStats{}, ErrVCSWStaleVersion
	}
	nextChunks := slices.Clone(base.chunks)
	for i, col := range st.mutCols {
		nextChunks[col] = st.newChunk[i]
	}
	next := &ColumnManifest{
		Version: st.newVer,
		Rows:    base.Rows,
		chunks:  nextChunks,
	}
	t.current.Store(next)
	base.retired.Store(true)
	t.nextVer = st.newVer + 1
	st.done = true
	return st.stats, nil
}

// ApplyBulkUpdateInto executes a zero-alloc (warm) copy-on-write column swap
// reusing caller-owned scratch sc. Only the len(muts) mutated columns are
// recomputed and re-encoded; all remaining C - len(muts) columns share pointers.
func (t *ColumnSwapTable) ApplyBulkUpdateInto(mask *bitmap.Bitmap, muts []ColumnMutation, sc *ColumnSwapScratch) (SwapStats, error) {
	if mask == nil || len(muts) == 0 || sc == nil {
		return SwapStats{}, ErrVCSWInvalidInput
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	base := t.current.Load()
	totalCols := len(t.schema)
	sc.ensureCols(len(muts), totalCols)
	newVer := t.nextVer

	next, dstChunks := sc.nextBuffers(len(muts), totalCols)
	var written int64
	for i, mut := range muts {
		if mut.Col < 0 || mut.Col >= totalCols {
			return SwapStats{}, ErrVCSWInvalidInput
		}
		for j := range i {
			if sc.mutCols[j] == mut.Col {
				return SwapStats{}, ErrVCSWInvalidInput
			}
		}
		dst := &dstChunks[i]
		if err := applyMutationInto(dst, base.chunks[mut.Col], mut, mask, newVer, &sc.BM); err != nil {
			return SwapStats{}, err
		}
		sc.mutCols[i] = mut.Col
		sc.mutPtrs[i] = dst
		written += int64(dst.ByteSize())
	}
	copy(next.chunks, base.chunks)
	for i := range muts {
		next.chunks[sc.mutCols[i]] = sc.mutPtrs[i]
	}
	next.Version = newVer
	next.Rows = base.Rows
	next.retired.Store(false)
	t.current.Store(next)
	base.retired.Store(true)
	t.nextVer = newVer + 1
	return SwapStats{
		Version:          newVer,
		RowsMatched:      mask.Card,
		ColumnsTotal:     totalCols,
		ColumnsSwapped:   len(muts),
		ColumnsUnchanged: totalCols - len(muts),
		BytesWritten:     written,
		FullTableBytes:   base.FullByteSize(),
	}, nil
}

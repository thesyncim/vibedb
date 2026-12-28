package driver

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/index"
)

func encodeOrderPreservingI64(dst *[8]byte, v int64) []byte {
	binary.BigEndian.PutUint64(dst[:], uint64(v)^(uint64(1)<<63))
	return dst[:]
}

// BuildARTIndex builds a pointer-free SWAR Adaptive Radix Tree (internal/index.ART)
// over an integer column of tbl mapping order-preserving key bytes -> row index.
func (e *MemoryFastExecutor) BuildARTIndex(tbl *tempTable, col int) error {
	if tbl == nil || tbl.rows.columns == nil {
		return ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return ErrMemoryFastUnsupported
	}
	if e.art == nil {
		e.art = index.NewART(len(e.valsBuf))
	} else {
		e.art.Reset()
	}
	var k [8]byte
	for i, v := range e.valsBuf {
		e.art.Put(encodeOrderPreservingI64(&k, v), uint64(i))
	}
	return nil
}

// GetART performs a zero-alloc point lookup in the built ART index.
func (e *MemoryFastExecutor) GetART(key int64) (uint64, bool) {
	if e.art == nil {
		return 0, false
	}
	var k [8]byte
	return e.art.Get(encodeOrderPreservingI64(&k, key))
}

// RangeScanART scans [lo, hi] in sorted key order through the ART index.
func (e *MemoryFastExecutor) RangeScanART(lo, hi int64, fn func(row uint64) bool) {
	if e.art == nil {
		return
	}
	var klo, khi [8]byte
	e.art.RangeScan(encodeOrderPreservingI64(&klo, lo), encodeOrderPreservingI64(&khi, hi), func(_ []byte, val uint64) bool {
		return fn(val)
	})
}

// BuildBinaryFuse8 constructs an ~9-bits/key Binary Fuse membership filter (BFF1)
// over an integer column of tbl.
func (e *MemoryFastExecutor) BuildBinaryFuse8(tbl *tempTable, col int) error {
	if tbl == nil || tbl.rows.columns == nil {
		return ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return ErrMemoryFastUnsupported
	}
	e.u64Buf = growU64(e.u64Buf, len(e.valsBuf))
	for i, v := range e.valsBuf {
		e.u64Buf[i] = uint64(v)
	}
	return e.bff8.BuildInto(e.u64Buf, &e.bffSc)
}

// MaybeContainsKey probes the built BFF1 Binary Fuse filter (0 B/op, 0 allocs/op).
func (e *MemoryFastExecutor) MaybeContainsKey(key int64) bool {
	return e.bff8.Contains(uint64(key))
}

// BuildDictBytemap indexes a dictionary-encoded text column of tbl into a
// pointer-free internal/bytemap.Table[uint32] (zero string() casts, zero Go maps).
func (e *MemoryFastExecutor) BuildDictBytemap(tbl *tempTable, textCol int) error {
	if tbl == nil || tbl.rows.columns == nil {
		return ErrMemoryFastUnsupported
	}
	var ok bool
	e.lDictBuf, e.lCodeBuf, ok = tbl.rows.decodeDictCodesU32Into(textCol, e.lDictBuf, e.lCodeBuf)
	if !ok {
		return ErrMemoryFastUnsupported
	}
	e.dictMap.Reset()
	e.dictMap.Reserve(len(e.lDictBuf))
	for i, b := range e.lDictBuf {
		e.dictMap.Put(b, uint32(i))
	}
	return nil
}

// LookupDictBytemap looks up raw bytes in the built dictionary bytemap (0 B/op warm).
func (e *MemoryFastExecutor) LookupDictBytemap(key []byte) (uint32, bool) {
	return e.dictMap.Get(key)
}

// NewSnapshotMVCC creates a zero-header-per-row MVB1 MVCC overlay over tbl's
// integer column valCol and returns the backing base values slice.
func (e *MemoryFastExecutor) NewSnapshotMVCC(tbl *tempTable, valCol int) (*delta.MVCCBitset, []uint64, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(valCol, e.valsBuf)
	if !ok {
		return nil, nil, ErrMemoryFastUnsupported
	}
	base := make([]uint64, len(e.valsBuf))
	for i, v := range e.valsBuf {
		base[i] = uint64(v)
	}
	return delta.NewMVCCBitset(len(base)), base, nil
}

// EncodeSnapshotXCR1Into compresses columnar snapshot slices via XCR1 FD-quotient + VRA1 rANS.
func (e *MemoryFastExecutor) EncodeSnapshotXCR1Into(dst []byte, cols []codec.XCR1Column) ([]byte, error) {
	return codec.EncodeXCR1Into(dst, cols, &e.xcrSc)
}

// DecodeSnapshotXCR1Into decompresses an XCR1 snapshot frame reusing e.xcrSc.
func (e *MemoryFastExecutor) DecodeSnapshotXCR1Into(dst *codec.XCR1Decoded, frame []byte) error {
	return codec.DecodeXCR1Into(dst, frame, &e.xcrSc)
}

// EncodeSnapshotFRL1Into compresses columnar snapshot slices via FRL1 formula synthesis.
func (e *MemoryFastExecutor) EncodeSnapshotFRL1Into(dst []byte, cols []codec.FormulaColumn) ([]byte, []codec.FormulaColMeta, error) {
	return codec.EncodeFormulaInto(dst, cols, &e.frlSc)
}

// OpenSnapshotFRL1 opens a CRC32C-verified FRL1 formula-synthesized snapshot frame.
func (e *MemoryFastExecutor) OpenSnapshotFRL1(frame []byte) (*codec.FormulaFrame, error) {
	return codec.OpenFormulaFrame(frame)
}

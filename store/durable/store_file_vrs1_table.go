package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	tableVRS1Magic0 = 'T'
	tableVRS1Magic1 = 'V'
	tableVRS1Magic2 = 'R'
	tableVRS1Magic3 = '1'
	tableVRS1Ver    = 1
	tableVRS1HdrLen = 76
	tableVRS1CRCLen = 4
)

var (
	// ErrTableVRS1Corrupt is returned when a persisted TVR1 block fails framing,
	// CRC32C, schema hash, trailing-byte, or inner VRS1 validation.
	ErrTableVRS1Corrupt = errors.New("vibedb: corrupt table VRS1 stripe")
	// ErrTableVRS1Schema is returned when a TVR1 block does not match the caller's
	// compiled TypedTupleSchema.
	ErrTableVRS1Schema = errors.New("vibedb: table VRS1 schema mismatch")
)

// TableVRS1Index is a snapshot-pinned, zero-JSON, zero-unsafe, Castagnoli
// CRC32C-verified VRS1 columnar stripe backed by storeio.CompactVRT1Stripe.
//
// When pkCol >= 0 and the table rows are strictly ascending by that int64 column,
// LookupInt64Key and LookupInt64Range use an inline VLI2 learned PGM-Index
// (epsilon=16, built at seal/load time with zero background goroutines) for
// 1-probe multiply-add + bounded local search, falling back safely to inline
// binary search for tiny or non-monotonic tables.
type TableVRS1Index struct {
	Identity    SnapshotIdentity
	RowCount    int
	SchemaHash  uint64
	PKCol       int // -1 when no strictly-ascending int64 PK is available
	schema      *TypedTupleSchema
	rawStripe   []byte
	stripe      storeio.CompactVRT1Stripe
	pkVals      []int64 // in-memory projected PK column (0 B extra on disk)
	pgmRaw      []byte  // serialized VLI2 learned PGM-Index backing pgmView
	pgmView     storeio.VLI2View
	hasPGM      bool
	baseKeyKind vrs1BaseKeyKind
	builder     *vrs1DeltaBuilder // nil until the copy follows a table
	delta       atomic.Pointer[VRS1DeltaOverlay]
	colView     atomic.Pointer[colview.TableView]
}

func computeTypedSchemaHash(schema *TypedTupleSchema) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(schema.cols)))
	_, _ = h.Write(buf[:4])
	for i, c := range schema.cols {
		buf[0] = byte(c.kind)
		_, _ = h.Write(buf[:1])
		binary.LittleEndian.PutUint32(buf[:4], uint32(len(schema.names[i])))
		_, _ = h.Write(buf[:4])
		_, _ = h.Write([]byte(schema.names[i]))
	}
	return h.Sum64()
}

// MatchesSnapshot reports whether idx was built from the exact immutable cut s.
func (idx *TableVRS1Index) MatchesSnapshot(s *Snapshot) bool {
	if idx == nil || s == nil || s.collection == nil || s.state == nil {
		return false
	}
	return idx.Identity == snapshotIdentityOf(s)
}

// MatchesTableState reports whether idx alone holds exactly c's visible rows.
func (idx *TableVRS1Index) MatchesTableState(c *Table) bool {
	return idx != nil && c != nil && idx.builder != nil && idx.Identity.StoreID == c.storeID &&
		idx.delta.Load() == nil && idx.changesCurrent(idx.Identity.Generation)
}

// matchesVisibleRoot reports whether idx was built from c's current root and c
// has no newer row outside of it.
func (idx *TableVRS1Index) matchesVisibleRoot(c *Table) bool {
	if c.overlay().hasPending() {
		return false
	}
	st := c.visibleState.Load()
	return st != nil && idx.Identity.StoreID == c.storeID &&
		idx.Identity.Generation == st.root.Generation &&
		idx.Identity.PrimaryRoot == st.root.PrimaryRoot &&
		idx.Identity.FileEnd == st.fileEnd &&
		c.observeLogicalView(true).generation == idx.Identity.Generation
}

// AttachedVRS1ForSnapshot returns c's attached TableVRS1Index if it matches s exactly.
func (c *Table) AttachedVRS1ForSnapshot(s *Snapshot) *TableVRS1Index {
	if c == nil || s == nil {
		return nil
	}
	idx := c.attachedVRS1.Load()
	if idx == nil || !idx.MatchesSnapshot(s) {
		return nil
	}
	return idx
}

// AttachedVRS1Live returns c's attached TableVRS1Index if it matches c's current
// published visible state (wait-free, zero locks, zero allocations).
func (c *Table) AttachedVRS1Live() *TableVRS1Index {
	if c == nil {
		return nil
	}
	idx := c.attachedVRS1.Load()
	if idx == nil || !idx.MatchesTableState(c) {
		return nil
	}
	return idx
}

// Schema returns the compiled TypedTupleSchema backing idx.
func (idx *TableVRS1Index) Schema() *TypedTupleSchema {
	if idx == nil {
		return nil
	}
	return idx.schema
}

// Stripe returns the underlying validated CompactVRT1Stripe view.
func (idx *TableVRS1Index) Stripe() storeio.CompactVRT1Stripe {
	if idx == nil {
		return storeio.CompactVRT1Stripe{}
	}
	return idx.stripe
}

// Bytes returns the compressed VRS1 stripe byte length (excluding in-memory pkVals).
func (idx *TableVRS1Index) Bytes() int {
	if idx == nil {
		return 0
	}
	return len(idx.rawStripe)
}

// WireBytes returns the full CRC32C-framed TVR1 persisted byte length.
func (idx *TableVRS1Index) WireBytes() int {
	if idx == nil {
		return 0
	}
	return tableVRS1HdrLen + len(idx.rawStripe) + tableVRS1CRCLen
}

// vrs1PGMMinRows skips learned PGM-Index construction on tiny tables where
// inline binary search is already <= 6 cache-line probes with zero extra bytes.
const vrs1PGMMinRows = 64

// LookupInt64Key performs learned VLI2 PGM-Index lookup (1-probe multiply-add +
// bounded ±epsilon search) over the table's strictly ascending int64 primary key
// column, falling back to inline binary search for tiny tables. Zero allocations.
func (idx *TableVRS1Index) LookupInt64Key(target int64) (int, bool, error) {
	if idx == nil || idx.PKCol < 0 || len(idx.pkVals) != idx.RowCount {
		return -1, false, ErrTableVRS1Schema
	}
	vals := idx.pkVals
	if len(vals) == 0 {
		return -1, false, nil
	}
	if idx.hasPGM {
		pos, ok := idx.pgmView.SearchInt64(vals, target)
		if ok {
			return pos, true, nil
		}
		return -1, false, nil
	}
	lo, hi := 0, len(vals)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if vals[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(vals) && vals[lo] == target {
		return lo, true, nil
	}
	return -1, false, nil
}

// LookupInt64Range returns the half-open row range [lo, hi) with minPK <= pk <= maxPK
// using the inline VLI2 PGM-Index (or inline binary search for tiny tables). Zero allocations.
func (idx *TableVRS1Index) LookupInt64Range(minPK, maxPK int64) (int, int, error) {
	if idx == nil || idx.PKCol < 0 || len(idx.pkVals) != idx.RowCount {
		return 0, 0, ErrTableVRS1Schema
	}
	if maxPK < minPK || len(idx.pkVals) == 0 {
		return 0, 0, nil
	}
	vals := idx.pkVals
	if idx.hasPGM {
		lo := idx.pgmView.LowerBoundInt64(vals, minPK)
		var hi int
		if maxPK == math.MaxInt64 {
			hi = len(vals)
		} else {
			hi = idx.pgmView.LowerBoundInt64(vals, maxPK+1)
		}
		if hi < lo {
			hi = lo
		}
		return lo, hi, nil
	}
	lo, r := 0, len(vals)
	for lo < r {
		mid := int(uint(lo+r) >> 1)
		if vals[mid] < minPK {
			lo = mid + 1
		} else {
			r = mid
		}
	}
	hi, r := lo, len(vals)
	for hi < r {
		mid := int(uint(hi+r) >> 1)
		if vals[mid] <= maxPK {
			hi = mid + 1
		} else {
			r = mid
		}
	}
	return lo, hi, nil
}

// HasPGMIndex reports whether idx currently serves PK lookups via VLI2 PGM-Index.
func (idx *TableVRS1Index) HasPGMIndex() bool {
	return idx != nil && idx.hasPGM
}

// PGMBytes returns the serialized size of the attached VLI2 PGM-Index (0 if fallback).
func (idx *TableVRS1Index) PGMBytes() int {
	if idx == nil || !idx.hasPGM {
		return 0
	}
	return len(idx.pgmRaw)
}

// ReadRowInt64 reads one int64/timestamp cell directly from the VRS1 stripe.
func (idx *TableVRS1Index) ReadRowInt64(col, row int) (int64, bool, error) {
	if idx == nil {
		return 0, false, ErrTableVRS1Schema
	}
	if col == idx.PKCol && row >= 0 && row < len(idx.pkVals) {
		return idx.pkVals[row], false, nil
	}
	return idx.stripe.ReadRowInt64(col, row)
}

// ReadRowText reads one text cell into dst directly from the VRS1 stripe.
func (idx *TableVRS1Index) ReadRowText(dst []byte, col, row int, scratch *storeio.VRT1StripeScratch) ([]byte, bool, error) {
	if idx == nil {
		return dst, false, ErrTableVRS1Schema
	}
	return idx.stripe.ReadRowText(dst, col, row, scratch)
}

// ProjectInt64ColumnInto decodes one int64/timestamp column directly from VRS1.
func (idx *TableVRS1Index) ProjectInt64ColumnInto(dst []int64, nullsDst []byte, col int) ([]int64, []byte, error) {
	if idx == nil {
		return nil, nil, ErrTableVRS1Schema
	}
	return idx.stripe.ProjectInt64ColumnInto(dst, nullsDst, col)
}

// ProjectFloat64ColumnInto decodes one float64 column directly from VRS1.
func (idx *TableVRS1Index) ProjectFloat64ColumnInto(dst []float64, nullsDst []byte, col int, scratch *storeio.VRT1StripeScratch) ([]float64, []byte, error) {
	if idx == nil {
		return nil, nil, ErrTableVRS1Schema
	}
	return idx.stripe.ProjectFloat64ColumnInto(dst, nullsDst, col, scratch)
}

// ProjectBoolColumnInto decodes one bool column directly from VRS1.
func (idx *TableVRS1Index) ProjectBoolColumnInto(dst []bool, nullsDst []byte, col int) ([]bool, []byte, error) {
	if idx == nil {
		return nil, nil, ErrTableVRS1Schema
	}
	return idx.stripe.ProjectBoolColumnInto(dst, nullsDst, col)
}

// ProjectUUIDColumnInto decodes one UUID column directly from VRS1.
func (idx *TableVRS1Index) ProjectUUIDColumnInto(dst [][16]byte, nullsDst []byte, col int) ([][16]byte, []byte, error) {
	if idx == nil {
		return nil, nil, ErrTableVRS1Schema
	}
	return idx.stripe.ProjectUUIDColumnInto(dst, nullsDst, col)
}

// ProjectTextColumnInto decodes one text column directly from VRS1.
func (idx *TableVRS1Index) ProjectTextColumnInto(dstBytes []byte, dstSpans [][]byte, nullsDst []byte, col int, scratch *storeio.VRT1StripeScratch) ([]byte, [][]byte, []byte, error) {
	if idx == nil {
		return nil, nil, nil, ErrTableVRS1Schema
	}
	return idx.stripe.ProjectTextColumnInto(dstBytes, dstSpans, nullsDst, col, scratch)
}

// AppendTableVRS1Into serializes idx as a CRC32C-framed, fail-closed TVR1 block.
func AppendTableVRS1Into(dst []byte, idx *TableVRS1Index) []byte {
	if idx == nil {
		return dst
	}
	total := tableVRS1HdrLen + len(idx.rawStripe) + tableVRS1CRCLen
	start := len(dst)
	if need := start + total; need > cap(dst) {
		grown := make([]byte, start, need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+total]
	buf := dst[start : start+total]
	buf[0] = tableVRS1Magic0
	buf[1] = tableVRS1Magic1
	buf[2] = tableVRS1Magic2
	buf[3] = tableVRS1Magic3
	buf[4] = tableVRS1Ver
	buf[5] = 0
	binary.LittleEndian.PutUint16(buf[6:8], uint16(len(idx.schema.cols)))
	copy(buf[8:24], idx.Identity.StoreID[:])
	binary.LittleEndian.PutUint64(buf[24:32], idx.Identity.Generation)
	binary.LittleEndian.PutUint64(buf[32:40], idx.Identity.PrimaryRoot.Offset)
	binary.LittleEndian.PutUint32(buf[40:44], idx.Identity.PrimaryRoot.Length)
	binary.LittleEndian.PutUint32(buf[44:48], 0)
	binary.LittleEndian.PutUint64(buf[48:56], idx.Identity.FileEnd)
	binary.LittleEndian.PutUint64(buf[56:64], uint64(idx.RowCount))
	binary.LittleEndian.PutUint64(buf[64:72], idx.SchemaHash)
	binary.LittleEndian.PutUint32(buf[72:76], uint32(len(idx.rawStripe)))
	copy(buf[tableVRS1HdrLen:], idx.rawStripe)
	crc := crc32c.Checksum(buf[:tableVRS1HdrLen+len(idx.rawStripe)])
	binary.LittleEndian.PutUint32(buf[tableVRS1HdrLen+len(idx.rawStripe):], crc)
	return dst
}

// DecodeTableVRS1Into validates framing, CRC32C, schema hash, trailing bytes,
// and inner VRS1 stripe before populating out. Fail-closed on any corruption.
func DecodeTableVRS1Into(src []byte, schema *TypedTupleSchema, pkCol int, out *TableVRS1Index) error {
	if schema == nil || schema.stripe == nil || out == nil {
		return ErrTableVRS1Schema
	}
	if len(src) < tableVRS1HdrLen+tableVRS1CRCLen {
		return fmt.Errorf("%w: truncated header (%d)", ErrTableVRS1Corrupt, len(src))
	}
	if src[0] != tableVRS1Magic0 || src[1] != tableVRS1Magic1 ||
		src[2] != tableVRS1Magic2 || src[3] != tableVRS1Magic3 {
		return fmt.Errorf("%w: bad magic", ErrTableVRS1Corrupt)
	}
	if src[4] != tableVRS1Ver {
		return fmt.Errorf("%w: unsupported version %d", ErrTableVRS1Corrupt, src[4])
	}
	if src[5] != 0 || binary.LittleEndian.Uint32(src[44:48]) != 0 {
		return fmt.Errorf("%w: non-zero reserved flags", ErrTableVRS1Corrupt)
	}
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-tableVRS1CRCLen:])
	gotCRC := crc32c.Checksum(src[:len(src)-tableVRS1CRCLen])
	if gotCRC != wantCRC {
		return fmt.Errorf("%w: CRC32C mismatch", ErrTableVRS1Corrupt)
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	if colCount != len(schema.cols) {
		return fmt.Errorf("%w: column count mismatch (%d != %d)", ErrTableVRS1Schema, colCount, len(schema.cols))
	}
	gotHash := binary.LittleEndian.Uint64(src[64:72])
	if gotHash != computeTypedSchemaHash(schema) {
		return fmt.Errorf("%w: schema hash mismatch", ErrTableVRS1Schema)
	}
	stripeLen := int(binary.LittleEndian.Uint32(src[72:76]))
	if stripeLen < 0 || tableVRS1HdrLen+stripeLen+tableVRS1CRCLen != len(src) {
		return fmt.Errorf("%w: stripe length mismatch (%d)", ErrTableVRS1Corrupt, stripeLen)
	}
	var id SnapshotIdentity
	copy(id.StoreID[:], src[8:24])
	id.Generation = binary.LittleEndian.Uint64(src[24:32])
	id.PrimaryRoot.Offset = binary.LittleEndian.Uint64(src[32:40])
	id.PrimaryRoot.Length = binary.LittleEndian.Uint32(src[40:44])
	id.FileEnd = binary.LittleEndian.Uint64(src[48:56])
	hdrRows := binary.LittleEndian.Uint64(src[56:64])

	rawStripe := bytes.Clone(src[tableVRS1HdrLen : tableVRS1HdrLen+stripeLen])
	decoded, err := finalizeTableVRS1Index(id, schema, pkCol, rawStripe)
	if err != nil {
		return err
	}
	if uint64(decoded.RowCount) != hdrRows {
		return fmt.Errorf("%w: row count mismatch (%d != %d)", ErrTableVRS1Corrupt, decoded.RowCount, hdrRows)
	}
	out.Identity = decoded.Identity
	out.RowCount = decoded.RowCount
	out.SchemaHash = decoded.SchemaHash
	out.PKCol = decoded.PKCol
	out.schema = decoded.schema
	out.rawStripe = decoded.rawStripe
	out.stripe = decoded.stripe
	out.pkVals = decoded.pkVals
	out.pgmRaw = decoded.pgmRaw
	out.pgmView = decoded.pgmView
	out.hasPGM = decoded.hasPGM
	out.baseKeyKind = decoded.baseKeyKind
	out.builder = nil
	out.delta.Store(nil)
	out.colView.Store(nil)
	return nil
}

// SaveTableVRS1File atomically persists idx to path (write temp + fsync + rename).
func SaveTableVRS1File(path string, idx *TableVRS1Index) error {
	if idx == nil {
		return ErrTableVRS1Schema
	}
	wire := AppendTableVRS1Into(nil, idx)
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vrs1-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(wire); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// LoadTableVRS1File reads and fail-closed validates a persisted TVR1 sidecar file.
func LoadTableVRS1File(path string, schema *TypedTupleSchema, pkCol int) (*TableVRS1Index, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var idx TableVRS1Index
	if err := DecodeTableVRS1Into(data, schema, pkCol, &idx); err != nil {
		return nil, err
	}
	return &idx, nil
}

// FormatRowJSONInto encodes row from idx into dst as compact JSON.
// Used when upper layers require raw JSON representation.
func (idx *TableVRS1Index) FormatRowJSONInto(dst []byte, row int, scratch *storeio.VRT1StripeScratch) ([]byte, error) {
	if idx == nil || row < 0 || row >= idx.RowCount {
		return dst, ErrTableVRS1Corrupt
	}
	var txtBuf [64]byte
	dst = append(dst, '{')
	for ci, c := range idx.schema.cols {
		if ci > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, idx.schema.names[ci]...)
		dst = append(dst, '"', ':')
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			v, isNull, err := idx.ReadRowInt64(ci, row)
			if err != nil {
				return dst, err
			}
			if isNull {
				dst = append(dst, "null"...)
			} else {
				dst = strconv.AppendInt(dst, v, 10)
			}
		case TypedColFloat64:
			vals, nulls, err := idx.stripe.ProjectFloat64ColumnInto(nil, nil, ci, scratch)
			if err != nil {
				return dst, err
			}
			if len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				dst = append(dst, "null"...)
			} else if math.IsNaN(vals[row]) || math.IsInf(vals[row], 0) {
				dst = append(dst, "null"...)
			} else {
				dst = strconv.AppendFloat(dst, vals[row], 'g', -1, 64)
			}
		case TypedColBool:
			vals, nulls, err := idx.stripe.ProjectBoolColumnInto(nil, nil, ci)
			if err != nil {
				return dst, err
			}
			if len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				dst = append(dst, "null"...)
			} else if vals[row] {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case TypedColText:
			raw, isNull, err := idx.stripe.ReadRowText(txtBuf[:0], ci, row, scratch)
			if err != nil {
				return dst, err
			}
			if isNull {
				dst = append(dst, "null"...)
			} else {
				dst = append(dst, '"')
				for _, b := range raw {
					if b == '"' || b == '\\' {
						dst = append(dst, '\\', b)
					} else if b < 0x20 {
						const hex = "0123456789abcdef"
						dst = append(dst, '\\', 'u', '0', '0', hex[b>>4], hex[b&0xf])
					} else {
						dst = append(dst, b)
					}
				}
				dst = append(dst, '"')
			}
		default:
			return dst, ErrTableVRS1Schema
		}
	}
	return append(dst, '}'), nil
}

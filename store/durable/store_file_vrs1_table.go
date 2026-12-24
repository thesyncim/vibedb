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
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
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
	delta       atomic.Pointer[VRS1DeltaOverlay]
	colView     atomic.Pointer[colview.TableView]
}

var _ colview.TableReader = (*TableVRS1Index)(nil)

func typedColKindToView(k TypedColumnKind) colview.ColKind {
	switch k {
	case TypedColInt64, TypedColTimestamp:
		return colview.ColInt64
	case TypedColFloat64:
		return colview.ColFloat64
	case TypedColBool:
		return colview.ColBool
	case TypedColText, TypedColUUID:
		return colview.ColDictText
	default:
		return colview.ColInvalid
	}
}

// VRS1ColViewScratch holds reusable column buffers for TableVRS1Index.AsColViewInto
// so projecting a VRS1 stripe into a concrete colview.TableView allocates zero
// bytes when warm without retaining a materialized copy on TableVRS1Index.
type VRS1ColViewScratch struct {
	cols          []colview.ColView
	ints          [][]int64
	floats        [][]float64
	bools         [][]bool
	uuids         [][][16]byte
	textArenas    [][]byte
	textSpans     [][][]byte
	dictCodes     [][]uint32
	nullBytes     [][]byte
	nullWords     [][]uint64
	stripeScratch storeio.VRT1StripeScratch
}

func (sc *VRS1ColViewScratch) prepare(ncols int) {
	if cap(sc.cols) < ncols {
		sc.cols = make([]colview.ColView, ncols)
	} else {
		sc.cols = sc.cols[:ncols]
		clear(sc.cols)
	}
	if cap(sc.ints) < ncols {
		sc.ints = make([][]int64, ncols)
	} else {
		sc.ints = sc.ints[:ncols]
	}
	if cap(sc.floats) < ncols {
		sc.floats = make([][]float64, ncols)
	} else {
		sc.floats = sc.floats[:ncols]
	}
	if cap(sc.bools) < ncols {
		sc.bools = make([][]bool, ncols)
	} else {
		sc.bools = sc.bools[:ncols]
	}
	if cap(sc.uuids) < ncols {
		sc.uuids = make([][][16]byte, ncols)
	} else {
		sc.uuids = sc.uuids[:ncols]
	}
	if cap(sc.textArenas) < ncols {
		sc.textArenas = make([][]byte, ncols)
	} else {
		sc.textArenas = sc.textArenas[:ncols]
	}
	if cap(sc.textSpans) < ncols {
		sc.textSpans = make([][][]byte, ncols)
	} else {
		sc.textSpans = sc.textSpans[:ncols]
	}
	if cap(sc.dictCodes) < ncols {
		sc.dictCodes = make([][]uint32, ncols)
	} else {
		sc.dictCodes = sc.dictCodes[:ncols]
	}
	if cap(sc.nullBytes) < ncols {
		sc.nullBytes = make([][]byte, ncols)
	} else {
		sc.nullBytes = sc.nullBytes[:ncols]
	}
	if cap(sc.nullWords) < ncols {
		sc.nullWords = make([][]uint64, ncols)
	} else {
		sc.nullWords = sc.nullWords[:ncols]
	}
}

func packNullBytesToUint64Into(dst []uint64, src []byte, rows int) []uint64 {
	if len(src) == 0 || rows <= 0 {
		return nil
	}
	words := colview.NullBitmapWords(rows)
	if cap(dst) < words {
		dst = make([]uint64, words)
	} else {
		dst = dst[:words]
		clear(dst)
	}
	n := len(src)
	if maxBytes := (rows + 7) >> 3; n > maxBytes {
		n = maxBytes
	}
	full := n >> 3
	for i := range full {
		dst[i] = binary.LittleEndian.Uint64(src[i*8:])
	}
	rem := n & 7
	if rem != 0 {
		var w uint64
		base := full * 8
		for j := range rem {
			w |= uint64(src[base+j]) << uint(j*8)
		}
		dst[full] = w
	}
	if tail := rows & 63; tail != 0 {
		dst[words-1] &= (uint64(1) << uint(tail)) - 1
	}
	return dst
}

// AsColViewInto projects all columns of idx into caller-owned reusable scratch
// and returns a concrete colview.TableView (0 B/op, 0 allocs/op warm).
func (idx *TableVRS1Index) AsColViewInto(sc *VRS1ColViewScratch) (colview.TableView, error) {
	if idx == nil || idx.schema == nil {
		return colview.TableView{}, ErrTableVRS1Schema
	}
	if sc == nil {
		sc = &VRS1ColViewScratch{}
	}
	ncols := len(idx.schema.cols)
	rows := idx.RowCount
	sc.prepare(ncols)
	for i, c := range idx.schema.cols {
		cv := colview.ColView{
			Name:     idx.schema.names[i],
			Kind:     typedColKindToView(c.kind),
			RowCount: rows,
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if i == idx.PKCol && len(idx.pkVals) == rows {
				cv.Ints = idx.pkVals
			} else {
				vals, nulls, err := idx.stripe.ProjectInt64ColumnInto(sc.ints[i][:0], sc.nullBytes[i][:0], i)
				if err != nil {
					return colview.TableView{}, err
				}
				sc.ints[i] = vals
				sc.nullBytes[i] = nulls
				cv.Ints = vals
				if len(nulls) != 0 {
					words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
					sc.nullWords[i] = words
					cv.Nulls = words
				}
			}
		case TypedColFloat64:
			vals, nulls, err := idx.stripe.ProjectFloat64ColumnInto(sc.floats[i][:0], sc.nullBytes[i][:0], i, &sc.stripeScratch)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.floats[i] = vals
			sc.nullBytes[i] = nulls
			cv.Floats = vals
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		case TypedColBool:
			vals, nulls, err := idx.stripe.ProjectBoolColumnInto(sc.bools[i][:0], sc.nullBytes[i][:0], i)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.bools[i] = vals
			sc.nullBytes[i] = nulls
			cv.Bools = vals
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		case TypedColText:
			arena, spans, nulls, err := idx.stripe.ProjectTextColumnInto(sc.textArenas[i][:0], sc.textSpans[i][:0], sc.nullBytes[i][:0], i, &sc.stripeScratch)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.textArenas[i] = arena
			sc.textSpans[i] = spans
			sc.nullBytes[i] = nulls
			codes := sc.dictCodes[i]
			if cap(codes) < rows {
				codes = make([]uint32, rows)
				for r := range rows {
					codes[r] = uint32(r)
				}
			} else if len(codes) != rows {
				codes = codes[:rows]
				for r := range rows {
					codes[r] = uint32(r)
				}
			}
			sc.dictCodes[i] = codes
			cv.DictCodes = codes
			cv.Dict = spans
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		case TypedColUUID:
			vals, nulls, err := idx.stripe.ProjectUUIDColumnInto(sc.uuids[i][:0], sc.nullBytes[i][:0], i)
			if err != nil {
				return colview.TableView{}, err
			}
			sc.uuids[i] = vals
			sc.nullBytes[i] = nulls
			spans := sc.textSpans[i]
			if cap(spans) < rows {
				spans = make([][]byte, rows)
			} else {
				spans = spans[:rows]
			}
			for r := range rows {
				spans[r] = vals[r][:]
			}
			sc.textSpans[i] = spans
			codes := sc.dictCodes[i]
			if cap(codes) < rows {
				codes = make([]uint32, rows)
				for r := range rows {
					codes[r] = uint32(r)
				}
			} else if len(codes) != rows {
				codes = codes[:rows]
				for r := range rows {
					codes[r] = uint32(r)
				}
			}
			sc.dictCodes[i] = codes
			cv.DictCodes = codes
			cv.Dict = spans
			if len(nulls) != 0 {
				words := packNullBytesToUint64Into(sc.nullWords[i][:0], nulls, rows)
				sc.nullWords[i] = words
				cv.Nulls = words
			}
		default:
			return colview.TableView{}, ErrTableVRS1Schema
		}
		sc.cols[i] = cv
	}
	return colview.NewTableView(sc.cols, rows), nil
}

func (idx *TableVRS1Index) ensureColView() *colview.TableView {
	if idx == nil || idx.schema == nil {
		return nil
	}
	if v := idx.colView.Load(); v != nil {
		return v
	}
	var sc VRS1ColViewScratch
	built, err := idx.AsColViewInto(&sc)
	if err != nil {
		return nil
	}
	ptr := &built
	if idx.colView.CompareAndSwap(nil, ptr) {
		return ptr
	}
	return idx.colView.Load()
}

// AsColView exposes idx through the shared zero-allocation colview.TableReader
// contract, matching (*store.InMemSnapshot).AsColView. Returns nil when idx is nil.
func (idx *TableVRS1Index) AsColView() colview.TableReader {
	if idx == nil {
		return nil
	}
	return idx
}

// Len returns the number of rows in idx.
func (idx *TableVRS1Index) Len() int {
	if idx == nil {
		return 0
	}
	return idx.RowCount
}

// NumCols returns the number of columns in idx's schema.
func (idx *TableVRS1Index) NumCols() int {
	if idx == nil || idx.schema == nil {
		return 0
	}
	return len(idx.schema.cols)
}

// Kind returns the colview.ColKind of column col, or colview.ColInvalid if out of bounds.
func (idx *TableVRS1Index) Kind(col int) colview.ColKind {
	if idx == nil || idx.schema == nil || col < 0 || col >= len(idx.schema.cols) {
		return colview.ColInvalid
	}
	return typedColKindToView(idx.schema.cols[col].kind)
}

// ColName returns the schema name of column col, or "" if out of bounds.
func (idx *TableVRS1Index) ColName(col int) string {
	if idx == nil || idx.schema == nil || col < 0 || col >= len(idx.schema.names) {
		return ""
	}
	return idx.schema.names[col]
}

// IsNull reports whether (col, row) is NULL or out of bounds.
func (idx *TableVRS1Index) IsNull(col, row int) bool {
	if v := idx.ensureColView(); v != nil {
		return v.IsNull(col, row)
	}
	return true
}

// Int64 returns the non-NULL int64/timestamp value at (col, row) and true.
// Before the lazy colview is materialized it serves directly from pkVals or
// CompactVRT1Stripe.ReadRowInt64 without materializing other columns.
func (idx *TableVRS1Index) Int64(col, row int) (int64, bool) {
	if idx == nil || idx.schema == nil || col < 0 || col >= len(idx.schema.cols) || row < 0 || row >= idx.RowCount {
		return 0, false
	}
	if v := idx.colView.Load(); v != nil {
		return v.Int64(col, row)
	}
	k := idx.schema.cols[col].kind
	if k != TypedColInt64 && k != TypedColTimestamp {
		return 0, false
	}
	val, isNull, err := idx.ReadRowInt64(col, row)
	if err != nil || isNull {
		return 0, false
	}
	return val, true
}

// Float64 returns the non-NULL float64 value at (col, row) and true.
func (idx *TableVRS1Index) Float64(col, row int) (float64, bool) {
	if v := idx.ensureColView(); v != nil {
		return v.Float64(col, row)
	}
	return 0, false
}

// Bool returns the non-NULL bool value at (col, row) and true.
func (idx *TableVRS1Index) Bool(col, row int) (bool, bool) {
	if v := idx.ensureColView(); v != nil {
		return v.Bool(col, row)
	}
	return false, false
}

// DictBytes returns a zero-copy byte slice for the non-NULL text cell at (col, row) and true.
func (idx *TableVRS1Index) DictBytes(col, row int) ([]byte, bool) {
	if v := idx.ensureColView(); v != nil {
		return v.DictBytes(col, row)
	}
	return nil, false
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

// MatchesTableState reports whether idx matches c's currently published visible state.
func (idx *TableVRS1Index) MatchesTableState(c *Table) bool {
	if idx == nil || c == nil || c.primaryUnifiedOverlay.hasPending() {
		return false
	}
	st := c.visibleState.Load()
	if st == nil {
		return false
	}
	if idx.Identity.StoreID != c.storeID ||
		idx.Identity.Generation != st.root.Generation ||
		idx.Identity.PrimaryRoot != st.root.PrimaryRoot ||
		idx.Identity.FileEnd != st.fileEnd {
		return false
	}
	return c.observeLogicalView(true).generation == idx.Identity.Generation
}

// MatchesBaseState reports whether idx matches c's currently published physical
// root state, ignoring pending records in c.primaryUnifiedOverlay. Callers that
// also apply a matching VRS1DeltaOverlay use this to keep VRS1 live across
// buffered OLTP writes without rebuilding the full base stripe.
func (idx *TableVRS1Index) MatchesBaseState(c *Table) bool {
	if idx == nil || c == nil {
		return false
	}
	st := c.visibleState.Load()
	if st == nil {
		return false
	}
	return idx.Identity.StoreID == c.storeID &&
		idx.Identity.Generation == st.root.Generation &&
		idx.Identity.PrimaryRoot == st.root.PrimaryRoot &&
		idx.Identity.FileEnd == st.fileEnd
}

// AttachVRS1 installs idx atomically on c. Readers validate SnapshotIdentity
// wait-free, so any subsequent write invalidates idx automatically with zero locks.
func (c *Table) AttachVRS1(idx *TableVRS1Index) {
	if c == nil {
		return
	}
	c.attachedVRS1.Store(idx)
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

const (
	vrs1PoolMaxRows      = 4096
	vrs1PoolMaxTextArena = 128 << 10
	vrs1PoolMaxTextSpans = 8192
)

type vrs1TextSpan struct {
	col, row, off, n uint32
}

type vrs1ByteBuf struct {
	b []byte
}

type vrs1BuildScratch struct {
	nullBits      [][]byte
	hasNull       []bool
	ints          [][]int64
	floats        [][]float64
	bools         [][]bool
	texts         [][][]byte
	textArena     []byte
	textSpans     []vrs1TextSpan
	colIdx        []int
	unescBuf      []byte
	inputs        []storeio.VRT1ColumnInput
	stripeScratch storeio.VRT1StripeScratch
}

var (
	vrs1BuildScratchPool sync.Pool
	vrs1PKNullBufPool    sync.Pool
)

func getVRS1PKNullBuf(n int) *vrs1ByteBuf {
	if p, ok := vrs1PKNullBufPool.Get().(*vrs1ByteBuf); ok {
		if cap(p.b) < n {
			p.b = make([]byte, n)
		} else {
			p.b = p.b[:n]
			clear(p.b)
		}
		return p
	}
	return &vrs1ByteBuf{b: make([]byte, n)}
}

func putVRS1PKNullBuf(p *vrs1ByteBuf) {
	if p == nil || cap(p.b) > (vrs1PoolMaxRows+7)/8 {
		return
	}
	vrs1PKNullBufPool.Put(p)
}

func getVRS1BuildScratch() *vrs1BuildScratch {
	if p, ok := vrs1BuildScratchPool.Get().(*vrs1BuildScratch); ok {
		return p
	}
	return &vrs1BuildScratch{}
}

func putVRS1BuildScratch(sc *vrs1BuildScratch) {
	if sc == nil {
		return
	}
	if cap(sc.textArena) > vrs1PoolMaxTextArena ||
		cap(sc.textSpans) > vrs1PoolMaxTextSpans ||
		cap(sc.unescBuf) > vrs1PoolMaxTextArena {
		// Drop oversized build scratch (including embedded stripeScratch) so
		// GC reclaims peak build buffers immediately after a large snapshot build.
		return
	}
	for i := range sc.texts {
		if cap(sc.texts[i]) > vrs1PoolMaxRows {
			return
		}
		clear(sc.texts[i])
		sc.texts[i] = sc.texts[i][:0]
	}
	for i := range sc.ints {
		if cap(sc.ints[i]) > vrs1PoolMaxRows {
			return
		}
		sc.ints[i] = sc.ints[i][:0]
	}
	for i := range sc.floats {
		if cap(sc.floats[i]) > vrs1PoolMaxRows {
			return
		}
		sc.floats[i] = sc.floats[i][:0]
	}
	for i := range sc.bools {
		if cap(sc.bools[i]) > vrs1PoolMaxRows {
			return
		}
		sc.bools[i] = sc.bools[i][:0]
	}
	for i := range sc.nullBits {
		if cap(sc.nullBits[i]) > (vrs1PoolMaxRows+7)/8 {
			return
		}
		sc.nullBits[i] = sc.nullBits[i][:0]
	}
	clear(sc.hasNull)
	sc.hasNull = sc.hasNull[:0]
	clear(sc.inputs)
	sc.inputs = sc.inputs[:0]
	sc.textArena = sc.textArena[:0]
	sc.textSpans = sc.textSpans[:0]
	sc.unescBuf = sc.unescBuf[:0]
	sc.colIdx = sc.colIdx[:0]
	vrs1BuildScratchPool.Put(sc)
}

func (sc *vrs1BuildScratch) prepare(ncols int) {
	if cap(sc.nullBits) < ncols {
		sc.nullBits = make([][]byte, ncols)
	} else {
		sc.nullBits = sc.nullBits[:ncols]
	}
	if cap(sc.hasNull) < ncols {
		sc.hasNull = make([]bool, ncols)
	} else {
		sc.hasNull = sc.hasNull[:ncols]
		clear(sc.hasNull)
	}
	if cap(sc.ints) < ncols {
		sc.ints = make([][]int64, ncols)
	} else {
		sc.ints = sc.ints[:ncols]
	}
	if cap(sc.floats) < ncols {
		sc.floats = make([][]float64, ncols)
	} else {
		sc.floats = sc.floats[:ncols]
	}
	if cap(sc.bools) < ncols {
		sc.bools = make([][]bool, ncols)
	} else {
		sc.bools = sc.bools[:ncols]
	}
	if cap(sc.texts) < ncols {
		sc.texts = make([][][]byte, ncols)
	} else {
		sc.texts = sc.texts[:ncols]
	}
	if cap(sc.inputs) < ncols {
		sc.inputs = make([]storeio.VRT1ColumnInput, ncols)
	} else {
		sc.inputs = sc.inputs[:ncols]
		clear(sc.inputs)
	}
}

func (sc *vrs1BuildScratch) setNull(col, row int) {
	byteIdx := row >> 3
	bm := sc.nullBits[col]
	if byteIdx >= len(bm) {
		need := byteIdx + 1
		if cap(bm) < need {
			size := cap(bm) * 2
			if size < need {
				size = need
			}
			grown := make([]byte, need, size)
			copy(grown, bm)
			bm = grown
		} else {
			prev := len(bm)
			bm = bm[:need]
			clear(bm[prev:need])
		}
		sc.nullBits[col] = bm
	}
	bm[byteIdx] |= 1 << (uint(row) & 7)
	sc.hasNull[col] = true
}

func finalizeTableVRS1Index(id SnapshotIdentity, schema *TypedTupleSchema, pkCol int, rawStripe []byte) (*TableVRS1Index, error) {
	stripe, err := OpenTypedTupleStripe(rawStripe, schema)
	if err != nil {
		return nil, err
	}
	rowCount := stripe.RowCount()
	effectivePK := -1
	var pkVals []int64
	var pgmRaw []byte
	var pgmView storeio.VLI2View
	var hasPGM bool
	if pkCol >= 0 && pkCol < len(schema.cols) {
		k := schema.cols[pkCol].kind
		if (k == TypedColInt64 || k == TypedColTimestamp) && rowCount > 0 {
			nullBuf := getVRS1PKNullBuf((rowCount + 7) / 8)
			vals, nulls, pErr := stripe.ProjectInt64ColumnInto(make([]int64, rowCount), nullBuf.b, pkCol)
			if pErr == nil && len(vals) == rowCount {
				ok := true
				for r := range rowCount {
					if len(nulls) != 0 && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
						ok = false
						break
					}
					if r > 0 && vals[r] <= vals[r-1] {
						ok = false
						break
					}
				}
				if ok {
					effectivePK = pkCol
					pkVals = vals
					if len(vals) >= vrs1PGMMinRows {
						if raw, view, vErr := storeio.BuildVLI2Int64Into(nil, vals, storeio.VLI2DefaultEpsilon); vErr == nil && view.Len() == uint64(len(vals)) {
							pgmRaw = raw
							pgmView = view
							hasPGM = true
						}
					}
				}
			}
			putVRS1PKNullBuf(nullBuf)
		} else if (k == TypedColInt64 || k == TypedColTimestamp) && rowCount == 0 {
			effectivePK = pkCol
		}
	}
	return &TableVRS1Index{
		Identity:   id,
		RowCount:   rowCount,
		SchemaHash: computeTypedSchemaHash(schema),
		PKCol:      effectivePK,
		schema:     schema,
		rawStripe:  rawStripe,
		stripe:     stripe,
		pkVals:     pkVals,
		pgmRaw:     pgmRaw,
		pgmView:    pgmView,
		hasPGM:     hasPGM,
	}, nil
}

// BuildTableVRS1FromTuples builds a snapshot-pinned TableVRS1Index directly from
// canonical VRT1 tuples with zero JSON encoding or parsing.
func BuildTableVRS1FromTuples(
	id SnapshotIdentity,
	schema *TypedTupleSchema,
	pkCol int,
	tuples [][]byte,
	scratch *TypedTupleStripeScratch,
) (*TableVRS1Index, error) {
	if schema == nil || schema.stripe == nil {
		return nil, ErrTableVRS1Schema
	}
	raw, err := EncodeTypedTuplesToStripeInto(nil, schema, tuples, scratch)
	if err != nil {
		return nil, err
	}
	return finalizeTableVRS1Index(id, schema, pkCol, raw)
}

// BuildTableVRS1FromSnapshot builds a snapshot-pinned TableVRS1Index from s.
// Columnar VCSB tables transpose straight from columnbatch.Batch with zero JSON;
// VCS1 document tables parse top-level fields with stack-backed vibejson index.
func BuildTableVRS1FromSnapshot(
	s *Snapshot,
	schema *TypedTupleSchema,
	pkCol int,
) (*TableVRS1Index, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if schema == nil || schema.stripe == nil {
		return nil, ErrTableVRS1Schema
	}
	estRows := int(s.Len())
	if estRows < 0 {
		estRows = 0
	}
	ncols := len(schema.cols)
	sc := getVRS1BuildScratch()
	defer putVRS1BuildScratch(sc)
	sc.prepare(ncols)
	estNullBytes := (estRows + 7) / 8
	textCols := 0
	for i, c := range schema.cols {
		if cap(sc.nullBits[i]) < estNullBytes {
			sc.nullBits[i] = make([]byte, estNullBytes)
		} else {
			sc.nullBits[i] = sc.nullBits[i][:estNullBytes]
			clear(sc.nullBits[i])
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if cap(sc.ints[i]) < estRows {
				sc.ints[i] = make([]int64, 0, estRows)
			} else {
				sc.ints[i] = sc.ints[i][:0]
			}
		case TypedColFloat64:
			if cap(sc.floats[i]) < estRows {
				sc.floats[i] = make([]float64, 0, estRows)
			} else {
				sc.floats[i] = sc.floats[i][:0]
			}
		case TypedColBool:
			if cap(sc.bools[i]) < estRows {
				sc.bools[i] = make([]bool, 0, estRows)
			} else {
				sc.bools[i] = sc.bools[i][:0]
			}
		case TypedColText:
			textCols++
			if cap(sc.texts[i]) < estRows {
				sc.texts[i] = make([][]byte, 0, estRows)
			} else {
				sc.texts[i] = sc.texts[i][:0]
			}
		default:
			return nil, fmt.Errorf("%w: snapshot build does not support kind %d", ErrTableVRS1Schema, c.kind)
		}
	}
	if textCols > 0 && estRows > 0 {
		estArena := min(estRows*32*textCols, 1<<20)
		if cap(sc.textArena) < estArena {
			sc.textArena = make([]byte, 0, estArena)
		}
		estSpans := min(estRows*textCols, 65536)
		if cap(sc.textSpans) < estSpans {
			sc.textSpans = make([]vrs1TextSpan, 0, estSpans)
		}
	}
	ints := sc.ints
	floats := sc.floats
	bools := sc.bools
	texts := sc.texts
	textArena := sc.textArena[:0]
	textSpans := sc.textSpans[:0]

	rowCount := 0
	var keyTracker vrs1KeyTracker
	trackKeys := pkCol >= 0 && pkCol < ncols &&
		(schema.cols[pkCol].kind == TypedColInt64 || schema.cols[pkCol].kind == TypedColTimestamp)
	if trackKeys {
		keyTracker.reset()
	}
	if s.collection.isColumnar() {
		batch := columnbatch.GetBatch()
		defer columnbatch.PutBatch(batch)
		if cap(sc.colIdx) < ncols {
			sc.colIdx = make([]int, ncols)
		} else {
			sc.colIdx = sc.colIdx[:ncols]
		}
		colIdx := sc.colIdx
		for i, name := range schema.names {
			found := -1
			for bi, spec := range s.collection.options.ColumnarCols {
				if spec.Name == name {
					found = bi
					break
				}
			}
			if found < 0 {
				return nil, fmt.Errorf("%w: columnar column %q missing", ErrTableVRS1Schema, name)
			}
			colIdx[i] = found
		}
		err := s.ScanColumnarInto(colIdx, batch, func(b *columnbatch.Batch) error {
			for r := range b.Rows {
				for i, c := range schema.cols {
					bc := &b.Cols[i]
					if bc.IsNull(r) {
						sc.setNull(i, rowCount)
						switch c.kind {
						case TypedColInt64, TypedColTimestamp:
							ints[i] = append(ints[i], 0)
						case TypedColFloat64:
							floats[i] = append(floats[i], 0)
						case TypedColBool:
							bools[i] = append(bools[i], false)
						case TypedColText:
							texts[i] = append(texts[i], nil)
						}
						continue
					}
					switch c.kind {
					case TypedColInt64, TypedColTimestamp:
						if bc.Type != columnbatch.TypeInt64 {
							return ErrTableVRS1Schema
						}
						ints[i] = append(ints[i], bc.I64[r])
					case TypedColFloat64:
						switch bc.Type {
						case columnbatch.TypeFloat64:
							floats[i] = append(floats[i], bc.F64[r])
						case columnbatch.TypeInt64:
							floats[i] = append(floats[i], float64(bc.I64[r]))
						default:
							return ErrTableVRS1Schema
						}
					case TypedColBool:
						if bc.Type != columnbatch.TypeBool {
							return ErrTableVRS1Schema
						}
						bools[i] = append(bools[i], bc.Bool(r))
					case TypedColText:
						if bc.Type != columnbatch.TypeBytes {
							return ErrTableVRS1Schema
						}
						raw := bc.Bytes(r)
						off := len(textArena)
						if uint64(off)+uint64(len(raw)) > math.MaxUint32 || uint64(rowCount) > math.MaxUint32 {
							return ErrTableVRS1Schema
						}
						textArena = append(textArena, raw...)
						textSpans = append(textSpans, vrs1TextSpan{col: uint32(i), row: uint32(rowCount), off: uint32(off), n: uint32(len(raw))})
						texts[i] = append(texts[i], nil)
					}
				}
				rowCount++
			}
			return nil
		})
		sc.textArena = textArena
		sc.textSpans = textSpans
		if err != nil {
			return nil, err
		}
	} else {
		var entries [32]vibejson.IndexEntry
		unescBuf := sc.unescBuf[:0]
		err := s.RangeRaw(func(rawKey, doc []byte) error {
			if IsTypedTuple(doc) {
				if err := validateTypedTupleHeader(schema, doc); err != nil {
					return err
				}
				bitmap := doc[typedTupleHeaderBytes:schema.fixedStart]
				fixed := doc[schema.fixedStart:schema.varOffStart]
				varOff := doc[schema.varOffStart:schema.varDataOff]
				varData := doc[schema.varDataOff:]
				varLen := uint32(len(varData))
				var prev uint32
				for i, c := range schema.cols {
					isNull := (bitmap[i>>3] & (1 << (uint(i) & 7))) != 0
					if c.kind == TypedColText {
						end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
						if end < prev || end > varLen {
							return ErrTableVRS1Schema
						}
						if isNull {
							if end != prev {
								return ErrTableVRS1Schema
							}
							sc.setNull(i, rowCount)
							texts[i] = append(texts[i], nil)
						} else {
							raw := varData[prev:end]
							off := len(textArena)
							if uint64(off)+uint64(len(raw)) > math.MaxUint32 || uint64(rowCount) > math.MaxUint32 {
								return ErrTableVRS1Schema
							}
							textArena = append(textArena, raw...)
							textSpans = append(textSpans, vrs1TextSpan{col: uint32(i), row: uint32(rowCount), off: uint32(off), n: uint32(len(raw))})
							texts[i] = append(texts[i], nil)
						}
						prev = end
						continue
					}
					if isNull {
						if i == pkCol {
							trackKeys = false
						}
						sc.setNull(i, rowCount)
						switch c.kind {
						case TypedColInt64, TypedColTimestamp:
							ints[i] = append(ints[i], 0)
						case TypedColFloat64:
							floats[i] = append(floats[i], 0)
						case TypedColBool:
							bools[i] = append(bools[i], false)
						}
						continue
					}
					switch c.kind {
					case TypedColInt64, TypedColTimestamp:
						v := int64(binary.LittleEndian.Uint64(fixed[c.offset:]))
						ints[i] = append(ints[i], v)
						if trackKeys && i == pkCol {
							keyTracker.observe(rawKey, v)
						}
					case TypedColFloat64:
						floats[i] = append(floats[i], math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:])))
					case TypedColBool:
						b := fixed[c.offset]
						if b > 1 {
							return ErrTableVRS1Schema
						}
						bools[i] = append(bools[i], b == 1)
					default:
						return ErrTableVRS1Schema
					}
				}
				if prev != varLen {
					return ErrTableVRS1Schema
				}
				rowCount++
				return nil
			}
			idx, err := vibejson.BuildIndex(doc, entries[:])
			var root vibejson.Node
			if errors.Is(err, document.ErrIndexFull) {
				parsed, parseErr := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
				if parseErr != nil {
					return parseErr
				}
				root = parsed.Node()
			} else if err != nil {
				return err
			} else {
				root = idx.Root()
			}
			for i, c := range schema.cols {
				node, ok := root.Get(schema.names[i])
				if !ok || node.Kind() == document.Null {
					if i == pkCol {
						trackKeys = false
					}
					sc.setNull(i, rowCount)
					switch c.kind {
					case TypedColInt64, TypedColTimestamp:
						ints[i] = append(ints[i], 0)
					case TypedColFloat64:
						floats[i] = append(floats[i], 0)
					case TypedColBool:
						bools[i] = append(bools[i], false)
					case TypedColText:
						texts[i] = append(texts[i], nil)
					}
					continue
				}
				switch c.kind {
				case TypedColInt64, TypedColTimestamp:
					if node.Kind() != document.Number {
						return ErrTableVRS1Schema
					}
					v, ok := node.Int64()
					if !ok {
						return ErrTableVRS1Schema
					}
					ints[i] = append(ints[i], v)
					if trackKeys && i == pkCol {
						keyTracker.observe(rawKey, v)
					}
				case TypedColFloat64:
					if node.Kind() != document.Number {
						return ErrTableVRS1Schema
					}
					f, ok := node.Float64()
					if !ok {
						return ErrTableVRS1Schema
					}
					floats[i] = append(floats[i], f)
				case TypedColBool:
					if node.Kind() != document.Bool {
						return ErrTableVRS1Schema
					}
					b, ok := node.Bool()
					if !ok {
						return ErrTableVRS1Schema
					}
					bools[i] = append(bools[i], b)
				case TypedColText:
					if node.Kind() != document.String {
						return ErrTableVRS1Schema
					}
					var raw []byte
					if cleanRaw, clean := node.StringBytes(); clean {
						raw = cleanRaw
					} else {
						var ok bool
						unescBuf, ok = node.AppendText(unescBuf[:0])
						if !ok {
							return ErrTableVRS1Schema
						}
						raw = unescBuf
					}
					off := len(textArena)
					if uint64(off)+uint64(len(raw)) > math.MaxUint32 || uint64(rowCount) > math.MaxUint32 {
						return ErrTableVRS1Schema
					}
					textArena = append(textArena, raw...)
					textSpans = append(textSpans, vrs1TextSpan{col: uint32(i), row: uint32(rowCount), off: uint32(off), n: uint32(len(raw))})
					texts[i] = append(texts[i], nil)
				}
			}
			rowCount++
			return nil
		})
		sc.unescBuf = unescBuf
		sc.textArena = textArena
		sc.textSpans = textSpans
		if err != nil {
			return nil, err
		}
	}

	// Materialize borrowed text spans after textArena stops growing.
	for _, sp := range textSpans {
		texts[sp.col][sp.row] = textArena[sp.off : sp.off+sp.n]
	}

	// Pack per-column NULL bitmaps and VRT1ColumnInputs.
	inputs := sc.inputs
	nb := (rowCount + 7) / 8
	for i, c := range schema.cols {
		var bm []byte
		if sc.hasNull[i] {
			if len(sc.nullBits[i]) < nb {
				prev := len(sc.nullBits[i])
				if cap(sc.nullBits[i]) < nb {
					grown := make([]byte, nb)
					copy(grown, sc.nullBits[i])
					sc.nullBits[i] = grown
				} else {
					sc.nullBits[i] = sc.nullBits[i][:nb]
					clear(sc.nullBits[i][prev:nb])
				}
			}
			bm = sc.nullBits[i][:nb]
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColumnKind(c.kind), Nulls: bm, Ints: ints[i]}
		case TypedColFloat64:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColFloat64, Nulls: bm, Floats: floats[i]}
		case TypedColBool:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColBool, Nulls: bm, Bools: bools[i]}
		case TypedColText:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColText, Nulls: bm, Texts: texts[i]}
		}
	}

	rawStripe, err := storeio.EncodeCompactVRT1StripeInto(nil, schema.stripe, rowCount, inputs, &sc.stripeScratch)
	if err != nil {
		return nil, err
	}
	built, err := finalizeTableVRS1Index(snapshotIdentityOf(s), schema, pkCol, rawStripe)
	if err != nil {
		return nil, err
	}
	if trackKeys && built.PKCol >= 0 {
		built.baseKeyKind = keyTracker.result()
	}
	return built, nil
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

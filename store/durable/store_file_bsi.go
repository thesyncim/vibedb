package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

const (
	tableBSIMagic0 = 'T'
	tableBSIMagic1 = 'B'
	tableBSIMagic2 = 'I'
	tableBSIMagic3 = '1'
	tableBSIVer    = 1
	tableBSIHdrLen = 80
)

var (
	// ErrTableBSICorrupt is returned when a persisted TBI1 block fails framing,
	// CRC32C, trailing-byte, or inner BSI1 validation.
	ErrTableBSICorrupt = errors.New("vibedb: corrupt table BSI index")
	// ErrTableBSIUnsupported is returned when querying a column that was marked
	// unsupported (non-integer, mixed, or out-of-range) during index build.
	ErrTableBSIUnsupported = errors.New("vibedb: column unsupported by table BSI index")
	// ErrTableBSINotFound is returned when a requested column name is not indexed.
	ErrTableBSINotFound = errors.New("vibedb: column not found in table BSI index")
)

// SnapshotIdentity stamps a TableBSIIndex to an exact immutable Snapshot cut.
type SnapshotIdentity struct {
	StoreID     [16]byte
	Generation  uint64
	PrimaryRoot storeio.PageRef
	FileEnd     uint64
}

func (s *Snapshot) identity() SnapshotIdentity {
	return SnapshotIdentity{
		StoreID:     s.collection.storeID,
		Generation:  s.state.root.Generation,
		PrimaryRoot: s.state.root.PrimaryRoot,
		FileEnd:     s.state.fileEnd,
	}
}

// TableBSIColumn holds one indexed column's metadata and zero-copy BSIView.
type TableBSIColumn struct {
	Name      string
	Supported bool
	raw       []byte
	view      storeio.BSIView
}

// TableBSIIndex is a snapshot-pinned, CRC32C-protected collection of VRP1+EF16
// BSI1 bit-sliced indexes built from real durable .vjc column blocks. All OLAP
// queries run purely over compressed slices without touching any .vjc data page.
type TableBSIIndex struct {
	Identity SnapshotIdentity
	RowCount uint64
	Cols     []TableBSIColumn
}

// MatchesSnapshot reports whether idx was built from the exact same immutable
// Snapshot cut as s (StoreID, Generation, PrimaryRoot, and FileEnd).
func (idx *TableBSIIndex) MatchesSnapshot(s *Snapshot) bool {
	if idx == nil || s == nil || s.collection == nil || s.state == nil {
		return false
	}
	return idx.Identity == s.identity()
}

func sidecarLookup[C any, V any](cols []C, name string, get func(*C) (string, bool, *V)) (*V, bool) {
	for i := range cols {
		colName, sup, v := get(&cols[i])
		if colName == name {
			if !sup {
				return nil, false
			}
			return v, true
		}
	}
	return nil, false
}

func sidecarResolve[C any, V any](cols []C, name string, notFound, unsupported error, get func(*C) (string, bool, *V)) (*V, error) {
	for i := range cols {
		colName, sup, v := get(&cols[i])
		if colName == name {
			if !sup {
				return nil, unsupported
			}
			return v, nil
		}
	}
	return nil, notFound
}

func sidecarTotalBytes[C any](cols []C, rawLen func(*C) int) int {
	total := 0
	for i := range cols {
		total += rawLen(&cols[i])
	}
	return total
}

func bsiColMeta(c *TableBSIColumn) (string, bool, *storeio.BSIView) {
	return c.Name, c.Supported, &c.view
}

func bsiColRawLen(c *TableBSIColumn) int { return len(c.raw) }

func appendSidecarTable[C any](
	dst []byte,
	magic [4]byte,
	ver byte,
	id SnapshotIdentity,
	rowCount uint64,
	cols []C,
	entry func(*C) (string, bool, []byte),
) []byte {
	start := len(dst)
	dst = appendSidecarIdentityHeader(dst, magic, ver, uint16(len(cols)), false, 0, id, rowCount)
	for i := range cols {
		name, supported, raw := entry(&cols[i])
		dst = appendSidecarStr(dst, name)
		dst = appendSidecarOptionalBlob(dst, supported, raw)
	}
	return binary.LittleEndian.AppendUint32(dst, storeio.PageChecksum(dst[start:]))
}

// Column returns the validated BSIView for name, or (nil, false) if absent or unsupported.
func (idx *TableBSIIndex) Column(name string) (*storeio.BSIView, bool) {
	if idx == nil {
		return nil, false
	}
	return sidecarLookup(idx.Cols, name, bsiColMeta)
}

// ColumnAt returns the validated BSIView for ordinal i, or (nil, false) if invalid/unsupported.
func (idx *TableBSIIndex) ColumnAt(i int) (*storeio.BSIView, bool) {
	if idx == nil || i < 0 || i >= len(idx.Cols) || !idx.Cols[i].Supported {
		return nil, false
	}
	return &idx.Cols[i].view, true
}

// Bytes returns the total compressed BSI byte size across all supported columns.
func (idx *TableBSIIndex) Bytes() int {
	if idx == nil {
		return 0
	}
	return sidecarTotalBytes(idx.Cols, bsiColRawLen)
}

func (idx *TableBSIIndex) resolveCol(name string) (*storeio.BSIView, error) {
	if idx == nil {
		return nil, ErrTableBSINotFound
	}
	return sidecarResolve(idx.Cols, name, ErrTableBSINotFound, ErrTableBSIUnsupported, bsiColMeta)
}

func buildTableSidecarIndex[C any](
	s *Snapshot,
	cols []string,
	scratch *ColumnBlockScratch,
	label string,
	onBlock func(c int, cb *storeio.ColumnBlock, rows int) bool,
	onRow func(c int, raw []byte, found bool) bool,
	dropCol func(c int),
	buildCol func(c int, name string) (C, error),
) (SnapshotIdentity, uint64, []C, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return SnapshotIdentity{}, 0, nil, ErrClosed
	}
	if !s.HasDocumentLeaves() {
		return SnapshotIdentity{}, 0, nil, fmt.Errorf("vibedb: snapshot has no document leaves for %s build", label)
	}
	if scratch == nil {
		scratch = &ColumnBlockScratch{}
	}
	filter, err := NewProjectionFilter(cols)
	if err != nil {
		return SnapshotIdentity{}, 0, nil, err
	}
	ptrs := make([]vibejson.CompiledPointer, len(cols))
	for i, p := range cols {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return SnapshotIdentity{}, 0, nil, err
		}
		ptrs[i] = cp
	}
	supported := make([]bool, len(cols))
	for i := range cols {
		supported[i] = true
	}
	drop := func(c int) {
		supported[c] = false
		dropCol(c)
	}
	var totalRows uint64
	visitFn := func(rows int, columns []storeio.ColumnBlock) error {
		totalRows += uint64(rows)
		for c := range cols {
			if supported[c] && !onBlock(c, &columns[c], rows) {
				drop(c)
			}
		}
		return nil
	}
	rowFn := func(raw []byte) error {
		totalRows++
		for c := range cols {
			if !supported[c] {
				continue
			}
			v, found, err := ptrs[c].GetRaw(raw)
			if err != nil || !onRow(c, v.Bytes(), found) {
				drop(c)
			}
		}
		return nil
	}
	if _, err := s.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, scratch, visitFn, rowFn); err != nil {
		return SnapshotIdentity{}, 0, nil, err
	}
	outCols := make([]C, len(cols))
	for c, name := range cols {
		if !supported[c] {
			col, err := buildCol(-1, name)
			if err != nil {
				return SnapshotIdentity{}, 0, nil, err
			}
			outCols[c] = col
			continue
		}
		col, err := buildCol(c, name)
		if err != nil {
			return SnapshotIdentity{}, 0, nil, err
		}
		outCols[c] = col
	}
	return s.identity(), totalRows, outCols, nil
}

// BuildTableBSIIndex scans s once sequentially via VisitColumnBlocks and builds
// FOR-shifted VRP1+EF16 BSI1 indexes for all integer/NULL columns in cols.
// Non-integer, escaped, or mixed-type columns are cleanly marked unsupported so
// callers never observe false results.
func BuildTableBSIIndex(s *Snapshot, cols []string, scratch *ColumnBlockScratch) (*TableBSIIndex, error) {
	vals := make([][]int64, len(cols))
	valid := make([][]bool, len(cols))
	var bsiSc storeio.BSIScratch
	id, totalRows, outCols, err := buildTableSidecarIndex(
		s, cols, scratch, "BSI",
		func(c int, cb *storeio.ColumnBlock, rows int) bool {
			var ok bool
			vals[c], valid[c], ok = appendSidecarIntBlock(vals[c], valid[c], cb, rows)
			return ok
		},
		func(c int, raw []byte, found bool) bool {
			if !found {
				vals[c] = append(vals[c], 0)
				valid[c] = append(valid[c], false)
				return true
			}
			iv, ok, isNull := parseStrictCanonicalInt64(raw)
			if !ok {
				return false
			}
			vals[c] = append(vals[c], iv)
			valid[c] = append(valid[c], !isNull)
			return true
		},
		func(c int) { vals[c], valid[c] = nil, nil },
		func(c int, name string) (TableBSIColumn, error) {
			col := TableBSIColumn{Name: name}
			if c < 0 {
				return col, nil
			}
			raw, err := storeio.BuildBSIInto(nil, vals[c], valid[c], &bsiSc)
			if err != nil {
				return col, err
			}
			if err := storeio.OpenBSIInto(raw, &col.view); err != nil {
				return col, err
			}
			col.raw = raw
			col.Supported = true
			return col, nil
		},
	)
	if err != nil {
		return nil, err
	}
	return &TableBSIIndex{Identity: id, RowCount: totalRows, Cols: outCols}, nil
}

var bsiNullLiteral = []byte("null")

func parseStrictCanonicalInt64(raw []byte) (val int64, ok, isNull bool) {
	if bytes.Equal(raw, bsiNullLiteral) {
		return 0, true, true
	}
	if len(raw) == 0 {
		return 0, false, false
	}
	i := 0
	if raw[0] == '-' {
		if len(raw) == 1 {
			return 0, false, false
		}
		i = 1
	}
	if raw[i] == '0' && i+1 < len(raw) {
		return 0, false, false
	}
	for j := i; j < len(raw); j++ {
		if raw[j] < '0' || raw[j] > '9' {
			return 0, false, false
		}
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, false, false
	}
	return n, true, false
}

// appendSidecarIdentityHeader writes the common sidecar envelope header:
// [0:4] magic, [4] ver, [5] 0, [6:8] count1, optional [8:10] count2 + [10:12] 0,
// followed by SnapshotIdentity and RowCount.
func appendSidecarIdentityHeader(
	dst []byte,
	magic [4]byte,
	ver byte,
	count1 uint16,
	hasCount2 bool,
	count2 uint16,
	id SnapshotIdentity,
	rowCount uint64,
) []byte {
	var hdr [84]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = magic[0], magic[1], magic[2], magic[3]
	hdr[4] = ver
	binary.LittleEndian.PutUint16(hdr[6:8], count1)
	off := 8
	if hasCount2 {
		binary.LittleEndian.PutUint16(hdr[8:10], count2)
		off = 12
	}
	copy(hdr[off:off+16], id.StoreID[:])
	binary.LittleEndian.PutUint64(hdr[off+16:off+24], id.Generation)
	binary.LittleEndian.PutUint64(hdr[off+24:off+32], id.PrimaryRoot.Offset)
	binary.LittleEndian.PutUint64(hdr[off+32:off+40], id.PrimaryRoot.LogicalID)
	binary.LittleEndian.PutUint64(hdr[off+40:off+48], id.PrimaryRoot.Generation)
	binary.LittleEndian.PutUint32(hdr[off+48:off+52], id.PrimaryRoot.Length)
	hdr[off+52] = byte(id.PrimaryRoot.Kind)
	binary.LittleEndian.PutUint64(hdr[off+56:off+64], id.FileEnd)
	binary.LittleEndian.PutUint64(hdr[off+64:off+72], rowCount)
	return append(dst, hdr[:off+72]...)
}

func decodeSidecarIdentityHeader(
	src []byte,
	magic [4]byte,
	ver byte,
	hasCount2 bool,
	corrupt error,
) (count1, count2 uint16, id SnapshotIdentity, rowCount uint64, pos, end int, err error) {
	hdrLen := 80
	off := 8
	if hasCount2 {
		hdrLen = 84
		off = 12
	}
	if len(src) < hdrLen+4 {
		return 0, 0, id, 0, 0, 0, corrupt
	}
	end = len(src) - 4
	if storeio.PageChecksum(src[:end]) != binary.LittleEndian.Uint32(src[end:]) {
		return 0, 0, id, 0, 0, 0, corrupt
	}
	if src[0] != magic[0] || src[1] != magic[1] || src[2] != magic[2] || src[3] != magic[3] ||
		src[4] != ver || src[5] != 0 ||
		src[off+53] != 0 || src[off+54] != 0 || src[off+55] != 0 {
		return 0, 0, id, 0, 0, 0, corrupt
	}
	if hasCount2 && (src[10] != 0 || src[11] != 0) {
		return 0, 0, id, 0, 0, 0, corrupt
	}
	count1 = binary.LittleEndian.Uint16(src[6:8])
	if hasCount2 {
		count2 = binary.LittleEndian.Uint16(src[8:10])
	}
	copy(id.StoreID[:], src[off:off+16])
	id.Generation = binary.LittleEndian.Uint64(src[off+16 : off+24])
	id.PrimaryRoot = storeio.PageRef{
		Offset:     binary.LittleEndian.Uint64(src[off+24 : off+32]),
		LogicalID:  binary.LittleEndian.Uint64(src[off+32 : off+40]),
		Generation: binary.LittleEndian.Uint64(src[off+40 : off+48]),
		Length:     binary.LittleEndian.Uint32(src[off+48 : off+52]),
		Kind:       storeio.PageKind(src[off+52]),
	}
	id.FileEnd = binary.LittleEndian.Uint64(src[off+56 : off+64])
	rowCount = binary.LittleEndian.Uint64(src[off+64 : off+72])
	return count1, count2, id, rowCount, hdrLen, end, nil
}

func appendSidecarStr(dst []byte, s string) []byte {
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(s)))
	return append(dst, s...)
}

func decodeSidecarStr(src []byte, pos, end int) (string, int, bool) {
	if end-pos < 2 {
		return "", pos, false
	}
	n := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
	pos += 2
	if end-pos < n {
		return "", pos, false
	}
	return string(src[pos : pos+n]), pos + n, true
}

func appendSidecarOptionalBlob(dst []byte, supported bool, raw []byte) []byte {
	if supported {
		dst = append(dst, 1)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(raw)))
		return append(dst, raw...)
	}
	dst = append(dst, 0)
	return binary.LittleEndian.AppendUint32(dst, 0)
}

func decodeSidecarBlob(src []byte, pos, end int) ([]byte, int, bool) {
	if end-pos < 4 {
		return nil, pos, false
	}
	n := uint64(binary.LittleEndian.Uint32(src[pos : pos+4]))
	pos += 4
	if n > uint64(end-pos) {
		return nil, pos, false
	}
	return src[pos : pos+int(n)], pos + int(n), true
}

func appendSidecarIntBlock(vals []int64, valid []bool, cb *storeio.ColumnBlock, rows int) ([]int64, []bool, bool) {
	switch cb.Kind {
	case storeio.ColumnBlockMissing:
		for range rows {
			vals = append(vals, 0)
			valid = append(valid, false)
		}
		return vals, valid, true
	case storeio.ColumnBlockInts:
		vi := 0
		for r := range rows {
			if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				vals = append(vals, 0)
				valid = append(valid, false)
				continue
			}
			vals = append(vals, cb.Ints[vi])
			valid = append(valid, true)
			vi++
		}
		return vals, valid, true
	case storeio.ColumnBlockDict, storeio.ColumnBlockJSON:
		vi := 0
		for r := range rows {
			if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				vals = append(vals, 0)
				valid = append(valid, false)
				continue
			}
			var raw []byte
			if cb.Kind == storeio.ColumnBlockDict {
				raw = cb.Entries[cb.Codes[vi]]
			} else {
				sp := cb.Spans[vi]
				raw = cb.Data[sp.Start:sp.End]
			}
			vi++
			v, ok, isNull := parseStrictCanonicalInt64(raw)
			if !ok {
				return nil, nil, false
			}
			vals = append(vals, v)
			valid = append(valid, !isNull)
		}
		return vals, valid, true
	default:
		return nil, nil, false
	}
}

// AppendTableBSIInto serializes idx as a self-describing, CRC32C-checked TBI1 block.
func AppendTableBSIInto(dst []byte, idx *TableBSIIndex) []byte {
	if idx == nil {
		return dst
	}
	return appendSidecarTable(
		dst, [4]byte{tableBSIMagic0, tableBSIMagic1, tableBSIMagic2, tableBSIMagic3},
		tableBSIVer, idx.Identity, idx.RowCount, idx.Cols,
		func(c *TableBSIColumn) (string, bool, []byte) { return c.Name, c.Supported, c.raw },
	)
}

func decodeSidecarColumnEntries(src []byte, colCount, pos, end int, corrupt error, visit func(i int, name string, raw []byte, supported bool) error) error {
	for i := range colCount {
		name, nextPos, ok := decodeSidecarStr(src, pos, end)
		if !ok || end-nextPos < 1 {
			return corrupt
		}
		sup := src[nextPos]
		raw, nextPos, ok := decodeSidecarBlob(src, nextPos+1, end)
		if !ok || sup > 1 || (sup == 0 && len(raw) != 0) {
			return corrupt
		}
		pos = nextPos
		if err := visit(i, name, raw, sup == 1); err != nil {
			return err
		}
	}
	if pos != end {
		return corrupt
	}
	return nil
}

// DecodeTableBSIInto strictly validates CRC32C, header, trailing bytes, and every
// inner BSI1 column (fail-closed), populating dst with zero-copy raw views.
func DecodeTableBSIInto(src []byte, dst *TableBSIIndex) error {
	if dst == nil {
		return ErrTableBSICorrupt
	}
	colCount16, _, id, rowCount, pos, payloadEnd, err := decodeSidecarIdentityHeader(
		src, [4]byte{tableBSIMagic0, tableBSIMagic1, tableBSIMagic2, tableBSIMagic3},
		tableBSIVer, false, ErrTableBSICorrupt,
	)
	if err != nil {
		return err
	}
	colCount := int(colCount16)
	if cap(dst.Cols) < colCount {
		dst.Cols = make([]TableBSIColumn, colCount)
	} else {
		dst.Cols = dst.Cols[:colCount]
	}
	err = decodeSidecarColumnEntries(src, colCount, pos, payloadEnd, ErrTableBSICorrupt, func(i int, name string, raw []byte, supported bool) error {
		c := &dst.Cols[i]
		c.Name = name
		if !supported {
			c.raw = nil
			c.Supported = false
			return nil
		}
		if err := storeio.OpenBSIInto(raw, &c.view); err != nil {
			return ErrTableBSICorrupt
		}
		c.raw = raw
		c.Supported = true
		return nil
	})
	if err != nil {
		return err
	}
	dst.Identity = id
	dst.RowCount = rowCount
	return nil
}

// --- Zero-Decode Live .vjc OLAP Query Methods (never touch .vjc data pages!) ---

func (idx *TableBSIIndex) EqInto(dst []byte, col string, target int64, mask *storeio.RoaringView, sc *storeio.BSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.EqInto(dst, target, mask, sc)
}

func (idx *TableBSIIndex) BetweenInto(dst []byte, col string, lo, hi int64, loIncl, hiIncl bool, mask *storeio.RoaringView, sc *storeio.BSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.BetweenInto(dst, lo, hi, loIncl, hiIncl, mask, sc)
}

func (idx *TableBSIIndex) InSortedInto(dst []byte, col string, sortedValues []int64, mask *storeio.RoaringView, sc *storeio.BSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.InSortedInto(dst, sortedValues, mask, sc)
}

func (idx *TableBSIIndex) Count(col string, mask *storeio.RoaringView) (uint64, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, err
	}
	return v.Count(mask), nil
}

func (idx *TableBSIIndex) Sum(col string, mask *storeio.RoaringView, sc *storeio.BSIScratch) (int64, bool, bool, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, false, false, err
	}
	return v.Sum(mask, sc)
}

func (idx *TableBSIIndex) Min(col string, mask *storeio.RoaringView, sc *storeio.BSIScratch) (int64, bool, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, false, err
	}
	return v.Min(mask, sc)
}

func (idx *TableBSIIndex) Max(col string, mask *storeio.RoaringView, sc *storeio.BSIScratch) (int64, bool, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, false, err
	}
	return v.Max(mask, sc)
}

func (idx *TableBSIIndex) Kth(col string, mask *storeio.RoaringView, k uint64, sc *storeio.BSIScratch) (int64, bool, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, false, err
	}
	return v.Kth(mask, k, sc)
}

func (idx *TableBSIIndex) Quantile(col string, mask *storeio.RoaringView, p float64, sc *storeio.BSIScratch) (int64, bool, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, false, err
	}
	return v.Quantile(mask, p, sc)
}

func (idx *TableBSIIndex) GroupByCountSum(
	groupCol, aggCol string,
	mask *storeio.RoaringView,
	sc *storeio.BSIScratch,
	emit func(key int64, count uint64, sum int64, sumNonNull, sumOK bool) bool,
) error {
	gv, err := idx.resolveCol(groupCol)
	if err != nil {
		return err
	}
	var av *storeio.BSIView
	if aggCol != "" {
		av, err = idx.resolveCol(aggCol)
		if err != nil {
			return err
		}
	}
	return gv.GroupByCountSum(mask, av, sc, emit)
}

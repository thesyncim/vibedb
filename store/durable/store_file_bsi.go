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
	tableBSICRCLen = 4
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

func snapshotIdentityOf(s *Snapshot) SnapshotIdentity {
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
	return idx.Identity == snapshotIdentityOf(s)
}

// Column returns the validated BSIView for name, or (nil, false) if absent or unsupported.
func (idx *TableBSIIndex) Column(name string) (*storeio.BSIView, bool) {
	if idx == nil {
		return nil, false
	}
	for i := range idx.Cols {
		if idx.Cols[i].Name == name {
			if !idx.Cols[i].Supported {
				return nil, false
			}
			return &idx.Cols[i].view, true
		}
	}
	return nil, false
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
	total := 0
	for i := range idx.Cols {
		total += len(idx.Cols[i].raw)
	}
	return total
}

func (idx *TableBSIIndex) resolveCol(name string) (*storeio.BSIView, error) {
	if idx == nil {
		return nil, ErrTableBSINotFound
	}
	for i := range idx.Cols {
		if idx.Cols[i].Name == name {
			if !idx.Cols[i].Supported {
				return nil, ErrTableBSIUnsupported
			}
			return &idx.Cols[i].view, nil
		}
	}
	return nil, ErrTableBSINotFound
}

// BuildTableBSIIndex scans s once sequentially via VisitColumnBlocks and builds
// FOR-shifted VRP1+EF16 BSI1 indexes for all integer/NULL columns in cols.
// Non-integer, escaped, or mixed-type columns are cleanly marked unsupported so
// callers never observe false results.
func BuildTableBSIIndex(s *Snapshot, cols []string, scratch *ColumnBlockScratch) (*TableBSIIndex, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if !s.HasDocumentLeaves() {
		return nil, fmt.Errorf("vibedb: snapshot has no document leaves for BSI build")
	}
	if scratch == nil {
		scratch = &ColumnBlockScratch{}
	}
	filter, err := NewProjectionFilter(cols)
	if err != nil {
		return nil, err
	}
	ptrs := make([]vibejson.CompiledPointer, len(cols))
	for i, p := range cols {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return nil, err
		}
		ptrs[i] = cp
	}

	vals := make([][]int64, len(cols))
	valid := make([][]bool, len(cols))
	supported := make([]bool, len(cols))
	for i := range cols {
		supported[i] = true
	}
	var totalRows uint64

	visitFn := func(rows int, columns []storeio.ColumnBlock) error {
		totalRows += uint64(rows)
		for c := range cols {
			if !supported[c] {
				continue
			}
			cb := &columns[c]
			switch cb.Kind {
			case storeio.ColumnBlockMissing:
				for range rows {
					vals[c] = append(vals[c], 0)
					valid[c] = append(valid[c], false)
				}
			case storeio.ColumnBlockInts:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals[c] = append(vals[c], 0)
						valid[c] = append(valid[c], false)
						continue
					}
					vals[c] = append(vals[c], cb.Ints[vi])
					valid[c] = append(valid[c], true)
					vi++
				}
			case storeio.ColumnBlockDict:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals[c] = append(vals[c], 0)
						valid[c] = append(valid[c], false)
						continue
					}
					entry := cb.Entries[cb.Codes[vi]]
					vi++
					v, ok, isNull := parseStrictCanonicalInt64(entry)
					if !ok {
						supported[c] = false
						vals[c], valid[c] = nil, nil
						break
					}
					vals[c] = append(vals[c], v)
					valid[c] = append(valid[c], !isNull)
				}
			case storeio.ColumnBlockJSON:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals[c] = append(vals[c], 0)
						valid[c] = append(valid[c], false)
						continue
					}
					sp := cb.Spans[vi]
					vi++
					v, ok, isNull := parseStrictCanonicalInt64(cb.Data[sp.Start:sp.End])
					if !ok {
						supported[c] = false
						vals[c], valid[c] = nil, nil
						break
					}
					vals[c] = append(vals[c], v)
					valid[c] = append(valid[c], !isNull)
				}
			default:
				supported[c] = false
				vals[c], valid[c] = nil, nil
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
			if err != nil {
				supported[c] = false
				vals[c], valid[c] = nil, nil
				continue
			}
			if !found {
				vals[c] = append(vals[c], 0)
				valid[c] = append(valid[c], false)
				continue
			}
			iv, ok, isNull := parseStrictCanonicalInt64(v.Bytes())
			if !ok {
				supported[c] = false
				vals[c], valid[c] = nil, nil
				continue
			}
			vals[c] = append(vals[c], iv)
			valid[c] = append(valid[c], !isNull)
		}
		return nil
	}

	if _, err := s.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, scratch, visitFn, rowFn); err != nil {
		return nil, err
	}

	var bsiSc storeio.BSIScratch
	idx := &TableBSIIndex{
		Identity: snapshotIdentityOf(s),
		RowCount: totalRows,
		Cols:     make([]TableBSIColumn, len(cols)),
	}
	for c, name := range cols {
		col := &idx.Cols[c]
		col.Name = name
		if !supported[c] {
			continue
		}
		raw, err := storeio.BuildBSIInto(nil, vals[c], valid[c], &bsiSc)
		if err != nil {
			return nil, err
		}
		if err := storeio.OpenBSIInto(raw, &col.view); err != nil {
			return nil, err
		}
		col.raw = raw
		col.Supported = true
	}
	return idx, nil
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

// AppendTableBSIInto serializes idx as a self-describing, CRC32C-checked TBI1 block.
func AppendTableBSIInto(dst []byte, idx *TableBSIIndex) []byte {
	if idx == nil {
		return dst
	}
	start := len(dst)
	var hdr [tableBSIHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = tableBSIMagic0, tableBSIMagic1, tableBSIMagic2, tableBSIMagic3
	hdr[4] = tableBSIVer
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(idx.Cols)))
	copy(hdr[8:24], idx.Identity.StoreID[:])
	binary.LittleEndian.PutUint64(hdr[24:32], idx.Identity.Generation)
	binary.LittleEndian.PutUint64(hdr[32:40], idx.Identity.PrimaryRoot.Offset)
	binary.LittleEndian.PutUint64(hdr[40:48], idx.Identity.PrimaryRoot.LogicalID)
	binary.LittleEndian.PutUint64(hdr[48:56], idx.Identity.PrimaryRoot.Generation)
	binary.LittleEndian.PutUint32(hdr[56:60], idx.Identity.PrimaryRoot.Length)
	hdr[60] = byte(idx.Identity.PrimaryRoot.Kind)
	binary.LittleEndian.PutUint64(hdr[64:72], idx.Identity.FileEnd)
	binary.LittleEndian.PutUint64(hdr[72:80], idx.RowCount)
	dst = append(dst, hdr[:]...)

	for i := range idx.Cols {
		c := &idx.Cols[i]
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(c.Name)))
		dst = append(dst, c.Name...)
		if c.Supported {
			dst = append(dst, 1)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(c.raw)))
			dst = append(dst, c.raw...)
		} else {
			dst = append(dst, 0)
			dst = binary.LittleEndian.AppendUint32(dst, 0)
		}
	}
	crc := storeio.PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc)
}

// DecodeTableBSIInto strictly validates CRC32C, header, trailing bytes, and every
// inner BSI1 column (fail-closed), populating dst with zero-copy raw views.
func DecodeTableBSIInto(src []byte, dst *TableBSIIndex) error {
	if dst == nil || len(src) < tableBSIHdrLen+tableBSICRCLen {
		return ErrTableBSICorrupt
	}
	payloadEnd := len(src) - tableBSICRCLen
	if storeio.PageChecksum(src[:payloadEnd]) != binary.LittleEndian.Uint32(src[payloadEnd:]) {
		return ErrTableBSICorrupt
	}
	if src[0] != tableBSIMagic0 || src[1] != tableBSIMagic1 || src[2] != tableBSIMagic2 || src[3] != tableBSIMagic3 ||
		src[4] != tableBSIVer || src[5] != 0 || src[61] != 0 || src[62] != 0 || src[63] != 0 {
		return ErrTableBSICorrupt
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	var id SnapshotIdentity
	copy(id.StoreID[:], src[8:24])
	id.Generation = binary.LittleEndian.Uint64(src[24:32])
	id.PrimaryRoot = storeio.PageRef{
		Offset:     binary.LittleEndian.Uint64(src[32:40]),
		LogicalID:  binary.LittleEndian.Uint64(src[40:48]),
		Generation: binary.LittleEndian.Uint64(src[48:56]),
		Length:     binary.LittleEndian.Uint32(src[56:60]),
		Kind:       storeio.PageKind(src[60]),
	}
	id.FileEnd = binary.LittleEndian.Uint64(src[64:72])
	rowCount := binary.LittleEndian.Uint64(src[72:80])

	if cap(dst.Cols) < colCount {
		dst.Cols = make([]TableBSIColumn, colCount)
	} else {
		dst.Cols = dst.Cols[:colCount]
	}
	pos := tableBSIHdrLen
	for i := range colCount {
		if payloadEnd-pos < 2 {
			return ErrTableBSICorrupt
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if payloadEnd-pos < nameLen+5 {
			return ErrTableBSICorrupt
		}
		name := string(src[pos : pos+nameLen])
		pos += nameLen
		sup := src[pos]
		pos++
		if sup > 1 {
			return ErrTableBSICorrupt
		}
		bsiLen := uint64(binary.LittleEndian.Uint32(src[pos : pos+4]))
		pos += 4
		if bsiLen > uint64(payloadEnd-pos) {
			return ErrTableBSICorrupt
		}
		c := &dst.Cols[i]
		c.Name = name
		if sup == 1 {
			raw := src[pos : pos+int(bsiLen)]
			if err := storeio.OpenBSIInto(raw, &c.view); err != nil {
				return ErrTableBSICorrupt
			}
			c.raw = raw
			c.Supported = true
		} else {
			if bsiLen != 0 {
				return ErrTableBSICorrupt
			}
			c.raw = nil
			c.Supported = false
		}
		pos += int(bsiLen)
	}
	if pos != payloadEnd {
		return ErrTableBSICorrupt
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

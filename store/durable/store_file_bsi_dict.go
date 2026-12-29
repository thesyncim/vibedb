package durable

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/bytemap"
)

const (
	tableDictBSIMagic0 = 'T'
	tableDictBSIMagic1 = 'D'
	tableDictBSIMagic2 = 'I'
	tableDictBSIMagic3 = '1'
	tableDictBSIVer    = 1
	tableDictBSIHdrLen = 80
)

var (
	// ErrTableDictBSICorrupt is returned when a persisted TDI1 block fails
	// framing, CRC32C, trailing-byte, or inner VBD1 validation.
	ErrTableDictBSICorrupt = errors.New("vibedb: corrupt table string dictionary BSI index")
	// ErrTableDictBSIUnsupported is returned when querying a column that was
	// marked unsupported (non-string, mixed, or cardinality > maxCard).
	ErrTableDictBSIUnsupported = errors.New("vibedb: column unsupported by table string dictionary BSI")
	// ErrTableDictBSINotFound is returned when a requested column name is absent.
	ErrTableDictBSINotFound = errors.New("vibedb: column not found in table string dictionary BSI")
)

// TableDictBSIColumn holds one indexed string column and its zero-copy DictBSIView.
type TableDictBSIColumn struct {
	Name      string
	Supported bool
	raw       []byte
	view      storeio.DictBSIView
}

// TableDictBSIIndex is a snapshot-pinned, CRC32C-protected collection of VBD1
// order-preserving string dictionary BSI1 indexes built from durable .vjc pages.
type TableDictBSIIndex struct {
	Identity SnapshotIdentity
	RowCount uint64
	Cols     []TableDictBSIColumn
}

// MatchesSnapshot reports whether idx was built from the exact same immutable
// Snapshot cut as s.
func (idx *TableDictBSIIndex) MatchesSnapshot(s *Snapshot) bool {
	if idx == nil || s == nil || s.collection == nil || s.state == nil {
		return false
	}
	return idx.Identity == s.identity()
}

// Column returns the validated DictBSIView for name, or (nil, false) if absent/unsupported.
func (idx *TableDictBSIIndex) Column(name string) (*storeio.DictBSIView, bool) {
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

// Bytes returns total compressed VBD1 bytes across all supported columns.
func (idx *TableDictBSIIndex) Bytes() int {
	if idx == nil {
		return 0
	}
	total := 0
	for i := range idx.Cols {
		total += len(idx.Cols[i].raw)
	}
	return total
}

func (idx *TableDictBSIIndex) resolveCol(name string) (*storeio.DictBSIView, error) {
	if idx == nil {
		return nil, ErrTableDictBSINotFound
	}
	for i := range idx.Cols {
		if idx.Cols[i].Name == name {
			if !idx.Cols[i].Supported {
				return nil, ErrTableDictBSIUnsupported
			}
			return &idx.Cols[i].view, nil
		}
	}
	return nil, ErrTableDictBSINotFound
}

// parseStrictJSONString decodes a JSON string or null literal. Returns (bytes,
// ok, isNull, owned) where bytes is a zero-copy subslice of raw when unescaped.
func parseStrictJSONString(raw []byte) (val []byte, ok, isNull bool) {
	if bytes.Equal(raw, bsiNullLiteral) {
		return nil, true, true
	}
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return nil, false, false
	}
	inner := raw[1 : len(raw)-1]
	hasEscape := false
	for _, b := range inner {
		if b == '\\' {
			hasEscape = true
			break
		}
		if b < 0x20 {
			return nil, false, false
		}
	}
	if !hasEscape {
		return inner, true, false
	}
	out, ok := storeio.UnescapeJSONStringInto(inner, make([]byte, 0, len(inner)), true)
	if !ok {
		return nil, false, false
	}
	return out, true, false
}

func visitSidecarStringBlock(cb *storeio.ColumnBlock, rows int, record func(val []byte, isNull bool) bool) bool {
	switch cb.Kind {
	case storeio.ColumnBlockMissing:
		for range rows {
			if !record(nil, true) {
				return true
			}
		}
		return true
	case storeio.ColumnBlockDict:
		decoded := make([][]byte, len(cb.Entries))
		isNullEntry := make([]bool, len(cb.Entries))
		for ei, raw := range cb.Entries {
			v, ok, isNull := parseStrictJSONString(raw)
			if !ok {
				return false
			}
			decoded[ei] = v
			isNullEntry[ei] = isNull
		}
		vi := 0
		for r := range rows {
			if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				if !record(nil, true) {
					return true
				}
				continue
			}
			code := cb.Codes[vi]
			vi++
			if !record(decoded[code], isNullEntry[code]) {
				return true
			}
		}
		return true
	case storeio.ColumnBlockJSON:
		vi := 0
		for r := range rows {
			if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				if !record(nil, true) {
					return true
				}
				continue
			}
			sp := cb.Spans[vi]
			vi++
			v, ok, isNull := parseStrictJSONString(cb.Data[sp.Start:sp.End])
			if !ok {
				return false
			}
			if !record(v, isNull) {
				return true
			}
		}
		return true
	default:
		return false
	}
}

// BuildTableDictBSI scans s once sequentially via VisitColumnBlocks and builds
// order-preserving VBD1 string dictionary BSI1 indexes for columns in cols.
// Non-string, mixed-type, or high-cardinality (> maxCard) columns are cleanly
// marked unsupported so callers never see false results or storage bloat.
func BuildTableDictBSI(s *Snapshot, cols []string, maxCard int, scratch *ColumnBlockScratch) (*TableDictBSIIndex, error) {
	if maxCard <= 0 {
		maxCard = storeio.DefaultDictBSIMaxCard
	}
	valIDs := make([][]uint32, len(cols))
	valid := make([][]bool, len(cols))
	seen := make([]bytemap.Table[uint32], len(cols))
	dict := make([]bytemap.OrderedSlab, len(cols))
	alive := make([]bool, len(cols))
	for i := range cols {
		alive[i] = true
	}

	dropCol := func(c int) {
		alive[c] = false
		valIDs[c], valid[c] = nil, nil
		seen[c] = bytemap.Table[uint32]{}
		dict[c] = bytemap.OrderedSlab{}
	}

	recordVal := func(c int, val []byte, isNull bool) bool {
		if isNull {
			valIDs[c] = append(valIDs[c], 0)
			valid[c] = append(valid[c], false)
			return true
		}
		if id, ok := seen[c].Get(val); ok {
			valIDs[c] = append(valIDs[c], id)
			valid[c] = append(valid[c], true)
			return true
		}
		if seen[c].Len() >= maxCard {
			return false
		}
		id := uint32(dict[c].Len())
		dict[c].Append(val)
		seen[c].Put(val, id)
		valIDs[c] = append(valIDs[c], id)
		valid[c] = append(valid[c], true)
		return true
	}

	var dictSc storeio.DictBSIScratch
	var colVals [][]byte
	id, totalRows, outCols, err := buildTableSidecarIndex(
		s, cols, scratch, "dict BSI",
		func(c int, cb *storeio.ColumnBlock, rows int) bool {
			return visitSidecarStringBlock(cb, rows, func(v []byte, isNull bool) bool {
				return recordVal(c, v, isNull)
			})
		},
		func(c int, raw []byte, found bool) bool {
			if !found {
				return recordVal(c, nil, true)
			}
			sv, ok, isNull := parseStrictJSONString(raw)
			if !ok {
				return false
			}
			return recordVal(c, sv, isNull)
		},
		dropCol,
		func(c int, name string) (TableDictBSIColumn, error) {
			col := TableDictBSIColumn{Name: name}
			if c < 0 || !alive[c] {
				return col, nil
			}
			ids := valIDs[c]
			vflags := valid[c]
			if cap(colVals) < len(ids) {
				colVals = make([][]byte, len(ids))
			} else {
				colVals = colVals[:len(ids)]
			}
			for i, did := range ids {
				if vflags[i] {
					colVals[i] = dict[c].Get(int(did))
				} else {
					colVals[i] = nil
				}
			}
			raw, err := storeio.BuildDictBSIInto(nil, colVals, vflags, maxCard, &dictSc)
			if errors.Is(err, storeio.ErrVBD1HighCard) {
				return col, nil
			}
			if err != nil {
				return col, err
			}
			if err := storeio.OpenVBD1Into(raw, &col.view); err != nil {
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
	return &TableDictBSIIndex{Identity: id, RowCount: totalRows, Cols: outCols}, nil
}

// AppendTableDictBSIInto serializes idx as a self-describing, CRC32C-checked TDI1 block.
func AppendTableDictBSIInto(dst []byte, idx *TableDictBSIIndex) []byte {
	if idx == nil {
		return dst
	}
	start := len(dst)
	dst = appendSidecarIdentityHeader(
		dst, [4]byte{tableDictBSIMagic0, tableDictBSIMagic1, tableDictBSIMagic2, tableDictBSIMagic3},
		tableDictBSIVer, uint16(len(idx.Cols)), false, 0, idx.Identity, idx.RowCount,
	)
	for i := range idx.Cols {
		c := &idx.Cols[i]
		dst = appendSidecarStr(dst, c.Name)
		dst = appendSidecarOptionalBlob(dst, c.Supported, c.raw)
	}
	return binary.LittleEndian.AppendUint32(dst, storeio.PageChecksum(dst[start:]))
}

// DecodeTableDictBSIInto validates a TDI1 block (magic, version, flags, CRC32C,
// trailing bytes, and every inner VBD1 column) fail-closed into dst.
func DecodeTableDictBSIInto(raw []byte, dst *TableDictBSIIndex) error {
	if dst == nil {
		return ErrTableDictBSICorrupt
	}
	colCount16, _, id, rowCount, pos, end, err := decodeSidecarIdentityHeader(
		raw, [4]byte{tableDictBSIMagic0, tableDictBSIMagic1, tableDictBSIMagic2, tableDictBSIMagic3},
		tableDictBSIVer, false, ErrTableDictBSICorrupt,
	)
	if err != nil {
		return err
	}
	cols := make([]TableDictBSIColumn, int(colCount16))
	err = decodeSidecarColumnEntries(raw, len(cols), pos, end, ErrTableDictBSICorrupt, func(i int, name string, colRaw []byte, supported bool) error {
		col := &cols[i]
		col.Name = name
		if !supported {
			return nil
		}
		if err := storeio.OpenVBD1Into(colRaw, &col.view); err != nil || uint64(col.view.Rows()) != rowCount {
			return ErrTableDictBSICorrupt
		}
		col.raw = colRaw
		col.Supported = true
		return nil
	})
	if err != nil {
		return err
	}
	dst.Identity = id
	dst.RowCount = rowCount
	dst.Cols = cols
	return nil
}

// --- Zero-Decode Live .vjc String Queries (0 B/op, 0 allocs/op warm) ---

func (idx *TableDictBSIIndex) EqStringInto(dst []byte, col string, val []byte, mask *storeio.RoaringView, sc *storeio.DictBSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.EqStringInto(dst, val, mask, sc)
}

func (idx *TableDictBSIIndex) RangeStringInto(dst []byte, col string, lo, hi []byte, loInc, hiInc bool, mask *storeio.RoaringView, sc *storeio.DictBSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.RangeStringInto(dst, lo, hi, loInc, hiInc, mask, sc)
}

func (idx *TableDictBSIIndex) PrefixInto(dst []byte, col string, prefix []byte, mask *storeio.RoaringView, sc *storeio.DictBSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.PrefixInto(dst, prefix, mask, sc)
}

func (idx *TableDictBSIIndex) InStringsInto(dst []byte, col string, sortedVals [][]byte, mask *storeio.RoaringView, sc *storeio.DictBSIScratch) ([]byte, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.InStringsInto(dst, sortedVals, mask, sc)
}

func (idx *TableDictBSIIndex) GroupByStringCountSum(
	col string,
	mask *storeio.RoaringView,
	agg *storeio.BSIView,
	sc *storeio.DictBSIScratch,
	emit func(val []byte, count uint64, sum int64, sumNonNull, sumOK bool) bool,
) error {
	v, err := idx.resolveCol(col)
	if err != nil {
		return err
	}
	return v.GroupByStringCountSum(mask, agg, sc, emit)
}

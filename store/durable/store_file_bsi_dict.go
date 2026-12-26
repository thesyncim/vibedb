package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

const (
	tableDictBSIMagic0 = 'T'
	tableDictBSIMagic1 = 'D'
	tableDictBSIMagic2 = 'I'
	tableDictBSIMagic3 = '1'
	tableDictBSIVer    = 1
	tableDictBSIHdrLen = 80
	tableDictBSICRCLen = 4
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
	return idx.Identity == snapshotIdentityOf(s)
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
	out, ok := unescapeStrictJSONString(inner)
	if !ok {
		return nil, false, false
	}
	return out, true, false
}

func parseHex4(b []byte) (rune, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var v rune
	for i := range 4 {
		c := b[i]
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			v |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			v |= rune(c - 'A' + 10)
		default:
			return 0, false
		}
	}
	return v, true
}

func unescapeStrictJSONString(inner []byte) ([]byte, bool) {
	out := make([]byte, 0, len(inner))
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c < 0x20 {
			return nil, false
		}
		if c != '\\' {
			out = append(out, c)
			continue
		}
		i++
		if i >= len(inner) {
			return nil, false
		}
		switch inner[i] {
		case '"', '\\', '/':
			out = append(out, inner[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			r1, ok := parseHex4(inner[i+1:])
			if !ok {
				return nil, false
			}
			i += 4
			if utf16.IsSurrogate(r1) {
				if !utf16.IsSurrogate(r1) || r1 >= 0xdc00 || i+6 >= len(inner) || inner[i+1] != '\\' || inner[i+2] != 'u' {
					return nil, false
				}
				r2, ok := parseHex4(inner[i+3:])
				if !ok || r2 < 0xdc00 || r2 > 0xdfff {
					return nil, false
				}
				i += 6
				r1 = utf16.DecodeRune(r1, r2)
			}
			out = utf8.AppendRune(out, r1)
		default:
			return nil, false
		}
	}
	return out, true
}

// BuildTableDictBSI scans s once sequentially via VisitColumnBlocks and builds
// order-preserving VBD1 string dictionary BSI1 indexes for columns in cols.
// Non-string, mixed-type, or high-cardinality (> maxCard) columns are cleanly
// marked unsupported so callers never see false results or storage bloat.
func BuildTableDictBSI(s *Snapshot, cols []string, maxCard int, scratch *ColumnBlockScratch) (*TableDictBSIIndex, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if !s.HasDocumentLeaves() {
		return nil, fmt.Errorf("vibedb: snapshot has no document leaves for dict BSI build")
	}
	if maxCard <= 0 {
		maxCard = storeio.DefaultDictBSIMaxCard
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

	valIDs := make([][]uint32, len(cols))
	valid := make([][]bool, len(cols))
	supported := make([]bool, len(cols))
	seen := make([]bytemap.Table[uint32], len(cols))
	dict := make([]bytemap.OrderedSlab, len(cols))
	for i := range cols {
		supported[i] = true
	}
	var totalRows uint64

	dropCol := func(c int) {
		supported[c] = false
		valIDs[c], valid[c] = nil, nil
		seen[c] = bytemap.Table[uint32]{}
		dict[c] = bytemap.OrderedSlab{}
	}

	recordVal := func(c int, s []byte, isNull bool) {
		if isNull {
			valIDs[c] = append(valIDs[c], 0)
			valid[c] = append(valid[c], false)
			return
		}
		if id, ok := seen[c].Get(s); ok {
			valIDs[c] = append(valIDs[c], id)
			valid[c] = append(valid[c], true)
			return
		}
		if seen[c].Len() >= maxCard {
			dropCol(c)
			return
		}
		id := uint32(dict[c].Len())
		dict[c].Append(s)
		seen[c].Put(s, id)
		valIDs[c] = append(valIDs[c], id)
		valid[c] = append(valid[c], true)
	}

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
					recordVal(c, nil, true)
				}
			case storeio.ColumnBlockInts:
				// Pure integer column is not a string dictionary column.
				dropCol(c)
			case storeio.ColumnBlockDict:
				// Decode each dictionary entry once per block.
				decoded := make([][]byte, len(cb.Entries))
				isNullEntry := make([]bool, len(cb.Entries))
				entryOK := true
				for ei, raw := range cb.Entries {
					v, ok, isNull := parseStrictJSONString(raw)
					if !ok {
						entryOK = false
						break
					}
					decoded[ei] = v
					isNullEntry[ei] = isNull
				}
				if !entryOK {
					dropCol(c)
					continue
				}
				vi := 0
				for r := range rows {
					if !supported[c] {
						break
					}
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						recordVal(c, nil, true)
						continue
					}
					code := cb.Codes[vi]
					vi++
					recordVal(c, decoded[code], isNullEntry[code])
				}
			case storeio.ColumnBlockJSON:
				vi := 0
				for r := range rows {
					if !supported[c] {
						break
					}
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						recordVal(c, nil, true)
						continue
					}
					sp := cb.Spans[vi]
					vi++
					v, ok, isNull := parseStrictJSONString(cb.Data[sp.Start:sp.End])
					if !ok {
						dropCol(c)
						break
					}
					recordVal(c, v, isNull)
				}
			default:
				dropCol(c)
			}
		}
		return nil
	}

	rowFn := func(doc []byte) error {
		totalRows++
		for c := range cols {
			if !supported[c] {
				continue
			}
			v, found, err := ptrs[c].GetRaw(doc)
			if err != nil {
				dropCol(c)
				continue
			}
			if !found {
				recordVal(c, nil, true)
				continue
			}
			sv, ok, isNull := parseStrictJSONString(v.Bytes())
			if !ok {
				dropCol(c)
				continue
			}
			recordVal(c, sv, isNull)
		}
		return nil
	}

	if _, err := s.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, scratch, visitFn, rowFn); err != nil {
		return nil, err
	}

	var dictSc storeio.DictBSIScratch
	var colVals [][]byte
	idx := &TableDictBSIIndex{
		Identity: snapshotIdentityOf(s),
		RowCount: totalRows,
		Cols:     make([]TableDictBSIColumn, len(cols)),
	}
	for c, name := range cols {
		col := &idx.Cols[c]
		col.Name = name
		if !supported[c] {
			continue
		}
		ids := valIDs[c]
		vflags := valid[c]
		if cap(colVals) < len(ids) {
			colVals = make([][]byte, len(ids))
		} else {
			colVals = colVals[:len(ids)]
		}
		for i, id := range ids {
			if vflags[i] {
				colVals[i] = dict[c].Get(int(id))
			} else {
				colVals[i] = nil
			}
		}
		raw, err := storeio.BuildDictBSIInto(nil, colVals, vflags, maxCard, &dictSc)
		if errors.Is(err, storeio.ErrVBD1HighCard) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := storeio.OpenVBD1Into(raw, &col.view); err != nil {
			return nil, err
		}
		col.raw = raw
		col.Supported = true
	}
	return idx, nil
}

// AppendTableDictBSIInto serializes idx as a self-describing, CRC32C-checked TDI1 block.
func AppendTableDictBSIInto(dst []byte, idx *TableDictBSIIndex) []byte {
	if idx == nil {
		return dst
	}
	start := len(dst)
	var hdr [tableDictBSIHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = tableDictBSIMagic0, tableDictBSIMagic1, tableDictBSIMagic2, tableDictBSIMagic3
	hdr[4] = tableDictBSIVer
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

// DecodeTableDictBSIInto validates a TDI1 block (magic, version, flags, CRC32C,
// trailing bytes, and every inner VBD1 column) fail-closed into dst.
func DecodeTableDictBSIInto(raw []byte, dst *TableDictBSIIndex) error {
	if dst == nil || len(raw) < tableDictBSIHdrLen+tableDictBSICRCLen {
		return ErrTableDictBSICorrupt
	}
	if raw[0] != tableDictBSIMagic0 || raw[1] != tableDictBSIMagic1 || raw[2] != tableDictBSIMagic2 || raw[3] != tableDictBSIMagic3 || raw[4] != tableDictBSIVer {
		return ErrTableDictBSICorrupt
	}
	if raw[5] != 0 || raw[61] != 0 || raw[62] != 0 || raw[63] != 0 {
		return ErrTableDictBSICorrupt
	}
	end := len(raw) - tableDictBSICRCLen
	wantCRC := binary.LittleEndian.Uint32(raw[end:])
	if storeio.PageChecksum(raw[:end]) != wantCRC {
		return ErrTableDictBSICorrupt
	}

	colCount := int(binary.LittleEndian.Uint16(raw[6:8]))
	var id SnapshotIdentity
	copy(id.StoreID[:], raw[8:24])
	id.Generation = binary.LittleEndian.Uint64(raw[24:32])
	id.PrimaryRoot = storeio.PageRef{
		Offset:     binary.LittleEndian.Uint64(raw[32:40]),
		LogicalID:  binary.LittleEndian.Uint64(raw[40:48]),
		Generation: binary.LittleEndian.Uint64(raw[48:56]),
		Length:     binary.LittleEndian.Uint32(raw[56:60]),
		Kind:       storeio.PageKind(raw[60]),
	}
	id.FileEnd = binary.LittleEndian.Uint64(raw[64:72])
	rowCount := binary.LittleEndian.Uint64(raw[72:80])

	cols := make([]TableDictBSIColumn, colCount)
	pos := tableDictBSIHdrLen
	for i := range colCount {
		if pos+2 > end {
			return ErrTableDictBSICorrupt
		}
		nLen := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		if pos+nLen+5 > end {
			return ErrTableDictBSICorrupt
		}
		name := string(raw[pos : pos+nLen])
		pos += nLen
		sup := raw[pos]
		pos++
		bLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if sup != 0 && sup != 1 {
			return ErrTableDictBSICorrupt
		}
		if pos+bLen > end {
			return ErrTableDictBSICorrupt
		}
		col := &cols[i]
		col.Name = name
		if sup == 0 {
			if bLen != 0 {
				return ErrTableDictBSICorrupt
			}
			continue
		}
		colRaw := raw[pos : pos+bLen]
		pos += bLen
		if err := storeio.OpenVBD1Into(colRaw, &col.view); err != nil {
			return ErrTableDictBSICorrupt
		}
		if uint64(col.view.Rows()) != rowCount {
			return ErrTableDictBSICorrupt
		}
		col.raw = colRaw
		col.Supported = true
	}
	if pos != end {
		return ErrTableDictBSICorrupt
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

package storeio

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"
)

// The stamp section is the last section of a stamped compact stripe (flag
// bit 1). Its 16-byte header is i64 base wall, i32 base logical, u8 wall
// width, u8 logical width, u8 mode and u8 index width. The base is the
// smallest wall time and the smallest logical counter, and every stored wall
// or logical value is a fixed-width bit-packed delta from it, so one row's
// stamp decodes in O(1).
//
//   - Mode 0 (direct): rows wall deltas, then rows logical deltas. The index
//     width is zero.
//   - Mode 1 (dictionary): a u16 entry count n >= 2, then n wall deltas and n
//     logical deltas of the distinct stamps in ascending (wall, logical)
//     order, then rows indexes of index width bits.
//
// Each packed run is padded to a byte. The writer measures both modes and
// keeps the smaller one, preferring direct on a tie, so the section is a pure
// function of the rows' stamps. Rows written by one replicated entry share
// one stamp, so a leaf whose rows were written hours apart by a few entries
// pays a few bits a row in the dictionary instead of a wide wall delta each.
const (
	compactPrimaryStampHeader     = 16
	compactPrimaryStampDirect     = 0
	compactPrimaryStampDictionary = 1
	compactPrimaryStampCountBytes = 2
)

// compactPrimaryStampScratch is the reusable stamp workspace of a builder.
type compactPrimaryStampScratch struct {
	stamps  []RowStamp
	entries []RowStamp
	section []byte
	ranks   []int32 // patch: the rank of each replacement
}

func compareRowStamps(a, b RowStamp) int {
	if a.Wall != b.Wall {
		if a.Wall < b.Wall {
			return -1
		}
		return 1
	}
	if a.Logical != b.Logical {
		if a.Logical < b.Logical {
			return -1
		}
		return 1
	}
	return 0
}

func packedBytes(count, width int) int { return (count*width + 7) / 8 }

// compactPrimaryStampSectionCeiling bounds the stamp section of rows: the
// writer keeps dictionary mode only when it is smaller than direct mode, and
// direct mode is at most 63 wall and 31 logical bits a row.
func compactPrimaryStampSectionCeiling(rows int) int {
	return compactPrimaryStampHeader + packedBytes(rows, 63) + packedBytes(rows, 31)
}

// appendCompactPrimaryStampSection appends the canonical stamp section of
// stamps, one per row in rank order. Every stamp must be nonzero and valid: a
// stripe is stamped as a whole. entries is reusable scratch; it returns the
// grown scratch so callers keep its capacity.
func appendCompactPrimaryStampSection(
	dst []byte,
	stamps []RowStamp,
	entries []RowStamp,
) ([]byte, []RowStamp, error) {
	rows := len(stamps)
	if rows == 0 || rows > CompactPrimaryStripeMaxRows {
		return dst, entries, fmt.Errorf("%w: compact stripe stamp rows", ErrInvalidWrite)
	}
	base := RowStamp{Wall: 1<<63 - 1, Logical: 1<<31 - 1}
	var top RowStamp
	for _, stamp := range stamps {
		if stamp.IsZero() || !stamp.valid() {
			return dst, entries, fmt.Errorf("%w: compact stripe row stamp", ErrInvalidWrite)
		}
		base.Wall, top.Wall = min(base.Wall, stamp.Wall), max(top.Wall, stamp.Wall)
		base.Logical, top.Logical = min(base.Logical, stamp.Logical), max(top.Logical, stamp.Logical)
	}
	wallWidth := bits.Len64(uint64(top.Wall - base.Wall))
	logicalWidth := bits.Len32(uint32(top.Logical - base.Logical))
	direct := compactPrimaryStampHeader +
		packedBytes(rows, wallWidth) + packedBytes(rows, logicalWidth)

	mode, count, indexWidth, size := compactPrimaryStampDirect, rows, 0, direct
	if wallWidth+logicalWidth != 0 {
		entries = append(entries[:0], stamps...)
		slices.SortFunc(entries, compareRowStamps)
		entries = slices.Compact(entries)
		if n := len(entries); n >= 2 {
			width := bits.Len(uint(n - 1))
			dictionary := compactPrimaryStampHeader + compactPrimaryStampCountBytes +
				packedBytes(n, wallWidth) + packedBytes(n, logicalWidth) +
				packedBytes(rows, width)
			if dictionary < direct {
				mode, count, indexWidth, size = compactPrimaryStampDictionary, n, width, dictionary
			}
		}
	}

	start := len(dst)
	dst = slices.Grow(dst, size)[:start+size]
	section := dst[start:]
	clear(section)
	binary.LittleEndian.PutUint64(section[0:], uint64(base.Wall))
	binary.LittleEndian.PutUint32(section[8:], uint32(base.Logical))
	section[12] = byte(wallWidth)
	section[13] = byte(logicalWidth)
	section[14] = byte(mode)
	section[15] = byte(indexWidth)
	body := section[compactPrimaryStampHeader:]
	values := stamps
	if mode == compactPrimaryStampDictionary {
		binary.LittleEndian.PutUint16(body, uint16(count))
		body = body[compactPrimaryStampCountBytes:]
		values = entries
	}
	walls := body[:packedBytes(count, wallWidth)]
	logicals := body[len(walls) : len(walls)+packedBytes(count, logicalWidth)]
	for at, stamp := range values {
		compactPutBits(walls, at*wallWidth, wallWidth, uint64(stamp.Wall-base.Wall))
		compactPutBits(logicals, at*logicalWidth, logicalWidth, uint64(uint32(stamp.Logical-base.Logical)))
	}
	if mode == compactPrimaryStampDictionary {
		indexes := body[len(walls)+len(logicals):]
		for row, stamp := range stamps {
			index, _ := slices.BinarySearchFunc(entries, stamp, compareRowStamps)
			compactPutBits(indexes, row*indexWidth, indexWidth, uint64(index))
		}
	}
	return dst, entries, nil
}

// compactPrimaryStampView is the decoded stamp section of a stamped stripe.
type compactPrimaryStampView struct {
	base         RowStamp
	wallWidth    int
	logicalWidth int
	indexWidth   int
	entries      int // dictionary entries; 0 in direct mode
	walls        []byte
	logicals     []byte
	indexes      []byte
}

// compactPrimaryStampLayout reads the section geometry from its header and,
// in dictionary mode, its entry count. raw must start at the section.
func compactPrimaryStampLayout(raw []byte, rows int) (view compactPrimaryStampView, size int, ok bool) {
	if len(raw) < compactPrimaryStampHeader || rows <= 0 {
		return compactPrimaryStampView{}, 0, false
	}
	view = compactPrimaryStampView{
		base: RowStamp{
			Wall:    int64(binary.LittleEndian.Uint64(raw[0:])),
			Logical: int32(binary.LittleEndian.Uint32(raw[8:])),
		},
		wallWidth: int(raw[12]), logicalWidth: int(raw[13]), indexWidth: int(raw[15]),
	}
	if !view.base.valid() || view.wallWidth > 63 || view.logicalWidth > 31 {
		return compactPrimaryStampView{}, 0, false
	}
	count, body := rows, compactPrimaryStampHeader
	switch raw[14] {
	case compactPrimaryStampDirect:
		if view.indexWidth != 0 {
			return compactPrimaryStampView{}, 0, false
		}
	case compactPrimaryStampDictionary:
		if len(raw) < compactPrimaryStampHeader+compactPrimaryStampCountBytes {
			return compactPrimaryStampView{}, 0, false
		}
		count = int(binary.LittleEndian.Uint16(raw[compactPrimaryStampHeader:]))
		if count < 2 || count > rows || view.indexWidth != bits.Len(uint(count-1)) {
			return compactPrimaryStampView{}, 0, false
		}
		view.entries = count
		body += compactPrimaryStampCountBytes
	default:
		return compactPrimaryStampView{}, 0, false
	}
	wallBytes := packedBytes(count, view.wallWidth)
	logicalBytes := packedBytes(count, view.logicalWidth)
	size = body + wallBytes + logicalBytes + packedBytes(rows, view.indexWidth)
	if len(raw) < size {
		return compactPrimaryStampView{}, 0, false
	}
	view.walls = raw[body : body+wallBytes]
	view.logicals = raw[body+wallBytes : body+wallBytes+logicalBytes]
	view.indexes = raw[body+wallBytes+logicalBytes : size]
	return view, size, true
}

// openCompactPrimaryStamps decodes a stamp section of exactly raw for rows.
func openCompactPrimaryStamps(raw []byte, rows int) (compactPrimaryStampView, bool) {
	view, size, ok := compactPrimaryStampLayout(raw, rows)
	return view, ok && size == len(raw)
}

// compactPrimaryStampSectionBytes is the size of the stamp section the
// header's flag announces at payload[end:], or 0 when the stripe is
// unstamped. ok is false for a truncated or malformed section.
func compactPrimaryStampSectionBytes(payload []byte, rows int, stamped bool, end uint64) (int, bool) {
	if !stamped {
		return 0, true
	}
	if end > uint64(len(payload)) {
		return 0, false
	}
	_, size, ok := compactPrimaryStampLayout(payload[end:], rows)
	return size, ok
}

// at returns row's stamp. A dictionary index past the last entry decodes as
// the zero stamp, which validation rejects, so a damaged index never reads
// outside the section.
func (s *compactPrimaryStampView) at(row int) RowStamp {
	index := row
	if s.entries != 0 {
		index = int(compactReadBits(s.indexes, row*s.indexWidth, s.indexWidth))
		if index >= s.entries {
			return RowStamp{}
		}
	}
	return RowStamp{
		Wall:    s.base.Wall + int64(compactReadBits(s.walls, index*s.wallWidth, s.wallWidth)),
		Logical: s.base.Logical + int32(compactReadBits(s.logicals, index*s.logicalWidth, s.logicalWidth)),
	}
}

// entry returns dictionary entry i.
func (s *compactPrimaryStampView) entry(i int) RowStamp {
	return RowStamp{
		Wall:    s.base.Wall + int64(compactReadBits(s.walls, i*s.wallWidth, s.wallWidth)),
		Logical: s.base.Logical + int32(compactReadBits(s.logicals, i*s.logicalWidth, s.logicalWidth)),
	}
}

// validateEntries checks that dictionary entries are valid and strictly
// ascending, the canonical order the writer emits.
func (s *compactPrimaryStampView) validateEntries() bool {
	var prev RowStamp
	for i := 0; i < s.entries; i++ {
		stamp := s.entry(i)
		if stamp.IsZero() || !stamp.valid() {
			return false
		}
		if i > 0 && compareRowStamps(prev, stamp) >= 0 {
			return false
		}
		prev = stamp
	}
	return true
}

// appendCompactPrimaryStamps appends the stamp section of a stripe being built
// from records when any row is stamped. A stripe is stamped as a whole: a mix
// of stamped and unstamped rows is refused, so a reader never mistakes a
// missing version for an old one, and a writer that forgot to stamp fails
// loudly instead of downgrading a row to unversioned. An unstamped stripe
// costs no byte. Graph-builder input (PrimaryGraphRecord) has no stamp field:
// it is built only from new rows (CreateFromRecords, CreateFromPrimary) and
// always yields an unstamped stripe; rebuilding existing rows goes through
// records, which carry their stamps.
func appendCompactPrimaryStamps(
	payload []byte,
	builder *UnifiedPrimaryLeafBuilder,
	rowCount int,
) ([]byte, bool, error) {
	if builder.graphRecords != nil || rowCount == 0 {
		return payload, false, nil
	}
	records := builder.records[:rowCount]
	if !stampedPrimaryRecords(records) {
		return payload, false, nil
	}
	scratch := &builder.compact.stamp
	scratch.stamps = slices.Grow(scratch.stamps[:0], rowCount)
	for row := range records {
		stamp := records[row].Stamp()
		if stamp.IsZero() {
			return nil, false, fmt.Errorf("%w: compact stripe mixes stamped and unstamped rows", ErrInvalidWrite)
		}
		scratch.stamps = append(scratch.stamps, stamp)
	}
	var err error
	payload, scratch.entries, err = appendCompactPrimaryStampSection(payload, scratch.stamps, scratch.entries)
	if err != nil {
		return nil, false, err
	}
	return payload, true, nil
}

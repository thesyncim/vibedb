package storeio

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibejson/x/byteview"
)

// MaskWaitingRow is a selected row that no leaf holds yet. Key and Value are
// borrowed: the scratch the row is merged into refers to them until its next
// use.
type MaskWaitingRow struct {
	Key, Value []byte
	Slot       uint8
}

// TypedRowProjector reads the binary rows of a table with typed columns.
type TypedRowProjector interface {
	// ProjectRow reads the columns projKeys of row into dst, stride apart. A
	// value without a kind of its own is appended to text as JSON, or
	// declined when text is nil. The others borrow from row.
	ProjectRow(row []byte, projKeys []string, dst []CompactPointValue, stride int, text *[]byte) bool
}

// MergeMaskWaitingRows adds rows to the ones the last extraction from v left in
// sc. The caller excluded from that extraction every row of the leaf that a
// waiting row replaces. rows are in key order and take their place among the
// leaf's rows, or go after them when skipKeys is set and the order is of no
// use. typed reads the binary rows, if there can be any.
//
// It returns the total number of rows, or false when a row needs the general
// reader: escaped or duplicate names, or a scalar the leaf reader does not
// decode either.
func (v *CompactPrimaryStripeView) MergeMaskWaitingRows(
	rows []MaskWaitingRow, projKeys []string, skipKeys bool, typed TypedRowProjector, sc *MaskProjectScratch,
) (int, bool) {
	if sc == nil || v == nil || sc.borrowedRows || len(rows) > maxMaskSelectedRows-sc.rowCount {
		return 0, false
	}
	old, total := sc.rowCount, sc.rowCount+len(rows)
	if len(rows) == 0 {
		return old, true
	}
	columns := len(projKeys)
	if columns == 0 || columns != sc.colCount || len(sc.slots) != old ||
		(!skipKeys && (len(sc.keyOffsets) != old || len(sc.keyEnds) != old)) {
		return 0, false
	}
	sc.cols = slices.Grow(sc.cols, columns*total-len(sc.cols))[:columns*total]
	sc.slots = slices.Grow(sc.slots, len(rows))[:total]
	if !skipKeys {
		sc.keyOffsets = slices.Grow(sc.keyOffsets, len(rows))[:total]
		sc.keyEnds = slices.Grow(sc.keyEnds, len(rows))[:total]
	}
	// A run is the leaf's rows between two waiting ones. Every row moves
	// towards the end, so going backwards keeps the ones still to move intact.
	// Columns go first, last one first, for the same reason.
	var positions [maxMaskSelectedRows]int
	waitingAt := positions[:len(rows)]
	for i := range rows {
		before := old
		if !skipKeys {
			before, _ = slices.BinarySearch(sc.ranks[:old], v.FirstRankFrom(rows[i].Key))
		}
		waitingAt[i] = before
	}
	for c := columns - 1; c >= 0; c-- {
		moveMaskRows(sc.cols[c*old:], c*(total-old), old, waitingAt)
	}
	moveMaskRows(sc.slots, 0, old, waitingAt)
	if !skipKeys {
		moveMaskRows(sc.keyOffsets, 0, old, waitingAt)
		moveMaskRows(sc.keyEnds, 0, old, waitingAt)
	}
	sc.rowCount, sc.colCount = total, columns
	var text *[]byte
	// Existing typed cells may borrow the start of waitingText.
	if sc.KeepRaw {
		text = &sc.waitingText
	}
	sc.borrowedRows = true
	for i := range rows {
		at := waitingAt[i] + i
		sc.slots[at] = rows[i].Slot
		if !skipKeys {
			sc.keyOffsets[at] = uint32(len(sc.keyBuf))
			sc.keyBuf = append(sc.keyBuf, rows[i].Key...)
			sc.keyEnds[at] = uint32(len(sc.keyBuf))
		}
		projected := false
		if value := rows[i].Value; typed != nil && isVRT1Row(value) {
			projected = typed.ProjectRow(value, projKeys, sc.cols[at:], total, text)
		} else {
			projected = projectWaitingRow(value, projKeys, sc.cols[at:], total, sc.KeepRaw)
		}
		if !projected {
			clear(sc.cols)
			sc.borrowedRows = false
			sc.rowCount = 0
			return 0, false
		}
	}
	return total, true
}

// moveMaskRows spreads n values so that a gap opens before value at[i] for
// each i, and moves them all by shift more.
func moveMaskRows[T any](values []T, shift, n int, at []int) {
	for i := len(at); i >= 0; i-- {
		from := 0
		if i > 0 {
			from = at[i-1]
		}
		if shift+i != 0 {
			copy(values[from+shift+i:], values[from:n])
		}
		n = from
	}
}

// ProjectRow reads the members projKeys of one stored document into dst. The
// values borrow from value. It declines the documents a leaf's projection
// declines, for which keepRaw is KeepRaw.
func ProjectRow(value []byte, projKeys []string, dst []CompactPointValue, keepRaw bool) bool {
	return projectWaitingRow(value, projKeys, dst, 1, keepRaw)
}

// projectWaitingRow reads the wanted members of one stored document into cols,
// stride apart.
func projectWaitingRow(value []byte, projKeys []string, cols []CompactPointValue, stride int, keepRaw bool) bool {
	for c := range projKeys {
		cols[c*stride] = CompactPointValue{Kind: CompactPointMissing}
	}
	at := skipMaskWS(value, 0)
	if at >= len(value) || value[at] != '{' {
		return false
	}
	at = skipMaskWS(value, at+1)
	if at < len(value) && value[at] == '}' {
		return true
	}
	for at < len(value) && value[at] == '"' {
		end := at + 1 + bytes.IndexByte(value[at+1:], '"')
		name := value[at+1 : max(at+1, end)]
		if end <= at || bytes.IndexByte(name, '\\') >= 0 {
			return false
		}
		at = skipMaskWS(value, end+1)
		if at >= len(value) || value[at] != ':' {
			return false
		}
		at = skipMaskWS(value, at+1)
		end = SkipJSONValue(value, at, len(value), true)
		if end <= at {
			return false
		}
		for c := range projKeys {
			if projKeys[c] != byteview.String(name) {
				continue
			}
			cell := &cols[c*stride]
			if cell.Kind != CompactPointMissing {
				return false
			}
			raw := value[at:end:end]
			if raw[0] == '{' || raw[0] == '[' {
				*cell = CompactPointValue{Kind: CompactPointRaw, Raw: raw}
				continue
			}
			parsed, ok := parseCompactPointScalar(raw, keepRaw)
			if !ok {
				return false
			}
			*cell = parsed
		}
		at = skipMaskWS(value, end)
		if at >= len(value) {
			return false
		}
		if value[at] == '}' {
			return true
		}
		if value[at] != ',' {
			return false
		}
		at = skipMaskWS(value, at+1)
	}
	return false
}

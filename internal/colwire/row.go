package colwire

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/thesyncim/vibedb/query"
)

// fewRows is the row count from which the columns of a result repay the fixed
// cost of choosing their encodings.
const fewRows = 16

// Cell tags of a body in the plain form. A byte with the top bit set is a
// whole integer of 0 to 127, and the rest from cellShortString on carry a short
// string's length.
const (
	cellNull = iota
	cellFalse
	cellTrue
	cellInt      // varint
	cellString   // uvarint length, spelling without escapes, quotes included
	cellJSON     // uvarint length, object or array
	cellSpelling // uvarint length, JSON spelling of anything else

	// cellShortString plus n is a string whose spelling has n+2 bytes.
	cellShortString = 0x10
	shortStringMax  = cellSmallInt - cellShortString - 1 + 2

	cellSmallInt = 0x80
)

// AppendFewRows appends the rest of cursor to dst as a stream of one plain batch
// when that is under 16 rows, or nothing for none, and returns their number. For more it
// reports false and leaves the cursor where it was.
func AppendFewRows(dst []byte, columns int, cursor *query.Cursor, cancel *query.CancelFlag) ([]byte, int, bool, error) {
	read := *cursor
	n, err := read.NextRun(fewRows, cancel)
	if n == 0 || n == fewRows || err != nil {
		return dst, 0, n == 0, err
	}
	if !read.Exhausted() {
		return appendFewRuns(dst, columns, cursor, cancel)
	}
	*cursor = read
	dst, head := beginPlain(dst, columns, n)
	for col := range columns {
		dst = appendPlainCells(dst, read.RunCells(col, n))
	}
	sealBatch(dst, head)
	markLast(dst[head:])
	return dst, n, true, nil
}

// appendFewRuns is AppendFewRows for rows that HAVING leaves scattered.
func appendFewRuns(dst []byte, columns int, cursor *query.Cursor, cancel *query.CancelFlag) ([]byte, int, bool, error) {
	var runs [fewRows]struct {
		at   query.Cursor
		rows int
	}
	read, count, total := *cursor, 0, 0
	for {
		n, err := read.NextRun(fewRows, cancel)
		if err != nil {
			return dst, 0, true, err
		}
		if n == 0 {
			break
		}
		if total += n; total >= fewRows {
			return dst, 0, false, nil
		}
		runs[count].at, runs[count].rows = read, n
		count++
	}
	*cursor = read
	dst, head := beginPlain(dst, columns, total)
	for col := range columns {
		for i := range runs[:count] {
			dst = appendPlainCells(dst, runs[i].at.RunCells(col, runs[i].rows))
		}
	}
	sealBatch(dst, head)
	markLast(dst[head:])
	return dst, total, true, nil
}

func beginPlain(dst []byte, columns, rows int) ([]byte, int) {
	head := len(dst)
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, byte(rows<<1|1))
	return binary.AppendUvarint(dst, uint64(columns)), head
}

// sealBatch fills in the length and checksum of the batch from head on.
func sealBatch(dst []byte, head int) {
	body := dst[head+batchHeader:]
	binary.LittleEndian.PutUint32(dst[head:], uint32(len(body)))
	binary.LittleEndian.PutUint32(dst[head+4:], crc32.Checksum(body, castagnoli))
}

func appendPlainCells(dst []byte, cells []query.Cell) []byte {
	for i := range cells {
		cell := &cells[i]
		switch cell.Kind() {
		case query.TypeNull:
			dst = append(dst, cellNull)
			continue
		case query.TypeNumber:
			if v, ok := cell.Int64(); ok {
				if raw := cell.Payload(); raw != nil && !canonicalInt(raw, v) {
					break
				}
				if uint64(v) < cellSmallInt {
					dst = append(dst, cellSmallInt|byte(v))
				} else {
					dst = binary.AppendVarint(append(dst, cellInt), v)
				}
				continue
			}
		case query.TypeString:
			if raw := query.CleanStringSpelling(cell); raw != nil && len(raw) <= shortStringMax {
				dst = append(append(dst, byte(cellShortString+len(raw)-2)), raw...)
				continue
			}
		}
		dst = appendOtherCell(dst, cell)
	}
	return dst
}

func appendOtherCell(dst []byte, cell *query.Cell) []byte {
	tag := byte(cellSpelling)
	raw := cell.Payload()
	switch cell.Kind() {
	case query.TypeBool:
		v, _ := cell.Bool()
		return append(dst, cellFalse+byte(boolInt(v)))
	case query.TypeString:
		if query.CleanStringSpelling(cell) != nil {
			tag = cellString
		}
	case query.TypeJSON:
		if len(raw) != 0 && (raw[0] == '{' || raw[0] == '[') {
			tag = cellJSON
		}
	}
	if raw != nil {
		dst = binary.AppendUvarint(append(dst, tag), uint64(len(raw)))
		return append(dst, raw...)
	}
	// The spelling has to be made: write it, then its length before it.
	dst = append(dst, tag)
	at := len(dst)
	dst = cell.AppendJSON(dst)
	var length [binary.MaxVarintLen64]byte
	size := len(dst) - at
	n := binary.PutUvarint(length[:], uint64(size))
	dst = append(dst, length[:n]...)
	copy(dst[at+n:], dst[at:at+size])
	copy(dst[at:], length[:n])
	return dst
}

func boolInt(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

// decodePlain reads the cells of a plain body into cells, by column.
func (d *Decoder) decodePlain(r *reader, columns [][]query.Cell, from, rows int) error {
	for c := range columns {
		cells := columns[c][from : from+rows]
		for i := range cells {
			if !d.plainCell(r, &cells[i]) {
				return ErrCorrupt
			}
		}
	}
	if r.bad || r.off != len(r.b) {
		return ErrCorrupt
	}
	return nil
}

func (d *Decoder) plainCell(r *reader, cell *query.Cell) bool {
	tag := r.u8()
	if tag >= cellSmallInt {
		*cell = query.Int64Cell(int64(tag &^ cellSmallInt))
		return true
	}
	switch tag {
	case cellNull:
		*cell = query.NullCell()
		return !r.bad
	case cellFalse, cellTrue:
		*cell = query.BoolCell(tag == cellTrue)
		return true
	case cellInt:
		*cell = query.Int64Cell(r.varint())
		return !r.bad
	}
	n := uint64(0)
	if tag >= cellShortString {
		n = uint64(tag) - cellShortString + 2
		tag = cellString
	} else {
		n = r.uvarint()
	}
	if n == 0 || n > uint64(len(r.b)) {
		return false
	}
	raw := r.bytes(int(n))
	if r.bad {
		return false
	}
	switch tag {
	case cellString:
		if n < 2 || raw[0] != '"' || raw[n-1] != '"' {
			return false
		}
		*cell = query.QuotedStringCell(raw)
	case cellJSON:
		if raw[0] != '{' && raw[0] != '[' {
			return false
		}
		*cell = query.JSONValueCell(raw)
	case cellSpelling:
		if m, scale, ok := parseDecimal(raw); ok {
			*cell = query.FloatSpellingCell(float64(m)/pow10[scale], raw)
			return true
		}
		if !d.spend(r, len(raw)) {
			return false
		}
		parsed, err := query.ParseJSONCellInto(raw, &d.text)
		if err != nil {
			return false
		}
		*cell = parsed
	default:
		return false
	}
	return true
}

// decodePlainBody loads a plain body (< fewRows rows) directly into the
// Decoder's reusable Views and arena without allocating temporary Rows or an
// Encoder. It matches the columnar layout and fail-closed checks exactly.
func (d *Decoder) decodePlainBody(r *reader, rows, columns int) error {
	if rows >= fewRows || columns > len(r.b) {
		return ErrCorrupt
	}
	if d.MaxRows > 0 && rows > d.MaxRows {
		return ErrCorrupt
	}
	d.rows = rows
	d.used = 0
	if cap(d.cols) < columns {
		next := make([]View, columns)
		copy(next, d.cols[:cap(d.cols)])
		d.cols = next
	}
	d.cols = d.cols[:columns]
	for c := range d.cols {
		v := &d.cols[c]
		v.reset(rows)
		if rows == 0 {
			continue
		}
		var (
			bm        [2]byte
			nulls     int
			mask      uint8
			counts    [kindCount]int
			kinds     [fewRows]int64
			bools     [fewRows]int64
			ints      [fewRows]int64
			scales    [fewRows]int64
			mantissas [fewRows]int64
			strs      [fewRows][]byte
			spelled   [fewRows][]byte
			jsons     [fewRows][]byte
			strTotal  int
			spellTot  int
			jsonTot   int
		)
		nonNull := 0
		for range rows {
			tag := r.u8()
			if tag >= cellSmallInt {
				k := uint8(kindInt)
				mask |= 1 << k
				kinds[nonNull] = int64(k)
				nonNull++
				ints[counts[kindInt]] = int64(tag &^ cellSmallInt)
				counts[kindInt]++
				continue
			}
			switch tag {
			case cellNull:
				if r.bad {
					return ErrCorrupt
				}
				row := nulls + nonNull
				bm[row>>3] |= 1 << (uint(row) & 7)
				nulls++
			case cellFalse, cellTrue:
				k := uint8(kindBool)
				mask |= 1 << k
				kinds[nonNull] = int64(k)
				nonNull++
				bools[counts[kindBool]] = boolInt(tag == cellTrue)
				counts[kindBool]++
			case cellInt:
				val := r.varint()
				if r.bad {
					return ErrCorrupt
				}
				k := uint8(kindInt)
				mask |= 1 << k
				kinds[nonNull] = int64(k)
				nonNull++
				ints[counts[kindInt]] = val
				counts[kindInt]++
			default:
				var n uint64
				if tag >= cellShortString {
					n = uint64(tag) - cellShortString + 2
					tag = cellString
				} else {
					n = r.uvarint()
				}
				if r.bad || n == 0 || n > uint64(len(r.b)-r.off) {
					return ErrCorrupt
				}
				raw := r.bytes(int(n))
				if r.bad {
					return ErrCorrupt
				}
				switch tag {
				case cellString:
					if n < 2 || raw[0] != '"' || raw[n-1] != '"' || !plainContent(raw[1:n-1]) {
						return ErrCorrupt
					}
					k := uint8(kindString)
					mask |= 1 << k
					kinds[nonNull] = int64(k)
					nonNull++
					strs[counts[kindString]] = raw
					counts[kindString]++
					strTotal += len(raw) - 1 // leading '"' shared once
				case cellJSON:
					if raw[0] != '{' && raw[0] != '[' {
						return ErrCorrupt
					}
					k := uint8(kindJSON)
					mask |= 1 << k
					kinds[nonNull] = int64(k)
					nonNull++
					jsons[counts[kindJSON]] = raw
					counts[kindJSON]++
					jsonTot += len(raw)
				case cellSpelling:
					if m, scale, ok := parseDecimal(raw); ok {
						k := uint8(kindDecimal)
						mask |= 1 << k
						kinds[nonNull] = int64(k)
						nonNull++
						scales[counts[kindDecimal]] = int64(scale)
						mantissas[counts[kindDecimal]] = m
						counts[kindDecimal]++
						continue
					}
					textStart := len(d.text)
					if _, err := query.ParseJSONCellInto(raw, &d.text); err != nil {
						d.text = d.text[:textStart]
						return ErrCorrupt
					}
					d.text = d.text[:textStart]
					k := uint8(kindSpelled)
					mask |= 1 << k
					kinds[nonNull] = int64(k)
					nonNull++
					spelled[counts[kindSpelled]] = raw
					counts[kindSpelled]++
					spellTot += len(raw)
				default:
					return ErrCorrupt
				}
			}
		}
		if r.bad {
			return ErrCorrupt
		}
		if nulls == rows {
			v.allNull = true
			continue
		}
		arenaNeed := 0
		bmBytes := 0
		if nulls != 0 {
			bmBytes = (rows + 7) / 8
			arenaNeed += bmBytes
		}
		if strTotal != 0 {
			strTotal++ // opening '"'
			arenaNeed += strTotal
		}
		arenaNeed += spellTot + jsonTot
		if arenaNeed != 0 {
			if !d.spend(r, arenaNeed) {
				return ErrCorrupt
			}
			d.reserve(arenaNeed)
		}
		if nulls != 0 {
			start := len(d.arena)
			d.arena = append(d.arena, bm[:bmBytes]...)
			v.bitmap = d.arena[start : start+bmBytes : start+bmBytes]
		}
		v.mask = mask
		v.counts = counts
		if mask&(mask-1) != 0 {
			v.kinds = d.takeInts(r, nonNull)
			if r.bad {
				return ErrCorrupt
			}
			copy(v.kinds, kinds[:nonNull])
		}
		if n := counts[kindBool]; n != 0 {
			v.bools = d.takeInts(r, n)
			if r.bad {
				return ErrCorrupt
			}
			copy(v.bools, bools[:n])
		}
		if n := counts[kindInt]; n != 0 {
			v.ints = d.takeInts(r, n)
			if r.bad {
				return ErrCorrupt
			}
			copy(v.ints, ints[:n])
		}
		if n := counts[kindDecimal]; n != 0 {
			v.scales = d.takeInts(r, n)
			v.mantissas = d.takeInts(r, n)
			if r.bad {
				return ErrCorrupt
			}
			copy(v.scales, scales[:n])
			copy(v.mantissas, mantissas[:n])
		}
		if n := counts[kindString]; n != 0 {
			ends := d.takeInts(r, n)
			if r.bad {
				return ErrCorrupt
			}
			start := len(d.arena)
			d.arena = append(d.arena, '"')
			for i := range n {
				d.arena = append(d.arena, strs[i][1:]...)
				ends[i] = int64(len(d.arena) - start - 1)
			}
			end := len(d.arena)
			v.strs = Strings{data: d.arena[start:end:end], ends: ends, gap: 1, n: n}
		}
		if n := counts[kindSpelled]; n != 0 {
			ends := d.takeInts(r, n)
			if r.bad {
				return ErrCorrupt
			}
			start := len(d.arena)
			for i := range n {
				d.arena = append(d.arena, spelled[i]...)
				ends[i] = int64(len(d.arena) - start)
			}
			end := len(d.arena)
			v.spelled = Strings{data: d.arena[start:end:end], ends: ends, gap: 0, n: n}
		}
		if n := counts[kindJSON]; n != 0 {
			ends := d.takeInts(r, n)
			if r.bad {
				return ErrCorrupt
			}
			start := len(d.arena)
			for i := range n {
				d.arena = append(d.arena, jsons[i]...)
				ends[i] = int64(len(d.arena) - start)
			}
			end := len(d.arena)
			if v.json == nil {
				v.json = &JSONColumn{}
			}
			j := v.json
			j.n = n
			j.text = Strings{data: d.arena[start:end:end], ends: ends, gap: 0, n: n}
		}
	}
	if r.bad || r.off != len(r.b) {
		return ErrCorrupt
	}
	return nil
}

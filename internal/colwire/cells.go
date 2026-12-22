package colwire

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/query"
)

// AppendColumn adds cells to column col of the current and following rows.
// Every column must receive as many cells before [Encoder.EndRows].
func (e *Encoder) AppendColumn(col int, cells []query.Cell) {
	b := &e.cols[col]
	for i := 0; i < len(cells); {
		start := i
		switch cells[i].Kind() {
		case query.TypeNull:
			for i < len(cells) && cells[i].Kind() == query.TypeNull {
				i++
			}
			b.setNulls(b.nullCount+b.nonNull, i-start, nil)
			e.bound += i - start
			continue
		case query.TypeNumber:
			i = e.appendInts(b, cells, i)
			if i == start {
				i = e.appendDecimals(b, cells, i)
			}
		case query.TypeString:
			i = e.appendCleanStrings(b, cells, i)
		}
		if i == start {
			e.AppendCell(col, cells[i])
			i++
		}
	}
}

// EndRows completes n rows added by AppendColumn.
func (e *Encoder) EndRows(n int) { e.rows += n }

// appendInts adds the canonically spelled integers from cells[i] on and
// returns the index after them.
func (e *Encoder) appendInts(b *colBuilder, cells []query.Cell, i int) int {
	start := i
	ints := b.ints
	for ; i < len(cells); i++ {
		c := &cells[i]
		v, ok := c.Int64()
		if !ok {
			break
		}
		if raw := c.Payload(); raw != nil && !canonicalInt(raw, v) {
			break
		}
		ints = append(ints, v)
	}
	b.ints = ints
	b.noteMany(kindInt, i-start)
	e.bound += 10 * (i - start)
	return i
}

func (e *Encoder) appendDecimals(b *colBuilder, cells []query.Cell, i int) int {
	start := i
	scales, mantissas := b.scales, b.mantissas
	for ; i < len(cells) && cells[i].Kind() == query.TypeNumber; i++ {
		c := &cells[i]
		if _, integer := c.Int64(); integer {
			break
		}
		m, scale, ok := parseDecimal(c.Payload())
		if !ok {
			break
		}
		scales = append(scales, int64(scale))
		mantissas = append(mantissas, m)
	}
	b.scales, b.mantissas = scales, mantissas
	b.noteMany(kindDecimal, i-start)
	e.bound += 12 * (i - start)
	return i
}

// stringSample is how many strings decide how a column's are held.
const stringSample = 64

// holdStrings picks how an empty column holds its strings from the first of
// them: as codes when they repeat, as numbers when only digits differ.
func (e *Encoder) holdStrings(b *colBuilder, cells []query.Cell) {
	b.dict.reset()
	first := query.CleanStringSpelling(&cells[0])
	if first == nil {
		return
	}
	pattern := b.tmpl.learn(first[1 : len(first)-1])
	for i := range cells {
		raw := query.CleanStringSpelling(&cells[i])
		if raw == nil {
			return
		}
		raw = raw[1 : len(raw)-1]
		b.dict.intern(raw, e.seed)
	}
	if 2*len(b.dict.lens) <= len(cells) {
		b.strHeld = strHeldCodes
	} else if pattern {
		values := b.tmpl.appendValues(b.strCodes, cells)
		b.strCodes = values[:len(b.strCodes)]
		if len(values)-len(b.strCodes) == len(cells) {
			b.strHeld = strHeldDigits
		}
	}
}

// appendCleanStrings adds the strings without escapes from cells[i] on.
func (e *Encoder) appendCleanStrings(b *colBuilder, cells []query.Cell, i int) int {
	start := i
	if b.strHeld == strHeldPlain && len(cells)-i >= stringSample && len(b.strLens) == 0 {
		e.holdStrings(b, cells[i:i+stringSample])
	}
	if b.strHeld == strHeldDigits && b.tmpl.prefix == spreadDigits {
		at := len(b.strCodes)
		b.strCodes = b.tmpl.appendValues(b.strCodes, cells[i:])
		i += len(b.strCodes) - at
		b.noteMany(kindString, i-start)
		e.bound += (len(b.tmpl.text) + 10) * (i - start)
		if i == len(cells) || query.CleanStringSpelling(&cells[i]) == nil {
			return i
		}
		start = i // of another pattern
	}
	if b.strHeld == strHeldCodes {
		size, codes, seed := 0, b.strCodes, e.seed
		for ; i < len(cells); i++ {
			raw := query.CleanStringSpelling(&cells[i])
			if raw == nil {
				break
			}
			size += len(raw)
			s := raw[1 : len(raw)-1]
			n := len(s)
			var key stringKey
			switch {
			case n > 16:
				codes = append(codes, b.dict.intern(s, seed))
				continue
			case n < 4:
				key = keyOf(s, seed)
			case n >= 8:
				key = stringKey{binary.LittleEndian.Uint64(s), binary.LittleEndian.Uint64(s[n-8:])}
			default:
				key = stringKey{uint64(binary.LittleEndian.Uint32(s)), uint64(binary.LittleEndian.Uint32(s[n-4:]))}
			}
			r := &b.dict.recent[key.hash(n, seed)%uint32(len(b.dict.recent))]
			if r.n != n || r.key != key {
				*r = recentString{key, n, b.dict.intern(s, seed)}
			}
			codes = append(codes, r.id)
		}
		b.strCodes = codes
		b.noteMany(kindString, i-start)
		e.bound += size + 10*(i-start)
		return i
	}
	b.flattenStrings()
	at := len(b.strData)
	lens, data := b.strLens, b.strData
	lo, hi := b.strMinLen, b.strMaxLen
	for ; i < len(cells); i++ {
		raw := query.CleanStringSpelling(&cells[i])
		if raw == nil {
			break
		}
		n := len(raw) - 2
		lens = append(lens, int64(n))
		data = append(data, raw[1:]...)
		lo, hi = min(lo, n), max(hi, n)
	}
	b.strLens, b.strData, b.strMinLen, b.strMaxLen = lens, data, lo, hi
	b.noteMany(kindString, i-start)
	e.bound += len(data) - at + 5*(i-start)
	return i
}

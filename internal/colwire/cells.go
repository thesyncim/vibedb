package colwire

import (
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

// appendCleanStrings adds the strings without escapes from cells[i] on. A
// column whose last batch repeated its strings is coded as it arrives.
func (e *Encoder) appendCleanStrings(b *colBuilder, cells []query.Cell, i int) int {
	start := i
	if b.strRepeat && len(cells)-i >= 64 && b.strHeld == strHeldPlain && len(b.strLens) == 0 {
		b.strHeld = strHeldCodes
		b.dict.reset()
	}
	if b.strHeld == strHeldCodes {
		size := 0
		for ; i < len(cells); i++ {
			raw := query.CleanStringSpelling(&cells[i])
			if raw == nil {
				break
			}
			b.strCodes = append(b.strCodes, b.dict.intern(raw[1:len(raw)-1], e.seed))
			size += len(raw)
		}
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

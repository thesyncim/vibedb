package query

import (
	"bytes"
	"cmp"
	"math/bits"
	"slices"
)

type colSortKey struct {
	vec        colVec
	texts      *colTexts // non-nil when vec is interned without a materialized dict
	typ        colType
	desc       bool
	nullsFirst bool
}

type colKeyed struct {
	key uint64
	row int32
}

// colSort orders rows by several keys, and rows with equal keys by number,
// packing as many leading keys as fit into a single uint64.
type colSort struct {
	keys     []colSortKey
	items    []colKeyed
	spare    []colKeyed
	packed   int     // how many keys the integers hold
	low      []uint8 // low[k] is the number of bits below key k-1; low[0] is unused
	ranks    []int64
	codes    []int64
	gs       []germanString
	rowGS    [][]germanString
	rowOK    []bool
	txtStack []colTextTask
}

const (
	colRadixBits = 11
	colRadixRows = 512
)

func (s *colSort) begin(n int) []colSortKey {
	s.keys = colGrow(s.keys, n)
	s.rowOK = colGrow(s.rowOK, n)
	clear(s.rowOK)
	return s.keys
}

func (s *colSort) sort(n int) { s.first(n, n) }

func (s *colSort) first(n, keep int) {
	s.items = colGrow(s.items, n)
	for i := range s.items {
		s.items[i] = colKeyed{row: int32(i)}
	}
	s.packed, s.low = 0, append(s.low[:0], 0)
	total := 0
	for k := range s.keys {
		width, ok := s.pack(k, n, 64-total)
		if !ok {
			break
		}
		total += width
		s.packed++
		for i := range s.low {
			s.low[i] += uint8(width)
		}
		s.low = append(s.low, 0)
	}
	if s.packed == 0 && len(s.keys) > 0 && s.keys[0].typ.kind == colText && !s.keys[0].vec.constant && n >= colTextRadixMin {
		s.sortTextKey(s.items[:n], 0, keep)
		return
	}
	sorted := true
	for i := 1; i < n && sorted; i++ {
		sorted = s.items[i-1].key <= s.items[i].key
	}
	if !sorted {
		if n >= colRadixRows && keep <= n/4 {
			s.cut(total, keep)
			n = len(s.items)
		}
		if n < colRadixRows {
			slices.SortFunc(s.items, func(a, b colKeyed) int {
				if c := cmp.Compare(a.key, b.key); c != 0 {
					return c
				}
				return cmp.Compare(a.row, b.row)
			})
		} else {
			s.radix(total)
		}
	}
	if s.packed == len(s.keys) {
		return
	}
	cmpItem := func(a, b colKeyed) int {
		if c := s.compare(a.row, b.row, s.packed, len(s.keys)); c != 0 {
			return c
		}
		return cmp.Compare(a.row, b.row)
	}
	nextIsText := s.keys[s.packed].typ.kind == colText && !s.keys[s.packed].vec.constant
	for lo := 0; lo < n && lo < keep; {
		hi := lo + 1
		for hi < n && s.items[hi].key == s.items[lo].key {
			hi++
		}
		if hi-lo > 1 {
			if nextIsText && hi-lo >= colTextRadixMin {
				s.sortTextKey(s.items[lo:hi], s.packed, keep-lo)
			} else {
				if hi-lo >= 16 {
					s.prepareTextHeaders(s.items[lo:hi], s.packed, len(s.keys))
				}
				slices.SortFunc(s.items[lo:hi], cmpItem)
				if hi-lo >= 16 {
					clear(s.rowOK[s.packed:len(s.keys)])
				}
			}
		}
		lo = hi
	}
}

func (s *colSort) list(rows []int32) {
	s.items, s.packed = colGrow(s.items, len(rows)), 0
	for i, row := range rows {
		s.items[i] = colKeyed{row: row}
	}
}

func (s *colSort) cut(width, keep int) {
	const digitBits = 8
	shift := max(width-digitBits, 0)
	var counts [1 << digitBits]int32
	for i := range s.items {
		counts[s.items[i].key>>shift&(1<<digitBits-1)]++
	}
	last, kept := 0, int(counts[0])
	for kept < keep {
		last++
		kept += int(counts[last])
	}
	s.spare = colGrow(s.spare, len(s.items))
	at := 0
	for _, item := range s.items {
		s.spare[at] = item
		at += int(colBit(item.key>>shift <= uint64(last)))
	}
	s.items, s.spare = s.spare[:at], s.items
}

func (s *colSort) radix(width int) {
	var counts [1 << colRadixBits]int32
	s.spare = colGrow(s.spare, len(s.items))
	digits := (width + colRadixBits - 1) / colRadixBits
	step := (width + digits - 1) / digits
	mask := uint64(1)<<step - 1
	for shift := 0; shift < width; shift += step {
		clear(counts[:mask+1])
		for i := range s.items {
			counts[s.items[i].key>>shift&mask]++
		}
		at := int32(0)
		for d, n := range counts[:mask+1] {
			counts[d] = at
			at += n
		}
		for _, item := range s.items {
			d := item.key >> shift & mask
			s.spare[counts[d]] = item
			counts[d]++
		}
		s.items, s.spare = s.spare, s.items
	}
}

func (s *colSort) pack(k, n, room int) (width int, ok bool) {
	key := &s.keys[k]
	v := &key.vec
	if v.constant || n == 0 {
		return 0, true
	}
	ints := v.ints[:n]
	switch {
	case key.typ.integral() || key.typ.kind == colBool:
	case key.typ.kind == colText:
		if !s.rank(key, n) {
			return 0, false
		}
		ints = s.codes
	default:
		return 0, false
	}
	low, high, holes, some := int64(0), int64(0), false, false
	if v.nulls == nil {
		low, high, some = ints[0], ints[0], true
		for _, x := range ints {
			low, high = min(low, x), max(high, x)
		}
	} else {
		for r, x := range ints {
			if v.nulls[r] {
				holes = true
			} else if !some {
				low, high, some = x, x, true
			} else {
				low, high = min(low, x), max(high, x)
			}
		}
	}
	if !some {
		return 0, true
	}
	span, base, null := uint64(high)-uint64(low), uint64(0), uint64(0)
	if holes {
		if span == 1<<64-1 {
			return 0, false
		}
		if key.nullsFirst {
			base = 1
		} else {
			null = span + 1
		}
		span++
	}
	if width = bits.Len64(span); width > room {
		return 0, false
	}
	switch {
	case holes:
		for r := range s.items {
			code := null
			if !v.nulls[r] {
				if code = uint64(ints[r]) - uint64(low); key.desc {
					code = uint64(high) - uint64(ints[r])
				}
				code += base
			}
			s.items[r].key = s.items[r].key<<width | code
		}
	case key.desc:
		for r, x := range ints {
			s.items[r].key = s.items[r].key<<width | (uint64(high) - uint64(x))
		}
	default:
		for r, x := range ints {
			s.items[r].key = s.items[r].key<<width | (uint64(x) - uint64(low))
		}
	}
	return width, true
}

func (s *colSort) prepareTextHeaders(items []colKeyed, from, to int) {
	if cap(s.rowGS) < to {
		grown := make([][]germanString, to)
		copy(grown, s.rowGS)
		s.rowGS = grown
	} else {
		s.rowGS = s.rowGS[:to]
	}
	for k := from; k < to; k++ {
		key := &s.keys[k]
		if key.typ.kind != colText || key.vec.constant {
			continue
		}
		v := &key.vec
		buf := colGrow(s.rowGS[k], len(v.ints))
		s.rowGS[k] = buf
		okAll := true
		for _, item := range items {
			r := item.row
			if v.nulls != nil && v.nulls[r] {
				continue
			}
			var ok bool
			if buf[r], ok = newGermanStringHeader(key.textBytes(r)); !ok {
				okAll = false
				break
			}
		}
		s.rowOK[k] = okAll
	}
}

func (s *colSort) rank(key *colSortKey, n int) bool {
	v := &key.vec
	texts := key.texts
	dict := v.dict
	dictLen := len(dict)
	if texts != nil {
		dictLen = texts.len()
	}
	s.ranks, s.gs = colGrow(s.ranks, dictLen), colGrow(s.gs, dictLen)
	clear(s.ranks)
	used := s.codes[:0]
	for r, code := range v.ints[:n] {
		if v.nulls != nil && v.nulls[r] {
			continue
		}
		if s.ranks[code] == 0 {
			s.ranks[code] = 1
			var raw []byte
			if texts != nil {
				raw = texts.textAt(code)
			} else {
				raw = dict[code].text
			}
			var ok bool
			if s.gs[code], ok = newGermanStringHeader(raw); !ok {
				s.codes = used
				return false
			}
			if used = append(used, code); len(used) > 64 && len(used) > n/2 {
				s.codes = used
				return false
			}
		}
	}
	gs := s.gs
	if texts != nil {
		slices.SortFunc(used, func(a, b int64) int {
			ga, gb := gs[a], gs[b]
			if ga.Len() <= germanInlineLimit && gb.Len() <= germanInlineLimit {
				return compareGermanHeader(ga, gb, nil, nil)
			}
			if c := cmp.Compare(ga.PrefixUint32BE(), gb.PrefixUint32BE()); c != 0 {
				return c
			}
			return compareGermanHeader(ga, gb, texts.textAt(a), texts.textAt(b))
		})
		rank := int64(0)
		for i, code := range used {
			if i > 0 {
				ga, gb := gs[code], gs[used[i-1]]
				if ga.Len() <= germanInlineLimit && gb.Len() <= germanInlineLimit {
					if !equalGermanHeader(ga, gb, nil, nil) {
						rank++
					}
				} else if ga.PrefixUint32BE() != gb.PrefixUint32BE() ||
					!equalGermanHeader(ga, gb, texts.textAt(code), texts.textAt(used[i-1])) {
					rank++
				}
			}
			s.ranks[code] = rank
		}
	} else {
		slices.SortFunc(used, func(a, b int64) int {
			ga, gb := gs[a], gs[b]
			if ga.Len() <= germanInlineLimit && gb.Len() <= germanInlineLimit {
				return compareGermanHeader(ga, gb, nil, nil)
			}
			if c := cmp.Compare(ga.PrefixUint32BE(), gb.PrefixUint32BE()); c != 0 {
				return c
			}
			return compareGermanHeader(ga, gb, dict[a].text, dict[b].text)
		})
		rank := int64(0)
		for i, code := range used {
			if i > 0 {
				ga, gb := gs[code], gs[used[i-1]]
				if ga.Len() <= germanInlineLimit && gb.Len() <= germanInlineLimit {
					if !equalGermanHeader(ga, gb, nil, nil) {
						rank++
					}
				} else if ga.PrefixUint32BE() != gb.PrefixUint32BE() ||
					!equalGermanHeader(ga, gb, dict[code].text, dict[used[i-1]].text) {
					rank++
				}
			}
			s.ranks[code] = rank
		}
	}
	s.codes = colGrow(used, n)
	for r, code := range v.ints[:n] {
		if v.nulls == nil || !v.nulls[r] {
			s.codes[r] = s.ranks[code]
		}
	}
	return true
}

func (s *colSort) compare(a, b int32, from, to int) int {
	for k := from; k < to; k++ {
		key := &s.keys[k]
		v := &key.vec
		if v.constant {
			continue
		}
		if v.nulls != nil {
			x, y := v.nulls[a], v.nulls[b]
			if x != y {
				if x == key.nullsFirst {
					return -1
				}
				return 1
			}
			if x {
				continue
			}
		}
		var c int
		switch key.typ.kind {
		case colText:
			if k < len(s.rowOK) && s.rowOK[k] {
				ga, gb := s.rowGS[k][a], s.rowGS[k][b]
				if ga.Len() <= germanInlineLimit && gb.Len() <= germanInlineLimit {
					c = compareGermanHeader(ga, gb, nil, nil)
				} else if c = cmp.Compare(ga.PrefixUint32BE(), gb.PrefixUint32BE()); c == 0 {
					c = compareGermanHeader(ga, gb, key.textBytes(a), key.textBytes(b))
				}
			} else {
				c = bytes.Compare(key.textBytes(a), key.textBytes(b))
			}
		case colAvg:
			c = colCompareAvg(v.ints[a], v.aux[a], v.ints[b], v.aux[b])
		default:
			c = cmp.Compare(v.ints[a], v.ints[b])
		}
		if c != 0 {
			if key.desc {
				return -c
			}
			return c
		}
	}
	return 0
}

func (s *colSort) same(i, j, n int) bool {
	a, b := &s.items[i], &s.items[j]
	if n <= s.packed {
		return n == 0 || a.key>>s.low[n] == b.key>>s.low[n]
	}
	return a.key == b.key && s.compare(a.row, b.row, s.packed, n) == 0
}

func (s *colSort) bytes() int64 {
	total := int64(16*(cap(s.items)+cap(s.spare)+cap(s.gs)) + 8*(cap(s.ranks)+cap(s.codes)) + 32*cap(s.txtStack))
	for i := range s.rowGS {
		total += int64(16 * cap(s.rowGS[i]))
	}
	return total
}

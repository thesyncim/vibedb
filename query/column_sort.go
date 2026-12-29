package query

import (
	"bytes"
	"cmp"
	"math/bits"
	"slices"
)

// colSortKey is one sort key of a colSort: a column and its direction.
type colSortKey struct {
	vec        colVec
	typ        colType
	desc       bool
	nullsFirst bool
}

// colKeyed is a row beside its packed leading sort keys.
type colKeyed struct {
	key uint64
	row int32
}

// colSort orders rows by several keys, and rows with equal keys by number. It
// packs as many leading keys as fit into one integer: a number as its distance
// from the first value in the key's direction, a string as its rank.
type colSort struct {
	keys  []colSortKey
	items []colKeyed
	spare []colKeyed

	packed int     // how many keys the integers hold
	low    []uint8 // low[k] is the number of bits below key k-1; low[0] is unused
	ranks  []int64
	codes  []int64
	gs     []germanString   // germanString headers for dict ranking
	rowGS  [][]germanString // per-key germanString headers for unpacked text tie-breaks
	rowOK  []bool           // whether rowGS[k] holds valid headers for the active range
}

const (
	colRadixBits = 11
	// colRadixRows is the fewest rows that pay for counting digits.
	colRadixRows = 512
)

// begin starts a sort with n keys, which the caller then fills in.
func (s *colSort) begin(n int) []colSortKey {
	s.keys = colGrow(s.keys, n)
	s.rowOK = colGrow(s.rowOK, n)
	clear(s.rowOK)
	return s.keys
}

// sort orders the rows 0 to n-1 into s.items.
func (s *colSort) sort(n int) { s.first(n, n) }

// first is sort for a caller that reads only the first keep items. It may
// leave rows that sort after them out of s.items.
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
	for lo := 0; lo < n; {
		hi := lo + 1
		for hi < n && s.items[hi].key == s.items[lo].key {
			hi++
		}
		if hi-lo > 1 {
			if hi-lo >= 16 {
				s.prepareTextHeaders(s.items[lo:hi], s.packed, len(s.keys))
			}
			slices.SortFunc(s.items[lo:hi], cmpItem)
			if hi-lo >= 16 {
				clear(s.rowOK[s.packed:len(s.keys)])
			}
		}
		lo = hi
	}
}

// list takes rows that are sorted by the keys already.
func (s *colSort) list(rows []int32) {
	s.items, s.packed = colGrow(s.items, len(rows)), 0
	for i, row := range rows {
		s.items[i] = colKeyed{row: row}
	}
}

// cut drops rows whose leading key bits put them after the first keep rows. The
// others stay in row order.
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

// radix sorts by the low width bits of the packed keys, a digit at a time.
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

// pack appends key k to the packed keys if room bits hold it.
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
		if !s.rank(v, n) {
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
	span := uint64(high) - uint64(low)
	base := uint64(0) // of the first value that is not NULL
	null := uint64(0)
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
	// A shift by all 64 bits leaves nothing, as it should.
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
		total := len(v.ints)
		buf := colGrow(s.rowGS[k], total)
		s.rowGS[k] = buf
		okAll := true
		for _, item := range items {
			r := item.row
			if v.nulls != nil && v.nulls[r] {
				continue
			}
			var ok bool
			if buf[r], ok = newGermanStringHeader(v.dict[v.ints[r]].text); !ok {
				okAll = false
				break
			}
		}
		s.rowOK[k] = okAll
	}
}

// rank puts the rank of each row's string among the strings of v into s.codes.
// It declines when most rows have a string of their own, which are better
// compared as they are.
func (s *colSort) rank(v *colVec, n int) bool {
	s.ranks = colGrow(s.ranks, len(v.dict))
	s.gs = colGrow(s.gs, len(v.dict))
	clear(s.ranks)
	used := s.codes[:0]
	for r, code := range v.ints[:n] {
		if s.ranks[code] == 0 && !(v.nulls != nil && v.nulls[r]) {
			s.ranks[code] = 1
			var ok bool
			if s.gs[code], ok = newGermanStringHeader(v.dict[code].text); !ok {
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
	slices.SortFunc(used, func(a, b int64) int {
		return compareGermanHeader(gs[a], gs[b], v.dict[a].text, v.dict[b].text)
	})
	rank := int64(0)
	for i, code := range used {
		if i > 0 && !equalGermanHeader(gs[code], gs[used[i-1]], v.dict[code].text, v.dict[used[i-1]].text) {
			rank++
		}
		s.ranks[code] = rank
	}
	s.codes = colGrow(used, n)
	for r, code := range v.ints[:n] {
		if v.nulls == nil || !v.nulls[r] {
			s.codes[r] = s.ranks[code]
		}
	}
	return true
}

// compare orders rows a and b by the keys from to to.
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
		c := 0
		switch key.typ.kind {
		case colText:
			if k < len(s.rowOK) && s.rowOK[k] {
				rgs := s.rowGS[k]
				ga, gb := rgs[a], rgs[b]
				if ga.length <= germanInlineLimit && gb.length <= germanInlineLimit {
					c = compareGermanHeader(ga, gb, nil, nil)
				} else {
					pa, pb := ga.PrefixUint32BE(), gb.PrefixUint32BE()
					if pa < pb {
						c = -1
					} else if pa > pb {
						c = 1
					} else {
						c = compareGermanHeader(ga, gb, v.dict[v.ints[a]].text, v.dict[v.ints[b]].text)
					}
				}
			} else {
				c = bytes.Compare(v.dict[v.ints[a]].text, v.dict[v.ints[b]].text)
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

// same reports whether the i-th and j-th rows agree in the first n keys.
func (s *colSort) same(i, j, n int) bool {
	a, b := &s.items[i], &s.items[j]
	if n <= s.packed {
		return n == 0 || a.key>>s.low[n] == b.key>>s.low[n]
	}
	return a.key == b.key && s.compare(a.row, b.row, s.packed, n) == 0
}

func (s *colSort) bytes() int64 {
	total := int64(16*(cap(s.items)+cap(s.spare)+cap(s.gs)) + 8*(cap(s.ranks)+cap(s.codes)))
	for i := range s.rowGS {
		total += int64(16 * cap(s.rowGS[i]))
	}
	return total
}

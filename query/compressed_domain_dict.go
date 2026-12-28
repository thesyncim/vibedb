package query

import (
	"bytes"
	"math"
)

const (
	// CDEDictNullCode marks a SQL NULL row in CDEDictColumn.Codes.
	CDEDictNullCode = uint32(math.MaxUint32)
	// CDEDictNoMatch marks a dictionary entry with no match in a remapped join.
	CDEDictNoMatch = uint32(math.MaxUint32)
)

// CDEDictColumn stores a dictionary-encoded byte/string column in pointer-free
// flat slices. SQL NULL rows carry code CDEDictNullCode.
type CDEDictColumn struct {
	DictData    []byte
	DictOffsets []uint32 // len = numDict + 1
	Codes       []uint32 // len = numRows
}

// DictLen returns the number of distinct dictionary entries.
func (d *CDEDictColumn) DictLen() int {
	if len(d.DictOffsets) == 0 {
		return 0
	}
	return len(d.DictOffsets) - 1
}

// RowCount returns the number of logical rows.
func (d *CDEDictColumn) RowCount() int {
	return len(d.Codes)
}

// Entry returns the raw bytes of dictionary entry code.
func (d *CDEDictColumn) Entry(code uint32) ([]byte, bool) {
	if int(code) >= d.DictLen() {
		return nil, false
	}
	lo := d.DictOffsets[code]
	hi := d.DictOffsets[code+1]
	if hi < lo || int(hi) > len(d.DictData) {
		return nil, false
	}
	return d.DictData[lo:hi], true
}

// Validate checks offsets and codes fail-closed.
func (d *CDEDictColumn) Validate() error {
	if len(d.DictOffsets) == 0 {
		if len(d.DictData) != 0 {
			return ErrCDEInvalidInput
		}
		for _, c := range d.Codes {
			if c != CDEDictNullCode {
				return ErrCDEInvalidInput
			}
		}
		return nil
	}
	if d.DictOffsets[0] != 0 || uint64(d.DictOffsets[len(d.DictOffsets)-1]) != uint64(len(d.DictData)) {
		return ErrCDEInvalidInput
	}
	for i := 1; i < len(d.DictOffsets); i++ {
		if d.DictOffsets[i] < d.DictOffsets[i-1] {
			return ErrCDEInvalidInput
		}
	}
	dictN := uint32(len(d.DictOffsets) - 1)
	for _, c := range d.Codes {
		if c != CDEDictNullCode && c >= dictN {
			return ErrCDEInvalidInput
		}
	}
	return nil
}

// Encode encodes rows into a flat pointer-free dictionary
// column. If nulls is non-empty, nulls[i]!=0 encodes CDEDictNullCode.
func (dst *CDEDictColumn) Encode(rows [][]byte, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(rows) {
		return ErrCDEInvalidInput
	}
	dst.DictData = dst.DictData[:0]
	dst.DictOffsets = dst.DictOffsets[:0]
	dst.DictOffsets = append(dst.DictOffsets, 0)
	if cap(dst.Codes) < len(rows) {
		dst.Codes = make([]uint32, len(rows))
	} else {
		dst.Codes = dst.Codes[:len(rows)]
	}
	if len(rows) == 0 {
		return nil
	}
	// Pointer-free open-addressed hash table over DictData offsets.
	tableSize := 64
	slots := make([]uint32, tableSize) // 1-based dict code; 0 = empty
	mask := uint32(tableSize - 1)
	dictCount := uint32(0)
	grow := func() {
		tableSize *= 2
		slots = make([]uint32, tableSize)
		mask = uint32(tableSize - 1)
		for code := range dictCount {
			lo := dst.DictOffsets[code]
			hi := dst.DictOffsets[code+1]
			idx := cdeHashBytes(dst.DictData[lo:hi]) & mask
			for slots[idx] != 0 {
				idx = (idx + 1) & mask
			}
			slots[idx] = code + 1
		}
	}
	hasNulls := len(nulls) != 0
	for i, row := range rows {
		if hasNulls && nulls[i] != 0 {
			dst.Codes[i] = CDEDictNullCode
			continue
		}
		if (int(dictCount)+1)*4 > tableSize*3 {
			grow()
		}
		h := cdeHashBytes(row)
		idx := h & mask
		found := false
		for {
			sl := slots[idx]
			if sl == 0 {
				break
			}
			code := sl - 1
			lo := dst.DictOffsets[code]
			hi := dst.DictOffsets[code+1]
			if bytesEqual4(dst.DictData[lo:hi], row) {
				dst.Codes[i] = code
				found = true
				break
			}
			idx = (idx + 1) & mask
		}
		if !found {
			if dictCount >= CDEDictNullCode {
				return ErrCDEOverflow
			}
			dst.DictData = append(dst.DictData, row...)
			if uint64(len(dst.DictData)) > math.MaxUint32 {
				return ErrCDEOverflow
			}
			dst.DictOffsets = append(dst.DictOffsets, uint32(len(dst.DictData)))
			slots[idx] = dictCount + 1
			dst.Codes[i] = dictCount
			dictCount++
		}
	}
	return nil
}

func cdeHashBytes(b []byte) uint32 {
	// Fast FNV-1a-64 folded with Murmur-style avalanche; zero unsafe.
	h := uint64(14695981039346656037)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return uint32(h)
}

// CDEDictFilterScratch holds the O(|dict|) compiled predicate table reused
// across queries (0 B/op, 0 allocs/op warm).
type CDEDictFilterScratch struct {
	Allow      []uint8  // len = DictLen(); 1 = matches
	Mask       []uint64 // compact bitset: 1 bit per dictionary entry
	MatchCount int      // number of matching dictionary entries
	SingleCode uint32   // valid iff MatchCount == 1
}

func (s *CDEDictFilterScratch) ensure(dictLen int) {
	if cap(s.Allow) < dictLen {
		s.Allow = make([]uint8, dictLen)
	} else {
		s.Allow = s.Allow[:dictLen]
		clear(s.Allow)
	}
	words := (dictLen + 63) >> 6
	if cap(s.Mask) < words {
		s.Mask = make([]uint64, words)
	} else {
		s.Mask = s.Mask[:words]
		clear(s.Mask)
	}
	s.MatchCount = 0
	s.SingleCode = CDEDictNoMatch
}

// PrepareEq evaluates `= needle` once over the dictionary (O(|dict|)).
func (d *CDEDictColumn) PrepareEq(needle []byte, scratch *CDEDictFilterScratch) error {
	if scratch == nil {
		return ErrCDEInvalidInput
	}
	dl := d.DictLen()
	scratch.ensure(dl)
	needleGS, needleOK := newGermanStringAt(needle, 0, 0)
	for code := range dl {
		lo := d.DictOffsets[code]
		hi := d.DictOffsets[code+1]
		if hi < lo || int(hi) > len(d.DictData) {
			return ErrCDEInvalidInput
		}
		entry := d.DictData[lo:hi]
		var eq bool
		if needleOK {
			eq = needleGS.EqualBytes(entry, needle)
		} else {
			eq = bytes.Equal(entry, needle)
		}
		if eq {
			scratch.Allow[code] = 1
			scratch.Mask[code>>6] |= uint64(1) << (uint(code) & 63)
			scratch.MatchCount++
			scratch.SingleCode = uint32(code)
			break // dictionary entries are unique
		}
	}
	return nil
}

// PrepareEqFirstMatch finds the single dictionary code matching needle in O(|dict|).
func (d *CDEDictColumn) FindEqCode(needle []byte) (uint32, bool, error) {
	dl := d.DictLen()
	needleGS, needleOK := newGermanStringAt(needle, 0, 0)
	for code := range dl {
		lo := d.DictOffsets[code]
		hi := d.DictOffsets[code+1]
		if hi < lo || int(hi) > len(d.DictData) {
			return 0, false, ErrCDEInvalidInput
		}
		entry := d.DictData[lo:hi]
		if (needleOK && needleGS.EqualBytes(entry, needle)) || (!needleOK && bytes.Equal(entry, needle)) {
			return uint32(code), true, nil
		}
	}
	return 0, false, nil
}

// PrepareLike evaluates SQL LIKE (`%`, `_`, `\` escape) once over the
// dictionary (O(|dict|)), enabling branch-minimal array-indexed scanning over
// Codes with zero per-row string reads.
func (d *CDEDictColumn) PrepareLike(pattern []byte, scratch *CDEDictFilterScratch) error {
	if scratch == nil {
		return ErrCDEInvalidInput
	}
	dl := d.DictLen()
	scratch.ensure(dl)
	// Specialize the three hottest ClickBench LIKE shapes: %sub%, pre%, %suf.
	mode, lit := cdeClassifyLike(pattern)
	litGS, litOK := newGermanStringAt(lit, 0, 0)
	for code := range dl {
		lo := d.DictOffsets[code]
		hi := d.DictOffsets[code+1]
		if hi < lo || int(hi) > len(d.DictData) {
			return ErrCDEInvalidInput
		}
		entry := d.DictData[lo:hi]
		var ok bool
		switch mode {
		case cdeLikeAll:
			ok = true
		case cdeLikeExact:
			if litOK {
				ok = litGS.EqualBytes(entry, lit)
			} else {
				ok = bytes.Equal(entry, lit)
			}
		case cdeLikePrefix:
			ok = bytesHasPrefix4(entry, lit)
		case cdeLikeSuffix:
			ok = bytesHasSuffix4(entry, lit)
		case cdeLikeContains:
			ok = textIndex(entry, lit) >= 0
		default:
			ok = cdeMatchLikeGeneric(entry, pattern)
		}
		if ok {
			scratch.Allow[code] = 1
			scratch.Mask[code>>6] |= uint64(1) << (uint(code) & 63)
			scratch.MatchCount++
			scratch.SingleCode = uint32(code)
		}
	}
	return nil
}

const (
	cdeLikeGeneric = iota
	cdeLikeAll
	cdeLikeExact
	cdeLikePrefix
	cdeLikeSuffix
	cdeLikeContains
)

func cdeClassifyLike(pattern []byte) (int, []byte) {
	if len(pattern) == 0 {
		return cdeLikeExact, pattern
	}
	leadPct := pattern[0] == '%'
	if len(pattern) == 1 && leadPct {
		return cdeLikeAll, nil
	}
	trailPct := pattern[len(pattern)-1] == '%'
	start := 0
	if leadPct {
		start = 1
	}
	end := len(pattern)
	if trailPct {
		end--
	}
	if start >= end {
		return cdeLikeAll, nil
	}
	mid := pattern[start:end]
	for _, c := range mid {
		if c == '%' || c == '_' || c == '\\' {
			return cdeLikeGeneric, nil
		}
	}
	switch {
	case leadPct && trailPct:
		return cdeLikeContains, mid
	case leadPct:
		return cdeLikeSuffix, mid
	case trailPct:
		return cdeLikePrefix, mid
	default:
		return cdeLikeExact, mid
	}
}

func cdeMatchLikeGeneric(s, p []byte) bool {
	si, pi := 0, 0
	starP, starS := -1, -1
	for si < len(s) {
		if pi < len(p) {
			pc := p[pi]
			if pc == '%' {
				starP = pi
				starS = si
				pi++
				continue
			}
			if pc == '_' {
				si++
				pi++
				continue
			}
			if pc == '\\' && pi+1 < len(p) {
				pi++
				if p[pi] == s[si] {
					si++
					pi++
					continue
				}
			} else if pc == s[si] {
				si++
				pi++
				continue
			}
		}
		if starP >= 0 {
			pi = starP + 1
			starS++
			si = starS
			continue
		}
		return false
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

// CountMatching counts rows passing the prepared dictionary predicate directly
// on Codes with zero string reads and zero hashing, using 8-wide unrolled
// branchless bitset lookup.
func (d *CDEDictColumn) CountMatching(scratch *CDEDictFilterScratch) uint64 {
	if scratch == nil || scratch.MatchCount == 0 {
		return 0
	}
	codes := d.Codes
	n := len(codes)
	if n == 0 {
		return 0
	}
	mask := scratch.Mask
	al := uint64(len(scratch.Allow))
	if scratch.MatchCount == 1 {
		target := scratch.SingleCode
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			if cw[0] == target {
				c0++
			}
			if cw[1] == target {
				c1++
			}
			if cw[2] == target {
				c2++
			}
			if cw[3] == target {
				c3++
			}
			if cw[4] == target {
				c4++
			}
			if cw[5] == target {
				c5++
			}
			if cw[6] == target {
				c6++
			}
			if cw[7] == target {
				c7++
			}
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			if codes[i] == target {
				cnt++
			}
		}
		return cnt
	}
	if scratch.MatchCount == len(scratch.Allow) {
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			if cw[0] != CDEDictNullCode {
				c0++
			}
			if cw[1] != CDEDictNullCode {
				c1++
			}
			if cw[2] != CDEDictNullCode {
				c2++
			}
			if cw[3] != CDEDictNullCode {
				c3++
			}
			if cw[4] != CDEDictNullCode {
				c4++
			}
			if cw[5] != CDEDictNullCode {
				c5++
			}
			if cw[6] != CDEDictNullCode {
				c6++
			}
			if cw[7] != CDEDictNullCode {
				c7++
			}
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			if codes[i] != CDEDictNullCode {
				cnt++
			}
		}
		return cnt
	}
	// Single-register 64-entry dictionary fast path: 8-wide completely branchless
	// bitset lookup (exact for all uint32 codes including CDEDictNullCode).
	if len(mask) == 1 {
		m0 := mask[0]
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			v0, v1, v2, v3 := uint64(cw[0]), uint64(cw[1]), uint64(cw[2]), uint64(cw[3])
			v4, v5, v6, v7 := uint64(cw[4]), uint64(cw[5]), uint64(cw[6]), uint64(cw[7])
			c0 += (m0 >> (v0 & 63)) & ((v0 - al) >> 63)
			c1 += (m0 >> (v1 & 63)) & ((v1 - al) >> 63)
			c2 += (m0 >> (v2 & 63)) & ((v2 - al) >> 63)
			c3 += (m0 >> (v3 & 63)) & ((v3 - al) >> 63)
			c4 += (m0 >> (v4 & 63)) & ((v4 - al) >> 63)
			c5 += (m0 >> (v5 & 63)) & ((v5 - al) >> 63)
			c6 += (m0 >> (v6 & 63)) & ((v6 - al) >> 63)
			c7 += (m0 >> (v7 & 63)) & ((v7 - al) >> 63)
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			v := uint64(codes[i])
			cnt += (m0 >> (v & 63)) & ((v - al) >> 63)
		}
		return cnt
	}
	// General multi-word bitset path: 8-wide unrolled lookup (8x smaller than byte table).
	if len(mask) > 1 {
		al32 := uint32(al)
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			v0, v1, v2, v3 := cw[0], cw[1], cw[2], cw[3]
			v4, v5, v6, v7 := cw[4], cw[5], cw[6], cw[7]
			if v0 < al32 {
				c0 += (mask[v0>>6] >> (v0 & 63)) & 1
			}
			if v1 < al32 {
				c1 += (mask[v1>>6] >> (v1 & 63)) & 1
			}
			if v2 < al32 {
				c2 += (mask[v2>>6] >> (v2 & 63)) & 1
			}
			if v3 < al32 {
				c3 += (mask[v3>>6] >> (v3 & 63)) & 1
			}
			if v4 < al32 {
				c4 += (mask[v4>>6] >> (v4 & 63)) & 1
			}
			if v5 < al32 {
				c5 += (mask[v5>>6] >> (v5 & 63)) & 1
			}
			if v6 < al32 {
				c6 += (mask[v6>>6] >> (v6 & 63)) & 1
			}
			if v7 < al32 {
				c7 += (mask[v7>>6] >> (v7 & 63)) & 1
			}
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			v := codes[i]
			if v < al32 {
				cnt += (mask[v>>6] >> (v & 63)) & 1
			}
		}
		return cnt
	}
	allow := scratch.Allow
	al32 := uint32(len(allow))
	var c0, c1, c2, c3 uint64
	i := 0
	for ; i+3 < n; i += 4 {
		v0, v1, v2, v3 := codes[i], codes[i+1], codes[i+2], codes[i+3]
		if v0 < al32 {
			c0 += uint64(allow[v0])
		}
		if v1 < al32 {
			c1 += uint64(allow[v1])
		}
		if v2 < al32 {
			c2 += uint64(allow[v2])
		}
		if v3 < al32 {
			c3 += uint64(allow[v3])
		}
	}
	cnt := c0 + c1 + c2 + c3
	for ; i < n; i++ {
		if codes[i] < al32 {
			cnt += uint64(allow[codes[i]])
		}
	}
	return cnt
}

// SumMatchingI64 sums vals[i] for rows passing the prepared dictionary predicate.
func (d *CDEDictColumn) SumMatchingI64(vals []int64, scratch *CDEDictFilterScratch) (CDEInt128, uint64, error) {
	if len(vals) != len(d.Codes) || scratch == nil {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	if scratch.MatchCount == 0 {
		return CDEInt128{}, 0, nil
	}
	codes := d.Codes
	n := len(codes)
	var sum CDEInt128
	var cnt uint64
	if scratch.MatchCount == 1 {
		target := scratch.SingleCode
		for i, c := range codes {
			if c == target {
				sum = sum.AddInt64(vals[i])
				cnt++
			}
		}
		return sum, cnt, nil
	}
	mask := scratch.Mask
	al := uint64(len(scratch.Allow))
	if scratch.MatchCount == len(scratch.Allow) {
		for i, c := range codes {
			if c != CDEDictNullCode {
				sum = sum.AddInt64(vals[i])
				cnt++
			}
		}
		return sum, cnt, nil
	}
	if len(mask) == 1 {
		m0 := mask[0]
		const chunk = 4096
		for start := 0; start < n; start += chunk {
			end := start + chunk
			if end > n {
				end = n
			}
			var s0, s1, s2, s3 int64
			var c0, c1, c2, c3 uint64
			var mag uint64
			i := start
			for ; i+4 <= end; i += 4 {
				cw := codes[i : i+4 : i+4]
				vw := vals[i : i+4 : i+4]
				x0, x1, x2, x3 := vw[0], vw[1], vw[2], vw[3]
				mag |= uint64(x0^(x0>>63)) | uint64(x1^(x1>>63)) | uint64(x2^(x2>>63)) | uint64(x3^(x3>>63))
				u0, u1, u2, u3 := uint64(cw[0]), uint64(cw[1]), uint64(cw[2]), uint64(cw[3])
				h0 := (m0 >> (u0 & 63)) & ((u0 - al) >> 63)
				h1 := (m0 >> (u1 & 63)) & ((u1 - al) >> 63)
				h2 := (m0 >> (u2 & 63)) & ((u2 - al) >> 63)
				h3 := (m0 >> (u3 & 63)) & ((u3 - al) >> 63)
				s0 += x0 & -int64(h0)
				s1 += x1 & -int64(h1)
				s2 += x2 & -int64(h2)
				s3 += x3 & -int64(h3)
				c0 += h0
				c1 += h1
				c2 += h2
				c3 += h3
			}
			if (mag >> 50) == 0 {
				sum = sum.AddInt64(s0 + s1 + s2 + s3)
				cnt += c0 + c1 + c2 + c3
				for ; i < end; i++ {
					u := uint64(codes[i])
					if ((m0 >> (u & 63)) & ((u - al) >> 63)) != 0 {
						sum = sum.AddInt64(vals[i])
						cnt++
					}
				}
			} else {
				for j := start; j < end; j++ {
					u := uint64(codes[j])
					if ((m0 >> (u & 63)) & ((u - al) >> 63)) != 0 {
						sum = sum.AddInt64(vals[j])
						cnt++
					}
				}
			}
		}
		return sum, cnt, nil
	}
	if len(mask) > 1 {
		al32 := uint32(al)
		for i, c := range codes {
			if c < al32 && (mask[c>>6]>>(c&63))&1 != 0 {
				sum = sum.AddInt64(vals[i])
				cnt++
			}
		}
		return sum, cnt, nil
	}
	allow := scratch.Allow
	al32 := uint32(len(allow))
	for i, c := range codes {
		if c < al32 && allow[c] != 0 {
			sum = sum.AddInt64(vals[i])
			cnt++
		}
	}
	return sum, cnt, nil
}

// FilterRowIndicesInto appends matching row indices into dst using the prepared
// dictionary predicate.
func (d *CDEDictColumn) FilterRowIndicesInto(dst []uint32, scratch *CDEDictFilterScratch) []uint32 {
	if scratch == nil || scratch.MatchCount == 0 {
		return dst[:0]
	}
	codes := d.Codes
	n := len(codes)
	if n == 0 {
		return dst[:0]
	}
	if scratch.MatchCount == 1 {
		out := dst[:0]
		target := scratch.SingleCode
		for i, c := range codes {
			if c == target {
				out = append(out, uint32(i))
			}
		}
		return out
	}
	mask := scratch.Mask
	al := uint64(len(scratch.Allow))
	if len(mask) == 1 && cap(dst) >= n {
		out := dst[:n]
		m0 := mask[0]
		pos := 0
		for i, c := range codes {
			u := uint64(c)
			out[pos] = uint32(i)
			pos += int((m0 >> (u & 63)) & ((u - al) >> 63))
		}
		return out[:pos]
	}
	out := dst[:0]
	if len(mask) > 0 {
		al32 := uint32(al)
		for i, c := range codes {
			if c < al32 && (mask[c>>6]>>(c&63))&1 != 0 {
				out = append(out, uint32(i))
			}
		}
		return out
	}
	allow := scratch.Allow
	al32 := uint32(len(allow))
	for i, c := range codes {
		if c < al32 && allow[c] != 0 {
			out = append(out, uint32(i))
		}
	}
	return out
}

// CDEDictGroupScratch holds reusable direct-indexed group accumulators indexed
// straight by dictionary code (zero hashing, zero string reads, 0 allocs warm).
type CDEDictGroupScratch struct {
	Sums      []CDEInt128
	Counts    []uint64
	HasNull   bool
	NullSum   CDEInt128
	NullCount uint64
}

func (s *CDEDictGroupScratch) reset(dictLen int) {
	if cap(s.Sums) < dictLen {
		s.Sums = make([]CDEInt128, dictLen)
	} else {
		s.Sums = s.Sums[:dictLen]
		clear(s.Sums)
	}
	if cap(s.Counts) < dictLen {
		s.Counts = make([]uint64, dictLen)
	} else {
		s.Counts = s.Counts[:dictLen]
		clear(s.Counts)
	}
	s.HasNull = false
	s.NullSum = CDEInt128{}
	s.NullCount = 0
}

// GroupBySumCount computes SELECT key, SUM(val), COUNT(val) GROUP BY key
// directly by indexing flat arrays with dictionary codes — zero hashing and
// zero string accesses.
func (d *CDEDictColumn) GroupBySumCount(vals []int64, valNulls []uint8, scratch *CDEDictGroupScratch) error {
	if scratch == nil || len(vals) != len(d.Codes) {
		return ErrCDEInvalidInput
	}
	if len(valNulls) != 0 && len(valNulls) != len(vals) {
		return ErrCDEInvalidInput
	}
	dl := d.DictLen()
	scratch.reset(dl)
	codes := d.Codes
	sums := scratch.Sums
	counts := scratch.Counts
	udl := uint32(dl)
	if len(valNulls) == 0 {
		for i, c := range codes {
			if c == CDEDictNullCode {
				scratch.HasNull = true
				scratch.NullSum = scratch.NullSum.AddInt64(vals[i])
				scratch.NullCount++
				continue
			}
			if c >= udl {
				return ErrCDEInvalidInput
			}
			sums[c] = sums[c].AddInt64(vals[i])
			counts[c]++
		}
		return nil
	}
	for i, c := range codes {
		if valNulls[i] != 0 {
			if c == CDEDictNullCode {
				scratch.HasNull = true
			}
			continue
		}
		if c == CDEDictNullCode {
			scratch.HasNull = true
			scratch.NullSum = scratch.NullSum.AddInt64(vals[i])
			scratch.NullCount++
			continue
		}
		if c >= udl {
			return ErrCDEInvalidInput
		}
		sums[c] = sums[c].AddInt64(vals[i])
		counts[c]++
	}
	return nil
}

// CDEJoinPair holds one matching (leftRow, rightRow) pair.
type CDEJoinPair struct {
	LeftRow  uint32
	RightRow uint32
}

// CDEDictJoinScratch holds reusable flat pointer-free buffers for
// dictionary-code-direct equijoin (0 B/op, 0 allocs/op warm).
type CDEDictJoinScratch struct {
	slots       []uint32 // hash table over left dict entries (1-based code)
	mask        uint32
	rightToLeft []uint32 // maps right dict code -> left dict code or CDEDictNoMatch
	leftCounts  []uint32 // frequency of each left dict code
	leftOffsets []uint32 // CSR offsets (len = leftDictLen + 1)
	leftCursor  []uint32 // write cursor during scatter
	leftRowIDs  []uint32 // packed left row IDs grouped by left dict code
}

func (s *CDEDictJoinScratch) prepare(left, right *CDEDictColumn) error {
	lDict := left.DictLen()
	rDict := right.DictLen()
	need := 16
	for need*3 < (lDict+1)*4 {
		need <<= 1
	}
	if len(s.slots) < need {
		s.slots = make([]uint32, need)
	} else {
		clear(s.slots[:need])
	}
	s.mask = uint32(need - 1)
	// Index left dictionary entries once: O(|leftDict|).
	for code := range lDict {
		lo := left.DictOffsets[code]
		hi := left.DictOffsets[code+1]
		if hi < lo || int(hi) > len(left.DictData) {
			return ErrCDEInvalidInput
		}
		idx := cdeHashBytes(left.DictData[lo:hi]) & s.mask
		for s.slots[idx] != 0 {
			idx = (idx + 1) & s.mask
		}
		s.slots[idx] = uint32(code + 1)
	}
	// Remap right dictionary codes to left dictionary codes once: O(|rightDict|).
	if cap(s.rightToLeft) < rDict {
		s.rightToLeft = make([]uint32, rDict)
	} else {
		s.rightToLeft = s.rightToLeft[:rDict]
	}
	for rc := range rDict {
		lo := right.DictOffsets[rc]
		hi := right.DictOffsets[rc+1]
		if hi < lo || int(hi) > len(right.DictData) {
			return ErrCDEInvalidInput
		}
		key := right.DictData[lo:hi]
		idx := cdeHashBytes(key) & s.mask
		mapped := CDEDictNoMatch
		for {
			sl := s.slots[idx]
			if sl == 0 {
				break
			}
			lc := sl - 1
			llo := left.DictOffsets[lc]
			lhi := left.DictOffsets[lc+1]
			if bytesEqual4(left.DictData[llo:lhi], key) {
				mapped = lc
				break
			}
			idx = (idx + 1) & s.mask
		}
		s.rightToLeft[rc] = mapped
	}
	// Build direct code-indexed counts over left.
	if cap(s.leftCounts) < lDict {
		s.leftCounts = make([]uint32, lDict)
	} else {
		s.leftCounts = s.leftCounts[:lDict]
		clear(s.leftCounts)
	}
	ulDict := uint32(lDict)
	for _, c := range left.Codes {
		if c == CDEDictNullCode {
			continue
		}
		if c >= ulDict {
			return ErrCDEInvalidInput
		}
		s.leftCounts[c]++
	}
	return nil
}

// JoinCount returns the exact inner-equijoin row count between left and right
// without hashing or touching strings per row. SQL NULL != NULL.
func (left *CDEDictColumn) JoinCount(right *CDEDictColumn, scratch *CDEDictJoinScratch) (uint64, error) {
	if left == nil || right == nil || scratch == nil {
		return 0, ErrCDEInvalidInput
	}
	if err := scratch.prepare(left, right); err != nil {
		return 0, err
	}
	rDict := uint32(right.DictLen())
	rtl := scratch.rightToLeft
	counts := scratch.leftCounts
	var total uint64
	for _, rc := range right.Codes {
		if rc == CDEDictNullCode {
			continue
		}
		if rc >= rDict {
			return 0, ErrCDEInvalidInput
		}
		lc := rtl[rc]
		if lc != CDEDictNoMatch {
			total += uint64(counts[lc])
		}
	}
	return total, nil
}

// JoinPairsInto emits all matching (leftRow, rightRow) inner-equijoin pairs
// using direct dictionary-code CSR lookup (zero per-row hashing or string
// compares).
func CDEDictJoinPairsInto(dst []CDEJoinPair, left, right *CDEDictColumn, scratch *CDEDictJoinScratch) ([]CDEJoinPair, error) {
	if left == nil || right == nil || scratch == nil {
		return dst[:0], ErrCDEInvalidInput
	}
	if err := scratch.prepare(left, right); err != nil {
		return dst[:0], err
	}
	lDict := left.DictLen()
	if cap(scratch.leftOffsets) < lDict+1 {
		scratch.leftOffsets = make([]uint32, lDict+1)
	} else {
		scratch.leftOffsets = scratch.leftOffsets[:lDict+1]
	}
	if cap(scratch.leftCursor) < lDict {
		scratch.leftCursor = make([]uint32, lDict)
	} else {
		scratch.leftCursor = scratch.leftCursor[:lDict]
	}
	var off uint32
	for c := range lDict {
		scratch.leftOffsets[c] = off
		scratch.leftCursor[c] = off
		off += scratch.leftCounts[c]
	}
	scratch.leftOffsets[lDict] = off
	if cap(scratch.leftRowIDs) < int(off) {
		scratch.leftRowIDs = make([]uint32, off)
	} else {
		scratch.leftRowIDs = scratch.leftRowIDs[:off]
	}
	for i, c := range left.Codes {
		if c == CDEDictNullCode {
			continue
		}
		pos := scratch.leftCursor[c]
		scratch.leftRowIDs[pos] = uint32(i)
		scratch.leftCursor[c] = pos + 1
	}
	out := dst[:0]
	rDict := uint32(right.DictLen())
	rtl := scratch.rightToLeft
	offsets := scratch.leftOffsets
	rowIDs := scratch.leftRowIDs
	for ri, rc := range right.Codes {
		if rc == CDEDictNullCode {
			continue
		}
		if rc >= rDict {
			return out[:0], ErrCDEInvalidInput
		}
		lc := rtl[rc]
		if lc == CDEDictNoMatch {
			continue
		}
		lo := offsets[lc]
		hi := offsets[lc+1]
		for p := lo; p < hi; p++ {
			out = append(out, CDEJoinPair{LeftRow: rowIDs[p], RightRow: uint32(ri)})
		}
	}
	return out, nil
}

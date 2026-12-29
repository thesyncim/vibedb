package query

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

// LocalCompressedScratch holds reusable per-worker buffers for executing
// local queries directly over compressed column representations from
// internal/pipe without allocating on warm calls.
//
// Not safe for concurrent use; give each worker its own instance.
type LocalCompressedScratch struct {
	DictBS    pipe.DictBitset
	DictGroup pipe.DictGroupScratch
	FD        pipe.FDFilterScratch
	Sel       []uint32
	Runs      []pipe.RLEValRun
	Mask      []uint64
}

const (
	localMaskMaxWords = 16 << 10
	localRLEMaxRuns   = 64 << 10
)

var localDictMaskPool = memlife.NewPool(nil, func(mask *[]uint64) bool {
	*mask = memlife.ReuseCap(*mask, localMaskMaxWords)
	return *mask != nil
})

var localRLEScratchPool = memlife.NewPool(nil, func(sc *LocalCompressedScratch) bool {
	// Only the runs are owned by this path.
	*sc = LocalCompressedScratch{Runs: memlife.ReuseCap(sc.Runs, localRLEMaxRuns)}
	return sc.Runs != nil
})

// EvalLocalRLEAgg computes COUNT, SUM, MIN, and MAX directly in O(runs) time
// over run-length encoded values using exact 128-bit signed accumulation.
func EvalLocalRLEAgg(runs []pipe.RLEValRun) pipe.RLEAggResult {
	return pipe.EvalRLEAgg(runs)
}

// EvalLocalRLEFilterSum computes COUNT and SUM for runs satisfying lo <= val <= hi
// directly in O(runs) time using exact 128-bit signed accumulation.
func EvalLocalRLEFilterSum(runs []pipe.RLEValRun, lo, hi int64) (count int64, sum int64, overflow bool) {
	return pipe.EvalRLEFilterSum(runs, lo, hi)
}

// EvalLocalRLEAggFromInts coalesces consecutive equal int64 values into
// sc.Runs[:0] and evaluates COUNT, SUM, MIN, and MAX with exact 128-bit
// signed accumulation via pipe.EvalRLEAgg. Warm calls allocate 0 B/op.
func EvalLocalRLEAggFromInts(vals []int64, sc *LocalCompressedScratch) pipe.RLEAggResult {
	if len(vals) == 0 {
		return pipe.RLEAggResult{}
	}
	if sc == nil {
		var stackRuns [64]pipe.RLEValRun
		if n, ok := packIntRunsInto(vals, stackRuns[:]); ok {
			return pipe.EvalRLEAgg(stackRuns[:n])
		}
		pooled := localRLEScratchPool.Get()
		res := EvalLocalRLEAggFromInts(vals, pooled)
		localRLEScratchPool.Put(pooled)
		return res
	}
	runs := sc.Runs[:0]
	cur := vals[0]
	var runLen uint32 = 1
	for _, v := range vals[1:] {
		if v == cur && runLen != ^uint32(0) {
			runLen++
			continue
		}
		runs = append(runs, pipe.RLEValRun{Val: cur, RunLen: runLen})
		cur = v
		runLen = 1
	}
	runs = append(runs, pipe.RLEValRun{Val: cur, RunLen: runLen})
	sc.Runs = runs
	return pipe.EvalRLEAgg(runs)
}

func packIntRunsInto(vals []int64, dst []pipe.RLEValRun) (int, bool) {
	if len(vals) == 0 {
		return 0, true
	}
	cur := vals[0]
	var runLen uint32 = 1
	n := 0
	for _, v := range vals[1:] {
		if v == cur && runLen != ^uint32(0) {
			runLen++
			continue
		}
		if n >= len(dst) {
			return 0, false
		}
		dst[n] = pipe.RLEValRun{Val: cur, RunLen: runLen}
		n++
		cur = v
		runLen = 1
	}
	if n >= len(dst) {
		return 0, false
	}
	dst[n] = pipe.RLEValRun{Val: cur, RunLen: runLen}
	return n + 1, true
}

// EvalLocalFORDeltaRangeSumInto evaluates lo <= val <= hi directly over
// bit-packed FOR-delta blocks without unpacking to []int64.
func EvalLocalFORDeltaRangeSumInto(
	blocks []pipe.FORDeltaBlock,
	lo, hi int64,
	selDst []uint32,
	emitSel bool,
) (pipe.FORDeltaResult, []uint32, error) {
	return pipe.EvalFORDeltaRangeSumInto(blocks, lo, hi, selDst, emitSel)
}

// EvalLocalDictEqFilterInto evaluates col = target directly over a dictionary
// column by matching dictionary entries once and scanning only uint32 codes.
func EvalLocalDictEqFilterInto(
	dict *pipe.DictColumn,
	target []byte,
	sc *LocalCompressedScratch,
	selDst []uint32,
) []uint32 {
	if sc == nil {
		var tmp pipe.DictBitset
		return pipe.EvalDictEqFilter(dict, target, &tmp, selDst)
	}
	return pipe.EvalDictEqFilter(dict, target, &sc.DictBS, selDst)
}

// EvalLocalDictInFilterInto evaluates col IN (targets...) directly over a
// dictionary column using a reusable code bitset.
func EvalLocalDictInFilterInto(
	dict *pipe.DictColumn,
	targets [][]byte,
	sc *LocalCompressedScratch,
	selDst []uint32,
) []uint32 {
	if sc == nil {
		var tmp pipe.DictBitset
		return pipe.EvalDictInFilter(dict, targets, &tmp, selDst)
	}
	return pipe.EvalDictInFilter(dict, targets, &sc.DictBS, selDst)
}

// EvalLocalDictPrefixFilterInto evaluates col LIKE 'prefix%' directly over a
// dictionary column by matching dictionary entries once and scanning only
// uint32 codes.
func EvalLocalDictPrefixFilterInto(
	dict *pipe.DictColumn,
	prefix []byte,
	sc *LocalCompressedScratch,
	selDst []uint32,
) []uint32 {
	if sc == nil {
		var tmp pipe.DictBitset
		return pipe.EvalDictPrefixFilter(dict, prefix, &tmp, selDst)
	}
	return pipe.EvalDictPrefixFilter(dict, prefix, &sc.DictBS, selDst)
}

// EvalLocalDictGroupSumInto computes grouped COUNT, SUM, MIN, and MAX directly
// over uint32 dictionary codes without touching dictionary strings.
func EvalLocalDictGroupSumInto(
	codes []uint32,
	vals []int64,
	nulls []uint64,
	card int,
	sc *LocalCompressedScratch,
) []pipe.GroupAgg {
	if sc == nil {
		var tmp pipe.DictGroupScratch
		return pipe.EvalDictGroupSumInto(codes, vals, nulls, card, &tmp)
	}
	return pipe.EvalDictGroupSumInto(codes, vals, nulls, card, &sc.DictGroup)
}

// EvalLocalFDFilterInto evaluates col_b IN (targetCodes...) directly through
// col_a's dictionary codes and FDMapping plus sparse residual overrides.
func EvalLocalFDFilterInto(
	fd *pipe.FDMapping,
	targetCodes []uint32,
	sc *LocalCompressedScratch,
	selDst []uint32,
) ([]uint32, error) {
	if sc == nil {
		var tmp pipe.FDFilterScratch
		return pipe.EvalFDFilterInto(fd, targetCodes, &tmp, selDst)
	}
	return pipe.EvalFDFilterInto(fd, targetCodes, &sc.FD, selDst)
}

// isSimpleUnescapedString reports whether s requires no JSON escape sequences
// when serialized between double quotes.
func isSimpleUnescapedString(s string) bool {
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch < 0x20 || ch == '"' || ch == '\\' {
			return false
		}
	}
	return true
}

// parseStrictLikePrefix extracts prefix from a case-sensitive LIKE pattern of
// the form "prefix%" containing no interior '%', '_', or backslash escape.
func parseStrictLikePrefix(pattern string) (string, bool) {
	if len(pattern) == 0 || pattern[len(pattern)-1] != '%' {
		return "", false
	}
	prefix := pattern[:len(pattern)-1]
	for i := 0; i < len(prefix); i++ {
		switch prefix[i] {
		case '%', '_', '\\':
			return "", false
		}
	}
	return prefix, true
}

// dictEntryMatchesString checks whether an exact JSON-encoded dictionary entry
// matches an unescaped string equality or prefix filter. Non-string JSON values
// (null, numbers, booleans, arrays, objects) return matched=false, ok=true.
// Escaped JSON string entries return ok=false so callers fail closed.
func dictEntryMatchesString(entry []byte, target string, isPrefix bool) (matched bool, ok bool) {
	if len(entry) < 2 || entry[0] != '"' || entry[len(entry)-1] != '"' {
		return false, true
	}
	if bytes.IndexByte(entry, '\\') >= 0 {
		return false, false
	}
	inner := entry[1 : len(entry)-1]
	if isPrefix {
		return len(inner) >= len(target) && string(inner[:len(target)]) == target, true
	}
	return len(inner) == len(target) && string(inner) == target, true
}

// EvalLocalColumnBlockDictFilterSum evaluates a single-row string equality or
// strict prefix LIKE filter directly over a storeio.ColumnBlockDict block and
// sums up to len(valBlocks) dense int64 value blocks without decoding strings
// per row. It fails closed (ok=false) whenever any block has null bitmaps,
// non-dict/non-int encodings, escaped JSON strings, out-of-range codes, or
// int64 sum overflow. Warm calls allocate 0 B/op.
func EvalLocalColumnBlockDictFilterSum(
	fb *storeio.ColumnBlock,
	rows int,
	target string,
	isPrefix bool,
	valBlocks []*storeio.ColumnBlock,
	sums []int64,
) (count int64, ok bool) {
	if fb == nil || fb.Kind != storeio.ColumnBlockDict || fb.Count != rows || len(fb.Nulls) != 0 {
		return 0, false
	}
	if len(valBlocks) != len(sums) || len(valBlocks) > 8 {
		return 0, false
	}
	for i := range sums {
		sums[i] = 0
		vb := valBlocks[i]
		if vb != nil && vb.Count != 0 && (vb.Kind != storeio.ColumnBlockInts || vb.Count != rows || len(vb.Nulls) != 0 || len(vb.Ints) < rows) {
			return 0, false
		}
	}
	if rows == 0 {
		return 0, true
	}
	entries := fb.Entries
	card := len(entries)
	if card == 0 {
		return 0, true
	}
	if len(fb.Codes) < rows {
		return 0, false
	}
	codes := fb.Codes[:rows]

	var stackMask [8]uint64
	var mask []uint64
	var pooled *[]uint64
	needWords := (card + 63) >> 6
	if needWords <= len(stackMask) {
		mask = stackMask[:needWords]
	} else {
		pooled = localDictMaskPool.Get()
		buf := *pooled
		if cap(buf) < needWords {
			buf = make([]uint64, needWords)
		} else {
			buf = buf[:needWords]
			clear(buf)
		}
		*pooled = buf
		mask = buf
		defer localDictMaskPool.Put(pooled)
	}

	var firstCode int64
	hits := 0
	for i, entry := range entries {
		matched, entryOK := dictEntryMatchesString(entry, target, isPrefix)
		if !entryOK {
			return 0, false
		}
		if !matched {
			continue
		}
		if hits == 0 {
			firstCode = int64(i)
		}
		mask[i>>6] |= uint64(1) << uint(i&63)
		hits++
	}
	if hits == 0 {
		return 0, true
	}

	// Fast path for a single int64 SUM column (or zero SUM columns).
	if len(valBlocks) <= 1 {
		var vb *storeio.ColumnBlock
		if len(valBlocks) == 1 && valBlocks[0] != nil && valBlocks[0].Count != 0 {
			vb = valBlocks[0]
		}
		var sum int64
		count, ok = evalLocalDictFilterSumSingle(codes, card, mask, firstCode, hits, vb, &sum)
		if ok && vb != nil {
			sums[0] = sum
		}
		return count, ok
	}

	return evalLocalDictFilterSumMulti(codes, card, mask, hits, valBlocks, sums)
}

func evalLocalDictFilterSumSingle(
	codes []int64,
	card int,
	mask []uint64,
	firstCode int64,
	hits int,
	vb *storeio.ColumnBlock,
	outSum *int64,
) (count int64, ok bool) {
	rows := len(codes)
	cardU := uint64(card)
	if hits == card {
		for _, c := range codes {
			if uint64(c) >= cardU {
				return 0, false
			}
		}
		if vb == nil {
			return int64(rows), true
		}
		var s int64
		for _, v := range vb.Ints[:rows] {
			var addOK bool
			s, addOK = checkedAddInt64(s, v)
			if !addOK {
				return 0, false
			}
		}
		*outSum = s
		return int64(rows), true
	}
	if hits == 1 {
		if vb == nil {
			for _, c := range codes {
				if uint64(c) >= cardU {
					return 0, false
				}
				if c == firstCode {
					count++
				}
			}
			return count, true
		}
		var s int64
		vals := vb.Ints[:rows]
		for r, c := range codes {
			if uint64(c) >= cardU {
				return 0, false
			}
			if c != firstCode {
				continue
			}
			var addOK bool
			s, addOK = checkedAddInt64(s, vals[r])
			if !addOK {
				return 0, false
			}
			count++
		}
		*outSum = s
		return count, true
	}
	if len(mask) == 1 {
		return evalLocalDictSingleMask64(codes, cardU, mask[0], vb, outSum)
	}
	if vb == nil {
		for _, c := range codes {
			if uint64(c) >= cardU {
				return 0, false
			}
			if (mask[c>>6] & (uint64(1) << uint(c&63))) != 0 {
				count++
			}
		}
		return count, true
	}
	var s int64
	vals := vb.Ints[:rows]
	for r, c := range codes {
		if uint64(c) >= cardU {
			return 0, false
		}
		if (mask[c>>6] & (uint64(1) << uint(c&63))) == 0 {
			continue
		}
		var addOK bool
		s, addOK = checkedAddInt64(s, vals[r])
		if !addOK {
			return 0, false
		}
		count++
	}
	*outSum = s
	return count, true
}

func evalLocalDictSingleMask64(
	codes []int64,
	cardU uint64,
	m0 uint64,
	vb *storeio.ColumnBlock,
	outSum *int64,
) (count int64, ok bool) {
	rows := len(codes)
	if vb == nil {
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		var orCodes uint64
		i := 0
		for ; i+8 <= rows; i += 8 {
			cw := codes[i : i+8 : i+8]
			u0, u1, u2, u3 := uint64(cw[0]), uint64(cw[1]), uint64(cw[2]), uint64(cw[3])
			u4, u5, u6, u7 := uint64(cw[4]), uint64(cw[5]), uint64(cw[6]), uint64(cw[7])
			orCodes |= u0 | u1 | u2 | u3 | u4 | u5 | u6 | u7
			c0 += (m0 >> (u0 & 63)) & 1
			c1 += (m0 >> (u1 & 63)) & 1
			c2 += (m0 >> (u2 & 63)) & 1
			c3 += (m0 >> (u3 & 63)) & 1
			c4 += (m0 >> (u4 & 63)) & 1
			c5 += (m0 >> (u5 & 63)) & 1
			c6 += (m0 >> (u6 & 63)) & 1
			c7 += (m0 >> (u7 & 63)) & 1
		}
		if orCodes < cardU {
			count = int64(c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7)
			for ; i < rows; i++ {
				c := codes[i]
				if uint64(c) >= cardU {
					return 0, false
				}
				count += int64((m0 >> uint(c)) & 1)
			}
			return count, true
		}
		// Exact fallback if orCodes could mask an out-of-range code (e.g. non-pow2 card).
		for _, c := range codes {
			if uint64(c) >= cardU {
				return 0, false
			}
			count += int64((m0 >> uint(c)) & 1)
		}
		return count, true
	}

	vals := vb.Ints[:rows]
	// Chunk into <=16384-row segments so |sum| <= 16384 * (2^48 - 1) < 2^62
	// when (mag >> 48) == 0, enabling branchless accumulation at any row count.
	const chunk = 16384
	var s int64
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		var s0, s1, s2, s3 int64
		var c0, c1, c2, c3 uint64
		var orCodes, mag uint64
		i := start
		for ; i+4 <= end; i += 4 {
			cw := codes[i : i+4 : i+4]
			vw := vals[i : i+4 : i+4]
			u0, u1, u2, u3 := uint64(cw[0]), uint64(cw[1]), uint64(cw[2]), uint64(cw[3])
			v0, v1, v2, v3 := vw[0], vw[1], vw[2], vw[3]
			orCodes |= u0 | u1 | u2 | u3
			mag |= uint64(v0^(v0>>63)) | uint64(v1^(v1>>63)) | uint64(v2^(v2>>63)) | uint64(v3^(v3>>63))
			h0 := (m0 >> (u0 & 63)) & 1
			h1 := (m0 >> (u1 & 63)) & 1
			h2 := (m0 >> (u2 & 63)) & 1
			h3 := (m0 >> (u3 & 63)) & 1
			s0 += v0 & -int64(h0)
			s1 += v1 & -int64(h1)
			s2 += v2 & -int64(h2)
			s3 += v3 & -int64(h3)
			c0 += h0
			c1 += h1
			c2 += h2
			c3 += h3
		}
		tailStart := start
		if orCodes < cardU && (mag>>48) == 0 && (uint64(s^(s>>63))>>61) == 0 {
			var addOK bool
			s, addOK = checkedAddInt64(s, s0+s1+s2+s3)
			if !addOK {
				return 0, false
			}
			count += int64(c0 + c1 + c2 + c3)
			tailStart = i
		}
		for r := tailStart; r < end; r++ {
			c := codes[r]
			if uint64(c) >= cardU {
				return 0, false
			}
			if (m0 & (uint64(1) << uint(c))) == 0 {
				continue
			}
			var addOK bool
			s, addOK = checkedAddInt64(s, vals[r])
			if !addOK {
				return 0, false
			}
			count++
		}
	}
	*outSum = s
	return count, true
}

func evalLocalDictFilterSumMulti(
	codes []int64,
	card int,
	mask []uint64,
	hits int,
	valBlocks []*storeio.ColumnBlock,
	sums []int64,
) (count int64, ok bool) {
	cardU := uint64(card)
	for r, c := range codes {
		if uint64(c) >= cardU {
			return 0, false
		}
		if hits != card && (mask[c>>6]&(uint64(1)<<uint(c&63))) == 0 {
			continue
		}
		for i, vb := range valBlocks {
			if vb == nil || vb.Count == 0 {
				continue
			}
			var addOK bool
			sums[i], addOK = checkedAddInt64(sums[i], vb.Ints[r])
			if !addOK {
				return 0, false
			}
		}
		count++
	}
	return count, true
}

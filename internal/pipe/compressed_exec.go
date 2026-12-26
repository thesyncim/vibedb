package pipe

import (
	"bytes"
	"errors"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// FDNullCode marks a NULL value in an FDMapping table or residual override.
const FDNullCode uint32 = math.MaxUint32

var (
	// ErrInvalidFORBlock reports a FORDeltaBlock with an unsupported bit width or truncated code buffer.
	ErrInvalidFORBlock = errors.New("pipe: invalid FOR-delta block")
	// ErrInvalidFDMapping reports a malformed functional-dependency mapping or unsorted residual list.
	ErrInvalidFDMapping = errors.New("pipe: invalid functional-dependency mapping")
)

// i128Acc is an exact two's-complement 128-bit signed accumulator used for
// overflow-exact SUM evaluation across RLE runs and FOR-delta blocks.
type i128Acc struct {
	lo uint64
	hi uint64
}

func (a *i128Acc) addU128(hi, lo uint64) {
	var carry uint64
	a.lo, carry = bits.Add64(a.lo, lo, 0)
	a.hi += hi + carry
}

func (a *i128Acc) addI64(v int64) {
	a.addU128(uint64(v>>63), uint64(v))
}

func (a *i128Acc) addMulI64(x, y int64) {
	if x == 0 || y == 0 {
		return
	}
	neg := (x < 0) != (y < 0)
	ux := uint64(x)
	if x < 0 {
		ux = -ux
	}
	uy := uint64(y)
	if y < 0 {
		uy = -uy
	}
	hi, lo := bits.Mul64(ux, uy)
	if neg {
		var carry uint64
		lo, carry = bits.Add64(^lo, 1, 0)
		hi = ^hi + carry
	}
	a.addU128(hi, lo)
}

func (a *i128Acc) addMulI64U64(x int64, n uint64) {
	if x == 0 || n == 0 {
		return
	}
	neg := x < 0
	ux := uint64(x)
	if neg {
		ux = -ux
	}
	hi, lo := bits.Mul64(ux, n)
	if neg {
		var carry uint64
		lo, carry = bits.Add64(^lo, 1, 0)
		hi = ^hi + carry
	}
	a.addU128(hi, lo)
}

func (a *i128Acc) toI64() (sum int64, overflow bool) {
	if a.hi == 0 && a.lo <= math.MaxInt64 {
		return int64(a.lo), false
	}
	if a.hi == math.MaxUint64 && a.lo >= uint64(1)<<63 {
		return int64(a.lo), false
	}
	return 0, true
}

// FORDeltaBlock stores a tightly bit-packed frame-of-reference delta block.
// Logical row value i is Base + int64(code_i), where code_i is an unsigned
// BitWidth-bit integer packed little-endian LSB-first into Codes.
type FORDeltaBlock struct {
	Base      int64
	BitWidth  uint8 // 0..63 (0 means every row equals Base)
	HasBounds bool
	BlockMin  int64
	BlockMax  int64
	RowCount  uint32
	Codes     []uint64
}

// PackFORDeltaBlock packs vals into a FORDeltaBlock with minimal BitWidth and
// exact [BlockMin, BlockMax] bounds.
func PackFORDeltaBlock(vals []int64) FORDeltaBlock {
	if len(vals) == 0 {
		return FORDeltaBlock{HasBounds: true}
	}
	mn, mx := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	span := uint64(mx) - uint64(mn)
	var bw uint8
	if span != 0 {
		bw = uint8(bits.Len64(span))
	}
	if bw > 63 {
		// Values spanning more than 63 bits cannot be represented with signed int64 deltas.
		// Callers with full 64-bit spans should split the block.
		bw = 63
	}
	n := uint64(len(vals))
	var codes []uint64
	if bw > 0 {
		words := (n*uint64(bw) + 63) >> 6
		codes = make([]uint64, words)
		var bitPos uint64
		for _, v := range vals {
			d := uint64(v) - uint64(mn)
			wi := bitPos >> 6
			off := bitPos & 63
			codes[wi] |= d << off
			if off+uint64(bw) > 64 {
				codes[wi+1] |= d >> (64 - off)
			}
			bitPos += uint64(bw)
		}
	}
	return FORDeltaBlock{
		Base:      mn,
		BitWidth:  bw,
		HasBounds: true,
		BlockMin:  mn,
		BlockMax:  mx,
		RowCount:  uint32(len(vals)),
		Codes:     codes,
	}
}

// UnpackFORDeltaBlocks decodes blocks into dst[:0] (reference/testing helper).
func UnpackFORDeltaBlocks(blocks []FORDeltaBlock, dst []int64) ([]int64, error) {
	out := dst[:0]
	for bi := range blocks {
		b := &blocks[bi]
		if err := validateFORBlock(b); err != nil {
			return out, err
		}
		n := int(b.RowCount)
		if b.BitWidth == 0 {
			for range n {
				out = append(out, b.Base)
			}
			continue
		}
		bw := uint(b.BitWidth)
		mask := (uint64(1) << bw) - 1
		codes := b.Codes
		var bitPos uint64
		for range n {
			wi := bitPos >> 6
			off := uint(bitPos & 63)
			v := codes[wi] >> off
			if off+bw > 64 {
				v |= codes[wi+1] << (64 - off)
			}
			out = append(out, b.Base+int64(v&mask))
			bitPos += uint64(bw)
		}
	}
	return out, nil
}

func validateFORBlock(b *FORDeltaBlock) error {
	if b.BitWidth > 63 {
		return ErrInvalidFORBlock
	}
	if b.RowCount == 0 || b.BitWidth == 0 {
		return nil
	}
	hi, lo := bits.Mul64(uint64(b.RowCount), uint64(b.BitWidth))
	if hi != 0 || lo > math.MaxUint64-63 {
		return ErrInvalidFORBlock
	}
	needWords := (lo + 63) >> 6
	if uint64(len(b.Codes)) < needWords {
		return ErrInvalidFORBlock
	}
	return nil
}

// FORDeltaResult summarizes an EvalFORDeltaRangeSumInto execution.
type FORDeltaResult struct {
	Count         int64
	Sum           int64
	Overflow      bool
	SkippedBlocks int
	FastBlocks    int
}

// EvalFORDeltaRangeSumInto evaluates lo <= val <= hi directly over bit-packed
// FORDeltaBlocks without unpacking to []int64. Disjoint blocks are skipped in
// O(1), fully covered blocks use a branchless fast path, and partial blocks
// compare shifted codes directly in CPU registers. When emitSel is true,
// matching logical row indices are appended to selDst[:0]. Warm calls allocate
// 0 B/op, 0 allocs/op.
func EvalFORDeltaRangeSumInto(blocks []FORDeltaBlock, lo, hi int64, selDst []uint32, emitSel bool) (FORDeltaResult, []uint32, error) {
	sel := selDst
	if emitSel {
		sel = selDst[:0]
	}
	if len(blocks) == 0 || lo > hi {
		return FORDeltaResult{}, sel, nil
	}

	var totalCount int64
	var totalSum i128Acc
	var skipped, fast int
	var rowBase uint32

	for bi := range blocks {
		b := &blocks[bi]
		if err := validateFORBlock(b); err != nil {
			return FORDeltaResult{}, sel, err
		}
		n := b.RowCount
		if n == 0 {
			continue
		}

		// O(1) disjoint block skip via exact block bounds.
		if b.HasBounds && (b.BlockMax < lo || b.BlockMin > hi) {
			skipped++
			rowBase += n
			continue
		}

		if b.BitWidth == 0 {
			// Constant block: every row equals b.Base.
			if b.Base < lo || b.Base > hi {
				skipped++
				rowBase += n
				continue
			}
			fast++
			totalCount += int64(n)
			totalSum.addMulI64U64(b.Base, uint64(n))
			if emitSel {
				for i := uint32(0); i < n; i++ {
					sel = append(sel, rowBase+i)
				}
			}
			rowBase += n
			continue
		}

		bw := uint(b.BitWidth)
		maxCode := (uint64(1) << bw) - 1
		cLo, cHi, fullSkip, fullMatch := shiftFORBounds(b.Base, lo, hi, maxCode)
		if fullSkip {
			skipped++
			rowBase += n
			continue
		}
		if b.HasBounds && b.BlockMin >= lo && b.BlockMax <= hi {
			fullMatch = true
		}

		codes := b.Codes
		if fullMatch {
			fast++
			var codeSumLo, codeSumHi uint64
			var bitPos uint64
			for i := uint32(0); i < n; i++ {
				wi := bitPos >> 6
				off := uint(bitPos & 63)
				v := codes[wi] >> off
				if off+bw > 64 {
					v |= codes[wi+1] << (64 - off)
				}
				code := v & maxCode
				var carry uint64
				codeSumLo, carry = bits.Add64(codeSumLo, code, 0)
				codeSumHi += carry
				bitPos += uint64(bw)
				if emitSel {
					sel = append(sel, rowBase+i)
				}
			}
			totalCount += int64(n)
			totalSum.addMulI64U64(b.Base, uint64(n))
			totalSum.addU128(codeSumHi, codeSumLo)
			rowBase += n
			continue
		}

		// Partial block: compare shifted unsigned codes directly without adding Base.
		var matchCount uint64
		var codeSumLo, codeSumHi uint64
		var bitPos uint64
		for i := uint32(0); i < n; i++ {
			wi := bitPos >> 6
			off := uint(bitPos & 63)
			v := codes[wi] >> off
			if off+bw > 64 {
				v |= codes[wi+1] << (64 - off)
			}
			code := v & maxCode
			if code >= cLo && code <= cHi {
				matchCount++
				var carry uint64
				codeSumLo, carry = bits.Add64(codeSumLo, code, 0)
				codeSumHi += carry
				if emitSel {
					sel = append(sel, rowBase+i)
				}
			}
			bitPos += uint64(bw)
		}
		if matchCount > 0 {
			totalCount += int64(matchCount)
			totalSum.addMulI64U64(b.Base, matchCount)
			totalSum.addU128(codeSumHi, codeSumLo)
		}
		rowBase += n
	}

	sum, ovf := totalSum.toI64()
	return FORDeltaResult{
		Count:         totalCount,
		Sum:           sum,
		Overflow:      ovf,
		SkippedBlocks: skipped,
		FastBlocks:    fast,
	}, sel, nil
}

// RLEAggResult holds exact O(runs) aggregate results for a run-length encoded column.
type RLEAggResult struct {
	Count    int64
	Sum      int64
	Min      int64
	Max      int64
	HasValue bool
	Overflow bool
}

// EvalRLEAgg computes COUNT, SUM, MIN, and MAX directly in O(runs) time over
// RLEValRun tuples using exact 128-bit signed accumulation for overflow safety.
// Warm calls allocate 0 B/op, 0 allocs/op.
func EvalRLEAgg(runs []RLEValRun) RLEAggResult {
	var res RLEAggResult
	var acc i128Acc
	for i := range runs {
		r := runs[i]
		if r.Null || r.RunLen == 0 {
			continue
		}
		if !res.HasValue {
			res.HasValue = true
			res.Min = r.Val
			res.Max = r.Val
		} else {
			if r.Val < res.Min {
				res.Min = r.Val
			}
			if r.Val > res.Max {
				res.Max = r.Val
			}
		}
		res.Count += int64(r.RunLen)
		acc.addMulI64(r.Val, int64(r.RunLen))
	}
	if res.HasValue {
		res.Sum, res.Overflow = acc.toI64()
	}
	return res
}

// EvalRLEFilterSum computes COUNT and SUM for rows satisfying lo <= val <= hi
// directly in O(runs) time using exact 128-bit signed accumulation.
func EvalRLEFilterSum(runs []RLEValRun, lo, hi int64) (count int64, sum int64, overflow bool) {
	if len(runs) == 0 || lo > hi {
		return 0, 0, false
	}
	var acc i128Acc
	for i := range runs {
		r := runs[i]
		if r.Null || r.RunLen == 0 || r.Val < lo || r.Val > hi {
			continue
		}
		count += int64(r.RunLen)
		acc.addMulI64(r.Val, int64(r.RunLen))
	}
	if count == 0 {
		return 0, 0, false
	}
	sum, overflow = acc.toI64()
	return count, sum, overflow
}

// DictBitset is a reusable pointer-free bitset over dictionary code IDs.
type DictBitset struct {
	words []uint64
}

// Reset clears and sizes the bitset to track at least numCodes entries without
// allocating on warm reuse.
func (bs *DictBitset) Reset(numCodes int) {
	need := (numCodes + 63) >> 6
	if cap(bs.words) < need {
		bs.words = make([]uint64, need)
		return
	}
	bs.words = bs.words[:need]
	clear(bs.words)
}

func (bs *DictBitset) set(code uint32) {
	bs.words[code>>6] |= uint64(1) << (code & 63)
}

func (bs *DictBitset) has(code uint32) bool {
	wi := int(code >> 6)
	if wi >= len(bs.words) {
		return false
	}
	return (bs.words[wi] & (uint64(1) << (code & 63))) != 0
}

// DictColumn stores a flat pointer-free string dictionary and per-row uint32
// codes (plus optional LSB-first NULL bitmap).
type DictColumn struct {
	Offsets []uint32 // length = Card + 1
	Data    []byte
	Codes   []uint32
	Nulls   []uint64
}

// BuildDictColumn encodes rows into a flat pointer-free DictColumn.
func BuildDictColumn(rows [][]byte, nulls []uint64) *DictColumn {
	dc := &DictColumn{
		Offsets: []uint32{0},
		Codes:   make([]uint32, len(rows)),
		Nulls:   nulls,
	}
	var index bytemap.Table[uint32]
	for i, r := range rows {
		if isFORRowNull(nulls, i) {
			dc.Codes[i] = FDNullCode
			continue
		}
		code, ok := index.Get(r)
		if !ok {
			code = uint32(len(dc.Offsets) - 1)
			dc.Data = append(dc.Data, r...)
			dc.Offsets = append(dc.Offsets, uint32(len(dc.Data)))
			index.Put(r, code)
		}
		dc.Codes[i] = code
	}
	return dc
}

// Card returns the number of dictionary entries.
func (d *DictColumn) Card() int {
	if d == nil || len(d.Offsets) <= 1 {
		return 0
	}
	return len(d.Offsets) - 1
}

// Entry returns the zero-alloc byte view of dictionary entry code.
func (d *DictColumn) Entry(code uint32) []byte {
	return d.Data[d.Offsets[code]:d.Offsets[code+1]]
}

// EvalDictEqFilter evaluates col = target by matching dictionary entries once
// and scanning only uint32 codes (zero string bytes touched per row). Supports
// duplicate dictionary entries and warm 0 B/0 reuse of bs and selDst.
func EvalDictEqFilter(dict *DictColumn, target []byte, bs *DictBitset, selDst []uint32) []uint32 {
	out := selDst[:0]
	card := dict.Card()
	if card == 0 || len(dict.Codes) == 0 {
		return out
	}
	if bs == nil {
		var tmp DictBitset
		bs = &tmp
	}
	var firstCode uint32
	hits := 0
	for c := 0; c < card; c++ {
		if bytes.Equal(dict.Entry(uint32(c)), target) {
			if hits == 0 {
				firstCode = uint32(c)
			} else {
				if hits == 1 {
					bs.Reset(card)
					bs.set(firstCode)
				}
				bs.set(uint32(c))
			}
			hits++
		}
	}
	if hits == 0 {
		return out
	}
	return scanDictCodes(dict.Codes, dict.Nulls, firstCode, hits, bs, out)
}

// EvalDictInFilter evaluates col IN (targets...) using a dictionary-code bitset.
func EvalDictInFilter(dict *DictColumn, targets [][]byte, bs *DictBitset, selDst []uint32) []uint32 {
	out := selDst[:0]
	card := dict.Card()
	if card == 0 || len(dict.Codes) == 0 || len(targets) == 0 {
		return out
	}
	if bs == nil {
		var tmp DictBitset
		bs = &tmp
	}
	bs.Reset(card)
	var firstCode uint32
	hits := 0
	for c := 0; c < card; c++ {
		e := dict.Entry(uint32(c))
		for _, t := range targets {
			if bytes.Equal(e, t) {
				if hits == 0 {
					firstCode = uint32(c)
				}
				bs.set(uint32(c))
				hits++
				break
			}
		}
	}
	if hits == 0 {
		return out
	}
	return scanDictCodes(dict.Codes, dict.Nulls, firstCode, hits, bs, out)
}

// EvalDictPrefixFilter evaluates col LIKE 'prefix%' by matching dictionary
// entries once and scanning only uint32 codes (zero string bytes touched per row).
func EvalDictPrefixFilter(dict *DictColumn, prefix []byte, bs *DictBitset, selDst []uint32) []uint32 {
	out := selDst[:0]
	card := dict.Card()
	if card == 0 || len(dict.Codes) == 0 {
		return out
	}
	if bs == nil {
		var tmp DictBitset
		bs = &tmp
	}
	var firstCode uint32
	hits := 0
	for c := 0; c < card; c++ {
		if bytes.HasPrefix(dict.Entry(uint32(c)), prefix) {
			if hits == 0 {
				firstCode = uint32(c)
			} else {
				if hits == 1 {
					bs.Reset(card)
					bs.set(firstCode)
				}
				bs.set(uint32(c))
			}
			hits++
		}
	}
	if hits == 0 {
		return out
	}
	if hits == card && len(dict.Nulls) == 0 {
		for i := range dict.Codes {
			out = append(out, uint32(i))
		}
		return out
	}
	return scanDictCodes(dict.Codes, dict.Nulls, firstCode, hits, bs, out)
}

func scanDictCodes(codes []uint32, nulls []uint64, firstCode uint32, hits int, bs *DictBitset, out []uint32) []uint32 {
	hasNulls := len(nulls) > 0
	if hits == 1 {
		if !hasNulls {
			i := 0
			for ; i+3 < len(codes); i += 4 {
				if codes[i] == firstCode {
					out = append(out, uint32(i))
				}
				if codes[i+1] == firstCode {
					out = append(out, uint32(i+1))
				}
				if codes[i+2] == firstCode {
					out = append(out, uint32(i+2))
				}
				if codes[i+3] == firstCode {
					out = append(out, uint32(i+3))
				}
			}
			for ; i < len(codes); i++ {
				if codes[i] == firstCode {
					out = append(out, uint32(i))
				}
			}
			return out
		}
		for i, c := range codes {
			if c == firstCode && !isFORRowNull(nulls, i) {
				out = append(out, uint32(i))
			}
		}
		return out
	}
	if !hasNulls {
		if len(bs.words) == 1 {
			m0 := bs.words[0]
			i := 0
			for ; i+3 < len(codes); i += 4 {
				if c := codes[i]; c < 64 && (m0&(uint64(1)<<c)) != 0 {
					out = append(out, uint32(i))
				}
				if c := codes[i+1]; c < 64 && (m0&(uint64(1)<<c)) != 0 {
					out = append(out, uint32(i+1))
				}
				if c := codes[i+2]; c < 64 && (m0&(uint64(1)<<c)) != 0 {
					out = append(out, uint32(i+2))
				}
				if c := codes[i+3]; c < 64 && (m0&(uint64(1)<<c)) != 0 {
					out = append(out, uint32(i+3))
				}
			}
			for ; i < len(codes); i++ {
				if c := codes[i]; c < 64 && (m0&(uint64(1)<<c)) != 0 {
					out = append(out, uint32(i))
				}
			}
			return out
		}
		for i, c := range codes {
			if bs.has(c) {
				out = append(out, uint32(i))
			}
		}
		return out
	}
	for i, c := range codes {
		if c != FDNullCode && !isFORRowNull(nulls, i) && bs.has(c) {
			out = append(out, uint32(i))
		}
	}
	return out
}

// DictGroupScratch holds reusable flat generation-stamped accumulators for
// EvalDictGroupSumInto so warm GROUP BY calls allocate 0 B/op, 0 allocs/op.
type DictGroupScratch struct {
	sums   []int64
	mins   []int64
	maxs   []int64
	cnts   []int64
	seen   []uint32
	active []uint32
	out    []GroupAgg
	gen    uint32
}

func (sc *DictGroupScratch) ensure(need int) {
	if need <= cap(sc.sums) {
		sc.sums = sc.sums[:need]
		sc.mins = sc.mins[:need]
		sc.maxs = sc.maxs[:need]
		sc.cnts = sc.cnts[:need]
		sc.seen = sc.seen[:need]
		return
	}
	grow := max(need, cap(sc.sums)*2, 64)
	sums := make([]int64, grow)
	mins := make([]int64, grow)
	maxs := make([]int64, grow)
	cnts := make([]int64, grow)
	seen := make([]uint32, grow)
	copy(sums, sc.sums)
	copy(mins, sc.mins)
	copy(maxs, sc.maxs)
	copy(cnts, sc.cnts)
	copy(seen, sc.seen)
	sc.sums = sums
	sc.mins = mins
	sc.maxs = maxs
	sc.cnts = cnts
	sc.seen = seen
}

func (sc *DictGroupScratch) nextGen() uint32 {
	sc.gen++
	if sc.gen == 0 {
		clear(sc.seen)
		sc.gen = 1
	}
	return sc.gen
}

// EvalDictGroupSumInto computes grouped COUNT, SUM, MIN, and MAX directly over
// uint32 dictionary codes without touching dictionary strings or allocating a
// hash map. Groups are returned keyed by their uint32 dictionary code.
func EvalDictGroupSumInto(codes []uint32, vals []int64, nulls []uint64, card int, sc *DictGroupScratch) []GroupAgg {
	if sc == nil {
		var tmp DictGroupScratch
		return EvalDictGroupSumInto(codes, vals, nulls, card, &tmp)
	}
	sc.out = sc.out[:0]
	n := len(codes)
	if len(vals) < n {
		n = len(vals)
	}
	if n == 0 || card <= 0 {
		return sc.out
	}
	if card > len(sc.seen) {
		sc.ensure(card)
	}
	gen := sc.nextGen()
	sc.active = sc.active[:0]
	sums, mins, maxs, cnts, seen := sc.sums, sc.mins, sc.maxs, sc.cnts, sc.seen

	hasNulls := len(nulls) > 0
	for i := 0; i < n; i++ {
		if hasNulls && isFORRowNull(nulls, i) {
			continue
		}
		c := codes[i]
		if int(c) >= card {
			continue
		}
		g := int(c)
		v := vals[i]
		if seen[g] != gen {
			seen[g] = gen
			cnts[g] = 1
			sums[g] = v
			mins[g] = v
			maxs[g] = v
			sc.active = append(sc.active, c)
		} else {
			cnts[g]++
			sums[g] += v
			if v < mins[g] {
				mins[g] = v
			}
			if v > maxs[g] {
				maxs[g] = v
			}
		}
	}

	for _, c := range sc.active {
		g := int(c)
		sc.out = append(sc.out, GroupAgg{
			Key:   int64(c),
			Count: cnts[g],
			Sum:   sums[g],
			Min:   mins[g],
			Max:   maxs[g],
		})
	}
	return sc.out
}

// FDMapping encodes a functional dependency col_b = Map[col_a] with optional
// sorted sparse residual overrides for soft dependencies.
type FDMapping struct {
	ParentCodes   []uint32 // col_a code per row
	Map           []uint32 // col_a code -> predicted col_b code (or FDNullCode)
	ResidualRows  []uint32 // strictly ascending row indices overriding Map[col_a]
	ResidualCodes []uint32 // actual col_b code (or FDNullCode) at ResidualRows[k]
	CardB         uint32
}

// FDFilterScratch holds reusable bitsets for zero-alloc EvalFDFilterInto calls.
type FDFilterScratch struct {
	TargetBS DictBitset
	ParentBS DictBitset
}

// EvalFDFilterInto evaluates col_b IN (targetCodes...) directly through col_a's
// dictionary codes and FDMapping plus sparse residual overrides, never decoding
// col_b. Warm calls allocate 0 B/op, 0 allocs/op.
func EvalFDFilterInto(fd *FDMapping, targetCodes []uint32, sc *FDFilterScratch, selDst []uint32) ([]uint32, error) {
	out := selDst[:0]
	if fd == nil || len(fd.ParentCodes) == 0 || len(targetCodes) == 0 {
		return out, nil
	}
	if len(fd.ResidualRows) != len(fd.ResidualCodes) {
		return out, ErrInvalidFDMapping
	}
	for i := 1; i < len(fd.ResidualRows); i++ {
		if fd.ResidualRows[i] <= fd.ResidualRows[i-1] {
			return out, ErrInvalidFDMapping
		}
	}
	if sc == nil {
		var tmp FDFilterScratch
		return EvalFDFilterInto(fd, targetCodes, &tmp, selDst)
	}

	sc.TargetBS.Reset(int(fd.CardB))
	hasTarget := false
	for _, tc := range targetCodes {
		if tc < fd.CardB {
			sc.TargetBS.set(tc)
			hasTarget = true
		}
	}
	if !hasTarget {
		return out, nil
	}

	sc.ParentBS.Reset(len(fd.Map))
	parentHits := 0
	var firstParent uint32
	for a, b := range fd.Map {
		if b != FDNullCode && sc.TargetBS.has(b) {
			if parentHits == 0 {
				firstParent = uint32(a)
			}
			sc.ParentBS.set(uint32(a))
			parentHits++
		}
	}

	pCodes := fd.ParentCodes
	resRows := fd.ResidualRows
	resCodes := fd.ResidualCodes
	if len(resRows) == 0 {
		if parentHits == 0 {
			return out, nil
		}
		if parentHits == 1 {
			for i, a := range pCodes {
				if a == firstParent {
					out = append(out, uint32(i))
				}
			}
			return out, nil
		}
		for i, a := range pCodes {
			if sc.ParentBS.has(a) {
				out = append(out, uint32(i))
			}
		}
		return out, nil
	}

	// Sparse residuals: scan contiguous [pos, nextRes) segments without per-row residual branching.
	pos := 0
	if parentHits == 1 {
		for rIdx, rRow := range resRows {
			end := int(rRow)
			if end > len(pCodes) {
				end = len(pCodes)
			}
			for i := pos; i < end; i++ {
				if pCodes[i] == firstParent {
					out = append(out, uint32(i))
				}
			}
			if end < len(pCodes) {
				rc := resCodes[rIdx]
				if rc != FDNullCode && sc.TargetBS.has(rc) {
					out = append(out, rRow)
				}
				pos = end + 1
			} else {
				pos = end
			}
		}
		for i := pos; i < len(pCodes); i++ {
			if pCodes[i] == firstParent {
				out = append(out, uint32(i))
			}
		}
		return out, nil
	}
	if parentHits > 0 && len(sc.ParentBS.words) == 1 {
		pMask := sc.ParentBS.words[0]
		for rIdx, rRow := range resRows {
			end := int(rRow)
			if end > len(pCodes) {
				end = len(pCodes)
			}
			for i := pos; i < end; i++ {
				if a := pCodes[i]; a < 64 && (pMask&(uint64(1)<<a)) != 0 {
					out = append(out, uint32(i))
				}
			}
			if end < len(pCodes) {
				rc := resCodes[rIdx]
				if rc != FDNullCode && sc.TargetBS.has(rc) {
					out = append(out, rRow)
				}
				pos = end + 1
			} else {
				pos = end
			}
		}
		for i := pos; i < len(pCodes); i++ {
			if a := pCodes[i]; a < 64 && (pMask&(uint64(1)<<a)) != 0 {
				out = append(out, uint32(i))
			}
		}
		return out, nil
	}
	for rIdx, rRow := range resRows {
		end := int(rRow)
		if end > len(pCodes) {
			end = len(pCodes)
		}
		if parentHits > 0 {
			for i := pos; i < end; i++ {
				if sc.ParentBS.has(pCodes[i]) {
					out = append(out, uint32(i))
				}
			}
		}
		if end < len(pCodes) {
			rc := resCodes[rIdx]
			if rc != FDNullCode && sc.TargetBS.has(rc) {
				out = append(out, rRow)
			}
			pos = end + 1
		} else {
			pos = end
		}
	}
	if parentHits > 0 {
		for i := pos; i < len(pCodes); i++ {
			if sc.ParentBS.has(pCodes[i]) {
				out = append(out, uint32(i))
			}
		}
	}
	return out, nil
}

package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// PartialAggOp identifies an algebraic/decomposable aggregate executed in two
// stages: shard-local partial aggregation followed by coordinator final merge.
type PartialAggOp uint8

const (
	PartialAggCount PartialAggOp = iota + 1 // COUNT(*) or COUNT(col) -> SUM of partial counts
	PartialAggSum                           // SUM(col) -> SUM of partial sums
	PartialAggMin                           // MIN(col) -> MIN of partial mins
	PartialAggMax                           // MAX(col) -> MAX of partial maxes
	PartialAggAvg                           // AVG(col) -> partial (sum, count) pair, finalized as sum/count
)

// PartialAggField describes one requested aggregate output column.
// For PartialAggCount with InputCol < 0, every row is counted (COUNT(*)).
type PartialAggField struct {
	Op       PartialAggOp
	InputCol int
	Float8   bool
}

// PartialAggSpec defines a two-stage distributed GROUP BY / aggregate program.
// The partial wire schema transported in XCB2/CSB2 blocks is:
//   - [0 .. len(GroupKeyCols)): group key columns
//   - for each agg: 1 column for COUNT/SUM/MIN/MAX, 2 columns (sum, count) for AVG
type PartialAggSpec struct {
	GroupKeyCols []int
	Aggs         []PartialAggField
}

// PartialWidth returns the column count of each shard's partial aggregate block.
func (s PartialAggSpec) PartialWidth() int {
	w := len(s.GroupKeyCols)
	for _, a := range s.Aggs {
		if a.Op == PartialAggAvg {
			w += 2
		} else {
			w++
		}
	}
	return w
}

// FinalWidth returns the column count of the coordinator's finalized result.
func (s PartialAggSpec) FinalWidth() int {
	return len(s.GroupKeyCols) + len(s.Aggs)
}

func (s PartialAggSpec) Validate() error {
	if len(s.Aggs) == 0 && len(s.GroupKeyCols) == 0 {
		return fmt.Errorf("%w: empty partial aggregate spec", ErrMergeAggregate)
	}
	for _, c := range s.GroupKeyCols {
		if c < 0 {
			return fmt.Errorf("%w: negative group key column %d", ErrMergeColumn, c)
		}
	}
	for _, a := range s.Aggs {
		switch a.Op {
		case PartialAggCount:
			// InputCol < 0 means COUNT(*).
		case PartialAggSum, PartialAggMin, PartialAggMax, PartialAggAvg:
			if a.InputCol < 0 {
				return fmt.Errorf("%w: negative aggregate input column %d", ErrMergeColumn, a.InputCol)
			}
		default:
			return fmt.Errorf("%w: unsupported partial aggregate op %d", ErrMergeAggregate, a.Op)
		}
	}
	return nil
}

// aggSlotFlags mark per-group accumulator states inside flat noscan uint8 arrays.
const (
	aggFlagHasValue uint8 = 1 << 0
	aggFlagFloat    uint8 = 1 << 1
	aggFlagBig      uint8 = 1 << 2
	aggFlagCell     uint8 = 1 << 3
)

// aggGroupSlot is a compact, 100% pointer-free (noscan) open-addressed bucket.
type aggGroupSlot struct {
	hash  uint64
	group int32
	fp    uint8
	used  uint8
	_     [2]byte
}

// aggKeySpan locates one canonicalized composite key inside a flat noscan arena.
type aggKeySpan struct {
	off uint32
	len uint32
}

// aggCellArena stores owned copies of variable-length query.Cell payloads
// (strings, decimals, JSON) across multiple XCB2 block decodes without
// invalidating earlier slices on growth, reusing chunks for 0 B/0 warm.
type aggCellArena struct {
	chunks [][]byte
	idx    int
	pos    int
}

func (a *aggCellArena) reset() {
	a.idx = 0
	a.pos = 0
}

func (a *aggCellArena) own(c query.Cell) query.Cell {
	need := int(query.OwnedCellBytes(c))
	if need == 0 {
		return c
	}
	if a.idx >= len(a.chunks) || len(a.chunks[a.idx])-a.pos < need {
		if a.idx+1 < len(a.chunks) && len(a.chunks[a.idx+1]) >= need {
			a.idx++
			a.pos = 0
		} else {
			size := max(4096, need)
			if len(a.chunks) > 0 {
				size = max(size, len(a.chunks[len(a.chunks)-1])*2)
				if size > 1<<20 {
					size = max(1<<20, need)
				}
			}
			a.chunks = append(a.chunks, make([]byte, size))
			a.idx = len(a.chunks) - 1
			a.pos = 0
		}
	}
	buf := a.chunks[a.idx]
	out, rest := query.OwnCellInto(buf[a.pos:a.pos], c)
	a.pos += len(rest)
	return out
}

// PartialAggTable is a flat, pointer-free (noscan) open-addressed hash table
// and SoA accumulator store shared by both Stage 1 (shard partial aggregation)
// and Stage 2 (coordinator partial->final combining).
//
// All fast-path arrays (buckets, single-int64 keys, multi-key arena, int64/
// float64/count/flags accumulators) contain zero Go pointers, so GC never scans
// them. Warm calls reuse backing arrays with 0 B/op, 0 allocs/op.
type PartialAggTable struct {
	spec         PartialAggSpec
	partialWidth int
	numGroups    int
	maxLoad      int
	isPartial    bool // true when folding partial blocks, false when folding raw rows

	// Flat noscan hash table (power-of-two capacity).
	buckets []aggGroupSlot

	// Single int64/nullable-int64 group key fast path (100% noscan).
	singleKey    bool
	singleKeyCol int
	keyI64       []int64
	keyNull      []uint8

	// Multi-column / general key storage (100% noscan byte arena).
	keyArena   []byte
	keySpans   []aggKeySpan
	keyScratch []byte
	keyCells   [][]query.Cell // populated lazily only for non-int64 keys

	// Flat SoA accumulator columns (100% noscan): stride = len(spec.Aggs) * numGroups.
	aggInt   []int64   // COUNT, SUM, MIN, MAX, AVG.sum (int64)
	aggCnt   []int64   // AVG.count (exact int64)
	aggF64   []float64 // Float8 SUM/AVG/MIN/MAX or promoted float64
	aggFlags []uint8   // aggFlag* bitmask

	// Rare overflow / non-numeric accumulator side storage (untouched on fast path).
	bigVals  map[int]*big.Int
	cellVals map[int]query.Cell
	hasBig   bool
	hasCell  bool

	// Reusable per-column output buffers & float formatting arena.
	outCols    [][]query.Cell
	floatArena []byte
	ownArena   aggCellArena

	// Precomputed partial column offsets (1 per agg).
	partialOff []int
	// Reusable input column view slice.
	inCols [][]query.Cell

	// Reusable VZT1 zero-transcode streaming scratch (0 B/op, 0 allocs/op warm, 0 unsafe).
	vzt1Buf    []byte
	vzt1Cols   []VZT1ColumnInput
	vzt1View   VZT1FrameView
	vzt1Writer VZT1StreamWriter
	vzt1Reader VZT1StreamReader
}

// VZT1PushdownOpts supplies optional pushdown bitmasks embedded into a VZT1 frame.
type VZT1PushdownOpts struct {
	SelMask     []byte
	Bloom       []byte
	BloomK      uint8
	BloomBlocks uint16
	BWV1        []byte
	Final       bool
}

// PartialAggScratch is a reusable Stage-1 shard-local partial aggregator.
type PartialAggScratch = PartialAggTable

// PartialAggCombiner is a reusable Stage-2 coordinator partial->final combiner.
type PartialAggCombiner = PartialAggTable

// Reset prepares the table for a fresh aggregation cycle while retaining all
// backing allocations for zero-alloc warm reuse.
func (t *PartialAggTable) Reset(spec PartialAggSpec, isPartial bool) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	t.spec = spec
	t.partialWidth = spec.PartialWidth()
	t.numGroups = 0
	t.isPartial = isPartial
	t.hasBig = false
	t.hasCell = false
	if t.bigVals != nil {
		clear(t.bigVals)
	}
	if t.cellVals != nil {
		clear(t.cellVals)
	}
	clear(t.buckets)
	t.keyI64 = t.keyI64[:0]
	t.keyNull = t.keyNull[:0]
	t.keyArena = t.keyArena[:0]
	t.keySpans = t.keySpans[:0]
	t.keyScratch = t.keyScratch[:0]
	for i := range t.keyCells {
		t.keyCells[i] = t.keyCells[i][:0]
	}
	t.aggInt = t.aggInt[:0]
	t.aggCnt = t.aggCnt[:0]
	t.aggF64 = t.aggF64[:0]
	t.aggFlags = t.aggFlags[:0]
	t.floatArena = t.floatArena[:0]
	t.ownArena.reset()

	t.singleKey = len(spec.GroupKeyCols) == 1
	if t.singleKey {
		if isPartial {
			t.singleKeyCol = 0
		} else {
			t.singleKeyCol = spec.GroupKeyCols[0]
		}
	}

	nAgg := len(spec.Aggs)
	t.partialOff = slices.Grow(t.partialOff[:0], nAgg)[:nAgg]
	off := len(spec.GroupKeyCols)
	for i, a := range spec.Aggs {
		t.partialOff[i] = off
		if a.Op == PartialAggAvg {
			off += 2
		} else {
			off++
		}
	}

	if cap(t.buckets) == 0 && len(spec.GroupKeyCols) > 0 {
		t.growBuckets(64)
	}
	return nil
}

// Reserve pre-sizes internal noscan slices for expectedGroups distinct groups.
func (t *PartialAggTable) Reserve(expectedGroups int) {
	if expectedGroups <= 0 {
		return
	}
	if len(t.spec.GroupKeyCols) > 0 {
		need := 16
		for need*7/10 < expectedGroups {
			need <<= 1
		}
		if len(t.buckets) < need {
			t.growBuckets(need)
		}
	}
	if t.singleKey {
		if cap(t.keyI64) < expectedGroups {
			t.keyI64 = make([]int64, 0, expectedGroups)
		}
		if cap(t.keyNull) < expectedGroups {
			t.keyNull = make([]uint8, 0, expectedGroups)
		}
	}
	nAgg := len(t.spec.Aggs)
	if nAgg > 0 {
		needCells := expectedGroups * nAgg
		if cap(t.aggInt) < needCells {
			t.aggInt = make([]int64, 0, needCells)
		}
		if cap(t.aggCnt) < needCells {
			t.aggCnt = make([]int64, 0, needCells)
		}
		if cap(t.aggF64) < needCells {
			t.aggF64 = make([]float64, 0, needCells)
		}
		if cap(t.aggFlags) < needCells {
			t.aggFlags = make([]uint8, 0, needCells)
		}
	}
}

func (t *PartialAggTable) growBuckets(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	// Power-of-two rounding.
	p := 1 << bits.Len(uint(newCap-1))
	newBuckets := make([]aggGroupSlot, p)
	mask := uint64(p - 1)
	for i := range t.buckets {
		s := t.buckets[i]
		if s.used == 0 {
			continue
		}
		pos := s.hash & mask
		for newBuckets[pos].used != 0 {
			pos = (pos + 1) & mask
		}
		newBuckets[pos] = s
	}
	t.buckets = newBuckets
	t.maxLoad = p * 7 / 10
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func hashInt64Key(v int64, isNull uint8) uint64 {
	if isNull != 0 {
		return 0x517cc1b727220a95
	}
	return splitmix64(uint64(v))
}

func hashBytesFNV1a(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return splitmix64(h)
}

func (t *PartialAggTable) allocGroup() int {
	g := t.numGroups
	t.numGroups = g + 1
	nAgg := len(t.spec.Aggs)
	if nAgg > 0 {
		oldLen := len(t.aggInt)
		newLen := oldLen + nAgg
		t.aggInt = slices.Grow(t.aggInt, nAgg)[:newLen]
		t.aggCnt = slices.Grow(t.aggCnt, nAgg)[:newLen]
		t.aggF64 = slices.Grow(t.aggF64, nAgg)[:newLen]
		t.aggFlags = slices.Grow(t.aggFlags, nAgg)[:newLen]
		clear(t.aggInt[oldLen:newLen])
		clear(t.aggCnt[oldLen:newLen])
		clear(t.aggF64[oldLen:newLen])
		clear(t.aggFlags[oldLen:newLen])
	}
	return g
}

func (t *PartialAggTable) findOrInsertSingleInt64(val int64, isNull uint8) int {
	if len(t.buckets) == 0 || t.numGroups >= t.maxLoad {
		next := len(t.buckets) * 2
		if next < 64 {
			next = 64
		}
		t.growBuckets(next)
	}
	h := hashInt64Key(val, isNull)
	fp := uint8(h>>56) | 1
	mask := uint64(len(t.buckets) - 1)
	pos := h & mask
	for {
		s := t.buckets[pos]
		if s.used == 0 {
			g := t.allocGroup()
			t.keyI64 = append(t.keyI64, val)
			t.keyNull = append(t.keyNull, isNull)
			t.buckets[pos] = aggGroupSlot{hash: h, group: int32(g), fp: fp, used: 1}
			return g
		}
		if s.fp == fp && s.hash == h {
			g := int(s.group)
			if t.keyNull[g] == isNull && (isNull != 0 || t.keyI64[g] == val) {
				return g
			}
		}
		pos = (pos + 1) & mask
	}
}

func encodeCanonicalKeyCell(dst []byte, c *query.Cell) []byte {
	switch c.Kind() {
	case query.TypeNull:
		return append(dst, 0)
	case query.TypeBool:
		b, _ := c.Bool()
		if b {
			return append(dst, 1, 1)
		}
		return append(dst, 1, 0)
	case query.TypeNumber:
		if v, ok := c.Int64(); ok {
			dst = append(dst, 2)
			return binary.LittleEndian.AppendUint64(dst, uint64(v))
		}
		if f, ok := c.Float64(); ok {
			// Canonicalize -0.0 to +0.0 and integer-valued floats to int64 tag
			// so 1 and 1.0 share the same GROUP BY bucket.
			if f == 0 {
				f = 0
			}
			if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f &&
				f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
				dst = append(dst, 2)
				return binary.LittleEndian.AppendUint64(dst, uint64(int64(f)))
			}
			dst = append(dst, 3)
			return binary.LittleEndian.AppendUint64(dst, math.Float64bits(f))
		}
		raw := c.Payload()
		dst = append(dst, 4)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(raw)))
		return append(dst, raw...)
	case query.TypeString:
		txt, _ := c.TextBytes()
		dst = append(dst, 5)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(txt)))
		return append(dst, txt...)
	default:
		raw := c.Payload()
		dst = append(dst, 6)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(raw)))
		return append(dst, raw...)
	}
}

func (t *PartialAggTable) ensureKeyCells() {
	nKeys := len(t.spec.GroupKeyCols)
	if len(t.keyCells) < nKeys {
		next := make([][]query.Cell, nKeys)
		copy(next, t.keyCells)
		t.keyCells = next
	}
}

func (t *PartialAggTable) promoteSingleKeyToGeneral() {
	t.ensureKeyCells()
	nGroups := t.numGroups
	// Rebuild keyArena/keySpans and keyCells from existing int64/null keys.
	t.keyArena = t.keyArena[:0]
	t.keySpans = slices.Grow(t.keySpans[:0], nGroups)[:nGroups]
	kc := slices.Grow(t.keyCells[0][:0], nGroups)[:nGroups]
	var tmp [16]byte
	for g := range nGroups {
		var cell query.Cell
		if t.keyNull[g] != 0 {
			cell = query.NullCell()
		} else {
			cell = query.Int64Cell(t.keyI64[g])
		}
		kc[g] = cell
		enc := encodeCanonicalKeyCell(tmp[:0], &cell)
		off := uint32(len(t.keyArena))
		t.keyArena = append(t.keyArena, enc...)
		t.keySpans[g] = aggKeySpan{off: off, len: uint32(len(enc))}
	}
	t.keyCells[0] = kc
	// Rehash buckets with FNV1a hashes matching findOrInsertGeneral.
	clear(t.buckets)
	mask := uint64(len(t.buckets) - 1)
	for g := range nGroups {
		sp := t.keySpans[g]
		h := hashBytesFNV1a(t.keyArena[sp.off : sp.off+sp.len])
		fp := uint8(h>>56) | 1
		pos := h & mask
		for t.buckets[pos].used != 0 {
			pos = (pos + 1) & mask
		}
		t.buckets[pos] = aggGroupSlot{hash: h, group: int32(g), fp: fp, used: 1}
	}
	t.singleKey = false
}

func (t *PartialAggTable) findOrInsertGeneral(cols [][]query.Cell, keyColIdxs []int, row int) int {
	if len(t.buckets) == 0 || t.numGroups >= t.maxLoad {
		next := len(t.buckets) * 2
		if next < 64 {
			next = 64
		}
		t.growBuckets(next)
	}
	buf := t.keyScratch[:0]
	for _, ci := range keyColIdxs {
		buf = encodeCanonicalKeyCell(buf, &cols[ci][row])
	}
	t.keyScratch = buf

	h := hashBytesFNV1a(buf)
	fp := uint8(h>>56) | 1
	mask := uint64(len(t.buckets) - 1)
	pos := h & mask
	for {
		s := t.buckets[pos]
		if s.used == 0 {
			g := t.allocGroup()
			off := uint32(len(t.keyArena))
			t.keyArena = append(t.keyArena, buf...)
			t.keySpans = append(t.keySpans, aggKeySpan{off: off, len: uint32(len(buf))})
			t.ensureKeyCells()
			for k, ci := range keyColIdxs {
				t.keyCells[k] = append(t.keyCells[k], t.ownArena.own(cols[ci][row]))
			}
			t.buckets[pos] = aggGroupSlot{hash: h, group: int32(g), fp: fp, used: 1}
			return g
		}
		if s.fp == fp && s.hash == h {
			g := int(s.group)
			sp := t.keySpans[g]
			if bytes.Equal(t.keyArena[sp.off:sp.off+sp.len], buf) {
				return g
			}
		}
		pos = (pos + 1) & mask
	}
}

func (t *PartialAggTable) addBig(idx int, v *big.Int) {
	if t.bigVals == nil {
		t.bigVals = make(map[int]*big.Int)
	}
	if cur, ok := t.bigVals[idx]; ok {
		cur.Add(cur, v)
	} else {
		t.bigVals[idx] = new(big.Int).Set(v)
	}
	t.hasBig = true
}

func (t *PartialAggTable) setCell(idx int, c query.Cell) {
	if t.cellVals == nil {
		t.cellVals = make(map[int]query.Cell)
	}
	t.cellVals[idx] = t.ownArena.own(c)
	t.hasCell = true
}

func (t *PartialAggTable) addInt64Checked(idx int, delta int64) {
	fl := t.aggFlags[idx]
	if fl&aggFlagBig != 0 {
		t.addBig(idx, big.NewInt(delta))
		return
	}
	if fl&aggFlagFloat != 0 {
		t.aggF64[idx] += float64(delta)
		return
	}
	cur := t.aggInt[idx]
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		sum := new(big.Int).SetInt64(cur)
		sum.Add(sum, big.NewInt(delta))
		t.addBig(idx, sum)
		t.aggFlags[idx] = (fl | aggFlagHasValue | aggFlagBig)
		return
	}
	t.aggInt[idx] = cur + delta
	t.aggFlags[idx] = fl | aggFlagHasValue
}

func (t *PartialAggTable) foldCellSum(idx int, c *query.Cell, isFloat8 bool) error {
	if c.IsNull() {
		return nil
	}
	fl := t.aggFlags[idx]
	if isFloat8 {
		f, ok := cellAsFloat64(c)
		if !ok {
			return fmt.Errorf("%w: non-numeric float8 SUM cell", ErrMergeAggregate)
		}
		if fl&aggFlagHasValue == 0 {
			t.aggF64[idx] = f
		} else {
			t.aggF64[idx] += f
		}
		t.aggFlags[idx] = fl | aggFlagHasValue | aggFlagFloat
		return nil
	}
	if v, ok := c.Int64(); ok {
		t.addInt64Checked(idx, v)
		return nil
	}
	if raw := c.Payload(); len(raw) != 0 {
		trimmed := bytes.TrimSpace(raw)
		if isExactIntBytes(trimmed) {
			var bi big.Int
			if _, ok := bi.SetString(byteview.String(trimmed), 10); ok {
				if fl&aggFlagBig == 0 && fl&aggFlagHasValue != 0 && fl&aggFlagFloat == 0 {
					bi.Add(&bi, big.NewInt(t.aggInt[idx]))
				} else if fl&aggFlagFloat != 0 {
					t.aggF64[idx] += float64FromBigInt(&bi)
					t.aggFlags[idx] = fl | aggFlagHasValue
					return nil
				}
				t.addBig(idx, &bi)
				t.aggFlags[idx] = fl | aggFlagHasValue | aggFlagBig
				return nil
			}
		}
	}
	if f, ok := cellAsFloat64(c); ok {
		if fl&aggFlagFloat == 0 {
			if fl&aggFlagBig != 0 {
				t.aggF64[idx], _ = new(big.Float).SetInt(t.bigVals[idx]).Float64()
				delete(t.bigVals, idx)
				fl &^= aggFlagBig
			} else if fl&aggFlagHasValue != 0 {
				t.aggF64[idx] = float64(t.aggInt[idx])
			} else {
				t.aggF64[idx] = 0
			}
			fl |= aggFlagFloat
		}
		t.aggF64[idx] += f
		t.aggFlags[idx] = fl | aggFlagHasValue
		return nil
	}
	raw := c.Payload()
	if len(raw) == 0 {
		return fmt.Errorf("%w: invalid SUM cell", ErrMergeAggregate)
	}
	var bi big.Int
	if _, ok := bi.SetString(byteview.String(bytes.TrimSpace(raw)), 10); ok {
		if fl&aggFlagBig == 0 && fl&aggFlagHasValue != 0 && fl&aggFlagFloat == 0 {
			bi.Add(&bi, big.NewInt(t.aggInt[idx]))
		}
		t.addBig(idx, &bi)
		t.aggFlags[idx] = fl | aggFlagHasValue | aggFlagBig
		return nil
	}
	return fmt.Errorf("%w: non-numeric SUM cell", ErrMergeAggregate)
}

func (t *PartialAggTable) foldCellExtreme(idx int, c *query.Cell, isMax bool) {
	if c.IsNull() {
		return
	}
	fl := t.aggFlags[idx]
	if v, ok := c.Int64(); ok {
		if fl&aggFlagHasValue == 0 {
			t.aggInt[idx] = v
			t.aggFlags[idx] = aggFlagHasValue
			return
		}
		if fl&(aggFlagFloat|aggFlagCell) == 0 {
			cur := t.aggInt[idx]
			if (isMax && v > cur) || (!isMax && v < cur) {
				t.aggInt[idx] = v
			}
			return
		}
	}
	var cur query.Cell
	if fl&aggFlagHasValue == 0 {
		t.setCell(idx, *c)
		t.aggFlags[idx] = aggFlagHasValue | aggFlagCell
		return
	}
	if fl&aggFlagCell != 0 {
		cur = t.cellVals[idx]
	} else if fl&aggFlagFloat != 0 {
		cur = query.FloatSpellingCell(t.aggF64[idx], nil)
	} else {
		cur = query.Int64Cell(t.aggInt[idx])
	}
	cmp := query.CompareCells(c, &cur)
	if (isMax && cmp > 0) || (!isMax && cmp < 0) {
		t.setCell(idx, *c)
		t.aggFlags[idx] = aggFlagHasValue | aggFlagCell
	}
}

func isExactIntBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '-' {
		if len(b) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

func float64FromBigInt(v *big.Int) float64 {
	f, _ := new(big.Float).SetInt(v).Float64()
	return f
}

func cellAsFloat64(c *query.Cell) (float64, bool) {
	if v, ok := c.Int64(); ok {
		return float64(v), true
	}
	if f, ok := c.Float64(); ok {
		return f, true
	}
	if raw := c.Payload(); len(raw) != 0 {
		f, err := strconv.ParseFloat(byteview.String(bytes.TrimSpace(raw)), 64)
		if err == nil || math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

// AddRawRows folds shard-local raw input rows into the Stage-1 partial aggregator.
func (t *PartialAggTable) AddRawRows(raw *colwire.Rows) error {
	if t.isPartial {
		return fmt.Errorf("%w: AddRawRows called on partial combiner", ErrMergeAggregate)
	}
	return t.addRows(raw)
}

// AddPartialRows folds a decoded shard partial aggregate block into the Stage-2
// coordinator combiner.
func (t *PartialAggTable) AddPartialRows(partial *colwire.Rows) error {
	if !t.isPartial {
		return fmt.Errorf("%w: AddPartialRows called on raw aggregator", ErrMergeAggregate)
	}
	if partial.Len() != 0 && partial.Columns() != t.partialWidth {
		return fmt.Errorf("%w: partial width got=%d want=%d", ErrMergeSchema, partial.Columns(), t.partialWidth)
	}
	return t.addRows(partial)
}

func (t *PartialAggTable) addRows(rows *colwire.Rows) error {
	n := rows.Len()
	if n == 0 {
		return nil
	}
	ncols := rows.Columns()
	t.inCols = rowCols(rows, ncols, t.inCols)
	cols := t.inCols
	nKeys := len(t.spec.GroupKeyCols)
	nAgg := len(t.spec.Aggs)

	var partialKeyIdxs [8]int
	var keyColIdxs []int
	if t.isPartial {
		if nKeys <= len(partialKeyIdxs) {
			keyColIdxs = partialKeyIdxs[:nKeys]
		} else {
			keyColIdxs = make([]int, nKeys)
		}
		for i := range nKeys {
			keyColIdxs[i] = i
		}
	} else {
		keyColIdxs = t.spec.GroupKeyCols
	}

	// Global ungrouped aggregate (0 GROUP BY keys): always group 0.
	if nKeys == 0 {
		if t.numGroups == 0 {
			t.allocGroup()
		}
		for r := range n {
			if err := t.foldRowAggs(0, cols, r, nAgg); err != nil {
				return err
			}
		}
		return nil
	}

	// Fast path: single int64 / nullable-int64 GROUP BY key column.
	if t.singleKey {
		kc := cols[t.singleKeyCol]
		for r := range n {
			cell := &kc[r]
			var g int
			if v, ok := cell.Int64(); ok {
				g = t.findOrInsertSingleInt64(v, 0)
			} else if cell.IsNull() {
				g = t.findOrInsertSingleInt64(0, 1)
			} else {
				t.promoteSingleKeyToGeneral()
				for r2 := r; r2 < n; r2++ {
					g2 := t.findOrInsertGeneral(cols, keyColIdxs, r2)
					if err := t.foldRowAggs(g2, cols, r2, nAgg); err != nil {
						return err
					}
				}
				return nil
			}
			if err := t.foldRowAggs(g, cols, r, nAgg); err != nil {
				return err
			}
		}
		return nil
	}

	// General composite / string / decimal GROUP BY keys.
	for r := range n {
		g := t.findOrInsertGeneral(cols, keyColIdxs, r)
		if err := t.foldRowAggs(g, cols, r, nAgg); err != nil {
			return err
		}
	}
	return nil
}

func (t *PartialAggTable) foldRowAggs(g int, cols [][]query.Cell, r, nAgg int) error {
	base := g * nAgg
	for a := range nAgg {
		spec := t.spec.Aggs[a]
		idx := base + a
		if !t.isPartial {
			switch spec.Op {
			case PartialAggCount:
				if spec.InputCol < 0 || !cols[spec.InputCol][r].IsNull() {
					t.addInt64Checked(idx, 1)
				}
			case PartialAggSum:
				c := &cols[spec.InputCol][r]
				if !spec.Float8 {
					if v, ok := c.Int64(); ok {
						t.addInt64Checked(idx, v)
						continue
					}
				}
				if err := t.foldCellSum(idx, c, spec.Float8); err != nil {
					return err
				}
			case PartialAggMin:
				c := &cols[spec.InputCol][r]
				if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
					if t.aggFlags[idx]&aggFlagHasValue == 0 || v < t.aggInt[idx] {
						t.aggInt[idx] = v
						t.aggFlags[idx] = aggFlagHasValue
					}
					continue
				}
				t.foldCellExtreme(idx, c, false)
			case PartialAggMax:
				c := &cols[spec.InputCol][r]
				if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
					if t.aggFlags[idx]&aggFlagHasValue == 0 || v > t.aggInt[idx] {
						t.aggInt[idx] = v
						t.aggFlags[idx] = aggFlagHasValue
					}
					continue
				}
				t.foldCellExtreme(idx, c, true)
			case PartialAggAvg:
				c := &cols[spec.InputCol][r]
				if c.IsNull() {
					continue
				}
				t.aggCnt[idx]++
				if !spec.Float8 {
					if v, ok := c.Int64(); ok {
						t.addInt64Checked(idx, v)
						continue
					}
				}
				if err := t.foldCellSum(idx, c, spec.Float8); err != nil {
					return err
				}
			}
			continue
		}

		// Stage 2: merge shard-local partial aggregate state into final state.
		pCol := t.partialOff[a]
		switch spec.Op {
		case PartialAggCount:
			c := &cols[pCol][r]
			if c.IsNull() {
				continue
			}
			v, ok := c.Int64()
			if !ok {
				return fmt.Errorf("%w: non-integer partial COUNT", ErrMergeAggregate)
			}
			if v < 0 {
				return fmt.Errorf("%w: negative partial COUNT %d", ErrMergeAggregate, v)
			}
			t.addInt64Checked(idx, v)
		case PartialAggSum:
			c := &cols[pCol][r]
			if !spec.Float8 {
				if v, ok := c.Int64(); ok {
					t.addInt64Checked(idx, v)
					continue
				}
			}
			if err := t.foldCellSum(idx, c, spec.Float8); err != nil {
				return err
			}
		case PartialAggMin:
			c := &cols[pCol][r]
			if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
				if t.aggFlags[idx]&aggFlagHasValue == 0 || v < t.aggInt[idx] {
					t.aggInt[idx] = v
					t.aggFlags[idx] = aggFlagHasValue
				}
				continue
			}
			t.foldCellExtreme(idx, c, false)
		case PartialAggMax:
			c := &cols[pCol][r]
			if v, ok := c.Int64(); ok && t.aggFlags[idx]&(aggFlagFloat|aggFlagCell) == 0 {
				if t.aggFlags[idx]&aggFlagHasValue == 0 || v > t.aggInt[idx] {
					t.aggInt[idx] = v
					t.aggFlags[idx] = aggFlagHasValue
				}
				continue
			}
			t.foldCellExtreme(idx, c, true)
		case PartialAggAvg:
			cntCell := &cols[pCol+1][r]
			if cntCell.IsNull() {
				continue
			}
			cnt, ok := cntCell.Int64()
			if !ok || cnt < 0 {
				return fmt.Errorf("%w: invalid partial AVG count", ErrMergeAggregate)
			}
			if cnt == 0 {
				continue
			}
			t.aggCnt[idx] += cnt
			sumCell := &cols[pCol][r]
			if !spec.Float8 {
				if v, ok := sumCell.Int64(); ok {
					t.addInt64Checked(idx, v)
					continue
				}
			}
			if err := t.foldCellSum(idx, sumCell, spec.Float8); err != nil {
				return err
			}
		}
	}
	return nil
}

// FinishPartialInto writes Stage-1 partial aggregate columns into dst using
// reusable buffers (0 B/op, 0 allocs/op warm).
func (t *PartialAggTable) FinishPartialInto(dst *colwire.Rows) error {
	if t.isPartial {
		return fmt.Errorf("%w: FinishPartialInto called on combiner", ErrMergeAggregate)
	}
	return t.finishInto(dst, true)
}

// FinishInto writes Stage-2 finalized aggregate columns (with AVG finalized as
// sum / count) into dst using reusable buffers (0 B/op, 0 allocs/op warm).
func (t *PartialAggTable) FinishInto(dst *colwire.Rows) error {
	return t.finishInto(dst, false)
}

func (t *PartialAggTable) finishInto(dst *colwire.Rows, emitPartial bool) error {
	if dst == nil {
		return ErrMergeAggregate
	}
	nGroups := t.numGroups
	nKeys := len(t.spec.GroupKeyCols)
	nAgg := len(t.spec.Aggs)
	outWidth := nKeys + nAgg
	if emitPartial {
		outWidth = t.partialWidth
	}
	// Ungrouped query over empty input emits 1 identity row (COUNT=0, others NULL).
	if nGroups == 0 && nKeys == 0 {
		t.allocGroup()
		nGroups = 1
	}
	if nGroups == 0 {
		*dst = colwire.Rows{}
		return nil
	}

	t.outCols = slices.Grow(t.outCols[:0], outWidth)[:outWidth]
	if dst.Columns() != outWidth || dst.Len() != nGroups {
		dst.Reset(0)
	}

	// Emit group key columns.
	for k := range nKeys {
		col := slices.Grow(t.outCols[k][:0], nGroups)[:nGroups]
		if t.singleKey {
			for g := range nGroups {
				if t.keyNull[g] != 0 {
					col[g] = query.NullCell()
				} else {
					col[g] = query.Int64Cell(t.keyI64[g])
				}
			}
		} else {
			copy(col, t.keyCells[k][:nGroups])
		}
		t.outCols[k] = col
		dst.SetColumn(k, col)
	}

	outCol := nKeys
	for a := range nAgg {
		spec := t.spec.Aggs[a]
		if spec.Op == PartialAggAvg && emitPartial {
			sumCol := slices.Grow(t.outCols[outCol][:0], nGroups)[:nGroups]
			cntCol := slices.Grow(t.outCols[outCol+1][:0], nGroups)[:nGroups]
			for g := range nGroups {
				idx := g*nAgg + a
				sumCol[g] = t.emitNumericCell(idx)
				cntCol[g] = query.Int64Cell(t.aggCnt[idx])
			}
			t.outCols[outCol] = sumCol
			t.outCols[outCol+1] = cntCol
			dst.SetColumn(outCol, sumCol)
			dst.SetColumn(outCol+1, cntCol)
			outCol += 2
			continue
		}

		col := slices.Grow(t.outCols[outCol][:0], nGroups)[:nGroups]
		switch spec.Op {
		case PartialAggCount:
			for g := range nGroups {
				idx := g*nAgg + a
				fl := t.aggFlags[idx]
				if fl&aggFlagBig != 0 {
					col[g] = t.spellBigInt(t.bigVals[idx])
				} else {
					col[g] = query.Int64Cell(t.aggInt[idx])
				}
			}
		case PartialAggSum:
			for g := range nGroups {
				col[g] = t.emitNumericCell(g*nAgg + a)
			}
		case PartialAggMin, PartialAggMax:
			for g := range nGroups {
				idx := g*nAgg + a
				fl := t.aggFlags[idx]
				if fl&aggFlagHasValue == 0 {
					col[g] = query.NullCell()
				} else if fl&aggFlagCell != 0 {
					col[g] = t.cellVals[idx]
				} else if fl&aggFlagFloat != 0 {
					col[g] = t.spellFloat64(t.aggF64[idx])
				} else {
					col[g] = query.Int64Cell(t.aggInt[idx])
				}
			}
		case PartialAggAvg:
			for g := range nGroups {
				idx := g*nAgg + a
				cnt := t.aggCnt[idx]
				if cnt == 0 {
					col[g] = query.NullCell()
					continue
				}
				fl := t.aggFlags[idx]
				var avg float64
				if fl&aggFlagBig != 0 {
					numF, _ := new(big.Float).SetInt(t.bigVals[idx]).Float64()
					avg = numF / float64(cnt)
				} else if fl&aggFlagFloat != 0 {
					avg = t.aggF64[idx] / float64(cnt)
				} else {
					avg = float64(t.aggInt[idx]) / float64(cnt)
				}
				col[g] = t.spellFloat64(avg)
			}
		}
		t.outCols[outCol] = col
		dst.SetColumn(outCol, col)
		outCol++
	}
	return nil
}

func (t *PartialAggTable) emitNumericCell(idx int) query.Cell {
	fl := t.aggFlags[idx]
	if fl&aggFlagHasValue == 0 {
		return query.NullCell()
	}
	if fl&aggFlagBig != 0 {
		return t.spellBigInt(t.bigVals[idx])
	}
	if fl&aggFlagFloat != 0 {
		return t.spellFloat64(t.aggF64[idx])
	}
	return query.Int64Cell(t.aggInt[idx])
}

func (t *PartialAggTable) spellFloat64(v float64) query.Cell {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return query.NullCell()
	}
	if v == 0 {
		v = 0
	}
	start := len(t.floatArena)
	t.floatArena = strconv.AppendFloat(t.floatArena, v, 'g', -1, 64)
	return query.FloatSpellingCell(v, t.floatArena[start:])
}

func (t *PartialAggTable) spellBigInt(v *big.Int) query.Cell {
	if v.IsInt64() {
		return query.Int64Cell(v.Int64())
	}
	start := len(t.floatArena)
	t.floatArena = v.Append(t.floatArena, 10)
	cell, err := query.ParseJSONCell(t.floatArena[start:])
	if err != nil {
		return query.NullCell()
	}
	return cell
}

// ShardPartialAggregate executes Stage-1 shard-local partial aggregation over
// raw rows into dst using reusable scratch state (0 B/op, 0 allocs/op warm).
func ShardPartialAggregate(
	dst *colwire.Rows,
	raw *colwire.Rows,
	spec PartialAggSpec,
	sc *PartialAggScratch,
) error {
	if err := sc.Reset(spec, false); err != nil {
		return err
	}
	if err := sc.AddRawRows(raw); err != nil {
		return err
	}
	return sc.FinishPartialInto(dst)
}

// EncodePartialAggBlock encodes shard-local partial aggregate rows into a
// compact internal/exchange XCB2/CSB2 block (or colwire v1 for 1-row global
// aggregates). Reuses dst[:0] on warm calls.
func EncodePartialAggBlock(
	dst []byte,
	partial *colwire.Rows,
	producer uint16,
	maxBytes uint32,
) (exchange.Batch, error) {
	if partial.Len() == 0 {
		return exchange.Batch{Producer: producer, Final: true}, nil
	}
	out, err := exchange.AppendBlock(dst[:0], partial, maxBytes)
	if err != nil {
		return exchange.Batch{}, err
	}
	return exchange.Batch{
		Producer: producer,
		Sequence: 0,
		Rows:     uint32(partial.Len()),
		Data:     out,
		Final:    true,
	}, nil
}

// ExecuteDistributedPartialAgg decodes each shard's partial aggregate block
// (automatically dispatching VZT1 zero-transcode frames or legacy XCB2/CSB2
// blocks), merges all shards through the flat pointer-free combiner, and writes
// finalized rows into dst (0 B/op, 0 allocs/op warm).
func ExecuteDistributedPartialAgg(
	dst *colwire.Rows,
	batches []exchange.Batch,
	spec PartialAggSpec,
	combiner *PartialAggCombiner,
	dec *exchange.BlockDecoder,
	scratch *colwire.Rows,
) (wireBytes int64, err error) {
	if err := combiner.Reset(spec, true); err != nil {
		return 0, err
	}
	width := spec.PartialWidth()
	var localRows colwire.Rows
	if scratch == nil {
		scratch = &localRows
	}
	for i := range batches {
		b := &batches[i]
		wireBytes += int64(len(b.Data))
		if len(b.Data) == 0 {
			continue
		}
		if IsVZT1(b.Data) {
			lim := VZT1Limits{
				MaxCols:       uint16(width),
				MaxFrameBytes: len(b.Data),
			}
			if err := combiner.AddPartialVZT1Stream(b.Data, lim); err != nil {
				return wireBytes, err
			}
			continue
		}
		if b.Rows == 0 {
			continue
		}
		if err := dec.Read(scratch, b, width); err != nil {
			return wireBytes, err
		}
		if err := combiner.AddPartialRows(scratch); err != nil {
			return wireBytes, err
		}
	}
	if err := combiner.FinishInto(dst); err != nil {
		return wireBytes, err
	}
	return wireBytes, nil
}

// EncodePartialAggVZT1Into encodes this Stage-1 aggregator's flat pointer-free
// SoA state directly into a CRC32C-protected VZT1 frame without materializing
// colwire.Rows or query.Cell values (0 B/op, 0 allocs/op warm, 0 unsafe).
//
// Returns (batch, false, nil) when the table contains composite/non-int64 keys,
// big.Int overflow accumulators, or general cell extrema so callers can fall
// back seamlessly to EncodePartialAggBlock (XCB2/CSB2).
func (t *PartialAggTable) EncodePartialAggVZT1Into(
	dst []byte,
	producer uint16,
	opts *VZT1PushdownOpts,
) (exchange.Batch, bool, error) {
	if t.isPartial {
		return exchange.Batch{}, false, fmt.Errorf("%w: EncodePartialAggVZT1Into called on combiner", ErrMergeAggregate)
	}
	nKeys := len(t.spec.GroupKeyCols)
	if t.hasBig || t.hasCell || (nKeys > 0 && !t.singleKey) {
		return exchange.Batch{}, false, nil
	}
	nGroups := t.numGroups
	if nGroups == 0 {
		return exchange.Batch{Producer: producer, Final: true}, true, nil
	}
	if uint64(nGroups) > math.MaxUint32 {
		return exchange.Batch{}, false, ErrVZT1Overflow
	}
	nAgg := len(t.spec.Aggs)
	width := t.partialWidth
	nullBytes := (nGroups + 7) >> 3
	colDataBytes := nGroups * 8

	// Compute worst-case staging buffer size (contiguous packed data + optional null masks).
	needStage := width * (colDataBytes + nullBytes)
	t.vzt1Buf = slices.Grow(t.vzt1Buf[:0], needStage)[:needStage]
	t.vzt1Cols = slices.Grow(t.vzt1Cols[:0], width)[:width]
	stagePos := 0
	allocData := func() []byte {
		s := t.vzt1Buf[stagePos : stagePos+colDataBytes]
		stagePos += colDataBytes
		return s
	}
	allocNull := func() []byte {
		s := t.vzt1Buf[stagePos : stagePos+nullBytes]
		clear(s)
		stagePos += nullBytes
		return s
	}

	colIdx := 0
	if nKeys == 1 {
		raw := allocData()
		var keyMask []byte
		hasNull := false
		for g := range nGroups {
			if t.keyNull[g] != 0 {
				if !hasNull {
					keyMask = allocNull()
					hasNull = true
				}
				keyMask[g>>3] |= 1 << uint(g&7)
				binary.LittleEndian.PutUint64(raw[g*8:], 0)
			} else {
				binary.LittleEndian.PutUint64(raw[g*8:], uint64(t.keyI64[g]))
			}
		}
		var cf uint8
		if hasNull {
			cf = VZT1ColFlagHasNullMask
		}
		t.vzt1Cols[colIdx] = VZT1ColumnInput{
			Encoding: VZT1EncRawI64,
			Flags:    cf,
			NullMask: keyMask,
			Data:     raw,
		}
		colIdx++
	}

	for a := range nAgg {
		spec := t.spec.Aggs[a]
		switch spec.Op {
		case PartialAggCount:
			raw := allocData()
			for g := range nGroups {
				idx := g*nAgg + a
				binary.LittleEndian.PutUint64(raw[g*8:], uint64(t.aggInt[idx]))
			}
			t.vzt1Cols[colIdx] = VZT1ColumnInput{
				Encoding: VZT1EncRawI64,
				Data:     raw,
			}
			colIdx++

		case PartialAggSum, PartialAggMin, PartialAggMax:
			useFloat := spec.Float8
			if !useFloat {
				for g := range nGroups {
					if t.aggFlags[g*nAgg+a]&aggFlagFloat != 0 {
						useFloat = true
						break
					}
				}
			}
			raw := allocData()
			var nullMask []byte
			hasNull := false
			enc := VZT1EncRawI64
			if useFloat {
				enc = VZT1EncRawF64
			}
			for g := range nGroups {
				idx := g*nAgg + a
				fl := t.aggFlags[idx]
				if fl&aggFlagHasValue == 0 {
					if !hasNull {
						nullMask = allocNull()
						hasNull = true
					}
					nullMask[g>>3] |= 1 << uint(g&7)
					binary.LittleEndian.PutUint64(raw[g*8:], 0)
					continue
				}
				if useFloat {
					var fv float64
					if fl&aggFlagFloat != 0 {
						fv = t.aggF64[idx]
					} else {
						fv = float64(t.aggInt[idx])
					}
					binary.LittleEndian.PutUint64(raw[g*8:], math.Float64bits(fv))
				} else {
					binary.LittleEndian.PutUint64(raw[g*8:], uint64(t.aggInt[idx]))
				}
			}
			var cf uint8
			if hasNull {
				cf = VZT1ColFlagHasNullMask
			}
			t.vzt1Cols[colIdx] = VZT1ColumnInput{
				Encoding: enc,
				Flags:    cf,
				NullMask: nullMask,
				Data:     raw,
			}
			colIdx++

		case PartialAggAvg:
			useFloat := spec.Float8
			if !useFloat {
				for g := range nGroups {
					if t.aggFlags[g*nAgg+a]&aggFlagFloat != 0 {
						useFloat = true
						break
					}
				}
			}
			sumRaw := allocData()
			cntRaw := allocData()
			var sumNull []byte
			hasSumNull := false
			sumEnc := VZT1EncRawI64
			if useFloat {
				sumEnc = VZT1EncRawF64
			}
			for g := range nGroups {
				idx := g*nAgg + a
				cnt := t.aggCnt[idx]
				fl := t.aggFlags[idx]
				binary.LittleEndian.PutUint64(cntRaw[g*8:], uint64(cnt))
				if fl&aggFlagHasValue == 0 {
					if !hasSumNull {
						sumNull = allocNull()
						hasSumNull = true
					}
					sumNull[g>>3] |= 1 << uint(g&7)
					binary.LittleEndian.PutUint64(sumRaw[g*8:], 0)
					continue
				}
				if useFloat {
					var fv float64
					if fl&aggFlagFloat != 0 {
						fv = t.aggF64[idx]
					} else {
						fv = float64(t.aggInt[idx])
					}
					binary.LittleEndian.PutUint64(sumRaw[g*8:], math.Float64bits(fv))
				} else {
					binary.LittleEndian.PutUint64(sumRaw[g*8:], uint64(t.aggInt[idx]))
				}
			}
			var cf uint8
			if hasSumNull {
				cf = VZT1ColFlagHasNullMask
			}
			t.vzt1Cols[colIdx] = VZT1ColumnInput{
				Encoding: sumEnc,
				Flags:    cf,
				NullMask: sumNull,
				Data:     sumRaw,
			}
			t.vzt1Cols[colIdx+1] = VZT1ColumnInput{
				Encoding: VZT1EncRawI64,
				Data:     cntRaw,
			}
			colIdx += 2
		}
	}

	vspec := VZT1ChunkSpec{
		Cols:     t.vzt1Cols[:colIdx],
		RowCount: uint32(nGroups),
		ChunkSeq: 0,
		Flags:    VZT1FlagFinalChunk,
	}
	if opts != nil {
		vspec.SelMask = opts.SelMask
		vspec.Bloom = opts.Bloom
		vspec.BloomK = opts.BloomK
		vspec.BloomBlocks = opts.BloomBlocks
		vspec.BWV1 = opts.BWV1
		if opts.Final {
			vspec.Flags = VZT1FlagFinalChunk
		}
	}

	t.vzt1Writer.Reset()
	out, err := t.vzt1Writer.WriteChunkInto(dst[:0], &vspec)
	if err != nil {
		return exchange.Batch{}, false, err
	}
	_, _, kept, _ := t.vzt1Writer.Stats()
	return exchange.Batch{
		Producer: producer,
		Sequence: 0,
		Rows:     uint32(kept),
		Data:     out,
		Final:    true,
	}, true, nil
}

// ShardPartialAggregateVZT1Into executes Stage-1 shard-local partial aggregation
// and emits a zero-transcode VZT1 frame directly from flat SoA buffers without
// materializing colwire.Rows (falls back via usedVZT1=false when composite keys
// or big.Int/cell accumulators are present).
func ShardPartialAggregateVZT1Into(
	dst []byte,
	raw *colwire.Rows,
	spec PartialAggSpec,
	producer uint16,
	sc *PartialAggScratch,
	opts *VZT1PushdownOpts,
) (batch exchange.Batch, usedVZT1 bool, err error) {
	if err := sc.Reset(spec, false); err != nil {
		return exchange.Batch{}, false, err
	}
	if err := sc.AddRawRows(raw); err != nil {
		return exchange.Batch{}, false, err
	}
	return sc.EncodePartialAggVZT1Into(dst, producer, opts)
}

// AddPartialVZT1Stream validates and folds one or more consecutive VZT1 frames
// from src using VZT1StreamReader with strict sequence and trailing-byte checks
// (0 B/op, 0 allocs/op warm).
func (t *PartialAggTable) AddPartialVZT1Stream(src []byte, limits VZT1Limits) error {
	if !t.isPartial {
		return fmt.Errorf("%w: AddPartialVZT1Stream called on raw aggregator", ErrMergeAggregate)
	}
	t.vzt1Reader.Reset(src, limits)
	for {
		ok, err := t.vzt1Reader.Next(&t.vzt1View)
		if err != nil {
			return errors.Join(ErrMergeSchema, err)
		}
		if !ok {
			break
		}
		if err := t.AddPartialVZT1View(&t.vzt1View); err != nil {
			return err
		}
	}
	if len(t.vzt1Reader.Remaining()) != 0 {
		return fmt.Errorf("%w: trailing bytes after VZT1 stream", ErrMergeSchema)
	}
	return nil
}

// AddPartialVZT1View merges a validated zero-copy VZT1 partial aggregate frame
// directly into Stage-2 flat SoA accumulators without allocating query.Cell or
// colwire.Rows (0 B/op, 0 allocs/op warm). Respects SelMask pushdown and skips
// zero-keep chunks in O(1).
func (t *PartialAggTable) AddPartialVZT1View(view *VZT1FrameView) error {
	if !t.isPartial {
		return fmt.Errorf("%w: AddPartialVZT1View called on raw aggregator", ErrMergeAggregate)
	}
	if view == nil {
		return ErrVZT1BadDescriptor
	}
	if view.RowCount == 0 || view.ShouldSkipChunk() {
		return nil
	}
	if int(view.ColCount) != t.partialWidth {
		return fmt.Errorf("%w: VZT1 partial width got=%d want=%d", ErrMergeSchema, view.ColCount, t.partialWidth)
	}
	nKeys := len(t.spec.GroupKeyCols)
	if nKeys > 1 || (nKeys == 1 && !t.singleKey) {
		return fmt.Errorf("%w: VZT1 partial requires ungrouped or single int64 key", ErrMergeSchema)
	}
	nRows := int(view.RowCount)
	needBytes := uint64(nRows) * 8

	// Validate every column descriptor and byte length fail-closed up front.
	for c := 0; c < int(view.ColCount); c++ {
		cv := &view.Cols[c]
		if cv.Encoding != VZT1EncRawI64 && cv.Encoding != VZT1EncRawF64 {
			return fmt.Errorf("%w: unexpected VZT1 partial column %d encoding %#x", ErrMergeSchema, c, cv.Encoding)
		}
		if uint64(len(cv.Data)) != needBytes {
			return fmt.Errorf("%w: VZT1 partial column %d data len=%d want=%d", ErrMergeSchema, c, len(cv.Data), needBytes)
		}
	}
	if nKeys == 1 && view.Cols[0].Encoding != VZT1EncRawI64 {
		return fmt.Errorf("%w: VZT1 partial key column must be raw int64", ErrMergeSchema)
	}

	nAgg := len(t.spec.Aggs)
	var foldErr error
	foldRow := func(r uint32) {
		if foldErr != nil {
			return
		}
		var g int
		if nKeys == 0 {
			if t.numGroups == 0 {
				t.allocGroup()
			}
			g = 0
		} else {
			kc := &view.Cols[0]
			if kc.IsNull(r) {
				g = t.findOrInsertSingleInt64(0, 1)
			} else {
				kv := int64(binary.LittleEndian.Uint64(kc.Data[r*8 : r*8+8]))
				g = t.findOrInsertSingleInt64(kv, 0)
			}
		}
		base := g * nAgg
		for a := range nAgg {
			spec := t.spec.Aggs[a]
			idx := base + a
			pCol := t.partialOff[a]
			cv := &view.Cols[pCol]
			switch spec.Op {
			case PartialAggCount:
				if cv.Encoding != VZT1EncRawI64 {
					foldErr = fmt.Errorf("%w: VZT1 partial COUNT must be int64", ErrMergeAggregate)
					return
				}
				if cv.IsNull(r) {
					continue
				}
				v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
				if v < 0 {
					foldErr = fmt.Errorf("%w: negative partial COUNT %d", ErrMergeAggregate, v)
					return
				}
				t.addInt64Checked(idx, v)
			case PartialAggSum:
				if cv.IsNull(r) {
					continue
				}
				if cv.Encoding == VZT1EncRawF64 {
					fv := math.Float64frombits(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					if t.aggFlags[idx]&aggFlagHasValue == 0 {
						t.aggF64[idx] = fv
					} else if t.aggFlags[idx]&aggFlagFloat != 0 {
						t.aggF64[idx] += fv
					} else {
						t.aggF64[idx] = float64(t.aggInt[idx]) + fv
					}
					t.aggFlags[idx] |= aggFlagHasValue | aggFlagFloat
				} else {
					v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					t.addInt64Checked(idx, v)
				}
			case PartialAggMin, PartialAggMax:
				if cv.IsNull(r) {
					continue
				}
				isMax := spec.Op == PartialAggMax
				if cv.Encoding == VZT1EncRawF64 {
					fv := math.Float64frombits(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					fl := t.aggFlags[idx]
					if fl&aggFlagHasValue == 0 {
						t.aggF64[idx] = fv
						t.aggFlags[idx] = aggFlagHasValue | aggFlagFloat
					} else {
						cur := t.aggF64[idx]
						if fl&aggFlagFloat == 0 {
							cur = float64(t.aggInt[idx])
						}
						if (isMax && fv > cur) || (!isMax && fv < cur) {
							t.aggF64[idx] = fv
							t.aggFlags[idx] = aggFlagHasValue | aggFlagFloat
						} else if fl&aggFlagFloat == 0 {
							t.aggF64[idx] = cur
							t.aggFlags[idx] = aggFlagHasValue | aggFlagFloat
						}
					}
				} else {
					v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					fl := t.aggFlags[idx]
					if fl&aggFlagHasValue == 0 || (fl&(aggFlagFloat|aggFlagCell) == 0 && ((isMax && v > t.aggInt[idx]) || (!isMax && v < t.aggInt[idx]))) {
						t.aggInt[idx] = v
						t.aggFlags[idx] = aggFlagHasValue
					}
				}
			case PartialAggAvg:
				cntCol := &view.Cols[pCol+1]
				if cntCol.Encoding != VZT1EncRawI64 {
					foldErr = fmt.Errorf("%w: VZT1 partial AVG count must be int64", ErrMergeAggregate)
					return
				}
				if cntCol.IsNull(r) {
					continue
				}
				cnt := int64(binary.LittleEndian.Uint64(cntCol.Data[r*8 : r*8+8]))
				if cnt < 0 {
					foldErr = fmt.Errorf("%w: negative partial AVG count %d", ErrMergeAggregate, cnt)
					return
				}
				if cnt == 0 {
					continue
				}
				t.aggCnt[idx] += cnt
				if cv.IsNull(r) {
					continue
				}
				if cv.Encoding == VZT1EncRawF64 {
					fv := math.Float64frombits(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					if t.aggFlags[idx]&aggFlagHasValue == 0 {
						t.aggF64[idx] = fv
					} else if t.aggFlags[idx]&aggFlagFloat != 0 {
						t.aggF64[idx] += fv
					} else {
						t.aggF64[idx] = float64(t.aggInt[idx]) + fv
					}
					t.aggFlags[idx] |= aggFlagHasValue | aggFlagFloat
				} else {
					v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					t.addInt64Checked(idx, v)
				}
			}
		}
	}
	view.ForEachSelected(foldRow)
	return foldErr
}

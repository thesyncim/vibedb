package gateway

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/query"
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
type aggBigEntry struct {
	idx int
	val *big.Int
}

type aggCellEntry struct {
	idx int
	val query.Cell
}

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
	bigVals  []aggBigEntry
	cellVals []aggCellEntry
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
	clear(t.bigVals)
	t.bigVals = t.bigVals[:0]
	clear(t.cellVals)
	t.cellVals = t.cellVals[:0]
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

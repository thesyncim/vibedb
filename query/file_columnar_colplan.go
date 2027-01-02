package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Direct zero-JSON column plans over columnbatch.Batch and VerifiedStripe:
//   1. Full ORDER BY (any row count, ASC/DESC, NULLS FIRST/LAST, multi-key,
//      text & numeric, with or without LIMIT) using LCP-skipping 8-byte
//      word-wise MSD radix sort for text keys.
//   2. Single-row MIN(text) / MAX(text) (optionally mixed with COUNT/SUM/AVG/
//      numeric MIN/MAX) directly over columnbatch.Batch / VerifiedStripe.
//   3. COUNT(DISTINCT text) directly over columnbatch.Batch / VerifiedStripe
//      using a pointer-free open-addressed byte set.
//   4. Text JOIN (INNER / SEMI / ANTI) directly over columnbatch.Batch when
//      encoded-dict join declines (e.g., EncPlain/EncFSST or large non-dict
//      dimensions).

const (
	colPlanTextRadixMin   = 32
	colPlanMaxParts       = 16
	colPlanRowWorkerShift = 24
	colPlanRowLocalMask   = (1 << colPlanRowWorkerShift) - 1
	colPlanDistinctTagSft = 32
	colPlanDistinctIdxSft = 40
	colPlanDistinctGenMsk = uint64(0xffffffff)
	colPlanDistinctMaxIdx = (1 << 24) - 1
)

// colPlanFastBytesHash64 computes a fast, pure-Go 64-bit hash (wyhash-style
// mixing with bits.Mul64, zero unsafe) for single-query in-memory hash tables.
func colPlanFastBytesHash64(b []byte) uint64 {
	const (
		s0 = 0xa0761d6478bd642f
		s1 = 0xe7037ed1a0b428db
		s2 = 0x8ebc6af09c88c6e3
		s3 = 0x589965cc75374cc3
	)
	n := len(b)
	seed := uint64(n) ^ s0
	var a, c uint64
	if n <= 16 {
		if n >= 4 {
			a = (uint64(binary.LittleEndian.Uint32(b)) << 32) | uint64(binary.LittleEndian.Uint32(b[(n>>3)<<2:]))
			c = (uint64(binary.LittleEndian.Uint32(b[n-4:])) << 32) | uint64(binary.LittleEndian.Uint32(b[n-4-((n>>3)<<2):]))
		} else if n > 0 {
			a = (uint64(b[0]) << 16) | (uint64(b[n>>1]) << 8) | uint64(b[n-1])
		}
	} else {
		p := b
		if len(p) > 48 {
			see1, see2 := seed, seed
			for len(p) > 48 {
				hi0, lo0 := bits.Mul64(binary.LittleEndian.Uint64(p)^s1, binary.LittleEndian.Uint64(p[8:])^seed)
				seed = hi0 ^ lo0
				hi1, lo1 := bits.Mul64(binary.LittleEndian.Uint64(p[16:])^s2, binary.LittleEndian.Uint64(p[24:])^see1)
				see1 = hi1 ^ lo1
				hi2, lo2 := bits.Mul64(binary.LittleEndian.Uint64(p[32:])^s3, binary.LittleEndian.Uint64(p[40:])^see2)
				see2 = hi2 ^ lo2
				p = p[48:]
			}
			seed ^= see1 ^ see2
		}
		for len(p) > 16 {
			hi, lo := bits.Mul64(binary.LittleEndian.Uint64(p)^s1, binary.LittleEndian.Uint64(p[8:])^seed)
			seed = hi ^ lo
			p = p[16:]
		}
		a = binary.LittleEndian.Uint64(b[n-16:])
		c = binary.LittleEndian.Uint64(b[n-8:])
	}
	hi, lo := bits.Mul64(a^s1, c^seed)
	hi, lo = bits.Mul64(lo^s0^uint64(n), hi^s1)
	return hi ^ lo
}

const colPlanPoolSpinIters = 4096

type colPlanWorkerState struct {
	epoch  atomic.Uint64
	parked atomic.Bool
	wake   chan struct{}
	_      [40]byte
}

// colPlanPool is a scratch-owned parked worker pool with bounded-spin epoch
// dispatch, stopped on release() and via runtime.AddCleanup. p.cs and p.fn are
// cleared after each run so parked goroutines never pin colPlanScratch.
type colPlanPool struct {
	closed      atomic.Bool
	done        atomic.Int32
	coordParked atomic.Bool
	doneCh      chan struct{}
	cs          *colPlanScratch
	fn          func(cs *colPlanScratch, workerIdx int)
	states      []*colPlanWorkerState
	exitWG      sync.WaitGroup
}

func (p *colPlanPool) ensureWorkers(n int) {
	for len(p.states) < n {
		id := len(p.states) + 1
		st := &colPlanWorkerState{wake: make(chan struct{}, 1)}
		p.states = append(p.states, st)
		p.exitWG.Add(1)
		go p.serve(id, st)
	}
}

func (p *colPlanPool) serve(id int, st *colPlanWorkerState) {
	defer p.exitWG.Done()
	var seen uint64
	for {
		cur := st.epoch.Load()
		if cur == seen {
			for range colPlanPoolSpinIters {
				cur = st.epoch.Load()
				if cur != seen {
					break
				}
			}
		}
		if cur == seen {
			st.parked.Store(true)
			cur = st.epoch.Load()
			if cur != seen {
				if !st.parked.Swap(false) {
					if _, ok := <-st.wake; !ok {
						return
					}
				}
			} else {
				if _, ok := <-st.wake; !ok {
					return
				}
				cur = st.epoch.Load()
			}
		}
		if p.closed.Load() {
			return
		}
		if cur == seen {
			continue
		}
		seen = cur
		p.fn(p.cs, id)
		if p.done.Add(-1) == 0 && p.coordParked.Swap(false) {
			p.doneCh <- struct{}{}
		}
	}
}

func (p *colPlanPool) stop() {
	p.closed.Store(true)
	for _, st := range p.states {
		st.epoch.Add(1)
		close(st.wake)
	}
	p.exitWG.Wait()
	p.states = nil
	p.cs = nil
	p.fn = nil
}

func (cs *colPlanScratch) ensurePool() *colPlanPool {
	if cs.pool == nil {
		p := &colPlanPool{doneCh: make(chan struct{}, 1)}
		cs.pool = p
		cs.poolCleanup = runtime.AddCleanup(cs, (*colPlanPool).stop, p)
		cs.poolHasCleanup = true
	}
	return cs.pool
}

func (cs *colPlanScratch) runParallel(n int, fn func(cs *colPlanScratch, workerIdx int)) {
	if n <= 1 {
		fn(cs, 0)
		return
	}
	p := cs.ensurePool()
	p.ensureWorkers(n - 1)
	p.cs = cs
	p.fn = fn
	p.done.Store(int32(n - 1))
	p.coordParked.Store(false)
	for i := 1; i < n; i++ {
		st := p.states[i-1]
		st.epoch.Add(1)
		if st.parked.Swap(false) {
			st.wake <- struct{}{}
		}
	}
	fn(cs, 0)
	for range colPlanPoolSpinIters {
		if p.done.Load() == 0 {
			p.cs = nil
			p.fn = nil
			return
		}
	}
	p.coordParked.Store(true)
	if p.done.Load() == 0 {
		if !p.coordParked.Swap(false) {
			<-p.doneCh
		}
	} else {
		<-p.doneCh
	}
	p.cs = nil
	p.fn = nil
}

func packColPlanRow(worker, localRow int) uint32 {
	return (uint32(worker) << colPlanRowWorkerShift) | uint32(localRow)
}

func unpackColPlanRow(packed uint32) (worker, localRow int) {
	return int(packed >> colPlanRowWorkerShift), int(packed & colPlanRowLocalMask)
}

type colPlanTextTask struct {
	lo, hi  int
	lcp     int
	step    uint8 // 0..7 byte within current 8-byte word; 8 means reload next word
	inSpare bool
	noShort bool
	diff    uint64
}

type colPlanOrderTask struct {
	lo, hi  int
	lcp     int
	step    uint8
	inSpare bool
	noShort bool
	diff    uint64
}

type colPlanKeyedRow struct {
	key uint64
	row uint32
}

// colPlanCol stores one typed column accumulated across batches with zero Go
// pointers per row.
type colPlanCol struct {
	typ      columnbatch.ColType
	scale    int8
	hasNulls bool
	nulls    []uint64
	i64      []int64
	f64      []float64
	bools    []uint64
	byteOff  []uint32
	byteLen  []uint32
	arena    []byte
}

func (c *colPlanCol) reset(typ columnbatch.ColType, scale int8) {
	c.typ = typ
	c.scale = scale
	c.hasNulls = false
	c.nulls = c.nulls[:0]
	c.i64 = c.i64[:0]
	c.f64 = c.f64[:0]
	c.bools = c.bools[:0]
	c.byteOff = c.byteOff[:0]
	c.byteLen = c.byteLen[:0]
	c.arena = c.arena[:0]
}

func (c *colPlanCol) release() {
	*c = colPlanCol{}
}

func (c *colPlanCol) isNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	return (c.nulls[row>>6] & (uint64(1) << uint(row&63))) != 0
}

func (c *colPlanCol) boolAt(row int) bool {
	return (c.bools[row>>6] & (uint64(1) << uint(row&63))) != 0
}

func (c *colPlanCol) bytesAt(row int) []byte {
	off := uint64(c.byteOff[row])
	ln := uint64(c.byteLen[row])
	return c.arena[off : off+ln]
}

func (c *colPlanCol) cellAt(row int, r *Result) Cell {
	if c.isNull(row) {
		return nullCell()
	}
	switch c.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.i64[row])}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(c.f64[row])}
	case columnbatch.TypeBool:
		return columnarBoolCell(c.boolAt(row))
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(c.i64[row], c.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(c.bytesAt(row))
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

func (c *colPlanCol) compareRows(a, b int, dir Direction) int {
	aNull := c.isNull(a)
	bNull := c.isNull(b)
	if aNull || bNull {
		return compareOrderedNulls(aNull, bNull, dir)
	}
	var d int
	switch c.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		d = cmp.Compare(c.i64[a], c.i64[b])
	case columnbatch.TypeFloat64:
		d = cmpFloat64PG(c.f64[a], c.f64[b])
	case columnbatch.TypeBool:
		d = cmpBool(c.boolAt(a), c.boolAt(b))
	case columnbatch.TypeBytes:
		d = bytes.Compare(c.bytesAt(a), c.bytesAt(b))
	}
	return applyOrderDir(d, dir)
}

func (c *colPlanCol) ensureNullWords(newRows int) {
	need := (newRows + 63) >> 6
	if cap(c.nulls) < need {
		grown := make([]uint64, need)
		copy(grown, c.nulls)
		c.nulls = grown
	} else if len(c.nulls) < need {
		old := len(c.nulls)
		c.nulls = c.nulls[:need]
		clear(c.nulls[old:need])
	}
}

func (c *colPlanCol) ensureBoolWords(newRows int) {
	need := (newRows + 63) >> 6
	if cap(c.bools) < need {
		grown := make([]uint64, need)
		copy(grown, c.bools)
		c.bools = grown
	} else if len(c.bools) < need {
		old := len(c.bools)
		c.bools = c.bools[:need]
		clear(c.bools[old:need])
	}
}

func (c *colPlanCol) appendFromBatch(src *columnbatch.Column, sel []uint16, baseRow int) bool {
	if src.Type == columnbatch.TypeDynamic {
		return false
	}
	add := src.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	newRows := baseRow + add
	if src.HasNulls() {
		c.hasNulls = true
	}
	if c.hasNulls {
		c.ensureNullWords(newRows)
	}
	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		c.i64 = slices.Grow(c.i64, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.i64 = append(c.i64, 0)
			} else {
				c.i64 = append(c.i64, src.I64[row])
			}
		}
	case columnbatch.TypeFloat64:
		c.f64 = slices.Grow(c.f64, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.f64 = append(c.f64, 0)
			} else {
				c.f64 = append(c.f64, src.F64[row])
			}
		}
	case columnbatch.TypeBool:
		c.ensureBoolWords(newRows)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
			} else if src.Bool(row) {
				c.bools[dstRow>>6] |= uint64(1) << uint(dstRow&63)
			}
		}
	case columnbatch.TypeBytes:
		c.byteOff = slices.Grow(c.byteOff, add)
		c.byteLen = slices.Grow(c.byteLen, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.byteOff = append(c.byteOff, 0)
				c.byteLen = append(c.byteLen, 0)
				continue
			}
			raw := src.Bytes(row)
			off := len(c.arena)
			if uint64(off)+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			c.arena = append(c.arena, raw...)
			c.byteOff = append(c.byteOff, uint32(off))
			c.byteLen = append(c.byteLen, uint32(len(raw)))
		}
	default:
		return false
	}
	return true
}

// colPlanTextExtreme tracks MIN/MAX over a TypeBytes column with zero JSON.
type colPlanTextExtreme struct {
	hasMin bool
	hasMax bool
	minBuf []byte
	maxBuf []byte
}

func (te *colPlanTextExtreme) reset() {
	te.hasMin = false
	te.hasMax = false
	te.minBuf = te.minBuf[:0]
	te.maxBuf = te.maxBuf[:0]
}

func (te *colPlanTextExtreme) updateMin(v []byte) {
	if !te.hasMin || bytes.Compare(v, te.minBuf) < 0 {
		te.hasMin = true
		te.minBuf = append(te.minBuf[:0], v...)
	}
}

func (te *colPlanTextExtreme) updateMax(v []byte) {
	if !te.hasMax || bytes.Compare(v, te.maxBuf) > 0 {
		te.hasMax = true
		te.maxBuf = append(te.maxBuf[:0], v...)
	}
}

type colPlanOrderWorker struct {
	cols        []colPlanCol
	initialized bool
	rows        int
	txtStack    []colPlanTextTask
	hists       [256]int32
	nullCount   int
	byteTotals  []int
	byteOffsets []int
}

func (ow *colPlanOrderWorker) resetTable(nCols int) {
	if cap(ow.cols) < nCols {
		ow.cols = make([]colPlanCol, nCols)
	} else {
		ow.cols = ow.cols[:nCols]
	}
	ow.initialized = false
	ow.rows = 0
	ow.nullCount = 0
}

func (ow *colPlanOrderWorker) release() {
	for i := range ow.cols {
		ow.cols[i].release()
	}
	*ow = colPlanOrderWorker{}
}

func (ow *colPlanOrderWorker) appendBatch(b *columnbatch.Batch, sel []uint16) bool {
	add := b.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	if len(b.Cols) != len(ow.cols) {
		return false
	}
	if !ow.initialized {
		for i := range ow.cols {
			t := b.Cols[i].Type
			if t == columnbatch.TypeDynamic {
				return false
			}
			ow.cols[i].reset(t, b.Cols[i].Scale)
		}
		ow.initialized = true
	}
	baseRow := ow.rows
	if baseRow+add > colPlanRowLocalMask {
		return false
	}
	for i := range ow.cols {
		if b.Cols[i].Type != ow.cols[i].typ {
			return false
		}
		if !ow.cols[i].appendFromBatch(&b.Cols[i], sel, baseRow) {
			return false
		}
	}
	ow.rows = baseRow + add
	return true
}

type columnarFullOrderCtx struct {
	p               *plan
	e               *Exec
	sc              *fileColumnarScratch
	cp              *colPlanScratch
	cScs            []*CompressedExecScratch
	sel16Bufs       [][]uint16
	preds           []columnarPredScratch
	projCols        []int
	hasUnhandled    bool
	rowsScanned     []uint64
	batches         []uint64
	peakRows        []int
	fullColsDecoded []uint64
}

type colPlanTextAggWorker struct {
	extremes        []colPlanTextExtreme
	aggs            []columnarAggState
	sel16Buf        []uint16
	pred            columnarPredScratch
	freqView        columnbatch.DictFreqView
	mmMinBuf        []byte
	mmMaxBuf        []byte
	rowsScanned     uint64
	batches         uint64
	peakRows        int
	fullColsDecoded uint64
}

func (tw *colPlanTextAggWorker) release() {
	tw.pred.release()
	*tw = colPlanTextAggWorker{}
}

type columnarTextAggCtx struct {
	p            *plan
	e            *Exec
	sc           *fileColumnarScratch
	cp           *colPlanScratch
	cScs         []*CompressedExecScratch
	projCols     []int
	hasUnhandled bool
	workers      []colPlanTextAggWorker
}

type colPlanDistinctShard struct {
	buckets []uint64 // (idx<<40) | (tag<<32) | gen
	gen     uint64
	hashes  []uint64
	offs    []uint32
	lens    []uint32
}

func (s *colPlanDistinctShard) reset() {
	s.gen++
	if s.gen == 0 || s.gen > colPlanDistinctGenMsk {
		clear(s.buckets)
		s.gen = 1
	}
	s.hashes = s.hashes[:0]
	s.offs = s.offs[:0]
	s.lens = s.lens[:0]
}

func (s *colPlanDistinctShard) release() {
	*s = colPlanDistinctShard{}
}

func (s *colPlanDistinctShard) grow(newBuckets int) {
	if cap(s.buckets) < newBuckets {
		s.buckets = make([]uint64, newBuckets)
	} else {
		s.buckets = s.buckets[:newBuckets]
		clear(s.buckets)
	}
	s.gen = 1
	mask := uint64(newBuckets - 1)
	for i, h := range s.hashes {
		slot := h & mask
		for (s.buckets[slot] & colPlanDistinctGenMsk) == s.gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		s.buckets[slot] = s.gen | tag | (uint64(i) << colPlanDistinctIdxSft)
	}
}

func (s *colPlanDistinctShard) add(h uint64, v []byte, arena *[]byte) (ok bool) {
	if len(s.buckets) == 0 {
		s.grow(64)
	} else if (len(s.hashes)+1)*4 > len(s.buckets)*3 {
		s.grow(len(s.buckets) * 2)
	}
	mask := uint64(len(s.buckets) - 1)
	tag := (h >> 56) << colPlanDistinctTagSft
	slot := h & mask
	gen := s.gen
	ar := *arena
	for {
		b := s.buckets[slot]
		if (b & colPlanDistinctGenMsk) != gen {
			break
		}
		if (b & (uint64(0xff) << colPlanDistinctTagSft)) == tag {
			ei := b >> colPlanDistinctIdxSft
			if s.hashes[ei] == h && int(s.lens[ei]) == len(v) {
				off := uint64(s.offs[ei])
				if bytes.Equal(ar[off:off+uint64(len(v))], v) {
					return true
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if len(s.hashes) >= colPlanDistinctMaxIdx {
		return false
	}
	off := len(ar)
	if uint64(off)+uint64(len(v)) > math.MaxUint32 {
		return false
	}
	ar = append(ar, v...)
	*arena = ar
	ei := uint64(len(s.hashes))
	s.hashes = append(s.hashes, h)
	s.offs = append(s.offs, uint32(off))
	s.lens = append(s.lens, uint32(len(v)))
	s.buckets[slot] = gen | tag | (ei << colPlanDistinctIdxSft)
	return true
}

type colPlanDistinctMergeSet struct {
	buckets []uint64 // (idx<<40) | (tag<<32) | gen
	gen     uint64
	hashes  []uint64
	owners  []uint16
	offs    []uint32
	lens    []uint32
}

func (m *colPlanDistinctMergeSet) reset() {
	m.gen++
	if m.gen == 0 || m.gen > colPlanDistinctGenMsk {
		clear(m.buckets)
		m.gen = 1
	}
	m.hashes = m.hashes[:0]
	m.owners = m.owners[:0]
	m.offs = m.offs[:0]
	m.lens = m.lens[:0]
}

func (m *colPlanDistinctMergeSet) grow(newBuckets int) {
	if cap(m.buckets) < newBuckets {
		m.buckets = make([]uint64, newBuckets)
	} else {
		m.buckets = m.buckets[:newBuckets]
		clear(m.buckets)
	}
	m.gen = 1
	mask := uint64(newBuckets - 1)
	for i, h := range m.hashes {
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == m.gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = m.gen | tag | (uint64(i) << colPlanDistinctIdxSft)
	}
}

func (m *colPlanDistinctMergeSet) seedFrom(src *colPlanDistinctShard, owner uint16) bool {
	n := len(src.hashes)
	if n == 0 {
		return true
	}
	if n > colPlanDistinctMaxIdx {
		return false
	}
	need := 64
	for need*3 < n*4 {
		need <<= 1
	}
	if len(m.buckets) < need {
		m.grow(need)
	}
	mask := uint64(len(m.buckets) - 1)
	gen := m.gen
	for i, h := range src.hashes {
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = gen | tag | (uint64(i) << colPlanDistinctIdxSft)
		m.hashes = append(m.hashes, h)
		m.owners = append(m.owners, owner)
		m.offs = append(m.offs, src.offs[i])
		m.lens = append(m.lens, src.lens[i])
	}
	return true
}

func (m *colPlanDistinctMergeSet) addBorrowed(h uint64, owner uint16, off, ln uint32, workers []colPlanDistinctWorker) bool {
	if len(m.buckets) == 0 {
		m.grow(64)
	} else if (len(m.hashes)+1)*4 > len(m.buckets)*3 {
		m.grow(len(m.buckets) * 2)
	}
	mask := uint64(len(m.buckets) - 1)
	tag := (h >> 56) << colPlanDistinctTagSft
	slot := h & mask
	gen := m.gen
	v := workers[owner].arena[uint64(off) : uint64(off)+uint64(ln)]
	for {
		b := m.buckets[slot]
		if (b & colPlanDistinctGenMsk) != gen {
			break
		}
		if (b & (uint64(0xff) << colPlanDistinctTagSft)) == tag {
			ei := b >> colPlanDistinctIdxSft
			if m.hashes[ei] == h && m.lens[ei] == ln {
				ew := m.owners[ei]
				eOff := uint64(m.offs[ei])
				if bytes.Equal(workers[ew].arena[eOff:eOff+uint64(ln)], v) {
					return true
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if len(m.hashes) >= colPlanDistinctMaxIdx {
		return false
	}
	ei := uint64(len(m.hashes))
	m.hashes = append(m.hashes, h)
	m.owners = append(m.owners, owner)
	m.offs = append(m.offs, off)
	m.lens = append(m.lens, ln)
	m.buckets[slot] = gen | tag | (ei << colPlanDistinctIdxSft)
	return true
}

type colPlanDistinctWorker struct {
	shards   [colPlanMaxParts]colPlanDistinctShard
	arena    []byte
	dictView columnbatch.DictLikeView
	freqView columnbatch.DictFreqView
	sel16Buf []uint16
	ok       bool
}

func (dw *colPlanDistinctWorker) reset(numParts int) {
	for p := range numParts {
		dw.shards[p].reset()
	}
	dw.arena = dw.arena[:0]
	dw.ok = true
}

func (dw *colPlanDistinctWorker) release() {
	for p := range dw.shards {
		dw.shards[p].release()
	}
	*dw = colPlanDistinctWorker{}
}

func (dw *colPlanDistinctWorker) addBytes(v []byte, partMask uint64) bool {
	h := colPlanFastBytesHash64(v)
	p := int((h >> 48) & partMask)
	return dw.shards[p].add(h, v, &dw.arena)
}

type columnarCountDistinctCtx struct {
	e        *Exec
	cScs     []*CompressedExecScratch
	workers  []colPlanDistinctWorker
	nWorkers int
	numParts int
	partMask uint64
	col      int
	cols     [1]int
}

type colPlanOrderParState struct {
	workers          int
	outRows          int
	orderCols        []int
	orderDirs        []Direction
	orderDirBuf      [16]Direction
	projSlots        []int
	primCol          int
	primDir          Direction
	primDesc         bool
	primDescMask     uint64
	workLo           int
	workHi           int
	tasks            []colPlanOrderTask
	nextTask         atomic.Int32
	splitLo          int
	splitHi          int
	splitOrigLcp     int
	splitLcp         int
	splitRef         []byte
	splitVerifiedLcp atomic.Int32
	splitShift       uint
	splitHasShort    bool
	splitDiff        atomic.Uint64
	splitOffsets     [256]int32
	splitCounts      [256]int32
	nullOffsets      [64]int32
	workOffsets      [64]int32
	result           *Result
	outByteCols      []int
	outByteDst       [][]byte
	outByteOffs      [][]int
}

type colPlanGroupMergeSet struct {
	buckets   []uint64 // (idx<<40) | (tag<<32) | gen
	gen       uint64
	hashes    []uint64
	owners    []uint16
	srcEntry  []uint32
	counts    []int64
	isNull    []bool
	byteTotal int
	ok        bool
}

func (m *colPlanGroupMergeSet) reset() {
	m.gen++
	if m.gen == 0 || m.gen > colPlanDistinctGenMsk {
		clear(m.buckets)
		m.gen = 1
	}
	m.hashes = m.hashes[:0]
	m.owners = m.owners[:0]
	m.srcEntry = m.srcEntry[:0]
	m.counts = m.counts[:0]
	m.isNull = m.isNull[:0]
	m.byteTotal = 0
	m.ok = true
}

func (m *colPlanGroupMergeSet) grow(newBuckets int) {
	if cap(m.buckets) < newBuckets {
		m.buckets = make([]uint64, newBuckets)
	} else {
		m.buckets = m.buckets[:newBuckets]
		clear(m.buckets)
	}
	m.gen = 1
	mask := uint64(newBuckets - 1)
	for i, h := range m.hashes {
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == m.gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = m.gen | tag | (uint64(i) << colPlanDistinctIdxSft)
	}
}

func (m *colPlanGroupMergeSet) addBorrowed(
	h uint64,
	owner uint16,
	seIdx uint32,
	cnt int64,
	srcNull bool,
	srcGS germanString,
	srcArena []byte,
	srcLen int,
	ws []fileColumnarWorker,
	aggColCount int,
) bool {
	if len(m.buckets) == 0 {
		m.grow(64)
	} else if (len(m.hashes)+1)*4 > len(m.buckets)*3 {
		m.grow(len(m.buckets) * 2)
	}
	mask := uint64(len(m.buckets) - 1)
	tag := (h >> 56) << colPlanDistinctTagSft
	slot := h & mask
	gen := m.gen
	for {
		b := m.buckets[slot]
		if (b & colPlanDistinctGenMsk) != gen {
			break
		}
		if (b & (uint64(0xff) << colPlanDistinctTagSft)) == tag {
			ei := b >> colPlanDistinctIdxSft
			if m.hashes[ei] == h && m.isNull[ei] == srcNull {
				if srcNull {
					m.counts[ei] += cnt
					return true
				}
				ew := m.owners[ei]
				eg := &ws[ew].groups
				ek := &eg.entries[m.srcEntry[ei]]
				if eg.keyStrs[ek.keyStart].Equal(srcGS, eg.arena, srcArena) {
					m.counts[ei] += cnt
					return true
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if len(m.hashes) >= colPlanDistinctMaxIdx {
		return false
	}
	ei := uint64(len(m.hashes))
	m.hashes = append(m.hashes, h)
	m.owners = append(m.owners, owner)
	m.srcEntry = append(m.srcEntry, seIdx)
	m.counts = append(m.counts, cnt)
	m.isNull = append(m.isNull, srcNull)
	if !srcNull {
		m.byteTotal += srcLen
	}
	m.buckets[slot] = gen | tag | (ei << colPlanDistinctIdxSft)
	_ = aggColCount
	return true
}

type colPlanGroupMergeState struct {
	ws         []fileColumnarWorker
	workers    int
	numParts   int
	partShift  uint
	countAggCI int
	partIdx    [][colPlanMaxParts][]uint32
	partOK     []bool
	sets       [colPlanMaxParts]colPlanGroupMergeSet
	rowOff     [colPlanMaxParts]int
	byteOff    [colPlanMaxParts]int
	dstBytes   []byte
	result     *Result
	cols       []planColumn
}

func colPlanGroupScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.grpMerge
	g := &st.ws[wIdx].groups
	parts := &st.partIdx[wIdx]
	for p := range st.numParts {
		parts[p] = parts[p][:0]
	}
	if len(g.entries) == 0 {
		st.partOK[wIdx] = true
		return
	}
	shift := st.partShift
	for ei := range g.entries {
		se := &g.entries[ei]
		kv := &g.keys[se.keyStart]
		if !kv.isNull && kv.typ != columnbatch.TypeBytes {
			st.partOK[wIdx] = false
			return
		}
		p := int(se.hash >> shift)
		parts[p] = append(parts[p], uint32(ei))
	}
	st.partOK[wIdx] = true
}

func (m *colPlanGroupMergeSet) seedFromPart(
	ws []fileColumnarWorker,
	owner uint16,
	idxs []uint32,
	aggCI int,
) bool {
	n := len(idxs)
	if n == 0 {
		return true
	}
	if n > colPlanDistinctMaxIdx {
		return false
	}
	need := 64
	for need*3 < n*4 {
		need <<= 1
	}
	if len(m.buckets) < need {
		m.grow(need)
	}
	mask := uint64(len(m.buckets) - 1)
	gen := m.gen
	g := &ws[owner].groups
	for i, seIdx := range idxs {
		se := &g.entries[seIdx]
		kv := &g.keys[se.keyStart]
		h := se.hash
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = gen | tag | (uint64(i) << colPlanDistinctIdxSft)
		var cnt int64
		if aggCI >= 0 {
			cnt = g.aggs[se.aggStart+aggCI].count
		}
		m.hashes = append(m.hashes, h)
		m.owners = append(m.owners, owner)
		m.srcEntry = append(m.srcEntry, seIdx)
		m.counts = append(m.counts, cnt)
		m.isNull = append(m.isNull, kv.isNull)
		if !kv.isNull {
			m.byteTotal += kv.strLen
		}
	}
	return true
}

func colPlanGroupMergePartFn(cp *colPlanScratch, pi int) {
	st := &cp.grpMerge
	m := &st.sets[pi]
	m.reset()
	ws := st.ws
	aggCI := st.countAggCI
	seeded := false
	for w := range st.workers {
		idxs := st.partIdx[w][pi]
		if len(idxs) == 0 {
			continue
		}
		owner := uint16(w)
		if !seeded {
			if !m.seedFromPart(ws, owner, idxs, aggCI) {
				m.ok = false
				return
			}
			seeded = true
			continue
		}
		g := &ws[w].groups
		for _, seIdx := range idxs {
			se := &g.entries[seIdx]
			kv := &g.keys[se.keyStart]
			var cnt int64
			if aggCI >= 0 {
				cnt = g.aggs[se.aggStart+aggCI].count
			}
			gs := g.keyStrs[se.keyStart]
			if !m.addBorrowed(se.hash, owner, seIdx, cnt, kv.isNull, gs, g.arena, kv.strLen, ws, len(st.cols)) {
				m.ok = false
				return
			}
		}
	}
}

func colPlanGroupEmitPartFn(cp *colPlanScratch, pi int) {
	st := &cp.grpMerge
	m := &st.sets[pi]
	n := len(m.hashes)
	if n == 0 {
		return
	}
	rowBase := st.rowOff[pi]
	at := st.byteOff[pi]
	dst := st.dstBytes
	r := st.result
	ws := st.ws
	for ci, pc := range st.cols {
		cells := r.Columns[ci].Cells
		if pc.agg == aggNone {
			curAt := at
			for i := range n {
				if m.isNull[i] {
					cells[rowBase+i] = nullCell()
					continue
				}
				g := &ws[m.owners[i]].groups
				se := &g.entries[m.srcEntry[i]]
				gs := g.keyStrs[se.keyStart]
				var raw []byte
				var inlineBuf [germanInlineLimit]byte
				if gs.IsInline() {
					raw = gs.AppendTo(inlineBuf[:0], nil)
				} else {
					raw = gs.ArenaBytes(g.arena)
				}
				end := curAt + len(raw)
				copy(dst[curAt:end], raw)
				cells[rowBase+i] = Cell{kind: TypeString, text: byteview.String(dst[curAt:end:end])}
				curAt = end
			}
		} else {
			for i := range n {
				cells[rowBase+i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(m.counts[i])}
			}
		}
	}
}

func (p *plan) tryMergeAndMaterializeSingleBytesCountStar(
	e *Exec,
	sc *fileColumnarScratch,
	ws []fileColumnarWorker,
	workers int,
) (handled bool, err error) {
	if workers <= 1 || workers > 64 || len(p.groupCols) != 1 ||
		len(p.order) != 0 || len(p.groupPostOrder) != 0 || p.hasLimit {
		return false, nil
	}
	countAggCI := -1
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.slot != 0 {
				return false, nil
			}
		case aggCount:
			if pc.value >= 0 {
				return false, nil
			}
			if countAggCI < 0 {
				countAggCI = ci
			}
		default:
			return false, nil
		}
	}
	if len(p.columns) == 0 {
		return false, nil
	}

	cp := &sc.colPlan
	numParts := nextPow2AtMost(workers, colPlanMaxParts)
	partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
	st := &cp.grpMerge
	if cap(st.partIdx) < workers {
		grown := make([][colPlanMaxParts][]uint32, workers)
		copy(grown, st.partIdx[:cap(st.partIdx)])
		st.partIdx = grown
	} else {
		st.partIdx = st.partIdx[:workers]
	}
	if cap(st.partOK) < workers {
		st.partOK = make([]bool, workers)
	} else {
		st.partOK = st.partOK[:workers]
	}
	st.ws = ws
	st.workers = workers
	st.numParts = numParts
	st.partShift = partShift
	st.countAggCI = countAggCI
	st.cols = p.columns

	cp.runParallel(workers, colPlanGroupScatterFn)
	for w := range workers {
		if !st.partOK[w] {
			st.ws = nil
			st.cols = nil
			return false, nil
		}
	}

	cp.runParallel(numParts, colPlanGroupMergePartFn)
	totalRows := 0
	totalBytes := 0
	for pi := range numParts {
		if !st.sets[pi].ok {
			st.ws = nil
			st.cols = nil
			return false, nil
		}
		st.rowOff[pi] = totalRows
		st.byteOff[pi] = totalBytes
		totalRows += len(st.sets[pi].hashes)
		totalBytes += st.sets[pi].byteTotal
	}

	r := &e.Result
	if err := r.prepare(p, totalRows); err != nil {
		st.ws = nil
		st.cols = nil
		return true, err
	}
	if totalRows > 0 {
		r.fileData.resetExact(totalBytes)
		r.unpinVCSDCols()
		st.dstBytes = r.fileData.alloc(totalBytes)
		st.result = r
		cp.runParallel(numParts, colPlanGroupEmitPartFn)
		st.dstBytes = nil
		st.result = nil
	}
	st.ws = nil
	st.cols = nil
	r.RowCount = totalRows
	return true, nil
}

// colPlanScratch owns reusable buffers for zero-JSON full ORDER BY, text
// MIN/MAX, and COUNT(DISTINCT text).
type colPlanScratch struct {
	cols           []colPlanCol
	initialized    bool
	rows           int
	items          []colPlanKeyedRow
	spare          []colPlanKeyedRow
	txtStack       []colPlanTextTask
	textExtremes   []colPlanTextExtreme
	distinctWk     []colPlanDistinctWorker
	distinctMerge  [colPlanMaxParts]colPlanDistinctMergeSet
	distinctOK     [colPlanMaxParts]bool
	distinctCnt    [colPlanMaxParts]int64
	distinctN      int
	distinctP      int
	orderWk        []colPlanOrderWorker
	orderState     colPlanOrderParState
	textAggWk      []colPlanTextAggWorker
	grpMerge       colPlanGroupMergeState
	bytesJoin      colBytesJoinScratch
	vcsdDistinct   colPlanVCSDDistinctState
	vcsdTextAgg    colPlanVCSDTextAggState
	vcsdGroup      colPlanVCSDGroupState
	vcsdOrder      colPlanVCSDOrderState
	fullOrderCtx   columnarFullOrderCtx
	textAggCtx     columnarTextAggCtx
	distinctCtx    columnarCountDistinctCtx
	pool           *colPlanPool
	poolCleanup    runtime.Cleanup
	poolHasCleanup bool
}

func (cs *colPlanScratch) ensureDistinctWorkers(n int) []colPlanDistinctWorker {
	if cap(cs.distinctWk) < n {
		grown := make([]colPlanDistinctWorker, n)
		copy(grown, cs.distinctWk[:cap(cs.distinctWk)])
		cs.distinctWk = grown
	} else {
		cs.distinctWk = cs.distinctWk[:n]
	}
	return cs.distinctWk
}

func (cs *colPlanScratch) ensureOrderWorkers(n int) []colPlanOrderWorker {
	if cap(cs.orderWk) < n {
		grown := make([]colPlanOrderWorker, n)
		copy(grown, cs.orderWk[:cap(cs.orderWk)])
		cs.orderWk = grown
	} else {
		cs.orderWk = cs.orderWk[:n]
	}
	return cs.orderWk
}

func (cs *colPlanScratch) ensureTextAggWorkers(n int) []colPlanTextAggWorker {
	if cap(cs.textAggWk) < n {
		grown := make([]colPlanTextAggWorker, n)
		copy(grown, cs.textAggWk[:cap(cs.textAggWk)])
		cs.textAggWk = grown
	} else {
		cs.textAggWk = cs.textAggWk[:n]
	}
	return cs.textAggWk
}

func (cs *colPlanScratch) release() {
	if cs.poolHasCleanup {
		cs.poolCleanup.Stop()
		cs.poolHasCleanup = false
	}
	if cs.pool != nil {
		cs.pool.stop()
		cs.pool = nil
	}
	for i := range cs.cols {
		cs.cols[i].release()
	}
	dw := cs.distinctWk[:cap(cs.distinctWk)]
	for i := range dw {
		dw[i].release()
	}
	ow := cs.orderWk[:cap(cs.orderWk)]
	for i := range ow {
		ow[i].release()
	}
	tw := cs.textAggWk[:cap(cs.textAggWk)]
	for i := range tw {
		tw[i].release()
	}
	for i := range cs.fullOrderCtx.preds[:cap(cs.fullOrderCtx.preds)] {
		cs.fullOrderCtx.preds[i].release()
	}
	cs.bytesJoin.release()
	*cs = colPlanScratch{}
}

func (cs *colPlanScratch) resetTable(nCols int) {
	if cap(cs.cols) < nCols {
		cs.cols = make([]colPlanCol, nCols)
	} else {
		cs.cols = cs.cols[:nCols]
	}
	cs.initialized = false
	cs.rows = 0
}

func (cs *colPlanScratch) appendBatch(b *columnbatch.Batch, sel []uint16) bool {
	add := b.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	if len(b.Cols) != len(cs.cols) {
		return false
	}
	if !cs.initialized {
		for i := range cs.cols {
			t := b.Cols[i].Type
			if t == columnbatch.TypeDynamic {
				return false
			}
			cs.cols[i].reset(t, b.Cols[i].Scale)
		}
		cs.initialized = true
	}
	baseRow := cs.rows
	if baseRow+add > math.MaxInt32 {
		return false
	}
	for i := range cs.cols {
		if b.Cols[i].Type != cs.cols[i].typ {
			return false
		}
		if !cs.cols[i].appendFromBatch(&b.Cols[i], sel, baseRow) {
			return false
		}
	}
	cs.rows = baseRow + add
	return true
}

// --- Self-contained LCP-skipping 8-byte word-wise MSD radix text sort ---

func colPlanCommonPrefixLen(a, b []byte, from int) int {
	n := min(len(a), len(b))
	i := from
	for i+8 <= n {
		wa := binary.LittleEndian.Uint64(a[i:])
		wb := binary.LittleEndian.Uint64(b[i:])
		if diff := wa ^ wb; diff != 0 {
			return i + bits.TrailingZeros64(diff)/8
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func colPlanLoadBE64(b []byte, off int) uint64 {
	if off >= len(b) {
		return 0
	}
	rem := b[off:]
	if len(rem) >= 8 {
		return binary.BigEndian.Uint64(rem)
	}
	var word uint64
	switch len(rem) {
	case 7:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16 | uint64(rem[6])<<8
	case 6:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16
	case 5:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24
	case 4:
		word = uint64(binary.BigEndian.Uint32(rem)) << 32
	case 3:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40
	case 2:
		word = uint64(binary.BigEndian.Uint16(rem)) << 48
	case 1:
		word = uint64(rem[0]) << 56
	}
	return word
}

func (cs *colPlanScratch) compareOrderRows(rowA, rowB int, orderCols []int, orderDirs []Direction, startKey int) int {
	for i := startKey; i < len(orderCols); i++ {
		slot := orderCols[i]
		if slot < 0 {
			continue
		}
		if c := cs.cols[slot].compareRows(rowA, rowB, orderDirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(rowA, rowB)
}

func (cs *colPlanScratch) sortSmall(items []colPlanKeyedRow, orderCols []int, orderDirs []Direction, startKey int) {
	if len(items) <= 1 {
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		return cs.compareOrderRows(int(a.row), int(b.row), orderCols, orderDirs, startKey)
	})
}

func (cs *colPlanScratch) sortRows(orderCols []int, orderDirs []Direction, keep int) {
	n := cs.rows
	if keep <= 0 || n <= 1 {
		if n == 1 {
			cs.items = growKeepCap(cs.items[:0], 1)
			cs.items[0] = colPlanKeyedRow{row: 0}
		} else {
			cs.items = cs.items[:0]
		}
		return
	}
	if keep > n {
		keep = n
	}
	if cap(cs.items) < n {
		cs.items = make([]colPlanKeyedRow, n)
	} else {
		cs.items = cs.items[:n]
	}
	for i := range n {
		cs.items[i] = colPlanKeyedRow{row: uint32(i)}
	}
	slot0 := orderCols[0]
	if slot0 >= 0 && cs.cols[slot0].typ == columnbatch.TypeBytes {
		cs.sortTextKey(cs.items, orderCols, orderDirs, keep)
		return
	}
	cs.sortSmall(cs.items, orderCols, orderDirs, 0)
}

func (cs *colPlanScratch) sortTextKey(items []colPlanKeyedRow, orderCols []int, orderDirs []Direction, keep int) {
	col := &cs.cols[orderCols[0]]
	dir := orderDirs[0]
	n := len(items)
	if cap(cs.spare) < n {
		cs.spare = make([]colPlanKeyedRow, n)
	} else {
		cs.spare = cs.spare[:n]
	}

	workLo, workHi := 0, n
	nullLo, nullHi := 0, 0
	if col.hasNulls {
		nonNulls, nulls := 0, 0
		for _, item := range items {
			if col.isNull(int(item.row)) {
				nulls++
			} else {
				nonNulls++
			}
		}
		if nulls > 0 {
			if dir.nullsFirst() {
				nullLo, nullHi = 0, nulls
				workLo, workHi = nulls, n
			} else {
				workLo, workHi = 0, nonNulls
				nullLo, nullHi = nonNulls, n
			}
			wAt, nAt := workLo, nullLo
			for _, item := range items {
				if col.isNull(int(item.row)) {
					cs.spare[nAt] = item
					nAt++
				} else {
					cs.spare[wAt] = item
					wAt++
				}
			}
			copy(items, cs.spare[:n])
		}
	}

	if nullHi > nullLo && nullLo < keep {
		cs.sortSmall(items[nullLo:nullHi], orderCols, orderDirs, 1)
	}
	if workHi > workLo && workLo < keep {
		subKeep := min(workHi, keep) - workLo
		if workHi-workLo < colPlanTextRadixMin {
			cs.sortSmall(items[workLo:workHi], orderCols, orderDirs, 0)
		} else {
			cs.sortTextRun(items[workLo:workHi], col, orderCols, orderDirs, subKeep)
		}
	}
}

func (cs *colPlanScratch) sortTextRun(items []colPlanKeyedRow, col *colPlanCol, orderCols []int, orderDirs []Direction, keep int) {
	desc := orderDirs[0].descending()
	var descMask uint64
	if desc {
		descMask = ^uint64(0)
	}
	spare := cs.spare[:len(items)]
	var counts [256]int32
	var offsets [256]int32
	stack := cs.txtStack[:0]
	stack = append(stack, colPlanTextTask{lo: 0, hi: len(items), lcp: 0, step: 8})

	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff := task.lo, task.hi, task.lcp, task.step, task.diff
		if lo >= keep || hi-lo <= 1 {
			continue
		}
		if hi-lo < colPlanTextRadixMin {
			cs.sortSmall(items[lo:hi], orderCols, orderDirs, 0)
			continue
		}
		if step == 8 {
			ref := col.bytesAt(int(items[lo].row))
			cand := colPlanCommonPrefixLen(ref, col.bytesAt(int(items[hi-1].row)), lcp)
			if cand > lcp {
				mid := lo + (hi-lo)/2
				cand = colPlanCommonPrefixLen(ref[:cand], col.bytesAt(int(items[mid].row)), lcp)
				for i := lo + 1; i < hi && cand > lcp; i++ {
					cand = colPlanCommonPrefixLen(ref[:cand], col.bytesAt(int(items[i].row)), lcp)
				}
				lcp = cand
			}
			firstWord := colPlanLoadBE64(ref, lcp) ^ descMask
			items[lo].key = firstWord
			var orDiff uint64
			hasShort := len(ref) <= lcp+8
			for i := lo + 1; i < hi; i++ {
				t := col.bytesAt(int(items[i].row))
				w := colPlanLoadBE64(t, lcp) ^ descMask
				items[i].key = w
				orDiff |= w ^ firstWord
				if len(t) <= lcp+8 {
					hasShort = true
				}
			}
			if orDiff == 0 {
				if !hasShort {
					stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
					continue
				}
				stack = cs.splitTextWordTie(items, spare, col, lo, hi, lcp, desc, keep, orderCols, orderDirs, stack)
				continue
			}
			step = uint8(bits.LeadingZeros64(orDiff) / 8)
			diff = orDiff
		}

		shift := uint(7-step) * 8
		clear(counts[:])
		for i := lo; i < hi; i++ {
			counts[(items[i].key>>shift)&0xff]++
		}
		at := int32(0)
		for b, c := range counts {
			offsets[b] = at
			at += c
		}
		for i := lo; i < hi; i++ {
			b := (items[i].key >> shift) & 0xff
			spare[lo+int(offsets[b])] = items[i]
			offsets[b]++
		}
		subLo := lo
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		var subTasks [256]colPlanTextTask
		nt := 0
		for b := 0; b < 256 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if c > 1 {
				if nextStep < 8 {
					subTasks[nt] = colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff}
					nt++
				} else {
					stack = cs.splitTextWordTie(items, spare, col, subLo, subHi, lcp, desc, keep, orderCols, orderDirs, stack)
				}
			}
			subLo = subHi
		}
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	cs.txtStack = stack[:0]
}

func (cs *colPlanScratch) splitTextWordTie(
	items, spare []colPlanKeyedRow,
	col *colPlanCol,
	lo, hi, lcp int,
	desc bool,
	keep int,
	orderCols []int,
	orderDirs []Direction,
	stack []colPlanTextTask,
) []colPlanTextTask {
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := len(col.bytesAt(int(items[i].row))) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
	}
	at := int32(0)
	if !desc {
		for b := 0; b < 10; b++ {
			offsets[b] = at
			at += counts[b]
		}
	} else {
		for b := 9; b >= 0; b-- {
			offsets[b] = at
			at += counts[b]
		}
	}
	for i := lo; i < hi; i++ {
		rem := len(col.bytesAt(int(items[i].row))) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		spare[lo+int(offsets[rem])] = items[i]
		offsets[rem]++
	}
	subLo := lo
	if !desc {
		for b := 0; b < 10 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				cs.sortSmall(items[subLo:subHi], orderCols, orderDirs, 1)
			}
			subLo = subHi
		}
	} else {
		for b := 9; b >= 0 && subLo < keep; b-- {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				cs.sortSmall(items[subLo:subHi], orderCols, orderDirs, 1)
			}
			subLo = subHi
		}
	}
	return stack
}

// --- 1. Zero-JSON Full ORDER BY over columnbatch.Batch / VerifiedStripe ---

func (p *plan) canRunColumnarFullOrder() bool {
	if len(p.order) == 0 || p.grouped || p.singleRow {
		return false
	}
	if len(p.groupOrders) != 0 || len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	for i := range p.order {
		if p.order[i].value < 0 || p.order[i].sem != semanticDefault {
			return false
		}
	}
	for i := range p.columns {
		if p.columns[i].value < 0 {
			return false
		}
	}
	return p.canEvalColumnarPathsAndWhere()
}

func evalColumnarFullOrderBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*columnarFullOrderCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	cSc := ctx.cScs[wIdx]
	dst := cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	ow := &ctx.cp.orderWk[wIdx]
	var err error
	ctx.sel16Bufs[wIdx], err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, ctx.sel16Bufs[wIdx], &cSc.opScratch, &ctx.rowsScanned[wIdx], &ctx.batches[wIdx], &ctx.peakRows[wIdx], &ctx.fullColsDecoded[wIdx],
		func(b *columnbatch.Batch, sel16 []uint16) error {
			sel16, active, ferr := where.filterColumnar(b, ctx.sc.valToBatch, sel16, &ctx.preds[wIdx])
			if ferr != nil || active == 0 {
				return ferr
			}
			if !ow.appendBatch(b, sel16) {
				return errColumnarNeedFallback
			}
			return nil
		})
	return err
}

func (cp *colPlanScratch) orderColAt(packed uint32, slot int) (*colPlanCol, int) {
	w, local := unpackColPlanRow(packed)
	return &cp.orderWk[w].cols[slot], local
}

func (cp *colPlanScratch) orderBytesAt(packed uint32, slot int) []byte {
	w, local := unpackColPlanRow(packed)
	return cp.orderWk[w].cols[slot].bytesAt(local)
}

func (cp *colPlanScratch) comparePackedOrderRows(rowA, rowB uint32, orderCols []int, orderDirs []Direction, startKey int) int {
	wA, lA := unpackColPlanRow(rowA)
	wB, lB := unpackColPlanRow(rowB)
	colsA := cp.orderWk[wA].cols
	colsB := cp.orderWk[wB].cols
	for i := startKey; i < len(orderCols); i++ {
		slot := orderCols[i]
		if slot < 0 {
			continue
		}
		aNull := colsA[slot].isNull(lA)
		bNull := colsB[slot].isNull(lB)
		if aNull || bNull {
			if c := compareOrderedNulls(aNull, bNull, orderDirs[i]); c != 0 {
				return c
			}
			continue
		}
		var d int
		switch colsA[slot].typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			d = cmp.Compare(colsA[slot].i64[lA], colsB[slot].i64[lB])
		case columnbatch.TypeFloat64:
			d = cmpFloat64PG(colsA[slot].f64[lA], colsB[slot].f64[lB])
		case columnbatch.TypeBool:
			d = cmpBool(colsA[slot].boolAt(lA), colsB[slot].boolAt(lB))
		case columnbatch.TypeBytes:
			d = bytes.Compare(colsA[slot].bytesAt(lA), colsB[slot].bytesAt(lB))
		}
		if c := applyOrderDir(d, orderDirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(rowA, rowB)
}

func (cp *colPlanScratch) sortSmallPacked(items []colPlanKeyedRow, orderCols []int, orderDirs []Direction, startKey int) {
	if len(items) <= 1 {
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		return cp.comparePackedOrderRows(a.row, b.row, orderCols, orderDirs, startKey)
	})
}

func (cp *colPlanScratch) sortTextRunPacked(
	items, spare []colPlanKeyedRow,
	slot int,
	orderCols []int,
	orderDirs []Direction,
	initLcp int,
	initStep uint8,
	initDiff uint64,
	stackBuf []colPlanTextTask,
) []colPlanTextTask {
	desc := orderDirs[0].descending()
	var descMask uint64
	if desc {
		descMask = ^uint64(0)
	}
	var counts [256]int32
	var offsets [256]int32
	stack := stackBuf[:0]
	stack = append(stack, colPlanTextTask{lo: 0, hi: len(items), lcp: initLcp, step: initStep, diff: initDiff})

	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff := task.lo, task.hi, task.lcp, task.step, task.diff
		if hi-lo <= 1 {
			continue
		}
		if hi-lo < colPlanTextRadixMin {
			cp.sortSmallPacked(items[lo:hi], orderCols, orderDirs, 0)
			continue
		}
		if step == 8 {
			ref := cp.orderBytesAt(items[lo].row, slot)
			cand := colPlanCommonPrefixLen(ref, cp.orderBytesAt(items[hi-1].row, slot), lcp)
			if cand > lcp {
				mid := lo + (hi-lo)/2
				cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(items[mid].row, slot), lcp)
				for i := lo + 1; i < hi && cand > lcp; i++ {
					cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(items[i].row, slot), lcp)
				}
				lcp = cand
			}
			firstWord := colPlanLoadBE64(ref, lcp) ^ descMask
			items[lo].key = firstWord
			var orDiff uint64
			hasShort := len(ref) <= lcp+8
			for i := lo + 1; i < hi; i++ {
				t := cp.orderBytesAt(items[i].row, slot)
				w := colPlanLoadBE64(t, lcp) ^ descMask
				items[i].key = w
				orDiff |= w ^ firstWord
				if len(t) <= lcp+8 {
					hasShort = true
				}
			}
			if orDiff == 0 {
				if !hasShort {
					stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
					continue
				}
				stack = cp.splitTextWordTiePacked(items, spare, slot, lo, hi, lcp, desc, orderCols, orderDirs, stack)
				continue
			}
			step = uint8(bits.LeadingZeros64(orDiff) / 8)
			diff = orDiff
		}

		shift := uint(7-step) * 8
		clear(counts[:])
		for i := lo; i < hi; i++ {
			counts[(items[i].key>>shift)&0xff]++
		}
		at := int32(0)
		for b, c := range counts {
			offsets[b] = at
			at += c
		}
		for i := lo; i < hi; i++ {
			b := (items[i].key >> shift) & 0xff
			spare[lo+int(offsets[b])] = items[i]
			offsets[b]++
		}
		subLo := lo
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		var subTasks [256]colPlanTextTask
		nt := 0
		for b := 0; b < 256; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if c > 1 {
				if nextStep < 8 {
					subTasks[nt] = colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff}
					nt++
				} else {
					stack = cp.splitTextWordTiePacked(items, spare, slot, subLo, subHi, lcp, desc, orderCols, orderDirs, stack)
				}
			}
			subLo = subHi
		}
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	return stack[:0]
}

func (cp *colPlanScratch) splitTextWordTiePacked(
	items, spare []colPlanKeyedRow,
	slot, lo, hi, lcp int,
	desc bool,
	orderCols []int,
	orderDirs []Direction,
	stack []colPlanTextTask,
) []colPlanTextTask {
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := len(cp.orderBytesAt(items[i].row, slot)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
	}
	at := int32(0)
	if !desc {
		for b := 0; b < 10; b++ {
			offsets[b] = at
			at += counts[b]
		}
	} else {
		for b := 9; b >= 0; b-- {
			offsets[b] = at
			at += counts[b]
		}
	}
	for i := lo; i < hi; i++ {
		rem := len(cp.orderBytesAt(items[i].row, slot)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		spare[lo+int(offsets[rem])] = items[i]
		offsets[rem]++
	}
	subLo := lo
	if !desc {
		for b := 0; b < 10; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				cp.sortSmallPacked(items[subLo:subHi], orderCols, orderDirs, 1)
			}
			subLo = subHi
		}
	} else {
		for b := 9; b >= 0; b-- {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				cp.sortSmallPacked(items[subLo:subHi], orderCols, orderDirs, 1)
			}
			subLo = subHi
		}
	}
	return stack
}

func colPlanOrderCountNullsFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	ow := &cp.orderWk[wIdx]
	if ow.rows == 0 || !ow.cols[st.primCol].hasNulls {
		ow.nullCount = 0
		return
	}
	col := &ow.cols[st.primCol]
	nc := 0
	for r := range ow.rows {
		if col.isNull(r) {
			nc++
		}
	}
	ow.nullCount = nc
}

func colPlanOrderScatterInitialFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	ow := &cp.orderWk[wIdx]
	if ow.rows == 0 {
		return
	}
	col := &ow.cols[st.primCol]
	nAt := int(st.nullOffsets[wIdx])
	wAt := int(st.workOffsets[wIdx])
	items := cp.items
	if !col.hasNulls {
		for r := range ow.rows {
			items[wAt] = colPlanKeyedRow{row: packColPlanRow(wIdx, r)}
			wAt++
		}
		return
	}
	for r := range ow.rows {
		packed := packColPlanRow(wIdx, r)
		if col.isNull(r) {
			items[nAt] = colPlanKeyedRow{row: packed}
			nAt++
		} else {
			items[wAt] = colPlanKeyedRow{row: packed}
			wAt++
		}
	}
}

func colPlanOrderSplitVerifyLcpFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	ref := st.splitRef
	origLcp := st.splitOrigLcp
	cand := st.splitLcp
	slot := st.primCol
	items := cp.items
	for i := a; i < b && cand > origLcp; i++ {
		cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(items[i].row, slot), origLcp)
	}
	if cand < st.splitLcp {
		for {
			cur := int(st.splitVerifiedLcp.Load())
			if cand >= cur || st.splitVerifiedLcp.CompareAndSwap(int32(cur), int32(cand)) {
				break
			}
		}
	}
}

func colPlanOrderSplitLoadFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	items := cp.items
	slot := st.primCol
	lcp := st.splitLcp
	descMask := st.primDescMask
	first := colPlanLoadBE64(cp.orderBytesAt(items[lo].row, slot), lcp) ^ descMask
	var localDiff uint64
	for i := a; i < b; i++ {
		w := colPlanLoadBE64(cp.orderBytesAt(items[i].row, slot), lcp) ^ descMask
		items[i].key = w
		localDiff |= w ^ first
	}
	if localDiff != 0 {
		for {
			cur := st.splitDiff.Load()
			next := cur | localDiff
			if next == cur || st.splitDiff.CompareAndSwap(cur, next) {
				break
			}
		}
	}
}

func colPlanOrderSplitHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	hist := &cp.orderWk[wIdx].hists
	clear(hist[:])
	if a >= b {
		return
	}
	items := cp.items
	shift := st.splitShift
	for i := a; i < b; i++ {
		hist[(items[i].key>>shift)&0xff]++
	}
}

func colPlanOrderSplitScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	items := cp.items
	spare := cp.spare
	shift := st.splitShift
	var offs [256]int32
	for bv := range 256 {
		o := st.splitOffsets[bv]
		for w := range wIdx {
			o += cp.orderWk[w].hists[bv]
		}
		offs[bv] = o
	}
	for i := a; i < b; i++ {
		item := items[i]
		bv := (item.key >> shift) & 0xff
		spare[lo+int(offs[bv])] = item
		offs[bv]++
	}
}

func colPlanOrderCopyBackFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a < b {
		copy(cp.items[a:b], cp.spare[a:b])
	}
}

func colPlanOrderSortTasksFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	tasks := st.tasks
	ow := &cp.orderWk[wIdx]
	stack := ow.txtStack[:0]
	for {
		ti := int(st.nextTask.Add(1) - 1)
		if ti >= len(tasks) {
			break
		}
		t := tasks[ti]
		if t.hi-t.lo <= 1 {
			continue
		}
		stack = cp.sortTextRunPacked(
			cp.items[t.lo:t.hi], cp.spare[t.lo:t.hi],
			st.primCol, st.orderCols, st.orderDirs,
			t.lcp, t.step, t.diff, stack,
		)
	}
	ow.txtStack = stack[:0]
}

func colPlanOrderMeasureBytesFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	outRows := st.outRows
	chunk := (outRows + st.workers - 1) / st.workers
	lo := wIdx * chunk
	hi := min(outRows, lo+chunk)
	ow := &cp.orderWk[wIdx]
	totals := ow.byteTotals[:len(st.outByteCols)]
	clear(totals)
	if lo >= hi {
		return
	}
	items := cp.items
	for bi, ci := range st.outByteCols {
		slot := st.projSlots[ci]
		var sum int
		for outIdx := lo; outIdx < hi; outIdx++ {
			w, lr := unpackColPlanRow(items[outIdx].row)
			col := &cp.orderWk[w].cols[slot]
			if !col.isNull(lr) {
				sum += int(col.byteLen[lr])
			}
		}
		totals[bi] = sum
	}
}

func colPlanOrderEmitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	outRows := st.outRows
	chunk := (outRows + st.workers - 1) / st.workers
	lo := wIdx * chunk
	hi := min(outRows, lo+chunk)
	if lo >= hi {
		return
	}
	items := cp.items
	r := st.result
	ow := &cp.orderWk[wIdx]
	byteIdx := 0
	for ci := range r.Columns {
		slot := st.projSlots[ci]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for outIdx := lo; outIdx < hi; outIdx++ {
				cells[outIdx] = nullCell()
			}
			continue
		}
		typ := cp.orderWk[0].cols[slot].typ
		if typ == columnbatch.TypeBytes {
			dst := st.outByteDst[byteIdx]
			at := ow.byteOffsets[byteIdx]
			byteIdx++
			for outIdx := lo; outIdx < hi; outIdx++ {
				w, lr := unpackColPlanRow(items[outIdx].row)
				col := &cp.orderWk[w].cols[slot]
				if col.isNull(lr) {
					cells[outIdx] = nullCell()
					continue
				}
				raw := col.bytesAt(lr)
				end := at + len(raw)
				copy(dst[at:end], raw)
				cells[outIdx] = Cell{kind: TypeString, text: byteview.String(dst[at:end:end])}
				at = end
			}
			continue
		}
		for outIdx := lo; outIdx < hi; outIdx++ {
			w, lr := unpackColPlanRow(items[outIdx].row)
			col := &cp.orderWk[w].cols[slot]
			if col.isNull(lr) {
				cells[outIdx] = nullCell()
				continue
			}
			switch typ {
			case columnbatch.TypeInt64:
				cells[outIdx] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(col.i64[lr])}
			case columnbatch.TypeFloat64:
				cells[outIdx] = Cell{kind: TypeNumber, word: math.Float64bits(col.f64[lr])}
			case columnbatch.TypeBool:
				cells[outIdx] = columnarBoolCell(col.boolAt(lr))
			}
		}
	}
}

func (cp *colPlanScratch) sortOrderParallel(workers, totalRows int, orderCols []int, orderDirs []Direction) {
	if cap(cp.items) < totalRows {
		cp.items = make([]colPlanKeyedRow, totalRows)
	} else {
		cp.items = cp.items[:totalRows]
	}
	if cap(cp.spare) < totalRows {
		cp.spare = make([]colPlanKeyedRow, totalRows)
	} else {
		cp.spare = cp.spare[:totalRows]
	}
	st := &cp.orderState
	st.workers = workers
	st.orderCols = orderCols
	st.orderDirs = orderDirs
	st.primCol = orderCols[0]
	st.primDir = orderDirs[0]
	st.primDesc = st.primDir.descending()
	st.primDescMask = 0
	if st.primDesc {
		st.primDescMask = ^uint64(0)
	}
	anyNulls := false
	for w := range workers {
		if cp.orderWk[w].rows > 0 && cp.orderWk[w].cols[st.primCol].hasNulls {
			anyNulls = true
			break
		}
	}
	if anyNulls {
		cp.runParallel(workers, colPlanOrderCountNullsFn)
	} else {
		for w := range workers {
			cp.orderWk[w].nullCount = 0
		}
	}

	totalNulls := 0
	for w := range workers {
		totalNulls += cp.orderWk[w].nullCount
	}
	nonNulls := totalRows - totalNulls
	nullLo, nullHi, workLo, workHi := 0, 0, 0, nonNulls
	if totalNulls > 0 {
		if st.primDir.nullsFirst() {
			nullLo, nullHi = 0, totalNulls
			workLo, workHi = totalNulls, totalRows
		} else {
			workLo, workHi = 0, nonNulls
			nullLo, nullHi = nonNulls, totalRows
		}
	}
	nAt, wAt := int32(nullLo), int32(workLo)
	for w := range workers {
		st.nullOffsets[w] = nAt
		st.workOffsets[w] = wAt
		nc := cp.orderWk[w].nullCount
		nAt += int32(nc)
		wAt += int32(cp.orderWk[w].rows - nc)
	}
	cp.runParallel(workers, colPlanOrderScatterInitialFn)

	if nullHi > nullLo {
		cp.sortSmallPacked(cp.items[nullLo:nullHi], orderCols, orderDirs, 1)
	}
	if workHi-workLo <= 1 {
		return
	}
	st.workLo, st.workHi = workLo, workHi
	tasks := st.tasks[:0]
	tasks = append(tasks, colPlanOrderTask{lo: workLo, hi: workHi, lcp: 0, step: 8})
	splitThresh := max(4096, nonNulls/(workers*2))
	maxTasks := min(256, max(64, workers*4))
	for len(tasks) < maxTasks {
		best := -1
		bestLen := splitThresh
		for i := range tasks {
			t := tasks[i]
			if t.hi-t.lo > bestLen {
				bestLen = t.hi - t.lo
				best = i
			}
		}
		if best < 0 {
			break
		}
		t := tasks[best]
		tasks = append(tasks[:best], tasks[best+1:]...)
		lcp, step, diff, okSplit := cp.splitOrderTaskParallel(workers, t)
		if !okSplit {
			// Cannot split further cleanly; leave as single task (sorted by worker).
			tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: lcp, step: 8})
			break
		}
		shift := uint(7-step) * 8
		clear(st.splitCounts[:])
		for w := range workers {
			for b := range 256 {
				st.splitCounts[b] += cp.orderWk[w].hists[b]
			}
		}
		var at int32
		for b, c := range st.splitCounts {
			st.splitOffsets[b] = at
			at += c
		}
		st.splitShift = shift
		cp.runParallel(workers, colPlanOrderSplitScatterFn)
		cp.runParallel(workers, colPlanOrderCopyBackFn)

		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		subLo := t.lo
		for b := range 256 {
			c := int(st.splitCounts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if c > 1 {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff})
			}
			subLo = subHi
		}
	}
	// Largest tasks first for optimal work stealing tail latency.
	slices.SortFunc(tasks, func(a, b colPlanOrderTask) int {
		return cmp.Compare(b.hi-b.lo, a.hi-a.lo)
	})
	st.tasks = tasks
	st.nextTask.Store(0)
	cp.runParallel(workers, colPlanOrderSortTasksFn)
	st.orderCols = nil
	st.orderDirs = nil
}

func (cp *colPlanScratch) splitOrderTaskParallel(workers int, t colPlanOrderTask) (lcp int, step uint8, diff uint64, ok bool) {
	st := &cp.orderState
	lo, hi := t.lo, t.hi
	lcp = t.lcp
	step = t.step
	diff = t.diff
	slot := st.primCol
	if step == 8 {
		// Sample 64 evenly-spaced rows for candidate LCP, then verify exactly
		// across all rows in parallel so we never skip a differing byte.
		ref := cp.orderBytesAt(cp.items[lo].row, slot)
		cand := len(ref)
		stride := max(1, (hi-lo)/64)
		for i := lo + stride; i < hi && cand > lcp; i += stride {
			cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(cp.items[i].row, slot), lcp)
		}
		if cand > lcp {
			st.splitLo, st.splitHi = lo, hi
			st.splitOrigLcp, st.splitLcp = lcp, cand
			st.splitRef = ref[:cand]
			st.splitVerifiedLcp.Store(int32(cand))
			cp.runParallel(workers, colPlanOrderSplitVerifyLcpFn)
			lcp = int(st.splitVerifiedLcp.Load())
			st.splitRef = nil
		}
		st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
		st.splitDiff.Store(0)
		cp.runParallel(workers, colPlanOrderSplitLoadFn)
		orDiff := st.splitDiff.Load()
		if orDiff == 0 {
			// Fall back to sequential word-tie or deeper lcp.
			return lcp, 8, 0, false
		}
		step = uint8(bits.LeadingZeros64(orDiff) / 8)
		diff = orDiff
	}
	st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
	st.splitShift = uint(7-step) * 8
	cp.runParallel(workers, colPlanOrderSplitHistFn)
	return lcp, step, diff, true
}

func (cp *colPlanScratch) materializeOrderParallel(r *Result, workers, outRows int, projSlots []int) bool {
	if outRows < 16384 || workers <= 1 {
		return false
	}
	for _, slot := range projSlots {
		if slot < 0 {
			continue
		}
		if cp.orderWk[0].cols[slot].typ == columnbatch.TypeDecimal {
			return false
		}
	}
	st := &cp.orderState
	st.workers = workers
	st.outRows = outRows
	st.projSlots = projSlots
	st.result = r
	st.outByteCols = st.outByteCols[:0]
	for ci, slot := range projSlots {
		if slot >= 0 && cp.orderWk[0].cols[slot].typ == columnbatch.TypeBytes {
			st.outByteCols = append(st.outByteCols, ci)
		}
	}
	nByteCols := len(st.outByteCols)
	if nByteCols > 0 {
		for w := range workers {
			ow := &cp.orderWk[w]
			if cap(ow.byteTotals) < nByteCols {
				ow.byteTotals = make([]int, nByteCols)
			} else {
				ow.byteTotals = ow.byteTotals[:nByteCols]
			}
			if cap(ow.byteOffsets) < nByteCols {
				ow.byteOffsets = make([]int, nByteCols)
			} else {
				ow.byteOffsets = ow.byteOffsets[:nByteCols]
			}
		}
		cp.runParallel(workers, colPlanOrderMeasureBytesFn)
		if cap(st.outByteDst) < nByteCols {
			st.outByteDst = make([][]byte, nByteCols)
		} else {
			st.outByteDst = st.outByteDst[:nByteCols]
		}
		totalAll := 0
		for bi := range nByteCols {
			for w := range workers {
				totalAll += cp.orderWk[w].byteTotals[bi]
			}
		}
		r.fileData.resetExact(totalAll)
		r.unpinVCSDCols()
		for bi := range nByteCols {
			colTotal := 0
			for w := range workers {
				cp.orderWk[w].byteOffsets[bi] = colTotal
				colTotal += cp.orderWk[w].byteTotals[bi]
			}
			st.outByteDst[bi] = r.fileData.alloc(colTotal)
		}
	}
	cp.runParallel(workers, colPlanOrderEmitFn)
	st.result = nil
	st.orderCols = nil
	st.orderDirs = nil
	st.projSlots = nil
	clear(st.outByteDst)
	r.RowCount = outRows
	return true
}

func (p *plan) runColumnarFullOrder(
	e *Exec,
	snaps []*durable.Snapshot,
	isWide bool,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(projCols) == 0 {
		return false, nil
	}
	if handled, err := p.tryRunColumnarFullOrderVCSD(e, snaps, projCols, preds, hasUnhandled, sc, stats); handled || err != nil {
		return handled, err
	}
	cp := &sc.colPlan
	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	if workers > 64 {
		workers = 64
	}
	owSlice := cp.ensureOrderWorkers(workers)
	for w := range workers {
		owSlice[w].resetTable(len(projCols))
	}

	var (
		cs          CompressedExecStats
		scanErr     error
		rowsScanned uint64
		batches     uint64
		peakRows    int
	)
	cScs := sc.ensureCompressedWorkers(workers)
	ctx := &cp.fullOrderCtx
	if cap(ctx.sel16Bufs) < workers {
		ctx.sel16Bufs = make([][]uint16, workers)
	} else {
		ctx.sel16Bufs = ctx.sel16Bufs[:workers]
	}
	if cap(ctx.preds) < workers {
		grown := make([]columnarPredScratch, workers)
		copy(grown, ctx.preds[:cap(ctx.preds)])
		ctx.preds = grown
	} else {
		ctx.preds = ctx.preds[:workers]
	}
	if cap(ctx.rowsScanned) < workers {
		ctx.rowsScanned = make([]uint64, workers)
		ctx.batches = make([]uint64, workers)
		ctx.peakRows = make([]int, workers)
		ctx.fullColsDecoded = make([]uint64, workers)
	} else {
		ctx.rowsScanned = ctx.rowsScanned[:workers]
		ctx.batches = ctx.batches[:workers]
		ctx.peakRows = ctx.peakRows[:workers]
		ctx.fullColsDecoded = ctx.fullColsDecoded[:workers]
	}
	clear(ctx.rowsScanned)
	clear(ctx.batches)
	clear(ctx.peakRows)
	clear(ctx.fullColsDecoded)
	ctx.p = p
	ctx.e = e
	ctx.sc = sc
	ctx.cp = cp
	ctx.cScs = cScs
	ctx.projCols = projCols
	ctx.hasUnhandled = hasUnhandled
	cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalColumnarFullOrderBlock)
	for w := range workers {
		rowsScanned += ctx.rowsScanned[w]
		batches += ctx.batches[w]
		if ctx.peakRows[w] > peakRows {
			peakRows = ctx.peakRows[w]
		}
		cs.FullColumnsDecoded += ctx.fullColsDecoded[w]
	}
	ctx.p, ctx.e, ctx.sc, ctx.cp, ctx.cScs, ctx.projCols = nil, nil, nil, nil, nil, nil
	_ = rowsScanned
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	totalRows := 0
	for w := range workers {
		totalRows += owSlice[w].rows
	}
	outRows := totalRows
	if p.hasLimit {
		if p.limit <= 0 {
			outRows = 0
		} else if p.limit < outRows {
			outRows = p.limit
		}
	}
	if outRows > 0 {
		orderCols, projSlots := p.fillTopNSlots(sc)
		var orderDirs []Direction
		if len(p.order) <= len(cp.orderState.orderDirBuf) {
			orderDirs = cp.orderState.orderDirBuf[:len(p.order)]
		} else {
			orderDirs = make([]Direction, len(p.order))
		}
		for i := range p.order {
			orderDirs[i] = p.order[i].dir
		}

		if workers > 1 && totalRows >= 4096 &&
			orderCols[0] >= 0 && firstOrderWorkerColType(owSlice[:workers], orderCols[0]) == columnbatch.TypeBytes {
			// Ensure worker 0 holds schema info (may have 0 rows on skewed split).
			firstNonEmpty := -1
			for w := range workers {
				if owSlice[w].rows > 0 {
					firstNonEmpty = w
					break
				}
			}
			if firstNonEmpty > 0 {
				owSlice[0], owSlice[firstNonEmpty] = owSlice[firstNonEmpty], owSlice[0]
			}
			cp.sortOrderParallel(workers, totalRows, orderCols, orderDirs)
			r := &e.Result
			if err := r.prepare(p, outRows); err != nil {
				return true, err
			}
			if !cp.materializeOrderParallel(r, workers, outRows, projSlots) {
				items := cp.items[:outRows]
				for ci := range p.columns {
					slot := projSlots[ci]
					cells := r.Columns[ci].Cells
					if slot < 0 {
						for outIdx := range outRows {
							cells[outIdx] = nullCell()
						}
						continue
					}
					for outIdx, item := range items {
						col, lr := cp.orderColAt(item.row, slot)
						cells[outIdx] = col.cellAt(lr, r)
					}
				}
				r.RowCount = outRows
			}
		} else {
			// Single-worker or non-bytes primary order key: gather into cp.cols.
			if workers == 1 {
				cp.cols, owSlice[0].cols = owSlice[0].cols, cp.cols
				cp.initialized = owSlice[0].initialized
				cp.rows = owSlice[0].rows
			} else {
				cp.resetTable(len(projCols))
				cp.initialized = false
				for w := range workers {
					ow := &owSlice[w]
					if ow.rows == 0 {
						continue
					}
					if !cp.initialized {
						for ci := range ow.cols {
							cp.cols[ci].reset(ow.cols[ci].typ, ow.cols[ci].scale)
						}
						cp.initialized = true
					}
					cp.appendOrderWorkerCols(ow)
				}
			}
			cp.sortRows(orderCols, orderDirs, outRows)
			r := &e.Result
			if err := r.prepare(p, outRows); err != nil {
				return true, err
			}
			items := cp.items[:outRows]
			for ci := range p.columns {
				slot := projSlots[ci]
				cells := r.Columns[ci].Cells
				if slot < 0 {
					for outIdx := range outRows {
						cells[outIdx] = nullCell()
					}
					continue
				}
				col := &cp.cols[slot]
				for outIdx, item := range items {
					cells[outIdx] = col.cellAt(int(item.row), r)
				}
			}
			r.RowCount = outRows
			if workers == 1 {
				owSlice[0].cols, cp.cols = cp.cols, owSlice[0].cols
			}
		}
	} else {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
	}

	stats.ProjectedRows = uint64(outRows)
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), batches, peakRows)
	return true, nil
}

func firstOrderWorkerColType(ows []colPlanOrderWorker, slot int) columnbatch.ColType {
	for i := range ows {
		if ows[i].initialized && ows[i].rows > 0 {
			return ows[i].cols[slot].typ
		}
	}
	return columnbatch.TypeDynamic
}

func (cp *colPlanScratch) appendOrderWorkerCols(ow *colPlanOrderWorker) {
	baseRow := cp.rows
	add := ow.rows
	for i := range cp.cols {
		dst := &cp.cols[i]
		src := &ow.cols[i]
		if src.hasNulls {
			dst.hasNulls = true
			dst.ensureNullWords(baseRow + add)
			for r := range add {
				if src.isNull(r) {
					dst.nulls[(baseRow+r)>>6] |= uint64(1) << uint((baseRow+r)&63)
				}
			}
		} else if dst.hasNulls {
			dst.ensureNullWords(baseRow + add)
		}
		switch src.typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			dst.i64 = append(dst.i64, src.i64...)
		case columnbatch.TypeFloat64:
			dst.f64 = append(dst.f64, src.f64...)
		case columnbatch.TypeBool:
			dst.ensureBoolWords(baseRow + add)
			for r := range add {
				if src.boolAt(r) {
					dst.bools[(baseRow+r)>>6] |= uint64(1) << uint((baseRow+r)&63)
				}
			}
		case columnbatch.TypeBytes:
			baseOff := uint32(len(dst.arena))
			dst.arena = append(dst.arena, src.arena...)
			dst.byteLen = append(dst.byteLen, src.byteLen...)
			for _, off := range src.byteOff {
				dst.byteOff = append(dst.byteOff, baseOff+off)
			}
		}
	}
	cp.rows = baseRow + add
}

// --- 2. Zero-JSON Single-Row MIN(text) / MAX(text) ---

func (p *plan) hasColumnarTextExtreme() bool {
	if !p.singleRow || len(p.columns) == 0 {
		return false
	}
	hasText := false
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
		case aggSum, aggAvg:
			if pc.num < 0 {
				return false
			}
		case aggMin, aggMax:
			if pc.num < 0 {
				if pc.value < 0 {
					return false
				}
				hasText = true
			}
		default:
			return false
		}
	}
	return hasText
}

func (p *plan) accumulateColumnarSingleRowTextBatch(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	aggs []columnarAggState,
	textEx []colPlanTextExtreme,
	where *compiledPredicate,
	pred *columnarPredScratch,
	sel []uint16,
) error {
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	for ci, pc := range p.columns {
		st := &aggs[ci]
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				st.count += int64(active)
			} else if slot := sc.valToBatch[pc.value]; slot >= 0 {
				st.count += columnbatch.CountNonNull(&b.Cols[slot], sel)
			}
		case aggSum, aggAvg:
			if pc.num < 0 {
				return errColumnarNeedFallback
			}
			if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
				return errColumnarNeedFallback
			}
		case aggMin, aggMax:
			if pc.num >= 0 {
				if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
					return errColumnarNeedFallback
				}
				continue
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			if col.Type != columnbatch.TypeBytes {
				return errColumnarNeedFallback
			}
			te := &textEx[ci]
			if sel == nil {
				for row := 0; row < col.Rows; row++ {
					if col.IsNull(row) {
						continue
					}
					v := col.Bytes(row)
					if pc.agg == aggMin {
						te.updateMin(v)
					} else {
						te.updateMax(v)
					}
				}
			} else {
				for _, rIdx := range sel {
					row := int(rIdx)
					if col.IsNull(row) {
						continue
					}
					v := col.Bytes(row)
					if pc.agg == aggMin {
						te.updateMin(v)
					} else {
						te.updateMax(v)
					}
				}
			}
		}
	}
	return nil
}

func (p *plan) tryEvalTextMinMaxStripeFast(
	sc *fileColumnarScratch,
	tw *colPlanTextAggWorker,
	cSc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	projCols []int,
	sel []uint32,
	hasSel bool,
) bool {
	for _, pc := range p.columns {
		if (pc.agg != aggMin && pc.agg != aggMax) || pc.num >= 0 {
			return false
		}
	}
	for _, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		if slot < 0 || slot >= len(projCols) {
			return false
		}
		physCol := projCols[slot]
		enc, colType, _, allNull, _, ok := vs.ColLayout(physCol)
		if !ok || colType != columnbatch.TypeBytes {
			return false
		}
		if allNull {
			continue
		}
		if hasSel && enc != columnbatch.EncDict && enc != columnbatch.EncRLE && enc != columnbatch.EncConst {
			return false
		}
		if !hasSel && enc != columnbatch.EncDict && enc != columnbatch.EncRLE && enc != columnbatch.EncConst &&
			enc != columnbatch.EncRaw && enc != columnbatch.EncUUID && enc != columnbatch.EncTemplate {
			return false
		}
	}
	if !hasSel {
		lastCol := -1
		lastFound := false
		for ci, pc := range p.columns {
			slot := sc.valToBatch[pc.value]
			physCol := projCols[slot]
			_, _, _, allNull, _, _ := vs.ColLayout(physCol)
			if allNull {
				continue
			}
			var found bool
			if physCol == lastCol {
				found = lastFound
			} else {
				var (
					minOut []byte
					maxOut []byte
					okMM   bool
					merr   error
				)
				minOut, maxOut, found, okMM, merr = vs.MinMaxEncodedBytes(physCol, tw.mmMinBuf, tw.mmMaxBuf, &cSc.opScratch)
				tw.mmMinBuf = minOut
				tw.mmMaxBuf = maxOut
				if merr != nil || !okMM {
					return false
				}
				lastCol = physCol
				lastFound = found
			}
			if !found {
				continue
			}
			te := &tw.extremes[ci]
			if pc.agg == aggMin {
				te.updateMin(tw.mmMinBuf)
			} else {
				te.updateMax(tw.mmMaxBuf)
			}
		}
		return true
	}
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		physCol := projCols[slot]
		_, _, _, allNull, _, _ := vs.ColLayout(physCol)
		if allNull {
			continue
		}
		okFreq, ferr := vs.AccumulateDictCodeFreq(physCol, sel, true, &tw.freqView, &cSc.opScratch)
		if ferr != nil || !okFreq {
			tw.freqView.DictLikeView = columnbatch.DictLikeView{}
			return false
		}
		te := &tw.extremes[ci]
		for _, code := range tw.freqView.Touched {
			v := tw.freqView.BytesAt(code)
			if pc.agg == aggMin {
				te.updateMin(v)
			} else {
				te.updateMax(v)
			}
		}
		tw.freqView.DictLikeView = columnbatch.DictLikeView{}
	}
	return true
}

func (p *plan) canSkipWideBlockForTextExtremes(
	sm columnbatch.WideSkipView,
	sc *fileColumnarScratch,
	projCols []int,
	extremes []colPlanTextExtreme,
) bool {
	if !sm.Valid() {
		return false
	}
	for ci, pc := range p.columns {
		if (pc.agg != aggMin && pc.agg != aggMax) || pc.num >= 0 {
			return false
		}
		slot := sc.valToBatch[pc.value]
		if slot < 0 || slot >= len(projCols) {
			return false
		}
		minB, maxB, maxTrunc, allNull, ok := sm.BytesMinMax(projCols[slot])
		if !ok {
			return false
		}
		if allNull {
			continue
		}
		te := &extremes[ci]
		if pc.agg == aggMin {
			if !te.hasMin || bytes.Compare(minB, te.minBuf) < 0 {
				return false
			}
		} else {
			if !te.hasMax || maxTrunc || bytes.Compare(maxB, te.maxBuf) > 0 {
				return false
			}
		}
	}
	return true
}

func evalColumnarTextAggBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*columnarTextAggCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	tw := &ctx.workers[wIdx]
	cSc := ctx.cScs[wIdx]
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	if where == nil && ctx.p.tryEvalTextMinMaxStripeFast(ctx.sc, tw, cSc, vs, ctx.projCols, sel, hasSel) {
		tw.batches++
		return nil
	}
	dst := cSc.ensureDecodeBatch()
	var err error
	tw.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, tw.sel16Buf, &cSc.opScratch, &tw.rowsScanned, &tw.batches, &tw.peakRows, &tw.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			return ctx.p.accumulateColumnarSingleRowTextBatch(ctx.sc, b, tw.aggs, tw.extremes, where, &tw.pred, sel16)
		})
	return err
}

func (p *plan) runColumnarSingleRowTextAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	isWide bool,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	if handled, err := p.tryRunColumnarSingleRowTextAggVCSD(e, snaps, projCols, preds, hasUnhandled, sc, stats); handled || err != nil {
		return handled, err
	}
	cp := &sc.colPlan
	if cap(cp.textExtremes) < len(p.columns) {
		cp.textExtremes = make([]colPlanTextExtreme, len(p.columns))
	} else {
		cp.textExtremes = cp.textExtremes[:len(p.columns)]
	}
	for i := range cp.textExtremes {
		cp.textExtremes[i].reset()
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)

	var (
		cs          CompressedExecStats
		scanErr     error
		rowsScanned uint64
		batches     uint64
		peakRows    int
	)
	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	if workers > 64 {
		workers = 64
	}
	tws := cp.ensureTextAggWorkers(workers)
	for w := range workers {
		tw := &tws[w]
		if cap(tw.extremes) < len(p.columns) {
			tw.extremes = make([]colPlanTextExtreme, len(p.columns))
		} else {
			tw.extremes = tw.extremes[:len(p.columns)]
		}
		for i := range tw.extremes {
			tw.extremes[i].reset()
		}
		tw.aggs = p.resetColumnarAggs(tw.aggs)
		tw.rowsScanned = 0
		tw.batches = 0
		tw.peakRows = 0
		tw.fullColsDecoded = 0
	}
	cScs := sc.ensureCompressedWorkers(workers)
	ctx := &cp.textAggCtx
	*ctx = columnarTextAggCtx{
		p:            p,
		e:            e,
		sc:           sc,
		cp:           cp,
		cScs:         cScs,
		projCols:     projCols,
		hasUnhandled: hasUnhandled,
		workers:      tws,
	}
	if workers == 1 && len(snaps) == 1 && p.where == nil && len(preds) == 0 && !hasUnhandled {
		sc0 := cScs[0]
		sc0.stripeValidations = 0
		sc0.stripeValidationBytes = 0
		scanErr = snaps[0].ScanColumnarRawStripesInto(&sc0.rawScan, func(v *durable.ColumnarRawBlockView) error {
			if p.canSkipWideBlockForTextExtremes(v.SkipMeta(), sc, projCols, tws[0].extremes) {
				rows := uint64(v.Rows())
				cs.BlocksTotal++
				cs.BlocksSkippedMinMax++
				cs.RowsTotal += rows
				cs.RowsSkipped += rows
				return nil
			}
			stripe, skip, merr := recordAndMaterializeBlock(&cs, sc0, v, preds)
			if merr != nil || skip {
				return merr
			}
			if merr := openStripeOnce(sc0, stripe); merr != nil {
				return merr
			}
			defer sc0.releaseStripe()
			return evalColumnarTextAggBlock(ctx, 0, v.Rows(), &sc0.verified, nil, false, nil)
		})
		cs.StripeValidations = sc0.stripeValidations
		cs.StripeValidationBytes = sc0.stripeValidationBytes
	} else {
		cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalColumnarTextAggBlock)
	}
	*ctx = columnarTextAggCtx{}
	if scanErr == nil {
		for w := range workers {
			tw := &tws[w]
			rowsScanned += tw.rowsScanned
			batches += tw.batches
			if tw.peakRows > peakRows {
				peakRows = tw.peakRows
			}
			cs.FullColumnsDecoded += tw.fullColsDecoded
			for ci, pc := range p.columns {
				if (pc.agg == aggMin || pc.agg == aggMax) && pc.num < 0 {
					src := &tw.extremes[ci]
					dst := &cp.textExtremes[ci]
					if pc.agg == aggMin && src.hasMin {
						dst.updateMin(src.minBuf)
					} else if pc.agg == aggMax && src.hasMax {
						dst.updateMax(src.maxBuf)
					}
				} else if !sc.aggs[ci].merge(&tw.aggs[ci]) {
					scanErr = errColumnarNeedFallback
				}
			}
		}
	}
	_ = rowsScanned
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return true, err
	}
	for i, pc := range p.columns {
		if (pc.agg == aggMin || pc.agg == aggMax) && pc.num < 0 {
			te := &cp.textExtremes[i]
			if pc.agg == aggMin {
				if !te.hasMin {
					r.Columns[i].Cells[0] = nullCell()
				} else {
					copied := r.fileData.appendBytes(te.minBuf)
					r.Columns[i].Cells[0] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			} else {
				if !te.hasMax {
					r.Columns[i].Cells[0] = nullCell()
				} else {
					copied := r.fileData.appendBytes(te.maxBuf)
					r.Columns[i].Cells[0] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			}
			continue
		}
		cell, err := sc.aggs[i].finalizeCell(&e.Workspace, r)
		if err != nil {
			return true, err
		}
		r.Columns[i].Cells[0] = cell
	}
	cs.OutputGroups = 1
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), batches, peakRows)
	return true, nil
}

// --- 3. Zero-JSON COUNT(DISTINCT text) over columnbatch.Batch / VerifiedStripe ---

func evalColumnarCountDistinctBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*columnarCountDistinctCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	dw := &ctx.workers[wIdx]
	if len(residual) != 0 {
		// Residual predicates require additional columns; caller falls back.
		dw.ok = false
		return errColumnarNeedFallback
	}
	enc, colType, hasNulls, allNull, _, okLayout := vs.ColLayout(ctx.col)
	if !okLayout || colType != columnbatch.TypeBytes {
		dw.ok = false
		return errColumnarNeedFallback
	}
	if allNull {
		return nil
	}
	cSc := ctx.cScs[wIdx]
	// EncDict produced by vibecodec only emits entries referenced by non-null rows,
	// so without a selection vector we can deduplicate the dictionary directly without
	// unpacking or scanning row codes.
	if !hasSel && (enc == columnbatch.EncDict || enc == columnbatch.EncConst) {
		okDict, derr := vs.OpenDictLikeView(ctx.col, &dw.dictView, &cSc.opScratch)
		if derr == nil && okDict {
			dc := dw.dictView.DictCount()
			for d := range dc {
				if !dw.addBytes(dw.dictView.BytesAt(uint32(d)), ctx.partMask) {
					dw.dictView = columnbatch.DictLikeView{}
					dw.ok = false
					return errColumnarNeedFallback
				}
			}
			dw.dictView = columnbatch.DictLikeView{}
			return nil
		}
		dw.dictView = columnbatch.DictLikeView{}
	}
	if enc == columnbatch.EncConst || enc == columnbatch.EncDict || enc == columnbatch.EncRLE {
		var selSlice []uint32
		if hasSel {
			selSlice = sel
		}
		okFreq, ferr := vs.AccumulateDictCodeFreq(ctx.col, selSlice, hasSel, &dw.freqView, &cSc.opScratch)
		if ferr == nil && okFreq {
			for _, code := range dw.freqView.Touched {
				if !dw.addBytes(dw.freqView.BytesAt(code), ctx.partMask) {
					dw.freqView.DictLikeView = columnbatch.DictLikeView{}
					dw.ok = false
					return errColumnarNeedFallback
				}
			}
			dw.freqView.DictLikeView = columnbatch.DictLikeView{}
			return nil
		}
		dw.freqView.DictLikeView = columnbatch.DictLikeView{}
	}
	_ = hasNulls

	dst := cSc.ensureDecodeBatch()
	var err error
	dw.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.cols[:], sel, hasSel, nil, dw.sel16Buf, &cSc.opScratch, nil, nil, nil, nil,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			c := &b.Cols[0]
			if c.Type != columnbatch.TypeBytes {
				dw.ok = false
				return errColumnarNeedFallback
			}
			if sel16 == nil {
				for row := 0; row < c.Rows; row++ {
					if c.IsNull(row) {
						continue
					}
					if !dw.addBytes(c.Bytes(row), ctx.partMask) {
						dw.ok = false
						return errColumnarNeedFallback
					}
				}
			} else {
				for _, rIdx := range sel16 {
					row := int(rIdx)
					if c.IsNull(row) {
						continue
					}
					if !dw.addBytes(c.Bytes(row), ctx.partMask) {
						dw.ok = false
						return errColumnarNeedFallback
					}
				}
			}
			return nil
		})
	return err
}

func colPlanDistinctMergeFn(cp *colPlanScratch, part int) {
	m := &cp.distinctMerge[part]
	m.reset()
	ws := cp.distinctWk[:cp.distinctN]
	if !m.seedFrom(&ws[0].shards[part], 0) {
		cp.distinctOK[part] = false
		return
	}
	for w := 1; w < cp.distinctN; w++ {
		sh := &ws[w].shards[part]
		owner := uint16(w)
		for i, h := range sh.hashes {
			if !m.addBorrowed(h, owner, sh.offs[i], sh.lens[i], ws) {
				cp.distinctOK[part] = false
				return
			}
		}
	}
	cp.distinctCnt[part] = int64(len(m.hashes))
	cp.distinctOK[part] = true
}

// ColumnarCountDistinctBytes counts distinct non-NULL byte/text values in col
// across snaps directly over columnbatch.Batch / VerifiedStripe with zero JSON.
// Returns (count, true, nil) on success, or (0, false, nil) if col is not
// TypeBytes or overflows the 32-bit arena.
func ColumnarCountDistinctBytes(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
) (int64, bool, error) {
	if len(snaps) == 0 {
		return 0, true, nil
	}
	totalRows, nonEmpty := countNonEmptySnaps(snaps)
	if nonEmpty == 0 || totalRows == 0 {
		return 0, true, nil
	}
	opts, oerr := normalizeFileOptions(e.Options)
	if oerr != nil {
		return 0, true, oerr
	}
	if cnt, ok, err := tryColumnarCountDistinctBytesVCSD(e, snaps, col, preds, opts.workers); ok || err != nil {
		return cnt, ok, err
	}
	workers := columnarBlockWorkerCount(opts.workers, len(snaps), totalRows)
	if workers > colPlanMaxParts {
		workers = colPlanMaxParts
	}
	numParts := 1
	if workers > 1 {
		numParts = nextPow2AtMost(workers, colPlanMaxParts)
	}
	sc := e.file.ensureColumnar()
	cp := &sc.colPlan
	dws := cp.ensureDistinctWorkers(workers)
	for w := range workers {
		dws[w].reset(numParts)
	}
	cScs := sc.ensureCompressedWorkers(workers)
	colArr := [1]int{col}
	for w := range workers {
		cScs[w].setVerifyCols(preds, colArr[:])
	}
	defer sc.clearAllVerifyCols()
	ctx := &cp.distinctCtx
	*ctx = columnarCountDistinctCtx{
		e:        e,
		cScs:     cScs,
		workers:  dws,
		nWorkers: workers,
		numParts: numParts,
		partMask: uint64(numParts - 1),
		col:      col,
		cols:     colArr,
	}
	_, scanErr := scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalColumnarCountDistinctBlock)
	*ctx = columnarCountDistinctCtx{}
	allOK := true
	for w := range workers {
		if !dws[w].ok {
			allOK = false
			break
		}
	}
	if errors.Is(scanErr, errColumnarNeedFallback) || !allOK {
		return 0, false, nil
	}
	if scanErr != nil {
		return 0, true, scanErr
	}
	if workers == 1 {
		return int64(len(dws[0].shards[0].hashes)), true, nil
	}
	cp.distinctN = workers
	cp.distinctP = numParts
	cp.runParallel(numParts, colPlanDistinctMergeFn)
	var total int64
	for p := range numParts {
		if !cp.distinctOK[p] {
			return 0, false, nil
		}
		total += cp.distinctCnt[p]
	}
	return total, true, nil
}

// ColumnarCountDistinctBytesCursor executes SELECT COUNT(DISTINCT col) over
// snaps and populates e.Result with a single-row, single-column integer result
// named header, reusing sc.colPlan.distinct with zero warm allocations.
// The returned Cursor borrows e.Result until closed or overwritten by the next
// query on e.
func ColumnarCountDistinctBytesCursor(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
	header string,
) (Cursor, bool, error) {
	cnt, ok, err := ColumnarCountDistinctBytes(e, snaps, col, preds)
	if err != nil || !ok {
		return Cursor{}, ok, err
	}
	r := &e.Result
	var hdr [1]string
	hdr[0] = header
	r.prepareNamedColumns(hdr[:], 1)
	r.Columns[0].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
	r.RowCount = 1
	cur, cerr := NewResultCursor(r)
	if cerr != nil {
		return Cursor{}, true, cerr
	}
	return cur, true, nil
}

// --- 4. Zero-JSON Text Hash JOIN over columnbatch.Batch ---

type colBytesJoinEntry struct {
	hash     uint64
	off      uint32
	length   uint32
	dimBlock uint32
	buildRow uint32
	next     int32
}

type colBytesJoinScratch struct {
	buckets []int32 // 1-based entry index, 0 = empty
	entries []colBytesJoinEntry
	arena   []byte
	cols    []int
}

func (s *colBytesJoinScratch) reset() {
	clear(s.buckets)
	s.entries = s.entries[:0]
	s.arena = s.arena[:0]
	s.cols = s.cols[:0]
}

func (s *colBytesJoinScratch) release() {
	*s = colBytesJoinScratch{}
}

func (s *colBytesJoinScratch) grow(newBuckets int) {
	s.buckets = make([]int32, newBuckets)
	mask := uint64(newBuckets - 1)
	for i := range s.entries {
		slot := s.entries[i].hash & mask
		for s.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		s.buckets[slot] = int32(i + 1)
	}
}

func (s *colBytesJoinScratch) insert(key []byte, dimBlock, buildRow uint32) bool {
	if len(s.buckets) == 0 {
		s.grow(64)
	} else if (len(s.entries)+1)*2 > len(s.buckets) {
		s.grow(len(s.buckets) * 2)
	}
	off := len(s.arena)
	if uint64(off)+uint64(len(key)) > math.MaxUint32 {
		return false
	}
	h := columnbatch.CanonicalHash64(key)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	prev := int32(-1)
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			break
		}
		ei := idx - 1
		e := &s.entries[ei]
		if e.hash == h && int(e.length) == len(key) && bytes.Equal(s.arena[uint64(e.off):uint64(e.off)+uint64(e.length)], key) {
			prev = ei
			break
		}
		slot = (slot + 1) & mask
	}
	s.arena = append(s.arena, key...)
	newIdx := int32(len(s.entries))
	s.entries = append(s.entries, colBytesJoinEntry{
		hash:     h,
		off:      uint32(off),
		length:   uint32(len(key)),
		dimBlock: dimBlock,
		buildRow: buildRow,
		next:     -1,
	})
	if prev >= 0 {
		s.entries[newIdx].next = s.entries[prev].next
		s.entries[prev].next = newIdx
	} else {
		s.buckets[slot] = newIdx + 1
	}
	return true
}

func (s *colBytesJoinScratch) lookup(key []byte) int32 {
	if len(s.buckets) == 0 {
		return -1
	}
	h := columnbatch.CanonicalHash64(key)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			return -1
		}
		ei := idx - 1
		e := &s.entries[ei]
		if e.hash == h && int(e.length) == len(key) && bytes.Equal(s.arena[uint64(e.off):uint64(e.off)+uint64(e.length)], key) {
			return ei
		}
		slot = (slot + 1) & mask
	}
}

func (j *compressedJoin) canRunBytesHashJoin() bool {
	if len(j.coord.dimBlocks) == 0 {
		return j.spec.JoinMode == columnbatch.JoinAnti
	}
	for i := range j.coord.dimVerified {
		if j.coord.dimVerified[i].ColType(j.spec.DimCol) != columnbatch.TypeBytes {
			return false
		}
	}
	return true
}

func (j *compressedJoin) runBytesHashJoin(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	ht := &sc.colPlan.bytesJoin
	ht.reset()
	coord := j.coord
	keyBatch := sc.cSc.ensureDecodeBatch()
	singleCol := [1]int{j.spec.DimCol}

	for bi := range coord.dimBlocks {
		db := &coord.dimBlocks[bi]
		dimVS := &coord.dimVerified[bi]
		for start := 0; start < db.rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, db.rows-start)
			var b *columnbatch.Batch
			var colIdx int
			if j.dimJoinSlot >= 0 {
				b = coord.dimDecoded[db.decodedOff+start/columnbatch.MaxBatchRows]
				colIdx = j.dimJoinSlot
			} else {
				if err := dimVS.DecodeWideChunkWithScratchInto(keyBatch, start, n, singleCol[:], &sc.cSc.opScratch); err != nil {
					return Cursor{}, false, nil
				}
				b = keyBatch
				colIdx = 0
			}
			col := &b.Cols[colIdx]
			if col.Type != columnbatch.TypeBytes {
				return Cursor{}, false, nil
			}
			for local := range n {
				row := start + local
				if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
					continue
				}
				if col.IsNull(local) {
					continue
				}
				if !ht.insert(col.Bytes(local), uint32(bi), uint32(row)) {
					return Cursor{}, false, nil
				}
			}
		}
	}

	buildValidations := sc.cSc.stripeValidations
	buildValidationBytes := sc.cSc.stripeValidationBytes
	wantWorkers := j.spec.Workers
	if wantWorkers < 1 {
		if opts, oerr := normalizeFileOptions(e.Options); oerr == nil {
			wantWorkers = opts.workers
		}
	}
	totalFactRows, _ := countNonEmptySnaps(j.spec.FactSnaps)
	workers := columnarBlockWorkerCount(wantWorkers, len(j.spec.FactSnaps), totalFactRows)
	if workers > 16 {
		workers = 16
	}
	origWorkers := j.spec.Workers
	j.spec.Workers = workers
	defer func() { j.spec.Workers = origWorkers }()
	j.prepareWorkers(sc)
	if len(j.workers) < workers {
		workers = len(j.workers)
	}
	j.workers = j.workers[:workers]

	needCols := ht.cols[:0]
	for _, c := range coord.factCols {
		addJoinCol(&needCols, c)
	}
	factKeySlot := addJoinCol(&needCols, j.spec.FactCol)
	ht.cols = needCols
	for wIdx := range workers {
		j.workers[wIdx].setVerifyCols(j.spec.FactPreds, needCols)
	}
	defer func() {
		for wIdx := range workers {
			j.workers[wIdx].clearVerifyCols()
		}
	}()

	mode := j.spec.JoinMode
	cs, err := scanWideSnapshotsParallel(j.spec.FactSnaps, workers, j.spec.FactPreds, j.workers,
		func(wIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := j.cancel.err(); err != nil {
				return err
			}
			if vs.ColType(j.spec.FactCol) != columnbatch.TypeBytes {
				return errColumnarNeedFallback
			}
			wSc := j.workers[wIdx]
			w := &wSc.join
			dst := wSc.ensureDecodeBatch()
			_, derr := decodeWideOrSparse(e, dst, vs, v.Rows(), needCols, sel, hasSel, nil, nil, &wSc.opScratch, nil, nil, nil, &w.fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					kCol := &b.Cols[factKeySlot]
					if kCol.Type != columnbatch.TypeBytes {
						return errColumnarNeedFallback
					}
					nRows := b.Rows
					if sel16 != nil {
						nRows = len(sel16)
					}
					f := factDecoder{sc: wSc, vs: vs, cols: needCols, rows: v.Rows(), batch: b}
					for k := range nRows {
						local := k
						if sel16 != nil {
							local = int(sel16[k])
						}
						if len(residual) > 0 && !evalResidualRow(b, local, needCols, residual) {
							continue
						}
						var head int32 = -1
						if !kCol.IsNull(local) {
							head = ht.lookup(kCol.Bytes(local))
						}
						switch mode {
						case columnbatch.JoinSemi:
							if head < 0 {
								continue
							}
							w.pairs++
							if j.countOnly {
								for oi := range w.single {
									w.single[oi].count++
								}
								continue
							}
							ent := &ht.entries[head]
							row := joinInputRow{join: j, fact: &f, factRow: local, buildRow: int(ent.buildRow), block: &coord.dimBlocks[ent.dimBlock]}
							if !row.emit(w) {
								return errColumnarNeedFallback
							}
						case columnbatch.JoinAnti:
							if head >= 0 {
								continue
							}
							w.pairs++
							if j.countOnly {
								for oi := range w.single {
									w.single[oi].count++
								}
								continue
							}
							row := joinInputRow{join: j, fact: &f, factRow: local}
							if !row.emit(w) {
								return errColumnarNeedFallback
							}
						default:
							for ei := head; ei >= 0; ei = ht.entries[ei].next {
								w.pairs++
								if j.countOnly {
									for oi := range w.single {
										w.single[oi].count++
									}
									continue
								}
								ent := &ht.entries[ei]
								row := joinInputRow{join: j, fact: &f, factRow: local, buildRow: int(ent.buildRow), block: &coord.dimBlocks[ent.dimBlock]}
								if !row.emit(w) {
									return errColumnarNeedFallback
								}
							}
						}
					}
					return nil
				})
			return derr
		})
	if err != nil {
		return joinFailure(err)
	}
	if err := j.merge(e); err != nil {
		return joinFailure(err)
	}
	if !j.directPublished {
		j.publish(&e.Result)
	}
	var totalPairs, totalFullCols uint64
	for _, worker := range j.workers {
		totalPairs += worker.join.pairs
		totalFullCols += worker.join.fullColsDecoded
	}
	stats := cs
	stats.JoinPairsEmitted = totalPairs
	stats.FullColumnsDecoded += totalFullCols + coord.buildFullColsDecoded
	stats.StripeValidations += buildValidations
	stats.StripeValidationBytes += buildValidationBytes
	sc.compressedStats = stats
	e.Stats = ExecStats{
		Workers:            workers,
		RowsTotal:          stats.RowsTotal,
		RowsScanned:        stats.RowsScanned,
		DataSkippedStripes: uint64(stats.BlocksSkippedMinMax + stats.BlocksSkippedVTT1),
		DataSkippedRows:    stats.RowsSkipped,
		ColumnarScan:       true,
		JoinBuilds:         len(coord.dimBlocks),
		JoinProbes:         stats.RowsScanned,
		JoinPairs:          totalPairs,
	}
	cur, err := NewResultCursor(&e.Result)
	return cur, true, err
}

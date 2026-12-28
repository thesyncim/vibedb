package query

import (
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// CanPageAggregate reports whether a query can fold a sequence of segments
// without keeping the input. EnableGroupSpill bounds GROUP BY state.
func (s *Statement) CanPageAggregate() bool {
	if s == nil || s.tree == nil || s.nested != nil || s.extAgg != nil {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Extensions != nil || t.LockMode != sqlast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Query != nil ||
		len(t.Windows) != 0 || t.Correlation != nil || s.RequiresCatalog() {
		return false
	}
	if s.distinctOn != nil {
		return s.canPageOutputDistinct()
	}
	if !t.DistinctGrouped && (t.Distinct || len(t.OrderBy) != 0 || t.Offset != nil || t.Limit != nil) {
		return false
	}
	for _, term := range t.OrderBy {
		if term.Scalar != nil {
			return false
		}
	}
	hasAggregate := false
	for _, col := range t.Columns {
		if col.Agg == sqlast.AggNone && len(t.GroupBy) != 0 && col.Path != nil && col.Window == nil && col.Scalar == nil {
			continue
		}
		hasAggregate = true
		if col.Agg < sqlast.AggCount || col.Agg > sqlast.AggMax || col.AggDistinct || col.AggFilter != nil || len(col.AggOrder) != 0 || col.Window != nil || col.Scalar != nil {
			return false
		}
	}
	// Plain DISTINCT is lowered to one group per projected tuple.
	return hasAggregate || len(t.GroupBy) != 0
}

// GroupedPages reports whether an eligible aggregate returns a stream of
// groups rather than a single aggregate row. Only use after CanPageAggregate.
func (s *Statement) GroupedPages() bool { return s.tree.Distinct || len(s.tree.GroupBy) != 0 }

// AggregatePages folds one result at a time. Keep the same statement, arguments
// and dedicated Exec for all Add calls and Finish. The page can be overwritten
// immediately after Add. Reset before reuse, including on error.
type AggregatePages struct {
	statement *Statement
	exec      *Exec
	accs      []aggAcc
	spare     []aggAcc
	grouped   *pageGroups
	finish    bool
	stream    bool
	reader    *groupPageStream
}

// Reset invalidates the cursor and detaches the statement, Exec and all
// input views. Only small accumulator arrays and group arenas survive.
func (a *AggregatePages) Reset() { _ = a.Close() }

// Close invalidates the cursor and removes all temporary runs. Retry on
// cleanup failure. Call on early termination as well as after the final page.
func (a *AggregatePages) Close() error {
	if a.statement != nil && a.statement.distinctOn != nil {
		a.statement.distinctOn.resetExecution(a.statement.names)
	}
	if r := a.reader; r != nil {
		if r.heap != nil {
			r.heap.close()
			r.heap = nil
		}
		if _, err := r.manager.cleanup(); err != nil {
			return err
		}
	}
	spare := a.spare
	if len(a.accs) > 0 {
		spare = a.accs[:0]
		if cap(spare) > 32 {
			spare = nil
		} else {
			resetPageAccs(a.accs)
		}
	}
	g := a.grouped
	if g != nil {
		large := cap(g.groups) > 64 || cap(g.index.slots) > 128 || cap(g.arena.bytes) > 8192 || cap(g.arena.heads) > 64 || cap(g.arena.accs) > 128 || g.slab.isLarge()
		if large && (!a.stream || g.retainedBytes() > 2<<20) {
			g.slab.release()
			g = nil
		} else {
			clear(g.groups)
			g.groups = g.groups[:0]
			clear(g.arena.heads)
			if large {
				clear(g.arena.accs)
			} else {
				resetPageAccs(g.arena.accs)
			}
			g.arena.rewind()
			g.index.reset()
			if large {
				g.slab.resetForPool()
			} else {
				g.slab.reset()
			}
			clear(g.scratchScalars)
			g.scratchScalars = g.scratchScalars[:0]
			clear(g.scratchAccs)
			g.scratchAccs = g.scratchAccs[:0]
			g.stream = groupPageStream{}
			g.bytes = 0
			if large {
				// All pointer-bearing headers must be detached before sharing.
				clear(g.arena.heads[:cap(g.arena.heads)])
				clear(g.arena.accs[:cap(g.arena.accs)])
				clear(g.groups[:cap(g.groups)])
				g.release()
				g = nil
			}
		}
	}
	*a = AggregatePages{spare: spare, grouped: g}
	return nil
}

// A reducer can move to a new Exec whose budget epoch matches the old
// one. Clear leases unconditionally before reusing compact decimal storage.
func resetPageAccs(accs []aggAcc) {
	resetAggs(accs)
	for i := range accs {
		accs[i].lease = aggregateLease{}
		n := accs[i].num
		if n != nil && (i >= 16 || cap(n.owned) > 128 || !n.sum.fitsPagePool() || !n.average.fitsPagePool()) {
			accs[i].num = nil
		}
	}
}

func (s *decimalSum) fitsPagePool() bool {
	words := cap(s.coeff.Bits()) + cap(s.scale.Bits()) + cap(s.termCoeff.Bits()) +
		cap(s.termScale.Bits()) + cap(s.pow.Bits()) + cap(s.tmp.Bits()) +
		cap(s.rem.Bits()) + cap(s.aux.Bits()) + cap(s.exp.Bits())
	return words <= 64 && cap(s.parse) <= 128
}

// Add consumes one borrowed input segment, without formatting partial results.
func (a *AggregatePages) Add(s *Statement, e *Exec, segment *store.Segment, args []any) error {
	if a.finish || e == nil || segment == nil || (a.accs == nil && !s.CanPageAggregate()) || (a.accs != nil && (a.statement != s || a.exec != e)) {
		return fmt.Errorf("query: invalid aggregate page execution")
	}
	if len(args) != s.params {
		return fmt.Errorf("query: statement has %d placeholder(s) and %d argument(s) were bound", s.params, len(args))
	}
	if s.distinctOn != nil {
		return a.addOutputDistinct(s, e, segment, args)
	}
	if a.accs == nil {
		a.statement, a.exec = s, e
		if _, err := normalizeIntermediateBytes(e.Options); err != nil {
			return err
		}
		if err := s.bind(args); err != nil {
			return err
		}
	}
	first := a.reader == nil
	if err := s.q.runInto(e, FromSegment(segment), nil, a); err != nil {
		return s.translateSQLPathComparisonError(err)
	}
	if first && a.reader != nil && s.tree.DistinctGrouped {
		w, err := s.BindPageWindow(args)
		if err != nil {
			return err
		}
		a.reader.window = w
	}
	return nil
}

// Finish emits the final aggregate once, including SQL's empty-input result.
// The segment is scratch and is cleared before use.
func (a *AggregatePages) Finish(s *Statement, e *Exec, segment *store.Segment, args []any) (Cursor, error) {
	if segment == nil {
		return Cursor{}, fmt.Errorf("query: missing aggregate segment")
	}
	if a.accs == nil {
		segment.Reset()
		if err := a.Add(s, e, segment, args); err != nil {
			return Cursor{}, err
		}
	}
	if a.stream && a.statement != nil && a.statement.GroupedPages() {
		return Cursor{}, fmt.Errorf("query: use Next for streaming groups")
	}
	if a.finish || a.statement != s || a.exec != e {
		return Cursor{}, fmt.Errorf("query: invalid aggregate finish")
	}
	a.finish = true
	p, err := s.q.compiled()
	if err != nil {
		return Cursor{}, err
	}
	if p.grouped {
		if a.grouped.slab.active() && len(a.grouped.slab.descs) > 0 {
			a.grouped.materializeAll()
		}
		e.Result, err = p.fileGroupResultInto(e.Result, a.grouped.groups, &e.Workspace)
	} else if err = e.Result.prepare(p, 1); err == nil {
		err = p.fillAggregateCells(&e.Result, 0, a.accs, nil, &e.Workspace)
	}
	if err != nil {
		e.Result.abortResult()
		return Cursor{}, err
	}
	return s.cursor(&e.Result), nil
}

func (a *AggregatePages) reduce(p *plan, docs *store.Segment, e *Exec) error {
	if !p.grouped && (!p.singleRow || !p.hasAggregate) {
		return fmt.Errorf("query: unsupported aggregate plan")
	}
	if err := p.rejectTinMatch("a bare segment"); err != nil {
		return err
	}
	w := &e.Workspace
	if p.grouped {
		if a.grouped == nil && a.stream {
			a.grouped = takePageGroups()
		}
		if a.grouped == nil {
			a.grouped = new(pageGroups)
		}
		if a.stream && a.reader == nil {
			opts, err := normalizeFileOptions(e.Options)
			if err != nil {
				return err
			}
			target := min(opts.memoryBytes/4, 1<<20)
			if b := e.Options.IntermediateBytes; b > 0 {
				target = min(target, b)
			}
			a.reader = &a.grouped.stream
			a.reader.target = target
			if len(p.order) != 0 {
				a.reader.order = p
			}
			// Key-only groups have no accumulator payload in memory or on disk.
			cols := p.columns
			if !p.hasAggregate {
				cols = nil
			}
			a.reader.manager = newSpillManager(opts.spillDir, nil, cols, len(p.groupCols), &w.aggregateBudget, opts.spillBytes, e.Options.Cancel)
		}
		if err := w.activeHeapWorkBudget().admit("paged groups", a.grouped.bytes); err != nil {
			return err
		}
	}
	if err := w.activeHeapWorkBudget().admitRows(p, docs.Len(), heapWorkSegment, 1); err != nil {
		return err
	}
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.interner.Reset()
	ctx := &w.ctx
	ctx.s, ctx.rows = docs, docs.Len()
	if err := ctx.extract(p, nil, w); err != nil {
		return err
	}
	dense := !p.grouped && p.where == nil && !p.requiresSQLDomainScan()
	var selected []int
	if !dense {
		var err error
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
	}
	if err := w.eval.firstError(); err != nil {
		return err
	}
	if p.grouped {
		// A non-nil slice marks the shared aggregate budget as initialized.
		a.accs = []aggAcc{}
		return a.grouped.fold(p, w, selected, a.reader)
	}
	if a.accs == nil {
		a.accs = resize(a.spare, len(p.columns))
		a.spare = nil
	}
	if err := p.accumulateColumnBatch(a.accs, ctx, selected, dense, &w.aggregateBudget, w); err != nil {
		return err
	}
	return nil
}

// noscanGroupDesc indexes one group's encoded key and scalar payload inside
// noscanGroupSlab. It contains zero Go pointers so the GC never scans resident
// group headers regardless of cardinality.
type noscanGroupDesc struct {
	first  uint64
	bytes  int64
	keyOff uint32
	keyLen uint32
	valOff uint32
	valLen uint32
}

// noscanAggSlot is the pointer-free flat representation of one aggAcc.
// flagsAndOverflow packs aggAcc.flags in the top 8 bits and an optional
// 1-based index into noscanGroupSlab.overflow in the low 24 bits (0 = none).
type noscanAggSlot struct {
	count            int64
	numN             int64
	smallCoeff       int64
	smallScale       int64
	leaseEpoch       uint64
	leaseReserved    int64
	dscale           int32
	flagsAndOverflow uint32
}

const (
	noscanOverflowMask = uint32((1 << 24) - 1)
	noscanFlagsShift   = 24
)

func (s noscanAggSlot) flags() uint8 { return uint8(s.flagsAndOverflow >> noscanFlagsShift) }
func (s noscanAggSlot) overflowIdx() uint32 {
	return s.flagsAndOverflow & noscanOverflowMask
}
func packFlagsAndOverflow(flags uint8, overflowIdx uint32) uint32 {
	return (uint32(flags) << noscanFlagsShift) | (overflowIdx & noscanOverflowMask)
}

type noscanGroupSlot struct {
	hash    uint32
	groupID uint32
}

// noscanGroupIndex is a 100% pointer-free 16-way SIMD H2 SwissTable indexing
// encoded keys directly inside noscanGroupSlab.keyData.
type noscanGroupIndex struct {
	ctrl      []byte
	slots     []noscanGroupSlot
	groupMask uint
	count     int
	limit     int
}

var (
	noscanGroupSlotBytes = uint64(reflect.TypeFor[noscanGroupSlot]().Size())
	noscanGroupDescBytes = uint64(reflect.TypeFor[noscanGroupDesc]().Size())
	noscanAggSlotBytes   = uint64(reflect.TypeFor[noscanAggSlot]().Size())
	fileGroupStructBytes = uint64(reflect.TypeFor[fileGroup]().Size())
)

func (t *noscanGroupIndex) retainedBytes() uint64 {
	return uint64(cap(t.ctrl)) +
		uint64(cap(t.slots))*noscanGroupSlotBytes
}

func (t *noscanGroupIndex) reset() {
	if t.count == 0 {
		return
	}
	t.count = 0
	fillFileGroupIndexCtrlEmpty(t.ctrl)
}

func (t *noscanGroupIndex) lookupBytesSlot(
	key []byte, hash uint32, descs []noscanGroupDesc, keyData []byte,
) (id int, pos uint, ok bool) {
	slots := t.slots
	if len(slots) == 0 {
		return 0, 0, false
	}
	mask := t.groupMask
	g := uint(hash>>7) & mask
	if t.count == 0 {
		return 0, g * swissGroupWidth, false
	}
	h2 := byte(hash & 0x7f)
	ctrl := t.ctrl
	step := uint(1)
	for {
		base := g * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
			cand := base + uint(bits.TrailingZeros16(matches))
			s := slots[cand]
			if s.hash == hash {
				d := descs[s.groupID]
				if string(key) == string(keyData[d.keyOff:d.keyOff+d.keyLen]) {
					return int(s.groupID), cand, true
				}
			}
		}
		if empty := swissMatchEmpty(grp); empty != 0 {
			return 0, base + uint(bits.TrailingZeros16(empty)), false
		}
		g = (g + step) & mask
		step++
	}
}

func (t *noscanGroupIndex) insertAt(pos uint, hash uint32, groupID int) {
	if uint64(groupID) > math.MaxUint32 {
		panic("query: group slab ID overflow")
	}
	if t.count >= t.limit {
		t.insertHash(hash, groupID)
		return
	}
	h2 := byte(hash & 0x7f)
	t.ctrl[pos] = h2
	if pos < swissGroupWidth {
		t.ctrl[uint(len(t.slots))+pos] = h2
	}
	t.slots[pos] = noscanGroupSlot{hash: hash, groupID: uint32(groupID)}
	t.count++
}

func (t *noscanGroupIndex) insertHash(hash uint32, groupID int) {
	if uint64(groupID) > math.MaxUint32 {
		panic("query: group slab ID overflow")
	}
	if t.count >= t.limit {
		t.grow()
	}
	ctrl := t.ctrl
	slots := t.slots
	mask := t.groupMask
	h2 := byte(hash & 0x7f)
	g := uint(hash>>7) & mask
	step := uint(1)
	for {
		base := g * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		if empty := swissMatchEmpty(grp); empty != 0 {
			idx := base + uint(bits.TrailingZeros16(empty))
			ctrl[idx] = h2
			if idx < swissGroupWidth {
				ctrl[uint(len(slots))+idx] = h2
			}
			slots[idx] = noscanGroupSlot{hash: hash, groupID: uint32(groupID)}
			t.count++
			return
		}
		g = (g + step) & mask
		step++
	}
}

func (t *noscanGroupIndex) grow() {
	const maxInt = int(^uint(0) >> 1)
	var newCap int
	if len(t.slots) == 0 {
		newCap = fileGroupIndexInitCap
	} else {
		if len(t.slots) > (maxInt-swissGroupWidth)/2 {
			panic("query: group slab index capacity overflow")
		}
		newCap = len(t.slots) * 2
	}
	newCtrl := make([]byte, newCap+swissGroupWidth)
	fillFileGroupIndexCtrlEmpty(newCtrl)
	newSlots := make([]noscanGroupSlot, newCap)
	newMask := uint(newCap/swissGroupWidth - 1)
	if t.count > 0 {
		oldCtrl := t.ctrl
		oldSlots := t.slots
		for i := range oldSlots {
			h2 := oldCtrl[i]
			if h2 == swissCtrlEmpty {
				continue
			}
			s := oldSlots[i]
			g := uint(s.hash>>7) & newMask
			step := uint(1)
			for {
				base := g * swissGroupWidth
				grp := (*[16]byte)(newCtrl[base:])
				if empty := swissMatchEmpty(grp); empty != 0 {
					idx := base + uint(bits.TrailingZeros16(empty))
					newCtrl[idx] = h2
					if idx < swissGroupWidth {
						newCtrl[uint(newCap)+idx] = h2
					}
					newSlots[idx] = s
					break
				}
				g = (g + step) & newMask
				step++
			}
		}
	}
	t.ctrl = newCtrl
	t.slots = newSlots
	t.groupMask = newMask
	t.limit = (newCap * int(swissMaxLoadNum)) / int(swissMaxLoadDen)
}

const noscanSlabMmapMinBytes = 256 << 10

var (
	noscanSlabOnce sync.Once
	noscanSlabPool *memlife.TieredSlab
)

func sharedNoscanSlab() *memlife.TieredSlab {
	noscanSlabOnce.Do(func() {
		s, err := memlife.NewTieredSlab(memlife.TagQueryScratch, nil, true)
		if err == nil {
			noscanSlabPool = s
		}
	})
	return noscanSlabPool
}

func growNoscanSlabBytes(dst []byte, lease *memlife.SlabLease, add int) []byte {
	if add <= 0 || len(dst) > math.MaxInt-add {
		return dst
	}
	need := len(dst) + add
	newCap := need
	if cap(dst) <= math.MaxInt/2 && cap(dst)*2 > newCap {
		newCap = cap(dst) * 2
	}
	if newCap < 64 {
		newCap = 64
	}
	if newCap >= noscanSlabMmapMinBytes {
		if pool := sharedNoscanSlab(); pool != nil {
			nextLease := pool.Acquire(newCap)
			buf := nextLease.Bytes()
			copy(buf, dst)
			lease.Release()
			*lease = nextLease
			return buf[:len(dst)]
		}
	}
	next := make([]byte, len(dst), newCap)
	copy(next, dst)
	lease.Release()
	return next
}

// noscanGroupSlab holds all resident GROUP BY and DISTINCT groups in flat,
// pointer-free slices. Only rare arbitrary-precision or non-inline extreme
// accumulators allocate entries in overflow. When offHeap is enabled by a
// strictly scoped owner, keyData and valData slabs >= 256 KiB are backed by
// the spill-only memlife.TieredSlab and released deterministically by release().
type noscanGroupSlab struct {
	index        noscanGroupIndex
	descs        []noscanGroupDesc
	keyData      []byte
	valData      []byte
	keyLease     memlife.SlabLease
	valLease     memlife.SlabLease
	accs         []noscanAggSlot
	order        []uint32
	overflow     []*numberAcc
	overflowFree []*numberAcc
	scalarCount  int
	accStride    int
	configured   bool
	offHeap      bool
}

func (s *noscanGroupSlab) release() {
	if s.keyLease.Bytes() != nil {
		s.keyLease.Release()
		s.keyData = nil
	}
	if s.valLease.Bytes() != nil {
		s.valLease.Release()
		s.valData = nil
	}
}

func (s *noscanGroupSlab) active() bool { return s.configured }

func (s *noscanGroupSlab) configure(scalarCount, accStride int) {
	if s.configured && s.scalarCount == scalarCount && s.accStride == accStride {
		return
	}
	s.reset()
	s.scalarCount = scalarCount
	s.accStride = accStride
	s.configured = true
}

func (s *noscanGroupSlab) isLarge() bool {
	return cap(s.descs) > 64 || cap(s.index.slots) > 128 ||
		cap(s.keyData) > 8192 || cap(s.valData) > 8192 ||
		cap(s.accs) > 128 || cap(s.order) > 64 ||
		cap(s.overflow) > 16 || cap(s.overflowFree) > 16
}

func (s *noscanGroupSlab) retainedBytes() uint64 {
	return s.index.retainedBytes() +
		uint64(cap(s.descs))*noscanGroupDescBytes +
		uint64(cap(s.keyData)) +
		uint64(cap(s.valData)) +
		uint64(cap(s.accs))*noscanAggSlotBytes +
		uint64(cap(s.order))*4 +
		uint64(cap(s.overflow)+cap(s.overflowFree))*uint64(wordBytes)
}

func (s *noscanGroupSlab) reset() {
	s.index.reset()
	s.descs = s.descs[:0]
	s.keyData = s.keyData[:0]
	s.valData = s.valData[:0]
	s.accs = s.accs[:0]
	s.order = s.order[:0]
	for i, n := range s.overflow {
		s.overflow[i] = nil
		if n != nil && len(s.overflowFree) < 16 && cap(n.owned) <= 128 && n.sum.fitsPagePool() && n.average.fitsPagePool() {
			n.reset()
			s.overflowFree = append(s.overflowFree, n)
		}
	}
	s.overflow = s.overflow[:0]
	s.configured = false
}

func (s *noscanGroupSlab) resetForPool() {
	s.index.reset()
	s.descs = s.descs[:0]
	s.keyData = s.keyData[:0]
	s.valData = s.valData[:0]
	s.accs = s.accs[:0]
	s.order = s.order[:0]
	clear(s.overflow[:cap(s.overflow)])
	s.overflow = s.overflow[:0]
	clear(s.overflowFree[:cap(s.overflowFree)])
	s.overflowFree = s.overflowFree[:0]
	s.configured = false
}

func (s *noscanGroupSlab) loadAccs(id int, dst []aggAcc) {
	base := id * s.accStride
	for c := range s.accStride {
		sl := s.accs[base+c]
		var num *numberAcc
		if idx := sl.overflowIdx(); idx != 0 {
			num = s.overflow[idx-1]
		}
		dst[c] = aggAcc{
			count:      int(sl.count),
			numN:       int(sl.numN),
			smallCoeff: sl.smallCoeff,
			smallScale: sl.smallScale,
			dscale:     sl.dscale,
			flags:      sl.flags(),
			num:        num,
			lease: aggregateLease{
				epoch:    sl.leaseEpoch,
				reserved: sl.leaseReserved,
			},
		}
	}
}

func (s *noscanGroupSlab) storeAccs(id int, src []aggAcc) error {
	base := id * s.accStride
	for c := range s.accStride {
		a := src[c]
		ovIdx := s.accs[base+c].overflowIdx()
		if a.num != nil {
			if a.num.n == 0 && ovIdx == 0 && a.flags&aggFlagOverflow == 0 {
				// Unused warmed overflow struct; return directly to free list.
				a.num.reset()
				s.overflowFree = append(s.overflowFree, a.num)
			} else if ovIdx == 0 {
				if uint32(len(s.overflow)) >= noscanOverflowMask {
					return fmt.Errorf("query: aggregate overflow table full")
				}
				s.overflow = append(s.overflow, a.num)
				ovIdx = uint32(len(s.overflow))
			} else {
				s.overflow[ovIdx-1] = a.num
			}
		} else if ovIdx != 0 {
			s.overflow[ovIdx-1] = nil
			ovIdx = 0
		}
		s.accs[base+c] = noscanAggSlot{
			count:            int64(a.count),
			numN:             int64(a.numN),
			smallCoeff:       a.smallCoeff,
			smallScale:       a.smallScale,
			leaseEpoch:       a.lease.epoch,
			leaseReserved:    a.lease.reserved,
			dscale:           a.dscale,
			flagsAndOverflow: packFlagsAndOverflow(a.flags, ovIdx),
		}
		src[c].num = nil
	}
	return nil
}

func (s *noscanGroupSlab) appendHeader(key []byte, first uint64, charge int64, valOff uint32) (int, error) {
	keyOff := uint64(len(s.keyData))
	keyLen := uint64(len(key))
	if keyOff+keyLen > math.MaxUint32 {
		return 0, fmt.Errorf("query: group key slab exceeds 4 GiB")
	}
	valEnd := uint64(len(s.valData))
	if valEnd > math.MaxUint32 {
		return 0, fmt.Errorf("query: group value slab exceeds 4 GiB")
	}
	id := len(s.descs)
	if s.offHeap && len(s.keyData)+len(key) > cap(s.keyData) {
		s.keyData = growNoscanSlabBytes(s.keyData, &s.keyLease, len(key))
	}
	s.keyData = append(s.keyData, key...)
	s.descs = append(s.descs, noscanGroupDesc{
		first:  first,
		bytes:  charge,
		keyOff: uint32(keyOff),
		keyLen: uint32(keyLen),
		valOff: valOff,
		valLen: uint32(valEnd) - valOff,
	})
	if s.accStride > 0 {
		need := (id + 1) * s.accStride
		if cap(s.accs) < need {
			oldLen := len(s.accs)
			grow := max(cap(s.accs)*2, need, 64)
			next := make([]noscanAggSlot, need, grow)
			copy(next, s.accs[:oldLen])
			s.accs = next
		} else {
			tail := s.accs[id*s.accStride : need]
			clear(tail)
			s.accs = s.accs[:need]
		}
	}
	return id, nil
}

func (s *noscanGroupSlab) decodeScalarsInto(id int, dst []scalar) {
	d := s.descs[id]
	b := s.valData[d.valOff : d.valOff+d.valLen]
	pos := 0
	for i := range s.scalarCount {
		dst[i], pos = decodeSlabScalar(b, pos)
	}
}

func (g *pageGroups) retainedBytes() uint64 {
	return uint64(cap(g.groups))*fileGroupStructBytes +
		g.index.retainedBytes() +
		g.slab.retainedBytes() +
		uint64(cap(g.arena.bytes)) +
		uint64(cap(g.arena.heads))*uint64(scalarStructBytes) +
		uint64(cap(g.arena.accs))*uint64(aggAccStructBytes) +
		uint64(cap(g.scratchScalars))*uint64(scalarStructBytes) +
		uint64(cap(g.scratchAccs))*uint64(aggAccStructBytes)
}

func (g *pageGroups) materializeAll() {
	g.materializeRange(0, len(g.slab.descs), false)
}

func (g *pageGroups) materializeRange(start, end int, useOrder bool) {
	count := end - start
	if count <= 0 {
		clear(g.groups)
		g.groups = g.groups[:0]
		return
	}
	scCount := g.slab.scalarCount
	accStride := g.slab.accStride
	totalScalars := count * scCount
	totalAccs := count * accStride

	if cap(g.groups) < count {
		g.groups = make([]fileGroup, count)
	} else {
		g.groups = g.groups[:count]
	}
	if totalScalars > 0 {
		if cap(g.scratchScalars) < totalScalars {
			g.scratchScalars = make([]scalar, totalScalars)
		} else {
			g.scratchScalars = g.scratchScalars[:totalScalars]
		}
	}
	if totalAccs > 0 {
		if cap(g.scratchAccs) < totalAccs {
			g.scratchAccs = make([]aggAcc, totalAccs)
		} else {
			g.scratchAccs = g.scratchAccs[:totalAccs]
		}
	}
	for i := range count {
		id := start + i
		if useOrder && len(g.slab.order) > 0 {
			id = int(g.slab.order[start+i])
		}
		d := g.slab.descs[id]
		var sc []scalar
		if scCount > 0 {
			sc = g.scratchScalars[i*scCount : (i+1)*scCount]
			g.slab.decodeScalarsInto(id, sc)
		}
		var ac []aggAcc
		if accStride > 0 {
			ac = g.scratchAccs[i*accStride : (i+1)*accStride]
			g.slab.loadAccs(id, ac)
		}
		g.groups[i] = fileGroup{
			key:     byteview.String(g.slab.keyData[d.keyOff : d.keyOff+d.keyLen]),
			scalars: sc,
			accs:    ac,
			first:   d.first,
			bytes:   d.bytes,
		}
	}
}

// pageGroups owns the detached keys and numeric state used by durable and
// paged group reduction. Resident accumulation lives in the pointer-free slab
// so high-cardinality GROUP BY and DISTINCT add zero GC-scanned pointers.
type pageGroups struct {
	stream         groupPageStream
	index          fileGroupIndex
	groups         []fileGroup
	arena          fileArena
	bytes          int64
	slab           noscanGroupSlab
	scratchScalars []scalar
	scratchAccs    []aggAcc
	sortBufA       []scalar
	sortBufB       []scalar
}

func (g *pageGroups) fold(p *plan, w *Workspace, rows []int, r *groupPageStream) error {
	ctx, budget := &w.ctx, w.activeHeapWorkBudget()
	accStride := 0
	if p.hasAggregate {
		accStride = len(p.columns)
	}
	g.slab.offHeap = true
	g.slab.configure(len(p.groupCols), accStride)
	if accStride > 0 {
		if cap(g.scratchAccs) < accStride {
			g.scratchAccs = make([]aggAcc, accStride)
		} else {
			g.scratchAccs = g.scratchAccs[:accStride]
		}
	}
	fixed, copies := p.heapGroupFixedBytes(1), int64(2)
	if !p.hasAggregate {
		// Unlike the heap executor, the paged reducer packs scalar headers
		// into one growing arena. Charge for retained generations of the
		// arena, group slice growth and the open-addressed index.
		fixed = keyGroupFixedBytes(len(p.groupCols))
		copies = 4
	}
	for at, row := range rows {
		if err := w.cancel.checkpoint(at); err != nil {
			return err
		}
		if err := budget.admitGroupKeyScratch(p.groupKeyUpperBound(ctx, row)); err != nil {
			return err
		}
		w.groupKey = p.groupKey(w.groupKey[:0], ctx, row)
		h := keyhash.Bytes(w.groupKey)
		id, pos, ok := g.slab.index.lookupBytesSlot(w.groupKey, h, g.slab.descs, g.slab.keyData)
		if !ok {
			id = len(g.slab.descs)
			size := int64(len(w.groupKey))
			for _, c := range p.groupCols {
				size = saturatedBytes(size, int64(scalarOwnBytes(ctx.values[c][row])))
			}
			charge := saturatedBytes(fixed, saturatedProduct(copies, size))
			if r != nil && len(g.slab.descs) > 0 && (charge > r.target-g.bytes || charge > budget.remaining()) {
				if err := r.flush(g, budget); err != nil {
					return err
				}
				g.slab.offHeap = true
				g.slab.configure(len(p.groupCols), accStride)
				id = 0
				_, pos, _ = g.slab.index.lookupBytesSlot(w.groupKey, h, g.slab.descs, g.slab.keyData)
			}
			if err := budget.admit("paged groups", charge); err != nil {
				return err
			}
			g.bytes = saturatedBytes(g.bytes, charge)
			valOff := uint64(len(g.slab.valData))
			if valOff > math.MaxUint32 {
				return fmt.Errorf("query: group value slab exceeds 4 GiB")
			}
			for _, c := range p.groupCols {
				sc := ctx.values[c][row]
				if g.slab.offHeap {
					need := len(sc.raw) + len(sc.num) + len(sc.sval) + 32
					if len(g.slab.valData)+need > cap(g.slab.valData) {
						g.slab.valData = growNoscanSlabBytes(g.slab.valData, &g.slab.valLease, need)
					}
				}
				g.slab.valData = appendSlabScalar(g.slab.valData, sc)
			}
			first := uint64(id)
			if r != nil {
				first = r.first
				r.first++
			}
			var err error
			id, err = g.slab.appendHeader(w.groupKey, first, charge, uint32(valOff))
			if err != nil {
				g.slab.valData = g.slab.valData[:valOff]
				return err
			}
			g.slab.index.insertAt(pos, h, id)
		}
		if p.hasAggregate {
			accs := g.scratchAccs[:accStride]
			g.slab.loadAccs(id, accs)
			for c := range accStride {
				if accs[c].num == nil && len(g.slab.overflowFree) > 0 {
					last := len(g.slab.overflowFree) - 1
					accs[c].num = g.slab.overflowFree[last]
					g.slab.overflowFree[last] = nil
					g.slab.overflowFree = g.slab.overflowFree[:last]
				}
			}
			if err := p.accumulate(accs, ctx, row, &w.aggregateBudget); err != nil {
				_ = g.slab.storeAccs(id, accs)
				return err
			}
			if err := g.slab.storeAccs(id, accs); err != nil {
				return err
			}
		}
		if r != nil && (g.bytes >= r.target || p.hasAggregate && w.aggregateBudget.used.Load() >= w.aggregateBudget.limit/2) {
			if err := r.flush(g, budget); err != nil {
				return err
			}
			g.slab.offHeap = true
			g.slab.configure(len(p.groupCols), accStride)
		}
	}
	return nil
}

func keyGroupFixedBytes(n int) int64 {
	return int64(3*noscanGroupDescBytes+6*(noscanGroupSlotBytes+1)) +
		saturatedProduct(int64(n), 16)
}

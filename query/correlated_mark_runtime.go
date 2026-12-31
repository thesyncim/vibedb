package query

import (
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"reflect"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	markEmpty        = int32(-1)
	markCellKindMask = uint8(0x07)
	markCellBoolBit  = uint8(0x08)
	markCellIsIntBit = uint8(0x10)
)

// markCell is a 24-byte pointer-free retained scalar inside markBinding.
// Variable-width payloads live in markBinding.text at [off : off+size].
type markCell struct {
	flags uint8
	_     [3]byte
	off   uint32
	size  uint32
	_     uint32
	ival  int64
}

func (c markCell) kind() scalarKind { return scalarKind(c.flags & markCellKindMask) }
func (c markCell) bval() bool       { return c.flags&markCellBoolBit != 0 }
func (c markCell) isInt() bool      { return c.flags&markCellIsIntBit != 0 }

func (b *markBinding) cellBytes(c markCell) []byte {
	if c.size == 0 {
		return nil
	}
	end := c.off + c.size
	return b.text[c.off:end:end]
}

func (b *markBinding) scalarOf(c markCell) scalar {
	k := c.kind()
	switch k {
	case kindNumber:
		s := b.cellBytes(c)
		return scalar{kind: kindNumber, num: s, raw: s, isInt: c.isInt(), ival: c.ival}
	case kindString:
		return scalar{kind: kindString, sval: byteview.String(b.cellBytes(c))}
	case kindContainer:
		return scalar{kind: kindContainer, raw: b.cellBytes(c)}
	case kindBool:
		return scalar{kind: kindBool, bval: c.bval()}
	default:
		return scalar{kind: k}
	}
}

var correlatedMarkCardinalityError = &CardinalityViolationError{}

// markGroup is one non-NULL composite correlation tuple (48 bytes, pointer-free).
// rows is capped at 2 so scalar comparisons distinguish 0, 1, and >1 rows.
type markGroup struct {
	hash       uint64
	key        int
	next       int32
	rows       uint8
	valueKinds uint8
	hasNull    bool
	first      markCell
}

// markValue is one deduplicated non-NULL IN projection (40 bytes, pointer-free).
type markValue struct {
	hash  uint64
	group int32
	next  int32
	value markCell
}

type markFileSide struct {
	docs     store.Segment
	data     []byte
	ends     []int
	overflow []byte
}

// markBinding is built on the caller goroutine and shared read-only by workers.
type markBinding struct {
	plan          planMark
	keyKinds      []uint8
	groups        []markGroup
	keys          []markCell
	groupBuckets  []int32
	groupMask     uint32
	values        []markValue
	valueBuckets  []int32
	valueMask     uint32
	text          []byte
	textReserved  int64
	groupReserved int64
	valueReserved int64
	leftEntries   []vibejson.IndexEntry
	rightEntries  []vibejson.IndexEntry
	leftReserved  int64
	rightReserved int64
	seed          maphash.Seed
	seeded        bool
	scan          Workspace
	masks         []store.Mask
	rows          []store.Location
	file          markFileSide
}

func (b *markBinding) reset() {
	b.groups, b.keys, b.values = b.groups[:0], b.keys[:0], b.values[:0]
	b.groupBuckets, b.valueBuckets = b.groupBuckets[:0], b.valueBuckets[:0]
	b.groupMask, b.valueMask = 0, 0
	b.text = b.text[:0]
	b.textReserved, b.groupReserved, b.valueReserved = 0, 0, 0
	b.leftReserved, b.rightReserved = 0, 0
	b.plan = planMark{}
	clear(b.keyKinds)
	b.keyKinds = b.keyKinds[:0]
	b.masks, b.rows = b.masks[:0], b.rows[:0]
	b.scan.clearBorrowedViews()
	b.scan.cancel = nil
	b.scan.heapWorkParent = nil
	b.scan.heapWorkTextReserved = 0
	b.file.docs.Reset()
	b.file.data, b.file.ends = b.file.data[:0], b.file.ends[:0]
}

func (w *Workspace) resetMarkBindings() {
	for i := range w.marks {
		w.marks[i].reset()
	}
	w.eval.bindMarks(nil)
	if w.pool != nil {
		for i := range w.pool.workers {
			w.pool.workers[i].eval.bindMarks(nil)
		}
	}
}

func (s *evalScratch) bindMarks(marks []markBinding) { s.marks = marks }

func (b *markBinding) ensureSeed() {
	if !b.seeded {
		b.seed = maphash.MakeSeed()
		b.seeded = true
	}
}

func markDirectorySize(entries int) (int, error) {
	maxInt := int(^uint(0) >> 1)
	if entries < 0 || int64(entries) > maxJoinBuildEntries || entries > maxInt/2 {
		return 0, fmt.Errorf("query: correlated mark exceeds %d addressable entries", maxJoinBuildEntries)
	}
	want, target := 4, entries*2
	for want < target {
		if want > maxInt/2 {
			return 0, fmt.Errorf("query: correlated mark hash directory overflows int")
		}
		want *= 2
	}
	return want, nil
}

func growMarkBuckets[T any](
	entries []T, wantEntries int, buckets *[]int32, mask *uint32, reserved *int64,
	resource string, work *heapWorkBudget, link func(e *T, b []int32, mask uint32, i int32),
) error {
	want, err := markDirectorySize(wantEntries)
	if err != nil || want <= len(*buckets) {
		return err
	}
	if work != nil {
		if err := work.admitHighWater(resource, saturatedProduct(int64(want), 8), reserved); err != nil {
			return err
		}
	}
	b := resize(*buckets, want)
	for i := range b {
		b[i] = markEmpty
	}
	m := uint32(want - 1)
	for i := len(entries) - 1; i >= 0; i-- {
		link(&entries[i], b, m, int32(i))
	}
	*buckets, *mask = b, m
	return nil
}

func (b *markBinding) growGroups(entries int, work *heapWorkBudget) error {
	return growMarkBuckets(b.groups, entries, &b.groupBuckets, &b.groupMask, &b.groupReserved, "correlated mark group directory", work,
		func(g *markGroup, buckets []int32, mask uint32, i int32) {
			slot := uint32(g.hash) & mask
			g.next, buckets[slot] = buckets[slot], i
		})
}

func (b *markBinding) growValues(entries int, work *heapWorkBudget) error {
	return growMarkBuckets(b.values, entries, &b.valueBuckets, &b.valueMask, &b.valueReserved, "correlated mark value directory", work,
		func(v *markValue, buckets []int32, mask uint32, i int32) {
			slot := uint32(v.hash) & mask
			v.next, buckets[slot] = buckets[slot], i
		})
}

func buildMarkIndex(
	src []byte, entries *[]vibejson.IndexEntry, reserved *int64, work *heapWorkBudget,
) (vibejson.Index, error) {
	need, err := vibejson.RequiredIndexEntries(src)
	if err != nil {
		return vibejson.Index{}, err
	}
	if work != nil {
		required := saturatedProduct(int64(need), int64(reflect.TypeFor[vibejson.IndexEntry]().Size())*2)
		if err := work.admitHighWater("correlated mark structural JSON tape", required, reserved); err != nil {
			return vibejson.Index{}, err
		}
	}
	if cap(*entries) < need {
		*entries = make([]vibejson.IndexEntry, need)
	} else {
		*entries = (*entries)[:need]
	}
	return vibejson.BuildIndex(src, *entries)
}

// reserveBudgetedText grows a byte arena under an explicit high-water admission
// callback, returning (newArena, true, nil) when it reallocated.
func reserveBudgetedText(
	buf []byte, additional int, overflowMsg string, admit func(bytes int64) error,
) ([]byte, bool, error) {
	if additional < 0 || len(buf) > int(^uint(0)>>1)-additional {
		return buf, false, fmt.Errorf("%s", overflowMsg)
	}
	required := len(buf) + additional
	if required <= cap(buf) {
		if admit != nil {
			if err := admit(int64(required)); err != nil {
				return buf, false, err
			}
		}
		return buf, false, nil
	}
	nextCapacity := max(required, 64)
	if current := cap(buf); current <= int(^uint(0)>>1)/2 {
		nextCapacity = max(nextCapacity, current*2)
	}
	if admit != nil {
		if err := admit(saturatedBytes(int64(cap(buf)), int64(nextCapacity))); err != nil {
			return buf, false, err
		}
	}
	next := make([]byte, len(buf), nextCapacity)
	copy(next, buf)
	return next, true, nil
}

func (b *markBinding) reserveText(additional int, work *heapWorkBudget) error {
	var admit func(int64) error
	if work != nil {
		admit = func(n int64) error {
			return work.admitHighWater("correlated mark retained values", n, &b.textReserved)
		}
	}
	next, _, err := reserveBudgetedText(b.text, additional, "query: correlated mark retained values exceed the address space", admit)
	if err != nil {
		return err
	}
	b.text = next
	return nil
}

func (b *markBinding) copyScalar(value scalar, work *heapWorkBudget) (markCell, error) {
	flags := uint8(value.kind)
	if value.bval {
		flags |= markCellBoolBit
	}
	if value.isInt {
		flags |= markCellIsIntBit
	}
	var src []byte
	switch value.kind {
	case kindNumber:
		src = value.num
	case kindString:
		src = byteview.Bytes(value.sval)
	case kindContainer:
		src = value.raw
	default:
		return markCell{flags: flags, ival: value.ival}, nil
	}
	if len(src) == 0 {
		return markCell{flags: flags, ival: value.ival}, nil
	}
	if err := b.reserveText(len(src), work); err != nil {
		return markCell{}, err
	}
	start := len(b.text)
	if uint64(start) > math.MaxUint32 || uint64(len(src)) > math.MaxUint32 {
		return markCell{}, fmt.Errorf("query: correlated mark retained values exceed 4 GiB")
	}
	b.text = append(b.text, src...)
	return markCell{flags: flags, off: uint32(start), size: uint32(len(src)), ival: value.ival}, nil
}

func (b *markBinding) addGroup(hash uint64, cols [][]scalar, row int, work *heapWorkBudget) (int32, error) {
	if len(b.groups) >= int64ToInt(maxJoinBuildEntries) {
		return markEmpty, fmt.Errorf("query: correlated mark exceeds %d groups", maxJoinBuildEntries)
	}
	if err := b.growGroups(len(b.groups)+1, work); err != nil {
		return markEmpty, err
	}
	if work != nil {
		fixed := int64(reflect.TypeFor[markGroup]().Size()) +
			int64(len(b.plan.innerKeys))*int64(reflect.TypeFor[markCell]().Size())
		if err := work.admit("correlated mark grouped state", saturatedProduct(fixed, 2)); err != nil {
			return markEmpty, err
		}
	}
	base := len(b.keys)
	for _, col := range b.plan.innerKeys {
		value, err := b.copyScalar(cols[col][row], work)
		if err != nil {
			return markEmpty, err
		}
		b.keys = append(b.keys, value)
	}
	id := int32(len(b.groups))
	slot := uint32(hash) & b.groupMask
	b.groups = append(b.groups, markGroup{hash: hash, key: base, next: b.groupBuckets[slot]})
	b.groupBuckets[slot] = id
	return id, nil
}

func (b *markBinding) valueHashBuild(group int32, value scalar, work *heapWorkBudget) (uint64, error) {
	part, err := b.hashBuildScalar(b.plan.valueSem, value, work)
	if err != nil {
		return 0, err
	}
	return markMix(b.groups[group].hash, part, len(b.plan.innerKeys)), nil
}

func (b *markBinding) hasValueBuild(group int32, hash uint64, value scalar, work *heapWorkBudget) (bool, error) {
	if len(b.valueBuckets) == 0 {
		return false, nil
	}
	for entry := b.valueBuckets[uint32(hash)&b.valueMask]; entry != markEmpty; entry = b.values[entry].next {
		candidate := &b.values[entry]
		if candidate.group == group && candidate.hash == hash {
			if equal, err := b.equalBuildCell(b.plan.valueSem, candidate.value, value, work); err != nil || equal {
				return equal, err
			}
		}
	}
	return false, nil
}

func (b *markBinding) valueHashProbe(group int32, value scalar, scratch *evalScratch) (uint64, bool) {
	part, ok := scratch.hashMarkScalar(b.seed, b.plan.valueSem, value)
	if !ok {
		return 0, false
	}
	return markMix(b.groups[group].hash, part, len(b.plan.innerKeys)), true
}

func (b *markBinding) hasValueProbe(group int32, hash uint64, value scalar, scratch *evalScratch) bool {
	if len(b.valueBuckets) == 0 {
		return false
	}
	for entry := b.valueBuckets[uint32(hash)&b.valueMask]; entry != markEmpty; entry = b.values[entry].next {
		candidate := &b.values[entry]
		if candidate.group == group && candidate.hash == hash && scratch.equalMarkCell(b, b.plan.valueSem, candidate.value, value) {
			return true
		}
	}
	return false
}

func (b *markBinding) addValue(group int32, value scalar, work *heapWorkBudget) error {
	hash, err := b.valueHashBuild(group, value, work)
	if err != nil {
		return err
	}
	if found, err := b.hasValueBuild(group, hash, value, work); err != nil || found {
		return err
	}
	if len(b.values) >= int64ToInt(maxJoinBuildEntries) {
		return fmt.Errorf("query: correlated mark exceeds %d distinct values", maxJoinBuildEntries)
	}
	if err := b.growValues(len(b.values)+1, work); err != nil {
		return err
	}
	if work != nil {
		if err := work.admit("correlated mark membership state", saturatedProduct(int64(reflect.TypeFor[markValue]().Size()), 2)); err != nil {
			return err
		}
	}
	owned, err := b.copyScalar(value, work)
	if err != nil {
		return err
	}
	id := int32(len(b.values))
	slot := uint32(hash) & b.valueMask
	b.values = append(b.values, markValue{hash: hash, group: group, next: b.valueBuckets[slot], value: owned})
	b.valueBuckets[slot] = id
	return nil
}

func (b *markBinding) addInnerRow(cols [][]scalar, row int, work *heapWorkBudget) error {
	hash, addressable, err := b.hashInner(cols, row, work)
	if err != nil || !addressable {
		return err
	}
	group, err := b.findInnerGroup(hash, cols, row, work)
	if err != nil {
		return err
	}
	if group == markEmpty {
		if group, err = b.addGroup(hash, cols, row, work); err != nil {
			return err
		}
	}
	g := &b.groups[group]
	if g.rows < 2 {
		g.rows++
	}
	if b.plan.value < 0 {
		return nil
	}
	projected := cols[b.plan.value][row]
	switch b.plan.kind {
	case correlatedMarkIn, correlatedMarkNotIn:
		if projected.kind == kindNull {
			g.hasNull = true
			return nil
		}
		g.valueKinds |= uint8(1) << uint8(projected.kind)
		return b.addValue(group, projected, work)
	case correlatedMarkScalar:
		if projected.kind != kindNull {
			g.valueKinds |= uint8(1) << uint8(projected.kind)
		}
		if g.rows == 1 {
			first, err := b.copyScalar(projected, work)
			if err != nil {
				return err
			}
			g.first = first
		}
	}
	return nil
}

func (p *plan) validateMarkDependencies(hasTable func(string) bool) error {
	for i := range p.marks {
		if !hasTable(p.marks[i].collection) {
			return fmt.Errorf("query: correlated subquery: table %q is not in the database snapshot", p.marks[i].collection)
		}
	}
	return nil
}

func (p *plan) validateHeapMarkDependencies(catalog heapCatalog) error {
	return p.validateMarkDependencies(func(name string) bool { _, ok := catalog.Table(name); return ok })
}

func (p *plan) validateFileMarkDependencies(catalog durable.DatabaseSnapshot) error {
	return p.validateMarkDependencies(func(name string) bool { _, ok := catalog.Table(name); return ok })
}

func (p *plan) bindMarksWith(
	w *Workspace,
	outerEmpty bool,
	hasTable func(string) bool,
	collect func(b *markBinding, collection string) error,
) error {
	if len(p.marks) == 0 {
		w.eval.bindMarks(nil)
		return nil
	}
	if err := p.validateMarkDependencies(hasTable); err != nil {
		return err
	}
	for len(w.marks) < len(p.marks) {
		w.marks = append(w.marks, markBinding{})
	}
	if outerEmpty {
		w.eval.bindMarks(nil)
		return nil
	}
	for i := range p.marks {
		if err := w.cancel.checkpoint(i); err != nil {
			return err
		}
		b := &w.marks[p.marks[i].slot]
		b.reset()
		b.plan = p.marks[i]
		b.keyKinds = resize(b.keyKinds, len(b.plan.innerKeys))
		clear(b.keyKinds)
		b.ensureSeed()
		b.scan.cancel = w.cancel
		b.scan.eval.bindMatches(w.matchQueries)
		if err := collect(b, p.marks[i].collection); err != nil {
			return err
		}
	}
	w.eval.bindMarks(w.marks[:len(p.marks)])
	return nil
}

func (p *plan) bindMarks(w *Workspace, outer store.Snapshot, catalog heapCatalog, work *heapWorkBudget) error {
	return p.bindMarksWith(w, outer.Len() == 0,
		func(name string) bool { _, ok := catalog.Table(name); return ok },
		func(b *markBinding, collection string) error {
			inner, _ := catalog.Table(collection)
			return b.collectHeap(inner, work)
		})
}

func (p *plan) bindFileMarks(w *Workspace, outer *durable.Snapshot, catalog durable.DatabaseSnapshot, work *heapWorkBudget) error {
	return p.bindMarksWith(w, outer == nil || outer.Len() == 0,
		func(name string) bool { _, ok := catalog.Table(name); return ok },
		func(b *markBinding, collection string) error {
			inner, _ := catalog.Table(collection)
			if inner == nil {
				return nil
			}
			return b.collectFile(inner, work)
		})
}

func (b *markBinding) prepareScan(work *heapWorkBudget) *Workspace {
	scan := &b.scan
	scan.heapWorkParent = work
	scan.heapWorkTextReserved = 0
	scan.eval.setWork(work)
	scan.eval.bindTo(nil)
	scan.eval.bindMarks(nil)
	scan.text = scan.text[:0]
	return scan
}

func (b *markBinding) drainSelected(isHeap bool, work *heapWorkBudget) error {
	scan := &b.scan
	ctx := &scan.ctx
	selected, err := b.plan.inner.selectRows(ctx, nil, isHeap, scan)
	if err != nil {
		return err
	}
	if err := scan.eval.firstError(); err != nil {
		return err
	}
	for at, row := range selected {
		if err := scan.cancel.checkpoint(at); err != nil {
			return err
		}
		if err := b.addInnerRow(ctx.values, row, work); err != nil {
			return err
		}
	}
	scan.text = scan.text[:0]
	return nil
}

func (b *markBinding) collectHeap(inner store.Snapshot, work *heapWorkBudget) error {
	scan := b.prepareScan(work)
	if work != nil {
		if err := work.admit("correlated mark live-mask workspace",
			saturatedProduct(saturatedProduct(int64(inner.Chunks()), int64(reflect.TypeFor[store.Mask]().Size())), 2),
		); err != nil {
			return err
		}
		if err := work.admitJoinBatch(b.plan.inner, min(inner.Len(), joinBatchRows), heapWorkSnapshot, false); err != nil {
			return err
		}
	}
	b.masks = inner.AppendLiveMasks(b.masks[:0])
	b.rows = b.rows[:0]
	for i, mask := range b.masks {
		if err := scan.cancel.checkpoint(i); err != nil {
			return err
		}
		for word := mask.Bits; word != 0; word &= word - 1 {
			b.rows = append(b.rows, store.Location{Chunk: mask.Chunk, Slot: uint8(bits.TrailingZeros64(word))})
			if len(b.rows) == joinBatchRows {
				if err := b.drainHeap(inner, work); err != nil {
					return err
				}
			}
		}
	}
	if err := b.drainHeap(inner, work); err != nil {
		return err
	}
	scan.clearBorrowedViews()
	return scan.cancel.err()
}

func (b *markBinding) drainHeap(inner store.Snapshot, work *heapWorkBudget) error {
	if len(b.rows) == 0 {
		return nil
	}
	scan := &b.scan
	scan.ctx.s, scan.ctx.rows = nil, len(b.rows)
	if err := scan.ctx.extractSnapshotValues(b.plan.inner, inner, b.plan.inner.filterCols, b.rows, true, &scan.text, scan); err != nil {
		return err
	}
	if err := b.drainSelected(true, work); err != nil {
		return err
	}
	b.rows = b.rows[:0]
	return nil
}

func (b *markBinding) collectFile(inner *durable.Snapshot, work *heapWorkBudget) error {
	scan := b.prepareScan(work)
	b.file.data, b.file.ends = b.file.data[:0], b.file.ends[:0]
	var batchBudget fileJoinBatchBudget
	vrtSchema := inner.TypedTupleSchema()
	var vrtBuf []byte
	var err error
	b.file.overflow, err = inner.RangeRawBuffer(b.file.overflow[:0], func(_, value []byte) error {
		if err := scan.cancel.err(); err != nil {
			return err
		}
		if vrtSchema != nil && durable.IsTypedTuple(value) {
			var derr error
			if vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrtSchema, value); derr != nil {
				return derr
			}
			value = vrtBuf
		}
		if err := batchBudget.admitRow(work, b.plan.inner, nil, value, false); err != nil {
			return err
		}
		b.file.data = append(b.file.data, value...)
		b.file.ends = append(b.file.ends, len(b.file.data))
		if len(b.file.ends) < joinBatchRows {
			return nil
		}
		if err := b.drainFile(work); err != nil {
			return err
		}
		batchBudget.resetBatch()
		return nil
	})
	if err != nil {
		return err
	}
	if err := b.drainFile(work); err != nil {
		return err
	}
	scan.clearBorrowedViews()
	return scan.cancel.err()
}

func (b *markBinding) drainFile(work *heapWorkBudget) error {
	if len(b.file.ends) == 0 {
		return nil
	}
	scan := &b.scan
	b.file.docs.Reset()
	start := 0
	for row, end := range b.file.ends {
		if err := scan.cancel.checkpoint(row); err != nil {
			return err
		}
		if _, err := b.file.docs.Append(b.file.data[start:end]); err != nil {
			return err
		}
		start = end
	}
	scan.ctx.s, scan.ctx.rows = &b.file.docs, b.file.docs.Len()
	scan.text = scan.text[:0]
	if err := scan.ctx.extract(b.plan.inner, nil, scan); err != nil {
		return err
	}
	if err := b.drainSelected(false, work); err != nil {
		return err
	}
	b.file.data, b.file.ends = b.file.data[:0], b.file.ends[:0]
	return nil
}

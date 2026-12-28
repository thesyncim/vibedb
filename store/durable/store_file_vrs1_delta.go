package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

type vrs1BaseKeyKind uint8

const (
	vrs1KeyUnknown vrs1BaseKeyKind = iota
	vrs1KeyInt64BE
	vrs1KeyOrderedInt64
	vrs1KeyInt64Decimal
)

const (
	vrs1KeyBitBE      uint8 = 1 << 0
	vrs1KeyBitOrdered uint8 = 1 << 1
	vrs1KeyBitDecimal uint8 = 1 << 2
)

type vrs1KeyTracker struct {
	possible uint8
	seen     bool
	tmp      [32]byte
}

func (kt *vrs1KeyTracker) reset() {
	kt.possible = vrs1KeyBitBE | vrs1KeyBitOrdered | vrs1KeyBitDecimal
	kt.seen = false
}

func (kt *vrs1KeyTracker) observe(key []byte, pk int64) {
	if kt.possible == 0 {
		return
	}
	kt.seen = true
	if (kt.possible & vrs1KeyBitBE) != 0 {
		if len(key) != 8 || int64(binary.BigEndian.Uint64(key)^0x8000000000000000) != pk {
			kt.possible &^= vrs1KeyBitBE
		}
	}
	if (kt.possible & vrs1KeyBitOrdered) != 0 {
		enc := orderedkey.AppendInt64Ascending(kt.tmp[:0], pk)
		if !bytes.Equal(key, enc) {
			kt.possible &^= vrs1KeyBitOrdered
		}
	}
	if (kt.possible & vrs1KeyBitDecimal) != 0 {
		enc := strconv.AppendInt(kt.tmp[:0], pk, 10)
		if !bytes.Equal(key, enc) {
			kt.possible &^= vrs1KeyBitDecimal
		}
	}
}

func (kt *vrs1KeyTracker) result() vrs1BaseKeyKind {
	if !kt.seen || kt.possible == 0 {
		return vrs1KeyUnknown
	}
	switch {
	case (kt.possible & vrs1KeyBitOrdered) != 0:
		return vrs1KeyOrderedInt64
	case (kt.possible & vrs1KeyBitBE) != 0:
		return vrs1KeyInt64BE
	case (kt.possible & vrs1KeyBitDecimal) != 0:
		return vrs1KeyInt64Decimal
	default:
		return vrs1KeyUnknown
	}
}

func decodeVRS1BaseKey(kind vrs1BaseKeyKind, key []byte) (int64, bool) {
	switch kind {
	case vrs1KeyInt64BE:
		if len(key) != 8 {
			return 0, false
		}
		return int64(binary.BigEndian.Uint64(key) ^ 0x8000000000000000), true
	case vrs1KeyOrderedInt64:
		var scratch [32]byte
		comp, out, next, err := orderedkey.DecodeComponent(scratch[:0], key, 0)
		if err != nil || next != len(key) || comp.Descending || comp.Kind != orderedkey.KindNumber {
			return 0, false
		}
		v, err := strconv.ParseInt(string(out[comp.PayloadStart:comp.PayloadEnd]), 10, 64)
		if err != nil {
			return 0, false
		}
		// Fail closed unless re-encoding reproduces key byte-for-byte.
		if !bytes.Equal(key, orderedkey.AppendInt64Ascending(scratch[:0], v)) {
			return 0, false
		}
		return v, true
	case vrs1KeyInt64Decimal:
		if len(key) == 0 || len(key) > 20 {
			return 0, false
		}
		v, err := strconv.ParseInt(string(key), 10, 64)
		if err != nil {
			return 0, false
		}
		var scratch [24]byte
		if !bytes.Equal(key, strconv.AppendInt(scratch[:0], v, 10)) {
			return 0, false
		}
		return v, true
	default:
		return 0, false
	}
}

// VRS1DeltaOverlay is the rows a table changed since its TableVRS1Index was
// built: base rows that no longer count, and the rows that replaced or joined
// them. A published overlay is immutable and safe for concurrent readers.
//
// Each overlay extends the one before it. The columns share their backing
// arrays, and a newer overlay only appends past the end of an older one, so
// taking in a change costs the change and not the overlay.
type VRS1DeltaOverlay struct {
	BaseIdentity SnapshotIdentity
	// Generation is the newest change in this overlay.
	Generation uint64
	// RowCount is the length of the columns below, dead rows included.
	RowCount int
	// EffectiveRowCount is the table's row count.
	EffectiveRowCount int
	PKCol             int

	PKVals []int64
	// DeadBase lists the base rows this overlay deleted or replaced, in no
	// particular order.
	DeadBase []int32

	Ints   [][]int64
	Floats [][]float64
	Bools  [][]bool
	Texts  [][][]byte
	nulls  [][]bool

	baseDead       []uint64 // bit per base row, nil when all count
	rowDead        []uint64 // bit per overlay row, nil when all count
	deadRows       int
	baseDeadShared bool
	rowDeadShared  bool

	// Epoch changes when overlay rows are renumbered.
	Epoch uint32
}

func copyVRS1Slice[T any](src []T) []T {
	if len(src) == 0 {
		return nil
	}
	dst := make([]T, len(src))
	copy(dst, src)
	return dst
}

func (d *VRS1DeltaOverlay) unshareBaseDead(words int) {
	if !d.baseDeadShared {
		if len(d.baseDead) < words {
			next := make([]uint64, words)
			copy(next, d.baseDead)
			d.baseDead = next
		}
		return
	}
	size := max(len(d.baseDead), words)
	next := make([]uint64, size)
	copy(next, d.baseDead)
	d.baseDead = next
	d.baseDeadShared = false
}

func (d *VRS1DeltaOverlay) unshareRowDead(words int) {
	if !d.rowDeadShared {
		for len(d.rowDead) < words {
			d.rowDead = append(d.rowDead, 0)
		}
		return
	}
	size := max(len(d.rowDead), words)
	next := make([]uint64, size)
	copy(next, d.rowDead)
	d.rowDead = next
	d.rowDeadShared = false
}

const (
	vrs1SlotEmpty uint8 = iota
	vrs1SlotUsed
	vrs1SlotTomb
)

type vrs1PKRowSlot struct {
	key   int64
	row   int32
	state uint8
}

// vrs1PKRowTable is a pointer-free open-addressed int64 -> int32 table.
type vrs1PKRowTable struct {
	slots []vrs1PKRowSlot
	count int
	tombs int
}

func mixI64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (t *vrs1PKRowTable) clear() {
	clear(t.slots)
	t.count = 0
	t.tombs = 0
}

func (t *vrs1PKRowTable) grow(nextCap int) {
	old := t.slots
	slots := make([]vrs1PKRowSlot, nextCap)
	mask := uint64(nextCap - 1)
	for _, s := range old {
		if s.state != vrs1SlotUsed {
			continue
		}
		for pos := mixI64(s.key) & mask; ; pos = (pos + 1) & mask {
			if slots[pos].state == vrs1SlotEmpty {
				slots[pos] = s
				break
			}
		}
	}
	t.slots = slots
	t.tombs = 0
}

func (t *vrs1PKRowTable) get(key int64) (int32, bool) {
	if t.count == 0 {
		return 0, false
	}
	mask := uint64(len(t.slots) - 1)
	for pos := mixI64(key) & mask; ; pos = (pos + 1) & mask {
		s := t.slots[pos]
		if s.state == vrs1SlotEmpty {
			return 0, false
		}
		if s.state == vrs1SlotUsed && s.key == key {
			return s.row, true
		}
	}
}

func (t *vrs1PKRowTable) set(key int64, row int32) {
	if len(t.slots) == 0 {
		t.grow(32)
	} else if (t.count+t.tombs+1)*2 > len(t.slots) {
		nextCap := len(t.slots)
		if t.count*2 >= len(t.slots)/2 {
			nextCap *= 2
		}
		t.grow(nextCap)
	}
	mask := uint64(len(t.slots) - 1)
	firstTomb := -1
	for pos := mixI64(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.state == vrs1SlotEmpty {
			if firstTomb >= 0 {
				t.slots[firstTomb] = vrs1PKRowSlot{key: key, row: row, state: vrs1SlotUsed}
				t.tombs--
			} else {
				*s = vrs1PKRowSlot{key: key, row: row, state: vrs1SlotUsed}
			}
			t.count++
			return
		}
		if s.state == vrs1SlotTomb {
			if firstTomb < 0 {
				firstTomb = int(pos)
			}
			continue
		}
		if s.key == key {
			s.row = row
			return
		}
	}
}

func (t *vrs1PKRowTable) delete(key int64) {
	if t.count == 0 {
		return
	}
	mask := uint64(len(t.slots) - 1)
	for pos := mixI64(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.state == vrs1SlotEmpty {
			return
		}
		if s.state == vrs1SlotUsed && s.key == key {
			*s = vrs1PKRowSlot{state: vrs1SlotTomb}
			t.count--
			t.tombs++
			return
		}
	}
}

// AppendDead writes one bit per base row and then per overlay row, set where
// the row no longer counts. It returns nil when every row counts.
func (d *VRS1DeltaOverlay) AppendDead(dst []uint64, baseRows int) []uint64 {
	if d.baseDead == nil && d.rowDead == nil {
		return nil
	}
	dst = append(dst, d.baseDead...)
	for words := (baseRows + d.RowCount + 63) >> 6; len(dst) < words; {
		dst = append(dst, 0)
	}
	for i, word := range d.rowDead {
		for ; word != 0; word &= word - 1 {
			row := baseRows + i<<6 + bits.TrailingZeros64(word)
			dst[row>>6] |= 1 << (uint(row) & 63)
		}
	}
	return dst
}

// IsNull reports whether column col at delta row r is NULL.
func (d *VRS1DeltaOverlay) IsNull(col, r int) bool {
	if d == nil || col < 0 || col >= len(d.nulls) {
		return true
	}
	return d.nulls[col][r]
}

// BaseDead reports whether the overlay deleted or replaced a base row.
func (d *VRS1DeltaOverlay) BaseDead(row int) bool {
	return d != nil && d.baseDead != nil && d.baseDead[row>>6]&(1<<(uint(row)&63)) != 0
}

// RowDead reports whether a later change deleted or replaced overlay row r.
func (d *VRS1DeltaOverlay) RowDead(r int) bool {
	return d.rowDead != nil && r>>6 < len(d.rowDead) && d.rowDead[r>>6]&(1<<(uint(r)&63)) != 0
}

// AllRowsLive reports whether every overlay row counts.
func (d *VRS1DeltaOverlay) AllRowsLive() bool { return d.deadRows == 0 }

// vrs1DeltaBuilder turns a table's logged changes into overlays of one base
// copy. Readers take turns: whoever finds the newest overlay behind the table
// brings it up to date for everybody.
type vrs1DeltaBuilder struct {
	mu      sync.Mutex
	log     *rowChangeLog
	waiting [][]rowChange // taken from the log, not yet visible or not yet applied
	rowOf   vrs1PKRowTable
	text    []byte
	entries [32]vibejson.IndexEntry
}

// changesCurrent reports whether every logged change is at or below
// generation. The writer logs before it publishes, so no newer row is visible.
func (idx *TableVRS1Index) changesCurrent(generation uint64) bool {
	log := idx.builder.log
	return !log.broken.Load() && log.last.Load() <= generation
}

// AttachedVRS1Current is AttachedVRS1LiveWithDelta for a reader with a cheaper
// way to its rows: it returns false when changes wait to be applied.
func (c *Table) AttachedVRS1Current() (*TableVRS1Index, *VRS1DeltaOverlay, bool) {
	if c == nil {
		return nil, nil, false
	}
	idx := c.attachedVRS1.Load()
	if idx == nil || idx.builder == nil {
		return nil, nil, false
	}
	delta := idx.delta.Load()
	generation := idx.Identity.Generation
	if delta != nil {
		generation = delta.Generation
	}
	return idx, delta, idx.changesCurrent(generation)
}

// AttachedVRS1LiveWithDelta returns c's attached TableVRS1Index and the rows
// changed since it was built, nil when there are none. Together they hold
// exactly the table's visible rows. It returns false when there is no copy or
// too much changed for this one to be worth keeping.
func (c *Table) AttachedVRS1LiveWithDelta() (*TableVRS1Index, *VRS1DeltaOverlay, bool) {
	if c == nil {
		return nil, nil, false
	}
	idx, delta, ok := c.AttachedVRS1Current()
	if ok || idx == nil {
		return idx, delta, ok
	}
	delta, ok = idx.builder.update(c, idx)
	if !ok {
		c.dropRowChanges(idx.builder.log)
		return nil, nil, false
	}
	return idx, delta, true
}

// update applies every change visible now and publishes the result.
func (b *vrs1DeltaBuilder) update(c *Table, idx *TableVRS1Index) (*VRS1DeltaOverlay, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.log.broken.Load() {
		return nil, false
	}
	// The changes up to this cut are in the log by now, or in b.waiting.
	view := c.observeLogicalView(true)
	b.waiting = append(b.waiting, b.log.take()...)
	if b.log.broken.Load() {
		return nil, false
	}
	previous := idx.delta.Load()
	if len(b.waiting) == 0 || b.waiting[0][0].generation > view.generation {
		return previous, true
	}
	if idx.baseKeyKind == vrs1KeyUnknown || idx.PKCol < 0 || idx.schema == nil {
		return nil, false
	}
	next, ok := b.apply(idx, previous, view.generation)
	if !ok {
		b.log.breakOff()
		return nil, false
	}
	idx.delta.Store(next)
	return next, true
}

// apply extends previous by the waiting changes up to generation.
func (b *vrs1DeltaBuilder) apply(idx *TableVRS1Index, previous *VRS1DeltaOverlay, generation uint64) (*VRS1DeltaOverlay, bool) {
	d := idx.newDeltaOverlay(previous)
	for len(b.waiting) > 0 {
		chunk := b.waiting[0]
		applied := 0
		for applied < len(chunk) && chunk[applied].generation <= generation {
			change := &chunk[applied]
			if change.generation > idx.Identity.Generation && !b.applyChange(idx, d, change) {
				return nil, false
			}
			applied++
		}
		if applied < len(chunk) {
			b.waiting[0] = chunk[applied:]
			break
		}
		b.waiting[0] = nil
		b.waiting = b.waiting[1:]
		b.log.giveBack(chunk)
	}
	if d.RowCount > rowChangeLimit(idx.RowCount) {
		if d.deadRows*2 < d.RowCount {
			return nil, false
		}
		d = b.dropDeadRows(idx, d)
	}
	return d, true
}

// newDeltaOverlay returns a private overlay that starts as previous.
func (idx *TableVRS1Index) newDeltaOverlay(previous *VRS1DeltaOverlay) *VRS1DeltaOverlay {
	var hasInt, hasFloat, hasBool, hasText bool
	for _, c := range idx.schema.cols {
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			hasInt = true
		case TypedColFloat64:
			hasFloat = true
		case TypedColBool:
			hasBool = true
		case TypedColText:
			hasText = true
		}
	}
	if previous != nil {
		d := *previous
		if hasInt {
			d.Ints = copyVRS1Slice(d.Ints)
		}
		if hasFloat {
			d.Floats = copyVRS1Slice(d.Floats)
		}
		if hasBool {
			d.Bools = copyVRS1Slice(d.Bools)
		}
		if hasText {
			d.Texts = copyVRS1Slice(d.Texts)
		}
		d.nulls = copyVRS1Slice(d.nulls)
		// Share dead bitmaps copy-on-write so insert-only updates copy neither.
		d.baseDeadShared = d.baseDead != nil
		d.rowDeadShared = d.rowDead != nil
		return &d
	}
	columns := len(idx.schema.cols)
	d := &VRS1DeltaOverlay{
		BaseIdentity:      idx.Identity,
		EffectiveRowCount: idx.RowCount,
		PKCol:             idx.PKCol,
		nulls:             make([][]bool, columns),
	}
	if hasInt {
		d.Ints = make([][]int64, columns)
	}
	if hasFloat {
		d.Floats = make([][]float64, columns)
	}
	if hasBool {
		d.Bools = make([][]bool, columns)
	}
	if hasText {
		d.Texts = make([][][]byte, columns)
	}
	return d
}

func (b *vrs1DeltaBuilder) applyChange(idx *TableVRS1Index, d *VRS1DeltaOverlay, change *rowChange) bool {
	pk, ok := decodeVRS1BaseKey(idx.baseKeyKind, change.key)
	if !ok {
		return false
	}
	existed := false
	if old, found := b.rowOf.get(pk); found {
		d.unshareRowDead((int(old) >> 6) + 1)
		d.rowDead[old>>6] |= 1 << (uint(old) & 63)
		d.deadRows++
		b.rowOf.delete(pk)
		existed = true
	} else if row, found, err := idx.LookupInt64Key(pk); err != nil {
		return false
	} else if found && !d.BaseDead(row) {
		d.unshareBaseDead((idx.RowCount + 63) >> 6)
		d.baseDead[row>>6] |= 1 << (uint(row) & 63)
		d.DeadBase = append(d.DeadBase, int32(row))
		existed = true
	}
	d.Generation = change.generation
	if existed {
		d.EffectiveRowCount--
	}
	if change.value == nil {
		return true
	}
	if !b.appendRow(idx.schema, d, change.value) || d.PKVals[d.RowCount-1] != pk {
		return false
	}
	b.rowOf.set(pk, int32(d.RowCount-1))
	d.EffectiveRowCount++
	return true
}

// appendRow decodes one stored row onto the end of d's columns.
func (b *vrs1DeltaBuilder) appendRow(schema *TypedTupleSchema, d *VRS1DeltaOverlay, value []byte) bool {
	if IsTypedTuple(value) {
		if !b.appendTuple(schema, d, value) {
			return false
		}
	} else if !b.appendDocument(schema, d, value) {
		return false
	}
	if d.nulls[d.PKCol][d.RowCount] {
		return false
	}
	d.PKVals = append(d.PKVals, d.Ints[d.PKCol][d.RowCount])
	d.RowCount++
	return true
}

func (b *vrs1DeltaBuilder) appendTuple(schema *TypedTupleSchema, d *VRS1DeltaOverlay, tuple []byte) bool {
	if schema.validateHeader(tuple) != nil {
		return false
	}
	bitmap := tuple[typedTupleHeaderBytes:schema.fixedStart]
	fixed := tuple[schema.fixedStart:schema.varOffStart]
	varOff := tuple[schema.varOffStart:schema.varDataOff]
	varData := tuple[schema.varDataOff:]
	start := uint32(0)
	for i, c := range schema.cols {
		isNull := bitmap[i>>3]&(1<<(uint(i)&7)) != 0
		d.nulls[i] = append(d.nulls[i], isNull)
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			v := int64(0)
			if !isNull {
				v = int64(binary.LittleEndian.Uint64(fixed[c.offset:]))
			}
			d.Ints[i] = append(d.Ints[i], v)
		case TypedColFloat64:
			v := 0.0
			if !isNull {
				v = math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:]))
			}
			d.Floats[i] = append(d.Floats[i], v)
		case TypedColBool:
			d.Bools[i] = append(d.Bools[i], !isNull && fixed[c.offset] == 1)
		case TypedColText:
			end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
			if end < start || uint64(end) > uint64(len(varData)) {
				return false
			}
			var text []byte
			if !isNull {
				text = b.keepText(varData[start:end])
			}
			start = end
			d.Texts[i] = append(d.Texts[i], text)
		default:
			return false
		}
	}
	return true
}

func (b *vrs1DeltaBuilder) appendDocument(schema *TypedTupleSchema, d *VRS1DeltaOverlay, doc []byte) bool {
	index, err := vibejson.BuildIndex(doc, b.entries[:])
	var root vibejson.Node
	if errors.Is(err, document.ErrIndexFull) {
		parsed, err := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
		if err != nil {
			return false
		}
		root = parsed.Node()
	} else if err != nil {
		return false
	} else {
		root = index.Root()
	}
	for i, c := range schema.cols {
		node, exists := root.Get(schema.names[i])
		isNull := !exists || node.Kind() == document.Null
		d.nulls[i] = append(d.nulls[i], isNull)
		ok := true
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			v := int64(0)
			if !isNull {
				ok = node.Kind() == document.Number
				if ok {
					v, ok = node.Int64()
				}
			}
			d.Ints[i] = append(d.Ints[i], v)
		case TypedColFloat64:
			v := 0.0
			if !isNull {
				ok = node.Kind() == document.Number
				if ok {
					v, ok = node.Float64()
				}
			}
			d.Floats[i] = append(d.Floats[i], v)
		case TypedColBool:
			v := false
			if !isNull {
				ok = node.Kind() == document.Bool
				if ok {
					v, ok = node.Bool()
				}
			}
			d.Bools[i] = append(d.Bools[i], v)
		case TypedColText:
			var text []byte
			if !isNull {
				ok = node.Kind() == document.String
				if ok {
					if raw, clean := node.StringBytes(); clean {
						text = b.keepText(raw)
					} else if text, ok = node.AppendText(nil); ok && text == nil {
						text = []byte{}
					}
				}
			}
			d.Texts[i] = append(d.Texts[i], text)
		default:
			return false
		}
		if !ok {
			return false
		}
	}
	return true
}

// keepText copies text into memory the overlays own.
func (b *vrs1DeltaBuilder) keepText(text []byte) []byte {
	if cap(b.text)-len(b.text) < len(text) {
		b.text = make([]byte, 0, max(len(text), 16<<10))
	}
	at := len(b.text)
	b.text = append(b.text, text...)
	return b.text[at:len(b.text):len(b.text)]
}

// dropDeadRows copies d's live rows, so that rows written again and again do
// not use up the overlay.
func (b *vrs1DeltaBuilder) dropDeadRows(idx *TableVRS1Index, d *VRS1DeltaOverlay) *VRS1DeltaOverlay {
	next := *d
	live := d.RowCount - d.deadRows
	next.PKVals = keepLiveRows(d, d.PKVals, live)
	next.Ints = make([][]int64, len(d.Ints))
	next.Floats = make([][]float64, len(d.Floats))
	next.Bools = make([][]bool, len(d.Bools))
	next.Texts = make([][][]byte, len(d.Texts))
	next.nulls = make([][]bool, len(d.nulls))
	b.text = nil
	for i, c := range idx.schema.cols {
		next.nulls[i] = keepLiveRows(d, d.nulls[i], live)
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			next.Ints[i] = keepLiveRows(d, d.Ints[i], live)
		case TypedColFloat64:
			next.Floats[i] = keepLiveRows(d, d.Floats[i], live)
		case TypedColBool:
			next.Bools[i] = keepLiveRows(d, d.Bools[i], live)
		case TypedColText:
			next.Texts[i] = keepLiveRows(d, d.Texts[i], live)
			for r, text := range next.Texts[i] {
				if text != nil {
					next.Texts[i][r] = b.keepText(text)
				}
			}
		}
	}
	next.RowCount, next.deadRows, next.rowDead, next.rowDeadShared = live, 0, nil, false
	next.Epoch++
	b.rowOf.clear()
	for r, pk := range next.PKVals {
		b.rowOf.set(pk, int32(r))
	}
	return &next
}

func keepLiveRows[T any](d *VRS1DeltaOverlay, column []T, live int) []T {
	kept := make([]T, 0, live+live/4)
	for r, v := range column {
		if !d.RowDead(r) {
			kept = append(kept, v)
		}
	}
	return kept
}

// AttachVRS1 installs idx as c's columnar copy. A copy of the current rows
// then follows every later write; any other copy serves no reads.
func (c *Table) AttachVRS1(idx *TableVRS1Index) {
	if c == nil {
		return
	}
	if idx != nil && idx.builder == nil {
		c.writer.Lock()
		if !c.closed && idx.matchesVisibleRoot(c) {
			idx.builder = &vrs1DeltaBuilder{log: c.startRowChangesLocked()}
		}
		c.writer.Unlock()
	}
	c.attachedVRS1.Store(idx)
}

// BuildVRS1 copies c's rows into columns, attaches the copy and returns it
// with the rows changed meanwhile. Concurrent callers share one build.
func (c *Table) BuildVRS1(schema *TypedTupleSchema, pkCol int) (*TableVRS1Index, *VRS1DeltaOverlay, error) {
	c.vrs1Build.Lock()
	defer c.vrs1Build.Unlock()
	if idx, delta, ok := c.AttachedVRS1LiveWithDelta(); ok && idx.SchemaHash == schema.hash() {
		return idx, delta, nil
	}
	c.writer.Lock()
	if c.closed {
		c.writer.Unlock()
		return nil, nil, ErrClosed
	}
	// Log first, then read: a write between the two is in both, and the
	// overlay skips changes the copy already has.
	log := c.startRowChangesLocked()
	c.writer.Unlock()
	snapshot, err := c.Snapshot()
	if err != nil {
		return nil, nil, err
	}
	idx, err := snapshot.BuildVRS1(schema, pkCol)
	_ = snapshot.Close()
	if err != nil {
		return nil, nil, err
	}
	idx.builder = &vrs1DeltaBuilder{log: log}
	c.attachedVRS1.Store(idx)
	if idx, delta, ok := c.AttachedVRS1LiveWithDelta(); ok {
		return idx, delta, nil
	}
	return nil, nil, errVRS1Outrun
}

// errVRS1Outrun reports a table that changed more than a copy can follow while
// the copy was being built.
var errVRS1Outrun = errors.New("vibedb: table changed too much during its columnar copy")

package query

import (
	"container/heap"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"slices"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CanPageOrder reports whether this projection can be globally ordered
// without retaining its input. Scalar and window stages need their own sort.
func (s *Statement) CanPageOrder() bool {
	if s == nil || s.tree == nil || s.nested != nil || s.extAgg != nil || s.distinctOn != nil || s.RequiresCatalog() {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Extensions != nil || t.Distinct || t.LockMode != sqlast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Query != nil || t.Correlation != nil ||
		len(t.Windows) != 0 || len(t.OrderBy) == 0 || len(t.GroupBy) != 0 || t.Having != nil {
		return false
	}
	for _, col := range t.Columns {
		if col.Path == nil || col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil {
			return false
		}
	}
	for _, term := range t.OrderBy {
		if term.Scalar != nil || term.Path == nil && term.Output == 0 {
			return false
		}
	}
	return true
}

// orderedRowDesc indexes one encoded row inside OrderedPages.data. It contains
// zero Go pointers so the GC never scans buffered rows regardless of sort size.
// The top two bits of lenAndKey store the primary ORDER BY key class so int64
// and NULL comparisons stay inside desc without touching data.
type orderedRowDesc struct {
	key       uint64
	ordinal   uint64
	off       uint32
	lenAndKey uint32
}

const (
	orderedRowDescBytes = 24
	slabLenMask         = (1 << 30) - 1
	slabKeyShift        = 30
	slabKeySlow         = 0
	slabKeyNull         = 1
	slabKeyInt          = 2
)

func (d orderedRowDesc) rowLen() uint32   { return d.lenAndKey & slabLenMask }
func (d orderedRowDesc) keyClass() uint32 { return d.lenAndKey >> slabKeyShift }

func orderedPrimaryKey(s scalar, dir Direction) (key uint64, class uint32) {
	switch s.kind {
	case kindNull:
		return 0, slabKeyNull
	case kindNumber:
		if s.isInt {
			k := uint64(s.ival) ^ (1 << 63)
			if dir.descending() {
				k = ^k
			}
			return k, slabKeyInt
		}
	}
	return 0, slabKeySlow
}

const (
	slabKindMask byte = 0x07
	// Per-kind tag flags:
	//   kindNull:      A = explicit JSON null (raw != nil) vs absent path
	//   kindBool:      A = true
	//   kindNumber:    A = isInt; B = has num bytes; C = has separate raw != num; D = raw == num
	//   kindString:    A = raw is strictly `"`+sval+`"` (stored once); B = (when !A) has raw bytes
	//   kindContainer: A = has non-empty sval
	slabFlagA byte = 0x08
	slabFlagB byte = 0x10
	slabFlagC byte = 0x20
	slabFlagD byte = 0x40
)

// OrderedPages sorts independent pages of a path projection in a single
// global order. Buffered rows live in a pointer-free byte slab (data + desc)
// so resident sorts add zero GC scanning work. It retains the best
// offset+limit candidates when practical, spilling sorted runs and merging
// them lazily for larger windows. Close is required even if Add fails or the
// consumer stops before the last page.
type OrderedPages struct {
	statement     *Statement
	exec          *Exec
	p             *plan
	desc          []orderedRowDesc
	data          []byte
	spareData     []byte
	rows          []fileRow
	buf           []scalar
	arena, spare  fileArena
	ordinal       uint64
	bytes, target int64
	node          ownedNodeAccount
	manager       spillManager
	runs          []spillRun
	levels        []uint8
	merge         *rowHeap
	started       bool
	seekable      bool
	sortedRun     spillRun
	at, skip      int
	budget        PageBudget
	shared        bool
	carrier       *OrderedPages
}

// A single transferable set of arrays across all plans keeps a medium sort
// from growing its arrays on every execution without pinning them per plan.
// Only a sort that previously overflowed its private allowance tries to
// borrow the slot. Neither contention nor an empty slot blocks execution.
const sharedSortBytes = 512 << 10

var sharedSort atomic.Pointer[OrderedPages]

func (o *OrderedPages) borrowScratch() {
	if scratch := sharedSort.Swap(nil); scratch != nil {
		o.desc, o.data, o.spareData = scratch.desc, scratch.data, scratch.spareData
		o.rows, o.buf = scratch.rows, scratch.buf
		o.arena, o.spare = scratch.arena, scratch.spare
		*scratch = OrderedPages{}
		o.carrier = scratch
	}
}

// Add consumes a borrowed page. Bind parameters, execution options and the
// statement must remain fixed through the last call to Next.
func (o *OrderedPages) Add(s *Statement, e *Exec, seg *store.Segment, args []any) error {
	if o.started || e == nil || seg == nil || s == nil || len(args) != s.params || o.statement != nil && (o.statement != s || o.exec != e) {
		return errors.New("query: invalid ordered page execution")
	}
	if o.statement == nil {
		if !s.CanPageOrder() {
			return errors.New("query: not a pageable sort")
		}
		if _, err := normalizeIntermediateBytes(e.Options); err != nil {
			return err
		}
		if err := s.bind(args); err != nil {
			return err
		}
		if o.shared {
			o.borrowScratch()
		}
		o.statement, o.exec = s, e
		o.skip = s.offset
		opts, err := normalizeFileOptions(e.Options)
		if err != nil {
			return err
		}
		o.target = min(opts.mergeBytes/2, 1<<20)
		if b := e.Options.IntermediateBytes; b > 0 {
			o.target = min(o.target, b)
		}
		o.manager = newSpillManager(opts.spillDir, nil, nil, 0, nil, opts.spillBytes, e.Options.Cancel)
		o.node.bind(e.Options.Memory)
	}
	e.Workspace.orderedPages = o
	defer func() { e.Workspace.orderedPages = nil }()
	return s.translateSQLPathComparisonError(s.q.RunInto(e, FromSegment(seg)))
}

// Capture keys before projection drops hidden ORDER BY columns. Order keys
// are encoded before projected values so comparisons skip projection bytes.
// Ordinals break ties identically across input pages, in-memory runs and spill files.
func (o *OrderedPages) collect(p *plan, ctx *execCtx, selected []int) error {
	o.p = p
	firstDir := p.order[0].dir
	firstVal := p.order[0].value
	for i, row := range selected {
		if err := cancellationCheckpoint(o.manager.cancel, i); err != nil {
			return err
		}
		start := len(o.data)
		for _, c := range p.order {
			o.data = appendSlabScalar(o.data, ctx.values[c.value][row])
		}
		for _, c := range p.columns {
			if c.value < 0 {
				o.data = append(o.data, byte(kindNull))
			} else {
				o.data = appendSlabScalar(o.data, ctx.values[c.value][row])
			}
		}
		rowLen := len(o.data) - start
		rowCost := int64(rowLen) + orderedRowDescBytes
		if len(o.desc) > 0 && (o.bytes+rowCost > o.target || uint64(start)+uint64(rowLen) > math.MaxUint32) {
			o.spareData = append(o.spareData[:0], o.data[start:]...)
			o.data = o.data[:start]
			if err := o.flush(); err != nil {
				return err
			}
			if err := o.node.charge(rowCost); err != nil {
				return err
			}
			if uint64(len(o.spareData)) > math.MaxUint32 {
				return ErrSpillBudget
			}
			o.data = append(o.data[:0], o.spareData...)
			start = 0
		} else if err := o.node.charge(o.bytes + rowCost); err != nil {
			o.data = o.data[:start]
			return err
		}
		if uint64(start)+uint64(rowLen) > math.MaxUint32 || rowLen > slabLenMask {
			o.data = o.data[:start]
			return ErrSpillBudget
		}
		key, keyClass := orderedPrimaryKey(ctx.values[firstVal][row], firstDir)
		o.desc = append(o.desc, orderedRowDesc{
			key:       key,
			ordinal:   o.ordinal,
			off:       uint32(start),
			lenAndKey: uint32(rowLen) | (keyClass << slabKeyShift),
		})
		o.ordinal++
		o.bytes += rowCost
	}
	if p.hasLimit && len(o.desc)/2 >= p.limit && len(o.desc) > p.limit {
		if err := o.trim(); err != nil {
			return err
		}
		o.compactSlab()
	}
	return nil
}

func (o *OrderedPages) compactSlab() {
	if len(o.desc) == 0 {
		o.data = o.data[:0]
		o.bytes = 0
		return
	}
	o.spareData = o.spareData[:0]
	for i := range o.desc {
		d := &o.desc[i]
		off := len(o.spareData)
		rlen := d.rowLen()
		o.spareData = append(o.spareData, o.data[d.off:d.off+rlen]...)
		d.off = uint32(off)
	}
	o.data = o.data[:0]
	o.data, o.spareData = o.spareData, o.data
	o.bytes = int64(len(o.data)) + int64(len(o.desc))*orderedRowDescBytes
}

func compareDescOrdinal(a, b orderedRowDesc) int {
	if a.ordinal < b.ordinal {
		return -1
	}
	if a.ordinal > b.ordinal {
		return 1
	}
	return 0
}

func (o *OrderedPages) compareFunc() func(a, b orderedRowDesc) int {
	data := o.data
	order := o.p.order
	firstDir := order[0].dir
	nullsFirst := firstDir.nullsFirst()
	if len(order) == 1 {
		return func(a, b orderedRowDesc) int {
			ac, bc := a.keyClass(), b.keyClass()
			if ac == slabKeyInt && bc == slabKeyInt {
				if a.key < b.key {
					return -1
				}
				if a.key > b.key {
					return 1
				}
				return compareDescOrdinal(a, b)
			}
			if ac == slabKeyNull || bc == slabKeyNull {
				if ac == bc {
					return compareDescOrdinal(a, b)
				}
				if (ac == slabKeyNull) == nullsFirst {
					return -1
				}
				return 1
			}
			ab := data[a.off : a.off+a.rowLen()]
			bb := data[b.off : b.off+b.rowLen()]
			c, _, _ := compareSlabScalar(ab, 0, bb, 0, firstDir)
			if c != 0 {
				return c
			}
			return compareDescOrdinal(a, b)
		}
	}
	return func(a, b orderedRowDesc) int {
		ac, bc := a.keyClass(), b.keyClass()
		if ac == slabKeyInt && bc == slabKeyInt {
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
		} else if ac == slabKeyNull || bc == slabKeyNull {
			if ac != bc {
				if (ac == slabKeyNull) == nullsFirst {
					return -1
				}
				return 1
			}
		}
		ab := data[a.off : a.off+a.rowLen()]
		bb := data[b.off : b.off+b.rowLen()]
		ap, bp := 0, 0
		if ac != slabKeySlow && ac == bc {
			// Primary keys already matched; advance past them in both rows.
			ap = skipSlabScalar(ab, 0)
			bp = skipSlabScalar(bb, 0)
			for _, ord := range order[1:] {
				var c int
				c, ap, bp = compareSlabScalar(ab, ap, bb, bp, ord.dir)
				if c != 0 {
					return c
				}
			}
			return compareDescOrdinal(a, b)
		}
		for _, ord := range order {
			var c int
			c, ap, bp = compareSlabScalar(ab, ap, bb, bp, ord.dir)
			if c != 0 {
				return c
			}
		}
		return compareDescOrdinal(a, b)
	}
}

func (o *OrderedPages) sortDesc() {
	if len(o.desc) <= 1 {
		return
	}
	slices.SortFunc(o.desc, o.compareFunc())
}

func (o *OrderedPages) trim() error {
	if !o.p.hasLimit || len(o.desc) <= o.p.limit {
		return nil
	}
	if len(o.p.order) == 1 && len(o.desc) > 32 && o.p.limit > 0 && o.p.limit <= len(o.desc)/4 {
		top, ok, err := trimSingleIntDesc(o.desc, o.p.limit, o.p.order[0].dir.nullsFirst(), o.manager.cancel)
		if err != nil {
			return err
		}
		if ok {
			o.desc = top
			return nil
		}
	}
	top, err := topNFuncCancelable(o.desc, o.p.limit, o.manager.cancel, o.compareFunc())
	if err != nil {
		return err
	}
	o.desc = top
	return nil
}

// orderedDescLess reports whether a sorts strictly before b when both belong to
// {slabKeyInt, slabKeyNull}. It uses pre-flipped order-preserving uint64 keys
// and ascending row ordinals, matching OrderedPages.compareFunc with zero
// closure calls and zero slab dereferences.
func orderedDescLess(a, b orderedRowDesc, nullsFirst bool) bool {
	ac, bc := a.keyClass(), b.keyClass()
	if ac == slabKeyInt && bc == slabKeyInt {
		if a.key != b.key {
			return a.key < b.key
		}
		return a.ordinal < b.ordinal
	}
	if ac == bc {
		return a.ordinal < b.ordinal
	}
	return (ac == slabKeyNull) == nullsFirst
}

func siftDownOrderedDesc(heap []orderedRowDesc, root int, nullsFirst bool) {
	n := len(heap)
	for {
		left := 2*root + 1
		if left >= n {
			return
		}
		worst := left
		if right := left + 1; right < n && orderedDescLess(heap[left], heap[right], nullsFirst) {
			worst = right
		}
		if !orderedDescLess(heap[root], heap[worst], nullsFirst) {
			return
		}
		heap[root], heap[worst] = heap[worst], heap[root]
		root = worst
	}
}

// trimSingleIntDesc performs in-place Top-K selection on o.desc when all keys
// are int64 or NULL. Every modification is a swap so returning ok=false upon
// encountering slabKeySlow leaves o.desc a valid permutation for fallback.
func trimSingleIntDesc(
	items []orderedRowDesc,
	k int,
	nullsFirst bool,
	cancel *CancelFlag,
) ([]orderedRowDesc, bool, error) {
	n := len(items)
	for i := range k {
		if items[i].keyClass() == slabKeySlow {
			return items, false, nil
		}
	}
	heap := items[:k]
	for i := k/2 - 1; i >= 0; i-- {
		siftDownOrderedDesc(heap, i, nullsFirst)
	}
	cut := heap[0]
	cutClass := cut.keyClass()
	for i := k; i < n; i++ {
		if cancel != nil && i&4095 == 0 {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return nil, true, err
			}
		}
		cand := items[i]
		cc := cand.keyClass()
		if cc == slabKeySlow {
			return items, false, nil
		}
		if cc == slabKeyInt && cutClass == slabKeyInt {
			if cand.key > cut.key || (cand.key == cut.key && cand.ordinal >= cut.ordinal) {
				continue
			}
		} else if !orderedDescLess(cand, cut, nullsFirst) {
			continue
		}
		heap[0], items[i] = items[i], heap[0]
		siftDownOrderedDesc(heap, 0, nullsFirst)
		cut = heap[0]
		cutClass = cut.keyClass()
	}
	for end := k - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		siftDownOrderedDesc(heap[:end], 0, nullsFirst)
	}
	if cancel != nil {
		if err := cancellationError(cancel); err != nil {
			return nil, true, err
		}
	}
	return heap, true, nil
}

// materializeRange decodes o.desc[start:end] into o.rows and o.buf, borrowing
// variable-width bytes directly from o.data without copying.
func (o *OrderedPages) materializeRange(start, end int) []fileRow {
	count := end - start
	if count <= 0 {
		o.rows = o.rows[:0]
		o.buf = o.buf[:0]
		return o.rows
	}
	nOrder := len(o.p.order)
	nCols := len(o.p.columns)
	stride := nCols + nOrder
	o.rows = resize(o.rows, count)
	o.buf = resize(o.buf, count*stride)
	data := o.data
	for i := range count {
		d := o.desc[start+i]
		b := data[d.off : d.off+d.rowLen()]
		scalars := o.buf[i*stride : (i+1)*stride]
		values := scalars[:nCols]
		order := scalars[nCols:]
		pos := 0
		for j := range nOrder {
			order[j], pos = decodeSlabScalar(b, pos)
		}
		for j := range nCols {
			values[j], pos = decodeSlabScalar(b, pos)
		}
		o.rows[i] = fileRow{values: values, order: order, ordinal: d.ordinal}
	}
	return o.rows
}

func (o *OrderedPages) clearMaterialized() {
	clear(o.rows)
	o.rows = o.rows[:0]
	clear(o.buf)
	o.buf = o.buf[:0]
}

func (o *OrderedPages) flush() error {
	if len(o.desc) == 0 {
		return nil
	}
	if err := o.trim(); err != nil {
		return err
	}
	o.sortDesc()
	rows := o.materializeRange(0, len(o.desc))
	defer o.clearMaterialized()
	run, err := o.manager.writeRows(o.p, rows)
	if err != nil {
		return err
	}
	// Treat runs like base-F digits. Every full level merges once into
	// the next level. This bounds metadata and directory entries without
	// repeatedly rewriting the oldest run for each incoming page.
	for level := uint8(0); ; level++ {
		o.runs = append(o.runs, run)
		o.levels = append(o.levels, level)
		start := len(o.runs) - maxSpillFanIn
		if start < 0 || o.levels[start] != level {
			break
		}
		run, err = o.manager.mergeRowRuns(o.p, o.runs[start:])
		if err != nil {
			return err
		}
		for _, old := range o.runs[start:] {
			if err := o.manager.remove(old); err != nil {
				return err
			}
		}
		clear(o.runs[start:])
		o.runs = o.runs[:start]
		o.levels = o.levels[:start]
	}
	o.desc = o.desc[:0]
	o.data = o.data[:0]
	o.bytes = 0
	return nil
}

func appendSlabScalar(dst []byte, s scalar) []byte {
	tag := byte(s.kind)
	switch s.kind {
	case kindNull:
		if s.raw != nil {
			tag |= slabFlagA
		}
		return append(dst, tag)
	case kindBool:
		if s.bval {
			tag |= slabFlagA
		}
		return append(dst, tag)
	case kindNumber:
		if s.isInt {
			tag |= slabFlagA
			if len(s.num) == 0 && len(s.raw) == 0 {
				return binary.AppendVarint(append(dst, tag), s.ival)
			}
		}
		if len(s.num) > 0 {
			tag |= slabFlagB
		}
		if len(s.raw) > 0 {
			if equalBytes(s.raw, s.num) {
				tag |= slabFlagD
			} else {
				tag |= slabFlagC
			}
		}
		dst = append(dst, tag)
		if tag&slabFlagA != 0 {
			dst = binary.AppendVarint(dst, s.ival)
		}
		if tag&slabFlagB != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.num)))
			dst = append(dst, s.num...)
		}
		if tag&slabFlagC != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
			dst = append(dst, s.raw...)
		}
		return dst
	case kindString:
		if len(s.raw) == len(s.sval)+2 && s.raw[0] == '"' && s.raw[len(s.raw)-1] == '"' &&
			byteview.String(s.raw[1:len(s.raw)-1]) == s.sval {
			tag |= slabFlagA
			dst = append(dst, tag)
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
			return append(dst, s.raw...)
		}
		if len(s.raw) > 0 {
			tag |= slabFlagB
		}
		dst = append(dst, tag)
		dst = binary.AppendUvarint(dst, uint64(len(s.sval)))
		dst = append(dst, s.sval...)
		if tag&slabFlagB != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
			dst = append(dst, s.raw...)
		}
		return dst
	case kindContainer:
		if len(s.sval) > 0 {
			tag |= slabFlagA
		}
		dst = append(dst, tag)
		dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
		dst = append(dst, s.raw...)
		if tag&slabFlagA != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.sval)))
			dst = append(dst, s.sval...)
		}
		return dst
	default:
		return append(dst, tag)
	}
}

func decodeSlabScalar(b []byte, pos int) (scalar, int) {
	tag := b[pos]
	pos++
	switch scalarKind(tag & slabKindMask) {
	case kindNull:
		var raw []byte
		if tag&slabFlagA != 0 {
			raw = nullBytes
		}
		return scalar{kind: kindNull, raw: raw}, pos
	case kindBool:
		bval := tag&slabFlagA != 0
		raw := falseBytes
		if bval {
			raw = trueBytes
		}
		return scalar{kind: kindBool, bval: bval, raw: raw}, pos
	case kindNumber:
		s := scalar{kind: kindNumber, isInt: tag&slabFlagA != 0}
		if s.isInt {
			ival, n := binary.Varint(b[pos:])
			s.ival = ival
			pos += n
		}
		if tag&slabFlagB != 0 {
			l, n := binary.Uvarint(b[pos:])
			pos += n
			s.num = b[pos : pos+int(l)]
			pos += int(l)
		}
		if tag&slabFlagD != 0 {
			s.raw = s.num
		} else if tag&slabFlagC != 0 {
			l, n := binary.Uvarint(b[pos:])
			pos += n
			s.raw = b[pos : pos+int(l)]
			pos += int(l)
		}
		return s, pos
	case kindString:
		if tag&slabFlagA != 0 {
			l, n := binary.Uvarint(b[pos:])
			pos += n
			raw := b[pos : pos+int(l)]
			pos += int(l)
			return scalar{kind: kindString, sval: byteview.String(raw[1 : len(raw)-1]), raw: raw}, pos
		}
		l, n := binary.Uvarint(b[pos:])
		pos += n
		sval := byteview.String(b[pos : pos+int(l)])
		pos += int(l)
		var raw []byte
		if tag&slabFlagB != 0 {
			rl, rn := binary.Uvarint(b[pos:])
			pos += rn
			raw = b[pos : pos+int(rl)]
			pos += int(rl)
		}
		return scalar{kind: kindString, sval: sval, raw: raw}, pos
	case kindContainer:
		l, n := binary.Uvarint(b[pos:])
		pos += n
		raw := b[pos : pos+int(l)]
		pos += int(l)
		var sval string
		if tag&slabFlagA != 0 {
			sl, sn := binary.Uvarint(b[pos:])
			pos += sn
			sval = byteview.String(b[pos : pos+int(sl)])
			pos += int(sl)
		}
		return scalar{kind: kindContainer, raw: raw, sval: sval}, pos
	default:
		return scalar{kind: kindNull}, pos
	}
}

func skipSlabBytes(b []byte, pos int) int {
	l, n := binary.Uvarint(b[pos:])
	return pos + n + int(l)
}

func skipSlabNumberTail(b []byte, pos int, tag byte) int {
	if tag&slabFlagB != 0 {
		pos = skipSlabBytes(b, pos)
	}
	if tag&slabFlagC != 0 {
		pos = skipSlabBytes(b, pos)
	}
	return pos
}

func skipSlabScalar(b []byte, pos int) int {
	tag := b[pos]
	pos++
	switch scalarKind(tag & slabKindMask) {
	case kindNull, kindBool:
		return pos
	case kindNumber:
		if tag&slabFlagA != 0 {
			_, n := binary.Varint(b[pos:])
			pos += n
		}
		return skipSlabNumberTail(b, pos, tag)
	case kindString:
		pos = skipSlabBytes(b, pos)
		if tag&slabFlagA == 0 && tag&slabFlagB != 0 {
			pos = skipSlabBytes(b, pos)
		}
		return pos
	case kindContainer:
		pos = skipSlabBytes(b, pos)
		if tag&slabFlagA != 0 {
			pos = skipSlabBytes(b, pos)
		}
		return pos
	default:
		return pos
	}
}

func readSlabStringView(b []byte, pos int, tag byte) (string, int) {
	if tag&slabFlagA != 0 {
		l, n := binary.Uvarint(b[pos:])
		pos += n
		raw := b[pos : pos+int(l)]
		return byteview.String(raw[1 : len(raw)-1]), pos + int(l)
	}
	l, n := binary.Uvarint(b[pos:])
	pos += n
	sval := byteview.String(b[pos : pos+int(l)])
	pos += int(l)
	if tag&slabFlagB != 0 {
		pos = skipSlabBytes(b, pos)
	}
	return sval, pos
}

func compareSlabScalar(ab []byte, ap int, bb []byte, bp int, dir Direction) (int, int, int) {
	atag, btag := ab[ap], bb[bp]
	ak, bk := scalarKind(atag&slabKindMask), scalarKind(btag&slabKindMask)
	if ak == kindNull || bk == kindNull {
		c := compareOrderedNulls(ak == kindNull, bk == kindNull, dir)
		if c != 0 {
			return c, 0, 0
		}
		return 0, ap + 1, bp + 1
	}
	if ak != bk {
		c := -1
		if ak > bk {
			c = 1
		}
		if dir.descending() {
			c = -c
		}
		return c, 0, 0
	}
	switch ak {
	case kindBool:
		av, bv := atag&slabFlagA != 0, btag&slabFlagA != 0
		if av == bv {
			return 0, ap + 1, bp + 1
		}
		c := -1
		if av {
			c = 1
		}
		if dir.descending() {
			c = -c
		}
		return c, 0, 0
	case kindNumber:
		if atag&slabFlagA != 0 && btag&slabFlagA != 0 {
			ai, an := binary.Varint(ab[ap+1:])
			bi, bn := binary.Varint(bb[bp+1:])
			if ai != bi {
				c := -1
				if ai > bi {
					c = 1
				}
				if dir.descending() {
					c = -c
				}
				return c, 0, 0
			}
			return 0, skipSlabNumberTail(ab, ap+1+an, atag), skipSlabNumberTail(bb, bp+1+bn, btag)
		}
		as, ap2 := decodeSlabScalar(ab, ap)
		bs, bp2 := decodeSlabScalar(bb, bp)
		return compareOrderedScalar(as, bs, dir), ap2, bp2
	case kindString:
		as, ap2 := readSlabStringView(ab, ap+1, atag)
		bs, bp2 := readSlabStringView(bb, bp+1, btag)
		if as == bs {
			return 0, ap2, bp2
		}
		c := -1
		if as > bs {
			c = 1
		}
		if dir.descending() {
			c = -c
		}
		return c, 0, 0
	default:
		as, ap2 := decodeSlabScalar(ab, ap)
		bs, bp2 := decodeSlabScalar(bb, bp)
		return compareOrderedScalar(as, bs, dir), ap2, bp2
	}
}

// Next returns up to n rows. Its cursor expires at the next call.
func (o *OrderedPages) Next(e *Exec, n int) (Cursor, bool, error) {
	return o.next(e, n, 0)
}

// next exposes up to extra rows beyond the page to the window executor.
// Only the first n rows advance the reader. A merge keeps the overlapping
// tail so no run is ever rewound.
func (o *OrderedPages) next(e *Exec, n, extra int) (Cursor, bool, error) {
	if e == nil || e != o.exec || n <= 0 || n+extra < n {
		return Cursor{}, false, errors.New("query: invalid ordered page reader")
	}
	if err := cancellationError(o.manager.cancel); err != nil {
		return Cursor{}, false, err
	}
	if o.p == nil {
		return Cursor{}, false, nil
	}
	if !o.started {
		o.started = true
		if len(o.runs) == 0 {
			if err := o.trim(); err != nil {
				return Cursor{}, false, err
			}
			o.sortDesc()
			// futureWindow.peek reads o.rows[f.at].values directly for distant
			// window offsets. Materialize once only on that path.
			if o.seekable {
				o.materializeRange(0, len(o.desc))
			}
		} else {
			if err := o.flush(); err != nil {
				return Cursor{}, false, err
			}
			runs, err := o.manager.reduceRowRuns(o.p, o.runs)
			if err != nil {
				return Cursor{}, false, err
			}
			// A distant window offset needs its own sequential position.
			// Share a single sorted file instead of a heap per position.
			if o.seekable {
				if len(runs) > 1 {
					run, err := o.manager.mergeRowRuns(o.p, runs)
					if err != nil {
						return Cursor{}, false, err
					}
					for _, old := range runs {
						if err := o.manager.remove(old); err != nil {
							return Cursor{}, false, err
						}
					}
					runs = append(runs[:0], run)
				}
				o.sortedRun = runs[0]
			}
			o.merge, err = openRowHeap(o.p, runs)
			if err != nil {
				return Cursor{}, false, err
			}
		}
	}
	if o.p.hasLimit {
		n = min(n, o.p.limit-o.at)
	}
	if n <= 0 {
		return Cursor{}, false, nil
	}
	var page []fileRow
	if o.merge == nil {
		if o.seekable {
			page = o.rows[o.at : o.at+min(n+extra, len(o.rows)-o.at)]
		} else {
			end := o.at + min(n+extra, len(o.desc)-o.at)
			page = o.materializeRange(o.at, end)
			defer o.clearMaterialized()
		}
	} else {
		for o.merge.Len() > 0 && len(o.rows) < n+extra {
			c := heap.Pop(o.merge).(*rowCursor)
			o.rows = append(o.rows, c.row)
			if err := c.next(); err == nil {
				heap.Push(o.merge, c)
			} else {
				_ = c.file.Close()
				if !errors.Is(err, io.EOF) {
					return Cursor{}, false, err
				}
			}
		}
		page = o.rows
	}
	if len(page) == 0 {
		return Cursor{}, false, nil
	}
	consumed := min(n, len(page))
	o.at += consumed
	e.Result.beginResultBudget(e.Result.resultRowsLimit, e.Result.resultBytesLimit)
	var err error
	e.Result, err = o.p.fileRowResultInto(e.Result, page, e.Options.Cancel)
	if err != nil {
		return Cursor{}, false, err
	}
	if err = o.budget.Admit(&e.Result); err != nil {
		return Cursor{}, false, err
	}
	if o.merge != nil {
		remaining := copy(o.rows, o.rows[consumed:])
		clear(o.rows[remaining:])
		o.rows = o.rows[:remaining]
	}
	skip := min(o.skip, consumed)
	o.skip -= skip
	return Cursor{res: &e.Result, cur: -1, left: -1, skip: skip}, true, nil
}

// Close releases every spill reader and removes its runs.
func (o *OrderedPages) Close() error { return o.ResetForReuse(0) }

// ResetForReuse closes the sort and keeps at most maxBytes of owned arrays
// for the next execution. No references to the plan, source or spill files
// survive a successful reset. On cleanup failure, retry Close.
func (o *OrderedPages) ResetForReuse(maxBytes int64) error {
	if o.merge != nil {
		closeRowHeap(o.merge)
		o.merge = nil
	}
	_, err := o.manager.cleanup()
	if err != nil {
		return err
	}
	var next OrderedPages
	if maxBytes > 0 {
		n := readReuseAdd(readReuseStatementSliceBytes(o.rows), readReuseStatementSliceBytes(o.buf))
		n = readReuseAdd(n, readReuseStatementSliceBytes(o.desc))
		n = readReuseAdd(n, int64(cap(o.data)))
		n = readReuseAdd(n, int64(cap(o.spareData)))
		for _, arena := range []*fileArena{&o.arena, &o.spare} {
			n = readReuseAdd(n, int64(cap(arena.bytes)))
			n = readReuseAdd(n, readReuseStatementSliceBytes(arena.heads))
		}
		share := n > maxBytes && n >= 64<<10 && n <= sharedSortBytes
		if n >= 0 && (n <= maxBytes || share) {
			next.desc = o.desc[:0]
			next.data = o.data[:0]
			next.spareData = o.spareData[:0]
			next.rows = scrubReadReuseSlice(o.rows)
			next.buf = scrubReadReuseSlice(o.buf)
			// A rewind alone leaves scalar pointers into superseded byte
			// buffers, which would escape the capacity bound.
			next.arena.heads = scrubReadReuseSlice(o.arena.heads)
			next.arena.bytes = o.arena.bytes[:0]
			next.spare.heads = scrubReadReuseSlice(o.spare.heads)
			next.spare.bytes = o.spare.bytes[:0]
			if share {
				if sharedSort.Load() == nil {
					clear(next.desc[:cap(next.desc)])
					clear(next.data[:cap(next.data)])
					clear(next.spareData[:cap(next.spareData)])
					clear(next.arena.bytes[:cap(next.arena.bytes)])
					clear(next.spare.bytes[:cap(next.spare.bytes)])
					slot := o.carrier
					if slot == nil {
						slot = new(OrderedPages)
					}
					*slot = next
					sharedSort.CompareAndSwap(nil, slot)
				}
				next = OrderedPages{shared: true}
			}
		}
	}
	*o = next
	return nil
}

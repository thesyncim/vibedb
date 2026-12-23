package query

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// relationSpoolMinSlabBytes is the initial dynamic slab size when no smaller
	// hint or intermediate budget clamps it.
	relationSpoolMinSlabBytes = 4 << 10
	// relationSpoolMaxSlabBytes caps standard bump-allocated slabs so tail
	// slack stays bounded while avoiding per-cell allocations. Single cells
	// larger than this get exact-sized dedicated slices in largeSlabs.
	relationSpoolMaxSlabBytes = 256 << 10

	// Bounded caps for pooling warmed relationSpool backing buffers across
	// short-lived statements. Oversized outlier spools are dropped to GC.
	relationSpoolPoolMaxDataCap = 4 << 20
	relationSpoolPoolMaxCols    = 64
	relationSpoolPoolMaxCells   = 128 << 10
	relationSpoolPoolMaxExt     = 4096
	relationSpoolPoolMaxPairs   = 128 << 10
)

var (
	relationSpoolPool        sync.Pool
	relationSpoolWrapperPool sync.Pool
)

func (s *relationSpool) isEmptyStorage() bool {
	return cap(s.columns) == 0 && s.dataCap == 0 && len(s.slabs) == 0 &&
		len(s.largeSlabs) == 0 && cap(s.extScalars) == 0 &&
		cap(s.extStrings) == 0 && cap(s.pairs.from) == 0
}

func (s *relationSpool) acquirePooled() {
	if s == nil || !s.isEmptyStorage() {
		return
	}
	p, _ := relationSpoolPool.Get().(*relationSpool)
	if p == nil {
		return
	}
	*s = *p
	*p = relationSpool{}
	relationSpoolWrapperPool.Put(p)
}

func (s *relationSpool) withinPoolCap() bool {
	if s.dataCap > relationSpoolPoolMaxDataCap ||
		cap(s.columns) > relationSpoolPoolMaxCols ||
		cap(s.extScalars) > relationSpoolPoolMaxExt ||
		cap(s.extStrings) > relationSpoolPoolMaxExt ||
		cap(s.pairs.from) > relationSpoolPoolMaxPairs {
		return false
	}
	totalCells := 0
	for i := range s.columns {
		c := cap(s.columns[i].cells)
		if c > relationSpoolPoolMaxCells-totalCells {
			return false
		}
		totalCells += c
	}
	return true
}

var errRelationSpoolSizing = errors.New(
	"query: relation spool publication exceeded its sizing pass",
)

// relationSpool is the statement-owned, columnar ownership boundary between a
// relation-valued child and its consumer. Columns are addressed by ordinal,
// never by display name, so duplicate SQL output names remain distinct. Each
// scalar owns every variable-width byte through immutable arena slabs; a child
// Result and all of its borrowed workspaces may therefore be reset as soon as
// publication is complete.
//
// Because previously filled slabs never reallocate or move as the spool grows,
// subslices held by earlier scalars never pin abandoned pre-growth backing
// arrays in GC memory.
//
// The zero value is ready to use. Reset keeps the warmed high-water storage,
// while release drops it. A spool is deliberately not a public Source: its
// lifetime is tied to the single-consumer Statement that owns it, which is the
// same ownership model future shared and reference-local CTE runtimes need.
const (
	spoolKindMask       uint8 = 0x07
	spoolFlagBoolTrue   uint8 = 1 << 3 // kindBool only
	spoolFlagCompactDec uint8 = 1 << 3 // kindNumber only: (mantissa<<4)|scale packed in ival
	spoolFlagIsInt      uint8 = 1 << 4 // kindNumber only: exact int64 in ival
	spoolFlagHasRaw     uint8 = 1 << 5
	spoolFlagSameSval   uint8 = 1 << 6
	spoolFlagExternal   uint8 = 1 << 7

	spoolSlabNone      uint32 = 0x7fffffff
	spoolSlabNullBytes uint32 = 0x7ffffffe
	spoolSlabLargeBit  uint32 = 0x80000000
)

// spoolSpan locates bytes stored in a relationSpool's slabs without any Go
// pointers.
type spoolSpan struct {
	slabID uint32
	off    uint32
	length uint32
}

// spoolCell is a 24-byte pointer-free cell descriptor (0 Go pointers vs 3 Go
// pointers / 88 bytes in scalar). Standard values address their raw/decoded
// bytes by (slabID, rawOff, rawLen) inside the owning relationSpool's slabs.
// Only rare borrowed/external slices fall back to extScalars.
type spoolCell struct {
	flags  uint8
	_      [3]byte
	rawOff uint32
	rawLen uint32
	slabID uint32
	ival   int64 // kindNumber+isInt: int64 value; kindString/kindContainer+!sameSval: extStrings index (-1 if none)
}

func (c spoolCell) kind() scalarKind { return scalarKind(c.flags & spoolKindMask) }
func (c spoolCell) isInt() bool      { return c.flags&spoolFlagIsInt != 0 }
func (c spoolCell) bval() bool       { return c.flags&spoolFlagBoolTrue != 0 }
func (c spoolCell) hasRaw() bool     { return c.flags&spoolFlagHasRaw != 0 }
func (c spoolCell) isExternal() bool { return c.flags&spoolFlagExternal != 0 }

func spoolMissingCell() spoolCell {
	return spoolCell{flags: uint8(kindNull), slabID: spoolSlabNone, ival: -1}
}

func spoolNullBytesCell() spoolCell {
	return spoolCell{
		flags:  uint8(kindNull) | spoolFlagHasRaw,
		rawLen: uint32(len(nullBytes)),
		slabID: spoolSlabNullBytes,
		ival:   -1,
	}
}

// spoolColumn pairs a pointer-free slice of spoolCells with an optional owner
// pointer for zero-copy view or join columns. When owner is nil, the cells
// reference the enclosing relationSpool's own slabs.
type spoolColumn struct {
	cells []spoolCell
	owner *relationSpool
}

func (c spoolColumn) len() int { return len(c.cells) }
func (c spoolColumn) cap() int { return cap(c.cells) }

func (s *relationSpool) colOwner(col int) *relationSpool {
	if o := s.columns[col].owner; o != nil {
		return o
	}
	return s
}

func (s *relationSpool) sliceAt(slabID, off, length uint32) []byte {
	if length == 0 || slabID == spoolSlabNone {
		return nil
	}
	if slabID == spoolSlabNullBytes {
		return nullBytes
	}
	if slabID&spoolSlabLargeBit != 0 {
		idx := slabID &^ spoolSlabLargeBit
		return s.largeSlabs[idx][off : off+length : off+length]
	}
	return s.slabs[slabID][off : off+length : off+length]
}

func (s *relationSpool) rawOf(c spoolCell) []byte {
	if c.flags&spoolFlagExternal != 0 {
		return s.extScalars[c.rawOff].raw
	}
	if c.flags&spoolFlagHasRaw == 0 {
		return nil
	}
	if c.slabID == spoolSlabNullBytes {
		return nullBytes
	}
	return s.sliceAt(c.slabID, c.rawOff, c.rawLen)
}

func (s *relationSpool) scalarOf(c spoolCell) scalar {
	if c.flags&spoolFlagExternal != 0 {
		return s.extScalars[c.rawOff]
	}
	kind := c.kind()
	raw := s.rawOf(c)
	switch kind {
	case kindNull:
		return scalar{kind: kindNull, raw: raw}
	case kindBool:
		return scalar{kind: kindBool, bval: c.bval(), raw: raw}
	case kindNumber:
		return scalar{kind: kindNumber, num: raw, isInt: c.isInt(), ival: c.ival, raw: raw}
	case kindString:
		if c.flags&spoolFlagSameSval != 0 && len(raw) >= 2 {
			return scalar{kind: kindString, sval: byteview.String(raw[1 : len(raw)-1]), raw: raw}
		}
		if c.ival >= 0 {
			sp := s.extStrings[c.ival]
			return scalar{kind: kindString, sval: byteview.String(s.sliceAt(sp.slabID, sp.off, sp.length)), raw: raw}
		}
		return scalar{kind: kindString, raw: raw}
	default:
		if c.ival >= 0 {
			sp := s.extStrings[c.ival]
			return scalar{kind: kindContainer, sval: byteview.String(s.sliceAt(sp.slabID, sp.off, sp.length)), raw: raw}
		}
		return scalar{kind: kindContainer, raw: raw}
	}
}

func (s *relationSpool) scalarAt(col, row int) scalar {
	return s.colOwner(col).scalarOf(s.columns[col].cells[row])
}

func (s *relationSpool) rawAt(col, row int) []byte {
	return s.colOwner(col).rawOf(s.columns[col].cells[row])
}

func (s *relationSpool) kindAt(col, row int) scalarKind {
	c := s.columns[col].cells[row]
	if c.flags&spoolFlagExternal != 0 {
		return s.colOwner(col).extScalars[c.rawOff].kind
	}
	return c.kind()
}

func (s *relationSpool) isMissingAt(col, row int) bool {
	c := s.columns[col].cells[row]
	if c.flags&spoolFlagExternal != 0 {
		v := s.colOwner(col).extScalars[c.rawOff]
		return v.kind == kindNull && v.raw == nil
	}
	return c.kind() == kindNull && c.flags&spoolFlagHasRaw == 0
}

func (s *relationSpool) setExternal(sc scalar) spoolCell {
	idx := uint32(len(s.extScalars))
	s.extScalars = append(s.extScalars, sc)
	flags := uint8(sc.kind) | spoolFlagExternal
	if sc.raw != nil {
		flags |= spoolFlagHasRaw
	}
	return spoolCell{flags: flags, rawOff: idx, slabID: spoolSlabNone, ival: -1}
}

func (s *relationSpool) addExtString(slabID, off, length uint32) int64 {
	idx := int64(len(s.extStrings))
	s.extStrings = append(s.extStrings, spoolSpan{slabID: slabID, off: off, length: length})
	return idx
}

func (s *relationSpool) makeCell(kind scalarKind, hasRaw bool, slabID, off, length uint32) spoolCell {
	flags := uint8(kind)
	if hasRaw && length > 0 {
		flags |= spoolFlagHasRaw
	}
	return spoolCell{flags: flags, rawOff: off, rawLen: length, slabID: slabID, ival: -1}
}

func (s *relationSpool) cellFromOwnedScalar(v scalar) spoolCell {
	if v.kind == kindNull {
		if v.raw == nil {
			return spoolMissingCell()
		}
		if len(v.raw) == len(nullBytes) && bytes.Equal(v.raw, nullBytes) {
			return spoolNullBytesCell()
		}
	}
	return s.setExternal(v)
}

// detachOwner copies any cells in s that still reference old into s's own
// slabs before old is reset during multi-stage join ping-pong.
func (s *relationSpool) detachOwner(old *relationSpool, cancel *CancelFlag, frame *statementFrame, charge *int64) error {
	for col := range s.columns {
		if s.columns[col].owner != old {
			continue
		}
		cells := s.columns[col].cells
		for row, c := range cells {
			if c.flags&spoolFlagExternal == 0 && (c.slabID == spoolSlabNone || c.slabID == spoolSlabNullBytes || c.rawLen == 0) && !(c.kind() == kindString && c.ival >= 0) {
				continue
			}
			var sc scalar
			if c.flags&spoolFlagExternal != 0 {
				sc = old.extScalars[c.rawOff]
			} else {
				sc = old.scalarOf(c)
			}
			owned, err := s.ownCellGrow(cellFromScalar(sc), cancel, frame, "relation spool detach", charge)
			if err != nil {
				return err
			}
			cells[row] = owned
		}
		s.columns[col].owner = nil
	}
	return nil
}

var compactDecPow10 = [16]int64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
	1_000_000_000_000,
	10_000_000_000_000,
	100_000_000_000_000,
	1_000_000_000_000_000,
}

// packCompactDecimal encodes an optional '-', ASCII digits, '.', and 1..15
// fractional digits (total length <= 16 bytes, <= 15 digits, fits cleanly in
// 50 signed bits) into (mantissa<<4)|scale. Negative zero packs identically to
// +0 so numeric total order agrees.
func packCompactDecimal(raw []byte) (int64, bool) {
	n := len(raw)
	if n < 3 || n > 16 {
		return 0, false
	}
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
	}
	if i >= n {
		return 0, false
	}
	d := raw[i] - '0'
	if d > 9 {
		return 0, false
	}
	mag := uint64(d)
	i++
	for ; i < n; i++ {
		c := raw[i]
		if c == '.' {
			break
		}
		d := c - '0'
		if d > 9 {
			return 0, false
		}
		mag = mag*10 + uint64(d)
	}
	if i >= n-1 {
		return 0, false
	}
	i++
	fracStart := i
	for ; i < n; i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		mag = mag*10 + uint64(d)
	}
	scale := n - fracStart
	if scale > 15 {
		return 0, false
	}
	m := int64(mag)
	if neg && m != 0 {
		m = -m
	}
	return (m << 4) | int64(scale), true
}

func compareScaledInt64(lm int64, ls int, rm int64, rs int) (int, bool) {
	if ls == rs {
		if lm < rm {
			return -1, true
		}
		if lm > rm {
			return 1, true
		}
		return 0, true
	}
	if ls < rs {
		p := compactDecPow10[rs-ls]
		limit := math.MaxInt64 / p
		if lm > limit || lm < -limit {
			return 0, false
		}
		scaled := lm * p
		if scaled < rm {
			return -1, true
		}
		if scaled > rm {
			return 1, true
		}
		return 0, true
	}
	p := compactDecPow10[ls-rs]
	limit := math.MaxInt64 / p
	if rm > limit || rm < -limit {
		return 0, false
	}
	scaled := rm * p
	if lm < scaled {
		return -1, true
	}
	if lm > scaled {
		return 1, true
	}
	return 0, true
}

func compareSpoolCells(lo *relationSpool, lc spoolCell, ro *relationSpool, rc spoolCell) int {
	if (lc.flags|rc.flags)&spoolFlagExternal != 0 {
		return compareScalar(lo.scalarOf(lc), ro.scalarOf(rc))
	}
	lk, rk := lc.kind(), rc.kind()
	if lk != rk {
		if lk < rk {
			return -1
		}
		return 1
	}
	switch lk {
	case kindNull:
		return 0
	case kindBool:
		lb, rb := lc.bval(), rc.bval()
		if lb == rb {
			return 0
		}
		if !lb {
			return -1
		}
		return 1
	case kindNumber:
		const numFast = spoolFlagIsInt | spoolFlagCompactDec
		lf, rf := lc.flags&numFast, rc.flags&numFast
		if lf != 0 && rf != 0 {
			if lf == rf && (lf == spoolFlagIsInt || (lc.ival&0x0f) == (rc.ival&0x0f)) {
				if lc.ival < rc.ival {
					return -1
				}
				if lc.ival > rc.ival {
					return 1
				}
				return 0
			}
			var lm, rm int64
			var ls, rs int
			if lf&spoolFlagIsInt != 0 {
				lm, ls = lc.ival, 0
			} else {
				lm, ls = lc.ival>>4, int(lc.ival&0x0f)
			}
			if rf&spoolFlagIsInt != 0 {
				rm, rs = rc.ival, 0
			} else {
				rm, rs = rc.ival>>4, int(rc.ival&0x0f)
			}
			if cmp, ok := compareScaledInt64(lm, ls, rm, rs); ok {
				return cmp
			}
		}
		ls := lo.sliceAt(lc.slabID, lc.rawOff, lc.rawLen)
		rs := ro.sliceAt(rc.slabID, rc.rawOff, rc.rawLen)
		if bytes.Equal(ls, rs) {
			return 0
		}
		return filterterm.CompareValidatedJSONNumbers(ls, rs)
	case kindString:
		var ls, rs []byte
		if lc.flags&spoolFlagSameSval != 0 && lc.rawLen >= 2 {
			raw := lo.sliceAt(lc.slabID, lc.rawOff, lc.rawLen)
			ls = raw[1 : len(raw)-1]
		} else if lc.ival >= 0 {
			sp := lo.extStrings[lc.ival]
			ls = lo.sliceAt(sp.slabID, sp.off, sp.length)
		}
		if rc.flags&spoolFlagSameSval != 0 && rc.rawLen >= 2 {
			raw := ro.sliceAt(rc.slabID, rc.rawOff, rc.rawLen)
			rs = raw[1 : len(raw)-1]
		} else if rc.ival >= 0 {
			sp := ro.extStrings[rc.ival]
			rs = ro.sliceAt(sp.slabID, sp.off, sp.length)
		}
		return bytes.Compare(ls, rs)
	default:
		return bytes.Compare(
			lo.sliceAt(lc.slabID, lc.rawOff, lc.rawLen),
			ro.sliceAt(rc.slabID, rc.rawOff, rc.rawLen),
		)
	}
}

// ownedBytesOf returns the exact planned byte payload required to copy c into
// another relationSpool's slabs without decoding a scalar or Cell.
func (s *relationSpool) ownedBytesOf(c spoolCell, cancel *CancelFlag) (int, error) {
	if c.flags&spoolFlagExternal != 0 {
		return relationCellOwnedBytesCancelable(cellFromScalar(s.extScalars[c.rawOff]), cancel)
	}
	if c.kind() == kindNull && c.flags&spoolFlagHasRaw == 0 {
		return 0, nil
	}
	n := int(c.rawLen)
	if (c.kind() == kindString && c.flags&spoolFlagSameSval == 0 || c.kind() == kindContainer) && c.ival >= 0 {
		n += int(s.extStrings[c.ival].length)
	}
	return n, nil
}

// copySpoolCell copies cell src[srcCol, srcRow] directly into s's planned slabs,
// preserving kind, integer cache, missing marker, and decoded string without
// round-tripping through scalar or Cell.
func (s *relationSpool) copySpoolCell(src *relationSpool, srcCol, srcRow int, cancel *CancelFlag) (spoolCell, error) {
	owner := src.colOwner(srcCol)
	c := src.columns[srcCol].cells[srcRow]
	if c.flags&spoolFlagExternal != 0 {
		return s.ownCell(cellFromScalar(owner.extScalars[c.rawOff]), cancel)
	}
	if c.kind() == kindNull && c.flags&spoolFlagHasRaw == 0 {
		return spoolMissingCell(), nil
	}
	var slabID, off, rawLen uint32
	if c.flags&spoolFlagHasRaw != 0 && c.rawLen != 0 {
		raw := owner.sliceAt(c.slabID, c.rawOff, c.rawLen)
		var err error
		slabID, off, _, err = s.appendOwnedBytesSpan(raw, cancel)
		if err != nil {
			return spoolCell{}, err
		}
		rawLen = c.rawLen
	} else {
		slabID = spoolSlabNone
	}
	out := spoolCell{
		flags:  c.flags,
		rawOff: off,
		rawLen: rawLen,
		slabID: slabID,
		ival:   -1,
	}
	switch c.kind() {
	case kindNumber:
		if c.isInt() || c.flags&spoolFlagCompactDec != 0 {
			out.ival = c.ival
		}
	case kindString:
		if c.flags&spoolFlagSameSval == 0 && c.ival >= 0 {
			sp := owner.extStrings[c.ival]
			dec := owner.sliceAt(sp.slabID, sp.off, sp.length)
			dSlab, dOff, _, err := s.appendOwnedBytesSpan(dec, cancel)
			if err != nil {
				return spoolCell{}, err
			}
			out.ival = s.addExtString(dSlab, dOff, sp.length)
		}
	case kindContainer:
		if c.ival >= 0 {
			sp := owner.extStrings[c.ival]
			dec := owner.sliceAt(sp.slabID, sp.off, sp.length)
			dSlab, dOff, _, err := s.appendOwnedBytesSpan(dec, cancel)
			if err != nil {
				return spoolCell{}, err
			}
			out.ival = s.addExtString(dSlab, dOff, sp.length)
		}
	}
	return out, nil
}

type relationSpool struct {
	columns     []spoolColumn
	slabs       [][]byte    // standard bump-allocated arena slabs (<= relationSpoolMaxSlabBytes unless pre-sized by begin)
	largeSlabs  [][]byte    // exact-sized dedicated slabs for oversized single cells (> relationSpoolMaxSlabBytes)
	extStrings  []spoolSpan // noscan spans for rare secondary strings (escaped strings, mutation target row keys)
	extScalars  []scalar    // rare fallback for borrowed/external slices
	activeSlab  int         // index into slabs for the current bump slab
	largeUsed   int         // number of largeSlabs consumed in the current publication
	dataLen     int         // exact total logical payload bytes written across all slabs
	dataCap     int         // total capacity across slabs + largeSlabs
	rows        int
	plannedData int
	joinStats   relationSpoolJoinStats
	pairs       joinedPairs
}

type relationSpoolJoinStats struct {
	builds    int
	buildRows uint64
	pairs     uint64
	lookups   int
	probes    uint64
}

func (s *relationSpool) dataBytes() int {
	if s == nil {
		return 0
	}
	return s.dataLen
}

func (s *relationSpool) dataCapacity() int {
	if s == nil {
		return 0
	}
	return s.dataCap
}

func (s *relationSpool) firstDataBytePtr() *byte {
	if s == nil {
		return nil
	}
	for i := range s.slabs {
		if len(s.slabs[i]) != 0 {
			return &s.slabs[i][0]
		}
	}
	for i := range s.largeSlabs {
		if len(s.largeSlabs[i]) != 0 {
			return &s.largeSlabs[i][0]
		}
	}
	return nil
}

func (s *relationSpool) resetSlabs() {
	for i := range s.slabs {
		s.slabs[i] = s.slabs[i][:0]
	}
	for i := range s.largeSlabs {
		s.largeSlabs[i] = s.largeSlabs[i][:0]
	}
	s.activeSlab = 0
	s.largeUsed = 0
	s.dataLen = 0
}

func (s *relationSpool) clearData() {
	s.slabs = nil
	s.largeSlabs = nil
	s.activeSlab = 0
	s.largeUsed = 0
	s.dataLen = 0
	s.dataCap = 0
	s.plannedData = 0
}

func (s *relationSpool) reset() {
	if s == nil {
		return
	}
	for i := range s.columns {
		s.columns[i].cells = s.columns[i].cells[:0]
		s.columns[i].owner = nil
	}
	if len(s.extScalars) != 0 {
		clear(s.extScalars)
	}
	s.extScalars = s.extScalars[:0]
	s.extStrings = s.extStrings[:0]
	if len(s.pairs.from) != 0 {
		clear(s.pairs.from)
	}
	s.pairs = joinedPairs{from: s.pairs.from[:0]}
	s.resetSlabs()
	s.rows = 0
	s.plannedData = 0
	s.joinStats = relationSpoolJoinStats{}
}

func (s *relationSpool) release() {
	if s == nil {
		return
	}
	if s.isEmptyStorage() {
		*s = relationSpool{}
		return
	}
	s.reset()
	if !s.withinPoolCap() {
		*s = relationSpool{}
		return
	}
	// Detach wrapper from s so callers see a fully zeroed spool while the
	// pool retains only cleared, bounded backing buffers.
	p, _ := relationSpoolWrapperPool.Get().(*relationSpool)
	if p == nil {
		p = new(relationSpool)
	}
	*p = *s
	*s = relationSpool{}
	relationSpoolPool.Put(p)
}

// materialize streams cursor rows into owned columnar storage in a single pass,
// charging the statement-wide intermediate account incrementally before growing
// storage. Any error leaves the spool logically empty (and drops newly grown
// storage if the spool was empty on entry) and releases the complete reservation.
func (s *relationSpool) materialize(
	cursor Cursor,
	columns int,
	frame *statementFrame,
	cancel *CancelFlag,
	resource string,
) (int64, error) {
	wasEmpty := cap(s.columns) == 0 && s.dataCap == 0
	s.reset()
	if columns < 0 {
		return 0, &IntermediateBudgetError{
			Resource: resource,
			Bytes:    math.MaxInt64,
			Limit:    frame.intermediate.limit,
		}
	}
	var charge int64

	columnHeaders := saturatedProduct(
		int64(columns), int64(unsafe.Sizeof(spoolColumn{})),
	)
	if err := reserveSpoolBytes(frame, resource, &charge, columnHeaders); err != nil {
		return s.abortMaterialize(wasEmpty, frame, charge, err)
	}
	if err := cancellationError(cancel); err != nil {
		return s.abortMaterialize(wasEmpty, frame, charge, err)
	}
	// Acquire pooled backing buffers only after initial header admission
	// succeeds, and after recording wasEmpty so any later budget failure
	// returns pooled storage and leaves an initially empty spool zeroed.
	s.acquirePooled()

	rowCellBytes := saturatedProduct(
		int64(columns), int64(unsafe.Sizeof(spoolCell{})),
	)
	if cap(s.columns) < columns {
		s.columns = make([]spoolColumn, columns)
	} else {
		s.columns = s.columns[:columns]
	}

	rowHint := 0
	if cursor.res != nil && cursor.res.RowCount > cursor.row &&
		(cursor.st == nil || !cursor.st.having.active) {
		rowHint = cursor.res.RowCount - cursor.row
		if cursor.skip > 0 {
			if cursor.skip >= rowHint {
				rowHint = 0
			} else {
				rowHint -= cursor.skip
			}
		}
		if cursor.left >= 0 && cursor.left < rowHint {
			rowHint = cursor.left
		}
		if frame.intermediate.limit >= 0 && rowCellBytes > 0 {
			maxRows := frame.intermediate.remaining() / rowCellBytes
			if int64(rowHint) > maxRows {
				rowHint = int(maxRows)
			}
		}
	}
	for i := range s.columns {
		if cap(s.columns[i].cells) < rowHint {
			s.columns[i].cells = make([]spoolCell, 0, rowHint)
		} else {
			s.columns[i].cells = s.columns[i].cells[:0]
		}
		s.columns[i].owner = nil
	}
	if rowHint > 0 && columns > 0 {
		var dataHint int64
		if cursor.res != nil && cursor.res.resultBytesUsed > 0 {
			if cursor.res.RowCount > 0 && rowHint < cursor.res.RowCount {
				avgPerRow := (cursor.res.resultBytesUsed + int64(cursor.res.RowCount) - 1) / int64(cursor.res.RowCount)
				dataHint = saturatedProduct(int64(rowHint), avgPerRow)
			} else {
				dataHint = cursor.res.resultBytesUsed
			}
		} else {
			dataHint = saturatedProduct(
				int64(rowHint), saturatedProduct(int64(columns), 16),
			)
		}
		if frame.intermediate.limit >= 0 {
			rowHintBytes := saturatedProduct(int64(rowHint), rowCellBytes)
			rem := frame.intermediate.remaining()
			if rowHintBytes >= rem {
				dataHint = 0
			} else if dataHint > rem-rowHintBytes {
				dataHint = rem - rowHintBytes
			}
		}
		if dataHint > int64(math.MaxInt) {
			dataHint = int64(math.MaxInt)
		}
		if dataHint > 0 {
			s.reserveInitialSlab(int(dataHint))
		}
	}

	rows := 0
	for {
		next, err := cursor.nextWithCancel(cancel)
		if err != nil {
			return s.abortMaterialize(wasEmpty, frame, charge, err)
		}
		if !next {
			s.rows = rows
			s.plannedData = s.dataLen
			return charge, nil
		}
		if rows == math.MaxInt {
			return s.abortMaterialize(
				wasEmpty, frame, charge,
				fmt.Errorf("query: relation spool row count overflows int"),
			)
		}
		if err := reserveSpoolBytes(frame, resource, &charge, rowCellBytes); err != nil {
			return s.abortMaterialize(wasEmpty, frame, charge, err)
		}
		for column := 0; column < columns; column++ {
			if err := cancellationCheckpoint(cancel, column); err != nil {
				return s.abortMaterialize(wasEmpty, frame, charge, err)
			}
			owned, err := s.ownCellGrow(
				cursor.Cell(column), cancel, frame, resource, &charge,
			)
			if err != nil {
				return s.abortMaterialize(wasEmpty, frame, charge, err)
			}
			s.columns[column].cells = append(s.columns[column].cells, owned)
		}
		rows++
	}
}

func (s *relationSpool) abortMaterialize(
	wasEmpty bool,
	frame *statementFrame,
	charge int64,
	err error,
) (int64, error) {
	if wasEmpty {
		s.release()
	} else {
		s.reset()
	}
	frame.intermediate.release(charge)
	return 0, err
}

func reserveSpoolBytes(
	frame *statementFrame,
	resource string,
	charge *int64,
	additional int64,
) error {
	if additional < 0 {
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    math.MaxInt64,
			Limit:    frame.intermediate.limit,
		}
	}
	if additional == 0 {
		return nil
	}
	next := saturatedBytes(*charge, additional)
	if next == math.MaxInt64 {
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    math.MaxInt64,
			Limit:    frame.intermediate.limit,
		}
	}
	if err := frame.intermediate.reserve(resource, next-*charge); err != nil {
		return err
	}
	*charge = next
	return nil
}

func reserveSpoolPayload(
	frame *statementFrame,
	resource string,
	charge *int64,
	currentLen, additional int,
) error {
	if additional < 0 || int64(currentLen) > int64(math.MaxInt)-int64(additional) {
		return fmt.Errorf("query: relation spool payload exceeds address space")
	}
	return reserveSpoolBytes(frame, resource, charge, int64(additional))
}

func relationCellOwnedBytes(cell Cell) int {
	bytes, _ := relationCellOwnedBytesCancelable(cell, nil)
	return bytes
}

func relationCellOwnedBytesCancelable(
	cell Cell,
	cancel *CancelFlag,
) (int, error) {
	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		return 0, nil
	}
	if cell.raw == nil {
		switch cell.kind {
		case TypeNumber:
			return encodedCellJSONBytes(cell), cancellationError(cancel)
		case TypeString:
			encoded, escaped, err := relationEncodedStringBytesCancelable(
				cell.text, cancel,
			)
			if err != nil {
				return 0, err
			}
			if encoded == math.MaxInt {
				return math.MaxInt, nil
			}
			if escaped {
				if len(cell.text) > math.MaxInt-encoded {
					return math.MaxInt, nil
				}
				encoded += len(cell.text)
			}
			return encoded, nil
		}
		return 0, cancellationError(cancel)
	}
	bytes := len(cell.raw)
	if cell.kind == TypeString {
		escaped, err := relationJSONStringEscapedCancelable(cell.raw, cancel)
		if err != nil {
			return 0, err
		}
		if escaped {
			if len(cell.text) > math.MaxInt-bytes {
				return math.MaxInt, nil
			}
			bytes += len(cell.text)
		}
	}
	return bytes, cancellationError(cancel)
}

func relationJSONStringEscapedCancelable(
	raw []byte,
	cancel *CancelFlag,
) (bool, error) {
	if cancel == nil {
		return bytes.IndexByte(raw, '\\') >= 0, nil
	}
	for i, b := range raw {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return false, err
		}
		if b == '\\' {
			return true, nil
		}
	}
	return false, cancellationError(cancel)
}

// relationEncodedStringBytesCancelable returns the exact minimal JSON encoding
// width of text and whether that encoding cannot lend its quoted interior as
// decoded text. It is the allocation-free sizing half of appendJSONString.
func relationEncodedStringBytesCancelable(
	text string,
	cancel *CancelFlag,
) (bytes int, escaped bool, err error) {
	bytes = 2 // quotes
	for i := 0; i < len(text); i++ {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return 0, false, err
		}
		additional := 1
		switch text[i] {
		case '"', '\\', '\b', '\f', '\n', '\r', '\t':
			additional = 2
			escaped = true
		default:
			if text[i] < 0x20 {
				additional = 6 // \u00XX
				escaped = true
			}
		}
		if additional > math.MaxInt-bytes {
			return math.MaxInt, true, nil
		}
		bytes += additional
	}
	return bytes, escaped, cancellationError(cancel)
}

func relationSpoolRetainedBytes(rows, columns int, payload int64) int64 {
	if rows < 0 || columns < 0 || payload < 0 {
		return math.MaxInt64
	}
	columnHeaders := saturatedProduct(
		int64(columns), int64(unsafe.Sizeof(spoolColumn{})),
	)
	cells := saturatedProduct(int64(rows), int64(columns))
	cellBytes := saturatedProduct(cells, int64(unsafe.Sizeof(spoolCell{})))
	return saturatedBytes(saturatedBytes(columnHeaders, cellBytes), payload)
}

func frameRemaining(frame *statementFrame) int64 {
	if frame == nil || frame.intermediate.limit < 0 {
		return -1
	}
	return frame.intermediate.remaining()
}

func (s *relationSpool) reserveInitialSlab(hint int) {
	if hint <= 0 {
		return
	}
	if hint > relationSpoolMaxSlabBytes {
		hint = relationSpoolMaxSlabBytes
	}
	if len(s.slabs) == 0 {
		s.slabs = append(s.slabs, make([]byte, 0, hint))
		s.dataCap += hint
		s.activeSlab = 0
		return
	}
	if len(s.slabs) == 1 && cap(s.slabs[0]) < hint && s.dataLen == 0 {
		oldCap := cap(s.slabs[0])
		s.slabs[0] = make([]byte, 0, hint)
		s.dataCap += hint - oldCap
		s.activeSlab = 0
	}
}

// allocGrow reserves need contiguous bytes in an immutable arena slab without
// ever reallocating or moving previously filled slabs.
func (s *relationSpool) allocGrow(need int, frame *statementFrame) []byte {
	_, _, dst := s.allocGrowHintSpan(need, 0, frameRemaining(frame))
	return dst
}

func (s *relationSpool) allocGrowHint(need, initialHint int, maxBudgetExtra int64) []byte {
	_, _, dst := s.allocGrowHintSpan(need, initialHint, maxBudgetExtra)
	return dst
}

func (s *relationSpool) allocGrowSpan(need int, frame *statementFrame) (slabID, off uint32, dst []byte) {
	return s.allocGrowHintSpan(need, 0, frameRemaining(frame))
}

func (s *relationSpool) allocGrowHintSpan(need, initialHint int, maxBudgetExtra int64) (slabID, off uint32, dst []byte) {
	if need <= 0 {
		return spoolSlabNone, 0, nil
	}
	if need > relationSpoolMaxSlabBytes {
		return s.allocLargeSlabSpan(need)
	}
	if s.activeSlab < len(s.slabs) {
		slab := s.slabs[s.activeSlab]
		if cap(slab)-len(slab) >= need {
			start := len(slab)
			end := start + need
			s.slabs[s.activeSlab] = slab[:end]
			s.dataLen += need
			return uint32(s.activeSlab), uint32(start), slab[start:end:end]
		}
	}
	return s.allocGrowSlowSpan(need, initialHint, maxBudgetExtra)
}

//go:noinline
func (s *relationSpool) allocLargeSlabSpan(need int) (slabID, off uint32, dst []byte) {
	idx := s.largeUsed
	if idx < len(s.largeSlabs) {
		if cap(s.largeSlabs[idx]) < need {
			oldCap := cap(s.largeSlabs[idx])
			s.largeSlabs[idx] = make([]byte, 0, need)
			s.dataCap += need - oldCap
		}
	} else {
		s.largeSlabs = append(s.largeSlabs, make([]byte, 0, need))
		s.dataCap += need
	}
	s.largeUsed++
	slab := s.largeSlabs[idx][:need]
	s.largeSlabs[idx] = slab
	s.dataLen += need
	return uint32(idx) | spoolSlabLargeBit, 0, slab[:need:need]
}

//go:noinline
func (s *relationSpool) allocGrowSlowSpan(need, initialHint int, maxBudgetExtra int64) (slabID, off uint32, dst []byte) {
	// Reuse a warmed subsequent slab if one fits; swap with activeSlab+1 when
	// that intermediate slab is still empty so no warmed slab is orphaned.
	for next := s.activeSlab + 1; next < len(s.slabs); next++ {
		slab := s.slabs[next]
		if cap(slab)-len(slab) >= need {
			target := next
			if next > s.activeSlab+1 && len(s.slabs[s.activeSlab+1]) == 0 {
				target = s.activeSlab + 1
				s.slabs[target], s.slabs[next] = s.slabs[next], s.slabs[target]
			}
			s.activeSlab = target
			slab = s.slabs[target]
			start := len(slab)
			end := start + need
			s.slabs[target] = slab[:end]
			s.dataLen += need
			return uint32(target), uint32(start), slab[start:end:end]
		}
	}

	slabSize := relationSpoolMinSlabBytes
	if len(s.slabs) == 0 {
		if initialHint > 0 {
			slabSize = initialHint
		}
	} else {
		prevCap := cap(s.slabs[len(s.slabs)-1])
		if prevCap >= relationSpoolMaxSlabBytes {
			slabSize = relationSpoolMaxSlabBytes
		} else if prevCap*2 > slabSize {
			slabSize = prevCap * 2
		}
	}
	if slabSize > relationSpoolMaxSlabBytes {
		slabSize = relationSpoolMaxSlabBytes
	}
	if maxBudgetExtra >= 0 {
		maxAllowed := saturatedBytes(int64(need), maxBudgetExtra)
		if int64(slabSize) > maxAllowed {
			slabSize = int(maxAllowed)
		}
	}
	if slabSize < need {
		slabSize = need
	}
	slab := make([]byte, need, slabSize)
	idx := len(s.slabs)
	s.activeSlab = idx
	s.slabs = append(s.slabs, slab)
	s.dataCap += slabSize
	s.dataLen += need
	return uint32(idx), 0, slab[:need:need]
}

func (s *relationSpool) begin(rows, columns int, payload int64) error {
	if payload > int64(math.MaxInt) {
		return fmt.Errorf("query: relation spool payload exceeds address space")
	}
	s.acquirePooled()
	if cap(s.columns) < columns {
		s.columns = make([]spoolColumn, columns)
	} else {
		s.columns = s.columns[:columns]
	}
	for i := range s.columns {
		if cap(s.columns[i].cells) < rows {
			s.columns[i].cells = make([]spoolCell, rows)
		} else {
			s.columns[i].cells = s.columns[i].cells[:rows]
		}
		s.columns[i].owner = nil
	}
	if len(s.extScalars) != 0 {
		clear(s.extScalars)
	}
	s.extScalars = s.extScalars[:0]
	s.extStrings = s.extStrings[:0]
	need := int(payload)
	s.resetSlabs()
	if need > 0 {
		if len(s.slabs) == 0 || cap(s.slabs[0]) < need {
			// Reuse any already-warmed slab that fits before allocating.
			found := -1
			for i := 1; i < len(s.slabs); i++ {
				if cap(s.slabs[i]) >= need {
					found = i
					break
				}
			}
			if found >= 0 {
				s.slabs[0], s.slabs[found] = s.slabs[found], s.slabs[0]
			} else {
				// Pre-sized exact publication: allocate one exact-sized backing
				// slab so zero growth copies or internal slack occur.
				s.slabs = [][]byte{make([]byte, 0, need)}
				s.largeSlabs = nil
				s.dataCap = need
			}
			s.activeSlab = 0
		}
	}
	s.rows = rows
	s.plannedData = need
	return nil
}

// beginGrow prepares fixed-shape columnar cell slots while allowing the slab
// arena to grow dynamically during a single-pass writer walk. rows and
// plannedData are published by the caller only after the pass completes.
func (s *relationSpool) beginGrow(rows, columns int) error {
	if rows < 0 || columns < 0 {
		return fmt.Errorf("query: invalid relation spool dimensions %d x %d", rows, columns)
	}
	s.acquirePooled()
	if cap(s.columns) < columns {
		s.columns = make([]spoolColumn, columns)
	} else {
		s.columns = s.columns[:columns]
	}
	for i := range s.columns {
		if cap(s.columns[i].cells) < rows {
			s.columns[i].cells = make([]spoolCell, rows)
		} else {
			s.columns[i].cells = s.columns[i].cells[:rows]
		}
		s.columns[i].owner = nil
	}
	if len(s.extScalars) != 0 {
		clear(s.extScalars)
	}
	s.extScalars = s.extScalars[:0]
	s.extStrings = s.extStrings[:0]
	s.resetSlabs()
	s.rows = 0
	s.plannedData = 0
	return nil
}

func (s *relationSpool) ownCellGrow(
	cell Cell,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
	charge *int64,
) (spoolCell, error) {
	slabID, off, rawLen := spoolSlabNone, uint32(0), uint32(0)
	var raw []byte
	escapedKnown := false
	escaped := false

	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		// absent marker: no raw bytes
	} else if len(cell.raw) != 0 {
		var err error
		slabID, off, raw, err = s.appendOwnedBytesGrowSpan(cell.raw, cancel, frame, resource, charge)
		if err != nil {
			return spoolCell{}, err
		}
		rawLen = uint32(len(raw))
	} else if cell.kind == TypeNumber {
		need := encodedCellJSONBytes(cell)
		if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, need); err != nil {
			return spoolCell{}, err
		}
		var dst []byte
		slabID, off, dst = s.allocGrowSpan(need, frame)
		written := cell.AppendJSON(dst[:0])
		if len(written) != need {
			return spoolCell{}, s.sizingError(0)
		}
		raw = written[:need:need]
		rawLen = uint32(need)
	} else if cell.kind == TypeString {
		text, _ := cell.Text()
		var err error
		slabID, off, raw, escaped, err = s.appendJSONStringGrowSpan(text, cancel, frame, resource, charge)
		if err != nil {
			return spoolCell{}, err
		}
		rawLen = uint32(len(raw))
		escapedKnown = true
	}

	hasRaw := rawLen != 0
	switch cell.kind {
	case TypeNull:
		return s.makeCell(kindNull, hasRaw, slabID, off, rawLen), nil
	case TypeBool:
		sc := s.makeCell(kindBool, hasRaw, slabID, off, rawLen)
		if value, _ := cell.Bool(); value {
			sc.flags |= spoolFlagBoolTrue
		}
		return sc, nil
	case TypeNumber:
		sc := s.makeCell(kindNumber, hasRaw, slabID, off, rawLen)
		if integer, ok := cell.Int64(); ok {
			sc.flags |= spoolFlagIsInt
			sc.ival = integer
		} else if packed, ok := packCompactDecimal(raw); ok {
			sc.flags |= spoolFlagCompactDec
			sc.ival = packed
		}
		return sc, nil
	case TypeString:
		if !escapedKnown {
			if cancel == nil {
				escaped = bytes.IndexByte(raw, '\\') >= 0
			} else {
				var err error
				escaped, err = relationJSONStringEscapedCancelable(raw, cancel)
				if err != nil {
					return spoolCell{}, err
				}
			}
		}
		sc := s.makeCell(kindString, hasRaw, slabID, off, rawLen)
		if len(raw) >= 2 && !escaped {
			sc.flags |= spoolFlagSameSval
			return sc, nil
		}
		text, _ := cell.Text()
		if len(text) == 0 {
			return sc, nil
		}
		dSlab, dOff, decoded, err := s.appendOwnedBytesGrowSpan(byteview.Bytes(text), cancel, frame, resource, charge)
		if err != nil {
			return spoolCell{}, err
		}
		sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
		return sc, nil
	default:
		return s.makeCell(kindContainer, hasRaw, slabID, off, rawLen), nil
	}
}

func copyBytesCancelable(dst, src []byte, cancel *CancelFlag) error {
	if cancel == nil {
		copy(dst, src)
		return nil
	}
	const chunk = 32 << 10
	for len(src) != 0 {
		if err := cancellationError(cancel); err != nil {
			return err
		}
		n := min(len(src), chunk)
		copy(dst[:n], src[:n])
		dst = dst[n:]
		src = src[n:]
	}
	return cancellationError(cancel)
}

func copyStringCancelable(dst []byte, src string, cancel *CancelFlag) error {
	if cancel == nil {
		copy(dst, src)
		return nil
	}
	const chunk = 32 << 10
	for len(src) != 0 {
		if err := cancellationError(cancel); err != nil {
			return err
		}
		n := min(len(src), chunk)
		copy(dst[:n], src[:n])
		dst = dst[n:]
		src = src[n:]
	}
	return cancellationError(cancel)
}

func encodeJSONStringInto(dst []byte, text string, escaped bool, cancel *CancelFlag) error {
	dst[0] = '"'
	if !escaped {
		if err := copyStringCancelable(dst[1:1+len(text)], text, cancel); err != nil {
			return err
		}
		dst[1+len(text)] = '"'
		return nil
	}
	const hex = "0123456789abcdef"
	pos := 1
	runStart := 0
	for i := 0; i < len(text); i++ {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		b := text[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			continue
		}
		if i > runStart {
			pos += copy(dst[pos:], text[runStart:i])
		}
		switch b {
		case '"', '\\':
			dst[pos] = '\\'
			dst[pos+1] = b
			pos += 2
		case '\b':
			dst[pos] = '\\'
			dst[pos+1] = 'b'
			pos += 2
		case '\f':
			dst[pos] = '\\'
			dst[pos+1] = 'f'
			pos += 2
		case '\n':
			dst[pos] = '\\'
			dst[pos+1] = 'n'
			pos += 2
		case '\r':
			dst[pos] = '\\'
			dst[pos+1] = 'r'
			pos += 2
		case '\t':
			dst[pos] = '\\'
			dst[pos+1] = 't'
			pos += 2
		default:
			dst[pos] = '\\'
			dst[pos+1] = 'u'
			dst[pos+2] = '0'
			dst[pos+3] = '0'
			dst[pos+4] = hex[b>>4]
			dst[pos+5] = hex[b&0x0f]
			pos += 6
		}
		runStart = i + 1
	}
	if len(text) > runStart {
		pos += copy(dst[pos:], text[runStart:])
	}
	dst[pos] = '"'
	return cancellationError(cancel)
}

func (s *relationSpool) appendOwnedBytesGrow(
	src []byte,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
	charge *int64,
) ([]byte, error) {
	_, _, dst, err := s.appendOwnedBytesGrowSpan(src, cancel, frame, resource, charge)
	return dst, err
}

func (s *relationSpool) appendOwnedBytesGrowSpan(
	src []byte,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
	charge *int64,
) (slabID, off uint32, dst []byte, err error) {
	if err = reserveSpoolPayload(frame, resource, charge, s.dataLen, len(src)); err != nil {
		return spoolSlabNone, 0, nil, err
	}
	if len(src) == 0 {
		return spoolSlabNone, 0, nil, cancellationError(cancel)
	}
	slabID, off, dst = s.allocGrowSpan(len(src), frame)
	if cancel == nil {
		copy(dst, src)
		return slabID, off, dst, nil
	}
	if err = copyBytesCancelable(dst, src, cancel); err != nil {
		return spoolSlabNone, 0, nil, err
	}
	return slabID, off, dst, nil
}

func encodeJSONStringSinglePass(dst []byte, text string) (int, bool) {
	const hex = "0123456789abcdef"
	dst[0] = '"'
	pos := 1
	runStart := 0
	escaped := false
	for i := 0; i < len(text); i++ {
		b := text[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			continue
		}
		escaped = true
		if i > runStart {
			pos += copy(dst[pos:], text[runStart:i])
		}
		switch b {
		case '"', '\\':
			dst[pos] = '\\'
			dst[pos+1] = b
			pos += 2
		case '\b':
			dst[pos] = '\\'
			dst[pos+1] = 'b'
			pos += 2
		case '\f':
			dst[pos] = '\\'
			dst[pos+1] = 'f'
			pos += 2
		case '\n':
			dst[pos] = '\\'
			dst[pos+1] = 'n'
			pos += 2
		case '\r':
			dst[pos] = '\\'
			dst[pos+1] = 'r'
			pos += 2
		case '\t':
			dst[pos] = '\\'
			dst[pos+1] = 't'
			pos += 2
		default:
			dst[pos] = '\\'
			dst[pos+1] = 'u'
			dst[pos+2] = '0'
			dst[pos+3] = '0'
			dst[pos+4] = hex[b>>4]
			dst[pos+5] = hex[b&0x0f]
			pos += 6
		}
		runStart = i + 1
	}
	if len(text) > runStart {
		pos += copy(dst[pos:], text[runStart:])
	}
	dst[pos] = '"'
	return pos + 1, escaped
}

func (s *relationSpool) appendJSONStringGrowSpan(
	text string,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
	charge *int64,
) (slabID, off uint32, raw []byte, escaped bool, err error) {
	if cancel == nil && len(text) <= (relationSpoolMaxSlabBytes-2)/6 &&
		s.activeSlab < len(s.slabs) {
		worst := len(text)*6 + 2
		slab := s.slabs[s.activeSlab]
		if cap(slab)-len(slab) >= worst &&
			(frame == nil || frame.intermediate.limit < 0 || int64(worst) <= frame.intermediate.remaining()) {
			start := len(slab)
			written, esc := encodeJSONStringSinglePass(slab[start:start+worst], text)
			if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, written); err != nil {
				return spoolSlabNone, 0, nil, false, err
			}
			end := start + written
			s.slabs[s.activeSlab] = slab[:end]
			s.dataLen += written
			return uint32(s.activeSlab), uint32(start), slab[start:end:end], esc, nil
		}
	}
	encoded, escaped, err := relationEncodedStringBytesCancelable(text, cancel)
	if err != nil {
		return spoolSlabNone, 0, nil, false, err
	}
	if encoded == math.MaxInt {
		return spoolSlabNone, 0, nil, false, fmt.Errorf("query: relation spool payload exceeds address space")
	}
	if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, encoded); err != nil {
		return spoolSlabNone, 0, nil, false, err
	}
	slabID, off, dst := s.allocGrowSpan(encoded, frame)
	if err := encodeJSONStringInto(dst, text, escaped, cancel); err != nil {
		return spoolSlabNone, 0, nil, false, err
	}
	return slabID, off, dst, escaped, nil
}

func (s *relationSpool) ownCell(cell Cell, cancel *CancelFlag) (spoolCell, error) {
	slabID, off, rawLen := spoolSlabNone, uint32(0), uint32(0)
	var raw []byte
	escapedKnown := false
	escaped := false

	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		// absent marker
	} else if len(cell.raw) != 0 {
		var err error
		slabID, off, raw, err = s.appendOwnedBytesSpan(cell.raw, cancel)
		if err != nil {
			return spoolCell{}, err
		}
		rawLen = uint32(len(raw))
	} else if cell.kind == TypeNumber {
		need := encodedCellJSONBytes(cell)
		var dst []byte
		var err error
		slabID, off, dst, err = s.allocPlannedSpan(need)
		if err != nil {
			return spoolCell{}, err
		}
		written := cell.AppendJSON(dst[:0])
		if len(written) != need {
			return spoolCell{}, s.sizingError(0)
		}
		raw = written[:need:need]
		rawLen = uint32(need)
	} else if cell.kind == TypeString {
		text, _ := cell.Text()
		var err error
		slabID, off, raw, escaped, err = s.appendJSONStringSpan(text, cancel)
		if err != nil {
			return spoolCell{}, err
		}
		rawLen = uint32(len(raw))
		escapedKnown = true
	}

	hasRaw := rawLen != 0
	switch cell.kind {
	case TypeNull:
		// A zero hasRaw flag is the child's absent-path marker.
		return s.makeCell(kindNull, hasRaw, slabID, off, rawLen), nil
	case TypeBool:
		sc := s.makeCell(kindBool, hasRaw, slabID, off, rawLen)
		if value, _ := cell.Bool(); value {
			sc.flags |= spoolFlagBoolTrue
		}
		return sc, nil
	case TypeNumber:
		sc := s.makeCell(kindNumber, hasRaw, slabID, off, rawLen)
		if integer, ok := cell.Int64(); ok {
			sc.flags |= spoolFlagIsInt
			sc.ival = integer
		} else if packed, ok := packCompactDecimal(raw); ok {
			sc.flags |= spoolFlagCompactDec
			sc.ival = packed
		}
		return sc, nil
	case TypeString:
		if !escapedKnown {
			if cancel == nil {
				escaped = bytes.IndexByte(raw, '\\') >= 0
			} else {
				var err error
				escaped, err = relationJSONStringEscapedCancelable(raw, cancel)
				if err != nil {
					return spoolCell{}, err
				}
			}
		}
		sc := s.makeCell(kindString, hasRaw, slabID, off, rawLen)
		if len(raw) >= 2 && !escaped {
			sc.flags |= spoolFlagSameSval
			return sc, nil
		}
		text, _ := cell.Text()
		if len(text) == 0 {
			return sc, nil
		}
		dSlab, dOff, decoded, err := s.appendOwnedBytesSpan(byteview.Bytes(text), cancel)
		if err != nil {
			return spoolCell{}, err
		}
		sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
		return sc, nil
	default:
		return s.makeCell(kindContainer, hasRaw, slabID, off, rawLen), nil
	}
}

func (s *relationSpool) ensureData(additional int) error {
	if additional < 0 || s.dataLen > s.plannedData ||
		additional > s.plannedData-s.dataLen {
		return s.sizingError(additional)
	}
	if additional > 0 && (len(s.slabs) == 0 || additional > cap(s.slabs[0])-len(s.slabs[0])) {
		return s.sizingError(additional)
	}
	return nil
}

func (s *relationSpool) allocPlannedSpan(need int) (slabID, off uint32, dst []byte, err error) {
	if err = s.ensureData(need); err != nil {
		return spoolSlabNone, 0, nil, err
	}
	if need == 0 {
		return spoolSlabNone, 0, nil, nil
	}
	slab := s.slabs[0]
	start := len(slab)
	end := start + need
	s.slabs[0] = slab[:end]
	s.dataLen += need
	return 0, uint32(start), slab[start:end:end], nil
}

func (s *relationSpool) sizingError(additional int) error {
	return fmt.Errorf(
		"%w: planned=%d used=%d additional=%d capacity=%d",
		errRelationSpoolSizing, s.plannedData, s.dataLen, additional,
		s.dataCap,
	)
}

func (s *relationSpool) appendOwnedBytes(src []byte, cancel *CancelFlag) ([]byte, error) {
	_, _, dst, err := s.appendOwnedBytesSpan(src, cancel)
	return dst, err
}

func (s *relationSpool) appendOwnedBytesSpan(src []byte, cancel *CancelFlag) (slabID, off uint32, dst []byte, err error) {
	slabID, off, dst, err = s.allocPlannedSpan(len(src))
	if err != nil {
		return spoolSlabNone, 0, nil, err
	}
	if err = copyBytesCancelable(dst, src, cancel); err != nil {
		return spoolSlabNone, 0, nil, err
	}
	return slabID, off, dst, nil
}

func (s *relationSpool) appendJSONStringSpan(text string, cancel *CancelFlag) (slabID, off uint32, raw []byte, escaped bool, err error) {
	need, escaped, err := relationEncodedStringBytesCancelable(text, cancel)
	if err != nil {
		return spoolSlabNone, 0, nil, false, err
	}
	slabID, off, dst, err := s.allocPlannedSpan(need)
	if err != nil {
		return spoolSlabNone, 0, nil, false, err
	}
	if err = encodeJSONStringInto(dst, text, escaped, cancel); err != nil {
		return spoolSlabNone, 0, nil, false, err
	}
	return slabID, off, dst, escaped, nil
}

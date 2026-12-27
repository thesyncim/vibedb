package query

import (
	"bytes"
	"math"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson/x/byteview"
)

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

package query

import (
	"bytes"
	"fmt"
	"math"

	"github.com/thesyncim/vibejson/x/byteview"
)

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

func (s *relationSpool) allocGrowSpan(need int, frame *statementFrame) (slabID, off uint32, dst []byte) {
	return s.allocGrowHintSpan(need, 0, frame.remaining())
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
		if err := frame.reserveSpoolPayload(resource, charge, s.dataLen, need); err != nil {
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
		if err := cancel.err(); err != nil {
			return err
		}
		n := min(len(src), chunk)
		copy(dst[:n], src[:n])
		dst = dst[n:]
		src = src[n:]
	}
	return cancel.err()
}

func encodeJSONStringInto(dst []byte, text string, escaped bool, cancel *CancelFlag) error {
	dst[0] = '"'
	if !escaped {
		if err := copyBytesCancelable(dst[1:1+len(text)], byteview.Bytes(text), cancel); err != nil {
			return err
		}
		dst[1+len(text)] = '"'
		return nil
	}
	const hex = "0123456789abcdef"
	pos := 1
	runStart := 0
	for i := 0; i < len(text); i++ {
		if err := cancel.checkpoint(i); err != nil {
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
	return cancel.err()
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
	if err = frame.reserveSpoolPayload(resource, charge, s.dataLen, len(src)); err != nil {
		return spoolSlabNone, 0, nil, err
	}
	if len(src) == 0 {
		return spoolSlabNone, 0, nil, cancel.err()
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
			if err := frame.reserveSpoolPayload(resource, charge, s.dataLen, written); err != nil {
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
	if err := frame.reserveSpoolPayload(resource, charge, s.dataLen, encoded); err != nil {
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

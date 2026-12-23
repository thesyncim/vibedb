package query

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"unsafe"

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
)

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
type relationSpool struct {
	columns     [][]scalar
	slabs       [][]byte // standard bump-allocated arena slabs (<= relationSpoolMaxSlabBytes unless pre-sized by begin)
	largeSlabs  [][]byte // exact-sized dedicated slabs for oversized single cells (> relationSpoolMaxSlabBytes)
	activeSlab  int      // index into slabs for the current bump slab
	largeUsed   int      // number of largeSlabs consumed in the current publication
	dataLen     int      // exact total logical payload bytes written across all slabs
	dataCap     int      // total capacity across slabs + largeSlabs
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
		if len(s.columns[i]) != 0 {
			clear(s.columns[i])
			s.columns[i] = s.columns[i][:0]
		}
	}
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
	for i := range s.columns {
		clear(s.columns[i])
	}
	*s = relationSpool{}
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
		int64(columns), int64(unsafe.Sizeof([]scalar(nil))),
	)
	if err := reserveSpoolBytes(frame, resource, &charge, columnHeaders); err != nil {
		return s.abortMaterialize(wasEmpty, frame, charge, err)
	}
	if err := cancellationError(cancel); err != nil {
		return s.abortMaterialize(wasEmpty, frame, charge, err)
	}

	rowCellBytes := saturatedProduct(
		int64(columns), int64(unsafe.Sizeof(scalar{})),
	)
	if cap(s.columns) < columns {
		s.columns = make([][]scalar, columns)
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
		if cap(s.columns[i]) < rowHint {
			s.columns[i] = make([]scalar, 0, rowHint)
		} else {
			s.columns[i] = s.columns[i][:0]
		}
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
			s.columns[column] = append(s.columns[column], owned)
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
		int64(columns), int64(unsafe.Sizeof([]scalar(nil))),
	)
	cells := saturatedProduct(int64(rows), int64(columns))
	cellBytes := saturatedProduct(cells, int64(unsafe.Sizeof(scalar{})))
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
	return s.allocGrowHint(need, 0, frameRemaining(frame))
}

func (s *relationSpool) allocGrowHint(need, initialHint int, maxBudgetExtra int64) []byte {
	if need <= 0 {
		return nil
	}
	if need > relationSpoolMaxSlabBytes {
		return s.allocLargeSlab(need)
	}
	if s.activeSlab < len(s.slabs) {
		slab := s.slabs[s.activeSlab]
		if cap(slab)-len(slab) >= need {
			start := len(slab)
			end := start + need
			s.slabs[s.activeSlab] = slab[:end]
			s.dataLen += need
			return slab[start:end:end]
		}
	}
	return s.allocGrowSlow(need, initialHint, maxBudgetExtra)
}

//go:noinline
func (s *relationSpool) allocLargeSlab(need int) []byte {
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
	return slab[:need:need]
}

//go:noinline
func (s *relationSpool) allocGrowSlow(need, initialHint int, maxBudgetExtra int64) []byte {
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
			return slab[start:end:end]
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
	s.activeSlab = len(s.slabs)
	s.slabs = append(s.slabs, slab)
	s.dataCap += slabSize
	s.dataLen += need
	return slab[:need:need]
}

func (s *relationSpool) begin(rows, columns int, payload int64) error {
	if payload > int64(math.MaxInt) {
		return fmt.Errorf("query: relation spool payload exceeds address space")
	}
	if cap(s.columns) < columns {
		s.columns = make([][]scalar, columns)
	} else {
		s.columns = s.columns[:columns]
	}
	for i := range s.columns {
		if cap(s.columns[i]) < rows {
			s.columns[i] = make([]scalar, rows)
		} else {
			if len(s.columns[i]) != 0 {
				clear(s.columns[i])
			}
			s.columns[i] = s.columns[i][:rows]
		}
	}
	need := int(payload)
	s.resetSlabs()
	if need > 0 {
		if len(s.slabs) == 0 || cap(s.slabs[0]) < need {
			// Pre-sized exact publication: allocate one exact-sized backing
			// slab so zero growth copies or internal slack occur.
			s.slabs = [][]byte{make([]byte, 0, need)}
			s.largeSlabs = nil
			s.dataCap = need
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
	if cap(s.columns) < columns {
		s.columns = make([][]scalar, columns)
	} else {
		s.columns = s.columns[:columns]
	}
	for i := range s.columns {
		if cap(s.columns[i]) < rows {
			s.columns[i] = make([]scalar, rows)
		} else {
			if len(s.columns[i]) != 0 {
				clear(s.columns[i])
			}
			s.columns[i] = s.columns[i][:rows]
		}
	}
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
) (scalar, error) {
	var raw []byte
	escapedKnown := false
	escaped := false

	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		raw = nil
	} else if len(cell.raw) != 0 {
		var err error
		raw, err = s.appendOwnedBytesGrow(cell.raw, cancel, frame, resource, charge)
		if err != nil {
			return scalar{}, err
		}
	} else if cell.kind == TypeNumber {
		need := encodedCellJSONBytes(cell)
		if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, need); err != nil {
			return scalar{}, err
		}
		dst := s.allocGrow(need, frame)
		written := cell.AppendJSON(dst[:0])
		if len(written) != need {
			return scalar{}, s.sizingError(0)
		}
		raw = written[:need:need]
	} else if cell.kind == TypeString {
		text, _ := cell.Text()
		var err error
		raw, escaped, err = s.appendJSONStringGrow(text, cancel, frame, resource, charge)
		if err != nil {
			return scalar{}, err
		}
		escapedKnown = true
	}

	switch cell.kind {
	case TypeNull:
		return scalar{kind: kindNull, raw: raw}, nil
	case TypeBool:
		value, _ := cell.Bool()
		return scalar{kind: kindBool, bval: value, raw: raw}, nil
	case TypeNumber:
		value := scalar{kind: kindNumber, num: raw, raw: raw}
		if integer, ok := cell.Int64(); ok {
			value.isInt, value.ival = true, integer
		}
		return value, nil
	case TypeString:
		if !escapedKnown {
			if cancel == nil {
				escaped = bytes.IndexByte(raw, '\\') >= 0
			} else {
				var err error
				escaped, err = relationJSONStringEscapedCancelable(raw, cancel)
				if err != nil {
					return scalar{}, err
				}
			}
		}
		if len(raw) >= 2 && !escaped {
			return scalar{
				kind: kindString,
				sval: byteview.String(raw[1 : len(raw)-1]),
				raw:  raw,
			}, nil
		}
		text, _ := cell.Text()
		decoded, err := s.appendOwnedBytesGrow(byteview.Bytes(text), cancel, frame, resource, charge)
		if err != nil {
			return scalar{}, err
		}
		return scalar{
			kind: kindString,
			sval: byteview.String(decoded),
			raw:  raw,
		}, nil
	default:
		return scalar{kind: kindContainer, raw: raw}, nil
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
	if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, len(src)); err != nil {
		return nil, err
	}
	if len(src) == 0 {
		return nil, cancellationError(cancel)
	}
	dst := s.allocGrow(len(src), frame)
	if cancel == nil {
		copy(dst, src)
		return dst, nil
	}
	if err := copyBytesCancelable(dst, src, cancel); err != nil {
		return nil, err
	}
	return dst, nil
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

func (s *relationSpool) appendJSONStringGrow(
	text string,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
	charge *int64,
) (raw []byte, escaped bool, err error) {
	if cancel == nil && len(text) <= (relationSpoolMaxSlabBytes-2)/6 &&
		s.activeSlab < len(s.slabs) {
		worst := len(text)*6 + 2
		slab := s.slabs[s.activeSlab]
		if cap(slab)-len(slab) >= worst &&
			(frame == nil || frame.intermediate.limit < 0 || int64(worst) <= frame.intermediate.remaining()) {
			start := len(slab)
			written, esc := encodeJSONStringSinglePass(slab[start:start+worst], text)
			if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, written); err != nil {
				return nil, false, err
			}
			end := start + written
			s.slabs[s.activeSlab] = slab[:end]
			s.dataLen += written
			return slab[start:end:end], esc, nil
		}
	}
	encoded, escaped, err := relationEncodedStringBytesCancelable(text, cancel)
	if err != nil {
		return nil, false, err
	}
	if encoded == math.MaxInt {
		return nil, false, fmt.Errorf("query: relation spool payload exceeds address space")
	}
	if err := reserveSpoolPayload(frame, resource, charge, s.dataLen, encoded); err != nil {
		return nil, false, err
	}
	dst := s.allocGrow(encoded, frame)
	if err := encodeJSONStringInto(dst, text, escaped, cancel); err != nil {
		return nil, false, err
	}
	return dst, escaped, nil
}

func (s *relationSpool) ownCell(cell Cell, cancel *CancelFlag) (scalar, error) {
	var raw []byte
	escapedKnown := false
	escaped := false

	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		raw = nil
	} else if len(cell.raw) != 0 {
		var err error
		raw, err = s.appendOwnedBytes(cell.raw, cancel)
		if err != nil {
			return scalar{}, err
		}
	} else if cell.kind == TypeNumber {
		need := encodedCellJSONBytes(cell)
		dst, err := s.allocPlanned(need)
		if err != nil {
			return scalar{}, err
		}
		written := cell.AppendJSON(dst[:0])
		if len(written) != need {
			return scalar{}, s.sizingError(0)
		}
		raw = written[:need:need]
	} else if cell.kind == TypeString {
		text, _ := cell.Text()
		var err error
		raw, escaped, err = s.appendJSONString(text, cancel)
		if err != nil {
			return scalar{}, err
		}
		escapedKnown = true
	}

	switch cell.kind {
	case TypeNull:
		// A nil raw spelling is the child's absent-path marker. Keep it nil so
		// the spool retains missing versus explicit JSON null internally even
		// though SQL's scalar semantics intentionally classify both as NULL.
		return scalar{kind: kindNull, raw: raw}, nil
	case TypeBool:
		value, _ := cell.Bool()
		return scalar{kind: kindBool, bval: value, raw: raw}, nil
	case TypeNumber:
		value := scalar{kind: kindNumber, num: raw, raw: raw}
		if integer, ok := cell.Int64(); ok {
			value.isInt, value.ival = true, integer
		}
		return value, nil
	case TypeString:
		if !escapedKnown {
			if cancel == nil {
				escaped = bytes.IndexByte(raw, '\\') >= 0
			} else {
				var err error
				escaped, err = relationJSONStringEscapedCancelable(raw, cancel)
				if err != nil {
					return scalar{}, err
				}
			}
		}
		if len(raw) >= 2 && !escaped {
			return scalar{
				kind: kindString,
				sval: byteview.String(raw[1 : len(raw)-1]),
				raw:  raw,
			}, nil
		}
		text, _ := cell.Text()
		decoded, err := s.appendOwnedBytes(byteview.Bytes(text), cancel)
		if err != nil {
			return scalar{}, err
		}
		return scalar{
			kind: kindString,
			sval: byteview.String(decoded),
			raw:  raw,
		}, nil
	default:
		return scalar{kind: kindContainer, raw: raw}, nil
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

func (s *relationSpool) allocPlanned(need int) ([]byte, error) {
	if err := s.ensureData(need); err != nil {
		return nil, err
	}
	if need == 0 {
		return nil, nil
	}
	slab := s.slabs[0]
	start := len(slab)
	end := start + need
	s.slabs[0] = slab[:end]
	s.dataLen += need
	return slab[start:end:end], nil
}

func (s *relationSpool) sizingError(additional int) error {
	return fmt.Errorf(
		"%w: planned=%d used=%d additional=%d capacity=%d",
		errRelationSpoolSizing, s.plannedData, s.dataLen, additional,
		s.dataCap,
	)
}

func (s *relationSpool) appendOwnedBytes(src []byte, cancel *CancelFlag) ([]byte, error) {
	dst, err := s.allocPlanned(len(src))
	if err != nil {
		return nil, err
	}
	if err := copyBytesCancelable(dst, src, cancel); err != nil {
		return nil, err
	}
	return dst, nil
}

func (s *relationSpool) appendJSONString(text string, cancel *CancelFlag) ([]byte, bool, error) {
	need, escaped, err := relationEncodedStringBytesCancelable(text, cancel)
	if err != nil {
		return nil, false, err
	}
	dst, err := s.allocPlanned(need)
	if err != nil {
		return nil, false, err
	}
	if err := encodeJSONStringInto(dst, text, escaped, cancel); err != nil {
		return nil, false, err
	}
	return dst, escaped, nil
}

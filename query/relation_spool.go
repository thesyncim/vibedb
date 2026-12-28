package query

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/memlife"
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

// A relation can execute without materializing any rows or scratch. An
// optional buffer lookup must leave the embedded storage alone on a miss.
// Allocate wrapper objects only when detaching storage for reuse.
func newRelationBufferPool[T any](reset func(*T) bool) memlife.Pool[T] {
	return memlife.NewPool(func() *T { return nil }, reset)
}

var (
	relationSpoolPool = newRelationBufferPool((*relationSpool).resetForPool)
	// Empty wrappers carry no arrays after acquirePooled transfers ownership.
	relationSpoolWrapperPool = memlife.NewPool[relationSpool](nil, nil)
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
	p := relationSpoolPool.Get()
	if p == nil {
		return
	}
	*s = *p
	*p = relationSpool{}
	relationSpoolWrapperPool.Put(p)
}

func (s *relationSpool) withinPoolCap() bool {
	if s.dataCap > relationSpoolPoolMaxDataCap ||
		cap(s.slabs) > relationSpoolPoolMaxDataCap/relationSpoolMinSlabBytes ||
		cap(s.largeSlabs) > relationSpoolPoolMaxDataCap/relationSpoolMaxSlabBytes ||
		cap(s.columns) > relationSpoolPoolMaxCols ||
		cap(s.extScalars) > relationSpoolPoolMaxExt ||
		cap(s.extStrings) > relationSpoolPoolMaxExt ||
		cap(s.pairs.from) > relationSpoolPoolMaxPairs {
		return false
	}
	totalCells := 0
	for _, col := range s.columns[:cap(s.columns)] {
		c := cap(col.cells)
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

func (s *relationSpool) resetForPool() bool {
	if !s.withinPoolCap() {
		return false
	}
	// A narrower publication can leave owners and external values in the tail.
	s.columns = s.columns[:cap(s.columns)]
	s.extScalars = s.extScalars[:cap(s.extScalars)]
	s.pairs.from = s.pairs.from[:cap(s.pairs.from)]
	s.reset()
	s.columns = s.columns[:0]
	return true
}

func (s *relationSpool) release() {
	if s == nil {
		return
	}
	if s.isEmptyStorage() {
		*s = relationSpool{}
		return
	}
	p := relationSpoolWrapperPool.Get()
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
	if err := frame.reserveSpoolBytes(resource, &charge, columnHeaders); err != nil {
		return s.abortMaterialize(wasEmpty, frame, charge, err)
	}
	if err := cancel.err(); err != nil {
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
		next, err := cursor.NextWithCancel(cancel)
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
		if err := frame.reserveSpoolBytes(resource, &charge, rowCellBytes); err != nil {
			return s.abortMaterialize(wasEmpty, frame, charge, err)
		}
		for column := 0; column < columns; column++ {
			if err := cancel.checkpoint(column); err != nil {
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

func (frame *statementFrame) reserveSpoolBytes(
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

func (frame *statementFrame) reserveSpoolPayload(
	resource string,
	charge *int64,
	currentLen, additional int,
) error {
	if additional < 0 || int64(currentLen) > int64(math.MaxInt)-int64(additional) {
		return fmt.Errorf("query: relation spool payload exceeds address space")
	}
	return frame.reserveSpoolBytes(resource, charge, int64(additional))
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
			return encodedCellJSONBytes(cell), cancel.err()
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
		return 0, cancel.err()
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
	return bytes, cancel.err()
}

func relationJSONStringEscapedCancelable(
	raw []byte,
	cancel *CancelFlag,
) (bool, error) {
	if cancel == nil {
		return bytes.IndexByte(raw, '\\') >= 0, nil
	}
	for i, b := range raw {
		if err := cancel.checkpoint(i); err != nil {
			return false, err
		}
		if b == '\\' {
			return true, nil
		}
	}
	return false, cancel.err()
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
		if err := cancel.checkpoint(i); err != nil {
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
	return bytes, escaped, cancel.err()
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

func (frame *statementFrame) remaining() int64 {
	if frame == nil || frame.intermediate.limit < 0 {
		return -1
	}
	return frame.intermediate.remaining()
}

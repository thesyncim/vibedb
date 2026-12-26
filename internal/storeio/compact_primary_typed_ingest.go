package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// TypedIngestColKind identifies the physical representation of one column fed
// into CompactPrimaryTypedIngestEncoder without intermediate JSON document
// formatting.
type TypedIngestColKind uint8

const (
	TypedIngestInt64 TypedIngestColKind = iota
	TypedIngestFloat64
	TypedIngestBool
	TypedIngestBytes
)

// TypedIngestColumn carries one contiguous column-major slice of row values
// for a single bulk ingest window. Slice backing arrays are borrowed only for
// the duration of the EncodeLeaf / FitLeaf call.
type TypedIngestColumn struct {
	Kind    TypedIngestColKind
	Ints    []int64
	Floats  []float64
	Bools   []bool
	Data    []byte
	Offsets []uint32
	Nulls   []uint64
	// NullCount is the total number of null rows in this column slice (0 means
	// the encoder can skip null-bitmap checks entirely).
	NullCount int
	// PreformattedJSON reports that each non-null TypedIngestBytes entry
	// already contains a valid canonical JSON string token (including quotes
	// and escaping). When false, raw bytes are JSON-escaped on encode.
	PreformattedJSON bool
}

// IsNull reports whether row is null in c.
func (c *TypedIngestColumn) IsNull(row int) bool {
	return (c.Nulls[row>>6] & (uint64(1) << (uint(row) & 63))) != 0
}

func (c *TypedIngestColumn) hasNullInRange(start, count int) bool {
	if c.NullCount == 0 || len(c.Nulls) == 0 || count <= 0 {
		return false
	}
	end := start + count
	firstWord := start >> 6
	lastWord := (end - 1) >> 6
	if firstWord >= len(c.Nulls) {
		return false
	}
	if lastWord >= len(c.Nulls) {
		lastWord = len(c.Nulls) - 1
	}
	if firstWord == lastWord {
		mask := ^uint64(0) << (uint(start) & 63)
		if rem := uint(end) & 63; rem != 0 {
			mask &= (uint64(1) << rem) - 1
		}
		return (c.Nulls[firstWord] & mask) != 0
	}
	if (c.Nulls[firstWord] & (^uint64(0) << (uint(start) & 63))) != 0 {
		return true
	}
	for w := firstWord + 1; w < lastWord; w++ {
		if c.Nulls[w] != 0 {
			return true
		}
	}
	lastMask := ^uint64(0)
	if rem := uint(end) & 63; rem != 0 {
		lastMask = (uint64(1) << rem) - 1
	}
	return (c.Nulls[lastWord] & lastMask) != 0
}

var (
	typedNullBytes   = []byte("null")
	typedTrueBytes   = []byte("true")
	typedFalseBytes  = []byte("false")
	eighthFracSuffix = [8]string{"", ".125", ".25", ".375", ".5", ".625", ".75", ".875"}
)

// appendFastShortFloat appends common exact integers and eighth-step decimals
// (|v| < 1e6, matching strconv 'g' formatting byte-for-byte) without invoking
// general Ryu/Grisu formatting.
func appendFastShortFloat(dst []byte, v float64) ([]byte, bool) {
	if v == 0 {
		return append(dst, '0'), true
	}
	neg := v < 0
	abs := v
	if neg {
		abs = -v
	}
	if abs >= 1e6 {
		return dst, false
	}
	q := abs * 8
	qi := int64(q)
	if float64(qi) != q {
		return dst, false
	}
	if neg {
		dst = append(dst, '-')
	}
	dst = strconv.AppendInt(dst, qi>>3, 10)
	if rem := qi & 7; rem != 0 {
		dst = append(dst, eighthFracSuffix[rem]...)
	}
	return dst, true
}

// BuildCompactPrimaryTypedTemplate builds the canonical VCS1 single-shape
// inline template matching appendCompactPrimaryTemplate byte-for-byte for a
// fixed list of pre-quoted JSON field prefixes (e.g. `"id":`, sorted strictly
// ascending by key name).
func BuildCompactPrimaryTypedTemplate(quotedKeys []string) ([]byte, int, error) {
	holes := len(quotedKeys)
	if holes <= 0 || holes > int(^uint16(0)) {
		return nil, 0, fmt.Errorf("%w: typed ingest template hole count", ErrInvalidWrite)
	}
	staticBytes := 1 // trailing '}'
	for _, qk := range quotedKeys {
		staticBytes += 1 + len(qk) // '{' or ',' + quotedKey
	}
	if uint64(staticBytes) > uint64(^uint32(0)) {
		return nil, 0, fmt.Errorf("%w: typed ingest template size", ErrInvalidWrite)
	}
	hdrLen := 8 + (holes+1)*4
	tpl := make([]byte, hdrLen, hdrLen+staticBytes)
	binary.LittleEndian.PutUint16(tpl[0:], uint16(holes))
	binary.LittleEndian.PutUint32(tpl[4:], uint32(staticBytes))
	written := 0
	for i, qk := range quotedKeys {
		if i == 0 {
			tpl = append(tpl, '{')
		} else {
			tpl = append(tpl, ',')
		}
		tpl = append(tpl, qk...)
		written += 1 + len(qk)
		binary.LittleEndian.PutUint32(tpl[8+i*4:], uint32(written))
	}
	tpl = append(tpl, '}')
	written++
	binary.LittleEndian.PutUint32(tpl[8+holes*4:], uint32(written))
	return tpl, staticBytes, nil
}

// AppendOrderedInt64Key appends the canonical ascending orderedkey encoding of
// v to dst without decimal formatting or heap allocations.
func AppendOrderedInt64Key(dst []byte, v int64) []byte {
	return orderedkey.AppendInt64Ascending(dst, v)
}

// CompactPrimaryTypedIngestEncoder encodes sorted, fixed-schema typed column
// windows directly into standard single-shape VCS1 compact primary leaf
// payloads without per-row JSON document assembly or re-parsing.
//
// It freezes per-column FSST symbol-table headers learned on the first leaf
// that chooses structural string compression and keeps an exponential moving
// average of rows per 64 KiB leaf so subsequent leaves usually cut on the
// first encode attempt. Not safe for concurrent use.
type CompactPrimaryTypedIngestEncoder struct {
	stream      compactStreamScratch
	template    []byte
	staticBytes int
	holes       int

	payload         []byte
	keys            [][]byte
	keyArena        []byte
	colVals         [][]byte
	colArena        []byte
	intBuf          []int64
	frozenFSST      [][]byte
	frozenReady     []bool
	frozenCodecKind []uint8
	codecLocked     []bool

	estRows       int
	leavesEncoded int
}

// Reset configures e for one fixed-schema bulk ingest stream whose JSON keys
// are supplied pre-quoted (`"name":`) in strictly ascending key order.
func (e *CompactPrimaryTypedIngestEncoder) Reset(quotedKeys []string) error {
	tpl, staticBytes, err := BuildCompactPrimaryTypedTemplate(quotedKeys)
	if err != nil {
		return err
	}
	e.template = tpl
	e.staticBytes = staticBytes
	e.holes = len(quotedKeys)
	e.payload = e.payload[:0]
	e.keys = e.keys[:0]
	e.keyArena = e.keyArena[:0]
	e.colVals = e.colVals[:0]
	e.colArena = e.colArena[:0]
	e.intBuf = e.intBuf[:0]
	e.stream.fsstHintBody = nil
	e.stream.fsstHintView = nil
	e.stream.tableDict = nil
	e.stream.skipHighCardDict = true
	if len(e.frozenFSST) < e.holes {
		e.frozenFSST = make([][]byte, e.holes)
		e.frozenReady = make([]bool, e.holes)
		e.frozenCodecKind = make([]uint8, e.holes)
		e.codecLocked = make([]bool, e.holes)
	} else {
		for i := range e.holes {
			e.frozenFSST[i] = e.frozenFSST[i][:0]
			e.frozenReady[i] = false
			e.frozenCodecKind[i] = 0
			e.codecLocked[i] = false
		}
	}
	e.estRows = 0
	e.leavesEncoded = 0
	return nil
}

// EncodeLeaf encodes rows [rowStart, rowStart+rowCount) using keys (length
// rowCount) and typed columns directly into a standard single-shape VCS1 leaf
// payload. The returned payload lives in e's reusable scratch buffer and is
// valid until the next call on e.
func (e *CompactPrimaryTypedIngestEncoder) EncodeLeaf(
	keys [][]byte,
	cols []TypedIngestColumn,
	rowStart, rowCount int,
) ([]byte, int, error) {
	if rowCount <= 0 || rowCount > CompactPrimaryStripeMaxRows || len(keys) != rowCount || len(cols) != e.holes {
		return nil, 0, fmt.Errorf("%w: typed ingest leaf bounds", ErrInvalidWrite)
	}
	restarts := (rowCount + compactStreamRestart - 1) / compactStreamRestart
	rankBytes := restarts * 2

	headerBytes := compactPrimaryHeaderBytes + 4 // single shape directory entry
	e.payload = slices.Grow(e.payload[:0], headerBytes)[:headerBytes]
	clear(e.payload)
	payload := e.payload
	copy(payload, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(payload[4:], uint32(rowCount))
	binary.LittleEndian.PutUint16(payload[8:], 1)
	// shapeWidth = 0 (single shape, no overflow), slotBytes = 0 (identity slots).

	keyStart := len(payload)
	keyEncoding := e.stream.encodeKeys(keys)
	var err error
	payload, err = keyEncoding.appendBinary(payload)
	if err != nil {
		e.payload = payload[:0]
		return nil, 0, err
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(len(payload)-keyStart))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))

	// Write single-shape rank checkpoints: 0, 64, 128, ...
	rankStart := len(payload)
	payload = slices.Grow(payload, rankBytes)[:rankStart+rankBytes]
	for block := range restarts {
		binary.LittleEndian.PutUint16(payload[rankStart+block*2:], uint16(block*compactStreamRestart))
	}

	shapeDataStart := len(payload)
	entryStart := len(payload)
	payload = slices.Grow(payload, compactPrimaryShapeHeader)[:entryStart+compactPrimaryShapeHeader]
	clear(payload[entryStart : entryStart+compactPrimaryShapeHeader])
	binary.LittleEndian.PutUint32(payload[entryStart:], uint32(rowCount))
	binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(e.holes))
	binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(e.template)))
	payload = append(payload, e.template...)

	streamsStart := len(payload)
	hasStructural := false
	hasTableDict := false

	for hole := range e.holes {
		col := &cols[hole]
		var stream compactStreamEncoding
		if col.Kind == TypedIngestInt64 && !col.hasNullInRange(rowStart, rowCount) {
			stream = e.encodePureInt64Stream(col.Ints[rowStart : rowStart+rowCount])
		} else if col.Kind == TypedIngestBool {
			stream = e.encodePureBoolStream(col, rowStart, rowCount)
		} else {
			vals, fErr := e.formatColumnWindow(col, rowStart, rowCount)
			if fErr != nil {
				e.payload = payload[:0]
				return nil, 0, fErr
			}
			encoded := false
			maxStream := CommonPrimaryLeafMaxExtentBytes - PageHeaderSize - PageTrailerSize - len(payload)
			if e.codecLocked[hole] && maxStream > compactStreamHeader {
				switch e.frozenCodecKind[hole] {
				case compactStreamStructural:
					if col.Kind == TypedIngestBytes && e.frozenReady[hole] {
						e.stream.fsstHintBody = e.frozenFSST[hole]
						if s, ok := e.stream.tryEncodeStructural(vals, maxStream); ok {
							stream = s
							encoded = true
						}
						e.stream.fsstHintBody = nil
					}
				case compactStreamDictionary:
					if bytes := e.stream.measureDictionary(vals); bytes <= maxStream && len(e.stream.dict[0]) <= int(^uint16(0)) {
						stream = e.stream.finishDictionary(vals)
						encoded = true
					}
				case compactStreamFront:
					cand := e.stream.encodeFront(0, vals)
					if cand.encodedBytes() <= maxStream {
						stream = cand
						encoded = true
					}
				}
			}
			if !encoded {
				e.stream.fsstHintBody = nil
				if col.Kind == TypedIngestBytes && e.frozenReady[hole] {
					e.stream.fsstHintBody = e.frozenFSST[hole]
				}
				stream = e.stream.encodeShape(vals, nil, rowCount)
				e.stream.fsstHintBody = nil
				if col.Kind == TypedIngestBytes && !e.frozenReady[hole] && stream.kind == compactStreamStructural {
					if hdr, ok := fsstSerializedHeader(stream.data); ok {
						e.frozenFSST[hole] = append(e.frozenFSST[hole][:0], hdr...)
						e.frozenReady[hole] = true
					}
				}
				if !e.codecLocked[hole] {
					switch stream.kind {
					case compactStreamStructural, compactStreamDictionary, compactStreamFront:
						e.frozenCodecKind[hole] = stream.kind
						e.codecLocked[hole] = true
					}
				}
			}
		}
		hasStructural = hasStructural || stream.kind == compactStreamStructural
		hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
		payload, err = stream.appendBinary(payload)
		if err != nil {
			e.payload = payload[:0]
			return nil, 0, err
		}
		if PageHeaderSize+len(payload)+PageTrailerSize > CommonPrimaryLeafMaxExtentBytes {
			e.payload = payload[:0]
			return nil, 0, ErrCommonPrimaryLeafFull
		}
	}

	binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
	binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes:], uint32(len(payload)-shapeDataStart))
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	if hasStructural {
		payload[11] |= compactPrimaryHasStructural
	}
	if hasTableDict {
		payload[11] |= compactPrimaryHasTableDict
	}
	e.payload = payload
	need := PageHeaderSize + len(payload) + PageTrailerSize
	extent := compactPrimaryStripeExtentClass(need)
	if extent > CommonPrimaryLeafMaxExtentBytes {
		return nil, 0, ErrCommonPrimaryLeafFull
	}
	return payload, extent, nil
}

// encodePureInt64Stream compresses a non-null int64 slice directly without
// formatting integers to JSON text or reparsing them.
func (e *CompactPrimaryTypedIngestEncoder) encodePureInt64Stream(values []int64) compactStreamEncoding {
	if len(values) == 0 {
		return compactStreamEncoding{kind: compactStreamDictionary}
	}
	lo, hi := values[0], values[0]
	for _, v := range values[1:] {
		if v < lo {
			lo = v
		} else if v > hi {
			hi = v
		}
	}
	if lo == hi {
		e.colArena = strconv.AppendInt(e.colArena[:0], lo, 10)
		e.colVals = slices.Grow(e.colVals[:0], 1)[:1]
		e.colVals[0] = e.colArena
		return compactStreamEncoding{kind: compactStreamDictionary, count: len(values), dict: e.colVals[:1:1]}
	}
	width := bits.Len64(uint64(hi - lo))
	dataBytes := 8 + (len(values)*width+7)/8
	data := slices.Grow(e.stream.data[0][:0], dataBytes)[:dataBytes]
	clear(data)
	binary.LittleEndian.PutUint64(data, uint64(lo))
	for row, value := range values {
		compactPutBits(data[8:], row*width, width, uint64(value-lo))
	}
	e.stream.data[0] = data
	e.stream.dict[0] = e.stream.dict[0][:0]
	best := compactStreamEncoding{
		kind: compactStreamFOR, width: uint8(width), count: len(values), data: data,
	}
	bestBytes := best.encodedBytes()
	cand := e.stream.encodeDelta(1, values)
	if cb := cand.encodedBytes(); cb < bestBytes {
		best, bestBytes = cand, cb
	}
	cand = e.stream.encodeDeltaPack(2, values)
	if cand.encodedBytes() < bestBytes {
		best = cand
	}
	return best
}

// encodePureBoolStream encodes a bool column (with or without nulls) directly
// into a sorted 1..3 entry VCS1 dictionary with 0/1/2-bit packed codes in a
// single pass without hashing or codec competition.
func (e *CompactPrimaryTypedIngestEncoder) encodePureBoolStream(col *TypedIngestColumn, rowStart, rowCount int) compactStreamEncoding {
	bools := col.Bools[rowStart : rowStart+rowCount]
	hasNulls := col.hasNullInRange(rowStart, rowCount)
	var seen [3]bool // 0=false, 1=null, 2=true (exact ASCII sort order!)
	if !hasNulls {
		for _, v := range bools {
			if v {
				seen[2] = true
			} else {
				seen[0] = true
			}
			if seen[0] && seen[2] {
				break
			}
		}
	} else {
		for i := range rowCount {
			r := rowStart + i
			if col.IsNull(r) {
				seen[1] = true
			} else if bools[i] {
				seen[2] = true
			} else {
				seen[0] = true
			}
			if seen[0] && seen[1] && seen[2] {
				break
			}
		}
	}
	var dictMap [3]uint8
	dict := e.colVals[:0]
	if cap(dict) < 3 {
		dict = make([][]byte, 0, 3)
	}
	if seen[0] {
		dictMap[0] = uint8(len(dict))
		dict = append(dict, typedFalseBytes)
	}
	if seen[1] {
		dictMap[1] = uint8(len(dict))
		dict = append(dict, typedNullBytes)
	}
	if seen[2] {
		dictMap[2] = uint8(len(dict))
		dict = append(dict, typedTrueBytes)
	}
	e.colVals = dict
	nDict := len(dict)
	if nDict <= 1 {
		e.stream.data[0] = e.stream.data[0][:0]
		return compactStreamEncoding{kind: compactStreamDictionary, width: 0, count: rowCount, dict: dict}
	}
	width := uint8(1)
	if nDict == 3 {
		width = 2
	}
	dataBytes := (rowCount*int(width) + 7) / 8
	data := slices.Grow(e.stream.data[0][:0], dataBytes)[:dataBytes]
	clear(data)
	if width == 1 {
		if !hasNulls {
			// Standard false=0, true=1 case: pack 8 bools per byte.
			i := 0
			for ; i+8 <= rowCount; i += 8 {
				var b byte
				if bools[i] {
					b |= 1 << 0
				}
				if bools[i+1] {
					b |= 1 << 1
				}
				if bools[i+2] {
					b |= 1 << 2
				}
				if bools[i+3] {
					b |= 1 << 3
				}
				if bools[i+4] {
					b |= 1 << 4
				}
				if bools[i+5] {
					b |= 1 << 5
				}
				if bools[i+6] {
					b |= 1 << 6
				}
				if bools[i+7] {
					b |= 1 << 7
				}
				data[i>>3] = b
			}
			for ; i < rowCount; i++ {
				if bools[i] {
					data[i>>3] |= byte(1) << (uint(i) & 7)
				}
			}
		} else {
			for i := range rowCount {
				r := rowStart + i
				var code uint8
				if col.IsNull(r) {
					code = dictMap[1]
				} else if bools[i] {
					code = dictMap[2]
				} else {
					code = dictMap[0]
				}
				if code != 0 {
					data[i>>3] |= byte(1) << (uint(i) & 7)
				}
			}
		}
	} else {
		for i := range rowCount {
			r := rowStart + i
			var code byte
			if col.IsNull(r) {
				code = dictMap[1]
			} else if bools[i] {
				code = dictMap[2]
			} else {
				code = dictMap[0]
			}
			if code != 0 {
				bit := i * 2
				data[bit>>3] |= code << (uint(bit) & 7)
			}
		}
	}
	e.stream.data[0] = data
	return compactStreamEncoding{kind: compactStreamDictionary, width: width, count: rowCount, data: data, dict: dict}
}

// formatColumnWindow converts [rowStart, rowStart+rowCount) of col into
// canonical JSON token slices stored in e.colArena / e.colVals with zero JSON
// object delimiters or field names.
func (e *CompactPrimaryTypedIngestEncoder) formatColumnWindow(
	col *TypedIngestColumn,
	rowStart, rowCount int,
) ([][]byte, error) {
	e.colVals = slices.Grow(e.colVals[:0], rowCount)[:rowCount]
	vals := e.colVals
	hasNulls := col.hasNullInRange(rowStart, rowCount)

	if col.Kind == TypedIngestBytes && col.PreformattedJSON {
		data := col.Data
		offs := col.Offsets
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				vals[i] = typedNullBytes
				continue
			}
			vals[i] = data[offs[r]:offs[r+1]]
		}
		return vals, nil
	}
	if col.Kind == TypedIngestBool {
		bools := col.Bools
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				vals[i] = typedNullBytes
				continue
			}
			if bools[r] {
				vals[i] = typedTrueBytes
			} else {
				vals[i] = typedFalseBytes
			}
		}
		return vals, nil
	}

	arena := e.colArena[:0]
	// Pass 1: append tokens into contiguous arena, packing (start<<32)|end into
	// a single int64 slot per row (-1 for null) to halve scratch cache footprint
	// and keep slice growth from invalidating earlier byte slices.
	e.intBuf = slices.Grow(e.intBuf[:0], rowCount)[:rowCount]
	spans := e.intBuf
	switch col.Kind {
	case TypedIngestInt64:
		ints := col.Ints
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				spans[i] = -1
				continue
			}
			s := len(arena)
			arena = strconv.AppendInt(arena, ints[r], 10)
			spans[i] = int64(uint64(uint32(s))<<32 | uint64(uint32(len(arena))))
		}
	case TypedIngestFloat64:
		floats := col.Floats
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				spans[i] = -1
				continue
			}
			v := floats[r]
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("%w: non-finite float value", ErrInvalidWrite)
			}
			if v == 0 {
				v = 0
			}
			s := len(arena)
			encoded, ok := appendFastShortFloat(arena, v)
			if !ok {
				encoded = pginput.AppendFloat8(arena, v)
			}
			arena = encoded
			spans[i] = int64(uint64(uint32(s))<<32 | uint64(uint32(len(arena))))
		}
	case TypedIngestBytes:
		data := col.Data
		offs := col.Offsets
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				spans[i] = -1
				continue
			}
			s := len(arena)
			arena = vibejson.AppendStringHTML(arena, byteview.String(data[offs[r]:offs[r+1]]))
			spans[i] = int64(uint64(uint32(s))<<32 | uint64(uint32(len(arena))))
		}
	default:
		return nil, fmt.Errorf("%w: unknown typed ingest column kind", ErrInvalidWrite)
	}
	e.colArena = arena
	for i := range rowCount {
		packed := spans[i]
		if packed < 0 {
			vals[i] = typedNullBytes
			continue
		}
		vals[i] = arena[uint32(uint64(packed)>>32):uint32(packed)]
	}
	return vals, nil
}

func (e *CompactPrimaryTypedIngestEncoder) prepareKeys(
	keyAt func(dst []byte, i int) []byte,
	rowStart, count int,
) [][]byte {
	e.keyArena = e.keyArena[:0]
	e.intBuf = slices.Grow(e.intBuf[:0], count*2)[:count*2]
	arena := e.keyArena
	spans := e.intBuf
	for i := range count {
		s := len(arena)
		arena = keyAt(arena, rowStart+i)
		spans[i*2] = int64(s)
		spans[i*2+1] = int64(len(arena))
	}
	e.keyArena = arena
	e.keys = slices.Grow(e.keys[:0], count)[:count]
	keys := e.keys
	for i := range count {
		keys[i] = arena[spans[i*2]:spans[i*2+1]]
	}
	return keys
}

// FitLeaf picks the largest prefix n <= min(remaining, maxRows) that fits
// within CommonPrimaryLeafMaxExtentBytes using an EMA predictive row-count
// cutter and returns its encoded VCS1 payload and extent size class.
// keyAt appends the orderedkey bytes of absolute row index i into dst.
func (e *CompactPrimaryTypedIngestEncoder) FitLeaf(
	keyAt func(dst []byte, i int) []byte,
	cols []TypedIngestColumn,
	rowStart, remaining, maxRows int,
) (int, []byte, int, error) {
	if remaining <= 0 || maxRows <= 0 {
		return 0, nil, 0, fmt.Errorf("%w: typed ingest fit bounds", ErrInvalidWrite)
	}
	hi := min(remaining, maxRows, CompactPrimaryStripeMaxRows)
	const limit = CommonPrimaryLeafMaxExtentBytes
	// Target ~92% fill and accept >=87.5% on first probe so leaves after leaf 0
	// cut in a single encode pass.
	const targetFill = limit - limit/12
	const accept = limit - limit/8

	probe := e.estRows
	if probe <= 0 {
		// Seed first leaf from a cheap sample byte density estimate.
		sample := min(hi, 16)
		estRowBytes := 16
		for h := range cols {
			col := &cols[h]
			switch col.Kind {
			case TypedIngestInt64:
				estRowBytes += 4
			case TypedIngestFloat64:
				estRowBytes += 8
			case TypedIngestBool:
				estRowBytes += 1
			case TypedIngestBytes:
				if len(col.Offsets) > rowStart+sample {
					span := int(col.Offsets[rowStart+sample] - col.Offsets[rowStart])
					estRowBytes += span/max(sample, 1) + 2
				}
			}
		}
		probe = min(hi, max(64, (limit*2)/max(estRowBytes, 1)))
	} else {
		probe = min(hi, max(1, probe))
	}

	count, failed := 0, hi+1
	lastCount, lastExtent := 0, 0
	for count+1 < failed {
		keys := e.prepareKeys(keyAt, 0, probe)
		payload, extent, err := e.EncodeLeaf(keys, cols, 0, probe)
		if errors.Is(err, ErrCommonPrimaryLeafFull) {
			lastCount = 0
			failed = probe
			next := int(uint64(probe) * uint64(targetFill) / uint64(limit+limit/8))
			if next <= count || next >= failed {
				next = count + (failed-count)/2
			}
			if next <= count || next >= failed {
				break
			}
			probe = next
			continue
		}
		if err != nil {
			return 0, nil, 0, err
		}
		need := PageHeaderSize + len(payload) + PageTrailerSize
		lastCount, lastExtent = probe, extent
		if need <= limit {
			count = probe
			if need >= accept || count == hi {
				target := int(uint64(probe) * uint64(targetFill) / uint64(max(need, 1)))
				if e.estRows == 0 {
					e.estRows = target
				} else {
					e.estRows = (e.estRows*3 + target) / 4
				}
				break
			}
		} else {
			failed = probe
		}
		var next int
		if need <= limit {
			next = int(uint64(probe) * uint64(targetFill) / uint64(max(need, 1)))
		} else {
			next = int(uint64(probe) * uint64(targetFill) / uint64(limit+limit/8))
		}
		if next <= count || next >= failed {
			next = count + (failed-count)/2
		}
		next = min(next, hi)
		if next <= count || next >= failed {
			break
		}
		probe = next
	}
	if count == 0 {
		return 0, nil, 0, fmt.Errorf("%w: typed ingest record exceeds extent", ErrInvalidWrite)
	}
	if lastCount != count {
		keys := e.prepareKeys(keyAt, 0, count)
		_, extent, err := e.EncodeLeaf(keys, cols, 0, count)
		if err != nil {
			return 0, nil, 0, err
		}
		lastExtent = extent
	}
	e.leavesEncoded++
	return count, e.payload, lastExtent, nil
}

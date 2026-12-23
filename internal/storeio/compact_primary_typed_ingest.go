package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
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
	typedNullBytes  = []byte("null")
	typedTrueBytes  = []byte("true")
	typedFalseBytes = []byte("false")
)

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
// v to dst without heap allocations.
func AppendOrderedInt64Key(dst []byte, v int64) []byte {
	var num [24]byte
	nb := strconv.AppendInt(num[:0], v, 10)
	out, _ := orderedkey.AppendNumber(dst, nb, orderedkey.Ascending)
	return out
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

	payload     []byte
	keys        [][]byte
	keyArena    []byte
	colVals     [][]byte
	colArena    []byte
	intBuf      []int64
	frozenFSST  [][]byte
	frozenReady []bool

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
	if len(e.frozenFSST) < e.holes {
		e.frozenFSST = make([][]byte, e.holes)
		e.frozenReady = make([]bool, e.holes)
	} else {
		for i := range e.holes {
			e.frozenFSST[i] = e.frozenFSST[i][:0]
			e.frozenReady[i] = false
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
		} else {
			vals, fErr := e.formatColumnWindow(col, rowStart, rowCount)
			if fErr != nil {
				e.payload = payload[:0]
				return nil, 0, fErr
			}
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
	first := values[0]
	constant := true
	for _, v := range values[1:] {
		if v != first {
			constant = false
			break
		}
	}
	if constant {
		e.colArena = strconv.AppendInt(e.colArena[:0], first, 10)
		e.colVals = slices.Grow(e.colVals[:0], 1)[:1]
		e.colVals[0] = e.colArena
		return compactStreamEncoding{kind: compactStreamDictionary, count: len(values), dict: e.colVals[:1:1]}
	}
	best := e.stream.encodeFOR(0, values)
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
	// Pass 1: append tokens into contiguous arena, recording end offsets in
	// e.intBuf so slice growth never invalidates earlier byte slices.
	e.intBuf = slices.Grow(e.intBuf[:0], rowCount*2)[:rowCount*2]
	spans := e.intBuf
	switch col.Kind {
	case TypedIngestInt64:
		ints := col.Ints
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				spans[i*2] = -1
				continue
			}
			s := len(arena)
			arena = strconv.AppendInt(arena, ints[r], 10)
			spans[i*2] = int64(s)
			spans[i*2+1] = int64(len(arena))
		}
	case TypedIngestFloat64:
		floats := col.Floats
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				spans[i*2] = -1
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
			encoded, ok := vibejsonsimd.AppendFloat64(arena, v)
			if !ok {
				encoded = strconv.AppendFloat(arena, v, 'g', -1, 64)
			}
			arena = encoded
			spans[i*2] = int64(s)
			spans[i*2+1] = int64(len(arena))
		}
	case TypedIngestBytes:
		data := col.Data
		offs := col.Offsets
		for i := range rowCount {
			r := rowStart + i
			if hasNulls && col.IsNull(r) {
				spans[i*2] = -1
				continue
			}
			s := len(arena)
			arena = vibejson.AppendStringHTML(arena, byteview.String(data[offs[r]:offs[r+1]]))
			spans[i*2] = int64(s)
			spans[i*2+1] = int64(len(arena))
		}
	default:
		return nil, fmt.Errorf("%w: unknown typed ingest column kind", ErrInvalidWrite)
	}
	e.colArena = arena
	for i := range rowCount {
		s := spans[i*2]
		if s < 0 {
			vals[i] = typedNullBytes
			continue
		}
		vals[i] = arena[s:spans[i*2+1]]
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
	const accept = limit - limit/16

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
			next := int(uint64(probe) * uint64(limit-limit/32) / uint64(limit+limit/8))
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
				target := int(uint64(probe) * uint64(limit-limit/32) / uint64(max(need, 1)))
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
			next = int(uint64(probe) * uint64(limit-limit/32) / uint64(max(need, 1)))
		} else {
			next = int(uint64(probe) * uint64(limit-limit/32) / uint64(limit+limit/8))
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

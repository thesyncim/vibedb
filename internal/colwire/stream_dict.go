package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// streamDictMagic identifies a cross-frame delta dictionary frame ("CSD1").
	streamDictMagic       = "CSD1"
	streamDictVersion     = 1
	streamDictHeaderBytes = 24 // magic(4)+ver(2)+bitWidth(1)+flags(1)+prevGen(8)+deltaCount(4)+rowCount(4)
	streamDictCRCBytes    = 4

	// DefaultStreamDictMaxEntries bounds dictionary growth when callers pass 0.
	DefaultStreamDictMaxEntries = 65536
	// MaxStreamDictEntries hard-caps entries to keep allocations bounded.
	MaxStreamDictEntries = 1 << 20
	// maxStreamDictEntryBytes caps one entry length on decode.
	maxStreamDictEntryBytes = 1 << 20

	// structuralWireMagic identifies a CRC32C-framed structural wire column ("CSW1").
	structuralWireMagic       = "CSW1"
	structuralWireVersion     = 1
	structuralWireHeaderBytes = 12 // magic(4)+ver(2)+kind(1)+flags(1)+rows(4)

	// CSW1 sub-kind IDs for ALP1 float64 and exact JSON decimal columns.
	// Kept disjoint from storeio.StructuralKind (0..4).
	CSWKindALPFloat64 uint8 = 16
	CSWKindALPDecimal uint8 = 17
)

var (
	// ErrStreamDictCorrupt indicates a malformed, truncated, or CRC-invalid frame.
	ErrStreamDictCorrupt = errors.New("colwire: corrupt stream dictionary frame")
	// ErrStreamDictGeneration indicates a frame arrived out of sequence for this decoder.
	ErrStreamDictGeneration = errors.New("colwire: stream dictionary generation mismatch")
	// ErrStreamDictFull indicates the dictionary reached its configured maxEntries cap.
	ErrStreamDictFull = errors.New("colwire: stream dictionary full")
	// ErrStreamDictID indicates a decoded ID is out of range for the dictionary.
	ErrStreamDictID = errors.New("colwire: stream dictionary id out of range")
)

// StreamDictScratch holds caller-owned reusable buffers so repeated frame
// encoding and decoding allocate zero heap bytes once warm.
type StreamDictScratch struct {
	ids       []uint32
	structSc  storeio.StructuralScratch
	structCol storeio.StructuralColumn
	structBuf []byte
	alpSc     storeio.ALPScratch
	alpView   storeio.ALPView
	alpSpans  []storeio.ColumnSpan
}

// StreamDictEncoder maintains an append-only, content-deduplicated dictionary
// across the frames of a colwire stream. Frame 1 emits the unique values seen
// in frame 1; frames 2..N emit only incremental deltas (zero repeated dictionary
// bytes) plus tightly bitpacked IDs.
type StreamDictEncoder struct {
	maxEntries int
	generation uint64
	data       []byte
	ends       []uint32
	slots      []int32 // open-addressed FNV-1a table: 0 = empty, id+1 = occupied
}

// NewStreamDictEncoder constructs an encoder capped at maxEntries
// (DefaultStreamDictMaxEntries when <= 0, clamped to MaxStreamDictEntries).
func NewStreamDictEncoder(maxEntries int) *StreamDictEncoder {
	if maxEntries <= 0 {
		maxEntries = DefaultStreamDictMaxEntries
	}
	if maxEntries > MaxStreamDictEntries {
		maxEntries = MaxStreamDictEntries
	}
	return &StreamDictEncoder{maxEntries: maxEntries}
}

// Reset clears dictionary state for a new stream while retaining backing slices.
func (e *StreamDictEncoder) Reset(maxEntries int) {
	if maxEntries <= 0 {
		maxEntries = DefaultStreamDictMaxEntries
	}
	if maxEntries > MaxStreamDictEntries {
		maxEntries = MaxStreamDictEntries
	}
	e.maxEntries = maxEntries
	e.generation = 0
	if len(e.ends) > 0 {
		clear(e.slots)
	}
	e.data = e.data[:0]
	e.ends = e.ends[:0]
}

// Generation returns the number of frames successfully emitted so far.
func (e *StreamDictEncoder) Generation() uint64 { return e.generation }

// EntryCount returns the number of unique entries accumulated across frames.
func (e *StreamDictEncoder) EntryCount() int { return len(e.ends) }

// Entry returns the bytes of dictionary entry id in O(1) with zero allocations.
func (e *StreamDictEncoder) Entry(id uint32) ([]byte, bool) {
	if e == nil || int(id) >= len(e.ends) {
		return nil, false
	}
	start := uint32(0)
	if id > 0 {
		start = e.ends[id-1]
	}
	end := e.ends[id]
	return e.data[start:end:end], true
}

// EncodeFrameInto encodes rows as one append-only delta CSD1 frame appended to
// dst, returning the updated dst and the number of new dictionary entries
// emitted in this frame. Zero heap allocations occur once sc and dst are warm.
func (e *StreamDictEncoder) EncodeFrameInto(dst []byte, rows [][]byte, sc *StreamDictScratch) ([]byte, uint32, error) {
	if e == nil {
		return dst, 0, ErrStreamDictCorrupt
	}
	if e.maxEntries == 0 {
		e.maxEntries = DefaultStreamDictMaxEntries
	}
	if sc == nil {
		sc = &StreamDictScratch{}
	}
	if cap(sc.ids) < len(rows) {
		sc.ids = make([]uint32, len(rows))
	}
	ids := sc.ids[:len(rows)]

	baseCount := len(e.ends)
	baseDataLen := len(e.data)
	maxID := uint32(0)

	for i, r := range rows {
		if len(r) > maxStreamDictEntryBytes {
			e.rollback(baseCount, baseDataLen)
			return dst, 0, ErrStreamDictCorrupt
		}
		id, ok := e.intern(r)
		if !ok {
			e.rollback(baseCount, baseDataLen)
			return dst, 0, ErrStreamDictFull
		}
		ids[i] = id
		if id > maxID {
			maxID = id
		}
	}

	dst = appendCSD1Frame(dst, e.generation, baseCount, e.data, e.ends, ids, maxID)
	e.generation++
	return dst, uint32(len(e.ends) - baseCount), nil
}

func appendCSD1Frame(dst []byte, gen uint64, baseCount int, data []byte, ends []uint32, ids []uint32, maxID uint32) []byte {
	deltaCount := uint32(len(ends) - baseCount)
	var bitWidth uint8
	if len(ids) > 0 && maxID > 0 {
		bitWidth = uint8(bits.Len32(maxID))
	}

	start := len(dst)
	var hdr [streamDictHeaderBytes]byte
	copy(hdr[:4], streamDictMagic)
	binary.LittleEndian.PutUint16(hdr[4:6], streamDictVersion)
	hdr[6] = bitWidth
	hdr[7] = 0
	binary.LittleEndian.PutUint64(hdr[8:16], gen)
	binary.LittleEndian.PutUint32(hdr[16:20], deltaCount)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(ids)))
	dst = append(dst, hdr[:]...)

	// Append only new entries added in this frame (0 bytes on steady-state frames).
	var varBuf [binary.MaxVarintLen64]byte
	for i := baseCount; i < len(ends); i++ {
		s := uint32(0)
		if i > 0 {
			s = ends[i-1]
		}
		entry := data[s:ends[i]]
		n := binary.PutUvarint(varBuf[:], uint64(len(entry)))
		dst = append(dst, varBuf[:n]...)
		dst = append(dst, entry...)
	}

	dst = appendBitPackedU32(dst, ids, bitWidth)
	crc := storeio.PageChecksum(dst[start:])
	var crcBuf [streamDictCRCBytes]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)
	return append(dst, crcBuf[:]...)
}

func (e *StreamDictEncoder) rollback(baseCount, baseDataLen int) {
	if len(e.ends) == baseCount {
		return
	}
	e.ends = e.ends[:baseCount]
	e.data = e.data[:baseDataLen]
	clear(e.slots)
	for i := range e.ends {
		s := uint32(0)
		if i > 0 {
			s = e.ends[i-1]
		}
		e.insertSlot(e.data[s:e.ends[i]], uint32(i))
	}
}

func (e *StreamDictEncoder) intern(raw []byte) (uint32, bool) {
	h := streamDictHash64(raw)
	if len(e.ends) > 0 && len(e.slots) > 0 {
		mask := uint64(len(e.slots) - 1)
		slot := h & mask
		for {
			v := e.slots[slot]
			if v == 0 {
				break
			}
			id := uint32(v - 1)
			s := uint32(0)
			if id > 0 {
				s = e.ends[id-1]
			}
			if equalBytesFast(e.data[s:e.ends[id]], raw) {
				return id, true
			}
			slot = (slot + 1) & mask
		}
		if len(e.ends) < e.maxEntries && (len(e.ends)+1)*2 <= len(e.slots) {
			id := uint32(len(e.ends))
			e.data = append(e.data, raw...)
			e.ends = append(e.ends, uint32(len(e.data)))
			e.slots[slot] = int32(id) + 1
			return id, true
		}
	}
	if len(e.ends) >= e.maxEntries {
		return 0, false
	}
	id := uint32(len(e.ends))
	e.data = append(e.data, raw...)
	e.ends = append(e.ends, uint32(len(e.data)))
	if len(e.slots) == 0 || len(e.ends)*2 > len(e.slots) {
		e.rehash(len(e.ends))
	} else {
		e.insertSlotHash(h, id)
	}
	return id, true
}

func (e *StreamDictEncoder) rehash(need int) {
	size := streamDictNextPow2(max(need*2, 16))
	if cap(e.slots) < size {
		e.slots = make([]int32, size)
	} else {
		e.slots = e.slots[:size]
		clear(e.slots)
	}
	for i := range e.ends {
		s := uint32(0)
		if i > 0 {
			s = e.ends[i-1]
		}
		e.insertSlot(e.data[s:e.ends[i]], uint32(i))
	}
}

func (e *StreamDictEncoder) insertSlot(raw []byte, id uint32) {
	e.insertSlotHash(streamDictHash64(raw), id)
}

func (e *StreamDictEncoder) insertSlotHash(h uint64, id uint32) {
	mask := uint64(len(e.slots) - 1)
	slot := h & mask
	for {
		if e.slots[slot] == 0 {
			e.slots[slot] = int32(id) + 1
			return
		}
		slot = (slot + 1) & mask
	}
}

// StreamDictDecoder mirrors a StreamDictEncoder across frames 1..N. Any
// corrupt, truncated, out-of-order, or out-of-range frame fails closed without
// mutating decoder state.
type StreamDictDecoder struct {
	maxEntries int
	generation uint64
	data       []byte
	ends       []uint32
}

// NewStreamDictDecoder constructs a decoder capped at maxEntries
// (DefaultStreamDictMaxEntries when <= 0, clamped to MaxStreamDictEntries).
func NewStreamDictDecoder(maxEntries int) *StreamDictDecoder {
	if maxEntries <= 0 {
		maxEntries = DefaultStreamDictMaxEntries
	}
	if maxEntries > MaxStreamDictEntries {
		maxEntries = MaxStreamDictEntries
	}
	return &StreamDictDecoder{maxEntries: maxEntries}
}

// Reset clears decoder state for a new stream while retaining backing slices.
func (d *StreamDictDecoder) Reset(maxEntries int) {
	if maxEntries <= 0 {
		maxEntries = DefaultStreamDictMaxEntries
	}
	if maxEntries > MaxStreamDictEntries {
		maxEntries = MaxStreamDictEntries
	}
	d.maxEntries = maxEntries
	d.generation = 0
	d.data = d.data[:0]
	d.ends = d.ends[:0]
}

// Generation returns the number of frames successfully decoded so far.
func (d *StreamDictDecoder) Generation() uint64 { return d.generation }

// EntryCount returns the number of dictionary entries accumulated so far.
func (d *StreamDictDecoder) EntryCount() int { return len(d.ends) }

// Entry returns the bytes of dictionary entry id in O(1) with zero allocations.
func (d *StreamDictDecoder) Entry(id uint32) ([]byte, bool) {
	if d == nil || int(id) >= len(d.ends) {
		return nil, false
	}
	start := uint32(0)
	if id > 0 {
		start = d.ends[id-1]
	}
	end := d.ends[id]
	return d.data[start:end:end], true
}

// DecodeFrameIDsInto validates frame, applies its delta entries atomically, and
// unpacks its row IDs into dstIDs (zero allocations once warm).
func (d *StreamDictDecoder) DecodeFrameIDsInto(dstIDs []uint32, frame []byte) ([]uint32, error) {
	if d == nil {
		return dstIDs, ErrStreamDictCorrupt
	}
	if d.maxEntries == 0 {
		d.maxEntries = DefaultStreamDictMaxEntries
	}
	if len(frame) < streamDictHeaderBytes+streamDictCRCBytes {
		return dstIDs, ErrStreamDictCorrupt
	}
	payloadLen := len(frame) - streamDictCRCBytes
	wantCRC := binary.LittleEndian.Uint32(frame[payloadLen:])
	if storeio.PageChecksum(frame[:payloadLen]) != wantCRC {
		return dstIDs, ErrStreamDictCorrupt
	}
	if string(frame[:4]) != streamDictMagic {
		return dstIDs, ErrStreamDictCorrupt
	}
	if binary.LittleEndian.Uint16(frame[4:6]) != streamDictVersion {
		return dstIDs, ErrStreamDictCorrupt
	}
	bitWidth := frame[6]
	if bitWidth > 32 || frame[7] != 0 {
		return dstIDs, ErrStreamDictCorrupt
	}
	prevGen := binary.LittleEndian.Uint64(frame[8:16])
	if prevGen != d.generation {
		return dstIDs, ErrStreamDictGeneration
	}
	deltaCount := uint64(binary.LittleEndian.Uint32(frame[16:20]))
	rowCount := uint64(binary.LittleEndian.Uint32(frame[20:24]))
	if deltaCount > uint64(d.maxEntries) || uint64(len(d.ends))+deltaCount > uint64(d.maxEntries) {
		return dstIDs, ErrStreamDictFull
	}
	if rowCount > 1<<24 {
		return dstIDs, ErrStreamDictCorrupt
	}

	body := frame[streamDictHeaderBytes:payloadLen]
	origCount := len(d.ends)
	origDataLen := len(d.data)
	pos := 0
	for range deltaCount {
		entryLen, n := binary.Uvarint(body[pos:])
		if n <= 0 || entryLen > maxStreamDictEntryBytes {
			d.ends = d.ends[:origCount]
			d.data = d.data[:origDataLen]
			return dstIDs, ErrStreamDictCorrupt
		}
		pos += n
		if uint64(len(body)-pos) < entryLen || uint64(len(d.data))+entryLen > math.MaxUint32 {
			d.ends = d.ends[:origCount]
			d.data = d.data[:origDataLen]
			return dstIDs, ErrStreamDictCorrupt
		}
		d.data = append(d.data, body[pos:pos+int(entryLen)]...)
		d.ends = append(d.ends, uint32(len(d.data)))
		pos += int(entryLen)
	}

	needBytes := bitPackedByteLen(int(rowCount), bitWidth)
	if len(body)-pos != needBytes {
		d.ends = d.ends[:origCount]
		d.data = d.data[:origDataLen]
		return dstIDs, ErrStreamDictCorrupt
	}
	if cap(dstIDs) < int(rowCount) {
		dstIDs = make([]uint32, rowCount)
	} else {
		dstIDs = dstIDs[:rowCount]
	}
	packed := body[pos:]
	entryCount := uint32(len(d.ends))
	if err := unpackBitPackedU32(dstIDs, packed, bitWidth, entryCount); err != nil {
		d.ends = d.ends[:origCount]
		d.data = d.data[:origDataLen]
		return dstIDs, err
	}
	d.generation++
	return dstIDs, nil
}

// DecodeFrameRowsInto decodes frame and materializes row slices borrowing
// directly from d's append-only dictionary buffer (zero allocations warm).
func (d *StreamDictDecoder) DecodeFrameRowsInto(dstIDs []uint32, dstRows [][]byte, frame []byte) ([]uint32, [][]byte, error) {
	var err error
	dstIDs, err = d.DecodeFrameIDsInto(dstIDs, frame)
	if err != nil {
		return dstIDs, dstRows, err
	}
	if cap(dstRows) < len(dstIDs) {
		dstRows = make([][]byte, len(dstIDs))
	} else {
		dstRows = dstRows[:len(dstIDs)]
	}
	for i, id := range dstIDs {
		start := uint32(0)
		if id > 0 {
			start = d.ends[id-1]
		}
		end := d.ends[id]
		dstRows[i] = d.data[start:end:end]
	}
	return dstIDs, dstRows, nil
}

// --- Structural Wire Column Framing ("CSW1", reuses storeio structural codecs) ---

// EncodeStructuralWireInto wraps storeio.EncodeStructuralStringsInto with a
// CRC32C-checked CSW1 wire header so multi-frame streams carry typed binary
// timestamps, UUIDs, IPs, or FSST strings instead of spelled UTF-8.
func EncodeStructuralWireInto(dst []byte, rows [][]byte, sc *StreamDictScratch) ([]byte, storeio.StructuralKind) {
	if sc == nil {
		sc = &StreamDictScratch{}
	}
	sc.structBuf, _ = storeio.EncodeStructuralStringsInto(sc.structBuf[:0], rows, &sc.structSc)
	var kind storeio.StructuralKind
	if len(sc.structBuf) >= 4 {
		kind = storeio.StructuralKind(sc.structBuf[3])
	}
	return appendCSW1Frame(dst, uint8(kind), len(rows), sc.structBuf), kind
}

// DecodeStructuralWireInto validates CRC32C and framing, then decodes the
// structural column payload into dstBytes/dstRows via storeio.
func DecodeStructuralWireInto(dstBytes []byte, dstRows [][]byte, frame []byte, sc *StreamDictScratch) ([]byte, [][]byte, storeio.StructuralKind, error) {
	rawKind, hdrRows, body, err := parseCSW1Header(frame)
	if err != nil || rawKind >= CSWKindALPFloat64 {
		return dstBytes, dstRows, storeio.StructuralRaw, ErrStreamDictCorrupt
	}
	hdrKind := storeio.StructuralKind(rawKind)
	var localCol storeio.StructuralColumn
	col := &localCol
	var stSc *storeio.StructuralScratch
	if sc != nil {
		col = &sc.structCol
		stSc = &sc.structSc
	}
	if err := storeio.DecodeStructuralColumnInto(col, body); err != nil {
		return dstBytes, dstRows, storeio.StructuralRaw, ErrStreamDictCorrupt
	}
	if col.Kind() != hdrKind || col.Len() != hdrRows {
		return dstBytes, dstRows, storeio.StructuralRaw, ErrStreamDictCorrupt
	}
	dstBytes, dstRows, err = col.DecodeAllInto(dstBytes[:0], dstRows[:0], stSc)
	if err != nil {
		return dstBytes, dstRows, storeio.StructuralRaw, ErrStreamDictCorrupt
	}
	return dstBytes, dstRows, col.Kind(), nil
}

// --- ALP1 Wire Column Framing inside CSW1 (zero-alloc float64 & exact decimal) ---

// EncodeALPFloat64WireInto encodes vals using storeio ALP1 (float64) inside a
// CRC32C-checked CSW1 frame (kind = CSWKindALPFloat64). Zero heap allocations
// occur once dst and sc are warm.
func EncodeALPFloat64WireInto(dst []byte, vals []float64, sc *StreamDictScratch) ([]byte, storeio.ALPMode) {
	if sc == nil {
		sc = &StreamDictScratch{}
	}
	sc.structBuf, _ = storeio.EncodeALPFloat64Into(sc.structBuf[:0], vals, false, &sc.alpSc)
	var mode storeio.ALPMode
	if len(sc.structBuf) >= 6 {
		mode = storeio.ALPMode(sc.structBuf[5])
	}
	return appendCSW1Frame(dst, CSWKindALPFloat64, len(vals), sc.structBuf), mode
}

// EncodeALPDecimalWireInto encodes exact JSON decimal string spellings using
// storeio ALP1 (decimal) inside a CRC32C-checked CSW1 frame
// (kind = CSWKindALPDecimal). Zero heap allocations occur once dst and sc are warm.
func EncodeALPDecimalWireInto(dst []byte, rows [][]byte, sc *StreamDictScratch) ([]byte, storeio.ALPMode) {
	if sc == nil {
		sc = &StreamDictScratch{}
	}
	sc.structBuf, _ = storeio.EncodeALPDecimalStringsInto(sc.structBuf[:0], rows, false, &sc.alpSc)
	var mode storeio.ALPMode
	if len(sc.structBuf) >= 6 {
		mode = storeio.ALPMode(sc.structBuf[5])
	}
	return appendCSW1Frame(dst, CSWKindALPDecimal, len(rows), sc.structBuf), mode
}

func appendCSW1Frame(dst []byte, kind uint8, rows int, payload []byte) []byte {
	total := structuralWireHeaderBytes + len(payload) + streamDictCRCBytes
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	copy(dst[start:start+4], structuralWireMagic)
	binary.LittleEndian.PutUint16(dst[start+4:start+6], structuralWireVersion)
	dst[start+6] = kind
	dst[start+7] = 0
	binary.LittleEndian.PutUint32(dst[start+8:start+12], uint32(rows))
	bodyEnd := start + structuralWireHeaderBytes + len(payload)
	copy(dst[start+structuralWireHeaderBytes:bodyEnd], payload)
	crc := storeio.PageChecksum(dst[start:bodyEnd])
	binary.LittleEndian.PutUint32(dst[bodyEnd:], crc)
	return dst
}

func parseCSW1Header(frame []byte) (kind uint8, rows int, body []byte, err error) {
	if len(frame) < structuralWireHeaderBytes+streamDictCRCBytes {
		return 0, 0, nil, ErrStreamDictCorrupt
	}
	payloadLen := len(frame) - streamDictCRCBytes
	wantCRC := binary.LittleEndian.Uint32(frame[payloadLen:])
	if storeio.PageChecksum(frame[:payloadLen]) != wantCRC {
		return 0, 0, nil, ErrStreamDictCorrupt
	}
	if string(frame[:4]) != structuralWireMagic ||
		binary.LittleEndian.Uint16(frame[4:6]) != structuralWireVersion ||
		frame[7] != 0 {
		return 0, 0, nil, ErrStreamDictCorrupt
	}
	return frame[6], int(binary.LittleEndian.Uint32(frame[8:12])), frame[structuralWireHeaderBytes:payloadLen], nil
}

// OpenALPWire validates CRC32C, CSW1 framing, and the inner ALP1 block,
// populating dst for zero-alloc decoding or direct compressed range pushdown
// (CountALPFloat64Range / FilterALPFloat64RangeInto / FilterALPDecimalRangeInto).
func OpenALPWire(frame []byte, dst *storeio.ALPView) (uint8, error) {
	if dst == nil {
		return 0, ErrStreamDictCorrupt
	}
	kind, hdrRows, body, err := parseCSW1Header(frame)
	if err != nil || (kind != CSWKindALPFloat64 && kind != CSWKindALPDecimal) {
		return 0, ErrStreamDictCorrupt
	}
	rest, err := storeio.OpenALP(body, dst)
	if err != nil || len(rest) != 0 || dst.Rows() != hdrRows {
		return 0, ErrStreamDictCorrupt
	}
	if kind == CSWKindALPFloat64 && dst.Mode() >= storeio.ALPModeDecimalRaw {
		return 0, ErrStreamDictCorrupt
	}
	if kind == CSWKindALPDecimal && dst.Mode() < storeio.ALPModeDecimalRaw {
		return 0, ErrStreamDictCorrupt
	}
	return kind, nil
}

// DecodeALPFloat64WireInto validates a CSW1+ALP1 float64 wire frame and
// decodes all values bit-for-bit into dst (0 allocs warm).
func DecodeALPFloat64WireInto(dst []float64, frame []byte, sc *StreamDictScratch) ([]float64, storeio.ALPMode, error) {
	var localView storeio.ALPView
	var localSc storeio.ALPScratch
	v := &localView
	asc := &localSc
	if sc != nil {
		v = &sc.alpView
		asc = &sc.alpSc
	}
	kind, err := OpenALPWire(frame, v)
	if err != nil || kind != CSWKindALPFloat64 {
		return dst[:0], 0, ErrStreamDictCorrupt
	}
	out, err := v.DecodeALPFloat64Into(dst[:0], asc)
	if err != nil {
		return dst[:0], 0, ErrStreamDictCorrupt
	}
	return out, v.Mode(), nil
}

// DecodeALPDecimalWireInto validates a CSW1+ALP1 exact decimal wire frame and
// decodes byte-for-byte JSON decimal spellings into dstBytes/dstRows (0 allocs warm).
func DecodeALPDecimalWireInto(dstBytes []byte, dstRows [][]byte, frame []byte, sc *StreamDictScratch) ([]byte, [][]byte, storeio.ALPMode, error) {
	var localView storeio.ALPView
	var localSc storeio.ALPScratch
	var localSpans []storeio.ColumnSpan
	v := &localView
	asc := &localSc
	spans := localSpans
	if sc != nil {
		v = &sc.alpView
		asc = &sc.alpSc
		spans = sc.alpSpans[:0]
	}
	kind, err := OpenALPWire(frame, v)
	if err != nil || kind != CSWKindALPDecimal {
		return dstBytes[:0], dstRows[:0], 0, ErrStreamDictCorrupt
	}
	dstBytes, spans, err = v.DecodeAllALPDecimalStringsInto(dstBytes[:0], spans, asc)
	if sc != nil {
		sc.alpSpans = spans
	}
	if err != nil {
		return dstBytes[:0], dstRows[:0], 0, ErrStreamDictCorrupt
	}
	if cap(dstRows) < len(spans) {
		dstRows = make([][]byte, len(spans))
	} else {
		dstRows = dstRows[:len(spans)]
	}
	for i, sp := range spans {
		dstRows[i] = dstBytes[sp.Start:sp.End:sp.End]
	}
	return dstBytes, dstRows, v.Mode(), nil
}

// --- Tight bit packing (LSB-first uint64 accumulator, zero allocs) ---

func bitPackedByteLen(rows int, width uint8) int {
	if rows == 0 || width == 0 {
		return 0
	}
	totalBits := uint64(rows) * uint64(width)
	return int((totalBits + 7) / 8)
}

func appendBitPackedU32(dst []byte, ids []uint32, width uint8) []byte {
	if len(ids) == 0 || width == 0 {
		return dst
	}
	need := bitPackedByteLen(len(ids), width)
	start := len(dst)
	dst = slices.Grow(dst, need)[:start+need]
	out := dst[start : start+need]
	switch width {
	case 8:
		for i, id := range ids {
			out[i] = byte(id)
		}
		return dst
	case 16:
		for i, id := range ids {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(id))
		}
		return dst
	case 32:
		for i, id := range ids {
			binary.LittleEndian.PutUint32(out[i*4:], id)
		}
		return dst
	}
	var acc uint64
	var accBits uint
	w := uint(width)
	pos := 0
	for _, id := range ids {
		acc |= uint64(id) << accBits
		accBits += w
		if accBits >= 32 && pos+4 <= need {
			binary.LittleEndian.PutUint32(out[pos:], uint32(acc))
			pos += 4
			acc >>= 32
			accBits -= 32
		}
	}
	for accBits > 0 && pos < need {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		if accBits <= 8 {
			break
		}
		accBits -= 8
	}
	return dst
}

func unpackBitPackedU32(dst []uint32, src []byte, width uint8, maxExclusive uint32) error {
	if len(dst) == 0 {
		return nil
	}
	if width == 0 {
		if maxExclusive == 0 {
			return ErrStreamDictID
		}
		clear(dst)
		return nil
	}
	switch width {
	case 8:
		for i, b := range src {
			id := uint32(b)
			if id >= maxExclusive {
				return ErrStreamDictID
			}
			dst[i] = id
		}
		return nil
	case 16:
		_ = src[len(dst)*2-1]
		for i := range dst {
			id := uint32(binary.LittleEndian.Uint16(src[i*2:]))
			if id >= maxExclusive {
				return ErrStreamDictID
			}
			dst[i] = id
		}
		return nil
	case 32:
		_ = src[len(dst)*4-1]
		for i := range dst {
			id := binary.LittleEndian.Uint32(src[i*4:])
			if id >= maxExclusive {
				return ErrStreamDictID
			}
			dst[i] = id
		}
		return nil
	}
	w := uint(width)
	mask := uint32((uint64(1) << w) - 1)
	var bitPos uint64
	srcLen := len(src)
	i := 0
	var badID uint32
	for i < len(dst) {
		bytePos := int(bitPos >> 3)
		if bytePos+8 > srcLen {
			break
		}
		id := uint32(binary.LittleEndian.Uint64(src[bytePos:])>>uint(bitPos&7)) & mask
		if id >= maxExclusive {
			badID = 1
			break
		}
		dst[i] = id
		bitPos += uint64(w)
		i++
	}
	if badID != 0 {
		return ErrStreamDictID
	}
	for ; i < len(dst); i++ {
		bytePos := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		for k := 0; k < 8 && bytePos+k < srcLen; k++ {
			v |= uint64(src[bytePos+k]) << (uint(k) * 8)
		}
		id := uint32(v>>shift) & mask
		if id >= maxExclusive {
			return ErrStreamDictID
		}
		dst[i] = id
		bitPos += uint64(w)
	}
	// Reject nonzero padding bits in the final byte (fail-closed canonical encoding).
	if rem := uint(bitPos & 7); rem != 0 && srcLen > 0 {
		if src[srcLen-1]>>rem != 0 {
			return ErrStreamDictCorrupt
		}
	}
	return nil
}

func equalBytesFast(a, b []byte) bool {
	n := len(b)
	if len(a) != n {
		return false
	}
	switch {
	case n >= 8 && n <= 16:
		return binary.LittleEndian.Uint64(a) == binary.LittleEndian.Uint64(b) &&
			binary.LittleEndian.Uint64(a[n-8:]) == binary.LittleEndian.Uint64(b[n-8:])
	case n > 16 && n <= 32:
		return binary.LittleEndian.Uint64(a) == binary.LittleEndian.Uint64(b) &&
			binary.LittleEndian.Uint64(a[8:]) == binary.LittleEndian.Uint64(b[8:]) &&
			binary.LittleEndian.Uint64(a[n-16:]) == binary.LittleEndian.Uint64(b[n-16:]) &&
			binary.LittleEndian.Uint64(a[n-8:]) == binary.LittleEndian.Uint64(b[n-8:])
	case n >= 4 && n < 8:
		return binary.LittleEndian.Uint32(a) == binary.LittleEndian.Uint32(b) &&
			binary.LittleEndian.Uint32(a[n-4:]) == binary.LittleEndian.Uint32(b[n-4:])
	case n == 0:
		return true
	case n < 4:
		return a[0] == b[0] && a[n/2] == b[n/2] && a[n-1] == b[n-1]
	default:
		return bytes.Equal(a, b)
	}
}

func streamDictHash64(data []byte) uint64 {
	return hashBytes(data, 0x517cc1b727220a95)
}

func streamDictNextPow2(n int) int {
	if n < 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

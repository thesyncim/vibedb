package colwire

import (
	"encoding/binary"
	"errors"

	"github.com/pierrec/lz4/v4"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// streamBatchMagic identifies a multi-column streaming wire frame ("CSB2").
	streamBatchMagic       = "CSB2"
	streamBatchVersion     = 1
	streamBatchHeaderBytes = 16 // magic(4)+ver(2)+colCount(2)+rowCount(4)+frameSeq(4)
	streamBatchDirEntryLen = 5  // encoding(1)+byteLen(4)
	streamBatchMaxCols     = 4096
	streamBatchMaxRows     = 1 << 24
)

var (
	// ErrStreamBatchCorrupt indicates a malformed, truncated, or CRC-invalid CSB2 frame.
	ErrStreamBatchCorrupt = errors.New("colwire: corrupt CSB2 stream batch frame")
	// ErrStreamBatchSequence indicates a CSB2 frame arrived out of order.
	ErrStreamBatchSequence = errors.New("colwire: CSB2 frame sequence mismatch")
	// ErrStreamBatchSchema indicates a column count or type mismatch.
	ErrStreamBatchSchema = errors.New("colwire: CSB2 schema mismatch")
)

// StreamColType declares the logical encoding role of a column in a CSB2 stream.
type StreamColType uint8

const (
	// StreamColInt64 encodes int64 values via FOR-delta zigzag bitpacking.
	StreamColInt64 StreamColType = iota
	// StreamColFloat64 encodes float64 values via CSW1+ALP1 (lossless IEEE-754).
	StreamColFloat64
	// StreamColDecimal encodes exact JSON decimal spellings via CSW1+ALP1.
	StreamColDecimal
	// StreamColDict encodes string values via cross-frame delta CSD1 dictionaries.
	StreamColDict
	// StreamColStructural encodes string values via CSW1 structural codecs
	// (timestamp, uuid, ip, fsst, or raw).
	StreamColStructural
)

// StreamColEnc identifies the wire encoding actually stored for a column in a CSB2 frame.
type StreamColEnc uint8

const (
	StreamEncFORDelta StreamColEnc = iota
	StreamEncALPFloat64
	StreamEncALPDecimal
	StreamEncDict
	StreamEncStructural
	// StreamEncTextLZ4 stores raw, front-coded, or CSW1-FSST string blocks
	// compressed with LZ4 inside the outer CSB2 CRC32C envelope.
	StreamEncTextLZ4
)

// StreamColSpec defines one column of a CSB2 multi-column stream.
type StreamColSpec struct {
	Type           StreamColType
	MaxDictEntries int
}

// StreamColData holds caller-owned typed values for one column (zero interface boxing).
type StreamColData struct {
	Ints    []int64
	Floats  []float64
	Strings [][]byte
}

// StreamBatchOutput holds caller-owned reusable destination buffers for decoding
// CSB2 frames with zero heap allocations once warm.
type StreamBatchOutput struct {
	Cols        []StreamColData
	StringBytes [][]byte
	RowCount    int
}

// Prepare sizes dst buffers to match spec and reuse existing backing memory.
func (o *StreamBatchOutput) Prepare(spec []StreamColSpec) {
	if cap(o.Cols) < len(spec) {
		o.Cols = make([]StreamColData, len(spec))
	} else {
		o.Cols = o.Cols[:len(spec)]
	}
	if cap(o.StringBytes) < len(spec) {
		o.StringBytes = make([][]byte, len(spec))
	} else {
		o.StringBytes = o.StringBytes[:len(spec)]
	}
}

type dictSnap struct {
	col     int
	count   int
	dataLen int
	gen     uint64
}

// StreamBatchEncoder encodes multi-column streaming batches into CRC32C-checked
// CSB2 frames using FOR-delta ints, ALP1 floats/decimals, cross-frame CSD1
// dictionaries, and CSW1 structural string codecs.
type csb2FastScratch struct {
	rawBuf   []byte
	i64      []int64
	u64      []uint64
	packed   []byte
	codeToID []uint32
	ids      []uint32
	lz4Comp  *lz4.Compressor
	lz4Src   []byte
	lz4Dst   []byte
	cswTmp   []byte
}

// StreamDictIndexed lets callers supplying already-dictionary-coded columns
// (e.g. storeio.ColumnBlockDict) intern only Unique entries instead of hashing
// every row.
type StreamDictIndexed struct {
	Unique [][]byte
	Codes  []int64
}

type StreamBatchEncoder struct {
	spec       []StreamColSpec
	dicts      []*StreamDictEncoder
	sc         StreamDictScratch
	u64Scratch []uint64
	forScratch []uint64
	dictSnaps  []dictSnap
	fast       csb2FastScratch
	frameSeq   uint32
}

// NewStreamBatchEncoder creates a reusable multi-column CSB2 encoder for spec.
func NewStreamBatchEncoder(spec []StreamColSpec) *StreamBatchEncoder {
	e := &StreamBatchEncoder{
		spec:  append([]StreamColSpec(nil), spec...),
		dicts: make([]*StreamDictEncoder, len(spec)),
	}
	for i, s := range spec {
		if s.Type == StreamColDict {
			e.dicts[i] = NewStreamDictEncoder(s.MaxDictEntries)
		}
	}
	return e
}

// Reset resets frame sequence and all cross-frame dictionaries while retaining
// backing allocations for zero-alloc reuse across streams.
func (e *StreamBatchEncoder) Reset() {
	e.frameSeq = 0
	for i, d := range e.dicts {
		if d != nil {
			d.Reset(e.spec[i].MaxDictEntries)
		}
	}
}

// FrameSeq returns the number of frames successfully emitted so far.
func (e *StreamBatchEncoder) FrameSeq() uint32 { return e.frameSeq }

// EncodeBatchInto encodes cols as the next CSB2 frame appended to dst.
// Zero heap allocations occur once dst, e, and cols backing arrays are warm.
func (e *StreamBatchEncoder) EncodeBatchInto(dst []byte, cols []StreamColData) ([]byte, error) {
	return e.EncodeBatchIndexedInto(dst, cols, nil)
}

// EncodeBatchIndexedInto behaves like EncodeBatchInto while allowing any
// StreamColDict column with non-empty dictIdx[i].Unique to intern only its
// unique dictionary entries instead of hashing every row.
func (e *StreamBatchEncoder) EncodeBatchIndexedInto(dst []byte, cols []StreamColData, dictIdx []StreamDictIndexed) ([]byte, error) {
	if e == nil || len(cols) != len(e.spec) || len(cols) > streamBatchMaxCols {
		return dst, ErrStreamBatchSchema
	}
	rowCount := 0
	for i, s := range e.spec {
		var n int
		switch s.Type {
		case StreamColInt64:
			n = len(cols[i].Ints)
		case StreamColFloat64:
			n = len(cols[i].Floats)
		case StreamColDict:
			if i < len(dictIdx) && len(dictIdx[i].Unique) > 0 {
				n = len(dictIdx[i].Codes)
			} else {
				n = len(cols[i].Strings)
			}
		case StreamColDecimal, StreamColStructural:
			n = len(cols[i].Strings)
		default:
			return dst, ErrStreamBatchSchema
		}
		if i == 0 {
			rowCount = n
		} else if n != rowCount {
			return dst, ErrStreamBatchSchema
		}
	}
	if rowCount > streamBatchMaxRows {
		return dst, ErrStreamBatchCorrupt
	}

	// Reserve header + directory in dst, append column payloads right after,
	// fill directory sizes, and seal with Castagnoli CRC32C.
	start := len(dst)
	dirOff := start + streamBatchHeaderBytes
	bodyOff := dirOff + len(e.spec)*streamBatchDirEntryLen
	if cap(dst) < bodyOff {
		grown := make([]byte, bodyOff)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:bodyOff]
	}

	// Snapshot CSD1 encoders so a later column failure leaves encoder state atomic.
	e.dictSnaps = e.dictSnaps[:0]
	rollback := func() {
		for _, sn := range e.dictSnaps {
			ed := e.dicts[sn.col]
			ed.rollback(sn.count, sn.dataLen)
			ed.generation = sn.gen
		}
		e.dictSnaps = e.dictSnaps[:0]
	}

	for i, s := range e.spec {
		colStart := len(dst)
		var enc StreamColEnc
		switch s.Type {
		case StreamColInt64:
			enc = StreamEncFORDelta
			in := cols[i].Ints
			if cap(e.u64Scratch) < len(in) {
				e.u64Scratch = make([]uint64, len(in))
			} else {
				e.u64Scratch = e.u64Scratch[:len(in)]
			}
			for j, v := range in {
				e.u64Scratch[j] = uint64(v)
			}
			var ok bool
			dst, e.forScratch, _, ok = FORDeltaEncodeU64Into(dst, e.u64Scratch, e.forScratch[:0])
			if !ok {
				rollback()
				return dst[:start], ErrStreamBatchCorrupt
			}
		case StreamColFloat64:
			enc = StreamEncALPFloat64
			dst, _ = EncodeALPFloat64WireInto(dst, cols[i].Floats, &e.sc)
		case StreamColDecimal:
			enc = StreamEncALPDecimal
			var ok bool
			if dst, ok = tryAppendDecimalFORCSW1Fast(dst, cols[i].Strings, &e.fast); !ok {
				dst, _ = EncodeALPDecimalWireInto(dst, cols[i].Strings, &e.sc)
			}
		case StreamColDict:
			enc = StreamEncDict
			ed := e.dicts[i]
			e.dictSnaps = append(e.dictSnaps, dictSnap{
				col:     i,
				count:   len(ed.ends),
				dataLen: len(ed.data),
				gen:     ed.generation,
			})
			var err error
			if i < len(dictIdx) && len(dictIdx[i].Unique) > 0 {
				dst, e.fast.codeToID, e.fast.ids, _, err = e.EncodeDictIndexedInto(
					i, dst, dictIdx[i].Unique, dictIdx[i].Codes, e.fast.codeToID, e.fast.ids,
				)
			} else {
				dst, _, err = ed.EncodeFrameInto(dst, cols[i].Strings, &e.sc)
			}
			if err != nil {
				rollback()
				return dst[:start], err
			}
		case StreamColStructural:
			var ok bool
			if dst, ok = appendCSW1StructuralFast(dst, cols[i].Strings, &e.fast); ok {
				enc = StreamEncStructural
			} else {
				dst, enc = encodeStructuralOrTextLZ4Into(dst, cols[i].Strings, &e.sc, &e.fast)
			}
		}
		colLen := len(dst) - colStart
		off := dirOff + i*streamBatchDirEntryLen
		dst[off] = uint8(enc)
		binary.LittleEndian.PutUint32(dst[off+1:off+5], uint32(colLen))
	}
	e.dictSnaps = e.dictSnaps[:0]

	copy(dst[start:start+4], streamBatchMagic)
	binary.LittleEndian.PutUint16(dst[start+4:start+6], streamBatchVersion)
	binary.LittleEndian.PutUint16(dst[start+6:start+8], uint16(len(e.spec)))
	binary.LittleEndian.PutUint32(dst[start+8:start+12], uint32(rowCount))
	binary.LittleEndian.PutUint32(dst[start+12:start+16], e.frameSeq)

	crc := storeio.PageChecksum(dst[start:])
	var crcBuf [streamDictCRCBytes]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)
	dst = append(dst, crcBuf[:]...)
	e.frameSeq++
	return dst, nil
}

// StreamBatchDecoder mirrors a StreamBatchEncoder across CSB2 frames 0..N.
// Corrupt, truncated, out-of-order, or schema-mismatched frames fail closed
// without mutating decoder state.
type StreamBatchDecoder struct {
	spec       []StreamColSpec
	dicts      []*StreamDictDecoder
	sc         StreamDictScratch
	u64Scratch []uint64
	lz4Scratch []byte
	dictSnaps  []dictSnap
	frameSeq   uint32
}

// NewStreamBatchDecoder creates a reusable multi-column CSB2 decoder for spec.
func NewStreamBatchDecoder(spec []StreamColSpec) *StreamBatchDecoder {
	d := &StreamBatchDecoder{
		spec:  append([]StreamColSpec(nil), spec...),
		dicts: make([]*StreamDictDecoder, len(spec)),
	}
	for i, s := range spec {
		if s.Type == StreamColDict {
			d.dicts[i] = NewStreamDictDecoder(s.MaxDictEntries)
		}
	}
	return d
}

// Reset clears frame sequence and all cross-frame dictionaries while retaining
// backing allocations for zero-alloc reuse across streams.
func (d *StreamBatchDecoder) Reset() {
	d.frameSeq = 0
	for i, dd := range d.dicts {
		if dd != nil {
			dd.Reset(d.spec[i].MaxDictEntries)
		}
	}
}

// FrameSeq returns the number of frames successfully decoded so far.
func (d *StreamBatchDecoder) FrameSeq() uint32 { return d.frameSeq }

func parseCSB2Header(frame []byte) (colCount, rowCount int, seq uint32, dirOff, bodyOff, payloadLen int, err error) {
	if len(frame) < streamBatchHeaderBytes+streamDictCRCBytes {
		return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
	}
	payloadLen = len(frame) - streamDictCRCBytes
	wantCRC := binary.LittleEndian.Uint32(frame[payloadLen:])
	if storeio.PageChecksum(frame[:payloadLen]) != wantCRC {
		return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
	}
	if string(frame[:4]) != streamBatchMagic ||
		binary.LittleEndian.Uint16(frame[4:6]) != streamBatchVersion {
		return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
	}
	colCount = int(binary.LittleEndian.Uint16(frame[6:8]))
	rows := binary.LittleEndian.Uint32(frame[8:12])
	seq = binary.LittleEndian.Uint32(frame[12:16])
	if colCount > streamBatchMaxCols || rows > streamBatchMaxRows {
		return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
	}
	dirOff = streamBatchHeaderBytes
	bodyOff = dirOff + colCount*streamBatchDirEntryLen
	if bodyOff > payloadLen {
		return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
	}
	pos := bodyOff
	for i := range colCount {
		off := dirOff + i*streamBatchDirEntryLen
		colLen := uint64(binary.LittleEndian.Uint32(frame[off+1 : off+5]))
		if colLen > uint64(payloadLen-pos) {
			return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
		}
		pos += int(colLen)
	}
	if pos != payloadLen {
		return 0, 0, 0, 0, 0, 0, ErrStreamBatchCorrupt
	}
	return colCount, int(rows), seq, dirOff, bodyOff, payloadLen, nil
}

// CSB2FrameView is a CRC32C-validated, zero-alloc view over one CSB2 frame so
// downstream renderers (such as pgwire DataRow writers) can stream each column
// directly from its compressed representation without decoding intermediate rows.
type CSB2FrameView struct {
	RowCount int
	ColCount int
	FrameSeq uint32
	raw      []byte
	dirOff   int
	offs     []int // length ColCount+1 byte offsets into raw
}

// OpenCSB2FrameView validates frame's CRC32C, header, and directory once,
// populating dst with zero heap allocations once dst is warm.
func OpenCSB2FrameView(frame []byte, dst *CSB2FrameView) error {
	if dst == nil {
		return ErrStreamBatchCorrupt
	}
	colCount, rowCount, seq, dirOff, bodyOff, _, err := parseCSB2Header(frame)
	if err != nil {
		return err
	}
	need := colCount + 1
	if cap(dst.offs) < need {
		dst.offs = make([]int, need)
	} else {
		dst.offs = dst.offs[:need]
	}
	pos := bodyOff
	dst.offs[0] = pos
	for i := range colCount {
		off := dirOff + i*streamBatchDirEntryLen
		pos += int(binary.LittleEndian.Uint32(frame[off+1 : off+5]))
		dst.offs[i+1] = pos
	}
	dst.RowCount = rowCount
	dst.ColCount = colCount
	dst.FrameSeq = seq
	dst.raw = frame
	dst.dirOff = dirOff
	return nil
}

// Column returns the wire encoding tag and validated payload slice for col.
func (v *CSB2FrameView) Column(col int) (StreamColEnc, []byte) {
	enc := StreamColEnc(v.raw[v.dirOff+col*streamBatchDirEntryLen])
	s, e := v.offs[col], v.offs[col+1]
	return enc, v.raw[s:e:e]
}

// BeginDictSnapshots starts an atomic snapshot window for streaming CSD1 columns.
func (d *StreamBatchDecoder) BeginDictSnapshots() {
	d.dictSnaps = d.dictSnaps[:0]
}

// RollbackDictSnapshots reverts all CSD1 columns decoded since BeginDictSnapshots.
func (d *StreamBatchDecoder) RollbackDictSnapshots() {
	for _, sn := range d.dictSnaps {
		dd := d.dicts[sn.col]
		dd.ends = dd.ends[:sn.count]
		dd.data = dd.data[:sn.dataLen]
		dd.generation = sn.gen
	}
	d.dictSnaps = d.dictSnaps[:0]
}

// CommitFrame completes a validated frame decode and advances FrameSeq.
func (d *StreamBatchDecoder) CommitFrame() {
	d.dictSnaps = d.dictSnaps[:0]
	d.frameSeq++
}

// DecodeDictColumnIDsInto validates and applies a CSD1 column payload inside a
// BeginDictSnapshots/CommitFrame window, unpacking row IDs into dstIDs without
// materializing a [][]byte slice (0 allocs warm).
func (d *StreamBatchDecoder) DecodeDictColumnIDsInto(col int, dstIDs []uint32, payload []byte) ([]uint32, error) {
	if d == nil || col < 0 || col >= len(d.dicts) || d.dicts[col] == nil {
		return dstIDs[:0], ErrStreamBatchSchema
	}
	dd := d.dicts[col]
	d.dictSnaps = append(d.dictSnaps, dictSnap{
		col:     col,
		count:   len(dd.ends),
		dataLen: len(dd.data),
		gen:     dd.generation,
	})
	return dd.DecodeFrameIDsInto(dstIDs, payload)
}

// DictEntry returns the bytes of dictionary entry id for column col in O(1).
func (d *StreamBatchDecoder) DictEntry(col int, id uint32) ([]byte, bool) {
	if d == nil || col < 0 || col >= len(d.dicts) || d.dicts[col] == nil {
		return nil, false
	}
	return d.dicts[col].Entry(id)
}

// DictState returns the current entry count and generation for dictionary column col.
func (d *StreamBatchDecoder) DictState(col int) (count int, gen uint64, ok bool) {
	if d == nil || col < 0 || col >= len(d.dicts) || d.dicts[col] == nil {
		return 0, 0, false
	}
	dd := d.dicts[col]
	return len(dd.ends), dd.generation, true
}

// OpenBatchColumn validates frame's CRC32C and directory, returning the encoded
// payload slice for one column without decoding any other column. When the
// column is ALP1 float64 or decimal, callers can run direct compressed range
// pushdown via OpenALPWire on the returned slice with zero heap allocations.
func OpenBatchColumn(frame []byte, col int) (StreamColEnc, []byte, int, error) {
	colCount, rowCount, _, dirOff, bodyOff, _, err := parseCSB2Header(frame)
	if err != nil {
		return 0, nil, 0, err
	}
	if col < 0 || col >= colCount {
		return 0, nil, 0, ErrStreamBatchSchema
	}
	pos := bodyOff
	for i := range col {
		off := dirOff + i*streamBatchDirEntryLen
		pos += int(binary.LittleEndian.Uint32(frame[off+1 : off+5]))
	}
	off := dirOff + col*streamBatchDirEntryLen
	enc := StreamColEnc(frame[off])
	colLen := int(binary.LittleEndian.Uint32(frame[off+1 : off+5]))
	return enc, frame[pos : pos+colLen : pos+colLen], rowCount, nil
}

// DecodeBatchInto validates frame atomically and decodes all columns into dst
// (zero heap allocations once d and dst are warm).
func (d *StreamBatchDecoder) DecodeBatchInto(dst *StreamBatchOutput, frame []byte) error {
	if d == nil || dst == nil {
		return ErrStreamBatchCorrupt
	}
	colCount, rowCount, seq, dirOff, bodyOff, _, err := parseCSB2Header(frame)
	if err != nil {
		return err
	}
	if seq != d.frameSeq {
		return ErrStreamBatchSequence
	}
	if colCount != len(d.spec) {
		return ErrStreamBatchSchema
	}
	// Verify every column encoding matches declared schema before mutating state.
	for i, s := range d.spec {
		enc := StreamColEnc(frame[dirOff+i*streamBatchDirEntryLen])
		if !validStreamEnc(s.Type, enc) {
			return ErrStreamBatchSchema
		}
	}

	dst.Prepare(d.spec)
	dst.RowCount = rowCount
	d.dictSnaps = d.dictSnaps[:0]
	pos := bodyOff

	rollback := func() {
		for _, sn := range d.dictSnaps {
			dd := d.dicts[sn.col]
			dd.ends = dd.ends[:sn.count]
			dd.data = dd.data[:sn.dataLen]
			dd.generation = sn.gen
		}
		d.dictSnaps = d.dictSnaps[:0]
	}

	for i, s := range d.spec {
		off := dirOff + i*streamBatchDirEntryLen
		colLen := int(binary.LittleEndian.Uint32(frame[off+1 : off+5]))
		payload := frame[pos : pos+colLen : pos+colLen]
		pos += colLen

		switch s.Type {
		case StreamColInt64:
			var ok bool
			d.u64Scratch, ok = FORDeltaDecodeU64Into(d.u64Scratch[:0], payload, rowCount)
			if !ok {
				rollback()
				return ErrStreamBatchCorrupt
			}
			out := dst.Cols[i].Ints
			if cap(out) < rowCount {
				out = make([]int64, rowCount)
			} else {
				out = out[:rowCount]
			}
			for j, v := range d.u64Scratch {
				out[j] = int64(v)
			}
			dst.Cols[i].Ints = out

		case StreamColFloat64:
			out, _, err := DecodeALPFloat64WireInto(dst.Cols[i].Floats[:0], payload, &d.sc)
			if err != nil {
				rollback()
				return err
			}
			dst.Cols[i].Floats = out

		case StreamColDecimal:
			b, r, _, err := DecodeALPDecimalWireInto(dst.StringBytes[i][:0], dst.Cols[i].Strings[:0], payload, &d.sc)
			if err != nil {
				rollback()
				return err
			}
			dst.StringBytes[i] = b
			dst.Cols[i].Strings = r

		case StreamColDict:
			dd := d.dicts[i]
			d.dictSnaps = append(d.dictSnaps, dictSnap{
				col:     i,
				count:   len(dd.ends),
				dataLen: len(dd.data),
				gen:     dd.generation,
			})
			ids, r, err := dd.DecodeFrameRowsInto(d.sc.ids[:0], dst.Cols[i].Strings[:0], payload)
			d.sc.ids = ids
			if err != nil {
				rollback()
				return err
			}
			dst.Cols[i].Strings = r

		case StreamColStructural:
			enc := StreamColEnc(frame[off])
			var b []byte
			var r [][]byte
			var derr error
			if enc == StreamEncTextLZ4 {
				b, r, d.lz4Scratch, derr = DecodeTextLZ4Into(dst.StringBytes[i][:0], dst.Cols[i].Strings[:0], d.lz4Scratch, payload, rowCount)
			} else {
				b, r, _, derr = DecodeStructuralWireInto(dst.StringBytes[i][:0], dst.Cols[i].Strings[:0], payload, &d.sc)
			}
			if derr != nil {
				rollback()
				return derr
			}
			dst.StringBytes[i] = b
			dst.Cols[i].Strings = r
		}
	}

	d.dictSnaps = d.dictSnaps[:0]
	d.frameSeq++
	return nil
}

func validStreamEnc(t StreamColType, enc StreamColEnc) bool {
	if t == StreamColStructural {
		return enc == StreamEncStructural || enc == StreamEncTextLZ4
	}
	return enc == expectedStreamEnc(t)
}

func expectedStreamEnc(t StreamColType) StreamColEnc {
	switch t {
	case StreamColInt64:
		return StreamEncFORDelta
	case StreamColFloat64:
		return StreamEncALPFloat64
	case StreamColDecimal:
		return StreamEncALPDecimal
	case StreamColDict:
		return StreamEncDict
	case StreamColStructural:
		return StreamEncStructural
	default:
		return StreamColEnc(255)
	}
}

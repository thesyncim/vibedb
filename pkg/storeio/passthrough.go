package storeio

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// RawStreamKind identifies a validated, self-delimiting compact column stream
// extracted directly from a VCS1 primary leaf for zero-transcode wire
// passthrough.
type RawStreamKind uint8

const (
	// RawStreamNone indicates no passthrough stream.
	RawStreamNone RawStreamKind = iota
	// RawStreamFOR carries a compactStreamFOR int64 stream (width < 64).
	RawStreamFOR
	// RawStreamDelta carries a compactStreamDelta int64 stream.
	RawStreamDelta
	// RawStreamDeltaPack carries a compactStreamDeltaPack int64 stream.
	RawStreamDeltaPack
	// RawStreamDictionary carries a compactStreamDictionary stream of exact
	// canonical JSON spellings (strings, ints, bools, or nulls).
	RawStreamDictionary
	// RawStreamStructural carries a compactStreamStructural stream
	// (Timestamp, UUID, IP, FSST, ALP, or Template). SubKind holds the StructuralKind.
	RawStreamStructural
	// RawStreamPrefixInt carries a bare-integer compactStreamPrefixInt stream.
	RawStreamPrefixInt
	// RawStreamRankAffine carries a bare-integer compactStreamRankAffine stream
	// from a single-shape leaf (where shape ordinal == leaf rank).
	RawStreamRankAffine
	// RawStreamAlphabet carries a compactStreamAlphabet fixed-alphabet string
	// stream (e.g. uniform TIMESTAMPTZ/TIMESTAMP text, fixed-format codes).
	RawStreamAlphabet
	// RawStreamCrossDelta carries a VCC1 compactStreamCrossDelta stream.
	// SubKind holds the referenced column index inside the same CWPT frame.
	RawStreamCrossDelta
	// RawStreamCrossFD carries a VCC1 compactStreamCrossFD stream.
	// SubKind holds the referenced column index inside the same CWPT frame.
	RawStreamCrossFD
)

// ErrRawStreamInvalid reports a corrupt, truncated, or unsupported raw column
// stream during passthrough extraction or validation.
var ErrRawStreamInvalid = errors.New("storeio: invalid raw column stream")

// RawColumnStream borrows one validated compact column stream directly from a
// leaf page. No values are unpacked or copied.
type RawColumnStream struct {
	Kind    RawStreamKind
	SubKind uint8 // StructuralKind when Kind == RawStreamStructural
	Rows    int
	Raw     []byte // exact self-delimiting compactStreamView bytes
}

// RawStreamView is a strictly validated, zero-alloc decoder view over one
// RawColumnStream. Structural streams parse their column header (including FSST
// symbol tables) once when opened.
type RawStreamView struct {
	kind    RawStreamKind
	subKind uint8
	rows    int
	view    compactStreamView
	st      StructuralColumn // populated when kind == RawStreamStructural
}

// Kind returns the stream kind.
func (r *RawStreamView) Kind() RawStreamKind { return r.kind }

// SubKind returns the StructuralKind for RawStreamStructural streams.
func (r *RawStreamView) SubKind() uint8 { return r.subKind }

// Rows returns the row count.
func (r *RawStreamView) Rows() int { return r.rows }

// Structural returns the parsed StructuralColumn when Kind == RawStreamStructural,
// or nil otherwise. Callers can run TimestampNanos or CountTimestampRange
// directly on the received wire bytes without formatting strings.
func (r *RawStreamView) Structural() *StructuralColumn {
	if r.kind != RawStreamStructural {
		return nil
	}
	return &r.st
}

// IsIntStream reports whether the stream holds canonical int64 values directly
// unpackable with DecodeInts.
func (r *RawStreamView) IsIntStream() bool {
	return r.kind == RawStreamFOR || r.kind == RawStreamDelta || r.kind == RawStreamDeltaPack ||
		r.kind == RawStreamPrefixInt || r.kind == RawStreamRankAffine
}

// OpenRawColumnStream parses and strictly validates raw into a new RawStreamView.
func OpenRawColumnStream(kind RawStreamKind, subKind uint8, rows int, raw []byte) (RawStreamView, error) {
	var v RawStreamView
	if err := OpenRawColumnStreamInto(&v, kind, subKind, rows, raw); err != nil {
		return RawStreamView{}, err
	}
	return v, nil
}

// OpenRawColumnStreamInto parses and strictly validates raw into caller-owned
// dst with zero heap allocations. Rejects unknown kinds, row-count mismatches,
// trailing bytes, width/overflow violations, and corrupt structural columns.
func OpenRawColumnStreamInto(dst *RawStreamView, kind RawStreamKind, subKind uint8, rows int, raw []byte) error {
	if dst == nil {
		return ErrRawStreamInvalid
	}
	if dst.kind != RawStreamNone {
		dst.Clear()
	}
	if rows < 0 || len(raw) == 0 {
		return ErrRawStreamInvalid
	}
	v, err := openCompactStream(raw)
	if err != nil || int(v.encoded) != len(raw) || int(v.count) != rows {
		return ErrRawStreamInvalid
	}
	return dst.admit(kind, subKind, v)
}

func (dst *RawStreamView) admit(kind RawStreamKind, subKind uint8, v compactStreamView) error {
	switch kind {
	case RawStreamStructural:
		if v.kind != compactStreamStructural {
			return ErrRawStreamInvalid
		}
		if err := dst.st.open(v.data, true); err != nil {
			return ErrRawStreamInvalid
		}
		if dst.st.rows != int(v.count) || dst.st.kind == StructuralRaw || uint8(dst.st.kind) != subKind {
			dst.st.resetMetadata()
			return ErrRawStreamInvalid
		}
	case RawStreamCrossDelta:
		if v.kind != compactStreamCrossDelta || !v.validateCrossDeltaSyntax() || subKind == 0xFF {
			return ErrRawStreamInvalid
		}
	case RawStreamCrossFD:
		if v.kind != compactStreamCrossFD || !v.validateCrossFDSyntax() || subKind == 0xFF {
			return ErrRawStreamInvalid
		}
	default:
		actual, sub, ok := v.classifyRaw()
		if !ok || actual != kind || sub != subKind {
			return ErrRawStreamInvalid
		}
	}
	dst.kind = kind
	dst.subKind = subKind
	dst.rows = int(v.count)
	dst.view = v
	return nil
}

// Clear drops borrowed references into the underlying wire buffer.
func (r *RawStreamView) Clear() {
	r.kind = RawStreamNone
	r.subKind = 0
	r.rows = 0
	r.view = compactStreamView{}
	if r.st.raw != nil {
		r.st.resetMetadata()
	}
}

func growInt64Slice(dst []int64, n int) []int64 {
	if cap(dst) < n {
		return make([]int64, n)
	}
	return dst[:n]
}

func decodeAffineInts(dst []int64, data []byte) ([]int64, error) {
	if len(data) != 18 {
		return nil, ErrRawStreamInvalid
	}
	base := int64(binary.LittleEndian.Uint64(data[2:]))
	step := int64(binary.LittleEndian.Uint64(data[10:]))
	for i := range dst {
		dst[i] = base + step*int64(i)
	}
	return dst, nil
}

// DecodeInts unpacks every int64 value of a FOR, Delta, or DeltaPack stream
// into dst (reusing capacity when large enough) with zero heap allocations.
func (r *RawStreamView) DecodeInts(dst []int64) ([]int64, error) {
	if r.rows == 0 {
		return dst[:0], nil
	}
	dst = growInt64Slice(dst, r.rows)
	switch r.kind {
	case RawStreamFOR:
		base := int64(binary.LittleEndian.Uint64(r.view.data))
		columnbatch.UnpackFORInt64(dst, r.view.data[8:], base, int(r.view.width))
		return dst, nil
	case RawStreamDelta:
		if !varintDeltaInts(dst, r.view.data, int(r.view.count), 0, 0) {
			return nil, ErrRawStreamInvalid
		}
		return dst, nil
	case RawStreamDeltaPack:
		if !packedDeltaInts(dst, r.view.data, int(r.view.count), 0, 0) {
			return nil, ErrRawStreamInvalid
		}
		return dst, nil
	case RawStreamPrefixInt:
		switch {
		case r.view.data[0]&2 != 0:
			return decodeAffineInts(dst, r.view.data)
		case r.view.data[0]&4 != 0:
			if !packedDeltaInts(dst, r.view.data, int(r.view.count), 0, 2) {
				return nil, ErrRawStreamInvalid
			}
			return dst, nil
		default:
			if !varintDeltaInts(dst, r.view.data, int(r.view.count), 0, 2) {
				return nil, ErrRawStreamInvalid
			}
			return dst, nil
		}
	case RawStreamRankAffine:
		return decodeAffineInts(dst, r.view.data)
	default:
		return nil, ErrRawStreamInvalid
	}
}

// AppendRow appends row's exact canonical JSON spelling to dst without
// allocating or re-parsing structural stream headers.
func (r *RawStreamView) AppendRow(dst []byte, row int) ([]byte, bool) {
	if row < 0 || row >= r.rows {
		return dst, false
	}
	if r.kind == RawStreamStructural {
		start := len(dst)
		quoted := r.st.kind != StructuralALP
		if quoted {
			dst = append(dst, '"')
		}
		var err error
		if dst, err = r.st.DecodeRow(dst, row); err != nil {
			return dst[:start], false
		}
		if quoted {
			dst = append(dst, '"')
		}
		return dst, true
	}
	return r.view.appendValue(dst, row)
}

func (r *RawStreamView) decodeDictEntries(dst [][]byte) ([][]byte, error) {
	dst = slices.Grow(dst[:0], int(r.view.dictCount))[:r.view.dictCount]
	for id := range int(r.view.dictCount) {
		entry, ok := r.view.dictionaryEntry(id)
		if !ok {
			return nil, ErrRawStreamInvalid
		}
		dst[id] = entry
	}
	return dst, nil
}

// DecodeDictionaryEntries appends all dictionary spellings into dst and
// returns the slice of entry views borrowing directly from the wire buffer.
func (r *RawStreamView) DecodeDictionaryEntries(dst [][]byte) ([][]byte, error) {
	if r.kind != RawStreamDictionary {
		return nil, ErrRawStreamInvalid
	}
	return r.decodeDictEntries(dst)
}

// DecodeSelectedIntsInto decodes only the row indices in idxs directly from
// packed random-access integer codecs (RawStreamFOR, RawStreamRankAffine, and
// affine RawStreamPrefixInt) in O(|idxs|) time with zero heap allocations warm.
// Returns (dst[:0], false, nil) for sequential codecs that require DecodeInts.
func (r *RawStreamView) DecodeSelectedIntsInto(dst []int64, idxs []int) ([]int64, bool, error) {
	if len(idxs) == 0 {
		return dst[:0], true, nil
	}
	switch r.kind {
	case RawStreamFOR:
		base := int64(binary.LittleEndian.Uint64(r.view.data))
		packed := r.view.data[8:]
		w := int(r.view.width)
		dst = growInt64Slice(dst, len(idxs))
		for i, row := range idxs {
			if row < 0 || row >= r.rows {
				return dst[:0], false, ErrRawStreamInvalid
			}
			if w == 0 {
				dst[i] = base
			} else {
				dst[i] = base + int64(compactReadBits(packed, row*w, w))
			}
		}
		return dst, true, nil
	case RawStreamPrefixInt:
		if r.view.data[0]&2 == 0 {
			return dst[:0], false, nil
		}
		if len(r.view.data) != 18 {
			return dst[:0], false, ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
		step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
		dst = growInt64Slice(dst, len(idxs))
		for i, row := range idxs {
			if row < 0 || row >= r.rows {
				return dst[:0], false, ErrRawStreamInvalid
			}
			dst[i] = base + step*int64(row)
		}
		return dst, true, nil
	case RawStreamRankAffine:
		if len(r.view.data) != 18 {
			return dst[:0], false, ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
		step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
		dst = growInt64Slice(dst, len(idxs))
		for i, row := range idxs {
			if row < 0 || row >= r.rows {
				return dst[:0], false, ErrRawStreamInvalid
			}
			dst[i] = base + step*int64(row)
		}
		return dst, true, nil
	default:
		return dst[:0], false, nil
	}
}

// DecodeDictionaryCodes unpacks every row's dictionary code into dst with zero
// heap allocations.
func (r *RawStreamView) DecodeDictionaryCodes(dst []int64) ([]int64, error) {
	if r.kind != RawStreamDictionary {
		return nil, ErrRawStreamInvalid
	}
	dst = growInt64Slice(dst, r.rows)
	w := int(r.view.width)
	for i := range dst {
		dst[i] = int64(compactReadBits(r.view.data, i*w, w))
	}
	return dst, nil
}

// DecodeSelectedDictionaryCodesInto unpacks dictionary codes only for the row
// indices in idxs in O(|idxs|) time with zero heap allocations warm.
func (r *RawStreamView) DecodeSelectedDictionaryCodesInto(dst []int64, idxs []int) ([]int64, error) {
	if r.kind != RawStreamDictionary {
		return dst[:0], ErrRawStreamInvalid
	}
	if len(idxs) == 0 {
		return dst[:0], nil
	}
	dst = growInt64Slice(dst, len(idxs))
	w := int(r.view.width)
	data := r.view.data
	for i, row := range idxs {
		if row < 0 || row >= r.rows {
			return dst[:0], ErrRawStreamInvalid
		}
		if w == 0 {
			dst[i] = 0
		} else {
			dst[i] = int64(compactReadBits(data, row*w, w))
		}
	}
	return dst, nil
}

// UUIDBytes returns row's raw 16-byte UUID directly without ASCII formatting
// for StructuralUUID streams, or decodes and strictly parses the row for
// StructuralTemplate streams.
func (r *RawStreamView) UUIDBytes(row int) ([16]byte, bool) {
	var out [16]byte
	if r == nil || r.kind != RawStreamStructural || row < 0 || row >= r.rows {
		return out, false
	}
	if r.st.kind == StructuralUUID {
		copy(out[:], r.st.uuidData[row*16:row*16+16])
		return out, true
	}
	if r.st.kind == StructuralTemplate {
		return r.templateUUIDBytes(row)
	}
	return out, false
}

// IPv4Bytes returns row's raw 4-byte IPv4 address directly without ASCII
// formatting for StructuralIP streams, or decodes and strictly parses the row
// for StructuralTemplate streams.
func (r *RawStreamView) IPv4Bytes(row int) ([4]byte, bool) {
	var out [4]byte
	if r == nil || r.kind != RawStreamStructural || row < 0 || row >= r.rows {
		return out, false
	}
	if r.st.kind == StructuralIP && r.st.ipSize == 4 {
		copy(out[:], r.st.ipData[row*4:row*4+4])
		return out, true
	}
	if r.st.kind == StructuralTemplate {
		return r.templateIPv4Bytes(row)
	}
	return out, false
}

// DecodeTimestampMicros batch-unpacks a StructuralTimestamp column into PG-epoch
// microseconds (floor(nanos/1000) - pgEpochMicros) without ASCII parsing.
func (r *RawStreamView) DecodeTimestampMicros(dst []int64, pgEpochMicros int64) ([]int64, bool, bool) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralTimestamp {
		return dst[:0], false, false
	}
	st := &r.st
	n := st.rows
	dst = growInt64Slice(dst, n)
	base := st.tsBase
	scale := st.tsScale
	w := st.tsWidth
	data := st.tsData
	for i := range n {
		nanos := base + int64(unpackBitsAt(data, i, w))*scale
		us := nanos / 1000
		if nanos < 0 && nanos%1000 != 0 {
			us--
		}
		dst[i] = us - pgEpochMicros
	}
	suf := st.tsSuffix
	isUTC := len(suf) == 1 && suf[0] == 'Z' ||
		(len(suf) == 6 && suf[0] == '+' && suf[1] == '0' && suf[2] == '0' && suf[3] == ':' && suf[4] == '0' && suf[5] == '0')
	return dst, isUTC, true
}

// DecodeALPMantissas unpacks an exception-free StructuralALP decimal column
// directly into dst using SIMD UnpackFORInt64 (or delta prefix-sum), returning
// the fixed decimal scale and ok=true when every row fits cleanly in int64.
func (r *RawStreamView) DecodeALPMantissas(dst []int64) (scale uint8, ok bool, out []int64) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralALP {
		return 0, false, dst[:0]
	}
	v := &r.st.alp
	if v.excCount != 0 || (v.mode != ALPModeDecimalFOR && v.mode != ALPModeDecimalDelta) || v.scale > 18 {
		return 0, false, dst[:0]
	}
	n := v.rows
	dst = growInt64Slice(dst, n)
	if n == 0 {
		return v.scale, true, dst
	}
	if v.mode == ALPModeDecimalFOR {
		columnbatch.UnpackFORInt64(dst, v.packed, v.base, int(v.width))
		return v.scale, true, dst
	}
	dst[0] = v.base
	if n > 1 {
		columnbatch.UnpackFORInt64(dst[1:], v.packed, v.dBase, int(v.width))
		prev := dst[0]
		for i := 1; i < n; i++ {
			prev += dst[i]
			dst[i] = prev
		}
	}
	return v.scale, true, dst
}

// DecodeFSSTAll sequentially decodes every row of a StructuralFSST column into
// dst and writes cumulative end offsets into ends (O(rows), avoiding per-row
// rawOffsetIndex block rescans).
func (r *RawStreamView) DecodeFSSTAll(dst []byte, ends []uint32) ([]byte, []uint32, bool) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralFSST {
		return dst[:0], ends[:0], false
	}
	st := &r.st
	n := st.rows
	if cap(ends) < n {
		ends = make([]uint32, n)
	} else {
		ends = ends[:n]
	}
	dst = dst[:0]
	idx := st.fsst.offsets
	raw := st.fsst.data
	if n == 0 {
		return dst, ends, true
	}
	// Pre-grow generously for typical FSST expansion (~3x).
	if cap(dst) < len(raw)*3+64 {
		dst = make([]byte, 0, len(raw)*3+64)
	}
	off := 0
	switch idx.lenWidth {
	case 1:
		for i := range n {
			if i%structuralOffsetBlockRows == 0 {
				off = int(binary.LittleEndian.Uint32(idx.bases[(i/structuralOffsetBlockRows)*4:]))
			}
			l := int(idx.lens[i])
			dst = st.fsst.decode(dst, raw[off:off+l])
			ends[i] = uint32(len(dst))
			off += l
		}
	case 2:
		for i := range n {
			if i%structuralOffsetBlockRows == 0 {
				off = int(binary.LittleEndian.Uint32(idx.bases[(i/structuralOffsetBlockRows)*4:]))
			}
			l := int(binary.LittleEndian.Uint16(idx.lens[i*2:]))
			dst = st.fsst.decode(dst, raw[off:off+l])
			ends[i] = uint32(len(dst))
			off += l
		}
	case 4:
		for i := range n {
			if i%structuralOffsetBlockRows == 0 {
				off = int(binary.LittleEndian.Uint32(idx.bases[(i/structuralOffsetBlockRows)*4:]))
			}
			l := int(binary.LittleEndian.Uint32(idx.lens[i*4:]))
			dst = st.fsst.decode(dst, raw[off:off+l])
			ends[i] = uint32(len(dst))
			off += l
		}
	default:
		return dst[:0], ends[:0], false
	}
	return dst, ends, true
}

// DecodeAlphabetAll sequentially decodes every row of a RawStreamAlphabet
// column into dst as exact canonical JSON spellings and writes cumulative end
// offsets into ends (O(rows), zero heap allocations warm).
func (r *RawStreamView) DecodeAlphabetAll(dst []byte, ends []uint32) ([]byte, []uint32, bool) {
	if r == nil || r.kind != RawStreamAlphabet {
		return dst[:0], ends[:0], false
	}
	n := r.rows
	if cap(ends) < n {
		ends = make([]uint32, n)
	} else {
		ends = ends[:n]
	}
	dst = dst[:0]
	if n == 0 {
		return dst, ends, true
	}
	state := newCompactSeqState(-1)
	for i := range n {
		var ok bool
		dst, ok = state.appendAlphabet(dst, &r.view, i)
		if !ok {
			return dst[:0], ends[:0], false
		}
		ends[i] = uint32(len(dst))
	}
	return dst, ends, true
}

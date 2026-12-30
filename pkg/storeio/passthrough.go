package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibemem/memlife"
)

var vccUnpackPool = memlife.NewPool(func() *[]int64 {
	buf := make([]int64, 0, CompactPrimaryStripeMaxRows)
	return &buf
}, func(buf *[]int64) bool {
	*buf = memlife.ReuseCap(*buf, CompactPrimaryStripeMaxRows)
	return *buf != nil
})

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
	// (Timestamp, UUID, IP, or FSST). SubKind holds the StructuralKind.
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

// DecodeInts unpacks every int64 value of a FOR, Delta, or DeltaPack stream
// into dst (reusing capacity when large enough) with zero heap allocations.
func (r *RawStreamView) DecodeInts(dst []int64) ([]int64, error) {
	if r.rows == 0 {
		return dst[:0], nil
	}
	if cap(dst) < r.rows {
		dst = make([]int64, r.rows)
	} else {
		dst = dst[:r.rows]
	}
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
			if len(r.view.data) != 18 {
				return nil, ErrRawStreamInvalid
			}
			base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
			step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
			for i := range dst {
				dst[i] = base + step*int64(i)
			}
			return dst, nil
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
		if len(r.view.data) != 18 {
			return nil, ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
		step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
		for i := range dst {
			dst[i] = base + step*int64(i)
		}
		return dst, nil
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

// DecodeDictionaryEntries appends all dictionary spellings into dst and
// returns the slice of entry views borrowing directly from the wire buffer.
func (r *RawStreamView) DecodeDictionaryEntries(dst [][]byte) ([][]byte, error) {
	if r.kind != RawStreamDictionary {
		return nil, ErrRawStreamInvalid
	}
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

// DecodeDictionaryCodes unpacks every row's dictionary code into dst with zero
// heap allocations.
func (r *RawStreamView) DecodeDictionaryCodes(dst []int64) ([]int64, error) {
	if r.kind != RawStreamDictionary {
		return nil, ErrRawStreamInvalid
	}
	if cap(dst) < r.rows {
		dst = make([]int64, r.rows)
	} else {
		dst = dst[:r.rows]
	}
	w := int(r.view.width)
	for i := range dst {
		dst[i] = int64(compactReadBits(r.view.data, i*w, w))
	}
	return dst, nil
}

// classifyRaw maps a validated compactStreamView to its passthrough kind.
func (v *compactStreamView) classifyRaw() (RawStreamKind, uint8, bool) {
	switch v.kind {
	case compactStreamFOR:
		if v.width >= 64 || len(v.data) < 8 {
			return RawStreamNone, 0, false
		}
		base := int64(binary.LittleEndian.Uint64(v.data))
		if base > 0 && uint64(1)<<v.width-1 > uint64(1<<63-1)-uint64(base) {
			return RawStreamNone, 0, false
		}
		return RawStreamFOR, 0, true
	case compactStreamDelta:
		return RawStreamDelta, 0, true
	case compactStreamDeltaPack:
		return RawStreamDeltaPack, 0, true
	case compactStreamDictionary:
		if v.dictCount <= 0 {
			return RawStreamNone, 0, false
		}
		return RawStreamDictionary, 0, true
	case compactStreamStructural:
		if !hasStructuralHeader(v.data) {
			return RawStreamNone, 0, false
		}
		sk := StructuralKind(v.data[3])
		if sk == StructuralRaw || sk > StructuralALP {
			return RawStreamNone, 0, false
		}
		return RawStreamStructural, uint8(sk), true
	case compactStreamPrefixInt:
		if !v.isBarePrefixInt() {
			return RawStreamNone, 0, false
		}
		return RawStreamPrefixInt, 0, true
	case compactStreamRankAffine:
		if !v.rankAffineIsNumber() || len(v.data) != 18 {
			return RawStreamNone, 0, false
		}
		return RawStreamRankAffine, 0, true
	case compactStreamAlphabet:
		return RawStreamAlphabet, 0, true
	default:
		return RawStreamNone, 0, false
	}
}

func (v *compactStreamView) isBarePrefixInt() bool {
	prefix, ok := v.dictionaryEntry(0)
	suffix, ok2 := v.dictionaryEntry(1)
	return ok && ok2 && len(v.data) >= 2 && len(prefix)+len(suffix) == 0
}

// RawStreamWorkspace caches template path resolution and stream slices across
// leaves so ExtractRawColumnStreams allocates nothing warm.
type RawStreamWorkspace struct {
	filter  *UnifiedProjectionFilter
	paths   columnShapePaths
	streams []RawColumnStream
	offsets []int // byte start of each hole inside entry.streamRaw
	lens    []int // byte length of each hole
	keys    [256]byte
}

// ValidateRawCrossStreamsDAG strictly validates every RawStreamCrossDelta and
// RawStreamCrossFD column in cols: its SubKind must name an in-bounds,
// present, non-self reference column of the exact required kind (and matching
// dictCount for CrossFD), with zero cycles and depth <= vccMaxRefHoles.
func ValidateRawCrossStreamsDAG(cols []RawStreamView, maskModes []RawColMaskMode) bool {
	n := len(cols)
	for i := range n {
		c := &cols[i]
		if c.kind != RawStreamCrossDelta && c.kind != RawStreamCrossFD {
			continue
		}
		if len(maskModes) != 0 && maskModes[i] != RawColAllPresent {
			return false
		}
		cur := i
		for depth := 0; ; depth++ {
			if depth > vccMaxRefHoles {
				return false
			}
			cc := &cols[cur]
			if cc.kind != RawStreamCrossDelta && cc.kind != RawStreamCrossFD {
				break
			}
			if len(maskModes) != 0 && maskModes[cur] != RawColAllPresent {
				return false
			}
			refIdx := int(cc.subKind)
			if refIdx >= n || refIdx == cur {
				return false
			}
			if len(maskModes) != 0 && maskModes[refIdx] != RawColAllPresent {
				return false
			}
			ref := &cols[refIdx]
			if cc.rows != ref.rows {
				return false
			}
			if cc.kind == RawStreamCrossDelta {
				isDate := cc.view.data[3]&vccStreamFlagDate != 0
				if isDate {
					if ref.view.kind != compactStreamDate && ref.kind != RawStreamCrossDelta {
						return false
					}
					if ref.kind == RawStreamCrossDelta && ref.view.data[3]&vccStreamFlagDate == 0 {
						return false
					}
				} else {
					if !isVCCIntBaseKind(ref.view.kind) && ref.kind != RawStreamCrossDelta {
						return false
					}
					if ref.kind == RawStreamCrossDelta && ref.view.data[3]&vccStreamFlagDate != 0 {
						return false
					}
				}
			} else {
				refDictCount := int(binary.LittleEndian.Uint16(cc.view.data[2:]))
				if (ref.kind != RawStreamDictionary && ref.kind != RawStreamCrossFD) || int(ref.view.dictCount) != refDictCount {
					return false
				}
			}
			cur = refIdx
		}
	}
	return true
}

// CrossDeltaIsDate reports whether a RawStreamCrossDelta encodes YYYY-MM-DD
// day offsets (true) or bare int64 values (false).
func (r *RawStreamView) CrossDeltaIsDate() bool {
	return r != nil && r.kind == RawStreamCrossDelta && len(r.view.data) >= vccCrossDeltaHdrBytes && r.view.data[3]&vccStreamFlagDate != 0
}

// DecodeCrossDeltaIntsInto reconstructs every row of a RawStreamCrossDelta
// column using SIMD vadd (zero allocs warm) given its already-decoded refVals.
func DecodeCrossDeltaIntsInto(dst []int64, r *RawStreamView, refVals []int64) ([]int64, bool, error) {
	if r == nil || r.kind != RawStreamCrossDelta || len(refVals) < r.rows {
		return nil, false, ErrRawStreamInvalid
	}
	n := r.rows
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	isDate := r.CrossDeltaIsDate()
	if n == 0 {
		return dst, isDate, nil
	}
	if !r.view.decodeCrossDeltaIntsPooled(dst, refVals[:n]) {
		return nil, false, ErrRawStreamInvalid
	}
	return dst, isDate, nil
}

func (view *compactStreamView) decodeCrossDeltaIntsPooled(dst, refVals []int64) bool {
	n := len(dst)
	if n > CompactPrimaryStripeMaxRows {
		return view.decodeCrossDeltaBatchInto(dst, refVals, make([]int64, n))
	}
	buf := vccUnpackPool.Get()
	*buf = (*buf)[:n]
	ok := view.decodeCrossDeltaBatchInto(dst, refVals, *buf)
	vccUnpackPool.Put(buf)
	return ok
}

// DecodeCrossFDCodesInto reconstructs every row's dictionary ID for a
// RawStreamCrossFD column using a single linear exception cursor (zero allocs warm).
func DecodeCrossFDCodesInto(dst []int64, r *RawStreamView, refCodes []int64) ([]int64, error) {
	if r == nil || r.kind != RawStreamCrossFD || len(refCodes) < r.rows || len(r.view.data) < vccCrossFDHdrBytes {
		return nil, ErrRawStreamInvalid
	}
	n := r.rows
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 {
		return dst, nil
	}
	refDictCount := int(binary.LittleEndian.Uint16(r.view.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(r.view.data[4:]))
	mapWidth := int(r.view.data[6])
	if mapWidth != 1 && mapWidth != 2 {
		return nil, ErrRawStreamInvalid
	}
	mapLen := refDictCount * mapWidth
	mapData := r.view.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
	excData := r.view.data[vccCrossFDHdrBytes+mapLen:]
	stride := 2 + mapWidth
	excIdx := 0
	for row := range n {
		if excCount != 0 {
			if bID, hit := vcc1CrossFDExcSeek(excData, excCount, stride, row, &excIdx); hit {
				if bID >= int(r.view.dictCount) {
					return nil, ErrRawStreamInvalid
				}
				dst[row] = int64(bID)
				continue
			}
		}
		aID := refCodes[row]
		if aID < 0 || int(aID) >= refDictCount {
			return nil, ErrRawStreamInvalid
		}
		var bID int
		if mapWidth == 1 {
			bID = int(mapData[aID])
		} else {
			bID = int(binary.LittleEndian.Uint16(mapData[int(aID)*2:]))
		}
		if bID >= int(r.view.dictCount) {
			return nil, ErrRawStreamInvalid
		}
		dst[row] = int64(bID)
	}
	return dst, nil
}

// DecodeCrossFDDictionaryEntries exposes a RawStreamCrossFD column's zero-copy
// dictionary entry slices directly from the wire buffer.
func (r *RawStreamView) DecodeCrossFDDictionaryEntries(dst [][]byte) ([][]byte, error) {
	if r == nil || r.kind != RawStreamCrossFD {
		return nil, ErrRawStreamInvalid
	}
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

// FormatCompactDateAppend appends canonical quoted JSON "YYYY-MM-DD" for day
// offset d into dst with zero allocations.
func FormatCompactDateAppend(dst []byte, d int32) ([]byte, bool) {
	if d < 0 || int64(d) >= int64(compactDaysBeforeYear(10_000)) {
		return dst, false
	}
	return appendCompactDate(dst, d), true
}

// ExtractRawColumnStreams borrows raw validated column streams directly from
// a single-shape, overflow-free, non-union leaf for every path in f. Returns
// ok=false when the leaf cannot take the zero-transcode passthrough lane (multi-
// shape, overflow, union, absent/container path, or unsupported stream kind);
// callers then fall back to VisitColumnBlocks.
func (w *RawStreamWorkspace) ExtractRawColumnStreams(
	view *CompactPrimaryStripeView,
	f *UnifiedProjectionFilter,
) (int, []RawColumnStream, bool) {
	// The previous borrowed page can be released even if this extraction
	// stops before opening any columns or returns a shorter projection.
	w.streams = memlife.ResetSlice(w.streams, columnbatch.MaxBatchCols)
	if view == nil || f == nil || view.shapeCount != 1 || len(view.overflow) != 0 || view.hasUnion || view.rows <= 0 {
		return 0, nil, false
	}
	entry, ok := view.shapeEntry(0)
	if !ok || entry.rows != view.rows {
		return 0, nil, false
	}
	if w.filter != f || !bytes.Equal(w.paths.ends, entry.template.ends) || !bytes.Equal(w.paths.static, entry.template.static) {
		w.filter = f
		w.paths.ends = append(w.paths.ends[:0], entry.template.ends...)
		w.paths.static = append(w.paths.static[:0], entry.template.static...)
		w.paths.paths = columnGrow(w.paths.paths, len(f.resolvers))
		w.paths.ok = resolveColumnPaths(entry.template, f.resolvers, w.paths.paths, w.keys[:0])
		maxHole := -1
		if w.paths.ok {
			for _, p := range w.paths.paths {
				if p.kind != columnPathScalar {
					w.paths.ok = false
					break
				}
				if p.hole > maxHole {
					maxHole = p.hole
				}
			}
		}
		w.paths.views = maxHole + 1
	}
	if !w.paths.ok || w.paths.views > entry.template.holes {
		return 0, nil, false
	}
	w.offsets = columnGrow(w.offsets, w.paths.views)
	w.lens = columnGrow(w.lens, w.paths.views)
	raw := entry.streamRaw
	off := 0
	for h := range w.paths.views {
		st, ok := admittedCompactStream(raw)
		if !ok || int(st.count) != view.rows {
			return 0, nil, false
		}
		w.offsets[h] = off
		w.lens[h] = int(st.encoded)
		off += int(st.encoded)
		raw = raw[st.encoded:]
	}
	var holeToCol [vccMaxRefHoles]int
	for h := range holeToCol {
		holeToCol[h] = -1
	}
	for i, p := range w.paths.paths {
		if p.hole >= 0 && p.hole < vccMaxRefHoles && i < 255 {
			holeToCol[p.hole] = i
		}
	}
	w.streams = columnGrow(w.streams, len(w.paths.paths))
	for i, p := range w.paths.paths {
		s := w.offsets[p.hole]
		n := w.lens[p.hole]
		slice := entry.streamRaw[s : s+n : s+n]
		st, ok := admittedCompactStream(slice)
		if !ok {
			clear(w.streams[:i])
			return 0, nil, false
		}
		w.streams[i], ok = st.rawColumn(slice, p.hole, i, &holeToCol)
		if !ok {
			clear(w.streams[:i])
			return 0, nil, false
		}
	}
	return view.rows, w.streams[:len(w.streams):len(w.streams)], true
}

// rawColumn maps an earlier reference hole to its projected column index.
// Unsupported streams and references outside this projection force fallback.
func (v *compactStreamView) rawColumn(raw []byte, hole, col int, holeToCol *[vccMaxRefHoles]int) (RawColumnStream, bool) {
	var kind RawStreamKind
	var subKind uint8
	if v.kind == compactStreamCrossDelta || v.kind == compactStreamCrossFD {
		if len(v.data) < vccCrossFDHdrBytes {
			return RawColumnStream{}, false
		}
		refHole := int(binary.LittleEndian.Uint16(v.data))
		if refHole >= hole || refHole >= len(holeToCol) {
			return RawColumnStream{}, false
		}
		ref := holeToCol[refHole]
		if ref < 0 || ref >= 255 || ref == col {
			return RawColumnStream{}, false
		}
		kind, subKind = RawStreamCrossDelta, uint8(ref)
		if v.kind == compactStreamCrossFD {
			kind = RawStreamCrossFD
		}
	} else {
		var ok bool
		kind, subKind, ok = v.classifyRaw()
		if !ok {
			return RawColumnStream{}, false
		}
	}
	return RawColumnStream{Kind: kind, SubKind: subKind, Rows: int(v.count), Raw: raw}, true
}

// ExtractRawColumnStreamsByHoles extracts raw validated streams for explicit
// hole indices of shape in view into dst (zero allocs warm).
func ExtractRawColumnStreamsByHoles(
	view *CompactPrimaryStripeView,
	shape int,
	holes []int,
	dst []RawColumnStream,
) ([]RawColumnStream, bool) {
	if view == nil || len(view.overflow) != 0 || view.hasUnion || shape < 0 || shape >= view.shapeCount || len(holes) == 0 {
		return dst[:0], false
	}
	entry, ok := view.shapeEntry(shape)
	if !ok || entry.rows <= 0 {
		return dst[:0], false
	}
	return entry.extractRawColumns(holes, dst, view.shapeCount == 1)
}

func (entry *compactPrimaryShapeView) extractRawColumns(holes []int, dst []RawColumnStream, singleShape bool) ([]RawColumnStream, bool) {
	maxHole := 0
	for _, h := range holes {
		if h < 0 || h >= entry.template.holes {
			return dst[:0], false
		}
		if h > maxHole {
			maxHole = h
		}
	}
	var holeToCol [vccMaxRefHoles]int
	for h := range holeToCol {
		holeToCol[h] = -1
	}
	for i, h := range holes {
		if h >= 0 && h < vccMaxRefHoles && i < 255 {
			holeToCol[h] = i
		}
	}
	dst = columnGrow(dst, len(holes))
	raw := entry.streamRaw
	for h := 0; h <= maxHole; h++ {
		st, ok := admittedCompactStream(raw)
		if !ok || int(st.count) != entry.rows {
			clear(dst)
			return dst[:0], false
		}
		slice := raw[:st.encoded:st.encoded]
		for i, want := range holes {
			if want != h {
				continue
			}
			dst[i], ok = st.rawColumn(slice, h, i, &holeToCol)
			if !ok || dst[i].Kind == RawStreamRankAffine && !singleShape {
				clear(dst)
				return dst[:0], false
			}
		}
		raw = raw[st.encoded:]
	}
	return dst, true
}

// UUIDBytes returns row's raw 16-byte UUID directly without ASCII formatting.
func (r *RawStreamView) UUIDBytes(row int) ([16]byte, bool) {
	var out [16]byte
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralUUID || row < 0 || row >= r.rows {
		return out, false
	}
	copy(out[:], r.st.uuidData[row*16:row*16+16])
	return out, true
}

// IPv4Bytes returns row's raw 4-byte IPv4 address directly without ASCII formatting.
func (r *RawStreamView) IPv4Bytes(row int) ([4]byte, bool) {
	var out [4]byte
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralIP || r.st.ipSize != 4 || row < 0 || row >= r.rows {
		return out, false
	}
	copy(out[:], r.st.ipData[row*4:row*4+4])
	return out, true
}

// DecodeTimestampMicros batch-unpacks a StructuralTimestamp column into PG-epoch
// microseconds (floor(nanos/1000) - pgEpochMicros) without ASCII parsing.
func (r *RawStreamView) DecodeTimestampMicros(dst []int64, pgEpochMicros int64) ([]int64, bool, bool) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralTimestamp {
		return dst[:0], false, false
	}
	st := &r.st
	n := st.rows
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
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
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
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
	state := compactStreamSequentialState{next: -1}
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

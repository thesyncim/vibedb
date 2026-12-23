package storeio

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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
	// (Timestamp, UUID, IP, or FSST). SubKind holds the StructuralKind.
	RawStreamStructural
	// RawStreamPrefixInt carries a bare-integer compactStreamPrefixInt stream.
	RawStreamPrefixInt
	// RawStreamRankAffine carries a bare-integer compactStreamRankAffine stream
	// from a single-shape leaf (where shape ordinal == leaf rank).
	RawStreamRankAffine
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
	if rows < 0 || len(raw) == 0 {
		return ErrRawStreamInvalid
	}
	v, err := openCompactStream(raw)
	if err != nil || v.encoded != len(raw) || v.count != rows {
		return ErrRawStreamInvalid
	}
	switch kind {
	case RawStreamFOR:
		if v.kind != compactStreamFOR || subKind != 0 || v.width >= 64 || len(v.data) < 8 {
			return ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(v.data))
		if base > 0 && uint64(1)<<v.width-1 > uint64(1<<63-1)-uint64(base) {
			return ErrRawStreamInvalid
		}
	case RawStreamDelta:
		if v.kind != compactStreamDelta || subKind != 0 {
			return ErrRawStreamInvalid
		}
	case RawStreamDeltaPack:
		if v.kind != compactStreamDeltaPack || subKind != 0 {
			return ErrRawStreamInvalid
		}
	case RawStreamDictionary:
		if v.kind != compactStreamDictionary || subKind != 0 || v.dictCount <= 0 {
			return ErrRawStreamInvalid
		}
	case RawStreamStructural:
		if v.kind != compactStreamStructural {
			return ErrRawStreamInvalid
		}
		if err := openStructuralColumnInto(&dst.st, v.data, true); err != nil {
			return ErrRawStreamInvalid
		}
		if dst.st.rows != rows || dst.st.kind == StructuralRaw || uint8(dst.st.kind) != subKind {
			return ErrRawStreamInvalid
		}
	case RawStreamPrefixInt:
		if v.kind != compactStreamPrefixInt || subKind != 0 || !barePrefixIntStream(&v) {
			return ErrRawStreamInvalid
		}
	case RawStreamRankAffine:
		if v.kind != compactStreamRankAffine || subKind != 0 || !v.rankAffineIsNumber() || len(v.data) != 18 {
			return ErrRawStreamInvalid
		}
	default:
		return ErrRawStreamInvalid
	}
	dst.kind = kind
	dst.subKind = subKind
	dst.rows = rows
	dst.view = v
	return nil
}

// Clear drops borrowed references into the underlying wire buffer.
func (r *RawStreamView) Clear() {
	r.kind = RawStreamNone
	r.subKind = 0
	r.rows = 0
	r.view = compactStreamView{}
	r.st.raw = nil
	r.st.rawOff = rawOffsetIndex{}
	r.st.rawData = nil
	r.st.tsSuffix = nil
	r.st.tsData = nil
	r.st.uuidCaseBits = nil
	r.st.uuidData = nil
	r.st.ipData = nil
	r.st.fsst.offsets = rawOffsetIndex{}
	r.st.fsst.data = nil
	r.st.alp = ALPView{}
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
		if !varintDeltaInts(dst, r.view.data, r.view.count, 0, 0) {
			return nil, ErrRawStreamInvalid
		}
		return dst, nil
	case RawStreamDeltaPack:
		if !packedDeltaInts(dst, r.view.data, r.view.count, 0, 0) {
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
			if !packedDeltaInts(dst, r.view.data, r.view.count, 0, 2) {
				return nil, ErrRawStreamInvalid
			}
			return dst, nil
		default:
			if !varintDeltaInts(dst, r.view.data, r.view.count, 0, 2) {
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
	dst = slices.Grow(dst[:0], r.view.dictCount)[:r.view.dictCount]
	for id := range r.view.dictCount {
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

// rawStreamClassify maps a validated compactStreamView to its passthrough kind.
func rawStreamClassify(v *compactStreamView) (RawStreamKind, uint8, bool) {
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
		if len(v.data) < structuralHdrLen || v.data[0] != structuralMagic0 || v.data[1] != structuralMagic1 || v.data[2] != structuralVersion {
			return RawStreamNone, 0, false
		}
		sk := StructuralKind(v.data[3])
		if sk == StructuralRaw || sk > StructuralALP {
			return RawStreamNone, 0, false
		}
		return RawStreamStructural, uint8(sk), true
	case compactStreamPrefixInt:
		if !barePrefixIntStream(v) {
			return RawStreamNone, 0, false
		}
		return RawStreamPrefixInt, 0, true
	case compactStreamRankAffine:
		if !v.rankAffineIsNumber() || len(v.data) != 18 {
			return RawStreamNone, 0, false
		}
		return RawStreamRankAffine, 0, true
	default:
		return RawStreamNone, 0, false
	}
}

func barePrefixIntStream(v *compactStreamView) bool {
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

// ExtractRawColumnStreams borrows raw validated column streams directly from
// a single-shape, overflow-free, non-union leaf for every path in f. Returns
// ok=false when the leaf cannot take the zero-transcode passthrough lane (multi-
// shape, overflow, union, absent/container path, or unsupported stream kind);
// callers then fall back to VisitColumnBlocks.
func (w *RawStreamWorkspace) ExtractRawColumnStreams(
	view *CompactPrimaryStripeView,
	f *UnifiedProjectionFilter,
) (int, []RawColumnStream, bool) {
	if view == nil || f == nil || view.shapeCount != 1 || len(view.overflow) != 0 || view.hasUnion || view.rows <= 0 {
		return 0, nil, false
	}
	entry, ok := view.shapeEntry(0)
	if !ok || entry.rows != view.rows {
		return 0, nil, false
	}
	if w.filter != f || !bytesEqual(w.paths.ends, entry.template.ends) || !bytesEqual(w.paths.static, entry.template.static) {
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
		if !ok || st.count != view.rows {
			return 0, nil, false
		}
		w.offsets[h] = off
		w.lens[h] = st.encoded
		off += st.encoded
		raw = raw[st.encoded:]
	}
	w.streams = columnGrow(w.streams, len(w.paths.paths))
	for i, p := range w.paths.paths {
		s := w.offsets[p.hole]
		n := w.lens[p.hole]
		slice := entry.streamRaw[s : s+n : s+n]
		st, ok := admittedCompactStream(slice)
		if !ok {
			return 0, nil, false
		}
		kind, subKind, ok := rawStreamClassify(&st)
		if !ok {
			return 0, nil, false
		}
		w.streams[i] = RawColumnStream{
			Kind:    kind,
			SubKind: subKind,
			Rows:    view.rows,
			Raw:     slice,
		}
	}
	return view.rows, w.streams, true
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
	maxHole := 0
	for _, h := range holes {
		if h < 0 || h >= entry.template.holes {
			return dst[:0], false
		}
		if h > maxHole {
			maxHole = h
		}
	}
	dst = columnGrow(dst, len(holes))
	raw := entry.streamRaw
	for h := 0; h <= maxHole; h++ {
		st, ok := admittedCompactStream(raw)
		if !ok || st.count != entry.rows {
			return dst[:0], false
		}
		slice := raw[:st.encoded:st.encoded]
		for i, want := range holes {
			if want != h {
				continue
			}
			kind, subKind, ok := rawStreamClassify(&st)
			if !ok {
				return dst[:0], false
			}
			if kind == RawStreamRankAffine && view.shapeCount != 1 {
				return dst[:0], false
			}
			dst[i] = RawColumnStream{
				Kind:    kind,
				SubKind: subKind,
				Rows:    entry.rows,
				Raw:     slice,
			}
		}
		raw = raw[st.encoded:]
	}
	return dst, true
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

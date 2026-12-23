package storeio

import (
	"bytes"
	"math/bits"
)

// RawColMaskMode describes the row-presence encoding for a passthrough column.
type RawColMaskMode uint8

const (
	// RawColAllPresent means every row in the shape has a value (no bitmap;
	// RawStream.Rows == shapeRows).
	RawColAllPresent RawColMaskMode = iota
	// RawColMasked means Present is a (shapeRows+7)/8-byte LSB-first presence
	// bitmap whose popcount equals RawStream.Rows (> 0).
	RawColMasked
	// RawColAbsent means no row in the shape has a value (no bitmap, no Raw).
	RawColAbsent
)

// RawMaskedColumnStream carries one validated raw column stream together with
// its optional row-presence bitmap for union-shape or multi-shape leaves.
type RawMaskedColumnStream struct {
	Stream   RawColumnStream
	MaskMode RawColMaskMode
	Present  []byte // non-nil only when MaskMode == RawColMasked
}

// RawMultiShapeBatch holds validated per-shape raw column streams for a
// multi-shape, overflow-free leaf. ShapeCodes packs ShapeWidth bits per row.
type RawMultiShapeBatch struct {
	Rows       int
	Cols       int
	ShapeCount int
	ShapeWidth uint8
	ShapeCodes []byte
	ShapeRows  []int
	// Streams is laid out row-major as [shape * Cols + col].
	Streams []RawMaskedColumnStream
}

// UnionRawStreamWorkspace caches reusable mask buffers and path state across
// leaves so ExtractRawUnionStreams and ExtractRawMultiShapeStreams allocate
// nothing warm.
type UnionRawStreamWorkspace struct {
	streams  []RawMaskedColumnStream
	masks    []byte
	maskEnds []int
	shapeRow []int
	offsets  []int
	lens     []int
	keyBuf   [256]byte
	paths    columnShapePaths
	filter   *UnifiedProjectionFilter
}

// ExtractRawUnionStreams borrows validated raw column streams (plus dense
// presence bitmaps for variable columns) directly from a single-shape union
// leaf (compactShapeUnion) with zero transcoding and zero heap allocations
// warm. Returns ok=false when the leaf is not a single-shape overflow-free
// union, any path is multi-segment, an absent path might live in a sparse KV
// bag, or a column uses an unsupported stream kind.
func (w *UnionRawStreamWorkspace) ExtractRawUnionStreams(
	view *CompactPrimaryStripeView,
	f *UnifiedProjectionFilter,
) (int, []RawMaskedColumnStream, bool) {
	if view == nil || f == nil || view.shapeCount != 1 || len(view.overflow) != 0 || !view.hasUnion || view.rows <= 0 {
		return 0, nil, false
	}
	u, ok := view.unionShapeEntry(0)
	if !ok || u.rows != view.rows {
		return 0, nil, false
	}
	cols := len(f.resolvers)
	w.streams = columnGrow(w.streams, cols)
	w.maskEnds = columnGrow(w.maskEnds, cols)
	w.masks = w.masks[:0]
	maskBytes := (u.rows + 7) / 8
	for i := range cols {
		if len(f.resolvers[i].segments) != 1 {
			return 0, nil, false
		}
		target := f.resolvers[i].segment(0)
		ms, ok := w.extractUnionCol(&u, target, maskBytes)
		if !ok {
			return 0, nil, false
		}
		w.streams[i] = ms
		w.maskEnds[i] = len(w.masks)
	}
	// Re-slice Present after all mask appends so growth cannot invalidate slices.
	prev := 0
	for i := range cols {
		end := w.maskEnds[i]
		if w.streams[i].MaskMode == RawColMasked {
			w.streams[i].Present = w.masks[prev:end:end]
		}
		prev = end
	}
	return u.rows, w.streams, true
}

// extractUnionCol locates target in u's sorted dense columns, validating its
// stream and appending its presence bitmap to w.masks if variable.
func (w *UnionRawStreamWorkspace) extractUnionCol(
	u *compactPrimaryUnionView,
	target []byte,
	maskBytes int,
) (RawMaskedColumnStream, bool) {
	keyCursor := 0
	streamRaw := u.streamRaw
	varIdx := 0
	for col := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			return RawMaskedColumnStream{}, false
		}
		keyCursor = nextKey
		unquoted, valid := unquoteUnionKey(quoted, w.keyBuf[:0])
		if !valid {
			return RawMaskedColumnStream{}, false
		}
		always := u.colAlways(col)
		st, admitted := admittedCompactStream(streamRaw)
		if !admitted {
			return RawMaskedColumnStream{}, false
		}
		slice := streamRaw[:st.encoded:st.encoded]
		streamRaw = streamRaw[st.encoded:]
		cmp := bytes.Compare(unquoted, target)
		if cmp == 0 {
			kind, subKind, ok := rawStreamClassify(&st)
			if !ok || kind == RawStreamRankAffine {
				return RawMaskedColumnStream{}, false
			}
			if always {
				if st.count != u.rows {
					return RawMaskedColumnStream{}, false
				}
				return RawMaskedColumnStream{
					Stream:   RawColumnStream{Kind: kind, SubKind: subKind, Rows: u.rows, Raw: slice},
					MaskMode: RawColAllPresent,
				}, true
			}
			pop := w.appendUnionColMask(u, varIdx, maskBytes)
			if pop <= 0 || st.count != pop {
				return RawMaskedColumnStream{}, false
			}
			return RawMaskedColumnStream{
				Stream:   RawColumnStream{Kind: kind, SubKind: subKind, Rows: pop, Raw: slice},
				MaskMode: RawColMasked,
			}, true
		}
		if cmp > 0 {
			// Keys are strictly sorted; target is absent from dense columns.
			break
		}
		if !always {
			varIdx++
		}
	}
	if u.hasKV {
		// Target might reside in the sparse KV bag; decline cleanly for fallback.
		return RawMaskedColumnStream{}, false
	}
	return RawMaskedColumnStream{MaskMode: RawColAbsent}, true
}

func (w *UnionRawStreamWorkspace) appendUnionColMask(u *compactPrimaryUnionView, varIdx, maskBytes int) int {
	start := len(w.masks)
	if cap(w.masks) < start+maskBytes {
		next := make([]byte, start+maskBytes, (start+maskBytes)*2)
		copy(next, w.masks)
		w.masks = next
	} else {
		w.masks = w.masks[:start+maskBytes]
	}
	dst := w.masks[start : start+maskBytes]
	clear(dst)
	byteOff := varIdx >> 3
	bit := byte(1) << uint(varIdx&7)
	pop := 0
	if u.maskMode == unionMaskRaw {
		stride := u.varMaskBytes
		off := byteOff
		for r := range u.rows {
			if u.maskCodes[off]&bit != 0 {
				dst[r>>3] |= byte(1) << uint(r&7)
				pop++
			}
			off += stride
		}
		return pop
	}
	for r := range u.rows {
		if u.rowMask(r)[byteOff]&bit != 0 {
			dst[r>>3] |= byte(1) << uint(r&7)
			pop++
		}
	}
	return pop
}

// ExtractRawMultiShapeStreams extracts validated per-shape raw column streams
// from a multi-shape, overflow-free leaf (both standard and union shapes) with
// zero transcoding and zero heap allocations warm. Returns ok=false when the
// leaf has overflow, fewer than 2 shapes, container paths, RankAffine streams,
// absent paths in a KV-bearing union shape, or unsupported stream kinds.
func (w *UnionRawStreamWorkspace) ExtractRawMultiShapeStreams(
	view *CompactPrimaryStripeView,
	f *UnifiedProjectionFilter,
) (RawMultiShapeBatch, bool) {
	if view == nil || f == nil || view.shapeCount < 2 || len(view.overflow) != 0 || view.rows <= 0 {
		return RawMultiShapeBatch{}, false
	}
	expectedWidth := bits.Len(uint(view.shapeCount - 1))
	if view.shapeWidth != expectedWidth || expectedWidth > 16 {
		return RawMultiShapeBatch{}, false
	}
	codeBytes := (view.rows*view.shapeWidth + 7) / 8
	if len(view.shapeCodes) < codeBytes {
		return RawMultiShapeBatch{}, false
	}
	cols := len(f.resolvers)
	total := view.shapeCount * cols
	w.shapeRow = columnGrow(w.shapeRow, view.shapeCount)
	w.streams = columnGrow(w.streams, total)
	w.maskEnds = columnGrow(w.maskEnds, total)
	w.masks = w.masks[:0]

	for s := range view.shapeCount {
		base := s * cols
		if view.isUnionShape(s) {
			u, ok := view.unionShapeEntry(s)
			if !ok || u.rows <= 0 {
				return RawMultiShapeBatch{}, false
			}
			w.shapeRow[s] = u.rows
			maskBytes := (u.rows + 7) / 8
			for i := range cols {
				if len(f.resolvers[i].segments) != 1 {
					return RawMultiShapeBatch{}, false
				}
				ms, ok := w.extractUnionCol(&u, f.resolvers[i].segment(0), maskBytes)
				if !ok {
					return RawMultiShapeBatch{}, false
				}
				w.streams[base+i] = ms
				w.maskEnds[base+i] = len(w.masks)
			}
			continue
		}
		entry, ok := view.shapeEntry(s)
		if !ok || entry.rows <= 0 {
			return RawMultiShapeBatch{}, false
		}
		w.shapeRow[s] = entry.rows
		w.paths.paths = columnGrow(w.paths.paths, cols)
		if !resolveColumnPaths(entry.template, f.resolvers, w.paths.paths, w.keyBuf[:0]) {
			return RawMultiShapeBatch{}, false
		}
		maxHole := -1
		for _, p := range w.paths.paths {
			if p.kind == columnPathContainer {
				return RawMultiShapeBatch{}, false
			}
			if p.kind == columnPathScalar && p.hole > maxHole {
				maxHole = p.hole
			}
		}
		views := maxHole + 1
		if views > entry.template.holes {
			return RawMultiShapeBatch{}, false
		}
		w.offsets = columnGrow(w.offsets, views)
		w.lens = columnGrow(w.lens, views)
		raw := entry.streamRaw
		off := 0
		for h := range views {
			st, ok := admittedCompactStream(raw)
			if !ok || st.count != entry.rows {
				return RawMultiShapeBatch{}, false
			}
			w.offsets[h] = off
			w.lens[h] = st.encoded
			off += st.encoded
			raw = raw[st.encoded:]
		}
		for i, p := range w.paths.paths {
			if p.kind == columnPathAbsent {
				w.streams[base+i] = RawMaskedColumnStream{MaskMode: RawColAbsent}
				w.maskEnds[base+i] = len(w.masks)
				continue
			}
			so := w.offsets[p.hole]
			sn := w.lens[p.hole]
			slice := entry.streamRaw[so : so+sn : so+sn]
			st, ok := admittedCompactStream(slice)
			if !ok {
				return RawMultiShapeBatch{}, false
			}
			kind, subKind, ok := rawStreamClassify(&st)
			if !ok || kind == RawStreamRankAffine {
				return RawMultiShapeBatch{}, false
			}
			w.streams[base+i] = RawMaskedColumnStream{
				Stream:   RawColumnStream{Kind: kind, SubKind: subKind, Rows: entry.rows, Raw: slice},
				MaskMode: RawColAllPresent,
			}
			w.maskEnds[base+i] = len(w.masks)
		}
	}
	prev := 0
	for idx := range total {
		end := w.maskEnds[idx]
		if w.streams[idx].MaskMode == RawColMasked {
			w.streams[idx].Present = w.masks[prev:end:end]
		}
		prev = end
	}
	return RawMultiShapeBatch{
		Rows:       view.rows,
		Cols:       cols,
		ShapeCount: view.shapeCount,
		ShapeWidth: uint8(view.shapeWidth),
		ShapeCodes: view.shapeCodes[:codeBytes:codeBytes],
		ShapeRows:  w.shapeRow,
		Streams:    w.streams,
	}, true
}

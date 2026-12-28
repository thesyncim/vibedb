package driver

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	wireFrameMaxRows       = 65536
	wireFrameMaxArenaBytes = 8 << 20
	wireFrameMaxEntries    = 16
)

// vrs1WireFrameEntry stores pre-encoded PGv3 DataRow bytes for every row of an
// immutable TableVRS1Index projection so clean PointPK reads become a single
// append/copy (~5 ns/row, 0 allocs) and live-patched int64 reads only re-encode
// the patched field(s) between immutable pre-encoded column spans.
type vrs1WireFrameEntry struct {
	owner     *durable.TableVRS1Index
	width     int
	projCols  []int
	colKinds  []durable.TypedColumnKind
	colOIDs   []int32
	formats   []int16
	frameOffs []uint32 // len = rowCount + 1
	colOffs   []uint32 // len = rowCount * width; byte offset from row start to col payload length prefix
	frames    []byte
	failed    bool
}

func (e *vrs1WireFrameEntry) matches(idx *durable.TableVRS1Index, projCols []int, colOIDs []int32, formats []int16) bool {
	if e == nil || e.owner != idx || e.width != len(colOIDs) || len(e.projCols) != len(projCols) {
		return false
	}
	for i := range projCols {
		if e.projCols[i] != projCols[i] || e.colOIDs[i] != colOIDs[i] || e.formats[i] != pgDirectFormatFor(formats, i) {
			return false
		}
	}
	return true
}

// encodeRange appends pre-encoded PGv3 DataRow frames for sorted rows
// [lo, hi) into dst in one contiguous copy when the span fits within a single
// buffer, or in chunked contiguous copies across flush calls when larger.
func (e *vrs1WireFrameEntry) encodeRange(
	dst []byte,
	lo, hi int,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if e == nil || lo < 0 || hi <= lo || hi >= len(e.frameOffs) {
		return dst, 0, false, nil
	}
	totalStart := int(e.frameOffs[lo])
	totalEnd := int(e.frameOffs[hi])
	spanLen := totalEnd - totalStart
	if spanLen < 0 || totalEnd > len(e.frames) {
		return dst, 0, false, nil
	}
	if flush == nil || (spanLen <= pgDirectFlushAt && (len(dst)+spanLen <= cap(dst) || cap(dst) < pgDirectFlushAt)) {
		return append(dst, e.frames[totalStart:totalEnd]...), int64(hi - lo), true, nil
	}
	baseLen := len(dst)
	flushedAny := false
	emitted := int64(0)
	cur := lo
	for cur < hi {
		curStart := int(e.frameOffs[cur])
		avail := cap(dst) - len(dst)
		if avail > pgDirectFlushAt {
			avail = pgDirectFlushAt
		}
		rowLen := int(e.frameOffs[cur+1]) - curStart
		if len(dst) > 0 && rowLen > avail {
			if ferr := flush(dst); ferr != nil {
				if !flushedAny {
					return dst[:baseLen], 0, false, ferr
				}
				return dst[:0], emitted, true, ferr
			}
			dst = dst[:0]
			flushedAny = true
			avail = pgDirectFlushAt
		}
		if cap(dst) >= pgDirectFlushAt && len(dst)+rowLen > cap(dst) {
			// Cannot fit even one row inside fixed-cap inline buffer without growing.
			if ferr := flush(dst); ferr != nil {
				if !flushedAny {
					return dst[:baseLen], 0, false, ferr
				}
				return dst[:0], emitted, true, ferr
			}
			dst = dst[:0]
			flushedAny = true
			avail = pgDirectFlushAt
		}
		chunkLimit := curStart + max(avail, rowLen)
		if avail < pgDirectFlushAt && cap(dst) < pgDirectFlushAt {
			chunkLimit = curStart + max(pgDirectFlushAt, rowLen)
		}
		end := cur + 1
		for end < hi && int(e.frameOffs[end+1]) <= chunkLimit {
			end++
		}
		chunkEnd := int(e.frameOffs[end])
		dst = append(dst, e.frames[curStart:chunkEnd]...)
		emitted += int64(end - cur)
		cur = end
	}
	return dst, emitted, true, nil
}

func (e *vrs1WireFrameEntry) encodeRow(dst []byte, row int) ([]byte, bool) {
	if e == nil || row < 0 || row+1 >= len(e.frameOffs) {
		return dst, false
	}
	return append(dst, e.frames[e.frameOffs[row]:e.frameOffs[row+1]]...), true
}

var (
	vrs1WireFrameMu      sync.RWMutex
	vrs1WireFrameBuildMu sync.Mutex
	vrs1WireFrameCache   [wireFrameMaxEntries]*vrs1WireFrameEntry
	vrs1WireFrameLen     int
)

func newVRS1WireFrameFailed(
	idx *durable.TableVRS1Index,
	projCols []int,
	colOIDs []int32,
	formats []int16,
) *vrs1WireFrameEntry {
	width := len(colOIDs)
	resolvedFmts := make([]int16, width)
	for i := range width {
		resolvedFmts[i] = pgDirectFormatFor(formats, i)
	}
	projCopy := make([]int, len(projCols))
	copy(projCopy, projCols)
	oidCopy := make([]int32, width)
	copy(oidCopy, colOIDs)
	return &vrs1WireFrameEntry{
		owner:    idx,
		width:    width,
		projCols: projCopy,
		colOIDs:  oidCopy,
		formats:  resolvedFmts,
		failed:   true,
	}
}

// tryEnsureFactCache warms vc.projCols without blocking siblings behind
// fc.buildMu when another goroutine is already decoding a cold column.
func (vc *stmtVRS1Cache) tryEnsureFactCache(idx *durable.TableVRS1Index) (bool, error) {
	if vc.factCacheOwner == idx && vc.factCache != nil && len(vc.projCols) == len(vc.plan.projCols) {
		return true, nil
	}
	fc := getOrBuildVRS1FactCache(idx)
	n := len(vc.plan.projCols)
	if cap(vc.projCols) < n {
		vc.projCols = make([]vrs1ColBuf, n)
	} else {
		vc.projCols = vc.projCols[:n]
	}
	for i, col := range vc.plan.projCols {
		cb, ok, err := fc.getColTry(col, vc.plan.colKinds[i])
		if err != nil {
			vc.factCacheOwner = nil
			vc.factCache = nil
			clear(vc.projCols)
			return false, err
		}
		if !ok {
			vc.factCacheOwner = nil
			vc.factCache = nil
			clear(vc.projCols)
			return false, nil
		}
		vc.projCols[i] = *cb
	}
	vc.factCache = fc
	vc.factCacheOwner = idx
	vc.densePKChecked = false
	vc.densePK = false
	vc.densePKMin = 0
	vc.densePKCount = 0
	vc.cellOwner = nil
	vc.cellCols = vc.cellCols[:0]
	vc.cellRawArena = vc.cellRawArena[:0]
	vc.cellTextArena = vc.cellTextArena[:0]
	return true, nil
}

func (vc *stmtVRS1Cache) ensureWireFrameEntry(idx *durable.TableVRS1Index, colOIDs []int32, formats []int16) *vrs1WireFrameEntry {
	plan := vc.plan
	if idx == nil || idx.RowCount <= 0 || idx.RowCount > wireFrameMaxRows || len(colOIDs) == 0 || len(colOIDs) != len(plan.projCols) {
		return nil
	}
	if vc.wfOwner == idx && vc.wfEntry.matches(idx, plan.projCols, colOIDs, formats) {
		if vc.wfEntry.failed {
			return nil
		}
		return vc.wfEntry
	}
	// Check shared global cache so 16 connections share one read-only byte arena.
	vrs1WireFrameMu.RLock()
	for i := range vrs1WireFrameLen {
		e := vrs1WireFrameCache[i]
		if e.matches(idx, plan.projCols, colOIDs, formats) {
			vrs1WireFrameMu.RUnlock()
			vc.wfOwner = idx
			vc.wfEntry = e
			if e.failed {
				return nil
			}
			return e
		}
	}
	vrs1WireFrameMu.RUnlock()

	// Singleflight non-blocking build: if another connection is already
	// materializing a shared wire-frame entry, return nil immediately so this
	// caller encodes directly from the cached VRS1 columns without piling up
	// 16 duplicate multi-megabyte builds.
	if !vrs1WireFrameBuildMu.TryLock() {
		return nil
	}
	defer vrs1WireFrameBuildMu.Unlock()
	vrs1WireFrameMu.RLock()
	for i := range vrs1WireFrameLen {
		e := vrs1WireFrameCache[i]
		if e.matches(idx, plan.projCols, colOIDs, formats) {
			vrs1WireFrameMu.RUnlock()
			vc.wfOwner = idx
			vc.wfEntry = e
			if e.failed {
				return nil
			}
			return e
		}
	}
	vrs1WireFrameMu.RUnlock()

	built := buildVRS1WireFrameEntry(idx, vc.projCols, plan.projCols, plan.colKinds, colOIDs, formats)
	if built == nil {
		// Negative-cache deterministic build declines (e.g., >8 MiB arena or
		// unencodable row value) so warm queries never retry and allocate.
		built = newVRS1WireFrameFailed(idx, plan.projCols, colOIDs, formats)
	}
	vrs1WireFrameMu.Lock()
	for i := range vrs1WireFrameLen {
		e := vrs1WireFrameCache[i]
		if e.matches(idx, plan.projCols, colOIDs, formats) {
			vrs1WireFrameMu.Unlock()
			vc.wfOwner = idx
			vc.wfEntry = e
			if e.failed {
				return nil
			}
			return e
		}
	}
	if vrs1WireFrameLen >= wireFrameMaxEntries {
		copy(vrs1WireFrameCache[:], vrs1WireFrameCache[1:])
		vrs1WireFrameCache[wireFrameMaxEntries-1] = built
	} else {
		vrs1WireFrameCache[vrs1WireFrameLen] = built
		vrs1WireFrameLen++
	}
	vrs1WireFrameMu.Unlock()
	vc.wfOwner = idx
	vc.wfEntry = built
	if built.failed {
		return nil
	}
	return built
}

func buildVRS1WireFrameEntry(
	idx *durable.TableVRS1Index,
	cols []vrs1ColBuf,
	projCols []int,
	colKinds []durable.TypedColumnKind,
	colOIDs []int32,
	formats []int16,
) *vrs1WireFrameEntry {
	width := len(colOIDs)
	nRows := idx.RowCount
	if len(cols) != width || len(projCols) != width || len(colKinds) != width {
		return nil
	}
	resolvedFmts := make([]int16, width)
	for i := range width {
		resolvedFmts[i] = pgDirectFormatFor(formats, i)
	}
	frameOffs := make([]uint32, nRows+1)
	colOffs := make([]uint32, nRows*width)
	frames := make([]byte, 0, min(nRows*64, wireFrameMaxArenaBytes))
	for r := range nRows {
		rowStart := len(frames)
		frameOffs[r] = uint32(rowStart)
		var start int
		frames, start = pgv3enc.BeginDataRow(frames, uint16(width))
		colBase := r * width
		for i := range width {
			colOffs[colBase+i] = uint32(len(frames) - rowStart)
			cb := &cols[i]
			if cb.kind == durable.TypedColInvalid || (len(cb.nulls) != 0 && (cb.nulls[r>>3]&(1<<(uint(r)&7))) != 0) {
				frames = pgv3enc.AppendNull(frames)
				continue
			}
			var ok bool
			switch cb.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				frames, ok = appendPGDirectInt64(frames, cb.ints[r], colOIDs[i], resolvedFmts[i])
			case durable.TypedColFloat64:
				frames, ok = appendPGDirectFloat64(frames, cb.floats[r], colOIDs[i], resolvedFmts[i])
			case durable.TypedColBool:
				frames, ok = appendPGDirectBool(frames, cb.bools[r], colOIDs[i], resolvedFmts[i])
			case durable.TypedColText:
				frames, ok = appendPGDirectText(frames, cb.tSpans[r], colOIDs[i], resolvedFmts[i])
			default:
				frames = pgv3enc.AppendNull(frames)
				ok = true
			}
			if !ok {
				return nil
			}
		}
		if len(frames)-start-1 > pgDirectMaxDataRowBytes {
			return nil
		}
		frames = pgv3enc.FinishDataRow(frames, start)
		if len(frames) > wireFrameMaxArenaBytes {
			return nil
		}
	}
	frameOffs[nRows] = uint32(len(frames))
	// Trim spare capacity so the shared arena retains only exact bytes.
	if cap(frames) > len(frames)+len(frames)/8 {
		trimmed := make([]byte, len(frames))
		copy(trimmed, frames)
		frames = trimmed
	}
	projCopy := make([]int, width)
	copy(projCopy, projCols)
	kindCopy := make([]durable.TypedColumnKind, width)
	copy(kindCopy, colKinds)
	oidCopy := make([]int32, width)
	copy(oidCopy, colOIDs)
	return &vrs1WireFrameEntry{
		owner:     idx,
		width:     width,
		projCols:  projCopy,
		colKinds:  kindCopy,
		colOIDs:   oidCopy,
		formats:   resolvedFmts,
		frameOffs: frameOffs,
		colOffs:   colOffs,
		frames:    frames,
	}
}

func encodeVRS1CachedRowDirectPGv3(
	dst []byte,
	cols []vrs1ColBuf,
	row int,
	colOIDs []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(colOIDs)
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		cb := &cols[i]
		if cb.kind == durable.TypedColInvalid {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		var ok bool
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			dst, ok = appendPGDirectInt64(dst, cb.ints[row], oid, fmtCode)
		case durable.TypedColFloat64:
			dst, ok = appendPGDirectFloat64(dst, cb.floats[row], oid, fmtCode)
		case durable.TypedColBool:
			dst, ok = appendPGDirectBool(dst, cb.bools[row], oid, fmtCode)
		case durable.TypedColText:
			dst, ok = appendPGDirectText(dst, cb.tSpans[row], oid, fmtCode)
		default:
			dst = pgv3enc.AppendNull(dst)
			ok = true
		}
		if !ok {
			return dst[:start], false
		}
	}
	rowLen := len(dst) - start - 1
	if rowLen > pgDirectMaxDataRowBytes {
		return dst[:start], false
	}
	return pgv3enc.FinishDataRow(dst, start), true
}

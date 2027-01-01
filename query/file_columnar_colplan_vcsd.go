package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	vcsdMaxParts      = 64
	vcsdMaxGroupAggs  = 8
	vcsdOrderMaxCols  = 16
	vcsdColPlanMinRow = 1024
)

func vcsdParWorkerCount(nRows, want int) int {
	if nRows < 32_768 || want == 1 {
		return 1
	}
	if want <= 0 || (want >= 8 && nRows >= 131_072) {
		want = runtime.GOMAXPROCS(0)
	}
	if want > colPlanMaxParts {
		want = colPlanMaxParts
	}
	maxByRows := nRows / 8192
	if maxByRows < 1 {
		return 1
	}
	if want > maxByRows {
		want = maxByRows
	}
	return max(1, want)
}

func vcsdChunkBounds(nRows, workers, wi int) (start, end int) {
	chunk := ((nRows+workers-1)/workers + 63) &^ 63
	start = wi * chunk
	if start >= nRows {
		return nRows, nRows
	}
	return start, min(start+chunk, nRows)
}

func vcsdPartCount(nRows, workers int) int {
	if workers <= 1 {
		return 1
	}
	switch {
	case nRows >= 524_288:
		return 64
	case nRows >= 131_072:
		return 32
	default:
		return 16
	}
}

func vcsdNextPow2(n int) int {
	if n <= 64 {
		return 64
	}
	return 1 << uint(bits.Len(uint(n-1)))
}

func vcsdViewBytes(sv exprjit.StringView16, arena []byte, buf *[exprjit.StringView16MaxInline]byte) []byte {
	n := int(sv.Len)
	if n > exprjit.StringView16MaxInline {
		off := int(sv.Tail)
		return arena[off : off+n]
	}
	binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
	binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
	return buf[:n]
}

func vcsdMaterializeBytesCell(r *Result, sv exprjit.StringView16, arena []byte, buf *[exprjit.StringView16MaxInline]byte) Cell {
	if sv.Len > exprjit.StringView16MaxInline {
		off := int(sv.Tail)
		return Cell{kind: TypeString, text: byteview.String(arena[off : off+int(sv.Len)])}
	}
	copied := r.fileData.appendBytes(vcsdViewBytes(sv, arena, buf))
	return Cell{kind: TypeString, text: byteview.String(copied)}
}

func vcsdCompareCachedCol(c *vcsdCachedCol, a, b int, dir Direction) int {
	aNull := vcsdIsNullAt(c, a)
	bNull := vcsdIsNullAt(c, b)
	if aNull || bNull {
		return compareOrderedNulls(aNull, bNull, dir)
	}
	var d int
	switch c.colType {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		d = cmp.Compare(c.vals[a], c.vals[b])
	case columnbatch.TypeFloat64:
		d = cmpFloat64PG(c.f64[a], c.f64[b])
	case columnbatch.TypeBool:
		d = cmpBool(c.vals[a] != 0, c.vals[b] != 0)
	case columnbatch.TypeBytes:
		d = vcsdStrViewCompare(c.strViews[a], c.strViews[b], c.strArena)
	}
	return applyOrderDir(d, dir)
}

func vcsdColCellAt(c *vcsdCachedCol, row int, r *Result, inlineBuf *[exprjit.StringView16MaxInline]byte) Cell {
	if vcsdIsNullAt(c, row) {
		return nullCell()
	}
	switch c.colType {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.vals[row])}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(c.vals[row], c.scale, r)
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(c.f64[row])}
	case columnbatch.TypeBool:
		return columnarBoolCell(c.vals[row] != 0)
	case columnbatch.TypeBytes:
		return vcsdMaterializeBytesCell(r, c.strViews[row], c.strArena, inlineBuf)
	default:
		return nullCell()
	}
}

// --- 1. 16-core 2-pass strPrints-partitioned COUNT(DISTINCT bytes) ---

type vcsdDistinctSlot struct {
	print    uint32
	rowPlus1 uint32
}

type colPlanVCSDDistinctState struct {
	col        *vcsdCachedCol
	workers    int
	numParts   int
	partShift  uint
	partMask   uint32
	partRows   []uint32
	partPrints []uint32
	hist       [colPlanMaxParts][vcsdMaxParts]uint32
	partStart  [vcsdMaxParts + 1]uint32
	partOff    [colPlanMaxParts][vcsdMaxParts]uint32
	slots      [vcsdMaxParts][]vcsdDistinctSlot
	distinct   [vcsdMaxParts]int64
}

func (st *colPlanVCSDDistinctState) clearRefs() {
	st.col = nil
	st.workers = 0
	st.numParts = 0
}

func vcsdDistinctHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdDistinct
	c := st.col
	start, end := vcsdChunkBounds(len(c.strPrints), st.workers, wIdx)
	hists := &st.hist[wIdx]
	clear(hists[:st.numParts])
	if start >= end {
		return
	}
	prints := c.strPrints
	shift := st.partShift
	mask := st.partMask
	if !c.hasNulls {
		for _, h := range prints[start:end] {
			hists[((h*0x9e3779b1)>>shift)&mask]++
		}
		return
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		h := prints[r]
		hists[((h*0x9e3779b1)>>shift)&mask]++
	}
}

func vcsdDistinctScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdDistinct
	c := st.col
	start, end := vcsdChunkBounds(len(c.strPrints), st.workers, wIdx)
	if start >= end {
		return
	}
	localOff := st.partOff[wIdx]
	prints := c.strPrints
	partRows := st.partRows
	partPrints := st.partPrints
	shift := st.partShift
	mask := st.partMask
	if !c.hasNulls {
		for r := start; r < end; r++ {
			h := prints[r]
			p := ((h * 0x9e3779b1) >> shift) & mask
			dst := localOff[p]
			partRows[dst] = uint32(r)
			partPrints[dst] = h
			localOff[p] = dst + 1
		}
		return
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		h := prints[r]
		p := ((h * 0x9e3779b1) >> shift) & mask
		dst := localOff[p]
		partRows[dst] = uint32(r)
		partPrints[dst] = h
		localOff[p] = dst + 1
	}
}

func vcsdDistinctDedupFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdDistinct
	c := st.col
	views := c.strViews
	arena := c.strArena
	partRows := st.partRows
	partPrints := st.partPrints
	for p := wIdx; p < st.numParts; p += st.workers {
		lo := st.partStart[p]
		hi := st.partStart[p+1]
		cnt := int(hi - lo)
		if cnt == 0 {
			st.distinct[p] = 0
			continue
		}
		tblCap := vcsdNextPow2(cnt * 2)
		slots := st.slots[p]
		if cap(slots) < tblCap {
			slots = make([]vcsdDistinctSlot, tblCap)
		} else {
			slots = slots[:tblCap]
			clear(slots)
		}
		st.slots[p] = slots
		mask := uint32(tblCap - 1)
		rows := partRows[lo:hi]
		prints := partPrints[lo:hi]
		var dist int64
		for i, h := range prints {
			r := rows[i]
			idx := h & mask
			for {
				sl := slots[idx]
				if sl.rowPlus1 == 0 {
					slots[idx] = vcsdDistinctSlot{print: h, rowPlus1: r + 1}
					dist++
					break
				}
				if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
					break
				}
				idx = (idx + 1) & mask
			}
		}
		st.distinct[p] = dist
	}
}

func tryColumnarCountDistinctBytesVCSD(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
	wantWorkers int,
) (int64, bool, error) {
	if len(snaps) != 1 || len(preds) != 0 {
		return 0, false, nil
	}
	snap := snaps[0]
	if snap == nil {
		return 0, false, nil
	}
	rows := snap.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return 0, false, nil
	}
	c, _, _, _, hit := lookupVCSDStrCols(snap, col, -1)
	if !hit {
		return 0, false, nil
	}
	defer c.release()
	n := int(rows)
	if c.colType != columnbatch.TypeBytes || len(c.strViews) != n || len(c.strPrints) != n {
		return 0, false, nil
	}
	workers := vcsdParWorkerCount(n, wantWorkers)
	sc := e.file.ensureColumnar()
	cp := &sc.colPlan
	st := &cp.vcsdDistinct
	st.col = c
	defer st.clearRefs()

	if workers == 1 {
		tblCap := vcsdNextPow2(n * 2)
		slots := st.slots[0]
		if cap(slots) < tblCap {
			slots = make([]vcsdDistinctSlot, tblCap)
		} else {
			slots = slots[:tblCap]
			clear(slots)
		}
		st.slots[0] = slots
		mask := uint32(tblCap - 1)
		prints := c.strPrints
		views := c.strViews
		arena := c.strArena
		hasNulls := c.hasNulls
		nulls := c.nulls
		var dist int64
		for r := range n {
			if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
				continue
			}
			h := prints[r]
			idx := h & mask
			for {
				sl := slots[idx]
				if sl.rowPlus1 == 0 {
					slots[idx] = vcsdDistinctSlot{print: h, rowPlus1: uint32(r) + 1}
					dist++
					break
				}
				if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
					break
				}
				idx = (idx + 1) & mask
			}
		}
		return dist, true, nil
	}

	numParts := vcsdPartCount(n, workers)
	st.workers = workers
	st.numParts = numParts
	st.partShift = uint(32 - bits.TrailingZeros(uint(numParts)))
	st.partMask = uint32(numParts - 1)

	cp.runParallel(workers, vcsdDistinctHistFn)
	var totalNonNull uint32
	for p := range numParts {
		st.partStart[p] = totalNonNull
		for w := range workers {
			st.partOff[w][p] = totalNonNull
			totalNonNull += st.hist[w][p]
		}
	}
	st.partStart[numParts] = totalNonNull
	if totalNonNull == 0 {
		return 0, true, nil
	}
	need := int(totalNonNull)
	if cap(st.partRows) < need {
		st.partRows = make([]uint32, need)
		st.partPrints = make([]uint32, need)
	} else {
		st.partRows = st.partRows[:need]
		st.partPrints = st.partPrints[:need]
	}
	cp.runParallel(workers, vcsdDistinctScatterFn)
	cp.runParallel(workers, vcsdDistinctDedupFn)

	var total int64
	for p := range numParts {
		total += st.distinct[p]
	}
	return total, true, nil
}

// --- 2. 16-core MIN/MAX(bytes) (+ optional COUNT) ---

type vcsdTextAggColSpec struct {
	isMin   bool
	isMax   bool
	isCount bool
}

type vcsdTextAggOutSpec struct {
	colIdx   int
	kind     aggKind
	countAll bool
}

type vcsdTextAggLocal struct {
	minIdx  int32
	maxIdx  int32
	nonNull int64
}

type colPlanVCSDTextAggState struct {
	colsBuf   [vcsdMaxGroupAggs]*vcsdCachedCol
	specsBuf  [vcsdMaxGroupAggs]vcsdTextAggColSpec
	outsBuf   [vcsdMaxGroupAggs]vcsdTextAggOutSpec
	physBuf   [vcsdMaxGroupAggs]int
	cols      []*vcsdCachedCol
	specs     []vcsdTextAggColSpec
	workers   int
	nRows     int
	nextChunk atomic.Int32
	locals    [colPlanMaxParts][vcsdMaxGroupAggs]vcsdTextAggLocal
	minBuf    [colPlanMaxParts][exprjit.StringView16MaxInline]byte
	maxBuf    [colPlanMaxParts][exprjit.StringView16MaxInline]byte
	rowBuf    [colPlanMaxParts][exprjit.StringView16MaxInline]byte
}

func vcsdCmpBytesFrom(a, b []byte, off int) int {
	la, lb := len(a), len(b)
	if off >= la || off >= lb {
		return cmp.Compare(la, lb)
	}
	n := min(la, lb)
	i := off
	for i+8 <= n {
		wa := binary.BigEndian.Uint64(a[i:])
		wb := binary.BigEndian.Uint64(b[i:])
		if wa != wb {
			if wa < wb {
				return -1
			}
			return 1
		}
		i += 8
	}
	return bytes.Compare(a[i:], b[i:])
}

func vcsdCmpBytesAtWord(a, b []byte, off int) int {
	if len(a) >= off+8 && len(b) >= off+8 {
		return vcsdCmpBytesFrom(a, b, off+8)
	}
	if off >= len(a) || off >= len(b) {
		return cmp.Compare(len(a), len(b))
	}
	return bytes.Compare(a[off:], b[off:])
}

func vcsdTextDiffWord(minB, maxB []byte) (diffOff int, minW, maxW uint64) {
	n := max(len(minB), len(maxB))
	for off := 8; off < n; off += 8 {
		wm := colPlanLoadBE64(minB, off)
		wx := colPlanLoadBE64(maxB, off)
		if wm != wx {
			return off, wm, wx
		}
	}
	return -1, 0, 0
}

func vcsdCopyMinMax(dst *[exprjit.StringView16MaxInline]byte, sv exprjit.StringView16, b []byte) []byte {
	if sv.Len <= exprjit.StringView16MaxInline {
		n := copy(dst[:], b)
		return dst[:n]
	}
	return b
}

func vcsdLoadBE64Inline(b []byte, off int) uint64 {
	if off+8 <= len(b) {
		return binary.BigEndian.Uint64(b[off:])
	}
	return colPlanLoadBE64(b, off)
}

const vcsdTextAggChunkRows = 16384

func vcsdTextAggCmpLE(b, ref []byte, from int) int {
	lb, lr := len(b), len(ref)
	if from > lb || from > lr {
		return cmp.Compare(lb, lr)
	}
	lim := min(lb, lr)
	i := from
	for i+8 <= lim {
		wb := binary.LittleEndian.Uint64(b[i:])
		wr := binary.LittleEndian.Uint64(ref[i:])
		if wb != wr {
			bb := bits.ReverseBytes64(wb)
			br := bits.ReverseBytes64(wr)
			if bb < br {
				return -1
			}
			return 1
		}
		i += 8
	}
	return bytes.Compare(b[i:], ref[i:])
}

func vcsdTextAggScanMinMax(
	views []exprjit.StringView16,
	arena []byte,
	hasNulls bool,
	nulls []uint64,
	start, end int,
	wantMin, wantMax bool,
	minIdx, maxIdx *int32,
	minPfx, maxPfx *uint32,
	minW0, maxW0, minW, maxW *uint64,
	minB, maxB *[]byte,
	diffOff *int,
	minBuf, maxBuf, rowBuf *[exprjit.StringView16MaxInline]byte,
	nn *int64,
) {
	mIdx, xIdx := *minIdx, *maxIdx
	mPfx, xPfx := *minPfx, *maxPfx
	mW0, xW0, mW, xW := *minW0, *maxW0, *minW, *maxW
	mB, xB := *minB, *maxB
	dOff := *diffOff
	cnt := *nn
	r := start
	if mIdx < 0 {
		for ; r < end; r++ {
			if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
				continue
			}
			cnt++
			sv := views[r]
			var b []byte
			if sv.Len > exprjit.StringView16MaxInline {
				off := int(sv.Tail)
				b = arena[off : off+int(sv.Len)]
			} else {
				b = vcsdViewBytes(sv, arena, rowBuf)
			}
			w0 := vcsdLoadBE64Inline(b, 0)
			mIdx, xIdx = int32(r), int32(r)
			mPfx, xPfx = sv.Prefix, sv.Prefix
			mW0, xW0 = w0, w0
			mB = vcsdCopyMinMax(minBuf, sv, b)
			xB = vcsdCopyMinMax(maxBuf, sv, b)
			dOff = -1
			r++
			break
		}
	}
	for ; r < end; r++ {
		if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
			continue
		}
		cnt++
		sv := views[r]
		pfx := sv.Prefix
		if wantMin && wantMax {
			if pfx > mPfx && pfx < xPfx {
				continue
			}
			var b []byte
			var w0 uint64
			if sv.Len > exprjit.StringView16MaxInline {
				off := int(sv.Tail)
				b = arena[off : off+int(sv.Len)]
				w0 = binary.BigEndian.Uint64(b)
			} else {
				b = vcsdViewBytes(sv, arena, rowBuf)
				w0 = colPlanLoadBE64(b, 0)
			}
			if pfx < mPfx {
				mIdx, mPfx, mW0 = int32(r), pfx, w0
				mB = vcsdCopyMinMax(minBuf, sv, b)
				if mW0 == xW0 {
					dOff, mW, xW = vcsdTextDiffWord(mB, xB)
				} else {
					dOff = -1
				}
				continue
			}
			if pfx > xPfx {
				xIdx, xPfx, xW0 = int32(r), pfx, w0
				xB = vcsdCopyMinMax(maxBuf, sv, b)
				if mW0 == xW0 {
					dOff, mW, xW = vcsdTextDiffWord(mB, xB)
				} else {
					dOff = -1
				}
				continue
			}
			if mW0 != xW0 {
				if w0 > mW0 && w0 < xW0 {
					continue
				}
				if w0 < mW0 {
					mIdx, mPfx, mW0 = int32(r), pfx, w0
					mB = vcsdCopyMinMax(minBuf, sv, b)
					dOff = -1
				} else if w0 > xW0 {
					xIdx, xPfx, xW0 = int32(r), pfx, w0
					xB = vcsdCopyMinMax(maxBuf, sv, b)
					dOff = -1
				} else if w0 == mW0 {
					if vcsdCmpBytesAtWord(b, mB, 0) < 0 {
						mIdx, mPfx, mW0 = int32(r), pfx, w0
						mB = vcsdCopyMinMax(minBuf, sv, b)
						dOff = -1
					}
				} else if vcsdCmpBytesAtWord(b, xB, 0) > 0 {
					xIdx, xPfx, xW0 = int32(r), pfx, w0
					xB = vcsdCopyMinMax(maxBuf, sv, b)
					dOff = -1
				}
				continue
			}
			if w0 < mW0 {
				mIdx, mPfx, mW0 = int32(r), pfx, w0
				mB = vcsdCopyMinMax(minBuf, sv, b)
				dOff = -1
				continue
			}
			if w0 > xW0 {
				xIdx, xPfx, xW0 = int32(r), pfx, w0
				xB = vcsdCopyMinMax(maxBuf, sv, b)
				dOff = -1
				continue
			}
			if dOff >= 0 {
				if dOff > 8 {
					matched := true
					for off := 8; off < dOff; off += 8 {
						wb := vcsdLoadBE64Inline(b, off)
						wm := vcsdLoadBE64Inline(mB, off)
						if wb < wm {
							mIdx, mPfx, mW0 = int32(r), pfx, w0
							mB = vcsdCopyMinMax(minBuf, sv, b)
							dOff, mW, xW = vcsdTextDiffWord(mB, xB)
							matched = false
							break
						}
						if wb > wm {
							xIdx, xPfx, xW0 = int32(r), pfx, w0
							xB = vcsdCopyMinMax(maxBuf, sv, b)
							dOff, mW, xW = vcsdTextDiffWord(mB, xB)
							matched = false
							break
						}
					}
					if !matched {
						continue
					}
				}
				wd := vcsdLoadBE64Inline(b, dOff)
				if wd > mW && wd < xW {
					continue
				}
				if wd < mW {
					mIdx, mPfx, mW0 = int32(r), pfx, w0
					mB = vcsdCopyMinMax(minBuf, sv, b)
					dOff, mW, xW = vcsdTextDiffWord(mB, xB)
					continue
				}
				if wd > xW {
					xIdx, xPfx, xW0 = int32(r), pfx, w0
					xB = vcsdCopyMinMax(maxBuf, sv, b)
					dOff, mW, xW = vcsdTextDiffWord(mB, xB)
					continue
				}
				if wd == mW && mW < xW {
					cmpRes := 0
					if dOff+8 <= len(b) && dOff+8 <= len(mB) {
						cmpRes = vcsdTextAggCmpLE(b, mB, dOff+8)
					} else {
						cmpRes = vcsdCmpBytesAtWord(b, mB, dOff)
					}
					if cmpRes < 0 {
						mIdx, mPfx, mW0 = int32(r), pfx, w0
						mB = vcsdCopyMinMax(minBuf, sv, b)
						dOff, mW, xW = vcsdTextDiffWord(mB, xB)
					}
					continue
				}
				if wd == xW && mW < xW {
					cmpRes := 0
					if dOff+8 <= len(b) && dOff+8 <= len(xB) {
						cmpRes = vcsdTextAggCmpLE(b, xB, dOff+8)
					} else {
						cmpRes = vcsdCmpBytesAtWord(b, xB, dOff)
					}
					if cmpRes > 0 {
						xIdx, xPfx, xW0 = int32(r), pfx, w0
						xB = vcsdCopyMinMax(maxBuf, sv, b)
						dOff, mW, xW = vcsdTextDiffWord(mB, xB)
					}
					continue
				}
			}
			if vcsdCmpBytesAtWord(b, mB, 0) < 0 {
				mIdx, mPfx, mW0 = int32(r), pfx, w0
				mB = vcsdCopyMinMax(minBuf, sv, b)
				if mW0 == xW0 {
					dOff, mW, xW = vcsdTextDiffWord(mB, xB)
				} else {
					dOff = -1
				}
			} else if vcsdCmpBytesAtWord(b, xB, 0) > 0 {
				xIdx, xPfx, xW0 = int32(r), pfx, w0
				xB = vcsdCopyMinMax(maxBuf, sv, b)
				if mW0 == xW0 {
					dOff, mW, xW = vcsdTextDiffWord(mB, xB)
				} else {
					dOff = -1
				}
			}
			continue
		}
		if wantMin {
			if pfx > mPfx {
				continue
			}
			b := vcsdViewBytes(sv, arena, rowBuf)
			if pfx < mPfx || vcsdTextAggCmpLE(b, mB, 0) < 0 {
				mIdx, mPfx, mW0 = int32(r), pfx, vcsdLoadBE64Inline(b, 0)
				mB = vcsdCopyMinMax(minBuf, sv, b)
			}
			continue
		}
		if pfx < xPfx {
			continue
		}
		b := vcsdViewBytes(sv, arena, rowBuf)
		if pfx > xPfx || vcsdTextAggCmpLE(b, xB, 0) > 0 {
			xIdx, xPfx, xW0 = int32(r), pfx, vcsdLoadBE64Inline(b, 0)
			xB = vcsdCopyMinMax(maxBuf, sv, b)
		}
	}
	*minIdx, *maxIdx = mIdx, xIdx
	*minPfx, *maxPfx = mPfx, xPfx
	*minW0, *maxW0, *minW, *maxW = mW0, xW0, mW, xW
	*minB, *maxB = mB, xB
	*diffOff = dOff
	*nn = cnt
}

func vcsdTextAggScanFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdTextAgg
	locs := &st.locals[wIdx]
	nRows := st.nRows
	minBuf := &st.minBuf[wIdx]
	maxBuf := &st.maxBuf[wIdx]
	rowBuf := &st.rowBuf[wIdx]
	if len(st.specs) == 1 && (st.specs[0].isMin || st.specs[0].isMax) && st.workers > 1 {
		sp := st.specs[0]
		c := st.cols[0]
		minIdx, maxIdx := int32(-1), int32(-1)
		var minPfx, maxPfx uint32
		var minW0, maxW0, minW, maxW uint64
		var minB, maxB []byte
		diffOff := -1
		var nn int64
		for {
			start := int(st.nextChunk.Add(vcsdTextAggChunkRows) - vcsdTextAggChunkRows)
			if start >= nRows {
				break
			}
			end := min(start+vcsdTextAggChunkRows, nRows)
			vcsdTextAggScanMinMax(
				c.strViews, c.strArena, c.hasNulls, c.nulls,
				start, end, sp.isMin, sp.isMax,
				&minIdx, &maxIdx, &minPfx, &maxPfx, &minW0, &maxW0, &minW, &maxW,
				&minB, &maxB, &diffOff, minBuf, maxBuf, rowBuf, &nn,
			)
		}
		locs[0] = vcsdTextAggLocal{minIdx: minIdx, maxIdx: maxIdx, nonNull: nn}
		return
	}
	start, end := vcsdChunkBounds(nRows, st.workers, wIdx)
	for si, sp := range st.specs {
		locs[si] = vcsdTextAggLocal{minIdx: -1, maxIdx: -1}
		if start >= end {
			continue
		}
		c := st.cols[si]
		if sp.isCount && !sp.isMin && !sp.isMax {
			if !c.hasNulls {
				locs[si].nonNull = int64(end - start)
			} else {
				var cnt int64
				nulls := c.nulls
				for r := start; r < end; r++ {
					if (nulls[r>>6] & (uint64(1) << uint(r&63))) == 0 {
						cnt++
					}
				}
				locs[si].nonNull = cnt
			}
			continue
		}
		minIdx, maxIdx := int32(-1), int32(-1)
		var minPfx, maxPfx uint32
		var minW0, maxW0, minW, maxW uint64
		var minB, maxB []byte
		diffOff := -1
		var nn int64
		vcsdTextAggScanMinMax(
			c.strViews, c.strArena, c.hasNulls, c.nulls,
			start, end, sp.isMin, sp.isMax,
			&minIdx, &maxIdx, &minPfx, &maxPfx, &minW0, &maxW0, &minW, &maxW,
			&minB, &maxB, &diffOff, minBuf, maxBuf, rowBuf, &nn,
		)
		locs[si] = vcsdTextAggLocal{minIdx: minIdx, maxIdx: maxIdx, nonNull: nn}
	}
}

func (p *plan) tryRunColumnarSingleRowTextAggVCSD(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(snaps) != 1 || len(preds) != 0 || hasUnhandled || p.where != nil || len(p.columns) == 0 || len(p.columns) > vcsdMaxGroupAggs {
		return false, nil
	}
	snap := snaps[0]
	if snap == nil {
		return false, nil
	}
	rows := snap.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	if p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}

	cp := &sc.colPlan
	st := &cp.vcsdTextAgg
	physBuf := &st.physBuf
	specsBuf := &st.specsBuf
	outsBuf := &st.outsBuf
	nPhys := 0
	internPhys := func(phys int) (int, bool) {
		for i := range nPhys {
			if physBuf[i] == phys {
				return i, true
			}
		}
		if nPhys >= len(physBuf) {
			return 0, false
		}
		physBuf[nPhys] = phys
		specsBuf[nPhys] = vcsdTextAggColSpec{}
		nPhys++
		return nPhys - 1, true
	}

	for ci, pc := range p.columns {
		switch pc.agg {
		case aggMin, aggMax:
			if pc.num >= 0 || pc.value < 0 || pc.value >= len(sc.valToBatch) {
				return false, nil
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 || slot >= len(projCols) {
				return false, nil
			}
			idx, ok := internPhys(projCols[slot])
			if !ok {
				return false, nil
			}
			if pc.agg == aggMin {
				specsBuf[idx].isMin = true
			} else {
				specsBuf[idx].isMax = true
			}
			outsBuf[ci] = vcsdTextAggOutSpec{colIdx: idx, kind: pc.agg}
		case aggCount:
			if pc.value < 0 {
				outsBuf[ci] = vcsdTextAggOutSpec{kind: aggCount, countAll: true}
				continue
			}
			if pc.value >= len(sc.valToBatch) {
				return false, nil
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 || slot >= len(projCols) {
				return false, nil
			}
			idx, ok := internPhys(projCols[slot])
			if !ok {
				return false, nil
			}
			specsBuf[idx].isCount = true
			outsBuf[ci] = vcsdTextAggOutSpec{colIdx: idx, kind: aggCount}
		default:
			return false, nil
		}
	}
	if nPhys == 0 {
		return false, nil
	}

	cached := st.colsBuf[:nPhys]
	batches, peakRows, hit := lookupVCSDStrColsN(snap, physBuf[:nPhys], cached)
	if !hit {
		clear(cached)
		return false, nil
	}
	defer func() {
		releaseVCSDCols(cached)
		clear(cached)
	}()

	n := int(rows)
	for si, sp := range specsBuf[:nPhys] {
		if sp.isMin || sp.isMax {
			c := cached[si]
			if c.colType != columnbatch.TypeBytes || len(c.strViews) != n {
				return false, nil
			}
		}
	}

	workers := vcsdParWorkerCount(n, stats.Workers)
	st.cols = cached
	st.specs = specsBuf[:nPhys]
	st.workers = workers
	st.nRows = n
	st.nextChunk.Store(0)
	cp.runParallel(workers, vcsdTextAggScanFn)
	st.cols = nil
	st.specs = nil

	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return true, err
	}
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci := range p.columns {
		out := outsBuf[ci]
		if out.kind == aggCount {
			var total int64
			if out.countAll {
				total = int64(n)
			} else {
				for w := range workers {
					total += st.locals[w][out.colIdx].nonNull
				}
			}
			r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(total)}
			continue
		}
		c := cached[out.colIdx]
		isMax := out.kind == aggMax
		best := int32(-1)
		for w := range workers {
			cand := st.locals[w][out.colIdx].minIdx
			if isMax {
				cand = st.locals[w][out.colIdx].maxIdx
			}
			if cand < 0 {
				continue
			}
			if best < 0 {
				best = cand
				continue
			}
			cmpRes := vcsdStrViewCompare(c.strViews[cand], c.strViews[best], c.strArena)
			if (!isMax && cmpRes < 0) || (isMax && cmpRes > 0) {
				best = cand
			}
		}
		if best < 0 {
			r.Columns[ci].Cells[0] = nullCell()
			continue
		}
		sv := c.strViews[best]
		if sv.Len > exprjit.StringView16MaxInline {
			r.pinVCSDCol(c)
		}
		r.Columns[ci].Cells[0] = vcsdMaterializeBytesCell(r, sv, c.strArena, &inlineBuf)
	}
	r.RowCount = 1
	e.finishFileColumnarStats(stats, workers, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}

// --- 3. 16-core GROUP BY bytes (dense nullable low-card + 2-pass high-card) ---

type vcsdGroupAggSpec struct {
	kind   aggKind
	colIdx int // index in cached slice; -1 for COUNT(*)
	typ    columnbatch.ColType
	scale  int8
}

type vcsdGroupSlot struct {
	print    uint32
	rowPlus1 uint32
	count    uint64
}

type vcsdDenseGroupWorker struct {
	counts  [vcsdMaxGroupAggs][]uint64
	i64Vals [vcsdMaxGroupAggs][]int64
	f64Vals [vcsdMaxGroupAggs][]float64
	pres    []uint64
}

func (w *vcsdDenseGroupWorker) ensure(buckets, nAggs int, needPres bool) {
	for ai := range nAggs {
		if cap(w.counts[ai]) < buckets {
			w.counts[ai] = make([]uint64, buckets)
		} else {
			w.counts[ai] = w.counts[ai][:buckets]
		}
		clear(w.counts[ai])
		if cap(w.i64Vals[ai]) < buckets {
			w.i64Vals[ai] = make([]int64, buckets)
		} else {
			w.i64Vals[ai] = w.i64Vals[ai][:buckets]
		}
		clear(w.i64Vals[ai])
		if cap(w.f64Vals[ai]) < buckets {
			w.f64Vals[ai] = make([]float64, buckets)
		} else {
			w.f64Vals[ai] = w.f64Vals[ai][:buckets]
		}
		clear(w.f64Vals[ai])
	}
	if needPres {
		if cap(w.pres) < buckets {
			w.pres = make([]uint64, buckets)
		} else {
			w.pres = w.pres[:buckets]
		}
		clear(w.pres)
	}
}

type colPlanVCSDGroupState struct {
	// Shared metadata
	physBuf       [vcsdMaxGroupAggs]int
	colsBuf       [vcsdMaxGroupAggs]*vcsdCachedCol
	aggsBuf       [vcsdMaxGroupAggs]vcsdGroupAggSpec
	colAggSlotBuf [vcsdMaxGroupAggs]int
	gCol          *vcsdCachedCol
	cols          []*vcsdCachedCol
	aggs          []vcsdGroupAggSpec
	workers       int
	nRows         int
	hasNulls      bool

	// Dense low-cardinality state
	codes    []int32
	views    []exprjit.StringView16
	buckets  int
	codeOff  int
	needPres bool
	fastCS   bool // specialized COUNT(*) + non-null SUM(int64/decimal)
	fastCA   int
	fastSA   int
	denseWk  [colPlanMaxParts]vcsdDenseGroupWorker
	orderBuf []int32

	// High-cardinality 2-pass state
	numParts     int
	partShift    uint
	partMask     uint32
	partRows     []uint32
	partPrints   []uint32
	hist         [colPlanMaxParts][vcsdMaxParts]uint32
	nullCnt      [colPlanMaxParts]uint64
	partStart    [vcsdMaxParts + 1]uint32
	partOff      [colPlanMaxParts][vcsdMaxParts]uint32
	slots        [vcsdMaxParts][]vcsdGroupSlot
	slotAgg      [vcsdMaxParts][vcsdMaxGroupAggs][]int64
	slotAggCnt   [vcsdMaxParts][vcsdMaxGroupAggs][]uint64
	outRows      [vcsdMaxParts][]uint32
	outCnts      [vcsdMaxParts][]uint64
	outAggVals   [vcsdMaxParts][vcsdMaxGroupAggs][]int64
	outAggCnts   [vcsdMaxParts][vcsdMaxGroupAggs][]uint64
	partRowOff   [vcsdMaxParts]int
	partInlOff   [vcsdMaxParts]int
	partInlBytes [vcsdMaxParts]int
	nullAggVal   [vcsdMaxGroupAggs]int64
	nullAggCnt   [vcsdMaxGroupAggs]uint64
	hasAgg       bool
	emitRes      *Result
	emitCols     []planColumn
	emitAggSlot  [vcsdMaxGroupAggs]int
	emitDstInl   []byte
	emitHasNull  bool
}

func (st *colPlanVCSDGroupState) clearRefs() {
	st.gCol = nil
	st.cols = nil
	st.aggs = nil
	st.codes = nil
	st.views = nil
	st.emitRes = nil
	st.emitCols = nil
	st.emitDstInl = nil
}

func vcsdDenseGroupFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	if start >= end {
		return
	}
	wk := &st.denseWk[wIdx]
	codes := st.codes
	codeOff := st.codeOff
	if st.fastCS {
		cnt := wk.counts[st.fastCA]
		sum := wk.i64Vals[st.fastSA]
		vals := st.cols[st.aggs[st.fastSA].colIdx].vals
		for r := start; r < end; r++ {
			b := int(codes[r]) + codeOff
			cnt[b]++
			sum[b] += vals[r]
		}
		copy(wk.counts[st.fastSA], cnt)
		return
	}
	if st.needPres {
		pres := wk.pres
		for r := start; r < end; r++ {
			pres[int(codes[r])+codeOff]++
		}
	}
	for ai, sp := range st.aggs {
		cnt := wk.counts[ai]
		if sp.kind == aggCount && sp.colIdx < 0 {
			for r := start; r < end; r++ {
				cnt[int(codes[r])+codeOff]++
			}
			continue
		}
		c := st.cols[sp.colIdx]
		hasNulls := c.hasNulls
		nulls := c.nulls
		if sp.kind == aggCount {
			for r := start; r < end; r++ {
				if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
					continue
				}
				cnt[int(codes[r])+codeOff]++
			}
			continue
		}
		if sp.typ == columnbatch.TypeFloat64 {
			src := c.f64
			dst := wk.f64Vals[ai]
			switch sp.kind {
			case aggSum:
				for r := start; r < end; r++ {
					if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
						continue
					}
					b := int(codes[r]) + codeOff
					cnt[b]++
					dst[b] += src[r]
				}
			case aggMin:
				for r := start; r < end; r++ {
					if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
						continue
					}
					b := int(codes[r]) + codeOff
					v := src[r]
					if cnt[b] == 0 || v < dst[b] {
						dst[b] = v
					}
					cnt[b]++
				}
			case aggMax:
				for r := start; r < end; r++ {
					if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
						continue
					}
					b := int(codes[r]) + codeOff
					v := src[r]
					if cnt[b] == 0 || v > dst[b] {
						dst[b] = v
					}
					cnt[b]++
				}
			}
			continue
		}
		src := c.vals
		dst := wk.i64Vals[ai]
		switch sp.kind {
		case aggSum:
			for r := start; r < end; r++ {
				if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
					continue
				}
				b := int(codes[r]) + codeOff
				cnt[b]++
				dst[b] += src[r]
			}
		case aggMin:
			for r := start; r < end; r++ {
				if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
					continue
				}
				b := int(codes[r]) + codeOff
				v := src[r]
				if cnt[b] == 0 || v < dst[b] {
					dst[b] = v
				}
				cnt[b]++
			}
		case aggMax:
			for r := start; r < end; r++ {
				if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
					continue
				}
				b := int(codes[r]) + codeOff
				v := src[r]
				if cnt[b] == 0 || v > dst[b] {
					dst[b] = v
				}
				cnt[b]++
			}
		}
	}
}

func (p *plan) runVCSDDenseNullableGroup(
	e *Exec,
	sc *fileColumnarScratch,
	gCol *vcsdCachedCol,
	codes []int32,
	views []exprjit.StringView16,
	hasNulls bool,
	cached []*vcsdCachedCol,
	aggs []vcsdGroupAggSpec,
	colAggSlot []int,
	presenceSlot int,
	anyAggNulls bool,
	stats ExecStats,
	batches uint64,
	peakRows int,
	projLen int,
) (bool, error) {
	n := len(codes)
	nAggs := len(aggs)
	codeOff := 0
	buckets := len(views)
	if hasNulls {
		codeOff = 1
		buckets++
	}
	if buckets == 0 {
		return false, nil
	}
	workers := vcsdParWorkerCount(n, stats.Workers)
	cp := &sc.colPlan
	st := &cp.vcsdGroup
	st.gCol = gCol
	st.cols = cached
	st.aggs = aggs
	st.codes = codes
	st.views = views
	st.hasNulls = hasNulls
	st.codeOff = codeOff
	st.buckets = buckets
	st.workers = workers
	st.nRows = n
	st.needPres = presenceSlot < 0 && anyAggNulls
	st.fastCS = false
	if !st.needPres && nAggs == 2 {
		ca, sa := -1, -1
		for ai, sp := range aggs {
			if sp.kind == aggCount && sp.colIdx < 0 {
				ca = ai
			} else if sp.kind == aggSum && (sp.typ == columnbatch.TypeInt64 || sp.typ == columnbatch.TypeDecimal) && !cached[sp.colIdx].hasNulls {
				sa = ai
			}
		}
		if ca >= 0 && sa >= 0 {
			st.fastCS = true
			st.fastCA = ca
			st.fastSA = sa
		}
	}
	for w := range workers {
		st.denseWk[w].ensure(buckets, nAggs, st.needPres)
	}
	cp.runParallel(workers, vcsdDenseGroupFn)
	st.clearRefs()

	m := mergeVCSDDenseGroupWorkers(st, workers, buckets, aggs)
	order := collectVCSDDenseBuckets(st, m, buckets, presenceSlot, nAggs)
	return p.emitVCSDDenseNullableGroup(e, m, gCol, views, hasNulls, codeOff, aggs, colAggSlot, order, workers, n, stats, batches, peakRows, projLen)
}

func mergeVCSDDenseGroupWorkers(st *colPlanVCSDGroupState, workers, buckets int, aggs []vcsdGroupAggSpec) *vcsdDenseGroupWorker {
	m := &st.denseWk[0]
	for w := 1; w < workers; w++ {
		src := &st.denseWk[w]
		if st.needPres {
			for b := range buckets {
				m.pres[b] += src.pres[b]
			}
		}
		for ai, sp := range aggs {
			mc, scnt := m.counts[ai], src.counts[ai]
			if sp.kind == aggCount {
				for b := range buckets {
					mc[b] += scnt[b]
				}
				continue
			}
			if sp.typ == columnbatch.TypeFloat64 {
				mv, sv := m.f64Vals[ai], src.f64Vals[ai]
				switch sp.kind {
				case aggSum:
					for b := range buckets {
						mc[b] += scnt[b]
						mv[b] += sv[b]
					}
				case aggMin:
					for b := range buckets {
						if scnt[b] > 0 && (mc[b] == 0 || sv[b] < mv[b]) {
							mv[b] = sv[b]
						}
						mc[b] += scnt[b]
					}
				case aggMax:
					for b := range buckets {
						if scnt[b] > 0 && (mc[b] == 0 || sv[b] > mv[b]) {
							mv[b] = sv[b]
						}
						mc[b] += scnt[b]
					}
				}
				continue
			}
			mv, sv := m.i64Vals[ai], src.i64Vals[ai]
			switch sp.kind {
			case aggSum:
				for b := range buckets {
					mc[b] += scnt[b]
					mv[b] += sv[b]
				}
			case aggMin:
				for b := range buckets {
					if scnt[b] > 0 && (mc[b] == 0 || sv[b] < mv[b]) {
						mv[b] = sv[b]
					}
					mc[b] += scnt[b]
				}
			case aggMax:
				for b := range buckets {
					if scnt[b] > 0 && (mc[b] == 0 || sv[b] > mv[b]) {
						mv[b] = sv[b]
					}
					mc[b] += scnt[b]
				}
			}
		}
	}
	return m
}

func collectVCSDDenseBuckets(st *colPlanVCSDGroupState, m *vcsdDenseGroupWorker, buckets, presenceSlot, nAggs int) []int32 {
	order := st.orderBuf[:0]
	for b := range buckets {
		var present bool
		if presenceSlot >= 0 {
			present = m.counts[presenceSlot][b] > 0
		} else if st.needPres {
			present = m.pres[b] > 0
		} else {
			for ai := range nAggs {
				if m.counts[ai][b] > 0 {
					present = true
					break
				}
			}
		}
		if present {
			order = append(order, int32(b))
		}
	}
	st.orderBuf = order
	return order
}

func (p *plan) emitVCSDDenseNullableGroup(
	e *Exec,
	m *vcsdDenseGroupWorker,
	gCol *vcsdCachedCol,
	views []exprjit.StringView16,
	hasNulls bool,
	codeOff int,
	aggs []vcsdGroupAggSpec,
	colAggSlot []int,
	order []int32,
	workers, n int,
	stats ExecStats,
	batches uint64,
	peakRows, projLen int,
) (bool, error) {
	checkOverflow := func(cnt int) bool {
		for ai, sp := range aggs {
			if sp.kind != aggSum || sp.typ != columnbatch.TypeFloat64 {
				continue
			}
			for i := range cnt {
				b := order[i]
				if m.counts[ai][b] > 0 && math.IsInf(m.f64Vals[ai][b], 0) {
					return true
				}
			}
		}
		return false
	}

	postOrdered := len(p.groupPostOrder) > 0
	if postOrdered && checkOverflow(len(order)) {
		return false, nil
	}

	cmpKey := func(a, b int32, dir Direction) int {
		aNull := hasNulls && a == 0
		bNull := hasNulls && b == 0
		if aNull || bNull {
			return compareOrderedNulls(aNull, bNull, dir)
		}
		return applyOrderDir(vcsdStrViewCompare(views[int(a)-codeOff], views[int(b)-codeOff], gCol.strArena), dir)
	}

	start := 0
	outRows := len(order)
	if postOrdered {
		cmpPost := func(a, b int32) int {
			for _, ord := range p.groupPostOrder {
				pc := p.columns[ord.colIdx]
				var c int
				if pc.agg == aggNone {
					c = cmpKey(a, b, ord.dir)
				} else {
					ai := colAggSlot[ord.colIdx]
					sp := aggs[ai]
					var va, vb int64
					if sp.kind != aggCount {
						if sp.typ == columnbatch.TypeFloat64 {
							va = int64(math.Float64bits(m.f64Vals[ai][a]))
							vb = int64(math.Float64bits(m.f64Vals[ai][b]))
						} else {
							va = m.i64Vals[ai][a]
							vb = m.i64Vals[ai][b]
						}
					}
					c = compareVCSDGroupPostAgg(sp.kind, sp.typ, m.counts[ai][a], m.counts[ai][b], va, vb, ord.dir)
				}
				if c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.groupPostHasLimit && p.groupPostOffset <= columnarMaxTopNLimit && p.groupPostLimit <= columnarMaxTopNLimit-p.groupPostOffset {
			if k := p.groupPostOffset + p.groupPostLimit; k > 0 && k < len(order) {
				order = topNFunc(order, k, cmpPost)
			}
		}
		if len(order) > 1 {
			slices.SortFunc(order, cmpPost)
		}
		start = min(p.groupPostOffset, len(order))
		end := len(order)
		if p.groupPostHasLimit && p.groupPostLimit < end-start {
			end = start + p.groupPostLimit
		}
		outRows = end - start
	} else {
		if len(p.order) > 0 && len(order) > 1 {
			slices.SortFunc(order, func(a, b int32) int {
				for _, o := range p.order {
					if c := cmpKey(a, b, o.dir); c != 0 {
						return c
					}
				}
				return cmp.Compare(a, b)
			})
		}
		if p.hasLimit && p.limit < outRows {
			outRows = p.limit
		}
		if checkOverflow(outRows) {
			return false, nil
		}
	}

	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	if postOrdered {
		r.applyGroupPostHeaders(p.groupPostHeaders)
	}
	pinned := false
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		if pc.agg == aggNone {
			for row := range outRows {
				b := order[start+row]
				if hasNulls && b == 0 {
					cells[row] = nullCell()
					continue
				}
				sv := views[int(b)-codeOff]
				if sv.Len > exprjit.StringView16MaxInline && !pinned {
					r.pinVCSDCol(gCol)
					pinned = true
				}
				cells[row] = vcsdMaterializeBytesCell(r, sv, gCol.strArena, &inlineBuf)
			}
			continue
		}
		ai := colAggSlot[ci]
		sp := aggs[ai]
		counts := m.counts[ai]
		if sp.kind == aggCount {
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: counts[order[start+row]]}
			}
			continue
		}
		if sp.typ == columnbatch.TypeFloat64 {
			fv := m.f64Vals[ai]
			for row := range outRows {
				b := order[start+row]
				if counts[b] == 0 {
					cells[row] = nullCell()
				} else {
					cells[row] = Cell{kind: TypeNumber, word: math.Float64bits(fv[b])}
				}
			}
			continue
		}
		iv := m.i64Vals[ai]
		if sp.typ == columnbatch.TypeDecimal {
			for row := range outRows {
				b := order[start+row]
				if counts[b] == 0 {
					cells[row] = nullCell()
				} else {
					cells[row] = columnarDecimalCell(iv[b], sp.scale, r)
				}
			}
			continue
		}
		for row := range outRows {
			b := order[start+row]
			if counts[b] == 0 {
				cells[row] = nullCell()
			} else {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv[b])}
			}
		}
	}
	r.RowCount = outRows
	if postOrdered {
		e.Workspace.setColumnarGroupOrdered(p)
	}
	e.finishFileColumnarStats(stats, workers, projLen, uint64(n), batches, peakRows)
	return true, nil
}

func vcsdGroupHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	c := st.gCol
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	hists := &st.hist[wIdx]
	clear(hists[:st.numParts])
	st.nullCnt[wIdx] = 0
	if start >= end {
		return
	}
	prints := c.strPrints
	shift := st.partShift
	mask := st.partMask
	if !c.hasNulls {
		for _, h := range prints[start:end] {
			hists[((h*0x9e3779b1)>>shift)&mask]++
		}
		return
	}
	nulls := c.nulls
	var nc uint64
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			nc++
			continue
		}
		h := prints[r]
		hists[((h*0x9e3779b1)>>shift)&mask]++
	}
	st.nullCnt[wIdx] = nc
}

func vcsdGroupScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	c := st.gCol
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	if start >= end {
		return
	}
	localOff := st.partOff[wIdx]
	prints := c.strPrints
	partRows := st.partRows
	partPrints := st.partPrints
	shift := st.partShift
	mask := st.partMask
	if !c.hasNulls {
		for r := start; r < end; r++ {
			h := prints[r]
			p := ((h * 0x9e3779b1) >> shift) & mask
			dst := localOff[p]
			partRows[dst] = uint32(r)
			partPrints[dst] = h
			localOff[p] = dst + 1
		}
		return
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		h := prints[r]
		p := ((h * 0x9e3779b1) >> shift) & mask
		dst := localOff[p]
		partRows[dst] = uint32(r)
		partPrints[dst] = h
		localOff[p] = dst + 1
	}
}

func vcsdGroupBuildPartFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	gCol := st.gCol
	views := gCol.strViews
	arena := gCol.strArena
	partRows := st.partRows
	partPrints := st.partPrints
	nAggs := len(st.aggs)
	hasAgg := st.hasAgg
	for p := wIdx; p < st.numParts; p += st.workers {
		lo := st.partStart[p]
		hi := st.partStart[p+1]
		cnt := int(hi - lo)
		if cnt == 0 {
			st.outRows[p] = st.outRows[p][:0]
			st.outCnts[p] = st.outCnts[p][:0]
			st.partInlBytes[p] = 0
			continue
		}
		tblCap := vcsdNextPow2(cnt * 2)
		slots := st.slots[p]
		if cap(slots) < tblCap {
			slots = make([]vcsdGroupSlot, tblCap)
		} else {
			slots = slots[:tblCap]
			clear(slots)
		}
		st.slots[p] = slots
		if hasAgg {
			for ai, sp := range st.aggs {
				if sp.kind == aggCount {
					continue
				}
				av := st.slotAgg[p][ai]
				if cap(av) < tblCap {
					av = make([]int64, tblCap)
				} else {
					av = av[:tblCap]
					clear(av)
				}
				st.slotAgg[p][ai] = av
				ac := st.slotAggCnt[p][ai]
				if cap(ac) < tblCap {
					ac = make([]uint64, tblCap)
				} else {
					ac = ac[:tblCap]
					clear(ac)
				}
				st.slotAggCnt[p][ai] = ac
			}
		}
		mask := uint32(tblCap - 1)
		rows := partRows[lo:hi]
		prints := partPrints[lo:hi]
		outRows := st.outRows[p][:0]
		outCnts := st.outCnts[p][:0]
		inlBytes := 0
		if !hasAgg {
			for i, h := range prints {
				r := rows[i]
				idx := h & mask
				for {
					sl := &slots[idx]
					if sl.rowPlus1 == 0 {
						sl.print = h
						sl.rowPlus1 = r + 1
						sl.count = 1
						outRows = append(outRows, uint32(idx))
						if l := views[r].Len; l <= exprjit.StringView16MaxInline {
							inlBytes += int(l)
						}
						break
					}
					if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
						sl.count++
						break
					}
					idx = (idx + 1) & mask
				}
			}
			// Compact live slots in place into outRows/outCnts.
			if cap(outCnts) < len(outRows) {
				outCnts = make([]uint64, len(outRows))
			} else {
				outCnts = outCnts[:len(outRows)]
			}
			for j, sIdx := range outRows {
				sl := slots[sIdx]
				outRows[j] = sl.rowPlus1 - 1
				outCnts[j] = sl.count
			}
			st.outRows[p] = outRows
			st.outCnts[p] = outCnts
			st.partInlBytes[p] = inlBytes
			continue
		}
		for i, h := range prints {
			r := rows[i]
			ri := int(r)
			idx := h & mask
			for {
				sl := &slots[idx]
				if sl.rowPlus1 == 0 {
					sl.print = h
					sl.rowPlus1 = r + 1
					sl.count = 1
					outRows = append(outRows, uint32(idx))
					if l := views[r].Len; l <= exprjit.StringView16MaxInline {
						inlBytes += int(l)
					}
					break
				}
				if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
					sl.count++
					break
				}
				idx = (idx + 1) & mask
			}
			for ai, sp := range st.aggs {
				if sp.kind == aggCount {
					continue
				}
				ac := st.cols[sp.colIdx]
				if vcsdIsNullAt(ac, ri) {
					continue
				}
				v := ac.vals[ri]
				cPrev := st.slotAggCnt[p][ai][idx]
				switch sp.kind {
				case aggSum:
					st.slotAgg[p][ai][idx] += v
				case aggMin:
					if cPrev == 0 || v < st.slotAgg[p][ai][idx] {
						st.slotAgg[p][ai][idx] = v
					}
				case aggMax:
					if cPrev == 0 || v > st.slotAgg[p][ai][idx] {
						st.slotAgg[p][ai][idx] = v
					}
				}
				st.slotAggCnt[p][ai][idx] = cPrev + 1
			}
		}
		nGroups := len(outRows)
		if cap(outCnts) < nGroups {
			outCnts = make([]uint64, nGroups)
		} else {
			outCnts = outCnts[:nGroups]
		}
		for ai := range nAggs {
			sp := st.aggs[ai]
			if sp.kind == aggCount {
				continue
			}
			if cap(st.outAggVals[p][ai]) < nGroups {
				st.outAggVals[p][ai] = make([]int64, nGroups)
				st.outAggCnts[p][ai] = make([]uint64, nGroups)
			} else {
				st.outAggVals[p][ai] = st.outAggVals[p][ai][:nGroups]
				st.outAggCnts[p][ai] = st.outAggCnts[p][ai][:nGroups]
			}
		}
		for j, sIdx := range outRows {
			sl := slots[sIdx]
			outRows[j] = sl.rowPlus1 - 1
			outCnts[j] = sl.count
			for ai, sp := range st.aggs {
				if sp.kind == aggCount {
					continue
				}
				st.outAggVals[p][ai][j] = st.slotAgg[p][ai][sIdx]
				st.outAggCnts[p][ai][j] = st.slotAggCnt[p][ai][sIdx]
			}
		}
		st.outRows[p] = outRows
		st.outCnts[p] = outCnts
		st.partInlBytes[p] = inlBytes
	}
}

func vcsdGroupEmitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	r := st.emitRes
	gCol := st.gCol
	views := gCol.strViews
	arena := gCol.strArena
	dstInl := st.emitDstInl
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for p := wIdx; p < st.numParts; p += st.workers {
		outRows := st.outRows[p]
		n := len(outRows)
		if n == 0 {
			continue
		}
		rowBase := st.partRowOff[p]
		outCnts := st.outCnts[p]
		for ci, pc := range st.emitCols {
			cells := r.Columns[ci].Cells[rowBase : rowBase+n]
			if pc.agg == aggNone {
				inlAt := st.partInlOff[p]
				for j, row := range outRows {
					sv := views[row]
					if sv.Len > exprjit.StringView16MaxInline {
						off := int(sv.Tail)
						cells[j] = Cell{kind: TypeString, text: byteview.String(arena[off : off+int(sv.Len)])}
						continue
					}
					raw := vcsdViewBytes(sv, arena, &inlineBuf)
					end := inlAt + len(raw)
					copy(dstInl[inlAt:end], raw)
					cells[j] = Cell{kind: TypeString, text: byteview.String(dstInl[inlAt:end:end])}
					inlAt = end
				}
				continue
			}
			ai := st.emitAggSlot[ci]
			sp := st.aggs[ai]
			if sp.kind == aggCount {
				for j, cnt := range outCnts {
					cells[j] = Cell{kind: TypeNumber, flag: cellInteger, word: cnt}
				}
				continue
			}
			av := st.outAggVals[p][ai]
			ac := st.outAggCnts[p][ai]
			if sp.typ == columnbatch.TypeDecimal {
				for j := range n {
					if ac[j] == 0 {
						cells[j] = nullCell()
					} else {
						cells[j] = columnarDecimalCell(av[j], sp.scale, r)
					}
				}
				continue
			}
			for j := range n {
				if ac[j] == 0 {
					cells[j] = nullCell()
				} else {
					cells[j] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(av[j])}
				}
			}
		}
	}
}

func (p *plan) runVCSDHighCardGroup(
	e *Exec,
	sc *fileColumnarScratch,
	gCol *vcsdCachedCol,
	cached []*vcsdCachedCol,
	aggs []vcsdGroupAggSpec,
	colAggSlot []int,
	stats ExecStats,
	batches uint64,
	peakRows int,
	projLen int,
) (bool, error) {
	if len(p.groupPostOrder) != 0 || len(p.order) != 0 || p.hasLimit {
		return false, nil
	}
	n := len(gCol.strViews)
	if len(gCol.strPrints) != n {
		return false, nil
	}
	hasAgg := false
	for _, sp := range aggs {
		switch sp.kind {
		case aggCount:
			if sp.colIdx >= 0 {
				return false, nil
			}
		case aggSum, aggMin, aggMax:
			if sp.typ != columnbatch.TypeInt64 && sp.typ != columnbatch.TypeDecimal {
				return false, nil
			}
			if sp.typ == columnbatch.TypeDecimal {
				return false, nil // decimal formatting allocates or uses fileData
			}
			hasAgg = true
		default:
			return false, nil
		}
	}

	workers := vcsdParWorkerCount(n, stats.Workers)
	numParts := vcsdPartCount(n, workers)
	cp := &sc.colPlan
	st := &cp.vcsdGroup
	st.gCol = gCol
	st.cols = cached
	st.aggs = aggs
	st.workers = workers
	st.nRows = n
	st.numParts = numParts
	st.partShift = uint(32 - bits.TrailingZeros(uint(numParts)))
	st.partMask = uint32(numParts - 1)
	st.hasAgg = hasAgg
	defer st.clearRefs()

	cp.runParallel(workers, vcsdGroupHistFn)
	var totalNonNull uint32
	var totalNulls uint64
	for w := range workers {
		totalNulls += st.nullCnt[w]
	}
	for pt := range numParts {
		st.partStart[pt] = totalNonNull
		for w := range workers {
			st.partOff[w][pt] = totalNonNull
			totalNonNull += st.hist[w][pt]
		}
	}
	st.partStart[numParts] = totalNonNull
	if totalNonNull > 0 {
		need := int(totalNonNull)
		if cap(st.partRows) < need {
			st.partRows = make([]uint32, need)
			st.partPrints = make([]uint32, need)
		} else {
			st.partRows = st.partRows[:need]
			st.partPrints = st.partPrints[:need]
		}
		cp.runParallel(workers, vcsdGroupScatterFn)
		cp.runParallel(workers, vcsdGroupBuildPartFn)
	} else {
		for pt := range numParts {
			st.outRows[pt] = st.outRows[pt][:0]
			st.outCnts[pt] = st.outCnts[pt][:0]
			st.partInlBytes[pt] = 0
		}
	}

	// Compute NULL group aggregates if present.
	if totalNulls > 0 && hasAgg {
		for ai := range len(aggs) {
			st.nullAggVal[ai] = 0
			st.nullAggCnt[ai] = 0
		}
		nulls := gCol.nulls
		for ri := range n {
			if (nulls[ri>>6] & (uint64(1) << uint(ri&63))) == 0 {
				continue
			}
			for ai, sp := range aggs {
				if sp.kind == aggCount {
					continue
				}
				ac := cached[sp.colIdx]
				if vcsdIsNullAt(ac, ri) {
					continue
				}
				v := ac.vals[ri]
				switch sp.kind {
				case aggSum:
					st.nullAggVal[ai] += v
				case aggMin:
					if st.nullAggCnt[ai] == 0 || v < st.nullAggVal[ai] {
						st.nullAggVal[ai] = v
					}
				case aggMax:
					if st.nullAggCnt[ai] == 0 || v > st.nullAggVal[ai] {
						st.nullAggVal[ai] = v
					}
				}
				st.nullAggCnt[ai]++
			}
		}
	}

	totalGroups := 0
	if totalNulls > 0 {
		totalGroups = 1
	}
	totalInline := 0
	for pt := range numParts {
		st.partRowOff[pt] = totalGroups
		st.partInlOff[pt] = totalInline
		totalGroups += len(st.outRows[pt])
		totalInline += st.partInlBytes[pt]
	}

	r := &e.Result
	if err := r.prepare(p, totalGroups); err != nil {
		return true, err
	}
	if totalGroups > 0 {
		r.pinVCSDCol(gCol)
		if totalInline > 0 {
			r.fileData.resetExact(totalInline)
			st.emitDstInl = r.fileData.alloc(totalInline)
		} else {
			st.emitDstInl = nil
		}
		if totalNulls > 0 {
			for ci, pc := range p.columns {
				if pc.agg == aggNone {
					r.Columns[ci].Cells[0] = nullCell()
					continue
				}
				ai := colAggSlot[ci]
				sp := aggs[ai]
				if sp.kind == aggCount {
					r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: totalNulls}
				} else if st.nullAggCnt[ai] == 0 {
					r.Columns[ci].Cells[0] = nullCell()
				} else {
					r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.nullAggVal[ai])}
				}
			}
		}
		st.emitRes = r
		st.emitCols = p.columns
		for ci := range p.columns {
			st.emitAggSlot[ci] = colAggSlot[ci]
		}
		cp.runParallel(workers, vcsdGroupEmitFn)
	}
	r.RowCount = totalGroups
	e.finishFileColumnarStats(stats, workers, projLen, uint64(n), batches, peakRows)
	return true, nil
}

func (p *plan) tryRunColumnarGroupByBytesVCSD(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(p.groupCols) != 1 || p.where != nil || len(p.groupOrders) != 0 || len(p.columns) == 0 || len(p.columns) > vcsdMaxGroupAggs {
		return false, nil
	}
	rows := snapshot.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	gVP := p.groupCols[0]
	if gVP < 0 || gVP >= len(sc.valToBatch) {
		return false, nil
	}
	gSlot := sc.valToBatch[gVP]
	if gSlot < 0 || gSlot >= len(projCols) {
		return false, nil
	}

	st := &sc.colPlan.vcsdGroup
	physBuf := &st.physBuf
	aggsBuf := &st.aggsBuf
	colAggSlotBuf := &st.colAggSlotBuf
	physBuf[0] = projCols[gSlot]
	nPhys := 1
	internPhys := func(phys int) (int, bool) {
		for i := range nPhys {
			if physBuf[i] == phys {
				return i, true
			}
		}
		if nPhys >= len(physBuf) {
			return 0, false
		}
		physBuf[nPhys] = phys
		nPhys++
		return nPhys - 1, true
	}

	nAggs := 0
	presenceSlot := -1
	for ci, pc := range p.columns {
		colAggSlotBuf[ci] = -1
		switch pc.agg {
		case aggNone:
			if pc.slot != 0 {
				return false, nil
			}
		case aggCount:
			if pc.value < 0 {
				if presenceSlot < 0 {
					presenceSlot = nAggs
				}
				aggsBuf[nAggs] = vcsdGroupAggSpec{kind: aggCount, colIdx: -1}
				colAggSlotBuf[ci] = nAggs
				nAggs++
				continue
			}
			if pc.value >= len(sc.valToBatch) {
				return false, nil
			}
			vSlot := sc.valToBatch[pc.value]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false, nil
			}
			idx, ok := internPhys(projCols[vSlot])
			if !ok {
				return false, nil
			}
			aggsBuf[nAggs] = vcsdGroupAggSpec{kind: aggCount, colIdx: idx}
			colAggSlotBuf[ci] = nAggs
			nAggs++
		case aggSum, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(sc.numToBatch) {
				return false, nil
			}
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false, nil
			}
			idx, ok := internPhys(projCols[vSlot])
			if !ok {
				return false, nil
			}
			aggsBuf[nAggs] = vcsdGroupAggSpec{kind: pc.agg, colIdx: idx}
			colAggSlotBuf[ci] = nAggs
			nAggs++
		default:
			return false, nil
		}
	}
	if nAggs == 0 {
		return false, nil
	}

	// Never shadow numeric-only GROUP BY > vcsdCacheMaxRows (e.g., compressed-JIT FOR/ALP).
	if rows > vcsdCacheMaxRows {
		typ, known, bad := vcsdPeekCachedColType(snapshot, physBuf[0], vcsdStrViewCacheMaxRows)
		if bad {
			return false, nil
		}
		if known {
			if typ != columnbatch.TypeBytes {
				return false, nil
			}
		} else {
			isBytes := false
			_ = snapshot.ScanColumnarInto(physBuf[:1], &sc.batch, func(b *columnbatch.Batch) error {
				if b.Rows == 0 {
					return nil
				}
				isBytes = len(b.Cols) > 0 && b.Cols[0].Type == columnbatch.TypeBytes
				return errStopColumnarScan
			})
			if !isBytes {
				return false, nil
			}
		}
	}

	cached := st.colsBuf[:nPhys]
	batches, peakRows, hit := lookupVCSDStrColsN(snapshot, physBuf[:nPhys], cached)
	if !hit {
		clear(cached)
		return false, nil
	}
	defer func() {
		releaseVCSDCols(cached)
		clear(cached)
	}()

	gCol := cached[0]
	n := int(rows)
	if gCol.colType != columnbatch.TypeBytes || len(gCol.strViews) != n {
		return false, nil
	}
	// Preserve existing UUID sidecar optimization on non-null single-key UUID columns.
	if sc.sidecarAt(physBuf[0]) == ColumnarSidecarUUID && !gCol.hasNulls && len(p.groupPostOrder) == 0 {
		return false, nil
	}
	anyAggNulls := false
	for ai := range nAggs {
		idx := aggsBuf[ai].colIdx
		if idx < 0 {
			continue
		}
		c := cached[idx]
		aggsBuf[ai].typ = c.colType
		aggsBuf[ai].scale = c.scale
		if c.hasNulls {
			anyAggNulls = true
		}
		switch aggsBuf[ai].kind {
		case aggSum:
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				if !c.safeSum {
					return false, nil
				}
			case columnbatch.TypeFloat64:
				if c.hasNaN || c.hasInf {
					return false, nil
				}
			default:
				return false, nil
			}
		case aggMin, aggMax:
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			case columnbatch.TypeFloat64:
				if c.hasNaN || c.hasInf {
					return false, nil
				}
			default:
				return false, nil
			}
		}
	}

	if codes, views, hasNulls, ok := gCol.ensureNullableGroupDict(); ok && len(views) <= vcsdDenseGroupCap {
		return p.runVCSDDenseNullableGroup(e, sc, gCol, codes, views, hasNulls, cached, aggsBuf[:nAggs], colAggSlotBuf[:len(p.columns)], presenceSlot, anyAggNulls, stats, batches, peakRows, len(projCols))
	}
	return p.runVCSDHighCardGroup(e, sc, gCol, cached, aggsBuf[:nAggs], colAggSlotBuf[:len(p.columns)], stats, batches, peakRows, len(projCols))
}

// --- 4. 16-core verified-LCP MSD radix ORDER BY bytes ---

const (
	vcsdSplitBits    = 11
	vcsdSplitBuckets = 1 << vcsdSplitBits
)

type colPlanVCSDOrderState struct {
	colsBuf     [vcsdOrderMaxCols]*vcsdCachedCol
	cols        []*vcsdCachedCol
	primCol     *vcsdCachedCol
	orderCols   []int
	orderDirs   []Direction
	projSlots   []int
	workers     int
	nRows       int
	outRows     int
	primDir     Direction
	primDesc    bool
	primDescMsk uint64

	nullCounts     [colPlanMaxParts]int
	nullOffsets    [colPlanMaxParts]int32
	workOffsets    [colPlanMaxParts]int32
	hists          [colPlanMaxParts][vcsdSplitBuckets]int32
	workerOffs     [colPlanMaxParts][vcsdSplitBuckets]int32
	splitCounts    [vcsdSplitBuckets]int32
	splitSrc       []colPlanKeyedRow
	splitDst       []colPlanKeyedRow
	splitLo        int
	splitHi        int
	splitOrigL     int
	splitLcp       int
	splitShift     uint
	splitMask      uint64
	splitBuckets   int
	splitRef       []byte
	splitRefBuf    [exprjit.StringView16MaxInline]byte
	splitFirstWord uint64
	splitVerLcp    atomic.Int32
	splitDiff      atomic.Uint64
	splitHasShort  atomic.Bool
	tasks          []colPlanOrderTask
	nextTask       atomic.Int32

	emitRes    *Result
	emitCols   []planColumn
	emitInlCnt [colPlanMaxParts]int
	emitInlOff [colPlanMaxParts]int
	emitDstInl []byte
	emitHasInl bool
	emitNext   atomic.Int32
}

func (st *colPlanVCSDOrderState) clearRefs() {
	st.cols = nil
	st.primCol = nil
	st.orderCols = nil
	st.orderDirs = nil
	st.projSlots = nil
	st.splitSrc = nil
	st.splitDst = nil
	st.splitRef = nil
	st.emitRes = nil
	st.emitCols = nil
	st.emitDstInl = nil
}

func (st *colPlanVCSDOrderState) compareRows(rowA, rowB uint32, startKey int) int {
	a, b := int(rowA), int(rowB)
	for i := startKey; i < len(st.orderCols); i++ {
		slot := st.orderCols[i]
		if slot < 0 {
			continue
		}
		if c := vcsdCompareCachedCol(st.cols[slot], a, b, st.orderDirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(rowA, rowB)
}

func vcsdSortSmall(st *colPlanVCSDOrderState, items []colPlanKeyedRow, startKey int) {
	if len(items) <= 1 {
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		return st.compareRows(a.row, b.row, startKey)
	})
}

func vcsdSortSmallKeyed(st *colPlanVCSDOrderState, items []colPlanKeyedRow, descMask uint64, noShort bool) {
	if len(items) <= 1 {
		return
	}
	if noShort {
		slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
			if a.key != b.key {
				if a.key < b.key {
					return -1
				}
				return 1
			}
			return st.compareRows(a.row, b.row, 0)
		})
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		if a.key != b.key {
			// Only trust key order when the first differing byte is non-zero
			// after un-XORing descMask (preserves embedded-NUL vs short-string order).
			diff := a.key ^ b.key
			shift := uint(7-bits.LeadingZeros64(diff)/8) * 8
			ba := byte(((a.key ^ descMask) >> shift) & 0xff)
			bb := byte(((b.key ^ descMask) >> shift) & 0xff)
			if ba != 0 && bb != 0 {
				if a.key < b.key {
					return -1
				}
				return 1
			}
		}
		return st.compareRows(a.row, b.row, 0)
	})
}

func vcsdOrderCountNullsFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	c := st.primCol
	nc := 0
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			nc++
		}
	}
	st.nullCounts[wIdx] = nc
}

func vcsdOrderScatterInitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	if start >= end {
		return
	}
	items := cp.items
	nAt := int(st.nullOffsets[wIdx])
	wAt := int(st.workOffsets[wIdx])
	c := st.primCol
	if !c.hasNulls {
		for r := start; r < end; r++ {
			items[wAt] = colPlanKeyedRow{row: uint32(r)}
			wAt++
		}
		return
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			items[nAt] = colPlanKeyedRow{row: uint32(r)}
			nAt++
		} else {
			items[wAt] = colPlanKeyedRow{row: uint32(r)}
			wAt++
		}
	}
}

func vcsdOrderSplitVerifyLcpFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	n := st.splitHi - st.splitLo
	chunk := (n + st.workers - 1) / st.workers
	start := st.splitLo + wIdx*chunk
	end := min(start+chunk, st.splitHi)
	if start >= end {
		return
	}
	origLcp := st.splitOrigL
	cand := int(st.splitVerLcp.Load())
	if cand <= origLcp {
		return
	}
	ref := st.splitRef
	views := st.primCol.strViews
	arena := st.primCol.strArena
	items := st.splitSrc
	descMask := st.primDescMsk
	firstWord := st.splitFirstWord
	shortLim := st.splitLcp + 8
	var orDiff uint64
	hasShort := false
	var buf [exprjit.StringView16MaxInline]byte
	for i := start; i < end && cand > origLcp; i++ {
		b := vcsdViewBytes(views[items[i].row], arena, &buf)
		if l := colPlanCommonPrefixLen(ref[:cand], b, origLcp); l < cand {
			cand = l
			continue
		}
		if cand == st.splitLcp {
			w := colPlanLoadBE64(b, cand) ^ descMask
			items[i].key = w
			orDiff |= w ^ firstWord
			if len(b) <= shortLim {
				hasShort = true
			}
		}
	}
	if cand == st.splitLcp {
		if orDiff != 0 {
			st.splitDiff.Or(orDiff)
		}
		if hasShort {
			st.splitHasShort.Store(true)
		}
	}
	for {
		cur := int(st.splitVerLcp.Load())
		if cand >= cur || st.splitVerLcp.CompareAndSwap(int32(cur), int32(cand)) {
			break
		}
	}
}

func vcsdOrderSplitLoadFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	n := st.splitHi - st.splitLo
	chunk := (n + st.workers - 1) / st.workers
	start := st.splitLo + wIdx*chunk
	end := min(start+chunk, st.splitHi)
	if start >= end {
		return
	}
	lcp := st.splitLcp
	descMask := st.primDescMsk
	views := st.primCol.strViews
	arena := st.primCol.strArena
	items := st.splitSrc
	var buf [exprjit.StringView16MaxInline]byte
	first := colPlanLoadBE64(vcsdViewBytes(views[items[st.splitLo].row], arena, &buf), lcp) ^ descMask
	var orDiff uint64
	hasShort := false
	shortLim := lcp + 8
	for i := start; i < end; i++ {
		b := vcsdViewBytes(views[items[i].row], arena, &buf)
		w := colPlanLoadBE64(b, lcp) ^ descMask
		items[i].key = w
		orDiff |= w ^ first
		if len(b) <= shortLim {
			hasShort = true
		}
	}
	if orDiff != 0 {
		st.splitDiff.Or(orDiff)
	}
	if hasShort {
		st.splitHasShort.Store(true)
	}
}

func vcsdOrderSplitHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	hist := &st.hists[wIdx]
	clear(hist[:st.splitBuckets])
	n := st.splitHi - st.splitLo
	chunk := (n + st.workers - 1) / st.workers
	start := st.splitLo + wIdx*chunk
	end := min(start+chunk, st.splitHi)
	shift := st.splitShift
	mask := st.splitMask
	items := st.splitSrc
	for i := start; i < end; i++ {
		hist[(items[i].key>>shift)&mask]++
	}
}

func vcsdOrderSplitScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	n := st.splitHi - st.splitLo
	chunk := (n + st.workers - 1) / st.workers
	start := st.splitLo + wIdx*chunk
	end := min(start+chunk, st.splitHi)
	if start >= end {
		return
	}
	offs := &st.workerOffs[wIdx]
	shift := st.splitShift
	mask := st.splitMask
	lo := st.splitLo
	src := st.splitSrc
	dst := st.splitDst
	for i := start; i < end; i++ {
		it := src[i]
		b := (it.key >> shift) & mask
		dst[lo+int(offs[b])] = it
		offs[b]++
	}
}

func vcsdSortTextRun(st *colPlanVCSDOrderState, finalOut, spare []colPlanKeyedRow, stack []colPlanTextTask, initTask colPlanTextTask) []colPlanTextTask {
	views := st.primCol.strViews
	arena := st.primCol.strArena
	desc := st.primDesc
	descMask := st.primDescMsk
	var counts [256]int32
	var offsets [256]int32
	var buf [exprjit.StringView16MaxInline]byte

	stack = append(stack[:0], initTask)
	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff, inSpare, noShort := task.lo, task.hi, task.lcp, task.step, task.diff, task.inSpare, task.noShort
		src, dst := finalOut, spare
		if inSpare {
			src, dst = spare, finalOut
		}
		if hi-lo <= 1 {
			if hi-lo == 1 && inSpare {
				finalOut[lo] = spare[lo]
			}
			continue
		}
		if hi-lo < colPlanTextRadixMin {
			if inSpare {
				copy(finalOut[lo:hi], spare[lo:hi])
			}
			if step < 8 {
				vcsdSortSmallKeyed(st, finalOut[lo:hi], descMask, noShort)
			} else {
				vcsdSortSmall(st, finalOut[lo:hi], 0)
			}
			continue
		}
		if step == 8 {
			ref := vcsdViewBytes(views[src[lo].row], arena, &buf)
			var refCopy [exprjit.StringView16MaxInline]byte
			if views[src[lo].row].Len <= exprjit.StringView16MaxInline {
				copy(refCopy[:], ref)
				ref = refCopy[:len(ref)]
			}
			cand := colPlanCommonPrefixLen(ref, vcsdViewBytes(views[src[hi-1].row], arena, &buf), lcp)
			if cand > lcp {
				mid := lo + (hi-lo)/2
				cand = colPlanCommonPrefixLen(ref[:cand], vcsdViewBytes(views[src[mid].row], arena, &buf), lcp)
			}
			origCand := cand
			firstWord := colPlanLoadBE64(ref, origCand) ^ descMask
			src[lo].key = firstWord
			var orDiff uint64
			shortLim := origCand + 8
			hasShort := len(ref) <= shortLim
			for i := lo + 1; i < hi; i++ {
				t := vcsdViewBytes(views[src[i].row], arena, &buf)
				if cand > lcp {
					if l := colPlanCommonPrefixLen(ref[:cand], t, lcp); l < cand {
						cand = l
						continue
					}
				}
				if cand == origCand {
					w := colPlanLoadBE64(t, origCand) ^ descMask
					src[i].key = w
					orDiff |= w ^ firstWord
					if len(t) <= shortLim {
						hasShort = true
					}
				}
			}
			if cand != origCand {
				lcp = cand
				firstWord = colPlanLoadBE64(ref, lcp) ^ descMask
				src[lo].key = firstWord
				orDiff = 0
				shortLim = lcp + 8
				hasShort = len(ref) <= shortLim
				for i := lo + 1; i < hi; i++ {
					t := vcsdViewBytes(views[src[i].row], arena, &buf)
					w := colPlanLoadBE64(t, lcp) ^ descMask
					src[i].key = w
					orDiff |= w ^ firstWord
					if len(t) <= shortLim {
						hasShort = true
					}
				}
			} else {
				lcp = origCand
			}
			noShort = !hasShort
			if orDiff == 0 {
				if !hasShort {
					stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8, inSpare: inSpare})
					continue
				}
				stack = vcsdSplitWordTie(st, finalOut, spare, views, arena, lo, hi, lcp, desc, inSpare, stack, &buf)
				continue
			}
			step = uint8(bits.LeadingZeros64(orDiff) / 8)
			diff = orDiff
		}

		shift := uint(7-step) * 8
		minB, maxB := 255, 0
		for i := lo; i < hi; i++ {
			b := int((src[i].key >> shift) & 0xff)
			if counts[b] == 0 {
				if b < minB {
					minB = b
				}
				if b > maxB {
					maxB = b
				}
			}
			counts[b]++
		}
		nonEmpty := 0
		var at int32
		for b := minB; b <= maxB; b++ {
			c := counts[b]
			if c != 0 {
				nonEmpty++
			}
			offsets[b] = at
			at += c
		}
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		if nonEmpty <= 1 {
			clear(counts[minB : maxB+1])
			if nextStep < 8 {
				stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp, step: nextStep, diff: diff, inSpare: inSpare, noShort: noShort})
			} else {
				stack = vcsdSplitWordTie(st, finalOut, spare, views, arena, lo, hi, lcp, desc, inSpare, stack, &buf)
			}
			continue
		}
		for i := lo; i < hi; i++ {
			b := (src[i].key >> shift) & 0xff
			dst[lo+int(offsets[b])] = src[i]
			offsets[b]++
		}
		childInSpare := !inSpare
		subLo := lo
		var subTasks [256]colPlanTextTask
		nt := 0
		for b := minB; b <= maxB; b++ {
			c := int(counts[b])
			counts[b] = 0
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if c == 1 {
				if childInSpare {
					finalOut[subLo] = spare[subLo]
				}
			} else if nextStep < 8 {
				subTasks[nt] = colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff, inSpare: childInSpare, noShort: noShort}
				nt++
			} else {
				stack = vcsdSplitWordTie(st, finalOut, spare, views, arena, subLo, subHi, lcp, desc, childInSpare, stack, &buf)
			}
			subLo = subHi
		}
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	return stack
}

func vcsdSplitWordTie(
	st *colPlanVCSDOrderState,
	finalOut, spare []colPlanKeyedRow,
	views []exprjit.StringView16,
	arena []byte,
	lo, hi, lcp int,
	desc bool,
	inSpare bool,
	stack []colPlanTextTask,
	buf *[exprjit.StringView16MaxInline]byte,
) []colPlanTextTask {
	src, dst := finalOut, spare
	if inSpare {
		src, dst = spare, finalOut
	}
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := int(views[src[i].row].Len) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8, inSpare: inSpare})
	}
	var at int32
	if !desc {
		for b := 0; b < 10; b++ {
			offsets[b] = at
			at += counts[b]
		}
	} else {
		for b := 9; b >= 0; b-- {
			offsets[b] = at
			at += counts[b]
		}
	}
	for i := lo; i < hi; i++ {
		rem := int(views[src[i].row].Len) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		dst[lo+int(offsets[rem])] = src[i]
		offsets[rem]++
	}
	_ = buf
	childInSpare := !inSpare
	subLo := lo
	if !desc {
		for b := 0; b < 10; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8, inSpare: childInSpare})
			} else {
				if childInSpare {
					copy(finalOut[subLo:subHi], spare[subLo:subHi])
				}
				vcsdSortSmall(st, finalOut[subLo:subHi], 1)
			}
			subLo = subHi
		}
	} else {
		for b := 9; b >= 0; b-- {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if b == 9 {
				stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8, inSpare: childInSpare})
			} else {
				if childInSpare {
					copy(finalOut[subLo:subHi], spare[subLo:subHi])
				}
				vcsdSortSmall(st, finalOut[subLo:subHi], 1)
			}
			subLo = subHi
		}
	}
	return stack
}

func vcsdOrderSortTasksFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	var stackBuf [64]colPlanTextTask
	stack := stackBuf[:0]
	for {
		ti := int(st.nextTask.Add(1)) - 1
		if ti >= len(st.tasks) {
			break
		}
		t := st.tasks[ti]
		stack = vcsdSortTextRun(st, cp.items, cp.spare, stack, colPlanTextTask{
			lo: t.lo, hi: t.hi, lcp: t.lcp, step: t.step, diff: t.diff, inSpare: t.inSpare, noShort: t.noShort,
		})
	}
}

func (cp *colPlanScratch) vcsdSplitOrderTask(t colPlanOrderTask) (lcp int, firstDiffBit, width int, diff uint64, hasShort, ok bool) {
	st := &cp.vcsdOrder
	lo, hi := t.lo, t.hi
	lcp, diff = t.lcp, t.diff
	src, dst := cp.items, cp.spare
	if t.inSpare {
		src, dst = cp.spare, cp.items
	}
	st.splitSrc, st.splitDst = src, dst
	if t.step == 8 {
		views := st.primCol.strViews
		arena := st.primCol.strArena
		var tmpBuf [exprjit.StringView16MaxInline]byte
		ref := vcsdViewBytes(views[src[lo].row], arena, &st.splitRefBuf)
		cand := len(ref)
		stride := max(1, (hi-lo)/64)
		for i := lo + stride; i < hi && cand > lcp; i += stride {
			cand = colPlanCommonPrefixLen(ref[:cand], vcsdViewBytes(views[src[i].row], arena, &tmpBuf), lcp)
		}
		needLoad := true
		if cand > lcp {
			st.splitLo, st.splitHi = lo, hi
			st.splitOrigL, st.splitLcp = lcp, cand
			st.splitRef = ref[:cand]
			st.splitFirstWord = colPlanLoadBE64(ref, cand) ^ st.primDescMsk
			st.splitVerLcp.Store(int32(cand))
			st.splitDiff.Store(0)
			st.splitHasShort.Store(false)
			cp.runParallel(st.workers, vcsdOrderSplitVerifyLcpFn)
			lcp = int(st.splitVerLcp.Load())
			st.splitRef = nil
			needLoad = lcp != cand
		}
		var orDiff uint64
		if needLoad {
			st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
			st.splitDiff.Store(0)
			st.splitHasShort.Store(false)
			cp.runParallel(st.workers, vcsdOrderSplitLoadFn)
		}
		orDiff = st.splitDiff.Load()
		hasShort = st.splitHasShort.Load()
		if orDiff == 0 {
			return lcp, 0, 0, 0, hasShort, false
		}
		diff = orDiff
	} else {
		// Re-splitting a child bucket whose step < 8 already knows diff != 0;
		// be conservative about short strings since splitLoad wasn't rerun.
		hasShort = true
	}
	firstDiffBit = bits.LeadingZeros64(diff)
	width = min(vcsdSplitBits, 64-firstDiffBit)
	nBuckets := 1 << uint(width)
	st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
	st.splitShift = uint(64 - firstDiffBit - width)
	st.splitMask = uint64(nBuckets - 1)
	st.splitBuckets = nBuckets
	cp.runParallel(st.workers, vcsdOrderSplitHistFn)
	return lcp, firstDiffBit, width, diff, hasShort, true
}

func (cp *colPlanScratch) vcsdRunParallelOrderSplits(workLo, workHi, nonNulls, workers int) {
	st := &cp.vcsdOrder
	tasks := st.tasks[:0]
	tasks = append(tasks, colPlanOrderTask{lo: workLo, hi: workHi, lcp: 0, step: 8})
	splitThresh := max(4096, nonNulls/(workers*2))
	maxTasks := min(256, max(64, workers*4))
	for len(tasks) < maxTasks {
		best := -1
		bestLen := splitThresh
		for i := range tasks {
			t := tasks[i]
			if t.hi-t.lo > bestLen {
				bestLen = t.hi - t.lo
				best = i
			}
		}
		if best < 0 {
			break
		}
		t := tasks[best]
		tasks = append(tasks[:best], tasks[best+1:]...)
		lcp, firstDiffBit, width, diff, hasShort, okSplit := cp.vcsdSplitOrderTask(t)
		if !okSplit {
			tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: lcp, step: 8, inSpare: t.inSpare})
			break
		}
		nBuckets := 1 << uint(width)
		clear(st.splitCounts[:nBuckets])
		for b := range nBuckets {
			var sum int32
			for w := range workers {
				sum += st.hists[w][b]
			}
			st.splitCounts[b] = sum
		}
		nonEmpty := 0
		var at int32
		for b := range nBuckets {
			c := st.splitCounts[b]
			if c == 0 {
				continue
			}
			nonEmpty++
			cur := at
			for w := range workers {
				st.workerOffs[w][b] = cur
				cur += st.hists[w][b]
			}
			at = cur
		}
		consumedBits := firstDiffBit + width
		var remMask uint64
		if consumedBits < 64 {
			remMask = (^uint64(0)) >> uint(consumedBits)
		}
		nextDiff := diff & remMask
		nextStep := uint8(consumedBits / 8)
		for nextStep < 8 && (nextDiff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		childLcp := lcp
		if !hasShort {
			if consumedBits >= 64 {
				childLcp = lcp + 8
			} else {
				childLcp = lcp + int(nextStep)
			}
		}
		if nonEmpty <= 1 {
			if nextStep < 8 && nextDiff != 0 {
				tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: lcp, step: nextStep, diff: nextDiff, inSpare: t.inSpare, noShort: !hasShort})
			} else {
				tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: childLcp, step: 8, inSpare: t.inSpare})
			}
			continue
		}
		cp.runParallel(workers, vcsdOrderSplitScatterFn)
		childInSpare := !t.inSpare
		subLo := t.lo
		for b := range nBuckets {
			c := int(st.splitCounts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if c == 1 {
				if childInSpare {
					cp.items[subLo] = cp.spare[subLo]
				}
			} else if c > splitThresh {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: childLcp, step: 8, inSpare: childInSpare})
			} else if nextStep < 8 && nextDiff != 0 {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: nextDiff, inSpare: childInSpare, noShort: !hasShort})
			} else {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: childLcp, step: 8, inSpare: childInSpare})
			}
			subLo = subHi
		}
	}
	slices.SortFunc(tasks, func(a, b colPlanOrderTask) int {
		return cmp.Compare(b.hi-b.lo, a.hi-a.lo)
	})
	st.tasks = tasks
	st.nextTask.Store(0)
	cp.runParallel(workers, vcsdOrderSortTasksFn)
}

func vcsdOrderCountInlineFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	chunk := (st.outRows + st.workers - 1) / st.workers
	start := wIdx * chunk
	end := min(start+chunk, st.outRows)
	if start >= end {
		st.emitInlCnt[wIdx] = 0
		return
	}
	items := cp.items
	total := 0
	for ci := range st.emitCols {
		slot := st.projSlots[ci]
		if slot < 0 {
			continue
		}
		c := st.cols[slot]
		if c.colType != columnbatch.TypeBytes {
			continue
		}
		views := c.strViews
		hasNulls := c.hasNulls
		nulls := c.nulls
		for i := start; i < end; i++ {
			row := int(items[i].row)
			if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
				continue
			}
			if l := views[row].Len; l <= exprjit.StringView16MaxInline {
				total += int(l)
			}
		}
	}
	st.emitInlCnt[wIdx] = total
}

func vcsdOrderEmitRange(st *colPlanVCSDOrderState, items []colPlanKeyedRow, start, end int, inlAt int) {
	r := st.emitRes
	dstInl := st.emitDstInl
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci := range st.emitCols {
		slot := st.projSlots[ci]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for i := start; i < end; i++ {
				cells[i] = nullCell()
			}
			continue
		}
		c := st.cols[slot]
		hasNulls := c.hasNulls
		nulls := c.nulls
		switch c.colType {
		case columnbatch.TypeInt64:
			vals := c.vals
			if !hasNulls {
				for i := start; i < end; i++ {
					cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[items[i].row])}
				}
			} else {
				for i := start; i < end; i++ {
					row := int(items[i].row)
					if (nulls[row>>6] & (uint64(1) << uint(row&63))) != 0 {
						cells[i] = nullCell()
					} else {
						cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[row])}
					}
				}
			}
		case columnbatch.TypeFloat64:
			vals := c.f64
			for i := start; i < end; i++ {
				row := int(items[i].row)
				if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					cells[i] = nullCell()
				} else {
					cells[i] = Cell{kind: TypeNumber, word: math.Float64bits(vals[row])}
				}
			}
		case columnbatch.TypeBool:
			vals := c.vals
			for i := start; i < end; i++ {
				row := int(items[i].row)
				if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					cells[i] = nullCell()
				} else {
					cells[i] = columnarBoolCell(vals[row] != 0)
				}
			}
		case columnbatch.TypeBytes:
			views := c.strViews
			arena := c.strArena
			if !hasNulls {
				for i := start; i < end; i++ {
					sv := views[items[i].row]
					if sv.Len > exprjit.StringView16MaxInline {
						off := int(sv.Tail)
						cells[i] = Cell{kind: TypeString, text: byteview.String(arena[off : off+int(sv.Len)])}
						continue
					}
					raw := vcsdViewBytes(sv, arena, &inlineBuf)
					endAt := inlAt + len(raw)
					copy(dstInl[inlAt:endAt], raw)
					cells[i] = Cell{kind: TypeString, text: byteview.String(dstInl[inlAt:endAt:endAt])}
					inlAt = endAt
				}
			} else {
				for i := start; i < end; i++ {
					row := int(items[i].row)
					if (nulls[row>>6] & (uint64(1) << uint(row&63))) != 0 {
						cells[i] = nullCell()
						continue
					}
					sv := views[row]
					if sv.Len > exprjit.StringView16MaxInline {
						off := int(sv.Tail)
						cells[i] = Cell{kind: TypeString, text: byteview.String(arena[off : off+int(sv.Len)])}
						continue
					}
					raw := vcsdViewBytes(sv, arena, &inlineBuf)
					endAt := inlAt + len(raw)
					copy(dstInl[inlAt:endAt], raw)
					cells[i] = Cell{kind: TypeString, text: byteview.String(dstInl[inlAt:endAt:endAt])}
					inlAt = endAt
				}
			}
		}
	}
}

func vcsdOrderEmitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	items := cp.items
	if !st.emitHasInl && st.workers > 1 {
		for {
			start := int(st.emitNext.Add(vcsdTextAggChunkRows) - vcsdTextAggChunkRows)
			if start >= st.outRows {
				break
			}
			end := min(start+vcsdTextAggChunkRows, st.outRows)
			vcsdOrderEmitRange(st, items, start, end, 0)
		}
		return
	}
	chunk := (st.outRows + st.workers - 1) / st.workers
	start := wIdx * chunk
	end := min(start+chunk, st.outRows)
	if start >= end {
		return
	}
	vcsdOrderEmitRange(st, items, start, end, st.emitInlOff[wIdx])
}

func (p *plan) tryRunColumnarFullOrderVCSD(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(snaps) != 1 || len(preds) != 0 || hasUnhandled || len(p.order) == 0 ||
		len(projCols) == 0 || len(projCols) > vcsdOrderMaxCols {
		return false, nil
	}
	snap := snaps[0]
	if snap == nil {
		return false, nil
	}
	rows := snap.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	orderCols, projSlots := p.fillTopNSlots(sc)
	if len(orderCols) == 0 || orderCols[0] < 0 || orderCols[0] >= len(projCols) {
		return false, nil
	}
	if p.hasLimit && p.limit <= 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}

	cp := &sc.colPlan
	st := &cp.vcsdOrder
	cached := st.colsBuf[:len(projCols)]
	batches, peakRows, hit := lookupVCSDStrColsN(snap, projCols, cached)
	if !hit {
		clear(cached)
		return false, nil
	}
	defer func() {
		releaseVCSDCols(cached)
		clear(cached)
	}()

	n := int(rows)
	primCol := cached[orderCols[0]]
	if primCol.colType != columnbatch.TypeBytes || len(primCol.strViews) != n {
		return false, nil
	}
	for _, slot := range orderCols {
		if slot < 0 {
			continue
		}
		if cached[slot].colType == columnbatch.TypeFloat64 && cached[slot].hasNaN {
			return false, nil
		}
	}
	// Decline Decimal projection on parallel emitter (decimal formatting uses fileData).
	hasBytesCol := false
	hasInlineBytes := false
	for ci := range p.columns {
		slot := projSlots[ci]
		if slot < 0 {
			continue
		}
		t := cached[slot].colType
		if t == columnbatch.TypeDecimal {
			return false, nil
		}
		if t == columnbatch.TypeBytes {
			hasBytesCol = true
			if cached[slot].hasInline {
				hasInlineBytes = true
			}
		}
	}

	var orderDirs []Direction
	if len(p.order) <= len(cp.orderState.orderDirBuf) {
		orderDirs = cp.orderState.orderDirBuf[:len(p.order)]
	} else {
		orderDirs = make([]Direction, len(p.order))
	}
	for i := range p.order {
		orderDirs[i] = p.order[i].dir
	}

	workers := vcsdParWorkerCount(n, stats.Workers)
	if cap(cp.items) < n {
		cp.items = make([]colPlanKeyedRow, n)
	} else {
		cp.items = cp.items[:n]
	}
	if cap(cp.spare) < n {
		cp.spare = make([]colPlanKeyedRow, n)
	} else {
		cp.spare = cp.spare[:n]
	}

	st.cols = cached
	st.primCol = primCol
	st.orderCols = orderCols
	st.orderDirs = orderDirs
	st.projSlots = projSlots
	st.workers = workers
	st.nRows = n
	st.primDir = orderDirs[0]
	st.primDesc = st.primDir.descending()
	st.primDescMsk = 0
	if st.primDesc {
		st.primDescMsk = ^uint64(0)
	}
	defer st.clearRefs()

	totalNulls := 0
	if primCol.hasNulls {
		cp.runParallel(workers, vcsdOrderCountNullsFn)
		for w := range workers {
			totalNulls += st.nullCounts[w]
		}
	} else {
		for w := range workers {
			st.nullCounts[w] = 0
		}
	}
	nonNulls := n - totalNulls
	nullLo, nullHi, workLo, workHi := 0, 0, 0, nonNulls
	if totalNulls > 0 {
		if st.primDir.nullsFirst() {
			nullLo, nullHi = 0, totalNulls
			workLo, workHi = totalNulls, n
		} else {
			workLo, workHi = 0, nonNulls
			nullLo, nullHi = nonNulls, n
		}
	}
	nAt, wAt := int32(nullLo), int32(workLo)
	for w := range workers {
		start, end := vcsdChunkBounds(n, workers, w)
		cnt := max(0, end-start)
		nc := st.nullCounts[w]
		st.nullOffsets[w] = nAt
		st.workOffsets[w] = wAt
		nAt += int32(nc)
		wAt += int32(cnt - nc)
	}
	cp.runParallel(workers, vcsdOrderScatterInitFn)

	if nullHi > nullLo && len(st.orderCols) > 1 {
		vcsdSortSmall(st, cp.items[nullLo:nullHi], 1)
	}
	if workHi-workLo > 1 {
		if workers == 1 {
			var stackBuf [64]colPlanTextTask
			vcsdSortTextRun(st, cp.items, cp.spare, stackBuf[:0], colPlanTextTask{lo: workLo, hi: workHi, lcp: 0, step: 8})
		} else {
			cp.vcsdRunParallelOrderSplits(workLo, workHi, nonNulls, workers)
		}
	}

	outRows := n
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	if outRows > 0 {
		st.outRows = outRows
		st.emitRes = r
		st.emitCols = p.columns
		totalInline := 0
		if hasBytesCol {
			for ci := range p.columns {
				slot := projSlots[ci]
				if slot >= 0 && cached[slot].colType == columnbatch.TypeBytes {
					r.pinVCSDCol(cached[slot])
				}
			}
			if hasInlineBytes {
				cp.runParallel(workers, vcsdOrderCountInlineFn)
				for w := range workers {
					st.emitInlOff[w] = totalInline
					totalInline += st.emitInlCnt[w]
				}
			}
		}
		if totalInline > 0 {
			r.fileData.resetExact(totalInline)
			st.emitDstInl = r.fileData.alloc(totalInline)
		} else {
			st.emitDstInl = nil
		}
		st.emitHasInl = hasInlineBytes
		st.emitNext.Store(0)
		cp.runParallel(workers, vcsdOrderEmitFn)
	}
	r.RowCount = outRows
	stats.ProjectedRows = uint64(outRows)
	e.finishFileColumnarStats(stats, workers, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}

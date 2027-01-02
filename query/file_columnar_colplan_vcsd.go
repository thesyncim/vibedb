package query

import (
	"cmp"
	"encoding/binary"
	"runtime"

	"github.com/thesyncim/vibecodec/columnbatch"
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

func vcsdCopyEmitBytesCell(
	sv exprjit.StringView16,
	arena []byte,
	dstInl []byte,
	inlAt int,
	inlineBuf *[exprjit.StringView16MaxInline]byte,
) (Cell, int) {
	if sv.Len > exprjit.StringView16MaxInline {
		off := int(sv.Tail)
		return Cell{kind: TypeString, text: byteview.String(arena[off : off+int(sv.Len)])}, inlAt
	}
	raw := vcsdViewBytes(sv, arena, inlineBuf)
	end := inlAt + len(raw)
	copy(dstInl[inlAt:end], raw)
	return Cell{kind: TypeString, text: byteview.String(dstInl[inlAt:end:end])}, end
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

func vcsdEnsureSlice[T any](s []T, n int, zero bool) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	s = s[:n]
	if zero {
		clear(s)
	}
	return s
}

func vcsdInternPhys(physBuf []int, nPhys, phys int) (idx, newN int, ok bool) {
	for i := range nPhys {
		if physBuf[i] == phys {
			return i, nPhys, true
		}
	}
	if nPhys >= len(physBuf) {
		return 0, nPhys, false
	}
	physBuf[nPhys] = phys
	return nPhys, nPhys + 1, true
}

func vcsdHashHist(
	prints []uint32,
	hasNulls bool,
	nulls []uint64,
	start, end, numParts int,
	shift uint,
	mask uint32,
	hists *[vcsdMaxParts]uint32,
) uint64 {
	clear(hists[:numParts])
	if start >= end {
		return 0
	}
	if !hasNulls {
		for _, h := range prints[start:end] {
			hists[((h*0x9e3779b1)>>shift)&mask]++
		}
		return 0
	}
	var nc uint64
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			nc++
			continue
		}
		h := prints[r]
		hists[((h*0x9e3779b1)>>shift)&mask]++
	}
	return nc
}

func vcsdHashScatter(
	prints []uint32,
	hasNulls bool,
	nulls []uint64,
	start, end int,
	shift uint,
	mask uint32,
	localOff *[vcsdMaxParts]uint32,
	partRows, partPrints []uint32,
) {
	if start >= end {
		return
	}
	if !hasNulls {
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

func vcsdPrefixPartitions(
	hist *[colPlanMaxParts][vcsdMaxParts]uint32,
	partStart *[vcsdMaxParts + 1]uint32,
	partOff *[colPlanMaxParts][vcsdMaxParts]uint32,
	numParts, workers int,
) uint32 {
	var total uint32
	for p := range numParts {
		partStart[p] = total
		for w := range workers {
			partOff[w][p] = total
			total += hist[w][p]
		}
	}
	partStart[numParts] = total
	return total
}

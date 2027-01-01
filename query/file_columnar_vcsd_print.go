package query

import (
	"bytes"
	"encoding/binary"
	"math"
	"runtime"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	vcsdStrParMinRows  = 131_072
	vcsdStrMaxWorkers  = 16
	vcsdStrMinChunkRow = 32_768
)

type vcsdStrScanMode uint8

const (
	vcsdStrScanEqCount vcsdStrScanMode = iota
	vcsdStrScanEqIndices
	vcsdStrScanPrefixCount
	vcsdStrScanContainsCount
	vcsdStrScanCmpCount
	vcsdStrScanView16Count
	vcsdStrScanView16Indices
)

type vcsdStrScanDispatch struct {
	mode      vcsdStrScanMode
	col       *vcsdCachedCol
	target    []byte
	want      uint32
	tgtPrefix uint32
	tgtTail   uint64
	cmpOp     exprjit.StrView16Op
	cp        *exprjit.CompiledStrView16
	nRows     int
	workers   int
	counts    [vcsdStrMaxWorkers]uint64
	selBufs   [vcsdStrMaxWorkers][]uint32
	errs      [vcsdStrMaxWorkers]error
}

func (d *vcsdStrScanDispatch) clearRefs() {
	d.col = nil
	d.target = nil
	d.cp = nil
	d.nRows = 0
	d.workers = 0
	clear(d.errs[:])
}

func (d *vcsdStrScanDispatch) chunkBounds(wi int) (start, end int) {
	// Keep chunk boundaries 64-row aligned so null bitmaps slice cleanly.
	chunk := ((d.nRows+d.workers-1)/d.workers + 63) &^ 63
	start = wi * chunk
	if start >= d.nRows {
		return d.nRows, d.nRows
	}
	end = min(start+chunk, d.nRows)
	return start, end
}

func (d *vcsdStrScanDispatch) runWorker(wi int) {
	start, end := d.chunkBounds(wi)
	if start >= end {
		d.counts[wi] = 0
		return
	}
	c := d.col
	switch d.mode {
	case vcsdStrScanEqCount:
		d.counts[wi] = evalVCSDStrEqCountRange(c, d.target, d.want, start, end)
	case vcsdStrScanEqIndices:
		n := end - start
		d.selBufs[wi] = growKeepCap(d.selBufs[wi], n)
		cnt := evalVCSDStrEqIndicesRange(c, d.target, d.want, start, end, d.selBufs[wi][:n])
		d.counts[wi] = uint64(cnt)
	case vcsdStrScanPrefixCount:
		d.counts[wi] = evalVCSDStrPrefixCountRange(c, d.target, d.tgtPrefix, d.tgtTail, start, end)
	case vcsdStrScanContainsCount:
		d.counts[wi] = evalVCSDStrContainsCountRange(c, d.target, start, end)
	case vcsdStrScanCmpCount:
		d.counts[wi] = evalVCSDStrCmpCountRange(c, d.cmpOp, d.target, d.tgtPrefix, start, end)
	case vcsdStrScanView16Count:
		in := exprjit.StrView16Input{
			RowCount:  end - start,
			RowBase:   start,
			Col:       c.strViews[start:end],
			Arena:     c.strArena,
			Target:    d.target,
			ColNoNull: !c.hasNulls,
		}
		if c.hasNulls {
			in.Nulls = c.nulls[start>>6 : (end+63)>>6]
		}
		var res exprjit.EvalResult
		if err := d.cp.Eval(&in, &res); err != nil {
			d.errs[wi] = err
			return
		}
		d.counts[wi] = res.Count
	case vcsdStrScanView16Indices:
		n := end - start
		d.selBufs[wi] = growKeepCap(d.selBufs[wi], n)
		in := exprjit.StrView16Input{
			RowCount:   n,
			RowBase:    start,
			Col:        c.strViews[start:end],
			Arena:      c.strArena,
			Target:     d.target,
			ColNoNull:  !c.hasNulls,
			OutIndices: d.selBufs[wi][:n],
		}
		if c.hasNulls {
			in.Nulls = c.nulls[start>>6 : (end+63)>>6]
		}
		var res exprjit.EvalResult
		if err := d.cp.Eval(&in, &res); err != nil {
			d.errs[wi] = err
			return
		}
		d.counts[wi] = res.Count
	}
}

type vcsdStrScanPool struct {
	d      vcsdStrScanDispatch
	wake   []chan struct{}
	runWG  sync.WaitGroup
	exitWG sync.WaitGroup
}

func (p *vcsdStrScanPool) ensureWorkers(n int) {
	for len(p.wake) < n {
		idx := len(p.wake) + 1
		wake := make(chan struct{}, 1)
		p.wake = append(p.wake, wake)
		p.exitWG.Add(1)
		go p.serve(idx, wake)
	}
}

func (p *vcsdStrScanPool) serve(wi int, wake chan struct{}) {
	defer p.exitWG.Done()
	for range wake {
		p.d.runWorker(wi)
		p.runWG.Done()
	}
}

func (p *vcsdStrScanPool) stop() {
	for _, ch := range p.wake {
		close(ch)
	}
	p.exitWG.Wait()
	p.wake = nil
	clear(p.d.selBufs[:])
	p.d.clearRefs()
}

func (p *vcsdStrScanPool) dispatch(workers int) {
	p.d.workers = workers
	p.ensureWorkers(workers - 1)
	p.runWG.Add(workers - 1)
	for i := 0; i < workers-1; i++ {
		p.wake[i] <- struct{}{}
	}
	p.d.runWorker(0)
	p.runWG.Wait()
}

func (s *fileColumnarScratch) ensureStrScanPool() *vcsdStrScanPool {
	if s.strScanPool == nil {
		p := new(vcsdStrScanPool)
		s.strScanPool = p
		s.strScanCleanup = runtime.AddCleanup(s, (*vcsdStrScanPool).stop, p)
		s.strScanHasCleanup = true
	}
	return s.strScanPool
}

func vcsdStrWorkerCount(nRows, want int) int {
	if nRows < vcsdStrParMinRows {
		return 1
	}
	if want <= 0 {
		want = runtime.GOMAXPROCS(0)
	}
	if want > vcsdStrMaxWorkers {
		want = vcsdStrMaxWorkers
	}
	maxByRows := nRows / vcsdStrMinChunkRow
	if maxByRows < 1 {
		return 1
	}
	if want > maxByRows {
		want = maxByRows
	}
	if want < 1 {
		return 1
	}
	return want
}

// vcsdStrPrint computes a deterministic 32-bit fingerprint for a string value.
// Stored densely at 4 bytes/row alongside cached 16-byte StringView16 values,
// it rejects non-matching rows in a single integer compare before touching
// view lengths, prefixes, or out-of-line arena bytes.
func vcsdStrPrint(b []byte) uint32 {
	const (
		prime32 = uint32(0x9e3779b1)
		seed32  = uint32(0x85ebca77)
		prime64 = uint64(0x9e3779b97f4a7c15)
	)
	n := len(b)
	h := uint64(uint32(n)*prime32 ^ seed32)
	for len(b) >= 8 {
		h ^= binary.LittleEndian.Uint64(b) * prime64
		h = (h << 31) | (h >> 33)
		h *= 0xbf58476d1ce4e5b9
		b = b[8:]
	}
	if len(b) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b)) * prime64
		b = b[4:]
	}
	for _, c := range b {
		h = (h ^ uint64(c)) * 0x100000001b3
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return uint32(h ^ (h >> 32))
}

func vcsdStrViewEquals(sv exprjit.StringView16, arena, target []byte) bool {
	n := len(target)
	if int(sv.Len) != n {
		return false
	}
	if n == 0 {
		return true
	}
	if n <= exprjit.StringView16MaxInline {
		var buf [exprjit.StringView16MaxInline]byte
		binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
		binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
		return bytes.Equal(buf[:n], target)
	}
	if sv.Prefix != binary.BigEndian.Uint32(target[0:4]) {
		return false
	}
	off := sv.Tail
	arenaLen := uint64(len(arena))
	if off > arenaLen || uint64(n) > arenaLen-off {
		return false
	}
	return bytes.Equal(arena[off:off+uint64(n)], target)
}

func evalVCSDStrEqCount(c *vcsdCachedCol, target []byte) uint64 {
	n := len(c.strPrints)
	if n == 0 || len(c.strViews) != n {
		return 0
	}
	return evalVCSDStrEqCountRange(c, target, vcsdStrPrint(target), 0, n)
}

func evalVCSDStrEqCountRange(c *vcsdCachedCol, target []byte, want uint32, start, end int) uint64 {
	prints := c.strPrints
	views := c.strViews
	arena := c.strArena
	var count uint64
	if !c.hasNulls {
		for r := start; r < end; r++ {
			if prints[r] == want && vcsdStrViewEquals(views[r], arena, target) {
				count++
			}
		}
		return count
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if prints[r] != want {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		if vcsdStrViewEquals(views[r], arena, target) {
			count++
		}
	}
	return count
}

func evalVCSDStrEqCountPar(sc *fileColumnarScratch, c *vcsdCachedCol, target []byte, workers int) uint64 {
	n := len(c.strPrints)
	if n == 0 || len(c.strViews) != n {
		return 0
	}
	want := vcsdStrPrint(target)
	nw := vcsdStrWorkerCount(n, workers)
	if sc == nil || nw <= 1 {
		return evalVCSDStrEqCountRange(c, target, want, 0, n)
	}
	pool := sc.ensureStrScanPool()
	d := &pool.d
	d.mode = vcsdStrScanEqCount
	d.col = c
	d.target = target
	d.want = want
	d.nRows = n
	pool.dispatch(nw)
	var total uint64
	for i := range nw {
		total += d.counts[i]
	}
	d.clearRefs()
	return total
}

func evalVCSDStrEqIndicesRange(c *vcsdCachedCol, target []byte, want uint32, start, end int, out []uint32) int {
	prints := c.strPrints
	views := c.strViews
	arena := c.strArena
	matched := 0
	if !c.hasNulls {
		for r := start; r < end; r++ {
			if prints[r] == want && vcsdStrViewEquals(views[r], arena, target) {
				out[matched] = uint32(r)
				matched++
			}
		}
		return matched
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if prints[r] != want {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		if vcsdStrViewEquals(views[r], arena, target) {
			out[matched] = uint32(r)
			matched++
		}
	}
	return matched
}

func evalVCSDStrEqIndices(c *vcsdCachedCol, target []byte, out []uint32, limit int) int {
	prints := c.strPrints
	n := len(prints)
	if n == 0 || len(c.strViews) != n || limit == 0 {
		return 0
	}
	want := vcsdStrPrint(target)
	if limit < 0 {
		return evalVCSDStrEqIndicesRange(c, target, want, 0, n, out)
	}
	views := c.strViews
	arena := c.strArena
	matched := 0
	if !c.hasNulls {
		for r, p := range prints {
			if p != want {
				continue
			}
			if !vcsdStrViewEquals(views[r], arena, target) {
				continue
			}
			out[matched] = uint32(r)
			matched++
			if matched >= limit {
				return matched
			}
		}
		return matched
	}
	nulls := c.nulls
	for r, p := range prints {
		if p != want {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		if !vcsdStrViewEquals(views[r], arena, target) {
			continue
		}
		out[matched] = uint32(r)
		matched++
		if matched >= limit {
			return matched
		}
	}
	return matched
}

func evalVCSDStrEqIndicesPar(sc *fileColumnarScratch, c *vcsdCachedCol, target []byte, out []uint32, limit, workers int) int {
	n := len(c.strPrints)
	if n == 0 || len(c.strViews) != n || limit == 0 {
		return 0
	}
	if limit >= 0 {
		return evalVCSDStrEqIndices(c, target, out, limit)
	}
	want := vcsdStrPrint(target)
	nw := vcsdStrWorkerCount(n, workers)
	if sc == nil || nw <= 1 {
		return evalVCSDStrEqIndicesRange(c, target, want, 0, n, out)
	}
	pool := sc.ensureStrScanPool()
	d := &pool.d
	d.mode = vcsdStrScanEqIndices
	d.col = c
	d.target = target
	d.want = want
	d.nRows = n
	pool.dispatch(nw)
	matched := 0
	for i := range nw {
		cnt := int(d.counts[i])
		if cnt > 0 {
			copy(out[matched:matched+cnt], d.selBufs[i][:cnt])
			matched += cnt
		}
	}
	d.clearRefs()
	return matched
}

func evalVCSDStrPrefixCountRange(c *vcsdCachedCol, target []byte, tgtPrefix uint32, tgtLast8 uint64, start, end int) uint64 {
	tLen := uint32(len(target))
	lastOff := uint64(tLen - 8)
	views := c.strViews
	arena := c.strArena
	arenaLen := uint64(len(arena))
	var count uint64
	if !c.hasNulls {
		for r := start; r < end; r++ {
			sv := views[r]
			if sv.Len < tLen || sv.Prefix != tgtPrefix {
				continue
			}
			off := sv.Tail
			if off > arenaLen || uint64(tLen) > arenaLen-off {
				continue
			}
			endOff := off + uint64(tLen)
			if binary.LittleEndian.Uint64(arena[off+lastOff:endOff]) != tgtLast8 {
				continue
			}
			if bytes.Equal(arena[off:endOff], target) {
				count++
			}
		}
		return count
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		sv := views[r]
		if sv.Len < tLen || sv.Prefix != tgtPrefix {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		off := sv.Tail
		if off > arenaLen || uint64(tLen) > arenaLen-off {
			continue
		}
		endOff := off + uint64(tLen)
		if binary.LittleEndian.Uint64(arena[off+lastOff:endOff]) != tgtLast8 {
			continue
		}
		if bytes.Equal(arena[off:endOff], target) {
			count++
		}
	}
	return count
}

func evalVCSDStrContainsCountRange(c *vcsdCachedCol, target []byte, start, end int) uint64 {
	tLen := uint32(len(target))
	views := c.strViews
	arena := c.strArena
	arenaLen := uint64(len(arena))
	var count uint64
	var buf [exprjit.StringView16MaxInline]byte
	if !c.hasNulls {
		for r := start; r < end; r++ {
			sv := views[r]
			if sv.Len < tLen {
				continue
			}
			if sv.Len > exprjit.StringView16MaxInline {
				off := sv.Tail
				if off <= arenaLen && uint64(sv.Len) <= arenaLen-off && bytes.Contains(arena[off:off+uint64(sv.Len)], target) {
					count++
				}
				continue
			}
			binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
			binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
			if bytes.Contains(buf[:sv.Len], target) {
				count++
			}
		}
		return count
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		sv := views[r]
		if sv.Len < tLen {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		if sv.Len > exprjit.StringView16MaxInline {
			off := sv.Tail
			if off <= arenaLen && uint64(sv.Len) <= arenaLen-off && bytes.Contains(arena[off:off+uint64(sv.Len)], target) {
				count++
			}
			continue
		}
		binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
		binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
		if bytes.Contains(buf[:sv.Len], target) {
			count++
		}
	}
	return count
}

func evalVCSDStrCmpCountRange(c *vcsdCachedCol, op exprjit.StrView16Op, target []byte, tgtPrefix uint32, start, end int) uint64 {
	views := c.strViews
	arena := c.strArena
	arenaLen := uint64(len(arena))
	wantGt := op == exprjit.StrOpGt || op == exprjit.StrOpGe
	wantEq := op == exprjit.StrOpGe || op == exprjit.StrOpLe
	var count uint64
	var buf [exprjit.StringView16MaxInline]byte
	if !c.hasNulls {
		for r := start; r < end; r++ {
			sv := views[r]
			if sv.Prefix != tgtPrefix {
				if wantGt {
					if sv.Prefix > tgtPrefix {
						count++
					}
				} else if sv.Prefix < tgtPrefix {
					count++
				}
				continue
			}
			var d int
			if sv.Len <= exprjit.StringView16MaxInline {
				binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
				binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
				d = bytes.Compare(buf[:sv.Len], target)
			} else {
				off := sv.Tail
				if off > arenaLen || uint64(sv.Len) > arenaLen-off {
					continue
				}
				d = bytes.Compare(arena[off:off+uint64(sv.Len)], target)
			}
			if d == 0 {
				if wantEq {
					count++
				}
			} else if wantGt {
				if d > 0 {
					count++
				}
			} else if d < 0 {
				count++
			}
		}
		return count
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		sv := views[r]
		if sv.Prefix != tgtPrefix {
			if wantGt {
				if sv.Prefix > tgtPrefix {
					count++
				}
			} else if sv.Prefix < tgtPrefix {
				count++
			}
			continue
		}
		var d int
		if sv.Len <= exprjit.StringView16MaxInline {
			binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
			binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
			d = bytes.Compare(buf[:sv.Len], target)
		} else {
			off := sv.Tail
			if off > arenaLen || uint64(sv.Len) > arenaLen-off {
				continue
			}
			d = bytes.Compare(arena[off:off+uint64(sv.Len)], target)
		}
		if d == 0 {
			if wantEq {
				count++
			}
		} else if wantGt {
			if d > 0 {
				count++
			}
		} else if d < 0 {
			count++
		}
	}
	return count
}

func tryEvalVCSDStrFastCountPar(sc *fileColumnarScratch, op exprjit.StrView16Op, c *vcsdCachedCol, target []byte, workers int) (uint64, bool) {
	n := len(c.strViews)
	if n == 0 {
		return 0, true
	}
	var mode vcsdStrScanMode
	var tgtPrefix uint32
	var tgtLast8 uint64
	switch op {
	case exprjit.StrOpPrefix:
		if len(target) <= exprjit.StringView16MaxInline {
			return 0, false
		}
		mode = vcsdStrScanPrefixCount
		tgtPrefix = binary.BigEndian.Uint32(target[0:4])
		tgtLast8 = binary.LittleEndian.Uint64(target[len(target)-8:])
	case exprjit.StrOpContains:
		if len(target) < 2 {
			return 0, false
		}
		mode = vcsdStrScanContainsCount
	case exprjit.StrOpGt, exprjit.StrOpGe, exprjit.StrOpLt, exprjit.StrOpLe:
		if len(target) < 4 {
			return 0, false
		}
		mode = vcsdStrScanCmpCount
		tgtPrefix = binary.BigEndian.Uint32(target[0:4])
	default:
		return 0, false
	}
	nw := vcsdStrWorkerCount(n, workers)
	if sc == nil || nw <= 1 {
		switch mode {
		case vcsdStrScanPrefixCount:
			return evalVCSDStrPrefixCountRange(c, target, tgtPrefix, tgtLast8, 0, n), true
		case vcsdStrScanContainsCount:
			return evalVCSDStrContainsCountRange(c, target, 0, n), true
		default:
			return evalVCSDStrCmpCountRange(c, op, target, tgtPrefix, 0, n), true
		}
	}
	pool := sc.ensureStrScanPool()
	d := &pool.d
	d.mode = mode
	d.col = c
	d.target = target
	d.tgtPrefix = tgtPrefix
	d.tgtTail = tgtLast8
	d.cmpOp = op
	d.nRows = n
	pool.dispatch(nw)
	var total uint64
	for i := range nw {
		total += d.counts[i]
	}
	d.clearRefs()
	return total, true
}

func evalVCSDStrView16CountPar(sc *fileColumnarScratch, cp *exprjit.CompiledStrView16, c *vcsdCachedCol, target []byte, workers int) (uint64, error) {
	n := len(c.strViews)
	if n == 0 {
		return 0, nil
	}
	nw := vcsdStrWorkerCount(n, workers)
	if sc == nil || nw <= 1 {
		in := exprjit.StrView16Input{RowCount: n, Col: c.strViews, Arena: c.strArena, Target: target, ColNoNull: !c.hasNulls}
		if c.hasNulls {
			in.Nulls = c.nulls
		}
		var res exprjit.EvalResult
		if err := cp.Eval(&in, &res); err != nil {
			return 0, err
		}
		return res.Count, nil
	}
	pool := sc.ensureStrScanPool()
	d := &pool.d
	d.mode = vcsdStrScanView16Count
	d.col = c
	d.target = target
	d.cp = cp
	d.nRows = n
	pool.dispatch(nw)
	var total uint64
	var firstErr error
	for i := range nw {
		if d.errs[i] != nil && firstErr == nil {
			firstErr = d.errs[i]
		}
		total += d.counts[i]
	}
	d.clearRefs()
	return total, firstErr
}

func evalVCSDStrView16IndicesPar(sc *fileColumnarScratch, cp *exprjit.CompiledStrView16, c *vcsdCachedCol, target []byte, out []uint32, limit, workers int) (int, error) {
	n := len(c.strViews)
	if n == 0 || limit == 0 {
		return 0, nil
	}
	nw := vcsdStrWorkerCount(n, workers)
	if sc == nil || nw <= 1 {
		in := exprjit.StrView16Input{RowCount: n, Col: c.strViews, Arena: c.strArena, Target: target, ColNoNull: !c.hasNulls, OutIndices: out[:n]}
		if c.hasNulls {
			in.Nulls = c.nulls
		}
		var res exprjit.EvalResult
		if err := cp.Eval(&in, &res); err != nil {
			return 0, err
		}
		cnt := int(res.Count)
		if limit >= 0 && cnt > limit {
			cnt = limit
		}
		return cnt, nil
	}
	pool := sc.ensureStrScanPool()
	d := &pool.d
	d.mode = vcsdStrScanView16Indices
	d.col = c
	d.target = target
	d.cp = cp
	d.nRows = n
	pool.dispatch(nw)
	var firstErr error
	matched := 0
	for i := range nw {
		if d.errs[i] != nil && firstErr == nil {
			firstErr = d.errs[i]
		}
		cnt := int(d.counts[i])
		if cnt > 0 && firstErr == nil {
			if limit >= 0 && matched+cnt > limit {
				cnt = limit - matched
			}
			copy(out[matched:matched+cnt], d.selBufs[i][:cnt])
			matched += cnt
			if limit >= 0 && matched >= limit {
				break
			}
		}
	}
	d.clearRefs()
	return matched, firstErr
}

func gatherVCSDStrProjCells(p *plan, r *Result, sc *fileColumnarScratch, cols []*vcsdCachedCol, idxs []uint32, eqSlot int, eqTarget []byte) bool {
	nOut := len(idxs)
	var sharedEqCell Cell
	hasSharedEq := false
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for rowOut := range nOut {
				cells[rowOut] = nullCell()
			}
			continue
		}
		if slot == eqSlot && cols[slot].colType == columnbatch.TypeBytes {
			if !hasSharedEq {
				sharedEqCell = Cell{kind: TypeString, text: byteview.String(r.fileData.appendBytes(eqTarget))}
				hasSharedEq = true
			}
			for rowOut := range nOut {
				cells[rowOut] = sharedEqCell
			}
			continue
		}
		c := cols[slot]
		if !c.hasNulls {
			switch c.colType {
			case columnbatch.TypeInt64:
				vals := c.vals
				for rowOut, wi := range idxs {
					cells[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[wi])}
				}
			case columnbatch.TypeBool:
				vals := c.vals
				for rowOut, wi := range idxs {
					cells[rowOut] = columnarBoolCell(vals[wi] != 0)
				}
			case columnbatch.TypeDecimal:
				vals, scale := c.vals, c.scale
				for rowOut, wi := range idxs {
					cells[rowOut] = columnarDecimalCell(vals[wi], scale, r)
				}
			case columnbatch.TypeFloat64:
				f64 := c.f64
				for rowOut, wi := range idxs {
					cells[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(f64[wi])}
				}
			case columnbatch.TypeBytes:
				views, arena := c.strViews, c.strArena
				for rowOut, wi := range idxs {
					copied, okB := appendStrView16Bytes(r, views[wi], arena)
					if !okB {
						return false
					}
					cells[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			default:
				return false
			}
			continue
		}
		nulls := c.nulls
		for rowOut, wi := range idxs {
			ri := int(wi)
			if (nulls[ri>>6] & (1 << uint(ri&63))) != 0 {
				cells[rowOut] = nullCell()
				continue
			}
			switch c.colType {
			case columnbatch.TypeInt64:
				cells[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.vals[ri])}
			case columnbatch.TypeBool:
				cells[rowOut] = columnarBoolCell(c.vals[ri] != 0)
			case columnbatch.TypeDecimal:
				cells[rowOut] = columnarDecimalCell(c.vals[ri], c.scale, r)
			case columnbatch.TypeFloat64:
				cells[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(c.f64[ri])}
			case columnbatch.TypeBytes:
				copied, okB := appendStrView16Bytes(r, c.strViews[ri], c.strArena)
				if !okB {
					return false
				}
				cells[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
			default:
				return false
			}
		}
	}
	return true
}

func (p *plan) tryRunFileColumnarStrView16Projection(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if p.where == nil || len(projCols) == 0 || len(projCols) > 16 ||
		snapshot.Len() < 1024 || snapshot.Len() > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	op, target, ok := strView16OpOf(p.where)
	if !ok {
		return false, nil
	}
	wCol := p.where.col
	if p.where.kind == predNot && len(p.where.kids) == 1 {
		wCol = p.where.kids[0].col
	}
	if wCol < 0 || wCol >= len(sc.valToBatch) {
		return false, nil
	}
	fSlot := sc.valToBatch[wCol]
	if fSlot < 0 || fSlot >= len(projCols) {
		return false, nil
	}
	fPhys := projCols[fSlot]
	if p.where.kind == predCmp && p.where.lit.kind == kindString && !p.where.insensitive {
		sidecar := sc.sidecarAt(fPhys)
		if sidecar == ColumnarSidecarDate || sidecar == ColumnarSidecarTimestamp {
			if _, _, okTS := parseVCSDTemporalBytes(target); okTS {
				return false, nil
			}
		}
		if sidecar == ColumnarSidecarUUID {
			if _, _, okUUID := parseVCSDCanonicalUUID(target); okUUID {
				return false, nil
			}
		}
	}
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	limit := -1
	if p.hasLimit {
		if p.limit == 0 {
			if err := e.Result.prepare(p, 0); err != nil {
				return true, err
			}
			stats.ProjectedRows = 0
			e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
			return true, nil
		}
		if p.limit > 0 {
			limit = p.limit
		}
	}
	fCol, _, fBatches, fPeakRows, hit := lookupVCSDStrCols(snapshot, fPhys, -1)
	if !hit {
		return false, nil
	}
	defer fCol.release()
	n := len(fCol.strViews)
	if fCol.colType != columnbatch.TypeBytes || n == 0 ||
		(isStrViewCaseInsensitive(op) && len(target) > 0 && (!fCol.allASCII || !vcsdBytesAllASCII(target))) {
		return false, nil
	}
	sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
	var outRows int
	if op == exprjit.StrOpEq && len(fCol.strPrints) == n {
		outRows = evalVCSDStrEqIndicesPar(sc, fCol, target, sc.strSelIdx[:n], limit, stats.Workers)
	} else {
		cp := getVCSDStrView16(op, true)
		if cp == nil {
			return false, nil
		}
		var err error
		outRows, err = evalVCSDStrView16IndicesPar(sc, cp, fCol, target, sc.strSelIdx[:n], limit, stats.Workers)
		if err != nil {
			return false, nil
		}
	}
	if outRows == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		stats.ProjectedRows = 0
		e.finishFileColumnarStats(stats, vcsdStrWorkerCount(n, stats.Workers), len(projCols), uint64(n), fBatches, fPeakRows)
		return true, nil
	}
	var cols [16]*vcsdCachedCol
	batches, peakRows, hit := lookupVCSDStrColsN(snapshot, projCols, cols[:len(projCols)])
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols[:len(projCols)])
	if !validateVCSDProjectedCols(p, sc, cols[:len(projCols)]) {
		return false, nil
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	eqSlot := -1
	if op == exprjit.StrOpEq {
		eqSlot = fSlot
	}
	if !gatherVCSDStrProjCells(p, r, sc, cols[:len(projCols)], sc.strSelIdx[:outRows], eqSlot, target) {
		r.RowCount = 0
		for ci := range r.Columns {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:0]
		}
		return false, nil
	}
	r.RowCount = outRows
	stats.ProjectedRows = uint64(outRows)
	e.finishFileColumnarStats(stats, vcsdStrWorkerCount(n, stats.Workers), len(projCols), uint64(n), batches, peakRows)
	return true, nil
}

func tryEvalVCSDCachedStrEqIndices(
	p *plan, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, limit int,
) (int, bool) {
	w := p.where
	if w == nil || w.sem != semanticDefault || len(w.kids) != 0 ||
		w.kind != predCmp || w.op != Eq || w.lit.kind != kindString || w.insensitive {
		return 0, false
	}
	if w.col < 0 || w.col >= len(sc.valToBatch) {
		return 0, false
	}
	fSlot := sc.valToBatch[w.col]
	if fSlot < 0 || fSlot >= len(projCols) {
		return 0, false
	}
	phys := projCols[fSlot]
	if sc.sidecarAt(phys) != ColumnarSidecarNone {
		return 0, false
	}
	fCol, _, _, _, hit := lookupVCSDCachedCols(snapshot, phys, -1)
	if !hit {
		return 0, false
	}
	defer fCol.release()
	n := len(fCol.strViews)
	if fCol.colType != columnbatch.TypeBytes || n == 0 || len(fCol.strPrints) != n {
		return 0, false
	}
	sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
	return evalVCSDStrEqIndices(fCol, byteview.Bytes(w.lit.sval), sc.strSelIdx[:n], limit), true
}

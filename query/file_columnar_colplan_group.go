package query

import (
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibejson/x/byteview"
)

type colPlanGroupMergeSet struct {
	buckets   []uint64 // (idx<<40) | (tag<<32) | gen
	gen       uint64
	hashes    []uint64
	owners    []uint16
	srcEntry  []uint32
	counts    []int64
	isNull    []bool
	byteTotal int
	ok        bool
}

func (m *colPlanGroupMergeSet) reset() {
	m.gen++
	if m.gen == 0 || m.gen > colPlanDistinctGenMsk {
		clear(m.buckets)
		m.gen = 1
	}
	m.hashes = m.hashes[:0]
	m.owners = m.owners[:0]
	m.srcEntry = m.srcEntry[:0]
	m.counts = m.counts[:0]
	m.isNull = m.isNull[:0]
	m.byteTotal = 0
	m.ok = true
}

func (m *colPlanGroupMergeSet) release() {
	*m = colPlanGroupMergeSet{}
}

// reserve pre-sizes bucket and parallel entry slices from the summed first-pass
// partition counts so merge performs zero mid-query rehashes or slice copies.
func (m *colPlanGroupMergeSet) reserve(total int) {
	if total <= 0 {
		return
	}
	capN := min(total, colPlanDistinctMaxIdx)
	need := colPlanHashBucketsFor(capN)
	if cap(m.buckets) < need {
		m.buckets = make([]uint64, need)
		m.gen = 1
	} else if len(m.buckets) < need {
		m.buckets = m.buckets[:need]
		clear(m.buckets)
		m.gen = 1
	}
	if cap(m.hashes) < capN {
		m.hashes = make([]uint64, 0, capN)
	}
	if cap(m.owners) < capN {
		m.owners = make([]uint16, 0, capN)
	}
	if cap(m.srcEntry) < capN {
		m.srcEntry = make([]uint32, 0, capN)
	}
	if cap(m.counts) < capN {
		m.counts = make([]int64, 0, capN)
	}
	if cap(m.isNull) < capN {
		m.isNull = make([]bool, 0, capN)
	}
}

func (m *colPlanGroupMergeSet) grow(newBuckets int) {
	if cap(m.buckets) < newBuckets {
		m.buckets = make([]uint64, newBuckets)
	} else {
		m.buckets = m.buckets[:newBuckets]
		clear(m.buckets)
	}
	m.gen = 1
	mask := uint64(newBuckets - 1)
	for i, h := range m.hashes {
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == m.gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = m.gen | tag | (uint64(i) << colPlanDistinctIdxSft)
	}
}

func (m *colPlanGroupMergeSet) addBorrowedAt(
	h, slot, tag uint64,
	pref uint64,
	hasPref bool,
	owner uint16,
	seIdx uint32,
	cnt int64,
	srcNull bool,
	srcGS germanString,
	srcArena []byte,
	srcLen int,
	ws []fileColumnarWorker,
) (inserted bool, ok bool) {
	mask := uint64(len(m.buckets) - 1)
	gen := m.gen
	first := true
	for {
		var b uint64
		if first && hasPref {
			b = pref
			first = false
		} else {
			b = m.buckets[slot]
		}
		if (b & colPlanDistinctGenMsk) != gen {
			break
		}
		if (b & (uint64(0xff) << colPlanDistinctTagSft)) == tag {
			ei := b >> colPlanDistinctIdxSft
			if m.hashes[ei] == h && m.isNull[ei] == srcNull {
				if srcNull {
					m.counts[ei] += cnt
					return false, true
				}
				ew := m.owners[ei]
				eg := &ws[ew].groups
				ek := &eg.entries[m.srcEntry[ei]]
				if eg.keyStrs[ek.keyStart].Equal(srcGS, eg.arena, srcArena) {
					m.counts[ei] += cnt
					return false, true
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if len(m.hashes) >= colPlanDistinctMaxIdx {
		return false, false
	}
	ei := uint64(len(m.hashes))
	m.hashes = append(m.hashes, h)
	m.owners = append(m.owners, owner)
	m.srcEntry = append(m.srcEntry, seIdx)
	m.counts = append(m.counts, cnt)
	m.isNull = append(m.isNull, srcNull)
	if !srcNull {
		m.byteTotal += srcLen
	}
	m.buckets[slot] = gen | tag | (ei << colPlanDistinctIdxSft)
	return true, true
}

type colPlanGroupMergeState struct {
	ws         []fileColumnarWorker
	workers    int
	numParts   int
	partShift  uint
	countAggCI int
	partIdx    [][colPlanMaxParts][]uint32
	partOK     []bool
	sets       [colPlanMaxParts]colPlanGroupMergeSet
	rowOff     [colPlanMaxParts]int
	byteOff    [colPlanMaxParts]int
	dstBytes   []byte
	result     *Result
	cols       []planColumn
}

func (st *colPlanGroupMergeState) release() {
	for i := range st.sets {
		st.sets[i].release()
	}
	*st = colPlanGroupMergeState{}
}

func colPlanGroupScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.grpMerge
	g := &st.ws[wIdx].groups
	parts := &st.partIdx[wIdx]
	numParts := st.numParts
	for p := range numParts {
		parts[p] = parts[p][:0]
	}
	if len(g.entries) == 0 {
		st.partOK[wIdx] = true
		return
	}
	shift := st.partShift
	est := (len(g.entries) + numParts - 1) / numParts
	needCap := est + est/8 + 16
	short := false
	for p := range numParts {
		if cap(parts[p]) < needCap {
			short = true
			break
		}
	}
	if short {
		var counts [colPlanMaxParts]int
		for ei := range g.entries {
			se := &g.entries[ei]
			kv := &g.keys[se.keyStart]
			if !kv.isNull && kv.typ != columnbatch.TypeBytes {
				st.partOK[wIdx] = false
				return
			}
			counts[int(se.hash>>shift)]++
		}
		for p := range numParts {
			if cap(parts[p]) < counts[p] {
				parts[p] = make([]uint32, 0, counts[p])
			}
		}
		for ei := range g.entries {
			p := int(g.entries[ei].hash >> shift)
			parts[p] = append(parts[p], uint32(ei))
		}
		st.partOK[wIdx] = true
		return
	}
	for ei := range g.entries {
		se := &g.entries[ei]
		kv := &g.keys[se.keyStart]
		if !kv.isNull && kv.typ != columnbatch.TypeBytes {
			st.partOK[wIdx] = false
			return
		}
		p := int(se.hash >> shift)
		parts[p] = append(parts[p], uint32(ei))
	}
	st.partOK[wIdx] = true
}

func (m *colPlanGroupMergeSet) seedFromPart(
	ws []fileColumnarWorker,
	owner uint16,
	idxs []uint32,
	aggCI int,
) bool {
	n := len(idxs)
	if n == 0 {
		return true
	}
	if n > colPlanDistinctMaxIdx {
		return false
	}
	need := colPlanHashBucketsFor(n)
	if len(m.buckets) < need {
		m.grow(need)
	}
	mask := uint64(len(m.buckets) - 1)
	gen := m.gen
	g := &ws[owner].groups
	for i, seIdx := range idxs {
		se := &g.entries[seIdx]
		kv := &g.keys[se.keyStart]
		h := se.hash
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = gen | tag | (uint64(i) << colPlanDistinctIdxSft)
		var cnt int64
		if aggCI >= 0 {
			cnt = g.aggs[se.aggStart+aggCI].count
		}
		m.hashes = append(m.hashes, h)
		m.owners = append(m.owners, owner)
		m.srcEntry = append(m.srcEntry, seIdx)
		m.counts = append(m.counts, cnt)
		m.isNull = append(m.isNull, kv.isNull)
		if !kv.isNull {
			m.byteTotal += kv.strLen
		}
	}
	return true
}

func colPlanGroupMergePartFn(cp *colPlanScratch, pi int) {
	st := &cp.grpMerge
	m := &st.sets[pi]
	m.reset()
	total := 0
	for w := range st.workers {
		total += len(st.partIdx[w][pi])
	}
	if total == 0 {
		return
	}
	m.reserve(total)
	ws := st.ws
	aggCI := st.countAggCI
	seeded := false
	var slots [colPlanProbeBatch]uint64
	var tags [colPlanProbeBatch]uint64
	var pref [colPlanProbeBatch]uint64
	for w := range st.workers {
		idxs := st.partIdx[w][pi]
		if len(idxs) == 0 {
			continue
		}
		owner := uint16(w)
		if !seeded {
			if !m.seedFromPart(ws, owner, idxs, aggCI) {
				m.ok = false
				return
			}
			seeded = true
			continue
		}
		g := &ws[w].groups
		mask := uint64(len(m.buckets) - 1)
		n := len(idxs)
		for base := 0; base < n; base += colPlanProbeBatch {
			end := min(base+colPlanProbeBatch, n)
			cntBatch := end - base
			for k := range cntBatch {
				h := g.entries[idxs[base+k]].hash
				slot := h & mask
				slots[k] = slot
				tags[k] = (h >> 56) << colPlanDistinctTagSft
				pref[k] = m.buckets[slot]
			}
			dirty := false
			for k := range cntBatch {
				seIdx := idxs[base+k]
				se := &g.entries[seIdx]
				kv := &g.keys[se.keyStart]
				var cnt int64
				if aggCI >= 0 {
					cnt = g.aggs[se.aggStart+aggCI].count
				}
				gs := g.keyStrs[se.keyStart]
				ins, ok := m.addBorrowedAt(
					se.hash, slots[k], tags[k], pref[k], !dirty,
					owner, seIdx, cnt, kv.isNull, gs, g.arena, kv.strLen, ws,
				)
				if !ok {
					m.ok = false
					return
				}
				if ins {
					dirty = true
				}
			}
		}
	}
}

func colPlanGroupEmitPartFn(cp *colPlanScratch, pi int) {
	st := &cp.grpMerge
	m := &st.sets[pi]
	n := len(m.hashes)
	if n == 0 {
		return
	}
	rowBase := st.rowOff[pi]
	at := st.byteOff[pi]
	dst := st.dstBytes
	r := st.result
	ws := st.ws
	var inlineBuf [germanInlineLimit]byte
	for ci, pc := range st.cols {
		cells := r.Columns[ci].Cells
		if pc.agg == aggNone {
			curAt := at
			for i := range n {
				if m.isNull[i] {
					cells[rowBase+i] = nullCell()
					continue
				}
				g := &ws[m.owners[i]].groups
				se := &g.entries[m.srcEntry[i]]
				gs := g.keyStrs[se.keyStart]
				var raw []byte
				if gs.IsInline() {
					raw = gs.AppendTo(inlineBuf[:0], nil)
				} else {
					raw = gs.ArenaBytes(g.arena)
				}
				end := curAt + len(raw)
				copy(dst[curAt:end], raw)
				cells[rowBase+i] = Cell{kind: TypeString, text: byteview.String(dst[curAt:end:end])}
				curAt = end
			}
		} else {
			for i := range n {
				cells[rowBase+i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(m.counts[i])}
			}
		}
	}
}

func (p *plan) tryMergeAndMaterializeSingleBytesCountStar(
	e *Exec,
	sc *fileColumnarScratch,
	ws []fileColumnarWorker,
	workers int,
) (handled bool, err error) {
	if workers <= 1 || workers > 64 || len(p.groupCols) != 1 ||
		len(p.order) != 0 || len(p.groupPostOrder) != 0 || p.hasLimit {
		return false, nil
	}
	countAggCI := -1
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.slot != 0 {
				return false, nil
			}
		case aggCount:
			if pc.value >= 0 {
				return false, nil
			}
			if countAggCI < 0 {
				countAggCI = ci
			}
		default:
			return false, nil
		}
	}
	if len(p.columns) == 0 {
		return false, nil
	}

	cp := &sc.colPlan
	numParts := nextPow2AtMost(workers, colPlanMaxParts)
	partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
	st := &cp.grpMerge
	if cap(st.partIdx) < workers {
		grown := make([][colPlanMaxParts][]uint32, workers)
		copy(grown, st.partIdx[:cap(st.partIdx)])
		st.partIdx = grown
	} else {
		st.partIdx = st.partIdx[:workers]
	}
	if cap(st.partOK) < workers {
		st.partOK = make([]bool, workers)
	} else {
		st.partOK = st.partOK[:workers]
	}
	st.ws = ws
	st.workers = workers
	st.numParts = numParts
	st.partShift = partShift
	st.countAggCI = countAggCI
	st.cols = p.columns

	cp.runParallel(workers, colPlanGroupScatterFn)
	for w := range workers {
		if !st.partOK[w] {
			st.ws = nil
			st.cols = nil
			return false, nil
		}
	}

	cp.runParallel(numParts, colPlanGroupMergePartFn)
	totalRows := 0
	totalBytes := 0
	for pi := range numParts {
		if !st.sets[pi].ok {
			st.ws = nil
			st.cols = nil
			return false, nil
		}
		st.rowOff[pi] = totalRows
		st.byteOff[pi] = totalBytes
		totalRows += len(st.sets[pi].hashes)
		totalBytes += st.sets[pi].byteTotal
	}

	r := &e.Result
	if err := r.prepare(p, totalRows); err != nil {
		st.ws = nil
		st.cols = nil
		return true, err
	}
	if totalRows > 0 {
		r.fileData.resetExact(totalBytes)
		r.unpinVCSDCols()
		st.dstBytes = r.fileData.alloc(totalBytes)
		st.result = r
		cp.runParallel(numParts, colPlanGroupEmitPartFn)
		st.dstBytes = nil
		st.result = nil
	}
	st.ws = nil
	st.cols = nil
	r.RowCount = totalRows
	return true, nil
}

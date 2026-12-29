package query

import (
	"errors"
	"io"
)

type oocKVPartBuf struct {
	file *OOCSpillFile
	keys []int64
	vals []int64
}

func (p *oocKVPartBuf) add(store *OOCSpillStore, k, v int64, limit int, kind uint8, raw *[]byte, ws *oocSpillWriteScratch) error {
	p.keys = append(p.keys, k)
	p.vals = append(p.vals, v)
	if len(p.keys) >= limit {
		return p.flush(store, kind, raw, ws)
	}
	return nil
}

func (p *oocKVPartBuf) flush(store *OOCSpillStore, kind uint8, raw *[]byte, ws *oocSpillWriteScratch) error {
	if len(p.keys) == 0 {
		return nil
	}
	if p.file == nil {
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		p.file = f
	}
	*raw = oocEncodeKVColumnar((*raw)[:0], p.keys, p.vals)
	if err := p.file.writeBlockScratch(kind, uint32(len(p.keys)), *raw, ws); err != nil {
		return err
	}
	p.keys = p.keys[:0]
	p.vals = p.vals[:0]
	return nil
}

type oocJoinScratch struct {
	bKeys []int64
	bVals []int64
	tk    []int64
	tv    []int64
	pk    []int64
	pv    []int64
	ht    oocJoinHT
	rd    oocBlockReader
	raw   []byte
	ws    oocSpillWriteScratch
}

// oocJoinHT is a pointer-free chained hash table supporting duplicate keys
// with exact multi-match parity.
type oocJoinHT struct {
	buckets []int32 // -1 = empty; else 0-based index into keys/vals/next
	keys    []int64
	vals    []int64
	next    []int32
	mask    uint64
}

func oocJoinHTBytes(n int) int64 {
	// buckets (pow2 >= 2n, 4B each) + keys (8B) + vals (8B) + next (4B) ≈ 28-36 B/row.
	sz := 16
	for sz < n*2 {
		sz <<= 1
	}
	return int64(sz)*4 + int64(n)*20
}

func (ht *oocJoinHT) build(keys, vals []int64) {
	n := len(keys)
	sz := 16
	for sz < n*2 {
		sz <<= 1
	}
	if cap(ht.buckets) < sz {
		ht.buckets = make([]int32, sz)
	} else {
		ht.buckets = ht.buckets[:sz]
	}
	for i := range sz {
		ht.buckets[i] = -1
	}
	ht.mask = uint64(sz - 1)
	ht.keys = keys
	ht.vals = vals
	if cap(ht.next) < n {
		ht.next = make([]int32, n)
	} else {
		ht.next = ht.next[:n]
	}
	for i := range n {
		b := oocRadixHash(keys[i], 0) & ht.mask
		ht.next[i] = ht.buckets[b]
		ht.buckets[b] = int32(i)
	}
}

func (ht *oocJoinHT) probe(key, probeVal int64, emit func(k, buildVal, probeVal int64)) uint64 {
	var hits uint64
	for idx := ht.buckets[oocRadixHash(key, 0)&ht.mask]; idx >= 0; idx = ht.next[idx] {
		if ht.keys[idx] == key {
			emit(key, ht.vals[idx], probeVal)
			hits++
		}
	}
	return hits
}

func oocForEachKVBlock(f *OOCSpillFile, jsc *oocJoinScratch, fn func(keys, vals []int64) error) error {
	if err := f.resetReader(&jsc.rd); err != nil {
		return err
	}
	for {
		cnt, data, rerr := jsc.rd.ReadNext(vqs1KindKV64)
		if errors.Is(rerr, io.EOF) {
			return nil
		}
		if rerr != nil {
			return rerr
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			return err
		}
		if err := fn(jsc.tk, jsc.tv); err != nil {
			return err
		}
	}
}

func oocNewPartBufs(fanout, partRows int) (bBufs, pBufs []oocKVPartBuf) {
	bBufs = make([]oocKVPartBuf, fanout)
	pBufs = make([]oocKVPartBuf, fanout)
	keySlab := make([]int64, fanout*partRows)
	valSlab := make([]int64, fanout*partRows)
	for i := range fanout {
		off := i * partRows
		bBufs[i].keys = keySlab[off : off : off+partRows]
		bBufs[i].vals = valSlab[off : off : off+partRows]
	}
	return bBufs, pBufs
}

func oocRemovePartFiles(bufs []oocKVPartBuf) {
	for i := range bufs {
		if bufs[i].file != nil {
			_ = bufs[i].file.Remove()
			bufs[i].file = nil
		}
	}
}

func oocFlushAndReusePartBufs(store *OOCSpillStore, bBufs, pBufs []oocKVPartBuf, jsc *oocJoinScratch) error {
	for i := range bBufs {
		if err := bBufs[i].flush(store, vqs1KindKV64, &jsc.raw, &jsc.ws); err != nil {
			return err
		}
		if pBufs != nil {
			pBufs[i].keys = bBufs[i].keys[:0]
			pBufs[i].vals = bBufs[i].vals[:0]
		}
		bBufs[i].keys, bBufs[i].vals = nil, nil
	}
	return nil
}

func oocJoinPartFiles(store *OOCSpillStore, bBufs, pBufs []oocKVPartBuf, level int, emit func(key, buildVal, probeVal int64), st *OOCExecStats, jsc *oocJoinScratch) error {
	for i := range bBufs {
		bf, pf := bBufs[i].file, pBufs[i].file
		bBufs[i].file, pBufs[i].file = nil, nil
		if bf == nil || pf == nil {
			if bf != nil {
				_ = bf.Remove()
			}
			if pf != nil {
				_ = pf.Remove()
			}
			continue
		}
		if err := store.joinPartition(bf, pf, level, emit, st, jsc); err != nil {
			return err
		}
	}
	return nil
}

// HashJoin executes an exact inner equi-join over buildStream and probeStream.
// When buildStream fits inside budget it executes zero-spill in RAM; otherwise
// it performs Grace/radix partitioning with recursive skew sub-partitioning
// and a bounded-RAM block-nested-loop fallback for extreme single-key skew.
func (store *OOCSpillStore) HashJoin(
	buildStream func(yield func(OOCRowKV) bool) error,
	probeStream func(yield func(OOCRowKV) bool) error,
	emit func(key, buildVal, probeVal int64),
) (st OOCExecStats, err error) {
	budget := store.budget
	st.BudgetLimit = budget.Limit()
	rawBefore := store.rawBytes.Load()
	diskBefore := store.storedBytes.Load()
	defer func() {
		st.SpillBytesRaw = store.rawBytes.Load() - rawBefore
		st.SpillBytesDisk = store.storedBytes.Load() - diskBefore
		st.PeakBudgetUsed = budget.Peak()
		st.ActiveFiles = store.Stats().ActiveFiles
	}()

	// Try in-RAM fast path strictly capped at 80% of budget (leaving headroom).
	maxFastRows := max(16, int((budget.Limit()*4/5)/36))
	fastCapBytes := oocJoinHTBytes(maxFastRows)
	var reserved int64
	releaseReserved := func() {
		if reserved > 0 {
			budget.Release(reserved)
			reserved = 0
		}
	}
	defer releaseReserved()

	bKeys := make([]int64, 0, min(maxFastRows, 1024))
	bVals := make([]int64, 0, min(maxFastRows, 1024))
	const chunkStep = 256
	spilled := false
	fanout, partRows := oocChooseFanout(budget.Limit())
	var jsc oocJoinScratch
	var bBufs, pBufs []oocKVPartBuf
	var partReserve int64
	defer func() {
		if partReserve > 0 {
			budget.Release(partReserve)
		}
		oocRemovePartFiles(bBufs)
		oocRemovePartFiles(pBufs)
	}()

	initSpill := func() error {
		budget.RecordSpill()
		st.Spilled = true
		spilled = true
		// Release the in-RAM build reservation before reserving radix write
		// buffers so live tracked bytes never momentarily overshoot budget.Limit().
		releaseReserved()
		partReserve = min(int64(fanout)*int64(partRows)*16, budget.Limit()/2)
		if !budget.Reserve(partReserve) {
			partReserve = 0
			return ErrOOCBudgetExceeded
		}
		bBufs, pBufs = oocNewPartBufs(fanout, partRows)
		mask := uint64(fanout - 1)
		for i := range bKeys {
			p := oocRadixHash(bKeys[i], 0) & mask
			if err := bBufs[p].add(store, bKeys[i], bVals[i], partRows, vqs1KindKV64, &jsc.raw, &jsc.ws); err != nil {
				return err
			}
		}
		bKeys, bVals = nil, nil
		return nil
	}

	var spillErr error
	err = buildStream(func(row OOCRowKV) bool {
		st.RowsIn++
		if !spilled {
			if len(bKeys) >= maxFastRows {
				if e := initSpill(); e != nil {
					spillErr = e
					return false
				}
			} else if len(bKeys)%chunkStep == 0 {
				need := oocJoinHTBytes(len(bKeys) + chunkStep)
				if need > fastCapBytes || !budget.Reserve(need-reserved) {
					if e := initSpill(); e != nil {
						spillErr = e
						return false
					}
				} else {
					reserved = need
				}
			}
		}
		if spilled {
			p := oocRadixHash(row.Key, 0) & uint64(fanout-1)
			if e := bBufs[p].add(store, row.Key, row.Val, partRows, vqs1KindKV64, &jsc.raw, &jsc.ws); e != nil {
				spillErr = e
				return false
			}
			return true
		}
		bKeys = append(bKeys, row.Key)
		bVals = append(bVals, row.Val)
		return true
	})
	if err != nil {
		return st, err
	}
	if spillErr != nil {
		return st, spillErr
	}

	// Zero-spill in-RAM fast path.
	if !spilled {
		var ht oocJoinHT
		if len(bKeys) > 0 {
			need := oocJoinHTBytes(len(bKeys))
			if need > reserved {
				if !budget.Reserve(need - reserved) {
					if e := initSpill(); e != nil {
						return st, e
					}
					goto spilledProbe
				}
				reserved = need
			}
			ht.build(bKeys, bVals)
		}
		err = probeStream(func(row OOCRowKV) bool {
			st.RowsIn++
			if len(bKeys) > 0 {
				st.RowsOut += ht.probe(row.Key, row.Val, emit)
			}
			return true
		})
		return st, err
	}

spilledProbe:
	if err := oocFlushAndReusePartBufs(store, bBufs, pBufs, &jsc); err != nil {
		return st, err
	}
	mask := uint64(fanout - 1)
	var pErr error
	err = probeStream(func(row OOCRowKV) bool {
		st.RowsIn++
		p := oocRadixHash(row.Key, 0) & mask
		if bBufs[p].file == nil {
			return true
		}
		if e := pBufs[p].add(store, row.Key, row.Val, partRows, vqs1KindKV64, &jsc.raw, &jsc.ws); e != nil {
			pErr = e
			return false
		}
		return true
	})
	if err != nil {
		return st, err
	}
	if pErr != nil {
		return st, pErr
	}
	if err := oocFlushAndReusePartBufs(store, pBufs, nil, &jsc); err != nil {
		return st, err
	}
	budget.Release(partReserve)
	partReserve = 0
	return st, oocJoinPartFiles(store, bBufs, pBufs, 1, emit, &st, &jsc)
}

func (store *OOCSpillStore) joinPartition(
	bf, pf *OOCSpillFile,
	level int,
	emit func(key, buildVal, probeVal int64),
	st *OOCExecStats,
	jsc *oocJoinScratch,
) error {
	defer func() {
		if bf != nil {
			_ = bf.Remove()
		}
		if pf != nil {
			_ = pf.Remove()
		}
	}()
	if level > st.MaxDepth {
		st.MaxDepth = level
	}
	budget := store.budget
	bRows := int(bf.Rows())
	need := oocJoinHTBytes(bRows)

	// Fast case: build partition fits inside budget -> load & probe in RAM.
	if bRows > 0 && need <= budget.Limit()-budget.Used() && budget.Reserve(need) {
		defer budget.Release(need)
		bKeys, bVals := jsc.bKeys[:0], jsc.bVals[:0]
		if cap(bKeys) < bRows {
			bKeys = make([]int64, 0, bRows)
			bVals = make([]int64, 0, bRows)
		}
		if err := oocForEachKVBlock(bf, jsc, func(tk, tv []int64) error {
			bKeys = append(bKeys, tk...)
			bVals = append(bVals, tv...)
			return nil
		}); err != nil {
			return err
		}
		jsc.bKeys, jsc.bVals = bKeys, bVals
		jsc.ht.build(bKeys, bVals)
		return oocForEachKVBlock(pf, jsc, func(tk, tv []int64) error {
			for i := range tk {
				st.RowsOut += jsc.ht.probe(tk[i], tv[i], emit)
			}
			return nil
		})
	}

	// Detect extreme single-key skew or max radix depth -> bounded-RAM BNL join!
	if level >= oocMaxRadixDepth || bf.isSingleKey(jsc) {
		return store.blockNestedLoopJoin(bf, pf, emit, st, jsc)
	}

	// Recursive radix sub-partitioning with independent hash seed at `level`.
	budget.RecordSpill()
	fanout, partRows := oocChooseFanout(budget.Limit())
	partReserve := min(int64(fanout)*int64(partRows)*16, budget.Limit()/2)
	if !budget.Reserve(partReserve) {
		return store.blockNestedLoopJoin(bf, pf, emit, st, jsc)
	}
	subB, subP := oocNewPartBufs(fanout, partRows)
	defer func() {
		if partReserve > 0 {
			budget.Release(partReserve)
		}
		oocRemovePartFiles(subB)
		oocRemovePartFiles(subP)
	}()

	mask := uint64(fanout - 1)
	if err := oocForEachKVBlock(bf, jsc, func(tk, tv []int64) error {
		for i := range tk {
			p := oocRadixHash(tk[i], level) & mask
			if err := subB[p].add(store, tk[i], tv[i], partRows, vqs1KindKV64, &jsc.raw, &jsc.ws); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := oocFlushAndReusePartBufs(store, subB, subP, jsc); err != nil {
		return err
	}
	_ = bf.Remove()
	bf = nil

	if err := oocForEachKVBlock(pf, jsc, func(tk, tv []int64) error {
		for i := range tk {
			p := oocRadixHash(tk[i], level) & mask
			if subB[p].file == nil {
				continue
			}
			if err := subP[p].add(store, tk[i], tv[i], partRows, vqs1KindKV64, &jsc.raw, &jsc.ws); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := oocFlushAndReusePartBufs(store, subP, nil, jsc); err != nil {
		return err
	}
	_ = pf.Remove()
	pf = nil
	budget.Release(partReserve)
	partReserve = 0
	return oocJoinPartFiles(store, subB, subP, level+1, emit, st, jsc)
}

func (bf *OOCSpillFile) isSingleKey(jsc *oocJoinScratch) bool {
	if err := bf.resetReader(&jsc.rd); err != nil {
		return false
	}
	first := true
	var key0 int64
	for {
		cnt, data, rerr := jsc.rd.ReadNext(vqs1KindKV64)
		if errors.Is(rerr, io.EOF) {
			return true
		}
		if rerr != nil {
			return false
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			return false
		}
		for _, k := range jsc.tk {
			if first {
				key0 = k
				first = false
			} else if k != key0 {
				return false
			}
		}
	}
}

func (store *OOCSpillStore) blockNestedLoopJoin(
	bf, pf *OOCSpillFile,
	emit func(key, buildVal, probeVal int64),
	st *OOCExecStats,
	jsc *oocJoinScratch,
) error {
	budget := store.budget
	chunkRows := max(64, int((budget.Limit()/2)/36))
	chunkBytes := oocJoinHTBytes(chunkRows)
	if !budget.Reserve(chunkBytes) {
		return ErrOOCBudgetExceeded
	}
	defer budget.Release(chunkBytes)

	if err := bf.resetReader(&jsc.rd); err != nil {
		return err
	}
	cKeys := jsc.bKeys[:0]
	cVals := jsc.bVals[:0]
	if cap(cKeys) < chunkRows {
		cKeys = make([]int64, 0, chunkRows)
		cVals = make([]int64, 0, chunkRows)
	}
	var pRD oocBlockReader

	flushChunk := func() error {
		if len(cKeys) == 0 {
			return nil
		}
		jsc.ht.build(cKeys, cVals)
		if perr := pf.resetReader(&pRD); perr != nil {
			return perr
		}
		for {
			pc, pdata, prerr := pRD.ReadNext(vqs1KindKV64)
			if errors.Is(prerr, io.EOF) {
				break
			}
			if prerr != nil {
				return prerr
			}
			if err := oocDecodeKVColumnar(pdata, pc, &jsc.pk, &jsc.pv); err != nil {
				return err
			}
			for i := range jsc.pk {
				st.RowsOut += jsc.ht.probe(jsc.pk[i], jsc.pv[i], emit)
			}
		}
		cKeys = cKeys[:0]
		cVals = cVals[:0]
		return nil
	}

	for {
		cnt, data, rerr := jsc.rd.ReadNext(vqs1KindKV64)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
		if err := oocDecodeKVColumnar(data, cnt, &jsc.tk, &jsc.tv); err != nil {
			return err
		}
		for i := range jsc.tk {
			cKeys = append(cKeys, jsc.tk[i])
			cVals = append(cVals, jsc.tv[i])
			if len(cKeys) >= chunkRows {
				if err := flushChunk(); err != nil {
					return err
				}
			}
		}
	}
	jsc.bKeys = cKeys[:0]
	jsc.bVals = cVals[:0]
	return flushChunk()
}

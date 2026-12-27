package query

import (
	"encoding/binary"
	"errors"
	"io"
)

// OOCAggRow is the exact output row of OOCGroupBy.
type OOCAggRow struct {
	Key   int64
	Count int64
	Sum   int64
	Min   int64
	Max   int64
}

type oocAggSlot struct {
	key  int64
	cnt  int64
	sum  int64
	min  int64
	max  int64
	used bool
}

type oocAggHT struct {
	slots []oocAggSlot
	mask  uint64
	count int
}

const oocAggSlotBytes = 48

func (ht *oocAggHT) merge(key, cnt, sum, minV, maxV int64, level int) bool {
	if (ht.count+1)*10 >= len(ht.slots)*7 {
		return false // full -> caller must grow or spill
	}
	idx := oocRadixHash(key, level) & ht.mask
	for {
		s := &ht.slots[idx]
		if !s.used {
			*s = oocAggSlot{key: key, cnt: cnt, sum: sum, min: minV, max: maxV, used: true}
			ht.count++
			return true
		}
		if s.key == key {
			s.cnt += cnt
			s.sum += sum
			if minV < s.min {
				s.min = minV
			}
			if maxV > s.max {
				s.max = maxV
			}
			return true
		}
		idx = (idx + 1) & ht.mask
	}
}

func oocEncodeAggColumnar(dst []byte, rows []OOCAggRow) []byte {
	n := len(rows)
	need := n * 40
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	off := 0
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Key))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Count))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Sum))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Min))
		off += 8
	}
	for i := range n {
		binary.LittleEndian.PutUint64(dst[off:], uint64(rows[i].Max))
		off += 8
	}
	return dst
}

func oocDecodeAggColumnar(src []byte, rows uint32, dst *[]OOCAggRow) error {
	n := int(rows)
	if uint64(n)*40 != uint64(len(src)) {
		return ErrOOCSpillCorrupt
	}
	out := (*dst)[:0]
	if cap(out) < n {
		out = make([]OOCAggRow, n)
	} else {
		out = out[:n]
	}
	kOff, cOff, sOff, mnOff, mxOff := 0, n*8, n*16, n*24, n*32
	for i := range n {
		out[i] = OOCAggRow{
			Key:   int64(binary.LittleEndian.Uint64(src[kOff+i*8:])),
			Count: int64(binary.LittleEndian.Uint64(src[cOff+i*8:])),
			Sum:   int64(binary.LittleEndian.Uint64(src[sOff+i*8:])),
			Min:   int64(binary.LittleEndian.Uint64(src[mnOff+i*8:])),
			Max:   int64(binary.LittleEndian.Uint64(src[mxOff+i*8:])),
		}
	}
	*dst = out
	return nil
}

type oocAggPartBuf struct {
	file *OOCSpillFile
	rows []OOCAggRow
}

func (p *oocAggPartBuf) add(store *OOCSpillStore, row OOCAggRow, limit int, raw *[]byte, ws *oocSpillWriteScratch) error {
	p.rows = append(p.rows, row)
	if len(p.rows) >= limit {
		return p.flush(store, raw, ws)
	}
	return nil
}

func (p *oocAggPartBuf) flush(store *OOCSpillStore, raw *[]byte, ws *oocSpillWriteScratch) error {
	if len(p.rows) == 0 {
		return nil
	}
	if p.file == nil {
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		p.file = f
	}
	*raw = oocEncodeAggColumnar((*raw)[:0], p.rows)
	if err := p.file.writeBlockScratch(vsp1KindAgg64, uint32(len(p.rows)), *raw, ws); err != nil {
		return err
	}
	p.rows = p.rows[:0]
	return nil
}

type oocGroupByScratch struct {
	slots []oocAggSlot
	batch []OOCAggRow
	rd    oocBlockReader
	raw   []byte
	ws    oocSpillWriteScratch
}

func (g *oocGroupByScratch) takeSlots(sz int) []oocAggSlot {
	if cap(g.slots) < sz {
		g.slots = make([]oocAggSlot, sz)
	} else {
		g.slots = g.slots[:sz]
		clear(g.slots)
	}
	return g.slots
}

// OOCGroupBy computes exact COUNT/SUM/MIN/MAX grouped by Key strictly within
// store.Budget(). Uses a zero-spill in-RAM hash table fast path when distinct
// keys fit; spills partial aggregates into radix partitions with recursive
// skew sub-partitioning otherwise.
func OOCGroupBy(
	store *OOCSpillStore,
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCAggRow),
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

	// Reserve up to 75% of budget for the initial hash table (leaves room for spill buffers).
	maxSlots := int((budget.Limit() * 3 / 4) / oocAggSlotBytes)
	sz := 64
	for sz*2 <= maxSlots {
		sz <<= 1
	}
	if sz > maxSlots {
		sz = 64
	}
	htBytes := int64(sz) * oocAggSlotBytes
	if !budget.Reserve(htBytes) {
		return st, ErrOOCBudgetExceeded
	}
	var gsc oocGroupByScratch
	ht := oocAggHT{
		slots: gsc.takeSlots(sz),
		mask:  uint64(sz - 1),
	}
	htHeld := true
	releaseHT := func() {
		if htHeld {
			budget.Release(htBytes)
			ht.slots = nil
			htHeld = false
		}
	}
	defer releaseHT()

	spilled := false
	fanout := 32
	if budget.Limit() < 2<<20 {
		fanout = 16
	}
	partLimit := max(32, int((budget.Limit()/2)/int64(fanout)/40))
	var parts []oocAggPartBuf
	cleanupParts := func() {
		for i := range parts {
			if parts[i].file != nil {
				_ = parts[i].file.Remove()
			}
		}
	}
	defer cleanupParts()

	mask := uint64(fanout - 1)
	var partReserve int64
	flushHTToSpill := func() error {
		budget.RecordSpill()
		if !spilled {
			spilled = true
			st.Spilled = true
			// Release HT reservation first so spill buffers stay strictly under cap.
			partReserve = int64(fanout) * int64(partLimit) * 40
			if partReserve > budget.Limit()/2 {
				partReserve = budget.Limit() / 2
			}
			parts = make([]oocAggPartBuf, fanout)
			rowSlab := make([]OOCAggRow, fanout*partLimit)
			for i := range fanout {
				off := i * partLimit
				parts[i].rows = rowSlab[off : off : off+partLimit]
			}
		}
		for i := range ht.slots {
			s := &ht.slots[i]
			if !s.used {
				continue
			}
			p := oocRadixHash(s.key, 0) & mask
			if err := parts[p].add(store, OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max}, partLimit, &gsc.raw, &gsc.ws); err != nil {
				return err
			}
			*s = oocAggSlot{}
		}
		ht.count = 0
		return nil
	}

	var spErr error
	err = stream(func(row OOCRowKV) bool {
		st.RowsIn++
		if !ht.merge(row.Key, 1, row.Val, row.Val, row.Val, 0) {
			if e := flushHTToSpill(); e != nil {
				spErr = e
				return false
			}
			// Retry into freshly emptied combining table.
			_ = ht.merge(row.Key, 1, row.Val, row.Val, row.Val, 0)
		}
		return true
	})
	if err != nil {
		return st, err
	}
	if spErr != nil {
		return st, spErr
	}

	// Zero-spill fast path!
	if !spilled {
		for i := range ht.slots {
			s := &ht.slots[i]
			if s.used {
				emit(OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max})
				st.RowsOut++
			}
		}
		return st, nil
	}

	// Flush final combining HT entries into radix partitions, then release HT.
	if err := flushHTToSpill(); err != nil {
		return st, err
	}
	releaseHT()
	for i := range fanout {
		if err := parts[i].flush(store, &gsc.raw, &gsc.ws); err != nil {
			return st, err
		}
		parts[i].rows = nil
	}

	for i := range fanout {
		f := parts[i].file
		parts[i].file = nil
		if f == nil {
			continue
		}
		if err := oocGroupByPartition(store, f, 1, emit, &st, &gsc); err != nil {
			return st, err
		}
	}
	return st, nil
}

func oocGroupByPartition(
	store *OOCSpillStore,
	f *OOCSpillFile,
	level int,
	emit func(OOCAggRow),
	st *OOCExecStats,
	gsc *oocGroupByScratch,
) error {
	defer func() {
		if f != nil {
			_ = f.Remove()
		}
	}()
	if level > st.MaxDepth {
		st.MaxDepth = level
	}
	budget := store.budget
	maxSlots := int((budget.Limit() * 3 / 4) / oocAggSlotBytes)
	sz := 64
	for sz*2 <= maxSlots {
		sz <<= 1
	}
	if sz > maxSlots {
		sz = 64
	}
	htBytes := int64(sz) * oocAggSlotBytes
	if !budget.Reserve(htBytes) {
		return ErrOOCBudgetExceeded
	}
	ht := oocAggHT{
		slots: gsc.takeSlots(sz),
		mask:  uint64(sz - 1),
	}
	htHeld := true
	releaseHT := func() {
		if htHeld {
			budget.Release(htBytes)
			ht.slots = nil
			htHeld = false
		}
	}
	defer releaseHT()

	var subParts []oocAggPartBuf
	spilled := false
	fanout := 16
	mask := uint64(fanout - 1)
	partLimit := max(32, int((budget.Limit()/2)/int64(fanout)/40))
	defer func() {
		for i := range subParts {
			if subParts[i].file != nil {
				_ = subParts[i].file.Remove()
			}
		}
	}()

	flushSub := func() error {
		budget.RecordSpill()
		if !spilled {
			spilled = true
			subParts = make([]oocAggPartBuf, fanout)
			rowSlab := make([]OOCAggRow, fanout*partLimit)
			for i := range fanout {
				off := i * partLimit
				subParts[i].rows = rowSlab[off : off : off+partLimit]
			}
		}
		for i := range ht.slots {
			s := &ht.slots[i]
			if !s.used {
				continue
			}
			p := oocRadixHash(s.key, level) & mask
			if err := subParts[p].add(store, OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max}, partLimit, &gsc.raw, &gsc.ws); err != nil {
				return err
			}
			*s = oocAggSlot{}
		}
		ht.count = 0
		return nil
	}

	if err := f.resetReader(&gsc.rd); err != nil {
		return err
	}
	for {
		cnt, data, rerr := gsc.rd.ReadNext(vsp1KindAgg64)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
		if err := oocDecodeAggColumnar(data, cnt, &gsc.batch); err != nil {
			return err
		}
		for _, ar := range gsc.batch {
			if !ht.merge(ar.Key, ar.Count, ar.Sum, ar.Min, ar.Max, level) {
				if err := flushSub(); err != nil {
					return err
				}
				_ = ht.merge(ar.Key, ar.Count, ar.Sum, ar.Min, ar.Max, level)
			}
		}
	}
	_ = f.Remove()
	f = nil

	if !spilled {
		for i := range ht.slots {
			s := &ht.slots[i]
			if s.used {
				emit(OOCAggRow{Key: s.key, Count: s.cnt, Sum: s.sum, Min: s.min, Max: s.max})
				st.RowsOut++
			}
		}
		return nil
	}
	if err := flushSub(); err != nil {
		return err
	}
	releaseHT()
	for i := range fanout {
		if err := subParts[i].flush(store, &gsc.raw, &gsc.ws); err != nil {
			return err
		}
		subParts[i].rows = nil
	}
	for i := range fanout {
		sf := subParts[i].file
		subParts[i].file = nil
		if sf == nil {
			continue
		}
		if err := oocGroupByPartition(store, sf, level+1, emit, st, gsc); err != nil {
			return err
		}
	}
	return nil
}

package driver

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
)

// Sorted apply order of a spilled table.
//
// A table whose store supports sorted ingest (durable.Table.IngestSorted) is
// applied in key order, bottom-up, instead of in 64-row chunks in first-write
// order. Before the commit record is written, COMMIT gives every such table an
// apply order:
//
//   - When every new key was written in ascending order (a COPY or an INSERT
//     of increasing keys), first-write order is already key order and nothing
//     is sorted.
//   - Otherwise the entries are sorted externally: runs of up to
//     txStageSortRun records (16-byte key prefix, entry ordinal, data region)
//     are sorted in one reused buffer and written to the stage file, then
//     merged in one k-way pass into an array of u64 ordinals, the order
//     region. The runs are released after the merge.
//
// The order region is synced with the rest of the stage before the commit
// record, so recovery resumes from a fence measured in sorted positions. For
// each data region the merge records one past the last sorted position whose
// row lives there, so apply releases a data region as soon as the rows it
// holds are durable in the table.

const (
	// txStageSortRecordBytes is one run record:
	//	key prefix u64 | key prefix u64 | entry ordinal u64 | data region u64
	txStageSortRecordBytes = 32
	// txStageSortRun is the record count of one in-memory run (32 MiB).
	txStageSortRun = 1 << 20
	// txStageOrderChunk is the ordinal count buffered per order write.
	txStageOrderChunk = 1 << 17
)

// txStageSortedIngest selects sorted ingest for eligible tables; benchmarks
// turn it off to measure the chunk path.
var txStageSortedIngest = true

// txStageSortRunRecords is txStageSortRun; tests lower it to force merges.
var txStageSortRunRecords = txStageSortRun

type txSortRecord struct {
	p0, p1, ord, region uint64
}

// keyPrefix packs the first 16 bytes of key big-endian, zero padded, so
// comparing prefixes orders keys except when they tie.
func keyPrefix(key string) (uint64, uint64) {
	if len(key) >= 16 {
		p0 := uint64(key[0])<<56 | uint64(key[1])<<48 | uint64(key[2])<<40 | uint64(key[3])<<32 |
			uint64(key[4])<<24 | uint64(key[5])<<16 | uint64(key[6])<<8 | uint64(key[7])
		p1 := uint64(key[8])<<56 | uint64(key[9])<<48 | uint64(key[10])<<40 | uint64(key[11])<<32 |
			uint64(key[12])<<24 | uint64(key[13])<<16 | uint64(key[14])<<8 | uint64(key[15])
		return p0, p1
	}
	var b [16]byte
	copy(b[:], key)
	return binary.BigEndian.Uint64(b[:8]), binary.BigEndian.Uint64(b[8:])
}

// txSortScratch is the sorter's reusable state for one commit.
type txSortScratch struct {
	set  *txSpillSet
	recs []txSortRecord
	buf  []byte
}

func (s *txSortScratch) compare(a, b *txSortRecord) int {
	switch {
	case a.p0 != b.p0:
		if a.p0 < b.p0 {
			return -1
		}
		return 1
	case a.p1 != b.p1:
		if a.p1 < b.p1 {
			return -1
		}
		return 1
	}
	return strings.Compare(s.set.keyOf(s.set.entry(a.ord)), s.set.keyOf(s.set.entry(b.ord)))
}

// orderStageTable gives st its sorted apply order. It returns the stage-file
// bytes the order occupies after sorting.
func (s *txStage) orderStageTable(st *txStageTable) error {
	set := st.set
	if set.ascending || set.count < 2 {
		return nil
	}
	sp := s.sp
	orderBytes := alignSpill(set.count * 8)
	orderOff, orderMem, err := sp.region(orderBytes)
	if err != nil {
		return err
	}
	st.order = txSpillRegion{off: orderOff, mem: orderMem}
	st.ordered = true
	sc := &txSortScratch{set: set}
	runLen := uint64(txStageSortRunRecords)
	sc.recs = make([]txSortRecord, 0, min(set.count, runLen))
	last := make([]uint64, len(set.data))
	var runs []txSpillRegion
	var runCounts []uint64
	for first := uint64(0); first < set.count; first += runLen {
		end := min(first+runLen, set.count)
		sc.recs = sc.recs[:0]
		for i := first; i < end; i++ {
			e := set.entry(i)
			p0, p1 := keyPrefix(set.keyOf(e))
			sc.recs = append(sc.recs, txSortRecord{p0, p1, i, e.region})
		}
		slices.SortFunc(sc.recs, func(a, b txSortRecord) int { return sc.compare(&a, &b) })
		if first == 0 && end == set.count {
			// One run: write the order directly without allocating the 4 MiB run buffer.
			w := orderWriter{s: s, st: st, last: last, maxRows: set.count}
			for i := range sc.recs {
				if err := w.add(&sc.recs[i]); err != nil {
					return err
				}
			}
			if err := w.flush(); err != nil {
				return err
			}
			set.dataLast = last
			return nil
		}
		if sc.buf == nil {
			sc.buf = make([]byte, 0, min(int(runLen), txStageOrderChunk)*txStageSortRecordBytes)
		}
		size := alignSpill(uint64(len(sc.recs)) * txStageSortRecordBytes)
		off, mem, err := sp.region(size)
		if err != nil {
			return err
		}
		at := off
		sc.buf = sc.buf[:0]
		for i := range sc.recs {
			r := &sc.recs[i]
			sc.buf = binary.LittleEndian.AppendUint64(sc.buf, r.p0)
			sc.buf = binary.LittleEndian.AppendUint64(sc.buf, r.p1)
			sc.buf = binary.LittleEndian.AppendUint64(sc.buf, r.ord)
			sc.buf = binary.LittleEndian.AppendUint64(sc.buf, r.region)
			if len(sc.buf) == cap(sc.buf) || i == len(sc.recs)-1 {
				if err := sp.writeAt(sc.buf, at); err != nil {
					return err
				}
				at += uint64(len(sc.buf))
				sc.buf = sc.buf[:0]
			}
		}
		runs = append(runs, txSpillRegion{off: off, mem: mem})
		runCounts = append(runCounts, uint64(len(sc.recs)))
	}
	sc.recs = nil
	m := &runMerge{sc: sc}
	for i := range runs {
		c := runCursor{mem: runs[i].mem, n: runCounts[i]}
		c.load()
		m.cursors = append(m.cursors, c)
	}
	heap.Init(m)
	w := orderWriter{s: s, st: st, last: last, maxRows: set.count}
	for m.Len() != 0 {
		c := &m.cursors[0]
		rec := c.cur
		if err := w.add(&rec); err != nil {
			return err
		}
		sp.touch(txStageSortRecordBytes)
		c.at++
		if c.at == c.n {
			heap.Pop(m)
		} else {
			c.load()
			heap.Fix(m, 0)
		}
	}
	if err := w.flush(); err != nil {
		return err
	}
	for _, run := range runs {
		if s.punch {
			if err := punchSpill(sp.file, run.off, uint64(len(run.mem))); err != nil {
				s.punch = false
			}
		}
		sp.unmap(run.off, run.mem)
	}
	set.dataLast = last
	return nil
}

// orderWriter appends sorted ordinals to the order region and tracks, per
// data region, one past the last sorted position whose row lives there.
type orderWriter struct {
	s       *txStage
	st      *txStageTable
	last    []uint64
	buf     []byte
	pos     uint64
	maxRows uint64
}

func (w *orderWriter) add(r *txSortRecord) error {
	if w.buf == nil {
		chunk := uint64(txStageOrderChunk)
		if w.maxRows > 0 && w.maxRows < chunk {
			chunk = w.maxRows
		}
		w.buf = make([]byte, 0, chunk*8)
	}
	w.buf = binary.LittleEndian.AppendUint64(w.buf, r.ord)
	w.pos++
	if r.region >= uint64(len(w.last)) {
		return fmt.Errorf("%w: entry %d names data region %d", errStagedCommitCorrupt, r.ord, r.region)
	}
	w.last[r.region] = w.pos
	if len(w.buf) == cap(w.buf) {
		return w.flush()
	}
	return nil
}

func (w *orderWriter) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	off := w.st.order.off + (w.pos-uint64(len(w.buf)/8))*8
	if err := w.s.sp.writeAt(w.buf, off); err != nil {
		return err
	}
	w.buf = w.buf[:0]
	return nil
}

type runCursor struct {
	mem   []byte
	n, at uint64
	cur   txSortRecord
}

func (c *runCursor) load() {
	b := c.mem[c.at*txStageSortRecordBytes:]
	c.cur = txSortRecord{
		p0:     binary.LittleEndian.Uint64(b[0:]),
		p1:     binary.LittleEndian.Uint64(b[8:]),
		ord:    binary.LittleEndian.Uint64(b[16:]),
		region: binary.LittleEndian.Uint64(b[24:]),
	}
}

// runMerge is a min-heap of run cursors.
type runMerge struct {
	sc      *txSortScratch
	cursors []runCursor
}

func (m *runMerge) Len() int { return len(m.cursors) }
func (m *runMerge) Less(i, j int) bool {
	return m.sc.compare(&m.cursors[i].cur, &m.cursors[j].cur) < 0
}
func (m *runMerge) Swap(i, j int) { m.cursors[i], m.cursors[j] = m.cursors[j], m.cursors[i] }
func (m *runMerge) Push(x any)    { m.cursors = append(m.cursors, x.(runCursor)) }
func (m *runMerge) Pop() any {
	c := m.cursors[len(m.cursors)-1]
	m.cursors = m.cursors[:len(m.cursors)-1]
	return c
}

// orderAt returns the entry ordinal at sorted position p.
func (st *txStageTable) orderAt(p uint64) uint64 {
	if !st.ordered {
		return p
	}
	return binary.LittleEndian.Uint64(st.order.mem[p*8:])
}

// txStageSource feeds one table's committed rows to IngestSorted in sorted
// order, from position pos, stopping after limit bytes so apply can fence.
type txStageSource struct {
	st         *txStageTable
	pos, mark  uint64
	bytes      uint64
	markBytes  uint64
	limit      uint64
	saved      uint64
	savedBytes uint64
}

func (src *txStageSource) Next() (key, value []byte, remove, ok bool, err error) {
	set := src.st.set
	for src.pos < set.count {
		if src.bytes >= src.limit {
			src.mark, src.markBytes = src.pos, src.bytes
			return nil, nil, false, false, nil
		}
		at := src.pos
		key, doc, remove, existed, err := set.stageEntry(src.st.orderAt(at))
		if err != nil {
			return nil, nil, false, false, err
		}
		src.mark, src.markBytes = at, src.bytes
		src.pos++
		src.bytes += uint64(len(key) + len(doc))
		if remove && !existed {
			continue
		}
		return key, doc, remove, true, nil
	}
	src.mark, src.markBytes = src.pos, src.bytes
	return nil, nil, false, false, nil
}

// Mark saves the position of the row the last Next returned.
func (src *txStageSource) Mark() { src.saved, src.savedBytes = src.mark, src.markBytes }

// Rewind makes the next Next return the row that Next returned before Mark.
func (src *txStageSource) Rewind() error {
	src.pos, src.bytes = src.saved, src.savedBytes
	return nil
}

// applyIngestTable applies table ti bottom-up in key order, one fence per
// txStageFenceBytes of rows.
func (s *txStage) applyIngestTable(ti uint64) error {
	st := &s.tables[ti]
	collection := st.table.collection
	src := &txStageSource{st: st, limit: txStageFenceBytes}
	if s.mark.table == ti && s.mark.pass == st.finalPass() {
		src.pos = s.mark.ordinal
	}
	for src.pos < st.set.count {
		src.bytes = 0
		if _, err := collection.IngestSorted(src); err != nil {
			return err
		}
		if stagedChunkAppliedHook != nil {
			if err := stagedChunkAppliedHook(); err != nil {
				return err
			}
		}
		if err := collection.CheckpointRedoOwned(); err != nil {
			return err
		}
		if src.pos >= st.set.count {
			break
		}
		if err := s.fence(txStageMark{ti, st.finalPass(), src.pos}); err != nil {
			return err
		}
	}
	if err := collection.EndRedoOwned(); err != nil {
		return err
	}
	return s.fence(txStageMark{ti + 1, 0, 0})
}

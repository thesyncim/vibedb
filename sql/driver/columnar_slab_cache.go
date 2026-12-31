package driver

import (
	"math"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/s3fifo"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

const defaultColSlabCacheBytes = 64 << 20 // 64 MiB shared S3-FIFO budget per database

type columnSlabKey struct {
	tableID uint64
	gen     uint64
	colIdx  int
}

func (k columnSlabKey) hash() uint64 {
	h := k.tableID * 0x9e3779b97f4a7c15
	h ^= (k.gen + 0x517cc1b727220a95) * 0xbf58476d1ce4e5b9
	h ^= uint64(k.colIdx+1) * 0x94d049bb133111eb
	return h ^ (h >> 32)
}

type columnSlabLoadKey struct {
	tableID uint64
	gen     uint64
}

type columnarSlabFlight struct {
	done chan struct{}
}

// columnarSlabStore caches immutable per-(tableID, generation, colIdx) decoded
// columnar arrays across all prepared statements and connections in a database.
type columnarSlabStore struct {
	cache *s3fifo.Cache[columnSlabKey, *directColumnarCol]
	sfMu  sync.Mutex
	sf    map[columnSlabLoadKey]*columnarSlabFlight
}

func newColumnarSlabStore(maxBytes int64) *columnarSlabStore {
	if maxBytes <= 0 {
		maxBytes = defaultColSlabCacheBytes
	}
	return &columnarSlabStore{
		cache: s3fifo.New[columnSlabKey, *directColumnarCol](maxBytes, nil),
		sf:    make(map[columnSlabLoadKey]*columnarSlabFlight),
	}
}

func (d *database) ensureColSlabs() *columnarSlabStore {
	if d == nil {
		return nil
	}
	if cs := d.colSlabs.Load(); cs != nil {
		return cs
	}
	cs := newColumnarSlabStore(defaultColSlabCacheBytes)
	if d.colSlabs.CompareAndSwap(nil, cs) {
		return cs
	}
	return d.colSlabs.Load()
}

func (s *columnarSlabStore) clear() {
	if s == nil {
		return
	}
	s.cache.Clear()
}

func matchColumnSlabKey(cand, want columnSlabKey) bool {
	return cand == want
}

func (s *columnarSlabStore) get(tableID, gen uint64, colIdx int) (*directColumnarCol, bool) {
	key := columnSlabKey{tableID: tableID, gen: gen, colIdx: colIdx}
	return s3fifo.GetMatch(s.cache, key.hash(), key, matchColumnSlabKey)
}

func (s *columnarSlabStore) put(tableID, gen uint64, colIdx int, col *directColumnarCol) {
	if col == nil || col.retainedBytes <= 0 || col.retainedBytes > s.cache.MaxEntryBytes() {
		return
	}
	key := columnSlabKey{tableID: tableID, gen: gen, colIdx: colIdx}
	s.cache.Put(key.hash(), key, col, col.retainedBytes, func(cand columnSlabKey) bool {
		return cand == key
	})
}

// peekAll attempts to fill dst exclusively from already-resident slabs for
// (tableID, gen). It never opens a snapshot or scans storage, and allocates 0
// bytes on the hot path.
func (s *columnarSlabStore) peekAll(
	tableID, gen uint64,
	scanCols []int,
	dst []*directColumnarCol,
	requireSortedPK bool,
	pkPos int,
) (int, bool) {
	if s == nil || tableID == 0 || len(scanCols) == 0 || len(dst) < len(scanCols) {
		return 0, false
	}
	rows := 0
	for i, colIdx := range scanCols {
		col, ok := s.get(tableID, gen, colIdx)
		if !ok || col == nil {
			return 0, false
		}
		if i == 0 {
			rows = col.rows
		} else if col.rows != rows {
			return 0, false
		}
		if requireSortedPK && i == pkPos && !col.sortedAscPK {
			return 0, false
		}
		dst[i] = col
	}
	return rows, true
}

func (s *columnarSlabStore) acquireFlight(lk columnSlabLoadKey) (*columnarSlabFlight, bool) {
	s.sfMu.Lock()
	if f, exists := s.sf[lk]; exists {
		s.sfMu.Unlock()
		return f, false
	}
	f := &columnarSlabFlight{done: make(chan struct{})}
	s.sf[lk] = f
	s.sfMu.Unlock()
	return f, true
}

func (s *columnarSlabStore) releaseFlight(lk columnSlabLoadKey, f *columnarSlabFlight) {
	s.sfMu.Lock()
	if s.sf[lk] == f {
		delete(s.sf, lk)
	}
	s.sfMu.Unlock()
	close(f.done)
}

var emptyColumnarSlabs [16]directColumnarCol

func init() {
	for i := range emptyColumnarSlabs {
		emptyColumnarSlabs[i] = directColumnarCol{
			typ:         columnbatch.ColType(i),
			allASCII:    true,
			sortedAscPK: true,
		}
	}
}

func emptyColumnarSlab(typ columnbatch.ColType) *directColumnarCol {
	if int(typ) >= 0 && int(typ) < len(emptyColumnarSlabs) {
		return &emptyColumnarSlabs[int(typ)]
	}
	return &directColumnarCol{typ: typ, allASCII: true, sortedAscPK: true}
}

const estimatedDirectColumnarColBytes = 512

func finalizeColumnarSlabBytes(col *directColumnarCol) int64 {
	n := int64(estimatedDirectColumnarColBytes)
	n += int64(cap(col.nulls)) * 8
	n += int64(cap(col.ints)) * 8
	n += int64(cap(col.floats)) * 8
	n += int64(cap(col.bools)) * 8
	n += int64(cap(col.byteOff)) * 4
	n += int64(cap(col.byteLen)) * 4
	n += int64(cap(col.arena))
	if n < 64 {
		n = 64
	}
	col.retainedBytes = n
	return n
}

// loadMissing populates dst with immutable per-column slabs for table's current
// generation, scanning VCSB storage only for columns absent from the shared
// S3-FIFO cache. Concurrent misses on the same (tableID, generation) are
// serialized via singleflight so storage is scanned once.
func (s *columnarSlabStore) loadMissing(
	tableID uint64,
	table *durable.Table,
	cSchema *query.ColumnarSchema,
	scanCols []int,
	dst []*directColumnarCol,
	requireSortedPK bool,
	pkPos int,
) (gen uint64, rows int, ok bool) {
	if s == nil || table == nil || cSchema == nil || tableID == 0 || len(scanCols) == 0 || len(dst) < len(scanCols) {
		return 0, 0, false
	}
	curGen := table.Generation()
	if r, hit := s.peekAll(tableID, curGen, scanCols, dst, requireSortedPK, pkPos); hit {
		return curGen, r, true
	}

	var snap durable.Snapshot
	if err := table.SnapshotInto(&snap); err != nil {
		return 0, 0, false
	}
	defer snap.Close()

	snapGen := snap.Generation()
	if r, hit := s.peekAll(tableID, snapGen, scanCols, dst, requireSortedPK, pkPos); hit {
		return snapGen, r, true
	}

	total := snap.Len()
	if total > directColumnarMaxCachedRows {
		return snapGen, 0, false
	}
	if total == 0 {
		for i, colIdx := range scanCols {
			if colIdx < 0 || colIdx >= len(cSchema.Types) {
				return snapGen, 0, false
			}
			dst[i] = emptyColumnarSlab(cSchema.Types[colIdx])
		}
		return snapGen, 0, true
	}

	lk := columnSlabLoadKey{tableID: tableID, gen: snapGen}
	for {
		flight, leader := s.acquireFlight(lk)
		if !leader {
			<-flight.done
			if r, hit := s.peekAll(tableID, snapGen, scanCols, dst, requireSortedPK, pkPos); hit {
				return snapGen, r, true
			}
			// A follower's missing column may have been absent from the leader's
			// projection or evicted; retry as leader.
			continue
		}
		gen, rows, ok = s.loadMissingLeader(tableID, &snap, snapGen, int(total), cSchema, scanCols, dst, requireSortedPK, pkPos)
		s.releaseFlight(lk, flight)
		return gen, rows, ok
	}
}

func (s *columnarSlabStore) loadMissingLeader(
	tableID uint64,
	snap *durable.Snapshot,
	snapGen uint64,
	total int,
	cSchema *query.ColumnarSchema,
	scanCols []int,
	dst []*directColumnarCol,
	requireSortedPK bool,
	pkPos int,
) (uint64, int, bool) {
	var missingIdx [16]int
	var missingDst [16]int
	mIdx := missingIdx[:0]
	mDst := missingDst[:0]

	rows := -1
	for i, colIdx := range scanCols {
		if colIdx < 0 || colIdx >= len(cSchema.Types) {
			return snapGen, 0, false
		}
		if col, hit := s.get(tableID, snapGen, colIdx); hit && col != nil {
			if rows < 0 {
				rows = col.rows
			} else if col.rows != rows {
				return snapGen, 0, false
			}
			dst[i] = col
			continue
		}
		mIdx = append(mIdx, colIdx)
		mDst = append(mDst, i)
	}

	if len(mIdx) == 0 {
		if rows < 0 {
			return snapGen, 0, false
		}
		if requireSortedPK && !dst[pkPos].sortedAscPK {
			return snapGen, 0, false
		}
		return snapGen, rows, true
	}

	built := make([]*directColumnarCol, len(mIdx))
	for j, colIdx := range mIdx {
		typ := cSchema.Types[colIdx]
		c := &directColumnarCol{
			typ:         typ,
			allASCII:    true,
			sortedAscPK: typ == columnbatch.TypeInt64,
		}
		switch typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			c.ints = make([]int64, 0, total)
		case columnbatch.TypeFloat64:
			c.floats = make([]float64, 0, total)
		case columnbatch.TypeBool:
			c.bools = make([]uint64, 0, columnbatch.NullWords(total))
		case columnbatch.TypeBytes:
			c.byteOff = make([]uint32, 0, total)
			c.byteLen = make([]uint32, 0, total)
		}
		built[j] = c
	}

	var batch columnbatch.Batch
	rowCount := 0
	scanOK := true
	err := snap.ScanColumnarInto(mIdx, &batch, func(b *columnbatch.Batch) error {
		if b.Rows == 0 {
			return nil
		}
		if len(b.Cols) != len(built) || rowCount+b.Rows > directColumnarMaxCachedRows {
			scanOK = false
			return durable.ErrClosed
		}
		for j, col := range built {
			src := &b.Cols[j]
			if src.Type != col.typ {
				scanOK = false
				return durable.ErrClosed
			}
			if col.sortedAscPK {
				if src.HasNulls() {
					col.sortedAscPK = false
				} else {
					var prev int64
					if rowCount > 0 {
						prev = col.ints[rowCount-1]
					}
					for r := range b.Rows {
						v := src.I64[r]
						if (rowCount > 0 || r > 0) && v <= prev {
							col.sortedAscPK = false
							break
						}
						prev = v
					}
				}
			}
			if !appendDirectColumnarBatchCol(col, src, b.Rows, rowCount, &col.arena) {
				scanOK = false
				return durable.ErrClosed
			}
		}
		rowCount += b.Rows
		return nil
	})
	if err != nil || !scanOK {
		return snapGen, 0, false
	}
	if rows >= 0 && rowCount != rows {
		return snapGen, 0, false
	}
	for j, col := range built {
		col.rows = rowCount
		if col.typ != columnbatch.TypeInt64 || col.hasNulls {
			col.sortedAscPK = false
		}
		if col.arena != nil && len(col.arena) == 0 {
			col.arena = nil
		}
		if uint64(rowCount) > math.MaxUint32 {
			return snapGen, 0, false
		}
		finalizeColumnarSlabBytes(col)
		s.put(tableID, snapGen, mIdx[j], col)
		dst[mDst[j]] = col
	}
	if requireSortedPK && !dst[pkPos].sortedAscPK {
		return snapGen, 0, false
	}
	return snapGen, rowCount, true
}

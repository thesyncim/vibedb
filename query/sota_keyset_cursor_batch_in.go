package query

import (
	"cmp"
	"slices"
)

// KeysetDir specifies the pagination sort direction for tuple keyset seeking.
type KeysetDir uint8

const (
	// KeysetDesc orders by (GREATEST(last_event_at, created_at) DESC, entity_id DESC).
	KeysetDesc KeysetDir = iota
	// KeysetAsc orders by (GREATEST(last_event_at, created_at) ASC, entity_id ASC).
	KeysetAsc
)

// DefaultKeysetNullsLast matches PostgreSQL's default NULL ordering:
// DESC -> NULLS FIRST (false), ASC -> NULLS LAST (true).
func DefaultKeysetNullsLast(dir KeysetDir) bool {
	return dir == KeysetAsc
}

// KeysetCursor represents a tuple keyset boundary (ts, entity_id).
type KeysetCursor struct {
	HasCursor bool
	TS        int64
	TSNull    bool
	EntityID  int64
}

// KeysetQuery configures a paginated Top-K query over entities.
type KeysetQuery struct {
	Dir             KeysetDir
	NullsLast       bool
	HasTenantFilter bool
	TenantID        int64
	Cursor          KeysetCursor
	Limit           int
}

// KeysetRow is one projected result row emitted in exact SQL ORDER BY order.
type KeysetRow struct {
	TS       int64
	TSNull   bool
	EntityID int64
	TenantID int64
	ChunkIdx uint32
	LocalRow uint32
}

// KeysetStats reports chunk pruning and early-exit counters for a pagination query.
type KeysetStats struct {
	ChunksTotal   int
	ChunksScanned int
	ChunksPruned  int
	RowsVisited   int
	EarlyExits    int
}

// EntityPageChunk stores one immutable columnar chunk of entity timestamps and
// IDs with precomputed min/max zone-map metadata for GREATEST(last_event_at, created_at).
type EntityPageChunk struct {
	TenantID       []int64
	EntityID       []int64
	LastEventAt    []int64
	LastEventValid []bool // nil means all non-null
	CreatedAt      []int64
	CreatedValid   []bool // nil means all non-null

	// Precomputed zone-map metadata.
	MinTenantID      int64
	MaxTenantID      int64
	MinTS            int64
	MaxTS            int64
	HasNonNullTS     bool
	HasNullTS        bool
	MinEntityAtMinTS int64
	MaxEntityAtMaxTS int64
	MinEntityNullTS  int64
	MaxEntityNullTS  int64
}

// EntityPageTable holds a set of EntityPageChunks with precomputed chunk visit
// orders for DESC and ASC Top-K early exit.
type EntityPageTable struct {
	Chunks    []EntityPageChunk
	DescOrder []int // sorted by HasNullTS (for nulls-first check) / MaxTS DESC
	AscOrder  []int // sorted by MinTS ASC
}

// keysetGreatestTS computes PostgreSQL-exact GREATEST(last_event_at, created_at),
// ignoring NULL arguments and returning (0, true) iff both arguments are NULL.
func keysetGreatestTS(last int64, lastOK bool, created int64, createdOK bool) (ts int64, isNull bool) {
	switch {
	case lastOK && createdOK:
		if last >= created {
			return last, false
		}
		return created, false
	case lastOK:
		return last, false
	case createdOK:
		return created, false
	default:
		return 0, true
	}
}

func (c *EntityPageChunk) effectiveTS(row int) (int64, bool) {
	lastOK := c.LastEventValid == nil || c.LastEventValid[row]
	createdOK := c.CreatedValid == nil || c.CreatedValid[row]
	return keysetGreatestTS(c.LastEventAt[row], lastOK, c.CreatedAt[row], createdOK)
}

// ComputeZoneMap populates min/max tenant, effective GREATEST timestamp, and
// tie-breaking entity_id bounds for c.
func (c *EntityPageChunk) ComputeZoneMap() {
	n := len(c.EntityID)
	c.HasNonNullTS = false
	c.HasNullTS = false
	if n == 0 {
		return
	}
	c.MinTenantID = c.TenantID[0]
	c.MaxTenantID = c.TenantID[0]
	for r := range n {
		tid := c.TenantID[r]
		if tid < c.MinTenantID {
			c.MinTenantID = tid
		} else if tid > c.MaxTenantID {
			c.MaxTenantID = tid
		}
		ts, isNull := c.effectiveTS(r)
		eid := c.EntityID[r]
		if isNull {
			if !c.HasNullTS {
				c.HasNullTS = true
				c.MinEntityNullTS = eid
				c.MaxEntityNullTS = eid
			} else {
				if eid < c.MinEntityNullTS {
					c.MinEntityNullTS = eid
				}
				if eid > c.MaxEntityNullTS {
					c.MaxEntityNullTS = eid
				}
			}
			continue
		}
		if !c.HasNonNullTS {
			c.HasNonNullTS = true
			c.MinTS = ts
			c.MaxTS = ts
			c.MinEntityAtMinTS = eid
			c.MaxEntityAtMaxTS = eid
		} else {
			if ts < c.MinTS {
				c.MinTS = ts
				c.MinEntityAtMinTS = eid
			} else if ts == c.MinTS && eid < c.MinEntityAtMinTS {
				c.MinEntityAtMinTS = eid
			}
			if ts > c.MaxTS {
				c.MaxTS = ts
				c.MaxEntityAtMaxTS = eid
			} else if ts == c.MaxTS && eid > c.MaxEntityAtMaxTS {
				c.MaxEntityAtMaxTS = eid
			}
		}
	}
}

// NewEntityPageTable builds zone maps and pre-sorted chunk visitation orders.
func NewEntityPageTable(chunks []EntityPageChunk) *EntityPageTable {
	for i := range chunks {
		chunks[i].ComputeZoneMap()
	}
	desc := make([]int, len(chunks))
	asc := make([]int, len(chunks))
	for i := range chunks {
		desc[i] = i
		asc[i] = i
	}
	slices.SortFunc(desc, func(a, b int) int {
		ca, cb := &chunks[a], &chunks[b]
		if ca.HasNonNullTS != cb.HasNonNullTS {
			if ca.HasNonNullTS {
				return -1
			}
			return 1
		}
		if ca.MaxTS != cb.MaxTS {
			return cmp.Compare(cb.MaxTS, ca.MaxTS)
		}
		return cmp.Compare(cb.MaxEntityAtMaxTS, ca.MaxEntityAtMaxTS)
	})
	slices.SortFunc(asc, func(a, b int) int {
		ca, cb := &chunks[a], &chunks[b]
		if ca.HasNonNullTS != cb.HasNonNullTS {
			if ca.HasNonNullTS {
				return -1
			}
			return 1
		}
		if ca.MinTS != cb.MinTS {
			return cmp.Compare(ca.MinTS, cb.MinTS)
		}
		return cmp.Compare(ca.MinEntityAtMinTS, cb.MinEntityAtMinTS)
	})
	return &EntityPageTable{
		Chunks:    chunks,
		DescOrder: desc,
		AscOrder:  asc,
	}
}

// keysetRowLess reports whether a strictly precedes b in the configured ORDER BY.
func keysetRowLess(a, b KeysetRow, dir KeysetDir, nullsLast bool) bool {
	if a.TSNull != b.TSNull {
		if nullsLast {
			return !a.TSNull // non-null before null
		}
		return a.TSNull // null before non-null
	}
	if !a.TSNull && a.TS != b.TS {
		if dir == KeysetDesc {
			return a.TS > b.TS
		}
		return a.TS < b.TS
	}
	if dir == KeysetDesc {
		return a.EntityID > b.EntityID
	}
	return a.EntityID < b.EntityID
}

// keysetAfterCursor reports whether row r strictly follows the cursor boundary.
func keysetAfterCursor(r KeysetRow, q *KeysetQuery) bool {
	if !q.Cursor.HasCursor {
		return true
	}
	cur := KeysetRow{TS: q.Cursor.TS, TSNull: q.Cursor.TSNull, EntityID: q.Cursor.EntityID}
	return keysetRowLess(cur, r, q.Dir, q.NullsLast)
}

// KeysetScratch holds reusable Top-K heap buffers for 0.00 allocs/run warm pagination.
type KeysetScratch struct {
	heap []KeysetRow
}

// chunkCanContribute checks zone-map bounds against tenant filter, cursor, and
// current Top-K worst entry. Returns (canContribute, canEarlyStopAllRemaining).
// Note: early-stop is only safe when chunks are ordered appropriately and NULL
// placement cannot introduce better rows in later chunks.
func chunkCanContribute(c *EntityPageChunk, q *KeysetQuery, haveWorst bool, worst KeysetRow) (canUse bool, canStop bool) {
	if len(c.EntityID) == 0 {
		return false, false
	}
	if q.HasTenantFilter && (q.TenantID < c.MinTenantID || q.TenantID > c.MaxTenantID) {
		return false, false
	}
	// Check cursor elimination against chunk bounds.
	if q.Cursor.HasCursor {
		if q.Dir == KeysetDesc {
			if !q.Cursor.TSNull {
				if q.NullsLast {
					// Non-null rows > cursor are skipped; all null rows follow cursor.
					if !c.HasNullTS && c.HasNonNullTS {
						if c.MinTS > q.Cursor.TS || (c.MinTS == q.Cursor.TS && c.MinEntityAtMinTS >= q.Cursor.EntityID) {
							return false, false
						}
					}
				} else {
					// Nulls came before cursor, so null-only chunks are already passed.
					if !c.HasNonNullTS {
						return false, false
					}
					if c.MinTS > q.Cursor.TS || (c.MinTS == q.Cursor.TS && c.MinEntityAtMinTS >= q.Cursor.EntityID) {
						return false, false
					}
				}
			} else if !q.NullsLast {
				// Cursor is on NULL with NULLS FIRST: all NULL rows with eid >= cursor skipped, non-null always eligible.
				if !c.HasNonNullTS && c.HasNullTS && c.MinEntityNullTS >= q.Cursor.EntityID {
					return false, false
				}
			} else {
				// Cursor is on NULL with NULLS LAST: only NULL rows with eid < cursor remain.
				if !c.HasNullTS || c.MinEntityNullTS >= q.Cursor.EntityID {
					return false, false
				}
			}
		} else {
			if !q.Cursor.TSNull {
				if q.NullsLast {
					if !c.HasNullTS && c.HasNonNullTS {
						if c.MaxTS < q.Cursor.TS || (c.MaxTS == q.Cursor.TS && c.MaxEntityAtMaxTS <= q.Cursor.EntityID) {
							return false, false
						}
					}
				} else {
					if !c.HasNonNullTS {
						return false, false
					}
					if c.MaxTS < q.Cursor.TS || (c.MaxTS == q.Cursor.TS && c.MaxEntityAtMaxTS <= q.Cursor.EntityID) {
						return false, false
					}
				}
			} else if q.NullsLast {
				if !c.HasNullTS || c.MaxEntityNullTS <= q.Cursor.EntityID {
					return false, false
				}
			} else {
				if !c.HasNonNullTS && c.HasNullTS && c.MaxEntityNullTS <= q.Cursor.EntityID {
					return false, false
				}
			}
		}
	}

	// Dynamic Top-K threshold pruning against worst accepted row.
	if haveWorst {
		if q.Dir == KeysetDesc {
			if q.NullsLast {
				if worst.TSNull {
					if !c.HasNonNullTS && c.HasNullTS && c.MaxEntityNullTS <= worst.EntityID {
						return false, false
					}
				} else {
					// Worst is non-null: no null row can beat it, and later DescOrder chunks have smaller MaxTS.
					if !c.HasNonNullTS {
						return false, false
					}
					if c.MaxTS < worst.TS || (c.MaxTS == worst.TS && c.MaxEntityAtMaxTS <= worst.EntityID) {
						return false, true
					}
				}
			} else {
				// NULLS FIRST: cannot stop while later chunks might contain NULL rows, so prune only if no null.
				if worst.TSNull {
					if !c.HasNonNullTS && c.HasNullTS && c.MaxEntityNullTS <= worst.EntityID {
						return false, false
					}
				} else if !c.HasNullTS && c.HasNonNullTS {
					if c.MaxTS < worst.TS || (c.MaxTS == worst.TS && c.MaxEntityAtMaxTS <= worst.EntityID) {
						return false, false
					}
				}
			}
		} else {
			if q.NullsLast {
				if worst.TSNull {
					if !c.HasNonNullTS && c.HasNullTS && c.MinEntityNullTS >= worst.EntityID {
						return false, false
					}
				} else {
					if !c.HasNonNullTS {
						return false, false
					}
					if c.MinTS > worst.TS || (c.MinTS == worst.TS && c.MinEntityAtMinTS >= worst.EntityID) {
						return false, true
					}
				}
			} else {
				if worst.TSNull {
					if !c.HasNonNullTS && c.HasNullTS && c.MinEntityNullTS >= worst.EntityID {
						return false, false
					}
				} else if !c.HasNullTS && c.HasNonNullTS {
					if c.MinTS > worst.TS || (c.MinTS == worst.TS && c.MinEntityAtMinTS >= worst.EntityID) {
						return false, false
					}
				}
			}
		}
	}
	return true, false
}

// ExecuteKeysetPageInto executes a pruned Top-K tuple keyset seek over t,
// writing up to q.Limit rows in exact SQL ORDER BY order into dst[:0].
// Executes with 0.00 allocs/run warm when dst and sc are pre-sized.
func (t *EntityPageTable) ExecuteKeysetPageInto(
	q KeysetQuery,
	dst []KeysetRow,
	sc *KeysetScratch,
) ([]KeysetRow, KeysetStats) {
	dst = dst[:0]
	var stats KeysetStats
	if t == nil || q.Limit <= 0 || len(t.Chunks) == 0 {
		return dst, stats
	}
	if sc == nil {
		var local KeysetScratch
		sc = &local
	}
	if cap(sc.heap) < q.Limit {
		sc.heap = make([]KeysetRow, 0, q.Limit)
	}
	heap := sc.heap[:0]
	order := t.DescOrder
	if q.Dir == KeysetAsc {
		order = t.AscOrder
	}
	stats.ChunksTotal = len(t.Chunks)

	// Maintain a max-heap by "worse-ness" so heap[0] is always the worst of the Top-K.
	worse := func(a, b KeysetRow) bool {
		return keysetRowLess(b, a, q.Dir, q.NullsLast)
	}
	siftUp := func(i int) {
		for i > 0 {
			p := (i - 1) >> 1
			if !worse(heap[i], heap[p]) {
				break
			}
			heap[i], heap[p] = heap[p], heap[i]
			i = p
		}
	}
	siftDown := func(i int) {
		n := len(heap)
		for {
			l := (i << 1) + 1
			if l >= n {
				break
			}
			best := l
			if r := l + 1; r < n && worse(heap[r], heap[l]) {
				best = r
			}
			if !worse(heap[best], heap[i]) {
				break
			}
			heap[i], heap[best] = heap[best], heap[i]
			i = best
		}
	}

	// If NULLS FIRST is requested, visit chunks that may contain NULLs before pruning non-null chunks.
	// Using the precomputed order already handles NULL-only chunks cleanly; chunkCanContribute disables
	// global early-stop whenever NULLS FIRST could hide a better row in a later chunk.
	for oi, ci := range order {
		c := &t.Chunks[ci]
		haveWorst := len(heap) == q.Limit
		var worst KeysetRow
		if haveWorst {
			worst = heap[0]
		}
		canUse, canStop := chunkCanContribute(c, &q, haveWorst, worst)
		if canStop {
			stats.ChunksPruned += len(order) - oi
			stats.EarlyExits++
			break
		}
		if !canUse {
			stats.ChunksPruned++
			continue
		}
		stats.ChunksScanned++
		n := len(c.EntityID)
		stats.RowsVisited += n
		for r := range n {
			tid := c.TenantID[r]
			if q.HasTenantFilter && tid != q.TenantID {
				continue
			}
			ts, isNull := c.effectiveTS(r)
			cand := KeysetRow{
				TS:       ts,
				TSNull:   isNull,
				EntityID: c.EntityID[r],
				TenantID: tid,
				ChunkIdx: uint32(ci),
				LocalRow: uint32(r),
			}
			if !keysetAfterCursor(cand, &q) {
				continue
			}
			if len(heap) < q.Limit {
				heap = append(heap, cand)
				siftUp(len(heap) - 1)
			} else if keysetRowLess(cand, heap[0], q.Dir, q.NullsLast) {
				heap[0] = cand
				siftDown(0)
			}
		}
	}
	sc.heap = heap

	// Extract sorted output into dst (popping worst-first into reversed positions).
	k := len(heap)
	if cap(dst) < k {
		dst = make([]KeysetRow, k)
	} else {
		dst = dst[:k]
	}
	for i := k - 1; i >= 0; i-- {
		dst[i] = heap[0]
		last := len(heap) - 1
		heap[0] = heap[last]
		heap = heap[:last]
		if len(heap) > 1 {
			siftDown(0)
		}
	}
	return dst, stats
}

// --- Vectorized Composite Tuple IN ((k1, k2), ...) / = ANY($1) ---------------

// CompositeKey represents a 2-column integer tuple (e.g. (tenant_id, entity_id)).
type CompositeKey struct {
	K1 int64
	K2 int64
}

// CompositeKeySet is a pointer-free (noscan), zero-unsafe open-addressed hash
// set with a compact Bloom pre-filter for vectorized composite tuple IN probing.
// Supports arbitrary int64 values including MinInt64/MaxInt64 (no sentinels).
type CompositeKeySet struct {
	count      int
	mask       uint64
	bloomMask  uint64
	tinyBloom  uint64   // 64-bit register Bloom for ultra-fast reject on small sets
	bloomWords []uint64 // 16+ bits/key split Bloom for larger sets
	tags       []uint8  // 0 = empty, 0x80 | h2 = occupied
	keys       []CompositeKey
}

func hashCompositeKey(k1, k2 int64) uint64 {
	x := uint64(k1)*0x9e3779b97f4a7c15 ^ uint64(k2)*0xbf58476d1ce4e5b9
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Reset clears the set while retaining all slice capacities for zero-alloc reuse.
func (s *CompositeKeySet) Reset() {
	s.count = 0
	s.tinyBloom = 0
	clear(s.bloomWords)
	clear(s.tags)
}

// Len returns the number of unique composite tuples stored in s.
func (s *CompositeKeySet) Len() int { return s.count }

// BuildInto populates s with the deduplicated tuples from keys, reusing s's
// backing slices so repeated warm builds allocate 0.00 allocs/run.
func (s *CompositeKeySet) BuildInto(keys []CompositeKey) {
	n := len(keys)
	if n == 0 {
		s.count = 0
		s.tinyBloom = 0
		s.mask = 0
		s.bloomMask = 0
		if len(s.bloomWords) > 0 {
			clear(s.bloomWords)
		}
		if len(s.tags) > 0 {
			clear(s.tags)
		}
		return
	}
	// Power-of-two hash table sized for <= 50% load factor.
	tableCap := 16
	for tableCap < n*2 {
		tableCap <<= 1
	}
	if cap(s.tags) < tableCap {
		s.tags = make([]uint8, tableCap)
		s.keys = make([]CompositeKey, tableCap)
	} else {
		s.tags = s.tags[:tableCap]
		s.keys = s.keys[:tableCap]
		clear(s.tags)
	}
	s.mask = uint64(tableCap - 1)

	// Bloom filter sized at >= 16 bits per key (min 64 bits / 1 word).
	bloomBits := uint64(tableCap) * 8
	numWords := int(bloomBits >> 6)
	if numWords < 1 {
		numWords = 1
	}
	if cap(s.bloomWords) < numWords {
		s.bloomWords = make([]uint64, numWords)
	} else {
		s.bloomWords = s.bloomWords[:numWords]
		clear(s.bloomWords)
	}
	s.bloomMask = uint64(numWords - 1)
	s.tinyBloom = 0
	s.count = 0

	for _, k := range keys {
		h := hashCompositeKey(k.K1, k.K2)
		tag := uint8(0x80 | (h >> 57))
		idx := h & s.mask
		for {
			t := s.tags[idx]
			if t == 0 {
				s.tags[idx] = tag
				s.keys[idx] = k
				s.count++
				// Insert into both 64-bit register Bloom and multi-word Bloom.
				s.tinyBloom |= (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
				wi := (h >> 12) & s.bloomMask
				b1 := h & 63
				b2 := (h >> 18) & 63
				s.bloomWords[wi] |= (uint64(1) << b1) | (uint64(1) << b2)
				break
			}
			if t == tag && s.keys[idx] == k {
				break // deduplicate
			}
			idx = (idx + 1) & s.mask
		}
	}
}

// Contains reports whether (k1, k2) is present in s using the compact Bloom
// pre-filter followed by 1-byte Swiss-style tag probing. Zero allocations.
func (s *CompositeKeySet) Contains(k1, k2 int64) bool {
	if s == nil || s.count == 0 {
		return false
	}
	h := hashCompositeKey(k1, k2)
	// Fast register Bloom reject (effective on tiny/small IN lists).
	if s.count <= 24 {
		tb := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
		if s.tinyBloom&tb != tb {
			return false
		}
	} else {
		wi := (h >> 12) & s.bloomMask
		bm := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 18) & 63))
		if s.bloomWords[wi]&bm != bm {
			return false
		}
	}
	tag := uint8(0x80 | (h >> 57))
	idx := h & s.mask
	for {
		t := s.tags[idx]
		if t == 0 {
			return false
		}
		if t == tag {
			k := s.keys[idx]
			if k.K1 == k1 && k.K2 == k2 {
				return true
			}
		}
		idx = (idx + 1) & s.mask
	}
}

// FilterBatchInto appends ascending row indices i where (k1s[i], k2s[i]) is in
// s directly into dst[:0]. Zero allocations warm when cap(dst) >= matches.
func (s *CompositeKeySet) FilterBatchInto(k1s, k2s []int64, dst []uint32) []uint32 {
	dst = dst[:0]
	n := min(len(k1s), len(k2s))
	if s == nil || s.count == 0 || n == 0 {
		return dst
	}
	_ = k1s[n-1]
	_ = k2s[n-1]
	if s.count <= 24 {
		tbAll := s.tinyBloom
		mask := s.mask
		tags := s.tags
		keys := s.keys
		for i := range n {
			k1 := k1s[i]
			k2 := k2s[i]
			h := hashCompositeKey(k1, k2)
			tb := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
			if tbAll&tb != tb {
				continue
			}
			tag := uint8(0x80 | (h >> 57))
			idx := h & mask
			for {
				t := tags[idx]
				if t == 0 {
					break
				}
				if t == tag && keys[idx].K1 == k1 && keys[idx].K2 == k2 {
					dst = append(dst, uint32(i))
					break
				}
				idx = (idx + 1) & mask
			}
		}
		return dst
	}
	bmMask := s.bloomMask
	bloomWords := s.bloomWords
	mask := s.mask
	tags := s.tags
	keys := s.keys
	for i := range n {
		k1 := k1s[i]
		k2 := k2s[i]
		h := hashCompositeKey(k1, k2)
		wi := (h >> 12) & bmMask
		bm := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 18) & 63))
		if bloomWords[wi]&bm != bm {
			continue
		}
		tag := uint8(0x80 | (h >> 57))
		idx := h & mask
		for {
			t := tags[idx]
			if t == 0 {
				break
			}
			if t == tag && keys[idx].K1 == k1 && keys[idx].K2 == k2 {
				dst = append(dst, uint32(i))
				break
			}
			idx = (idx + 1) & mask
		}
	}
	return dst
}

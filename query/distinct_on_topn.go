package query

import (
	"math"
	"math/bits"
)

// TopNSortSpec defines ordering and NULL placement for one sort key.
// When NullsExplicit is false, PostgreSQL defaults apply:
//   - DESC -> NULLS FIRST
//   - ASC  -> NULLS LAST
type TopNSortSpec struct {
	Desc          bool
	NullsFirst    bool
	NullsExplicit bool
}

func (s TopNSortSpec) effectiveNullsFirst() bool {
	if s.NullsExplicit {
		return s.NullsFirst
	}
	return s.Desc
}

// GroupTopNConfig configures a single canonical GroupTopN streaming operator.
// LimitPerGroup == 1 implements DISTINCT ON (group_key); LimitPerGroup == N
// implements ROW_NUMBER() OVER (PARTITION BY group_key ...) <= N.
type GroupTopNConfig struct {
	LimitPerGroup    int
	Sort             TopNSortSpec
	UseTieBreaker    bool
	Tie              TopNSortSpec
	GroupDesc        bool
	GroupNullsFirst  bool
	GroupNullsExplic bool
	// ExpectedGroups sizes the open-addressed group table upfront to avoid
	// growth allocations during execution.
	ExpectedGroups int
}

func (c GroupTopNConfig) groupNullsFirst() bool {
	if c.GroupNullsExplic {
		return c.GroupNullsFirst
	}
	return c.GroupDesc
}

func normalizeGroupTopNConfig(cfg GroupTopNConfig) GroupTopNConfig {
	if cfg.LimitPerGroup <= 0 {
		cfg.LimitPerGroup = 1
	}
	if cfg.ExpectedGroups < 0 {
		cfg.ExpectedGroups = 0
	}
	return cfg
}

// TopNEntry is a pointer-free row representation carried inside the streaming
// group table and per-group min-heaps.
type TopNEntry struct {
	SortKey    int64
	TieBreaker int64
	RowID      uint64
	PayloadID  uint64
	SortNull   bool
	TieNull    bool
}

// TopNInputRow feeds the full-sort reference helper for parity and benchmarking.
type TopNInputRow struct {
	GroupKey  uint64
	GroupNull bool
	Entry     TopNEntry
}

// TopNOutputRow is one emitted result row with its 1-based partition rank.
type TopNOutputRow struct {
	GroupKey  uint64
	GroupNull bool
	Rank      int
	Entry     TopNEntry
}

type topNGroupSlot struct {
	groupKey uint64
	gen      uint32
	flags    uint32 // bit 0: occupied
	groupIdx int32
}

type topNGroupMeta struct {
	groupKey uint64
	count    int32
	winner   TopNEntry // used inline when limit == 1 (DISTINCT ON fast path)
}

// GroupTopN is a pointer-free, zero-unsafe, single-pass streaming operator for:
//   - DISTINCT ON (group_key) ORDER BY group_key, sort_key [tie_breaker]
//   - ROW_NUMBER() OVER (PARTITION BY group_key ORDER BY sort_key [tie_breaker]) <= N
//
// All winning entries reside in a single flat slice (inline in group metadata
// for N==1, or contiguous fixed-size worst-at-root binary heaps for N>1).
// Reset is O(1) via generation stamping, and warm Observe/EmitInto execute
// with 0 B/op and 0 allocs/op.
type GroupTopN struct {
	cfg      GroupTopNConfig
	gen      uint32
	sortNF   bool
	tieNF    bool
	groupNF  bool
	slots    []topNGroupSlot
	slotMask uint64
	groups   []topNGroupMeta
	heaps    []TopNEntry // flat [groupIdx*limit : (groupIdx+1)*limit] when limit > 1
	order    []int32     // reusable group-index sort buffer (excludes NULL group)
	nullUsed bool
	nullCnt  int
	nullWin  TopNEntry
	nullHeap []TopNEntry
}

// NewGroupTopN constructs a reusable streaming DISTINCT ON / per-group Top-N operator.
func NewGroupTopN(cfg GroupTopNConfig) *GroupTopN {
	cfg = normalizeGroupTopNConfig(cfg)
	g := &GroupTopN{
		cfg:     cfg,
		gen:     1,
		sortNF:  cfg.Sort.effectiveNullsFirst(),
		tieNF:   cfg.Tie.effectiveNullsFirst(),
		groupNF: cfg.groupNullsFirst(),
	}
	if cfg.ExpectedGroups > 0 {
		g.reserveGroups(cfg.ExpectedGroups)
	}
	if cfg.LimitPerGroup > 1 {
		g.nullHeap = make([]TopNEntry, 0, cfg.LimitPerGroup)
	}
	return g
}

func (g *GroupTopN) reserveGroups(expected int) {
	if expected < 16 {
		expected = 16
	}
	capSlots := 1 << bits.Len(uint(expected*2-1))
	if capSlots < 32 {
		capSlots = 32
	}
	g.slots = make([]topNGroupSlot, capSlots)
	g.slotMask = uint64(capSlots - 1)
	g.groups = make([]topNGroupMeta, 0, expected)
	g.order = make([]int32, 0, expected)
	if g.cfg.LimitPerGroup > 1 {
		g.heaps = make([]TopNEntry, 0, expected*g.cfg.LimitPerGroup)
	}
}

// Reset discards all accumulated groups in O(1) while retaining allocated
// backing storage for zero-allocation warm reuse.
func (g *GroupTopN) Reset() {
	if g.gen == math.MaxUint32 {
		clear(g.slots)
		g.gen = 1
	} else {
		g.gen++
	}
	g.groups = g.groups[:0]
	if g.cfg.LimitPerGroup > 1 {
		g.heaps = g.heaps[:0]
		g.nullHeap = g.nullHeap[:0]
	}
	g.order = g.order[:0]
	g.nullUsed = false
	g.nullCnt = 0
}

// GroupCount returns the number of distinct partition keys observed so far
// (including the NULL partition if present).
func (g *GroupTopN) GroupCount() int {
	n := len(g.groups)
	if g.nullUsed {
		n++
	}
	return n
}

func hashTopNGroupKey(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func (g *GroupTopN) growTable() {
	newCap := len(g.slots) * 2
	if newCap < 32 {
		newCap = 32
	}
	newSlots := make([]topNGroupSlot, newCap)
	mask := uint64(newCap - 1)
	gen := g.gen
	for gi := range g.groups {
		gk := g.groups[gi].groupKey
		idx := hashTopNGroupKey(gk) & mask
		for newSlots[idx].gen == gen {
			idx = (idx + 1) & mask
		}
		newSlots[idx] = topNGroupSlot{
			groupKey: gk,
			gen:      gen,
			flags:    1,
			groupIdx: int32(gi),
		}
	}
	g.slots = newSlots
	g.slotMask = mask
}

// entryBetter reports whether a precedes b under the configured ORDER BY
// (sort key, optional tie-breaker, and deterministic input RowID fallback).
func (g *GroupTopN) entryBetter(a, b TopNEntry) bool {
	if !a.SortNull && !b.SortNull {
		if a.SortKey != b.SortKey {
			if g.cfg.Sort.Desc {
				return a.SortKey > b.SortKey
			}
			return a.SortKey < b.SortKey
		}
	} else if c := compareNullableInt64(a.SortKey, a.SortNull, b.SortKey, b.SortNull, g.cfg.Sort.Desc, g.sortNF); c != 0 {
		return c < 0
	}
	if g.cfg.UseTieBreaker {
		if !a.TieNull && !b.TieNull {
			if a.TieBreaker != b.TieBreaker {
				if g.cfg.Tie.Desc {
					return a.TieBreaker > b.TieBreaker
				}
				return a.TieBreaker < b.TieBreaker
			}
		} else if c := compareNullableInt64(a.TieBreaker, a.TieNull, b.TieBreaker, b.TieNull, g.cfg.Tie.Desc, g.tieNF); c != 0 {
			return c < 0
		}
	}
	return a.RowID < b.RowID
}

func compareNullableInt64(av int64, aNull bool, bv int64, bNull bool, desc, nullsFirst bool) int {
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull {
			if nullsFirst {
				return -1
			}
			return 1
		}
		if nullsFirst {
			return 1
		}
		return -1
	}
	if av == bv {
		return 0
	}
	if desc {
		if av > bv {
			return -1
		}
		return 1
	}
	if av < bv {
		return -1
	}
	return 1
}

// Observe processes one non-NULL group row in a single streaming pass.
func (g *GroupTopN) Observe(groupKey uint64, entry TopNEntry) {
	if len(g.slots) == 0 {
		g.growTable()
	}
	slots := g.slots
	mask := g.slotMask
	gen := g.gen
	limit := g.cfg.LimitPerGroup
	idx := hashTopNGroupKey(groupKey) & mask
	for {
		s := &slots[idx]
		if s.gen != gen {
			if (len(g.groups)+1)*2 > len(slots) {
				g.growTable()
				slots = g.slots
				mask = g.slotMask
				idx = hashTopNGroupKey(groupKey) & mask
				for slots[idx].gen == gen {
					idx = (idx + 1) & mask
				}
				s = &slots[idx]
			}
			gi := int32(len(g.groups))
			s.groupKey = groupKey
			s.gen = gen
			s.flags = 1
			s.groupIdx = gi
			if limit == 1 {
				g.groups = append(g.groups, topNGroupMeta{
					groupKey: groupKey,
					count:    1,
					winner:   entry,
				})
				return
			}
			g.groups = append(g.groups, topNGroupMeta{
				groupKey: groupKey,
				count:    1,
			})
			base := len(g.heaps)
			need := base + limit
			if cap(g.heaps) < need {
				grown := make([]TopNEntry, need, max(need, cap(g.heaps)*2))
				copy(grown, g.heaps)
				g.heaps = grown
			} else {
				g.heaps = g.heaps[:need]
			}
			g.heaps[base] = entry
			return
		}
		if s.groupKey == groupKey {
			gi := s.groupIdx
			meta := &g.groups[gi]
			if limit == 1 {
				if g.entryBetter(entry, meta.winner) {
					meta.winner = entry
				}
				return
			}
			base := int(gi) * limit
			h := g.heaps[base : base+limit]
			cnt := int(meta.count)
			if cnt < limit {
				h[cnt] = entry
				g.siftUpWorst(h, cnt)
				meta.count = int32(cnt + 1)
				return
			}
			// Root h[0] is the worst retained element. Replace only if entry beats it.
			if g.entryBetter(entry, h[0]) {
				h[0] = entry
				g.siftDownWorst(h, 0, limit)
			}
			return
		}
		idx = (idx + 1) & mask
	}
}

// ObserveNullGroup processes one row whose partition/group key is NULL.
func (g *GroupTopN) ObserveNullGroup(entry TopNEntry) {
	if !g.nullUsed {
		g.nullUsed = true
		g.nullCnt = 1
		if g.cfg.LimitPerGroup == 1 {
			g.nullWin = entry
			return
		}
		if cap(g.nullHeap) < g.cfg.LimitPerGroup {
			g.nullHeap = make([]TopNEntry, g.cfg.LimitPerGroup)
		} else {
			g.nullHeap = g.nullHeap[:g.cfg.LimitPerGroup]
		}
		g.nullHeap[0] = entry
		return
	}
	if g.cfg.LimitPerGroup == 1 {
		if g.entryBetter(entry, g.nullWin) {
			g.nullWin = entry
		}
		return
	}
	limit := g.cfg.LimitPerGroup
	if g.nullCnt < limit {
		g.nullHeap[g.nullCnt] = entry
		g.siftUpWorst(g.nullHeap, g.nullCnt)
		g.nullCnt++
		return
	}
	if g.entryBetter(entry, g.nullHeap[0]) {
		g.nullHeap[0] = entry
		g.siftDownWorst(g.nullHeap, 0, limit)
	}
}

// Worst-at-root heap helpers: parent is worse than or equal to children
// (i.e. entryBetter(child, parent) => child should sink below worst root).
func (g *GroupTopN) siftUpWorst(h []TopNEntry, i int) {
	for i > 0 {
		p := (i - 1) >> 1
		if !g.entryBetter(h[p], h[i]) {
			return
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
}

func (g *GroupTopN) siftDownWorst(h []TopNEntry, i, n int) {
	for {
		l := (i << 1) + 1
		if l >= n {
			return
		}
		worst := l
		r := l + 1
		if r < n && g.entryBetter(h[l], h[r]) {
			worst = r
		}
		if !g.entryBetter(h[i], h[worst]) {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

// sortHeapAsc orders h[:n] from best to worst in place using heapsort on the
// existing worst-at-root heap (zero allocations, O(n log n)).
func (g *GroupTopN) sortHeapAsc(h []TopNEntry, n int) {
	for end := n - 1; end > 0; end-- {
		h[0], h[end] = h[end], h[0]
		g.siftDownWorst(h, 0, end)
	}
}

func (g *GroupTopN) groupKeyLess(a, b uint64) bool {
	if g.cfg.GroupDesc {
		return a > b
	}
	return a < b
}

// sortGroupOrder orders g.order in place using iterative heapsort (zero allocs).
func (g *GroupTopN) sortGroupOrder() {
	n := len(g.order)
	if n <= 1 {
		return
	}
	order := g.order
	groups := g.groups
	siftDown := func(i, size int) {
		for {
			l := (i << 1) + 1
			if l >= size {
				return
			}
			best := l
			r := l + 1
			if r < size && g.groupKeyLess(groups[order[l]].groupKey, groups[order[r]].groupKey) {
				best = r
			}
			if !g.groupKeyLess(groups[order[i]].groupKey, groups[order[best]].groupKey) {
				return
			}
			order[i], order[best] = order[best], order[i]
			i = best
		}
	}
	for i := n/2 - 1; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		order[0], order[end] = order[end], order[0]
		siftDown(0, end)
	}
}

// EmitInto appends all surviving rows ordered by (group_key, rank 1..N) onto
// dst and returns the extended slice. Calling EmitInto is destructive to
// internal heap order; call Reset before reusing for another pass.
// Executes with 0 allocs/op when dst has sufficient capacity.
func (g *GroupTopN) EmitInto(dst []TopNOutputRow) []TopNOutputRow {
	limit := g.cfg.LimitPerGroup
	emitNull := func(out []TopNOutputRow) []TopNOutputRow {
		if !g.nullUsed {
			return out
		}
		if limit == 1 {
			return append(out, TopNOutputRow{GroupNull: true, Rank: 1, Entry: g.nullWin})
		}
		g.sortHeapAsc(g.nullHeap, g.nullCnt)
		for r := range g.nullCnt {
			out = append(out, TopNOutputRow{GroupNull: true, Rank: r + 1, Entry: g.nullHeap[r]})
		}
		return out
	}

	if g.groupNF {
		dst = emitNull(dst)
	}

	ng := len(g.groups)
	if cap(g.order) < ng {
		g.order = make([]int32, ng)
	} else {
		g.order = g.order[:ng]
	}
	for i := range ng {
		g.order[i] = int32(i)
	}
	g.sortGroupOrder()

	for _, gi := range g.order {
		meta := &g.groups[gi]
		gk := meta.groupKey
		if limit == 1 {
			dst = append(dst, TopNOutputRow{GroupKey: gk, Rank: 1, Entry: meta.winner})
			continue
		}
		cnt := int(meta.count)
		base := int(gi) * limit
		h := g.heaps[base : base+cnt]
		g.sortHeapAsc(h, cnt)
		for r := range cnt {
			dst = append(dst, TopNOutputRow{GroupKey: gk, Rank: r + 1, Entry: h[r]})
		}
	}

	if !g.groupNF {
		dst = emitNull(dst)
	}
	return dst
}

// ReferenceDistinctOnTopN executes a full sort + filter reference over rows
// for parity testing and A/B benchmarking against streaming GroupTopN.
func ReferenceDistinctOnTopN(rows []TopNInputRow, cfg GroupTopNConfig, dst []TopNOutputRow) []TopNOutputRow {
	cfg = normalizeGroupTopNConfig(cfg)
	sortNF := cfg.Sort.effectiveNullsFirst()
	tieNF := cfg.Tie.effectiveNullsFirst()
	groupNF := cfg.groupNullsFirst()

	buf := make([]TopNInputRow, len(rows))
	copy(buf, rows)

	rowLess := func(a, b TopNInputRow) bool {
		if a.GroupNull != b.GroupNull {
			if a.GroupNull {
				return groupNF
			}
			return !groupNF
		}
		if !a.GroupNull && a.GroupKey != b.GroupKey {
			if cfg.GroupDesc {
				return a.GroupKey > b.GroupKey
			}
			return a.GroupKey < b.GroupKey
		}
		if c := compareNullableInt64(a.Entry.SortKey, a.Entry.SortNull, b.Entry.SortKey, b.Entry.SortNull, cfg.Sort.Desc, sortNF); c != 0 {
			return c < 0
		}
		if cfg.UseTieBreaker {
			if c := compareNullableInt64(a.Entry.TieBreaker, a.Entry.TieNull, b.Entry.TieBreaker, b.Entry.TieNull, cfg.Tie.Desc, tieNF); c != 0 {
				return c < 0
			}
		}
		return a.Entry.RowID < b.Entry.RowID
	}

	// Iterative heapsort so the reference is self-contained and deterministic.
	n := len(buf)
	siftDown := func(i, size int) {
		for {
			l := (i << 1) + 1
			if l >= size {
				return
			}
			best := l
			r := l + 1
			if r < size && rowLess(buf[l], buf[r]) {
				best = r
			}
			if !rowLess(buf[i], buf[best]) {
				return
			}
			buf[i], buf[best] = buf[best], buf[i]
			i = best
		}
	}
	for i := n/2 - 1; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		buf[0], buf[end] = buf[end], buf[0]
		siftDown(0, end)
	}

	rank := 0
	for i := range buf {
		sameGroup := i > 0 && buf[i].GroupNull == buf[i-1].GroupNull && (buf[i].GroupNull || buf[i].GroupKey == buf[i-1].GroupKey)
		if !sameGroup {
			rank = 1
		} else {
			rank++
		}
		if rank <= cfg.LimitPerGroup {
			dst = append(dst, TopNOutputRow{
				GroupKey:  buf[i].GroupKey,
				GroupNull: buf[i].GroupNull,
				Rank:      rank,
				Entry:     buf[i].Entry,
			})
		}
	}
	return dst
}

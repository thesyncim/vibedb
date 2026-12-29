package query

import "math"

// TopNSortSpec defines ordering and NULL placement for one sort key.
// Default PostgreSQL rules apply when NullsExplicit is false (DESC->NULLS FIRST).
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
type GroupTopNConfig struct {
	LimitPerGroup    int
	Sort             TopNSortSpec
	UseTieBreaker    bool
	Tie              TopNSortSpec
	GroupDesc        bool
	GroupNullsFirst  bool
	GroupNullsExplic bool
	ExpectedGroups   int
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

// TopNEntry is a pointer-free row representation carried inside GroupTopN.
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
	flags    uint32
	groupIdx int32
}

type topNGroupMeta struct {
	groupKey uint64
	count    int32
	winner   TopNEntry
}

// GroupTopN is a pointer-free, zero-unsafe, single-pass streaming operator for
// DISTINCT ON (group_key) and per-group Top-N (ROW_NUMBER <= N).
type GroupTopN struct {
	cfg      GroupTopNConfig
	gen      uint32
	sortNF   bool
	tieNF    bool
	groupNF  bool
	slots    []topNGroupSlot
	slotMask uint64
	groups   []topNGroupMeta
	heaps    []TopNEntry
	order    []int32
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
		expected := max(cfg.ExpectedGroups, 16)
		capSlots := max(tkNextPow2(expected*2), 32)
		g.slots = make([]topNGroupSlot, capSlots)
		g.slotMask = uint64(capSlots - 1)
		g.groups = make([]topNGroupMeta, 0, expected)
		g.order = make([]int32, 0, expected)
		if cfg.LimitPerGroup > 1 {
			g.heaps = make([]TopNEntry, 0, expected*cfg.LimitPerGroup)
		}
	}
	if cfg.LimitPerGroup > 1 {
		g.nullHeap = make([]TopNEntry, 0, cfg.LimitPerGroup)
	}
	return g
}

// Reset discards all accumulated groups in O(1) while retaining backing storage.
func (g *GroupTopN) Reset() {
	if g.gen == math.MaxUint32 {
		clear(g.slots)
		g.gen = 1
	} else {
		g.gen++
	}
	g.groups, g.order = g.groups[:0], g.order[:0]
	if g.cfg.LimitPerGroup > 1 {
		g.heaps, g.nullHeap = g.heaps[:0], g.nullHeap[:0]
	}
	g.nullUsed, g.nullCnt = false, 0
}

// GroupCount returns the number of distinct partition keys observed so far.
func (g *GroupTopN) GroupCount() int {
	if g.nullUsed {
		return len(g.groups) + 1
	}
	return len(g.groups)
}

func (g *GroupTopN) growTable() {
	newCap := max(len(g.slots)*2, 32)
	newSlots := make([]topNGroupSlot, newCap)
	mask := uint64(newCap - 1)
	gen := g.gen
	for gi := range g.groups {
		gk := g.groups[gi].groupKey
		idx := tkHash64(gk) & mask
		for newSlots[idx].gen == gen {
			idx = (idx + 1) & mask
		}
		newSlots[idx] = topNGroupSlot{groupKey: gk, gen: gen, flags: 1, groupIdx: int32(gi)}
	}
	g.slots, g.slotMask = newSlots, mask
}

func (g *GroupTopN) entryBetter(a, b TopNEntry) bool {
	if !a.SortNull && !b.SortNull {
		if a.SortKey != b.SortKey {
			if g.cfg.Sort.Desc {
				return a.SortKey > b.SortKey
			}
			return a.SortKey < b.SortKey
		}
	} else if c := tkCmpNullableInt64(a.SortKey, a.SortNull, b.SortKey, b.SortNull, g.cfg.Sort.Desc, g.sortNF); c != 0 {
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
		} else if c := tkCmpNullableInt64(a.TieBreaker, a.TieNull, b.TieBreaker, b.TieNull, g.cfg.Tie.Desc, g.tieNF); c != 0 {
			return c < 0
		}
	}
	return a.RowID < b.RowID
}

func (g *GroupTopN) pushHeap(h []TopNEntry, cnt int, entry TopNEntry) int {
	if cnt < g.cfg.LimitPerGroup {
		h[cnt] = entry
		g.siftUpWorst(h, cnt)
		return cnt + 1
	}
	if g.entryBetter(entry, h[0]) {
		h[0] = entry
		g.siftDownWorst(h, 0, g.cfg.LimitPerGroup)
	}
	return cnt
}

// Observe processes one non-NULL group row in a single streaming pass.
func (g *GroupTopN) Observe(groupKey uint64, entry TopNEntry) {
	if len(g.slots) == 0 {
		g.growTable()
	}
	slots, mask, gen, limit := g.slots, g.slotMask, g.gen, g.cfg.LimitPerGroup
	idx := tkHash64(groupKey) & mask
	for {
		s := &slots[idx]
		if s.gen != gen {
			if (len(g.groups)+1)*2 > len(slots) {
				g.growTable()
				slots, mask = g.slots, g.slotMask
				idx = tkHash64(groupKey) & mask
				for slots[idx].gen == gen {
					idx = (idx + 1) & mask
				}
				s = &slots[idx]
			}
			gi := int32(len(g.groups))
			*s = topNGroupSlot{groupKey: groupKey, gen: gen, flags: 1, groupIdx: gi}
			if limit == 1 {
				g.groups = append(g.groups, topNGroupMeta{groupKey: groupKey, count: 1, winner: entry})
				return
			}
			g.groups = append(g.groups, topNGroupMeta{groupKey: groupKey, count: 1})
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
			meta := &g.groups[s.groupIdx]
			if limit == 1 {
				if g.entryBetter(entry, meta.winner) {
					meta.winner = entry
				}
				return
			}
			base := int(s.groupIdx) * limit
			meta.count = int32(g.pushHeap(g.heaps[base:base+limit], int(meta.count), entry))
			return
		}
		idx = (idx + 1) & mask
	}
}

// ObserveNullGroup processes one row whose partition/group key is NULL.
func (g *GroupTopN) ObserveNullGroup(entry TopNEntry) {
	if !g.nullUsed {
		g.nullUsed, g.nullCnt = true, 1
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
	g.nullCnt = g.pushHeap(g.nullHeap, g.nullCnt, entry)
}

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
		if r := l + 1; r < n && g.entryBetter(h[l], h[r]) {
			worst = r
		}
		if !g.entryBetter(h[i], h[worst]) {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func (g *GroupTopN) sortHeapAsc(h []TopNEntry, n int) {
	for end := n - 1; end > 0; end-- {
		h[0], h[end] = h[end], h[0]
		g.siftDownWorst(h, 0, end)
	}
}

// EmitInto appends surviving rows ordered by (group_key, rank 1..N) onto dst.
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
	if ng > 1 {
		groups, desc := g.groups, g.cfg.GroupDesc
		less := func(a, b int32) bool {
			if desc {
				return groups[a].groupKey > groups[b].groupKey
			}
			return groups[a].groupKey < groups[b].groupKey
		}
		tkHeapSort(g.order, less)
	}
	for _, gi := range g.order {
		meta := &g.groups[gi]
		if limit == 1 {
			dst = append(dst, TopNOutputRow{GroupKey: meta.groupKey, Rank: 1, Entry: meta.winner})
			continue
		}
		cnt, base := int(meta.count), int(gi)*limit
		h := g.heaps[base : base+cnt]
		g.sortHeapAsc(h, cnt)
		for r := range cnt {
			dst = append(dst, TopNOutputRow{GroupKey: meta.groupKey, Rank: r + 1, Entry: h[r]})
		}
	}
	if !g.groupNF {
		dst = emitNull(dst)
	}
	return dst
}

// ReferenceDistinctOnTopN executes a full sort + filter reference over rows.
func ReferenceDistinctOnTopN(rows []TopNInputRow, cfg GroupTopNConfig, dst []TopNOutputRow) []TopNOutputRow {
	cfg = normalizeGroupTopNConfig(cfg)
	sortNF, tieNF, groupNF := cfg.Sort.effectiveNullsFirst(), cfg.Tie.effectiveNullsFirst(), cfg.groupNullsFirst()
	buf := make([]TopNInputRow, len(rows))
	copy(buf, rows)
	rowLess := func(a, b TopNInputRow) bool {
		if a.GroupNull != b.GroupNull {
			return a.GroupNull == groupNF
		}
		if !a.GroupNull && a.GroupKey != b.GroupKey {
			if cfg.GroupDesc {
				return a.GroupKey > b.GroupKey
			}
			return a.GroupKey < b.GroupKey
		}
		if c := tkCmpNullableInt64(a.Entry.SortKey, a.Entry.SortNull, b.Entry.SortKey, b.Entry.SortNull, cfg.Sort.Desc, sortNF); c != 0 {
			return c < 0
		}
		if cfg.UseTieBreaker {
			if c := tkCmpNullableInt64(a.Entry.TieBreaker, a.Entry.TieNull, b.Entry.TieBreaker, b.Entry.TieNull, cfg.Tie.Desc, tieNF); c != 0 {
				return c < 0
			}
		}
		return a.Entry.RowID < b.Entry.RowID
	}
	tkHeapSort(buf, rowLess)
	rank := 0
	for i := range buf {
		if i == 0 || buf[i].GroupNull != buf[i-1].GroupNull || (!buf[i].GroupNull && buf[i].GroupKey != buf[i-1].GroupKey) {
			rank = 1
		} else {
			rank++
		}
		if rank <= cfg.LimitPerGroup {
			dst = append(dst, TopNOutputRow{GroupKey: buf[i].GroupKey, GroupNull: buf[i].GroupNull, Rank: rank, Entry: buf[i].Entry})
		}
	}
	return dst
}

package gateway

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	queryplanner "github.com/thesyncim/vibedb/planner"
)

// UpdateTableStatistics merges updated TableStatistics entries into the
// CatalogHolder's lock-free live statistics overlay, increments the monotonic
// statistics epoch, and invalidates the current snapshot's prepared plan cache.
// When partialColumns[table] is true, existing column/group statistics for
// unmentioned columns of that table are preserved.
func (h *CatalogHolder) UpdateTableStatistics(
	updates []TableStatistics,
	partialColumns map[string]bool,
) error {
	if len(partialColumns) == 0 {
		return h.updateTableStatisticsPartial(updates, "", nil)
	}
	set := bytemap.NewSet(len(partialColumns))
	for table, partial := range partialColumns {
		if partial {
			set.AddString(table)
		}
	}
	return h.updateTableStatisticsPartial(updates, "", set)
}

func (h *CatalogHolder) updateTableStatisticsPartial(
	updates []TableStatistics,
	partialTable string,
	partialColumns *bytemap.Set,
) error {
	if h == nil {
		return ErrNoCatalog
	}
	h.liveStatsMu.Lock()
	defer h.liveStatsMu.Unlock()

	cur := h.Current()
	if cur == nil {
		return ErrNoCatalog
	}

	existing := h.liveStats.Load()
	if existing == nil {
		existing = cur.statistics
	}
	// Descriptors returns an owned slice with one entry per table. Update it
	// in place, keeping the index current for repeated updates in this batch.
	byTable := existing.Descriptors()
	if len(byTable) < len(updates) {
		byTable = slices.Grow(byTable, len(updates)-len(byTable))
	}
	byTableIdx := bytemap.NewTable[uint32](max(len(byTable), len(updates)))
	for i := range byTable {
		byTableIdx.PutString(byTable[i].Table, uint32(i))
	}
	for _, upd := range updates {
		if _, _, _, placed := cur.plannerTableFor(upd.Table); !placed {
			continue
		}
		if idx, exists := byTableIdx.GetString(upd.Table); exists {
			if (partialTable != "" && upd.Table == partialTable) || (partialColumns != nil && partialColumns.HasString(upd.Table)) {
				upd = mergePartialTableStatistics(byTable[idx], upd)
			}
			byTable[idx] = upd
		} else {
			byTableIdx.PutString(upd.Table, uint32(len(byTable)))
			byTable = append(byTable, upd)
		}
	}

	// Prune tables that are no longer placed in the current catalog and filter
	// partitions to those active in cur.
	merged := byTable[:0]
	var activeParts bytemap.Set
	for _, desc := range byTable {
		_, _, manifest, placed := cur.plannerTableFor(desc.Table)
		if !placed || manifest == nil {
			continue
		}
		if len(desc.Partitions) > 0 {
			activeParts.Reset()
			activeParts.Reserve(manifest.ShardCount())
			for i := range manifest.ShardCount() {
				md, _ := manifest.ShardMetadataAt(i)
				activeParts.AddString(string(md.ID))
			}
			kept := make([]PartitionStatistics, 0, len(desc.Partitions))
			for _, p := range desc.Partitions {
				if activeParts.HasString(p.Partition) {
					kept = append(kept, p)
				}
			}
			desc.Partitions = kept
		}
		merged = append(merged, desc)
	}
	slices.SortFunc(merged, func(a, b TableStatistics) int {
		return strings.Compare(a.Table, b.Table)
	})

	catalog, err := queryplanner.NewStatisticsCatalog(cur.Generation(), merged)
	if err != nil {
		return err
	}
	h.liveStats.Store(catalog)
	h.statsEpoch.Add(1)
	cur.planCache.Store(nil)
	return nil
}

// LiveStatisticsDescriptors returns an independently owned snapshot of the
// CatalogHolder's live statistics descriptors for persistence or inspection.
func (h *CatalogHolder) LiveStatisticsDescriptors() []TableStatistics {
	if h == nil {
		return nil
	}
	live := h.liveStats.Load()
	if live == nil {
		return nil
	}
	return live.Descriptors()
}

func mergePartialTableStatistics(prev, upd TableStatistics) TableStatistics {
	out := upd

	colIdx := bytemap.NewTable[uint32](len(prev.Columns) + len(upd.Columns))
	out.Columns = make([]ColumnStatistics, 0, len(prev.Columns)+len(upd.Columns))
	for _, c := range prev.Columns {
		colIdx.PutString(c.Path, uint32(len(out.Columns)))
		out.Columns = append(out.Columns, c)
	}
	for _, c := range upd.Columns {
		if idx, ok := colIdx.GetString(c.Path); ok {
			out.Columns[idx] = c
			continue
		}
		colIdx.PutString(c.Path, uint32(len(out.Columns)))
		out.Columns = append(out.Columns, c)
	}
	slices.SortFunc(out.Columns, func(a, b ColumnStatistics) int {
		return strings.Compare(a.Path, b.Path)
	})

	var keyBuf []byte
	var sortedPaths []string
	appendGroupKey := func(paths []string) []byte {
		sortedPaths = append(sortedPaths[:0], paths...)
		slices.Sort(sortedPaths)
		keyBuf = keyBuf[:0]
		for i, p := range sortedPaths {
			if i > 0 {
				keyBuf = append(keyBuf, 0)
			}
			keyBuf = append(keyBuf, p...)
		}
		return keyBuf
	}
	// Group identity ignores path order. Keep the first position and replace
	// its value on each subsequent occurrence, independently per partition.
	var groupIdx bytemap.Table[uint32]
	mergeGroups := func(previous, updates []GroupStatistics) []GroupStatistics {
		groupIdx.Reset()
		groupIdx.Reserve(len(previous) + len(updates))
		merged := make([]GroupStatistics, 0, len(previous)+len(updates))
		for _, groups := range [2][]GroupStatistics{previous, updates} {
			for _, g := range groups {
				idx, inserted := groupIdx.GetOrPut(appendGroupKey(g.Paths), uint32(len(merged)))
				if inserted {
					merged = append(merged, g)
				} else {
					merged[idx] = g
				}
			}
		}
		return merged
	}
	out.Groups = mergeGroups(prev.Groups, upd.Groups)

	prevPartIdx := bytemap.NewTable[uint32](len(prev.Partitions))
	for i := range prev.Partitions {
		prevPartIdx.PutString(prev.Partitions[i].Partition, uint32(i))
	}
	for i := range out.Partitions {
		p := &out.Partitions[i]
		pIdx, ok := prevPartIdx.GetString(p.Partition)
		if !ok || len(prev.Partitions[pIdx].Groups) == 0 {
			continue
		}
		p.Groups = mergeGroups(prev.Partitions[pIdx].Groups, p.Groups)
	}
	return out
}

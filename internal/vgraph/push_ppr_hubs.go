package vgraph

import "slices"

// HubVectorEntry is one precomputed PPR contribution (Node, WeightQ30) in a
// sealed hub-top-K table. WeightQ30 is expressed in Q34.30 fixed-point mass
// [0, PPRScale], with the sum across one hub's entries <= PPRScale.
type HubVectorEntry struct {
	Node      uint32
	WeightQ30 uint64
}

type hubTableIndex struct {
	node  uint32
	start uint32
	count uint32
}

// HubVectorTable is an immutable, zero-allocation sorted lookup table mapping
// high-degree hub NodeIDs to their precomputed sparse top-K PPR vectors.
// Lookups run in O(log H) time with 0 B/op and 0 map probes.
type HubVectorTable struct {
	index   []hubTableIndex
	entries []HubVectorEntry
}

// HubVectorInput pairs a hub NodeID with its precomputed sparse top-K vector
// for building a sealed HubVectorTable.
type HubVectorInput struct {
	Node    uint32
	Entries []HubVectorEntry
}

// NewHubVectorTable builds an immutable, sorted HubVectorTable from hubs.
// Duplicate hub NodeIDs are deduplicated by keeping the last entry.
// Each entry's WeightQ30 is clamped to [0, PPRScale] so fixed-point
// multiplication (r[u] * WeightQ30) can never overflow uint64.
func NewHubVectorTable(hubs []HubVectorInput) *HubVectorTable {
	if len(hubs) == 0 {
		return &HubVectorTable{}
	}
	sorted := make([]HubVectorInput, len(hubs))
	copy(sorted, hubs)
	slices.SortStableFunc(sorted, func(a, b HubVectorInput) int {
		if a.Node < b.Node {
			return -1
		}
		if a.Node > b.Node {
			return 1
		}
		return 0
	})
	uniq := sorted[:0]
	for i := range sorted {
		if i+1 < len(sorted) && sorted[i+1].Node == sorted[i].Node {
			continue
		}
		uniq = append(uniq, sorted[i])
	}
	totalEntries := 0
	for i := range uniq {
		totalEntries += len(uniq[i].Entries)
	}
	idx := make([]hubTableIndex, len(uniq))
	entries := make([]HubVectorEntry, 0, totalEntries)
	for i := range uniq {
		start := uint32(len(entries))
		for _, e := range uniq[i].Entries {
			if e.WeightQ30 > PPRScale {
				e.WeightQ30 = PPRScale
			}
			entries = append(entries, e)
		}
		idx[i] = hubTableIndex{
			node:  uniq[i].Node,
			start: start,
			count: uint32(len(uniq[i].Entries)),
		}
	}
	return &HubVectorTable{
		index:   idx,
		entries: entries[:len(entries):len(entries)],
	}
}

// Lookup returns the precomputed sparse PPR vector for hub node in O(log H)
// time with zero heap allocations.
func (t *HubVectorTable) Lookup(node uint32) ([]HubVectorEntry, bool) {
	if t == nil || len(t.index) == 0 {
		return nil, false
	}
	idx := t.index
	lo, hi := 0, len(idx)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx[mid].node < node {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(idx) || idx[lo].node != node {
		return nil, false
	}
	s := idx[lo].start
	e := s + idx[lo].count
	return t.entries[s:e:e], true
}

// HubLookupFunc optionally supplies a precomputed sparse top-K PPR vector for
// high-degree hub nodes. When (entries, true) is returned, PushPPRInto
// substitutes residual r[u] directly into p[entry.Node] in O(K) time without
// scanning u's adjacency list, accounting any truncated tail in HubMass/Lost.
type HubLookupFunc func(node uint32) ([]HubVectorEntry, bool)

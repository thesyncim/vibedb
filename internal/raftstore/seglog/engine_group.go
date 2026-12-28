package seglog

import (
	"encoding/binary"
	"errors"
	"slices"
	"sync/atomic"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/internal/cpuwait"
)

type engineGroup struct {
	GroupState
	entryLimit          int
	sealed              []sealedRunRef
	lastIndex, lastTerm uint64
	buildSegmentID      uint64
	buildSlot           int
	owner               *Engine
	id                  uint64
	latestWaveID        WaveID
	latestWaveDigest    [32]byte
	latestWaveSequence  uint64
	meta                engineGroupMetaWords
}

// engineGroupMetaWords is an inline, pointer-free, atomic-word seqlock snapshot
// served to wait-free Summary, Metadata, and compacted-base Lookup readers.
// Because every field is an atomic.Uint64, PersistWave performs zero heap
// allocations and Go's -race detector observes zero data races.
type engineGroupMetaWords struct {
	seq             atomic.Uint64 // 0 = unpublished, odd = updating, even >= 2 = stable
	hardTerm        atomic.Uint64
	hardVote        atomic.Uint64
	hardCommit      atomic.Uint64
	truncateIndex   atomic.Uint64
	truncateTerm    atomic.Uint64
	cpID0           atomic.Uint64
	cpID1           atomic.Uint64
	cpIndex         atomic.Uint64
	cpTerm          atomic.Uint64
	firstIndex      atomic.Uint64
	lastIndex       atomic.Uint64
	nodeIncarnation atomic.Uint64
	readyID         atomic.Uint64
	readyDigest0    atomic.Uint64
	readyDigest1    atomic.Uint64
}

func (m *engineGroupMetaWords) loadSummary() (GroupSummary, bool) {
	var backoff cpuwait.Backoff
	for {
		s1 := m.seq.Load()
		if s1 == 0 {
			return GroupSummary{}, false
		}
		if s1&1 != 0 {
			backoff.Spin()
			continue
		}
		var digest [16]byte
		binary.LittleEndian.PutUint64(digest[0:8], m.readyDigest0.Load())
		binary.LittleEndian.PutUint64(digest[8:16], m.readyDigest1.Load())
		out := GroupSummary{
			LastIndex:       m.lastIndex.Load(),
			NodeIncarnation: m.nodeIncarnation.Load(),
			ReadyID:         m.readyID.Load(),
			ReadyDigest:     digest,
		}
		if m.seq.Load() == s1 {
			return out, true
		}
	}
}

func (m *engineGroupMetaWords) loadMetadata() (GroupMetadata, bool) {
	var backoff cpuwait.Backoff
	for {
		s1 := m.seq.Load()
		if s1 == 0 {
			return GroupMetadata{}, false
		}
		if s1&1 != 0 {
			backoff.Spin()
			continue
		}
		var cpID [16]byte
		binary.LittleEndian.PutUint64(cpID[0:8], m.cpID0.Load())
		binary.LittleEndian.PutUint64(cpID[8:16], m.cpID1.Load())
		var digest [16]byte
		binary.LittleEndian.PutUint64(digest[0:8], m.readyDigest0.Load())
		binary.LittleEndian.PutUint64(digest[8:16], m.readyDigest1.Load())
		out := GroupMetadata{
			Hard:            HardState{Term: m.hardTerm.Load(), Vote: m.hardVote.Load(), Commit: m.hardCommit.Load()},
			TruncateIndex:   m.truncateIndex.Load(),
			TruncateTerm:    m.truncateTerm.Load(),
			Checkpoint:      Checkpoint{ID: cpID, Index: m.cpIndex.Load(), Term: m.cpTerm.Load()},
			FirstIndex:      m.firstIndex.Load(),
			LastIndex:       m.lastIndex.Load(),
			NodeIncarnation: m.nodeIncarnation.Load(),
			ReadyID:         m.readyID.Load(),
			ReadyDigest:     digest,
		}
		if m.seq.Load() == s1 {
			return out, true
		}
	}
}

type seglogGroupSlot struct {
	id    uint64
	group *engineGroup
}

// seglogGroupTable is an immutable open-addressed power-of-2 group directory
// plus sorted IDs for wait-free GroupIDs().
type seglogGroupTable struct {
	slots []seglogGroupSlot
	ids   []uint64
}

func seglogGroupHash(id uint64) uint64 {
	h := id ^ 0x9e3779b97f4a7c15
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func (g *engineGroup) publishMetaLocked() {
	last := durableLast(g)
	base := max(g.Checkpoint.Index, g.TruncateIndex)
	m := &g.meta
	seq := m.seq.Load()
	m.seq.Store(seq + 1) // odd = updating
	m.hardTerm.Store(g.Hard.Term)
	m.hardVote.Store(g.Hard.Vote)
	m.hardCommit.Store(g.Hard.Commit)
	m.truncateIndex.Store(g.TruncateIndex)
	m.truncateTerm.Store(g.TruncateTerm)
	m.cpID0.Store(binary.LittleEndian.Uint64(g.Checkpoint.ID[0:8]))
	m.cpID1.Store(binary.LittleEndian.Uint64(g.Checkpoint.ID[8:16]))
	m.cpIndex.Store(g.Checkpoint.Index)
	m.cpTerm.Store(g.Checkpoint.Term)
	m.firstIndex.Store(base + 1)
	m.lastIndex.Store(last)
	m.nodeIncarnation.Store(g.NodeIncarnation)
	m.readyID.Store(g.ReadyID)
	m.readyDigest0.Store(binary.LittleEndian.Uint64(g.ReadyDigest[0:8]))
	m.readyDigest1.Store(binary.LittleEndian.Uint64(g.ReadyDigest[8:16]))
	m.seq.Store(seq + 2) // even >= 2 = stable
}

func (e *Engine) lookupGroupRCU(group uint64) *engineGroup {
	tab := e.groupsSnap.Load()
	if tab == nil || len(tab.slots) == 0 {
		return nil
	}
	mask := uint64(len(tab.slots) - 1)
	for at := seglogGroupHash(group) & mask; ; at = (at + 1) & mask {
		s := tab.slots[at]
		if s.group == nil {
			return nil
		}
		if s.id == group {
			return s.group
		}
	}
}

func (e *Engine) publishGroupsLocked() {
	if len(e.groups) == 0 {
		e.groupsSnap.Store(&seglogGroupTable{})
		return
	}
	size := 16
	for size < len(e.groups)*2 {
		size <<= 1
	}
	slots := make([]seglogGroupSlot, size)
	ids := make([]uint64, 0, len(e.groups))
	mask := uint64(size - 1)
	for id, g := range e.groups {
		ids = append(ids, id)
		at := seglogGroupHash(id) & mask
		for slots[at].group != nil {
			at = (at + 1) & mask
		}
		slots[at] = seglogGroupSlot{id: id, group: g}
	}
	slices.Sort(ids)
	e.groupsSnap.Store(&seglogGroupTable{slots: slots, ids: ids})
}

func (e *Engine) publishAllMetaLocked() {
	for _, g := range e.groups {
		g.publishMetaLocked()
	}
	e.publishGroupsLocked()
}

func (e *Engine) Group(group uint64) (GroupState, bool) {
	if e == nil {
		return GroupState{}, false
	}
	for attempt := 0; attempt < 3; attempt++ {
		e.metaMu.RLock()
		if e.log == nil || e.log.usable() != nil {
			e.metaMu.RUnlock()
			return GroupState{}, false
		}
		g, ok := e.groups[group]
		if !ok {
			e.metaMu.RUnlock()
			return GroupState{}, false
		}
		result := g.GroupState
		sealedRuns := slices.Clone(g.sealed)
		activeEntries := slices.Clone(g.Entries)
		e.metaMu.RUnlock()

		base := max(result.Checkpoint.Index, result.TruncateIndex)
		sealedEntries := 0
		for i := range sealedRuns {
			run := sealedRuns[i]
			first := run.First
			if base != ^uint64(0) && first <= base {
				first = base + 1
			}
			if first <= run.Last && base != ^uint64(0) {
				sealedEntries += int(run.Last - first + 1)
			}
		}
		result.Entries = make([]EntryLocation, 0, sealedEntries+len(activeEntries))
		retry := false
		for i := range sealedRuns {
			run := sealedRuns[i]
			if base == ^uint64(0) {
				continue
			}
			start := run.First
			if start <= base {
				start = base + 1
			}
			if start > run.Last {
				continue
			}
			reader, _, prepErr := e.prepareAndAcquireReader(run.SegmentID, true)
			if prepErr != nil {
				if errors.Is(prepErr, errBoundsReclaimedSegment) {
					retry = true
					break
				}
				e.metaMu.Lock()
				_ = e.log.poison(prepErr)
				e.metaMu.Unlock()
				return GroupState{}, false
			}
			if reader == nil {
				retry = true
				break
			}
			var routeErr error
			reader.routesMu.Lock()
			for index := start; index <= run.Last; index++ {
				route, err := reader.routes.Point(run, index)
				if err != nil {
					routeErr = err
					break
				}
				result.Entries = append(result.Entries, EntryLocation{
					SegmentID:  run.SegmentID,
					Offset:     route.ExtentOffset,
					Bytes:      route.ExtentBytes,
					Index:      index,
					Term:       route.Term,
					Type:       pb.EntryType(route.Type),
					DataOffset: route.DataOffset,
					DataBytes:  route.DataBytes,
					BatchID:    route.BatchID,
					ExtentID:   route.ExtentID,
				})
				if index == ^uint64(0) {
					break
				}
			}
			reader.routesMu.Unlock()
			e.releaseReaderLease(reader)
			if routeErr != nil {
				e.metaMu.Lock()
				_ = e.log.poison(routeErr)
				e.metaMu.Unlock()
				return GroupState{}, false
			}
		}
		if retry {
			continue
		}
		result.Entries = append(result.Entries, activeEntries...)
		return result, true
	}
	return GroupState{}, false
}

// Summary returns the mutation admission cursor without cloning entry indexes.
func (e *Engine) Summary(group uint64) (GroupSummary, bool) {
	if !e.usableRCU() {
		return GroupSummary{}, false
	}
	g := e.lookupGroupRCU(group)
	if g == nil {
		return GroupSummary{}, false
	}
	return g.meta.loadSummary()
}

func (e *Engine) Metadata(group uint64) (GroupMetadata, bool) {
	if !e.usableRCU() {
		return GroupMetadata{}, false
	}
	g := e.lookupGroupRCU(group)
	if g == nil {
		return GroupMetadata{}, false
	}
	return g.meta.loadMetadata()
}

// GroupIDs returns recovered group IDs in canonical order. The allocation is
// confined to the Open/control path.
func (e *Engine) GroupIDs() []uint64 {
	if e == nil {
		return nil
	}
	if tab := e.groupsSnap.Load(); tab != nil {
		return slices.Clone(tab.ids)
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	ids := make([]uint64, 0, len(e.groups))
	for id := range e.groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

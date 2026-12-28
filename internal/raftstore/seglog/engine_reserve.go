package seglog

import (
	"errors"
	"os"
)

// ReserveReaders fixes the maximum number of retained sealed descriptors.
// Cache misses are explicit control-plane operations through PrepareSegment.
func (e *Engine) ReserveReaders(count int) error {
	if count < 0 {
		return ErrBounds
	}
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if e.log == nil {
		return ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		return err
	}
	if e.closing {
		return os.ErrClosed
	}
	e.readerMu.Lock()
	defer e.readerMu.Unlock()
	e.ensureReaderCondLocked()
	for i := count; i < len(e.readers); i++ {
		reader := e.readers[i]
		if reader != nil && reader.file != nil && reader.leases.Load() != 0 {
			return ErrBackpressure
		}
	}
	var err error
	for i := count; i < len(e.readers); i++ {
		err = errors.Join(err, e.closeReaderLocked(e.readers[i]))
	}
	if count != len(e.readers) {
		updated := newReaderSlots(count)
		copy(updated, e.readers[:min(count, len(e.readers))])
		e.readers = updated
		if count == 0 {
			e.readerNext = 0
		} else {
			e.readerNext %= count
		}
	}
	return err
}

// Reserve moves every unbounded allocation off the steady PersistWave path.
func (e *Engine) Reserve(frameBytes, events, waveIDs int) error {
	return e.reserve(frameBytes, events, waveIDs, nil)
}

// ReserveWithFrameArena installs caller-owned frame scratch. This is intended
// for fused storage stacks that can reuse plaintext after encryption instead
// of retaining a third maximum-wave buffer solely for log framing. The caller
// must keep the arena alive and must not use it concurrently with PersistWave.
func (e *Engine) ReserveWithFrameArena(frame []byte, events, waveIDs int) error {
	if cap(frame) < 72 {
		return ErrBounds
	}
	return e.reserve(cap(frame), events, waveIDs, frame[:0])
}

func (e *Engine) reserve(frameBytes, events, waveIDs int, frame []byte) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if err := e.log.usable(); err != nil {
		return err
	}
	if frameBytes < 72 || events < len(e.eventScratch) || events < len(e.log.events) || waveIDs < len(e.waves) {
		return ErrBounds
	}
	// The seal/index bound is charged before accepting any append. Route
	// descriptors, compact payload, top directory, and footer are conservatively
	// bounded here; actual seal geometry is checked again before publication.
	headroom := uint64(sealedIndexHeaderBytes+segmentFooterBytes) + uint64(events)*96 + 4096
	if headroom < e.sealHeadroom && e.log.activeOffset > segmentHeaderBytes {
		return ErrBounds
	}
	if uint64(frameBytes) > e.log.state.SegmentCapacity-segmentHeaderBytes || headroom >= e.log.state.SegmentCapacity-segmentHeaderBytes || uint64(frameBytes)+headroom > e.log.state.SegmentCapacity-segmentHeaderBytes {
		return ErrBounds
	}
	e.sealHeadroom = headroom
	if frame != nil {
		e.frameBuf = frame
	} else if frameBytes > cap(e.frameBuf) {
		e.frameBuf = make([]byte, 0, frameBytes)
	}
	if events > cap(e.eventScratch) {
		e.eventScratch = make([]segmentEvent, 0, events)
	}
	if err := e.log.ReserveEvents(events); err != nil {
		return err
	}
	if events > len(e.entryArenas[0]) {
		first := make([]EntryLocation, events)
		second := make([]EntryLocation, events)
		e.entryArenas = [2][]EntryLocation{first, second}
		e.entryArenaActive = 0
		e.entryArenaReady = false
		if !e.repackEntryArena(Wave{}) {
			return ErrBounds
		}
	}
	if err := e.reserveBuildGroups(min(len(e.groups), events)); err != nil {
		return err
	}
	if waveIDs > len(e.waves) {
		replacement := make(map[WaveID]waveState, waveIDs)
		for id, state := range e.waves {
			replacement[id] = state
		}
		e.waves = replacement
	}
	e.waveLimit = waveIDs
	return nil
}

// reserveBuildGroups sizes seal summaries by registered groups, not segment
// events. Each group occupies at most one summary slot in a segment regardless
// of how many entries or metadata events it appends.
func (e *Engine) reserveBuildGroups(groups int) error {
	if groups < 0 || e.log == nil || groups > cap(e.log.events) {
		return ErrBounds
	}
	capacity := entryArenaCapacity(groups, cap(e.log.events))
	if e.activeBuild == nil || cap(e.activeBuild.groups) < groups {
		// Rebuilding the active arena must also move the per-group slot tags.
		// A tag points into one concrete arena, so retaining it while replacing
		// that arena would silently omit the group from the frozen summary.
		for i := range e.log.events {
			if e.log.events[i].GroupID == engineWaveGroup {
				continue
			}
			if group := e.groups[e.log.events[i].GroupID]; group != nil && group.buildSegmentID == e.log.state.ActiveID {
				group.buildSegmentID = 0
				group.buildSlot = 0
			}
		}
		e.activeBuild = &segmentBuildArena{groups: make([]segmentGroupBuild, 0, capacity)}
		for i := range e.log.events {
			if e.log.events[i].GroupID == engineWaveGroup {
				continue
			}
			group := e.groups[e.log.events[i].GroupID]
			if group != nil && group.buildSegmentID != e.log.state.ActiveID {
				if !e.activeBuild.touch(group, e.log.state.ActiveID) {
					return ErrBounds
				}
			}
		}
	}
	if e.spareBuild == nil || cap(e.spareBuild.groups) < groups {
		e.spareBuild = &segmentBuildArena{groups: make([]segmentGroupBuild, 0, capacity)}
	}
	return nil
}

func (e *Engine) ReserveGroup(group uint64, entries int) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if err := e.log.usable(); err != nil {
		return err
	}
	if group == 0 || group == engineWaveGroup || entries < 0 {
		return ErrBounds
	}
	g := e.groups[group]
	if g == nil {
		buildGroups := min(len(e.groups)+1, cap(e.log.events))
		if err := e.reserveBuildGroups(buildGroups); err != nil {
			return err
		}
		g = &engineGroup{entryLimit: entries, owner: e, id: group}
		g.publishMetaLocked()
		e.groups[group] = g
		e.publishGroupsLocked()
		return nil
	}
	if entries < len(g.Entries) {
		return ErrBounds
	}
	g.entryLimit = entries
	return nil
}

func waveGroupEntryNeed(group *engineGroup, wave Wave) (int, bool) {
	if group == nil {
		return 0, false
	}
	for index := range wave.Batches {
		batch := &wave.Batches[index]
		if batch.GroupID != group.id {
			continue
		}
		return len(group.Entries) - replacementCount(group.Entries, batch.ReplaceFrom) + len(batch.Entries), true
	}
	return len(group.Entries), false
}

func entryArenaCapacity(needed, limit int) int {
	if needed <= 0 {
		return 0
	}
	capacity := 1
	for capacity < needed && capacity <= limit/2 {
		capacity *= 2
	}
	if capacity < needed || capacity > limit {
		return needed
	}
	return capacity
}

// repackEntryArena moves every active-segment location between two fixed
// node-wide arenas. The arenas are bounded by the segment event reservation;
// no group receives its worst-case slice until it actually becomes hot.
func (e *Engine) repackEntryArena(wave Wave) bool {
	if len(e.entryArenas[0]) == 0 || len(e.entryArenas[1]) != len(e.entryArenas[0]) {
		return false
	}
	total := 0
	for _, group := range e.groups {
		needed, targeted := waveGroupEntryNeed(group, wave)
		if targeted && (group.entryLimit == 0 || needed > group.entryLimit) {
			return false
		}
		capacity := len(group.Entries)
		if e.entryArenaReady {
			capacity = cap(group.Entries)
		}
		if targeted && capacity < needed {
			capacity = entryArenaCapacity(needed, group.entryLimit)
		}
		if capacity > len(e.entryArenas[0])-total {
			total = len(e.entryArenas[0]) + 1
			break
		}
		total += capacity
	}
	compact := total > len(e.entryArenas[0])
	if compact {
		total = 0
		for _, group := range e.groups {
			needed, targeted := waveGroupEntryNeed(group, wave)
			capacity := len(group.Entries)
			if targeted && capacity < needed {
				capacity = entryArenaCapacity(needed, group.entryLimit)
			}
			if capacity > len(e.entryArenas[0])-total {
				return false
			}
			total += capacity
		}
	}
	target := e.entryArenaActive ^ 1
	arena, cursor := e.entryArenas[target], 0
	for _, group := range e.groups {
		needed, targeted := waveGroupEntryNeed(group, wave)
		capacity := len(group.Entries)
		if e.entryArenaReady && !compact {
			capacity = cap(group.Entries)
		}
		if targeted && capacity < needed {
			capacity = entryArenaCapacity(needed, group.entryLimit)
		}
		copy(arena[cursor:cursor+len(group.Entries)], group.Entries)
		group.Entries = arena[cursor : cursor+len(group.Entries) : cursor+capacity]
		cursor += capacity
	}
	e.entryArenaActive, e.entryArenaReady = target, true
	return true
}

func (e *Engine) ensureWaveEntryCapacity(wave Wave) bool {
	allFit := true
	for index := range wave.Batches {
		group := e.groups[wave.Batches[index].GroupID]
		needed, _ := waveGroupEntryNeed(group, wave)
		if group == nil || group.entryLimit == 0 || needed > group.entryLimit {
			return false
		}
		allFit = allFit && needed <= cap(group.Entries)
	}
	return allFit || e.repackEntryArena(wave)
}

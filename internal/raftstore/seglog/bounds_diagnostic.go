package seglog

import (
	"fmt"
	"strings"
)

// boundsSite names the bound an append rejected. Each value is a constant,
// so tagging a rejection allocates nothing on the append path, and
// errors.Is(err, ErrBounds) holds for every site.
type boundsSite string

func (site boundsSite) Error() string { return ErrBounds.Error() + ": " + string(site) }

func (boundsSite) Is(target error) bool { return target == ErrBounds }

const (
	errBoundsEmptyWave        boundsSite = "wave has no identity or batches"
	errBoundsWaveIDs          boundsSite = "recent wave identity reservation full"
	errBoundsWaveTooLarge     boundsSite = "wave does not fit an empty active segment"
	errBoundsBuildTouch       boundsSite = "active segment group summary arena full"
	errBoundsNoReservation    boundsSite = "engine has no append reservation"
	errBoundsScratch          boundsSite = "wave exceeds frame or event reservation"
	errBoundsBuildGroups      boundsSite = "wave touches more groups than the summary reservation"
	errBoundsUnknownGroup     boundsSite = "wave names an unreserved group"
	errBoundsGroupEntries     boundsSite = "batch exceeds event scratch or group entry reservation"
	errBoundsBlobExtent       boundsSite = "entry extent outside wave blob"
	errBoundsFrameGrowth      boundsSite = "encoded wave outgrew its frame reservation"
	errBoundsRecordBytes      boundsSite = "encoded wave exceeds record bound"
	errBoundsSealedTermOwner  boundsSite = "sealed term lookup on detached group"
	errBoundsReclaimedSegment boundsSite = "sealed run names a segment outside the live segment set"
	errBoundsNoReaders        boundsSite = "segment reader reservation unavailable"
	errBoundsRouteRun         boundsSite = "route lookup outside its sealed run"
	errBoundsRotateArenas     boundsSite = "rotation has no spare event or group summary arena"

	errBoundsReclaimSealPending boundsSite = "reclaim deferred: seal in flight"
	errBoundsReclaimBusy        boundsSite = "reclaim deferred: maintenance or cleanup in flight"
	errBoundsReclaimThreshold   boundsSite = "reclaim deferred: dead prefix below threshold"
)

// DescribeWave reports the engine state a wave was admitted against: the
// reservations PersistWave charges and, for each batch, the durable group
// cuts its indexes were validated against. It is a cold diagnostic for a
// rejected wave and allocates freely.
func (e *Engine) DescribeWave(w Wave) string {
	if e == nil {
		return "engine=nil"
	}
	var b strings.Builder
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	if e.log == nil {
		return "log=nil"
	}
	state := e.log.state
	fmt.Fprintf(&b, "usable=%v closing=%t seal_pending=%t sequence=%d waves=%d/%d frame_cap=%d event_scratch_cap=%d segment_events=%d/%d active_segment=%d active_offset=%d segment_capacity=%d seal_headroom=%d anchor=%d segments=%d",
		e.log.usable(), e.closing, e.sealPending, e.sequence, len(e.waves), e.waveLimit, cap(e.frameBuf), cap(e.eventScratch), len(e.log.events), cap(e.log.events), state.ActiveID, e.log.activeOffset, state.SegmentCapacity, e.sealHeadroom, state.AnchorID, len(state.Segments))
	if len(state.Segments) != 0 {
		fmt.Fprintf(&b, "[%d..%d]", state.Segments[0].ID, state.Segments[len(state.Segments)-1].ID)
	}
	fmt.Fprintf(&b, " spare_events_cap=%d", cap(e.log.eventSpare))
	if e.activeBuild != nil {
		fmt.Fprintf(&b, " build_groups=%d/%d", len(e.activeBuild.groups), cap(e.activeBuild.groups))
	}
	if e.spareBuild != nil {
		fmt.Fprintf(&b, " spare_build_groups_cap=%d", cap(e.spareBuild.groups))
	} else {
		b.WriteString(" spare_build=nil")
	}
	if e.log.metadata != nil {
		slot := e.log.metadata.slot
		fmt.Fprintf(&b, " reclaim_phase=%d retired=%d", slot.ReclaimPhase, slot.RetiredCount)
	}
	if encoded, events, err := waveSize(w); err != nil {
		fmt.Fprintf(&b, " wave_size_error=%q", err)
	} else {
		fmt.Fprintf(&b, " wave_bytes=%d wave_events=%d", encoded, events)
	}
	fmt.Fprintf(&b, " wave_blob=%d batches=%d", len(w.Blob), len(w.Batches))
	for i := range w.Batches {
		batch := &w.Batches[i]
		fmt.Fprintf(&b, "; batch group=%d incarnation=%d ready=%d span=%d entries=%d", batch.GroupID, batch.NodeIncarnation, batch.ReadyID, batch.ReadySpan, len(batch.Entries))
		if len(batch.Entries) != 0 {
			fmt.Fprintf(&b, "[%d..%d]", batch.Entries[0].Index, batch.Entries[len(batch.Entries)-1].Index)
		}
		fmt.Fprintf(&b, " replace_from=%d truncate=%d/%d", batch.ReplaceFrom, batch.TruncateIndex, batch.TruncateTerm)
		if batch.Checkpoint != nil {
			fmt.Fprintf(&b, " checkpoint=%d/%d", batch.Checkpoint.Index, batch.Checkpoint.Term)
		}
		if batch.Hard != nil {
			fmt.Fprintf(&b, " hard=%d/%d/%d", batch.Hard.Term, batch.Hard.Vote, batch.Hard.Commit)
		}
		group := e.groups[batch.GroupID]
		if group == nil {
			b.WriteString(" group=unreserved")
			continue
		}
		fmt.Fprintf(&b, " | group entry_limit=%d entries=%d/%d", group.entryLimit, len(group.Entries), cap(group.Entries))
		if len(group.Entries) != 0 {
			fmt.Fprintf(&b, "[%d..%d]", group.Entries[0].Index, group.Entries[len(group.Entries)-1].Index)
		}
		fmt.Fprintf(&b, " durable_last=%d last=%d/%d truncate=%d/%d checkpoint=%d/%d hard=%d/%d/%d incarnation=%d ready=%d build_segment=%d sealed_runs=%d",
			durableLast(group), group.lastIndex, group.lastTerm, group.TruncateIndex, group.TruncateTerm, group.Checkpoint.Index, group.Checkpoint.Term, group.Hard.Term, group.Hard.Vote, group.Hard.Commit, group.NodeIncarnation, group.ReadyID, group.buildSegmentID, len(group.sealed))
		for _, run := range group.sealed {
			_, live := e.fileIDForSegment(run.SegmentID)
			fmt.Fprintf(&b, " run(segment=%d [%d..%d] live=%t)", run.SegmentID, run.First, run.Last, live || run.SegmentID == state.ActiveID)
		}
	}
	return b.String()
}

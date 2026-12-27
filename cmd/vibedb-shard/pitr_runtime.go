package main

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"time"
)

// pitrGroupHold is the published durable cursor of one node-log group.
type pitrGroupHold struct {
	next atomic.Uint64
}

// pitrRuntime is the node-wide archive state read by the Raft checkpoint
// hold (lock-free) and by the metrics endpoint.
type pitrRuntime struct {
	ceiling uint64
	holds   atomic.Pointer[map[uint64]*pitrGroupHold]
	// released is set while the node's retained log bytes exceed the ceiling:
	// checkpoints then proceed and any truncated unarchived range is recorded
	// as a gap.
	released atomic.Bool
	kick     chan struct{}

	lagEntries      atomic.Uint64
	lagSinceNano    atomic.Int64
	retainedBytes   atomic.Uint64
	flushFailures   atomic.Uint64
	gaps            atomic.Uint64
	gapEntries      atomic.Uint64
	ceilingReleases atomic.Uint64
	heldCheckpoints atomic.Uint64
	archivedRecords atomic.Uint64
	now             func() time.Time
	// archiver is the running archiver, used to register per-group WAL
	// groups appended by SIGHUP reload.
	archiver atomic.Pointer[pitrShardArchiver]
}

func newPITRRuntime(ceiling uint64, now func() time.Time) *pitrRuntime {
	if ceiling == 0 {
		ceiling = defaultPITRRetentionCeilingBytes
	}
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &pitrRuntime{ceiling: ceiling, kick: make(chan struct{}, 1), now: now}
}

// holdCheckpoint is the raftmember.NodeCheckpointHold of an archiving node:
// a checkpoint at index may truncate the log only after the archiver's
// durable cursor for the group has passed index, unless the node is over its
// retention ceiling. It never blocks or allocates.
func (r *pitrRuntime) holdCheckpoint(logKey, index uint64) bool {
	if r.released.Load() {
		return false
	}
	holds := r.holds.Load()
	if holds == nil {
		// The archiver has not started; nothing measures the ceiling yet.
		return false
	}
	if hold := (*holds)[logKey]; hold != nil && index < hold.next.Load() {
		return false
	}
	r.heldCheckpoints.Add(1)
	select {
	case r.kick <- struct{}{}:
	default:
	}
	return true
}

func (r *pitrRuntime) publishHolds(sources []*pitrSourceState) {
	holds := make(map[uint64]*pitrGroupHold, len(sources))
	for _, s := range sources {
		if s.LogKey != 0 {
			holds[s.LogKey] = s.hold
		}
	}
	r.holds.Store(&holds)
}

// prometheusWriter returns the archive metrics writer of an archiving
// process, or nil when archiving is disabled.
func (c *rf3PITRConfig) prometheusWriter() func(*bytes.Buffer) {
	if c == nil || c.runtime == nil {
		return nil
	}
	return c.runtime.writePrometheus
}

// writePrometheus appends the archive metrics in Prometheus text format.
func (r *pitrRuntime) writePrometheus(buf *bytes.Buffer) {
	if r == nil {
		return
	}
	lagSeconds := 0.0
	if since := r.lagSinceNano.Load(); since != 0 && r.lagEntries.Load() != 0 {
		lagSeconds = r.now().Sub(time.Unix(0, since)).Seconds()
	}
	released := 0
	if r.released.Load() {
		released = 1
	}
	metric := func(name, kind, help string, value any) {
		fmt.Fprintf(buf, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, kind, name, value)
	}
	metric("vibedb_pitr_archive_lag_entries", "gauge", "Committed Raft entries on this node not yet archived, summed over archived groups.", r.lagEntries.Load())
	metric("vibedb_pitr_archive_lag_seconds", "gauge", "Seconds since the archiver last had no committed entry left to archive; 0 when caught up.", lagSeconds)
	metric("vibedb_pitr_archived_records_total", "counter", "Records written to the archive.", r.archivedRecords.Load())
	metric("vibedb_pitr_flush_failures_total", "counter", "Archive flush rounds that failed; failed records are re-read from the Raft log.", r.flushFailures.Load())
	metric("vibedb_pitr_gaps_total", "counter", "Gap records written because Raft entries were truncated before they were archived.", r.gaps.Load())
	metric("vibedb_pitr_gap_entries_total", "counter", "Raft entries covered by gap records.", r.gapEntries.Load())
	metric("vibedb_pitr_retained_log_bytes", "gauge", "Retained Raft log bytes of archived node-log groups, measured after the last failed flush and compared with the retention ceiling.", r.retainedBytes.Load())
	metric("vibedb_pitr_retention_ceiling_bytes", "gauge", "Configured -pitr-retention-ceiling-bytes.", r.ceiling)
	metric("vibedb_pitr_retention_ceiling_exceeded", "gauge", "1 while retained log bytes exceed the ceiling and checkpoints are not held.", released)
	metric("vibedb_pitr_retention_ceiling_releases_total", "counter", "Transitions into the ceiling-exceeded state.", r.ceilingReleases.Load())
	metric("vibedb_pitr_held_checkpoint_attempts_total", "counter", "Checkpoint publication attempts deferred until the archive caught up.", r.heldCheckpoints.Load())
}

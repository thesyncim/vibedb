package main

import (
	"context"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	rf3BackupClosureWaitBudget   = 500 * time.Millisecond
	rf3BackupClosurePollInterval = 10 * time.Millisecond
)

// rf3BackupHistory is a hosted group's AS OF before-image window as the
// backup readers use it. *sqldriver.ReplicatedApply implements it.
type rf3BackupHistory interface {
	ArmAsOf() (hlc.Timestamp, error)
	AsOfFloor() (hlc.Timestamp, bool)
	DataReadCutAsOfInto([]replication.RelationID, hlc.Timestamp, uint64, *replicatedstate.AsOfReadCut) error
}

// rf3BackupOwners is the serving-owner surface the AS OF backup reader needs.
// *raftservice.ExecutionOwners implements it through rf3BackupExecutionOwners.
type rf3BackupOwners interface {
	Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)
	// NudgeClosedTimestamp asks the group's leader for one stale-read clock
	// tick so an idle group's closed timestamp catches up.
	NudgeClosedTimestamp(context.Context, raftservice.ServingState)
	// ReadSnapshot returns the group's latest linearizable snapshot and the
	// function that releases it.
	ReadSnapshot(context.Context, raftservice.ServingState) (*replicatedstate.ReadSnapshot, func() error, error)
}

type rf3BackupExecutionOwners struct{ owners *raftservice.ExecutionOwners }

func (o rf3BackupExecutionOwners) Probe(ctx context.Context, group raftmember.GroupKey) (raftservice.ServingState, error) {
	return o.owners.Probe(ctx, group)
}

func (o rf3BackupExecutionOwners) NudgeClosedTimestamp(ctx context.Context, state raftservice.ServingState) {
	_, _ = o.owners.ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
		Fence:           state.Fence(),
		Capability:      serviceauthz.CapabilityDataRead,
		StaleReadDemand: true,
	})
}

func (o rf3BackupExecutionOwners) ReadSnapshot(
	ctx context.Context, state raftservice.ServingState,
) (*replicatedstate.ReadSnapshot, func() error, error) {
	cut, err := o.owners.ReadLinearizableSnapshot(ctx, raftservice.LinearizableSnapshotRequest{
		Fence:      state.Fence(),
		Capability: serviceauthz.CapabilityBackup,
	})
	if err != nil {
		return nil, nil, err
	}
	return cut.Snapshot(), cut.Close, nil
}

func (a *rf3SchemaActivator) currentBackupApply(group raftmember.GroupKey) *sqldriver.ReplicatedApply {
	if a == nil {
		return nil
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	state := a.groups[group]
	if state == nil {
		return nil
	}
	return state.apply
}

// backupHistory returns the group's before-image window, or nil (never a
// typed nil) when the group hosts no apply.
func (a *rf3SchemaActivator) backupHistory(group raftmember.GroupKey) rf3BackupHistory {
	if apply := a.currentBackupApply(group); apply != nil {
		return apply
	}
	return nil
}

// rf3BackupClockReader reports a hosted group's replicated HLC commit clock
// and closed timestamp and arms its AS OF before-image window so subsequent
// coordinated consistent exports at >= CommitClock have history coverage.
func rf3BackupClockReader(
	activator *rf3SchemaActivator,
) func(context.Context, raftmember.GroupKey, raftservice.ServingState) (clusterbackup.ClockProbeResult, error) {
	return readRF3BackupClock(activator.backupHistory)
}

func readRF3BackupClock(
	history func(raftmember.GroupKey) rf3BackupHistory,
) func(context.Context, raftmember.GroupKey, raftservice.ServingState) (clusterbackup.ClockProbeResult, error) {
	return func(_ context.Context, group raftmember.GroupKey, state raftservice.ServingState) (clusterbackup.ClockProbeResult, error) {
		result := clusterbackup.ClockProbeResult{
			CommitClock:     state.Status.CommitClock,
			ClosedTimestamp: state.Status.ClosedTimestamp,
		}
		if window := history(group); window != nil {
			if floor, err := window.ArmAsOf(); err == nil {
				result.AsOfFloor = floor
				result.AsOfArmed = true
			} else if floor, armed := window.AsOfFloor(); armed {
				result.AsOfFloor = floor
				result.AsOfArmed = true
			}
		}
		return result, nil
	}
}

// rf3BackupAsOfSnapshotReader captures an exact HLC-consistent backup snapshot
// cut at request.SnapshotTimestamp: the latest linearizable snapshot plus the
// before-images that rewind it to SnapshotTimestamp. It fails closed whenever
// the group's closed timestamp has not reached SnapshotTimestamp or the
// before-image window is disarmed or pruned past it; it never silently falls
// back to latest state.
func rf3BackupAsOfSnapshotReader(
	owners *raftservice.ExecutionOwners,
	activator *rf3SchemaActivator,
) func(context.Context, clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
	if owners == nil || activator == nil {
		return func(context.Context, clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
			return nil, clusterbackup.ErrConsistentHistoryUnavailable
		}
	}
	return readRF3BackupAsOfSnapshot(rf3BackupExecutionOwners{owners: owners}, activator.backupHistory)
}

func readRF3BackupAsOfSnapshot(
	owners rf3BackupOwners,
	history func(raftmember.GroupKey) rf3BackupHistory,
) func(context.Context, clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
	return func(ctx context.Context, request clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
		if request.Capability != serviceauthz.CapabilityBackup || request.SnapshotTimestamp.IsEmpty() {
			return nil, clusterbackup.ErrConsistentHistoryUnavailable
		}
		window := history(request.Fence.Group)
		if window == nil {
			return nil, clusterbackup.ErrConsistentHistoryUnavailable
		}
		// Arm the window before waiting for closure, so changes the wait lets
		// commit above SnapshotTimestamp are retained and can be rewound. The
		// coordinator's clock probe normally armed it already; this covers a
		// window disarmed since (idle ageing, restart, leadership change). A
		// window armed only now still refuses a timestamp below its floor.
		_, _ = window.ArmAsOf()

		// Ensure the group's closed timestamp has reached request.SnapshotTimestamp.
		// An idle leader may lag another shard's HLC until nudged with stale-read demand.
		state, err := owners.Probe(ctx, request.Fence.Group)
		if err != nil {
			return nil, err
		}
		if state.Status.ClosedTimestamp.Less(request.SnapshotTimestamp) {
			state, err = waitRF3BackupClosedTimestamp(ctx, owners, request.Fence.Group, request.SnapshotTimestamp)
			if err != nil {
				return nil, err
			}
		}
		if state.Status.ClosedTimestamp.Less(request.SnapshotTimestamp) {
			return nil, replicatedstate.ErrAsOfNotClosed
		}

		snapshot, closeSnapshot, err := owners.ReadSnapshot(ctx, state)
		if err != nil {
			return nil, err
		}
		pub := snapshot.Publication()
		if pub.ClosedTimestamp.Less(request.SnapshotTimestamp) || pub.CommitClock.Less(request.SnapshotTimestamp) {
			_ = closeSnapshot()
			return nil, replicatedstate.ErrAsOfNotClosed
		}
		if pub.CommitClock == request.SnapshotTimestamp {
			return &clusterbackupservice.AsOfSnapshotCut{
				Snapshot:     snapshot,
				CutTimestamp: pub.CommitClock,
				CloseFunc:    closeSnapshot,
			}, nil
		}

		// CommitClock advanced past request.SnapshotTimestamp. Pin the
		// before-image window at or after the snapshot's applied index: the
		// export rewinds every change above SnapshotTimestamp, so a
		// transaction released here after the cut, or still prepared, is
		// absent, exactly as on every group still holding it prepared.
		floor, armed := window.AsOfFloor()
		if !armed || request.SnapshotTimestamp.Less(floor) {
			_ = closeSnapshot()
			if !armed {
				floor = pub.CommitClock
			}
			return nil, &replicatedstate.AsOfHistoryUnavailableError{
				Requested: request.SnapshotTimestamp,
				Floor:     floor,
			}
		}
		asOf := new(replicatedstate.AsOfReadCut)
		if err := window.DataReadCutAsOfInto(nil, request.SnapshotTimestamp, pub.Applied, asOf); err != nil {
			_ = closeSnapshot()
			return nil, err
		}
		return &clusterbackupservice.AsOfSnapshotCut{
			Snapshot:     snapshot,
			AsOf:         asOf,
			CutTimestamp: pub.CommitClock,
			CloseFunc: func() error {
				return errors.Join(asOf.Close(), closeSnapshot())
			},
		}, nil
	}
}

func waitRF3BackupClosedTimestamp(
	ctx context.Context,
	owners rf3BackupOwners,
	group raftmember.GroupKey,
	target hlc.Timestamp,
) (raftservice.ServingState, error) {
	deadline := time.Now().Add(rf3BackupClosureWaitBudget)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	var last raftservice.ServingState
	for {
		state, err := owners.Probe(ctx, group)
		if err != nil {
			return raftservice.ServingState{}, err
		}
		last = state
		if !state.Status.ClosedTimestamp.Less(target) {
			return state, nil
		}
		owners.NudgeClosedTimestamp(ctx, state)
		if time.Now().After(deadline) {
			return last, nil
		}
		timer := time.NewTimer(rf3BackupClosurePollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return raftservice.ServingState{}, context.Cause(ctx)
		case <-timer.C:
		}
	}
}

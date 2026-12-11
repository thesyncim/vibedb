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

var errRF3BackupPostCutMutation = errors.New("vibedb-shard: rows mutated after requested backup snapshot timestamp")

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

// rf3BackupClockReader reports a hosted group's replicated HLC commit clock
// and closed timestamp and arms its AS OF before-image window so subsequent
// coordinated consistent exports at >= CommitClock have history coverage.
func rf3BackupClockReader(
	activator *rf3SchemaActivator,
) func(context.Context, raftmember.GroupKey, raftservice.ServingState) (clusterbackup.ClockProbeResult, error) {
	return func(_ context.Context, group raftmember.GroupKey, state raftservice.ServingState) (clusterbackup.ClockProbeResult, error) {
		result := clusterbackup.ClockProbeResult{
			CommitClock:     state.Status.CommitClock,
			ClosedTimestamp: state.Status.ClosedTimestamp,
		}
		if apply := activator.currentBackupApply(group); apply != nil {
			if floor, err := apply.ArmAsOf(); err == nil {
				result.AsOfFloor = floor
				result.AsOfArmed = true
			} else if floor, armed := apply.AsOfFloor(); armed {
				result.AsOfFloor = floor
				result.AsOfArmed = true
			}
		}
		return result, nil
	}
}

// rf3BackupAsOfSnapshotReader captures an exact HLC-consistent backup snapshot
// cut at request.SnapshotTimestamp. It fails closed whenever the group's closed
// timestamp has not reached SnapshotTimestamp, when the before-image window is
// disarmed or pruned past SnapshotTimestamp, or when rows were mutated strictly
// after SnapshotTimestamp; it never silently falls back to latest state.
func rf3BackupAsOfSnapshotReader(
	owners *raftservice.ExecutionOwners,
	activator *rf3SchemaActivator,
) func(context.Context, clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
	return func(ctx context.Context, request clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
		if owners == nil || activator == nil || request.Capability != serviceauthz.CapabilityBackup ||
			request.SnapshotTimestamp.IsEmpty() {
			return nil, clusterbackup.ErrConsistentHistoryUnavailable
		}
		apply := activator.currentBackupApply(request.Fence.Group)
		if apply == nil {
			return nil, clusterbackup.ErrConsistentHistoryUnavailable
		}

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

		cut, err := owners.ReadLinearizableSnapshot(ctx, raftservice.LinearizableSnapshotRequest{
			Fence:      state.Fence(),
			Capability: serviceauthz.CapabilityBackup,
		})
		if err != nil {
			return nil, err
		}
		snapshot := cut.Snapshot()
		pub := snapshot.Publication()
		if pub.ClosedTimestamp.Less(request.SnapshotTimestamp) || pub.CommitClock.Less(request.SnapshotTimestamp) {
			_ = cut.Close()
			return nil, replicatedstate.ErrAsOfNotClosed
		}
		if pub.CommitClock == request.SnapshotTimestamp {
			return &clusterbackupservice.AsOfSnapshotCut{
				Snapshot:     snapshot,
				CutTimestamp: pub.CommitClock,
				CloseFunc:    cut.Close,
			}, nil
		}

		// CommitClock advanced past request.SnapshotTimestamp: prove via the
		// before-image window that history covers SnapshotTimestamp and that no
		// user rows were mutated strictly above SnapshotTimestamp.
		floor, armed := apply.AsOfFloor()
		if !armed {
			_ = cut.Close()
			return nil, &replicatedstate.AsOfHistoryUnavailableError{
				Requested: request.SnapshotTimestamp,
				Floor:     pub.CommitClock,
			}
		}
		if request.SnapshotTimestamp.Less(floor) {
			_ = cut.Close()
			return nil, &replicatedstate.AsOfHistoryUnavailableError{
				Requested: request.SnapshotTimestamp,
				Floor:     floor,
			}
		}

		var asOfCut replicatedstate.AsOfReadCut
		if err := apply.DataReadCutAsOfInto(nil, request.SnapshotTimestamp, pub.Applied, &asOfCut); err != nil {
			_ = cut.Close()
			return nil, err
		}
		mutated := false
		for relID := replication.RelationID(1); int(relID) <= snapshot.RelationCount(); relID++ {
			visitErr := asOfCut.ForEachUndoAbove(relID, func(_, _ []byte, _ bool) error {
				mutated = true
				return errRF3BackupPostCutMutation
			})
			if visitErr != nil {
				_ = asOfCut.Close()
				_ = cut.Close()
				if errors.Is(visitErr, errRF3BackupPostCutMutation) {
					return nil, &replicatedstate.AsOfHistoryUnavailableError{
						Requested: request.SnapshotTimestamp,
						Floor:     pub.CommitClock,
					}
				}
				return nil, visitErr
			}
		}
		_ = asOfCut.Close()
		if mutated {
			_ = cut.Close()
			return nil, &replicatedstate.AsOfHistoryUnavailableError{
				Requested: request.SnapshotTimestamp,
				Floor:     pub.CommitClock,
			}
		}
		return &clusterbackupservice.AsOfSnapshotCut{
			Snapshot:     snapshot,
			CutTimestamp: pub.CommitClock,
			CloseFunc:    cut.Close,
		}, nil
	}
}

func waitRF3BackupClosedTimestamp(
	ctx context.Context,
	owners *raftservice.ExecutionOwners,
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
		_, _ = owners.ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
			Fence:           state.Fence(),
			Capability:      serviceauthz.CapabilityDataRead,
			StaleReadDemand: true,
		})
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

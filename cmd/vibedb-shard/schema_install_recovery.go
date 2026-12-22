package main

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	pb "go.etcd.io/raft/v3/raftpb"
)

type rf3SchemaWALReader interface {
	Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error)
}

func rf3SchemaTransitionGroup(binding replicatedstate.Binding) raftmember.GroupKey {
	return raftmember.GroupKey{ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch, ShardIncarnation: binding.ShardIncarnation,
		GroupID: binding.GroupID}
}

// rf3SchemaCommittedTransition finds this operation's schema transition among
// the applied entries after the staged source cut. It returns the first
// schema transition's index and exact bytes when that transition belongs to
// request and authorization; a transition for anything else is a conflict.
// Entries before it are not judged here: apply refused the change if one of
// them could have changed a row.
func rf3SchemaCommittedTransition(wal rf3SchemaWALReader, sourceApplied, currentApplied uint64,
	request schemainstall.Request, authorization schemainstall.Authorization,
) (uint64, []byte, bool, error) {
	index, transition, found, err := rf3SchemaFirstTransition(wal, sourceApplied, currentApplied, nil)
	if err != nil || !found {
		return 0, nil, false, err
	}
	if err := validateRF3SchemaTransition(request, authorization, transition); err != nil {
		return 0, nil, false, errors.Join(err, schemainstall.ErrConflict)
	}
	return index, bytes.Clone(transition.Bytes()), true, nil
}

// rf3SchemaFirstTransition finds the first schema transition after
// sourceApplied, through an index that must be committed. With a change it
// passes over the transitions of every other change.
func rf3SchemaFirstTransition(
	wal rf3SchemaWALReader, sourceApplied, through uint64, change *replicatedstate.SchemaTransitionView,
) (index uint64, transition replicatedstate.SchemaTransitionView, found bool, err error) {
	if wal == nil || sourceApplied == 0 || through < sourceApplied {
		return 0, transition, false, schemainstall.ErrConflict
	}
	for next := sourceApplied + 1; next <= through; {
		entries, err := wal.Entries(next, through+1, 1<<20)
		if err != nil || len(entries) == 0 {
			return 0, transition, false, errors.Join(err, schemainstall.ErrConflict)
		}
		for _, entry := range entries {
			if entry.GetIndex() != next {
				return 0, transition, false, schemainstall.ErrConflict
			}
			next++
			if entry.GetType() != pb.EntryNormal {
				continue
			}
			_, data, splitErr := raftmodel.SplitEntryData(entry.GetData())
			if splitErr != nil {
				return 0, transition, false, errors.Join(splitErr, schemainstall.ErrConflict)
			}
			if !replicatedstate.IsSchemaTransition(data) {
				continue
			}
			transition, err = replicatedstate.OpenSchemaTransition(data)
			if err != nil {
				return 0, transition, false, errors.Join(err, schemainstall.ErrConflict)
			}
			if change != nil && !change.SameChange(transition) {
				continue
			}
			return entry.GetIndex(), transition, true, nil
		}
	}
	return 0, transition, false, nil
}

func validateRF3SchemaTransition(request schemainstall.Request, authorization schemainstall.Authorization, transition replicatedstate.SchemaTransitionView) error {
	from := transition.From
	group := raftmember.GroupKey{ClusterID: from.ClusterID, ClusterIncarnation: from.ClusterIncarnation,
		TopologyRecoveryEpoch: from.TopologyRecoveryEpoch, ShardIncarnation: from.ShardIncarnation, GroupID: from.GroupID}
	if authorization.Operation != request.Operation || group != request.Group ||
		from.AllocationGeneration != uint64(request.AllocationGeneration) ||
		transition.RequestDigest != request.Operation ||
		transition.AuthorizationDigest != schemainstall.AuthorizationDigest(authorization) ||
		from.SchemaGeneration != request.FromSchemaGeneration ||
		transition.FromManifest != request.FromRelationManifestDigest ||
		transition.ToSchemaGeneration != request.ToSchemaGeneration ||
		transition.ToManifest != request.ToRelationManifestDigest ||
		transition.ToApplyContract != request.ApplyContractDigest {
		return schemainstall.ErrConflict
	}
	return nil
}

// A drained N-1 activation remains as bounded lineage evidence while N is
// staged. Its target is the new request's exact source, so it is neither an
// in-flight N command nor a conflict and may be replaced by Persist below.
func rf3SchemaTransitionIsPredecessor(
	request schemainstall.Request, transition replicatedstate.SchemaTransitionView,
) bool {
	from := transition.From
	group := raftmember.GroupKey{ClusterID: from.ClusterID, ClusterIncarnation: from.ClusterIncarnation,
		TopologyRecoveryEpoch: from.TopologyRecoveryEpoch, ShardIncarnation: from.ShardIncarnation, GroupID: from.GroupID}
	return group == request.Group && from.AllocationGeneration == uint64(request.AllocationGeneration) &&
		transition.ToSchemaGeneration == request.FromSchemaGeneration &&
		transition.ToManifest == request.FromRelationManifestDigest
}

// A persisted command owns the membership and CAS witnesses chosen at staging.
// Never rebuild it from the now-advanced source machine after commit or replay.
func rf3SchemaActivationCommand(request schemainstall.Request, authorization schemainstall.Authorization,
	persisted replicatedstate.SchemaTransitionView, found bool, build func() ([]byte, error),
) ([]byte, error) {
	if found {
		if err := validateRF3SchemaTransition(request, authorization, persisted); err != nil {
			return nil, err
		}
		return bytes.Clone(persisted.Bytes()), nil
	}
	if build == nil {
		return nil, schemainstall.ErrConflict
	}
	command, err := build()
	if err != nil {
		return nil, err
	}
	transition, err := replicatedstate.OpenSchemaTransition(command)
	if err != nil {
		return nil, err
	}
	if err := validateRF3SchemaTransition(request, authorization, transition); err != nil {
		return nil, err
	}
	return command, nil
}

// A durable N+1 transition must not be proposed again merely because its
// target catalog has not yet been published. An uncertain proposal is settled
// against the same bytes through the serialized owner lane.
func settleRF3SchemaCommit(ctx context.Context, owners rf3SchemaOwner, group raftmember.GroupKey, command []byte) error {
	return settleRF3SchemaCommitWithAlias(ctx, owners, group, command, nil)
}

// settleRF3SchemaCommitAlias settles the one source-fenced error for which a
// replica-local activation command may differ from the committed RF3-wide
// command: its catalog CAS. The alias callback is an authenticated WAL proof;
// it is intentionally not consulted for ordinary uncommitted proposals.
func settleRF3SchemaCommitAlias(alias func() (bool, error), pending error) error {
	if alias == nil {
		return pending
	}
	committed, err := alias()
	if err != nil {
		return errors.Join(pending, err)
	}
	if !committed {
		return pending
	}
	return nil
}

func settleRF3SchemaCommitWithAlias(ctx context.Context, owners rf3SchemaOwner,
	group raftmember.GroupKey, command []byte, alias func() (bool, error),
) error {
	committed, err := owners.ObserveSchemaTransition(ctx, group, command)
	if err != nil {
		return err
	}
	if committed {
		return nil
	}
	serving, err := owners.Probe(ctx, group)
	if err != nil {
		if err == replicatedstate.ErrSchemaTransitionPending {
			return settleRF3SchemaCommitAlias(alias, err)
		}
		return err
	}
	if err = owners.ProposeSchemaTransition(ctx, serving.Fence(), command); err != nil {
		if err == replicatedstate.ErrSchemaTransitionPending {
			return settleRF3SchemaCommitAlias(alias, err)
		}
		if !errors.Is(err, raftservice.ErrOutcomeUnknown) && !errors.Is(err, raftmodel.ErrNotLeader) {
			return err
		}
	}
	return waitRF3SchemaCommit(ctx, owners, group, command, alias, serving.Status)
}

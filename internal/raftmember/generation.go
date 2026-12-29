package raftmember

import (
	"errors"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

// PrepareWALGeneration binds one live SQL retention preparation to the exact
// captured Raft cut. The caller must exclusively own wal and apply through the
// later publish/settle sequence; concurrent runtime work can only stale the
// candidate and is never silently incorporated.
func PrepareWALGeneration(
	wal *raftstore.Store,
	apply *clusterdriver.ReplicatedApply,
	preparation *clusterdriver.WALBasePreparation,
	key raftstore.Key,
) (*raftstore.GenerationBuilder, error) {
	if wal == nil || apply == nil || preparation == nil {
		return nil, ErrWALUnavailable
	}
	if err := validateGenerationApplyBinding(wal, apply); err != nil {
		return nil, err
	}
	if err := apply.ValidateWALBasePreparation(preparation); err != nil {
		return nil, err
	}
	input, err := preparation.GenerationInput()
	if err != nil {
		return nil, err
	}
	return wal.PrepareGeneration(input, key)
}

// PublishWALGeneration revalidates the exact live SQL retention witness before
// selecting builder's already-synced candidate. Success fences the source WAL;
// it does not reclaim the logical leaf until CommitGenerationSelection invokes
// the SQL apply claim as its durable settler.
func PublishWALGeneration(
	wal *raftstore.Store,
	apply *clusterdriver.ReplicatedApply,
	preparation *clusterdriver.WALBasePreparation,
	builder *raftstore.GenerationBuilder,
) error {
	if wal == nil || apply == nil || preparation == nil || builder == nil {
		return ErrWALUnavailable
	}
	if err := validateGenerationApplyBinding(wal, apply); err != nil {
		return err
	}
	return apply.PublishWALGenerationSelection(preparation, wal, builder)
}

func validateGenerationApplyBinding(
	wal *raftstore.Store,
	apply *clusterdriver.ReplicatedApply,
) error {
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return err
	}
	live, err := BindingFromWAL(wal, profile.Binding.Authority)
	if err != nil {
		return err
	}
	if live != profile.Binding {
		return ErrBindingMismatch
	}
	return nil
}

// OpenBoundSQLWithApplyForGenerationActivation is the sole restart path for a
// selected generation. Ordinary WAL inspection stays fenced, so this function
// first authenticates the pending activation, derives the unchanged immutable
// binding, and recovers the exact SQL apply owner needed by settlement.
func OpenBoundSQLWithApplyForGenerationActivation(
	path string,
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*sqldriver.Database, *clusterdriver.ReplicatedApply, error) {
	binding, bootstrap, err := pendingGenerationApplyPrerequisites(wal, authority)
	if err != nil {
		return nil, nil, err
	}
	options := clusterdriver.ReplicatedApplyOptions{
		MaxSessions: expectedApply.MaxSessions,
		RetryWindow: expectedApply.RetryWindow,
		TxnLimits:   expectedApply.TxnLimits,
		Placement:   expectedApply.Placement,
	}
	database, claim, err := openBoundSQLPair(
		path, binding, bootstrap, expectedSQL, expectedApply, options,
		clusterdriver.OpenReplicatedShardStoreWithApply, opening...,
	)
	if err != nil {
		return nil, nil, err
	}
	activation, err := wal.PendingGenerationActivation()
	if err == nil {
		err = claim.LatchGenerationActivation(activation)
	}
	if err != nil {
		closeErr := errors.Join(claim.Close(), database.Close())
		return nil, nil, errors.Join(err, closeErr)
	}
	return database, claim, nil
}

func pendingGenerationApplyPrerequisites(
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
) (clusterdriver.ReplicatedShardStoreBinding, *pb.Snapshot, error) {
	if wal == nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, ErrWALUnavailable
	}
	activation, err := wal.PendingGenerationActivation()
	if err != nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, errors.Join(
			ErrWALUnavailable, err,
		)
	}
	if wal.RecoveredTornCurrentSlot() || wal.RecoveredTornFamilySlot() {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, ErrWALQuarantined
	}
	identity := wal.Identity()
	binding := bindingFromIdentity(
		identity, wal.TopologyRecoveryEpoch(), authority,
	)
	bootstrap, err := replicatedstate.StaticBootstrapForSnapshot(activation.Snapshot)
	if err != nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, errors.Join(
			ErrWALUnavailable, err,
		)
	}
	return binding, bootstrap, nil
}

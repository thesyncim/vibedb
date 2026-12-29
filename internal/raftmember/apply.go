package raftmember

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

func openPreparedApplyWith(
	binding clusterdriver.ReplicatedShardStoreBinding,
	bootstrap *pb.Snapshot,
	database *clusterdriver.Database,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	options clusterdriver.ReplicatedApplyOptions,
) (*clusterdriver.ReplicatedApply, clusterdriver.ReplicatedApplyIdentity, error) {
	if database == nil {
		return nil, clusterdriver.ReplicatedApplyIdentity{}, ErrInvalidDatabase
	}
	if expectedSQL.Binding != binding {
		return nil, clusterdriver.ReplicatedApplyIdentity{}, ErrBindingMismatch
	}
	if _, err := database.RequireReplicatedShardStore(expectedSQL); err != nil {
		return nil, clusterdriver.ReplicatedApplyIdentity{}, err
	}
	return database.OpenReplicatedApply(expectedSQL, bootstrap, options)
}

func openBoundSQLPair(
	path string,
	binding clusterdriver.ReplicatedShardStoreBinding,
	bootstrap *pb.Snapshot,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	options clusterdriver.ReplicatedApplyOptions,
	open func(string, clusterdriver.ReplicatedShardStoreIdentity, clusterdriver.ReplicatedApplyIdentity, ...clusterdriver.ReplicatedOpenOptions) (*clusterdriver.Database, error),
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*clusterdriver.Database, *clusterdriver.ReplicatedApply, error) {
	if expectedSQL.Binding != binding {
		return nil, nil, ErrBindingMismatch
	}
	database, err := open(path, expectedSQL, expectedApply, opening...)
	if err != nil {
		return nil, nil, err
	}
	claim, actual, err := database.OpenReplicatedApply(expectedSQL, bootstrap, options)
	if err != nil || !actual.Equal(expectedApply) {
		if claim != nil {
			_ = claim.Close()
		}
		closeErr := database.Close()
		// A source-not-committed proof permits an ordinary reopen only after
		// this recovery handle closed cleanly. Never hide cleanup uncertainty
		// behind the otherwise retryable exact-cut sentinel.
		if closeErr != nil && errors.Is(err, clusterdriver.ErrSchemaSourceNotCommitted) {
			err = fmt.Errorf("%w: schema source cleanup: %v", ErrRuntimeOwnership, err)
		}
		if err == nil {
			err = sqldriver.ErrReplicatedApplyMismatch
		}
		return nil, nil, errors.Join(err, closeErr)
	}
	return database, claim, nil
}

// OpenPreparedApply activates or acquires trusted apply on an already-open,
// exactly bound SQL root. WAL health and the static bootstrap are read before
// the SQL catalog can be mutated. It does not mint an incarnation, construct a
// Node, or grant serving authority.
func OpenPreparedApply(
	wal *raftstore.Store,
	database *clusterdriver.Database,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	options clusterdriver.ReplicatedApplyOptions,
) (*clusterdriver.ReplicatedApply, clusterdriver.ReplicatedApplyIdentity, error) {
	binding, bootstrap, err := applyPrerequisites(wal, authority)
	if err != nil {
		return nil, clusterdriver.ReplicatedApplyIdentity{}, err
	}
	return openPreparedApplyWith(binding, bootstrap, database, expectedSQL, options)
}

// OpenPreparedNodeApply acquires trusted apply against one authenticated group
// in the node-wide log without constructing a Runtime or minting an
// incarnation.
func OpenPreparedNodeApply(
	group *raftstore.GroupView,
	database *clusterdriver.Database,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	options clusterdriver.ReplicatedApplyOptions,
) (*clusterdriver.ReplicatedApply, clusterdriver.ReplicatedApplyIdentity, error) {
	binding, bootstrap, err := nodeApplyPrerequisites(group, authority)
	if err != nil {
		return nil, clusterdriver.ReplicatedApplyIdentity{}, err
	}
	options.WALBacked = true
	return openPreparedApplyWith(binding, bootstrap, database, expectedSQL, options)
}

func snapshotBootstrap(
	base *pb.Snapshot, err error, readErr, recoverErr string,
) (*pb.Snapshot, error) {
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrWALUnavailable, readErr, err)
	}
	bootstrap, err := replicatedstate.StaticBootstrapForSnapshot(base)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrWALUnavailable, recoverErr, err)
	}
	return bootstrap, nil
}

func nodeApplyPrerequisites(
	group *raftstore.GroupView,
	authority clusterdriver.ReplicatedAuthorityProfile,
) (clusterdriver.ReplicatedShardStoreBinding, *pb.Snapshot, error) {
	binding, err := BindingFromNodeGroup(group, authority)
	if err != nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, err
	}
	base, err := group.Snapshot()
	bootstrap, err := snapshotBootstrap(base, err, "read node group checkpoint", "recover static bootstrap from node group checkpoint")
	if err != nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, err
	}
	return binding, bootstrap, nil
}

// OpenBoundSQLWithApply performs exact base+apply identity comparison before
// SQL namespace and transaction recovery, then acquires the opaque claim using
// the WAL's exact static bootstrap.
func OpenBoundSQLWithApply(
	path string,
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*clusterdriver.Database, *clusterdriver.ReplicatedApply, error) {
	return openBoundSQLWithApply(path, wal, authority, expectedSQL, expectedApply, clusterdriver.OpenReplicatedShardStoreWithApply, opening...)
}

// OpenBoundNodeSQLWithApply performs the ordinary exact restart of a SQL/apply
// pair whose Raft durability authority is one authenticated node-log group.
func OpenBoundNodeSQLWithApply(
	path string,
	group *raftstore.GroupView,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*clusterdriver.Database, *clusterdriver.ReplicatedApply, error) {
	return openBoundNodeSQLWithApply(
		path, group, authority, expectedSQL, expectedApply,
		clusterdriver.OpenReplicatedShardStoreWithApply, opening...,
	)
}

func openBoundNodeSQLWithApply(
	path string,
	group *raftstore.GroupView,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	open func(string, clusterdriver.ReplicatedShardStoreIdentity, clusterdriver.ReplicatedApplyIdentity, ...clusterdriver.ReplicatedOpenOptions) (*clusterdriver.Database, error),
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*clusterdriver.Database, *clusterdriver.ReplicatedApply, error) {
	binding, bootstrap, err := nodeApplyPrerequisites(group, authority)
	if err != nil {
		return nil, nil, err
	}
	return openBoundSQLPair(path, binding, bootstrap, expectedSQL, expectedApply, replicatedApplyOptions(expectedApply), open, opening...)
}

func replicatedApplyOptions(expected clusterdriver.ReplicatedApplyIdentity) clusterdriver.ReplicatedApplyOptions {
	return clusterdriver.ReplicatedApplyOptions{
		MaxSessions: expected.MaxSessions, RetryWindow: expected.RetryWindow,
		WALBacked: true,
		TxnLimits: expected.TxnLimits, Placement: expected.Placement,
		RequestLedgerCapacityBytes:       expected.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: expected.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          expected.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            expected.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       expected.RequestLedgerRangeIdentity,
	}
}

func openBoundSQLWithApply(
	path string,
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	open func(string, clusterdriver.ReplicatedShardStoreIdentity, clusterdriver.ReplicatedApplyIdentity, ...clusterdriver.ReplicatedOpenOptions) (*clusterdriver.Database, error),
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*clusterdriver.Database, *clusterdriver.ReplicatedApply, error) {
	binding, bootstrap, err := applyPrerequisites(wal, authority)
	if err != nil {
		return nil, nil, err
	}
	return openBoundSQLPair(path, binding, bootstrap, expectedSQL, expectedApply, replicatedApplyOptions(expectedApply), open, opening...)
}

// OpenBoundSQLWithApplyForSettlement resolves activation publication whose
// random hidden storage identity was not returned to its caller. The retained
// base identity and intended options are checked before SQL recovery; the
// returned full apply identity must be durably retained for exact future open.
func OpenBoundSQLWithApplyForSettlement(
	path string,
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	options clusterdriver.ReplicatedApplyOptions,
) (*clusterdriver.Database, *clusterdriver.ReplicatedApply, clusterdriver.ReplicatedApplyIdentity, error) {
	binding, bootstrap, err := applyPrerequisites(wal, authority)
	if err != nil {
		return nil, nil, clusterdriver.ReplicatedApplyIdentity{}, err
	}
	if expectedSQL.Binding != binding {
		return nil, nil, clusterdriver.ReplicatedApplyIdentity{}, ErrBindingMismatch
	}
	database, identity, err := clusterdriver.OpenReplicatedShardStoreWithApplyForSettlement(
		path, expectedSQL, options,
	)
	if err != nil {
		return nil, nil, clusterdriver.ReplicatedApplyIdentity{}, err
	}
	claim, actual, err := database.OpenReplicatedApply(expectedSQL, bootstrap, options)
	if err != nil || !actual.Equal(identity) {
		if claim != nil {
			_ = claim.Close()
		}
		closeErr := database.Close()
		if err == nil {
			err = sqldriver.ErrReplicatedApplyMismatch
		}
		return nil, nil, clusterdriver.ReplicatedApplyIdentity{}, errors.Join(err, closeErr)
	}
	return database, claim, identity, nil
}

// OpenBoundNodeSQLWithApplyForSettlement resolves the same post-catalog crash
// window as OpenBoundSQLWithApplyForSettlement without constructing a legacy
// per-group WAL owner.

func applyPrerequisites(
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
) (clusterdriver.ReplicatedShardStoreBinding, *pb.Snapshot, error) {
	binding, err := BindingFromWAL(wal, authority)
	if err != nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, err
	}
	base, err := wal.Snapshot()
	bootstrap, err := snapshotBootstrap(base, err, "read snapshot base", "recover static bootstrap from snapshot base")
	if err != nil {
		return clusterdriver.ReplicatedShardStoreBinding{}, nil, err
	}
	return binding, bootstrap, nil
}

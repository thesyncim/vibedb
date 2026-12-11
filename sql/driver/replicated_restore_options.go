package driver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// The ledger budget/range participates in the replicated apply contract, so
// snapshot preparation and every recovery constructor must retain it exactly.
func replicatedSnapshotLedgerOptions(identity ReplicatedApplyIdentity, options replicatedstate.Options) replicatedstate.Options {
	options.RequestLedgerCapacityBytes = identity.RequestLedgerCapacityBytes
	options.RequestLedgerCleanupReserveBytes = identity.RequestLedgerCleanupReserveBytes
	options.RequestLedgerRange = replicatedstate.RequestLedgerRange{
		Start:    requestledger.LedgerHome(identity.RequestLedgerRangeStart),
		End:      requestledger.LedgerHome(identity.RequestLedgerRangeEnd),
		Identity: requestledger.Digest(identity.RequestLedgerRangeIdentity),
	}
	return options
}

// servingMachineOptions is the configuration every serving state machine of
// this claim shares, however the claim was minted: opened from disk, activated
// from a split child, installed from a snapshot, or restored. A split-capture
// activation is a replicated command, so a serving machine without the capture
// factory fails the moment it applies one; no minting path may omit it.
func (a *ReplicatedApply) servingMachineOptions(base ReplicatedShardStoreIdentity) replicatedstate.Options {
	core, identity := a.database, a.identity
	var captureTarget replicatedstate.TransitionCaptureTarget
	if core.replicatedCaptureCollection != nil {
		captureTarget = replicatedstate.TransitionCaptureTarget{
			Name:       replicatedstate.TransitionCaptureCollectionName,
			Collection: core.replicatedCaptureCollection,
		}
	}
	return replicatedSnapshotLedgerOptions(identity, replicatedstate.Options{
		TxnLimits: identity.TxnLimits, MaxSessions: identity.MaxSessions,
		RetryWindow: identity.RetryWindow, CheckpointGroup: core.checkpointGroup,
		TransitionCaptureTarget:  captureTarget,
		TransitionCaptureFactory: a.splitCaptureFactory(base),
		SplitCaptureHeader:       rangesplit.RecognizesSourceCaptureHeader,
	})
}

// splitCaptureFactory rebuilds the source capture a committed activation
// names. The machine owns which capture is attached.
func (a *ReplicatedApply) splitCaptureFactory(
	base ReplicatedShardStoreIdentity,
) func(replicatedstate.SplitCaptureActivation) (replicatedstate.TransitionCapture, error) {
	base = base.Clone()
	return func(activation replicatedstate.SplitCaptureActivation) (replicatedstate.TransitionCapture, error) {
		partitioner, err := rangesplit.OpenPortablePartitioner(activation.Command.Spec)
		if err != nil || partitioner.Digest() != activation.Command.PartitionerDigest {
			return nil, errors.Join(err, replicatedstate.ErrSplitCaptureActivation)
		}
		if err := validateReplicatedSplitRelations(
			base, partitioner, replicatedstate.ErrSplitCaptureActivation,
		); err != nil {
			return nil, err
		}
		captureCollection, err := a.database.ensureReplicatedCaptureStorageLocked()
		if err != nil {
			return nil, errors.Join(err, replicatedstate.ErrSplitCaptureActivation)
		}
		capture, err := rangesplit.NewSourceCapture(
			partitioner, replicatedstate.TransitionCaptureCollectionName,
			captureCollection,
		)
		if err != nil {
			return nil, err
		}
		return capture, nil
	}
}

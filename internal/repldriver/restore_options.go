package repldriver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// ApplySnapshotLedgerOptions retains the exact request-ledger budget and range
// contract across snapshot preparation and every recovery constructor.
func ApplySnapshotLedgerOptions(contract SnapshotLedgerContract, options replicatedstate.Options) replicatedstate.Options {
	options.RequestLedgerCapacityBytes = contract.CapacityBytes
	options.RequestLedgerCleanupReserveBytes = contract.CleanupReserveBytes
	options.RequestLedgerRange = replicatedstate.RequestLedgerRange{
		Start:    requestledger.LedgerHome(contract.RangeStart),
		End:      requestledger.LedgerHome(contract.RangeEnd),
		Identity: requestledger.Digest(contract.RangeIdentity),
	}
	return options
}

// BuildServingMachineOptions returns the shared replicatedstate.Options used
// by every serving state machine minting path (disk open, split child
// activation, snapshot install, and restore).
func BuildServingMachineOptions(host SplitCaptureHost, spec ServingMachineSpec) replicatedstate.Options {
	var captureTarget replicatedstate.TransitionCaptureTarget
	if capture := host.CaptureTable(); capture != nil {
		captureTarget = replicatedstate.TransitionCaptureTarget{
			Name:  replicatedstate.TransitionCaptureTableName,
			Table: capture,
		}
	}
	return ApplySnapshotLedgerOptions(spec.Ledger, replicatedstate.Options{
		TxnLimits:                spec.TxnLimits,
		MaxSessions:              spec.MaxSessions,
		RetryWindow:              spec.RetryWindow,
		CheckpointGroup:          host.CheckpointGroup(),
		TransitionCaptureTarget:  captureTarget,
		TransitionCaptureFactory: BuildSplitCaptureFactory(host),
		SplitCaptureHeader:       rangesplit.RecognizesSourceCaptureHeader,
		RelationStorage:          host.RelationStorage(),
	})
}

// BuildSplitCaptureFactory returns a factory that rebuilds the source capture
// named by a committed split-capture activation command.
func BuildSplitCaptureFactory(
	host SplitCaptureHost,
) func(replicatedstate.SplitCaptureActivation) (replicatedstate.TransitionCapture, error) {
	return func(activation replicatedstate.SplitCaptureActivation) (replicatedstate.TransitionCapture, error) {
		partitioner, err := rangesplit.OpenPortablePartitioner(activation.Command.Spec)
		if err != nil || partitioner.Digest() != activation.Command.PartitionerDigest {
			return nil, errors.Join(err, replicatedstate.ErrSplitCaptureActivation)
		}
		if err := host.ValidateSplitRelations(partitioner, replicatedstate.ErrSplitCaptureActivation); err != nil {
			return nil, err
		}
		captureTable, err := host.EnsureCaptureTable()
		if err != nil {
			return nil, errors.Join(err, replicatedstate.ErrSplitCaptureActivation)
		}
		capture, err := rangesplit.NewSourceCapture(
			partitioner, replicatedstate.TransitionCaptureTableName,
			captureTable,
		)
		if err != nil {
			return nil, err
		}
		return capture, nil
	}
}

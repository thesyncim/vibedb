//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/store/durable"
)

func (d *database) replicatedApplyPath(meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	conv := toReplApplyMeta(*meta)
	return replapply.ApplyPath(d.dataDir, &conv)
}

func (d *database) replicatedCapturePath(meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	conv := toReplApplyMeta(*meta)
	return replapply.CapturePath(d.dataDir, &conv)
}

func replicatedApplySystemLimits(retryWindow uint16) ReplicatedShardStoreLimits {
	return fromReplLimits(replapply.ApplySystemLimits(retryWindow))
}

func replicatedApplySystemLimitsForLedger(retryWindow uint16, ledger bool, transactionDocuments ...int) ReplicatedShardStoreLimits {
	return fromReplLimits(replapply.ApplySystemLimitsForLedger(retryWindow, ledger, transactionDocuments...))
}

func replicatedApplyTransactionSystemLimits(
	identity ReplicatedShardStoreIdentity, retryWindow uint16, ledger bool, transactionDocuments int,
) ReplicatedShardStoreLimits {
	return fromReplLimits(replapply.ApplyTransactionSystemLimits(toReplStoreIdentity(identity), retryWindow, ledger, transactionDocuments))
}

func replicatedApplyDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	return replapply.ApplyDurableOptions(toReplLimits(limits))
}

func replicatedCaptureLimits() (ReplicatedShardStoreLimits, error) {
	limits, err := replapply.CaptureLimits(ErrReplicatedApplyMismatch)
	return fromReplLimits(limits), err
}

func replicatedCaptureDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	return replapply.CaptureDurableOptions(toReplLimits(limits))
}

func replicatedCaptureWALBackedDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	return replapply.CaptureWALBackedDurableOptions(toReplLimits(limits))
}

// ReplicatedApplyTransactionByteFloor returns the exact frozen transaction byte
// ceiling required to admit one worst-case base/index apply together with its
// source-split capture record and replicated system state.
func ReplicatedApplyTransactionByteFloor(
	identity ReplicatedShardStoreIdentity,
	retryWindow uint16,
) (int64, error) {
	return replicatedApplyTransactionByteFloor(identity, retryWindow, false)
}

func replicatedApplyTransactionByteFloor(
	identity ReplicatedShardStoreIdentity,
	retryWindow uint16,
	ledger bool,
	transactionDocuments ...int,
) (int64, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return 0, ErrReplicatedApplyMismatch
	}
	return replapply.ApplyTransactionByteFloor(
		toReplStoreIdentity(identity), retryWindow, ledger,
		defaultDriverTxnLimits().MaxDocuments, ErrReplicatedApplyMismatch,
		transactionDocuments...,
	)
}

func validateReplicatedApplyTable(
	collection *durable.Table,
	limits ReplicatedShardStoreLimits,
	sidecars ReplicatedApplySidecarProfile,
) error {
	return replapply.ValidateApplyTable(collection, toReplLimits(limits), sidecars, ErrReplicatedApplyMismatch)
}

func (d *database) prepareReplicatedApplyStorageLocked(
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
) (ReplicatedApplyIdentity, error) {
	var custom func() (bool, error)
	if persist != nil {
		custom = func() (bool, error) { return persist(d) }
	}
	id, err := replapply.PrepareApplyStorage(d.replStorageHost(), toReplStoreIdentity(expected), options, custom)
	return fromReplApplyIdentity(id), err
}

func (d *database) ensureReplicatedCaptureStorageLocked() (*durable.Table, error) {
	return replapply.EnsureCaptureStorage(d.replStorageHost())
}

func (d *database) adoptReplicatedApplyTable(collection *durable.Table) error {
	if d != nil && d.adoptTable != nil {
		return d.adoptTable(collection)
	}
	return d.txnLog.AdoptTable(collection)
}

func (d *database) detachReplicatedApplyTable(collection *durable.Table) error {
	if d != nil && d.detachTable != nil {
		return d.detachTable(collection)
	}
	return d.txnLog.DetachTable(collection)
}

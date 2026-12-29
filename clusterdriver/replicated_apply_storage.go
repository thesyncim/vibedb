package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func replicatedApplyPath(d sqldriver.DriverHost, meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	conv := toReplApplyMeta(*meta)
	return replapply.ApplyPath(d.DataDir(), &conv)
}

func replicatedCapturePath(d sqldriver.DriverHost, meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	conv := toReplApplyMeta(*meta)
	return replapply.CapturePath(d.DataDir(), &conv)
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
		sqldriver.DefaultDriverTxnLimits().MaxDocuments, ErrReplicatedApplyMismatch,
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

func prepareReplicatedApplyStorageLocked(
	d sqldriver.DriverStoreOps,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	persist func(sqldriver.DriverStoreOps) (bool, error),
) (ReplicatedApplyIdentity, error) {
	var custom func() (bool, error)
	if persist != nil {
		custom = func() (bool, error) { return persist(d) }
	}
	id, err := replapply.PrepareApplyStorage(newReplStorageHost(d), toReplStoreIdentity(expected), options, custom)
	return fromReplApplyIdentity(id), err
}

func ensureReplicatedCaptureStorageLocked(d sqldriver.DriverStoreOps) (*durable.Table, error) {
	return replapply.EnsureCaptureStorage(newReplStorageHost(d))
}

func adoptReplicatedApplyTable(d sqldriver.DriverHost, collection *durable.Table) error {
	// TODO(seam): DriverHost does not expose custom adoptTable/detachTable hooks used in tests.
	return d.TxnLog().AdoptTable(collection)
}

func detachReplicatedApplyTable(d sqldriver.DriverHost, collection *durable.Table) error {
	// TODO(seam): DriverHost does not expose custom adoptTable/detachTable hooks used in tests.
	return d.TxnLog().DetachTable(collection)
}

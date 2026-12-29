//go:build !norepl

package driver

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

func (d *database) replicatedApplyPath(meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	return filepath.Join(d.dataDir, meta.Storage+".vjc")
}

func (d *database) replicatedCapturePath(meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	return filepath.Join(d.dataDir, meta.CaptureStorage+".vjc")
}

func replicatedApplySystemLimits(retryWindow uint16) ReplicatedShardStoreLimits {
	return replicatedApplySystemLimitsForLedger(retryWindow, false)
}

func replicatedApplySystemLimitsForLedger(retryWindow uint16, ledger bool, transactionDocuments ...int) ReplicatedShardStoreLimits {
	required, ok := replicatedstate.RequiredSystemTableLimits(retryWindow, ledger)
	if len(transactionDocuments) == 1 {
		required, ok = replicatedstate.RequiredTransactionSystemTableLimits(retryWindow, ledger, transactionDocuments[0])
	} else if len(transactionDocuments) != 0 {
		return ReplicatedShardStoreLimits{}
	}
	if !ok {
		return ReplicatedShardStoreLimits{}
	}
	return ReplicatedShardStoreLimits{
		MaxKeyBytes: required.MaxKeyBytes, MaxDocumentBytes: required.MaxDocumentBytes,
		MaxBatchDocuments: required.MaxDistinctMutations,
		MaxBatchBytes:     required.MaxBatchBytes,
	}
}

func replicatedApplyTransactionSystemLimits(
	identity ReplicatedShardStoreIdentity, retryWindow uint16, ledger bool, transactionDocuments int,
) ReplicatedShardStoreLimits {
	documents := 0
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		documents += identity.Relations[ordinal].Limits.MaxBatchDocuments
	}
	// The system participant stores one intent per distinct relation key,
	// one packed row per relation, two controls, a coordinator payload, an
	// initial manifest pack, and state. Do not reserve unrelated tables'
	// transaction slots in every hidden table.
	documents += int(identity.RelationCount) + distributedtxn.MaxManifestSegmentsPerCommand + 4
	minimum, ok := replicatedstate.RequiredSystemTableLimits(retryWindow, ledger)
	if !ok {
		return ReplicatedShardStoreLimits{}
	}
	documents = min(transactionDocuments, max(documents, minimum.MaxDistinctMutations))
	return replicatedApplySystemLimitsForLedger(retryWindow, ledger, documents)
}

func replicatedApplyDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	sidecars := canonicalReplicatedApplySidecarsForLimits(limits)
	options := durable.Options{
		Durability:                 durable.DurabilitySync,
		OpaqueValues:               true,
		MaxKeyBytes:                limits.MaxKeyBytes,
		MaxDocumentBytes:           limits.MaxDocumentBytes,
		MaxBatchDocuments:          limits.MaxBatchDocuments,
		MaxBatchBytes:              limits.MaxBatchBytes,
		SealedRecoveryJournalBytes: sidecars.SystemRecoveryJournalBytes,
		PortableSealedCapacity:     true,
	}
	// Large configured retry windows can retain more cleanup keys than the
	// default 64 MiB cache admits. Derive only the exact dirty-transaction
	// minimum, without changing any frozen document or journal limits. This
	// preflight is cold construction work, never a per-command adjustment.
	var residency *durable.ResidentCapacityError
	if _, err := durable.NormalizeOptions(options); errors.As(err, &residency) && residency.Required <= math.MaxInt64 {
		options.ResidentBytes = int64(residency.Required)
	}
	return options
}

// replicatedCaptureLimits sizes the hidden split-capture table for the
// worst-case record of any relation set a replicated shard store can carry.
// The limits are frozen in the apply identity at first activation, a schema
// successor may add global-index relations, and a multi-relation split
// captures every relation a command mutates in one record. The bound therefore
// uses the per-relation replicated maxima over the largest relation bundle and
// never the store's current relation set.
func replicatedCaptureLimits() (ReplicatedShardStoreLimits, error) {
	maximum, err := rangesplit.MaximumBundleSourceCaptureRecordBytes(
		replication.MaxRelationsPerBundle*replicatedMaxDistinctMutations,
		replicatedMaxKeyBytes, replicatedMaxDocumentBytes, replication.MaxCommandBytes,
	)
	if err != nil || maximum > math.MaxInt-8 {
		return ReplicatedShardStoreLimits{}, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	return ReplicatedShardStoreLimits{
		MaxKeyBytes: 8, MaxDocumentBytes: maximum,
		MaxBatchDocuments: 1, MaxBatchBytes: maximum + 8,
	}, nil
}

func replicatedCaptureDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	options := durable.Options{
		Durability:                 durable.DurabilitySync,
		OpaqueValues:               true,
		MaxKeyBytes:                limits.MaxKeyBytes,
		MaxDocumentBytes:           limits.MaxDocumentBytes,
		MaxBatchDocuments:          limits.MaxBatchDocuments,
		MaxBatchBytes:              limits.MaxBatchBytes,
		SealedRecoveryJournalBytes: replicatedCaptureRecoveryJournalBytes(limits),
		PortableSealedCapacity:     true,
		ReadConcurrency:            1,
		PrefetchQueue:              4,
		ReadQueueDepth:             4,
		MaxSnapshotLeases:          16,
		MaxRetiredExtents:          4096,
	}
	options.ResidentBytes = replicatedCaptureResidentBytes(options)
	return options
}

func replicatedCaptureWALBackedDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	options := replicatedCaptureDurableOptions(limits)
	options.Durability = durable.DurabilityBufferedVisible
	options.SealedRecoveryJournalBytes = 0
	options.PortableSealedCapacity = false
	options.ResidentBytes = replicatedCaptureResidentBytes(options)
	return options
}

func replicatedCaptureResidentBytes(options durable.Options) int64 {
	probe := options
	probe.ResidentBytes = 1
	var residency *durable.ResidentCapacityError
	if _, err := durable.NormalizeOptions(probe); errors.As(err, &residency) &&
		residency.Required > 0 && residency.Required <= math.MaxInt64-(512<<10) {
		return int64(residency.Required) + (512 << 10)
	}
	return 0
}

// ReplicatedApplyTransactionByteFloor returns the exact frozen transaction
// byte ceiling required to admit one worst-case base/index apply together with
// its source-split capture record and replicated system state. Operators use
// this before first activation; the retained identity cannot grow the limit on
// a later split attempt. This preparation helper describes data-only apply;
// OpenReplicatedApply additionally checks the larger exact control-record floor
// when the supplied options enable a request ledger.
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
	if retryWindow == 0 || retryWindow > replicatedstate.MaxSessionRetryWindow ||
		validateReplicatedShardStoreIdentity(identity) != nil {
		return 0, ErrReplicatedApplyMismatch
	}
	relationBytes := int64(0)
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		limit := int64(identity.Relations[ordinal].Limits.MaxBatchBytes)
		if limit <= 0 || relationBytes > math.MaxInt64-limit {
			return 0, ErrReplicatedApplyMismatch
		}
		relationBytes = min(int64(replication.MaxCommandBytes), relationBytes+limit)
	}
	documents := max(defaultDriverTxnLimits().MaxDocuments, 4*replicatedMaxDistinctMutations)
	if len(transactionDocuments) == 1 {
		documents = transactionDocuments[0]
	} else if len(transactionDocuments) != 0 {
		return 0, ErrReplicatedApplyMismatch
	}
	systemBytes := int64(replicatedApplyTransactionSystemLimits(identity, retryWindow, ledger, documents).MaxBatchBytes)
	capture, err := replicatedCaptureLimits()
	if err != nil || systemBytes <= 0 || capture.MaxBatchBytes <= 0 ||
		relationBytes > math.MaxInt64-systemBytes ||
		relationBytes+systemBytes > math.MaxInt64-int64(capture.MaxBatchBytes) {
		return 0, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	return relationBytes + systemBytes + int64(capture.MaxBatchBytes), nil
}

func validateReplicatedApplyTable(
	collection *durable.Table,
	limits ReplicatedShardStoreLimits,
	sidecars ReplicatedApplySidecarProfile,
) error {
	if collection == nil || !collection.HasOpaqueValues() ||
		collection.HasSchema() || collection.HasIndexes() || collection.HasTinIndexes() ||
		!collection.HasSynchronousDurability() || !collection.SupportsUpdate() ||
		collection.MaxKeyBytes() != limits.MaxKeyBytes ||
		collection.MaxDocumentBytes() != limits.MaxDocumentBytes ||
		collection.MaxBatchDocuments() != limits.MaxBatchDocuments ||
		collection.MaxBatchBytes() != limits.MaxBatchBytes ||
		collection.SealedRecoveryJournalBytes() != sidecars.SystemRecoveryJournalBytes {
		return fmt.Errorf("%w: hidden table profile", ErrReplicatedApplyMismatch)
	}
	return nil
}

// prepareReplicatedApplyStorageLocked makes the hidden target and its
// descriptor durable, or validates the exact already-published target.
// The caller owns database.mu and is responsible for deciding whether a
// non-empty user table is legal before calling this common publication
// boundary.
func (d *database) prepareReplicatedApplyStorageLocked(
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
) (ReplicatedApplyIdentity, error) {
	if apply := d.catalog.getReplicatedApply(); apply != nil {
		if !apply.matchesOptions(expected, options) {
			return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
		}
		identity := apply.identity()
		if d.getReplicatedApplyTable() == nil {
			return identity, fmt.Errorf(
				"%w: hidden table is not open", ErrReplicatedApplyMismatch,
			)
		}
		return identity, nil
	}

	// A prior definite descriptor failure may have retained an unpublished
	// candidate because detaching it from the transaction log could not yet
	// complete. Retry ownership discharge and cleanup before allocating a new
	// identity; never overwrite the only pointers to a still-registered store.
	if d.getReplicatedApplyTable() != nil || d.getReplicatedApplyFile() != nil ||
		d.getReplicatedCaptureTable() != nil || d.getReplicatedCaptureFile() != nil {
		applyTable, applyFile := d.getReplicatedApplyTable(), d.getReplicatedApplyFile()
		captureTable, captureFile := d.getReplicatedCaptureTable(), d.getReplicatedCaptureFile()
		if applyTable == nil || applyFile == nil ||
			(captureTable != nil) != (captureFile != nil) {
			return ReplicatedApplyIdentity{}, errors.New(
				"vibedb: incomplete unpublished replicated apply ownership",
			)
		}
		detachErr := d.detachReplicatedApplyTable(applyTable)
		if captureTable != nil {
			detachErr = errors.Join(detachErr, d.detachReplicatedApplyTable(captureTable))
		}
		if detachErr != nil {
			return ReplicatedApplyIdentity{}, fmt.Errorf(
				"vibedb: retry unpublished replicated apply detach: %w", detachErr,
			)
		}
		path := applyFile.Name()
		cleanupErr := d.discardUnpublishedStorageLocked(
			applyTable, applyFile, path,
		)
		if captureTable != nil {
			capturePath := captureFile.Name()
			cleanupErr = errors.Join(cleanupErr, d.discardUnpublishedStorageLocked(
				captureTable, captureFile, capturePath,
			))
		}
		d.setReplicatedApplyTable(nil)
		d.setReplicatedApplyFile(nil)
		d.setReplicatedCaptureTable(nil)
		d.setReplicatedCaptureFile(nil)
		if cleanupErr != nil {
			return ReplicatedApplyIdentity{}, fmt.Errorf(
				"vibedb: retry unpublished replicated apply cleanup: %w", cleanupErr,
			)
		}
	}
	// Generic detach recycles txn.vtm after discharging its conditional window.
	// That clean recycle retains a nonzero monotonic BaseSequence. Reset it before
	// publishing a new apply identity: the SQL descriptor is durable before the
	// checkpoint certificate, and recovery must be able to distinguish that
	// legitimate activation seam from deletion of an already-live certificate.
	if err := d.txnLog.ResetDischargedForCheckpointGroupActivation(); err != nil {
		return ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: prepare replicated checkpoint activation baseline: %w", err,
		)
	}

	reserved := d.catalog.getReplicatedChildApply()
	if reserved != nil && !reserved.matchesOptions(expected, options) {
		return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	identity, err := d.createReplicatedApplyStorageLocked(expected, options, reserved)
	if err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	if reserved != nil && !identity.Equal(reserved.identity()) {
		return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	previousPending := d.catalogWritePending
	stored := replicatedApplyMetaFromIdentity(identity)
	d.catalog.setReplicatedApply(&stored)
	d.catalog.setReplicatedChildApply(nil)
	d.catalogWritePending = true
	var published bool
	if persist != nil {
		published, err = persist(d)
	} else {
		published, err = d.persistCatalogLocked()
	}
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err == nil {
		return identity, nil
	}
	publicationErr := fmt.Errorf("vibedb: publish replicated apply descriptor: %w", err)
	if published || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		d.catalogWritePending = !published
		return identity, publicationErr
	}
	d.catalog.setReplicatedApply(nil)
	if reserved != nil {
		owned := *reserved
		d.catalog.setReplicatedChildApply(&owned)
	}
	d.catalogWritePending = previousPending
	path := d.replicatedApplyPath(&stored)
	applyTable, applyFile := d.getReplicatedApplyTable(), d.getReplicatedApplyFile()
	captureTable, captureFile := d.getReplicatedCaptureTable(), d.getReplicatedCaptureFile()
	detachErr := d.detachReplicatedApplyTable(applyTable)
	if captureTable != nil {
		detachErr = errors.Join(detachErr, d.detachReplicatedApplyTable(captureTable))
	}
	if detachErr != nil {
		// Keep the unpublished candidate owned by the database. Closing or
		// unlinking it while the transaction log still names the handle would
		// leave stale catalog scope; the detach failure already makes retry unsafe.
		return ReplicatedApplyIdentity{}, errors.Join(
			publicationErr,
			fmt.Errorf(
				"vibedb: detach unpublished replicated apply storage: %w", detachErr,
			),
		)
	}
	cleanupErr := d.discardUnpublishedStorageLocked(
		applyTable, applyFile, path,
	)
	if captureTable != nil {
		capturePath := d.replicatedCapturePath(&stored)
		cleanupErr = errors.Join(cleanupErr, d.discardUnpublishedStorageLocked(
			captureTable, captureFile, capturePath,
		))
	}
	d.setReplicatedApplyTable(nil)
	d.setReplicatedApplyFile(nil)
	d.setReplicatedCaptureTable(nil)
	d.setReplicatedCaptureFile(nil)
	return ReplicatedApplyIdentity{}, errors.Join(publicationErr, cleanupErr)
}

func (d *database) createReplicatedApplyStorageLocked(
	base ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	reserved *replicatedApplyMeta,
) (ReplicatedApplyIdentity, error) {
	if err := d.checkRetirementCapacityLocked(2); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	if err := d.ensureDataDir(); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	var storage, captureStorage string
	if reserved != nil {
		storage, captureStorage = reserved.Storage, reserved.CaptureStorage
		if reserved.validate(&base) != nil ||
			!reserved.matchesOptions(base, options) {
			return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
		}
	} else {
		var err error
		storage, err = d.newStorageIdentityLocked()
		if err != nil {
			return ReplicatedApplyIdentity{}, err
		}
		captureStorage, err = d.newStorageIdentityLocked()
		if err != nil || captureStorage == storage {
			return ReplicatedApplyIdentity{}, errors.Join(err, ErrReplicatedApplyMismatch)
		}
	}
	meta := newReplicatedApplyMeta(base, storage, captureStorage, options)
	path := d.replicatedApplyPath(&meta)
	file, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(path)+".tmp-",
	)
	if err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	tmpPath := file.Name()
	collection, err := durable.Create(file, replicatedApplyDurableOptions(meta.SystemLimits))
	if err != nil {
		return ReplicatedApplyIdentity{}, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, replicatedApplyDurableOptions(meta.SystemLimits),
	)
	if err != nil {
		return ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: publish replicated apply storage: %w", err,
		)
	}
	if err := validateReplicatedApplyTable(
		collection, meta.SystemLimits, meta.Sidecars,
	); err != nil {
		return ReplicatedApplyIdentity{}, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, path))
	}
	if err = d.adoptReplicatedApplyTable(collection); err != nil {
		return ReplicatedApplyIdentity{}, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, path))
	}
	d.setReplicatedApplyFile(file)
	d.setReplicatedApplyTable(collection)
	return meta.identity(), nil
}

// ensureReplicatedCaptureStorageLocked lazily creates, publishes, and attaches
// the hidden split/schema capture table on first capture activation or
// non-empty capture snapshot receive. Shards that never split or run online
// schema capture avoid allocating capture files, FDs, goroutines, and cache
// budget altogether. Caller holds d.mu.Lock().
func (d *database) ensureReplicatedCaptureStorageLocked() (*durable.Table, error) {
	if d == nil || d.closed {
		return nil, ErrDatabaseClosed
	}
	if capture := d.getReplicatedCaptureTable(); capture != nil {
		return capture, nil
	}
	meta := d.catalog.getReplicatedApply()
	if meta == nil || d.txnLog == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	if err := d.checkRetirementCapacityLocked(1); err != nil {
		return nil, err
	}
	if err := d.ensureDataDir(); err != nil {
		return nil, err
	}
	walBacked := d.checkpointGroup != nil && d.checkpointGroup.IsWALBacked()
	opts := replicatedCaptureDurableOptions(meta.CaptureLimits)
	if walBacked {
		opts = replicatedCaptureWALBackedDurableOptions(meta.CaptureLimits)
	}
	capturePath := d.replicatedCapturePath(meta)
	if d.checkpointGroup != nil {
		captureFile, capture, err := d.checkpointGroup.CreateAndAddMember(
			replicatedstate.TransitionCaptureTableName,
			capturePath,
			opts,
		)
		if err != nil {
			return nil, fmt.Errorf("vibedb: create replicated capture storage: %w", err)
		}
		d.setReplicatedCaptureFile(captureFile)
		d.setReplicatedCaptureTable(capture)
		return capture, nil
	}
	captureFile, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(capturePath)+".tmp-",
	)
	if err != nil {
		return nil, err
	}
	captureTemp := captureFile.Name()
	capture, err := durable.Create(captureFile, opts)
	if err != nil {
		return nil, errors.Join(err,
			d.discardUnpublishedStorageLocked(capture, captureFile, captureTemp))
	}
	captureFile, capture, err = d.publishTableStorageLocked(
		captureTemp, capturePath, captureFile, capture, opts,
	)
	if err != nil {
		return nil, fmt.Errorf("vibedb: publish replicated capture storage: %w", err)
	}
	if err := d.adoptReplicatedApplyTable(capture); err != nil {
		return nil, errors.Join(err,
			d.discardUnpublishedStorageLocked(capture, captureFile, capturePath))
	}
	d.setReplicatedCaptureFile(captureFile)
	d.setReplicatedCaptureTable(capture)
	return capture, nil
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

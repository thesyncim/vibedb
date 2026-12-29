package replapply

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

// ApplyPath returns the hidden apply table file path under dataDir.
func ApplyPath(dataDir string, meta *ApplyMeta) string {
	if dataDir == "" || meta == nil {
		return ""
	}
	return filepath.Join(dataDir, meta.Storage+".vjc")
}

// CapturePath returns the hidden capture table file path under dataDir.
func CapturePath(dataDir string, meta *ApplyMeta) string {
	if dataDir == "" || meta == nil {
		return ""
	}
	return filepath.Join(dataDir, meta.CaptureStorage+".vjc")
}

// ApplySystemLimits returns the system table limits for retryWindow.
func ApplySystemLimits(retryWindow uint16) Limits {
	return ApplySystemLimitsForLedger(retryWindow, false)
}

// ApplySystemLimitsForLedger returns system table limits for retryWindow and
// optional request-ledger mode and transaction document override.
func ApplySystemLimitsForLedger(retryWindow uint16, ledger bool, transactionDocuments ...int) Limits {
	required, ok := replicatedstate.RequiredSystemTableLimits(retryWindow, ledger)
	if len(transactionDocuments) == 1 {
		required, ok = replicatedstate.RequiredTransactionSystemTableLimits(retryWindow, ledger, transactionDocuments[0])
	} else if len(transactionDocuments) != 0 {
		return Limits{}
	}
	if !ok {
		return Limits{}
	}
	return Limits{
		MaxKeyBytes:       required.MaxKeyBytes,
		MaxDocumentBytes:  required.MaxDocumentBytes,
		MaxBatchDocuments: required.MaxDistinctMutations,
		MaxBatchBytes:     required.MaxBatchBytes,
	}
}

// ApplyTransactionSystemLimits returns the minimum transaction-capable system
// table limits for identity.
func ApplyTransactionSystemLimits(
	identity StoreIdentity, retryWindow uint16, ledger bool, transactionDocuments int,
) Limits {
	documents := 0
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		documents += identity.Relations[ordinal].Limits.MaxBatchDocuments
	}
	documents += int(identity.RelationCount) + distributedtxn.MaxManifestSegmentsPerCommand + 4
	minimum, ok := replicatedstate.RequiredSystemTableLimits(retryWindow, ledger)
	if !ok {
		return Limits{}
	}
	documents = min(transactionDocuments, max(documents, minimum.MaxDistinctMutations))
	return ApplySystemLimitsForLedger(retryWindow, ledger, documents)
}

// ApplyDurableOptions returns durable.Options for the hidden system table.
func ApplyDurableOptions(limits Limits) durable.Options {
	sidecars := CanonicalApplySidecarsForLimits(limits)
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
	var residency *durable.ResidentCapacityError
	if _, err := durable.NormalizeOptions(options); errors.As(err, &residency) && residency.Required <= math.MaxInt64 {
		options.ResidentBytes = int64(residency.Required)
	}
	return options
}

// CaptureLimits sizes the hidden split-capture table for the worst-case record
// of any relation bundle.
func CaptureLimits(errMismatch error) (Limits, error) {
	maximum, err := rangesplit.MaximumBundleSourceCaptureRecordBytes(
		replication.MaxRelationsPerBundle*MaxDistinctMutations,
		MaxKeyBytes, MaxDocumentBytes, replication.MaxCommandBytes,
	)
	if err != nil || maximum > math.MaxInt-8 {
		return Limits{}, errors.Join(err, errMismatch)
	}
	return Limits{
		MaxKeyBytes: 8, MaxDocumentBytes: maximum,
		MaxBatchDocuments: 1, MaxBatchBytes: maximum + 8,
	}, nil
}

// CaptureDurableOptions returns sync durable.Options for the capture table.
func CaptureDurableOptions(limits Limits) durable.Options {
	options := durable.Options{
		Durability:                 durable.DurabilitySync,
		OpaqueValues:               true,
		MaxKeyBytes:                limits.MaxKeyBytes,
		MaxDocumentBytes:           limits.MaxDocumentBytes,
		MaxBatchDocuments:          limits.MaxBatchDocuments,
		MaxBatchBytes:              limits.MaxBatchBytes,
		SealedRecoveryJournalBytes: CaptureRecoveryJournalBytes(limits),
		PortableSealedCapacity:     true,
		ReadConcurrency:            1,
		PrefetchQueue:              4,
		ReadQueueDepth:             4,
		MaxSnapshotLeases:          16,
		MaxRetiredExtents:          4096,
	}
	options.ResidentBytes = CaptureResidentBytes(options)
	return options
}

// CaptureWALBackedDurableOptions returns journal-less buffered durable.Options
// for a WAL-backed capture table.
func CaptureWALBackedDurableOptions(limits Limits) durable.Options {
	options := CaptureDurableOptions(limits)
	options.Durability = durable.DurabilityBufferedVisible
	options.SealedRecoveryJournalBytes = 0
	options.PortableSealedCapacity = false
	options.ResidentBytes = CaptureResidentBytes(options)
	return options
}

// CaptureResidentBytes derives the minimum resident cache budget for capture options.
func CaptureResidentBytes(options durable.Options) int64 {
	probe := options
	probe.ResidentBytes = 1
	var residency *durable.ResidentCapacityError
	if _, err := durable.NormalizeOptions(probe); errors.As(err, &residency) &&
		residency.Required > 0 && residency.Required <= math.MaxInt64-(512<<10) {
		return int64(residency.Required) + (512 << 10)
	}
	return 0
}

// ApplyTransactionByteFloor returns the exact frozen transaction byte ceiling
// required to admit one worst-case base/index apply together with its capture
// record and replicated system state.
func ApplyTransactionByteFloor(
	identity StoreIdentity,
	retryWindow uint16,
	ledger bool,
	defaultTxnMaxDocuments int,
	errMismatch error,
	transactionDocuments ...int,
) (int64, error) {
	if retryWindow == 0 || retryWindow > replicatedstate.MaxSessionRetryWindow {
		return 0, errMismatch
	}
	relationBytes := int64(0)
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		limit := int64(identity.Relations[ordinal].Limits.MaxBatchBytes)
		if limit <= 0 || relationBytes > math.MaxInt64-limit {
			return 0, errMismatch
		}
		relationBytes = min(int64(replication.MaxCommandBytes), relationBytes+limit)
	}
	documents := max(defaultTxnMaxDocuments, 4*MaxDistinctMutations)
	if len(transactionDocuments) == 1 {
		documents = transactionDocuments[0]
	} else if len(transactionDocuments) != 0 {
		return 0, errMismatch
	}
	systemBytes := int64(ApplyTransactionSystemLimits(identity, retryWindow, ledger, documents).MaxBatchBytes)
	capture, err := CaptureLimits(errMismatch)
	if err != nil || systemBytes <= 0 || capture.MaxBatchBytes <= 0 ||
		relationBytes > math.MaxInt64-systemBytes ||
		relationBytes+systemBytes > math.MaxInt64-int64(capture.MaxBatchBytes) {
		return 0, errors.Join(err, errMismatch)
	}
	return relationBytes + systemBytes + int64(capture.MaxBatchBytes), nil
}

// ValidateApplyTable validates an open hidden system table against its frozen limits and sidecars.
func ValidateApplyTable(
	collection *durable.Table,
	limits Limits,
	sidecars ApplySidecarProfile,
	errMismatch error,
) error {
	if collection == nil || !collection.HasOpaqueValues() ||
		collection.HasSchema() || collection.HasIndexes() || collection.HasTinIndexes() ||
		!collection.HasSynchronousDurability() || !collection.SupportsUpdate() ||
		collection.MaxKeyBytes() != limits.MaxKeyBytes ||
		collection.MaxDocumentBytes() != limits.MaxDocumentBytes ||
		collection.MaxBatchDocuments() != limits.MaxBatchDocuments ||
		collection.MaxBatchBytes() != limits.MaxBatchBytes ||
		collection.SealedRecoveryJournalBytes() != sidecars.SystemRecoveryJournalBytes {
		return fmt.Errorf("%w: hidden table profile", errMismatch)
	}
	return nil
}

// PrepareApplyStorage makes the hidden target and its descriptor durable, or
// validates the exact already-published target.
func PrepareApplyStorage(
	host StorageHost,
	expected StoreIdentity,
	options ApplyOptions,
	persist func() (bool, error),
) (ApplyIdentity, error) {
	errs := host.Errors()
	if apply, ok := host.ExistingApply(); ok && apply != nil {
		if !apply.MatchesOptions(expected, options, errs.Mismatch) {
			return ApplyIdentity{}, errs.Mismatch
		}
		identity := apply.Identity()
		if host.ApplyTable() == nil {
			return identity, fmt.Errorf("%w: hidden table is not open", errs.Mismatch)
		}
		return identity, nil
	}

	if host.ApplyTable() != nil || host.ApplyFile() != nil ||
		host.CaptureTable() != nil || host.CaptureFile() != nil {
		applyTable, applyFile := host.ApplyTable(), host.ApplyFile()
		captureTable, captureFile := host.CaptureTable(), host.CaptureFile()
		if applyTable == nil || applyFile == nil || (captureTable != nil) != (captureFile != nil) {
			return ApplyIdentity{}, errors.New("vibedb: incomplete unpublished replicated apply ownership")
		}
		detachErr := host.DetachTable(applyTable)
		if captureTable != nil {
			detachErr = errors.Join(detachErr, host.DetachTable(captureTable))
		}
		if detachErr != nil {
			return ApplyIdentity{}, fmt.Errorf("vibedb: retry unpublished replicated apply detach: %w", detachErr)
		}
		path := applyFile.Name()
		cleanupErr := host.DiscardUnpublishedStorageLocked(applyTable, applyFile, path)
		if captureTable != nil {
			capturePath := captureFile.Name()
			cleanupErr = errors.Join(cleanupErr, host.DiscardUnpublishedStorageLocked(captureTable, captureFile, capturePath))
		}
		host.SetApplyStorage(nil, nil)
		host.SetCaptureStorage(nil, nil)
		if cleanupErr != nil {
			return ApplyIdentity{}, fmt.Errorf("vibedb: retry unpublished replicated apply cleanup: %w", cleanupErr)
		}
	}

	if err := host.TxnLog().ResetDischargedForCheckpointGroupActivation(); err != nil {
		return ApplyIdentity{}, fmt.Errorf("vibedb: prepare replicated checkpoint activation baseline: %w", err)
	}

	reserved, hasReserved := host.ReservedChildApply()
	if !hasReserved {
		reserved = nil
	}
	if reserved != nil && !reserved.MatchesOptions(expected, options, errs.Mismatch) {
		return ApplyIdentity{}, errs.Mismatch
	}
	identity, err := CreateApplyStorage(host, expected, options, reserved)
	if err != nil {
		return ApplyIdentity{}, err
	}
	if reserved != nil && !identity.Equal(reserved.Identity()) {
		return ApplyIdentity{}, errs.Mismatch
	}
	previousPending := host.CatalogWritePending()
	stored := ApplyMetaFromIdentity(identity)
	host.SetApplyMeta(&stored)
	host.SetChildApplyMeta(nil)
	host.SetCatalogWritePending(true)
	published, err := host.PersistCatalogLocked(persist)
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err == nil {
		return identity, nil
	}
	publicationErr := fmt.Errorf("vibedb: publish replicated apply descriptor: %w", err)
	if published || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		host.SetCatalogWritePending(!published)
		return identity, publicationErr
	}
	host.SetApplyMeta(nil)
	if reserved != nil {
		owned := *reserved
		host.SetChildApplyMeta(&owned)
	}
	host.SetCatalogWritePending(previousPending)
	path := ApplyPath(host.DataDir(), &stored)
	applyTable, applyFile := host.ApplyTable(), host.ApplyFile()
	captureTable, captureFile := host.CaptureTable(), host.CaptureFile()
	detachErr := host.DetachTable(applyTable)
	if captureTable != nil {
		detachErr = errors.Join(detachErr, host.DetachTable(captureTable))
	}
	if detachErr != nil {
		return ApplyIdentity{}, errors.Join(
			publicationErr,
			fmt.Errorf("vibedb: detach unpublished replicated apply storage: %w", detachErr),
		)
	}
	cleanupErr := host.DiscardUnpublishedStorageLocked(applyTable, applyFile, path)
	if captureTable != nil {
		capturePath := CapturePath(host.DataDir(), &stored)
		cleanupErr = errors.Join(cleanupErr, host.DiscardUnpublishedStorageLocked(captureTable, captureFile, capturePath))
	}
	host.SetApplyStorage(nil, nil)
	host.SetCaptureStorage(nil, nil)
	return ApplyIdentity{}, errors.Join(publicationErr, cleanupErr)
}

// CreateApplyStorage allocates, creates, publishes, validates, and adopts the
// hidden system table for a new replicated apply target.
func CreateApplyStorage(
	host StorageHost,
	base StoreIdentity,
	options ApplyOptions,
	reserved *ApplyMeta,
) (ApplyIdentity, error) {
	errs := host.Errors()
	if err := host.CheckRetirementCapacityLocked(2); err != nil {
		return ApplyIdentity{}, err
	}
	if err := host.EnsureDataDir(); err != nil {
		return ApplyIdentity{}, err
	}
	var storage, captureStorage string
	if reserved != nil {
		storage, captureStorage = reserved.Storage, reserved.CaptureStorage
		if reserved.Validate(&base, errs.Mismatch) != nil ||
			!reserved.MatchesOptions(base, options, errs.Mismatch) {
			return ApplyIdentity{}, errs.Mismatch
		}
	} else {
		var err error
		storage, err = host.NewStorageIdentityLocked()
		if err != nil {
			return ApplyIdentity{}, err
		}
		captureStorage, err = host.NewStorageIdentityLocked()
		if err != nil || captureStorage == storage {
			return ApplyIdentity{}, errors.Join(err, errs.Mismatch)
		}
	}
	meta := NewApplyMeta(base, storage, captureStorage, options)
	path := ApplyPath(host.DataDir(), &meta)
	file, err := host.CreatePublishableTemp("." + filepath.Base(path) + ".tmp-")
	if err != nil {
		return ApplyIdentity{}, err
	}
	tmpPath := file.Name()
	opts := ApplyDurableOptions(meta.SystemLimits)
	collection, err := durable.Create(file, opts)
	if err != nil {
		return ApplyIdentity{}, errors.Join(err, host.DiscardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = host.PublishTableStorageLocked(tmpPath, path, file, collection, opts)
	if err != nil {
		return ApplyIdentity{}, fmt.Errorf("vibedb: publish replicated apply storage: %w", err)
	}
	if err := ValidateApplyTable(collection, meta.SystemLimits, meta.Sidecars, errs.Mismatch); err != nil {
		return ApplyIdentity{}, errors.Join(err, host.DiscardUnpublishedStorageLocked(collection, file, path))
	}
	if err = host.AdoptTable(collection); err != nil {
		return ApplyIdentity{}, errors.Join(err, host.DiscardUnpublishedStorageLocked(collection, file, path))
	}
	host.SetApplyStorage(collection, file)
	return meta.Identity(), nil
}

// EnsureCaptureStorage lazily creates, publishes, and attaches the hidden
// split/schema capture table on first use.
func EnsureCaptureStorage(host StorageHost) (*durable.Table, error) {
	errs := host.Errors()
	if host.Closed() {
		return nil, errs.DatabaseClosed
	}
	if capture := host.CaptureTable(); capture != nil {
		return capture, nil
	}
	meta, ok := host.ExistingApply()
	if !ok || meta == nil || host.TxnLog() == nil {
		return nil, errs.Mismatch
	}
	if err := host.CheckRetirementCapacityLocked(1); err != nil {
		return nil, err
	}
	if err := host.EnsureDataDir(); err != nil {
		return nil, err
	}
	group := host.CheckpointGroup()
	walBacked := group != nil && group.IsWALBacked()
	opts := CaptureDurableOptions(meta.CaptureLimits)
	if walBacked {
		opts = CaptureWALBackedDurableOptions(meta.CaptureLimits)
	}
	capturePath := CapturePath(host.DataDir(), meta)
	if group != nil {
		captureFile, capture, err := group.CreateAndAddMember(
			replicatedstate.TransitionCaptureTableName,
			capturePath,
			opts,
		)
		if err != nil {
			return nil, fmt.Errorf("vibedb: create replicated capture storage: %w", err)
		}
		host.SetCaptureStorage(capture, captureFile)
		return capture, nil
	}
	captureFile, err := host.CreatePublishableTemp("." + filepath.Base(capturePath) + ".tmp-")
	if err != nil {
		return nil, err
	}
	captureTemp := captureFile.Name()
	capture, err := durable.Create(captureFile, opts)
	if err != nil {
		return nil, errors.Join(err, host.DiscardUnpublishedStorageLocked(capture, captureFile, captureTemp))
	}
	captureFile, capture, err = host.PublishTableStorageLocked(captureTemp, capturePath, captureFile, capture, opts)
	if err != nil {
		return nil, fmt.Errorf("vibedb: publish replicated capture storage: %w", err)
	}
	if err := host.AdoptTable(capture); err != nil {
		return nil, errors.Join(err, host.DiscardUnpublishedStorageLocked(capture, captureFile, capturePath))
	}
	host.SetCaptureStorage(capture, captureFile)
	return capture, nil
}

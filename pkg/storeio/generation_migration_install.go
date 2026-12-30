package storeio

import (
	"fmt"

	"github.com/thesyncim/vibemem/genmigrate"
)

// PublishStagedStateConditional is the short writer-exclusive installation
// boundary for an already fsynced, unreachable generation. It preserves every
// logical/configuration field from current, permits only physical graph/catalog
// roots to change, sets the migration install marker to the target's
// generation, and atomically publishes iff current.Generation is still the
// committer's published generation. descriptor must be the canonical topology
// publication descriptor for observer/inventory completeness.
func PublishStagedStateConditional(
	tx *WriteTransaction,
	current StateRoot,
	target StateRoot,
	free InlineFreeDelta,
	descriptor []byte,
) error {
	if tx == nil {
		return fmt.Errorf("%w: staged state install", ErrInvalidWrite)
	}
	err := genmigrate.PublishStagedStateConditional(genmigrate.InstallRequest{
		Active:          tx.active,
		TxStoreID:       tx.StoreID(),
		TxGeneration:    tx.Generation(),
		TxNextLogicalID: tx.NextLogicalID(),
		Current: genmigrate.InstallState{
			StoreID:                      current.StoreID,
			Generation:                   current.Generation,
			NextLogicalID:                current.NextLogicalID,
			PrimaryRoot:                  toGMPageRef(current.PrimaryRoot),
			MigrationManifestOffset:      current.MigrationManifestOffset,
			MigrationInstalledGeneration: current.MigrationInstalledGeneration,
		},
		Target: genmigrate.InstallState{
			StoreID:                      target.StoreID,
			Generation:                   target.Generation,
			NextLogicalID:                target.NextLogicalID,
			PrimaryRoot:                  toGMPageRef(target.PrimaryRoot),
			MigrationManifestOffset:      target.MigrationManifestOffset,
			MigrationInstalledGeneration: target.MigrationInstalledGeneration,
		},
		LogicalFieldsEqual: stagedStateLogicalFieldsEqual(current, target),
		Descriptor:         descriptor,
		ValidateDescriptor: decodePublicationKeys,
		SetDescriptor:      tx.SetPublicationDescriptor,
		PublishConditional: func(expectedCurrentGeneration uint64) error {
			return tx.PublishInlineConditional(target, free, expectedCurrentGeneration)
		},
	})
	return mapGenMigrateErr(err)
}

func stagedStateLogicalFieldsEqual(a, b StateRoot) bool {
	return a.StoreID == b.StoreID && a.PageSize == b.PageSize &&
		a.Options == b.Options && a.DocumentCount == b.DocumentCount &&
		a.IndexCount == b.IndexCount && a.IndexMaxDepth == b.IndexMaxDepth &&
		a.IndexCatalogHash == b.IndexCatalogHash &&
		a.MaterializationDamageGranule == b.MaterializationDamageGranule &&
		a.MaxPageSize == b.MaxPageSize &&
		a.PageCatalogDigest == b.PageCatalogDigest &&
		a.PageCatalogBytes == b.PageCatalogBytes &&
		a.MaxKeyBytes == b.MaxKeyBytes &&
		a.InlineValueBytes == b.InlineValueBytes &&
		a.MaxDocumentBytes == b.MaxDocumentBytes &&
		a.JournalID == b.JournalID &&
		a.PhysicalCapacityBytes == b.PhysicalCapacityBytes &&
		a.MigrationManifestOffset == b.MigrationManifestOffset
}

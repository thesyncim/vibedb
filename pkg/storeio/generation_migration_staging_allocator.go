package storeio

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibemem/genmigrate"
)

// GenerationMigrationExtentReserveFunc publishes one exact collision-proof
// physical/logical high-water reservation and waits for it to become durable.
// Its caller holds the Store writer exclusion from before the manifest intent
// is synced until the returned chain link is synced and installed.
type GenerationMigrationExtentReserveFunc func(
	bytes, logicalIDs uint64,
) (reservation UnrootedGenerationReservation, publishedFileEnd uint64, err error)

// AppendGenerationMigrationStagingExtent performs the four crash-ordered cuts
// for one incremental same-file reservation: durable intent, durable allocator
// high waters, authenticated chain page, then durable tail installation. The
// returned reservation excludes the chain page and is ready for staged data.
func AppendGenerationMigrationStagingExtent(
	file *os.File,
	manifestStore *GenerationMigrationManifestStore,
	expectedFileEnd, expectedNextLogicalID uint64,
	pageSize uint32,
	dataBytes, dataLogicalIDs uint64,
	reserve GenerationMigrationExtentReserveFunc,
) (UnrootedGenerationReservation, GenerationMigrationManifest, error) {
	if manifestStore == nil || reserve == nil {
		return UnrootedGenerationReservation{}, GenerationMigrationManifest{},
			fmt.Errorf("%w: migration staging append", ErrInvalidWrite)
	}
	reservation, manifest, err := genmigrate.AppendStagingExtent(
		file, manifestStore.inner, expectedFileEnd, expectedNextLogicalID,
		pageSize, dataBytes, dataLogicalIDs,
		func(bytes, logicalIDs uint64) (genmigrate.Reservation, uint64, error) {
			res, fileEnd, err := reserve(bytes, logicalIDs)
			return toGMReservation(res), fileEnd, err
		},
	)
	return fromGMReservation(reservation), fromGMManifest(manifest), mapGenMigrateErr(err)
}

// ResolveGenerationMigrationPendingExtent settles a staging growth that a
// crash or an error cut after its manifest intent.
func ResolveGenerationMigrationPendingExtent(
	file *os.File, manifestStore *GenerationMigrationManifestStore,
	pageSize uint32, fileEnd, nextLogicalID uint64,
) error {
	if manifestStore == nil {
		return fmt.Errorf("%w: migration staging resolve", ErrInvalidWrite)
	}
	return mapGenMigrateErr(genmigrate.ResolvePendingExtent(
		file, manifestStore.inner, pageSize, fileEnd, nextLogicalID,
	))
}

type GenerationMigrationPendingExtentState = genmigrate.PendingExtentState

const (
	GenerationMigrationPendingIntent    = genmigrate.PendingIntent
	GenerationMigrationPendingPublished = genmigrate.PendingPublished
)

// InspectGenerationMigrationPendingExtent distinguishes a synced intent from
// a published-but-unlinked reservation using only authenticated manifest and
// state-root high waters. Recovery never guesses from trailing file bytes.
func InspectGenerationMigrationPendingExtent(
	manifest GenerationMigrationManifest, fileEnd, nextLogicalID uint64,
) (UnrootedGenerationReservation, GenerationMigrationPendingExtentState, error) {
	reservation, state, err := genmigrate.InspectPendingExtent(
		toGMManifest(manifest), fileEnd, nextLogicalID, generationMigrationConfig,
	)
	return fromGMReservation(reservation), state, mapGenMigrateErr(err)
}

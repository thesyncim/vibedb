package storeio

import (
	"fmt"
	"github.com/thesyncim/vibedb/internal/pageio"
	"os"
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
	var data UnrootedGenerationReservation
	if file == nil || manifestStore == nil || reserve == nil ||
		!validPhysicalPageSize(pageSize) || dataBytes == 0 ||
		dataBytes%uint64(pageSize) != 0 || dataLogicalIDs == 0 ||
		expectedFileEnd == 0 || expectedFileEnd%uint64(pageSize) != 0 ||
		expectedNextLogicalID == 0 || dataBytes > ^uint64(0)-uint64(pageSize) ||
		dataLogicalIDs == ^uint64(0) {
		return data, GenerationMigrationManifest{}, fmt.Errorf("%w: migration staging append", ErrInvalidWrite)
	}
	manifest, err := manifestStore.Load()
	if err != nil || manifest.Phase == GenerationMigrationPublished ||
		manifest.Phase == GenerationMigrationAbandoned && manifest.RetirementListWritten() ||
		manifest.PendingExtentBytes != 0 {
		if err != nil {
			return data, GenerationMigrationManifest{}, err
		}
		return data, GenerationMigrationManifest{}, fmt.Errorf("%w: migration staging state", ErrInvalidWrite)
	}
	totalBytes := uint64(pageSize) + dataBytes
	totalLogicalIDs := dataLogicalIDs + 1
	pending := manifest
	pending.PendingExtentOffset = expectedFileEnd
	pending.PendingExtentBytes = totalBytes
	pending.PendingFirstLogicalID = expectedNextLogicalID
	pending.PendingLogicalIDCount = totalLogicalIDs
	if err := manifestStore.Advance(pending); err != nil {
		// The intent may be durable despite the error: report it so the
		// caller treats the growth as outcome-unknown.
		return data, pending, err
	}
	loaded, err := manifestStore.Load()
	if err != nil {
		return data, pending, err
	}
	pending = loaded
	reservation, publishedFileEnd, err := reserve(totalBytes, totalLogicalIDs)
	if err != nil {
		return data, pending, err
	}
	if reservation.Offset != expectedFileEnd || reservation.Length != totalBytes ||
		reservation.FirstLogicalID != expectedNextLogicalID ||
		reservation.LogicalIDCount != totalLogicalIDs ||
		publishedFileEnd != expectedFileEnd+totalBytes {
		return data, pending, fmt.Errorf("%w: migration reservation witness", ErrInvalidWrite)
	}
	linked, err := linkGenerationMigrationStagingExtent(
		file, manifestStore, pending, reservation, pageSize, publishedFileEnd,
	)
	if err != nil {
		return data, pending, err
	}
	data = UnrootedGenerationReservation{
		Offset: reservation.Offset + uint64(pageSize), Length: dataBytes,
		FirstLogicalID: reservation.FirstLogicalID + 1,
		LogicalIDCount: dataLogicalIDs,
	}
	return data, linked, nil
}

// linkGenerationMigrationStagingExtent performs the last two cuts for a
// published reservation: it writes the reservation's chain page and installs
// it as the manifest's chain tail.
func linkGenerationMigrationStagingExtent(
	file *os.File, manifestStore *GenerationMigrationManifestStore,
	manifest GenerationMigrationManifest, reservation UnrootedGenerationReservation,
	pageSize uint32, publishedFileEnd uint64,
) (GenerationMigrationManifest, error) {
	totalBytes := reservation.Length
	extent := GenerationMigrationStagingExtent{
		Offset: reservation.Offset, Length: reservation.Length,
		FirstLogicalID: reservation.FirstLogicalID,
		LogicalIDCount: reservation.LogicalIDCount, DataBytes: totalBytes - uint64(pageSize),
	}
	chainRef := PageRef{
		Offset: reservation.Offset, LogicalID: reservation.FirstLogicalID,
		Generation: manifest.TargetGeneration, Length: pageSize,
		Kind: PageMigrationStagingChain,
	}
	if manifest.StagingChainSequence == ^uint64(0) ||
		manifest.StagingExtentCount == ^uint64(0) ||
		manifest.StagingAllocatedBytes > ^uint64(0)-totalBytes ||
		manifest.StagingUsedBytes > ^uint64(0)-totalBytes {
		return manifest, fmt.Errorf("%w: migration staging counter overflow", ErrInvalidWrite)
	}
	image := make([]byte, pageSize)
	_, err := EncodeGenerationMigrationStagingChainPage(
		image, manifest.StoreID, manifest.MigrationID, manifest.TargetGeneration,
		chainRef.LogicalID, manifest.StagingChainSequence+1,
		manifest.StagingChainTail, manifest.StagingExtentCount+1,
		manifest.StagingAllocatedBytes+totalBytes,
		manifest.StagingUsedBytes+totalBytes,
		[]GenerationMigrationStagingExtent{extent},
	)
	if err != nil {
		return manifest, err
	}
	if _, err := file.WriteAt(image, int64(chainRef.Offset)); err != nil {
		return manifest, err
	}
	if err := pageio.DataSync(file); err != nil {
		return manifest, err
	}
	linked := manifest
	linked.PendingExtentOffset, linked.PendingExtentBytes = 0, 0
	linked.PendingFirstLogicalID, linked.PendingLogicalIDCount = 0, 0
	linked.StagingChainTail = chainRef
	linked.StagingChainSequence++
	linked.StagingExtentCount++
	linked.StagingAllocatedBytes += totalBytes
	linked.StagingUsedBytes += totalBytes
	linked.TargetFileEnd = publishedFileEnd
	if err := manifestStore.Advance(linked); err != nil {
		return manifest, err
	}
	return manifestStore.Load()
}

// ResolveGenerationMigrationPendingExtent settles a staging growth that a
// crash or an error cut after its manifest intent. It must run at open,
// before anything can allocate, when the selected root's high waters still
// decide the reservation exactly. A reservation whose allocator root
// published gets its chain link written; one whose root never published
// allocated nothing, and the migration, which can no longer grow, is marked
// Abandoned so the next compaction frees it.
func ResolveGenerationMigrationPendingExtent(
	file *os.File, manifestStore *GenerationMigrationManifestStore,
	pageSize uint32, fileEnd, nextLogicalID uint64,
) error {
	manifest, err := manifestStore.Load()
	if err != nil || manifest.PendingExtentBytes == 0 {
		return err
	}
	if manifest.Phase.targetRequired() {
		return fmt.Errorf("%w: staging growth pending after the target was staged", ErrGenerationMigrationManifestCorrupt)
	}
	reservation, state, err := InspectGenerationMigrationPendingExtent(manifest, fileEnd, nextLogicalID)
	if err != nil {
		return err
	}
	if state == GenerationMigrationPendingPublished {
		_, err = linkGenerationMigrationStagingExtent(file, manifestStore, manifest, reservation, pageSize, fileEnd)
		return err
	}
	abandoned := manifest
	abandoned.Phase = GenerationMigrationAbandoned
	abandoned.PendingExtentOffset, abandoned.PendingExtentBytes = 0, 0
	abandoned.PendingFirstLogicalID, abandoned.PendingLogicalIDCount = 0, 0
	abandoned.RetirementList = GenerationMigrationRetirementListHead{}
	abandoned.RetirementCursor = GenerationMigrationRetirementCursor{}
	return manifestStore.Advance(abandoned)
}

type GenerationMigrationPendingExtentState uint8

const (
	GenerationMigrationPendingIntent GenerationMigrationPendingExtentState = iota + 1
	GenerationMigrationPendingPublished
)

// InspectGenerationMigrationPendingExtent distinguishes a synced intent from
// a published-but-unlinked reservation using only authenticated manifest and
// state-root high waters. Recovery never guesses from trailing file bytes.
func InspectGenerationMigrationPendingExtent(
	manifest GenerationMigrationManifest, fileEnd, nextLogicalID uint64,
) (UnrootedGenerationReservation, GenerationMigrationPendingExtentState, error) {
	var reservation UnrootedGenerationReservation
	if manifest.PendingExtentBytes == 0 || !validGenerationMigrationStagingState(manifest) {
		return reservation, 0, fmt.Errorf("%w: no pending migration extent", ErrInvalidWrite)
	}
	reservation = UnrootedGenerationReservation{
		Offset: manifest.PendingExtentOffset, Length: manifest.PendingExtentBytes,
		FirstLogicalID: manifest.PendingFirstLogicalID,
		LogicalIDCount: manifest.PendingLogicalIDCount,
	}
	if fileEnd == reservation.Offset && nextLogicalID == reservation.FirstLogicalID {
		return reservation, GenerationMigrationPendingIntent, nil
	}
	if fileEnd == reservation.Offset+reservation.Length &&
		nextLogicalID == reservation.FirstLogicalID+reservation.LogicalIDCount {
		return reservation, GenerationMigrationPendingPublished, nil
	}
	return UnrootedGenerationReservation{}, 0,
		fmt.Errorf("%w: ambiguous migration extent high waters", ErrGenerationMigrationManifestCorrupt)
}

package storeio

import "github.com/thesyncim/vibemem/genmigrate"

// GenerationMigrationStagingExtent names one exact incremental reservation.
// Its first physical/logical page is the chain page itself; DataBytes records
// the prefix after that page already filled by the migration. Unused admitted
// bytes remain named and can be retired without scanning their contents.
type GenerationMigrationStagingExtent = genmigrate.StagingExtent

// EncodeGenerationMigrationStagingChainPage seals one immutable backward
// chain link. A bounded number of exact reservations can be coalesced into one
// link; the cumulative witnesses make omission and rollback fail closed.
func EncodeGenerationMigrationStagingChainPage(
	dst []byte,
	storeID, migrationID [16]byte,
	generation, logicalID, sequence uint64,
	previous PageRef,
	cumulativeExtentCount, cumulativeAllocatedBytes, cumulativeUsedBytes uint64,
	extents []GenerationMigrationStagingExtent,
) ([]byte, error) {
	out, err := genmigrate.EncodeStagingChainPage(
		dst, storeID, migrationID, generation, logicalID, sequence,
		toGMPageRef(previous),
		cumulativeExtentCount, cumulativeAllocatedBytes, cumulativeUsedBytes,
		extents, generationMigrationConfig,
	)
	return out, mapGenMigrateErr(err)
}

type GenerationMigrationStagingChainPageView struct {
	view genmigrate.StagingChainPageView
}

func OpenGenerationMigrationStagingChainPage(
	src []byte, expected PageRef, storeID, migrationID [16]byte, generation uint64,
) (GenerationMigrationStagingChainPageView, error) {
	view, err := genmigrate.OpenStagingChainPage(
		src, toGMPageRef(expected), storeID, migrationID, generation, generationMigrationConfig,
	)
	if err != nil {
		return GenerationMigrationStagingChainPageView{}, mapGenMigrateErr(err)
	}
	return GenerationMigrationStagingChainPageView{view: view}, nil
}

func (v GenerationMigrationStagingChainPageView) MigrationID() [16]byte {
	return v.view.MigrationID()
}

func (v GenerationMigrationStagingChainPageView) Previous() PageRef {
	return fromGMPageRef(v.view.Previous())
}

func (v GenerationMigrationStagingChainPageView) Sequence() uint64 {
	return v.view.Sequence()
}

func (v GenerationMigrationStagingChainPageView) CumulativeExtentCount() uint64 {
	return v.view.CumulativeExtentCount()
}

func (v GenerationMigrationStagingChainPageView) CumulativeAllocatedBytes() uint64 {
	return v.view.CumulativeAllocatedBytes()
}

func (v GenerationMigrationStagingChainPageView) Iterator() GenerationMigrationStagingExtentIterator {
	return GenerationMigrationStagingExtentIterator{it: v.view.Iterator()}
}

type GenerationMigrationStagingExtentIterator struct {
	it genmigrate.StagingExtentIterator
}

func (it *GenerationMigrationStagingExtentIterator) Next() (GenerationMigrationStagingExtent, bool) {
	if it == nil {
		return GenerationMigrationStagingExtent{}, false
	}
	return it.it.Next()
}

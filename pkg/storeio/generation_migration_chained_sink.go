package storeio

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibemem/genmigrate"
)

type GenerationMigrationStagingGrowFunc func(
	minimumDataBytes, minimumLogicalIDs uint64,
) (UnrootedGenerationReservation, GenerationMigrationManifest, error)

// GenerationMigrationChainedSink streams graph/index/catalog pages across
// independently admitted staging extents. It holds one max-page scratch window
// and one bounded current extent; it never sizes an arena from source FileEnd.
type GenerationMigrationChainedSink struct {
	inner *genmigrate.ChainedSink
}

func NewGenerationMigrationChainedSink(
	file *os.File, storeID [16]byte, generation uint64,
	pageSize, chunkBytes uint32, logicalIDsPerChunk uint64,
	scratch []byte, grow GenerationMigrationStagingGrowFunc,
) (*GenerationMigrationChainedSink, error) {
	if grow == nil {
		return nil, fmt.Errorf("%w: migration chained sink", ErrInvalidWrite)
	}
	inner, err := genmigrate.NewChainedSink(
		file, storeID, generation, pageSize, chunkBytes, logicalIDsPerChunk, scratch,
		func(minimumDataBytes, minimumLogicalIDs uint64) (genmigrate.Reservation, genmigrate.Manifest, error) {
			res, manifest, err := grow(minimumDataBytes, minimumLogicalIDs)
			return toGMReservation(res), toGMManifest(manifest), err
		},
		generationMigrationConfig,
	)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return &GenerationMigrationChainedSink{inner: inner}, nil
}

// UnreachableExtents returns the run and padding pages written so far, in
// write order with adjacent pages merged.
func (s *GenerationMigrationChainedSink) UnreachableExtents() []FreeExtent {
	if s == nil {
		return nil
	}
	return s.inner.UnreachableExtents()
}

type gmChainedPage struct {
	page genmigrate.BuildPage
}

func (p gmChainedPage) Bytes() []byte { return p.page.Bytes() }
func (p gmChainedPage) Ref() PageRef  { return fromGMPageRef(p.page.Ref()) }
func (p gmChainedPage) Stage() error  { return mapGenMigrateErr(p.page.Stage()) }

func (s *GenerationMigrationChainedSink) AllocatePage(
	kind PageKind, length uint32, logicalID uint64,
) (PrimaryGraphBuildPage, error) {
	if s == nil {
		return nil, ErrBatchState
	}
	page, err := s.inner.AllocatePage(genmigrate.PageKind(kind), length, logicalID)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return gmChainedPage{page: page}, nil
}

func (s *GenerationMigrationChainedSink) EnsureContiguousBuildBytes(minimum uint64) error {
	if s == nil {
		return ErrBatchState
	}
	return mapGenMigrateErr(s.inner.EnsureContiguousBuildBytes(minimum))
}

func (s *GenerationMigrationChainedSink) StoreIdentity() [16]byte {
	return s.inner.StoreIdentity()
}

func (s *GenerationMigrationChainedSink) BuildGeneration() uint64 {
	return s.inner.BuildGeneration()
}

func (s *GenerationMigrationChainedSink) BuildFileEnd() uint64 {
	return s.inner.BuildFileEnd()
}

func (s *GenerationMigrationChainedSink) BuildNextLogicalID() uint64 {
	return s.inner.BuildNextLogicalID()
}

func (s *GenerationMigrationChainedSink) MaxBuildPageBytes() int {
	return s.inner.MaxBuildPageBytes()
}

func (s *GenerationMigrationChainedSink) Sync() error {
	if s == nil {
		return ErrBatchState
	}
	return mapGenMigrateErr(s.inner.Sync())
}

package storeio

import (
	"fmt"

	"github.com/thesyncim/vibemem/genmigrate"
)

// ErrGenerationMigrationStarved reports that bounded reconciliation exhausted
// its configured round budget while dirty work remained.
var ErrGenerationMigrationStarved = genmigrate.ErrStarved

// GenerationMigrationReconcileStats summarizes work performed by Reconcile.
type GenerationMigrationReconcileStats = genmigrate.ReconcileStats

// GenerationMigrationDirtySet wraps genmigrate.DirtySet with storeio's
// canonical publication-descriptor decoding and error mapping.
type GenerationMigrationDirtySet struct {
	inner *genmigrate.DirtySet
}

// NewGenerationMigrationDirtySet allocates a bounded coalescing dirty set.
func NewGenerationMigrationDirtySet(capacity int) (*GenerationMigrationDirtySet, error) {
	ds, err := genmigrate.NewDirtySet(capacity)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return &GenerationMigrationDirtySet{inner: ds}, nil
}

// Mark coalesces one source identity without allocating.
func (s *GenerationMigrationDirtySet) Mark(id uint64, generation uint64) error {
	if s == nil {
		return fmt.Errorf("%w: migration dirty mark", ErrInvalidWrite)
	}
	return mapGenMigrateErr(s.inner.Mark(id, generation))
}

// MarkTopology conservatively requests a complete rooted revalidation.
func (s *GenerationMigrationDirtySet) MarkTopology(generation uint64) error {
	if s == nil {
		return fmt.Errorf("%w: migration topology mark", ErrInvalidWrite)
	}
	return mapGenMigrateErr(s.inner.MarkTopology(generation))
}

// ObservePublication returns a required committer observer mapping each
// canonical mutation key to its immutable source-leaf identity.
func (s *GenerationMigrationDirtySet) ObservePublication(
	route func(key []byte) (uint64, bool),
) func(uint64, []byte) error {
	if s == nil {
		return func(uint64, []byte) error {
			return fmt.Errorf("%w: migration publication observer", ErrInvalidWrite)
		}
	}
	observe := s.inner.ObservePublication(decodePublicationKeys, route)
	return func(generation uint64, descriptor []byte) error {
		return mapGenMigrateErr(observe(generation, descriptor))
	}
}

// Drain appends the current coalesced identities into caller-owned dst.
func (s *GenerationMigrationDirtySet) Drain(dst []uint64) ([]uint64, uint64, bool) {
	if s == nil {
		return dst, 0, false
	}
	return s.inner.Drain(dst)
}

// Capacity returns the fixed entry capacity of the dirty set.
func (s *GenerationMigrationDirtySet) Capacity() int {
	if s == nil {
		return 0
	}
	return s.inner.Capacity()
}

// Reconcile drains bounded dirty rounds outside the final writer fence.
func (s *GenerationMigrationDirtySet) Reconcile(
	maxRounds int,
	scratch []uint64,
	recopy func(id uint64) error,
	revalidateTopology func() error,
) (GenerationMigrationReconcileStats, error) {
	if s == nil {
		return GenerationMigrationReconcileStats{}, fmt.Errorf("%w: migration reconcile", ErrInvalidWrite)
	}
	stats, err := s.inner.Reconcile(maxRounds, scratch, recopy, revalidateTopology)
	return stats, mapGenMigrateErr(err)
}

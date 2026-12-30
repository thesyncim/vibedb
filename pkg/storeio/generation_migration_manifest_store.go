package storeio

import (
	"errors"
	"os"

	"github.com/thesyncim/vibemem/genmigrate"
)

var ErrGenerationMigrationManifestNotFound = errors.New("vibedb: generation migration manifest not found")

// GenerationMigrationManifestStore is a two-slot, fsync-ordered durable
// migration record. Each slot is independently authenticated; a torn newest
// slot falls back to the preceding sequence after restart.
type GenerationMigrationManifestStore struct {
	inner *genmigrate.ManifestStore
}

func OpenGenerationMigrationManifestStore(file *os.File, offset int64) (*GenerationMigrationManifestStore, error) {
	inner, err := genmigrate.OpenManifestStore(file, offset, generationMigrationConfig)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return &GenerationMigrationManifestStore{inner: inner}, nil
}

func (s *GenerationMigrationManifestStore) Load() (GenerationMigrationManifest, error) {
	if s == nil {
		return GenerationMigrationManifest{}, ErrInvalidWrite
	}
	m, err := s.inner.Load()
	if err != nil {
		return GenerationMigrationManifest{}, mapGenMigrateErr(err)
	}
	return fromGMManifest(m), nil
}

// Create writes a fresh manifest into a newly reserved locator.
func (s *GenerationMigrationManifestStore) Create(manifest GenerationMigrationManifest) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(s.inner.Create(toGMManifest(manifest)))
}

// Advance validates identity and monotonic progress before writing the other
// slot and synchronizing it. The supplied sequence is ignored.
func (s *GenerationMigrationManifestStore) Advance(next GenerationMigrationManifest) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(s.inner.Advance(toGMManifest(next)))
}

// RecordRetirementIntent records, before a retirement root publishes at
// generation, the cursor and ordinal that root's batch reaches.
func (s *GenerationMigrationManifestStore) RecordRetirementIntent(
	generation uint64, cursor GenerationMigrationRetirementCursor, ordinal uint64,
) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(s.inner.RecordRetirementIntent(
		generation, toGMRetirementCursor(cursor), ordinal,
	))
}

// AdoptRetirementIntent moves the cursor to the recorded intent once its root
// is durable.
func (s *GenerationMigrationManifestStore) AdoptRetirementIntent() error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(s.inner.AdoptRetirementIntent())
}

// ResolveRetirementIntent settles an intent left by a crash or by a failed
// publication against the selected root, before anything can allocate.
func (s *GenerationMigrationManifestStore) ResolveRetirementIntent(
	rootGeneration uint64, scratch []byte, freed func(FreeExtent) bool,
) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(s.inner.ResolveRetirementIntent(rootGeneration, scratch, freed))
}

package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/pageio"
	"io"
	"math"
	"os"
)

var ErrGenerationMigrationManifestNotFound = errors.New("vibedb: generation migration manifest not found")

// GenerationMigrationManifestStore is a two-slot, fsync-ordered durable
// migration record. Each slot is independently authenticated; a torn newest
// slot falls back to the preceding sequence after restart.
type GenerationMigrationManifestStore struct {
	file   *os.File
	offset int64
}

func OpenGenerationMigrationManifestStore(file *os.File, offset int64) (*GenerationMigrationManifestStore, error) {
	if file == nil || offset < 0 || offset%GenerationMigrationManifestBytes != 0 {
		return nil, fmt.Errorf("%w: migration manifest store", ErrInvalidWrite)
	}
	return &GenerationMigrationManifestStore{file: file, offset: offset}, nil
}

func (s *GenerationMigrationManifestStore) Load() (GenerationMigrationManifest, error) {
	var best GenerationMigrationManifest
	var bestImage [GenerationMigrationManifestBytes]byte
	found := false
	for slot := 0; slot < 2; slot++ {
		var image [GenerationMigrationManifestBytes]byte
		_, readErr := s.file.ReadAt(image[:], s.offset+int64(slot*GenerationMigrationManifestBytes))
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return GenerationMigrationManifest{}, readErr
		}
		candidate, err := OpenGenerationMigrationManifest(image[:])
		if err != nil || candidate.ManifestSequence == 0 {
			continue
		}
		if found && (candidate.StoreID != best.StoreID || candidate.MigrationID != best.MigrationID) {
			return GenerationMigrationManifest{}, ErrGenerationMigrationManifestCorrupt
		}
		if found && candidate.ManifestSequence == best.ManifestSequence &&
			!bytes.Equal(image[:], bestImage[:]) {
			return GenerationMigrationManifest{}, ErrGenerationMigrationManifestCorrupt
		}
		if found {
			high, low := candidate.ManifestSequence, best.ManifestSequence
			if high < low {
				high, low = low, high
			}
			if high-low > 1 {
				return GenerationMigrationManifest{}, ErrGenerationMigrationManifestCorrupt
			}
		}
		if !found || candidate.ManifestSequence > best.ManifestSequence {
			best, found = candidate, true
			copy(bestImage[:], image[:])
		}
	}
	if !found {
		return GenerationMigrationManifest{}, ErrGenerationMigrationManifestNotFound
	}
	best.Cursor = append([]byte(nil), best.Cursor...)
	return best, nil
}

// Create writes a fresh manifest into a newly reserved locator. Nothing
// names the reservation yet, so whatever bytes it held are overwritten: the
// other slot is cleared in the same write, which is synced before the root
// that publishes the locator.
func (s *GenerationMigrationManifestStore) Create(manifest GenerationMigrationManifest) error {
	manifest.ManifestSequence = 1
	var image [2 * GenerationMigrationManifestBytes]byte
	if _, err := EncodeGenerationMigrationManifest(image[GenerationMigrationManifestBytes:], manifest); err != nil {
		return err
	}
	return s.writeAt(image[:], s.offset)
}

// Advance validates identity and monotonic progress before writing the other
// slot and synchronizing it. The supplied sequence is ignored.
func (s *GenerationMigrationManifestStore) Advance(next GenerationMigrationManifest) error {
	previous, err := s.Load()
	if err != nil {
		return err
	}
	if previous.ManifestSequence == ^uint64(0) {
		return fmt.Errorf("%w: manifest sequence exhausted", ErrInvalidWrite)
	}
	next.ManifestSequence = previous.ManifestSequence + 1
	if err := ValidateGenerationMigrationAdvance(previous, next); err != nil {
		return err
	}
	var image [GenerationMigrationManifestBytes]byte
	encoded, err := EncodeGenerationMigrationManifest(image[:], next)
	if err != nil {
		return err
	}
	slot := next.ManifestSequence & 1
	return s.writeAt(encoded, s.offset+int64(slot)*GenerationMigrationManifestBytes)
}

// writeAt writes and syncs one manifest image. Every manifest write goes
// through it, so the test fault plan sees each one.
func (s *GenerationMigrationManifestStore) writeAt(image []byte, at int64) error {
	if mode := generationMigrationManifestFaultAt(s.file); mode != GenerationMigrationManifestFaultNone {
		return s.fault(mode, image, at)
	}
	if _, err := s.file.WriteAt(image, at); err != nil {
		return err
	}
	return pageio.DataSync(s.file)
}

// RecordRetirementIntent records, before a retirement root publishes at
// generation, the cursor and ordinal that root's batch reaches.
func (s *GenerationMigrationManifestStore) RecordRetirementIntent(
	generation uint64, cursor GenerationMigrationRetirementCursor, ordinal uint64,
) error {
	m, err := s.Load()
	if err != nil {
		return err
	}
	if generation == 0 || m.RetirementIntentGeneration != 0 {
		return fmt.Errorf("%w: retirement intent", ErrInvalidWrite)
	}
	m.RetirementIntentGeneration = generation
	m.RetirementIntentCursor = cursor
	m.RetirementIntentOrdinal = ordinal
	return s.Advance(m)
}

// AdoptRetirementIntent moves the cursor to the recorded intent once its root
// is durable.
func (s *GenerationMigrationManifestStore) AdoptRetirementIntent() error {
	m, err := s.Load()
	if err != nil {
		return err
	}
	if m.RetirementIntentGeneration == 0 {
		return fmt.Errorf("%w: no retirement intent", ErrInvalidWrite)
	}
	m.RetirementCursor, m.RetirementOrdinal = m.RetirementIntentCursor, m.RetirementIntentOrdinal
	m.clearRetirementIntent()
	return s.Advance(m)
}

func (m *GenerationMigrationManifest) clearRetirementIntent() {
	m.RetirementIntentGeneration = 0
	m.RetirementIntentCursor = GenerationMigrationRetirementCursor{}
	m.RetirementIntentOrdinal = 0
}

// ResolveRetirementIntent settles an intent left by a crash or by a failed
// publication against the selected root, before anything can allocate. freed
// reports whether an extent lies inside the selected root's free or fenced
// set. The batch landed when the root is at or past the intent's generation
// and its free set holds every extent of the batch: the intent is adopted. It
// never landed when the root is older and holds none of them: the intent is
// discarded and the batch is retired again. Any other combination means the
// root and the manifest disagree, and resolution fails instead of guessing.
func (s *GenerationMigrationManifestStore) ResolveRetirementIntent(
	rootGeneration uint64, scratch []byte, freed func(FreeExtent) bool,
) error {
	m, err := s.Load()
	if err != nil || m.RetirementIntentGeneration == 0 {
		return err
	}
	if freed == nil {
		return fmt.Errorf("%w: retirement intent resolver", ErrInvalidWrite)
	}
	want := m.RetirementIntentOrdinal - m.RetirementOrdinal
	if want > uint64(math.MaxInt) {
		return ErrGenerationMigrationManifestCorrupt
	}
	batch, cursor, err := AppendGenerationMigrationRetirementBatch(
		make([]FreeExtent, 0, min(want, 1<<16)), s.file, m, m.RetirementCursor, int(want), scratch,
	)
	if err != nil {
		return err
	}
	if uint64(len(batch)) != want || cursor != m.RetirementIntentCursor {
		return fmt.Errorf("%w: retirement intent does not match the list", ErrGenerationMigrationManifestCorrupt)
	}
	contained := 0
	for _, extent := range batch {
		if freed(extent) {
			contained++
		}
	}
	landed := rootGeneration >= m.RetirementIntentGeneration
	switch {
	case landed && contained == len(batch):
		m.RetirementCursor, m.RetirementOrdinal = m.RetirementIntentCursor, m.RetirementIntentOrdinal
	case !landed && contained == 0:
	default:
		return fmt.Errorf(
			"%w: retirement intent at generation %d against root %d with %d of %d extents free",
			ErrGenerationMigrationManifestCorrupt, m.RetirementIntentGeneration,
			rootGeneration, contained, len(batch),
		)
	}
	m.clearRetirementIntent()
	return s.Advance(m)
}

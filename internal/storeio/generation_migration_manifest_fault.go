package storeio

import (
	"github.com/thesyncim/vibedb/internal/pageio"
	"os"
	"sync"
)

// GenerationMigrationManifestFaultMode names how a programmed migration
// manifest write fails. Manifest writes are direct file I/O, not device
// commits, so crash tests program them here.
type GenerationMigrationManifestFaultMode uint8

const (
	GenerationMigrationManifestFaultNone GenerationMigrationManifestFaultMode = iota
	// GenerationMigrationManifestFaultLost writes nothing and fails: the
	// write never reached stable storage, as when a crash discards an
	// unsynced write.
	GenerationMigrationManifestFaultLost
	// GenerationMigrationManifestFaultTorn writes the first half of the
	// image, syncs it, and fails.
	GenerationMigrationManifestFaultTorn
	// GenerationMigrationManifestFaultLanded writes and syncs the whole image
	// and still fails, so the writer cannot tell that it landed.
	GenerationMigrationManifestFaultLanded
)

// GenerationMigrationManifestFaultPlan fails the Write-th (zero-based)
// manifest write to File.
type GenerationMigrationManifestFaultPlan struct {
	File  *os.File
	Write int
	Mode  GenerationMigrationManifestFaultMode
}

var generationMigrationManifestFaults struct {
	sync.Mutex
	plan   GenerationMigrationManifestFaultPlan
	writes int
	fired  bool
}

// ProgramGenerationMigrationManifestFault installs plan for test crash
// matrices and resets the write count. A zero plan disables injection.
func ProgramGenerationMigrationManifestFault(plan GenerationMigrationManifestFaultPlan) {
	f := &generationMigrationManifestFaults
	f.Lock()
	f.plan, f.writes, f.fired = plan, 0, false
	f.Unlock()
}

// GenerationMigrationManifestFaultState reports how many manifest writes to
// the programmed file were seen and whether the programmed fault fired.
func GenerationMigrationManifestFaultState() (writes int, fired bool) {
	f := &generationMigrationManifestFaults
	f.Lock()
	defer f.Unlock()
	return f.writes, f.fired
}

func generationMigrationManifestFaultAt(file *os.File) GenerationMigrationManifestFaultMode {
	f := &generationMigrationManifestFaults
	f.Lock()
	defer f.Unlock()
	if f.plan.File == nil || f.plan.File != file {
		return GenerationMigrationManifestFaultNone
	}
	ordinal := f.writes
	f.writes++
	if f.plan.Mode == GenerationMigrationManifestFaultNone || ordinal != f.plan.Write {
		return GenerationMigrationManifestFaultNone
	}
	f.fired = true
	return f.plan.Mode
}

func (s *GenerationMigrationManifestStore) fault(
	mode GenerationMigrationManifestFaultMode, image []byte, at int64,
) error {
	switch mode {
	case GenerationMigrationManifestFaultTorn:
		if _, err := s.file.WriteAt(image[:len(image)/2], at); err != nil {
			return err
		}
		_ = pageio.DataSync(s.file)
	case GenerationMigrationManifestFaultLanded:
		if _, err := s.file.WriteAt(image, at); err != nil {
			return err
		}
		_ = pageio.DataSync(s.file)
	}
	return ErrFaultInjected
}

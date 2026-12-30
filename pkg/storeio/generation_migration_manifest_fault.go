package storeio

import "github.com/thesyncim/vibemem/genmigrate"

// GenerationMigrationManifestFaultMode names how a programmed migration
// manifest write fails. Manifest writes are direct file I/O, not device
// commits, so crash tests program them here.
type GenerationMigrationManifestFaultMode = genmigrate.ManifestFaultMode

const (
	GenerationMigrationManifestFaultNone = genmigrate.ManifestFaultNone
	// GenerationMigrationManifestFaultLost writes nothing and fails: the
	// write never reached stable storage, as when a crash discards an
	// unsynced write.
	GenerationMigrationManifestFaultLost = genmigrate.ManifestFaultLost
	// GenerationMigrationManifestFaultTorn writes the first half of the
	// image, syncs it, and fails.
	GenerationMigrationManifestFaultTorn = genmigrate.ManifestFaultTorn
	// GenerationMigrationManifestFaultLanded writes and syncs the whole image
	// and still fails, so the writer cannot tell that it landed.
	GenerationMigrationManifestFaultLanded = genmigrate.ManifestFaultLanded
)

// GenerationMigrationManifestFaultPlan fails the Write-th (zero-based)
// manifest write to File.
type GenerationMigrationManifestFaultPlan = genmigrate.ManifestFaultPlan

// ProgramGenerationMigrationManifestFault installs plan for test crash
// matrices and resets the write count. A zero plan disables injection.
func ProgramGenerationMigrationManifestFault(plan GenerationMigrationManifestFaultPlan) {
	genmigrate.ProgramManifestFault(plan)
}

// GenerationMigrationManifestFaultState reports how many manifest writes to
// the programmed file were seen and whether the programmed fault fired.
func GenerationMigrationManifestFaultState() (writes int, fired bool) {
	return genmigrate.ManifestFaultState()
}

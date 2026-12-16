// Package manifest implements crash-safe, generation-versioned corpus manifests
// (MANIFEST-<gen>.json with an atomic CURRENT pointer), cryptographic artifact
// pinning, lock-free reader reference counting, and reference-set-safe garbage
// collection.
//
// Each published generation is an immutable JSON document sealed by a canonical
// SHA-256 digest (ManifestSHA256) and referencing a base segment, zero or more
// per-source monotonic non-overlapping deltas, opaque caller-defined sidecars,
// an optional shadow deletion bitmap, aggregate lexical statistics, and opaque
// per-source freshness timestamps.
//
// Publication follows a strict crash-safe durability protocol under an
// exclusive directory lock: every referenced relative file is verified against
// its exact byte size and SHA-256 digest without following symlinks, newly
// staged artifacts and their parent directory chains are fsynced, the manifest
// JSON is round-trip verified before writing, MANIFEST-<gen>.json is written
// via an exclusive 0600 temporary file, fsynced, atomically renamed, and
// directory-fsynced, and CURRENT is then atomically updated and fsynced to
// point to <gen>. Any post-rename fsync failure poisons the Manager until
// Close and Open recover the directory.
//
// Active readers pin generations via PinLatest or Pin and release them
// idempotently via Release. CollectGarbage removes only unpinned generations
// outside the retention window and deletes only artifacts unreferenced by the
// union of all remaining live and pinned generations (checked by both path and
// underlying file identity via os.SameFile).
//
// Generation numbers are never reused: GEN_HWM records the highest generation
// ever made visible through CURRENT, Open and OpenReader fail closed when
// CURRENT is behind it, and rollback is roll-forward only (PlanRollback builds
// generation G+1 referencing the closure of an earlier generation).
//
// A second process serves reads through OpenReader, which never takes the
// writer lock and never runs recovery. Its pins are files under pins/ kept
// under a shared advisory lock for the pin lifetime; CollectGarbage takes the
// pin registry lock exclusively, treats locked pin files as pinned generations,
// and removes pin files whose owner is gone.
//
// Candidate manifests awaiting a promotion decision are staged under
// staging/<manifest_sha256>/ by StageCandidate. Crash recovery never touches
// that directory, and every artifact referenced by a staged candidate younger
// than the staging grace period is a garbage-collection root.
package manifest

import "errors"

// Sentinel errors returned by Manager, PinnedGeneration, and schema validation
// operations. Internal I/O and verification failures wrap one of these public
// sentinels so callers can inspect failure classes with errors.Is.
var (
	// ErrClosed reports an operation on a closed or nil Manager.
	ErrClosed = errors.New("manifest: manager is closed")

	// ErrManagerPoisoned reports that a post-rename durability failure (such as
	// a directory fsync failure after renaming MANIFEST-<gen>.json, CURRENT, or
	// removing retired manifests) left on-disk durability uncertain. All further
	// mutations fail closed with ErrManagerPoisoned until the Manager is closed
	// and reopened to run crash recovery.
	ErrManagerPoisoned = errors.New("manifest: manager poisoned by durability failure; close and reopen to recover")

	// ErrDirectoryLocked reports opening a manifest directory already owned by
	// another live Manager in this process or another OS process.
	ErrDirectoryLocked = errors.New("manifest: directory is already locked by another manager")

	// ErrPinsActive reports Manager.Close while one or more PinnedGeneration
	// handles remain unreleased. Release all pins before closing so another
	// Manager cannot reclaim artifacts under active readers.
	ErrPinsActive = errors.New("manifest: active generation pins remain open")

	// ErrNoGeneration reports reading or pinning the latest generation when no
	// generation has been published yet.
	ErrNoGeneration = errors.New("manifest: no generation published")

	// ErrGenerationNotFound reports looking up, verifying, or pinning a
	// generation that does not exist or has already been collected.
	ErrGenerationNotFound = errors.New("manifest: generation not found")

	// ErrPinReleased reports an operation on a PinnedGeneration that has
	// already been released.
	ErrPinReleased = errors.New("manifest: generation pin is released")

	// ErrPinLimitExceeded reports saturating the active reader pin counter on a
	// single generation.
	ErrPinLimitExceeded = errors.New("manifest: active pin limit exceeded")

	// ErrInvalidConfig reports an invalid directory path, negative retention
	// count, or invalid OpenOption value.
	ErrInvalidConfig = errors.New("manifest: invalid configuration")

	// ErrInvalidManifest reports structurally malformed manifest metadata such
	// as empty or invalid-UTF-8 identifiers, duplicate sidecar names or delta
	// IDs, case-folding path collisions, negative byte sizes or timestamps, or
	// non-finite lexical statistics.
	ErrInvalidManifest = errors.New("manifest: invalid generation manifest")

	// ErrImmutableArtifactConflict reports publishing an artifact path that is
	// already referenced by a live generation (or earlier entry in the same
	// manifest) with a different byte size or SHA-256 digest.
	ErrImmutableArtifactConflict = errors.New("manifest: artifact path conflicts with an existing live generation")

	// ErrUnsupportedVersion reports a manifest whose SchemaVersion is not
	// supported by this package.
	ErrUnsupportedVersion = errors.New("manifest: unsupported manifest schema version")

	// ErrNonMonotonicGen reports publishing a generation whose Gen does not
	// equal currentGen + 1.
	ErrNonMonotonicGen = errors.New("manifest: generation must advance by exactly 1")

	// ErrInvalidDeltaOrder reports a delta with SeqFrom > SeqTo or a sequence
	// interval that overlaps or precedes an earlier delta with the same
	// SourceTag.
	ErrInvalidDeltaOrder = errors.New("manifest: delta sequence intervals must be monotonic and non-overlapping per source")

	// ErrUnsafePath reports a path that is empty, absolute, uncleaned, traverses
	// outside the manifest directory, uses reserved control filenames or OS
	// device names, contains symlinks, or targets a non-regular file.
	ErrUnsafePath = errors.New("manifest: unsafe artifact or control path")

	// ErrMissingArtifact reports a referenced artifact file that does not exist
	// in the manifest directory.
	ErrMissingArtifact = errors.New("manifest: referenced artifact not found")

	// ErrSizeMismatch reports a referenced artifact whose on-disk byte size
	// does not match its manifest SizeBytes.
	ErrSizeMismatch = errors.New("manifest: artifact byte size mismatch")

	// ErrChecksumMismatch reports a SHA-256 digest mismatch on a referenced
	// artifact or on the manifest's canonical ManifestSHA256 digest.
	ErrChecksumMismatch = errors.New("manifest: sha256 checksum mismatch")

	// ErrCorruptManifest reports malformed manifest JSON, duplicate or
	// non-canonical JSON keys, unknown fields, trailing data, missing or
	// corrupt CURRENT pointer, filename/generation mismatch, or unexpected
	// manifest state on Open.
	ErrCorruptManifest = errors.New("manifest: corrupt manifest state")

	// ErrGenerationRegressed reports that CURRENT points behind the GEN_HWM
	// generation high-water mark (or is missing while GEN_HWM records published
	// generations). Generation numbers are never reused and CURRENT never moves
	// backward; use PlanRollback to republish an earlier generation's closure
	// under a fresh generation number instead.
	ErrGenerationRegressed = errors.New("manifest: CURRENT is behind the generation high-water mark")

	// ErrInvalidRollback reports rollback metadata that does not name an
	// earlier live generation, whose target digest does not match, or whose
	// artifact closure differs from the rollback target's closure.
	ErrInvalidRollback = errors.New("manifest: invalid rollback")

	// ErrStagedCandidateNotFound reports loading, publishing, or discarding a
	// staged candidate manifest that does not exist under staging/.
	ErrStagedCandidateNotFound = errors.New("manifest: staged candidate not found")

	// ErrReaderUnsupported reports requesting a cross-process reader pin on a
	// platform without advisory whole-file locks.
	ErrReaderUnsupported = errors.New("manifest: cross-process reader pins are unsupported on this platform")
)

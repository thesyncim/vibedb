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
// Publication follows a strict two-phase crash-safe protocol under an exclusive
// directory lock: every referenced relative file is verified against its exact
// byte size and SHA-256 digest without following symlinks, MANIFEST-<gen>.json
// is written via an exclusive 0600 temporary file, fsynced, atomically renamed,
// and directory-fsynced, and CURRENT is then atomically updated and fsynced to
// point to <gen>.
//
// Active readers pin generations via PinLatest or Pin and release them
// idempotently via Release. CollectGarbage removes only unpinned generations
// outside the retention window and deletes only artifacts unreferenced by the
// union of all remaining live and pinned generations.
package manifest

import "errors"

// Sentinel errors returned by Manager, PinnedGeneration, and schema validation
// operations. Internal I/O and verification failures wrap one of these public
// sentinels so callers can inspect failure classes with errors.Is.
var (
	// ErrClosed reports an operation on a closed or nil Manager.
	ErrClosed = errors.New("manifest: manager is closed")

	// ErrDirectoryLocked reports opening a manifest directory already owned by
	// another live Manager in this process or another OS process.
	ErrDirectoryLocked = errors.New("manifest: directory is already locked by another manager")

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
	// as empty identifiers, duplicate sidecar names or delta IDs, negative byte
	// sizes or timestamps, or non-finite lexical statistics.
	ErrInvalidManifest = errors.New("manifest: invalid generation manifest")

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

	// ErrCorruptManifest reports malformed manifest JSON, unknown fields,
	// trailing data, missing or corrupt CURRENT pointer, filename/generation
	// mismatch, or unexpected uncommitted manifest state on Open.
	ErrCorruptManifest = errors.New("manifest: corrupt manifest state")
)

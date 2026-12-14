// Package compact implements deterministic compaction of a pinned base
// generation plus an ordered delta.DeltaStack.
//
// Two tiers are provided:
//
//   - CompactDeltas (tier 1) merges every segment of a delta stack into one
//     VDELTA01 segment on the same base: superseded delta documents are
//     dropped, tombstones are collapsed to the set still in force, shadowed
//     base ordinals are preserved, and global ordinals do not change.
//   - CompactToBase (tier 2) merges the base and the stack into a new
//     tombstone-free base segment whose documents are ordered by ExternalID,
//     and emits the old-to-new OrdinalRemap, exact lexical statistics, and the
//     graveyard of removed ExternalIDs.
//
// Both are pure functions of their inputs: the same base, stack, and options
// always produce byte-identical images, and neither touches the filesystem.
// RebaseDelta rewrites a delta segment built on one side of a compaction onto
// the other side, in either direction.
//
// VerifyCompactionEquivalence is the gate a candidate must pass before
// promotion: it re-reads both sides and compares the exact live-set digest,
// lexical statistics, vector codes, ordinal mapping, graveyard, and top-K rank
// overlap. StageBaseCompaction and StageDeltaCompaction write the artifacts
// with a free-space preflight, temporary files, and full syncs, then stage a
// candidate manifest. Nothing in this package publishes a generation.
//
// Ordinals are meaningful only inside the generation that assigned them. Any
// state kept across generations must be keyed by ExternalID and translated
// through an OrdinalRemap.
package compact

import "errors"

// CodeVersion identifies the compaction algorithm. It is folded into every
// plan digest, so artifacts produced by different algorithm versions never
// share a name.
const CodeVersion = "compact/v1"

// Sentinel errors returned by this package.
var (
	// ErrInvalidOptions reports missing or inconsistent options or inputs.
	ErrInvalidOptions = errors.New("compact: invalid options")

	// ErrInvalidBase reports a base that is not a tombstone-free segment with
	// dense ordinals, or that disagrees with the delta stack it is paired with.
	ErrInvalidBase = errors.New("compact: invalid base")

	// ErrNothingToCompact reports a tier 1 request over an empty delta stack.
	ErrNothingToCompact = errors.New("compact: delta stack is empty")

	// ErrExternalIDCollision reports two documents with distinct identities
	// that share one 64-bit ExternalID, or a base that stores one ExternalID
	// twice. Compaction fails closed instead of letting one document silently
	// replace the other.
	ErrExternalIDCollision = errors.New("compact: external ID hash collision")

	// ErrOrdinalConflict reports a global ordinal claimed by two live
	// documents, or a delta ordinal inside the base ordinal range.
	ErrOrdinalConflict = errors.New("compact: global ordinal conflict")

	// ErrRebaseConflict reports a delta segment that cannot be moved across a
	// compaction: it belongs to a different generation, shadows an ordinal the
	// remap does not know, or carries an ordinal inside the remapped range.
	ErrRebaseConflict = errors.New("compact: delta cannot be rebased onto the remap target")

	// ErrCorruptRemap reports an ordinal remap that is not a bijection or whose
	// file is malformed.
	ErrCorruptRemap = errors.New("compact: corrupt ordinal remap")

	// ErrNotEquivalent reports a candidate that failed the equivalence gate.
	ErrNotEquivalent = errors.New("compact: candidate is not equivalent to its source")

	// ErrInsufficientSpace reports that the free-space preflight failed.
	ErrInsufficientSpace = errors.New("compact: insufficient free space for compaction output")

	// ErrArtifactConflict reports an output path that already exists with
	// different content.
	ErrArtifactConflict = errors.New("compact: output artifact already exists with different content")
)

// Package lexstats implements exact corpus-wide lexical statistics across an
// immutable base corpus and a stacked multi-delta view (corpus/delta.DeltaStack),
// Okapi BM25 / BM25+ / Robertson-Sparck Jones IDF scoring with exact parity
// against a compacted single-segment corpus, an O(|touched|) immutable
// StatsOverlay, and the 64 KiB-aligned, XXH64-checksummed VLXS0001 memory-mapped
// binary sidecar format.
package lexstats

import (
	"errors"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

// Sentinel errors returned by VLXS0001 encoding, building, opening, validation,
// reconciliation, overlay construction, and read operations.
var (
	// ErrCorruptStats indicates structural, framing, bounds, ordering, padding,
	// checksum, or invariant corruption in a VLXS0001 image, file, or reconciled
	// count. Specific corruption sentinels (ErrBadMagic, ErrUnsupportedVersion,
	// ErrChecksumMismatch) are always wrapped together with ErrCorruptStats.
	ErrCorruptStats = errors.New("lexstats: corrupt lexical stats")

	// ErrBadMagic indicates that a VLXS0001 file or header does not start with
	// the "VLXS0001" magic signature. Always wrapped with ErrCorruptStats.
	ErrBadMagic = errors.New("lexstats: invalid magic header")

	// ErrUnsupportedVersion indicates an unsupported VLXS0001 format version.
	// Always wrapped with ErrCorruptStats.
	ErrUnsupportedVersion = errors.New("lexstats: unsupported format version")

	// ErrChecksumMismatch indicates a HeaderXXH64 or BodyXXH64 checksum
	// mismatch. Always wrapped with ErrCorruptStats.
	ErrChecksumMismatch = errors.New("lexstats: checksum mismatch")

	// ErrInvalidStats indicates invalid lexical statistics input or arithmetic
	// inconsistency (for example shadowed counts exceeding base counts, term DF
	// underflow or exceeding live document count, invalid UTF-8 terms, duplicate
	// term identifiers, or missing base document lengths for shadowed ordinals).
	ErrInvalidStats = errors.New("lexstats: invalid lexical stats")

	// ErrInvalidConfig indicates an invalid configuration, option, or path.
	ErrInvalidConfig = errors.New("lexstats: invalid configuration")

	// ErrTooLarge indicates that a file, section, count, or table exceeds format
	// or platform addressable slice/mmap bounds (such as math.MaxInt on 32-bit
	// architectures).
	ErrTooLarge = errors.New("lexstats: stats exceed platform or format limit")

	// ErrClosed indicates an operation on a closed or nil StatsFile or StatsOverlay.
	ErrClosed = errors.New("lexstats: stats reader is closed")

	// ErrFault indicates an OS memory fault (such as SIGBUS on a truncated
	// mapping) intercepted inside the mapped address range via
	// debug.SetPanicOnFault.
	ErrFault = errors.New("lexstats: memory fault reading mapped stats")

	// ErrBaseGenMismatch indicates that a StatsFile or DeltaStack BaseGen does
	// not match the caller's expected base generation.
	ErrBaseGenMismatch = errors.New("lexstats: base generation mismatch")

	// ErrSymlink indicates that opening a VLXS0001 file rejected a symbolic link
	// via O_NOFOLLOW.
	ErrSymlink = errors.New("lexstats: refusing to follow symbolic link")

	// ErrDurabilityUnknown indicates that a VLXS0001 file was atomically linked
	// to its target path, but the trailing parent directory fsync failed so
	// crash durability of the directory entry could not be confirmed.
	ErrDurabilityUnknown = errors.New("lexstats: file published, but parent directory fsync failed")
)

var storeErrors = corpusio.StoreErrors{
	TooLarge: ErrTooLarge, Closed: ErrClosed, Fault: ErrFault, Corrupt: ErrCorruptStats,
}

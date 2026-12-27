// Package recfile implements VibeDB's generic fixed-width memory-mapped record
// sidecar format (VREC0001).
//
// A VREC0001 file consists of a 64-byte little-endian header followed by a
// tightly packed array of fixed-width records. Records may be ordinal-indexed
// only (KeyLen == 0) or sorted by an embedded fixed-width sort key
// (lexicographic bytes, little-endian uint32, or little-endian uint64) with
// optional duplicate keys for contiguous O(log N) range lookups at zero
// allocations per call.
package recfile

import (
	"errors"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

// Sentinel errors returned by VREC0001 encoding, writing, opening, validation,
// and read operations.
var (
	// ErrBadMagic indicates that the file or header does not start with the
	// VREC0001 magic signature.
	ErrBadMagic = errors.New("recfile: invalid magic header")

	// ErrCorrupt indicates malformed header fields, unknown flags, non-zero
	// reserved bytes, truncation, trailing bytes, or count/size overflow.
	ErrCorrupt = errors.New("recfile: corrupt record file")

	// ErrChecksumMismatch indicates a file (header + body) XXH64 checksum mismatch.
	ErrChecksumMismatch = errors.New("recfile: file checksum mismatch")

	// ErrSchemaMismatch indicates that the file's SchemaTag does not match the
	// caller's expected non-zero schema tag.
	ErrSchemaMismatch = errors.New("recfile: schema tag mismatch")

	// ErrTooLarge indicates that the file or record table exceeds the host
	// platform's addressable mmap/slice limit (for example > math.MaxInt32 on
	// 32-bit platforms).
	ErrTooLarge = errors.New("recfile: file exceeds platform address limit")

	// ErrClosed indicates an operation on a closed or nil Reader.
	ErrClosed = errors.New("recfile: reader is closed")

	// ErrFault indicates an OS memory fault (such as SIGBUS on a truncated
	// mapping) intercepted inside the mapped address range via
	// debug.SetPanicOnFault.
	ErrFault = errors.New("recfile: memory fault reading mapped record file")

	// ErrInvalidConfig indicates an invalid Writer Config.
	ErrInvalidConfig = errors.New("recfile: invalid writer configuration")

	// ErrInvalidRecordSize indicates appending a record slice whose byte length
	// differs from the Writer's configured RecordSize.
	ErrInvalidRecordSize = errors.New("recfile: record length does not match configured record size")

	// ErrUnsortedKey indicates appending a record whose sort key violates the
	// Writer's configured monotonic key ordering (strictly increasing by
	// default, or non-decreasing with FlagAllowDuplicateKeys).
	ErrUnsortedKey = errors.New("recfile: sort key out of order")

	// ErrWriterClosed indicates an operation on a Writer that has already been
	// finalized or aborted.
	ErrWriterClosed = errors.New("recfile: writer is closed")
)

var storeErrors = corpusio.StoreErrors{
	TooLarge: ErrTooLarge, Closed: ErrClosed, Fault: ErrFault, Corrupt: ErrCorrupt,
	WrapMapped: true,
}

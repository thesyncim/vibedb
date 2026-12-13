package corpus

import "errors"

// Sentinel errors returned by Engine, Snapshot, Builder, and persistence
// operations. Internal storage and retrieval errors are always wrapped with one
// of these public sentinels so callers can inspect failures with errors.Is.
var (
	// ErrClosed reports an operation on a closed Engine.
	ErrClosed = errors.New("corpus: engine is closed")

	// ErrNoSnapshot reports Acquire on an Engine that has no published Snapshot.
	ErrNoSnapshot = errors.New("corpus: no snapshot published")

	// ErrSnapshotClosed reports an operation on a retired and released Snapshot,
	// or an attempt to publish a Snapshot that has already been closed.
	ErrSnapshotClosed = errors.New("corpus: snapshot is closed")

	// ErrManagedSnapshot reports a direct Snapshot.Close call on a Snapshot
	// whose lifecycle is managed by an Engine. Publish a newer Snapshot or
	// Close the Engine instead.
	ErrManagedSnapshot = errors.New("corpus: snapshot is owned by an engine")

	// ErrSnapshotAlreadyOwned reports publishing a Snapshot that is already
	// owned by an Engine.
	ErrSnapshotAlreadyOwned = errors.New("corpus: snapshot is already owned by an engine")

	// ErrInvalidSnapshot reports a nil or internally inconsistent Snapshot
	// (for example, one whose attached graph generation mismatches its own).
	ErrInvalidSnapshot = errors.New("corpus: invalid snapshot")

	// ErrInvalidConfig reports invalid Builder, Engine, or directory configuration.
	ErrInvalidConfig = errors.New("corpus: invalid configuration")

	// ErrInvalidDocument reports a malformed document payload during Builder.Add.
	ErrInvalidDocument = errors.New("corpus: invalid document")

	// ErrDuplicateDocument reports adding a document ID already present in a Builder.
	ErrDuplicateDocument = errors.New("corpus: duplicate document id")

	// ErrInvalidQuery reports a nil or malformed retrieval query.
	ErrInvalidQuery = errors.New("corpus: invalid query")

	// ErrInvalidTopK reports a search request with TopK < 1.
	ErrInvalidTopK = errors.New("corpus: TopK must be >= 1")

	// ErrTextQueryMismatch reports passing a TextQuery parsed against a
	// different Snapshot (or full-text index) than the one being queried.
	ErrTextQueryMismatch = errors.New("corpus: text query belongs to a different snapshot")

	// ErrFilterSetMismatch reports passing a Snapshot-bound FilterSet created
	// for a different Snapshot or ordinal space than the one being queried.
	ErrFilterSetMismatch = errors.New("corpus: filter set belongs to a different snapshot")

	// ErrNoTextIndex reports full-text query parsing on a Snapshot without a
	// full-text index.
	ErrNoTextIndex = errors.New("corpus: snapshot has no full-text index")

	// ErrInvalidSparseVector reports a malformed SparseVector (invalid dim,
	// unsorted/duplicate/out-of-range indices, length mismatch, or non-finite value).
	ErrInvalidSparseVector = errors.New("corpus: invalid sparse vector")

	// ErrInvalidDate reports an invalid calendar date or out-of-range day value.
	ErrInvalidDate = errors.New("corpus: invalid date")

	// ErrInvalidDateRange reports a malformed or inverted DateRange.
	ErrInvalidDateRange = errors.New("corpus: invalid date range")

	// ErrBuilderSealed reports an Add, Delete, SetGraph, or Build call on a
	// Builder that has already been built or discarded.
	ErrBuilderSealed = errors.New("corpus: builder already sealed")

	// ErrStaleGeneration reports publishing a Snapshot whose generation does not
	// strictly advance past the Engine's currently published generation.
	ErrStaleGeneration = errors.New("corpus: generation must strictly advance")

	// ErrLeaseCapacity reports exhaustion of the Engine's configured
	// generation-lease table while older pinned Snapshots remain active.
	ErrLeaseCapacity = errors.New("corpus: generation lease capacity exhausted")

	// ErrPinLimitExceeded reports saturating the active pin counter on a Snapshot.
	ErrPinLimitExceeded = errors.New("corpus: snapshot active pin limit exceeded")

	// ErrDirNotEmpty reports SaveDir targeting a directory that already contains
	// a manifest or sidecar files from an existing or interrupted save.
	ErrDirNotEmpty = errors.New("corpus: target directory already contains corpus files")

	// ErrCorruptManifest reports a malformed, unsupported, checksum-mismatched,
	// or unsafe corpus directory manifest.
	ErrCorruptManifest = errors.New("corpus: corrupt corpus manifest")
)

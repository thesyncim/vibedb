// Package vgraph implements VibeDB's domain-agnostic bidirectional sealed
// memory-mapped graph format (VGRAPH01), zero-allocation graph traversals and
// deterministic fixed-point Personalized PageRank, and atomic copy-on-write
// delta overlays.
package vgraph

import "errors"

// Sentinel errors returned by VGRAPH01 sealing, opening, validation, and
// copy-on-write delta overlay operations.
var (
	// ErrBadMagic indicates that the file does not start with the VGRAPH01 magic.
	ErrBadMagic = errors.New("vgraph: invalid magic header")

	// ErrUnsupportedVersion indicates an unknown VGRAPH01 format version.
	ErrUnsupportedVersion = errors.New("vgraph: unsupported format version")

	// ErrCorrupt indicates malformed headers, counts, offsets, or structural invariants.
	ErrCorrupt = errors.New("vgraph: corrupt graph image")

	// ErrChecksumMismatch indicates a header or section CRC32C/XXH64 or SHA-256 mismatch.
	ErrChecksumMismatch = errors.New("vgraph: checksum mismatch")

	// ErrTooLarge indicates the file exceeds the addressable mmap limit on the host
	// architecture (for example, > math.MaxInt32 bytes on 32-bit platforms).
	ErrTooLarge = errors.New("vgraph: file exceeds architecture mmap limit")

	// ErrBadAlignment indicates a mapped section violates alignment invariants.
	ErrBadAlignment = errors.New("vgraph: misaligned section")

	// ErrFault indicates an OS memory fault (such as SIGBUS on a truncated mapping)
	// intercepted via debug.SetPanicOnFault.
	ErrFault = errors.New("vgraph: memory fault reading mapped graph")

	// ErrClosed indicates an operation on a closed Reader or DeltaOverlay.
	ErrClosed = errors.New("vgraph: reader closed")

	// ErrInvalidNodeID indicates a node ordinal outside [0, NodeCount).
	ErrInvalidNodeID = errors.New("vgraph: invalid node id")

	// ErrInvalidSpanID indicates an edge or hyperedge referencing an unknown SpanID.
	ErrInvalidSpanID = errors.New("vgraph: invalid span id")

	// ErrInvalidTree indicates a violated pre-order TreeLink invariant.
	ErrInvalidTree = errors.New("vgraph: invalid pre-order tree link")

	// ErrDuplicateKeyHash indicates registering a non-zero KeyHash already present.
	ErrDuplicateKeyHash = errors.New("vgraph: duplicate node key hash")

	// ErrAlreadySealed indicates attempting to mutate or re-seal a finalized Builder.
	ErrAlreadySealed = errors.New("vgraph: builder already sealed")

	// ErrBaseMismatch indicates a DeltaOverlay base SHA-256 does not match the
	// attached sealed base Reader.
	ErrBaseMismatch = errors.New("vgraph: delta base content SHA-256 mismatch")

	// ErrInvalidEdgeOrdinal indicates an out-of-range CSR edge ordinal for tombstoning.
	ErrInvalidEdgeOrdinal = errors.New("vgraph: invalid base edge ordinal")

	// ErrInvalidDFA indicates a malformed WalkDFA configuration or transition table.
	ErrInvalidDFA = errors.New("vgraph: invalid walk DFA")

	// ErrInvalidSignedMasks indicates overlapping positive and negative edge masks.
	ErrInvalidSignedMasks = errors.New("vgraph: overlapping positive and negative edge masks")

	// ErrScratchTooSmall indicates a fixed-capacity scratch buffer cannot hold the requested workload.
	ErrScratchTooSmall = errors.New("vgraph: scratch capacity too small")

	// ErrInvalidPayloadWidth indicates an edge payload width exceeding MaxEdgePayloadWidth,
	// a payload slice whose length disagrees with its EdgeType's configured width, or an
	// attempt to change a fixed width after incompatible edges already exist.
	ErrInvalidPayloadWidth = errors.New("vgraph: invalid edge payload width")
)

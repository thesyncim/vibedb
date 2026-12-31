// Package durable provides the bounded-residency, automatically persisted
// table.
//
// A table owns a single mutable generation stream but not the caller's
// *os.File lifetime. Create and Open acquire an exclusive writer lease before
// inspecting mutable state. Readers use explicit immutable Snapshot leases;
// Close releases both I/O resources and the writer lease.
package durable

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/nodemem"
)

var (
	// ErrClosed reports use after Table.Close has started.
	ErrClosed = errors.New("vibedb: table is closed")
	// ErrNotEmpty requires Create to receive an empty file.
	ErrNotEmpty = errors.New("vibedb: table create requires an empty file")
	// ErrKeyTooLarge reports a key beyond the configured durable page
	// bound.
	ErrKeyTooLarge = errors.New("vibedb: table key exceeds configured bound")
	// ErrDocumentTooLarge reports a JSON value beyond the configured
	// transaction bound.
	ErrDocumentTooLarge = errors.New("vibedb: table document exceeds configured bound")
	// ErrUnsupportedPageSize rejects any page size other than the fixed 4096-byte
	// base page. The ordered primary graph is a 4 KiB-page structure (leaf extents
	// grow to MaxPageSize); variable base page sizes are no longer supported, so
	// Create refuses a non-4096 PageSize and Open refuses a store that recorded one.
	ErrUnsupportedPageSize = errors.New("vibedb: table page size must be 4096")
	// Tin index declarations (USING tin) enter the durable page catalog
	// through the declare-only online path: createTinIndexContext publishes
	// the declaration in a catalog-only generation, and postings build
	// lazily per generation on first query use.
	// ErrPrimaryLeafSplitRequired reports that an insert landed on a leaf with
	// no room for it. It is an internal retry signal: the mutation path catches
	// it, commits an atomic leaf split as its own structural transaction, and
	// retries the insert, so a successful mutation never surfaces it. It reaches
	// a caller only when the bounded split-and-retry loop cannot make progress.
	ErrPrimaryLeafSplitRequired = errors.New(
		"vibedb: ordered primary leaf split required",
	)
	// ErrPrimaryCutoverUnsupported reports a CreateFromPrimary option or
	// source shape whose durable companion structure is not built yet.
	ErrPrimaryCutoverUnsupported = errors.New(
		"vibedb: ordered primary cutover feature is unsupported",
	)
	// ErrWriterLocked reports that another mutable owns the
	// page file. A durable file has exactly one generation publisher.
	ErrWriterLocked = storeio.ErrWriterLocked
	// ErrWriterLockUnsupported rejects mutable durable tables on a
	// platform without a safe exclusive file-lock implementation.
	ErrWriterLockUnsupported = storeio.ErrWriterLockUnsupported
	// ErrCommitOutcomeUnknown reports a persistence failure after the new root
	// may have reached storage. Reopen to let root recovery determine whether
	// the old or new generation won before retrying the mutation.
	ErrCommitOutcomeUnknown = storeio.ErrCommitOutcomeUnknown
	// ErrCheckpointRequired reports that buffered-visible generations own the
	// configured staging bound. Call Flush to checkpoint them, then retry the
	// mutation; the rejected mutation was not made reader-visible.
	ErrCheckpointRequired = storeio.ErrCheckpointRequired
	// ErrPhysicalCapacity reports that a capped table has not yet strictly
	// allocated enough of its sealed main-file ceiling for a requested write.
	// EnsurePhysicalAllocation may advance that proof before the caller retries.
	ErrPhysicalCapacity = storeio.ErrPhysicalCapacity
	// ErrSealedJournalCapacity reports that a recovery journal or transaction
	// marker cannot satisfy its immutable capacity and allocation profile.
	ErrSealedJournalCapacity = storeio.ErrSealedCapacityMismatch
)

// ResidentCapacityError reports the exact dirty-transaction residency needed
// by a validated table geometry. It does not change the caller's budget.
type ResidentCapacityError struct {
	Required   uint64
	Configured int64
}

func (e *ResidentCapacityError) Error() string {
	return fmt.Sprintf("vibedb: table ResidentBytes cannot retain one worst-case dirty transaction: need=%d configured=%d", e.Required, e.Configured)
}

// Backend selects the durable commit and speculative-read engines.
type Backend uint8

const (
	// BackendAuto is the safe zero value. It selects the native asynchronous
	// engine (io_uring on Linux) when the platform and build support it and
	// otherwise falls back to BackendPortable, so callers need not probe.
	BackendAuto Backend = iota
	// BackendPortable forces the dependency-free engine that runs on every
	// supported platform, trading peak throughput for portability.
	BackendPortable
	// BackendIOUring forces the Linux io_uring engine and fails construction
	// where it is unavailable, rather than silently degrading to portable.
	BackendIOUring
)

// ReadMode selects how cache misses reach the file. Direct modes are
// Linux-only and leave the caller's descriptor untouched.
type ReadMode uint8

const (
	// ReadBuffered is the safe zero value. Cache misses use ordinary buffered
	// file reads served through the operating system page cache.
	ReadBuffered ReadMode = iota
	// ReadDirectTry uses O_DIRECT when the platform and filesystem
	// accept it, otherwise Stats reports the observable buffered fallback.
	ReadDirectTry
	// ReadDirectRequire fails construction rather than falling back.
	ReadDirectRequire
)

// WriteMode selects how durable page commits reach the file. Direct
// modes are Linux-only and use an independently owned descriptor, so the
// caller's descriptor flags and file offset remain untouched.
type WriteMode uint8

const (
	// WriteBuffered is the safe zero value. Durable commits use ordinary
	// buffered writes made durable by the configured checkpoint barrier. It is
	// the only mode that currently accepts canonical sparse writes.
	WriteBuffered WriteMode = iota
	// WriteDirectTry uses O_DIRECT when the platform and filesystem
	// accept it, otherwise Stats reports the observable buffered fallback.
	WriteDirectTry
	// WriteDirectRequire fails construction rather than falling back.
	WriteDirectRequire
)

// DurabilityMode selects when a successful mutation becomes reader-visible
// and when its caller receives acknowledgement.
type DurabilityMode uint8

const (
	// DurabilitySync is the safe zero value. A mutation becomes visible and
	// returns success only after it is durable: a bounded recovery-journal
	// record is appended and synced before the mutation is applied and
	// published — its root is folded in at the next checkpoint — so visibility
	// strictly follows durability and no reader observes an un-durable
	// acknowledged mutation.
	DurabilitySync DurabilityMode = iota
	// DurabilityAsyncVisible explicitly publishes after bounded queue
	// admission while persistence continues in the background.
	DurabilityAsyncVisible
	// DurabilityBufferedVisible publishes a fresh copy-on-write generation
	// after bounded memory admission without issuing device writes. Flush and
	// Close checkpoint every generation accepted before their cut through the
	// existing alternate-root recovery protocol. A process or machine failure
	// before that checkpoint loses those acknowledged mutations.
	DurabilityBufferedVisible
)

// CheckpointStrength selects what a successful buffered-visible Flush or Close
// promises. It does not change mutation acknowledgement or reader visibility.
type CheckpointStrength uint8

const (
	// CheckpointPowerSafe is the safe zero value. It preserves the strongest
	// platform checkpoint primitive, including F_FULLFSYNC on Darwin.
	CheckpointPowerSafe CheckpointStrength = iota
	// CheckpointFilesystem uses ordinary filesystem sync for both the data
	// ordering barrier and the final alternate-root barrier. It matches the
	// usual fsync/msync checkpoint class and survives process failure, but on
	// Darwin it does not promise that volatile drive caches survive sudden
	// power loss. It is accepted only with DurabilityBufferedVisible,
	// BackendPortable, and WriteBuffered.
	CheckpointFilesystem
)

// Options fixes the durable table's schema, exact indexes, memory bounds,
// engine selection, and durability contract at construction. It embeds the
// in-memory store.Options for shared table settings and adds the on-disk
// concerns the resident engine does not have. The zero value is a working
// power-safe configuration; every field below documents what it overrides.
type Options struct {
	// OpenWriterLockContext and OpenWriterLockDeadline enable bounded OS-lock
	// contention waiting during Open only. Both must be supplied together.
	// Reuse one absolute deadline across a startup. They are runtime-only and
	// cleared before normalization; they never change a persisted profile.
	OpenWriterLockContext  context.Context
	OpenWriterLockDeadline time.Time
	// DisableAutoSidecar disables automatic .vsb1 sidecar loading, OLAP demand
	// promotion, and background refreshes for this handle. It is runtime-only
	// and never changes a persisted profile.
	DisableAutoSidecar bool
	Table              store.Options
	// OpaqueValues stores primary values as uninterpreted, non-empty byte
	// strings. It disables JSON parsing and canonicalization and therefore
	// cannot be combined with schemas, exact or skip indexes, or the resident
	// store's JSON-only representation options. The mode is persisted and a
	// zero-options Open reconstructs it from the selected state root.
	OpaqueValues bool
	// Indexes are exact scalar definitions maintained from their atomic durable
	// publication onward. CreateIndex can add definitions to a live table
	// when its fixed transaction/resident arenas admit the resulting write path.
	// Canonical ordered path vectors assign stable on-disk physical IDs
	// independently of caller order. Differently named definitions with
	// identical ordered paths are logical aliases of one physical index: they
	// share posting maintenance and durable bytes while remaining independently
	// discoverable and queryable.
	Indexes []store.IndexDefinition
	// SkipIndexes are RFC 6901 paths with compact per-primary-stripe min/max
	// summaries. They accelerate equality and ordered scalar predicates without
	// materializing posting lists. Paths are canonicalized and persisted; at
	// most storeio.PageCatalogMaxSkipIndexes are accepted so write and space
	// amplification stay strictly bounded. Missing values summarize as null;
	// a container, oversized scalar, or overflow row makes only that stripe/path
	// unprunable and never affects query correctness.
	SkipIndexes []string
	// ColumnarCols enables native "VCLF" typed columnar primary leaves for all
	// batch, CheckpointGroup, point, and range operations on this table.
	// When non-empty, each JSON object written via WriteBatch or Put is encoded
	// directly into typed VCLF leaves matching these column specs, and AppendRaw,
	// ContainsKey, and RangeRaw transparently project rows back from VCLF leaves.
	// Columnar tables do not maintain local exact/skip indexes or opaque values.
	ColumnarCols []columnbatch.ColSpec
	// PageSize is the base page of the ordered primary graph. It must be 4096:
	// every tree, root, directory, and metadata page is exactly one base page.
	// Zero defaults to 4096; any other value is rejected on Create with
	// ErrUnsupportedPageSize, and Open of a store that recorded a different base
	// page fails the same way. It is no longer discovered from the file.
	PageSize int
	// MaxPageSize bounds a leaf/overflow extent, which grows from PageSize up to
	// this value (default 64 KiB). It must be a power-of-two multiple of PageSize.
	MaxPageSize int
	// PhysicalCapacityBytes seals the maximum main-file high-water. Zero keeps
	// elastic growth. A non-zero value is immutable, page aligned, and does not
	// eagerly allocate the whole ceiling; EnsurePhysicalAllocation grows the
	// currently proven prefix monotonically when future work needs it. While a
	// capped table is open, no other descriptor or process may truncate,
	// punch, reflink-clone, or otherwise change allocation on its main file; the
	// cooperative writer lease cannot prevent those external mutations.
	PhysicalCapacityBytes uint64
	// SealedRecoveryJournalBytes fixes the paired recovery journal's immutable,
	// record-region capacity. Allocation is strict unless PortableSealedCapacity
	// is enabled. It requires DurabilitySync and excludes the two 512-byte headers.
	// A sealed journal never grows; pressure recycles its existing region or
	// refuses a record that cannot fit in an empty region.
	SealedRecoveryJournalBytes uint64
	// PortableSealedCapacity permits an explicitly marked fixed-size journal
	// without a private physical reservation. Write and sync failures still
	// propagate; a disk-full filesystem may refuse an overwrite.
	PortableSealedCapacity bool
	// ResidentBytes is the table's preferred resident budget (page cache
	// plus overlay arena). Zero selects 64 MiB. On a serving node with a
	// finite memory bound the budget is granted from the node page-cache
	// share: a table opened when the share cannot grant the preferred
	// size receives the largest grant down to its exact dirty-transaction
	// minimum, and always at least that minimum (a shortfall is recorded as
	// page-cache grant past the share, never an open failure).
	ResidentBytes int64
	// ResidentShare overrides the share ResidentBytes is granted from. Nil
	// selects the process node ledger's page-cache share when a serving node
	// installed one, and no share otherwise.
	ResidentShare *nodemem.Share
	// ReadConcurrency bounds portable positional-read workers.
	ReadConcurrency int
	// ReadQueueDepth bounds one native asynchronous read submission.
	ReadQueueDepth int
	// PrefetchQueue bounds references waiting for either read engine.
	PrefetchQueue int
	// MaxKeyBytes bounds encoded primary keys. Zero selects the format maximum,
	// 256 bytes; explicit values must be between 1 and 256 inclusive.
	MaxKeyBytes int
	// InlineValueBytes is the longest value stored in its leaf; a longer one
	// takes its own page extents. Zero selects what fits one base page, or
	// MaxDocumentBytes when that is less: a value that would not fill a page
	// never takes one, and is stored in columns beside its neighbors.
	InlineValueBytes int
	MaxDocumentBytes int
	// BufferCount normalizes the maximum transaction and checkpoint descriptor
	// geometry. Immutable data pages encode directly in PageCache frames; the
	// committer owns only a small fixed arena for alternate roots, recovery
	// journals, and sparse canonical patches, and BufferCount bounds how many
	// page descriptors one transaction may stage.
	//
	// An explicit Update reserves the worst case for the configured
	// MaxDocumentBytes and MaxBatchDocuments — overflow, indexes, free-space
	// folds, directories, and one root — before it writes anything. Put/Delete
	// reserve the same consumers at the single-document geometry. Unused page
	// descriptors are returned immediately before publication.
	//
	// Zero chooses the smallest legal power of two and grows toward four
	// worst-case transactions while the pool remains within a 32 MiB target.
	// The legal minimum wins when one transaction already exceeds that target.
	// With today's zero-value 64-document batch bound, the worst case is 663
	// pages, so zero normalizes to 1,024 descriptors. Explicit values are
	// accepted and validated.
	BufferCount int
	QueueSlots  int
	// GroupLimit caps how many adjacent generations share one durability
	// fence; zero selects 32. It limits an already formed group rather than
	// waiting to create one; CommitCoalesce is the option that permits such a
	// wait. Measured tuning results live in docs/performance.md.
	GroupLimit int
	// CommitCoalesce bounds optional durability grouping. The background
	// committer uses it to wait for adjacent accepted generations; the opt-in
	// buffered-journal lane uses it to let concurrent published records share
	// one sync. Zero, the default, adds no intentional wait. It has no effect on
	// the journal-before-publish DurabilitySync path, whose record must be
	// fenced before the mutation becomes visible.
	CommitCoalesce time.Duration
	// Backend selects both engines; Stats reports the actual read and write
	// choices independently after Auto fallback.
	Backend Backend
	// ReadMode controls cache-miss reads independently from durable writes.
	// DirectTry has observable fallback; DirectRequire fails when unavailable.
	ReadMode ReadMode
	// WriteMode controls durable data and root writes independently from cache
	// misses. Direct modes keep sustained ingestion out of the kernel page
	// cache while retaining the same ordered durability barriers.
	WriteMode WriteMode
	// Durability defaults to DurabilitySync. Volatile acknowledgement and
	// immediate visibility require an explicit asynchronous or buffered value.
	Durability DurabilityMode
	// CheckpointStrength defaults to power-safe. The weaker ordinary-filesystem
	// option is explicit and restricted to buffered-visible copy-on-write
	// checkpoints; it can never weaken DurabilitySync or AsyncVisible.
	CheckpointStrength CheckpointStrength
	// RecoveryJournal upgrades DurabilityBufferedVisible from volatile mutation
	// acknowledgements to a bounded redo append and sync for every mutation.
	// Readers are untouched: visibility still comes from canonical resident
	// state, and crash recovery replays redo through the ordinary mutation path.
	// The sync strength follows CheckpointStrength (power-safe issues the
	// F_FULLFSYNC-class barrier, filesystem the ordinary fdatasync-class one).
	//
	// When false, a fresh or bulk-built buffered-visible store has no sibling
	// journal. Its first valid mutation mints one synchronously; the first physical
	// Flush/Close roots that identity, and later Flush calls can append and sync one
	// ordered batch for a complete bounded VCS1 overlay instead of copying its
	// physical leaves. Exceptional mutations, pressure, and Close take a physical
	// checkpoint and recycle the journal. No background task creates or compacts
	// the file.
	//
	// It has no effect on DurabilityAsyncVisible, and none on DurabilitySync: a
	// primary-layout synchronous store is journal-backed UNCONDITIONALLY (the
	// journal is how sync acknowledges, appended and synced before visibility, at
	// the power-safe strength sync always uses), so this flag is neither required
	// nor consulted there.
	RecoveryJournal bool
	// MaterializationDamageGranule enables recovery-journaled canonical page
	// replacement for mutations whose complete before-image sectors fit the
	// fixed capsule. Zero disables it. A non-zero value is a storage-stack
	// capability assertion: it must be the largest complete region that a
	// power failure can damage, not an inferred filesystem or device block
	// size. The value is frozen into the file and checked on every Open.
	// Canonical sparse writes currently require WriteBuffered; direct-I/O
	// alignment is device-specific and is rejected rather than risking a
	// sticky EINVAL after publication.
	MaterializationDamageGranule int
	MaxSnapshotLeases            int
	// MaxSnapshotGenerationLag optionally caps how many generations the oldest
	// active snapshot may lag behind the current published root before new
	// Snapshot/SnapshotInto calls fail fast with ErrSnapshotLagExceeded. Zero
	// disables the guardrail (default).
	MaxSnapshotGenerationLag uint64
	// MaxRetiredExtents bounds the copy-on-write extents held back from reuse
	// because some reader might still dereference them. Zero selects 65,536.
	//
	// This is the bound that decides how long a Snapshot may be held open while
	// the table is being written. An extent retired at generation G cannot
	// be reused until no lease sits at or below G, so one snapshot held across a
	// write loop pins everything retired after it was taken. On reaching the
	// bound, the writer first forces the existing checkpoint/reclamation path
	// and retries the unpublished reservation. ErrRetiredExtentCapacity is
	// returned only when that cannot create enough room; the default and its
	// memory bound are unchanged.
	// Legal values are 1 through 16,777,216; larger tables cannot be addressed
	// by the packed pointer-free interval arena and are rejected before any
	// storage allocation.
	//
	// That failure is bounded backpressure and is fully recoverable: closing the
	// snapshot lets the next commit drain the pending set and the writer
	// resumes with no restart and nothing lost. It is not a wedge. But a reader
	// that keeps one snapshot for the lifetime of a long-lived request handler
	// will meet it, so take snapshots per query rather than per connection, or
	// raise this bound and accept the proportional tracking memory.
	//
	// The bound never permits a commit to forget an extent. If one transaction
	// would overflow the retirement table without a reader pinning it, the
	// unpublished write fails with ErrRetiredExtentCapacity. Raise this bound
	// for a larger worst-case transaction; no restart is required and no space
	// is abandoned.
	MaxRetiredExtents int
	// MaxBatchDocuments bounds how many distinct keys one Update may mutate;
	// zero selects store.MaxChunkDocuments. It sizes the durable transaction's
	// worst-case page reservation, so raising it raises the staging arena's
	// address-space reservation (lazily backed on every Unix, eagerly allocated
	// elsewhere) and lowers nothing. Update reports ErrBatchTooLarge rather than
	// silently splitting: a batch that spans two commits is not the atomic unit
	// its caller asked for, and a crash between them would publish half of it.
	MaxBatchDocuments int
	// MaxBatchBytes bounds the key and current-value bytes copied by one Update.
	// Zero reserves every maximum-size key plus up to 16 MiB of values, or every
	// maximum-size value when that is smaller. Rewriting one key replaces its
	// previous bytes in this budget instead of accumulating callback history.
	MaxBatchBytes int
}

// TxnLimits bounds one multi-table commit across targets. Accounting
// completes before any durable work; exceeding any bound is a typed refusal
// with nothing staged, journaled, or published.
//
// The zero value is fail-closed at the caller-owned UpdateTables
// primitive: any zero dimension refuses a K ≥ 2 commit. Zero-to-default
// substitution happens only in layers that own defaults — Database.Update,
// facade AdvancedOptions, and SQL driver option normalization — never inside
// the primitive.
type TxnLimits struct {
	// MaxTables bounds how many dirty targets one commit may name.
	// Zero is fail-closed at UpdateTables. Database.Update normalizes
	// zero to defaultTxnMaxTables (16), hard-capped by
	// storeio.TxnMarkerMaxTables.
	MaxTables int
	// MaxDocuments bounds the total distinct keys staged across every
	// target. Zero is fail-closed at UpdateTables; Database.Update
	// normalizes zero to defaultTxnMaxDocuments (4× the single-table
	// MaxBatchDocuments default).
	MaxDocuments int
	// MaxBytes bounds the total key and value bytes staged across every
	// target. Zero is fail-closed at UpdateTables; Database.Update
	// normalizes zero to defaultTxnMaxBytes (4× the single-table
	// MaxBatchBytes default).
	MaxBytes int64
}

const (
	// defaultTxnMaxTables is the Database.Update / package-default
	// MaxTables. It matches the design's default of 16 and sits below
	// storeio.TxnMarkerMaxTables (64), the hard encode-time ceiling.
	defaultTxnMaxTables = 16
	// defaultTxnMaxDocuments is 4× store.MaxChunkDocuments, the zero-value
	// Options.MaxBatchDocuments default.
	defaultTxnMaxDocuments = 4 * store.MaxChunkDocuments
	// defaultTxnMaxBytes is 4× the zero-value Options.MaxBatchBytes:
	// MaxBatchDocuments×MaxKeyBytes + defaultBatchValueBytes with the
	// zero-value MaxKeyBytes of 256.
	defaultTxnMaxBytes = 4 * (int64(store.MaxChunkDocuments)*256 + defaultBatchValueBytes)
)

// defaultTxnLimits returns the pinned package defaults Database.Update applies
// when normalizing a zero TxnLimits dimension.
func defaultTxnLimits() TxnLimits {
	return TxnLimits{
		MaxTables:    defaultTxnMaxTables,
		MaxDocuments: defaultTxnMaxDocuments,
		MaxBytes:     defaultTxnMaxBytes,
	}
}

// ValidateOptions reports whether options can be normalized and represented by
// the durable on-disk format, without opening or creating a table.
//
// This is useful to catalogs that persist table definitions before they
// allocate a data file: validating first prevents acknowledging metadata that a
// later Create would reject because of an index-count, string-size, schema, or
// geometry bound.
func ValidateOptions(options Options) error {
	_, err := options.normalized()
	return err
}

type normalizedFileStoreOptions struct {
	Options
	// maxTransactionBytes bounds resident dirty frame bytes. Persisted extent
	// placement has wider metadata classes and is bounded independently below.
	maxTransactionPages                    int
	maxTransactionBytes                    uint64
	maxTransactionPhysicalBytes            uint64
	singleDocumentTransactionPages         int
	singleDocumentTransactionBytes         uint64
	singleDocumentTransactionPhysicalBytes uint64
	singleDocumentFreeFoldLimit            int
	freeFoldLimit                          int
	pageCatalog                            *storeio.CanonicalPageCatalog
	indexes                                []*store.ExactIndex
	// tinIndexes carries the declared full-text definitions in canonical
	// catalog order. Tin postings build lazily per generation on first
	// query use: nothing in the write, enforcement, or exact-probe paths
	// consults this list. Snapshots advertise it so readers observe the
	// published catalog exactly, and the online index path preserves it
	// across re-normalization.
	tinIndexes          []store.IndexDefinition
	snapshotDefinitions []store.IndexDefinition
	skipIndexes         []vibejson.CompiledPointer
	indexNameIDs        *bytemap.Table[uint32]
	// uniqueIndexIDs is the normalized OR of alias-local Unique policy onto
	// physical path-vector identities. Keeping it beside the compiled catalog
	// makes the overwhelmingly common non-unique Put path a constant-time nil
	// check instead of an O(logical aliases) scan.
	uniqueIndexIDs                   []uint32
	indexCatalogHash                 uint64
	primaryUnifiedOverlayBytes       int
	primaryUnifiedOverlayBuckets     int
	primaryUnifiedOverlayDirtyBytes  uint64
	primaryUnifiedOverlayParentBytes uint32

	// exactIndexPages is the most exact-index pages one checkpoint fold stages:
	// the dirty-leaf allowance plus one catalog per index and the root. Zero
	// for an unindexed table.
	exactIndexPages int
}

func lookupIndexNameID(table *bytemap.Table[uint32], name string) (uint32, bool) {
	if table == nil {
		return 0, false
	}
	return table.GetString(name)
}

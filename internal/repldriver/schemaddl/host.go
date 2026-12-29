package schemaddl

import (
	"context"
	"os"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// MaxSQLBytes bounds schema DDL statement text accepted by capture,
	// shadow, and target build paths.
	MaxSQLBytes = 64 << 10
	// ShadowFileName is the shard-local durable journal file for online shadow builds.
	ShadowFileName = ".schema-ddl-shadow"
	// JournalName is the shard-local durable journal file for finalized builds.
	JournalName = ".schema-ddl-build"
	// JournalMaxBytes bounds canonical encoded schema DDL journal files.
	JournalMaxBytes = 32 << 20
	// TargetsDirectory stores private, unpublished schema target relation files.
	TargetsDirectory = ".schema-targets"
	// GlobalIndexDirectivePrefix begins an internal coordinator-supplied DDL directive comment.
	GlobalIndexDirectivePrefix = "/* vibedb:global_index "
)

// ShadowDomain authenticates canonical ShadowRecord files.
var ShadowDomain = []byte("vibedb/schema-ddl-shadow/1\x00")

// Errors carries exact sentinel error values from the host driver so errors.Is
// preserves pointer identity across the package boundary.
type Errors struct {
	Closed       error
	Conflict     error
	CatalogImage error
	TxConflict   error
}

// Shadow is a mutable, non-serving build receipt, not a rollout certificate.
// Snapshot is the copied source cut; Cursor includes all durably replayed
// entries. Neither permits activation or bypasses a read/write fence. In
// particular a caught-up receipt can become stale immediately.
type Shadow struct {
	Operation [32]byte
	Catalog   []byte
	Snapshot  schemachange.Cursor
	Cursor    schemachange.Cursor
	NoOp      bool
}

// ShadowRecord is the persisted canonical record for an in-flight or ready
// online schema DDL shadow build.
type ShadowRecord struct {
	Version          uint32
	SQL              string
	SourceDigest     [32]byte
	SourceGeneration uint64
	Capture          schemachange.CaptureConfig
	Ready            bool
	Truncate         bool
	Shadow           Shadow
}

// GlobalIndexDDLDirective carries coordinator-allocated global-index identity
// into shard schema target building via a leading SQL block comment. Because
// SQL lexers skip /* ... */ comments, existing schemainstall RPCs, digests,
// and crash-recovery resumes authenticate it without wire changes.
type GlobalIndexDDLDirective struct {
	IndexID    uint64
	Relation   string
	BucketBits uint8
}

// DiscardRecord mirrors the durable discard marker read during capture
// recovery and shadow build entry checks.
type DiscardRecord struct {
	Operation  [32]byte
	Header     [32]byte
	Generation uint64
}

// BuildRecordView exposes the read-only header fields of a retained build
// journal record needed by shadow build and preflight checks.
type BuildRecordView struct {
	Ready            bool
	NoOp             bool
	Applied          uint64
	SchemaGeneration uint64
	Catalog          []byte
}

// LineageView exposes the authenticated fields of the selected schema lineage
// needed to match retired captures and shadows.
type LineageView struct {
	Command       []byte
	Catalog       []byte
	SourceApplied uint64
	TargetDigest  [32]byte
}

// RelationMapping describes one logical relation entry in a source or target catalog.
type RelationMapping struct {
	ID    replication.RelationID
	Table string
}

// CaptureHost exposes the narrow database, machine, and filesystem operations
// required by schema capture recovery, streaming, and reclamation.
type CaptureHost interface {
	Valid() bool
	Lock()
	RLock()
	Unlock()
	RUnlock()
	CheckLocked() error
	CheckActivationBaseLocked() error
	Path() string
	DataDir() string
	CaptureTable() *durable.Table
	EnsureCaptureStorageLocked() (*durable.Table, error)
	SourceRecoveryCommand() ([]byte, bool)
	ActiveTransitionCapture() replicatedstate.TransitionCapture
	AttachTransitionCaptureTarget(target replicatedstate.TransitionCaptureTarget) error
	DrainRetiredCaptureBacklog() error
	BeginTransitionCapture(capture *schemachange.SourceCapture) error
	FinishTransitionCapture(capture *schemachange.SourceCapture, expectedApplied uint64) error
	SnapshotAuthorizationFence() (replicatedstate.SnapshotFence, error)
	ReclaimRetiredTransitionCapture(headerDigest [32]byte, schemaGeneration uint64, maxEntries int) (bool, error)
	SchemaCapture() *schemachange.SourceCapture
	SetSchemaCapture(capture *schemachange.SourceCapture)
	ReadDiscard(root *os.Root) (DiscardRecord, bool, error)
	FinishDiscardLocked(root *os.Root, d DiscardRecord) error
	SelectedLineage(path string) (LineageView, bool, error)
	CatalogCASDigest(source, target, request, authorization [32]byte) [32]byte
	AwaitWALBaseSettledLocked(ctx context.Context) error
	SyncDir(root *os.Root, name string) error
	OpenRegular(root *os.Root, name string, flags int) (*os.File, error)
	ShadowFault(stage string) error
	Errors() Errors
}

// ReplayPlan encapsulates catalog decoding, relation opening, row rewriting,
// and row CHECK validation for shadow replay without leaking *catalogFile or
// *tableMeta into repldriver/schemaddl.
type ReplayPlan interface {
	Close() error
	SourceRelations() []RelationMapping
	TargetRelations() []RelationMapping
	OpenTarget(targetRoot *os.Root, id replication.RelationID) (tbl *durable.Table, maxDocBytes int, hasChecks bool, err error)
	IsRenaming() bool
	IsNonInvertible() bool
	IsExpiring() bool
	ShouldExpire(doc []byte) (bool, error)
	TransformAfter(after []byte, maxDocBytes int) ([]byte, error)
	ReverseRename(doc []byte, maxDocBytes int) ([]byte, error)
	ValidateRowChecks(targetID replication.RelationID, doc []byte) error
}

// ShadowHost extends CaptureHost with the catalog, lowering, replay, and
// finalization hooks required by online shadow builds.
type ShadowHost interface {
	CaptureHost
	ShadowSource() (raw []byte, generation uint64, err error)
	ReadBuildRecord(root *os.Root) (BuildRecordView, bool, error)
	ValidateCatalogImage(raw []byte) (schemaGeneration uint64, err error)
	LowerShadowDDL(source []byte, statement *query.DMLStatement) (truncate, noOp bool, err error)
	BuildShadowImage(
		ctx context.Context,
		expectedApplied uint64,
		text string,
		source []byte,
		capture *schemachange.SourceCapture,
		hasPrevious bool,
		previousCatalog []byte,
		onReserve func(catalog []byte, cursor schemachange.Cursor) error,
	) (catalog []byte, noOp bool, err error)
	OpenReplayPlan(source, target []byte, sqlText, dataDir string) (ReplayPlan, error)
	CheckPriorBuildForFinalize(root *os.Root, operation [32]byte, sourceGen uint64, sourceDigest [32]byte) error
	PreflightAndDetach(ctx context.Context, catalog []byte, expectedApplied uint64) (detached any, catalogBytes []byte, err error)
	CommitFinalizedBuild(
		root *os.Root,
		operation [32]byte,
		expectedApplied uint64,
		sourceGen uint64,
		sourceDigest [32]byte,
		sqlText string,
		detached any,
	) (any, error)
}

// PreflightHost extends CaptureHost with source-cut and target-audit hooks for
// VerifiedReplicatedSchemaTarget.
type PreflightHost interface {
	CaptureHost
	ShadowSource() (raw []byte, generation uint64, err error)
	ReadBuildRecord(root *os.Root) (BuildRecordView, bool, error)
	ValidateCatalogImage(raw []byte) (schemaGeneration uint64, err error)
	ContentUnchangedSince(expectedApplied uint64) bool
	Applied() uint64
}

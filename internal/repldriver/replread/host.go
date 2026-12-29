package replread

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
)

// Errors carries exact sentinel error values from the host driver so errors.Is
// preserves pointer identity across the package boundary.
type Errors struct {
	Closed              error
	Mismatch            error
	ReadReuseUnsupport  error
	LeaseClosed         error
	CursorOpen          error
	SessionClosed       error
	ReadOnlyTx          error
	DatabaseClosed      error
	NoTransaction       error
	TransactionActive   error
	TransactionConflict error
	TransactionTooLarge error
	TableNotFound       error
	GraphLimit          error
	GraphProjection     error
	GraphID             error
	GraphWeight         error
	GraphEdgeID         error
	InvalidForeignKey   error
	ShardStoreProfile   error
}

var (
	// ErrGlobalIndexUniqueConflict reports two base locators claiming the same
	// key in one globally unique index incarnation.
	ErrGlobalIndexUniqueConflict = errors.New("vibedb: global unique index key is already claimed")
	// ErrGlobalIndexFence reports a command whose index ID/incarnation does not
	// match the shard-local relation marker or the replicated relation manifest.
	ErrGlobalIndexFence = errors.New("vibedb: global index relation incarnation conflicts")
	// ErrGlobalIndexRelation reports a physical relation that is not suitable
	// for raw canonical index keys and compact locator-array documents.
	ErrGlobalIndexRelation = errors.New("vibedb: invalid global index relation")
	// ErrGlobalIndexLookupTooLarge reports a raw index lookup that crossed its
	// caller-supplied row or locator-byte cap.
	ErrGlobalIndexLookupTooLarge = errors.New("vibedb: global index lookup exceeds result bound")

	// ErrDistributedTransactionConflict reports distributed tx state diverging from durable state.
	ErrDistributedTransactionConflict = errors.New("vibedb: distributed transaction state conflicts with durable state")
	// ErrDistributedAlreadyApplied reports an idempotent replay of an applied participant.
	ErrDistributedAlreadyApplied = errors.New("vibedb: distributed participant was already applied")

	// ErrReadLeaseClosed reports use of a released, aborted, or invalid read lease.
	ErrReadLeaseClosed = errors.New("vibedb: replicated read lease is closed")

	// ErrPageFull stops graph page accumulation before an edge that would exceed limit.
	ErrPageFull = errors.New("vibedb: graph page full")
)

// GlobalIndexMarkerKey is the reserved zero-prefix key storing a standalone global index fence.
const GlobalIndexMarkerKey = "\x00"

// Distributed transaction state storage constants.
const (
	DistributedTransactionStateFile     = "distributed-transaction-state.vjc"
	DistributedTransactionMember        = "\x00distributed-transaction-state"
	DistributedTargetStateCodecSentinel = uint8(0)
	DistributedTargetStateHeaderBytes   = 8
	DistributedTargetStateMaxBytes      = DistributedTargetStateHeaderBytes + binary.MaxVarintLen64 + 9
	DistributedTransactionStateKeyBytes = len(distributedtxn.ID{})
	DistributedTransactionStateBatch    = DistributedTransactionStateKeyBytes + DistributedTargetStateMaxBytes
)

// DistributedTargetStateMagic prefixes canonical distributed target commit records.
var DistributedTargetStateMagic = [4]byte{'V', 'D', 'P', 'A'}

// Read reuse slot bounds and states.
const (
	ReadReuseSlotCount = 16
	ReadReuseMaxBytes  = 4 << 20

	ReadReuseSlotIdle    uint32 = 0
	ReadReuseSlotParked  uint32 = 1
	ReadReuseSlotActive  uint32 = 2
	ReadReuseSlotClosing uint32 = 3
)

// RelationKind identifies a replicated relation's physical role.
type RelationKind uint8

const (
	RelationKindJSON RelationKind = iota + 1
	RelationKindGlobalIndex
)

// RelationDescriptor is the immutable identity projection of one replicated relation.
type RelationDescriptor struct {
	Relation     uint16
	Kind         RelationKind
	Table        string
	Storage      string
	IndexID      uint64
	Incarnation  uint64
	LocatorCount uint8
	KeyArity     uint8
	TupleVersion distribution.TupleVersion
	Unique       bool
	MaxKeyBytes  int
	MaxDocBytes  int
}

// StoreIdentityView exposes the immutable replicated shard store header fields
// needed by read session, graph, and global index validation.
type StoreIdentityView struct {
	UserTable        string
	UserPrimaryKeys  []string
	RelationCount    uint16
	Relations        []RelationDescriptor
	SchemaGeneration uint64
	AllocationGen    uint64
	LayoutToken      any
}

// ReadFenceHost exposes the narrow lock, fence, and machine read surface used
// by point-batch, execution-pin, and route-gate reads.
type ReadFenceHost interface {
	Valid() bool
	RLock()
	RUnlock()
	CheckLocked() error
	CheckActivationBaseLocked() error
	PointReadBatchAdmittedInto(packed []byte, minimumApplied uint64, maxResultBytes int, dst []byte, admission replicatedstate.PointReadBatchAdmission) (replicatedstate.PointReadBatchResult, error)
	ExecutionPinRead(pin executionpin.PinID, minimumApplied uint64) (replicatedstate.ExecutionPinReadResult, error)
	ScanActiveExecutionPins(group executionpin.ID, after executionpin.PinID, limit int, minimumApplied uint64) (replicatedstate.ExecutionPinScanResult, error)
	RouteGateRead(minimumApplied uint64) (replicatedstate.RouteGateReadResult, error)
	Errors() Errors
}

// ReadKeyHost exposes the narrow lock and manifest metadata needed to construct
// and validate replicated read reuse keys without allocating.
type ReadKeyHost interface {
	Valid() bool
	RLock()
	RUnlock()
	CheckLocked() error
	HasReplicatedShardStore() bool
	BaseStoreMeta() (userTable string, relationCount uint16, schemaGen, allocationGen uint64, layoutToken any, ok bool)
	RelationTableAt(id uint16) (string, bool)
	TablePrimaryPaths(table string) ([]string, bool)
	PrimaryPathsMatchTable(paths [][]byte, table string) bool
	RelationManifestDigest() ([32]byte, error)
	Errors() Errors
}

// GraphHost exposes the narrow metadata and predicate hooks needed by
// replicated graph and adjacency page reads without allocating.
type GraphHost interface {
	Valid() bool
	RLock()
	RUnlock()
	CheckLocked() error
	CheckActivationBaseLocked() error
	OwnsDataReadCut(cut *replicatedstate.DataReadCut) bool
	RelationDescriptorAt(id uint16) (rel RelationDescriptor, schemaGen uint64, count uint16, ok bool)
	GraphRelationInfo(table string) (schema *store.Schema, primaryKey string, primaryKeyCount int, primaryIsInt bool, columnar bool, ok bool)
	FindGraphIndex(table, fromPath string) string
	ValidProjection(schema *store.Schema, p graphwalk.Projection) bool
	ProjectEdge(schema *store.Schema, p graphwalk.Projection, doc []byte) (uint64, bool, error)
	GraphEdgeID(schema *store.Schema, col uint16, doc []byte) (int64, error)
	ParseGraphID(raw []byte) (uint32, error)
	AppendOrderedScalar(dst, raw []byte) ([]byte, bool)
	PreparePredicate(key string) error
	MatchPredicate(doc []byte, budget int64) (bool, error)
	Errors() Errors
}

// ClusterHost adapts sql/driver's cluster opening, routing, and statement
// wiring to replread cluster helpers.
type ClusterHost interface {
	OpenConnector(dsn string, routing *repldriver.ClusterRouting) (any, error)
	CloseConnector(connector any) error
	ValidateOpenedSchema(connector any, routing *repldriver.ClusterRouting) error
	Binding(table string) *repldriver.PlacementBinding
	Router() *distribution.Router
	PointRaw() []byte
	SetPointRaw(buf []byte)
}

// ForeignKeyView is a normalized foreign key projection used by promotion parity checks.
type ForeignKeyView struct {
	Name       string
	Columns    []string
	RefTable   string
	RefColumns []string
	OnDelete   string
	OnUpdate   string
}

// SchemaFieldView is a normalized column rule projection used by promotion parity checks.
type SchemaFieldView struct {
	Path             string
	SQLType          string
	DefaultSQL       string
	GeneratedExpr    string
	Identity         string
	IdentitySequence string
}

// TableDeclView is a normalized table declaration projection used by promotion parity checks.
type TableDeclView struct {
	Columnar    bool
	CheckNames  []string
	Checks      []string
	Fields      []SchemaFieldView
	ForeignKeys []ForeignKeyView
	PrimaryKeys []string
}

// GraphPageArgs groups the hot-path arguments for ReadGraphPageInto.
type GraphPageArgs struct {
	Ctx   context.Context
	Cut   *replicatedstate.DataReadCut
	Probe graphprobe.Probe
	Dst   []byte
	Limit int
	Work  int64
}

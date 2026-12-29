package repldriver

import (
	"encoding/json"
	"errors"

	"github.com/thesyncim/vibedb/store/durable"
)

// ClusterKeyspaceWidth matches distribution.KeyspaceWidth (verified at compile
// time in routing.go) without requiring untagged callers to import distribution.
const ClusterKeyspaceWidth = 8

// Sentinel errors shared between repldriver and sql/driver (!norepl builds
// alias these vars directly so errors.Is preserves exact pointer identity).
var (
	// ErrCrossShardWrite reports a multi-row INSERT whose rows do not all route
	// to one physical shard.
	ErrCrossShardWrite = errors.New("vibedb: cross-shard write unsupported")
	// ErrShardKeyImmutable reports a whole-document UPDATE whose replacement would
	// move a row to a different shard by changing a shard-key column.
	ErrShardKeyImmutable = errors.New("vibedb: shard key is immutable")
	// ErrScatterWrite reports a distributed UPDATE or DELETE whose predicate does
	// not resolve to exactly one physical shard.
	ErrScatterWrite = errors.New("vibedb: write does not resolve to a single shard")
	// ErrShardKeyNotLocal reports a placed table whose primary or unique key does
	// not contain every shard-key column.
	ErrShardKeyNotLocal = errors.New("vibedb: unique or primary key does not contain every shard-key column")
	// ErrReplicatedApplyMismatch reports an incompatible replicated apply profile
	// or invalid startup policy.
	ErrReplicatedApplyMismatch = errors.New("vibedb: replicated apply profile mismatch")
)

// IndexMetaView is the immutable read-only projection of a table index needed
// by cluster schema validation and routing locality checks.
type IndexMetaView struct {
	Name   string
	Paths  []string
	Unique bool
}

// TableMetaHost exposes the narrow read-only table metadata boundary needed by
// cluster routing, schema validation, and replication without leaking *tableMeta.
type TableMetaHost interface {
	PrimaryKeyPaths() []string
	Indexes() []IndexMetaView
	HasChecks() bool
	HasTriggers() bool
	IsColumnar() bool
	ReplicatedDigest() [32]byte
}

// CatalogHost exposes the narrow catalog metadata and opaque extension slots
// needed across the driver/cluster boundary without exposing catalogFile fields.
type CatalogHost interface {
	ExtensionRaw(key string) json.RawMessage
	SetExtensionRaw(key string, raw json.RawMessage)
	HasClusterBinding() bool
	HasShardStore() bool
	HasShardStoreFence() bool
	HasReplicatedShardStore() bool
	HasReplicatedApply() bool
	HasReplicatedChildApply() bool
	FormatVersion() string
	SetFormatVersion(version string)
	TableCount() int
	ViewCount() int
	TableMeta(name string) (TableMetaHost, bool)
	EnsureObjectMaps()
}

// DriverHost exposes the narrow standalone database lifecycle, locking, and
// catalog boundaries needed by repldriver without leaking *database.
type DriverHost interface {
	Lock()
	RLock()
	Unlock()
	RUnlock()
	ClusterState() any
	SetClusterState(state any)
	Catalog() CatalogHost
	Path() string
	DataDir() string
	Closed() bool
	CheckpointGroup() *durable.CheckpointGroup
	TxnLog() *durable.TxnLog
	TxnLimits() durable.TxnLimits
	TableCount() int
	TableDurable(name string) *durable.Table
	ValidateReplicatedCatalog() error
	PersistCatalogLocked() (bool, error)
	NextTableSchemaRevLocked() uint64
	AdvanceLayoutEpochLocked()
}

// ConnectorHost exposes the narrow dbConnector ownership and exclusivity
// boundary required by replicated apply and staging workflows.
type ConnectorHost interface {
	Lock()
	Unlock()
	Closed() bool
	Refs() int
	Exclusive() bool
	SetExclusive(exclusive bool)
	Driver() DriverHost
	ReleaseLocked() error
	CloseDatabaseLocked() error
}

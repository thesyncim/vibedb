package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"os"

	"github.com/thesyncim/vibedb/internal/txnclock"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// Read-reuse and query constants mirrored for clusterdriver.
const (
	DriverQueryWorkers                 = driverQueryWorkers
	ReadReuseCatalogLayoutIdentitySize = readReuseCatalogLayoutIdentitySize
	ReadReuseParamTypeSize             = readReuseParamTypeSize
	ReadReusePreparedSize              = readReusePreparedSize
	ReplicatedReadReuseMaxParams       = replicatedReadReuseMaxParams
	ReplicatedReadReuseMaxPath         = replicatedReadReuseMaxPath
	ReplicatedReadReuseMaxSQL          = replicatedReadReuseMaxSQL
	ReplicatedReadReuseResultBytes     = replicatedReadReuseResultBytes
)

// TableHost exposes the narrow *table runtime surface needed by clusterdriver
// apply, read, and storage workflows without leaking unexported *table methods.
type TableHost interface {
	Durable() *durable.Table
	File() *os.File
	Meta() *tableMeta
	Schema() *store.Schema
	MetaOps() TableMetaOps
	DurableOptions() durable.Options
	InitColumnarLayout() error
	IsColumnar() bool
	MutationLimits() (durable.Options, error)
	RecordWriteIfNoActive() bool
	RecordBinary(keys txnclock.BinaryKeys)
}

// AsTableHost wraps t in a TableHost adapter. Returns nil when t is nil.
func AsTableHost(t *table) TableHost {
	if t == nil {
		return nil
	}
	return tableHost{t: t}
}

type tableHost struct {
	t *table
}

func (h tableHost) Durable() *durable.Table         { return h.t.collection }
func (h tableHost) File() *os.File                  { return h.t.file }
func (h tableHost) Meta() *tableMeta                { return h.t.meta }
func (h tableHost) Schema() *store.Schema           { return h.t.schema }
func (h tableHost) MetaOps() TableMetaOps           { return AsTableMetaOps(h.t.meta) }
func (h tableHost) DurableOptions() durable.Options { return h.t.durableOptions() }
func (h tableHost) InitColumnarLayout() error       { return h.t.initColumnarLayout() }
func (h tableHost) IsColumnar() bool                { return h.t.isColumnar() }
func (h tableHost) MutationLimits() (durable.Options, error) {
	return h.t.mutationLimits()
}
func (h tableHost) RecordWriteIfNoActive() bool {
	return h.t.conflicts.recordWriteIfNoActive()
}
func (h tableHost) RecordBinary(keys txnclock.BinaryKeys) {
	h.t.conflicts.recordBinary(keys)
}

// StmtHost exposes the narrow prepared statement execution and read-reuse
// boundary needed by clusterdriver without leaking unexported *stmt methods.
type StmtHost interface {
	Exec(ctx context.Context, args []any) (sqldriver.Result, error)
	ReplicatedReadReuseEligible() bool
	Query() *query.Statement
	Closed() bool
}

// AsStmtHost wraps s in a StmtHost adapter. Returns nil when s is nil.
func AsStmtHost(s *stmt) StmtHost {
	if s == nil {
		return nil
	}
	return stmtHost{s: s}
}

type stmtHost struct {
	s *stmt
}

func (h stmtHost) Exec(ctx context.Context, args []any) (sqldriver.Result, error) {
	return h.s.exec(ctx, args)
}
func (h stmtHost) ReplicatedReadReuseEligible() bool { return h.s.replicatedReadReuseEligible() }
func (h stmtHost) Query() *query.Statement           { return h.s.query }
func (h stmtHost) Closed() bool                      { return h.s.closed }

// ConnApplyOps wraps conn-level clock and read-reuse helpers needed by
// clusterdriver apply and point-read workflows.
func AdoptConnClock(c *conn, clock query.Clock) {
	if c != nil {
		c.adoptClock(clock)
	}
}

// ConnReadReuseArgsBytes returns the retained argument byte count for c.
func ConnReadReuseArgsBytes(c *conn) int64 {
	if c == nil {
		return 0
	}
	return c.readReuseArgsBytes()
}

// TxApplyResolvedMutations applies staged mutations to state on t.
func TxApplyResolvedMutations(t *tx, state *txTable, staged []stagedTxMutation) error {
	return t.applyResolvedMutations(state, staged)
}

// TxTrackSerializablePointRead records a serializable point read on t.
func TxTrackSerializablePointRead(t *tx, state *txTable, key string) {
	t.trackSerializablePointRead(state, key)
}

// Exported apply, read-reuse, locking, and mutation helper wrappers.
func AddRetainedBytes(total *int64, value int64) bool {
	return addRetainedBytes(total, value)
}
func AddRetainedCapacityBytes(total *int64, count int, element uintptr) bool {
	return addRetainedCapacityBytes(total, count, element)
}
func ReplicatedReadReuseParamTypesBound(types []ParamType) bool {
	return replicatedReadReuseParamTypesBound(types)
}
func ReplicatedReadReuseTextBound(text string) bool {
	return replicatedReadReuseTextBound(text)
}
func CanonicalMutationCapturePostimage(doc []byte, maxDocBytes int) ([]byte, error) {
	return canonicalMutationCapturePostimage(doc, maxDocBytes)
}
func RlockContext(ctx context.Context, mu *databaseLock) error {
	return rlockContext(ctx, mu)
}
func NewTransactionTableState(name string, layout transactionTableLayout, allocatePending bool) (*txTable, error) {
	return newTransactionTableState(name, layout, allocatePending)
}
func HasColumnarKeyInSnapshot(snap *durable.Snapshot, key []byte) (bool, error) {
	return hasColumnarKeyInSnapshot(snap, key)
}

var (
	_ TableHost = tableHost{}
	_ StmtHost  = stmtHost{}
)

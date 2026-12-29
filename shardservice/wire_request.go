package shardservice

import (
	"bytes"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ShardRequest is one SQL statement dispatched to a shard leader. It carries the
// statement text and its typed parameters, the ownership coordinates the shard
// admits against, the read policy, and the deadline and resource limits that
// bound its execution. It never carries a serialized plan.
type ShardRequest struct {
	// Authority is the exact end-user principal forwarded by an authenticated
	// gateway. It is absent only on the explicit loopback development path.
	Authority serviceauthz.Authority
	// SQL is the statement text the shard parses and plans locally.
	SQL string
	// Params are the typed bound parameters, in placeholder order.
	Params []Param
	// ParamTypes is absent on the ordinary schemaless path. When present it is a
	// full placeholder vector containing at least one analysis-time SQL input
	// type, so the shard's independent prepare preserves gateway semantics.
	ParamTypes []sqldriver.ParamType
	// PartialAggregate asks the shard to lower a grouped SELECT without its
	// final ORDER BY or LIMIT. The coordinator applies those stages after exact
	// partial-state combination, so groups spanning shards cannot be truncated.
	PartialAggregate bool
	// RowBatch opts a read-only SQL request into bounded multi-frame delivery.
	// The ordinary routed lane leaves it zero and receives exactly one response.
	// BatchRows bounds rows per frame; BatchBytes bounds the encoded row-data
	// bytes (cell markers, lengths, and payloads), excluding frame and schema
	// metadata. Both bounds and the request's total MaxRows/MaxResultBytes must
	// be present together.
	RowBatch RowBatchRequest

	// Distribution and Shard name the target the shard admits ownership of.
	Distribution distribution.DistributionName
	Shard        distribution.ShardID
	// AllocationGeneration identifies the topology-created physical shard
	// allocation. It is checked before routing and per-allocation ownership
	// epochs, so a reused logical label cannot admit a stale request.
	AllocationGeneration distribution.ShardAllocationGeneration
	// RoutingVersion pins the manifest generation the caller routed against.
	RoutingVersion distribution.RoutingVersion
	// OwnershipEpoch is the caller's view of the shard's fencing epoch.
	OwnershipEpoch distribution.OwnershipEpoch
	// HasMinPosition selects MinPosition. The current service carries and validates
	// the field but rejects every present value because it has no serving replicated
	// apply log; it
	// never silently weakens the request to an ordinary strong read. When false,
	// MinPosition must be zero so the optional has one canonical representation.
	HasMinPosition bool
	MinPosition    Position

	// ReadPolicy selects the consistency contract (ReadStrong, ReadSession,
	// ReadStale, or ReadFollower).
	ReadPolicy ReadPolicy
	// ReadAppliedFloor is the leader-barrier applied index a ReadFollower
	// request must observe. It is present (nonzero) exactly when ReadPolicy is
	// ReadFollower, and is valid only for the read that obtained it.
	ReadAppliedFloor uint64
	// ReadCut optionally carries a shared Hybrid Logical Clock timestamp for
	// multi-group snapshot reads, causal session reads, and closed-timestamp
	// follower reads. Its zero value is absent and emits 0 bytes on the wire.
	ReadCut hlc.Timestamp `json:",omitzero"`
	// ReadAsOf requires an exact historical snapshot at ReadCut backed by the
	// replica's before-image window (AS OF SYSTEM TIME). Absent on the wire
	// when false; fails closed instead of falling back to latest applied state.
	ReadAsOf bool `json:",omitempty"`
	// ExecutionMode fences mutation authority. Its zero value is read-only;
	// direct shard writers must opt into ExecutionReadWrite explicitly.
	ExecutionMode ExecutionMode

	// Deadline is the execution budget measured from the shard's receipt of the
	// request. Zero means the shard applies its configured default.
	Deadline time.Duration
	// MaxResultBytes caps the total encoded result bytes; zero means the shard's
	// configured default.
	MaxResultBytes uint64
	// MaxRows caps the returned row count; zero means the shard's configured
	// default.
	MaxRows uint64

	// BucketBits and AccessScopes optionally declare the canonical virtual
	// buckets touched by ordinary gateway traffic. The absent zero form means
	// whole shard and remains fail-safe for direct clients.
	BucketBits   uint8
	AccessScopes []distributedtxn.IntentScope
	// ReadFenceID authorizes a read against an active short-lived coherent-cut
	// fence. It is absent on ordinary single-shard reads and every write.
	ReadFenceID distributedtxn.ID
	// GlobalIndexLookup selects the raw global-index access path. It may carry a
	// read fence and scoped bucket admission, but never SQL or a transaction.
	GlobalIndexLookup GlobalIndexLookupRequest
	// GraphRead selects a packed, indexed RF3 read.
	GraphRead graphprobe.Probe
	// PrimaryKeyRead narrows an ordinary read-only SQL request to exact native
	// primary storage keys. The shard still evaluates the original predicate,
	// projection, aggregation, order, and limit over those rows; the keys only
	// replace its physical scan source.
	PrimaryKeyRead PrimaryKeyReadRequest
	// MutationCapture executes UPDATE/DELETE target selection without mutation
	// and returns native primary keys plus canonical old documents. It is the
	// legacy two-column, read-only precursor to optimistic indexed maintenance.
	MutationCapture bool
	// MutationImageCapture materializes UPDATE/DELETE images without mutation
	// and returns native primary keys, canonical before documents, and exact
	// after documents (NULL for DELETE). It is mutually exclusive with the
	// legacy MutationCapture mode.
	MutationImageCapture bool
	// DocumentScan selects the bounded raw scan lane. MaxRows and
	// MaxResultBytes are its mandatory page bounds.
	DocumentScan DocumentScanRequest
	// Repartition turns a read-only SQL cursor into a direct worker producer.
	// It carries execution coordinates and peer ownership fences, never a
	// serialized relational plan.
	Repartition RepartitionRequest
	// Exchange selects the ephemeral worker mailbox lane. It is mutually
	// exclusive with SQL, storage reads, fences, and durable transactions.
	Exchange ExchangeRequest

	// Transaction selects the transaction path. Its zero value is absent and
	// preserves the ordinary autocommit encoding and execution path.
	Transaction TransactionRequest

	// FTSStats selects Phase-1 distributed full-text BM25 statistics collection.
	FTSStats FTSStatsRequest
	// FTSGlobalScore selects Phase-2 distributed full-text global BM25 scoring
	// and optional Top-K pruning on the shard.
	FTSGlobalScore FTSGlobalScoreRequest

	// Extensions is the canonical enabled-extension image of the catalog
	// generation the gateway routed against (ext.Manager.Snapshot). The shard
	// evaluates SQL with exactly that set. Empty means no extensions and is
	// absent on the wire.
	Extensions string `json:",omitempty"`
	// Cursor pages a read-only SQL result through a shard-side cursor. The
	// zero value is the ordinary single reply.
	Cursor SQLCursorRequest `json:",omitempty"`
	// SQLClock is the transaction and statement start of the gateway
	// statement this request serves. The shard evaluates now(),
	// statement_timestamp() and the other SQL date/time value functions with
	// it, never with its own clock, so every shard of one statement reports
	// the same instants. The zero value is absent on the wire.
	SQLClock query.Clock `json:",omitempty"`
	// CommittedRead reads the latest committed rows although transactions hold
	// intents on the group. It requires a strong read-only SQL statement and is
	// absent on the wire when false.
	CommittedRead bool `json:",omitempty"`
	// CommittedReadTransaction and CommittedReadRelation, set together, refuse
	// a CommittedRead when a transaction other than this one holds an intent on
	// the relation, and name that transaction.
	CommittedReadTransaction distributedtxn.ID      `json:",omitzero"`
	CommittedReadRelation    replication.RelationID `json:",omitempty"`
}

// SQLCursorOp selects one step of a paged shard read.
type SQLCursorOp uint8

const (
	SQLCursorNone SQLCursorOp = iota
	// SQLCursorOpen runs the statement and returns its first page. A reply
	// whose cursor ID is nonzero has more pages.
	SQLCursorOpen
	// SQLCursorNext returns the next page of an open cursor.
	SQLCursorNext
	// SQLCursorClose releases an open cursor early.
	SQLCursorClose
)

// SQLCursorRequest is one step of a paged shard read. Next and Close repeat
// the opening request with ID set, so the shard checks the same statement,
// fence and principal on every page. PageBytes bounds the encoded rows of
// one reply; a single row larger than a page travels alone.
type SQLCursorRequest struct {
	Op        SQLCursorOp
	PageBytes uint32
	ID        uint64
	// WorkMemBytes bounds the cursor's intermediate and aggregate state
	// before it spills (the session's work_mem). Zero selects the shard default and
	// -1 leaves only the node memory bound. Only an Open carries it.
	WorkMemBytes int64
	// TempFileLimitBytes bounds the cursor's live spill files (the
	// session's temp_file_limit). Zero selects the engine default and -1
	// disables the quota. Only an Open carries it.
	TempFileLimitBytes int64
}

func (c SQLCursorRequest) present() bool { return c.Op != SQLCursorNone }

func (c SQLCursorRequest) canonical() bool {
	switch c.Op {
	case SQLCursorNone:
		return c == SQLCursorRequest{}
	case SQLCursorOpen:
		return c.ID == 0 && c.PageBytes != 0 && c.WorkMemBytes >= -1 && c.TempFileLimitBytes >= -1
	case SQLCursorNext:
		return c.ID != 0 && c.PageBytes != 0 && c.WorkMemBytes == 0 && c.TempFileLimitBytes == 0
	case SQLCursorClose:
		return c.ID != 0 && c.PageBytes == 0 && c.WorkMemBytes == 0 && c.TempFileLimitBytes == 0
	}
	return false
}

func (r *ShardRequest) mutationCapturePresent() bool {
	return r != nil && (r.MutationCapture || r.MutationImageCapture)
}

const (
	MaxRepartitionTargets     = 256
	MaxRepartitionKeyColumns  = 64
	MaxExchangeAddressBytes   = 512
	MaxExchangeReducerColumns = 1024
)

// RepartitionTarget is one destination worker/partition. Address is retained
// as bytes on the wire and converted only at the cold socket-open boundary.
type RepartitionTarget struct {
	Address              []byte
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
	RoutingVersion       distribution.RoutingVersion
	OwnershipEpoch       distribution.OwnershipEpoch
}

func (t RepartitionTarget) canonical() bool {
	return len(t.Address) != 0 && len(t.Address) <= MaxExchangeAddressBytes &&
		utf8.Valid(t.Address) && bytes.IndexByte(t.Address, 0) < 0 &&
		len(t.Distribution) != 0 && len(t.Distribution) <= MaxPositionIdentityBytes &&
		utf8.ValidString(string(t.Distribution)) && bytes.IndexByte(byteview.Bytes(string(t.Distribution)), 0) < 0 &&
		len(t.Shard) != 0 && len(t.Shard) <= MaxPositionIdentityBytes &&
		utf8.ValidString(string(t.Shard)) && bytes.IndexByte(byteview.Bytes(string(t.Shard)), 0) < 0 &&
		t.AllocationGeneration != 0 && t.RoutingVersion != 0 && t.OwnershipEpoch != 0
}

// RepartitionRequest selects exact hash partitioning of a shard-local result.
// KeyColumns are result ordinals and use the query engine's exact GROUP BY
// identity. Operation/stage/attempt fence every destination mailbox retry.
type RepartitionRequest struct {
	Operation exchange.ID
	Stage     uint32
	Attempt   uint32
	Producer  uint16

	KeyColumns []uint16
	Targets    []RepartitionTarget

	BlockRows  uint32
	BlockBytes uint32
	MaxMemory  uint64
}

func (r RepartitionRequest) present() bool { return !r.Operation.IsZero() }

func (r RepartitionRequest) canonical() bool {
	fields := r.Stage != 0 || r.Attempt != 0 || r.Producer != 0 ||
		len(r.KeyColumns) != 0 || len(r.Targets) != 0 ||
		r.BlockRows != 0 || r.BlockBytes != 0 || r.MaxMemory != 0
	if !r.present() {
		return !fields
	}
	if r.Stage == 0 || r.Attempt == 0 ||
		len(r.KeyColumns) == 0 || len(r.KeyColumns) > MaxRepartitionKeyColumns ||
		len(r.Targets) == 0 || len(r.Targets) > MaxRepartitionTargets ||
		r.Producer >= exchange.MaxProducers ||
		!exchange.ValidBlockLimits(1, r.BlockRows, r.BlockBytes) ||
		r.MaxMemory == 0 || r.MaxMemory > exchange.MaxMailboxBytes ||
		uint64(len(r.Targets))*uint64(r.BlockBytes) > r.MaxMemory {
		return false
	}
	for i, column := range r.KeyColumns {
		for previous := range i {
			if r.KeyColumns[previous] == column {
				return false
			}
		}
	}
	for i := range r.Targets {
		if !r.Targets[i].canonical() {
			return false
		}
	}
	return true
}

// ExchangeOperation is one mailbox lifecycle or data command.
type ExchangeOperation uint8

const (
	ExchangeNone ExchangeOperation = iota
	ExchangeOpen
	ExchangePush
	ExchangePull
	ExchangeCancel
	ExchangeReduce
)

func (o ExchangeOperation) valid() bool { return o >= ExchangeOpen && o <= ExchangeReduce }

// ExchangeRequest carries raw attempt-fenced mailbox commands without SQL,
// JSON parsing, formatted identities, or a serialized query plan.
type ExchangeRequest struct {
	Operation ExchangeOperation
	Key       exchange.Key

	Producers       uint16
	QueuedBatches   uint16
	ProducerBatches uint16
	BufferedRows    uint64
	BufferedBytes   uint64
	TotalRows       uint64
	TotalBytes      uint64

	Batch exchange.Batch

	HasAck      bool
	AckProducer uint16
	AckSequence uint32

	// Output and the aggregate program are present only for ExchangeReduce.
	// The reducer drains Key, finalizes partition-local groups, and transfers
	// canonical result blocks into Output as producer zero.
	Output        exchange.Key
	Kinds         []distributedagg.Kind
	GroupKeys     []uint16
	MaxStateBytes uint64
	BlockRows     uint32
	BlockBytes    uint32
}

func (r ExchangeRequest) present() bool { return r.Operation != ExchangeNone }

func (r ExchangeRequest) canonical() bool {
	openFields := r.Producers != 0 || r.QueuedBatches != 0 || r.ProducerBatches != 0 ||
		r.BufferedRows != 0 || r.BufferedBytes != 0 || r.TotalRows != 0 || r.TotalBytes != 0
	batchFields := r.Batch.Producer != 0 || r.Batch.Sequence != 0 || r.Batch.Rows != 0 ||
		len(r.Batch.Data) != 0 || r.Batch.Final
	ackFields := r.HasAck || r.AckProducer != 0 || r.AckSequence != 0
	reduceFields := r.Output != (exchange.Key{}) || len(r.Kinds) != 0 || len(r.GroupKeys) != 0 ||
		r.MaxStateBytes != 0 || r.BlockRows != 0 || r.BlockBytes != 0
	if !r.present() {
		return r.Key == (exchange.Key{}) && !openFields && !batchFields && !ackFields && !reduceFields
	}
	if !r.Operation.valid() || r.Key.Operation.IsZero() {
		return false
	}
	switch r.Operation {
	case ExchangeOpen:
		return !batchFields && !ackFields && !reduceFields && (exchange.Spec{
			Key: r.Key, Producers: r.Producers, QueuedBatches: r.QueuedBatches,
			ProducerBatches: r.ProducerBatches, BufferedRows: r.BufferedRows,
			BufferedBytes: r.BufferedBytes, TotalRows: r.TotalRows, TotalBytes: r.TotalBytes,
		}).Valid()
	case ExchangePush:
		return !openFields && !ackFields && !reduceFields && canonicalExchangeBatch(r.Batch)
	case ExchangePull:
		return !openFields && !batchFields && !reduceFields &&
			((r.HasAck && r.AckProducer < exchange.MaxProducers) ||
				(!r.HasAck && r.AckProducer == 0 && r.AckSequence == 0))
	case ExchangeCancel:
		return !openFields && !batchFields && !ackFields && !reduceFields
	case ExchangeReduce:
		if openFields || batchFields || ackFields || r.Output.Operation.IsZero() ||
			r.Output.Operation != r.Key.Operation || r.Output.Attempt != r.Key.Attempt ||
			r.Output.Partition != r.Key.Partition || r.Output.Stage == r.Key.Stage ||
			len(r.Kinds) == 0 || len(r.Kinds) > MaxExchangeReducerColumns ||
			len(r.GroupKeys) == 0 || len(r.GroupKeys) > MaxRepartitionKeyColumns ||
			r.MaxStateBytes == 0 || r.MaxStateBytes > exchange.MaxMailboxBytes ||
			!exchange.ValidBlockLimits(uint32(len(r.Kinds)), r.BlockRows, r.BlockBytes) {
			return false
		}
		for i, column := range r.GroupKeys {
			if int(column) >= len(r.Kinds) || r.Kinds[column] != distributedagg.None {
				return false
			}
			for previous := range i {
				if r.GroupKeys[previous] == column {
					return false
				}
			}
		}
		for column, kind := range r.Kinds {
			if !kind.Valid() {
				return false
			}
			if kind == distributedagg.None {
				found := false
				for _, key := range r.GroupKeys {
					found = found || int(key) == column
				}
				if !found {
					return false
				}
			}
		}
		return true
	default:
		return false
	}
}

func canonicalExchangeBatch(batch exchange.Batch) bool {
	return batch.Producer < exchange.MaxProducers && batch.Rows <= exchange.MaxBatchRows &&
		len(batch.Data) <= int(exchange.MaxBatchBytes) &&
		((batch.Rows == 0 && len(batch.Data) == 0 && batch.Final) ||
			(batch.Rows != 0 && len(batch.Data) != 0)) &&
		(batch.Final || batch.Sequence != ^uint32(0))
}

// RowBatchRequest bounds one streamed row frame. It is an opt-in transport
// envelope, not another wire version: its absent zero value preserves the
// original request and response bytes.
type RowBatchRequest struct {
	BatchRows  uint32
	BatchBytes uint32
}

// Hard row-batch bounds keep one peer-selected frame small enough for pooled
// exchange workers while still matching a columnar execution block. The cell
// bound protects wide or all-null results whose wire bytes understate their
// decoded metadata footprint.
const (
	MaxRowBatchRows  uint32 = 64 << 10
	MaxRowBatchBytes uint32 = 4 << 20
	MaxRowBatchCells uint32 = 1 << 18
)

func (r RowBatchRequest) present() bool {
	return r.BatchRows != 0 || r.BatchBytes != 0
}

func (r RowBatchRequest) canonical() bool {
	if !r.present() {
		return true
	}
	return r.BatchRows != 0 && r.BatchRows <= MaxRowBatchRows &&
		r.BatchBytes != 0 && r.BatchBytes <= MaxRowBatchBytes
}

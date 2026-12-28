package shardservice

import (
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
)

// ResponseKind discriminates the shapes a ShardResponse can take.
type ResponseKind uint8

const (
	// ResponseInvalid is the zero value; the codec never encodes or decodes it.
	ResponseInvalid ResponseKind = iota
	// ResponseRows carries column metadata and a query result.
	ResponseRows
	// ResponseCompletion carries a DDL/DML affected-row count.
	ResponseCompletion
	// ResponseError carries a typed error frame.
	ResponseError
	// ResponseRowBatch carries one sequence-checked fragment of an opt-in row
	// stream. Sequence zero owns the schema; later batches carry only its count.
	ResponseRowBatch
	// ResponseRecords carries the raw stored bytes an internal command reads.
	ResponseRecords
)

// String renders the kind name for diagnostics.
func (k ResponseKind) String() string {
	switch k {
	case ResponseRows:
		return "Rows"
	case ResponseCompletion:
		return "Completion"
	case ResponseError:
		return "Error"
	case ResponseRowBatch:
		return "RowBatch"
	case ResponseRecords:
		return "Records"
	default:
		return "Invalid"
	}
}

// valid reports whether k names a real response member.
// AnswersRead reports whether a reply of kind k answers a read-only request:
// rows, records, or the error that stopped it.
func (k ResponseKind) AnswersRead() bool {
	return k == ResponseRows || k == ResponseRecords || k == ResponseError
}

func (k ResponseKind) valid() bool { return k >= ResponseRows && k <= ResponseRecords }

// ErrorKind is the closed set of typed failures a shard reports in an error
// frame. Each maps to exactly one admission or execution refusal.
type ErrorKind uint8

const (
	// ErrorInvalid is the zero value; the codec never encodes or decodes it.
	ErrorInvalid ErrorKind = iota
	// ErrorNotOwner reports a request for a distribution or shard this process
	// does not own.
	ErrorNotOwner
	// ErrorOwnershipEpoch reports a request whose fencing epoch does not match
	// the configured ownership epoch.
	ErrorOwnershipEpoch
	// ErrorRoutingVersion reports a request routed against a stale manifest
	// generation.
	ErrorRoutingVersion
	// ErrorDeadlineExceeded reports a request whose deadline elapsed before it
	// completed.
	ErrorDeadlineExceeded
	// ErrorResourceLimit reports a result that exceeded a byte or row limit.
	ErrorResourceLimit
	// ErrorMalformedRequest reports a request the shard could not accept as
	// well-formed.
	ErrorMalformedRequest
	// ErrorReadOnly reports a mutating statement carried by a read-only request.
	ErrorReadOnly
	// ErrorUnsupportedReadPolicy reports a consistency policy the leader-only
	// shard cannot prove yet.
	ErrorUnsupportedReadPolicy
	// ErrorCommitOutcomeUnknown reports a mutation whose durable completion
	// cannot be determined. Callers must not retry it without command identity.
	ErrorCommitOutcomeUnknown
	// ErrorPositionUnsupported reports that this shard has no replicated apply
	// position against which it can prove a session minimum.
	ErrorPositionUnsupported
	// ErrorPositionIdentity reports a minimum for a different distribution or
	// shard. A numerically larger index from another identity cannot satisfy it.
	ErrorPositionIdentity
	// ErrorPositionNotReached reports a valid, matching minimum above the
	// serving replica's applied index. The current service reserves this refusal
	// for a replicated apply path; it is never guessed from local storage state.
	ErrorPositionNotReached
	// ErrorShardAllocation reports a stale physical allocation generation for
	// an otherwise matching distribution and shard id.
	ErrorShardAllocation
	// ErrorTransactionConflict reports a durable transaction identity, revision,
	// digest, role, or state that conflicts with the requested transition.
	ErrorTransactionConflict
	// ErrorTransactionNotFound reports that the requested durable coordinator or
	// target role does not exist on this shard.
	ErrorTransactionNotFound
	// ErrorReadFenceBusy asks a coherent multi-shard reader to release any
	// partial cut and retry after an intersecting writer or target.
	ErrorReadFenceBusy
	// ErrorExchangeNotFound reports a mailbox key absent on this worker.
	ErrorExchangeNotFound
	// ErrorExchangeConflict reports an incompatible retry of an open command.
	ErrorExchangeConflict
	// ErrorExchangeSequence reports a producer sequence, digest, or consumer ack
	// that does not match the mailbox state.
	ErrorExchangeSequence
	// ErrorExchangeClosed reports a canceled or retired mailbox.
	ErrorExchangeClosed
	// ErrorUnauthorized is a definite pre-execution policy refusal.
	ErrorUnauthorized
	// ErrorReadCutNotClosed reports a closed-timestamp follower read whose
	// requested HLC ReadCut exceeds the replica's closed timestamp (or no closed
	// timestamp has been established).
	ErrorReadCutNotClosed
	// ErrorReadHistoryUnavailable reports an AS OF read below the replica's
	// retained before-image floor. Unlike ErrorReadCutNotClosed it never
	// succeeds by waiting: the history at that timestamp is gone on this
	// replica.
	ErrorReadHistoryUnavailable
	// ErrorCursorLost reports a paged read whose shard cursor is gone: it
	// expired without progress, or its replica restarted or lost the cursor
	// in a leadership change. Restarting the statement is safe while no row
	// of it has been delivered.
	ErrorCursorLost
)

// String renders the kind name for diagnostics.
func (k ErrorKind) String() string {
	switch k {
	case ErrorNotOwner:
		return "NotOwner"
	case ErrorOwnershipEpoch:
		return "OwnershipEpoch"
	case ErrorRoutingVersion:
		return "RoutingVersion"
	case ErrorDeadlineExceeded:
		return "DeadlineExceeded"
	case ErrorResourceLimit:
		return "ResourceLimit"
	case ErrorMalformedRequest:
		return "MalformedRequest"
	case ErrorReadOnly:
		return "ReadOnly"
	case ErrorUnsupportedReadPolicy:
		return "UnsupportedReadPolicy"
	case ErrorCommitOutcomeUnknown:
		return "CommitOutcomeUnknown"
	case ErrorPositionUnsupported:
		return "PositionUnsupported"
	case ErrorPositionIdentity:
		return "PositionIdentity"
	case ErrorPositionNotReached:
		return "PositionNotReached"
	case ErrorShardAllocation:
		return "ShardAllocation"
	case ErrorTransactionConflict:
		return "TransactionConflict"
	case ErrorTransactionNotFound:
		return "TransactionNotFound"
	case ErrorReadFenceBusy:
		return "ReadFenceBusy"
	case ErrorExchangeNotFound:
		return "ExchangeNotFound"
	case ErrorExchangeConflict:
		return "ExchangeConflict"
	case ErrorExchangeSequence:
		return "ExchangeSequence"
	case ErrorExchangeClosed:
		return "ExchangeClosed"
	case ErrorUnauthorized:
		return "Unauthorized"
	case ErrorReadCutNotClosed:
		return "ReadCutNotClosed"
	case ErrorReadHistoryUnavailable:
		return "ReadHistoryUnavailable"
	case ErrorCursorLost:
		return "CursorLost"
	default:
		return "Invalid"
	}
}

// valid reports whether k names a real error member.
func (k ErrorKind) valid() bool { return k >= ErrorNotOwner && k <= ErrorCursorLost }

// Column is one result column's metadata: its name and a PostgreSQL-style type
// OID the codec treats as opaque.
type Column struct {
	Name    string
	TypeOID int32
}

// Cell is one field of a raw record. When Null is true, Bytes is empty;
// otherwise Bytes holds the encoded value. Query results and exchange blocks
// hold typed cells instead, see ShardResponse.Rows.
type Cell struct {
	Null  bool
	Bytes []byte
}

// ShardResponse is a shard's reply to one request: a materialized row set, a
// completion count, or a typed error frame, selected by Kind.
type ShardResponse struct {
	Kind ResponseKind
	// observedA, observedB, and observedC pack an optional 12-byte HLC
	// ObservedTimestamp into existing 64-bit alignment padding (uint32/uint32/int32)
	// or a 1-byte presence flag + zero-sized slots (bool/struct{}/struct{}) on
	// 32-bit targets so legacy ShardResponse size and every field offset stay
	// byte-for-byte unchanged on all architectures.
	observedA observedSlotA

	// Columns names the columns of Rows or the fields of Records.
	Columns []Column
	// Rows holds a query result by column. It is set only for ResponseRows and
	// ResponseRowBatch, and a result with rows has as many columns as Columns.
	Rows colwire.Rows
	// Records holds the raw stored bytes an internal command reads: keys,
	// documents, locators, and statistics, which are not SQL values. It is set
	// only for ResponseRecords, and every record has len(Columns) fields.
	Records [][]Cell
	// RowBatch is present only for ResponseRowBatch. Sequence starts at zero and
	// Final terminates the request stream. ColumnCount gives continuation frames
	// an independently decodable row arity without repeating column names.
	RowBatch  RowBatchReply
	observedB observedSlotB

	// RowsAffected is set only for ResponseCompletion.
	RowsAffected int64

	// ErrorKind and ErrorMessage are set only for ResponseError.
	ErrorKind    ErrorKind
	observedC    observedSlotC
	ErrorMessage string

	// HasReadPosition selects ReadPosition on a row response and proves the
	// applied log cut from which the rows were read. The current leader-only
	// implementation has no replicated apply log and therefore leaves it false
	// on every successful strong read. When false, ReadPosition must be zero.
	HasReadPosition bool
	ReadPosition    Position

	// DocumentScan is present only on a successful raw scan page.
	DocumentScan DocumentScanReply

	// Transaction is present only on a successful transaction command. Its zero
	// value preserves the ordinary response encoding.
	Transaction TransactionReply
	// Exchange is present only on a successful exchange completion response.
	Exchange ExchangeReply
	// CursorID is nonzero on a page of a shard cursor that has more pages.
	CursorID uint64
}

// ExchangeReply acknowledges a mailbox command or carries one pull result.
// EOF is valid only for ExchangePull and carries no batch.
type ExchangeReply struct {
	Operation ExchangeOperation
	Batch     exchange.Batch
	EOF       bool
}

func (r ExchangeReply) present() bool { return r.Operation != ExchangeNone }

func (r ExchangeReply) canonical() bool {
	batchFields := r.Batch.Producer != 0 || r.Batch.Sequence != 0 || r.Batch.Rows != 0 ||
		len(r.Batch.Data) != 0 || r.Batch.Final
	if !r.present() {
		return !batchFields && !r.EOF
	}
	if !r.Operation.valid() {
		return false
	}
	if r.Operation != ExchangePull {
		return !r.EOF && !batchFields
	}
	if r.EOF {
		return !batchFields
	}
	return canonicalExchangeBatch(r.Batch)
}

// RowBatchReply is the framing metadata for one bounded row fragment.
type RowBatchReply struct {
	Sequence    uint32
	ColumnCount uint32
	Final       bool
}

// DocumentScanReply carries an owned exclusive resume cursor. Complete is true
// only when the shard snapshot had no later row. Present distinguishes an
// empty completed relation from the absent zero value.
type DocumentScanReply struct {
	Present  bool
	Complete bool
	Next     []byte
}

func (r DocumentScanReply) canonical() bool {
	if !r.Present {
		return !r.Complete && len(r.Next) == 0
	}
	return len(r.Next) <= maxFrameBody && (r.Complete || len(r.Next) != 0)
}

// RowsResponse builds a ResponseRows reply over columns and rows.
func RowsResponse(columns []Column, rows colwire.Rows) *ShardResponse {
	return &ShardResponse{Kind: ResponseRows, Columns: columns, Rows: rows}
}

// RecordsResponse builds a ResponseRecords reply.
func RecordsResponse(columns []Column, records [][]Cell) *ShardResponse {
	return &ShardResponse{Kind: ResponseRecords, Columns: columns, Records: records}
}

// CompletionResponse builds a ResponseCompletion reply with the affected-row
// count.
func CompletionResponse(rowsAffected int64) *ShardResponse {
	return &ShardResponse{Kind: ResponseCompletion, RowsAffected: rowsAffected}
}

// NewErrorResponse builds a typed error reply.
func NewErrorResponse(kind ErrorKind, message string) *ShardResponse {
	return &ShardResponse{Kind: ResponseError, ErrorKind: kind, ErrorMessage: message}
}

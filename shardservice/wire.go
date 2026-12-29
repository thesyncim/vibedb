package shardservice

import (
	"bytes"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The shard-service wire vocabulary: the request a gateway sends one leader,
// the response a shard returns, and the closed enums that discriminate their
// typed fields.
//
// The contract carries SQL text plus typed bound parameters, never a serialized
// execution plan or ConstraintProgram. Each shard parses and plans that SQL
// locally with the ordinary vibedb parser and planner, so no second frozen plan
// format is introduced anywhere. This mirrors the pgwire prepared-statement and
// typed-parameter model rather than inventing a distributed plan encoding.

// wireVersion is the first byte of every request and response body. A decoder
// rejects an unknown version rather than guessing an older or newer layout.
const wireVersion = 1

// TransactionOperation is the closed transaction command set. Ordinary
// requests leave it at TransactionNone and retain their existing wire shape.
// Stage commands carry the checksummed durable record itself; later
// commands address it by its raw 128-bit identity and expected revision.
type TransactionOperation uint8

const (
	TransactionNone TransactionOperation = iota
	TransactionStageCoordinator
	TransactionStageTarget
	TransactionLookupCoordinator
	TransactionLookupTarget
	TransactionCommitCoordinator
	TransactionApplyTarget
	TransactionAbortCoordinator
	TransactionAbortTarget
	TransactionRetireCoordinator
	TransactionReleaseTarget
	TransactionPrepareTarget
	TransactionScanCoordinator
	TransactionReadTarget
	TransactionAcquireReadFence
	TransactionReleaseReadFence
	// TransactionStageManifestCoordinator begins a descriptor-bound segmented
	// coordinator from one fixed-size VTCM record. TransactionStageManifestSegment
	// then appends canonical VTM1 pages in order. TransactionReadManifestSegment
	// returns one page without materializing the aggregate target set.
	TransactionStageManifestCoordinator
	TransactionStageManifestSegment
	TransactionReadManifestSegment
	// TransactionRecoveryLeaseCoordinator reports whether a staging
	// coordinator outlived its recovery lease. It writes nothing.
	TransactionRecoveryLeaseCoordinator
)

func (op TransactionOperation) valid() bool {
	return op >= TransactionStageCoordinator && op <= TransactionRecoveryLeaseCoordinator
}

func (op TransactionOperation) stages() bool {
	return op == TransactionStageCoordinator || op == TransactionStageTarget
}

func (op TransactionOperation) stagesManifestCoordinator() bool {
	return op == TransactionStageManifestCoordinator
}

func (op TransactionOperation) stagesManifestSegment() bool {
	return op == TransactionStageManifestSegment
}

func (op TransactionOperation) readsManifestSegment() bool {
	return op == TransactionReadManifestSegment
}

// TransactionRequest is the optional transaction envelope. Record aliases the
// request frame and is populated only by a stage operation. Every other
// operation uses ID and Revision; lookup permits Revision zero, while a state
// transition requires an exact nonzero revision for compare-and-swap replay.
type TransactionRequest struct {
	Operation TransactionOperation
	ID        distributedtxn.ID
	Revision  uint64
	// SegmentIndex is populated only by TransactionReadManifestSegment. Stage
	// requests obtain the canonical index from the checksummed VTM1 page.
	SegmentIndex uint32
	Record       []byte
	// ManifestSegment carries the canonical VTM1 page for segmented stage
	// operations. Coordinator begin carries Record=VTCM and page zero together,
	// so route identity is proven before the first journal write.
	ManifestSegment []byte
	// manifestMeta is a cold decoded-request sidecar. Keeping only a pointer in
	// TransactionRequest avoids adding two maximum-width shard identities to
	// every ordinary SQL, point-read, and transaction request value.
	manifestMeta *transactionManifestSegmentMeta
}

type transactionManifestSegmentMeta struct {
	valid           bool
	index           uint32
	firstTarget     uint64
	targetCount     uint32
	distribution    [distributedtxn.MaxShardIdentityBytes]byte
	shard           [distributedtxn.MaxShardIdentityBytes]byte
	distributionLen uint8
	shardLen        uint8
	routingVersion  uint64
	allocation      uint64
	ownershipEpoch  uint64
}

// GlobalIndexLookupRequest is the optional byte-native lookup envelope for a
// gateway-maintained global index relation. Relation and KeyTuples borrow the
// request frame. Tuples are strictly ordered and deduplicated. Unique selects
// exact point lookups; non-unique lookup seeks directly to each tuple and
// visits its contiguous locator-key prefix. One request pins one relation
// snapshot and shares result bounds across every tuple.
//
// The zero value is absent. An admitted lookup is read-only and mutually
// exclusive with SQL, parameters, and transaction commands. IndexID plus
// Incarnation fence delayed requests against physical relation reuse.
type GlobalIndexLookupRequest struct {
	Relation     []byte
	IndexID      uint64
	Incarnation  uint64
	KeyTuples    [][]byte
	LocatorCount uint8
	Unique       bool
}

// PrimaryKeyReadRequest replaces an ordinary SQL table scan with an exact,
// strictly ordered native-primary candidate set. Relation and
// MaxDocumentBytes bind the optional live point lane to one dense physical
// relation and its catalog-frozen value bound. PrimaryPaths fences the gateway
// descriptor against the shard's live SQL catalog (1..4 ordered PK pointers)
// before any row is read. The zero value is absent; all slices borrow the
// request frame.
type PrimaryKeyReadRequest struct {
	Relation         replication.RelationID
	MaxDocumentBytes uint32
	PrimaryPaths     [][]byte
	Keys             [][]byte
}

// MaxPrimaryKeyPaths bounds the column arity of a composite cluster primary key.
const MaxPrimaryKeyPaths = 4

// DocumentScanRequest is a resumable raw base-table scan for online index
// build/export workers. After is an exclusive native-primary cursor. The zero
// value is absent; slices borrow the request frame.
type DocumentScanRequest struct {
	Relation []byte
	After    []byte
}

func (r DocumentScanRequest) present() bool { return len(r.Relation) != 0 }

func (r DocumentScanRequest) canonical() bool {
	if !r.present() {
		return len(r.After) == 0
	}
	return len(r.Relation) <= 1<<16-1 && utf8.Valid(r.Relation) &&
		bytes.IndexByte(r.Relation, 0) < 0 && len(r.After) <= maxFrameBody
}

// FTSStatsRequest asks a shard to collect exact shard-local BM25 corpus
// statistics (tin.ShardStats) for (Table, Path, Query) over its local snapshot.
type FTSStatsRequest struct {
	Table   string
	Path    string
	Query   string
	ShardID uint32
}

func (r FTSStatsRequest) present() bool { return r.Table != "" }

func (r FTSStatsRequest) canonical() bool {
	if !r.present() {
		return r.Path == "" && r.Query == "" && r.ShardID == 0
	}
	return len(r.Table) <= 1<<16-1 && utf8.ValidString(r.Table) &&
		len(r.Path) > 0 && len(r.Path) <= 1<<16-1 && r.Path[0] == '/' && utf8.ValidString(r.Path) &&
		len(r.Query) <= maxFrameBody && utf8.ValidString(r.Query)
}

// FTSGlobalScoreRequest instructs the shard to score matching rows from its SQL
// query under exact cluster-wide tin.GlobalStats, populate ScoreCols, optionally
// sort/prune to TopK, and optionally strip the hidden TextCol.
type FTSGlobalScoreRequest struct {
	Query        string
	GlobalStats  []byte
	ScoreCols    []int32
	TextCol      int32
	StripTextCol bool
	OrderByScore bool
	ScoreAsc     bool
	TopK         uint32
}

func (r FTSGlobalScoreRequest) present() bool { return len(r.GlobalStats) != 0 }

func (r FTSGlobalScoreRequest) canonical() bool {
	if !r.present() {
		return r.Query == "" && len(r.ScoreCols) == 0 && r.TextCol == 0 &&
			!r.StripTextCol && !r.OrderByScore && !r.ScoreAsc && r.TopK == 0
	}
	if len(r.GlobalStats) > maxFrameBody || len(r.Query) > maxFrameBody || !utf8.ValidString(r.Query) {
		return false
	}
	if r.TextCol < -maxColumns || len(r.ScoreCols) > maxColumns {
		return false
	}
	for _, c := range r.ScoreCols {
		if c < -maxColumns {
			return false
		}
	}
	if (r.TopK > 0 || r.ScoreAsc) && !r.OrderByScore {
		return false
	}
	return true
}

func (r PrimaryKeyReadRequest) present() bool {
	return len(r.PrimaryPaths) != 0 || len(r.Keys) != 0
}

func (r PrimaryKeyReadRequest) canonical() bool {
	if !r.present() {
		return r.Relation == 0 && r.MaxDocumentBytes == 0 &&
			len(r.PrimaryPaths) == 0 && len(r.Keys) == 0
	}
	if len(r.PrimaryPaths) == 0 || len(r.PrimaryPaths) > MaxPrimaryKeyPaths || len(r.Keys) == 0 {
		return false
	}
	for i := range r.PrimaryPaths {
		p := r.PrimaryPaths[i]
		if len(p) == 0 || len(p) > 1<<16-1 || !utf8.Valid(p) {
			return false
		}
		for j := 0; j < i; j++ {
			if bytes.Equal(r.PrimaryPaths[j], p) {
				return false
			}
		}
	}
	// Legacy candidate envelopes carry no relation bound and continue through
	// the ordinary snapshot path. The live point lane requires both bounds so
	// a peer cannot widen either the physical relation or detached value.
	if (r.Relation == 0) != (r.MaxDocumentBytes == 0) ||
		r.Relation > replication.MaxRelationID ||
		r.MaxDocumentBytes > replication.MaxMutationValueBytes {
		return false
	}
	for i := range r.Keys {
		if len(r.Keys[i]) == 0 || len(r.Keys[i]) > maxFrameBody ||
			(i != 0 && bytes.Compare(r.Keys[i-1], r.Keys[i]) >= 0) {
			return false
		}
	}
	return true
}

func (r PrimaryKeyReadRequest) livePointEligible() bool {
	return r.present() && len(r.Keys) == 1 && r.Relation != 0 &&
		r.Relation <= replication.MaxRelationID && r.MaxDocumentBytes != 0 &&
		r.MaxDocumentBytes <= replication.MaxMutationValueBytes
}

func (r GlobalIndexLookupRequest) present() bool {
	return r.IndexID != 0
}

func (r GlobalIndexLookupRequest) canonical() bool {
	if !r.present() {
		return len(r.Relation) == 0 && r.Incarnation == 0 &&
			len(r.KeyTuples) == 0 && r.LocatorCount == 0 && !r.Unique
	}
	if len(r.Relation) == 0 || len(r.Relation) > 1<<16-1 ||
		len(r.KeyTuples) == 0 || len(r.KeyTuples) > maxParams ||
		!utf8.Valid(r.Relation) || bytes.IndexByte(r.Relation, 0) >= 0 ||
		r.Incarnation == 0 || r.LocatorCount == 0 || r.LocatorCount > 8 {
		return false
	}
	for i := range r.KeyTuples {
		if len(r.KeyTuples[i]) == 0 || len(r.KeyTuples[i]) > maxFrameBody ||
			r.KeyTuples[i][0] == 0 ||
			i != 0 && bytes.Compare(r.KeyTuples[i-1], r.KeyTuples[i]) >= 0 {
			return false
		}
	}
	return true
}

// TransactionRole discriminates the state returned by a transaction reply.
type TransactionRole uint8

const (
	TransactionRoleNone TransactionRole = iota
	TransactionRoleCoordinator
	TransactionRoleTarget
)

// TransactionRecordKind makes recovery payloads self-describing without
// guessing from magic bytes. The enum is part of the typed wire contract.
type TransactionRecordKind uint8

const (
	TransactionRecordNone TransactionRecordKind = iota
	TransactionRecordInlineCoordinator
	TransactionRecordTarget
	TransactionRecordManifestCoordinator
	TransactionRecordManifestSegment
)

// TransactionReply reports the durable state observed after a transaction
// command. Exactly one typed state is populated according to Role.
type TransactionReply struct {
	Role     TransactionRole
	ID       distributedtxn.ID
	Revision uint64
	// RecoveryExpired answers TransactionRecoveryLeaseCoordinator: the
	// staging coordinator outlived its recovery lease, so recovery may abort
	// it. Every other reply leaves it false.
	RecoveryExpired  bool
	CoordinatorState distributedtxn.CoordinatorState
	TargetState      distributedtxn.TargetState
	RecordKind       TransactionRecordKind
	// SegmentIndex is meaningful only for TransactionRecordManifestSegment and
	// repeats the authenticated page index for constant-time dispatch.
	SegmentIndex uint32
	// Record optionally carries the immutable coordinator stage record on lookup
	// and scan replies so recovery can reconstruct the fixed target set.
	Record []byte
}

// Equal compares the fixed state and optional byte-native recovery record.
func (r TransactionReply) Equal(other TransactionReply) bool {
	return r.Role == other.Role && r.ID == other.ID && r.Revision == other.Revision &&
		r.RecoveryExpired == other.RecoveryExpired &&
		r.CoordinatorState == other.CoordinatorState &&
		r.TargetState == other.TargetState && r.RecordKind == other.RecordKind &&
		r.SegmentIndex == other.SegmentIndex && bytes.Equal(r.Record, other.Record)
}

// ReadPolicy selects the consistency contract a read is served under. The enum
// ordering is a stable public safety contract and must not be reordered: the
// zero value is the strongest, leader-only policy.
type ReadPolicy uint8

const (
	// ReadStrong serves from the shard leader under its ownership/replication
	// authority. It is the zero value so callers that omit a policy are strong.
	ReadStrong ReadPolicy = iota
	// ReadSession serves causal session-consistent reads at or after the
	// request's HLC ReadCut, advancing the shard's HLC causally.
	ReadSession
	// ReadStale serves closed-timestamp follower (or leader) reads without
	// requiring a linearizable ReadIndex when ReadCut <= ClosedTimestamp. The
	// replica serves its applied state once that holds: at least as fresh as
	// ReadCut, not a snapshot at it. A replicated shard refuses an empty
	// ReadCut, which would be an unbounded staleness.
	ReadStale
	// ReadFollower serves a linearizable read from any replica of the group
	// once it has applied ReadAppliedFloor, the index a leader barrier
	// (ReplicatedReadBarrier) returned for this very read. It is read-only,
	// clock-free, and requires a nonzero floor.
	ReadFollower
)

// String renders the policy name for diagnostics.
func (p ReadPolicy) String() string {
	switch p {
	case ReadStrong:
		return "Strong"
	case ReadSession:
		return "Session"
	case ReadStale:
		return "Stale"
	case ReadFollower:
		return "Follower"
	default:
		return "Invalid"
	}
}

// valid reports whether p is a known policy value the codec may carry.
func (p ReadPolicy) valid() bool { return p <= ReadFollower }

// validReadAppliedFloor binds the floor to its policy: a ReadFollower request
// carries exactly one nonzero floor and every other policy carries none, so
// neither a missing barrier nor a stray floor has a valid encoding.
func validReadAppliedFloor(policy ReadPolicy, floor uint64) bool {
	return (policy == ReadFollower) == (floor != 0)
}

// ExecutionMode declares whether a request is permitted to mutate shard state.
// The zero value is deliberately read-only: a newly constructed or partially
// decoded request cannot acquire write authority by omission.
type ExecutionMode uint8

const (
	// ExecutionReadOnly permits SELECT, including WITH, set operations, and
	// EXPLAIN SELECT. The shard verifies the parsed statement kind before it
	// executes anything.
	ExecutionReadOnly ExecutionMode = iota
	// ExecutionReadWrite permits the direct shard protocol's existing DML and
	// DDL execution. Distributed gateways never select this mode.
	ExecutionReadWrite
)

// String renders the mode name for diagnostics.
func (m ExecutionMode) String() string {
	switch m {
	case ExecutionReadOnly:
		return "ReadOnly"
	case ExecutionReadWrite:
		return "ReadWrite"
	default:
		return "Invalid"
	}
}

func (m ExecutionMode) valid() bool { return m <= ExecutionReadWrite }

// ParamKind is the wire type of one bound parameter. It refines sql/driver's
// scalar/document split: Null, Bool, Number, and String are the scalar members
// (sql/driver ParamScalar), and Document is a complete JSON value (sql/driver
// ParamDocument).
type ParamKind uint8

const (
	// ParamInvalid is the zero value; no constructor produces it and the codec
	// refuses to encode or decode it.
	ParamInvalid ParamKind = iota
	// ParamNull binds SQL NULL.
	ParamNull
	// ParamBool binds a boolean scalar.
	ParamBool
	// ParamNumber binds an exact decimal scalar carried as its canonical JSON
	// number spelling, so numeric equality survives the wire without float
	// rounding.
	ParamNumber
	// ParamString binds a UTF-8 string scalar.
	ParamString
	// ParamDocument binds a complete JSON document (object, array, or scalar).
	ParamDocument
)

// String renders the kind name for diagnostics.
func (k ParamKind) String() string {
	switch k {
	case ParamNull:
		return "Null"
	case ParamBool:
		return "Bool"
	case ParamNumber:
		return "Number"
	case ParamString:
		return "String"
	case ParamDocument:
		return "Document"
	default:
		return "Invalid"
	}
}

// valid reports whether k names a real parameter member.
func (k ParamKind) valid() bool { return k >= ParamNull && k <= ParamDocument }

// Param is one typed bound parameter. Bool is meaningful only for ParamBool;
// Bytes carries the number spelling, UTF-8 string bytes, or document JSON for
// the other non-null kinds. Bytes is borrowed and must remain immutable until
// the request finishes; a decoded request owns the frame backing its slices.
type Param struct {
	Kind  ParamKind
	Bool  bool
	Bytes []byte
}

// Valid reports whether p names a real wire parameter member and carries a
// valid byte payload. This keeps malformed JSON and number spellings out of the
// routing and shard execution paths instead of deferring validation until SQL
// binding.
func (p Param) Valid() bool {
	switch p.Kind {
	case ParamNull, ParamBool:
		return len(p.Bytes) == 0
	case ParamString:
		return utf8.Valid(p.Bytes)
	case ParamNumber:
		_, ok := (vibejson.RawValue{Src: p.Bytes}).NumberBytes()
		return ok
	case ParamDocument:
		return vibejson.Valid(p.Bytes)
	default:
		return false
	}
}

// validSQLParameterTypes recognizes the canonical optional analysis metadata
// shared by direct shard requests and durable mutation batches. A present
// vector covers every bound parameter and contains at least one concrete type;
// an all-unspecified vector is represented by absence. Document parameters
// cannot simultaneously claim a scalar SQL input domain.
func validSQLParameterTypes(params []Param, parameterTypes []sqldriver.ParamType) bool {
	if len(parameterTypes) == 0 {
		return true
	}
	if len(parameterTypes) != len(params) || len(parameterTypes) > maxParams {
		return false
	}
	hasType := false
	for index, parameterType := range parameterTypes {
		if parameterType >= sqldriver.ParamTypeInvalid {
			return false
		}
		if parameterType == sqldriver.ParamTypeUnspecified {
			continue
		}
		if params[index].Kind == ParamDocument {
			return false
		}
		hasType = true
	}
	return hasType
}

// NullParam returns a SQL NULL parameter.
func NullParam() Param { return Param{Kind: ParamNull} }

// BoolParam returns a boolean scalar parameter.
func BoolParam(v bool) Param { return Param{Kind: ParamBool, Bool: v} }

// NumberParam returns an exact-decimal scalar parameter over spelling, a JSON
// number literal. The codec carries the spelling verbatim; the receiving shard
// binds it through the same exact-number path used by local equality.
func NumberParam(spelling string) Param { return NumberBytesParam(byteview.Bytes(spelling)) }

// NumberBytesParam returns an exact-decimal scalar parameter borrowing
// spelling. The caller must keep spelling immutable until the request finishes.
func NumberBytesParam(spelling []byte) Param { return Param{Kind: ParamNumber, Bytes: spelling} }

// StringParam returns a UTF-8 string scalar parameter.
func StringParam(s string) Param { return StringBytesParam(byteview.Bytes(s)) }

// StringBytesParam returns a UTF-8 scalar parameter borrowing value.
func StringBytesParam(value []byte) Param { return Param{Kind: ParamString, Bytes: value} }

// DocumentParam returns a complete-JSON-document parameter.
func DocumentParam(jsonText string) Param { return DocumentBytesParam(byteview.Bytes(jsonText)) }

// DocumentBytesParam returns a complete JSON parameter borrowing document.
func DocumentBytesParam(document []byte) Param {
	return Param{Kind: ParamDocument, Bytes: document}
}

// RuntimeValue materializes p as a byte-native value the local sql/driver
// Session accepts. Exact numbers use vibejson.RawValue so they remain distinct
// from unquoted UTF-8 strings without encoding/json.Number or a string copy;
// strings and documents remain borrowed byte slices.
func (p Param) RuntimeValue() any {
	switch p.Kind {
	case ParamNull:
		return nil
	case ParamBool:
		return p.Bool
	case ParamNumber:
		return vibejson.RawValue{Src: p.Bytes}
	case ParamString, ParamDocument:
		return p.Bytes
	default:
		return nil
	}
}

// RuntimeRef materializes p as a pointer-shaped runtime value using caller-owned
// scratch slots (numSlot for ParamNumber, strSlot for ParamString) so boxing
// into `any` performs zero heap allocations. The returned value borrows p.Bytes
// and the scratch slot for the duration of the statement call.
func (p *Param) RuntimeRef(numSlot *query.Number, strSlot *string) any {
	switch p.Kind {
	case ParamNull:
		return nil
	case ParamBool:
		return p.Bool
	case ParamNumber:
		*numSlot = query.Number(byteview.String(p.Bytes))
		return numSlot
	case ParamString:
		*strSlot = byteview.String(p.Bytes)
		return strSlot
	case ParamDocument:
		return &p.Bytes
	default:
		return nil
	}
}

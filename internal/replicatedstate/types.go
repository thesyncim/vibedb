// Package replicatedstate provides the bounded, unserved replicated apply
// adapter. It deliberately owns no SQL planning, Raft transport, or serving
// authority.
package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/resultformat"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// ResultFormatMutation is the fixed affected-row result grammar used by this
	// low-level mutation adapter. ResultApplied carries one canonical eight-byte
	// nonnegative count; every refusal and session-lifecycle result is empty.
	ResultFormatMutation uint16 = resultformat.Mutation
	// ResultFormatRouteGate carries exactly one canonical fixed routegate
	// Outcome in the completion envelope.
	ResultFormatRouteGate uint16 = resultformat.RouteGate
	// ResultFormatExecutionPin is the fixed transferable logical-pin proof
	// grammar. Values 3 and 4 are frozen for route-gate and request-ledger.
	ResultFormatExecutionPin uint16 = resultformat.ExecutionPin

	// Zero and unknown result codes are invalid.
	ResultApplied         uint32 = 1
	ResultStaleFence      uint32 = 2
	ResultUnknownRelation uint32 = 3
	ResultInvalidDocument uint32 = 4
	ResultTargetBound     uint32 = 5
	ResultWrongShard      uint32 = 6
	ResultSessionRetired  uint32 = 7
	ResultSessionOpened   uint32 = 8
	ResultSessionRenewed  uint32 = 9
	ResultSessionRevoked  uint32 = 10
	ResultIndexConflict   uint32 = 11
	// ResultIntentBusy is the deterministic ordinary-mutation refusal emitted
	// while an active distributed transaction owns the exact relation key. In
	// the transaction result format it is also the retained direct-write intent
	// refusal; ResultTransactionConflict is the transaction-control CAS loss.
	ResultIntentBusy uint32 = 12
	// ResultRequestLedgerConflict is a deterministic request identity,
	// revision, or byte-CAS conflict. The retained state remains authoritative.
	ResultRequestLedgerConflict uint32 = 13
	// ResultRequestLedgerCapacity is a deterministic upfront reservation
	// refusal; no partial builder state is published.
	ResultRequestLedgerCapacity uint32 = 14
	// ResultRequestLedgerNotFound is a stateless non-creation CAS refusal.
	ResultRequestLedgerNotFound uint32 = 15
	// ResultRequestLedgerWrongRange is a stateless stale-route/range-authority
	// refusal. No ledger row was mutated on that group.
	ResultRequestLedgerWrongRange uint32 = 16
	// ResultRouteGate identifies the fixed route-gate outcome grammar.
	ResultRouteGate uint32 = 13

	// Data refusals are deterministic user-data failures that a retry of the
	// same mutation refuses identically. They are distinct from
	// ResultIndexConflict, which remains the concurrency conflict (a failed
	// digest or absence check, a foreign intent, a CAS mismatch on control
	// rows) that a fresh attempt may pass. A data refusal aborts exactly like
	// a conflict: a prepare that meets one votes abort, retains the same
	// compact witness, and installs no intent.
	//
	// ResultKeyExists refuses an insert-only put (MutationPutAbsent) of a key
	// that is already present, whether the row predates the statement or a
	// concurrent insert won the race.
	ResultKeyExists uint32 = 17
	// ResultUniqueIndexViolation refuses a unique global-index entry already
	// owned by a different row.
	ResultUniqueIndexViolation uint32 = 18
	// ResultNotNullViolation refuses a document that lacks, or holds null
	// for, a path the relation declares NOT NULL.
	ResultNotNullViolation uint32 = 19
	// ResultTypeViolation refuses a document whose value at a declared path
	// has a type the relation's declaration does not admit.
	ResultTypeViolation uint32 = 20

	MaxRouteGateCompletionEnvelopeBytes = replication.MaxEmptyResultCompletionEnvelopeBytes + routegate.OutcomeBytes

	// MaxStateEnvelopeBytes bounds the fixed publication record. Its compact
	// 408-byte header (448 bytes when transaction accounting is present), two
	// 255-byte identities, checksum, and a deterministic protobuf
	// with at most 64 ten-byte member IDs fit below 1.6 KiB; 2 KiB retains a
	// format margin without inflating every hidden table. Session metadata
	// and completion slots are independently bounded by their compact codecs.
	// MaxRetainedSessions caps live sessions, and so their authority
	// bindings: a binding lives exactly as long as its session. The retry ring
	// is additionally bounded by RetryWindow; neither structure grows with
	// operation count.
	MaxStateEnvelopeBytes   = 2 << 10
	MaxRetainedSessions     = 1 << 20
	MaxRetainedTransactions = 1 << 20
	// MaxActiveExecutionPins caps the pins a ledger-home group holds at
	// once. A pin record exists only from its request's acquisition to the
	// terminal entry that releases it, so the cap bounds requests in flight.
	// An Acquire over it is refused at admission as ErrAdmissionBound, a
	// bound its proposer retries, and applies once requests finish.
	MaxActiveExecutionPins          = 1 << 20
	MaxSessionRetryWindow           = 256
	MaxStaticBootstrapBytes         = 1 << 20
	MaxStaticBootstrapEnvelopeBytes = MaxStaticBootstrapBytes + MaxStateEnvelopeBytes
	MaxDistinctMutations            = 256
	MaxStaticBootstrapMembers       = 64
)

var (
	ErrInvalidBinding              = errors.New("replicatedstate: invalid shard binding")
	ErrInvalidOptions              = errors.New("replicatedstate: invalid options")
	ErrInvalidTable                = errors.New("replicatedstate: invalid collection profile")
	ErrStateCorrupt                = errors.New("replicatedstate: corrupt state record")
	ErrCompletionCorrupt           = errors.New("replicatedstate: corrupt completion record")
	ErrCompletionNotFound          = errors.New("replicatedstate: completion not found")
	ErrCompletionBufferSmall       = errors.New("replicatedstate: completion destination is too small")
	ErrCompletionPublication       = errors.New("replicatedstate: completion snapshot does not match publication")
	ErrCompletionWorkspaceBusy     = errors.New("replicatedstate: completion lookup workspace is busy")
	ErrRetryRetired                = errors.New("replicatedstate: retry is outside the retained session window")
	ErrRequestConflict             = errors.New("replicatedstate: client sequence conflicts with retained command")
	ErrSessionEpoch                = errors.New("replicatedstate: invalid client session epoch")
	ErrSessionSequence             = errors.New("replicatedstate: client sequence is not the next session sequence")
	ErrSessionAck                  = errors.New("replicatedstate: client acknowledgement regressed")
	ErrSessionActive               = errors.New("replicatedstate: current client session is still active")
	ErrSessionRetired              = errors.New("replicatedstate: client session is retired")
	ErrSessionReleased             = errors.New("replicatedstate: client session release is complete")
	ErrSessionLeaseDeadline        = errors.New("replicatedstate: client session lease deadline does not match")
	ErrStaleCommand                = errors.New("replicatedstate: command has a stale mutable fence")
	ErrWrongBinding                = errors.New("replicatedstate: command belongs to another shard binding")
	ErrApplySequence               = errors.New("replicatedstate: invalid apply sequence")
	ErrApplyPoisoned               = errors.New("replicatedstate: machine is poisoned; reopen required")
	ErrStaticSnapshotOnly          = errors.New("replicatedstate: only the exact static bootstrap snapshot is supported")
	ErrAdmissionBound              = errors.New("replicatedstate: command exceeds the frozen apply profile")
	ErrSchemaProfile               = errors.New("replicatedstate: requires an exact authenticated collection validation profile")
	ErrInconsistentSnapshot        = errors.New("replicatedstate: coherent snapshot disagrees with publication")
	ErrCodecAlias                  = errors.New("replicatedstate: codec input aliases destination append region")
	ErrSnapshotArtifact            = errors.New("replicatedstate: corrupt snapshot artifact")
	ErrSnapshotArtifactBound       = errors.New("replicatedstate: snapshot artifact exceeds its bounded format")
	ErrSnapshotStage               = errors.New("replicatedstate: invalid snapshot staging state")
	ErrSnapshotStageIncomplete     = errors.New("replicatedstate: snapshot staging is incomplete")
	ErrSnapshotStageOutcomeUnknown = errors.New("replicatedstate: snapshot staging durability outcome is unknown")
	ErrSnapshotBase                = errors.New("replicatedstate: invalid snapshot base certificate")
	ErrStagedSnapshot              = errors.New("replicatedstate: invalid staged snapshot initialization")
	ErrOwnershipTransition         = errors.New("replicatedstate: invalid ownership transition")
	ErrSchemaTransition            = errors.New("replicatedstate: invalid schema transition")
	// ErrReplicaDiverged reports that this replica's rows are not the rows the
	// group's log produced. The replica stops; only replacing it repairs it.
	ErrReplicaDiverged = errors.New("replicatedstate: this replica's rows differ from its group's; " +
		"keep this node stopped and replace it from the other replicas " +
		"(docs/operations/node-failure.md, \"A replica's rows differ from its group's\")")
	ErrSchemaTransitionPending = errors.New("replicatedstate: schema transition requires target activation")
)

// ErrExecutionPinRefused is the admission refusal of an execution-pin
// transition the pin's replicated state refuses: the pin is absent and no
// Sealed request names its binding, or the record no longer matches the
// transition's expected controller, epoch, lease or holder. Nothing was
// proposed. It is distinct from ErrAdmissionBound, a capacity or profile
// bound, so a proposer tells a refused transition from backpressure.
var ErrExecutionPinRefused = errors.New("replicatedstate: execution-pin transition refused by the pin's replicated state")

// Binding is the exact shard and recovery lineage owned by one Machine.
// ReplicaSetVersion is intentionally absent: it is applied publication state.
type Binding struct {
	ClusterID             replication.ID128
	ClusterIncarnation    replication.ID128
	TopologyRecoveryEpoch uint64
	Distribution          string
	Shard                 string
	AllocationGeneration  uint64
	ShardIncarnation      replication.ID128
	GroupID               replication.ID128

	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	RoutingVersion         uint64
	RouteGeneration        uint64
	// OwnedRange is the exact currently published half-open keyspace range.
	// Unlike the immutable physical validation profile, it advances with an
	// ownership transition and fences new reads and mutations immediately even
	// while transferred rows remain available for later certified pruning.
	OwnedRange distribution.KeyRange
}

func (b Binding) validate() error {
	if b.ClusterID == (replication.ID128{}) ||
		b.ClusterIncarnation == (replication.ID128{}) ||
		b.ShardIncarnation == (replication.ID128{}) ||
		b.GroupID == (replication.ID128{}) ||
		b.TopologyRecoveryEpoch == 0 || b.AllocationGeneration == 0 ||
		b.ActivePolicyGeneration == 0 || b.ProtectionEpoch == 0 ||
		b.OwnershipEpoch == 0 || b.SchemaGeneration == 0 ||
		b.RoutingVersion == 0 || b.RouteGeneration == 0 || !b.OwnedRange.Valid() ||
		(b.OwnedRange.End.Max && b.OwnedRange.End.Point != (distribution.KeyspacePoint{})) {
		return ErrInvalidBinding
	}
	if b.Distribution == "" || len(b.Distribution) > replication.MaxIdentityBytes ||
		!utf8.ValidString(b.Distribution) || strings.IndexByte(b.Distribution, 0) >= 0 ||
		b.Shard == "" || len(b.Shard) > replication.MaxIdentityBytes ||
		!utf8.ValidString(b.Shard) || strings.IndexByte(b.Shard, 0) >= 0 {
		return ErrInvalidBinding
	}
	return nil
}

// ValidationProfile is a construction-time assertion about the exact
// table validation contract.
type ValidationProfile uint8

const (
	// ValidationOpaqueBinary is reserved for the hidden system table. It
	// requires durable opaque-value mode, a zero ValidationDigest, and no
	// MutationValidator.
	ValidationOpaqueBinary ValidationProfile = 1

	// ValidationDeterministicMutation adds a caller-supplied deterministic
	// mutation contract, including explicit wrong-shard refusals. It requires a
	// nonzero ValidationDigest and a non-nil MutationValidator.
	ValidationDeterministicMutation ValidationProfile = 2
)

// MutationValidation is the closed result grammar returned by a
// MutationValidator. Zero and unknown values fail closed.
type MutationValidation uint8

const (
	MutationValidationAccept MutationValidation = iota + 1
	MutationValidationInvalid
	MutationValidationTargetBound
	MutationValidationWrongShard
	// MutationValidationNotNull and MutationValidationType are invalid
	// documents whose failure is the relation's declared NOT NULL or column
	// type. A validator that cannot tell returns MutationValidationInvalid.
	MutationValidationNotNull
	MutationValidationType
)

// ResultDataRefusal reports a deterministic user-data refusal: one that the
// same mutation meets again on every retry. ResultIndexConflict and the
// transaction conflicts are not data refusals.
func ResultDataRefusal(code uint32) bool {
	return code >= ResultKeyExists && code <= ResultTypeViolation
}

// transactionRejectedVote reports a prepare outcome that votes abort on a
// condition of the target's data: a concurrency conflict or a data refusal.
func transactionRejectedVote(code uint32) bool {
	return code == ResultIndexConflict || ResultDataRefusal(code)
}

// mutationValidationResult maps a refused validation to its result code.
func mutationValidationResult(validation MutationValidation) (uint32, bool) {
	switch validation {
	case MutationValidationInvalid:
		return ResultInvalidDocument, true
	case MutationValidationTargetBound:
		return ResultTargetBound, true
	case MutationValidationWrongShard:
		return ResultWrongShard, true
	case MutationValidationNotNull:
		return ResultNotNullViolation, true
	case MutationValidationType:
		return ResultTypeViolation, true
	}
	return 0, false
}

// MutationValidator supplies the deterministic application-specific portion
// of ValidationDeterministicMutation. Implementations must be pure for a fixed
// ValidationDigest and must not retain any input slices.
//
// ValidatePut is also used to validate every existing row during Open.
// ValidateDelete receives the current snapshot value when found is true and a
// nil current value otherwise. In particular, an absent delete remains
// available for deterministic validation before no-op elimination.
type MutationValidator interface {
	ValidatePut(key, value []byte) MutationValidation
	ValidateDelete(key, current []byte, found bool) MutationValidation
}

// TimedMutationValidator judges a row by rules that read the clock. times are
// the writing statement's, from the entry; nil when the entry carries none. A
// timed row on a relation without this validator is refused.
type TimedMutationValidator interface {
	ValidatePutAt(key, value []byte, times *hlc.StatementTimes) MutationValidation
}

// ConflictMutationValidator owns a closed deterministic conflict program under
// the relation's authenticated validation/apply contract. It validates the
// candidate and all referenced columns on both branches, and evaluates the
// condition only when found, then assignments only when it is true. A false or
// unknown condition returns current and matched=false. The canonical result may
// borrow candidate or current; no input or snapshot slice is retained.
// The machine independently validates the result's schema, key and ownership.
type ConflictMutationValidator interface {
	MaterializeConflict(key, candidate, program, current []byte, found bool, times *hlc.StatementTimes) (value []byte, matched bool, validation MutationValidation)
}

// DeclaredSchemaValidator is a cold construction-time contract. A typed
// table is admissible only when its deterministic validator authenticates
// the exact immutable durable schema and commits it in ValidationDigest.
// ValidatePut must enforce that same declaration before any durable mutation.
type DeclaredSchemaValidator interface {
	MutationValidator
	ValidateTableSchema(*store.Schema) bool
}

func (t TableTarget) schemaMatches() bool {
	if !t.Table.HasSchema() {
		return true
	}
	validator, ok := t.Validator.(DeclaredSchemaValidator)
	return t.Validation == ValidationDeterministicMutation && ok && validator.ValidateTableSchema(t.Table.Schema())
}

// OwnershipMutationValidator proves the actual placement point encoded by a
// mutation key against the current durable ownership range. It is deliberately
// separate from MutationValidator: reopen and snapshot auditing must continue
// to validate retained transferred rows against the immutable physical image.
type OwnershipMutationValidator interface {
	ValidatePutOwnership(key, value []byte, owned distribution.KeyRange) MutationValidation
	ValidateDeleteOwnership(key, current []byte, found bool, owned distribution.KeyRange) MutationValidation
}

// OwnershipPointValidator proves the actual placement point encoded by a
// point-read key. Relations whose key grammar cannot prove placement do not
// implement it and are not silently treated as range-addressable.
type OwnershipPointValidator interface {
	ValidatePointOwnership(key []byte, owned distribution.KeyRange) MutationValidation
}

// GlobalIndexPlacementValidator exposes the canonical point parser and
// immutable physical range authenticated by a relation's ValidationDigest.
// Relations without it remain usable but cannot issue O(1) split proofs.
type GlobalIndexPlacementValidator interface {
	GlobalIndexPlacementPoint(key []byte) (distribution.KeyspacePoint, bool)
	GlobalIndexPlacementRange() distribution.KeyRange
}

// AttemptedMutationKeys is an opaque view of the exact distinct user keys in
// one planned durable transition. Key bytes are borrowed and remain valid only
// for the synchronous observer call.
type AttemptedMutationKeys struct {
	changes []finalMutation
}

// Len reports the number of exact distinct changed keys.
func (keys AttemptedMutationKeys) Len() int { return len(keys.changes) }

// Key returns the key at index. It panics when index is out of range. The
// returned bytes are borrowed and must be cloned before retention.
func (keys AttemptedMutationKeys) Key(index int) []byte { return keys.changes[index].key }

// MutationAttemptObserver is invoked synchronously before ApplyNormal or
// ApplyNormalBatch returns after the configured durable update has been
// attempted with nonempty user changes. A batch supplies the exact sorted union
// of changed keys across its selected logical prefix, including keys whose
// final net value equals the initial cut. This deliberately includes definite
// and outcome-unknown failures. updateErr is the exact durable-update result. A
// caller that needs to publish conflict clocks only for actual or uncertain
// storage publication must compare the table Generation captured before
// Apply, inspect PersistenceError, and conservatively accept an updateErr
// classified ErrCommitOutcomeUnknown. Implementations must not retain key
// slices or reenter the Machine.
type MutationAttemptObserver func(AttemptedMutationKeys, error)

// TableLimits repeats the table's frozen durable bounds at the
// integration boundary. Open compares every value to the live handle, so a
// catalog/profile mismatch fails before any command can be proposed.
type TableLimits struct {
	MaxKeyBytes          int
	MaxDocumentBytes     int
	MaxDistinctMutations int
	MaxBatchBytes        int
}

// TableTarget binds a durable handle to its deterministic validation and
// admission profile.
type TableTarget struct {
	Table                  *durable.Table
	Validation             ValidationProfile
	ValidationDigest       [32]byte
	Validator              MutationValidator
	ObserveMutationAttempt MutationAttemptObserver
	Limits                 TableLimits
}

// UserTable is the single logical table owned by a Machine.
type UserTable struct {
	Name         string
	Target       TableTarget
	LocalIndexes []store.IndexDefinition
}

func (t TableTarget) validate() error {
	if t.Table == nil || !t.schemaMatches() ||
		(!t.Table.HasSynchronousDurability() && !t.Table.HasWALBackedCheckpointGroup()) ||
		!t.Table.SupportsUpdate() {
		return ErrSchemaProfile
	}
	zeroDigest := t.ValidationDigest == ([32]byte{})
	switch t.Validation {
	case ValidationOpaqueBinary:
		if !t.Table.HasOpaqueValues() || !zeroDigest || t.Validator != nil {
			return fmt.Errorf("%w: opaque validation requires opaque storage, zero digest, and no validator", ErrInvalidTable)
		}
	case ValidationDeterministicMutation:
		if t.Table.HasOpaqueValues() || zeroDigest || t.Validator == nil {
			return fmt.Errorf("%w: deterministic validation requires digest and validator", ErrInvalidTable)
		}
	default:
		return fmt.Errorf("%w: unknown validation profile", ErrInvalidTable)
	}
	l := t.Limits
	if l.MaxKeyBytes <= 0 || l.MaxDocumentBytes <= 0 ||
		l.MaxDistinctMutations <= 0 || l.MaxBatchBytes <= 0 {
		return ErrInvalidTable
	}
	if l.MaxKeyBytes != t.Table.MaxKeyBytes() ||
		l.MaxDocumentBytes != t.Table.MaxDocumentBytes() ||
		l.MaxDistinctMutations != t.Table.MaxBatchDocuments() ||
		l.MaxBatchBytes != t.Table.MaxBatchBytes() {
		return fmt.Errorf("%w: explicit limits differ from durable handle", ErrInvalidTable)
	}
	return nil
}

// Options fixes the cross-table and bounded-session admission profile.
// Zero values fail closed.
type Options struct {
	// ResumeLedgerBootstrap permits opening a private, partially imported
	// successor for BootstrapRequestLedgerSplit only. Normal serving must
	// omit it. No ledger reads or applies are allowed while importing.
	ResumeLedgerBootstrap bool
	// BootstrapRows permits only a verified single-table image at genesis.
	BootstrapRows uint64
	TxnLimits     durable.TxnLimits
	MaxSessions   uint64
	RetryWindow   uint16
	// RequestLedgerCapacityBytes is the exact replicated resident+future-byte
	// budget for this dedicated ledger group. Zero, together with a zero cleanup
	// reserve, disables request-ledger commands on ordinary data groups.
	RequestLedgerCapacityBytes uint64
	// RequestLedgerCleanupReserveBytes is carved out from capacity so Create
	// cannot starve ACK, recovery, or bounded tombstone-authorized GC.
	RequestLedgerCleanupReserveBytes uint64
	// RequestLedgerRange is immutable authority for one dedicated ledger Raft
	// group. End is exclusive; an all-zero End denotes the 2^256 upper bound so
	// the last range can cover the complete digest space without a sentinel key.
	// Identity is carried by every ledger command and prevents a stale router
	// from treating a different group/range generation as authoritative.
	RequestLedgerRange RequestLedgerRange
	TransitionCapture  TransitionCapture
	// TransitionCaptureFactory deterministically reconstructs a capture from a
	// Raft-applied activation witness before Open permits subsequent apply.
	TransitionCaptureFactory func(SplitCaptureActivation) (TransitionCapture, error)
	// SplitCaptureHeader recognizes the header record (key zero) of a split
	// source capture. The reserved capture table is shared with schema
	// builds; only records under a recognized split header are reclaimed as a
	// retired split capture's backlog when no activation row names them.
	SplitCaptureHeader func(header []byte) bool
	// candidateProof opens a non-serving machine only to prove a staged
	// snapshot image when the caller supplies no TransitionCaptureFactory. It
	// reattaches no capture and reclaims nothing, so the staged capture image
	// stays exactly as certified; a machine that deferred a capture this way
	// is fenced from apply.
	candidateProof bool
	// beforeImagePool replaces the process-wide before-image pool; only
	// tests set it.
	beforeImagePool *beforeImagePool
	// executionPinBound replaces MaxActiveExecutionPins when nonzero; only
	// tests set it.
	executionPinBound uint64
	// TransactionRetentionWindow overrides DefaultTransactionRetentionWindow
	// (in applied Raft entries) before retired TransactionControl records become
	// eligible for bounded reclamation. Zero uses DefaultTransactionRetentionWindow.
	TransactionRetentionWindow uint64
	// MaxRetainedTransactions optionally lowers the retained TransactionControl
	// ceiling below the package constant MaxRetainedTransactions (1<<20). Zero
	// uses MaxRetainedTransactions.
	MaxRetainedTransactions uint64
	// TransitionCaptureTarget reserves an authenticated target in the
	// fixed checkpoint membership before capture begins. A non-nil capture must
	// name this exact target. It may be installed later under the Machine lock.
	TransitionCaptureTarget TransitionCaptureTarget
	// CheckpointGroup selects the replay-backed replicated apply lane. The
	// group must exclusively own the exact system and user tables before
	// Open. Ordinary callers leave it nil and retain per-transition synchronous
	// UpdateTables semantics.
	CheckpointGroup *durable.CheckpointGroup
	// SchemaTransition is required only when the durable state's last record is
	// RecordSchema. It lets first target-generation reopen authenticate the full
	// Raft entry commitment against the independently selected checkpoint
	// membership and catalog CAS. Later ordinary entries no longer need it.
	SchemaTransition          []byte
	SchemaMembershipWitness   durable.CheckpointMembershipWitness
	SchemaAuthorizationDigest [sha256.Size]byte
	SchemaCatalogCASDigest    [sha256.Size]byte
	// SchemaSourceRecovery permits only authenticated recovery of a retired
	// source bundle. It never grants serving authority or selects target files.
	SchemaSourceRecovery *SchemaSourceRecoveryProof
	// SchemaImageAudit optionally reuses an opaque preflight row audit for the
	// first target open at RecordSchema. System/session validation and all
	// transition, checkpoint and catalog proofs remain mandatory. A mismatch
	// fails closed instead of performing a surprise scan under the write fence.
	SchemaImageAudit *SchemaImageAudit
	// RelationStorage creates the storage of relations that metadata-only
	// manifest steps add to the bundle. A machine without it refuses no step
	// but fails on applying one that adds a relation.
	RelationStorage RelationStorage
}

// ManifestRelation is the complete, replica-independent description of a
// relation a metadata-only step adds. Every field enters the relation
// manifest, so every replica derives the same manifest from the record.
type ManifestRelation struct {
	Name             string
	Kind             RelationKind
	GlobalIndex      GlobalIndexProfile
	ValidationDigest [sha256.Size]byte
	Limits           TableLimits
}

// RelationStorage is the replica-local storage of relations that
// metadata-only manifest steps add. The machine calls it while applying the
// step at index applied, before the step's group update, so a WAL-backed
// group records the change at exactly that index
// (CheckpointGroup.AddMemberAt). The call must be replay-safe: applying the
// same index again after a crash repeats it.
type RelationStorage interface {
	// CreateRelation creates the empty storage of relation and returns its
	// target, validated against relation by the machine.
	CreateRelation(applied uint64, relation ManifestRelation) (TableTarget, error)
}

// SchemaSourceRecoveryProof binds the original catalog preparation to its
// exact durable Raft entry and source checkpoint membership.
type SchemaSourceRecoveryProof struct {
	Command             []byte
	Membership          durable.CheckpointMembershipWitness
	AuthorizationDigest [sha256.Size]byte
	CatalogCASDigest    [sha256.Size]byte
	SourceApplied       uint64
	// CommittedCommand is the exact WAL command when a replica-local catalog
	// CAS makes it byte-distinct from Command. All other semantics must match.
	CommittedCommand []byte
}

// RequestLedgerRange is the immutable, apply-contract-bound authority interval
// for a dedicated request-ledger group. It is deliberately not topology state:
// this safe point refuses online range changes and requires a fresh certified
// group for a different interval.
type RequestLedgerRange struct {
	Start    requestledger.LedgerHome
	End      requestledger.LedgerHome
	Identity requestledger.Digest
}

func (r RequestLedgerRange) enabled() bool {
	return r.Start != (requestledger.LedgerHome{}) ||
		r.End != (requestledger.LedgerHome{}) || r.Identity != (requestledger.Digest{})
}

func (r RequestLedgerRange) valid() bool {
	if r.Identity == (requestledger.Digest{}) {
		return false
	}
	// Zero End is the canonical unbounded upper endpoint. A bounded interval
	// must be nonempty under bytewise digest order.
	return r.End == (requestledger.LedgerHome{}) || bytes.Compare(r.Start[:], r.End[:]) < 0
}

func (r RequestLedgerRange) contains(home requestledger.LedgerHome) bool {
	if !r.valid() || bytes.Compare(home[:], r.Start[:]) < 0 {
		return false
	}
	return r.End == (requestledger.LedgerHome{}) || bytes.Compare(home[:], r.End[:]) < 0
}

func (o Options) validate() error {
	if o.SchemaImageAudit != nil && (len(o.SchemaTransition) == 0 || o.SchemaSourceRecovery != nil) {
		return ErrSchemaTransition
	}
	if o.MaxSessions == 0 || o.MaxSessions > MaxRetainedSessions ||
		o.RetryWindow == 0 || o.RetryWindow > MaxSessionRetryWindow ||
		(o.MaxRetainedTransactions != 0 && (o.MaxRetainedTransactions < 4 || o.MaxRetainedTransactions > MaxRetainedTransactions)) ||
		o.TxnLimits.MaxTables < 2 ||
		o.TxnLimits.MaxDocuments < 4 || o.TxnLimits.MaxBytes <= 0 {
		return ErrInvalidOptions
	}
	ledgerEnabled := o.RequestLedgerCapacityBytes != 0 ||
		o.RequestLedgerCleanupReserveBytes != 0 || o.RequestLedgerRange.enabled()
	if ledgerEnabled && (o.RequestLedgerCapacityBytes == 0 ||
		o.RequestLedgerCleanupReserveBytes == 0 ||
		o.RequestLedgerCleanupReserveBytes >= o.RequestLedgerCapacityBytes ||
		o.RequestLedgerCapacityBytes > uint64(^uint64(0)>>1) ||
		!o.RequestLedgerRange.valid()) {
		return ErrInvalidOptions
	}
	return nil
}

// RequestConflictError identifies the retained session key involved in a
// sequence reuse. The original result remains authoritative and is not replaced.
type RequestConflictError struct {
	Key [32]byte
}

func (e *RequestConflictError) Error() string {
	return fmt.Sprintf("%v: %x", ErrRequestConflict, e.Key)
}

func (e *RequestConflictError) Is(target error) bool { return target == ErrRequestConflict }

// CompletionLookup owns an exact completion envelope detached from storage.
type CompletionLookup struct {
	Key             [32]byte
	Bytes           []byte
	AppliedSequence uint64
}

// RequestLedgerUsage is the constant-size, replicated admission/accounting
// witness for one dedicated ledger group. Resident and Reserved are disjoint;
// their checked sum is the exact capacity consumption. ACK tombstones are a
// permanent subset of Rows/ResidentBytes and are never hidden by compaction.
type RequestLedgerUsage struct {
	Enabled bool
	// Frozen is a local scheduling hint. A quorum read must verify the
	// complete drain identity before a controller resumes a transfer.
	Frozen              bool
	Rows                uint64
	ResidentBytes       uint64
	ReservedBytes       uint64
	AckRows             uint64
	AckBytes            uint64
	CapacityBytes       uint64
	CleanupReserveBytes uint64
	Range               RequestLedgerRange
}

// SessionLeaseLookup is the exact retained lease state for one issued client
// epoch. TerminalResult is zero for an active session and is the retained
// retirement or revocation result for a retired session.
type SessionLeaseLookup struct {
	ClientEpoch           uint64
	HighSequence          uint64
	AckThrough            uint64
	LeaseDeadlineUnixNano int64
	Status                SessionStatus
	TerminalResult        uint32
}

func isSessionTerminalResult(code uint32) bool {
	return code == ResultSessionRetired || code == ResultSessionRevoked
}

func isSessionResultCode(code uint32) bool {
	return code >= ResultApplied && code <= ResultRouteGate || ResultDataRefusal(code)
}

func isMutationResultCode(code uint32) bool {
	return code >= ResultApplied && code <= ResultIntentBusy || ResultDataRefusal(code)
}

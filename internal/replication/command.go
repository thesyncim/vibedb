package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

const (
	// MaxRouteGateCommandBytes is the exact largest outer replicated route-gate
	// command, including three maximum-width identities and envelope checksum.
	MaxRouteGateCommandBytes = commandHeaderBytes + envelopeChecksumBytes +
		routegate.CommandBytes + 3*MaxIdentityBytes
	// MaxExecutionPinCommandBytes is the corresponding exact bound for the
	// fixed logical execution-pin command carried by schema-release evidence.
	MaxExecutionPinCommandBytes = commandHeaderBytes + envelopeChecksumBytes +
		executionpin.CommandBytes + 3*MaxIdentityBytes

	// commandFlagCompactBatches marks src[14:16] when CommandMutationBatch
	// carries per-relation RMB1 frames instead of raw mutation records.
	commandFlagCompactBatches = uint16(1)
	// compactBatchMinRows keeps small OLTP batches on the raw path with zero
	// compression overhead.
	compactBatchMinRows = 8
)

var commandMagic = [8]byte{'V', 'D', 'B', 'C', 'M', 'D', 0, 0}

var transactionMutationDigestDomain = [...]byte{
	'V', 'i', 'b', 'e', 'D', 'B', '/', 't', 'x', 'n', '/', 'r', 'e', 'l', '/', '1', 0,
}

var executionPinAuthorityDigestDomain = []byte("vibedb/execution-pin/catalog-authority\x00")

const (
	transactionCoordinatorEpoch = uint64(1)
	transactionTargetEpoch      = uint64(2)
	// Tag 1<<62 was the retired recovery pulse's sequence slot.
	transactionCoordinatorDecisionTag = uint64(2) << 62
	transactionCoordinatorRetireTag   = uint64(3) << 62
	transactionCoordinatorRevisionMax = uint64(1) << 62
)

// Command is one deterministic relation-bundle state-machine operation.
// It contains no Raft term, index, physical root generation, SQL text, local
// clock reading, or serialized execution plan. Lease deadlines are explicit
// replicated inputs; this codec never samples time. Fingerprint is the already-
// canonical request fingerprint minted by the request layer; this codec treats
// it as opaque.
// Relation batches are strictly identity ordered. Mutation order within each
// batch, including duplicate keys, is semantic and preserved exactly; upstream
// fingerprinting must bind every relation and mutation ordinal. A session
// retirement, release, open, renew, or revoke carries no mutations. AckThrough
// is the greatest earlier client sequence that will never be retried; zero
// acknowledges nothing. A session-open request has the canonical client tuple
// (epoch 0, sequence 1, acknowledgement 0); the state machine returns its
// allocated epoch. Session lease commands carry exactly two signed, positive-
// domain Unix-nanosecond scalars: Open=(0,D), Renew=(E,D) where 0<E<D, and
// Revoke=(E,0). All other command kinds require both scalars to be zero.
type Command struct {
	Kind           CommandKind
	AuthorityClass CommandAuthorityClass

	ClusterID             ID128
	ClusterIncarnation    ID128
	TopologyRecoveryEpoch uint64

	Distribution         string
	Shard                string
	AllocationGeneration uint64
	ShardIncarnation     ID128
	GroupID              ID128

	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	RoutingVersion         uint64
	RouteGeneration        uint64

	Tenant         []byte
	ClientID       ID128
	ClientEpoch    uint64
	ClientSequence uint64
	AckThrough     uint64
	Fingerprint    Digest
	RetryHome      RetryHome
	// ExpectedDeadlineUnixNano is the exact compare-and-swap lease fence.
	ExpectedDeadlineUnixNano int64
	// NextDeadlineUnixNano is the deadline to publish, or zero for revoke.
	NextDeadlineUnixNano int64

	// Transaction is one exact canonical distributed transaction control body.
	// It is present only for CommandTransaction. Fused target preparation
	// mutations remain in Batches so the native relation codec is never
	// duplicated.
	Transaction []byte
	// RequestLedger is one canonical internal/requestledger command body. It is
	// present only for CommandRequestLedger and is carried without another
	// redundant outer length because it consumes the complete command payload.
	RequestLedger []byte
	// RouteGate is one exact fixed routegate command. It is present only for
	// CommandRouteGate and is ordered by this data shard's existing Raft log.
	RouteGate []byte
	// ExecutionPin is one fixed canonical logical-pin command. It is present
	// only for CommandExecutionPin and carries no relation mutations.
	ExecutionPin           []byte
	SplitCaptureActivation []byte
	// SplitCaptureRetire is one fixed splitcapture.Retire body, present only
	// for CommandSplitCaptureRetire.
	SplitCaptureRetire []byte
	// Batches retains the shared multi-relation mutation payload used by data
	// and transaction commands; control commands require it to be empty.
	Batches []RelationMutationBatch
	// RetainedPrune is present only for CommandRetainedPrune.
	RetainedPrune RetainedPruneProof
}

// CommandView is a checksum- and semantics-validated borrowed command. Its
// byte slices alias the OpenCommand input and must be treated as immutable.
// Copying or retaining the view retains the complete bounded input envelope.
type CommandView struct {
	kind           CommandKind
	AuthorityClass CommandAuthorityClass

	ClusterID             ID128
	ClusterIncarnation    ID128
	TopologyRecoveryEpoch uint64

	Distribution         []byte
	Shard                []byte
	AllocationGeneration uint64
	ShardIncarnation     ID128
	GroupID              ID128

	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	RoutingVersion         uint64
	RouteGeneration        uint64

	Tenant                   []byte
	ClientID                 ID128
	ClientEpoch              uint64
	ClientSequence           uint64
	AckThrough               uint64
	Fingerprint              Digest
	RetryHome                RetryHome
	ExpectedDeadlineUnixNano int64
	NextDeadlineUnixNano     int64

	raw                   []byte
	transactionBytes      []byte
	requestLedgerBytes    []byte
	requestLedgerIdentity RequestLedgerIdentity
	routeGateBytes        []byte
	executionPinBytes     []byte
	splitCaptureBytes     []byte
	retainedPrune         RetainedPruneProof
	relationBytes         []byte
	mutationCount         uint32
	relationCount         uint16
	inlineRelationID      RelationID
	compactBatches        bool
	transactionRole       distributedtxn.ReplicatedRole
	transactionOp         distributedtxn.ReplicatedOperation
}

// Bytes returns the exact validated envelope. The result aliases the decoder
// input and is read-only for the view's lifetime.
func (v CommandView) Bytes() []byte {
	return v.raw[:len(v.raw):len(v.raw)]
}

// TransactionBytes returns the exact validated transaction control body. The
// result aliases the decoder input and is read-only for the view's lifetime.
// Non-transaction commands return nil.
func (v CommandView) TransactionBytes() []byte {
	return v.transactionBytes[:len(v.transactionBytes):len(v.transactionBytes)]
}

// RequestLedgerBytes returns the exact validated request-ledger control body.
// The result aliases the command envelope. Non-ledger commands return nil.
func (v CommandView) RequestLedgerBytes() []byte {
	return v.requestLedgerBytes[:len(v.requestLedgerBytes):len(v.requestLedgerBytes)]
}

// RequestLedgerIdentity is the fixed settlement identity of a validated ledger
// command. Keeping it at decode avoids rehashing up to 16 MiB of payload when
// checking the fixed-size completion.
type RequestLedgerIdentity struct {
	Operation                                         requestledger.Operation
	KeyDigest, RequestDigest, PlanRoot, RangeIdentity requestledger.Digest
}

func (v CommandView) RequestLedgerIdentity() (RequestLedgerIdentity, bool) {
	return v.requestLedgerIdentity, v.kind == CommandRequestLedger
}

// OpenRequestLedgerInto reopens the already outer-validated request-ledger
// command into caller-owned pending-wave scratch. The returned payload aliases
// the outer command envelope. Supplying MaxPendingWaveSteps entries keeps the
// operation allocation-free.
func (v CommandView) OpenRequestLedgerInto(
	steps []requestledger.StepRef,
) (requestledger.CommandView, error) {
	if v.kind != CommandRequestLedger || len(v.requestLedgerBytes) == 0 {
		return requestledger.CommandView{}, ErrEnvelopeSemantic
	}
	return requestledger.OpenCommandInto(v.requestLedgerBytes, steps)
}

// RouteGateBytes returns the exact validated route-gate command, borrowing the
// outer envelope. Non-route-gate commands return nil.
func (v CommandView) RouteGateBytes() []byte {
	return v.routeGateBytes[:len(v.routeGateBytes):len(v.routeGateBytes)]
}

// OpenRouteGate reopens the already outer-validated fixed command.
func (v CommandView) OpenRouteGate() (routegate.Command, error) {
	if v.kind != CommandRouteGate || len(v.routeGateBytes) != routegate.CommandBytes {
		return routegate.Command{}, ErrEnvelopeSemantic
	}
	return routegate.OpenCommand(v.routeGateBytes)
}

// TransactionIdentity reports the role and operation from the already
// validated transaction control. It does not reopen the nested control or
// materialize intent scopes. Non-transaction commands return ok=false.
func (v CommandView) TransactionIdentity() (
	distributedtxn.ReplicatedRole,
	distributedtxn.ReplicatedOperation,
	bool,
) {
	if v.kind != CommandTransaction || len(v.transactionBytes) == 0 ||
		v.transactionRole == distributedtxn.ReplicatedRoleInvalid ||
		v.transactionOp == distributedtxn.ReplicatedOperationInvalid {
		return distributedtxn.ReplicatedRoleInvalid,
			distributedtxn.ReplicatedOperationInvalid, false
	}
	return v.transactionRole, v.transactionOp, true
}

// OpenTransactionInto reopens the already outer-validated transaction control
// into caller-owned intent-scope scratch. The returned payload aliases the
// command envelope. A MaxIntentScopes scratch slice keeps this allocation-free.
func (v CommandView) OpenTransactionInto(
	scopes []distributedtxn.IntentScope,
) (distributedtxn.ReplicatedCommandView, error) {
	if v.kind != CommandTransaction || len(v.transactionBytes) == 0 {
		return distributedtxn.ReplicatedCommandView{}, ErrEnvelopeSemantic
	}
	return distributedtxn.OpenReplicatedCommandInto(v.transactionBytes, scopes)
}

// ExecutionPinBytes returns the exact validated nested command, borrowing the
// outer envelope. Non-execution-pin commands return nil.
func (v CommandView) ExecutionPinBytes() []byte {
	return v.executionPinBytes[:len(v.executionPinBytes):len(v.executionPinBytes)]
}

func (v CommandView) OpenExecutionPin() (executionpin.Command, error) {
	if v.kind != CommandExecutionPin || len(v.executionPinBytes) != executionpin.CommandBytes {
		return executionpin.Command{}, ErrEnvelopeSemantic
	}
	return openExecutionPinCommand(v.executionPinBytes)
}

func (v CommandView) SplitCaptureActivationBytes() []byte {
	if v.kind != CommandSplitCaptureActivate {
		return nil
	}
	return v.splitCaptureBytes[:len(v.splitCaptureBytes):len(v.splitCaptureBytes)]
}

// SplitCaptureRetireBytes returns the exact validated retirement body,
// borrowing the outer envelope. Other command kinds return nil.
func (v CommandView) SplitCaptureRetireBytes() []byte {
	if v.kind != CommandSplitCaptureRetire {
		return nil
	}
	return v.splitCaptureBytes[:len(v.splitCaptureBytes):len(v.splitCaptureBytes)]
}

func (v CommandView) OpenSplitCaptureRetire() (splitcapture.Retire, error) {
	if v.kind != CommandSplitCaptureRetire {
		return splitcapture.Retire{}, ErrEnvelopeSemantic
	}
	return splitcapture.OpenRetire(v.splitCaptureBytes)
}

func (v CommandView) OpenSplitCaptureActivation() (splitcapture.View, error) {
	if v.kind != CommandSplitCaptureActivate {
		return splitcapture.View{}, ErrEnvelopeSemantic
	}
	return splitcapture.OpenCommand(v.splitCaptureBytes)
}

// RetainedPruneProof returns the validated fixed proof carried by a retained
// prune command. Other command kinds return ok=false.
func (v CommandView) RetainedPruneProof() (RetainedPruneProof, bool) {
	return v.retainedPrune, v.kind == CommandRetainedPrune && v.retainedPrune.Valid()
}

// ExecutionPinAuthorityDigest returns the portable authority witness sealed in
// execution-pin certificates. The shard wire first proves that the nested
// principal equals the authenticated transport Authority and that the class is
// the dedicated execution-pin capability; this digest then binds that
// principal to the exact catalog route fences observed by replicated apply.
func ExecutionPinAuthorityDigest(command CommandView) (Digest, bool) {
	if command.Kind() != CommandExecutionPin ||
		!IsExecutionPinAuthority(command.AuthorityClass) {
		return Digest{}, false
	}
	nested, err := command.OpenExecutionPin()
	if err != nil {
		return Digest{}, false
	}
	h := sha256.New()
	_, _ = h.Write(executionPinAuthorityDigestDomain)
	_, _ = h.Write(command.ClusterID[:])
	_, _ = h.Write(command.ClusterIncarnation[:])
	_, _ = h.Write(command.ShardIncarnation[:])
	_, _ = h.Write(command.GroupID[:])
	var scalar [8]byte
	scalar[0] = byte(command.AuthorityClass)
	_, _ = h.Write(scalar[:1])
	_, _ = h.Write(nested.AuthorityNode[:])
	writeScalar := func(value uint64) {
		binary.LittleEndian.PutUint64(scalar[:], value)
		_, _ = h.Write(scalar[:])
	}
	writeBytes := func(value []byte) {
		writeScalar(uint64(len(value)))
		_, _ = h.Write(value)
	}
	writeScalar(nested.AuthorityGeneration)
	for _, value := range [...]uint64{
		command.TopologyRecoveryEpoch, command.AllocationGeneration,
		command.ReplicaSetVersion, command.ActivePolicyGeneration,
		command.ProtectionEpoch, command.OwnershipEpoch, command.SchemaGeneration,
		command.RoutingVersion, command.RouteGeneration,
	} {
		writeScalar(value)
	}
	writeBytes(command.Distribution)
	writeBytes(command.Shard)
	writeBytes(command.Tenant)
	var digest Digest
	_ = h.Sum(digest[:0])
	return digest, digest != (Digest{})
}

// Kind reports the relation-bundle or session-lifecycle operation.
func (v CommandView) Kind() CommandKind { return v.kind }

// MutationCount reports the total number of mutations across all relation
// batches.
func (v CommandView) MutationCount() int { return int(v.mutationCount) }

// RelationCount reports the number of ordered relation batches in the command.
// Session lifecycle commands always report zero.
func (v CommandView) RelationCount() int { return int(v.relationCount) }

// IsCompactBatches reports whether the command's relation payloads are RMB1
// compact batch frames rather than raw mutation records.
func (v CommandView) IsCompactBatches() bool { return v.compactBatches }

// CommandCommitTimestampFloor returns the transaction commit timestamp an
// admitted command carries, or an empty timestamp. Any other command costs
// one byte comparison. It reads fixed offsets and validates nothing, so it is
// only for commands that already passed admission.
func CommandCommitTimestampFloor(data []byte) hlc.Timestamp {
	if len(data) < commandHeaderBytes || data[10] != commandWireTransaction {
		return hlc.Timestamp{}
	}
	cursor := commandHeaderBytes + int(binary.LittleEndian.Uint16(data[240:242])) +
		int(binary.LittleEndian.Uint16(data[242:244])) + int(binary.LittleEndian.Uint16(data[244:246]))
	if cursor+transactionLengthBytes > len(data) {
		return hlc.Timestamp{}
	}
	length := int(binary.LittleEndian.Uint32(data[cursor : cursor+transactionLengthBytes]))
	cursor += transactionLengthBytes
	if length > len(data)-cursor {
		return hlc.Timestamp{}
	}
	return distributedtxn.ReplicatedCommitTimestampFloor(data[cursor : cursor+length])
}

// RestoreTransactionFences reconstructs a staged command in caller-owned
// scratch. Only monotonic serving fences may differ from the retained prefix.
// The caller must verify the complete rebuilt payload against its ledger root.
func RestoreTransactionFences(frame, prefix []byte) bool {
	if len(prefix) < commandHeaderBytes || len(prefix) > len(frame) {
		return false
	}
	view, e := OpenCommand(frame)
	if e != nil || view.Kind() != CommandTransaction {
		return false
	}
	for _, off := range [...]int{112, 120, 128, 136, 152, 160} {
		old := binary.LittleEndian.Uint64(prefix[off:])
		if old == 0 || old > binary.LittleEndian.Uint64(frame[off:]) {
			return false
		}
		appendU64(frame, off, old)
	}
	sealEnvelope(frame)
	return bytes.Equal(frame[:len(prefix)], prefix)
}

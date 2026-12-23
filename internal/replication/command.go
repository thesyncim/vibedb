package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"unicode/utf8"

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
	_, _ = h.Write([]byte{byte(command.AuthorityClass)})
	_, _ = h.Write(nested.AuthorityNode[:])
	var scalar [8]byte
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

// RelationBatchView is one borrowed relation batch. Its mutation bytes alias
// the validated command envelope and remain read-only for the view's lifetime.
type RelationBatchView struct {
	Relation      RelationID
	mutationBytes []byte
	mutationCount uint32
	compact       bool
}

// IsCompact reports whether MutationBytes contains a validated RMB1 frame.
func (v RelationBatchView) IsCompact() bool { return v.compact }

// MutationCount reports the number of mutations in this relation batch.
func (v RelationBatchView) MutationCount() int { return int(v.mutationCount) }

// MutationBytes returns the exact canonical mutation-frame payload for this
// relation. The result aliases the validated command and is capacity-clamped.
func (v RelationBatchView) MutationBytes() []byte {
	return v.mutationBytes[:len(v.mutationBytes):len(v.mutationBytes)]
}

// OpenRelationMutationBytes validates one detached canonical mutation-frame
// payload and returns a borrowed relation view without outer command framing.
func OpenRelationMutationBytes(
	relation RelationID,
	mutationCount uint32,
	raw []byte,
) (RelationBatchView, error) {
	if relation == 0 || relation > MaxRelationID || mutationCount == 0 ||
		mutationCount > MaxMutations || len(raw) > MaxCommandBytes {
		return RelationBatchView{}, ErrEnvelopeSemantic
	}
	if err := validateMutationBytes(raw, mutationCount); err != nil {
		return RelationBatchView{}, err
	}
	return RelationBatchView{
		Relation: relation, mutationBytes: raw[:len(raw):len(raw)], mutationCount: mutationCount,
	}, nil
}

// MutationView is one borrowed, validated mutation. Key and Value are
// capacity-clamped, read-only aliases into the command envelope.
type MutationView struct {
	Kind      MutationKind
	Key       []byte
	Value     []byte
	ReturnDoc bool
	// Times borrows the writing statement's times, or is nil.
	Times *hlc.StatementTimes
	// Compare aliases the canonical fixed compare payload for
	// digest-equal mutations and is empty for every other mutation.
	Compare []byte

	ExpectedValueLength uint64
	ExpectedValueDigest Digest
}

// MutationIterator walks a validated command without materializing a slice.
type MutationIterator struct {
	remaining uint32
	b         []byte
	current   MutationView
}

// Mutations returns a fresh iterator positioned before the first mutation in
// this relation batch.
func (v RelationBatchView) Mutations() MutationIterator {
	b := v.mutationBytes
	return MutationIterator{
		remaining: v.mutationCount,
		b:         b[:len(b):len(b)],
	}
}

// RelationBatchIterator walks validated relation batches without materializing
// a slice. Multi-relation framing carries exact payload lengths, so advancing
// between batches is constant time and does not rescan mutation frames.
type RelationBatchIterator struct {
	remaining uint16
	b         []byte
	inlineID  RelationID
	inlineN   uint32
	compact   bool
	current   RelationBatchView
}

// RelationBatches returns a fresh iterator positioned before the first batch.
func (v CommandView) RelationBatches() RelationBatchIterator {
	b := v.relationBytes
	return RelationBatchIterator{
		remaining: v.relationCount,
		b:         b[:len(b):len(b)],
		inlineID:  v.inlineRelationID,
		inlineN:   v.mutationCount,
		compact:   v.compactBatches,
	}
}

// Next advances and reports whether one relation batch is available.
func (i *RelationBatchIterator) Next() bool {
	if i == nil || i.remaining == 0 {
		return false
	}
	if i.inlineID != 0 {
		i.current = RelationBatchView{
			Relation: i.inlineID, mutationBytes: i.b, mutationCount: i.inlineN, compact: i.compact,
		}
		i.b = i.b[len(i.b):len(i.b):len(i.b)]
		i.inlineID = 0
		i.inlineN = 0
		i.remaining--
		return true
	}
	header := i.b[:relationBatchHeaderBytes]
	count := binary.LittleEndian.Uint16(header[2:4])
	payloadBytes := int(binary.LittleEndian.Uint32(header[4:8]))
	start := relationBatchHeaderBytes
	end := start + payloadBytes
	i.current = RelationBatchView{
		Relation:      RelationID(binary.LittleEndian.Uint16(header[0:2])),
		mutationBytes: i.b[start:end:end],
		mutationCount: uint32(count),
		compact:       i.compact,
	}
	i.b = i.b[end:len(i.b):len(i.b)]
	i.remaining--
	return true
}

// Batch returns the current relation batch. It is zero before the first
// successful Next and remains the final batch after exhaustion.
func (i *RelationBatchIterator) Batch() RelationBatchView {
	if i == nil {
		return RelationBatchView{}
	}
	return i.current
}

// Next advances and reports whether one mutation is available.
func (i *MutationIterator) Next() bool {
	if i == nil || i.remaining == 0 {
		return false
	}
	kind := MutationKind(i.b[0])
	keyLen := int(binary.LittleEndian.Uint16(i.b[2:4]))
	valueLen := int(binary.LittleEndian.Uint32(i.b[4:8]))
	keyStart := mutationHeaderBytes
	valueStart := keyStart + keyLen
	end := valueStart + valueLen
	next := end
	var times *hlc.StatementTimes
	flags := i.b[1]
	if flags&mutationFlagTimed != 0 {
		end -= hlc.StatementTimesBytes
		times = (*hlc.StatementTimes)(i.b[end:next])
	}
	i.current = MutationView{
		Kind:      kind,
		ReturnDoc: flags&mutationFlagReturnDoc != 0,
		Times:     times,
		Key:       i.b[keyStart:valueStart:valueStart],
		Value:     i.b[valueStart:end:end],
	}
	if kind.carriesCompare() {
		i.current.Compare = i.b[valueStart:end:end]
		i.current.ExpectedValueLength = binary.LittleEndian.Uint64(i.b[valueStart : valueStart+8])
		copy(i.current.ExpectedValueDigest[:], i.b[valueStart+8:valueStart+mutationDigestCompareBytes])
		if kind.compareOnly() {
			i.current.Value = nil
		} else {
			i.current.Compare = i.b[valueStart : valueStart+mutationDigestCompareBytes : valueStart+mutationDigestCompareBytes]
			i.current.Value = i.b[valueStart+mutationDigestCompareBytes : end : end]
		}
	}
	i.b = i.b[next:len(i.b):len(i.b)]
	i.remaining--
	return true
}

// Mutation returns the current mutation. It is zero before the first successful
// Next and remains the final mutation after exhaustion.
func (i *MutationIterator) Mutation() MutationView {
	if i == nil {
		return MutationView{}
	}
	return i.current
}

// AppendCommand appends one deterministic command. On validation failure it
// returns the original dst unchanged. A correctly pre-sized dst incurs no heap
// allocation. Input slices must not overlap the writable append region in dst's
// current backing array; such aliases are rejected before dst is modified.
// AppendCommandCompact encodes CommandMutationBatch or single-target
// CommandTransaction (ReplicatedApplySingleTarget, non-paged) using
// per-relation RMB1 frames whenever at least one batch has >= 8 rows and the
// compact payload is strictly smaller than the raw command bytes. Smaller or
// incompressible commands fall back transparently to AppendCommand (zero
// overhead on 1-row OLTP). Returns compact=true when RMB1 framing was chosen.
// Zero allocs warm when dst is pre-sized and enc is reused.
func AppendCommandCompact(dst []byte, command Command, enc *CompactBatchEncoder) ([]byte, bool, error) {
	if enc == nil || (command.Kind != CommandMutationBatch && command.Kind != CommandTransaction) {
		out, err := AppendCommand(dst, command)
		return out, false, err
	}
	if command.Kind == CommandTransaction {
		if len(command.Batches) == 0 {
			out, err := AppendCommand(dst, command)
			return out, false, err
		}
		control, err := validatedTransactionControl(command.Transaction)
		if err != nil || control.paged || control.operation != distributedtxn.ReplicatedApplySingleTarget {
			out, rawErr := AppendCommand(dst, command)
			return out, false, rawErr
		}
	}
	hasEligible := false
	for i := range command.Batches {
		if len(command.Batches[i].Mutations) >= compactBatchMinRows {
			hasEligible = true
			break
		}
	}
	if !hasEligible {
		out, err := AppendCommand(dst, command)
		return out, false, err
	}
	rawTotal, err := measureCommand(command)
	if err != nil {
		return dst, false, err
	}
	if commandOverlapsAppendRegion(dst, rawTotal, command) {
		return dst, false, semantic("command input aliases destination append region")
	}
	enc.cmdBuf = enc.cmdBuf[:0]
	enc.cmdSpans = enc.cmdSpans[:0]
	compactPayloadBytes := 0
	if command.Kind == CommandTransaction {
		compactPayloadBytes += transactionLengthBytes + len(command.Transaction)
	}
	if len(command.Batches) > 1 {
		compactPayloadBytes += len(command.Batches) * relationBatchHeaderBytes
	}
	for i := range command.Batches {
		off := len(enc.cmdBuf)
		var encErr error
		enc.cmdBuf, encErr = enc.EncodeInto(enc.cmdBuf, command.Batches[i].Mutations)
		if encErr != nil {
			out, rawErr := AppendCommand(dst, command)
			return out, false, rawErr
		}
		frameLen := len(enc.cmdBuf) - off
		enc.cmdSpans = append(enc.cmdSpans, rmbBytesSpan{off: uint32(off), len: uint32(frameLen)})
		compactPayloadBytes += frameLen
	}
	fixedBytes := commandHeaderBytes + len(command.Tenant) + len(command.Distribution) + len(command.Shard) + envelopeChecksumBytes
	compactTotal := fixedBytes + compactPayloadBytes
	if compactTotal >= rawTotal {
		out, rawErr := AppendCommand(dst, command)
		return out, false, rawErr
	}
	start := len(dst)
	dst = extendZeroed(dst, compactTotal)
	frame := dst[start:]
	writeCommandHeader(frame, command, compactTotal, commandFlagCompactBatches)
	cursor := commandHeaderBytes
	cursor += copy(frame[cursor:], command.Tenant)
	cursor += copy(frame[cursor:], command.Distribution)
	cursor += copy(frame[cursor:], command.Shard)
	if command.Kind == CommandTransaction {
		appendU32(frame, cursor, uint32(len(command.Transaction)))
		cursor += transactionLengthBytes
		cursor += copy(frame[cursor:], command.Transaction)
	}
	for i := range command.Batches {
		sp := enc.cmdSpans[i]
		rmbFrame := enc.cmdBuf[sp.off : sp.off+sp.len]
		if len(command.Batches) > 1 {
			appendU16(frame, cursor, uint16(command.Batches[i].Relation))
			appendU16(frame, cursor+2, uint16(len(command.Batches[i].Mutations)))
			appendU32(frame, cursor+4, sp.len)
			cursor += relationBatchHeaderBytes
		}
		cursor += copy(frame[cursor:], rmbFrame)
	}
	if cursor != compactTotal-envelopeChecksumBytes {
		panic("replication: measured compact command size diverged during encode")
	}
	sealEnvelope(frame)
	return dst, true, nil
}

func writeCommandHeader(frame []byte, command Command, total int, flags uint16) {
	copy(frame[0:8], commandMagic[:])
	appendU16(frame, 8, commandCodecSentinel)
	frame[10] = commandWireKind(command.Kind)
	frame[11] = byte(command.AuthorityClass)
	appendU16(frame, 12, commandHeaderBytes)
	appendU16(frame, 14, flags)
	appendU32(frame, 16, uint32(total))
	appendU32(frame, 20, uint32(total-commandHeaderBytes-envelopeChecksumBytes))
	mutationCount := commandMutationCount(command)
	appendU32(frame, 24, uint32(mutationCount))
	appendU16(frame, 28, uint16(len(command.Batches)))
	if len(command.Batches) == 1 {
		appendU16(frame, 30, uint16(command.Batches[0].Relation))
	}
	copy(frame[32:48], command.ClusterID[:])
	copy(frame[48:64], command.ClusterIncarnation[:])
	appendU64(frame, 64, command.TopologyRecoveryEpoch)
	copy(frame[72:88], command.ShardIncarnation[:])
	copy(frame[88:104], command.GroupID[:])
	appendU64(frame, 104, command.AllocationGeneration)
	appendU64(frame, 112, command.ReplicaSetVersion)
	appendU64(frame, 120, command.ActivePolicyGeneration)
	appendU64(frame, 128, command.ProtectionEpoch)
	appendU64(frame, 136, command.OwnershipEpoch)
	appendU64(frame, 144, command.SchemaGeneration)
	appendU64(frame, 152, command.RoutingVersion)
	appendU64(frame, 160, command.RouteGeneration)
	copy(frame[168:184], command.ClientID[:])
	appendU64(frame, 184, command.ClientEpoch)
	appendU64(frame, 192, command.ClientSequence)
	copy(frame[200:232], command.Fingerprint[:])
	copy(frame[232:240], command.RetryHome[:])
	appendU16(frame, 240, uint16(len(command.Tenant)))
	appendU16(frame, 242, uint16(len(command.Distribution)))
	appendU16(frame, 244, uint16(len(command.Shard)))
	appendU64(frame, 248, command.AckThrough)
}

func AppendCommand(dst []byte, command Command) ([]byte, error) {
	total, err := measureCommand(command)
	if err != nil {
		return dst, err
	}
	if commandOverlapsAppendRegion(dst, total, command) {
		return dst, semantic("command input aliases destination append region")
	}
	start := len(dst)
	dst = extendZeroed(dst, total)
	frame := dst[start:]
	writeCommandHeader(frame, command, total, 0)

	cursor := commandHeaderBytes
	cursor += copy(frame[cursor:], command.Tenant)
	cursor += copy(frame[cursor:], command.Distribution)
	cursor += copy(frame[cursor:], command.Shard)
	if commandCarriesLeaseBody(command.Kind) {
		appendU64(frame, cursor, uint64(command.ExpectedDeadlineUnixNano))
		appendU64(frame, cursor+8, uint64(command.NextDeadlineUnixNano))
		cursor += sessionLeaseBodyBytes
	}
	if command.Kind == CommandTransaction {
		appendU32(frame, cursor, uint32(len(command.Transaction)))
		cursor += transactionLengthBytes
		cursor += copy(frame[cursor:], command.Transaction)
	}
	if command.Kind == CommandRequestLedger {
		cursor += copy(frame[cursor:], command.RequestLedger)
	}
	if command.Kind == CommandRouteGate {
		cursor += copy(frame[cursor:], command.RouteGate)
	}
	if command.Kind == CommandExecutionPin {
		cursor += copy(frame[cursor:], command.ExecutionPin)
	}
	if command.Kind == CommandRetainedPrune {
		putRetainedPruneProof(frame[cursor:cursor+retainedPruneProofBytes], command.RetainedPrune)
		cursor += retainedPruneProofBytes
	}
	if command.Kind == CommandSplitCaptureActivate {
		cursor += copy(frame[cursor:], command.SplitCaptureActivation)
	}
	if command.Kind == CommandSplitCaptureRetire {
		cursor += copy(frame[cursor:], command.SplitCaptureRetire)
	}
	for batchIndex := range command.Batches {
		batch := &command.Batches[batchIndex]
		headerAt := -1
		if len(command.Batches) > 1 {
			headerAt = cursor
			appendU16(frame, cursor, uint16(batch.Relation))
			appendU16(frame, cursor+2, uint16(len(batch.Mutations)))
			cursor += relationBatchHeaderBytes
		}
		for mutationIndex := range batch.Mutations {
			mutation := &batch.Mutations[mutationIndex]
			valueBytes := mutationWireValueBytes(*mutation)
			frame[cursor] = byte(mutation.Kind)
			frame[cursor+1] = mutationFlags(*mutation)
			appendU16(frame, cursor+2, uint16(len(mutation.Key)))
			appendU32(frame, cursor+4, uint32(valueBytes))
			cursor += mutationHeaderBytes
			cursor += copy(frame[cursor:], mutation.Key)
			if mutation.Kind.carriesCompare() {
				appendU64(frame, cursor, mutation.ExpectedValueLength)
				copy(frame[cursor+8:cursor+mutationDigestCompareBytes], mutation.ExpectedValueDigest[:])
				cursor += mutationDigestCompareBytes
			}
			if !mutation.Kind.compareOnly() {
				cursor += copy(frame[cursor:], mutation.Value)
			}
			if mutation.Times != nil {
				cursor += copy(frame[cursor:], mutation.Times[:])
			}
		}
		if headerAt >= 0 {
			appendU32(
				frame, headerAt+4, uint32(cursor-headerAt-relationBatchHeaderBytes),
			)
		}
	}
	if cursor != total-envelopeChecksumBytes {
		panic("replication: measured command size diverged during encode")
	}
	sealEnvelope(frame)
	return dst, nil
}

// CommandSize returns the exact canonical envelope size without allocating or
// encoding. Callers with bounded reusable buffers can fail admission before an
// append would grow beyond their local byte budget.
func CommandSize(command Command) (int, error) {
	return measureCommand(command)
}

// TransactionCommandSize returns the exact final outer envelope size before
// the canonical transaction control body has been encoded. command.Transaction
// must be empty and transactionBytes is the exact future control-body length.
//
// This is a size-only admission preflight: it validates every outer identity,
// generation, client tuple, lease field, relation batch, and mutation, but it
// cannot parse or cross-bind the absent control body. Fingerprint may therefore
// be zero because the native fingerprint binds those future bytes. CommandSize
// and AppendCommand remain the final strict semantic authority after control
// encoding and fingerprint construction.
func TransactionCommandSize(command Command, transactionBytes int) (int, error) {
	if command.Kind != CommandTransaction || len(command.Transaction) != 0 ||
		transactionBytes <= 0 {
		return 0, semantic("transaction command size preflight")
	}
	if transactionBytes > distributedtxn.MaxReplicatedCommandBytes {
		return 0, ErrEnvelopeTooLarge
	}
	if len(command.Batches) != 0 {
		if err := validateRelationBatches(command.Batches); err != nil {
			return 0, err
		}
	}
	if err := validateCommandEnvelopeMetadata(command, false); err != nil {
		return 0, err
	}
	return measureValidatedCommand(command, transactionBytes)
}

// TransactionEnvelopeBytes is the exact length AppendCommand produces for a
// CommandTransaction with these variable-width fields and a control body of
// transactionBytes. Every route fence, epoch, identity and digest field of
// the envelope is fixed width, so this is the size of the command for any
// route that carries the same distribution and shard. It runs the same
// measurement as CommandSize and AppendCommand and fails with
// ErrEnvelopeTooLarge above MaxCommandBytes.
func TransactionEnvelopeBytes(
	tenant []byte, distribution, shard string, transactionBytes int,
	batches []RelationMutationBatch,
) (int, error) {
	if transactionBytes <= 0 {
		return 0, semantic("transaction envelope size")
	}
	if transactionBytes > distributedtxn.MaxReplicatedCommandBytes {
		return 0, ErrEnvelopeTooLarge
	}
	if len(batches) != 0 {
		if err := validateRelationBatches(batches); err != nil {
			return 0, err
		}
	}
	return measureValidatedCommand(Command{
		Kind: CommandTransaction, Tenant: tenant, Distribution: distribution, Shard: shard, Batches: batches,
	}, transactionBytes)
}

func commandOverlapsAppendRegion(dst []byte, total int, command Command) bool {
	region := writableAppendRegion(dst, total)
	if len(region) == 0 {
		return false
	}
	if byteSlicesOverlap(region, command.Tenant) ||
		byteSliceStringOverlap(region, command.Distribution) ||
		byteSliceStringOverlap(region, command.Shard) ||
		byteSlicesOverlap(region, command.Transaction) ||
		byteSlicesOverlap(region, command.RequestLedger) ||
		byteSlicesOverlap(region, command.RouteGate) ||
		byteSlicesOverlap(region, command.ExecutionPin) ||
		byteSlicesOverlap(region, command.SplitCaptureActivation) ||
		byteSlicesOverlap(region, command.SplitCaptureRetire) ||
		typedSliceOverlapsBytes(region, command.Batches) {
		return true
	}
	for batchIndex := range command.Batches {
		if typedSliceOverlapsBytes(region, command.Batches[batchIndex].Mutations) {
			return true
		}
		for mutationIndex := range command.Batches[batchIndex].Mutations {
			mutation := &command.Batches[batchIndex].Mutations[mutationIndex]
			if byteSlicesOverlap(region, mutation.Key) ||
				byteSlicesOverlap(region, mutation.Value) {
				return true
			}
		}
	}
	return false
}

func commandWireKind(kind CommandKind) uint8 {
	switch kind {
	case CommandMutationBatch:
		return commandWireMutationBatch
	case CommandSessionRetire:
		return commandWireSessionRetire
	case CommandSessionRelease:
		return commandWireSessionRelease
	case CommandSessionOpen:
		return commandWireSessionOpen
	case CommandSessionRenew:
		return commandWireSessionRenew
	case CommandSessionRevoke:
		return commandWireSessionRevoke
	case CommandTransaction:
		return commandWireTransaction
	case CommandRequestLedger:
		return commandWireRequestLedger
	case CommandRouteGate:
		return commandWireRouteGate
	case CommandExecutionPin:
		return commandWireExecutionPin
	case CommandRetainedPrune:
		return commandWireRetainedPrune
	case CommandSplitCaptureActivate:
		return commandWireSplitCaptureActivate
	case CommandSplitCaptureRetire:
		return commandWireSplitCaptureRetire
	default:
		panic("replication: validated command kind has no wire encoding")
	}
}

func measureCommand(command Command) (int, error) {
	if err := validateCommandHeader(command); err != nil {
		return 0, err
	}
	return measureValidatedCommand(command, len(command.Transaction))
}

func measureValidatedCommand(command Command, transactionBytes int) (int, error) {
	total := uint64(commandHeaderBytes + envelopeChecksumBytes)
	for _, size := range [...]int{
		len(command.Tenant), len(command.Distribution),
		len(command.Shard),
	} {
		var ok bool
		total, ok = checkedAdd(total, uint64(size), MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if commandCarriesLeaseBody(command.Kind) {
		var ok bool
		total, ok = checkedAdd(total, sessionLeaseBodyBytes, MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandTransaction {
		var ok bool
		total, ok = checkedAdd(
			total, uint64(transactionLengthBytes+transactionBytes), MaxCommandBytes,
		)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandRequestLedger {
		var ok bool
		total, ok = checkedAdd(total, uint64(len(command.RequestLedger)), MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandRouteGate {
		var ok bool
		total, ok = checkedAdd(total, routegate.CommandBytes, MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandExecutionPin {
		var ok bool
		total, ok = checkedAdd(total, executionpin.CommandBytes, MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandRetainedPrune {
		var ok bool
		total, ok = checkedAdd(total, retainedPruneProofBytes, MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandSplitCaptureActivate {
		var ok bool
		total, ok = checkedAdd(total, uint64(len(command.SplitCaptureActivation)), MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if command.Kind == CommandSplitCaptureRetire {
		var ok bool
		total, ok = checkedAdd(total, uint64(len(command.SplitCaptureRetire)), MaxCommandBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	if len(command.Batches) > 1 {
		var ok bool
		total, ok = checkedAdd(
			total, uint64(len(command.Batches)*relationBatchHeaderBytes), MaxCommandBytes,
		)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	for batchIndex := range command.Batches {
		batch := &command.Batches[batchIndex]
		for mutationIndex := range batch.Mutations {
			mutation := &batch.Mutations[mutationIndex]
			if err := validateMutation(*mutation); err != nil {
				return 0, err
			}
			var ok bool
			total, ok = checkedAdd(total, mutationHeaderBytes, MaxCommandBytes)
			if ok {
				total, ok = checkedAdd(total, uint64(len(mutation.Key)), MaxCommandBytes)
			}
			if ok {
				total, ok = checkedAdd(total, uint64(mutationWireValueBytes(*mutation)), MaxCommandBytes)
			}
			if !ok {
				return 0, ErrEnvelopeTooLarge
			}
		}
	}
	return int(total), nil
}

func validateCommandHeader(command Command) error {
	if !validCommandAuthorityClass(command.AuthorityClass) {
		return semantic("command authority class")
	}
	if command.Kind != CommandRetainedPrune && command.RetainedPrune != (RetainedPruneProof{}) {
		return semantic("unrelated retained prune proof")
	}
	if command.Kind != CommandSplitCaptureActivate && len(command.SplitCaptureActivation) != 0 {
		return semantic("unrelated split capture payload")
	}
	if command.Kind != CommandSplitCaptureRetire && len(command.SplitCaptureRetire) != 0 {
		return semantic("unrelated split capture retirement payload")
	}
	if (command.Kind == CommandRequestLedger) !=
		(command.AuthorityClass == CommandAuthorityRequestLedger) {
		return semantic("request ledger authority class")
	}
	if (command.Kind == CommandExecutionPin &&
		!IsExecutionPinAuthority(command.AuthorityClass)) ||
		(command.Kind != CommandExecutionPin &&
			IsExecutionPinAuthority(command.AuthorityClass) &&
			!commandKindIsSessionLifecycle(command.Kind)) {
		return semantic("execution-pin authority class")
	}
	switch command.Kind {
	case CommandMutationBatch, CommandRetainedPrune:
		if len(command.Transaction) != 0 || len(command.RequestLedger) != 0 ||
			len(command.RouteGate) != 0 || len(command.ExecutionPin) != 0 {
			return semantic("ordinary command carries transaction control")
		}
		if err := validateRelationBatches(command.Batches); err != nil {
			return err
		}
		if command.Kind == CommandRetainedPrune {
			if command.AuthorityClass != CommandAuthorityTopology ||
				!command.RetainedPrune.Valid() ||
				command.RetainedPrune.BatchDigest != command.Fingerprint {
				return semantic("retained prune proof")
			}
			for batchIndex := range command.Batches {
				for mutationIndex := range command.Batches[batchIndex].Mutations {
					kind := command.Batches[batchIndex].Mutations[mutationIndex].Kind
					if kind != MutationDelete && kind != MutationDeleteDigestEqual {
						return semantic("retained prune carries non-delete mutation")
					}
				}
			}
		}
	case CommandSessionRetire, CommandSessionRelease, CommandSessionOpen,
		CommandSessionRenew, CommandSessionRevoke:
		if len(command.Batches) != 0 || len(command.Transaction) != 0 ||
			len(command.RequestLedger) != 0 || len(command.RouteGate) != 0 ||
			len(command.ExecutionPin) != 0 {
			return semantic("session lifecycle command carries payload")
		}
	case CommandTransaction:
		if len(command.RequestLedger) != 0 || len(command.RouteGate) != 0 ||
			len(command.ExecutionPin) != 0 {
			return semantic("transaction command carries unrelated control")
		}
		control, err := validatedTransactionControl(command.Transaction)
		if err != nil {
			return semantic("transaction control")
		}
		if err := validateTransactionClientIdentity(
			command.ClientID, command.ClientEpoch, command.ClientSequence, command.AckThrough, control,
		); err != nil {
			return err
		}
		if !transactionOperationCarriesRelationBatches(control.operation) {
			if len(command.Batches) != 0 {
				return semantic("transaction operation carries relation batches")
			}
		} else if control.rangeChecks && len(command.Batches) == 0 {
			if control.mutationDigest != TransactionEmptyMutationDigest() {
				return semantic("transaction mutation digest")
			}
		} else {
			if err := validateRelationBatches(command.Batches); err != nil {
				return err
			}
			digest, err := TransactionMutationDigest(command.Batches)
			if err != nil || !control.paged && digest != control.mutationDigest {
				return semantic("transaction mutation digest")
			}
		}
	case CommandRequestLedger:
		if len(command.Batches) != 0 || len(command.Transaction) != 0 ||
			len(command.RequestLedger) == 0 || len(command.RouteGate) != 0 ||
			len(command.ExecutionPin) != 0 {
			return semantic("request ledger command body")
		}
		if err := requestledger.ValidateCommand(command.RequestLedger); err != nil {
			return semantic("request ledger command body")
		}
	case CommandRouteGate:
		gate, gateErr := routegate.OpenCommand(command.RouteGate)
		if len(command.Batches) != 0 || len(command.Transaction) != 0 ||
			len(command.RequestLedger) != 0 ||
			len(command.ExecutionPin) != 0 ||
			len(command.RouteGate) != routegate.CommandBytes || gateErr != nil ||
			!routeGateAuthorityMatches(command.AuthorityClass, gate.Operation) {
			return semantic("route-gate command")
		}
	case CommandExecutionPin:
		if !IsExecutionPinAuthority(command.AuthorityClass) || len(command.Batches) != 0 ||
			len(command.Transaction) != 0 || len(command.RequestLedger) != 0 ||
			len(command.RouteGate) != 0 ||
			len(command.ExecutionPin) != executionpin.CommandBytes {
			return semantic("execution-pin command payload or authority")
		}
		if _, err := openExecutionPinCommand(command.ExecutionPin); err != nil {
			return semantic("execution-pin command")
		}
	case CommandSplitCaptureActivate:
		if command.AuthorityClass != CommandAuthorityTopology || len(command.Batches) != 0 ||
			len(command.Transaction) != 0 || len(command.RequestLedger) != 0 ||
			len(command.RouteGate) != 0 || len(command.ExecutionPin) != 0 ||
			len(command.SplitCaptureActivation) == 0 {
			return semantic("split capture command payload")
		}
		if _, err := splitcapture.OpenCommand(command.SplitCaptureActivation); err != nil {
			return semantic("split capture command")
		}
	case CommandSplitCaptureRetire:
		if command.AuthorityClass != CommandAuthorityTopology || len(command.Batches) != 0 ||
			len(command.Transaction) != 0 || len(command.RequestLedger) != 0 ||
			len(command.RouteGate) != 0 || len(command.ExecutionPin) != 0 ||
			len(command.SplitCaptureActivation) != 0 {
			return semantic("split capture retirement payload")
		}
		if _, err := splitcapture.OpenRetire(command.SplitCaptureRetire); err != nil {
			return semantic("split capture retirement")
		}
	default:
		return semantic("unknown command kind")
	}
	return validateCommandEnvelopeMetadata(command, true)
}

func commandKindIsSessionLifecycle(kind CommandKind) bool {
	switch kind {
	case CommandSessionRetire, CommandSessionRelease, CommandSessionOpen,
		CommandSessionRenew, CommandSessionRevoke:
		return true
	default:
		return false
	}
}

func validateCommandEnvelopeMetadata(command Command, requireFingerprint bool) error {
	if !nonzero128(command.ClusterID) || !nonzero128(command.ClusterIncarnation) ||
		!nonzero128(command.ShardIncarnation) || !nonzero128(command.GroupID) ||
		!nonzero128(command.ClientID) {
		return semantic("command contains a zero identity")
	}
	if command.TopologyRecoveryEpoch == 0 || command.AllocationGeneration == 0 ||
		command.ReplicaSetVersion == 0 || command.ActivePolicyGeneration == 0 ||
		command.ProtectionEpoch == 0 || command.OwnershipEpoch == 0 ||
		command.SchemaGeneration == 0 || command.RoutingVersion == 0 ||
		command.RouteGeneration == 0 {
		return semantic("command contains a zero generation, epoch, or sequence")
	}
	if err := validateCommandClientTuple(
		command.Kind, command.ClientEpoch, command.ClientSequence, command.AckThrough,
	); err != nil {
		return err
	}
	if err := validateCommandLease(
		command.Kind, command.ExpectedDeadlineUnixNano, command.NextDeadlineUnixNano,
	); err != nil {
		return err
	}
	if requireFingerprint && !nonzeroDigest(command.Fingerprint) {
		return semantic("command contains a zero request fingerprint")
	}
	if len(command.Tenant) == 0 || len(command.Tenant) > MaxIdentityBytes {
		return semantic("tenant identity length")
	}
	if err := validateTextIdentity("distribution", command.Distribution, MaxIdentityBytes); err != nil {
		return err
	}
	if err := validateTextIdentity("shard", command.Shard, MaxIdentityBytes); err != nil {
		return err
	}
	return nil
}

func transactionOperationCarriesRelationBatches(
	operation distributedtxn.ReplicatedOperation,
) bool {
	switch operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedStagePrepareTarget,
		distributedtxn.ReplicatedStagePrepareTargetPage,
		distributedtxn.ReplicatedApplySingleTarget:
		return true
	default:
		return false
	}
}

func validateRelationBatches(batches []RelationMutationBatch) error {
	if len(batches) == 0 || len(batches) > MaxRelationBatches {
		return semantic("relation batch count")
	}
	mutations := 0
	var previous RelationID
	for index := range batches {
		batch := &batches[index]
		if batch.Relation == 0 || batch.Relation > MaxRelationID ||
			index != 0 && batch.Relation <= previous {
			return semantic("relation batch order or identity")
		}
		if len(batch.Mutations) == 0 ||
			len(batches) > 1 && len(batch.Mutations) > 1<<16-1 ||
			len(batch.Mutations) > MaxMutations-mutations {
			return semantic("mutation count")
		}
		mutations += len(batch.Mutations)
		previous = batch.Relation
	}
	return nil
}

// TransactionMutationDigest returns the domain-separated SHA-256 identity of
// canonical native relation batches. The fixed framing prefix binds the
// compact singleton relation ID and the batch/mutation counts, which otherwise
// live in the outer command header rather than singleton relation bytes.
func TransactionMutationDigest(
	batches []RelationMutationBatch,
) (distributedtxn.Digest, error) {
	if err := validateRelationBatches(batches); err != nil {
		return distributedtxn.Digest{}, err
	}
	var framing [8]byte
	binary.LittleEndian.PutUint16(framing[0:2], uint16(len(batches)))
	if len(batches) == 1 {
		binary.LittleEndian.PutUint16(framing[2:4], uint16(batches[0].Relation))
	}
	binary.LittleEndian.PutUint32(framing[4:8], uint32(commandMutationCount(Command{Batches: batches})))
	h := sha256.New()
	canonicalBytes := uint64(0)
	for batchIndex := range batches {
		batch := &batches[batchIndex]
		if len(batches) > 1 {
			var header [relationBatchHeaderBytes]byte
			binary.LittleEndian.PutUint16(header[0:2], uint16(batch.Relation))
			binary.LittleEndian.PutUint16(header[2:4], uint16(len(batch.Mutations)))
			payloadBytes := uint64(0)
			for mutationIndex := range batch.Mutations {
				mutation := batch.Mutations[mutationIndex]
				if err := validateMutation(mutation); err != nil {
					return distributedtxn.Digest{}, err
				}
				mutationBytes := uint64(mutationHeaderBytes + len(mutation.Key) + mutationWireValueBytes(mutation))
				var ok bool
				payloadBytes, ok = checkedAdd(payloadBytes, mutationBytes, MaxCommandBytes)
				if !ok {
					return distributedtxn.Digest{}, ErrEnvelopeTooLarge
				}
			}
			var ok bool
			canonicalBytes, ok = checkedAdd(
				canonicalBytes, uint64(relationBatchHeaderBytes)+payloadBytes, MaxCommandBytes,
			)
			if !ok {
				return distributedtxn.Digest{}, ErrEnvelopeTooLarge
			}
			binary.LittleEndian.PutUint32(header[4:8], uint32(payloadBytes))
			_, _ = h.Write(header[:])
		}
		for mutationIndex := range batch.Mutations {
			mutation := batch.Mutations[mutationIndex]
			if len(batches) == 1 {
				if err := validateMutation(mutation); err != nil {
					return distributedtxn.Digest{}, err
				}
				mutationBytes := uint64(mutationHeaderBytes + len(mutation.Key) + mutationWireValueBytes(mutation))
				var ok bool
				canonicalBytes, ok = checkedAdd(canonicalBytes, mutationBytes, MaxCommandBytes)
				if !ok {
					return distributedtxn.Digest{}, ErrEnvelopeTooLarge
				}
			}
			var header [mutationHeaderBytes]byte
			header[0] = byte(mutation.Kind)
			header[1] = mutationFlags(mutation)
			binary.LittleEndian.PutUint16(header[2:4], uint16(len(mutation.Key)))
			binary.LittleEndian.PutUint32(header[4:8], uint32(mutationWireValueBytes(mutation)))
			_, _ = h.Write(header[:])
			_, _ = h.Write(mutation.Key)
			if mutation.Kind.carriesCompare() {
				var compare [mutationDigestCompareBytes]byte
				binary.LittleEndian.PutUint64(compare[:8], mutation.ExpectedValueLength)
				copy(compare[8:], mutation.ExpectedValueDigest[:])
				_, _ = h.Write(compare[:])
			}
			if !mutation.Kind.compareOnly() {
				_, _ = h.Write(mutation.Value)
			}
			if mutation.Times != nil {
				_, _ = h.Write(mutation.Times[:])
			}
		}
	}
	var canonicalDigest [sha256.Size]byte
	h.Sum(canonicalDigest[:0])
	return finishTransactionMutationDigest(framing, canonicalDigest), nil
}

// TransactionMutationDigester reuses one SHA-256 state across an ordered
// target stream. It is not safe for concurrent calls. Reset is implicit
// in Digest, and the result is byte-identical to TransactionMutationDigest.
type TransactionMutationDigester struct {
	hash            hash.Hash
	framing         [8]byte
	relationHeader  [relationBatchHeaderBytes]byte
	mutationHeader  [mutationHeaderBytes]byte
	compare         [mutationDigestCompareBytes]byte
	canonicalDigest [sha256.Size]byte
}

// Digest returns the canonical native relation-batch identity while retaining
// only reusable fixed hash state between calls.
func (digester *TransactionMutationDigester) Digest(
	batches []RelationMutationBatch,
) (distributedtxn.Digest, error) {
	if err := validateRelationBatches(batches); err != nil {
		return distributedtxn.Digest{}, err
	}
	clear(digester.framing[:])
	binary.LittleEndian.PutUint16(digester.framing[0:2], uint16(len(batches)))
	if len(batches) == 1 {
		binary.LittleEndian.PutUint16(digester.framing[2:4], uint16(batches[0].Relation))
	}
	binary.LittleEndian.PutUint32(digester.framing[4:8], uint32(commandMutationCount(Command{Batches: batches})))
	if digester == nil {
		return distributedtxn.Digest{}, ErrEnvelopeSemantic
	}
	if digester.hash == nil {
		digester.hash = sha256.New()
	} else {
		digester.hash.Reset()
	}
	h := digester.hash
	canonicalBytes := uint64(0)
	for batchIndex := range batches {
		batch := &batches[batchIndex]
		if len(batches) > 1 {
			clear(digester.relationHeader[:])
			binary.LittleEndian.PutUint16(digester.relationHeader[0:2], uint16(batch.Relation))
			binary.LittleEndian.PutUint16(digester.relationHeader[2:4], uint16(len(batch.Mutations)))
			payloadBytes := uint64(0)
			for mutationIndex := range batch.Mutations {
				mutation := batch.Mutations[mutationIndex]
				if err := validateMutation(mutation); err != nil {
					return distributedtxn.Digest{}, err
				}
				mutationBytes := uint64(mutationHeaderBytes + len(mutation.Key) + mutationWireValueBytes(mutation))
				var ok bool
				payloadBytes, ok = checkedAdd(payloadBytes, mutationBytes, MaxCommandBytes)
				if !ok {
					return distributedtxn.Digest{}, ErrEnvelopeTooLarge
				}
			}
			var ok bool
			canonicalBytes, ok = checkedAdd(
				canonicalBytes, uint64(relationBatchHeaderBytes)+payloadBytes, MaxCommandBytes,
			)
			if !ok {
				return distributedtxn.Digest{}, ErrEnvelopeTooLarge
			}
			binary.LittleEndian.PutUint32(digester.relationHeader[4:8], uint32(payloadBytes))
			_, _ = h.Write(digester.relationHeader[:])
		}
		for mutationIndex := range batch.Mutations {
			mutation := batch.Mutations[mutationIndex]
			if len(batches) == 1 {
				if err := validateMutation(mutation); err != nil {
					return distributedtxn.Digest{}, err
				}
				mutationBytes := uint64(mutationHeaderBytes + len(mutation.Key) + mutationWireValueBytes(mutation))
				var ok bool
				canonicalBytes, ok = checkedAdd(canonicalBytes, mutationBytes, MaxCommandBytes)
				if !ok {
					return distributedtxn.Digest{}, ErrEnvelopeTooLarge
				}
			}
			clear(digester.mutationHeader[:])
			digester.mutationHeader[0] = byte(mutation.Kind)
			digester.mutationHeader[1] = mutationFlags(mutation)
			binary.LittleEndian.PutUint16(digester.mutationHeader[2:4], uint16(len(mutation.Key)))
			binary.LittleEndian.PutUint32(digester.mutationHeader[4:8], uint32(mutationWireValueBytes(mutation)))
			_, _ = h.Write(digester.mutationHeader[:])
			_, _ = h.Write(mutation.Key)
			if mutation.Kind.carriesCompare() {
				binary.LittleEndian.PutUint64(digester.compare[:8], mutation.ExpectedValueLength)
				copy(digester.compare[8:], mutation.ExpectedValueDigest[:])
				_, _ = h.Write(digester.compare[:])
			}
			if !mutation.Kind.compareOnly() {
				_, _ = h.Write(mutation.Value)
			}
			if mutation.Times != nil {
				_, _ = h.Write(mutation.Times[:])
			}
		}
	}
	h.Sum(digester.canonicalDigest[:0])
	return finishTransactionMutationDigest(digester.framing, digester.canonicalDigest), nil
}

// RelationMutationDigest recomputes the canonical mutation digest of the
// command's relation batches. A paged target's state machine uses it to
// extend the page chain, since a paged header carries only the chain root.
func (v CommandView) RelationMutationDigest() distributedtxn.Digest {
	return transactionMutationDigestFromBytes(
		v.relationBytes, v.mutationCount, v.relationCount, v.inlineRelationID,
	)
}

func transactionMutationDigestFromBytes(
	relationBytes []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) distributedtxn.Digest {
	var framing [8]byte
	binary.LittleEndian.PutUint16(framing[0:2], relationCount)
	binary.LittleEndian.PutUint16(framing[2:4], uint16(inlineRelationID))
	binary.LittleEndian.PutUint32(framing[4:8], totalMutations)
	canonicalDigest := sha256.Sum256(relationBytes)
	return finishTransactionMutationDigest(framing, canonicalDigest)
}

func finishTransactionMutationDigest(
	framing [8]byte,
	canonicalDigest [sha256.Size]byte,
) distributedtxn.Digest {
	var material [len(transactionMutationDigestDomain) + 8 + sha256.Size]byte
	cursor := copy(material[:], transactionMutationDigestDomain[:])
	cursor += copy(material[cursor:], framing[:])
	copy(material[cursor:], canonicalDigest[:])
	return distributedtxn.Digest(sha256.Sum256(material[:]))
}

type transactionControlMetadata struct {
	role             distributedtxn.ReplicatedRole
	operation        distributedtxn.ReplicatedOperation
	id               distributedtxn.ID
	expectedRevision uint64
	mutationDigest   distributedtxn.Digest
	manifestIndex    uint32
	// paged marks a paged target's command. Its header digest is the page
	// chain root, which no single command's batches hash to; the state
	// machine extends the chain from each page's own digest instead.
	paged bool
	// rangeChecks marks a single-target apply that carries range checks.
	// Such a command may carry no relation batch: it then only validates,
	// and its mutation digest is TransactionEmptyMutationDigest.
	rangeChecks bool
}

// TransactionEmptyMutationDigest is the mutation digest of a transaction
// command that carries no relation batch: a single-target apply made only of
// range checks.
func TransactionEmptyMutationDigest() distributedtxn.Digest {
	return transactionMutationDigestFromBytes(nil, 0, 0, 0)
}

func validatedTransactionControl(raw []byte) (transactionControlMetadata, error) {
	if err := distributedtxn.ValidateReplicatedCommand(raw); err != nil {
		return transactionControlMetadata{}, err
	}
	control := transactionControlMetadata{
		role:             distributedtxn.ReplicatedRole(raw[5]),
		operation:        distributedtxn.ReplicatedOperation(raw[6]),
		expectedRevision: binary.LittleEndian.Uint64(raw[24:32]),
	}
	copy(control.id[:], raw[32:48])
	copy(control.mutationDigest[:], raw[88:120])
	control.paged = raw[10] == 1
	control.rangeChecks = control.operation == distributedtxn.ReplicatedApplySingleTarget &&
		binary.LittleEndian.Uint32(raw[16:20]) != 0
	headerBytes := int(binary.LittleEndian.Uint16(raw[8:10]))
	if control.operation == distributedtxn.ReplicatedAppendManifestSegments {
		segments, openErr := distributedtxn.OpenManifestSegmentSequence(
			raw[headerBytes : len(raw)-4],
		)
		if openErr != nil {
			return transactionControlMetadata{}, openErr
		}
		control.manifestIndex = segments.FirstIndex()
	}
	return control, nil
}

// TransactionClientSequence derives the sole legal replicated retry sequence
// for an exact canonical transaction control body. Coordinator decisions use
// disjoint high-bit namespaces; target CAS transitions at one revision
// intentionally share a sequence and therefore cannot alias as distinct work.
func TransactionClientSequence(control []byte) (uint64, error) {
	view, err := validatedTransactionControl(control)
	if err != nil {
		return 0, semantic("transaction control")
	}
	return transactionClientSequence(view)
}

func transactionClientSequence(control transactionControlMetadata) (uint64, error) {
	if control.paged && control.role == distributedtxn.ReplicatedRoleTarget {
		// Every paged target command advances the control revision by at
		// least one, so ExpectedRevision+1 is unique and increasing. Page 0
		// (revision 0) takes sequence 1, like an unpaged stage.
		if control.expectedRevision == ^uint64(0) {
			return 0, semantic("transaction participant revision")
		}
		return control.expectedRevision + 1, nil
	}
	switch control.operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedBeginInteractiveCoordinator,
		distributedtxn.ReplicatedStagePrepareTarget:
		return 1, nil
	case distributedtxn.ReplicatedHeartbeatInteractiveCoordinator:
		// An interactive coordinator never appends manifest pages, so the
		// heartbeat at revision r owns sequence r+1 (begin owns 1).
		if control.expectedRevision >= transactionCoordinatorRevisionMax-1 {
			return 0, semantic("transaction coordinator revision")
		}
		return control.expectedRevision + 1, nil
	case distributedtxn.ReplicatedApplySingleTarget:
		if control.expectedRevision == 0 {
			return 0, semantic("direct participant issuer sequence")
		}
		return control.expectedRevision, nil
	case distributedtxn.ReplicatedAppendManifestSegments:
		// Page zero follows the atomic coordinator begin at sequence two.
		return 2 + uint64(control.manifestIndex), nil
	case distributedtxn.ReplicatedCommitCoordinator,
		distributedtxn.ReplicatedAbortCoordinator,
		distributedtxn.ReplicatedPushAbortCoordinator:
		// A push-abort is a decision at its revision and competes for the
		// same slot as the owner's commit or abort.
		if control.expectedRevision >= transactionCoordinatorRevisionMax {
			return 0, semantic("transaction coordinator revision")
		}
		return transactionCoordinatorDecisionTag | control.expectedRevision, nil
	case distributedtxn.ReplicatedRetireCoordinator:
		if control.expectedRevision >= transactionCoordinatorRevisionMax {
			return 0, semantic("transaction coordinator revision")
		}
		return transactionCoordinatorRetireTag | control.expectedRevision, nil
	case distributedtxn.ReplicatedApplyReleaseTarget,
		distributedtxn.ReplicatedAbortReleaseTarget:
		if control.expectedRevision == ^uint64(0) {
			return 0, semantic("transaction participant revision")
		}
		return control.expectedRevision + 1, nil
	default:
		return 0, semantic("transaction operation")
	}
}

func validateTransactionClientIdentity(
	clientID ID128,
	clientEpoch, clientSequence, ackThrough uint64,
	control transactionControlMetadata,
) error {
	wantEpoch := transactionCoordinatorEpoch
	if control.role == distributedtxn.ReplicatedRoleTarget {
		wantEpoch = transactionTargetEpoch
	}
	wantSequence, err := transactionClientSequence(control)
	if err != nil {
		return err
	}
	if clientID != ID128(control.id) || clientEpoch != wantEpoch ||
		clientSequence != wantSequence || ackThrough != 0 {
		return semantic("transaction client identity")
	}
	return nil
}

func commandMutationCount(command Command) int {
	count := 0
	for index := range command.Batches {
		count += len(command.Batches[index].Mutations)
	}
	return count
}

func validateTextIdentity(field, value string, limit int) error {
	if value == "" || len(value) > limit {
		return semantic(field + " identity length")
	}
	if !utf8.ValidString(value) {
		return semantic(field + " identity is not valid UTF-8")
	}
	return nil
}

func validateMutation(mutation Mutation) error {
	if len(mutation.Key) == 0 || len(mutation.Key) > MaxMutationKeyBytes {
		return semantic("mutation key length")
	}
	zeroExpected := mutation.ExpectedValueLength == 0 &&
		mutation.ExpectedValueDigest == (Digest{})
	if mutation.Times != nil && (!mutation.Kind.StoresRow() || !mutation.Times.Valid()) {
		return semantic("mutation statement times")
	}
	if mutation.ReturnDoc && !mutation.Kind.CanReturnDoc() {
		return semantic("mutation return doc flag")
	}
	switch mutation.Kind {
	case MutationPutConflict:
		if _, _, ok := OpenConflictValue(mutation.Value); !ok || !zeroExpected {
			return semantic("conflict mutation payload")
		}
	case MutationJSONInt64Delta:
		if !ValidJSONInt64Delta(mutation.Value) || !zeroExpected {
			return semantic("JSON integer delta payload")
		}
	case MutationPut, MutationPutAbsentOrEqual, MutationPutAbsent, MutationPutPresent, MutationPutIfAbsent:
		if len(mutation.Value) == 0 || len(mutation.Value) > MaxMutationValueBytes {
			return semantic("put value length")
		}
		if !zeroExpected {
			return semantic("put carries delete compare")
		}
	case MutationDelete:
		if len(mutation.Value) != 0 || !zeroExpected {
			return semantic("delete carries value bytes")
		}
	case MutationDeleteDigestEqual, MutationCheckDigestEqual:
		if len(mutation.Value) != 0 || mutation.ExpectedValueLength == 0 ||
			mutation.ExpectedValueLength > MaxMutationValueBytes ||
			mutation.ExpectedValueDigest == (Digest{}) {
			return semantic("delete compare value identity")
		}
	case MutationCheckAbsent:
		if len(mutation.Value) != 0 || !zeroExpected {
			return semantic("delete carries value bytes")
		}
	case MutationPutDigestEqual:
		if len(mutation.Value) == 0 || len(mutation.Value) > MaxMutationValueBytes ||
			mutation.ExpectedValueLength == 0 ||
			mutation.ExpectedValueLength > MaxMutationValueBytes ||
			mutation.ExpectedValueDigest == (Digest{}) {
			return semantic("put compare value identity")
		}
	default:
		return semantic("unknown mutation kind")
	}
	return nil
}

const (
	mutationFlagTimed     byte = 1 << 0
	mutationFlagReturnDoc byte = 1 << 1
	mutationFlagMask      byte = mutationFlagTimed | mutationFlagReturnDoc
)

func mutationFlags(mutation Mutation) byte {
	var flags byte
	if mutation.Times != nil {
		flags |= mutationFlagTimed
	}
	if mutation.ReturnDoc {
		flags |= mutationFlagReturnDoc
	}
	return flags
}

func mutationWireValueBytes(mutation Mutation) int {
	if mutation.Kind.compareOnly() {
		return mutationDigestCompareBytes
	}
	size := len(mutation.Value)
	if mutation.Kind == MutationPutDigestEqual {
		size += mutationDigestCompareBytes
	}
	if mutation.Times != nil {
		size += hlc.StatementTimesBytes
	}
	return size
}

// OpenCommand validates one exact command envelope and returns a borrowed
// view. It performs no allocation on valid input.
func OpenCommand(src []byte) (CommandView, error) {
	if len(src) < commandHeaderBytes+envelopeChecksumBytes {
		return CommandView{}, corrupt("short command")
	}
	if len(src) > MaxCommandBytes {
		return CommandView{}, ErrEnvelopeTooLarge
	}
	if !bytes.Equal(src[:8], commandMagic[:]) {
		return CommandView{}, corrupt("command magic")
	}
	sentinel := binary.LittleEndian.Uint16(src[8:10])
	if sentinel != commandCodecSentinel {
		return CommandView{}, unsupportedCommandSentinel(sentinel)
	}
	if binary.LittleEndian.Uint16(src[12:14]) != commandHeaderBytes {
		return CommandView{}, corrupt("command header size")
	}
	total := binary.LittleEndian.Uint32(src[16:20])
	bodyBytes := binary.LittleEndian.Uint32(src[20:24])
	if uint64(total) != uint64(len(src)) ||
		uint64(bodyBytes)+commandHeaderBytes+envelopeChecksumBytes != uint64(total) {
		return CommandView{}, corrupt("command total or body length")
	}
	if err := verifyEnvelopeChecksum(src); err != nil {
		return CommandView{}, err
	}
	kind, ok := openCommandKind(src[10])
	authorityClass := CommandAuthorityClass(src[11])
	flags := binary.LittleEndian.Uint16(src[14:16])
	if !ok || !validCommandAuthorityClass(authorityClass) ||
		(flags != 0 && !((kind == CommandMutationBatch || kind == CommandTransaction) && flags == commandFlagCompactBatches)) ||
		binary.LittleEndian.Uint16(src[246:248]) != 0 {
		return CommandView{}, semantic("command kind, flags, or reserved bytes")
	}
	if (kind == CommandRequestLedger) !=
		(authorityClass == CommandAuthorityRequestLedger) {
		return CommandView{}, semantic("request ledger authority class")
	}
	if (kind == CommandExecutionPin && !IsExecutionPinAuthority(authorityClass)) ||
		(kind != CommandExecutionPin && IsExecutionPinAuthority(authorityClass) &&
			!commandKindIsSessionLifecycle(kind)) {
		return CommandView{}, semantic("execution-pin authority class")
	}
	count := binary.LittleEndian.Uint32(src[24:28])
	relationCount := binary.LittleEndian.Uint16(src[28:30])
	inlineRelationID := RelationID(binary.LittleEndian.Uint16(src[30:32]))
	switch kind {
	case CommandMutationBatch, CommandRetainedPrune:
		if count == 0 || uint64(count) > MaxMutations || relationCount == 0 ||
			relationCount > MaxRelationBatches ||
			(relationCount == 1) != (inlineRelationID != 0) ||
			inlineRelationID > MaxRelationID {
			return CommandView{}, semantic("mutation or relation batch count")
		}
	case CommandSessionRetire, CommandSessionRelease, CommandSessionOpen,
		CommandSessionRenew, CommandSessionRevoke:
		if count != 0 || relationCount != 0 || inlineRelationID != 0 {
			return CommandView{}, semantic("session lifecycle command carries relation batches")
		}
	case CommandTransaction:
		if count == 0 && relationCount == 0 && inlineRelationID == 0 {
			break
		}
		if count == 0 || relationCount == 0 || uint64(count) > MaxMutations ||
			relationCount > MaxRelationBatches ||
			(relationCount == 1) != (inlineRelationID != 0) ||
			inlineRelationID > MaxRelationID {
			return CommandView{}, semantic("transaction mutation or relation batch count")
		}
	case CommandRequestLedger:
		if count != 0 || relationCount != 0 || inlineRelationID != 0 {
			return CommandView{}, semantic("request ledger command carries relation batches")
		}
	case CommandRouteGate:
		if count != 0 || relationCount != 0 ||
			inlineRelationID != 0 {
			return CommandView{}, semantic("route-gate command header")
		}
	case CommandExecutionPin:
		if !IsExecutionPinAuthority(authorityClass) || count != 0 || relationCount != 0 ||
			inlineRelationID != 0 {
			return CommandView{}, semantic("execution-pin command header")
		}
	case CommandSplitCaptureActivate, CommandSplitCaptureRetire:
		if authorityClass != CommandAuthorityTopology || count != 0 || relationCount != 0 || inlineRelationID != 0 {
			return CommandView{}, semantic("split capture command header")
		}
	}

	view := CommandView{kind: kind, AuthorityClass: authorityClass, compactBatches: flags == commandFlagCompactBatches}
	copy(view.ClusterID[:], src[32:48])
	copy(view.ClusterIncarnation[:], src[48:64])
	view.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(src[64:72])
	copy(view.ShardIncarnation[:], src[72:88])
	copy(view.GroupID[:], src[88:104])
	view.AllocationGeneration = binary.LittleEndian.Uint64(src[104:112])
	view.ReplicaSetVersion = binary.LittleEndian.Uint64(src[112:120])
	view.ActivePolicyGeneration = binary.LittleEndian.Uint64(src[120:128])
	view.ProtectionEpoch = binary.LittleEndian.Uint64(src[128:136])
	view.OwnershipEpoch = binary.LittleEndian.Uint64(src[136:144])
	view.SchemaGeneration = binary.LittleEndian.Uint64(src[144:152])
	view.RoutingVersion = binary.LittleEndian.Uint64(src[152:160])
	view.RouteGeneration = binary.LittleEndian.Uint64(src[160:168])
	copy(view.ClientID[:], src[168:184])
	view.ClientEpoch = binary.LittleEndian.Uint64(src[184:192])
	view.ClientSequence = binary.LittleEndian.Uint64(src[192:200])
	copy(view.Fingerprint[:], src[200:232])
	copy(view.RetryHome[:], src[232:240])
	view.AckThrough = binary.LittleEndian.Uint64(src[248:256])

	tenantLen := int(binary.LittleEndian.Uint16(src[240:242]))
	distributionLen := int(binary.LittleEndian.Uint16(src[242:244]))
	shardLen := int(binary.LittleEndian.Uint16(src[244:246]))
	identityBytes := tenantLen + distributionLen + shardLen
	bodyEnd := len(src) - envelopeChecksumBytes
	if tenantLen == 0 || tenantLen > MaxIdentityBytes ||
		distributionLen == 0 || distributionLen > MaxIdentityBytes ||
		shardLen == 0 || shardLen > MaxIdentityBytes ||
		identityBytes < 0 || identityBytes > bodyEnd-commandHeaderBytes {
		return CommandView{}, semantic("command identity lengths")
	}
	cursor := commandHeaderBytes
	end := cursor + tenantLen
	view.Tenant = src[cursor:end:end]
	cursor = end
	end = cursor + distributionLen
	view.Distribution = src[cursor:end:end]
	cursor = end
	end = cursor + shardLen
	view.Shard = src[cursor:end:end]
	cursor = end
	if !utf8.Valid(view.Distribution) || !utf8.Valid(view.Shard) {
		return CommandView{}, semantic("command text identity is not valid UTF-8")
	}
	if err := validateDecodedCommandScalars(view); err != nil {
		return CommandView{}, err
	}
	payload := src[cursor:bodyEnd:bodyEnd]
	switch kind {
	case CommandMutationBatch, CommandRetainedPrune:
		if kind == CommandRetainedPrune {
			if authorityClass != CommandAuthorityTopology || len(payload) < retainedPruneProofBytes {
				return CommandView{}, semantic("retained prune proof body")
			}
			proof, proofOK := openRetainedPruneProof(payload[:retainedPruneProofBytes])
			if !proofOK || proof.BatchDigest != view.Fingerprint {
				return CommandView{}, semantic("retained prune proof")
			}
			view.retainedPrune = proof
			payload = payload[retainedPruneProofBytes:]
		}
		if view.compactBatches {
			if err := validateCompactRelationBytes(
				payload, count, relationCount, inlineRelationID,
			); err != nil {
				return CommandView{}, err
			}
		} else if err := validateRelationBytes(
			payload, count, relationCount, inlineRelationID,
		); err != nil {
			return CommandView{}, err
		}
		view.relationBytes = payload
		if kind == CommandRetainedPrune {
			view.mutationCount = count
			view.relationCount = relationCount
			view.inlineRelationID = inlineRelationID
			batches := view.RelationBatches()
			for batches.Next() {
				mutations := batches.Batch().Mutations()
				for mutations.Next() {
					mutationKind := mutations.Mutation().Kind
					if mutationKind != MutationDelete && mutationKind != MutationDeleteDigestEqual {
						return CommandView{}, semantic("retained prune carries non-delete mutation")
					}
				}
			}
		}
	case CommandSessionOpen, CommandSessionRenew, CommandSessionRevoke:
		if len(payload) != sessionLeaseBodyBytes {
			return CommandView{}, semantic("session lease body length")
		}
		view.ExpectedDeadlineUnixNano = int64(binary.LittleEndian.Uint64(payload[0:8]))
		view.NextDeadlineUnixNano = int64(binary.LittleEndian.Uint64(payload[8:16]))
		if err := validateCommandLease(
			kind, view.ExpectedDeadlineUnixNano, view.NextDeadlineUnixNano,
		); err != nil {
			return CommandView{}, err
		}
	case CommandSessionRetire, CommandSessionRelease:
		if len(payload) != 0 {
			return CommandView{}, semantic("session lifecycle body length")
		}
	case CommandTransaction:
		if len(payload) < transactionLengthBytes {
			return CommandView{}, corrupt("transaction control length")
		}
		controlBytes64 := uint64(binary.LittleEndian.Uint32(payload[:transactionLengthBytes]))
		if controlBytes64 == 0 || controlBytes64 > distributedtxn.MaxReplicatedCommandBytes ||
			controlBytes64 > uint64(len(payload)-transactionLengthBytes) {
			return CommandView{}, corrupt("transaction control overruns command body")
		}
		controlEnd := transactionLengthBytes + int(controlBytes64)
		controlBytes := payload[transactionLengthBytes:controlEnd:controlEnd]
		control, err := validatedTransactionControl(controlBytes)
		if err != nil {
			return CommandView{}, corrupt("transaction control")
		}
		if err := validateTransactionClientIdentity(
			view.ClientID, view.ClientEpoch, view.ClientSequence, view.AckThrough, control,
		); err != nil {
			return CommandView{}, err
		}
		relationBytes := payload[controlEnd:len(payload):len(payload)]
		if control.rangeChecks && count == 0 && relationCount == 0 && inlineRelationID == 0 &&
			len(relationBytes) == 0 {
			if view.compactBatches {
				return CommandView{}, semantic("compact flag on empty transaction command")
			}
			if control.mutationDigest != TransactionEmptyMutationDigest() {
				return CommandView{}, semantic("transaction mutation digest")
			}
		} else if transactionOperationCarriesRelationBatches(control.operation) {
			if count == 0 || relationCount == 0 {
				return CommandView{}, semantic("transaction prepare has no relation batches")
			}
			if view.compactBatches {
				if control.paged || control.operation != distributedtxn.ReplicatedApplySingleTarget {
					return CommandView{}, semantic("compact flag on unsupported transaction operation")
				}
				digest, digestErr := validateAndDigestCompactRelationBytes(
					relationBytes, count, relationCount, inlineRelationID,
				)
				if digestErr != nil {
					return CommandView{}, digestErr
				}
				if digest != control.mutationDigest {
					return CommandView{}, semantic("transaction mutation digest")
				}
			} else {
				if err := validateRelationBytes(
					relationBytes, count, relationCount, inlineRelationID,
				); err != nil {
					return CommandView{}, err
				}
				if !control.paged && transactionMutationDigestFromBytes(
					relationBytes, count, relationCount, inlineRelationID,
				) != control.mutationDigest {
					return CommandView{}, semantic("transaction mutation digest")
				}
			}
			view.relationBytes = relationBytes
		} else if count != 0 || relationCount != 0 || inlineRelationID != 0 || len(relationBytes) != 0 || view.compactBatches {
			return CommandView{}, semantic("transaction operation carries relation batches")
		}
		view.transactionBytes = controlBytes
		view.transactionRole = control.role
		view.transactionOp = control.operation
	case CommandRequestLedger:
		if len(payload) == 0 {
			return CommandView{}, semantic("request ledger body length")
		}
		ledger, err := requestledger.OpenCommandInto(payload, nil)
		if err != nil {
			return CommandView{}, corrupt("request ledger command")
		}
		view.requestLedgerBytes = payload
		view.requestLedgerIdentity = RequestLedgerIdentity{
			Operation: ledger.Operation, KeyDigest: ledger.KeyDigest,
			RequestDigest: ledger.RequestDigest, PlanRoot: ledger.PlanRoot,
			RangeIdentity: ledger.ExpectedRangeIdentity,
		}
	case CommandRouteGate:
		gate, gateErr := routegate.OpenCommand(payload)
		if len(payload) != routegate.CommandBytes || gateErr != nil ||
			!routeGateAuthorityMatches(authorityClass, gate.Operation) {
			return CommandView{}, semantic("route-gate command body")
		}
		view.routeGateBytes = payload
	case CommandExecutionPin:
		if len(payload) != executionpin.CommandBytes {
			return CommandView{}, semantic("execution-pin body length")
		}
		if _, err := openExecutionPinCommand(payload); err != nil {
			return CommandView{}, semantic("execution-pin command")
		}
		view.executionPinBytes = payload
	case CommandSplitCaptureActivate:
		if _, err := splitcapture.OpenCommand(payload); err != nil {
			return CommandView{}, semantic("split capture command body")
		}
		view.splitCaptureBytes = payload
	case CommandSplitCaptureRetire:
		if _, err := splitcapture.OpenRetire(payload); err != nil {
			return CommandView{}, semantic("split capture retirement body")
		}
		view.splitCaptureBytes = payload
	}
	view.raw = src[:len(src):len(src)]
	view.mutationCount = count
	view.relationCount = relationCount
	view.inlineRelationID = inlineRelationID
	return view, nil
}

func routeGateAuthorityMatches(class CommandAuthorityClass, operation routegate.Operation) bool {
	switch operation {
	case routegate.OperationBeginExclusive, routegate.OperationReleaseExclusive,
		routegate.OperationCompactReleased:
		return class == CommandAuthorityTopology
	default:
		return false
	}
}

func openCommandKind(wire uint8) (CommandKind, bool) {
	switch wire {
	case commandWireMutationBatch:
		return CommandMutationBatch, true
	case commandWireSessionRetire:
		return CommandSessionRetire, true
	case commandWireSessionRelease:
		return CommandSessionRelease, true
	case commandWireSessionOpen:
		return CommandSessionOpen, true
	case commandWireSessionRenew:
		return CommandSessionRenew, true
	case commandWireSessionRevoke:
		return CommandSessionRevoke, true
	case commandWireTransaction:
		return CommandTransaction, true
	case commandWireRequestLedger:
		return CommandRequestLedger, true
	case commandWireRouteGate:
		return CommandRouteGate, true
	case commandWireExecutionPin:
		return CommandExecutionPin, true
	case commandWireRetainedPrune:
		return CommandRetainedPrune, true
	case commandWireSplitCaptureActivate:
		return CommandSplitCaptureActivate, true
	case commandWireSplitCaptureRetire:
		return CommandSplitCaptureRetire, true
	default:
		return 0, false
	}
}

func validateDecodedCommandScalars(view CommandView) error {
	if !nonzero128(view.ClusterID) || !nonzero128(view.ClusterIncarnation) ||
		!nonzero128(view.ShardIncarnation) || !nonzero128(view.GroupID) ||
		!nonzero128(view.ClientID) || !nonzeroDigest(view.Fingerprint) {
		return semantic("command contains a zero identity or fingerprint")
	}
	if view.TopologyRecoveryEpoch == 0 || view.AllocationGeneration == 0 ||
		view.ReplicaSetVersion == 0 || view.ActivePolicyGeneration == 0 ||
		view.ProtectionEpoch == 0 || view.OwnershipEpoch == 0 ||
		view.SchemaGeneration == 0 || view.RoutingVersion == 0 ||
		view.RouteGeneration == 0 {
		return semantic("command contains a zero generation, epoch, or sequence")
	}
	return validateCommandClientTuple(
		view.kind, view.ClientEpoch, view.ClientSequence, view.AckThrough,
	)
}

func validateCommandClientTuple(kind CommandKind, epoch, sequence, ackThrough uint64) error {
	if kind == CommandSessionOpen {
		if epoch != 0 || sequence != 1 || ackThrough != 0 {
			return semantic("session open client tuple")
		}
		return nil
	}
	if epoch == 0 || sequence == 0 {
		return semantic("command contains a zero client epoch or sequence")
	}
	if ackThrough >= sequence {
		return semantic("command acknowledgement does not precede client sequence")
	}
	return nil
}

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

func commandCarriesLeaseBody(kind CommandKind) bool {
	switch kind {
	case CommandSessionOpen, CommandSessionRenew, CommandSessionRevoke:
		return true
	default:
		return false
	}
}

func validateCommandLease(kind CommandKind, expected, next int64) error {
	switch kind {
	case CommandSessionOpen:
		if expected != 0 || next <= 0 {
			return semantic("session open lease deadlines")
		}
	case CommandSessionRenew:
		if expected <= 0 || next <= expected {
			return semantic("session renew lease deadlines")
		}
	case CommandSessionRevoke:
		if expected <= 0 || next != 0 {
			return semantic("session revoke lease deadlines")
		}
	default:
		if expected != 0 || next != 0 {
			return semantic("non-lease command carries lease deadlines")
		}
	}
	return nil
}

func validateMutationBytes(src []byte, count uint32) error {
	cursor := 0
	for index := uint32(0); index < count; index++ {
		if len(src)-cursor < mutationHeaderBytes {
			return corrupt("mutation header overruns command body")
		}
		header := src[cursor : cursor+mutationHeaderBytes]
		kind := MutationKind(header[0])
		flags := header[1]
		timed := flags&mutationFlagTimed != 0
		returnDoc := flags&mutationFlagReturnDoc != 0
		if flags&^mutationFlagMask != 0 || timed && !kind.StoresRow() || returnDoc && !kind.CanReturnDoc() {
			return semantic("mutation reserved byte")
		}
		keyLen := int(binary.LittleEndian.Uint16(header[2:4]))
		valueLen64 := uint64(binary.LittleEndian.Uint32(header[4:8]))
		maxValueLen64 := uint64(MaxMutationValueBytes)
		switch kind {
		case MutationDelete, MutationCheckAbsent:
			maxValueLen64 = 0
		case MutationDeleteDigestEqual, MutationCheckDigestEqual:
			maxValueLen64 = mutationDigestCompareBytes
		case MutationPutDigestEqual:
			maxValueLen64 += mutationDigestCompareBytes
		}
		if timed {
			maxValueLen64 += hlc.StatementTimesBytes
		}
		if keyLen == 0 || keyLen > MaxMutationKeyBytes ||
			valueLen64 > maxValueLen64 {
			return semantic("mutation key or value length")
		}
		payload, ok := checkedAdd(uint64(keyLen), valueLen64, uint64(len(src)-cursor-mutationHeaderBytes))
		if !ok {
			return corrupt("mutation payload overruns command body")
		}
		cursor += mutationHeaderBytes
		end := cursor + int(payload)
		value := src[cursor+keyLen : end]
		if timed {
			row := len(value) - hlc.StatementTimesBytes
			if row < 0 || !(*hlc.StatementTimes)(value[row:]).Valid() {
				return semantic("mutation statement times")
			}
			value = value[:row]
		}
		switch kind {
		case MutationPutConflict:
			if _, _, ok := OpenConflictValue(value); !ok {
				return semantic("conflict mutation payload")
			}
		case MutationJSONInt64Delta:
			if !ValidJSONInt64Delta(value) {
				return semantic("JSON integer delta payload")
			}
		case MutationPut, MutationPutAbsentOrEqual, MutationPutAbsent, MutationPutPresent, MutationPutIfAbsent:
			if len(value) == 0 || len(value) > MaxMutationValueBytes {
				return semantic("put value length")
			}
		case MutationDelete, MutationCheckAbsent:
			if len(value) != 0 {
				return semantic("delete carries value bytes")
			}
		case MutationDeleteDigestEqual, MutationCheckDigestEqual:
			if len(value) != mutationDigestCompareBytes ||
				binary.LittleEndian.Uint64(value[:8]) == 0 ||
				binary.LittleEndian.Uint64(value[:8]) > MaxMutationValueBytes ||
				allZero(value[8:]) {
				return semantic("delete compare value identity")
			}
		case MutationPutDigestEqual:
			if len(value) <= mutationDigestCompareBytes ||
				len(value)-mutationDigestCompareBytes > MaxMutationValueBytes ||
				binary.LittleEndian.Uint64(value[:8]) == 0 ||
				binary.LittleEndian.Uint64(value[:8]) > MaxMutationValueBytes ||
				allZero(value[8:mutationDigestCompareBytes]) {
				return semantic("put compare value identity")
			}
		default:
			return semantic("unknown mutation kind")
		}
		cursor = end
	}
	if cursor != len(src) {
		return corrupt("command body has trailing mutation bytes")
	}
	return nil
}

func validateAndDigestCompactRelationBytes(
	src []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) (distributedtxn.Digest, error) {
	s := compactBatchCursorScratchPool.Get().(*compactBatchCursorScratch)
	defer func() {
		s.cursor.body = nil
		s.cursor.keyPrefix = nil
		s.cursor.staticBuf = nil
		s.cursor.dictEntries = s.cursor.dictEntries[:0]
		compactBatchCursorScratchPool.Put(s)
	}()
	if s.hash == nil {
		s.hash = sha256.New()
	} else {
		s.hash.Reset()
	}
	clear(s.framing[:])
	binary.LittleEndian.PutUint16(s.framing[0:2], relationCount)
	if relationCount == 1 {
		if inlineRelationID == 0 || inlineRelationID > MaxRelationID {
			return distributedtxn.Digest{}, semantic("inline relation identity")
		}
		binary.LittleEndian.PutUint16(s.framing[2:4], uint16(inlineRelationID))
	} else if relationCount < 2 || relationCount > MaxRelationBatches || inlineRelationID != 0 {
		return distributedtxn.Digest{}, semantic("relation batch count")
	}
	binary.LittleEndian.PutUint32(s.framing[4:8], totalMutations)

	hashBatch := func(rmb []byte, expectedCount uint32, writeRelHeader bool, rel RelationID) error {
		tail, err := s.cursor.Open(rmb)
		if err != nil || len(tail) != 0 {
			return corrupt("compact RMB1 frame")
		}
		if uint32(s.cursor.Rows()) != expectedCount {
			return semantic("compact RMB1 row count disagrees with command header")
		}
		if writeRelHeader {
			var rawPayload uint64
			for {
				mv, ok, decErr := s.cursor.NextMutationInto(s.key[:0], s.val[:0], &s.times)
				if decErr != nil {
					return corrupt("compact RMB1 row")
				}
				if !ok {
					break
				}
				s.val = mv.Value
				m := Mutation{
					Kind: mv.Kind, Key: mv.Key, Value: mv.Value, ReturnDoc: mv.ReturnDoc,
					Times: mv.Times, ExpectedValueLength: mv.ExpectedValueLength, ExpectedValueDigest: mv.ExpectedValueDigest,
				}
				if vErr := validateMutation(m); vErr != nil {
					return vErr
				}
				var okAdd bool
				rawPayload, okAdd = checkedAdd(rawPayload, uint64(mutationHeaderBytes+len(m.Key)+mutationWireValueBytes(m)), MaxCommandBytes)
				if !okAdd {
					return ErrEnvelopeTooLarge
				}
			}
			clear(s.relationHeader[:])
			binary.LittleEndian.PutUint16(s.relationHeader[0:2], uint16(rel))
			binary.LittleEndian.PutUint16(s.relationHeader[2:4], uint16(expectedCount))
			binary.LittleEndian.PutUint32(s.relationHeader[4:8], uint32(rawPayload))
			_, _ = s.hash.Write(s.relationHeader[:])
			if _, err = s.cursor.Open(rmb); err != nil {
				return corrupt("compact RMB1 frame")
			}
		}
		var seen uint32
		var canonicalBytes uint64
		for {
			mv, ok, decErr := s.cursor.NextMutationInto(s.key[:0], s.val[:0], &s.times)
			if decErr != nil {
				return corrupt("compact RMB1 row")
			}
			if !ok {
				break
			}
			s.val = mv.Value
			m := Mutation{
				Kind: mv.Kind, Key: mv.Key, Value: mv.Value, ReturnDoc: mv.ReturnDoc,
				Times: mv.Times, ExpectedValueLength: mv.ExpectedValueLength, ExpectedValueDigest: mv.ExpectedValueDigest,
			}
			if !writeRelHeader {
				if vErr := validateMutation(m); vErr != nil {
					return vErr
				}
				var okAdd bool
				canonicalBytes, okAdd = checkedAdd(canonicalBytes, uint64(mutationHeaderBytes+len(m.Key)+mutationWireValueBytes(m)), MaxCommandBytes)
				if !okAdd {
					return ErrEnvelopeTooLarge
				}
			}
			clear(s.mutationHeader[:])
			s.mutationHeader[0] = byte(m.Kind)
			s.mutationHeader[1] = mutationFlags(m)
			binary.LittleEndian.PutUint16(s.mutationHeader[2:4], uint16(len(m.Key)))
			binary.LittleEndian.PutUint32(s.mutationHeader[4:8], uint32(mutationWireValueBytes(m)))
			_, _ = s.hash.Write(s.mutationHeader[:])
			_, _ = s.hash.Write(m.Key)
			if m.Kind.carriesCompare() {
				binary.LittleEndian.PutUint64(s.compare[:8], m.ExpectedValueLength)
				copy(s.compare[8:], m.ExpectedValueDigest[:])
				_, _ = s.hash.Write(s.compare[:])
			}
			if !m.Kind.compareOnly() {
				_, _ = s.hash.Write(m.Value)
			}
			if m.Times != nil {
				_, _ = s.hash.Write(m.Times[:])
			}
			seen++
		}
		if seen != expectedCount {
			return semantic("compact RMB1 row count disagrees with decoded rows")
		}
		return nil
	}

	if relationCount == 1 {
		if err := hashBatch(src, totalMutations, false, inlineRelationID); err != nil {
			return distributedtxn.Digest{}, err
		}
		s.hash.Sum(s.digest[:0])
		return finishTransactionMutationDigest(s.framing, s.digest), nil
	}
	cursor := 0
	mutations := uint32(0)
	var previous RelationID
	for ordinal := uint16(0); ordinal < relationCount; ordinal++ {
		if len(src)-cursor < relationBatchHeaderBytes {
			return distributedtxn.Digest{}, corrupt("relation batch header overruns command body")
		}
		header := src[cursor : cursor+relationBatchHeaderBytes]
		relation := RelationID(binary.LittleEndian.Uint16(header[0:2]))
		count := binary.LittleEndian.Uint16(header[2:4])
		payloadBytes64 := uint64(binary.LittleEndian.Uint32(header[4:8]))
		if relation == 0 || relation > MaxRelationID ||
			ordinal != 0 && relation <= previous || count == 0 {
			return distributedtxn.Digest{}, semantic("relation batch order, identity, or mutation count")
		}
		remaining := uint64(len(src) - cursor - relationBatchHeaderBytes)
		if payloadBytes64 > remaining {
			return distributedtxn.Digest{}, corrupt("relation batch payload overruns command body")
		}
		cursor += relationBatchHeaderBytes
		end := cursor + int(payloadBytes64)
		if err := hashBatch(src[cursor:end], uint32(count), true, relation); err != nil {
			return distributedtxn.Digest{}, err
		}
		if mutations > uint32(MaxMutations)-uint32(count) {
			return distributedtxn.Digest{}, semantic("mutation count")
		}
		mutations += uint32(count)
		cursor = end
		previous = relation
	}
	if cursor != len(src) {
		return distributedtxn.Digest{}, corrupt("command body has trailing relation bytes")
	}
	if mutations != totalMutations {
		return distributedtxn.Digest{}, semantic("relation mutation count disagrees with command header")
	}
	s.hash.Sum(s.digest[:0])
	return finishTransactionMutationDigest(s.framing, s.digest), nil
}

func validateCompactMutationBytes(src []byte, expectedCount uint32) error {
	s := compactBatchCursorScratchPool.Get().(*compactBatchCursorScratch)
	defer func() {
		s.cursor.body = nil
		s.cursor.keyPrefix = nil
		s.cursor.staticBuf = nil
		s.cursor.dictEntries = s.cursor.dictEntries[:0]
		compactBatchCursorScratchPool.Put(s)
	}()
	tail, err := s.cursor.Open(src)
	if err != nil || len(tail) != 0 {
		return corrupt("compact RMB1 frame")
	}
	if uint32(s.cursor.Rows()) != expectedCount {
		return semantic("compact RMB1 row count disagrees with command header")
	}
	var seen uint32
	for {
		mv, ok, decErr := s.cursor.NextMutationInto(s.key[:0], s.val[:0], &s.times)
		if decErr != nil {
			return corrupt("compact RMB1 row")
		}
		if !ok {
			break
		}
		s.val = mv.Value
		if err := validateMutation(Mutation{
			Kind:                mv.Kind,
			Key:                 mv.Key,
			Value:               mv.Value,
			ReturnDoc:           mv.ReturnDoc,
			Times:               mv.Times,
			ExpectedValueLength: mv.ExpectedValueLength,
			ExpectedValueDigest: mv.ExpectedValueDigest,
		}); err != nil {
			return err
		}
		seen++
	}
	if seen != expectedCount {
		return semantic("compact RMB1 row count disagrees with decoded rows")
	}
	return nil
}

func validateCompactRelationBytes(
	src []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) error {
	if relationCount == 1 {
		if inlineRelationID == 0 || inlineRelationID > MaxRelationID {
			return semantic("inline relation identity")
		}
		return validateCompactMutationBytes(src, totalMutations)
	}
	if relationCount < 2 || relationCount > MaxRelationBatches || inlineRelationID != 0 {
		return semantic("relation batch count")
	}
	cursor := 0
	mutations := uint32(0)
	var previous RelationID
	for ordinal := uint16(0); ordinal < relationCount; ordinal++ {
		if len(src)-cursor < relationBatchHeaderBytes {
			return corrupt("relation batch header overruns command body")
		}
		header := src[cursor : cursor+relationBatchHeaderBytes]
		relation := RelationID(binary.LittleEndian.Uint16(header[0:2]))
		count := binary.LittleEndian.Uint16(header[2:4])
		payloadBytes64 := uint64(binary.LittleEndian.Uint32(header[4:8]))
		if relation == 0 || relation > MaxRelationID ||
			ordinal != 0 && relation <= previous || count == 0 {
			return semantic("relation batch order, identity, or mutation count")
		}
		remaining := uint64(len(src) - cursor - relationBatchHeaderBytes)
		if payloadBytes64 > remaining {
			return corrupt("relation batch payload overruns command body")
		}
		cursor += relationBatchHeaderBytes
		end := cursor + int(payloadBytes64)
		if err := validateCompactMutationBytes(src[cursor:end], uint32(count)); err != nil {
			return err
		}
		if mutations > uint32(MaxMutations)-uint32(count) {
			return semantic("mutation count")
		}
		mutations += uint32(count)
		cursor = end
		previous = relation
	}
	if cursor != len(src) {
		return corrupt("command body has trailing relation bytes")
	}
	if mutations != totalMutations {
		return semantic("relation mutation count disagrees with command header")
	}
	return nil
}

func validateRelationBytes(
	src []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) error {
	if relationCount == 1 {
		if inlineRelationID == 0 || inlineRelationID > MaxRelationID {
			return semantic("inline relation identity")
		}
		return validateMutationBytes(src, totalMutations)
	}
	if relationCount < 2 || relationCount > MaxRelationBatches || inlineRelationID != 0 {
		return semantic("relation batch count")
	}
	cursor := 0
	mutations := uint32(0)
	var previous RelationID
	for ordinal := uint16(0); ordinal < relationCount; ordinal++ {
		if len(src)-cursor < relationBatchHeaderBytes {
			return corrupt("relation batch header overruns command body")
		}
		header := src[cursor : cursor+relationBatchHeaderBytes]
		relation := RelationID(binary.LittleEndian.Uint16(header[0:2]))
		count := binary.LittleEndian.Uint16(header[2:4])
		payloadBytes64 := uint64(binary.LittleEndian.Uint32(header[4:8]))
		if relation == 0 || relation > MaxRelationID ||
			ordinal != 0 && relation <= previous || count == 0 {
			return semantic("relation batch order, identity, or mutation count")
		}
		remaining := uint64(len(src) - cursor - relationBatchHeaderBytes)
		if payloadBytes64 > remaining {
			return corrupt("relation batch payload overruns command body")
		}
		cursor += relationBatchHeaderBytes
		end := cursor + int(payloadBytes64)
		if err := validateMutationBytes(src[cursor:end], uint32(count)); err != nil {
			return err
		}
		if mutations > uint32(MaxMutations)-uint32(count) {
			return semantic("mutation count")
		}
		mutations += uint32(count)
		cursor = end
		previous = relation
	}
	if cursor != len(src) {
		return corrupt("command body has trailing relation bytes")
	}
	if mutations != totalMutations {
		return semantic("relation mutation count disagrees with command header")
	}
	return nil
}

func allZero(src []byte) bool {
	var aggregate byte
	for _, value := range src {
		aggregate |= value
	}
	return aggregate == 0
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

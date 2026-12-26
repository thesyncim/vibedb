package replication

import (
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/routegate"
)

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

// AppendCommand appends one deterministic command. On validation failure it
// returns the original dst unchanged. A correctly pre-sized dst incurs no heap
// allocation. Input slices must not overlap the writable append region in dst's
// current backing array; such aliases are rejected before dst is modified.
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
	var payloadBytes uint64
	switch command.Kind {
	case CommandTransaction:
		payloadBytes = uint64(transactionLengthBytes + transactionBytes)
	case CommandRequestLedger:
		payloadBytes = uint64(len(command.RequestLedger))
	case CommandRouteGate:
		payloadBytes = routegate.CommandBytes
	case CommandExecutionPin:
		payloadBytes = executionpin.CommandBytes
	case CommandRetainedPrune:
		payloadBytes = retainedPruneProofBytes
	case CommandSplitCaptureActivate:
		payloadBytes = uint64(len(command.SplitCaptureActivation))
	case CommandSplitCaptureRetire:
		payloadBytes = uint64(len(command.SplitCaptureRetire))
	}
	if payloadBytes != 0 {
		var ok bool
		total, ok = checkedAdd(total, payloadBytes, MaxCommandBytes)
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

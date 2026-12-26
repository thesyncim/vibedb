package replication

import (
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

const (
	mutationFlagTimed     byte = 1 << 0
	mutationFlagReturnDoc byte = 1 << 1
	mutationFlagMask      byte = mutationFlagTimed | mutationFlagReturnDoc
)

func validateCommandAuthority(kind CommandKind, class CommandAuthorityClass) error {
	if (kind == CommandRequestLedger) != (class == CommandAuthorityRequestLedger) {
		return semantic("request ledger authority class")
	}
	if (kind == CommandExecutionPin && !IsExecutionPinAuthority(class)) ||
		(kind != CommandExecutionPin && IsExecutionPinAuthority(class) &&
			!commandKindIsSessionLifecycle(kind)) {
		return semantic("execution-pin authority class")
	}
	return nil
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
	if err := validateCommandAuthority(command.Kind, command.AuthorityClass); err != nil {
		return err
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

func allZero(src []byte) bool {
	var aggregate byte
	for _, value := range src {
		aggregate |= value
	}
	return aggregate == 0
}

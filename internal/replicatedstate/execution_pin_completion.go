package replicatedstate

import (
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
)

// MaxExecutionPinCompletionEnvelopeBytes is the exact upper bound for the
// fixed transferable execution-pin proof carried inline.
const MaxExecutionPinCompletionEnvelopeBytes = replication.MaxEmptyResultCompletionEnvelopeBytes + executionpin.CompletionBytes

func (m *Machine) appendExecutionPinCompletion(
	dst []byte,
	command replication.CommandView,
	slot SessionSlotView,
	snapshot pointSnapshot,
) ([]byte, error) {
	nested, err := command.OpenExecutionPin()
	if err != nil {
		return dst, err
	}
	var proof executionpin.Completion
	if slot.ResultCode == ResultApplied {
		record, found, readErr := executionPinRecordAt(snapshot, nested.PinID)
		if readErr != nil || !found {
			return dst, ErrExecutionPinStateCorrupt
		}
		proof, err = executionpin.CompletionFromApplied(
			nested, record, executionPinAuthorityDigest(command), slot.AppliedSequence,
		)
	} else {
		switch slot.ResultCode {
		case ResultIndexConflict, ResultIntentBusy, ResultTargetBound, ResultStaleFence:
			proof, err = executionpin.RefusalCompletion(nested.Operation)
		default:
			return dst, ErrCompletionCorrupt
		}
	}
	if err != nil {
		return dst, ErrExecutionPinStateCorrupt
	}
	var result [executionpin.CompletionBytes]byte
	resultBytes, err := executionpin.AppendCompletion(result[:0], proof)
	if err != nil {
		return dst, ErrExecutionPinStateCorrupt
	}
	return m.appendInlineCompletion(dst, command.Tenant, command.ClientID, command.ClientEpoch, command.ClientSequence,
		command.Fingerprint, command.RetryHome, slot.ReplicaSetVersion, slot.ActivePolicyGeneration,
		slot.ProtectionEpoch, slot.RoutingVersion, slot.RouteGeneration, slot.AppliedSequence,
		slot.ResultCode, ResultFormatExecutionPin, resultBytes)
}

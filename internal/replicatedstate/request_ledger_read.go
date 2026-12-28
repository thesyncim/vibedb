package replicatedstate

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (m *Machine) lookupRequestLedgerCompletionAtSnapshot(
	command replication.CommandView,
	dst []byte,
	workspace *CompletionLookupWorkspace,
) (CompletionLookup, error) {
	if workspace == nil || workspace.snapshot.live == nil {
		return CompletionLookup{}, ErrCompletionWorkspaceBusy
	}
	// A lookup has no applying entry and so no commit clock. Every fused
	// command's replay witness is decided before its pin needs one.
	plan, err := m.planRequestLedgerCommand(
		command, m.state.Applied+1, hlc.Timestamp{}, m.state, workspace.snapshot,
	)
	if err != nil {
		if errors.Is(err, ErrAdmissionBound) {
			return CompletionLookup{}, ErrCompletionNotFound
		}
		return CompletionLookup{}, m.fail(err)
	}
	lastEntry := m.state.LastKind == RecordNormal &&
		m.state.LastEntryType == 0 &&
		normalEntryDigest(raftmodel.ApplyMeta{
			Index: m.state.Applied, Term: m.state.LastTerm, Type: m.state.LastEntryType,
		}, command.Bytes()) == m.state.LastEntryDigest
	if len(plan.rows) != 0 {
		// A command which would still mutate the coherent post-apply cut has no
		// retained completion. The caller must repropose its inner revision CAS.
		return CompletionLookup{}, ErrCompletionNotFound
	}
	if plan.completion.ResultCode == ResultRequestLedgerCapacity ||
		plan.completion.ResultCode == ResultRequestLedgerNotFound ||
		plan.completion.ResultCode == ResultRequestLedgerWrongRange {
		// Stateless refusals settle directly only while this exact command is
		// the authenticated last applied entry. Once another entry advances the
		// publication there is intentionally no per-request refusal tombstone;
		// retrying the inner CAS is safe because no data was dispatched.
		if !lastEntry {
			return CompletionLookup{}, ErrCompletionNotFound
		}
	}
	var result [RequestLedgerCompletionResultBytes]byte
	resultBytes, err := AppendRequestLedgerCompletionResult(result[:0], plan.completion)
	if err != nil {
		return CompletionLookup{}, m.fail(err)
	}
	completion, err := m.appendRequestLedgerCompletion(dst[:0], command, plan.completion, resultBytes)
	if err != nil {
		return CompletionLookup{}, m.fail(err)
	}
	return CompletionLookup{
		// CompletionLookup.Key remains the outer proposal identity used by the
		// generic raft settlement path. The independently authenticated inner
		// ledger key is carried in RequestLedgerCompletionResult.KeyDigest.
		Key: SessionKey(command.AuthorityClass, command.Tenant, command.ClientID), Bytes: completion,
		AppliedSequence: m.state.Applied,
	}, nil
}

func (m *Machine) appendRequestLedgerCompletion(
	dst []byte,
	command replication.CommandView,
	result RequestLedgerCompletionResult,
	resultBytes []byte,
) ([]byte, error) {
	if len(resultBytes) != RequestLedgerCompletionResultBytes {
		return dst, ErrCompletionCorrupt
	}
	return m.appendInlineCompletion(dst, command.Tenant, command.ClientID, command.ClientEpoch, command.ClientSequence,
		command.Fingerprint, command.RetryHome, m.state.ReplicaSetVersion, m.state.Binding.ActivePolicyGeneration,
		m.state.Binding.ProtectionEpoch, m.state.Binding.RoutingVersion, m.state.Binding.RouteGeneration, m.state.Applied,
		result.ResultCode, ResultFormatRequestLedger, resultBytes)
}

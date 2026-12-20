package replicatedstate

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// SplitAbortEvidence identifies an immutable release. For the coordinator
// group a retired abort additionally attests to all participant releases.
// Only that group sets TargetCount. A participant binds the coordinator's
// original allocation and the mutation; a cancellation also returns its
// ordinal plus one in the sealed scalar.
type SplitAbortEvidence struct {
	Pin, Mutation            distributedtxn.Digest
	Coordinator, Incarnation replication.ID128
	Allocation, TargetCount  uint64
}

func (e SplitAbortEvidence) Challenge(b Binding, manifest [32]byte, id distributedtxn.ID) SplitReceiptChallenge {
	// The sealed logical target has the immutable group and shard incarnation,
	// not an allocation generation. Never infer one from a successor.
	b.AllocationGeneration = 0
	h := sha256.New()
	h.Write([]byte("vibedb/split-abort/1"))
	h.Write(e.Pin[:])
	h.Write(e.Mutation[:])
	h.Write(e.Coordinator[:])
	h.Write(e.Incarnation[:])
	var v [16]byte
	binary.LittleEndian.PutUint64(v[:8], e.Allocation)
	binary.LittleEndian.PutUint64(v[8:], e.TargetCount)
	h.Write(v[:])
	q := SplitReceiptChallenge{Lane: id, Binding: splitReceiptBinding(b), Manifest: manifest}
	h.Sum(q.Command[:0])
	return q
}

// PagedAbortReleased verifies terminal progress in a decoded target summary.
// Callers must also match the transaction, coordinator and mutation identity.
func (r *TransactionRecoveryRecord) PagedAbortReleased() bool {
	if !r.Paged || r.Role != distributedtxn.ReplicatedRoleTarget || r.State != uint8(distributedtxn.TargetReleased) ||
		r.CancellationWitness || r.TargetOrdinal != 0 || r.PayloadKind != distributedtxn.ReplicatedPayloadTargetStage ||
		r.AffectedRowsValid || r.AffectedRows != 0 || !r.CommitTimestamp.IsEmpty() || r.PagesStaged != r.PagesReleased {
		return false
	}
	n := r.PagesStaged
	if n == 0 {
		// A refusal on page zero persists only the vote witness.
		return r.Revision == 3 && r.PrepareTimestamp.IsEmpty()
	}
	// Each staged and released page costs a revision. The final abort
	// adds one and a completed vote (yes or no) adds one more. Subtract
	// instead of doubling a page count supplied by a remote peer.
	if r.Revision <= n || r.Revision-n <= n {
		return false
	}
	extra := r.Revision - n - n
	if !r.PrepareTimestamp.IsEmpty() {
		return n >= 2 && extra == 2
	}
	return extra == 1 || extra == 2
}

func (s *SplitReceiptCut) abortReceipt(snap *durable.Snapshot, c TransactionControlView) (SplitReceiptChallenge, uint64, error) {
	var none SplitReceiptChallenge
	if c.State != uint8(distributedtxn.TargetReleased) || c.AffectedRowsValid || c.AffectedRows != 0 || !c.CommitTimestamp.IsEmpty() ||
		c.LastOperation == distributedtxn.ReplicatedApplySingleTarget || c.LastAppliedIndex == 0 || c.LastAppliedIndex > s.state.Applied ||
		c.ExecutionPinDigest == (distributedtxn.Digest{}) || c.MutationDigest == (distributedtxn.Digest{}) {
		return none, 0, nil
	}
	var scalar uint64
	if c.Paged {
		summary := transactionRecoveryRecord(c.TransactionControl)
		if !summary.PagedAbortReleased() || c.ResidentMutationBytes != 0 || c.ResidentIntentBytes != 0 {
			return none, 0, nil
		}
		if c.PagesStaged == 0 {
			if c.LastOperation != distributedtxn.ReplicatedStagePrepareTargetPage || c.PrepareResultCode == 0 || c.PrepareResultCode == ResultApplied {
				return none, 0, nil
			}
		} else if c.LastOperation != distributedtxn.ReplicatedAbortReleaseTarget || c.LastResultCode != ResultApplied ||
			c.LastExpectedRevision != c.Revision-2 || (c.Revision-c.PagesStaged-c.PagesStaged == 2) != (c.PrepareResultCode != 0) {
			return none, 0, nil
		}
	} else if c.CancellationWitness {
		if c.Revision != 1 {
			return none, 0, nil
		}
		scalar = uint64(c.TargetOrdinal) + 1
	} else if c.Revision != 3 && c.Revision != 4 {
		return none, 0, nil
	}
	b := s.state.Binding
	e := SplitAbortEvidence{Pin: c.ExecutionPinDigest, Mutation: c.MutationDigest, Coordinator: c.CoordinatorGroup, Incarnation: c.CoordinatorShardIncarnation, Allocation: c.CoordinatorAllocation}
	if c.CoordinatorGroup == b.GroupID {
		if c.CoordinatorShardIncarnation != b.ShardIncarnation || c.CoordinatorAllocation != b.AllocationGeneration {
			return none, 0, nil
		}
		var buf [MaxTransactionControlRecordBytes]byte
		var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
		r, found, err := transactionRecoveryControlAt(snap, distributedtxn.ReplicatedRoleCoordinator, c.ID, buf[:], scopes[:])
		if err != nil || !found {
			return none, 0, err
		}
		if r.State != uint8(distributedtxn.CoordinatorRetired) || r.CoordinatorDecision != distributedtxn.CoordinatorAborted ||
			r.PayloadCount == 0 || r.ExecutionPinDigest != c.ExecutionPinDigest || r.AffectedRowsValid || r.AffectedRows != 0 || !r.CommitTimestamp.IsEmpty() ||
			r.LastAppliedIndex == 0 || r.LastAppliedIndex > s.state.Applied {
			return none, 0, nil
		}
		e = SplitAbortEvidence{Pin: r.ExecutionPinDigest, Mutation: c.MutationDigest, TargetCount: r.PayloadCount}
	}
	return e.Challenge(b, s.manifestDigest, c.ID), scalar, nil
}

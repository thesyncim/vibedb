package replicatedstate

import (
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// DirectCommitReceipt proves one positive result from an already applied
// command. It never interprets absence, an overwritten lane, or a stale cut
// as evidence of non-admission. It is not a general follower read.
func (m *Machine) DirectCommitReceipt(command replication.CommandView, manifest [32]byte) (rows int64, ok bool) {
	if m == nil || command.Kind() != replication.CommandTransaction {
		return 0, false
	}
	digest := LogicalCommandDigest(command)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.checkUsable() != nil || !m.initialized || m.manifestDigest != manifest || manifest == ([32]byte{}) || !m.immutableBindingMatches(command) || !m.mutableBindingMatchesState(command, m.state) {
		return 0, false
	}
	scopes := m.commandPlanScratch.ensureTransactionCommandScopes()
	nested, e := command.OpenTransactionInto(scopes[:])
	if e != nil {
		return 0, false
	}
	c := nested.Command()
	if c.Operation != distributedtxn.ReplicatedApplySingleTarget || c.Role != distributedtxn.ReplicatedRoleTarget || c.ExpectedRevision == 0 ||
		replication.ID128(c.Target.CoordinatorGroup) != command.GroupID || replication.ID128(c.Target.CoordinatorShardIncarnation) != command.ShardIncarnation || c.Target.CoordinatorAllocation != command.AllocationGeneration {
		return 0, false
	}
	tables := [1]durable.NamedTable{{Name: systemTableName, Table: m.system.Table}}
	if err := durable.SnapshotTablesInto(&m.applyCut, tables[:]); err != nil {
		return 0, false
	}
	snap, ok := m.applyCut.TableHandle(m.system.Table)
	if !ok || snap == nil {
		_ = m.applyCut.Close()
		return 0, false
	}
	var raw [MaxTransactionControlRecordBytes]byte
	proof, found, err := transactionRecoveryControlAt(snap, c.Role, c.ID, raw[:], scopes[:])
	if closeErr := m.applyCut.Close(); err != nil || closeErr != nil || !found {
		return 0, false
	}
	if proof.State != uint8(distributedtxn.TargetReleased) || proof.LastOperation != c.Operation ||
		proof.LastAppliedIndex == 0 || proof.LastAppliedIndex > m.publication.Applied ||
		proof.Revision != c.ExpectedRevision || proof.LastExpectedRevision != c.ExpectedRevision ||
		proof.ControllerEpoch != c.ControllerEpoch || proof.ExecutionPinDigest != c.ExecutionPinDigest ||
		proof.LastCommandDigest != digest || proof.LastResultCode != ResultApplied || !proof.AffectedRowsValid || proof.AffectedRows < 0 {
		return 0, false
	}
	return proof.AffectedRows, true
}

package clusterdriver

import (
	"errors"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// PrepareReplicatedSnapshotTarget reserves the complete allocator-issued apply
// identity in an empty bound SQL root. It creates neither a state machine nor a
// Raft checkpoint. Exact retries are safe; an activated or populated root is
// never repurposed as a cold target. The caller retains the original bootstrap
// separately; certified snapshot activation authenticates its exact digest.
func (d *Database) PrepareReplicatedSnapshotTarget(
	expected ReplicatedShardStoreIdentity, reserved ReplicatedApplyIdentity,
) error {
	return d.reserveReplicatedChildApply(expected, reserved, true)
}

// OpenReplicatedSnapshotTarget opens only the non-serving snapshot installation
// boundary. Both full identities are checked before namespace recovery. A
// reserved target must still be empty; a staged image remains non-serving
// until its artifact is authenticated. An existing checkpoint must be a seeded
// snapshot transition, whose exact artifact/cursor is checked by the stage.
// Ordinary initialized Raft stores cannot enter this recovery path.
func OpenReplicatedSnapshotTarget(
	path string, expected ReplicatedShardStoreIdentity, expectedApply ReplicatedApplyIdentity,
	openingOptions ...ReplicatedOpenOptions,
) (*Database, error) {
	options, err := replicatedOpeningOptions(openingOptions)
	if err != nil {
		return nil, err
	}
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, err
	}
	if err := validateReplicatedApplyIdentity(expectedApply, expected); err != nil {
		return nil, err
	}
	core, err := sqldriver.OpenWithPolicySpec(path, nil, sqldriver.OpenPolicy{
		Mode:                    sqldriver.ShardStoreOpenReplicatedSnapshotTarget,
		ExpectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		ExpectedReplicatedApply: expectedApply,
		OpenOptions:             options,
	})
	if err != nil {
		return nil, err
	}
	d := wrapOpenedDatabase(core)
	valid := true
	if core.Catalog().HasReplicatedChildApply() {
		valid = core.CheckpointGroup() == nil && !core.Catalog().HasReplicatedApply()
		for ordinal := 0; valid && ordinal < int(expected.RelationCount); ordinal++ {
			th, ok := core.LookupTableHost(expected.Relations[ordinal].Table)
			valid = ok && th != nil && th.Durable() != nil && th.Durable().Len() == 0
		}
	} else if core.CheckpointGroup() != nil {
		_, valid = core.CheckpointGroup().SeedAppliedIndex()
	}
	if !valid {
		return nil, errors.Join(ErrReplicatedSnapshotStageProof, d.Close())
	}
	// A missing group may have caused normal table recovery to clear its
	// pending flag. Snapshot-only opens never authorize ordinary SQL/apply.
	core.SetReplicatedSeedPending(true)
	return d, nil
}

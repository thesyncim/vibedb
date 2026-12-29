package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// ErrSchemaSourceNotCommitted identifies an authenticated prepared source cut,
// not a corrupt, mismatched, or outcome-unknown recovery attempt.
var ErrSchemaSourceNotCommitted = schemacat.ErrSchemaSourceNotCommitted

// OpenReplicatedShardStoreWithSchemaSourceTransition opens the original source
// membership without selecting or publishing its prepared replacement.
func OpenReplicatedShardStoreWithSchemaSourceTransition(
	path string,
	expected ReplicatedShardStoreIdentity,
	expectedApply ReplicatedApplyIdentity,
	command []byte,
	opening ...ReplicatedOpenOptions,
) (*Database, error) {
	absolute, openOptions, err := validateReplicatedOpenRequest(path, expected, expectedApply, opening)
	if err != nil {
		return nil, err
	}
	proof, err := schemacat.PrepareSourceRecoveryProof(
		absolute,
		command,
		openOptions.SchemaCommittedTransition,
		func(raw []byte) error { return verifyReplicatedSchemaCatalogIdentity(raw, expected, expectedApply) },
		schemaCatActivationDeps(),
	)
	if err != nil {
		return nil, err
	}
	// TODO(seam): export shardStoreOpenReplicatedApplyExisting mode constant and ShardStoreOpenPolicy constructor/fields in sql/driver/cluster_seam_store.go
	core, err := driver.OpenWithPolicy(path, nil, driver.ShardStoreOpenPolicy{
		mode:                    shardStoreOpenReplicatedApplyExisting,
		openOptions:             openOptions,
		expectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedApply: expectedApply,
		schemaSourceRecovery:    proof,
	})
	if err != nil {
		return nil, err
	}
	// TODO(seam): wrap driver.DriverStoreOps in Database via exported connector constructor
	return &Database{connector: &dbConnector{db: core}}, nil
}

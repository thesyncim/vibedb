//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// ErrSchemaSourceNotCommitted identifies an authenticated prepared source cut,
// not a corrupt, mismatched, or outcome-unknown recovery attempt.
var ErrSchemaSourceNotCommitted = replicatedstate.ErrSchemaSourceNotCommitted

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
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:                    shardStoreOpenReplicatedApplyExisting,
		openOptions:             openOptions,
		expectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedApply: expectedApply,
		schemaSourceRecovery:    proof,
	})
	if err != nil {
		return nil, err
	}
	return &Database{connector: &dbConnector{db: core}}, nil
}

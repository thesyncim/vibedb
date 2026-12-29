//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
)

// ReplicatedChildSchemaMaxBytes bounds the complete cold provisioning schema,
// before parsing or allocating statement metadata.
const ReplicatedChildSchemaMaxBytes = replstore.ChildSchemaMaxBytes

// ValidateReplicatedChildSchema authenticates explicit provisioning DDL against
// the retained relation manifest.
func ValidateReplicatedChildSchema(expected ReplicatedShardStoreIdentity, createTable string,
	statements []string, globals []ReplicatedGlobalIndexRelation,
) error {
	return replstore.ValidateChildSchema(
		replstoreChildSchemaHost(),
		toRSIdentity(expected),
		createTable, statements, toRSGlobals(globals),
	)
}

// ValidateReplicatedChildSchemaDefinition checks an initial schema before any
// filesystem effects.
func ValidateReplicatedChildSchemaDefinition(table string, primaryKeys []string, createTable string,
	statements []string, globals []ReplicatedGlobalIndexRelation,
) error {
	return validateReplicatedChildSchemaDefinition(table, primaryKeys, createTable, statements, globals, nil)
}

func validateReplicatedChildSchemaDefinition(table string, primaryKeys []string, createTable string,
	statements []string, globals []ReplicatedGlobalIndexRelation, expected *ReplicatedShardRelationIdentity,
) error {
	var exp *replstore.RelationIdentity
	if expected != nil {
		v := toRSRelation(*expected)
		exp = &v
	}
	return replstore.ValidateChildSchemaDefinition(
		replstoreChildSchemaHost(),
		table, primaryKeys, createTable, statements, toRSGlobals(globals), exp,
	)
}

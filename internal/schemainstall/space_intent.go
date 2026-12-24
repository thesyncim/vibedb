//go:build !norepl

package schemainstall

import (
	"github.com/thesyncim/vibedb/internal/resourceguard"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// SchemaDDLSpaceIntent classifies the statement a build request carries by
// what it does to disk usage once it settles. The shard derives the intent
// from the exact SQL it is asked to build, so a gateway cannot mislabel it and
// the request codec, digest and journal are unchanged.
//
// Only a statement that frees space is exempt from the hard reserve. A
// metadata-only ALTER (RENAME, SET/DROP DEFAULT, SET/DROP NOT NULL, OWNER TO)
// frees nothing and, like every schema rollout here, still materializes a
// successor generation on each replica, so it is classified as consuming and
// refused at the hard reserve. CockroachDB takes the same line: at a full
// store, only dropping or truncating data is the way out. Statements that do
// not parse are consuming: refusing an unknown change is safe, admitting one
// is not.
func SchemaDDLSpaceIntent(sql string) resourceguard.SpaceIntent {
	tree, err := sqlast.ParseStatement(sql)
	if err != nil || tree == nil {
		return resourceguard.SpaceConsuming
	}
	switch {
	case tree.DropTable != nil, tree.DropIndex != nil, tree.Truncate != nil:
		return resourceguard.SpaceFreeing
	case tree.AlterTable != nil:
		actions := tree.AlterTable.Actions
		if len(actions) == 0 {
			return resourceguard.SpaceConsuming
		}
		for _, action := range actions {
			if action.Action != sqlast.AlterDropColumn && action.Action != sqlast.AlterDropConstraint {
				return resourceguard.SpaceConsuming
			}
		}
		return resourceguard.SpaceFreeing
	default:
		return resourceguard.SpaceConsuming
	}
}

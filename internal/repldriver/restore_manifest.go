package repldriver

import (
	"io"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// RehashRestoreImage authenticates source snapshot bytes and computes the
// unchanged relation image under the caller-supplied validation profiles.
func RehashRestoreImage(
	reader io.Reader,
	profiles []replicatedstate.RestoreImageProfile,
) (replicatedstate.SnapshotArtifactManifest, [32]byte, error) {
	return replicatedstate.RehashSnapshotArtifact(reader, profiles)
}

// RestoreRelationManifest computes the relation table manifest digest from
// opened SQL/index relations under the supplied binding.
func RestoreRelationManifest(
	binding replicatedstate.Binding,
	relations []replicatedstate.RelationTable,
) ([32]byte, error) {
	return replicatedstate.RelationTableManifestDigest(binding, relations)
}

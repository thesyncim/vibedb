//go:build !norepl

package driver

import "testing"

func BenchmarkReplicatedRelationDigests(b *testing.B) {
	id := ReplicatedShardStoreIdentity{RelationCount: 1, RelationSchemaGeneration: 1, Relations: []ReplicatedShardRelationIdentity{{
		Relation: 1, Kind: ReplicatedShardRelationJSON, Table: "events", Storage: "cf91521cf6a0400da10e6d476b7a748b", SchemaDigest: [32]byte{1},
	}}}
	b.ReportAllocs()
	for b.Loop() {
		_ = replicatedRelationManifestDigest(id)
		_ = replicatedRelationApplyManifestDigest(id)
	}
}

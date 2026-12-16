package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestInitialRelationManifestDoesNotBypassLiveTableValidation(t *testing.T) {
	limits := TableLimits{MaxKeyBytes: 256, MaxDocumentBytes: 1024, MaxDistinctMutations: 8, MaxBatchBytes: 16384}
	spec := RelationTable{Relation: 1, Kind: RelationJSON, Name: "docs",
		Target:       TableTarget{Validation: ValidationDeterministicMutation, ValidationDigest: [32]byte{7}, Limits: limits},
		LocalIndexes: []store.IndexDefinition{{Name: "by_kind", Paths: []string{"/kind"}}}}
	got, err := InitialRelationManifest(11, []RelationTable{spec})
	if err != nil {
		t.Fatal(err)
	}
	want, err := InitialJSONRelationManifest(11, spec.Name, limits, spec.Target.ValidationDigest, spec.LocalIndexes)
	if err != nil || got != want {
		t.Fatalf("singleton grammar drift: %v", err)
	}
	if _, _, err := prepareRelationTables(Binding{SchemaGeneration: 11}, []RelationTable{spec}); err == nil {
		t.Fatal("cold schema inputs were accepted as live durable handles")
	}
	for _, mutate := range []func(*RelationTable){
		func(s *RelationTable) { s.Relation++ }, func(s *RelationTable) { s.Target.ValidationDigest = [32]byte{} },
		func(s *RelationTable) { s.Target.Limits.MaxBatchBytes = 0 }, func(s *RelationTable) { s.Kind = RelationGlobalIndex },
	} {
		bad := spec
		mutate(&bad)
		if _, err := InitialRelationManifest(11, []RelationTable{bad}); err == nil {
			t.Fatal("invalid cold schema accepted")
		}
	}
}

package clusterdriver

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

// TestReplicatedSchemaDDLShadowBuildsTinIndex pins that an online shadow
// build of CREATE INDEX ... USING tin keeps the full-text method in the
// shadow's catalog image, so the image validates against its own relation
// manifest.
func TestReplicatedSchemaDDLShadowBuildsTinIndex(t *testing.T) {
	_, _, _, _, claim := schemaDDLJournalFixture(t)
	op := [32]byte{131}
	shadow, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op,
		"CREATE INDEX by_city_text ON docs (city) USING tin", 100, 1<<20)
	if err != nil {
		t.Fatalf("tin shadow: %v", err)
	}
	catalog, _, err := openReplicatedSchemaCatalogImage(shadow.Catalog)
	if err != nil {
		t.Fatalf("open shadow catalog image: %v", err)
	}
	meta := catalog.Tables.Get(catalogGetReplicatedShardStore(catalog.CatalogHost()).UserTable)
	found := false
	for _, index := range meta.Indexes {
		found = found || index.Name == "by_city_text" && index.Method == t3bIndexMethodTin
	}
	if !found {
		t.Fatalf("shadow catalog indexes = %+v, want by_city_text USING tin", meta.Indexes)
	}
}

// TestReplicatedSchemaDDLShadowTinIndexActivatesAndReopens pins the whole
// online USING tin path on one replica: shadow build, a write captured during
// the build, finalize, the schema transition, catalog publication and the
// reopen of the activated target, which must bind the tin index as tin.
func TestReplicatedSchemaDDLShadowTinIndexActivatesAndReopens(t *testing.T) {
	path, db, base, claim, epoch := openSeededReplicatedShardForDDL(t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, guide TEXT)`,
		[]string{`{"id":"r1","guide":"quiet harbor"}`, `{"id":"r2","guide":"mountain pass"}`},
	)
	op := [32]byte{0x78}
	if _, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op,
		`CREATE INDEX docs_guide ON docs (guide) USING tin`, 128, 1<<20); err != nil {
		t.Fatalf("build tin shadow: %v", err)
	}
	during := []replication.Mutation{{
		Kind: replication.MutationPut, Key: testReplicatedApplyKey(t, db, []byte(`{"id":"r3"}`)),
		Value: []byte(`{"id":"r3","guide":"harbor ferry"}`),
	}}
	cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3, during))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ReplayReplicatedSchemaDDLShadow(t.Context(), op, 64); err != nil {
		t.Fatalf("replay tin shadow: %v", err)
	}
	target, err := claim.FinalizeReplicatedSchemaDDLShadow(t.Context(), op, claim.Applied())
	if err != nil {
		t.Fatalf("finalize tin shadow: %v", err)
	}
	db, identity, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x78)
	defer func() { _ = errors.Join(claim.Close(), db.Close()) }()
	if len(identity.Relations) == 0 || identity.Relations[0].LocalIndexDigest == ([32]byte{}) {
		t.Fatalf("activated identity lost the tin index: %+v", identity.Relations)
	}
}

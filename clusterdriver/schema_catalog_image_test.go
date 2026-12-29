package clusterdriver

import (
	"bytes"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"os"
	"testing"
)

func TestReplicatedSchemaCatalogImageCanonicalWitness(t *testing.T) {
	path, database, identity := bindReplicatedApplyTestRoot(t, "schema-catalog-image")
	claim, _, err := database.OpenReplicatedApply(
		identity, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	raw, exists, err := readCatalogFile(path)
	if err != nil || !exists {
		t.Fatalf("read catalog: exists=%t err=%v", exists, err)
	}
	witness, err := ValidateReplicatedSchemaCatalogImage(raw)
	if err != nil {
		t.Fatal(err)
	}
	machineManifest, err := claim.RangeSplitRelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	if witness.Bytes != uint64(len(raw)) || witness.Digest == ([32]byte{}) ||
		witness.SchemaGeneration != identity.RelationSchemaGeneration ||
		witness.RelationManifestDigest != machineManifest ||
		witness.LocalRelationManifestDigest != identity.RelationManifestDigest ||
		witness.ApplyProfileDigest == ([32]byte{}) {
		t.Fatalf("catalog image witness = %+v", witness)
	}
	if !witness.MatchesRolloutTarget(
		uint64(len(raw)), witness.Digest, identity.RelationSchemaGeneration,
		machineManifest,
	) {
		t.Fatal("exact rollout target did not match")
	}
	wrong := witness.RelationManifestDigest
	wrong[0] ^= 1
	if witness.MatchesRolloutTarget(
		uint64(len(raw)), witness.Digest, identity.RelationSchemaGeneration, wrong,
	) {
		t.Fatal("substituted rollout target matched")
	}

	// The decoder accepts insignificant whitespace, but a rollout bundle must
	// have exactly one authenticated representation.
	noncanonical := append([]byte{' ', '\n'}, raw...)
	if _, err = ValidateReplicatedSchemaCatalogImage(noncanonical); !errors.Is(err, ErrReplicatedSchemaCatalogImage) {
		t.Fatalf("noncanonical image error = %v", err)
	}
	changed := bytes.Clone(raw)
	changed[len(changed)-1] = ' '
	if _, err = ValidateReplicatedSchemaCatalogImage(changed); !errors.Is(err, ErrReplicatedSchemaCatalogImage) {
		t.Fatalf("truncated image error = %v", err)
	}

	// On-disk enveloped catalogs must unwrap to the exact same canonical witness
	// and fail closed on any single-bit corruption or non-canonical payload.
	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	envelopedWitness, err := ValidateReplicatedSchemaCatalogImage(onDisk)
	if err != nil {
		t.Fatalf("ValidateReplicatedSchemaCatalogImage(on-disk envelope): %v", err)
	}
	if envelopedWitness != witness {
		t.Fatalf("enveloped witness = %+v, want %+v", envelopedWitness, witness)
	}
	corruptEnvelope := bytes.Clone(onDisk)
	corruptEnvelope[len(corruptEnvelope)-1] ^= 0x01
	if _, err = ValidateReplicatedSchemaCatalogImage(corruptEnvelope); !errors.Is(err, ErrReplicatedSchemaCatalogImage) || !errors.Is(err, sqldriver.ErrCatalogCorrupt) {
		t.Fatalf("corrupted enveloped image error = %v, want ErrReplicatedSchemaCatalogImage + ErrCatalogCorrupt", err)
	}
	if _, err = ValidateReplicatedSchemaCatalogImage(wrapCatalogEnvelope(noncanonical)); !errors.Is(err, ErrReplicatedSchemaCatalogImage) {
		t.Fatalf("noncanonical enveloped image error = %v, want ErrReplicatedSchemaCatalogImage", err)
	}
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedSchemaCatalogImageRejectsLocalCatalog(t *testing.T) {
	raw := testCanonicalCatalogImage(t)
	if _, err := ValidateReplicatedSchemaCatalogImage(raw); !errors.Is(err, ErrReplicatedSchemaCatalogImage) {
		t.Fatalf("local catalog error = %v", err)
	}
}

func TestReplicatedSchemaCatalogTargetFencesNonSchemaLineageChanges(t *testing.T) {
	_, database, identity := bindReplicatedApplyTestRoot(t, "schema-catalog-target")
	claim, _, err := database.OpenReplicatedApply(
		identity, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	core := database.ConnectorHost().Driver()
	core.RLock()
	raw, err := sqldriver.AppendCatalogHostJSON(nil, core.Catalog())
	core.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	var decoded catalogFileVibe
	if err = decodeCatalogJSON(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	target := catalogFile(decoded)
	rs := catalogGetReplicatedShardStore(target.CatalogHost())
	apply := catalogGetReplicatedApply(target.CatalogHost())
	rs.Binding.Authority.SchemaGeneration++
	rs.RelationSchemaGeneration++
	rs.RelationManifestDigest =
		replicatedRelationManifestDigest(*rs)
	apply.ValidationDigest = replicatedApplyProfileDigest(
		*rs, apply.Placement,
	)
	catalogSetReplicatedShardStore(target.CatalogHost(), rs)
	catalogSetReplicatedApply(target.CatalogHost(), apply)
	targetRaw, err := appendCatalogJSON(nil, target)
	if err != nil {
		t.Fatal(err)
	}
	witness, err := database.ValidateReplicatedSchemaCatalogTarget(targetRaw)
	if err != nil || witness.SchemaGeneration != identity.RelationSchemaGeneration+1 ||
		witness.RelationManifestDigest == ([32]byte{}) {
		t.Fatalf("target witness = %+v, %v", witness, err)
	}

	rs = catalogGetReplicatedShardStore(target.CatalogHost())
	apply = catalogGetReplicatedApply(target.CatalogHost())
	rs.Binding.Authority.RoutingVersion++
	rs.RelationManifestDigest =
		replicatedRelationManifestDigest(*rs)
	apply.ValidationDigest = replicatedApplyProfileDigest(
		*rs, apply.Placement,
	)
	catalogSetReplicatedShardStore(target.CatalogHost(), rs)
	catalogSetReplicatedApply(target.CatalogHost(), apply)
	targetRaw, err = appendCatalogJSON(nil, target)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = database.ValidateReplicatedSchemaCatalogTarget(targetRaw); !errors.Is(err, ErrReplicatedSchemaCatalogImage) {
		t.Fatalf("topology substitution error = %v", err)
	}
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
}

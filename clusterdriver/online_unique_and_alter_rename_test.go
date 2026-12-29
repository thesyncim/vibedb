package clusterdriver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func openSeededReplicatedShardForDDL(
	t *testing.T,
	createDDL string,
	docs []string,
) (string, *Database, ReplicatedShardStoreIdentity, *ReplicatedApply, uint64) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "catalog.vdb")
	binding := testReplicatedBinding(51)
	db, err := InitializeShardStore(path, ShardStoreBinding{
		Distribution:         distribution.DistributionName(binding.Distribution),
		Shard:                distribution.ShardID(binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(binding.AllocationGeneration),
	})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(sess, createDDL, nil); err != nil {
		t.Fatal(err)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
	base := requireReplicatedShardStoreBind(t, db, binding, "docs")
	claim, _, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	if len(docs) > 0 {
		mutations := make([]replication.Mutation, 0, len(docs))
		for _, doc := range docs {
			raw := []byte(doc)
			mutations = append(mutations, replication.Mutation{
				Kind:  replication.MutationPut,
				Key:   testReplicatedApplyKey(t, db, raw),
				Value: raw,
			})
		}
		cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 2, mutations))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), cmd); err != nil {
			t.Fatal(err)
		}
		if code := completionResultCode(t, claim, cmd); code != replicatedstate.ResultApplied {
			t.Fatalf("seed result=%d, want applied", code)
		}
	}
	return path, db, base, claim, epoch
}

func activateAndReopenReplicatedSchemaTarget(
	t *testing.T,
	path string,
	db *Database,
	base ReplicatedShardStoreIdentity,
	claim *ReplicatedApply,
	target ReplicatedSchemaDDLTarget,
	reqSeed byte,
) (*Database, ReplicatedShardStoreIdentity, *ReplicatedApply) {
	t.Helper()
	before := claim.Applied()
	var proof ReplicatedSchemaTargetProof
	var err error
	if verified, preErr := claim.PreflightReplicatedSchemaTarget(t.Context(), target.Catalog, before); preErr == nil {
		proof, err = verified.Prepare(t.Context(), [32]byte{reqSeed})
		err = errors.Join(err, verified.Close())
	} else {
		proof, err = claim.PrepareReplicatedSchemaTarget(target.Catalog, before, [32]byte{reqSeed})
	}
	if err != nil || proof.Membership.Sequence == 0 {
		t.Fatalf("PrepareReplicatedSchemaTarget: proof=%+v err=%v", proof, err)
	}
	cas, err := claim.ReplicatedSchemaCatalogCASDigest(proof, [32]byte{reqSeed}, [32]byte{reqSeed + 1})
	if err != nil {
		t.Fatal(err)
	}
	command, err := claim.AppendReplicatedSchemaTransition(nil, proof, ReplicatedSchemaTransitionAuthority{
		RequestDigest: [32]byte{reqSeed}, AuthorizationDigest: [32]byte{reqSeed + 1}, CatalogCASDigest: cas,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = claim.PersistReplicatedSchemaTransition(command); err != nil {
		t.Fatal(err)
	}
	if _, err = claim.ApplyNormal(testReplicatedApplyMeta(before+1), command); err != nil {
		t.Fatal(err)
	}
	core, ok := db.StoreOps()
	if !ok {
		t.Fatal("missing store ops")
	}
	// TODO(test-seam): testPublishSchemaCatalogFence in schema_catalog_fence_test.go takes *database instead of sqldriver.DriverStoreOps.
	testPublishSchemaCatalogFence(t, claim, core)
	if published, err := claim.PublishReplicatedSchemaCatalog(); err != nil || !published {
		t.Fatalf("PublishReplicatedSchemaCatalog: published=%t err=%v", published, err)
	}
	catalog, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	nextIdentity := getReplicatedShardStore(&catalog).Clone()
	applyID := getReplicatedApply(&catalog).identity()
	if err = errors.Join(claim.Close(), db.Close()); err != nil {
		t.Fatal(err)
	}
	activated, err := OpenReplicatedShardStoreWithApply(path, nextIdentity, applyID)
	if err != nil {
		t.Fatalf("OpenReplicatedShardStoreWithApply: %v", err)
	}
	active, _, err := activated.OpenReplicatedApply(nextIdentity, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
	if err != nil {
		_ = activated.Close()
		t.Fatalf("OpenReplicatedApply after reopen: %v", err)
	}
	if drained, err := DrainPublishedReplicatedSchemaSource(path, command); err != nil || !drained {
		_ = errors.Join(active.Close(), activated.Close())
		t.Fatalf("DrainPublishedReplicatedSchemaSource: drained=%t err=%v", drained, err)
	}
	for {
		done, err := active.ReclaimReplicatedSchemaCapture(t.Context(), command, 1024)
		if err != nil {
			_ = errors.Join(active.Close(), activated.Close())
			t.Fatalf("ReclaimReplicatedSchemaCapture: %v", err)
		}
		if done {
			break
		}
	}
	return activated, nextIdentity, active
}

func TestSingleNodeAlterTableRenameConstraint(t *testing.T) {
	ctx := context.Background()
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "rename_constraint.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	for _, ddl := range []string{
		`CREATE TABLE parents (id TEXT PRIMARY KEY)`,
		`CREATE TABLE items (id TEXT PRIMARY KEY, qty INTEGER CONSTRAINT chk_qty CHECK (qty > 0), parent_id TEXT REFERENCES parents (id))`,
	} {
		if err := testRuntimeExec(sess, ddl, nil); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	// Rename CHECK constraint and verify duplicate/missing errors.
	if err := testRuntimeExec(sess, `ALTER TABLE items RENAME CONSTRAINT chk_qty TO chk_quantity`, nil); err != nil {
		t.Fatalf("rename CHECK: %v", err)
	}
	if err := testRuntimeExec(sess, `ALTER TABLE items RENAME CONSTRAINT chk_qty TO chk_other`, nil); !errors.Is(err, sqldriver.ErrConstraintNotFound) {
		t.Fatalf("rename missing CHECK err = %v, want ErrConstraintNotFound", err)
	}
	if err := testRuntimeExec(sess, `ALTER TABLE items RENAME CONSTRAINT chk_quantity TO items_parent_id_fkey`, nil); !errors.Is(err, sqldriver.ErrConstraintExists) {
		t.Fatalf("rename to duplicate constraint err = %v, want ErrConstraintExists", err)
	}

	// Rename FK constraint and verify subsequent DROP CONSTRAINT uses the new names.
	if err := testRuntimeExec(sess, `ALTER TABLE items RENAME CONSTRAINT items_parent_id_fkey TO fk_parent`, nil); err != nil {
		t.Fatalf("rename FK: %v", err)
	}
	if err := testRuntimeExec(sess, `ALTER TABLE items DROP CONSTRAINT chk_quantity`, nil); err != nil {
		t.Fatalf("drop renamed CHECK: %v", err)
	}
	if err := testRuntimeExec(sess, `ALTER TABLE items DROP CONSTRAINT fk_parent`, nil); err != nil {
		t.Fatalf("drop renamed FK: %v", err)
	}
}

func TestReplicatedSchemaDDLTargetOnlineUniqueIndexAddAndDrop(t *testing.T) {
	path, db, base, claim, _ := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, email TEXT, tag TEXT)`,
		[]string{
			`{"id":"u1","email":"a@example.com","tag":"x"}`,
			`{"id":"u2","email":"b@example.com","tag":"y"}`,
		},
	)

	// Stage 1: CREATE UNIQUE INDEX on a populated shard provisions an empty
	// colocated global-index relation (Relation 2) with the stamped IndexID.
	createSQL := FormatReplicatedGlobalIndexDDLSQL(
		`CREATE UNIQUE INDEX uq_email ON docs (email)`,
		ReplicatedGlobalIndexDDLDirective{
			IndexID:    42,
			Relation:   "docs__uq_email",
			BucketBits: distribution.DefaultVirtualBucketBits,
		},
	)
	target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), createSQL)
	if err != nil {
		t.Fatalf("BuildReplicatedSchemaDDLTarget(CREATE UNIQUE INDEX): %v", err)
	}
	desc, err := DescribeReplicatedSchemaCatalogImage(target.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	if desc.Store.RelationCount != 2 || len(desc.Store.Relations) != 2 {
		t.Fatalf("RelationCount=%d len=%d, want 2", desc.Store.RelationCount, len(desc.Store.Relations))
	}
	rel2 := desc.Store.Relations[1]
	if rel2.Kind != ReplicatedShardRelationGlobalIndex || rel2.Table != "docs__uq_email" ||
		rel2.IndexID != 42 || !rel2.Unique || rel2.Relation != 2 {
		t.Fatalf("global index relation = %+v", rel2)
	}
	// Verify empty global-index relation passed certification (NonEmptyRelations bit 1 == 0).
	if target.Proof.Relations.NonEmptyRelations&(1<<1) != 0 {
		t.Fatalf("new Stage-1 global index relation unexpectedly non-empty: mask=%b", target.Proof.Relations.NonEmptyRelations)
	}

	// Activate and reopen with Relation 2 present.
	db, identity, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x41)

	// IF NOT EXISTS on existing unique global index is a clean no-op.
	ifNotExistsSQL := FormatReplicatedGlobalIndexDDLSQL(
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_email ON docs (email)`,
		ReplicatedGlobalIndexDDLDirective{
			IndexID:    42,
			Relation:   "docs__uq_email",
			BucketBits: distribution.DefaultVirtualBucketBits,
		},
	)
	noOpTarget, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), ifNotExistsSQL)
	if err != nil || !noOpTarget.NoOp {
		t.Fatalf("IF NOT EXISTS unique index = %+v, %v; want NoOp", noOpTarget, err)
	}
	// Duplicate without IF NOT EXISTS fails with ErrIndexExists.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), createSQL); !errors.Is(err, sqldriver.ErrIndexExists) {
		t.Fatalf("duplicate unique index err = %v, want ErrIndexExists", err)
	}

	// Stage 3a / user DROP INDEX cleanly removes the global-index relation and
	// preserves all base table rows across activation and reopen.
	dropSQL := FormatReplicatedGlobalIndexDDLSQL(
		`DROP INDEX uq_email ON docs`,
		ReplicatedGlobalIndexDDLDirective{
			IndexID:    42,
			Relation:   "docs__uq_email",
			BucketBits: distribution.DefaultVirtualBucketBits,
		},
	)
	dropTarget, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), dropSQL)
	if err != nil {
		t.Fatalf("BuildReplicatedSchemaDDLTarget(DROP INDEX global): %v", err)
	}
	dropDesc, err := DescribeReplicatedSchemaCatalogImage(dropTarget.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	if dropDesc.Store.RelationCount != 1 || len(dropDesc.Store.Relations) != 1 {
		t.Fatalf("after DROP INDEX RelationCount=%d, want 1", dropDesc.Store.RelationCount)
	}
	db, _, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, identity, claim, dropTarget, 0x51)
	defer func() { _ = errors.Join(claim.Close(), db.Close()) }()

	var cut replicatedstate.DataReadCut
	if err := claim.DataReadCutInto(nil, claim.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	rel1, ok := cut.Relation(1)
	if !ok {
		t.Fatal("missing base relation 1 after drop")
	}
	rowCount := 0
	if err := rel1.RangeRaw(func(_, _ []byte) error { rowCount++; return nil }); err != nil {
		t.Fatal(err)
	}
	if rowCount != 2 {
		t.Fatalf("base rows after unique index add+drop = %d, want 2", rowCount)
	}
}

func TestReplicatedSchemaDDLShadowRenameColumnEndToEnd(t *testing.T) {
	path, db, base, claim, epoch := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER NOT NULL DEFAULT 10 CONSTRAINT chk_score CHECK (score > 0), note TEXT)`,
		[]string{
			`{"id":"r1","score":10,"note":"before-1"}`,
			`{"id":"r2","score":20,"note":"before-2"}`,
			`{"id":"r3","score":30}`,
		},
	)

	// Guard checks on invalid RENAME COLUMN targets before running valid rename.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME COLUMN id TO doc_id`); err == nil {
		t.Fatal("RENAME COLUMN on primary key succeeded")
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME COLUMN missing TO x`); !errors.Is(err, query.ErrUndefinedColumn) {
		t.Fatalf("RENAME COLUMN missing err = %v, want ErrUndefinedColumn", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME COLUMN score TO note`); !errors.Is(err, sqldriver.ErrColumnExists) {
		t.Fatalf("RENAME COLUMN duplicate err = %v, want ErrColumnExists", err)
	}

	// Start online shadow build for RENAME COLUMN score TO points.
	op := [32]byte{0x77}
	const renameSQL = `ALTER TABLE docs RENAME COLUMN score TO points`
	shadow, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op, renameSQL, 128, 1<<20)
	if err != nil {
		t.Fatalf("BuildReplicatedSchemaDDLShadow(RENAME COLUMN): %v", err)
	}
	if shadow.NoOp {
		t.Fatal("unexpected NoOp on RENAME COLUMN")
	}

	// Apply concurrent foreground writes DURING the online shadow build (using
	// the old column name "score"): INSERT r4, UPDATE r2, DELETE r3.
	k2 := testReplicatedApplyKey(t, db, []byte(`{"id":"r2"}`))
	k3 := testReplicatedApplyKey(t, db, []byte(`{"id":"r3"}`))
	k4 := testReplicatedApplyKey(t, db, []byte(`{"id":"r4"}`))
	concurrent := []replication.Mutation{
		{Kind: replication.MutationPut, Key: k2, Value: []byte(`{"id":"r2","score":25,"note":"updated-during"}`)},
		{Kind: replication.MutationDelete, Key: k3},
		{Kind: replication.MutationPut, Key: k4, Value: []byte(`{"id":"r4","score":40,"note":"inserted-during"}`)},
	}
	cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3, concurrent))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(4), cmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, cmd); code != replicatedstate.ResultApplied {
		t.Fatalf("concurrent write result=%d, want applied", code)
	}

	// Replay captured mutations onto the shadow and finalize.
	if _, err := claim.ReplayReplicatedSchemaDDLShadow(t.Context(), op, 64); err != nil {
		t.Fatalf("ReplayReplicatedSchemaDDLShadow: %v", err)
	}
	target, err := claim.FinalizeReplicatedSchemaDDLShadow(t.Context(), op, claim.Applied())
	if err != nil {
		t.Fatalf("FinalizeReplicatedSchemaDDLShadow: %v", err)
	}

	// Verify metadata in target catalog: points has NOT NULL, DEFAULT 10, CHECK (points > 0).
	targetCat, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	docsMeta := targetCat.Tables.Get("docs")
	foundPoints := false
	for _, f := range docsMeta.Schema.Fields {
		if f.Path == "/score" {
			t.Fatal("old column /score still present in schema after RENAME COLUMN")
		}
		if f.Path == "/points" {
			foundPoints = true
			if !f.Required || f.DefaultSQL != "10" {
				t.Fatalf("/points metadata = %+v, want Required=true DefaultSQL=10", f)
			}
		}
	}
	if !foundPoints {
		t.Fatal("renamed column /points absent from schema")
	}
	if !slices.Equal(docsMeta.Checks, []string{"points > 0"}) {
		t.Fatalf("rewritten Checks = %q, want [points > 0]", docsMeta.Checks)
	}

	// Activate, close, and reopen to verify persisted row rewrite & ongoing writes.
	db, identity, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x77)
	defer func() { _ = errors.Join(claim.Close(), db.Close()) }()

	wantDocs := map[string]int{
		"r1": 10,
		"r2": 25,
		"r4": 40,
	}
	var cut replicatedstate.DataReadCut
	if err := claim.DataReadCutInto(nil, claim.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	rel1, ok := cut.Relation(1)
	if !ok {
		t.Fatal("missing relation 1 after reopen")
	}
	seen := make(map[string]int)
	if err := rel1.RangeRaw(func(_, val []byte) error {
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			return err
		}
		if _, hasOld := obj["score"]; hasOld {
			t.Fatalf("row still contains old key 'score': %s", string(val))
		}
		id, _ := obj["id"].(string)
		pts, ok := obj["points"].(float64)
		if !ok {
			t.Fatalf("row missing renamed key 'points': %s", string(val))
		}
		seen[id] = int(pts)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(wantDocs) {
		t.Fatalf("rows after rename+replay+reopen = %v, want %v", seen, wantDocs)
	}
	for id, wantPts := range wantDocs {
		if seen[id] != wantPts {
			t.Fatalf("row %q points = %d, want %d", id, seen[id], wantPts)
		}
	}

	// Write a new row AFTER activation using "points" (reusing the surviving
	// session epoch at the next client sequence), and confirm rewritten CHECK
	// (points > 0) rejects points = -1 while accepting points = 50.
	k5 := testReplicatedApplyKey(t, db, []byte(`{"id":"r5"}`))
	goodCmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(identity, epoch, 4, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k5, Value: []byte(`{"id":"r5","points":50,"note":"after"}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), goodCmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, goodCmd); code != replicatedstate.ResultApplied {
		t.Fatalf("post-rename valid write code=%d, want applied", code)
	}
	row5, err := claim.PointReadInto(1, k5, claim.Applied(), identity.UserLimits.MaxDocumentBytes, nil)
	if err != nil || !row5.Found || !bytes.Contains(row5.Value, []byte(`"points":50`)) {
		t.Fatalf("post-rename read r5 = %+v, %v", row5, err)
	}

	k6 := testReplicatedApplyKey(t, db, []byte(`{"id":"r6"}`))
	badCmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(identity, epoch, 5, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k6, Value: []byte(`{"id":"r6","points":-1,"note":"bad"}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), badCmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, badCmd); code != replicatedstate.ResultTypeViolation {
		t.Fatalf("post-rename CHECK-violating write code=%d, want ResultTypeViolation", code)
	}
}

func TestReplicatedSchemaDDLTargetRenameConstraintAndDrop(t *testing.T) {
	path, db, base, claim, _ := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER CONSTRAINT chk_inline CHECK (score >= 0), parent_id TEXT REFERENCES parents (id) ON DELETE CASCADE, CONSTRAINT chk_max CHECK (score <= 100))`,
		[]string{`{"id":"1","score":5,"parent_id":"p1"}`},
	)

	// Missing constraint -> ErrConstraintNotFound; duplicate -> ErrConstraintExists.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME CONSTRAINT nope TO x`); !errors.Is(err, sqldriver.ErrConstraintNotFound) {
		t.Fatalf("rename missing err = %v, want ErrConstraintNotFound", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME CONSTRAINT chk_max TO chk_inline`); !errors.Is(err, sqldriver.ErrConstraintExists) {
		t.Fatalf("rename duplicate err = %v, want ErrConstraintExists", err)
	}

	// Rename table CHECK chk_max -> chk_upper, activate, reopen, then DROP chk_upper.
	t1, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME CONSTRAINT chk_max TO chk_upper`)
	if err != nil {
		t.Fatalf("rename CHECK: %v", err)
	}
	db, id1, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, t1, 0x71)

	// Rename inline FK docs_parent_id_fkey -> fk_parent, activate, reopen.
	t2, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME CONSTRAINT docs_parent_id_fkey TO fk_parent`)
	if err != nil {
		t.Fatalf("rename inline FK: %v", err)
	}
	db, id2, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, id1, claim, t2, 0x75)

	// DROP CONSTRAINT chk_upper succeeds.
	t3, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP CONSTRAINT chk_upper`)
	if err != nil {
		t.Fatalf("drop renamed CHECK chk_upper: %v", err)
	}
	db, id3, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, id2, claim, t3, 0x79)

	// DROP CONSTRAINT fk_parent succeeds.
	t4, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP CONSTRAINT fk_parent`)
	if err != nil {
		t.Fatalf("drop renamed FK fk_parent: %v", err)
	}
	cat4, _, err := openReplicatedSchemaCatalogImage(t4.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	if len(cat4.Tables.Get("docs").ForeignKeys) != 0 {
		t.Fatalf("ForeignKeys after DROP fk_parent = %+v, want empty", cat4.Tables.Get("docs").ForeignKeys)
	}
	if !slices.Equal(cat4.Tables.Get("docs").CheckNames, []string{"chk_inline"}) {
		t.Fatalf("CheckNames = %q, want [chk_inline]", cat4.Tables.Get("docs").CheckNames)
	}
	_ = id3
	_ = errors.Join(claim.Close(), db.Close())
}

var _ = durable.ErrBatchTooLarge

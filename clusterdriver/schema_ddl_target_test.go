package clusterdriver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func TestReplicatedSchemaDDLTargetBuildsIndexedAndTruncatedImages(t *testing.T) {
	for _, test := range []struct {
		name, statement string
		rows, indexes   int
		initialIndex    bool
	}{
		{"create-index", "CREATE INDEX by_city ON docs (city)", 1000, 1, false},
		{"compound-index", "CREATE INDEX by_city_score ON docs (city, score)", 1000, 1, false},
		{"truncate", "TRUNCATE TABLE docs", 0, 0, false},
		{"truncate-indexed", "TRUNCATE TABLE docs", 0, 1, true},
		{"drop-index", "DROP INDEX by_city", 1000, 0, true},
		{"alter-add-column", "ALTER TABLE docs ADD COLUMN department TEXT", 1000, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			path, db, binding, _ := prepareReplicatedTestRoot(t, test.name, false)
			defer db.Close()
			if test.initialIndex {
				session, err := db.NewSession(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				err = testRuntimeExec(session, "CREATE INDEX by_city ON docs (city)", nil)
				if err = errors.Join(err, session.Close()); err != nil {
					t.Fatal(err)
				}
			}
			base := requireReplicatedShardStoreBind(t, db, binding, "docs")
			claim, beforeApply, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer claim.Close()
			if _, err = claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
				t.Fatal(err)
			}
			epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
			for first, sequence := 0, uint64(2); first < 1000; first, sequence = first+64, sequence+1 {
				var mutations []replication.Mutation
				for i := first; i < min(first+64, 1000); i++ {
					document := []byte(fmt.Sprintf(`{"id":"employee-%04d","city":"Lisbon","score":%d}`, i, i))
					mutations = append(mutations, replication.Mutation{Kind: replication.MutationPut,
						Key: testReplicatedApplyKey(t, db, document), Value: document})
				}
				command, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, sequence, mutations))
				if err != nil {
					t.Fatal(err)
				}
				if _, err = claim.ApplyNormal(testReplicatedApplyMeta(sequence+1), command); err != nil {
					t.Fatal(err)
				}
				if result := completionResultCode(t, claim, command); result != replicatedstate.ResultApplied {
					t.Fatalf("seed result=%d", result)
				}
			}
			beforeCatalog, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			before := claim.Applied()
			target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), before, test.statement)
			if err != nil {
				t.Fatal(err)
			}
			if target.NoOp || target.Proof.SourceApplied != before || target.Proof.Relations.TotalRows != uint64(test.rows) || target.Proof.Membership.Sequence != 0 {
				t.Fatalf("target = %+v", target.Proof)
			}
			catalog, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
			if err != nil {
				t.Fatal(err)
			}
			identity := catalogGetReplicatedShardStore(catalog.CatalogHost())
			applyMeta := catalogGetReplicatedApply(catalog.CatalogHost())
			if identity.LogID != base.LogID || identity.Binding.StoreID != base.Binding.StoreID ||
				identity.Binding.GroupID != base.Binding.GroupID || identity.UserStorage == base.UserStorage ||
				identity.RelationSchemaGeneration != base.RelationSchemaGeneration+1 ||
				applyMeta.Storage != beforeApply.Storage || applyMeta.CaptureStorage != beforeApply.CaptureStorage {
				t.Fatal("DDL changed durable request or logical shard identity")
			}
			if test.name == "alter-add-column" {
				columns := sqldriver.TableInfoFromMeta("docs", catalog.Tables.Get("docs")).Columns
				if len(columns) != 2 || columns[0].Path != "/department" || columns[0].Required ||
					columns[1].Path != "/id" || !columns[1].Required {
					t.Fatalf("ALTER target columns = %+v", columns)
				}
			}
			afterCatalog, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(beforeCatalog, afterCatalog) || claim.Applied() != before {
				t.Fatalf("builder mutated serving state: %v", err)
			}
			var source replicatedstate.DataReadCut
			if err = claim.DataReadCutInto(nil, before, &source); err != nil {
				t.Fatal(err)
			}
			snapshot, _ := source.Relation(1)
			count := 0
			err = snapshot.RangeRaw(func(_, _ []byte) error { count++; return nil })
			if err = errors.Join(err, source.Close()); err != nil || count != 1000 {
				t.Fatalf("source rows=%d err=%v", count, err)
			}
			directory, err := claim.ReplicatedSchemaTargetDirectory()
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(filepath.Join(directory, identity.UserStorage+".vjc"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			collection, err := durable.Open(file, t3bTableDurableOptions(catalog.Tables.Get("docs")))
			if err != nil {
				file.Close()
				t.Fatal(err)
			}
			fresh, err := collection.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			count = 0
			err = fresh.RangeRaw(func(_, _ []byte) error { count++; return nil })
			if err != nil || count != test.rows || len(fresh.AppendIndexes(nil)) != test.indexes {
				t.Fatalf("target rows=%d indexes=%v err=%v", count, fresh.AppendIndexes(nil), err)
			}
			if test.indexes != 0 {
				indexes := fresh.AppendIndexes(nil)
				needles := []string{`"Lisbon"`}
				want := test.rows
				if indexes[0].ColumnCount == 2 {
					needles = append(needles, "37")
					want = 1
				}
				values := make([]vibejson.Index, len(needles))
				for i, needle := range needles {
					needed, err := vibejson.RequiredIndexEntries([]byte(needle))
					if err != nil {
						t.Fatal(err)
					}
					values[i], err = vibejson.BuildIndex([]byte(needle), make([]vibejson.IndexEntry, needed))
					if err != nil {
						t.Fatal(err)
					}
				}
				masks, err := fresh.AppendIndexMasks(nil, indexes[0].Name, values...)
				found := 0
				for _, mask := range masks {
					found += bits.OnesCount64(mask.Bits)
				}
				if err != nil || found != want {
					t.Fatalf("actual index postings=%d want=%d err=%v", found, want, err)
				}
			}
			if err = errors.Join(fresh.Close(), collection.Close(), file.Close()); err != nil {
				t.Fatal(err)
			}
			// Exercise the production certification/membership boundary, not just
			// metadata inspection. The build itself did not prepare membership.
			proof, err := claim.PrepareReplicatedSchemaTarget(target.Catalog, before, [32]byte{0x37})
			if err != nil || proof.Membership.Sequence == 0 {
				t.Fatalf("prepare=%+v err=%v", proof, err)
			}
			cas, err := claim.ReplicatedSchemaCatalogCASDigest(proof, [32]byte{0x37}, [32]byte{0x38})
			if err != nil {
				t.Fatal(err)
			}
			command, err := claim.AppendReplicatedSchemaTransition(nil, proof, ReplicatedSchemaTransitionAuthority{
				RequestDigest: [32]byte{0x37}, AuthorizationDigest: [32]byte{0x38}, CatalogCASDigest: cas,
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
			ops, _ := db.StoreOps()
			testPublishSchemaCatalogFence(t, claim, ops)
			if published, err := claim.PublishReplicatedSchemaCatalog(); err != nil || !published {
				t.Fatalf("publish=%t err=%v", published, err)
			}
			if err = errors.Join(claim.Close(), db.Close()); err != nil {
				t.Fatal(err)
			}
			applyID := catalogGetReplicatedApply(catalog.CatalogHost()).identity()
			testSchemaTargetSelectionFence(t, path, base, *identity, applyID)
			activated, err := OpenReplicatedShardStoreWithApply(path, *identity, applyID)
			if err != nil {
				t.Fatal(err)
			}
			defer activated.Close()
			active, _, err := activated.OpenReplicatedApply(*identity, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer active.Close()
			var live replicatedstate.DataReadCut
			if err = active.DataReadCutInto(nil, before+1, &live); err != nil {
				t.Fatal(err)
			}
			selected, _ := live.Relation(1)
			count = 0
			err = selected.RangeRaw(func(_, _ []byte) error { count++; return nil })
			selectedIndexes := len(selected.AppendIndexes(nil))
			if err = errors.Join(err, live.Close()); err != nil || count != test.rows || selectedIndexes != test.indexes {
				t.Fatalf("activated rows=%d indexes=%d err=%v", count, selectedIndexes, err)
			}
		})
	}
}

func TestReplicatedSchemaDDLTargetRefusesStaleAndCanceledCuts(t *testing.T) {
	_, db, base := bindReplicatedApplyTestRoot(t, "ddl-stale")
	defer db.Close()
	claim, _, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	if _, err = claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	_, err = claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied()+1, "TRUNCATE docs")
	if !errors.Is(err, sqldriver.ErrTransactionConflict) {
		t.Fatalf("stale=%v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = claim.BuildReplicatedSchemaDDLTarget(ctx, claim.Applied(), "TRUNCATE docs")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled=%v", err)
	}
	_, err = claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), "TRUNCATE other")
	if !errors.Is(err, sqldriver.ErrTableNotFound) {
		t.Fatalf("foreign table=%v", err)
	}
}

func TestReplicatedSchemaDDLTargetNoOpAndIndexErrors(t *testing.T) {
	_, db, binding, _ := prepareReplicatedTestRoot(t, "ddl-no-op", false)
	defer db.Close()
	session, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = testRuntimeExec(session, "CREATE INDEX by_city ON docs (city)", nil)
	if err = errors.Join(err, session.Close()); err != nil {
		t.Fatal(err)
	}
	base := requireReplicatedShardStoreBind(t, db, binding, "docs")
	claim, _, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	if _, err = claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"CREATE INDEX IF NOT EXISTS by_city ON docs (city)", "DROP INDEX IF EXISTS absent"} {
		target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), sql)
		if err != nil || !target.NoOp || len(target.Catalog) != 0 {
			t.Fatalf("%s: %+v %v", sql, target, err)
		}
	}
	for _, test := range []struct {
		sql  string
		want error
	}{
		{"CREATE INDEX by_city ON docs (city)", sqldriver.ErrIndexExists},
		{"DROP INDEX absent", sqldriver.ErrIndexNotFound},
		{"DROP INDEX by_city ON other", sqldriver.ErrTableNotFound},
		{"DROP TABLE docs", ErrReplicatedSchemaCatalogImage},
	} {
		if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), test.sql); !errors.Is(err, test.want) {
			t.Fatalf("%s: %v", test.sql, err)
		}
	}
	if _, err := os.Stat(filepath.Join(db.ConnectorHost().Driver().DataDir(), replicatedSchemaTargetsDirectory)); !os.IsNotExist(err) {
		t.Fatalf("no-op/refused DDL created target storage: %v", err)
	}
}

// This context triggers a deterministic interleaving at the first row-copy
// checkpoint, outside the serving lock. No sleep or process-wide fault hook is
// needed to prove cancellation and a concurrent committed publication.
type schemaDDLInterleaveContext struct {
	context.Context
	calls int
	apply func()
}

func (c *schemaDDLInterleaveContext) Err() error {
	c.calls++
	if c.calls == 3 {
		c.apply()
	}
	return c.Context.Err()
}

func TestReplicatedSchemaDDLTargetCleansFailedBuildAndRejectsConcurrentApply(t *testing.T) {
	for _, cancelBuild := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelBuild), func(t *testing.T) {
			_, db, base := bindReplicatedApplyTestRoot(t, "ddl-interleaved")
			defer db.Close()
			claim, _, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer claim.Close()
			if _, err = claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
				t.Fatal(err)
			}
			epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
			document := []byte(`{"id":"one","city":"Lisbon"}`)
			key := testReplicatedApplyKey(t, db, document)
			other := []byte(`{"id":"two","city":"Porto"}`)
			write, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3,
				[]replication.Mutation{{Kind: replication.MutationPut, Key: testReplicatedApplyKey(t, db, other), Value: other}}))
			if err != nil {
				t.Fatal(err)
			}
			command, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 2,
				[]replication.Mutation{{Kind: replication.MutationPut, Key: key, Value: document}}))
			if err != nil {
				t.Fatal(err)
			}
			if _, err = claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
				t.Fatal(err)
			}
			seeded, err := claim.PointReadInto(1, key, 3, base.UserLimits.MaxDocumentBytes, nil)
			if err != nil || !seeded.Found {
				t.Fatalf("seed=%+v err=%v", seeded, err)
			}
			expected := bytes.Clone(seeded.Value)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			interleave := &schemaDDLInterleaveContext{Context: ctx, apply: func() {
				if cancelBuild {
					cancel()
					return
				}
				if _, err := claim.ApplyNormal(testReplicatedApplyMeta(4), write); err != nil {
					t.Fatal(err)
				}
			}}
			_, err = claim.BuildReplicatedSchemaDDLTarget(interleave, 3, "CREATE INDEX by_city ON docs (city)")
			want := sqldriver.ErrTransactionConflict
			if cancelBuild {
				want = context.Canceled
			}
			if !errors.Is(err, want) {
				t.Fatalf("build=%v want=%v checkpoints=%d", err, want, interleave.calls)
			}
			directory, err := claim.ReplicatedSchemaTargetDirectory()
			if err != nil {
				t.Fatal(err)
			}
			entries, err := os.ReadDir(directory)
			if err != nil || len(entries) != 0 {
				t.Fatalf("failed target leaked files: %v %v", entries, err)
			}
			row, err := claim.PointReadInto(1, key, claim.Applied(), base.UserLimits.MaxDocumentBytes, nil)
			if err != nil || !row.Found || !bytes.Equal(row.Value, expected) {
				t.Fatalf("source altered by failed build: %+v %v", row, err)
			}
		})
	}
}

func TestReplicatedSchemaDDLTargetExpandedAlterTable(t *testing.T) {
	openSeeded := func(t *testing.T, createDDL string, docs []string) (*Database, ReplicatedShardStoreIdentity, *ReplicatedApply) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "catalog.vdb")
		binding := testReplicatedBinding(31)
		db, err := InitializeShardStore(path, ShardStoreBinding{
			Distribution:         distribution.DistributionName(binding.Distribution),
			Shard:                distribution.ShardID(binding.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(binding.AllocationGeneration),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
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
		t.Cleanup(func() { _ = claim.Close() })
		if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
			t.Fatal(err)
		}
		epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
		var mutations []replication.Mutation
		for _, doc := range docs {
			raw := []byte(doc)
			mutations = append(mutations, replication.Mutation{
				Kind:  replication.MutationPut,
				Key:   testReplicatedApplyKey(t, db, raw),
				Value: raw,
			})
		}
		if len(mutations) > 0 {
			cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 2, mutations))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), cmd); err != nil {
				t.Fatal(err)
			}
			if result := completionResultCode(t, claim, cmd); result != replicatedstate.ResultApplied {
				t.Fatalf("seed result=%d", result)
			}
		}
		return db, base, claim
	}

	t.Run("set-drop-default-and-drop-not-null", func(t *testing.T) {
		_, _, claim := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER NOT NULL, note TEXT)`,
			[]string{`{"id":"1","score":10,"note":"ok"}`},
		)
		target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN note SET DEFAULT 'none'`)
		if err != nil {
			t.Fatalf("SET DEFAULT failed: %v", err)
		}
		cat, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		var gotDefault string
		for _, f := range cat.Tables.Get("docs").Schema.Fields {
			if f.Path == "/note" {
				gotDefault = f.DefaultSQL
			}
		}
		if gotDefault != "'none'" {
			t.Fatalf("DefaultSQL = %q, want 'none'", gotDefault)
		}
		target2, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN score DROP NOT NULL`)
		if err != nil {
			t.Fatalf("DROP NOT NULL failed: %v", err)
		}
		cat2, _, err := openReplicatedSchemaCatalogImage(target2.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range cat2.Tables.Get("docs").Schema.Fields {
			if f.Path == "/score" && f.Required {
				t.Fatalf("DROP NOT NULL left score Required=true")
			}
		}
	})

	t.Run("set-not-null-validates-existing-rows", func(t *testing.T) {
		_, _, claim := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, note TEXT)`,
			[]string{`{"id":"1","note":null}`},
		)
		if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN note SET NOT NULL`); err == nil {
			t.Fatal("SET NOT NULL succeeded despite existing NULL row")
		}
		_, _, claimOK := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, note TEXT)`,
			[]string{`{"id":"1","note":"present"}`},
		)
		if _, err := claimOK.BuildReplicatedSchemaDDLTarget(t.Context(), claimOK.Applied(), `ALTER TABLE docs ALTER COLUMN note SET NOT NULL`); err != nil {
			t.Fatalf("SET NOT NULL failed on valid rows: %v", err)
		}
	})

	t.Run("add-check-validates-existing-rows", func(t *testing.T) {
		_, _, claimBad := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER NOT NULL)`,
			[]string{`{"id":"1","score":-5}`},
		)
		_, err := claimBad.BuildReplicatedSchemaDDLTarget(t.Context(), claimBad.Applied(), `ALTER TABLE docs ADD CONSTRAINT pos CHECK (score > 0)`)
		if !errors.Is(err, sqldriver.ErrCheckViolation) {
			t.Fatalf("ADD CONSTRAINT CHECK on bad row = %v, want ErrCheckViolation", err)
		}
		_, _, claimGood := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER NOT NULL)`,
			[]string{`{"id":"1","score":5}`},
		)
		target, err := claimGood.BuildReplicatedSchemaDDLTarget(t.Context(), claimGood.Applied(), `ALTER TABLE docs ADD CONSTRAINT pos CHECK (score > 0)`)
		if err != nil {
			t.Fatalf("ADD CONSTRAINT CHECK on good row failed: %v", err)
		}
		cat, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		if len(cat.Tables.Get("docs").Checks) != 1 || cat.Tables.Get("docs").Checks[0] != "score > 0" {
			t.Fatalf("Checks = %q, want [score > 0]", cat.Tables.Get("docs").Checks)
		}
		if len(cat.Tables.Get("docs").CheckNames) != 1 || cat.Tables.Get("docs").CheckNames[0] != "pos" {
			t.Fatalf("CheckNames = %q, want [pos]", cat.Tables.Get("docs").CheckNames)
		}
	})

	t.Run("drop-named-check-and-inline-fk", func(t *testing.T) {
		_, _, claim := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER CONSTRAINT chk_inline CHECK (score >= 0), parent_id TEXT REFERENCES parents (id) ON DELETE CASCADE, CONSTRAINT chk_max CHECK (score <= 100))`,
			[]string{`{"id":"1","score":5,"parent_id":"p1"}`},
		)
		// Drop named table CHECK.
		target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP CONSTRAINT chk_max`)
		if err != nil {
			t.Fatalf("DROP CONSTRAINT chk_max failed: %v", err)
		}
		cat, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		if len(cat.Tables.Get("docs").Checks) != 1 || cat.Tables.Get("docs").Checks[0] != "score >= 0" {
			t.Fatalf("Checks after DROP chk_max = %q, want [score >= 0]", cat.Tables.Get("docs").Checks)
		}
		// Drop inline column CHECK by name.
		target2, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP CONSTRAINT chk_inline`)
		if err != nil {
			t.Fatalf("DROP CONSTRAINT chk_inline failed: %v", err)
		}
		cat2, _, err := openReplicatedSchemaCatalogImage(target2.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		if len(cat2.Tables.Get("docs").Checks) != 1 || cat2.Tables.Get("docs").Checks[0] != "score <= 100" {
			t.Fatalf("Checks after DROP chk_inline = %q, want [score <= 100]", cat2.Tables.Get("docs").Checks)
		}
		// Drop inline REFERENCES FK by unified name <table>_<col>_fkey.
		target3, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP CONSTRAINT docs_parent_id_fkey`)
		if err != nil {
			t.Fatalf("DROP CONSTRAINT docs_parent_id_fkey failed: %v", err)
		}
		cat3, _, err := openReplicatedSchemaCatalogImage(target3.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		if len(cat3.Tables.Get("docs").ForeignKeys) != 0 {
			t.Fatalf("ForeignKeys after DROP docs_parent_id_fkey = %+v, want empty", cat3.Tables.Get("docs").ForeignKeys)
		}
	})

	t.Run("drop-column", func(t *testing.T) {
		_, _, claim := openSeeded(t,
			`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER, extra TEXT)`,
			[]string{`{"id":"1","score":1,"extra":"bye"}`},
		)
		if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN id`); err == nil {
			t.Fatal("DROP COLUMN primary key succeeded")
		}
		target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN extra`)
		if err != nil {
			t.Fatalf("DROP COLUMN extra failed: %v", err)
		}
		cat, _, err := openReplicatedSchemaCatalogImage(target.Catalog)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range cat.Tables.Get("docs").Schema.Fields {
			if f.Path == "/extra" {
				t.Fatal("DROP COLUMN left /extra in schema")
			}
		}
	})
}

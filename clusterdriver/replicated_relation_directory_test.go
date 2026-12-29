package clusterdriver

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// testAddedIndexRelation is a global-index relation whose limits are derived
// the way a schema target derives a global-index relation's limits.
func testAddedIndexRelation(t *testing.T, name string) replicatedstate.ManifestRelation {
	t.Helper()
	normalized, err := durable.NormalizeOptions(sqldriver.AsTableHost(sqldriver.NewStagingTable(&tableMeta{
		PrimaryKey: "/key", Materialized: true, SealedRecoveryJournalBytes: ReplicatedUserRecoveryJournalBytes,
	}, nil, nil, nil)).DurableOptions())
	if err != nil {
		t.Fatal(err)
	}
	return replicatedstate.ManifestRelation{
		Name: name, Kind: replicatedstate.RelationGlobalIndex,
		GlobalIndex:      testReplicatedGlobalRelationPlacement(true).globalIndexProfile(),
		ValidationDigest: sha256.Sum256([]byte("validation/" + name)),
		Limits: replicatedstate.TableLimits{
			MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
			MaxDistinctMutations: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
		},
	}
}

type relationStepReplica struct {
	path     string
	db       *Database
	claim    *ReplicatedApply
	base     ReplicatedShardStoreIdentity
	identity ReplicatedApplyIdentity
}

func openRelationStepReplica(t *testing.T, name string) relationStepReplica {
	t.Helper()
	path, db, base := bindReplicatedApplyTestRoot(t, name)
	options := testReplicatedApplyOptions()
	options.WALBacked = true
	claim, identity, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), options)
	if err != nil {
		t.Fatalf("OpenReplicatedApply: %v", err)
	}
	if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	return relationStepReplica{path: path, db: db, claim: claim, base: base, identity: identity}
}

func (r *relationStepReplica) reopen(t *testing.T, path string) relationStepReplica {
	t.Helper()
	db, err := OpenReplicatedShardStoreWithApply(path, r.base, r.identity)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	options := testReplicatedApplyOptions()
	options.WALBacked = true
	claim, identity, err := db.OpenReplicatedApply(r.base, testReplicatedApplyBootstrap(), options)
	if err != nil || !identity.Equal(r.identity) {
		_ = db.Close()
		t.Fatalf("reopen apply: %v", err)
	}
	return relationStepReplica{path: path, db: db, claim: claim, base: r.base, identity: identity}
}

func (r *relationStepReplica) close(t *testing.T) {
	t.Helper()
	if err := r.claim.Close(); err != nil {
		t.Fatalf("claim close: %v", err)
	}
	if err := r.db.Close(); err != nil {
		t.Fatalf("db close: %v", err)
	}
}

func (r *relationStepReplica) digest(t *testing.T) [sha256.Size]byte {
	t.Helper()
	digest, err := r.claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func (r *relationStepReplica) checkpoint(t *testing.T) {
	t.Helper()
	core := mustStoreOps(t, r.db)
	core.Lock()
	err := core.CheckpointGroup().Checkpoint()
	core.Unlock()
	if err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
}

func (r *relationStepReplica) addedRelations() []string {
	core, ok := r.db.StoreOps()
	if !ok {
		return nil
	}
	core.RLock()
	defer core.RUnlock()
	replicatedRelations := testReplicatedOpenRelations(core)
	names := make([]string, len(replicatedRelations))
	for i := range replicatedRelations {
		names[i] = replicatedRelations[i].entry.Name
	}
	return names
}

// copyReplicaImage copies the catalog and its table directory, which is
// what survives a crash of a process that never closed them.
func copyReplicaImage(t *testing.T, path string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), filepath.Base(path))
	copyFile := func(from, to string) {
		data, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(to, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	copyFile(path, to)
	if err := os.Mkdir(to+".tables", 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(path + ".tables")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() {
			copyFile(filepath.Join(path+".tables", entry.Name()), filepath.Join(to+".tables", entry.Name()))
		}
	}
	return to
}

func prepareRelationStep(t *testing.T, leader *ReplicatedApply, relation replicatedstate.ManifestRelation) []byte {
	t.Helper()
	prepared, err := leader.machine.PrepareManifestTransition(replicatedstate.ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("op/" + relation.Name)),
		Op:              replicatedstate.ManifestAddRelation, Relation: replication.RelationID(2), Target: relation,
	})
	if err != nil {
		t.Fatalf("prepare relation step: %v", err)
	}
	encoded, err := replicatedstate.AppendManifestTransition(nil, prepared)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestReplicatedApplyRelationStepCreatesStorageOnEveryReplica(t *testing.T) {
	replicas := []relationStepReplica{
		openRelationStepReplica(t, "relation-step-a"),
		openRelationStepReplica(t, "relation-step-b"),
	}
	var epochs [2]uint64
	for i := range replicas {
		epochs[i] = applyReplicatedApplySessionOpen(t, replicas[i].claim, replicas[i].base, 2)
		replicas[i].checkpoint(t)
	}
	if replicas[0].identity.Storage == replicas[1].identity.Storage {
		t.Fatal("replicas share a storage identity")
	}
	before := replicas[0].digest(t)
	step := prepareRelationStep(t, replicas[0].claim, testAddedIndexRelation(t, "accounts_email_gidx"))
	var publications [2]any
	for i := range replicas {
		publication, err := replicas[i].claim.ApplyNormal(testReplicatedApplyMeta(3), step)
		if err != nil {
			t.Fatalf("replica %d apply step: %v", i, err)
		}
		publications[i] = publication
	}
	if !reflect.DeepEqual(publications[0], publications[1]) {
		t.Fatalf("replica publications differ:\n%+v\n%+v", publications[0], publications[1])
	}
	after := replicas[0].digest(t)
	if after == before || replicas[1].digest(t) != after {
		t.Fatal("relation manifest digest did not move identically on both replicas")
	}
	for i := range replicas {
		if got := replicas[i].addedRelations(); !reflect.DeepEqual(got, []string{"accounts_email_gidx"}) {
			t.Fatalf("replica %d added relations = %v", i, got)
		}
	}

	// The added relation admits a write at the step's generation: one
	// replica applies it singly, the other through the batch lane.
	keyTuple, err := distribution.CurrentTupleCodec.AppendTuple(nil, []distribution.Scalar{
		distribution.NewString("tenant-a"), distribution.NewString("u3@example.test"),
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range replicas {
		command := testReplicatedApplyCommandValue(replicas[i].base, epochs[i], 2, nil)
		command.SchemaGeneration++
		command.Batches = []replication.RelationMutationBatch{{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: keyTuple, Value: []byte(`["tenant-a",42]`),
		}}}}
		encoded, err := replication.AppendCommand(nil, command)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			_, err = replicas[i].claim.ApplyNormal(testReplicatedApplyMeta(4), encoded)
		} else {
			var applied int
			applied, _, err = replicas[i].claim.ApplyNormalBatch(
				[]raftmodel.NormalApply{{Meta: testReplicatedApplyMeta(4), Data: encoded}}, make([][32]byte, 1))
			if err == nil && applied != 1 {
				t.Fatalf("batch applied %d entries", applied)
			}
		}
		if err != nil {
			t.Fatalf("replica %d write to added relation: %v", i, err)
		}
		if code := completionResultCode(t, replicas[i].claim, encoded); code != replicatedstate.ResultApplied {
			t.Fatalf("replica %d added-relation write result %d", i, code)
		}
		core := mustStoreOps(t, replicas[i].db)
		core.RLock()
		rows := testReplicatedOpenRelations(core)[0].table.Len()
		core.RUnlock()
		if rows != 1 {
			t.Fatalf("replica %d added relation holds %d rows", i, rows)
		}
	}

	// A WAL base cut past the step names the added relation and still
	// binds to the serving replica.
	preparation, err := replicas[1].claim.CaptureWALBase(WALBaseCaptureOptions{Workspace: walBaseWorkspace()})
	if err != nil {
		t.Fatalf("CaptureWALBase after step: %v", err)
	}
	if err := replicas[1].claim.ValidateWALBasePreparation(preparation); err != nil {
		t.Fatalf("ValidateWALBasePreparation after step: %v", err)
	}
	input, err := preparation.GenerationInput()
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(input.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if relations := certificate.Manifest.Relations; len(relations) != 2 || string(relations[1].Table) != "accounts_email_gidx" {
		t.Fatalf("WAL base relations = %+v", relations)
	}
	if err := replicas[1].claim.LatchGenerationActivation(raftstore.GenerationActivation{
		Snapshot: input.Snapshot,
		Info: raftstore.GenerationInfo{
			FamilyID: [16]byte{1}, Generation: 1, BindingDigest: [32]byte{1},
			SnapshotBaseDigest: certificate.Digest, RetentionCommitment: input.RetentionCommitment,
			BaseIndex: input.Snapshot.GetMetadata().GetIndex(), BaseTerm: input.Snapshot.GetMetadata().GetTerm(),
			HardCommit: input.Snapshot.GetMetadata().GetIndex(),
		},
	}); err != nil {
		t.Fatalf("LatchGenerationActivation after step: %v", err)
	}

	// A crash image taken before any checkpoint reaches the step: the
	// directory names the relation, the durable membership does not.
	early := copyReplicaImage(t, replicas[0].path)
	recovered := replicas[0].reopen(t, early)
	if recovered.claim.Applied() != 2 || len(recovered.addedRelations()) != 0 || recovered.digest(t) != before {
		t.Fatalf("early image: applied %d relations %v", recovered.claim.Applied(), recovered.addedRelations())
	}
	if _, err := recovered.claim.ApplyNormal(testReplicatedApplyMeta(3), step); err != nil {
		t.Fatalf("re-apply step after crash: %v", err)
	}
	if recovered.digest(t) != after || len(recovered.addedRelations()) != 1 {
		t.Fatal("re-applied step did not recreate the relation")
	}
	recovered.checkpoint(t)
	recovered.close(t)
	again := recovered.reopen(t, early)
	if again.claim.Applied() != 3 || again.digest(t) != after {
		t.Fatalf("reopen after re-applied step: applied %d", again.claim.Applied())
	}
	again.close(t)

	// After a checkpoint past the step the opener binds the relation from
	// the directory alone; the caller's identity still names one relation.
	replicas[0].checkpoint(t)
	late := copyReplicaImage(t, replicas[0].path)
	reopened := replicas[0].reopen(t, late)
	if reopened.claim.Applied() != 4 || reopened.digest(t) != after ||
		!reflect.DeepEqual(reopened.addedRelations(), []string{"accounts_email_gidx"}) {
		t.Fatalf("late image: applied %d relations %v", reopened.claim.Applied(), reopened.addedRelations())
	}
	reopened.close(t)
	for i := range replicas {
		replicas[i].close(t)
	}
}

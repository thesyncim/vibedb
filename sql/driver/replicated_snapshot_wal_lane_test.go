package driver

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	pb "go.etcd.io/raft/v3/raftpb"
)

func walBackedTestReplicatedApplyOptions() ReplicatedApplyOptions {
	options := testReplicatedApplyOptions()
	options.WALBacked = true
	return options
}

// requireInstalledReplicaTakesRelationStep proves the installed replica is in
// the WAL-backed lane: it applies a relation step at the next index, and the
// added relation survives a checkpoint and a reopen.
func requireInstalledReplicaTakesRelationStep(
	t *testing.T, apply *ReplicatedApply, target *Database, base ReplicatedShardStoreIdentity,
	identity ReplicatedApplyIdentity, bootstrap *pb.Snapshot, applied uint64,
) {
	t.Helper()
	core := target.connector.db
	core.mu.RLock()
	walBacked := core.checkpointGroup != nil && core.checkpointGroup.IsWALBacked()
	core.mu.RUnlock()
	if !walBacked {
		t.Fatal("installed replica is not in the WAL-backed lane")
	}
	step := prepareRelationStep(t, apply, testAddedIndexRelation(t, "installed_gidx"))
	if _, err := apply.ApplyNormal(testReplicatedApplyMeta(applied+1), step); err != nil {
		t.Fatalf("relation step on the installed replica: %v", err)
	}
	replica := relationStepReplica{path: core.path, db: target, claim: apply, base: base, identity: identity}
	replica.checkpoint(t)
	if got := replica.addedRelations(); !reflect.DeepEqual(got, []string{"installed_gidx"}) {
		t.Fatalf("added relations = %v", got)
	}
	digest := replica.digest(t)
	path := core.path
	replica.close(t)
	reopened := replica.reopen(t, path)
	defer reopened.close(t)
	if got := reopened.addedRelations(); !reflect.DeepEqual(got, []string{"installed_gidx"}) || reopened.digest(t) != digest {
		t.Fatalf("reopened installed replica relations = %v", got)
	}
}

func TestReplicatedSnapshotInstallLandsInWALBackedLane(t *testing.T) {
	for _, capture := range []bool{false, true} {
		t.Run(fmt.Sprintf("capture=%v", capture), func(t *testing.T) {
			options := walBackedTestReplicatedApplyOptions()
			stage, target, bootstrap, _, _ := newReplicatedSnapshotStageFixtureWith(t, capture, options)
			defer target.Close()
			base, identity, applied := stage.base, stage.identity, stage.expected.State.Applied
			activation, err := stage.Activate(bootstrap)
			if err != nil || activation.Apply == nil {
				t.Fatalf("activate: %v", err)
			}
			if _, err := stage.Activate(bootstrap); err != nil {
				t.Fatalf("retry activation: %v", err)
			}
			if err := stage.Close(); err != nil {
				t.Fatal(err)
			}
			requireInstalledReplicaTakesRelationStep(t, activation.Apply, target, base, identity, bootstrap, applied)
		})
	}
}

func TestReplicatedSnapshotInstallWALBackedResumesEveryActivationCut(t *testing.T) {
	for _, point := range []replicatedSnapshotStageFaultPoint{
		replicatedSnapshotStageAfterActivatedState, replicatedSnapshotStageAfterGroupCreate,
		replicatedSnapshotStageAfterMachineOpen, replicatedSnapshotStageAfterSnapshotInstall,
	} {
		t.Run(fmt.Sprint(point), func(t *testing.T) {
			options := walBackedTestReplicatedApplyOptions()
			stage, target, bootstrap, artifact, cursor := newReplicatedSnapshotStageFixtureWith(t, true, options)
			path, base, identity, manifest := target.connector.db.path, stage.base, stage.identity, stage.expected
			fault := errors.New("activation cut")
			previous := replicatedSnapshotStageFaultHook
			fired := false
			replicatedSnapshotStageFaultHook = func(got replicatedSnapshotStageFaultPoint) error {
				if got == point && !fired {
					fired = true
					return fault
				}
				return nil
			}
			_, err := stage.Activate(bootstrap)
			replicatedSnapshotStageFaultHook = previous
			if !fired || !errors.Is(err, fault) {
				t.Fatalf("cut fired=%v err=%v", fired, err)
			}
			// The crash image is the directory as the faulted process left it.
			crashed := copyReplicaImage(t, path)
			if err = errors.Join(stage.Close(), target.Close()); err != nil {
				t.Fatal(err)
			}
			target, err = OpenReplicatedSnapshotTarget(crashed, base, identity)
			if err != nil {
				t.Fatalf("open recovery: %v", err)
			}
			defer target.Close()
			activation, resumed, err := target.ResumeReplicatedSnapshotActivation(base, manifest, bootstrap, options)
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if !resumed {
				stage, _, err = target.OpenReplicatedSnapshotStage(base, manifest, cursor, options, replicatedstate.SnapshotArtifactStageOptions{})
				if err != nil {
					t.Fatalf("reopen stage: %v", err)
				}
				defer stage.Close()
				if _, err = stage.Receive(bytes.NewReader(artifact[stage.Offset():]), func([]byte) error { return nil }); err != nil {
					t.Fatal(err)
				}
				if activation, err = stage.Activate(bootstrap); err != nil {
					t.Fatalf("activate after resume: %v", err)
				}
			}
			if activation.Apply == nil || !activation.ApplyIdentity.Equal(identity) {
				t.Fatal("recovery substituted apply identity")
			}
			requireInstalledReplicaTakesRelationStep(t, activation.Apply, target, base, identity, bootstrap, manifest.State.Applied)
		})
	}
}

//go:build !norepl

package driver

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	pb "go.etcd.io/raft/v3/raftpb"
)

// schemaCaptureTestCheckpoint makes the claim's applied state the base of its log.
func schemaCaptureTestCheckpoint(t *testing.T, claim *ReplicatedApply) *pb.Snapshot {
	t.Helper()
	preparation, err := claim.CaptureWALBase(WALBaseCaptureOptions{Workspace: walBaseWorkspace()})
	if err != nil {
		t.Fatal(err)
	}
	input, err := preparation.GenerationInput()
	if err != nil {
		t.Fatal(err)
	}
	base := input.Snapshot
	activation := raftstore.GenerationActivation{Snapshot: base, Info: raftstore.GenerationInfo{
		FamilyID: [16]byte{1}, Generation: 1, BindingDigest: [32]byte{1},
		SnapshotBaseDigest: input.SnapshotBaseDigest, RetentionCommitment: input.RetentionCommitment,
		BaseIndex: base.GetMetadata().GetIndex(), BaseTerm: base.GetMetadata().GetTerm(),
		HardCommit: base.GetMetadata().GetIndex(),
	}}
	if err := errors.Join(claim.LatchGenerationActivation(activation),
		claim.SettleGenerationActivation(activation)); err != nil {
		t.Fatal(err)
	}
	claim.walBaseState, claim.walBasePending = walBaseIdle, raftstore.GenerationActivationIdentity{}
	return base
}

// A schema change copies rows on each replica without a log entry, so its
// capture table changes while the applied index stays at the checkpoint. The
// replica must still accept its own checkpoint when it restarts.
func TestReplicaRestartsWhenSchemaChangeFollowsCheckpoint(t *testing.T) {
	const sql = "CREATE INDEX by_city ON docs (city)"
	op := [32]byte{102}
	for _, test := range []struct {
		name          string
		before, after func(*testing.T, *ReplicatedApply)
	}{
		{"started after it", nil, func(t *testing.T, claim *ReplicatedApply) {
			if _, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op, sql, 100, 1<<20); err != nil {
				t.Fatal(err)
			}
		}},
		{"undone after it", func(t *testing.T, claim *ReplicatedApply) {
			if _, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op, sql, 100, 1<<20); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, claim *ReplicatedApply) {
			if err := claim.DiscardReplicatedSchemaDDLShadow(t.Context(), op); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			path, db, base, identity, claim := schemaDDLJournalFixture(t)
			if test.before != nil {
				test.before(t, claim)
			}
			snapshot := schemaCaptureTestCheckpoint(t, claim)
			test.after(t, claim)
			if err := errors.Join(claim.Close(), db.Close()); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			active, _, err := reopened.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer active.Close()
			publication, err := active.InstallSnapshot(snapshot)
			if err != nil || publication.Applied != snapshot.GetMetadata().GetIndex() {
				t.Fatalf("restart at the checkpoint: applied=%d err=%v", publication.Applied, err)
			}
			schemaShadowApply(t, active, reopened, base, 4, `{"id":"two","city":"Porto"}`)
		})
	}
}

// A schema change can also start while the checkpoint's rows are still being
// read. That checkpoint no longer describes the replica and must not be used.
func TestSchemaChangeStartedDuringCheckpointDiscardsIt(t *testing.T) {
	const sql = "CREATE INDEX by_city ON docs (city)"
	_, _, _, _, claim := schemaDDLJournalFixture(t)
	// The capture table exists already, so only its rows change below.
	if _, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), [32]byte{101}, sql, 100, 1<<20); err != nil {
		t.Fatal(err)
	}
	if err := claim.DiscardReplicatedSchemaDDLShadow(t.Context(), [32]byte{101}); err != nil {
		t.Fatal(err)
	}
	captureWALBaseScanHook = func() {
		if _, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), [32]byte{102}, sql, 100, 1<<20); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { captureWALBaseScanHook = nil })
	preparation, err := claim.CaptureWALBase(WALBaseCaptureOptions{Workspace: walBaseWorkspace()})
	captureWALBaseScanHook = nil
	if err == nil {
		err = claim.ValidateWALBasePreparation(preparation)
	}
	if !errors.Is(err, ErrWALBasePreparation) {
		t.Fatalf("checkpoint overtaken by a schema change: %v", err)
	}
	if schemaCaptureTestCheckpoint(t, claim) == nil {
		t.Fatal("no later checkpoint")
	}
	if _, err := claim.machine.Snapshot(); errors.Is(err, replicatedstate.ErrApplyPoisoned) {
		t.Fatal(err)
	}
}

func reopenAtCheckpoint(t *testing.T, path string, snapshot *pb.Snapshot) error {
	t.Helper()
	base, identity, selected, err := PublishedReplicatedSchemaActivationIdentity(path)
	if err != nil || !selected {
		t.Fatalf("selected=%v err=%v", selected, err)
	}
	db, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	claim, _, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	_, err = claim.InstallSnapshot(snapshot)
	return err
}

// After a finished change the capture rows are removed in batches. A restart
// between any two of them must work.
func TestReplicaRestartsWhenCleanupFollowsCheckpoint(t *testing.T) {
	path, db, claim, command := schemaCaptureReclaimFixture(t)
	if drained, err := DrainPublishedReplicatedSchemaSource(path, command); err != nil || !drained {
		t.Fatalf("drain=%v err=%v", drained, err)
	}
	snapshot := schemaCaptureTestCheckpoint(t, claim)
	for done, batches := false, 0; !done; batches++ {
		var err error
		if done, err = claim.ReclaimReplicatedSchemaCapture(t.Context(), command, 1); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(claim.Close(), db.Close()); err != nil {
			t.Fatal(err)
		}
		if err := reopenAtCheckpoint(t, path, snapshot); err != nil {
			t.Fatalf("restart after %d batches: %v", batches+1, err)
		}
		base, identity, _, err := PublishedReplicatedSchemaActivationIdentity(path)
		if err != nil {
			t.Fatal(err)
		}
		if db, err = OpenReplicatedShardStoreWithApply(path, base, identity); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if claim, _, err = db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = claim.Close() })
	}
}

// Cleanup must not touch the capture rows while a selected checkpoint still
// has to be compared with them.
func TestSchemaCleanupWaitsForSelectedCheckpoint(t *testing.T) {
	path, _, claim, command := schemaCaptureReclaimFixture(t)
	if drained, err := DrainPublishedReplicatedSchemaSource(path, command); err != nil || !drained {
		t.Fatalf("drain=%v err=%v", drained, err)
	}
	rows := claim.database.getReplicatedCaptureTable().Len()
	claim.walBaseState = walBaseSelectPending
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if done, err := claim.ReclaimReplicatedSchemaCapture(ctx, command, 1024); done || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cleanup during settlement: done=%v err=%v", done, err)
	}
	if claim.database.getReplicatedCaptureTable().Len() != rows {
		t.Fatal("cleanup removed rows the checkpoint has to be compared with")
	}
	finished := make(chan error, 1)
	go func() {
		_, err := claim.ReclaimReplicatedSchemaCapture(t.Context(), command, 1024)
		finished <- err
	}()
	claim.database.mu.Lock()
	claim.walBaseState = walBaseIdle
	claim.wakeWALBaseWaitersLocked()
	claim.database.mu.Unlock()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

func TestDiscardOrphanedShadowWithoutCapture(t *testing.T) {
	path, _, _, _, claim := schemaDDLJournalFixture(t)
	op := [32]byte{104}
	// Interrupt right after .schema-ddl-shadow (Ready: false) is persisted.
	hook := errors.New("killed during copy")
	schemaDDLShadowFaultHook = func(stage string) error {
		if stage == "copy-reserved" {
			return hook
		}
		return nil
	}
	_, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op, "CREATE INDEX by_city ON docs (city)", 100, 1<<20)
	schemaDDLShadowFaultHook = nil
	if !errors.Is(err, hook) {
		t.Fatalf("build fault: %v", err)
	}
	root, err := os.OpenRoot(path + ".tables")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	record, found, err := readSchemaDDLShadowRecord(root)
	if err != nil || !found || record.Ready {
		t.Fatalf("expected unready shadow record: found=%v ready=%v err=%v", found, record.Ready, err)
	}
	// Simulate an older binary that lost the uncheckpointed capture header on SIGKILL.
	var key [8]byte
	raw, ok, err := claim.database.getReplicatedCaptureTable().AppendRaw(nil, key[:])
	if err != nil || !ok {
		t.Fatalf("capture header missing: ok=%v err=%v", ok, err)
	}
	done, err := claim.machine.DiscardUnpublishedCapture(claim.schemaCapture, sha256.Sum256(raw), record.SourceGeneration)
	if err != nil || !done {
		t.Fatalf("clear capture header: done=%v err=%v", done, err)
	}
	claim.schemaCapture = nil
	if claim.database.getReplicatedCaptureTable().Len() != 0 {
		t.Fatal("capture table still non-empty")
	}
	if err := claim.DiscardReplicatedSchemaDDLShadow(t.Context(), [32]byte{105}); !errors.Is(err, ErrReplicatedSchemaDDLConflict) {
		t.Fatalf("foreign op discard: %v", err)
	}
	if err := claim.DiscardReplicatedSchemaDDLShadow(t.Context(), op); err != nil {
		t.Fatalf("discard orphaned shadow: %v", err)
	}
	if _, found, err := readSchemaDDLShadowRecord(root); err != nil || found {
		t.Fatalf("shadow still present: found=%v err=%v", found, err)
	}
}

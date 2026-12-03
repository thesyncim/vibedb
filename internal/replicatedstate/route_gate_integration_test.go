package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestRouteGateStaleMembershipSettlesWithoutCorruptingSession(t *testing.T) {
	for _, wrap := range []bool{false, true} {
		name := "first-gate"
		if wrap {
			name = "overwrite-retained-outcome"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newMachineFixture(t)
			if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			prototype := topologyCommandValue(fixture.binding, 1)
			_, _, epoch := applySessionOpen(t, fixture.machine, 2, prototype)
			gate := routegate.Command{
				Operation: routegate.OperationBeginExclusive, Epoch: 1,
				Identity: routegate.Identity(sha256.Sum256([]byte("stale-gate"))),
				Binding:  routegate.Binding(sha256.Sum256([]byte("stale-binding"))),
			}
			sequence, applied := uint64(1), uint64(3)
			if wrap {
				// Reuse one drain while filling the ring. The stale command then
				// replaces a slot that has an auxiliary RouteGate outcome.
				for i := uint16(0); i < fixture.machine.options.RetryWindow; i++ {
					request := topologyCommandValue(fixture.binding, sequence)
					request.ClientEpoch = epoch
					reason := routegate.ReasonDrainAcquired
					if i > 0 {
						reason = routegate.ReasonIdempotent
					}
					applyRouteGateAndReason(t, fixture.machine, applied, request, gate, reason)
					sequence++
					applied++
				}
			}
			before, err := fixture.machine.RouteGateStatus()
			if err != nil {
				t.Fatal(err)
			}
			request := topologyCommandValue(fixture.binding, sequence)
			request.Kind, request.Batches, request.ClientEpoch = replication.CommandRouteGate, nil, epoch
			request.RouteGate, err = routegate.AppendCommand(nil, gate)
			if err != nil {
				t.Fatal(err)
			}
			encoded := encodeCommand(t, request)
			if err = fixture.machine.AdmitCommand(encoded); err != nil {
				t.Fatalf("admit before membership change: %v", err)
			}
			if _, err = fixture.machine.ApplyConfiguration(raftmodel.ApplyMeta{
				Index: applied, Term: 2, Type: pb.EntryConfChange,
			}, &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}); err != nil {
				t.Fatal(err)
			}
			applied++
			if err = fixture.machine.AdmitCommand(encoded); !errors.Is(err, ErrStaleCommand) {
				t.Fatalf("stale gate admission must refuse without poisoning the machine: %v", err)
			}
			// A command admitted before configuration may already be in the
			// Raft log. Its deterministic refusal must survive apply and replay.
			if _, err = fixture.machine.ApplyNormal(normalMeta(applied), encoded); err != nil {
				t.Fatal(err)
			}
			first, err := fixture.machine.LookupCompletion(encoded)
			if err != nil {
				t.Fatal(err)
			}
			completion, err := replication.OpenCompletion(first.Bytes)
			if err != nil || completion.ResultCode != ResultStaleFence || completion.AppliedSequence != applied {
				t.Fatalf("stale completion=%+v err=%v", completion, err)
			}
			reopened, err := Open(fixture.binding, fixture.bootstrap, fixture.system,
				UserCollection{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options)
			if err != nil {
				t.Fatalf("reopen stale gate: %v", err)
			}
			if _, err = reopened.ApplyNormal(normalMeta(applied+1), encoded); err != nil {
				t.Fatal(err)
			}
			retry, err := reopened.LookupCompletion(encoded)
			if err != nil || !bytes.Equal(first.Bytes, retry.Bytes) {
				t.Fatalf("exact retry changed completion: %v", err)
			}
			after, err := reopened.RouteGateStatus()
			if err != nil || after != before {
				t.Fatalf("stale command mutated gate: before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func TestRouteGateApplySettlementReopenAndExactRetry(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	prototype := topologyCommandValue(fixture.binding, 1)
	_, _, epoch := applySessionOpen(t, fixture.machine, 2, prototype)

	identity := routegate.Identity(sha256.Sum256([]byte("move/shard-7/to-member-9")))
	binding := routegate.Binding(sha256.Sum256([]byte("catalog-op=71;fence=42")))
	gateBytes, err := routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 1,
		Identity: identity, Binding: binding,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := topologyCommandValue(fixture.binding, 1)
	request.Kind = replication.CommandRouteGate
	request.ClientEpoch = epoch
	request.Batches = nil
	request.RouteGate = gateBytes
	request.Fingerprint = sha256.Sum256([]byte("route-gate/begin-exclusive/move-shard-7"))
	encoded := encodeCommand(t, request)
	if err := fixture.machine.AdmitCommand(encoded); err != nil {
		t.Fatalf("AdmitCommand: %v", err)
	}
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), encoded)
	if err != nil || publication.Applied != 3 {
		t.Fatalf("ApplyNormal = %+v, %v", publication, err)
	}

	first, err := fixture.machine.LookupCompletion(encoded)
	if err != nil || first.AppliedSequence != 3 {
		t.Fatalf("LookupCompletion = %+v, %v", first, err)
	}
	completion, err := replication.OpenCompletion(first.Bytes)
	if err != nil || completion.ResultFormat != ResultFormatRouteGate ||
		completion.ResultCode != ResultRouteGate {
		t.Fatalf("completion = %+v, %v", completion, err)
	}
	outcome, err := routegate.OpenOutcome(completion.InlineResult)
	if err != nil || outcome.Reason != routegate.ReasonDrainAcquired || !outcome.Mutated ||
		outcome.Status.Drain.State != routegate.DrainActive || outcome.Status.Drain.Identity != identity ||
		outcome.Status.Drain.Binding != binding || outcome.Status.Epoch != 1 {
		t.Fatalf("outcome = %+v, %v", outcome, err)
	}
	status, err := fixture.machine.RouteGateStatus()
	if err != nil || status != outcome.Status {
		t.Fatalf("status = %+v, %v", status, err)
	}
	readSnapshot, err := fixture.machine.Snapshot("docs")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	var artifact bytes.Buffer
	manifest, err := WriteSnapshotArtifact(&artifact, readSnapshot, SnapshotArtifactOptions{})
	if err != nil {
		t.Fatalf("WriteSnapshotArtifact: %v", err)
	}
	base, err := BuildSnapshotBase(manifest, fixture.bootstrap)
	if err != nil {
		t.Fatalf("BuildSnapshotBase with retained route-gate rows: %v", err)
	}
	if _, err := OpenSnapshotBase(base); err != nil {
		t.Fatalf("OpenSnapshotBase with retained route-gate rows: %v", err)
	}
	if err = readSnapshot.Close(); err != nil {
		t.Fatal(err)
	}
	stageRoot := t.TempDir()
	system := systemTargetOf(createTargetAt(t, stageRoot, "system", durable.Options{}).Collection)
	user := createTargetAt(t, stageRoot, "user", durable.Options{})
	stage, err := NewSnapshotArtifactStage(manifest, system, user, nil)
	if err != nil {
		t.Fatalf("stage with retained route-gate rows: %v", err)
	}
	if _, err := stage.Receive(bytes.NewReader(artifact.Bytes()), func([]byte) error { return nil }); err != nil {
		t.Fatalf("receive route-gate artifact: %v", err)
	}
	stageLog, err := durable.NewTxnLog(stageRoot, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stageLog.Close() })
	staged, err := stage.OpenCandidate(fixture.bootstrap, stageLog, machineOptionsFor(user))
	if err != nil {
		t.Fatalf("reopen staged route-gate state: %v", err)
	}
	if status, err := staged.RouteGateStatus(); err != nil || status != outcome.Status {
		t.Fatalf("staged gate status=%+v err=%v", status, err)
	}
	var headRows, pinRows, resultRows int
	if _, err = VerifySnapshotArtifact(bytes.NewReader(artifact.Bytes()), SnapshotArtifactCallbacks{
		Row: func(collection SnapshotArtifactCollection, key, _ []byte) error {
			if collection != SnapshotArtifactSystem || len(key) == 0 {
				return nil
			}
			switch key[0] {
			case routeGateHeadPrefix:
				headRows++
			case routeGatePinPrefix:
				pinRows++
			case routeGateResultPrefix:
				resultRows++
			}
			return nil
		},
	}); err != nil || headRows != 1 || pinRows != 0 || resultRows != 1 {
		t.Fatalf("route-gate artifact rows = %d/%d/%d, %v", headRows, pinRows, resultRows, err)
	}

	reopened, err := Open(
		fixture.binding, fixture.bootstrap, fixture.system,
		UserCollection{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options,
	)
	if err != nil {
		t.Fatalf("Open after route-gate apply: %v", err)
	}
	reopenedStatus, err := reopened.RouteGateStatus()
	if err != nil || reopenedStatus != outcome.Status {
		t.Fatalf("reopened status = %+v, %v", reopenedStatus, err)
	}
	publication, err = reopened.ApplyNormal(normalMeta(4), encoded)
	if err != nil || publication.Applied != 4 {
		t.Fatalf("exact retry apply = %+v, %v", publication, err)
	}
	retry, err := reopened.LookupCompletion(encoded)
	if err != nil || retry.AppliedSequence != 3 || !bytes.Equal(retry.Bytes, first.Bytes) {
		t.Fatalf("exact retry settlement = %+v, %v", retry, err)
	}
	finalStatus, err := reopened.RouteGateStatus()
	if err != nil || finalStatus != outcome.Status {
		t.Fatalf("retry mutated reopened gate = %+v, %v", finalStatus, err)
	}
}

func TestRouteGateRequiresTopologyAuthority(t *testing.T) {
	drain := topologyCommandValue(testBinding(), 1)
	drain.Kind = replication.CommandRouteGate
	drain.Batches = nil
	drain.RouteGate, _ = routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 1,
		Identity: routegate.Identity(sha256.Sum256([]byte("drain"))),
		Binding:  routegate.Binding(sha256.Sum256([]byte("topology-plan"))),
	})
	if _, err := replication.AppendCommand(nil, drain); err != nil {
		t.Fatalf("topology-authority exclusive drain: %v", err)
	}
	for _, class := range []replication.CommandAuthorityClass{
		replication.CommandAuthorityData, replication.CommandAuthorityMembershipStableData,
	} {
		drain.AuthorityClass = class
		if _, err := replication.AppendCommand(nil, drain); err == nil {
			t.Fatalf("authority class %d acquired an exclusive topology drain", class)
		}
	}
}

func TestRouteGateIsASingletonPhysicalApplyBoundary(t *testing.T) {
	fixture := newNormalBatchFixture(t, 8, 8)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	prototype := topologyCommandValue(fixture.binding, 1)
	_, _, epoch := applySessionOpen(t, fixture.machine, 2, prototype)
	gateBytes, _ := routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 1,
		Identity: routegate.Identity(sha256.Sum256([]byte("batch-boundary"))),
		Binding:  routegate.Binding(sha256.Sum256([]byte("batch-binding"))),
	})
	command := topologyCommandValue(fixture.binding, 1)
	command.Kind, command.Batches, command.RouteGate = replication.CommandRouteGate, nil, gateBytes
	command.ClientEpoch = epoch
	encoded := encodeCommand(t, command)
	entries := []raftmodel.NormalApply{{Meta: normalMeta(3), Data: encoded}}
	witnesses := make([][32]byte, 1)
	applied, publication, err := fixture.machine.ApplyNormalBatch(entries, witnesses)
	if err != nil || applied != 0 || publication != (raftmodel.Publication{}) {
		t.Fatalf("ApplyNormalBatch = %d, %+v, %v", applied, publication, err)
	}
	publication, err = fixture.machine.ApplyNormal(entries[0].Meta, entries[0].Data)
	if err != nil || publication.Applied != 3 {
		t.Fatalf("singleton fallback = %+v, %v", publication, err)
	}
}

// topologyCommandValue is commandValue under topology authority, the only
// authority that may carry a route-gate command.
func topologyCommandValue(binding Binding, sequence uint64) replication.Command {
	command := commandValue(binding, sequence)
	command.AuthorityClass = replication.CommandAuthorityTopology
	return command
}

func TestRouteGateExclusiveDrainConflictReleaseAndCompaction(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	topology := topologyCommandValue(fixture.binding, 1)
	_, _, epoch := applySessionOpen(t, fixture.machine, 2, topology)
	drainIdentity := routegate.Identity(sha256.Sum256([]byte("move/shard-7/to-member-9")))
	drainBinding := routegate.Binding(sha256.Sum256([]byte("catalog-op=71;fence=42")))
	changedPlan := routegate.Binding(sha256.Sum256([]byte("catalog-op=72;fence=43")))
	step := func(index, sequence uint64, gate routegate.Command, want routegate.Reason) {
		t.Helper()
		command := topologyCommandValue(fixture.binding, sequence)
		command.ClientEpoch = epoch
		applyRouteGateAndReason(t, fixture.machine, index, command, gate, want)
	}
	step(3, 1, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 1,
		Identity: drainIdentity, Binding: drainBinding,
	}, routegate.ReasonDrainAcquired)
	step(4, 2, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 1,
		Identity: drainIdentity, Binding: changedPlan,
	}, routegate.ReasonIdentityConflict)
	step(5, 3, routegate.Command{Operation: routegate.OperationCompactReleased, Epoch: 1},
		routegate.ReasonDrainBusy)
	step(6, 4, routegate.Command{
		Operation: routegate.OperationReleaseExclusive, Epoch: 1,
		Identity: drainIdentity, Binding: drainBinding,
	}, routegate.ReasonDrainReleased)
	status, err := fixture.machine.RouteGateStatus()
	if err != nil || status.Epoch != 2 || status.Drain.State != routegate.DrainReleased {
		t.Fatalf("released drain status = %+v, %v", status, err)
	}
	step(7, 5, routegate.Command{Operation: routegate.OperationCompactReleased, Epoch: 2},
		routegate.ReasonCompacted)
	status, err = fixture.machine.RouteGateStatus()
	if err != nil || status.Epoch != 3 || status.Drain != (routegate.DrainRecord{}) ||
		status.RetainedRecords != 0 {
		t.Fatalf("compacted status = %+v, %v", status, err)
	}
}

func applyRouteGateAndReason(
	t testing.TB,
	machine *Machine,
	index uint64,
	outer replication.Command,
	gate routegate.Command,
	want routegate.Reason,
) {
	t.Helper()
	gateBytes, err := routegate.AppendCommand(nil, gate)
	if err != nil {
		t.Fatal(err)
	}
	outer.Kind, outer.Batches, outer.RouteGate = replication.CommandRouteGate, nil, gateBytes
	outer.Fingerprint = sha256.Sum256(append([]byte("route-gate/"), gateBytes...))
	encoded := encodeCommand(t, outer)
	publication, err := machine.ApplyNormal(normalMeta(index), encoded)
	if err != nil || publication.Applied != index {
		t.Fatalf("ApplyNormal(%d) = %+v, %v", index, publication, err)
	}
	lookup, err := machine.LookupCompletion(encoded)
	if err != nil {
		t.Fatalf("LookupCompletion(%d): %v", index, err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || completion.ResultFormat != ResultFormatRouteGate {
		t.Fatalf("OpenCompletion(%d) = %+v, %v", index, completion, err)
	}
	outcome, err := routegate.OpenOutcome(completion.InlineResult)
	if err != nil || outcome.Reason != want {
		t.Fatalf("route-gate outcome(%d) = %+v, %v, want %d", index, outcome, err, want)
	}
}

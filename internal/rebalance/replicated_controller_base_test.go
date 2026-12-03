package rebalance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// ownedMoveWorld scripts the durable effects of one owned replica move after
// its target has installed the snapshot base. Each executed action advances
// the authorities it changes; awaits are already satisfied. The certificate is
// served only while the target's WAL base is still the move's base.
type ownedMoveWorld struct {
	t           testing.TB
	plan        *Plan
	source      *gateway.Snapshot
	pre, post   *gateway.Snapshot
	preReceipt  gateway.GroupPublicationReceipt
	postReceipt gateway.GroupPublicationReceipt
	stage       int
	certificate bool
	journal     *crashingMoveJournal
}

const (
	ownedStagePromote = iota
	ownedStageOwnership
	ownedStagePublish
	ownedStageRemove
	ownedStageRefresh
	ownedStageRetire
	ownedStageRetired
)

func (world *ownedMoveWorld) ObserveReplicaMove(
	context.Context, OperationID, gateway.ReplicatedOperationRecord, *Plan,
) (ReplicatedMoveCut, error) {
	plan := world.plan
	applied := uint64(50 + world.stage)
	conf, replicaSet := plan.learnerConf, plan.baseState.ReplicaSetVersion
	switch {
	case world.stage >= ownedStageRefresh:
		conf, replicaSet = plan.removedConf, 41
	case world.stage >= ownedStageOwnership:
		conf, replicaSet = plan.voterConf, 31
	}
	target := plan.baseState
	target.Applied, target.ConfState, target.ReplicaSetVersion = applied, conf, replicaSet
	if world.stage >= ownedStagePublish {
		target.Binding.OwnershipEpoch++
		target.Binding.RoutingVersion++
		target.Binding.RouteGeneration++
	}
	cut := ReplicatedMoveCut{Observation: Observation{
		Catalog: world.pre, Publication: raftmodel.Publication{Applied: applied, ReplicaSetVersion: replicaSet, ConfState: conf},
		LeaderStatus: leaderStatus(plan.SnapshotSourceMember(), applied), TargetState: target,
		TargetStatus:   raftMemberStatus(plan.TargetMember(), applied),
		TargetProgress: raftmodel.MemberProgress{Match: applied, Next: applied + 1, RecentActive: true, Learner: world.stage == ownedStagePromote},
		ProgressFound:  true,
	}}
	switch {
	case world.stage < ownedStageRemove:
		cut.Catalog = world.source
	case world.stage < ownedStageRetire:
		cut.TransitionReceipt, cut.TransitionReceiptFound = world.preReceipt, true
		cut.DrainedCatalogGeneration = world.pre.Generation()
	default:
		cut.Catalog = world.post
		cut.TransitionReceipt, cut.TransitionReceiptFound = world.postReceipt, true
		cut.DrainedCatalogGeneration = world.post.Generation()
		cut.RetiringReplicaRetired = world.stage == ownedStageRetired
	}
	if world.certificate {
		cut.SnapshotBase = &replicatedstate.SnapshotBaseCertificate{
			Manifest: replicatedstate.SnapshotArtifactManifest{State: plan.baseState}, Digest: plan.baseDigest,
		}
	}
	return cut, nil
}

var ownedStageAction = map[int]ActionKind{
	ownedStagePromote: ActionPromoteVoter, ownedStageOwnership: ActionAdvanceOwnership,
	ownedStagePublish: ActionPublishCatalog, ownedStageRemove: ActionRemoveSource,
	ownedStageRefresh: ActionRefreshCatalogFence, ownedStageRetire: ActionRetireSource,
}

func (world *ownedMoveWorld) ExecuteReplicaMove(
	_ context.Context, _ OperationID, plan *Plan, execution ReplicatedMoveExecution,
) error {
	if !plan.SnapshotBaseBound() || execution.SnapshotBaseDigest != world.plan.baseDigest {
		return fmt.Errorf("executed %s without the move's snapshot base", execution.Action.Kind)
	}
	if ownedStageAction[world.stage] != execution.Action.Kind {
		return fmt.Errorf("stage %d executed %s", world.stage, execution.Action.Kind)
	}
	world.stage++
	return nil
}

func TestReplicaMoveRecordedBaseIsCanonical(t *testing.T) {
	world, record := newOwnedMoveWorld(t)
	base, err := appendReplicaMoveBase(nil, world.plan)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := world.ObserveReplicaMove(t.Context(), world.plan.OperationID(), record, nil)
	if err != nil {
		t.Fatal(err)
	}
	cut.SnapshotBase = nil
	record.MoveBase = base
	plan, err := OpenReplicaMoveRecord(record, cut.Catalog, cut.Publication, nil)
	if err != nil || !plan.SnapshotBaseBound() || plan.baseDigest != world.plan.baseDigest {
		t.Fatalf("recorded base did not bind the move: %v", err)
	}
	if rebound, err := appendReplicaMoveBase(nil, plan); err != nil || !bytes.Equal(rebound, base) {
		t.Fatalf("recorded base state changed through recovery: %v", err)
	}
	for name, damaged := range map[string][]byte{
		"digest-only": base[:32], "zero-digest": append(make([]byte, 32), base[32:]...),
		"truncated-state": base[:len(base)-1], "trailing-byte": append(append([]byte(nil), base...), 0),
	} {
		record.MoveBase = damaged
		if _, err := OpenReplicaMoveRecord(record, cut.Catalog, cut.Publication, nil); !errors.Is(err, ErrPlanIntent) {
			t.Fatalf("%s recorded base accepted: %v", name, err)
		}
	}
}

// crashingMoveJournal stops the controller after one chosen durable write:
// the write commits, and the controller process dies before using it.
type crashingMoveJournal struct {
	memoryMoveJournal
	writes  int
	crashAt int
	onCrash func()
}

var errControllerCrash = errors.New("controller crashed after a durable journal write")

func (journal *crashingMoveJournal) PublishOperation(
	ctx context.Context, expected uint64, record gateway.ReplicatedOperationRecord,
) error {
	if err := journal.memoryMoveJournal.PublishOperation(ctx, expected, record); err != nil {
		return err
	}
	journal.writes++
	if journal.writes == journal.crashAt {
		journal.onCrash()
		return errControllerCrash
	}
	return nil
}

func newOwnedMoveWorld(t testing.TB) (*ownedMoveWorld, gateway.ReplicatedOperationRecord) {
	t.Helper()
	initial, observer := ownedControllerTestPlan(t)
	intent := mustOwnedControllerIntent(t, initial)
	plan := bindMoveTestPlan(initial)
	if _, err := replicatedstate.AppendState(nil, plan.baseState); err != nil {
		t.Fatalf("base state fixture: %v", err)
	}
	source := advanceOwnedTestHead(t, observer.cut.Catalog, 19)
	command := plan.transition.SourceDescriptor.Command
	command.ReplicaSetVersion = 40
	command.OwnershipEpoch++
	command.RoutingVersion++
	command.RouteGeneration++
	pre, err := plan.CatalogSnapshotAtHead(source, gateway.TransitionPhasePreRemove, plan.transition.Replacement, command)
	if err != nil {
		t.Fatal(err)
	}
	command.ReplicaSetVersion++
	post, err := plan.CatalogSnapshotAtHead(pre, gateway.TransitionPhasePostRemove, plan.transition.Replacement, command)
	if err != nil {
		t.Fatal(err)
	}
	receipt := func(phase gateway.TransitionPhase, before, after *gateway.Snapshot) gateway.GroupPublicationReceipt {
		previous, next := before.ReplicatedShardDescriptors()[0], after.ReplicatedShardDescriptors()[0]
		receipt := gateway.GroupPublicationReceipt{
			Key: plan.transition.Key, Phase: phase,
			PredecessorHeadGeneration: before.Generation(), PredecessorHeadDigest: [32]byte{1},
			PredecessorGroupGeneration: previous.Command.RouteGeneration, PredecessorGroupHeadDigest: [32]byte{2},
			PredecessorGroupDigest:  gateway.DigestReplicatedShardDescriptor(previous),
			PredecessorRosterDigest: gateway.DigestReplicaRoster(previous.Replicas),
			PredecessorRouteDigest:  gateway.DigestRouteFor(before, plan.request.Distribution, plan.request.Shard),
			CommittedHeadGeneration: after.Generation(), CommittedHeadDigest: [32]byte{3},
			CommittedGroupGeneration:     next.Command.RouteGeneration,
			CommittedGroupDigest:         gateway.DigestReplicatedShardDescriptor(next),
			CommittedRosterDigest:        gateway.DigestReplicaRoster(next.Replicas),
			CommittedRouteDigest:         gateway.DigestRouteFor(after, plan.request.Distribution, plan.request.Shard),
			CommittedCommandFenceDigest:  gateway.DigestCommandFence(next.Command),
			CommittedDistributionVersion: plan.transition.TargetDistributionVersion,
			SourceRouteDigest:            plan.transition.SourceRouteDigest, SourceRosterDigest: plan.transition.SourceRosterDigest,
		}
		if !receipt.Valid() {
			t.Fatalf("invalid phase %d receipt fixture", phase)
		}
		return receipt
	}
	world := &ownedMoveWorld{t: t, plan: plan, source: source, pre: pre, post: post,
		preReceipt:  receipt(gateway.TransitionPhasePreRemove, source, pre),
		postReceipt: receipt(gateway.TransitionPhasePostRemove, pre, post), certificate: true}
	// The controller has just bootstrapped the target: the journal holds the
	// applied snapshot step, whose witness predates the bound base.
	learner := ReplicatedMoveCut{Observation: Observation{
		Catalog: source, Publication: raftmodel.Publication{Applied: 7, ReplicaSetVersion: 6, ConfState: plan.learnerConf},
		LeaderStatus: leaderStatus(plan.SnapshotSourceMember(), 7),
	}}
	action := Action{Kind: ActionCreateSnapshotBase, Member: plan.SnapshotSourceMember()}
	record := newReplicaMoveRecord(plan.OperationID(), source.Generation(), intent, initial, learner, action)
	record.State, record.Revision = gateway.ReplicatedOperationRunning, 3
	record.Cursor, record.Proof = replicaMoveActionWitness(plan.OperationID(), record.IntentDigest, initial, learner, action, replicaMoveCursorApplied)
	return world, record
}

// TestReplicatedMoveRecoversAfterTargetReplacesSnapshotBase crashes the
// controller after every durable journal write of a bound move. While it is
// down, the target takes a checkpoint, so no replica serves the move's
// snapshot-base certificate any more. A restarted controller must still
// finish the move from durable state.
func TestReplicatedMoveRecoversAfterTargetReplacesSnapshotBase(t *testing.T) {
	run := func(t *testing.T, crashAt int) (writes int) {
		world, record := newOwnedMoveWorld(t)
		journal := &crashingMoveJournal{memoryMoveJournal: memoryMoveJournal{record: record, present: true}, crashAt: crashAt}
		journal.onCrash = func() { world.certificate = false }
		operation := world.plan.OperationID()
		for pass := 0; journal.present; pass++ {
			if pass == 64 {
				t.Fatalf("move did not complete: stage=%d record=%+v", world.stage, journal.record)
			}
			// Every pass is a fresh controller: nothing survives but the journal.
			_, err := ExecuteReplicatedMoveStep(t.Context(), operation, nil, journal, world, world)
			if err != nil && !errors.Is(err, errControllerCrash) {
				t.Fatalf("crash after write %d: pass %d at stage %d: %v", crashAt, pass, world.stage, err)
			}
		}
		if world.stage != ownedStageRetired {
			t.Fatalf("journal deleted at stage %d", world.stage)
		}
		return journal.writes
	}
	writes := run(t, 0)
	for crashAt := 1; crashAt <= writes; crashAt++ {
		t.Run(fmt.Sprintf("crash-after-write-%d", crashAt), func(t *testing.T) { run(t, crashAt) })
	}
}

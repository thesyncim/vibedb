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
	// installed is false until the snapshot step bootstraps the target.
	// checkpointInStep makes the target checkpoint the installed base away
	// before the controller observes it again.
	installed        bool
	checkpointInStep bool
	// loseSnapshotReply makes the bootstrap complete on the target while
	// its reply to the controller is lost.
	loseSnapshotReply bool
	// recertified makes the target report a later certified base of its
	// own state, as a restart that replays its checkpoint does.
	recertified bool
}

var errSnapshotReplyLost = errors.New("snapshot bootstrap reply lost after the target installed the base")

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
	target.SnapshotBaseDigest = plan.baseDigest
	if world.recertified {
		target.SnapshotBaseDigest[0] ^= 0xff
	}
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
	if !world.installed {
		// Before its bootstrap the target has no state and serves nothing.
		cut.TargetState, cut.TargetStatus = replicatedstate.State{}, raftMemberStatus(0, 0)
		cut.TargetProgress, cut.ProgressFound = raftmodel.MemberProgress{}, false
		return cut, nil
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
	if execution.Action.Kind == ActionCreateSnapshotBase {
		if plan.SnapshotBaseBound() || world.stage != ownedStagePromote {
			return fmt.Errorf("snapshot step at stage %d with a bound plan %t", world.stage, plan.SnapshotBaseBound())
		}
		// The bootstrap is idempotent: a retry of the same step finds the
		// target installed and changes nothing.
		if !world.installed {
			world.installed, world.certificate = true, !world.checkpointInStep
			if world.loseSnapshotReply {
				return errSnapshotReplyLost
			}
		}
		return nil
	}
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
	onWrite func(int)
}

var errControllerCrash = errors.New("controller crashed after a durable journal write")

func (journal *crashingMoveJournal) PublishOperation(
	ctx context.Context, expected uint64, record gateway.ReplicatedOperationRecord,
) error {
	if ActionKind(record.Cursor[0]) == ActionCreateSnapshotBase && record.Cursor[3] == replicaMoveCursorApplied &&
		len(record.MoveBase) == 0 {
		// Once acknowledged, nothing but this record would hold the base.
		return fmt.Errorf("snapshot step acknowledged without its base at revision %d", record.Revision)
	}
	if err := journal.memoryMoveJournal.PublishOperation(ctx, expected, record); err != nil {
		return err
	}
	journal.writes++
	if journal.onWrite != nil {
		journal.onWrite(journal.writes)
	}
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
		postReceipt: receipt(gateway.TransitionPhasePostRemove, pre, post), certificate: true, installed: true}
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

// newSnapshotStepMoveWorld starts the owned move one step earlier than
// newOwnedMoveWorld: the target is a learner, the snapshot step is planned,
// and nothing has bootstrapped the target yet.
func newSnapshotStepMoveWorld(t testing.TB) (*ownedMoveWorld, gateway.ReplicatedOperationRecord) {
	t.Helper()
	world, _ := newOwnedMoveWorld(t)
	world.installed, world.certificate = false, false
	initial, _ := ownedControllerTestPlan(t)
	intent := mustOwnedControllerIntent(t, initial)
	cut, err := world.ObserveReplicaMove(t.Context(), initial.OperationID(), gateway.ReplicatedOperationRecord{}, initial)
	if err != nil {
		t.Fatal(err)
	}
	action, err := Reconcile(initial, cut.Observation)
	if err != nil || action.Kind != ActionCreateSnapshotBase {
		t.Fatalf("snapshot-step fixture derives %+v: %v", action, err)
	}
	return world, newReplicaMoveRecord(initial.OperationID(), world.source.Generation(), intent, initial, cut, action)
}

// TestReplicatedMoveRecordsBaseWithSnapshotStep runs an owned move from its
// snapshot step to completion. The target checkpoints, replacing the
// certificate it serves, after any journal write; the controller crashes after
// any journal write. The journal refuses every revision that acknowledges the
// snapshot step without the base, so the base is durable in the move record
// no later than the step that creates it completes. A target that replaces
// the base inside the step itself, before the controller observes it, leaves
// the step unacknowledged with ErrReplicaMoveBaseUnavailable: no replica
// serves the base and no durable record holds it.
func TestReplicatedMoveRecordsBaseWithSnapshotStep(t *testing.T) {
	run := func(t *testing.T, checkpointAfter, crashAt int, loseReply bool) (writes int) {
		world, record := newSnapshotStepMoveWorld(t)
		world.loseSnapshotReply = loseReply
		journal := &crashingMoveJournal{memoryMoveJournal: memoryMoveJournal{record: record, present: true}, crashAt: crashAt}
		journal.onCrash = func() {}
		journal.onWrite = func(write int) {
			if write == checkpointAfter && world.installed {
				world.certificate = false
			}
		}
		operation := world.plan.OperationID()
		for pass := 0; journal.present; pass++ {
			if pass == 64 {
				t.Fatalf("move did not complete: stage=%d record=%+v", world.stage, journal.record)
			}
			_, err := ExecuteReplicatedMoveStep(t.Context(), operation, nil, journal, world, world)
			if err != nil && !errors.Is(err, errControllerCrash) && !errors.Is(err, errSnapshotReplyLost) {
				t.Fatalf("checkpoint after write %d, crash after write %d: pass %d at stage %d: %v",
					checkpointAfter, crashAt, pass, world.stage, err)
			}
		}
		if world.stage != ownedStageRetired {
			t.Fatalf("journal deleted at stage %d", world.stage)
		}
		return journal.writes
	}
	for _, loseReply := range []bool{false, true} {
		writes := run(t, 0, 0, loseReply)
		for checkpointAfter := 0; checkpointAfter <= writes; checkpointAfter++ {
			for crashAt := 0; crashAt <= writes; crashAt++ {
				t.Run(fmt.Sprintf("lost-reply-%t/checkpoint-after-write-%d/crash-after-write-%d", loseReply, checkpointAfter, crashAt), func(t *testing.T) {
					run(t, checkpointAfter, crashAt, loseReply)
				})
			}
		}
	}

	t.Run("checkpoint-inside-snapshot-step", func(t *testing.T) {
		world, record := newSnapshotStepMoveWorld(t)
		world.checkpointInStep = true
		journal := &crashingMoveJournal{memoryMoveJournal: memoryMoveJournal{record: record, present: true}}
		for pass := 0; pass < 4; pass++ {
			action, err := ExecuteReplicatedMoveStep(t.Context(), world.plan.OperationID(), nil, journal, world, world)
			if !errors.Is(err, ErrReplicaMoveBaseUnavailable) || !errors.Is(err, ErrReplicaMoveBaseReplaced) ||
				action.Kind != ActionCreateSnapshotBase {
				t.Fatalf("pass %d: action=%+v err=%v, want ErrReplicaMoveBaseReplaced", pass, action, err)
			}
			if journal.record.Cursor[3] != replicaMoveCursorExecuting || len(journal.record.MoveBase) != 0 {
				t.Fatalf("pass %d: unbound snapshot step left cursor %v base %d bytes", pass, journal.record.Cursor, len(journal.record.MoveBase))
			}
		}
	})
}

// TestReplicatedMoveSurvivesTargetRecertifyingItsBase: once the record holds
// the move's base, the target may replace its installed-base digest (a
// restart that replays a later checkpoint through InstallSnapshot does) and
// serve no certificate of the original. The move still completes: after the
// base is recorded, the record, not the target's current digest, proves the
// install. Before that, the digest alone is the proof, so a target that
// reports another base is still awaited.
func TestReplicatedMoveSurvivesTargetRecertifyingItsBase(t *testing.T) {
	world, record := newSnapshotStepMoveWorld(t)
	journal := &crashingMoveJournal{memoryMoveJournal: memoryMoveJournal{record: record, present: true}}
	journal.onWrite = func(int) {
		if len(journal.record.MoveBase) != 0 {
			world.recertified, world.certificate = true, false
		}
	}
	operation := world.plan.OperationID()
	for pass := 0; journal.present; pass++ {
		if pass == 64 {
			t.Fatalf("move did not complete: stage=%d record=%+v", world.stage, journal.record)
		}
		if _, err := ExecuteReplicatedMoveStep(t.Context(), operation, nil, journal, world, world); err != nil {
			t.Fatalf("pass %d at stage %d: %v", pass, world.stage, err)
		}
	}
	if world.stage != ownedStageRetired || !world.recertified {
		t.Fatalf("journal deleted at stage %d recertified=%t", world.stage, world.recertified)
	}

	unrecorded := bindMoveTestPlan(world.plan)
	unrecorded.baseRecorded = false
	state := unrecorded.baseState
	state.SnapshotBaseDigest = unrecorded.baseDigest
	if !unrecorded.snapshotInstalled(state) {
		t.Fatal("installed base digest not accepted")
	}
	state.SnapshotBaseDigest[0] ^= 0xff
	if unrecorded.snapshotInstalled(state) {
		t.Fatal("unrecorded base accepted a target reporting another base")
	}
	recorded := *unrecorded
	recorded.baseRecorded = true
	if !recorded.snapshotInstalled(state) {
		t.Fatal("recorded base refused a target that re-certified its state")
	}
	state.SnapshotBaseDigest = [32]byte{}
	if recorded.snapshotInstalled(state) {
		t.Fatal("recorded base accepted a target with no installed base")
	}
	// The record replaces only the digest comparison: a target behind the
	// base, or under another group binding, is still not installed.
	state.SnapshotBaseDigest = [32]byte{1}
	if !recorded.snapshotInstalled(state) {
		t.Fatal("recorded base refused a target at the base under another digest")
	}
	behind := state
	behind.Applied = recorded.baseState.Applied - 1
	if recorded.baseState.Applied == 0 || recorded.snapshotInstalled(behind) {
		t.Fatalf("recorded base at applied %d accepted a target behind it", recorded.baseState.Applied)
	}
	foreign := state
	foreign.Binding.AllocationGeneration++
	if recorded.snapshotInstalled(foreign) {
		t.Fatal("recorded base accepted a target under another allocation generation")
	}
}

type baseReplacementMoveWorld struct {
	*ownedMoveWorld
	appliedBoost uint64
	proofs       [][32]byte
	replacements int
}

func (w *baseReplacementMoveWorld) ObserveReplicaMove(
	ctx context.Context, op OperationID, record gateway.ReplicatedOperationRecord, initial *Plan,
) (ReplicatedMoveCut, error) {
	cut, err := w.ownedMoveWorld.ObserveReplicaMove(ctx, op, record, initial)
	if err != nil {
		return cut, err
	}
	if w.appliedBoost != 0 && w.stage == ownedStagePromote {
		cut.Publication.Applied += w.appliedBoost
		if cut.TargetStatus.MemberID != 0 {
			cut.TargetState.Applied += w.appliedBoost
			cut.TargetStatus.Applied += w.appliedBoost
			cut.TargetProgress.Match += w.appliedBoost
			cut.TargetProgress.Next += w.appliedBoost
		}
	}
	return cut, nil
}

func (w *baseReplacementMoveWorld) ExecuteReplicaMove(
	ctx context.Context, op OperationID, plan *Plan, execution ReplicatedMoveExecution,
) error {
	if execution.Action.Kind == ActionCreateSnapshotBase {
		w.proofs = append(w.proofs, execution.Proof)
		if execution.BaseReplacement {
			w.replacements++
			// Target re-installs a fresh snapshot base and now serves its certificate.
			w.installed = true
			w.certificate = !w.checkpointInStep
			return nil
		}
	}
	return w.ownedMoveWorld.ExecuteReplicaMove(ctx, op, plan, execution)
}

func TestReplicatedMoveRecoversFromBaseReplacementOnRetry(t *testing.T) {
	for _, tc := range []struct {
		name           string
		advanceApplied uint64
		wantNewProof   bool
	}{
		{name: "advanced_applied_reissues_fresh_witness", advanceApplied: 5, wantNewProof: true},
		{name: "same_applied_signals_base_replacement", advanceApplied: 0, wantNewProof: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseWorld, record := newSnapshotStepMoveWorld(t)
			baseWorld.checkpointInStep = true
			world := &baseReplacementMoveWorld{ownedMoveWorld: baseWorld}
			journal := &crashingMoveJournal{memoryMoveJournal: memoryMoveJournal{record: record, present: true}}
			op := baseWorld.plan.OperationID()

			// Pass 1: target checkpoints away the snapshot base before binding -> ErrReplicaMoveBaseReplaced.
			action, err := ExecuteReplicatedMoveStep(t.Context(), op, nil, journal, world, world)
			if !errors.Is(err, ErrReplicaMoveBaseReplaced) || action.Kind != ActionCreateSnapshotBase {
				t.Fatalf("pass 1: action=%+v err=%v, want ErrReplicaMoveBaseReplaced", action, err)
			}
			if len(journal.record.MoveBase) != 0 {
				t.Fatal("pass 1 must not persist MoveBase when binding failed")
			}

			// Now the checkpoint storm subsides (and optionally applied index advances).
			world.checkpointInStep = false
			world.appliedBoost = tc.advanceApplied

			// Retry must cleanly re-dispatch ActionCreateSnapshotBase, bind the fresh base,
			// and drive the move all the way to completion instead of stranding!
			for pass := 2; journal.present; pass++ {
				if pass > 32 {
					t.Fatalf("move stranded after base replacement: stage=%d record=%+v", world.stage, journal.record)
				}
				if _, stepErr := ExecuteReplicatedMoveStep(t.Context(), op, nil, journal, world, world); stepErr != nil {
					t.Fatalf("pass %d at stage %d: %v", pass, world.stage, stepErr)
				}
			}
			if world.stage != ownedStageRetired {
				t.Fatalf("final stage = %d, want ownedStageRetired", world.stage)
			}
			if world.replacements != 1 {
				t.Fatalf("BaseReplacement dispatches = %d, want 1", world.replacements)
			}
			if len(world.proofs) != 2 {
				t.Fatalf("snapshot dispatches = %d, want 2", len(world.proofs))
			}
			if tc.wantNewProof && world.proofs[0] == world.proofs[1] {
				t.Fatalf("expected fresh execution Proof on base replacement retry, got identical %x", world.proofs[0][:8])
			}
		})
	}
}

func TestOwnedPlannedCatalogHeadAdvance(t *testing.T) {
	for _, stage := range []int{ownedStagePublish, ownedStageRefresh} {
		kind := ownedStageAction[stage]
		t.Run(kind.String(), func(t *testing.T) {
			world, initial := newOwnedMoveWorld(t)
			world.stage = stage
			plan := world.plan
			op := plan.OperationID()
			cut, err := world.ObserveReplicaMove(t.Context(), op, initial, plan)
			if err != nil {
				t.Fatal(err)
			}
			head := cut.Catalog.Generation()
			action, err := Reconcile(plan, cut.Observation)
			if err != nil || action.Kind != kind || action.CatalogGeneration != head+1 {
				t.Fatalf("fixture %+v %v", action, err)
			}
			record := newReplicaMoveRecord(op, head, initial.Intent, plan, cut, action)
			record.MoveBase, err = appendReplicaMoveBase(nil, plan)
			if err != nil {
				t.Fatal(err)
			}
			cut.Catalog = advanceOwnedTestHead(t, cut.Catalog, head+2)
			journal := &memoryMoveJournal{record: record, present: true}
			executor := &moveActionExecutor{journal: journal}
			observer := &fixedMoveObserver{cut: cut}
			// A valid proof over a skipped generation is still the wrong plan.
			invalid := record
			invalid.Cursor[2]++
			invalid.Proof = replicaMoveActionProof(op, invalid.IntentDigest, plan.baseDigest, invalid.Cursor)
			journal.record = invalid
			if _, err := ExecuteReplicatedMoveStep(t.Context(), op, nil, journal, observer, executor); !errors.Is(err, ErrReplicatedMove) || len(executor.calls) != 0 {
				t.Fatalf("skipped generation dispatched: %v %v", executor.calls, err)
			}
			journal.record = record
			got, err := ExecuteReplicatedMoveStep(t.Context(), op, nil, journal, observer, executor)
			if err != nil || got.Kind != kind || got.CatalogGeneration != head+3 || len(executor.calls) != 1 || journal.record.IntentDigest != record.IntentDigest {
				t.Fatalf("replan %+v calls %v err %v", got, executor.calls, err)
			}
		})
	}
}

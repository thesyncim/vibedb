package splitcontroller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

// releaseSplitHarness runs real controller splits of one root shard. Every
// split's completion is checked by runFullControllerSplit against the
// source's replicated release rows.
type releaseSplitHarness struct {
	t       *testing.T
	dist    distribution.DistributionName
	catalog *e2eCatalogAuthority
	root    *e2eShard
	prog    *distribution.DocumentPointProgram
	next    int
}

var (
	releaseMid1 = distribution.KeyspacePoint{0x80}
	releaseMid2 = distribution.KeyspacePoint{0x40}
)

func newReleaseSplitHarness(t *testing.T) *releaseSplitHarness {
	t.Helper()
	dist := distribution.DistributionName("orders")
	full := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	manifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-root", AllocationGeneration: 1, Epoch: 1,
		Range: full, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion}},
			Placements:    []distribution.TablePlacement{{Table: "docs", Distribution: dist, Columns: []string{"/id"}}},
			Manifests:     []*distribution.Manifest{manifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9001", "node-b": "127.0.0.1:9002", "node-c": "127.0.0.1:9003",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	h := &releaseSplitHarness{t: t, dist: dist, catalog: &e2eCatalogAuthority{current: catalog},
		root: newE2EShard(t, dist, "shard-root", 1, 1, 1, 1, full, 1, nil), prog: prog, next: 1}
	h.seed(distribution.KeyRange{End: distribution.KeyspaceEnd{Point: releaseMid2}}, "l1", 4)
	h.seed(distribution.KeyRange{Start: releaseMid2, End: distribution.KeyspaceEnd{Point: releaseMid1}}, "l2", 4)
	h.seed(distribution.KeyRange{Start: releaseMid1, End: distribution.KeyspaceEnd{Max: true}}, "r", 4)
	return h
}

func (h *releaseSplitHarness) seed(r distribution.KeyRange, prefix string, count int) {
	h.t.Helper()
	mutations := make([]replication.Mutation, 0, count)
	for i := 0; i < count; i++ {
		key, value, next := e2eDocInRange(h.t, h.prog, r, prefix, h.next)
		h.next = next
		mutations = append(mutations, replication.Mutation{Kind: replication.MutationPut, Key: []byte(key), Value: value})
	}
	h.root.applyUserBatches(h.t, replication.RelationMutationBatch{Relation: 1, Mutations: mutations})
}

// splitRoot splits the root at releaseMid1 and retains the left child.
func (h *releaseSplitHarness) splitRoot(faults *e2eReleaseFaults) *e2eShard {
	h.t.Helper()
	return runFullControllerSplit(h.t, h.catalog, h.root, h.dist, "shard-right", 2, "node-b", 2, releaseMid1,
		nil, nil, nil, nil, false, false, false, faults)
}

// splitRetained splits the retained root again at releaseMid2.
func (h *releaseSplitHarness) splitRetained(onMidBackfill func(), faults *e2eReleaseFaults) *e2eShard {
	h.t.Helper()
	return runFullControllerSplit(h.t, h.catalog, h.root, h.dist, "shard-gl2", 3, "node-c", 3, releaseMid2,
		nil, nil, onMidBackfill, nil, false, false, false, faults)
}

// releaseSteps records the first post-publication observation of each
// retained step one split went through.
type releaseSteps struct {
	plan   *Plan
	first  map[retainedStep]Observation
	onStep func(retainedStep, *Plan, Observation)
}

func newReleaseSteps() *releaseSteps {
	return &releaseSteps{first: make(map[retainedStep]Observation)}
}

func (r *releaseSteps) observe(plan *Plan, observed Observation, _ Action, err error) {
	r.plan = plan
	if err != nil {
		return
	}
	step, stepErr := plan.retainedSourceStep(observed)
	if stepErr != nil {
		return
	}
	if _, seen := r.first[step]; seen {
		return
	}
	r.first[step] = observed
	if r.onStep != nil {
		r.onStep(step, plan, observed)
	}
}

func (r *releaseSteps) step(t *testing.T, step retainedStep) Observation {
	t.Helper()
	observed, ok := r.first[step]
	if !ok {
		t.Fatalf("split never observed retained step %d", step)
	}
	return observed
}

func TestReconcileHoldsCompleteUntilSourceReleased(t *testing.T) {
	h := newReleaseSplitHarness(t)
	steps := newReleaseSteps()
	h.splitRoot(&e2eReleaseFaults{observe: steps.observe})
	plan := steps.plan
	expect := func(name string, observed Observation, want ActionKind) {
		t.Helper()
		action, err := Reconcile(plan, observed)
		if err != nil || action.Kind != want {
			t.Fatalf("%s: action=%+v err=%v, want %d", name, action, err, want)
		}
	}
	conflict := func(name string, observed Observation) {
		t.Helper()
		if action, err := Reconcile(plan, observed); action != (Action{}) || !errors.Is(err, ErrTopologyConflict) {
			t.Fatalf("%s: action=%+v err=%v, want conflict", name, action, err)
		}
	}

	// The prune is complete at its exact cut and the activation row still
	// names the operation: the next step retires it.
	retire := steps.step(t, retainedStepRetire)
	if !retire.Release.CaptureActive || !retire.Release.PruneSession {
		t.Fatalf("retire observation release=%+v", retire.Release)
	}
	expect("capture active", retire, ActionPruneRetained)
	unobserved := retire
	unobserved.Release = SourceRelease{}
	conflict("capture unobserved", unobserved)
	retiredAtCut := retire
	retiredAtCut.Release = SourceRelease{Observed: true}
	conflict("capture absent without a retirement entry", retiredAtCut)
	follower := retire
	follower.SourceStatus.LeaderID++
	expect("capture active on a follower", follower, ActionAwaitSourceLeader)

	// The retirement entry advanced the source past the cursor cut; every
	// outstanding session holds the operation in the retained-prune step.
	settle := steps.step(t, retainedStepSettle)
	if settle.Release.CaptureActive || !settle.Release.PruneSession {
		t.Fatalf("settle observation release=%+v", settle.Release)
	}
	for _, release := range []SourceRelease{
		{Observed: true, PruneSession: true},
		{Observed: true, CaptureSession: true},
		{Observed: true, PruneSession: true, CaptureSession: true},
	} {
		pending := settle
		pending.Release = release
		expect(fmt.Sprintf("pending %+v", release), pending, ActionPruneRetained)
		pending.SourceStatus.LeaderID++
		expect(fmt.Sprintf("pending %+v on a follower", release), pending, ActionAwaitSourceLeader)
	}
	settled := settle
	settled.Release = SourceRelease{Observed: true}
	expect("released", settled, ActionComplete)
	settled.Release = SourceRelease{}
	conflict("release unobserved", settled)

	done := steps.step(t, retainedStepDone)
	expect("split released", done, ActionComplete)
	done.Release = SourceRelease{}
	conflict("split released but unobserved", done)
}

func TestSplitReleaseSurvivesExecutorRebuildAfterPrune(t *testing.T) {
	h := newReleaseSplitHarness(t)
	faults := &e2eReleaseFaults{rebuildAfterPrune: true}
	h.splitRoot(faults)
	if !faults.rebuilt {
		t.Fatal("the source executor was never rebuilt after the prune")
	}
	// No session of the first split remains on the retained root, so its next
	// split seals.
	h.splitRetained(nil, nil)
}

func TestSplitReleaseCrashMatrix(t *testing.T) {
	// Release entries in order: the capture retirement, the retained-prune
	// session Retire, then its Release.
	for after := 1; after <= 3; after++ {
		for _, crash := range []bool{false, true} {
			t.Run(fmt.Sprintf("entry-%d/crash-%t", after, crash), func(t *testing.T) {
				h := newReleaseSplitHarness(t)
				faults := &e2eReleaseFaults{after: after, crash: crash}
				h.splitRoot(faults)
				if !faults.fired {
					t.Fatalf("release entry %d never ran", after)
				}
				h.splitRetained(nil, nil)
			})
		}
	}
}

func TestSplitReleaseSupersededActivationConverges(t *testing.T) {
	h := newReleaseSplitHarness(t)
	first := newReleaseSteps()
	h.splitRoot(&e2eReleaseFaults{observe: first.observe})
	plan := first.plan
	retire := first.step(t, retainedStepRetire)
	checked := false
	// The retained root's next split commits its own activation row before it
	// seals. The first split, replayed against that row, reads it as retired.
	h.splitRetained(func() {
		checked = true
		cut, err := h.root.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		record, found, err := cut.SplitCaptureActivationRecord()
		_ = cut.Close()
		if err != nil || !found || record.Command.Operation == [32]byte(plan.OperationID()) {
			t.Fatalf("later activation row found=%t err=%v", found, err)
		}
		release := h.root.release(t, plan.OperationID())
		if release != (SourceRelease{Observed: true}) {
			t.Fatalf("superseded split release=%+v", release)
		}
		replay := Observation{Certificate: retire.Certificate, Prune: retire.Prune,
			SourceState: h.root.currentState(t), Release: release}
		if step, err := plan.retainedSourceStep(replay); err != nil || step != retainedStepDone {
			t.Fatalf("superseded split step=%d err=%v", step, err)
		}
		replay.Release.PruneSession = true
		if step, err := plan.retainedSourceStep(replay); err != nil || step != retainedStepSettle {
			t.Fatalf("superseded split with a session step=%d err=%v", step, err)
		}
		manifest, err := h.root.machine.RelationManifestDigest()
		if err != nil {
			t.Fatal(err)
		}
		store, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), manifest)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		actions, err := NewLocalSourceActions(store, h.root.machine, h.root.capture)
		if err != nil {
			t.Fatal(err)
		}
		opened := false
		if err := actions.ExecuteRetireCapture(t.Context(), plan, retire,
			func(context.Context) (SourceCaptureRetireProposer, func() error, error) {
				opened = true
				return nil, nil, ErrRemoteExecution
			}); err != nil || opened {
			t.Fatalf("retirement against another operation's row opened=%t err=%v", opened, err)
		}
	}, nil)
	if !checked {
		t.Fatal("the later split never activated its capture")
	}
}

func TestTerminalRetirementNeedsNoProposer(t *testing.T) {
	h := newReleaseSplitHarness(t)
	steps := newReleaseSteps()
	checked := false
	steps.onStep = func(step retainedStep, plan *Plan, _ Observation) {
		if step != retainedStepRetire {
			return
		}
		checked = true
		// This replica has not applied a retirement: its activation row and
		// capture are intact. Terminal retirement proposes nothing and leaves
		// them for apply to drain.
		before := h.root.capture.Len()
		manifest, err := h.root.machine.RelationManifestDigest()
		if err != nil {
			t.Fatal(err)
		}
		store, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), manifest)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		actions, err := NewLocalSourceActions(store, h.root.machine, h.root.capture)
		if err != nil {
			t.Fatal(err)
		}
		if done, err := actions.ReclaimRetiredCapture(plan, 1); err != nil || !done {
			t.Fatalf("lagging replica reclaim done=%t err=%v", done, err)
		}
		data, err := NewDynamicSplitData(4)
		if err != nil {
			t.Fatal(err)
		}
		registry, err := OpenRuntimeStoreRegistry(t.TempDir(), manifest, 4, &runtimeTerminalAuthorityStub{
			operation: plan.OperationID(), proof: sha256.Sum256([]byte("lagging-proof")), terminal: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer registry.Close()
		lease, err := registry.Acquire(plan.OperationID())
		if err != nil {
			t.Fatal(err)
		}
		if err := data.InstallSource(plan, plan.partitioner.Digest(), lease, actions, []rafttransport.NodeID{{1}}); err != nil {
			t.Fatal(err)
		}
		if err := data.retireTerminal(t.Context(), plan.OperationID(), plan.partitioner.Digest()); err != nil {
			t.Fatalf("terminal retirement on a lagging replica: %v", err)
		}
		if h.root.machine.ActiveTransitionCapture() == nil || h.root.capture.Len() != before ||
			!h.root.release(t, plan.OperationID()).CaptureActive {
			t.Fatal("terminal retirement touched a capture whose retirement this replica has not applied")
		}
	}
	h.splitRoot(&e2eReleaseFaults{observe: steps.observe})
	if !checked {
		t.Fatal("split never reached the capture retirement")
	}
}

func TestSourceTopologyAuthorityForwardsReleaseOnlyAfterPrune(t *testing.T) {
	h := newReleaseSplitHarness(t)
	steps := newReleaseSteps()
	var row splitcapture.Command
	steps.onStep = func(step retainedStep, _ *Plan, _ Observation) {
		if step != retainedStepRetire {
			return
		}
		cut, err := h.root.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		record, found, err := cut.SplitCaptureActivationRecord()
		_ = cut.Close()
		if err != nil || !found {
			t.Fatalf("activation row at the retirement found=%t err=%v", found, err)
		}
		row = record.Command
	}
	h.splitRoot(&e2eReleaseFaults{observe: steps.observe})
	plan := steps.plan
	retireBody, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: [32]byte(plan.OperationID()), PlanDigest: plan.sourceCapturePlanDigest(),
		PartitionerDigest: plan.partitioner.Digest(),
	})
	if err != nil {
		t.Fatal(err)
	}
	forgedBody, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: [32]byte(plan.OperationID()), PlanDigest: [32]byte{9},
		PartitionerDigest: plan.partitioner.Digest(),
	})
	if err != nil {
		t.Fatal(err)
	}
	witness := func(observed Observation) (remoteStepPayload, Observation) {
		t.Helper()
		// The e2e catalog carries no replicated routes to name the source node.
		observed.SourceNode = rafttransport.NodeID{1}
		request, err := appendRemoteStepRequest(nil, plan, observed, Action{Kind: ActionPruneRetained})
		if err != nil {
			t.Fatal(err)
		}
		payload, err := openRemoteStepPayload(request)
		if err != nil {
			t.Fatal(err)
		}
		opened, err := openRemoteWitnessObservation(payload)
		if err != nil || opened.Release != observed.Release {
			t.Fatalf("witness release=%+v want %+v err=%v", opened.Release, observed.Release, err)
		}
		opened.Catalog = observed.Catalog
		certificate, err := gateway.OpenRetainedPruneCertificate(payload.RetainedPrune)
		if err != nil || !validSourceTopologyPruneCertificate(plan, payload, opened, certificate) {
			t.Fatalf("witness prune certificate: %v", err)
		}
		return payload, opened
	}
	command := func(observed Observation, kind replication.CommandKind, capture bool, body []byte) replication.CommandView {
		t.Helper()
		client, tenant, domain := RetainedPruneClientID(plan.operation), RetainedPruneTenant(plan.operation), "vibedb/split-prune/retry-home\x00"
		if capture {
			client, tenant, domain = SourceCaptureClientID(plan.operation), SourceCaptureTenant(plan.operation), "vibedb/split-capture/retry-home\x00"
		}
		home := sha256.Sum256(append([]byte(domain), client[:]...))
		binding := observed.SourceState.Binding
		c := replication.Command{Kind: kind, AuthorityClass: replication.CommandAuthorityTopology,
			ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation, TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
			Distribution: binding.Distribution, Shard: binding.Shard, AllocationGeneration: binding.AllocationGeneration,
			ShardIncarnation: binding.ShardIncarnation, GroupID: binding.GroupID, ReplicaSetVersion: observed.SourceState.ReplicaSetVersion,
			ActivePolicyGeneration: binding.ActivePolicyGeneration, ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
			SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion, RouteGeneration: binding.RouteGeneration,
			Tenant: tenant, ClientID: client, ClientEpoch: 1, ClientSequence: 3, AckThrough: 2, Fingerprint: replication.Digest{1}}
		copy(c.RetryHome[:], home[:])
		switch kind {
		case replication.CommandSessionOpen:
			c.ClientEpoch, c.ClientSequence, c.AckThrough, c.NextDeadlineUnixNano = 0, 1, 0, math.MaxInt64
		case replication.CommandSplitCaptureRetire:
			c.SplitCaptureRetire, c.Fingerprint = body, sha256.Sum256(body)
		case replication.CommandRetainedPrune:
			cut, coordinates := observed.Certificate.SourceCut(), observed.Certificate.SourceCoordinates()
			c.RetainedPrune = replication.RetainedPruneProof{
				OperationDigest: replication.Digest(plan.operation), CertificateDigest: replication.Digest(observed.Certificate.Digest()),
				BatchDigest: c.Fingerprint, DataChainDigest: replication.Digest(cut.DataChainDigest), EntryDigest: replication.Digest(cut.EntryDigest),
				BaseDigest: replication.Digest(cut.BaseDigest), CutApplied: cut.Applied, CutTerm: cut.Term,
				OwnershipEpoch: coordinates.OwnershipEpoch, RoutingVersion: coordinates.RoutingVersion,
				RouteGeneration: coordinates.RouteGeneration, RetainedRange: plan.children[plan.retained].Range,
			}
			c.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
				Kind: replication.MutationDeleteDigestEqual, Key: []byte("moved"),
				ExpectedValueLength: 8, ExpectedValueDigest: replication.Digest{9},
			}}}}
		}
		raw, err := replication.AppendCommand(nil, c)
		if err != nil {
			t.Fatal(err)
		}
		view, err := replication.OpenCommand(raw)
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	type grammar struct {
		name    string
		kind    replication.CommandKind
		capture bool
		body    []byte
	}
	retireOnPrune := grammar{"capture retirement on the prune session", replication.CommandSplitCaptureRetire, false, retireBody}
	releaseOnly := []grammar{
		retireOnPrune,
		{"prune session retire", replication.CommandSessionRetire, false, nil},
		{"prune session release", replication.CommandSessionRelease, false, nil},
		{"capture session retire", replication.CommandSessionRetire, true, nil},
		{"capture session release", replication.CommandSessionRelease, true, nil},
	}
	neverInRelease := []grammar{
		{"prune session open", replication.CommandSessionOpen, false, nil},
		{"capture session open", replication.CommandSessionOpen, true, nil},
		{"capture retirement on the capture session", replication.CommandSplitCaptureRetire, true, retireBody},
		{"capture retirement naming another plan", replication.CommandSplitCaptureRetire, false, forgedBody},
	}
	check := func(observed Observation, grammars []grammar, want bool) {
		t.Helper()
		payload, opened := witness(observed)
		for _, g := range grammars {
			if got := validSourceTopologyCommand(plan, opened, payload, ActionPruneRetained, command(opened, g.kind, g.capture, g.body)); got != want {
				t.Fatalf("release=%+v %s admitted=%t, want %t", observed.Release, g.name, got, want)
			}
		}
	}

	// The forwarded retirement names exactly the committed activation row.
	if row.Operation != [32]byte(plan.OperationID()) || row.PlanDigest != plan.sourceCapturePlanDigest() ||
		row.PartitionerDigest != plan.partitioner.Digest() {
		t.Fatalf("committed activation %+v differs from the retirement the plan names", row)
	}
	retire := steps.step(t, retainedStepRetire)

	prune := steps.step(t, retainedStepPrune)
	check(prune, releaseOnly, false)
	payload, opened := witness(prune)
	if !validSourceTopologyCommand(plan, opened, payload, ActionPruneRetained, command(opened, replication.CommandSessionOpen, false, nil)) {
		t.Fatal("prune step refused its own session open")
	}
	if !validSourceTopologyCommand(plan, opened, payload, ActionPruneRetained, command(opened, replication.CommandRetainedPrune, false, nil)) {
		t.Fatal("prune step refused a retained prune batch")
	}
	for _, step := range []retainedStep{retainedStepRetire, retainedStepSettle} {
		observed := steps.step(t, step)
		check(observed, releaseOnly, true)
		check(observed, neverInRelease, false)
		payload, opened := witness(observed)
		batch := command(opened, replication.CommandRetainedPrune, false, nil)
		if validSourceTopologyCommand(plan, opened, payload, ActionPruneRetained, batch) {
			t.Fatalf("step %d admitted a retained prune batch", step)
		}
	}
	// A witness that does not show the release rows forwards nothing.
	unobserved := retire
	unobserved.Release = SourceRelease{}
	payload, opened = witness(unobserved)
	if validSourceTopologyCommand(plan, opened, payload, ActionPruneRetained, command(opened, replication.CommandSplitCaptureRetire, false, retireBody)) {
		t.Fatal("unobserved witness forwarded the capture retirement")
	}
}

// e2eCaptureObserver gives the local observation provider the cut and live
// capture ReplicatedApply exposes, read under the shard's apply lock as
// ReplicatedApply reads them under its database lock. Each cut it hands out is
// recorded with the release rows it holds.
type e2eCaptureObserver struct {
	shard *e2eShard
	mu    sync.Mutex
	cuts  map[uint64]SourceRelease
}

func newE2ECaptureObserver(shard *e2eShard) *e2eCaptureObserver {
	return &e2eCaptureObserver{shard: shard, cuts: make(map[uint64]SourceRelease)}
}

func (o *e2eCaptureObserver) record(cut *replicatedstate.ReadSnapshot) error {
	release, err := observeSourceRelease(cut, cut.State(), o.shard.operation)
	if err != nil {
		return err
	}
	o.mu.Lock()
	o.cuts[cut.State().Applied] = release
	o.mu.Unlock()
	return nil
}

// cutAt reports the release rows of the cut handed out at applied.
func (o *e2eCaptureObserver) cutAt(applied uint64) (SourceRelease, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	release, found := o.cuts[applied]
	return release, found
}

func (o *e2eCaptureObserver) RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error) {
	o.shard.applyMu.RLock()
	defer o.shard.applyMu.RUnlock()
	cut, err := o.shard.machine.Snapshot()
	if err == nil {
		err = o.record(cut)
	}
	return cut, err
}

func (o *e2eCaptureObserver) RangeSplitCaptureHeadAt(state replicatedstate.State, ancestor rangesplit.SourceCaptureDescriptor) (uint64, error) {
	o.shard.applyMu.RLock()
	defer o.shard.applyMu.RUnlock()
	capture, ok := o.shard.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if !ok || capture == nil {
		return 0, rangesplit.ErrSourceCapture
	}
	return e2eCaptureHeadAt(capture, state, ancestor)
}

func (o *e2eCaptureObserver) RangeSplitSourceCut(ancestor *rangesplit.SourceCaptureDescriptor) (*replicatedstate.ReadSnapshot, uint64, error) {
	o.shard.applyMu.RLock()
	defer o.shard.applyMu.RUnlock()
	cut, err := o.shard.machine.Snapshot()
	if err != nil {
		return nil, 0, err
	}
	if err := o.record(cut); err != nil {
		return nil, 0, errors.Join(err, cut.Close())
	}
	capture, ok := o.shard.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if ancestor == nil || !ok || capture == nil || capture.PartitionerDigest() != ancestor.PlanDigest {
		return cut, 0, nil
	}
	head, err := e2eCaptureHeadAt(capture, cut.State(), *ancestor)
	if err != nil {
		return nil, 0, errors.Join(err, cut.Close())
	}
	return cut, head, nil
}

func e2eCaptureHeadAt(capture *rangesplit.SourceCapture, state replicatedstate.State, ancestor rangesplit.SourceCaptureDescriptor) (uint64, error) {
	current, err := capture.Descriptor()
	if err != nil || current.Head.Applied != state.Applied {
		return 0, errors.Join(rangesplit.ErrSourceCapture, err)
	}
	var workspace rangesplit.SourceCaptureWorkspace
	if err := capture.ValidateDescriptorAncestor(ancestor, &workspace); err != nil {
		return 0, err
	}
	return current.Head.Applied, nil
}

// e2eLiveOwner reports the shard's applied state and leadership at the time
// of the call, as the serialized owner lane does.
type e2eLiveOwner struct{ shard *e2eShard }

func (o e2eLiveOwner) ObserveReplica(_ context.Context, _ raftmember.GroupKey, target uint64) (raftservice.ReplicaObservation, error) {
	o.shard.applyMu.RLock()
	defer o.shard.applyMu.RUnlock()
	cut, err := o.shard.machine.Snapshot()
	if err != nil {
		return raftservice.ReplicaObservation{}, err
	}
	state := cut.State()
	if err := cut.Close(); err != nil {
		return raftservice.ReplicaObservation{}, err
	}
	status := testLeaderStatus(state)
	status.MemberID, status.LeaderID = target, target
	return raftservice.ReplicaObservation{State: state, Status: status}, nil
}

// e2eSourceRequest is an observation request for the shard's current
// serving fence.
func e2eSourceRequest(t *testing.T, shard *e2eShard) (PlanObservationRequest, raftmember.RuntimeIdentity) {
	t.Helper()
	state := shard.currentState(t)
	serving := shard.servingState(t)
	request, _, _ := networkPlanObservationFixture(t)
	request.Operation = shard.operation
	request.Group = serving.Identity.Group
	request.Distribution = distribution.DistributionName(state.Binding.Distribution)
	request.Shard = distribution.ShardID(state.Binding.Shard)
	request.Allocation = distribution.ShardAllocationGeneration(state.Binding.AllocationGeneration)
	request.Command = serving.Command
	request.RequestDigest = planObservationRequestDigest(request)
	return request, raftmember.RuntimeIdentity{Group: request.Group, MemberID: 1,
		AllocationGeneration: state.Binding.AllocationGeneration, StoreID: [16]byte{1}, NodeIncarnation: 1}
}

func TestLocalPlanObservationIsCoherentUnderConcurrentApplies(t *testing.T) {
	h := newReleaseSplitHarness(t)
	runtimeRoot := filepath.Join(t.TempDir(), "split-runtime")
	if err := os.Mkdir(runtimeRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	registry, err := OpenRuntimeStoreRegistry(runtimeRoot, [32]byte{1}, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	observer := newE2ECaptureObserver(h.root)
	retained := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: releaseMid2}}
	keys := make([][]byte, 64)
	for i := range keys {
		key, _, next := e2eDocInRange(t, h.prog, retained, "conc", h.next)
		h.next = next
		keys[i] = []byte(key)
	}
	persisted := false
	phases := make(map[string]bool)
	// observeUnderLoad calls ObserveSplitSource while another goroutine keeps
	// applying user writes to the source.
	observeUnderLoad := func(phase string) {
		t.Helper()
		if !persisted {
			capture, ok := h.root.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
			if !ok || capture == nil {
				t.Fatalf("%s: no live capture to persist", phase)
			}
			h.root.applyMu.RLock()
			descriptor, err := capture.Descriptor()
			h.root.applyMu.RUnlock()
			if err != nil {
				t.Fatal(err)
			}
			raw, err := rangesplit.AppendSourceCaptureDescriptor(nil, descriptor)
			if err != nil {
				t.Fatal(err)
			}
			lease, err := registry.Acquire(h.root.operation)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(lease.Persist(RuntimeStateCapture, 0, 1, raw), lease.Release()); err != nil {
				t.Fatal(err)
			}
			persisted = true
		}
		if !h.root.userOpened {
			h.seed(retained, "conc-open", 1)
		}
		request, identity := e2eSourceRequest(t, h.root)
		provider, err := NewLocalPlanObservationProvider(e2eLiveOwner{h.root}, []LocalObservationGroup{{
			Identity: identity, Command: request.Command, Registry: registry, Capture: observer,
		}})
		if err != nil {
			t.Fatal(err)
		}
		// Each call releases one write that races the call itself, so every
		// observation overlaps an apply without growing the backlog the tail
		// and the pruner must later walk.
		stop, done := make(chan struct{}), make(chan error, 1)
		next := make(chan struct{})
		go func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					done <- nil
					return
				case <-next:
				}
				key := keys[i%len(keys)]
				if err := h.root.applyUserPut(key, []byte(fmt.Sprintf(`{"id":%q,"val":%d}`, key, i))); err != nil {
					done <- err
					return
				}
			}
		}()
		applied := make(map[uint64]bool)
		var failure error
		for call := 0; call < 100 && failure == nil; call++ {
			select {
			case next <- struct{}{}:
			case err := <-done:
				t.Fatalf("%s: concurrent writer: %v", phase, err)
			}
			got, err := provider.ObserveSplitSource(t.Context(), request, 1)
			if err != nil {
				failure = fmt.Errorf("%s call %d: %w", phase, call, err)
				break
			}
			release, found := observer.cutAt(got.State.Applied)
			switch {
			case !found || release != got.Release:
				failure = fmt.Errorf("%s call %d: release %+v not read at applied %d (cut %+v found=%t)", phase, call, got.Release, got.State.Applied, release, found)
			case got.Serving.Status.Applied != got.State.Applied:
				failure = fmt.Errorf("%s call %d: status applied %d, state %d", phase, call, got.Serving.Status.Applied, got.State.Applied)
			case got.Release.CaptureActive && got.CaptureHead != got.State.Applied:
				failure = fmt.Errorf("%s call %d: capture head %d, state %d", phase, call, got.CaptureHead, got.State.Applied)
			}
			applied[got.State.Applied] = true
		}
		close(stop)
		if err := <-done; err != nil {
			t.Fatalf("%s: concurrent writer: %v", phase, err)
		}
		if failure != nil {
			t.Fatal(failure)
		}
		if len(applied) < 2 {
			t.Fatalf("%s: observations never interleaved with applies", phase)
		}
		phases[phase] = true
	}
	// Reconcile requires the source at the exact cutover cut until the first
	// prune cursor exists, so the prune phase is loaded once a cursor does.
	observe := func(plan *Plan, observed Observation, _ Action, err error) {
		if err != nil {
			return
		}
		step, stepErr := plan.retainedSourceStep(observed)
		phase := fmt.Sprintf("retained step %d", step)
		if stepErr != nil || phases[phase] || step == retainedStepDone ||
			step == retainedStepPrune && observed.Prune == nil {
			return
		}
		observeUnderLoad(phase)
	}
	runFullControllerSplit(t, h.catalog, h.root, h.dist, "shard-right", 2, "node-b", 2, releaseMid1,
		nil, nil, func() { observeUnderLoad("before seal") }, nil, false, false, false,
		&e2eReleaseFaults{observe: observe})
	for _, phase := range []string{"before seal",
		fmt.Sprintf("retained step %d", retainedStepPrune), fmt.Sprintf("retained step %d", retainedStepRetire),
		fmt.Sprintf("retained step %d", retainedStepSettle)} {
		if !phases[phase] {
			t.Fatalf("no observation under load in phase %q", phase)
		}
	}
}

func TestLocalPlanObservationReportsSourceRelease(t *testing.T) {
	for bits := 0; bits < 256; bits++ {
		release, err := openSourceRelease(uint8(bits))
		valid := bits&^int(sourceReleaseMask) == 0 && (bits == 0 || bits&int(sourceReleaseObserved) != 0)
		if valid != (err == nil) || valid && release.wire() != uint8(bits) {
			t.Fatalf("release bits %08b opened=%+v err=%v", bits, release, err)
		}
	}

	h := newReleaseSplitHarness(t)
	runtimeRoot := filepath.Join(t.TempDir(), "split-runtime")
	if err := os.Mkdir(runtimeRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	registry, err := OpenRuntimeStoreRegistry(runtimeRoot, [32]byte{1}, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	var descriptor *rangesplit.SourceCaptureDescriptor
	observe := func(plan *Plan) SourcePlanObservation {
		t.Helper()
		state := h.root.currentState(t)
		serving := h.root.servingState(t)
		request, _, _ := networkPlanObservationFixture(t)
		request.Operation = plan.OperationID()
		request.Group = serving.Identity.Group
		request.Distribution = distribution.DistributionName(state.Binding.Distribution)
		request.Shard = distribution.ShardID(state.Binding.Shard)
		request.Allocation = distribution.ShardAllocationGeneration(state.Binding.AllocationGeneration)
		request.Command = serving.Command
		request.RequestDigest = planObservationRequestDigest(request)
		identity := raftmember.RuntimeIdentity{Group: request.Group, MemberID: 1,
			AllocationGeneration: state.Binding.AllocationGeneration, StoreID: [16]byte{1}, NodeIncarnation: 1}
		provider, err := NewLocalPlanObservationProvider(localObservationOwnerStub{raftservice.ReplicaObservation{
			State: state, Status: serving.Status,
		}}, []LocalObservationGroup{{
			Identity: identity, Command: request.Command, Registry: registry, Capture: newE2ECaptureObserver(h.root),
		}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := provider.ObserveSplitSource(t.Context(), request, 1)
		if err != nil {
			t.Fatalf("local source observation: %v", err)
		}
		return got
	}
	seen := 0
	steps := newReleaseSteps()
	steps.onStep = func(step retainedStep, plan *Plan, observed Observation) {
		if descriptor == nil {
			if observed.Capture == nil {
				t.Fatal("prune observed without a live capture")
			}
			current, err := observed.Capture.Descriptor()
			if err != nil {
				t.Fatal(err)
			}
			raw, err := rangesplit.AppendSourceCaptureDescriptor(nil, current)
			if err != nil {
				t.Fatal(err)
			}
			lease, err := registry.Acquire(plan.OperationID())
			if err != nil {
				t.Fatal(err)
			}
			if err := lease.Persist(RuntimeStateCapture, 0, 1, raw); err != nil {
				t.Fatal(err)
			}
			if err := lease.Release(); err != nil {
				t.Fatal(err)
			}
			descriptor = &current
		}
		got := observe(plan)
		if got.Release != observed.Release {
			t.Fatalf("step %d local release=%+v, controller cut=%+v", step, got.Release, observed.Release)
		}
		var want SourceRelease
		switch step {
		case retainedStepPrune, retainedStepRetire:
			want = SourceRelease{Observed: true, CaptureActive: true, PruneSession: step == retainedStepRetire}
			if got.CaptureHead != got.State.Applied {
				t.Fatalf("step %d live capture head=%d applied=%d", step, got.CaptureHead, got.State.Applied)
			}
		case retainedStepSettle:
			// The capture detached with its retirement; the observation
			// still succeeds and reports the stale descriptor head.
			want = SourceRelease{Observed: true, PruneSession: true}
			if got.CaptureHead != descriptor.Head.Applied {
				t.Fatalf("retired capture head=%d descriptor=%d", got.CaptureHead, descriptor.Head.Applied)
			}
		case retainedStepDone:
			want = SourceRelease{Observed: true}
		}
		if step == retainedStepPrune {
			want.PruneSession = got.Release.PruneSession
		}
		if got.Release != want {
			t.Fatalf("step %d release=%+v want %+v", step, got.Release, want)
		}
		seen++
	}
	h.splitRoot(&e2eReleaseFaults{observe: steps.observe})
	if seen != 4 {
		t.Fatalf("observed %d retained steps, want 4", seen)
	}
}

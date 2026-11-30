package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	pb "go.etcd.io/raft/v3/raftpb"
)

// partitionedTestCapture is a finishable split capture identified by its
// partitioner digest, as rangesplit.SourceCapture is.
type partitionedTestCapture struct {
	finishableTestCapture
	digest [32]byte
}

func (c *partitionedTestCapture) PartitionerDigest() [32]byte { return c.digest }

var testSplitCaptureHeader = []byte(`{"capture":true}`)

func recognizeTestSplitCaptureHeader(raw []byte) bool {
	return bytes.Equal(raw, testSplitCaptureHeader)
}

// retireReplica is one replica of the source group: a machine plus the
// factory bookkeeping that proves which capture each activation attached.
type retireReplica struct {
	t        *testing.T
	f        relationBundleFixture
	captures int
	last     *partitionedTestCapture
}

func newRetireReplica(t *testing.T) *retireReplica {
	r := &retireReplica{t: t, f: newCapturedRelationBundleFixture(t)}
	r.f.options.TransitionCaptureFactory = r.factory
	r.f.options.SplitCaptureHeader = recognizeTestSplitCaptureHeader
	r.f.machine.options.TransitionCaptureFactory = r.factory
	r.f.machine.options.SplitCaptureHeader = recognizeTestSplitCaptureHeader
	return r
}

func (r *retireReplica) factory(a SplitCaptureActivation) (TransitionCapture, error) {
	r.captures++
	r.last = &partitionedTestCapture{
		finishableTestCapture: finishableTestCapture{sessionLeaseCapture: sessionLeaseCapture{
			target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: r.f.capture.Collection},
		}},
		digest: a.Command.PartitionerDigest,
	}
	return r.last, nil
}

func (r *retireReplica) apply(index uint64, data []byte) {
	r.t.Helper()
	if _, err := r.f.machine.ApplyNormal(normalMeta(index), data); err != nil {
		r.t.Fatalf("apply %d: %v", index, err)
	}
}

func (r *retireReplica) reopen() {
	r.t.Helper()
	reopened, err := OpenBundle(r.f.binding, testBootstrap(), r.f.system,
		relationBundleCollections(r.f.base, r.f.global, r.f.index, RelationGlobalIndex), r.f.log, r.f.options)
	if err != nil {
		r.t.Fatalf("reopen: %v", err)
	}
	r.f.machine = reopened
}

func (r *retireReplica) captureLen() uint64 { return r.f.capture.Collection.Len() }

// splitLog builds the committed entries both replicas apply. Commands are
// built from the first replica's state; the second must hold the same state
// at every index for the log to be valid, which the test asserts.
type splitLog struct {
	t            *testing.T
	sessionEpoch uint64
	sequence     uint64
}

func (l *splitLog) topology(state State, kind replication.CommandKind) replication.Command {
	l.sequence++
	command := commandValue(state.Binding, 1)
	command.AuthorityClass = replication.CommandAuthorityTopology
	command.ReplicaSetVersion = state.ReplicaSetVersion
	command.ClientID = id128(99)
	command.ClientEpoch = l.sessionEpoch
	command.ClientSequence = l.sequence
	command.Kind = kind
	command.Batches = nil
	return command
}

func testSplitActivation(state State, op byte) splitcapture.Command {
	return splitcapture.Command{
		Operation: [32]byte{op}, PlanDigest: [32]byte{op + 10}, PartitionerDigest: [32]byte{op + 20},
		RelationManifestDigest: [32]byte{op + 30}, LineageDigest: [32]byte{op + 40},
		BindingDigest:    SplitCaptureBindingDigest(state.Binding),
		PriorEntryDigest: state.LastEntryDigest, PriorDataChainDigest: state.DataChainDigest,
		PriorApplied: state.Applied, PriorTerm: state.LastTerm,
		SourceGeneration: state.Binding.RouteGeneration, SchemaGeneration: state.Binding.SchemaGeneration,
		Spec: []byte{op, 's', 'p', 'e', 'c'},
	}
}

func testSplitRetire(op byte) splitcapture.Retire {
	return splitcapture.Retire{Operation: [32]byte{op}, PlanDigest: [32]byte{op + 10}, PartitionerDigest: [32]byte{op + 20}}
}

func (l *splitLog) activation(state State, op byte) []byte {
	body, err := splitcapture.AppendCommand(nil, testSplitActivation(state, op))
	if err != nil {
		l.t.Fatal(err)
	}
	command := l.topology(state, replication.CommandSplitCaptureActivate)
	command.SplitCaptureActivation = body
	command.Fingerprint = sha256.Sum256(body)
	return encodeCommand(l.t, command)
}

func (l *splitLog) retire(state State, r splitcapture.Retire) []byte {
	body, err := splitcapture.AppendRetire(nil, r)
	if err != nil {
		l.t.Fatal(err)
	}
	command := l.topology(state, replication.CommandSplitCaptureRetire)
	command.SplitCaptureRetire = body
	command.Fingerprint = sha256.Sum256(append(body, byte(l.sequence)))
	return encodeCommand(l.t, command)
}

func (l *splitLog) seal(state State) []byte {
	encoded, err := AppendOwnershipTransition(nil, testOwnershipTransition(state.Binding, state.ReplicaSetVersion))
	if err != nil {
		l.t.Fatal(err)
	}
	return encoded
}

func resultCode(t *testing.T, m *Machine, raw []byte) uint32 {
	t.Helper()
	completion, _, _ := openMutationCompletion(t, m, raw)
	return completion.ResultCode
}

// openSplitSession admits the two-voter configuration an ownership transition
// needs at index 3 and opens the topology session at index 4 on every replica.
// The split log continues at index 5.
func openSplitSession(t *testing.T, replicas ...*retireReplica) *splitLog {
	t.Helper()
	log := &splitLog{t: t, sequence: 1}
	for _, r := range replicas {
		if _, err := r.f.machine.ApplyConfiguration(raftmodel.ApplyMeta{Index: 3, Term: 2, Type: pb.EntryConfChange},
			&pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
			t.Fatal(err)
		}
		prototype := commandValue(r.f.machine.state.Binding, 1)
		prototype.AuthorityClass = replication.CommandAuthorityTopology
		prototype.ReplicaSetVersion = r.f.machine.state.ReplicaSetVersion
		prototype.ClientID = id128(99)
		_, _, log.sessionEpoch = applySessionOpen(t, r.f.machine, 4, prototype)
	}
	return log
}

// TestSplitCaptureRetireReachesEveryReplica feeds two replicas the identical
// log. Only A plays the split executor (it runs its own bounded reclaim loop);
// B relies on the log alone. Both detach at the retirement index, stop
// capturing, drain their backlog through later entries, and reopen at every
// point into the state live apply reached.
func TestSplitCaptureRetireReachesEveryReplica(t *testing.T) {
	a, b := newRetireReplica(t), newRetireReplica(t)
	replicas := []*retireReplica{a, b}
	log := openSplitSession(t, a, b)
	index := uint64(5)
	applyAll := func(data []byte) {
		t.Helper()
		for _, r := range replicas {
			r.apply(index, data)
		}
		if a.f.machine.state.DataChainDigest != b.f.machine.state.DataChainDigest ||
			a.f.machine.state.LastEntryDigest != b.f.machine.state.LastEntryDigest {
			t.Fatalf("replicas diverged at %d", index)
		}
		index++
	}
	applyAll(log.activation(a.f.machine.state, 1))
	for _, r := range replicas {
		if r.captures != 1 || r.f.machine.ActiveTransitionCapture() != r.last {
			t.Fatalf("activation did not attach: captures=%d", r.captures)
		}
	}
	for range 3 {
		applyAll(nil)
	}
	// An unsealed capture is never retired.
	early := log.retire(a.f.machine.state, testSplitRetire(1))
	applyAll(early)
	for _, r := range replicas {
		if code := resultCode(t, r.f.machine, early); code != ResultStaleFence || r.f.machine.ActiveTransitionCapture() == nil {
			t.Fatalf("pre-seal retire result=%d attached=%v", code, r.f.machine.ActiveTransitionCapture())
		}
	}
	applyAll(log.seal(a.f.machine.state))
	for range 2 {
		applyAll(nil)
	}
	for _, r := range replicas {
		if r.f.machine.ActiveTransitionCapture() != r.last || r.last.current != index-1 {
			t.Fatalf("sealed capture stopped recording before retirement")
		}
	}
	// Reopen equivalence (a): sealed, not retired: the capture reattaches and
	// keeps recording.
	for _, r := range replicas {
		r.reopen()
		if r.captures != 2 || r.f.machine.ActiveTransitionCapture() != r.last {
			t.Fatalf("sealed reopen did not reattach: captures=%d", r.captures)
		}
	}
	applyAll(nil)
	// Another operation's retirement conflicts and changes nothing.
	other := log.retire(a.f.machine.state, testSplitRetire(2))
	applyAll(other)
	for _, r := range replicas {
		if code := resultCode(t, r.f.machine, other); code != ResultIndexConflict || r.f.machine.ActiveTransitionCapture() != r.last {
			t.Fatalf("foreign retire result=%d", code)
		}
	}
	retireRaw := log.retire(a.f.machine.state, testSplitRetire(1))
	if err := a.f.machine.AdmitCommand(retireRaw); err != nil {
		t.Fatalf("leader admission of the retirement: %v", err)
	}
	retiredAt := index
	beforeRetire := [2]uint64{a.captureLen(), b.captureLen()}
	applyAll(retireRaw)
	for i, r := range replicas {
		if code := resultCode(t, r.f.machine, retireRaw); code != ResultApplied {
			t.Fatalf("retire result=%d", code)
		}
		if r.f.machine.ActiveTransitionCapture() != nil || !r.last.CaptureStopped() || r.f.machine.Applied() != retiredAt {
			t.Fatalf("replica %d still attached after retire at %d", i, retiredAt)
		}
		if r.captureLen() > beforeRetire[i]+2 {
			t.Fatalf("replica %d capture grew past retire: %d -> %d", i, beforeRetire[i], r.captureLen())
		}
		snapshot, err := r.f.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		_, found, err := snapshot.SplitCaptureActivationRecord()
		_ = snapshot.Close()
		if err != nil || found {
			t.Fatalf("replica %d activation row survived retire: found=%v err=%v", i, found, err)
		}
	}
	// Retiring again is idempotent.
	again := log.retire(a.f.machine.state, testSplitRetire(1))
	applyAll(again)
	for _, r := range replicas {
		if code := resultCode(t, r.f.machine, again); code != ResultApplied || r.f.machine.ActiveTransitionCapture() != nil {
			t.Fatalf("repeat retire result=%d", code)
		}
	}
	// A plays the executor: one bounded reclaim batch of its own.
	var zero [8]byte
	header, found, err := a.f.capture.Collection.AppendRaw(nil, zero[:])
	if err != nil || !found {
		t.Fatalf("A header: %v %v", found, err)
	}
	if _, err := a.f.machine.ReclaimRetiredSplitCapture(sha256.Sum256(header), a.f.binding.OwnershipEpoch, 1); err != nil {
		t.Fatal(err)
	}
	// Reopen equivalence (b): retired with a partial backlog: nothing
	// reattaches and the backlog resumes.
	for _, r := range replicas {
		if r.captureLen() == 0 {
			t.Fatal("backlog drained too early for the partial-reopen check")
		}
		before := r.captures
		r.reopen()
		if r.captures != before || r.f.machine.ActiveTransitionCapture() != nil || !r.f.machine.RetiredCaptureBacklog() {
			t.Fatalf("partial-backlog reopen: captures %d->%d backlog=%v", before, r.captures, r.f.machine.RetiredCaptureBacklog())
		}
	}
	for step := 0; a.captureLen()+b.captureLen() != 0; step++ {
		if step > 64 {
			t.Fatalf("backlog did not drain: A=%d B=%d", a.captureLen(), b.captureLen())
		}
		lengths := [2]uint64{a.captureLen(), b.captureLen()}
		applyAll(nil)
		for i, r := range replicas {
			if lengths[i] != 0 && r.captureLen() >= lengths[i] {
				t.Fatalf("replica %d backlog did not shrink: %d -> %d", i, lengths[i], r.captureLen())
			}
		}
	}
	// Reopen equivalence (c): fully drained.
	for _, r := range replicas {
		r.reopen()
		if r.f.machine.ActiveTransitionCapture() != nil || r.f.machine.RetiredCaptureBacklog() || r.captureLen() != 0 {
			t.Fatal("drained reopen is not clean")
		}
	}
	// The next split is accepted on every replica and attaches its own capture.
	next := log.activation(a.f.machine.state, 3)
	applyAll(next)
	for _, r := range replicas {
		if code := resultCode(t, r.f.machine, next); code != ResultApplied ||
			r.f.machine.ActiveTransitionCapture() != r.last || r.last.digest != testSplitRetire(3).PartitionerDigest {
			t.Fatalf("next activation result=%d", code)
		}
	}
}

// TestSplitCaptureActivationDrainsRetiredBacklog applies the next activation
// while a replica still holds the previous capture's backlog, and while a
// sealed capture whose retirement never committed is still attached.
func TestSplitCaptureActivationDrainsRetiredBacklog(t *testing.T) {
	for _, retired := range []bool{true, false} {
		r := newRetireReplica(t)
		log := openSplitSession(t, r)
		index := uint64(5)
		step := func(data []byte) {
			r.apply(index, data)
			index++
		}
		step(log.activation(r.f.machine.state, 1))
		for range 4 {
			step(nil)
		}
		step(log.seal(r.f.machine.state))
		step(nil)
		if retired {
			step(log.retire(r.f.machine.state, testSplitRetire(1)))
			if !r.f.machine.RetiredCaptureBacklog() {
				t.Fatal("retire left no backlog to drain")
			}
		}
		old := r.last
		next := log.activation(r.f.machine.state, 2)
		step(next)
		if code := resultCode(t, r.f.machine, next); code != ResultApplied {
			t.Fatalf("retired=%v next activation result=%d", retired, code)
		}
		if r.f.machine.ActiveTransitionCapture() != r.last || r.last == old || !old.CaptureStopped() ||
			r.f.machine.RetiredCaptureBacklog() || r.captureLen() != 1 {
			t.Fatalf("retired=%v next activation did not start clean: len=%d", retired, r.captureLen())
		}
		r.reopen()
		if r.f.machine.ActiveTransitionCapture() != r.last {
			t.Fatalf("retired=%v reopen after next activation did not reattach", retired)
		}
	}
}

// TestSplitCaptureActivationRefusesActiveForeignCapture keeps the one case
// that cannot be superseded explicit: a non-split capture (a schema build) is
// attached when a split activation commits.
func TestSplitCaptureActivationRefusesActiveForeignCapture(t *testing.T) {
	r := newRetireReplica(t)
	log := openSplitSession(t, r)
	foreign := &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: r.f.capture.Collection}}
	if err := r.f.machine.BeginTransitionCapture(foreign); err != nil {
		t.Fatal(err)
	}
	if _, err := r.f.machine.ApplyNormal(normalMeta(5), log.activation(r.f.machine.state, 1)); !errors.Is(err, ErrSplitCaptureActivation) {
		t.Fatalf("activation over a foreign capture err=%v", err)
	}
}

// TestSplitCaptureActivationAdoptsLocalCapture covers a capture a test or
// recovery path began locally for the same partitioner before the activation
// committed: the activation adopts it rather than starting a second header.
func TestSplitCaptureActivationAdoptsLocalCapture(t *testing.T) {
	r := newRetireReplica(t)
	log := openSplitSession(t, r)
	local := &partitionedTestCapture{
		finishableTestCapture: finishableTestCapture{sessionLeaseCapture: sessionLeaseCapture{
			target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: r.f.capture.Collection},
		}},
		digest: testSplitRetire(1).PartitionerDigest,
	}
	if err := r.f.machine.BeginTransitionCapture(local); err != nil {
		t.Fatal(err)
	}
	r.apply(5, log.activation(r.f.machine.state, 1))
	if r.captures != 0 || r.f.machine.ActiveTransitionCapture() != local || local.current != 5 {
		t.Fatalf("activation did not adopt the local capture: captures=%d", r.captures)
	}
	if _, ok := r.f.machine.SplitCaptureActivation(); !ok {
		t.Fatal("adopted activation is not reported")
	}
}

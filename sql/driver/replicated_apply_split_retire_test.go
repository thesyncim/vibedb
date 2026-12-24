//go:build !norepl

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	pb "go.etcd.io/raft/v3/raftpb"
)

// splitSourceEntry is one committed entry of a source group's log.
type splitSourceEntry struct {
	index uint64
	conf  *pb.ConfState
	data  []byte
}

func applySplitSourceEntry(t *testing.T, claim *ReplicatedApply, entry splitSourceEntry) {
	t.Helper()
	var err error
	if entry.conf != nil {
		_, err = claim.ApplyConfiguration(raftmodel.ApplyMeta{Index: entry.index, Term: 2, Type: pb.EntryConfChange}, entry.conf)
	} else {
		_, err = claim.ApplyNormal(testReplicatedApplyMeta(entry.index), entry.data)
	}
	if err != nil {
		t.Fatalf("apply entry %d: %v", entry.index, err)
	}
}

var (
	splitSourceOperation = sha256.Sum256([]byte("stage-split-source-operation"))
	splitSourcePlan      = sha256.Sum256([]byte("stage-split-source-plan"))
	splitSourceRetained  = distribution.KeyRange{End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}}}
)

// splitSourceLog records the committed log of a source group as the reference
// replica applies it, so every other replica applies the identical bytes.
type splitSourceLog struct {
	t           *testing.T
	database    *Database
	reference   *ReplicatedApply
	base        ReplicatedShardStoreIdentity
	partitioner *rangesplit.Partitioner
	data        replication.ID128
	dataEpoch   uint64
	dataSeq     uint64
	topology    replication.ID128
	topoEpoch   uint64
	topoSeq     uint64
	entries     []splitSourceEntry
}

func (l *splitSourceLog) next() uint64 { return l.reference.Applied() + 1 }

func (l *splitSourceLog) record(entry splitSourceEntry) {
	l.t.Helper()
	applySplitSourceEntry(l.t, l.reference, entry)
	l.entries = append(l.entries, entry)
}

func (l *splitSourceLog) normal(raw []byte) []byte {
	l.record(splitSourceEntry{index: l.next(), data: raw})
	return raw
}

func (l *splitSourceLog) empty() { l.normal(nil) }

func (l *splitSourceLog) state() replicatedstate.State {
	l.t.Helper()
	cut, err := l.reference.machine.Snapshot()
	if err != nil {
		l.t.Fatal(err)
	}
	defer cut.Close()
	return cut.State()
}

func (l *splitSourceLog) encode(command replication.Command) []byte {
	l.t.Helper()
	raw, err := replication.AppendCommand(nil, command)
	if err != nil {
		l.t.Fatal(err)
	}
	return raw
}

func (l *splitSourceLog) open(client replication.ID128, authority replication.CommandAuthorityClass) uint64 {
	l.t.Helper()
	open := testReplicatedApplySessionOpenValue(l.base)
	open.ClientID, open.AuthorityClass = client, authority
	raw := l.normal(l.encode(open))
	lookup, err := l.reference.LookupCompletion(raw)
	if err != nil {
		l.t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || completion.ResultCode != replicatedstate.ResultSessionOpened {
		l.t.Fatalf("session open = %+v, %v", completion, err)
	}
	return completion.ClientEpoch
}

// topologyCommand carries the reference replica's current mutable binding,
// which is the sealed binding once the ownership transition has applied.
func (l *splitSourceLog) topologyCommand(kind replication.CommandKind) replication.Command {
	l.topoSeq++
	state := l.state()
	command := stageSplitCommandValue(l.base, l.topology, l.topoEpoch, l.topoSeq)
	command.AuthorityClass = replication.CommandAuthorityTopology
	command.Kind = kind
	command.Batches = nil
	command.ReplicaSetVersion = state.ReplicaSetVersion
	command.OwnershipEpoch = state.Binding.OwnershipEpoch
	command.RoutingVersion = state.Binding.RoutingVersion
	command.RouteGeneration = state.Binding.RouteGeneration
	command.SchemaGeneration = state.Binding.SchemaGeneration
	return command
}

func (l *splitSourceLog) activate() []byte {
	l.t.Helper()
	state := l.state()
	manifest, err := l.reference.machine.RelationManifestDigest()
	if err != nil {
		l.t.Fatal(err)
	}
	spec, err := rangesplit.AppendPortablePartitioner(nil, l.partitioner)
	if err != nil {
		l.t.Fatal(err)
	}
	body, err := splitcapture.AppendCommand(nil, splitcapture.Command{
		Operation: splitSourceOperation, PlanDigest: splitSourcePlan,
		PartitionerDigest: l.partitioner.Digest(), RelationManifestDigest: manifest,
		LineageDigest:    sha256.Sum256([]byte("stage-split-source-lineage")),
		BindingDigest:    replicatedstate.SplitCaptureBindingDigest(state.Binding),
		PriorEntryDigest: state.LastEntryDigest, PriorDataChainDigest: state.DataChainDigest,
		PriorApplied: state.Applied, PriorTerm: state.LastTerm,
		SourceGeneration: state.Binding.RouteGeneration, SchemaGeneration: state.Binding.SchemaGeneration,
		Spec: spec,
	})
	if err != nil {
		l.t.Fatal(err)
	}
	command := l.topologyCommand(replication.CommandSplitCaptureActivate)
	command.SplitCaptureActivation = body
	return l.normal(l.encode(command))
}

func (l *splitSourceLog) write(label string) []byte {
	l.t.Helper()
	l.dataSeq++
	write := stageSplitCommandValue(l.base, l.data, l.dataEpoch, l.dataSeq)
	write.Batches = stageSplitSourceWrite(l.t, l.database, l.base, testReplicatedApplyOptions().Placement.Range, label)
	return l.normal(l.encode(write))
}

// seal narrows the source to owned under the next ownership epoch.
func (l *splitSourceLog) seal(owned distribution.KeyRange) {
	l.t.Helper()
	l.record(splitSourceEntry{index: l.next(), conf: &pb.ConfState{Voters: []uint64{1, 2}}})
	state := l.state()
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: state.Binding, ExpectedReplicaSetVersion: state.ReplicaSetVersion,
		SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch:  state.Binding.OwnershipEpoch + 1,
		ToRoutingVersion:  state.Binding.RoutingVersion + 1,
		ToRouteGeneration: state.Binding.RouteGeneration + 1,
		ToOwnedRange:      owned,
	})
	if err != nil {
		l.t.Fatal(err)
	}
	l.normal(transition)
}

func (l *splitSourceLog) retire() []byte {
	l.t.Helper()
	body, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: splitSourceOperation, PlanDigest: splitSourcePlan, PartitionerDigest: l.partitioner.Digest(),
	})
	if err != nil {
		l.t.Fatal(err)
	}
	command := l.topologyCommand(replication.CommandSplitCaptureRetire)
	command.SplitCaptureRetire = body
	return l.normal(l.encode(command))
}

// openSplitSourceReplica opens one replica of the source group on its own
// store root at the static bootstrap. member 0 keeps the default identity.
func openSplitSourceReplica(t *testing.T, name string, member uint64) (*Database, ReplicatedShardStoreIdentity, *ReplicatedApply) {
	t.Helper()
	_, database, binding, _ := prepareReplicatedTestRoot(t, name, false)
	t.Cleanup(func() { _ = database.Close() })
	if member != 0 {
		binding.MemberID = member
		binding.StoreID[0] += byte(member)
	}
	base := requireReplicatedShardStoreBind(t, database, binding, "docs")
	bootstrap := snapshotStageBootstrap()
	claim, _, err := database.OpenReplicatedApply(base, bootstrap, testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = claim.Close() })
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	return database, base, claim
}

// startSplitSourceLog opens a data and a topology session, activates the split
// capture and writes one captured row.
func startSplitSourceLog(t *testing.T, database *Database, base ReplicatedShardStoreIdentity, claim *ReplicatedApply) *splitSourceLog {
	t.Helper()
	l := &splitSourceLog{
		t: t, database: database, reference: claim, base: base,
		data: replication.ID128{0xd1}, topology: replication.ID128{0xd7}, dataSeq: 1, topoSeq: 1,
		partitioner: replicatedApplyCapturePartitioner(t, base),
	}
	l.dataEpoch = l.open(l.data, replication.CommandAuthorityData)
	l.topoEpoch = l.open(l.topology, replication.CommandAuthorityTopology)
	l.activate()
	l.write("retire-source")
	return l
}

func splitCaptureCount(t *testing.T, claim *ReplicatedApply) uint64 {
	t.Helper()
	count, err := claim.RangeSplitCaptureCount()
	if err != nil {
		t.Fatal(err)
	}
	return count
}

func splitActivationRecord(t *testing.T, claim *ReplicatedApply) bool {
	t.Helper()
	cut, err := claim.RangeSplitSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	_, found, err := cut.SplitCaptureActivationRecord()
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func requireSameSplitSourceState(t *testing.T, left, right *ReplicatedApply) {
	t.Helper()
	l, err := left.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	r, err := right.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ls, rs := l.State(), r.State()
	if ls.Applied != rs.Applied || ls.LastEntryDigest != rs.LastEntryDigest || ls.DataChainDigest != rs.DataChainDigest ||
		ls.Binding != rs.Binding {
		t.Fatalf("replicas diverged: applied %d/%d", ls.Applied, rs.Applied)
	}
}

// TestReplicatedApplySplitCaptureRetireReachesFollower feeds a follower the
// executor's log. Only the executor runs its own reclaim loop; the follower
// detaches at the retirement index, stops capturing, drains its backlog
// through later entries, and can then lead the next split and begin a schema
// build.
func TestReplicatedApplySplitCaptureRetireReachesFollower(t *testing.T) {
	database, base, executor := openSplitSourceReplica(t, "retire-executor", 0)
	_, _, follower := openSplitSourceReplica(t, "retire-follower", 2)
	_, _, schema := openSplitSourceReplica(t, "retire-schema", 3)
	log := startSplitSourceLog(t, database, base, executor)
	activationIndex := executor.Applied() - 1
	log.seal(splitSourceRetained)
	log.empty()
	log.empty()
	retireIndex := log.next()
	retireRaw := log.retire()
	if code := completionResultCode(t, executor, retireRaw); code != replicatedstate.ResultApplied {
		t.Fatalf("retire result=%d", code)
	}
	if executor.machine.ActiveTransitionCapture() != nil || splitActivationRecord(t, executor) {
		t.Fatal("executor still holds the retired capture")
	}
	// The executor's own bounded reclaim loop.
	header, found, err := executor.RangeSplitCaptureHeaderDigest(log.partitioner)
	if err != nil {
		t.Fatal(err)
	}
	for found {
		done, err := executor.ReclaimRetiredSplitCapture(header, base.Binding.Authority.OwnershipEpoch, 1)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	for range 8 {
		log.empty()
	}
	var atRetire uint64
	for _, entry := range log.entries {
		applySplitSourceEntry(t, follower, entry)
		attached := follower.machine.ActiveTransitionCapture() != nil
		switch {
		case entry.index >= activationIndex && entry.index < retireIndex && !attached:
			t.Fatalf("follower detached before the retirement at %d", entry.index)
		case entry.index == retireIndex:
			if attached || splitActivationRecord(t, follower) {
				t.Fatalf("follower still attached after the retirement at %d", entry.index)
			}
			atRetire = splitCaptureCount(t, follower)
		case entry.index > retireIndex:
			if attached {
				t.Fatalf("follower reattached at %d", entry.index)
			}
			if count := splitCaptureCount(t, follower); count > atRetire {
				t.Fatalf("follower capture grew after retirement: %d -> %d", atRetire, count)
			} else {
				atRetire = count
			}
		}
		if entry.index <= retireIndex {
			applySplitSourceEntry(t, schema, entry)
		}
	}
	requireSameSplitSourceState(t, executor, follower)
	if splitCaptureCount(t, executor) != 0 || splitCaptureCount(t, follower) != 0 {
		t.Fatalf("tables not drained: executor=%d follower=%d", splitCaptureCount(t, executor), splitCaptureCount(t, follower))
	}
	// The former follower leads the next split.
	descendant := replicatedApplyDescendantPartitioner(t, base, splitSourceRetained,
		base.Binding.Authority.OwnershipEpoch+1, base.Binding.Authority.RoutingVersion+1)
	next, err := follower.BeginRangeSplitCapture(descendant)
	if err != nil || next == nil {
		t.Fatalf("follower-led descendant BeginRangeSplitCapture: %v", err)
	}
	if active, err := follower.ActiveRangeSplitCapture(descendant); err != nil || active != next {
		t.Fatalf("follower descendant ActiveRangeSplitCapture = %p, %v", active, err)
	}
	// A schema build begins on a replica that still holds the retired backlog.
	if splitCaptureCount(t, schema) == 0 {
		t.Fatal("schema replica has no backlog to drain")
	}
	if _, err := schema.BeginReplicatedSchemaCapture(context.Background(), [32]byte{0x51}, [32]byte{0x52}, 1024, 1<<20); err != nil {
		t.Fatalf("schema capture after split retirement: %v", err)
	}
}

// TestReplicatedApplySplitCaptureRetireRefusals covers the deterministic
// outcomes that change nothing: a retirement before the seal, for another
// operation, and a repeat.
func TestReplicatedApplySplitCaptureRetireRefusals(t *testing.T) {
	database, base, claim := openSplitSourceReplica(t, "retire-refusals", 0)
	log := startSplitSourceLog(t, database, base, claim)
	early := log.retire()
	if code := completionResultCode(t, claim, early); code != replicatedstate.ResultStaleFence ||
		claim.machine.ActiveTransitionCapture() == nil || !splitActivationRecord(t, claim) {
		t.Fatalf("pre-seal retire result=%d", code)
	}
	log.seal(splitSourceRetained)
	other, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: [32]byte{0xee}, PlanDigest: splitSourcePlan, PartitionerDigest: log.partitioner.Digest(),
	})
	if err != nil {
		t.Fatal(err)
	}
	foreign := log.topologyCommand(replication.CommandSplitCaptureRetire)
	foreign.SplitCaptureRetire = other
	foreignRaw := log.normal(log.encode(foreign))
	if code := completionResultCode(t, claim, foreignRaw); code != replicatedstate.ResultIndexConflict ||
		claim.machine.ActiveTransitionCapture() == nil {
		t.Fatalf("foreign retire result=%d", code)
	}
	first := log.retire()
	again := log.retire()
	for _, raw := range [][]byte{first, again} {
		if code := completionResultCode(t, claim, raw); code != replicatedstate.ResultApplied {
			t.Fatalf("retire result=%d", code)
		}
	}
	if claim.machine.ActiveTransitionCapture() != nil || splitActivationRecord(t, claim) {
		t.Fatal("retired capture still attached")
	}
}

// TestReplicatedSnapshotStageInstallsSplitCaptureAtEveryPhase ships a snapshot
// of the source taken while its split capture is active, sealed but not
// retired, and retired; each installed replica applies the rest of the log and
// ends in the state of a replica that applied all of it.
func TestReplicatedSnapshotStageInstallsSplitCaptureAtEveryPhase(t *testing.T) {
	database, base, source := openSplitSourceReplica(t, "phase-source", 0)
	options := testReplicatedApplyOptions()
	bootstrap := snapshotStageBootstrap()
	type shipped struct {
		name     string
		sealed   bool
		applied  uint64
		artifact []byte
		manifest replicatedstate.SnapshotArtifactManifest
		attached bool
	}
	var cuts []shipped
	ship := func(name string, sealed, attached bool) {
		t.Helper()
		cut, err := source.SnapshotArtifactCut()
		if err != nil {
			t.Fatal(err)
		}
		var artifact bytes.Buffer
		manifest, err := replicatedstate.WriteSnapshotArtifact(&artifact, cut, replicatedstate.SnapshotArtifactOptions{})
		if closeErr := cut.Close(); err != nil || closeErr != nil {
			t.Fatal(errors.Join(err, closeErr))
		}
		cuts = append(cuts, shipped{name: name, sealed: sealed, applied: source.Applied(), artifact: artifact.Bytes(), manifest: manifest, attached: attached})
	}
	log := startSplitSourceLog(t, database, base, source)
	ship("active", false, true)
	// The ownership transition keeps the owned range: a staged replica binds
	// its owned range from its apply placement, which a split does not change.
	log.seal(testReplicatedApplyOptions().Placement.Range)
	log.empty()
	ship("sealed", true, true)
	log.retire()
	ship("retired", true, false)
	for range 8 {
		log.empty()
	}
	if source.machine.ActiveTransitionCapture() != nil || splitCaptureCount(t, source) != 0 {
		t.Fatalf("source did not drain: count=%d", splitCaptureCount(t, source))
	}
	for i, cut := range cuts {
		t.Run(cut.name, func(t *testing.T) {
			_, target, binding, _ := prepareReplicatedTestRoot(t, "phase-target", false)
			t.Cleanup(func() { _ = target.Close() })
			binding.MemberID = 10 + uint64(i)
			binding.StoreID[0] += byte(10 + i)
			if cut.sealed {
				binding.Authority.OwnershipEpoch++
				binding.Authority.RoutingVersion++
				binding.Authority.RouteGeneration++
			}
			identity := requireReplicatedShardStoreBind(t, target, binding, "docs")
			stage, _, err := target.OpenReplicatedSnapshotStage(
				identity, cut.manifest, nil, options, replicatedstate.SnapshotArtifactStageOptions{},
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = stage.Close() })
			if _, err := stage.Receive(bytes.NewReader(cut.artifact), func([]byte) error { return nil }); err != nil {
				t.Fatalf("receive: %v", err)
			}
			activation, err := stage.Activate(bootstrap)
			if err != nil || activation.Apply == nil {
				t.Fatalf("activate: %+v, %v", activation, err)
			}
			claim := activation.Apply
			t.Cleanup(func() { _ = claim.Close() })
			if _, err := claim.InstallSnapshot(activation.SnapshotBase); err != nil {
				t.Fatal(err)
			}
			installed, err := claim.ActiveRangeSplitCapture(log.partitioner)
			if err != nil || (installed != nil) != cut.attached {
				t.Fatalf("installed capture = %v, %v, want attached=%v", installed, err, cut.attached)
			}
			for _, entry := range log.entries {
				if entry.index > cut.applied {
					applySplitSourceEntry(t, claim, entry)
				}
			}
			requireSameSplitSourceState(t, source, claim)
			if claim.machine.ActiveTransitionCapture() != nil || splitActivationRecord(t, claim) ||
				splitCaptureCount(t, claim) != 0 {
				t.Fatalf("installed replica did not retire: count=%d", splitCaptureCount(t, claim))
			}
		})
	}
}

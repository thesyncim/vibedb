package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Proposers backed directly by the real e2eShard's replicatedstate.Machine.
type e2eCaptureProposer struct {
	t     testing.TB
	shard *e2eShard
}

func (p *e2eCaptureProposer) ProposeSourceCaptureActivation(_ context.Context, _ OperationID, _ raftservice.ServingFence, body []byte) error {
	if !p.shard.topoOpened {
		p.shard.topoEpoch = p.shard.openSession(p.t, replication.CommandAuthorityTopology, p.shard.topoTenant, p.shard.topoClient)
		p.shard.topoSeq = 1
		p.shard.topoOpened = true
	}
	// Re-bind PriorApplied/PriorEntryDigest/PriorDataChainDigest if opening the
	// topology session advanced Applied by 1 (mirroring RF3SourceCaptureActivationProposer).
	st := p.shard.currentState(p.t)
	p.shard.topoSeq++
	cmd := replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityTopology, Kind: replication.CommandSplitCaptureActivate,
		Tenant: p.shard.topoTenant, ClientID: p.shard.topoClient, ClientEpoch: p.shard.topoEpoch,
		ClientSequence: p.shard.topoSeq, AckThrough: p.shard.topoSeq - 1,
		Fingerprint: sha256.Sum256(body), SplitCaptureActivation: body,
	}
	p.shard.applyEncodedCommand(p.t, cmd)
	if _, ok := p.shard.machine.SplitCaptureActivation(); !ok {
		return ErrTopologyConflict
	}
	return nil
}

// errE2EReleaseFault is the injected loss of a release entry's reply.
var errE2EReleaseFault = errors.New("e2e: release reply lost")

// e2eReleaseFaults interrupts the release sub-steps of one split.
type e2eReleaseFaults struct {
	// after is the release entry (1 = capture retirement, then each session
	// Retire and Release in order) whose reply is lost once it has applied.
	after int
	// crash also reopens the source shard and rebuilds its local actions and
	// executors, as a process restart would.
	crash bool
	// rebuildAfterPrune rebuilds the source's local actions and executors once,
	// on the first observation whose retained step is the capture retirement.
	rebuildAfterPrune bool
	// observe sees every post-drain observation together with its action.
	observe func(*Plan, Observation, Action, error)

	fired, rebuilt, reopen bool
}

// e2eRetireProposer stands in for the RF3 factory: the retirement is proposed
// through the retained-prune session rebuilt from its replicated header, and
// settlement decides from the replicated headers of both operation sessions.
type e2eRetireProposer struct {
	t           testing.TB
	shard       *e2eShard
	faults      *e2eReleaseFaults
	proposals   int
	settlements int
	entries     int
}

func (p *e2eRetireProposer) OpenSourceCaptureRetireProposer(context.Context, *Plan, Observation) (SourceCaptureRetireProposer, func() error, error) {
	return p, func() error { return nil }, nil
}

// entry counts one applied release entry and loses its reply when the
// injected fault names it.
func (p *e2eRetireProposer) entry() error {
	p.entries++
	if p.faults == nil || p.faults.fired || p.faults.after != p.entries {
		return nil
	}
	p.faults.fired = true
	if p.faults.crash {
		p.shard.crashAndReopen(p.t)
		p.faults.reopen = true
	}
	return errE2EReleaseFault
}

func (p *e2eRetireProposer) SettleSourceTopologySessions(context.Context, *Plan, Observation) error {
	p.settlements++
	if err := p.shard.settleTopologySession(p.t, p.shard.pruneTenant, p.shard.pruneClient, p.entry); err != nil {
		return err
	}
	p.shard.pruneOpened = false
	if err := p.shard.settleTopologySession(p.t, p.shard.topoTenant, p.shard.topoClient, p.entry); err != nil {
		return err
	}
	p.shard.topoOpened = false
	return nil
}

func (p *e2eRetireProposer) ProposeSourceCaptureRetire(_ context.Context, _ OperationID, body []byte) error {
	p.proposals++
	header, _, found := p.shard.topologySession(p.t, p.shard.pruneTenant, p.shard.pruneClient)
	if !found || header.Status != replicatedstate.SessionActive {
		return ErrTopologyConflict
	}
	sequence := header.HighSequence + 1
	cmd := p.shard.topologyCommand(p.t, replication.CommandSplitCaptureRetire, p.shard.pruneTenant, p.shard.pruneClient,
		header.ClientEpoch, sequence, header.AckThrough)
	cmd.Fingerprint, cmd.SplitCaptureRetire = sha256.Sum256(body), body
	p.shard.applyEncodedCommand(p.t, cmd)
	p.shard.pruneSeq = sequence
	cut, err := p.shard.machine.Snapshot()
	if err != nil {
		return err
	}
	_, found, err = cut.SplitCaptureActivationRecord()
	if closeErr := cut.Close(); err != nil || closeErr != nil || found {
		return errors.Join(err, closeErr, ErrTopologyConflict)
	}
	return p.entry()
}

type e2eSealProposer struct {
	t     testing.TB
	shard *e2eShard
}

func (p *e2eSealProposer) ProposeOwnershipTransition(_ context.Context, _ raftservice.ServingFence, raw []byte) error {
	idx := p.shard.nextIndex
	p.shard.nextIndex++
	if _, err := p.shard.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: idx, Term: p.shard.term, Type: pb.EntryNormal,
	}, raw); err != nil {
		return err
	}
	p.shard.binding = p.shard.currentState(p.t).Binding
	return nil
}

type e2ePruneProposer struct {
	t     testing.TB
	shard *e2eShard
	store *DurableRuntimeStore
	plan  *Plan
}

func (p *e2ePruneProposer) ProposeRetainedPrune(_ context.Context, op OperationID, _ raftservice.ServingFence, batch rangesplit.RetainedPruneBatch) error {
	if !p.shard.pruneOpened {
		p.shard.pruneEpoch = p.shard.openSession(p.t, replication.CommandAuthorityTopology, p.shard.pruneTenant, p.shard.pruneClient)
		p.shard.pruneSeq = 1
		p.shard.pruneOpened = true
	}
	cert, _, ok, err := p.store.LoadCutoverCertificate(p.plan.partitioner)
	if err != nil || !ok {
		return errors.Join(ErrTopologyConflict, err)
	}
	cut := cert.SourceCut()
	p.shard.pruneSeq++
	var mutations []replication.Mutation
	it := batch.Iterator()
	for it.Next() {
		doc := it.Document()
		mutations = append(mutations, replication.Mutation{
			Kind:                replication.MutationDeleteDigestEqual,
			Key:                 bytes.Clone(it.Key()),
			ExpectedValueLength: uint64(len(doc)),
			ExpectedValueDigest: sha256.Sum256(doc),
		})
	}
	st := p.shard.currentState(p.t)
	cmd := replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityTopology, Kind: replication.CommandRetainedPrune,
		Tenant: p.shard.pruneTenant, ClientID: p.shard.pruneClient, ClientEpoch: p.shard.pruneEpoch,
		ClientSequence: p.shard.pruneSeq, AckThrough: p.shard.pruneSeq - 1,
		Fingerprint: batch.Digest,
		RetainedPrune: replication.RetainedPruneProof{
			OperationDigest:   [32]byte(op),
			CertificateDigest: cert.Digest(),
			BatchDigest:       batch.Digest,
			DataChainDigest:   cut.DataChainDigest,
			EntryDigest:       cut.EntryDigest,
			BaseDigest:        cut.BaseDigest,
			CutApplied:        cut.Applied,
			CutTerm:           cut.Term,
			OwnershipEpoch:    st.Binding.OwnershipEpoch,
			RoutingVersion:    st.Binding.RoutingVersion,
			RouteGeneration:   st.Binding.RouteGeneration,
			RetainedRange:     st.Binding.OwnedRange,
		},
		Batches: []replication.RelationMutationBatch{
			{Relation: batch.Relation(), Mutations: mutations},
		},
	}
	p.shard.applyEncodedCommand(p.t, cmd)
	return nil
}

type e2eTailResolver struct {
	retained uint8
	child    uint8
	actions  *LocalChildActions
}

func (r e2eTailResolver) ResolveSplitTailSinks(_ context.Context, plan *Plan, observed Observation) ([]rangesplit.TailSink, error) {
	sinks := make([]rangesplit.TailSink, plan.childCount)
	sinks[r.retained] = func(rangesplit.TailBatch) error { return nil }
	set := *observed.Artifacts
	sinks[r.child] = func(batch rangesplit.TailBatch) error {
		return r.actions.ApplyTailBatch(plan, set, r.child, batch)
	}
	return sinks, nil
}

type e2eStageExecutor struct {
	source *LocalSourceActions
	child  *LocalChildActions
}

func (e e2eStageExecutor) ExecuteRemoteChildStage(_ context.Context, plan *Plan, observed Observation, child uint8) error {
	f, err := e.source.OpenChildArtifact(plan, *observed.Artifacts, child)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = e.child.ExecuteStageChild(plan, *observed.Artifacts, child, f)
	return err
}

type e2eCatalogAuthority struct {
	current *gateway.Snapshot
}

func (a *e2eCatalogAuthority) Publish(_ context.Context, expected uint64, next *gateway.Snapshot) error {
	if a.current.Generation() != expected {
		return gateway.ErrCatalogGenerationMismatch
	}
	a.current = next
	return nil
}

func (a *e2eCatalogAuthority) RetryPending(context.Context) error { return nil }

func (a *e2eCatalogAuthority) Read(context.Context) (*gateway.Snapshot, error) { return a.current, nil }

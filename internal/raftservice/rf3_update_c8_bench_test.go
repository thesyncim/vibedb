package raftservice

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type rf3NodeStoreMember struct {
	memberID  uint64
	store     *raftstore.NodeStore
	sequencer *raftstore.NodeSubmissionSequencer
	registry  *raftserve.Registry
	lanes     *multiraft.ExecutionLanes
	owners    *ExecutionOwners
	identity  raftmember.RuntimeIdentity
	command   CommandFence
	base      sqldriver.ReplicatedShardStoreIdentity
	syncCount atomic.Int64
	syncNanos atomic.Int64
}

type rf3NodeStoreCluster struct {
	members  [3]*rf3NodeStoreMember
	leader   int
	fence    ServingFence
	cancel   context.CancelFunc
	done     [3]chan error
	msgCount atomic.Int64
}

type rf3InMemoryOutbound struct {
	cluster *rf3NodeStoreCluster
	fromIdx int
	ctx     context.Context
	ch      [3]chan rafttransport.Inbound
}

func (o *rf3InMemoryOutbound) Send(msg raftmember.OutboundMessage) error {
	toIdx := int(msg.To) - 1
	if toIdx < 0 || toIdx >= len(o.cluster.members) || toIdx == o.fromIdx {
		return nil
	}
	// Clone message like real wire transport (which unmarshals into a fresh pb.Message).
	var cloned *pb.Message
	if msg.Message != nil {
		raw, err := proto.Marshal(msg.Message)
		if err != nil {
			return err
		}
		cloned = new(pb.Message)
		if err := proto.Unmarshal(raw, cloned); err != nil {
			return err
		}
	}
	o.cluster.msgCount.Add(1)
	in := rafttransport.Inbound{
		Group:     msg.Group,
		From:      msg.From,
		Message:   cloned,
		Authority: msg.Authority,
	}
	select {
	case o.ch[toIdx] <- in:
		return nil
	default:
		return rafttransport.ErrBackpressure
	}
}

func newRF3NodeStoreCluster(tb testing.TB, simFsync time.Duration) *rf3NodeStoreCluster {
	tb.Helper()
	dir := tb.TempDir()
	groupID := [16]byte{0x41, 0x42, 0x43, 0x44, 0x99}
	clusterID := [16]byte{0x11, 0x12, 0x13, 0x14, 0x99}
	clusterInc := [16]byte{0x21, 0x22, 0x23, 0x24, 0x99}
	shardInc := [16]byte{0x31, 0x32, 0x33, 0x34, 0x99}
	const topoEpoch = uint64(7)
	const allocGen = uint64(1)
	const dist = "default"
	const shard = "s0"

	bootIndex, bootTerm := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("raftsvc-rf3-bench-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &bootIndex,
			Term:      &bootTerm,
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}

	walKey := raftstore.Key{ID: "raftsvc-rf3-key", Wrapped: []byte("opaque-wrapped-key")}
	for i := range walKey.Material {
		walKey.Material[i] = byte(i + 1)
	}
	storeOpts := raftstore.NodeStoreOptions{
		MaxGroups:   4,
		ReaderSlots: 2,
	}

	cluster := &rf3NodeStoreCluster{}
	ctx, cancel := context.WithCancel(context.Background())
	cluster.cancel = cancel

	var outbounds [3]*rf3InMemoryOutbound
	for i := range 3 {
		outbounds[i] = &rf3InMemoryOutbound{cluster: cluster, fromIdx: i, ctx: ctx}
		for j := range 3 {
			outbounds[i].ch[j] = make(chan rafttransport.Inbound, 1024)
		}
	}

	for i := range 3 {
		memberID := uint64(i + 1)
		var nodeID [16]byte
		copy(nodeID[:], fmt.Sprintf("rf3-bench-node-%d", memberID))
		storeID := [16]byte{0x51, 0x52, 0x53, 0x54, byte(memberID)}
		node := raftstore.NodeIdentity{
			ClusterID: clusterID, ClusterIncarnation: clusterInc, NodeID: nodeID,
		}
		descriptor := raftstore.GroupDescriptor{
			TopologyRecoveryEpoch: topoEpoch,
			AllocationGeneration:  allocGen,
			MemberID:              memberID,
			GroupID:               groupID,
			ShardIncarnation:      shardInc,
			StoreID:               storeID,
			Distribution:          dist,
			Shard:                 shard,
		}
		boot := raftstore.NodeBootstrap{Descriptor: descriptor, Snapshot: bootstrap}
		memberDir := filepath.Join(dir, fmt.Sprintf("node-%d", memberID))
		if err := os.MkdirAll(memberDir, 0o755); err != nil {
			tb.Fatalf("node %d MkdirAll: %v", memberID, err)
		}
		store, err := raftstore.CreateNodeStore(filepath.Join(memberDir, "node"), node, walKey, []raftstore.NodeBootstrap{boot}, storeOpts)
		if err != nil {
			tb.Fatalf("node %d CreateNodeStore: %v", memberID, err)
		}
		if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
			tb.Fatalf("node %d BeginIncarnations: %v", memberID, err)
		}

		m := &rf3NodeStoreMember{memberID: memberID, store: store}
		store.SetDataSyncForTesting(func(file *os.File) error {
			t0 := time.Now()
			var err error
			if simFsync > 0 {
				time.Sleep(simFsync)
			} else {
				err = file.Sync()
			}
			m.syncCount.Add(1)
			m.syncNanos.Add(time.Since(t0).Nanoseconds())
			return err
		})

		sequencer, err := raftstore.NewNodeSubmissionSequencer(store, 64)
		if err != nil {
			tb.Fatalf("node %d NewNodeSubmissionSequencer: %v", memberID, err)
		}
		m.sequencer = sequencer

		group := store.Group(1)
		db, err := sqldriver.InitializeShardStore(
			filepath.Join(memberDir, "shard.vdb"),
			sqldriver.ShardStoreBinding{
				Distribution:         distribution.DistributionName(dist),
				Shard:                distribution.ShardID(shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(allocGen),
			},
		)
		if err != nil {
			tb.Fatalf("node %d InitializeShardStore: %v", memberID, err)
		}
		session, err := db.NewSession(ctx)
		if err != nil {
			tb.Fatalf("node %d NewSession: %v", memberID, err)
		}
		prepared, err := session.Prepare(ctx, `CREATE TABLE docs (PRIMARY KEY (id))`)
		if err == nil {
			_, err = prepared.Exec(ctx, nil)
		}
		if prepared != nil {
			err = errors.Join(err, prepared.Close())
		}
		err = errors.Join(err, session.Close())
		if err != nil {
			tb.Fatalf("node %d CREATE TABLE: %v", memberID, err)
		}

		authority := sqldriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 5,
			ProtectionEpoch:        7,
			OwnershipEpoch:         11,
			SchemaGeneration:       13,
			RoutingVersion:         17,
			RouteGeneration:        19,
		}
		base, err := raftmember.BindPreparedNodeSQL(group, db, authority, "docs")
		if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
			tb.Skipf("strict allocation unsupported: %v", err)
		}
		if err != nil {
			tb.Fatalf("node %d BindPreparedNodeSQL: %v", memberID, err)
		}
		m.base = base
		apply, _, err := raftmember.OpenPreparedNodeApply(
			group, db, authority, base, sqldriver.ReplicatedApplyOptions{
				MaxSessions: 64, RetryWindow: 8,
				TxnLimits: durable.TxnLimits{MaxCollections: 16, MaxDocuments: 1024, MaxBytes: 384 << 20},
				Placement: sqldriver.ReplicatedPlacementProfile{
					Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
					TupleVersion:  distribution.CurrentTupleVersion,
					MapperVersion: distribution.NativeMapperVersion,
					Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
				},
			},
		)
		if err != nil {
			tb.Fatalf("node %d OpenPreparedNodeApply: %v", memberID, err)
		}
		if _, err := apply.InstallSnapshot(bootstrap); err != nil {
			tb.Fatalf("node %d InstallSnapshot: %v", memberID, err)
		}
		identity, err := raftmember.RuntimeIdentityFromNodeGroup(group, apply)
		if err != nil {
			tb.Fatalf("node %d RuntimeIdentityFromNodeGroup: %v", memberID, err)
		}
		persistence, err := raftmember.BindNodeRuntimePersistence(store, sequencer, identity)
		if err != nil {
			tb.Fatalf("node %d BindNodeRuntimePersistence: %v", memberID, err)
		}
		rt, err := raftmember.AdoptNodeRuntime(persistence, db, apply)
		if err != nil {
			tb.Fatalf("node %d AdoptNodeRuntime: %v", memberID, err)
		}

		registry, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups:                  4,
			MaxOutstandingIdentities:   256,
			MaxOutstandingAttempts:     256,
			MaxWaiters:                 256,
			MaxAttemptsPerIdentity:     4,
			MaxRetainedCompletionBytes: 4 << 20,
		})
		if err != nil {
			tb.Fatalf("node %d NewRegistry: %v", memberID, err)
		}
		m.registry = registry

		hostLimits := multiraft.Limits{
			MaxGroups:       4,
			MaxQueueItems:   256,
			MaxQueueBytes:   4 * raftmodel.MaxInboundMessageBytes,
			MaxGroupItems:   256,
			MaxGroupBytes:   4 * raftmodel.MaxInboundMessageBytes,
			MaxOutboxItems:  256,
			MaxOutboxBytes:  4 * raftmodel.MaxInboundMessageBytes,
			MaxPendingTicks: 8,
		}
		lanes, err := registry.NewExecutionLanes(1, hostLimits)
		if err != nil {
			tb.Fatalf("node %d NewExecutionLanes: %v", memberID, err)
		}
		m.lanes = lanes
		if err := lanes.Add(rt); err != nil {
			tb.Fatalf("node %d lanes.Add: %v", memberID, err)
		}

		cmdFence := CommandFence{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: authority.ActivePolicyGeneration,
			ProtectionEpoch:        authority.ProtectionEpoch,
			OwnershipEpoch:         authority.OwnershipEpoch,
			SchemaGeneration:       authority.SchemaGeneration,
			RelationManifestDigest: identity.RelationManifestDigest,
			RoutingVersion:         authority.RoutingVersion,
			RouteGeneration:        authority.RouteGeneration,
		}
		m.identity = identity
		m.command = cmdFence

		owners, err := NewExecutionOwners(ExecutionOptions{
			Registry:      registry,
			Lanes:         lanes,
			Members:       []raftmember.RuntimeIdentity{identity},
			CommandFences: []CommandFence{cmdFence},
			ReadSources:   []ReadSource{apply},
			Outbound:      outbounds[i],
			Limits: Limits{
				MaxIngressItems:         256,
				MaxIngressBytes:         16 << 20,
				MaxPendingProposalItems: 256,
				MaxPendingProposalBytes: 16 << 20,
				MaxPendingReadItems:     256,
				MaxPendingReadBytes:     16 << 20,
				MaxPendingOutboundBytes: 4 << 20,
			},
		})
		if err != nil {
			tb.Fatalf("node %d NewExecutionOwners: %v", memberID, err)
		}
		m.owners = owners
		cluster.members[i] = m
	}

	// Start owner loops and async peer delivery goroutines.
	for i := range 3 {
		cluster.done[i] = make(chan error, 1)
		go func(idx int) {
			cluster.done[idx] <- cluster.members[idx].owners.Run(ctx)
		}(i)
		<-cluster.members[i].owners.Started()
	}
	for from := range 3 {
		for to := range 3 {
			if from == to {
				continue
			}
			ch := outbounds[from].ch[to]
			target := cluster.members[to].owners
			go func() {
				for {
					select {
					case <-ctx.Done():
						return
					case in := <-ch:
						_ = target.HandleInbound(ctx, in)
					}
				}
			}()
		}
	}

	// Elect node 0 as leader.
	initCtx, initCancel := context.WithTimeout(ctx, 10*time.Second)
	defer initCancel()
	if err := cluster.members[0].owners.Campaign(initCtx, cluster.members[0].identity.Group); err != nil {
		tb.Fatalf("Campaign: %v", err)
	}
	var state ServingState
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var err error
		state, err = cluster.members[0].owners.Probe(initCtx, cluster.members[0].identity.Group)
		if err == nil && state.Status.LeaderID == cluster.members[0].identity.MemberID && state.Status.Applied >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if state.Status.LeaderID != cluster.members[0].identity.MemberID || state.Status.Applied < 2 {
		tb.Fatalf("leader did not establish: state=%+v", state)
	}
	cluster.leader = 0
	cluster.fence = state.Fence()

	tb.Cleanup(func() { cluster.Close() })
	return cluster
}

func (c *rf3NodeStoreCluster) Close() {
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	for i := range 3 {
		if c.done[i] != nil {
			<-c.done[i]
			c.done[i] = nil
		}
	}
	for i := range 3 {
		m := c.members[i]
		if m == nil {
			continue
		}
		if m.registry != nil {
			_ = m.registry.Close()
		}
		if m.sequencer != nil {
			_ = m.sequencer.Close()
		}
		if m.store != nil {
			_ = m.store.Close()
		}
	}
}

func (c *rf3NodeStoreCluster) openClientSession(tb testing.TB, ctx context.Context, clientID uint64) uint64 {
	tb.Helper()
	leader := c.members[c.leader]
	cmd := rf3Command(leader.base, replication.CommandSessionOpen, 0, 1, nil)
	cmd.ClientID = replication.ID128{byte(clientID), byte(clientID >> 8), 0x88}
	cmd.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	raw := appendRF3Command(tb, cmd)
	data := make([]byte, len(raw))
	copy(data, raw)
	res, err := leader.owners.SubmitOwned(ctx, c.fence, data)
	if err != nil {
		tb.Fatalf("openClientSession(%d): %v", clientID, err)
	}
	completion, err := replication.OpenCompletion(res.Completion)
	if err != nil || completion.ClientEpoch == 0 {
		tb.Fatalf("openClientSession(%d) completion=%+v err=%v", clientID, completion, err)
	}
	return completion.ClientEpoch
}

func (c *rf3NodeStoreCluster) encodeUpdateCommand(tb testing.TB, clientID, epoch, seq uint64) []byte {
	tb.Helper()
	leader := c.members[c.leader]
	keyJSON := fmt.Appendf(nil, `"k%08d"`, clientID)
	keyBuf, ok := orderedkey.AppendJSONString(nil, keyJSON, orderedkey.Ascending)
	if !ok {
		tb.Fatal("encode primary key")
	}
	doc := fmt.Appendf(nil, `{"id":"k%08d","score":%d,"payload":"0123456789abcdef0123456789abcdef"}`, clientID, seq)
	mut := replication.Mutation{
		Kind:  replication.MutationPut,
		Key:   keyBuf,
		Value: doc,
	}
	cmd := rf3Command(leader.base, replication.CommandMutationBatch, epoch, seq, []replication.Mutation{mut})
	cmd.ClientID = replication.ID128{byte(clientID), byte(clientID >> 8), 0x88}
	cmd.Fingerprint = [32]byte{byte(clientID), byte(seq), byte(seq >> 8), byte(seq >> 16), byte(seq >> 24)}
	raw := appendRF3Command(tb, cmd)
	data := make([]byte, len(raw))
	copy(data, raw)
	return data
}

func BenchmarkRF3UpdateExisting(b *testing.B) {
	cases := []struct {
		name        string
		concurrency int
		simFsync    time.Duration
		clientGap   time.Duration
	}{
		{name: "RealSync_C1", concurrency: 1, simFsync: 0, clientGap: 0},
		{name: "RealSync_C8", concurrency: 8, simFsync: 0, clientGap: 0},
		{name: "RealSync_C8_Gap200us", concurrency: 8, simFsync: 0, clientGap: 200 * time.Microsecond},
		{name: "NVMe400us_C1", concurrency: 1, simFsync: 400 * time.Microsecond, clientGap: 0},
		{name: "NVMe400us_C8", concurrency: 8, simFsync: 400 * time.Microsecond, clientGap: 0},
		{name: "NVMe400us_C8_Gap250us", concurrency: 8, simFsync: 400 * time.Microsecond, clientGap: 250 * time.Microsecond},
		{name: "NVMe400us_C8_Gap400us", concurrency: 8, simFsync: 400 * time.Microsecond, clientGap: 400 * time.Microsecond},
		{name: "NVMe4ms_C1", concurrency: 1, simFsync: 4 * time.Millisecond, clientGap: 0},
		{name: "NVMe4ms_C8", concurrency: 8, simFsync: 4 * time.Millisecond, clientGap: 0},
		{name: "NVMe4ms_C8_Gap250us", concurrency: 8, simFsync: 4 * time.Millisecond, clientGap: 250 * time.Microsecond},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			cluster := newRF3NodeStoreCluster(b, tc.simFsync)
			ctx := context.Background()
			epochs := make([]uint64, tc.concurrency)
			for w := range tc.concurrency {
				epochs[w] = cluster.openClientSession(b, ctx, uint64(w+1))
				// Seed initial row so all measured ops are updates.
				seed := cluster.encodeUpdateCommand(b, uint64(w+1), epochs[w], 2)
				if _, err := cluster.members[cluster.leader].owners.SubmitOwned(ctx, cluster.fence, seed); err != nil {
					b.Fatalf("seed row %d: %v", w+1, err)
				}
			}

			leader := cluster.members[cluster.leader]
			leaderSyncsBefore := leader.syncCount.Load()
			leaderSyncNanosBefore := leader.syncNanos.Load()
			follower1SyncsBefore := cluster.members[1].syncCount.Load()
			follower2SyncsBefore := cluster.members[2].syncCount.Load()
			seqStatsBefore := leader.sequencer.Stats()
			metricsBefore := leader.owners.ProgressMetrics()

			latencies := make([]time.Duration, 0, b.N)
			var latMu sync.Mutex

			b.ReportAllocs()
			b.ResetTimer()
			start := time.Now()
			if tc.concurrency == 1 {
				for i := range b.N {
					data := cluster.encodeUpdateCommand(b, 1, epochs[0], uint64(i+3))
					opStart := time.Now()
					if _, err := leader.owners.SubmitOwned(ctx, cluster.fence, data); err != nil {
						b.Fatal(err)
					}
					latencies = append(latencies, time.Since(opStart))
				}
			} else {
				var wg sync.WaitGroup
				perWorker := max(1, b.N/tc.concurrency)
				rem := b.N - perWorker*tc.concurrency
				for w := range tc.concurrency {
					n := perWorker
					if w < rem {
						n++
					}
					wg.Add(1)
					go func(workerID, epoch uint64, iters int) {
						defer wg.Done()
						local := make([]time.Duration, 0, iters)
						if tc.clientGap > 0 {
							// Stagger initial start across clients like real pgwire connections.
							time.Sleep(time.Duration(workerID-1) * (tc.clientGap / time.Duration(tc.concurrency)))
						}
						for i := range iters {
							if tc.clientGap > 0 && i > 0 {
								time.Sleep(tc.clientGap)
							}
							data := cluster.encodeUpdateCommand(b, workerID, epoch, uint64(i+3))
							opStart := time.Now()
							if _, err := leader.owners.SubmitOwned(ctx, cluster.fence, data); err != nil {
								b.Error(err)
								return
							}
							local = append(local, time.Since(opStart))
						}
						latMu.Lock()
						latencies = append(latencies, local...)
						latMu.Unlock()
					}(uint64(w+1), epochs[w], n)
				}
				wg.Wait()
			}
			elapsed := time.Since(start)
			b.StopTimer()

			leaderSyncs := leader.syncCount.Load() - leaderSyncsBefore
			leaderSyncNanos := leader.syncNanos.Load() - leaderSyncNanosBefore
			followerSyncs := (cluster.members[1].syncCount.Load() - follower1SyncsBefore) +
				(cluster.members[2].syncCount.Load() - follower2SyncsBefore)
			seqStatsAfter := leader.sequencer.Stats()
			metricsAfter := leader.owners.ProgressMetrics()
			_ = metricsBefore
			_ = metricsAfter
			waves := seqStatsAfter.ReadyWavesSucceeded - seqStatsBefore.ReadyWavesSucceeded
			waveDurNanos := seqStatsAfter.ReadyWaveDurationNanos - seqStatsBefore.ReadyWaveDurationNanos
			if waves > 0 {
				b.ReportMetric(float64(waveDurNanos)/float64(waves)/1e3, "wave-dur-us")
			}

			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "ops/s")
			if leaderSyncs > 0 {
				b.ReportMetric(float64(b.N)/float64(leaderSyncs), "proposals/leader-fsync")
				b.ReportMetric(float64(leaderSyncNanos)/float64(leaderSyncs)/1e3, "avg-fsync-us")
			}
			if followerSyncs > 0 {
				b.ReportMetric(float64(b.N)/(float64(followerSyncs)/2.0), "proposals/follower-fsync")
			}
			if len(latencies) > 0 {
				slices.Sort(latencies)
				p50 := latencies[len(latencies)/2]
				p99 := latencies[(len(latencies)*99)/100]
				b.ReportMetric(float64(p50.Microseconds())/1000.0, "p50-ms")
				b.ReportMetric(float64(p99.Microseconds())/1000.0, "p99-ms")
			}
		})
	}
}

func TestRF3NonBlockingProposalCoalescing(t *testing.T) {
	cluster := newRF3NodeStoreCluster(t, 400*time.Microsecond)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	const concurrency = 8
	const opsPerClient = 40
	epochs := make([]uint64, concurrency)
	for w := range concurrency {
		epochs[w] = cluster.openClientSession(t, ctx, uint64(w+1))
		seed := cluster.encodeUpdateCommand(t, uint64(w+1), epochs[w], 2)
		if _, err := cluster.members[cluster.leader].owners.SubmitOwned(ctx, cluster.fence, seed); err != nil {
			t.Fatalf("seed row %d: %v", w+1, err)
		}
	}

	leader := cluster.members[cluster.leader]
	leaderSyncsBefore := leader.syncCount.Load()
	follower1Before := cluster.members[1].syncCount.Load()
	follower2Before := cluster.members[2].syncCount.Load()

	var wg sync.WaitGroup
	for w := range concurrency {
		wg.Add(1)
		go func(workerID, epoch uint64) {
			defer wg.Done()
			// Stagger clients by 25us each and sleep 200us between ops like real pgwire+gateway RTT.
			time.Sleep(time.Duration(workerID-1) * 25 * time.Microsecond)
			for i := range opsPerClient {
				if i > 0 {
					time.Sleep(200 * time.Microsecond)
				}
				data := cluster.encodeUpdateCommand(t, workerID, epoch, uint64(i+3))
				if _, err := leader.owners.SubmitOwned(ctx, cluster.fence, data); err != nil {
					t.Errorf("worker %d op %d: %v", workerID, i, err)
					return
				}
			}
		}(uint64(w+1), epochs[w])
	}
	wg.Wait()

	totalOps := float64(concurrency * opsPerClient)
	leaderSyncs := leader.syncCount.Load() - leaderSyncsBefore
	followerSyncs := (cluster.members[1].syncCount.Load() - follower1Before) +
		(cluster.members[2].syncCount.Load() - follower2Before)
	if leaderSyncs <= 0 || followerSyncs <= 0 {
		t.Fatalf("expected positive fsync counts: leader=%d follower=%d", leaderSyncs, followerSyncs)
	}
	leaderRatio := totalOps / float64(leaderSyncs)
	followerRatio := totalOps / (float64(followerSyncs) / 2.0)
	t.Logf("RF3 C8 (200us gap): ops=%.0f leaderSyncs=%d (%.2f/fsync) followerSyncs=%d (%.2f/fsync)",
		totalOps, leaderSyncs, leaderRatio, followerSyncs, followerRatio)
	// Under -race or heavy CPU contention, goroutine wakeups can jitter, so require
	// clear multi-client coalescing (>= 4.0/fsync; typically ~7.5-7.9/fsync without -race).
	if leaderRatio < 4.0 {
		t.Fatalf("leader coalescing too low: %.2f proposals/fsync (want >= 4.0)", leaderRatio)
	}

	// Verify C8 -> C1 drop-off adapts cleanly without stalling.
	for i := range 10 {
		data := cluster.encodeUpdateCommand(t, 1, epochs[0], uint64(opsPerClient+i+3))
		if _, err := leader.owners.SubmitOwned(ctx, cluster.fence, data); err != nil {
			t.Fatalf("post-C8 C1 op %d: %v", i, err)
		}
	}
}

func TestProposalWaveFlushDoesNotOverwriteControlBarrier(t *testing.T) {
	host := &readyFenceOwnerHost{
		firstRunEntered: make(chan struct{}),
		releaseFirstRun: make(chan struct{}),
		campaignRun:     make(chan int, 4),
	}
	group := raftmember.GroupKey{GroupID: [16]byte{1}}
	owner := &Owner{
		host:         host,
		limits:       Limits{MaxIngressItems: 16, MaxIngressBytes: 1024},
		ingress:      make(chan ownerRequest, 16),
		ready:        make(chan struct{}),
		done:         make(chan struct{}),
		pendingReads: make(map[[16]byte]*readDelivery),
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- owner.Run(ctx) }()
	<-owner.ready
	<-host.firstRunEntered

	prop1Reply := newOwnerReplySlot()
	barrierAReply := newOwnerReplySlot()
	prop2Reply := newOwnerReplySlot()
	barrierBReply := newOwnerReplySlot()

	for _, req := range []ownerRequest{
		{kind: requestProposal, group: group, data: []byte{1}, reply: prop1Reply, bytes: 1},
		{kind: requestCampaign, group: group, reply: barrierAReply, bytes: 1},
		{kind: requestProposal, group: group, data: []byte{2}, reply: prop2Reply, bytes: 1},
		{kind: requestCampaign, group: group, reply: barrierBReply, bytes: 1},
	} {
		if err := owner.publish(req); err != nil {
			t.Fatal(err)
		}
	}

	close(host.releaseFirstRun)

	waitSlot := func(name string, slot *ownerReplySlot) {
		t.Helper()
		select {
		case <-slot.done:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s timed out waiting for reply (dropped/overwritten barrier)", name)
		}
	}
	waitSlot("prop1", prop1Reply)
	waitSlot("barrierA", barrierAReply)
	waitSlot("prop2", prop2Reply)
	waitSlot("barrierB", barrierBReply)

	cancel()
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner shutdown=%v", err)
	}
	if owner.ingressItems.Load() != 0 || owner.ingressBytes.Load() != 0 {
		t.Fatalf("ingress accounting leaked: items=%d bytes=%d", owner.ingressItems.Load(), owner.ingressBytes.Load())
	}
}

type multiGroupWaveTestHost struct {
	readyFenceOwnerHost
	asyncNotify chan struct{}
}

func (h *multiGroupWaveTestHost) AsyncNotify() <-chan struct{} { return h.asyncNotify }
func (h *multiGroupWaveTestHost) WakePipelined()               {}
func (h *multiGroupWaveTestHost) RunOne() (multiraft.Progress, bool, error) {
	return multiraft.Progress{}, false, nil
}

func TestProposalWaveMultiGroupIsolation(t *testing.T) {
	host := &multiGroupWaveTestHost{
		asyncNotify: make(chan struct{}, 1),
	}
	const singletonTrials = 8
	groupA := raftmember.GroupKey{GroupID: [16]byte{0x0A}}
	members := map[raftmember.GroupKey]ownerMember{
		groupA: {},
	}
	groupBs := make([]raftmember.GroupKey, singletonTrials)
	for i := range groupBs {
		groupBs[i] = raftmember.GroupKey{GroupID: [16]byte{0x0B, byte(i + 1)}}
		members[groupBs[i]] = ownerMember{}
	}
	owner := &Owner{
		host:         host,
		members:      members,
		limits:       Limits{MaxIngressItems: 32, MaxIngressBytes: 4096},
		ingress:      make(chan ownerRequest, 32),
		ready:        make(chan struct{}),
		done:         make(chan struct{}),
		pendingReads: make(map[[16]byte]*readDelivery),
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- owner.Run(ctx) }()
	<-owner.ready

	// Simulate 4 pending proposals on groupA (e.g. slow/partitioned wave).
	owner.pendingProposalCount.Add(4)
	// Seed one in-flight proposal on groupA so subsequent pairs enter
	// evaluateProposalWave with pending >= 2 and arm groupA's 20ms concurrency
	// window immediately without blocking the test for 20ms.
	seedSlot := newOwnerReplySlot()
	if err := owner.publish(ownerRequest{
		kind: requestProposal, group: groupA, data: []byte{1}, reply: seedSlot, bytes: 1,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-seedSlot.done:
	case <-time.After(2 * time.Second):
		t.Fatal("groupA seed proposal timed out")
	}

	// Send singleton proposals across fresh idle groups while groupA's 20ms
	// concurrency window is freshly active and pendingProposalCount >= 4.
	// Using multiple trials with a minimum-latency check filters out isolated
	// scheduler preemption blips while still catching any per-proposal coalescing
	// wait (450us from leaked pendingProposalCount, or 20ms from shared groupA
	// wave state) because every trial refreshes groupA's 20ms window first.
	maxSingletonWait := 350 * time.Microsecond
	if raceEnabled {
		// Under -race on shared CI runners, raw channel round-trips can exceed
		// 450us even with zero coalescing wait, but must still stay well below
		// groupA's 20ms concurrency window.
		maxSingletonWait = 5 * time.Millisecond
	}
	minElapsed := time.Duration(1<<63 - 1)
	var samples [singletonTrials]time.Duration
	for i, groupB := range groupBs {
		// Refresh groupA's 20ms concurrency window by publishing 2 proposals
		// back-to-back (collector flushes as soon as queued reaches target=2,
		// keeping stateA.concurrentUntil freshly armed at now + 20ms).
		slotA1 := newOwnerReplySlot()
		slotA2 := newOwnerReplySlot()
		if err := owner.publish(ownerRequest{
			kind: requestProposal, group: groupA, data: []byte{byte(i*2 + 2)}, reply: slotA1, bytes: 1,
		}); err != nil {
			t.Fatal(err)
		}
		if err := owner.publish(ownerRequest{
			kind: requestProposal, group: groupA, data: []byte{byte(i*2 + 3)}, reply: slotA2, bytes: 1,
		}); err != nil {
			t.Fatal(err)
		}
		for _, slot := range []*ownerReplySlot{slotA1, slotA2} {
			select {
			case <-slot.done:
			case <-time.After(2 * time.Second):
				t.Fatalf("trial %d: groupA wave proposal timed out", i)
			}
		}

		// Now send a single proposal for an idle groupB. It must NOT wait
		// 450us or 20ms for groupA.
		owner.pendingProposalCount.Add(1)
		slotB := newOwnerReplySlot()
		t0 := time.Now()
		if err := owner.publish(ownerRequest{
			kind: requestProposal, group: groupB, data: []byte{0xBB}, reply: slotB, bytes: 1,
		}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-slotB.done:
			elapsed := time.Since(t0)
			samples[i] = elapsed
			if elapsed < minElapsed {
				minElapsed = elapsed
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("trial %d: groupB proposal timed out", i)
		}
		owner.pendingProposalCount.Add(-1)
	}
	if minElapsed > maxSingletonWait {
		t.Fatalf("groupB singleton proposals stalled behind groupA's concurrency window: min=%v > %v (samples=%v)",
			minElapsed, maxSingletonWait, samples)
	}

	owner.pendingProposalCount.Add(-4)
	cancel()
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner shutdown=%v", err)
	}
}

func TestRF3ParallelAppendSendsMsgAppWhileLeaderFsyncBlocked(t *testing.T) {
	cluster := newRF3NodeStoreCluster(t, 100*time.Microsecond)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	epoch := cluster.openClientSession(t, ctx, 1)
	seed := cluster.encodeUpdateCommand(t, 1, epoch, 2)
	if _, err := cluster.members[cluster.leader].owners.SubmitOwned(ctx, cluster.fence, seed); err != nil {
		t.Fatalf("seed row: %v", err)
	}

	leader := cluster.members[cluster.leader]
	leaderEntered := make(chan struct{})
	leaderRelease := make(chan struct{})
	var leaderReleaseOnce sync.Once
	releaseLeader := func() { leaderReleaseOnce.Do(func() { close(leaderRelease) }) }
	t.Cleanup(releaseLeader)

	var leaderGated atomic.Bool
	leader.store.SetDataSyncForTesting(func(file *os.File) error {
		if leaderGated.CompareAndSwap(false, true) {
			close(leaderEntered)
			<-leaderRelease
		}
		leader.syncCount.Add(1)
		return nil
	})

	followerDone := make(chan int, 4)
	for i := 1; i < 3; i++ {
		m := cluster.members[i]
		idx := i
		m.store.SetDataSyncForTesting(func(file *os.File) error {
			m.syncCount.Add(1)
			select {
			case followerDone <- idx:
			default:
			}
			return nil
		})
	}

	submitDone := make(chan error, 1)
	go func() {
		data := cluster.encodeUpdateCommand(t, 1, epoch, 3)
		_, err := leader.owners.SubmitOwned(ctx, cluster.fence, data)
		submitDone <- err
	}()

	select {
	case <-leaderEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not enter local WAL fsync")
	}

	// Raft §10.2.1 Parallel Append liveness: at least one follower must receive
	// MsgApp and complete its own WAL fsync while the leader's fsync is still blocked.
	select {
	case peer := <-followerDone:
		t.Logf("follower %d completed WAL fsync while leader fsync was still blocked", peer)
	case <-time.After(5 * time.Second):
		t.Fatal("followers did not receive MsgApp / fsync while leader fsync was blocked (parallel append broken)")
	}

	// Raft safety / crash durability: leader must NOT commit/apply/acknowledge
	// the proposal while its own local WAL fsync has not yet completed.
	select {
	case err := <-submitDone:
		t.Fatalf("proposal completed while leader local WAL fsync was still blocked (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}

	releaseLeader()

	select {
	case err := <-submitDone:
		if err != nil {
			t.Fatalf("proposal failed after releasing leader fsync: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("proposal did not complete after releasing leader fsync")
	}
}

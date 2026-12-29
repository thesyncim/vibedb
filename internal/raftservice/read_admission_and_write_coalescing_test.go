package raftservice

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pkg/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
	pb "go.etcd.io/raft/v3/raftpb"
)

type monotonicTestClock struct {
	start  time.Time
	offset atomic.Int64
}

func (c *monotonicTestClock) Now() (time.Duration, error) {
	return time.Duration(c.offset.Load()) + time.Since(c.start), nil
}

type singleNodeExecutionFixture struct {
	store     *raftstore.NodeStore
	sequencer *raftstore.NodeSubmissionSequencer
	registry  *raftserve.Registry
	lanes     *multiraft.ExecutionLanes
	lane      *multiraft.ExecutionLane
	owners    *ExecutionOwners
	identity  raftmember.RuntimeIdentity
	command   CommandFence
	base      clusterdriver.ReplicatedShardStoreIdentity
	fence     ServingFence
	cancel    context.CancelFunc
	done      chan error
	syncCount atomic.Int64
	rawClock  *monotonicTestClock
}

func newSingleNodeExecutionFixture(
	tb testing.TB,
	enableReadAuthority bool,
) *singleNodeExecutionFixture {
	tb.Helper()
	dir := tb.TempDir()
	groupID := [16]byte{0x41, 0x42, 0x43, 0x44, 1}
	clusterID := [16]byte{0x11, 0x12, 0x13, 0x14, 1}
	clusterInc := [16]byte{0x21, 0x22, 0x23, 0x24, 1}
	shardInc := [16]byte{0x31, 0x32, 0x33, 0x34, 1}
	storeID := [16]byte{0x51, 0x52, 0x53, 0x54, 1}
	var nodeID [16]byte
	copy(nodeID[:], []byte("raftsvc-bench-01"))

	const memberID = uint64(1)
	const topoEpoch = uint64(7)
	const allocGen = uint64(1)
	const dist = "default"
	const shard = "s0"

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
	bootIndex, bootTerm := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("raftsvc-single-node-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &bootIndex,
			Term:      &bootTerm,
			ConfState: &pb.ConfState{Voters: []uint64{memberID}},
		},
	}
	boot := raftstore.NodeBootstrap{
		Descriptor: descriptor,
		Snapshot:   bootstrap,
	}
	walKey := raftstore.Key{ID: "raftsvc-bench-key", Wrapped: []byte("opaque-wrapped-key")}
	for i := range walKey.Material {
		walKey.Material[i] = byte(i + 1)
	}
	storeOpts := raftstore.NodeStoreOptions{
		MaxWaveBytes:       2 << 20,
		MaxSegmentEvents:   1024,
		RecentWaves:        256,
		MaxEntriesPerGroup: 1024,
		ReaderSlots:        2,
		MaxGroups:          4,
	}
	store, err := raftstore.CreateNodeStore(filepath.Join(dir, "node"), node, walKey, []raftstore.NodeBootstrap{boot}, storeOpts)
	if err != nil {
		tb.Fatalf("CreateNodeStore: %v", err)
	}
	if _, err := store.BeginIncarnations([]uint64{memberID}); err != nil {
		_ = store.Close()
		tb.Fatalf("BeginIncarnations: %v", err)
	}

	f := &singleNodeExecutionFixture{store: store}
	store.SetDataSyncForTesting(func(file *os.File) error {
		f.syncCount.Add(1)
		return file.Sync()
	})

	sequencer, err := raftstore.NewNodeSubmissionSequencer(store, 64)
	if err != nil {
		_ = store.Close()
		tb.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}
	f.sequencer = sequencer

	group := store.Group(1)
	db, err := clusterdriver.InitializeShardStore(
		filepath.Join(dir, "shard.vdb"),
		clusterdriver.ShardStoreBinding{
			Distribution:         distribution.DistributionName(dist),
			Shard:                distribution.ShardID(shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(allocGen),
		},
	)
	if err != nil {
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("InitializeShardStore: %v", err)
	}
	session, err := db.NewSession(context.Background())
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("NewSession: %v", err)
	}
	prepared, err := session.Prepare(context.Background(), `CREATE TABLE docs (PRIMARY KEY (id))`)
	if err == nil {
		_, err = prepared.Exec(context.Background(), nil)
	}
	if prepared != nil {
		err = errors.Join(err, prepared.Close())
	}
	err = errors.Join(err, session.Close())
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("CREATE TABLE: %v", err)
	}

	authority := clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5,
		ProtectionEpoch:        7,
		OwnershipEpoch:         11,
		SchemaGeneration:       13,
		RoutingVersion:         17,
		RouteGeneration:        19,
	}
	base, err := raftmember.BindPreparedNodeSQL(group, db, authority, "docs")
	if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Skipf("strict allocation unsupported: %v", err)
	}
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("BindPreparedNodeSQL: %v", err)
	}
	apply, _, err := raftmember.OpenPreparedNodeApply(
		group, db, authority, base, clusterdriver.ReplicatedApplyOptions{
			MaxSessions: 64, RetryWindow: 8,
			TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 1024, MaxBytes: 384 << 20},
			Placement: clusterdriver.ReplicatedPlacementProfile{
				Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
				TupleVersion:  distribution.CurrentTupleVersion,
				MapperVersion: distribution.NativeMapperVersion,
				Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			},
		},
	)
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("OpenPreparedNodeApply: %v", err)
	}
	if _, err := apply.InstallSnapshot(bootstrap); err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("InstallSnapshot: %v", err)
	}
	identity, err := raftmember.RuntimeIdentityFromNodeGroup(group, apply)
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("RuntimeIdentityFromNodeGroup: %v", err)
	}
	persistence, err := raftmember.BindNodeRuntimePersistence(store, sequencer, identity)
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("BindNodeRuntimePersistence: %v", err)
	}
	rt, err := raftmember.AdoptNodeRuntime(persistence, db, apply)
	if err != nil {
		_ = db.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("AdoptNodeRuntime: %v", err)
	}
	if enableReadAuthority {
		policy := raftauthority.ReadAuthorityPolicy{
			Enabled:        true,
			PolicyVersion:  1,
			MaxGrant:       60 * time.Second,
			ClockRatePPM:   100_000,
			RoundingMargin: time.Millisecond,
			Voters:         []uint64{memberID},
			Capabilities: []raftauthority.VoterCapability{
				{MemberID: memberID, PolicyVersion: 1, Enabled: true},
			},
		}
		quarantine, qErr := policy.QuarantineDuration()
		if qErr != nil {
			_ = rt.Close()
			_ = sequencer.Close()
			_ = store.Close()
			tb.Fatalf("QuarantineDuration: %v", qErr)
		}
		rawClock := &monotonicTestClock{start: time.Now()}
		f.rawClock = rawClock
		clock := raftauthority.NewCheckedClock(rawClock)
		if err := rt.ConfigureReadAuthority(raftmember.ReadAuthorityOptions{
			Policy: policy,
			Clock:  clock,
		}); err != nil {
			_ = rt.Close()
			_ = sequencer.Close()
			_ = store.Close()
			tb.Fatalf("ConfigureReadAuthority: %v", err)
		}
		// Advance past restart quarantine so election and read authority can start immediately.
		rawClock.offset.Store(int64(quarantine + time.Second))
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
		_ = rt.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("NewRegistry: %v", err)
	}
	f.registry = registry

	hostLimits := multiraft.Limits{
		MaxGroups:       4,
		MaxQueueItems:   256,
		MaxQueueBytes:   4 * raftmodel.MaxInboundMessageBytes,
		MaxGroupItems:   256,
		MaxGroupBytes:   4 * raftmodel.MaxInboundMessageBytes,
		MaxOutboxItems:  64,
		MaxOutboxBytes:  2 * raftmodel.MaxInboundMessageBytes,
		MaxPendingTicks: 8,
	}
	lanes, err := registry.NewExecutionLanes(1, hostLimits)
	if err != nil {
		_ = rt.Close()
		_ = registry.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("NewExecutionLanes: %v", err)
	}
	f.lanes = lanes
	if err := lanes.Add(rt); err != nil {
		_ = rt.Close()
		_ = lanes.Close()
		_ = registry.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("lanes.Add: %v", err)
	}
	lane, err := lanes.OwnerLane(0)
	if err != nil {
		tb.Fatalf("OwnerLane: %v", err)
	}
	f.lane = lane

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
	f.identity = identity
	f.command = cmdFence

	owners, err := NewExecutionOwners(ExecutionOptions{
		Registry:      registry,
		Lanes:         lanes,
		Members:       []raftmember.RuntimeIdentity{identity},
		CommandFences: []CommandFence{cmdFence},
		ReadSources:   []ReadSource{apply},
		Outbound:      executionTestOutbound{},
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
		_ = lanes.Close()
		_ = registry.Close()
		_ = sequencer.Close()
		_ = store.Close()
		tb.Fatalf("NewExecutionOwners: %v", err)
	}
	f.owners = owners

	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.done = make(chan error, 1)
	go func() { f.done <- owners.Run(ctx) }()
	<-owners.Started()

	initCtx, initCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer initCancel()
	if err := owners.Campaign(initCtx, identity.Group); err != nil {
		f.Close()
		tb.Fatalf("Campaign: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		state, probeErr := owners.Probe(initCtx, identity.Group)
		if probeErr == nil && state.Status.LeaderID == memberID && state.Status.Applied >= 2 {
			f.fence = state.Fence()
			break
		}
		if time.Now().After(deadline) {
			f.Close()
			tb.Fatalf("leader election timed out: state=%+v err=%v", state, probeErr)
		}
		time.Sleep(5 * time.Millisecond)
	}

	f.base = base

	if enableReadAuthority {
		if err := owners.EnsureReadAuthorityRound(identity.Group); err != nil {
			f.Close()
			tb.Fatalf("EnsureReadAuthorityRound: %v", err)
		}
		var cut LinearizablePointReadCut
		err := owners.ReadLinearizablePointInto(initCtx, LinearizablePointReadRequest{
			Capability: serviceauthz.CapabilityDataRead,
			Fence:      f.fence,
		}, &cut)
		if err != nil {
			f.Close()
			tb.Fatalf("warm ReadLinearizablePointInto: %v", err)
		}
		if err := cut.Close(); err != nil {
			f.Close()
			tb.Fatalf("warm cut.Close: %v", err)
		}
	}

	tb.Cleanup(func() { f.Close() })
	return f
}

func (f *singleNodeExecutionFixture) Close() {
	if f.cancel != nil {
		f.cancel()
		f.cancel = nil
	}
	if f.done != nil {
		<-f.done
		f.done = nil
	}
	if f.registry != nil {
		_ = f.registry.Close()
		f.registry = nil
	}
	if f.sequencer != nil {
		_ = f.sequencer.Close()
		f.sequencer = nil
	}
	if f.store != nil {
		_ = f.store.Close()
		f.store = nil
	}
}

func (f *singleNodeExecutionFixture) openClientSession(tb testing.TB, ctx context.Context, clientID uint64) uint64 {
	tb.Helper()
	cmd := rf3Command(f.base, replication.CommandSessionOpen, 0, 1, nil)
	cmd.ClientID = replication.ID128{byte(clientID), byte(clientID >> 8), 0x77}
	cmd.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	raw := appendRF3Command(tb, cmd)
	data := make([]byte, len(raw))
	copy(data, raw)
	res, err := f.owners.SubmitOwned(ctx, f.fence, data)
	if err != nil {
		tb.Fatalf("openClientSession(%d): %v", clientID, err)
	}
	completion, err := replication.OpenCompletion(res.Completion)
	if err != nil || completion.ClientEpoch == 0 {
		tb.Fatalf("openClientSession(%d) completion=%+v err=%v", clientID, completion, err)
	}
	return completion.ClientEpoch
}

func (f *singleNodeExecutionFixture) encodeMutationCommand(tb testing.TB, clientID, epoch, seq uint64) []byte {
	tb.Helper()
	key, ok := orderedkey.AppendJSONString(nil, []byte(`"k1"`), orderedkey.Ascending)
	if !ok {
		tb.Fatal("encode primary key")
	}
	cmd := rf3Command(f.base, replication.CommandMutationBatch, epoch, seq, []replication.Mutation{{
		Kind:  replication.MutationPut,
		Key:   key,
		Value: []byte(`{"id":"k1","v":1}`),
	}})
	cmd.ClientID = replication.ID128{byte(clientID), byte(clientID >> 8), 0x77}
	cmd.Fingerprint = [32]byte{byte(clientID), byte(seq), byte(seq >> 8), byte(seq >> 16), byte(seq >> 24)}
	raw := appendRF3Command(tb, cmd)
	data := make([]byte, len(raw))
	copy(data, raw)
	return data
}

func TestLockFreeReadAdmissionConcurrentShutdownAndFenceRaces(t *testing.T) {
	f := newSingleNodeExecutionFixture(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var stopWriters atomic.Bool
	var readsSucceeded atomic.Int64
	var writesSucceeded atomic.Int64
	var wg sync.WaitGroup

	// 8 concurrent readers hammering ReadLinearizablePointInto.
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := LinearizablePointReadRequest{
				Capability: serviceauthz.CapabilityDataRead,
				Fence:      f.fence,
			}
			readKey, _ := orderedkey.AppendJSONString(nil, []byte(`"k1"`), orderedkey.Ascending)
			var buf [1024]byte
			for {
				var cut LinearizablePointReadCut
				err := f.owners.ReadLinearizablePointInto(ctx, req, &cut)
				if err != nil {
					if errors.Is(err, ErrOwnerClosed) || errors.Is(err, multiraft.ErrHostClosed) ||
						errors.Is(err, context.Canceled) ||
						(stopWriters.Load() && errors.Is(err, ErrServingFence)) {
						return
					}
					t.Errorf("unexpected read error: %v", err)
					return
				}
				if _, err := cut.PointReadInto(ctx, 1, readKey, replication.MaxMutationValueBytes, buf[:0]); err != nil {
					_ = cut.Close()
					if errors.Is(err, ErrOwnerClosed) || errors.Is(err, multiraft.ErrHostClosed) ||
						errors.Is(err, context.Canceled) ||
						(stopWriters.Load() && (errors.Is(err, ErrServingFence) ||
							errors.Is(err, sqldriver.ErrReplicatedApplyClosed))) {
						return
					}
					t.Errorf("unexpected cut.PointReadInto error: %v", err)
					return
				}
				if err := cut.Close(); err != nil {
					t.Errorf("cut.Close error: %v", err)
					return
				}
				readsSucceeded.Add(1)
			}
		}()
	}

	// Concurrent writer invalidating and refreshing the read-authority snapshot.
	writerEpoch := f.openClientSession(t, ctx, 1)
	var seq atomic.Uint64
	seq.Store(1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopWriters.Load() {
			n := seq.Add(1)
			data := f.encodeMutationCommand(t, 1, writerEpoch, n)
			if _, err := f.owners.SubmitOwned(ctx, f.fence, data); err != nil {
				if errors.Is(err, ErrOwnerClosed) || errors.Is(err, multiraft.ErrHostClosed) ||
					errors.Is(err, context.Canceled) ||
					(stopWriters.Load() && (errors.Is(err, ErrOutcomeUnknown) ||
						errors.Is(err, raftserve.ErrProposalRefused) ||
						errors.Is(err, ErrServingFence))) {
					return
				}
				t.Errorf("unexpected write error: %v", err)
				return
			}
			writesSucceeded.Add(1)
			if n >= 20 {
				return
			}
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for readsSucceeded.Load() < 200 || writesSucceeded.Load() < 10 {
		if time.Now().After(deadline) {
			t.Fatalf("insufficient progress before shutdown: reads=%d writes=%d",
				readsSucceeded.Load(), writesSucceeded.Load())
		}
		time.Sleep(2 * time.Millisecond)
	}
	stopWriters.Store(true)
	f.cancel()
	wg.Wait()

	if readsSucceeded.Load() < 200 {
		t.Fatalf("expected >=200 warm reads, got %d", readsSucceeded.Load())
	}
	var cut LinearizablePointReadCut
	if err := f.owners.ReadLinearizablePointInto(ctx, LinearizablePointReadRequest{
		Capability: serviceauthz.CapabilityDataRead,
		Fence:      f.fence,
	}, &cut); !errors.Is(err, ErrOwnerClosed) && !errors.Is(err, multiraft.ErrHostClosed) {
		t.Fatalf("post-shutdown read err=%v want ErrOwnerClosed/ErrHostClosed", err)
	}
}

func TestLockFreeReadAdmissionClockFaultFallsBackToReadIndex(t *testing.T) {
	f := newSingleNodeExecutionFixture(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Warm the lock-free readAuthoritySnap.
	req := LinearizablePointReadRequest{
		Capability: serviceauthz.CapabilityDataRead,
		Fence:      f.fence,
	}
	var warm LinearizablePointReadCut
	if err := f.owners.ReadLinearizablePointInto(ctx, req, &warm); err != nil {
		t.Fatalf("warm ReadLinearizablePointInto: %v", err)
	}
	if err := warm.Close(); err != nil {
		t.Fatalf("warm.Close: %v", err)
	}

	// Inject a clock rollback so CheckedClock.Now() faults.
	f.rawClock.offset.Add(-int64(10 * time.Second))

	// Linearizable read must fall back cleanly to ReadIndex instead of
	// short-circuiting with ErrClockRollback / ErrClockFault.
	var cut LinearizablePointReadCut
	if err := f.owners.ReadLinearizablePointInto(ctx, req, &cut); err != nil {
		t.Fatalf("ReadLinearizablePointInto after clock rollback failed instead of falling back to ReadIndex: %v", err)
	}
	if err := cut.Close(); err != nil {
		t.Fatalf("cut.Close: %v", err)
	}
}

func TestAdaptiveC8WriteCoalescingFastFsyncNoIdleStall(t *testing.T) {
	f := newSingleNodeExecutionFixture(t, false)
	// Simulate fast NVMe/in-memory sync so any 180us dead idle stall per wave is
	// directly measurable.
	f.store.SetDataSyncForTesting(func(file *os.File) error {
		f.syncCount.Add(1)
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	const clients = 8
	const perClient = 64
	epochs := make([]uint64, clients)
	for c := range clients {
		epochs[c] = f.openClientSession(t, ctx, uint64(c+1))
	}
	totalProposals := clients * perClient
	cmds := make([][]byte, totalProposals)
	for c := range clients {
		base := c * perClient
		for i := range perClient {
			cmds[base+i] = f.encodeMutationCommand(t, uint64(c+1), epochs[c], uint64(i+2))
		}
	}

	syncsBefore := f.syncCount.Load()
	startTime := time.Now()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for c := range clients {
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			<-start
			base := client * perClient
			for i := range perClient {
				if _, err := f.owners.SubmitOwned(ctx, f.fence, cmds[base+i]); err != nil {
					t.Errorf("client %d op %d SubmitOwned: %v", client, i, err)
					return
				}
			}
		}(c)
	}
	close(start)
	wg.Wait()
	elapsed := time.Since(startTime)
	if t.Failed() {
		return
	}
	syncsDelta := f.syncCount.Load() - syncsBefore
	ratio := float64(totalProposals) / float64(max(1, syncsDelta))
	t.Logf("fast-fsync C8: proposals=%d fsyncs=%d proposals/fsync=%.2f elapsed=%s (%.1fus/wave)",
		totalProposals, syncsDelta, ratio, elapsed, float64(elapsed.Microseconds())/float64(max(1, syncsDelta)))
}

func TestAdaptiveC8WriteCoalescingAndLinearizability(t *testing.T) {
	for _, tc := range []struct {
		name      string
		clients   int
		perClient int
		minRatio  float64
	}{
		{name: "C8", clients: 8, perClient: 32, minRatio: 3.0},
		{name: "C16", clients: 16, perClient: 16, minRatio: 5.0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSingleNodeExecutionFixture(t, false)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			epochs := make([]uint64, tc.clients)
			for c := range tc.clients {
				epochs[c] = f.openClientSession(t, ctx, uint64(c+1))
			}

			totalProposals := tc.clients * tc.perClient
			cmds := make([][]byte, totalProposals)
			for c := range tc.clients {
				base := c * tc.perClient
				for i := range tc.perClient {
					cmds[base+i] = f.encodeMutationCommand(t, uint64(c+1), epochs[c], uint64(i+2))
				}
			}

			syncsBefore := f.syncCount.Load()
			wavesBefore := f.sequencer.Stats().ReadyDurableWaves

			indices := make([]uint64, totalProposals)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for c := range tc.clients {
				wg.Add(1)
				go func(client int) {
					defer wg.Done()
					<-start
					base := client * tc.perClient
					for i := range tc.perClient {
						idx := base + i
						res, err := f.owners.SubmitOwned(ctx, f.fence, cmds[idx])
						if err != nil {
							t.Errorf("client %d op %d SubmitOwned: %v", client, i, err)
							return
						}
						if res.Outcome.AppliedIndex == 0 {
							t.Errorf("client %d op %d got zero Outcome.AppliedIndex", client, i)
							return
						}
						indices[idx] = res.Outcome.AppliedIndex
					}
				}(c)
			}
			close(start)
			wg.Wait()

			if t.Failed() {
				return
			}
			syncsDelta := f.syncCount.Load() - syncsBefore
			wavesDelta := f.sequencer.Stats().ReadyDurableWaves - wavesBefore
			if syncsDelta <= 0 {
				t.Fatalf("expected >0 fsyncs, got %d", syncsDelta)
			}
			ratio := float64(totalProposals) / float64(syncsDelta)
			t.Logf("%s: proposals=%d fsyncs=%d durable_waves=%d proposals/fsync=%.2f",
				tc.name, totalProposals, syncsDelta, wavesDelta, ratio)

			seen := make(map[uint64]struct{}, totalProposals)
			for c := range tc.clients {
				var prev uint64
				base := c * tc.perClient
				for i := range tc.perClient {
					got := indices[base+i]
					if got <= prev {
						t.Fatalf("client %d op %d non-monotonic AppliedIndex %d <= %d", c, i, got, prev)
					}
					if _, dup := seen[got]; dup {
						t.Fatalf("duplicate AppliedIndex %d across concurrent proposals", got)
					}
					seen[got] = struct{}{}
					prev = got
				}
			}
			if ratio < tc.minRatio {
				t.Fatalf("%s coalescing ratio %.2f proposals/fsync < %.2f (proposals=%d fsyncs=%d)",
					tc.name, ratio, tc.minRatio, totalProposals, syncsDelta)
			}
		})
	}
}

func BenchmarkLockFreeReadAdmissionParallel(b *testing.B) {
	for _, concurrency := range []int{1, 8, 16} {
		b.Run("C"+itoaSmall(concurrency)+"_ReadLinearizablePointInto", func(b *testing.B) {
			f := newSingleNodeExecutionFixture(b, true)
			ctx := context.Background()
			req := LinearizablePointReadRequest{
				Capability: serviceauthz.CapabilityDataRead,
				Fence:      f.fence,
			}
			readKey, _ := orderedkey.AppendJSONString(nil, []byte(`"k1"`), orderedkey.Ascending)
			b.ReportAllocs()
			b.ResetTimer()
			if concurrency == 1 {
				var cut LinearizablePointReadCut
				var buf [1024]byte
				for range b.N {
					if err := f.owners.ReadLinearizablePointInto(ctx, req, &cut); err != nil {
						b.Fatal(err)
					}
					if _, err := cut.PointReadInto(ctx, 1, readKey, replication.MaxMutationValueBytes, buf[:0]); err != nil {
						b.Fatal(err)
					}
					if err := cut.Close(); err != nil {
						b.Fatal(err)
					}
				}
			} else {
				var wg sync.WaitGroup
				perWorker := max(1, b.N/concurrency)
				rem := b.N - perWorker*concurrency
				for w := range concurrency {
					n := perWorker
					if w < rem {
						n++
					}
					wg.Add(1)
					go func(iters int) {
						defer wg.Done()
						var cut LinearizablePointReadCut
						var buf [1024]byte
						for range iters {
							if err := f.owners.ReadLinearizablePointInto(ctx, req, &cut); err != nil {
								b.Error(err)
								return
							}
							if _, err := cut.PointReadInto(ctx, 1, readKey, replication.MaxMutationValueBytes, buf[:0]); err != nil {
								b.Error(err)
								return
							}
							if err := cut.Close(); err != nil {
								b.Error(err)
								return
							}
						}
					}(n)
				}
				wg.Wait()
			}
		})
		b.Run("C"+itoaSmall(concurrency)+"_ExecutionLaneAdmitValidate", func(b *testing.B) {
			f := newSingleNodeExecutionFixture(b, true)
			group := f.identity.Group
			identity := f.identity
			term := f.fence.Term
			// Prime the lock-free readAuthoritySnap before launching parallel workers.
			if attempted, admitted, authorized, _, err := f.lane.TryReadPointAdmission(group, identity, term, nil); err != nil || !attempted || !admitted || !authorized {
				b.Fatalf("prime admit attempted=%v admitted=%v authorized=%v err=%v", attempted, admitted, authorized, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			if concurrency == 1 {
				for range b.N {
					attempted, admitted, authorized, admission, err := f.lane.TryReadPointAdmission(group, identity, term, nil)
					if err != nil || !attempted || !admitted || !authorized {
						b.Fatalf("admit attempted=%v admitted=%v authorized=%v err=%v", attempted, admitted, authorized, err)
					}
					vAttempted, vErr := f.lane.TryValidateReadAuthorityToken(
						group, identity.MemberID, identity.NodeIncarnation, term, admission.Token,
					)
					if vErr != nil || !vAttempted {
						b.Fatalf("validate attempted=%v err=%v", vAttempted, vErr)
					}
				}
			} else {
				var wg sync.WaitGroup
				perWorker := max(1, b.N/concurrency)
				rem := b.N - perWorker*concurrency
				for w := range concurrency {
					n := perWorker
					if w < rem {
						n++
					}
					wg.Add(1)
					go func(iters int) {
						defer wg.Done()
						for range iters {
							attempted, admitted, authorized, admission, err := f.lane.TryReadPointAdmission(group, identity, term, nil)
							if err != nil || !attempted || !admitted || !authorized {
								b.Errorf("admit attempted=%v admitted=%v authorized=%v err=%v", attempted, admitted, authorized, err)
								return
							}
							vAttempted, vErr := f.lane.TryValidateReadAuthorityToken(
								group, identity.MemberID, identity.NodeIncarnation, term, admission.Token,
							)
							if vErr != nil || !vAttempted {
								b.Errorf("validate attempted=%v err=%v", vAttempted, vErr)
								return
							}
						}
					}(n)
				}
				wg.Wait()
			}
		})
	}
}

func BenchmarkAdaptiveWriteCoalescing(b *testing.B) {
	for _, concurrency := range []int{1, 8, 16} {
		b.Run("C"+itoaSmall(concurrency), func(b *testing.B) {
			f := newSingleNodeExecutionFixture(b, false)
			ctx := context.Background()
			epochs := make([]uint64, concurrency)
			for w := range concurrency {
				epochs[w] = f.openClientSession(b, ctx, uint64(w+1))
			}
			syncsBefore := f.syncCount.Load()
			b.ReportAllocs()
			b.ResetTimer()
			if concurrency == 1 {
				for i := range b.N {
					data := f.encodeMutationCommand(b, 1, epochs[0], uint64(i+2))
					if _, err := f.owners.SubmitOwned(ctx, f.fence, data); err != nil {
						b.Fatal(err)
					}
				}
			} else {
				var wg sync.WaitGroup
				perWorker := max(1, b.N/concurrency)
				rem := b.N - perWorker*concurrency
				for w := range concurrency {
					n := perWorker
					if w < rem {
						n++
					}
					wg.Add(1)
					go func(workerID, epoch uint64, iters int) {
						defer wg.Done()
						for i := range iters {
							data := f.encodeMutationCommand(b, workerID, epoch, uint64(i+2))
							if _, err := f.owners.SubmitOwned(ctx, f.fence, data); err != nil {
								b.Error(err)
								return
							}
						}
					}(uint64(w+1), epochs[w], n)
				}
				wg.Wait()
			}
			b.StopTimer()
			syncs := f.syncCount.Load() - syncsBefore
			if syncs > 0 {
				b.ReportMetric(float64(b.N)/float64(syncs), "proposals/fsync")
			}
		})
	}
}

func itoaSmall(n int) string {
	switch n {
	case 1:
		return "1"
	case 8:
		return "8"
	case 16:
		return "16"
	default:
		return "N"
	}
}

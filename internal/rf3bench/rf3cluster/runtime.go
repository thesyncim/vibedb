package rf3cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/shardservice"
)

type rf3Node struct {
	index        int
	memberID     uint64
	nodeID       rafttransport.NodeID
	nodeIdentity raftstore.NodeIdentity
	rootDir      string
	storeDir     string
	peerTLS      *rafttransport.PeerTLS
	serverTLS    *shardservice.ReplicatedServerTLS

	mu           sync.Mutex
	down         bool
	store        *raftstore.NodeStore
	sequencer    *raftstore.NodeSubmissionSequencer
	checkpoints  *raftmember.NodeCheckpointCoordinator
	serveReg     *raftserve.Registry
	lanes        *multiraft.ExecutionLanes
	transportReg *rafttransport.StaticRegistry
	peerRuntime  *raftservice.AuthenticatedExecutionPeerRuntime
	rpcServer    *shardservice.ReplicatedServer
	raftListener net.Listener
	rpcListener  net.Listener
	peerCancel   context.CancelFunc
	rpcCancel    context.CancelFunc
	peerDone     chan error
	rpcDone      chan error
	pulse        chan struct{}
	shards       map[raftmember.GroupKey]*nodeShardMeta
}

func (c *Cluster) startNodeRuntime(nodeIdx int, activeRanges []*rangeInfo) error {
	node := c.nodes[nodeIdx]
	maxGroups := max(c.cfg.MaxRanges+16, 64)
	maxOutIDs := min(max(maxGroups*4, 256), 1024)
	minRetained := int64(maxOutIDs) * int64(replicatedstate.MaxCompletionEnvelopeBytes)
	retainedBytes := min(max(minRetained*2, 4<<20), raftserve.AbsoluteMaxRetainedCompletionBytes)

	serveReg, err := raftserve.NewRegistry(raftserve.Limits{
		MaxGroups:                  maxGroups,
		MaxOutstandingIdentities:   maxOutIDs,
		MaxOutstandingAttempts:     maxOutIDs * 2,
		MaxWaiters:                 maxOutIDs * 2,
		MaxAttemptsPerIdentity:     8,
		MaxRetainedCompletionBytes: retainedBytes,
	})
	if err != nil {
		return fmt.Errorf("raftserve.NewRegistry: %w", err)
	}

	hostLimits := multiraft.Limits{
		MaxGroups:       maxGroups,
		MaxQueueItems:   max(maxGroups*16, 1024),
		MaxQueueBytes:   128 << 20,
		MaxGroupItems:   256,
		MaxGroupBytes:   32 << 20,
		MaxOutboxItems:  max(maxGroups*16, 1024),
		MaxOutboxBytes:  128 << 20,
		MaxPendingTicks: 16,
	}
	lanes, err := serveReg.NewExecutionLanes(c.cfg.LanesPerNode, hostLimits)
	if err != nil {
		return fmt.Errorf("NewExecutionLanes: %w", err)
	}

	identities := make([]raftmember.RuntimeIdentity, 0, len(activeRanges))
	fences := make([]raftservice.CommandFence, 0, len(activeRanges))
	reads := make([]raftservice.ReadSource, 0, len(activeRanges))
	recoveries := make([]raftservice.TransactionRecoverySource, 0, len(activeRanges))
	rosterMembers := make([]rafttransport.Member, 0, len(activeRanges)*rf3Voters)

	for _, r := range activeRanges {
		meta := node.shards[r.groupKey]
		if meta == nil {
			continue
		}
		persistence, err := raftmember.BindNodeRuntimePersistence(node.store, node.sequencer, meta.identity)
		if err != nil {
			_ = lanes.Close()
			return fmt.Errorf("BindNodeRuntimePersistence(%s): %w", r.shardID, err)
		}
		rt, err := c.adoptNodeRuntime(node.checkpoints, persistence, meta)
		if err != nil {
			_ = lanes.Close()
			return fmt.Errorf("AdoptNodeRuntime(%s): %w", r.shardID, err)
		}
		if err := lanes.Add(rt); err != nil {
			_ = rt.Close()
			_ = lanes.Close()
			return fmt.Errorf("lanes.Add(%s): %w", r.shardID, err)
		}
		identities = append(identities, meta.identity)
		fences = append(fences, meta.commandFence)
		reads = append(reads, meta.apply)
		recoveries = append(recoveries, meta.apply)
		for m := 0; m < rf3Voters; m++ {
			rosterMembers = append(rosterMembers, rafttransport.Member{
				Group:             r.groupKey,
				ReplicaSetVersion: 1,
				MemberID:          uint64(m + 1),
				Node:              c.nodes[m].nodeID,
				Role:              rafttransport.MemberVoter,
			})
		}
	}

	transportReg, err := rafttransport.NewStaticRegistryWithDirectory(
		node.nodeID,
		rosterMembers,
		c.peersDir,
		1,
		rafttransport.Limits{
			MaxGroups:  maxGroups,
			MaxMembers: maxGroups * rf3Voters,
		},
	)
	if err != nil {
		_ = lanes.Close()
		return fmt.Errorf("NewStaticRegistryWithDirectory: %w", err)
	}

	raftLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = lanes.Close()
		return fmt.Errorf("listen raft: %w", err)
	}
	rpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = raftLn.Close()
		_ = lanes.Close()
		return fmt.Errorf("listen rpc: %w", err)
	}
	c.net.setAddrs(nodeIdx, raftLn.Addr().String(), rpcLn.Addr().String())
	c.net.nodeDown[nodeIdx].Store(false)

	remoteNodes := make([]rafttransport.NodeID, 0, rf3Voters-1)
	for m := 0; m < rf3Voters; m++ {
		if m != nodeIdx {
			remoteNodes = append(remoteNodes, c.nodes[m].nodeID)
		}
	}

	metrics := new(raftservice.ProgressMetrics)
	if err := metrics.ConfigureGroups(identities); err != nil {
		_ = raftLn.Close()
		_ = rpcLn.Close()
		_ = lanes.Close()
		return fmt.Errorf("ConfigureGroups: %w", err)
	}

	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	peerRuntime, err := raftservice.NewAuthenticatedExecutionPeerRuntime(raftservice.AuthenticatedExecutionPeerOptions{
		Registry: transportReg,
		TLS:      node.peerTLS,
		Dial: func(ctx context.Context, target rafttransport.NodeID) (net.Conn, error) {
			for m := 0; m < rf3Voters; m++ {
				if c.nodes[m].nodeID == target {
					return c.net.dialRaft(ctx, nodeIdx, m)
				}
			}
			return nil, rafttransport.ErrNodeNotFound
		},
		Listener:          raftLn,
		HandshakeDeadline: deadline,
		MaxInboundStreams: 16,
		TickInterval:      c.cfg.TickInterval,
		Execution: raftservice.ExecutionOptions{
			Registry:                   serveReg,
			Lanes:                      lanes,
			Members:                    identities,
			CommandFences:              fences,
			ReadSources:                reads,
			TransactionRecoverySources: recoveries,
			Pulse:                      node.pulse,
			ProgressMetrics:            metrics,
			Limits: raftservice.Limits{
				MaxIngressItems:         max(maxGroups*8, 512),
				MaxIngressBytes:         128 << 20,
				MaxPendingProposalItems: max(maxGroups*4, 256),
				MaxPendingProposalBytes: 64 << 20,
				MaxPendingReadItems:     max(maxGroups*4, 256),
				MaxPendingReadBytes:     64 << 20,
				MaxPendingOutboundBytes: 128 << 20,
			},
		},
		Transport: rafttransport.OrdinaryTransportOptions{
			Peers: remoteNodes,
			Queue: rafttransport.QueueLimits{
				PerPeerFrames: max(maxGroups*8, 512),
				PerPeerBytes:  32 << 20,
				GlobalFrames:  max(maxGroups*16, 1024),
				GlobalBytes:   64 << 20,
			},
			Coalesce: rafttransport.CoalesceLimits{
				MaxFrames:     16,
				MaxBytes:      2 << 20,
				RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
			},
			Wait: rafttransport.WaitWithTimer,
			Backoff: func(failures uint32) time.Duration {
				return min(time.Duration(failures)*5*time.Millisecond, 100*time.Millisecond)
			},
			MaxReconnectDelay:  250 * time.Millisecond,
			WriteDeadline:      deadline,
			RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
		Receiver: rafttransport.OrdinaryReceiverOptions{
			ReadDeadline:       deadline,
			RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
	})
	if err != nil {
		_ = raftLn.Close()
		_ = rpcLn.Close()
		_ = lanes.Close()
		return fmt.Errorf("NewAuthenticatedExecutionPeerRuntime: %w", err)
	}

	rpcSrv, err := shardservice.NewReplicatedServer(peerRuntime.Owners(), shardservice.DefaultReplicatedInFlightFrameBytes, 10*time.Second)
	if err != nil {
		_ = raftLn.Close()
		_ = rpcLn.Close()
		_ = lanes.Close()
		return fmt.Errorf("NewReplicatedServer: %w", err)
	}
	if err := rpcSrv.BindAuthorization(c.authGate, nil); err != nil {
		_ = raftLn.Close()
		_ = rpcLn.Close()
		_ = lanes.Close()
		return fmt.Errorf("BindAuthorization: %w", err)
	}

	peerCtx, peerCancel := context.WithCancel(context.Background())
	peerDone := make(chan error, 1)

	go func() {
		err := peerRuntime.Run(peerCtx)
		if peerCtx.Err() == nil {
			// Nothing stopped this node, so every later quorum timeout is only a
			// symptom of this exit.
			fmt.Fprintf(os.Stderr, "rf3cluster: node-%d runtime exited by itself: %v\n", nodeIdx+1, err)
		}
		peerDone <- err
	}()
	select {
	case <-peerRuntime.Started():
	case <-time.After(10 * time.Second):
		peerCancel()
		_ = raftLn.Close()
		_ = rpcLn.Close()
		<-peerDone
		return errors.New("peer runtime did not start within 10s")
	}

	rpcCtx, rpcCancel := context.WithCancel(context.Background())
	rpcDone := make(chan error, 1)
	go func() {
		rpcDone <- rpcSrv.ServeAuthenticated(rpcCtx, rpcLn, node.serverTLS, deadline, 64, 32)
	}()

	node.mu.Lock()
	node.serveReg = serveReg
	node.lanes = lanes
	node.transportReg = transportReg
	node.peerRuntime = peerRuntime
	node.rpcServer = rpcSrv
	node.raftListener = raftLn
	node.rpcListener = rpcLn
	node.peerCancel = peerCancel
	node.rpcCancel = rpcCancel
	node.peerDone = peerDone
	node.rpcDone = rpcDone
	node.down = false
	node.mu.Unlock()
	return nil
}

func (c *Cluster) pulseLoop() {
	defer close(c.pulseDone)
	ticker := time.NewTicker(c.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopPulse:
			return
		case <-ticker.C:
			for i := 0; i < rf3Voters; i++ {
				if c.net.nodeDown[i].Load() {
					continue
				}
				select {
				case c.nodes[i].pulse <- struct{}{}:
				default:
				}
			}
		}
	}
}

func (c *Cluster) electAllRanges(ctx context.Context, ranges []*rangeInfo) error {
	// Spread initial leadership across all 3 physical RF3 nodes.
	for i, r := range ranges {
		preferred := i % rf3Voters
		if c.net.nodeDown[preferred].Load() {
			preferred = (preferred + 1) % rf3Voters
		}
		if owners := c.nodeOwners(preferred); owners != nil {
			_ = owners.Campaign(ctx, r.groupKey)
		}
	}
	var wg sync.WaitGroup
	errs := make([]error, len(ranges))
	for i, r := range ranges {
		wg.Add(1)
		go func(idx int, rng *rangeInfo) {
			defer wg.Done()
			if _, err := c.waitRangeLeader(ctx, rng.groupKey, 0); err != nil {
				errs[idx] = fmt.Errorf("elect range %s: %w", rng.shardID, err)
			}
		}(i, r)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (c *Cluster) nodeOwners(nodeIdx int) *raftservice.ExecutionOwners {
	node := c.nodes[nodeIdx]
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.down || node.peerRuntime == nil {
		return nil
	}
	return node.peerRuntime.Owners()
}

func (c *Cluster) waitRangeLeader(ctx context.Context, group raftmember.GroupKey, minTerm uint64) (int, error) {
	for ctx.Err() == nil {
		var leaderID uint64
		var term uint64
		agree := 0
		for i := 0; i < rf3Voters; i++ {
			owners := c.nodeOwners(i)
			if owners == nil {
				continue
			}
			probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			st, err := owners.Probe(probeCtx, group)
			cancel()
			if err != nil || st.Status.LeaderID == 0 || st.Status.Term < minTerm {
				continue
			}
			if leaderID == 0 {
				leaderID = st.Status.LeaderID
				term = st.Status.Term
			}
			if st.Status.LeaderID == leaderID && st.Status.Term == term && st.Status.Applied >= 2 {
				agree++
			}
		}
		if agree >= 2 && leaderID >= 1 && leaderID <= rf3Voters {
			leaderIdx := int(leaderID - 1)
			if owners := c.nodeOwners(leaderIdx); owners != nil {
				probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				st, err := owners.Probe(probeCtx, group)
				cancel()
				if err == nil && st.Status.MemberID == leaderID && st.Status.LeaderID == leaderID && st.Status.Term == term {
					return leaderIdx, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return -1, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
	return -1, ctx.Err()
}

func (c *Cluster) stopNode(nodeIdx int) error {
	node := c.nodes[nodeIdx]
	if node == nil {
		return nil
	}
	c.net.nodeDown[nodeIdx].Store(true)
	c.net.setAddrs(nodeIdx, "", "")

	node.mu.Lock()
	if node.down && node.store == nil && node.peerRuntime == nil {
		node.mu.Unlock()
		return nil
	}
	node.down = true
	rpcCancel := node.rpcCancel
	rpcLn := node.rpcListener
	rpcDone := node.rpcDone
	peerCancel := node.peerCancel
	raftLn := node.raftListener
	peerDone := node.peerDone
	seq := node.sequencer
	checkpoints := node.checkpoints
	store := node.store
	shards := make([]*nodeShardMeta, 0, len(node.shards))
	for _, s := range node.shards {
		shards = append(shards, s)
	}
	node.rpcCancel, node.rpcListener, node.rpcDone = nil, nil, nil
	node.peerCancel, node.raftListener, node.peerDone = nil, nil, nil
	node.peerRuntime, node.rpcServer, node.lanes, node.serveReg, node.transportReg = nil, nil, nil, nil, nil
	node.sequencer, node.checkpoints, node.store = nil, nil, nil
	node.mu.Unlock()

	var errs []error
	if rpcCancel != nil {
		rpcCancel()
	}
	if rpcLn != nil {
		_ = rpcLn.Close()
	}
	if rpcDone != nil {
		select {
		case <-rpcDone:
		case <-time.After(5 * time.Second):
		}
	}
	if peerCancel != nil {
		peerCancel()
	}
	if raftLn != nil {
		_ = raftLn.Close()
	}
	if peerDone != nil {
		select {
		case <-peerDone:
		case <-time.After(10 * time.Second):
		}
	}
	if checkpoints != nil {
		errs = append(errs, checkpoints.Close())
	}
	for _, s := range shards {
		if s.apply != nil {
			_ = s.apply.Close()
			s.apply = nil
		}
		if s.db != nil {
			_ = s.db.Close()
			s.db = nil
		}
	}
	if seq != nil {
		errs = append(errs, seq.Close())
	}
	if store != nil {
		errs = append(errs, store.Close())
	}
	return errors.Join(errs...)
}

func (c *Cluster) holdCheckpoint(_, _ uint64) bool {
	return c.checkpointHolds.Load() > 0
}

// holdCheckpoints pauses group checkpoint truncation across all live nodes
// until the returned release function runs, preventing surviving replicas from
// compacting past a stopped or catching-up follower (in-band MsgSnap is
// unsupported by raftmember's immutable-base WAL runtime).
func (c *Cluster) holdCheckpoints() func() {
	c.checkpointHolds.Add(1)
	return func() { c.checkpointHolds.Add(-1) }
}

// adoptNodeRuntime adopts one group's runtime and attaches it to its node's
// checkpoint coordinator, matching serving nodes. Without the coordinator no
// group checkpoint advances and the shared node log is never reclaimed.
func (c *Cluster) adoptNodeRuntime(
	checkpoints *raftmember.NodeCheckpointCoordinator, persistence *raftmember.NodeRuntimePersistence, meta *nodeShardMeta,
) (*raftmember.Runtime, error) {
	rt, err := raftmember.AdoptNodeRuntime(persistence, meta.db, meta.apply)
	if err != nil {
		return nil, err
	}
	if err := rt.ConfigureNodeCheckpointing(checkpoints, raftmember.NodeCheckpointOptions{
		IntervalTicks: uint64(max(c.cfg.CheckpointInterval/c.cfg.TickInterval, 1)),
		OnError: func(err error) {
			fmt.Fprintf(os.Stderr, "rf3cluster: node checkpoint deferred: %v\n", err)
		},
	}); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	return rt, nil
}

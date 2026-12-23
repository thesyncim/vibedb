package gateway

import (
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/replication"
)

const clusterReplicaCount = 3

var (
	// ErrClusterNoQuorum is returned when fewer than 2 of 3 replicas are alive.
	ErrClusterNoQuorum = errors.New("gateway: rf3 cluster lost quorum")
	// ErrClusterReplicaDown is returned when targeting an offline replica.
	ErrClusterReplicaDown = errors.New("gateway: target replica offline")
)

// ClusterReplica represents one RF3 replica holding deterministic shard state
// and a Merkle-authenticated leaf store for delta catch-up.
type ClusterReplica struct {
	ID         int
	Alive      bool
	IsLeader   bool
	Cluster    *replication.DetShardCluster
	Leaves     *replication.VDSLeafStore
	DroppedOps int
}

// ClusterCatchUpStats summarizes one Merkle delta reconciliation run from the
// active leader to a lagging follower.
type ClusterCatchUpStats struct {
	Diff          replication.VDSDiffStats
	FramesSent    int
	FramesDuped   int
	FramesCorrupt int
	BytesSent     int64
	LeaderRoot    replication.VDSFingerprint
	FollowerRoot  replication.VDSFingerprint
}

// ClusterSplitEvent records an automatic hot-shard split triggered by HeavyKeeper.
type ClusterSplitEvent struct {
	Key        uint64
	Count      int32
	Epoch      uint64
	NewShardID int
}

// ClusterCoordinator composes four landed subsystems into a unified RF3
// cluster coordination harness with zero duplication:
//   - replication.DetSequencer + VDSQ (1-RTT deterministic cross-shard commits)
//   - replication.VDSMerkleTree + VDSStreamReceiver (delta catch-up replication)
//   - query.HeavyKeeper (streaming hot-key detection & auto hot-shard split)
//   - gateway.DistPlan (threshold-pruned Top-K and Semi/Anti-Join execution)
//
// Thread-safety: mu protects replica liveness, leader election, and split log.
// Hot-path warm execution via CommitEpochInto, ObserveKey, and ExecuteDistPlan
// allocates 0 B/op, 0 allocs/op when caller-owned buffers are pre-sized.
type ClusterCoordinator struct {
	mu           sync.Mutex
	numShards    int
	leaderID     int
	snapshotID   uint64
	replicas     [clusterReplicaCount]ClusterReplica
	sequencer    *replication.DetSequencer
	heavyKeeper  *query.HeavyKeeper
	splitEvents  []ClusterSplitEvent
	splitSeen    map[uint64]int
	hkTopScratch []query.HeavyKeeperItem
	rxBatch      replication.DetBatch
	rxRes        replication.DetExecResult
}

// ClusterCoordinatorConfig sizes an RF3 ClusterCoordinator.
type ClusterCoordinatorConfig struct {
	NumShards   int
	CapPerShard int
	LeafPayload [][]byte
	HKConfig    query.HeavyKeeperConfig
}

// NewClusterCoordinator initializes a 3-replica RF3 cluster coordinator with
// replica 0 elected as initial leader.
func NewClusterCoordinator(cfg ClusterCoordinatorConfig) (*ClusterCoordinator, error) {
	if cfg.NumShards < 1 {
		cfg.NumShards = 4
	}
	if cfg.CapPerShard < 16 {
		cfg.CapPerShard = 64
	}
	hk, err := query.NewHeavyKeeper(cfg.HKConfig)
	if err != nil {
		return nil, err
	}
	c := &ClusterCoordinator{
		numShards:    cfg.NumShards,
		leaderID:     0,
		snapshotID:   1,
		sequencer:    replication.NewDetSequencer(128, 256),
		heavyKeeper:  hk,
		splitSeen:    make(map[uint64]int),
		hkTopScratch: make([]query.HeavyKeeperItem, 0, max(32, cfg.HKConfig.TopK)),
	}
	for i := range c.replicas {
		var leafCopy [][]byte
		if len(cfg.LeafPayload) > 0 {
			leafCopy = make([][]byte, len(cfg.LeafPayload))
			for j := range cfg.LeafPayload {
				leafCopy[j] = append([]byte(nil), cfg.LeafPayload[j]...)
			}
		}
		c.replicas[i] = ClusterReplica{
			ID:       i,
			Alive:    true,
			IsLeader: i == 0,
			Cluster:  replication.NewDetShardCluster(cfg.NumShards, cfg.CapPerShard),
			Leaves:   replication.NewVDSLeafStore(leafCopy),
		}
	}
	return c, nil
}

// Seed populates identical initial state across all 3 replicas.
func (c *ClusterCoordinator) Seed(shard uint32, key, val uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.replicas {
		if err := c.replicas[i].Cluster.Seed(shard, key, val); err != nil {
			return err
		}
	}
	return nil
}

// LeaderID returns the currently elected leader replica ID.
func (c *ClusterCoordinator) LeaderID() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderID
}

// KillReplica marks replicaID offline. If it was the leader, automatically
// promotes the lowest-ID surviving replica so committed epochs stay available.
func (c *ClusterCoordinator) KillReplica(replicaID int) (newLeader int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if replicaID < 0 || replicaID >= clusterReplicaCount {
		return -1, ErrClusterReplicaDown
	}
	c.replicas[replicaID].Alive = false
	c.replicas[replicaID].IsLeader = false

	aliveCount := 0
	fallback := -1
	for i := range c.replicas {
		if c.replicas[i].Alive {
			aliveCount++
			if fallback < 0 {
				fallback = i
			}
		}
	}
	if aliveCount < 2 {
		c.leaderID = -1
		return -1, ErrClusterNoQuorum
	}
	if c.leaderID == replicaID {
		c.leaderID = fallback
		c.replicas[fallback].IsLeader = true
	}
	return c.leaderID, nil
}

// ReviveReplica brings replicaID back online without mutating its stale state,
// allowing explicit Merkle delta catch-up verification.
func (c *ClusterCoordinator) ReviveReplica(replicaID int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if replicaID >= 0 && replicaID < clusterReplicaCount {
		c.replicas[replicaID].Alive = true
	}
}

// ObserveKey records a hot-key observation into HeavyKeeper (0 B/op, 0 allocs/op).
func (c *ClusterCoordinator) ObserveKey(key uint64) {
	c.mu.Lock()
	c.heavyKeeper.Add(key)
	c.mu.Unlock()
}

// CheckAndSplitHotShards inspects HeavyKeeper top-K estimates and emits a
// deterministic shard-split event for any key exceeding threshold that has not
// yet been split.
func (c *ClusterCoordinator) CheckAndSplitHotShards(threshold int32, epoch uint64) []ClusterSplitEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hkTopScratch = c.heavyKeeper.TopKInto(c.hkTopScratch[:0])
	var created []ClusterSplitEvent
	for _, item := range c.hkTopScratch {
		if item.Count < threshold {
			continue
		}
		if _, exists := c.splitSeen[item.Key]; exists {
			continue
		}
		newShardID := c.numShards
		c.numShards++
		c.splitSeen[item.Key] = newShardID
		ev := ClusterSplitEvent{
			Key:        item.Key,
			Count:      item.Count,
			Epoch:      epoch,
			NewShardID: newShardID,
		}
		c.splitEvents = append(c.splitEvents, ev)
		created = append(created, ev)
	}
	return created
}

// SplitEvents returns a copy of recorded hot-shard split events.
func (c *ClusterCoordinator) SplitEvents() []ClusterSplitEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ClusterSplitEvent, len(c.splitEvents))
	copy(out, c.splitEvents)
	return out
}

// Submit queues one cross-shard transaction into the deterministic sequencer.
func (c *ClusterCoordinator) Submit(kind replication.DetTxKind, expectedVal uint64, ops []replication.DetOp) (uint64, uint32, error) {
	return c.sequencer.Submit(kind, expectedVal, ops)
}

// CommitEpochInto seals pending sequenced transactions into a VDSQ batch,
// verifies CRC32C encoding/decoding on every alive non-dropped replica, and
// executes in a single round-trip (RoundTrips == 1).
// Passing dropReplicaMask bit i simulates packet drop to replica i.
// Caller-owned batch and wire buffers keep warm commits at 0 B/op, 0 allocs/op.
func (c *ClusterCoordinator) CommitEpochInto(
	batch *replication.DetBatch,
	wire []byte,
	dropReplicaMask uint8,
) ([]byte, int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	aliveCount := 0
	for i := range c.replicas {
		if c.replicas[i].Alive {
			aliveCount++
		}
	}
	if aliveCount < 2 {
		return wire, 0, ErrClusterNoQuorum
	}

	_, txCount := c.sequencer.SealBatchInto(batch)
	if txCount == 0 {
		return wire, 0, nil
	}
	var err error
	wire, err = replication.EncodeDetBatchInto(wire[:0], batch)
	if err != nil {
		return wire, 0, err
	}

	applied := 0
	for i := range c.replicas {
		if !c.replicas[i].Alive {
			continue
		}
		if dropReplicaMask&(1<<uint(i)) != 0 {
			c.replicas[i].DroppedOps += txCount
			continue
		}
		if err := replication.DecodeDetBatchInto(&c.rxBatch, wire); err != nil {
			return wire, applied, err
		}
		if err := c.replicas[i].Cluster.ExecuteBatchInto(&c.rxRes, &c.rxBatch); err != nil {
			return wire, applied, err
		}
		applied++
	}
	if applied == 0 {
		return wire, 0, ErrClusterNoQuorum
	}
	return wire, applied, nil
}

// UpdateLeaderLeaf mutates a leaf on the active leader and optionally on
// non-dropped alive followers (simulating dropped delta packets for chaos tests).
func (c *ClusterCoordinator) UpdateLeaderLeaf(idx int, payload []byte, dropFollowerMask uint8) replication.VDSFingerprint {
	c.mu.Lock()
	defer c.mu.Unlock()
	fp := replication.ComputeFingerprint(payload)
	for i := range c.replicas {
		if !c.replicas[i].Alive {
			continue
		}
		if i != c.leaderID && dropFollowerMask&(1<<uint(i)) != 0 {
			c.replicas[i].DroppedOps++
			continue
		}
		pCopy := append([]byte(nil), payload...)
		c.replicas[i].Leaves.SetLeaf(idx, pCopy, fp)
	}
	return fp
}

// CatchUpFollowerMerkle reconciles followerID's leaf store against the active
// leader using VDSMerkleTree.DiffInto + CRC32C VDS1 frames + VDSStreamReceiver.
// When injectChaos is true, it exercises duplicate frame replay and rejects a
// corrupted bit-flip frame before delivering the valid frame.
func (c *ClusterCoordinator) CatchUpFollowerMerkle(followerID int, injectChaos bool) (ClusterCatchUpStats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var stats ClusterCatchUpStats
	if c.leaderID < 0 || !c.replicas[c.leaderID].Alive {
		return stats, ErrClusterNoQuorum
	}
	if followerID < 0 || followerID >= clusterReplicaCount || !c.replicas[followerID].Alive {
		return stats, ErrClusterReplicaDown
	}

	leader := &c.replicas[c.leaderID]
	follower := &c.replicas[followerID]
	c.snapshotID++
	snapID := c.snapshotID

	var sc replication.VDSDiffScratch
	ops, diff := leader.Leaves.Tree.DiffInto(follower.Leaves.Tree, nil, &sc)
	stats.Diff = diff
	stats.LeaderRoot = leader.Leaves.Tree.Root()

	rx := replication.NewVDSStreamReceiver(snapID)
	var frameBuf []byte
	var seq uint64

	sendFrame := func(f replication.VDSFrame) error {
		var err error
		frameBuf, err = replication.EncodeVDSFrameInto(frameBuf[:0], f)
		if err != nil {
			return err
		}
		if injectChaos && f.Kind == replication.VDSFrameReplace && seq == 0 {
			// Inject a bit-flip packet; decoder must reject it fail-closed.
			corrupt := append([]byte(nil), frameBuf...)
			corrupt[len(corrupt)-1] ^= 0x01
			if _, _, dErr := replication.DecodeVDSFrame(corrupt); dErr != nil {
				stats.FramesCorrupt++
			} else {
				return errors.New("gateway: corrupt VDS1 frame was unexpectedly accepted")
			}
		}
		dec, _, err := replication.DecodeVDSFrame(frameBuf)
		if err != nil {
			return err
		}
		if err := rx.ApplyFrame(dec, follower.Leaves); err != nil {
			return err
		}
		stats.FramesSent++
		stats.BytesSent += int64(len(frameBuf))

		// Replay the same frame once under chaos to verify idempotent receiver skip.
		if injectChaos && f.Kind == replication.VDSFrameReplace {
			if err := rx.ApplyFrame(dec, follower.Leaves); err != nil {
				return err
			}
			stats.FramesDuped++
		}
		seq++
		return nil
	}

	for _, op := range ops {
		switch op.Kind {
		case replication.VDSOpReplace:
			if err := sendFrame(replication.VDSFrame{
				Kind:        replication.VDSFrameReplace,
				SnapshotID:  snapID,
				SeqNo:       seq,
				LeafIndex:   op.LeafIndex,
				Fingerprint: op.Fingerprint,
				Payload:     leader.Leaves.Leaves[op.LeafIndex],
			}); err != nil {
				return stats, err
			}
		case replication.VDSOpDelete:
			if err := sendFrame(replication.VDSFrame{
				Kind:       replication.VDSFrameDelete,
				SnapshotID: snapID,
				SeqNo:      seq,
				LeafIndex:  op.LeafIndex,
			}); err != nil {
				return stats, err
			}
		}
	}

	if err := sendFrame(replication.VDSFrame{
		Kind:        replication.VDSFrameCommit,
		SnapshotID:  snapID,
		SeqNo:       seq,
		Fingerprint: stats.LeaderRoot,
	}); err != nil {
		return stats, err
	}
	stats.FollowerRoot = follower.Leaves.Tree.Root()
	if stats.FollowerRoot != stats.LeaderRoot {
		return stats, replication.ErrVDSRootMismatch
	}
	return stats, nil
}

// ExecuteDistPlan executes any unified gateway.DistPlan operator (Top-K merge,
// Semi/Anti-Join, Partition Top-N) cleanly with 0 B/op, 0 allocs/op warm.
func (c *ClusterCoordinator) ExecuteDistPlan(plan DistPlan, input DistExecInput) ([]DistRow, DistExplainReport) {
	return plan.ExecutePlan(input)
}

// StateDigest returns the deterministic Castagnoli CRC32C shard digest of replicaID.
func (c *ClusterCoordinator) StateDigest(replicaID int) uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replicas[replicaID].Cluster.StateDigest()
}

// LeafRoot returns the 128-bit Merkle root of replicaID's leaf store.
func (c *ClusterCoordinator) LeafRoot(replicaID int) replication.VDSFingerprint {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replicas[replicaID].Leaves.Tree.Root()
}

// ReplicaValue reads (val, found) from replicaID's shard store.
func (c *ClusterCoordinator) ReplicaValue(replicaID int, shard uint32, key uint64) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replicas[replicaID].Cluster.Get(shard, key)
}

package rf3cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rf3bench"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// SplitRange performs a live range split under active concurrent workload:
//  1. Provisions two brand-new RF3 child Raft groups on all 3 live nodes via
//     sequenced NodeStore registration + RegisterExecutionGroup while traffic runs.
//  2. Takes a brief cutover barrier, reads a linearizable snapshot of the parent,
//     partitions rows via NativeMapper, replicates them into both child RF3 groups,
//     and atomically publishes the new catalog generation via CatalogHolder.PublishNewer.
//  3. Unregisters the retired parent group and closes its SQL handles.
func (c *Cluster) SplitRange(ctx context.Context, table string, rangeIdx int) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	releaseHold := c.holdCheckpoints()
	defer releaseHold()

	parent, topo, parentPos := c.selectSplittableRange(table, rangeIdx)
	if parent == nil {
		return rf3bench.FaultTargetInfo{Target: "none"}, errors.New("no splittable range available")
	}
	midBucket := parent.startBucket + (parent.endBucket-parent.startBucket)/2
	leftChild := c.newRangeSpec(topo.spec, parent.startBucket, midBucket)
	rightChild := c.newRangeSpec(topo.spec, midBucket, parent.endBucket)

	// Phase 1: Provision & register both child RF3 groups on all 3 live nodes in parallel while OLTP runs.
	children := []*rangeInfo{leftChild, rightChild}
	splitCommitted := false
	defer func() {
		if !splitCommitted {
			for _, child := range children {
				_ = c.cleanupRangeOnNodes(child)
			}
		}
	}()

	var regWG sync.WaitGroup
	regErrs := make([]error, len(children))
	for i, child := range children {
		regWG.Add(1)
		go func(idx int, ch *rangeInfo) {
			defer regWG.Done()
			regErrs[idx] = c.registerLiveChildGroup(ctx, ch, topo.spec)
		}(i, child)
	}
	regWG.Wait()
	for i, err := range regErrs {
		if err != nil {
			return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, fmt.Errorf("register child %s: %w", children[i].shardID, err)
		}
	}
	for _, child := range children {
		if owners := c.nodeOwners(int(child.allocGen % rf3Voters)); owners != nil {
			_ = owners.Campaign(ctx, child.groupKey)
		}
	}
	for _, child := range children {
		if _, err := c.waitRangeLeader(ctx, child.groupKey, 0); err != nil {
			return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, fmt.Errorf("elect child %s: %w", child.shardID, err)
		}
	}

	// Phase 2: Brief cutover barrier — copy exact linearizable parent state into both child RF3 groups
	// and atomically publish the new CatalogHolder generation.
	c.cutoverMu.Lock()
	cut, _, snapErr := c.openRangeLeaderSnapshot(ctx, parent)
	if snapErr != nil {
		c.cutoverMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, fmt.Errorf("parent snapshot %s: %w", parent.shardID, snapErr)
	}

	mapper := distribution.NewNativeMapperWithBucketBits(1, distribution.DefaultVirtualBucketBits)
	type kvRow struct {
		key   []byte
		value []byte
	}
	var leftRows, rightRows []kvRow
	rel, ok := cut.Snapshot().Relation(1)
	if !ok {
		_ = cut.Close()
		c.cutoverMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, fmt.Errorf("parent %s missing relation 1", parent.shardID)
	}
	walkErr := rel.RangeRaw(func(key, value []byte) error {
		var idDoc struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(value, &idDoc); err != nil {
			return fmt.Errorf("decode row id: %w", err)
		}
		pt, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(idDoc.ID)})
		if err != nil {
			return err
		}
		row := kvRow{key: bytes.Clone(key), value: bytes.Clone(value)}
		if leftChild.keyRange.Contains(pt) {
			leftRows = append(leftRows, row)
		} else if rightChild.keyRange.Contains(pt) {
			rightRows = append(rightRows, row)
		} else {
			return fmt.Errorf("key %q point fell outside split children", idDoc.ID)
		}
		return nil
	})
	closeErr := cut.Close()
	if walkErr != nil || closeErr != nil {
		c.cutoverMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, errors.Join(walkErr, closeErr)
	}

	replicateRows := func(child *rangeInfo, rows []kvRow) error {
		if len(rows) == 0 {
			return nil
		}
		leaderIdx, err := c.waitRangeLeader(ctx, child.groupKey, 0)
		if err != nil {
			return err
		}
		owners := c.nodeOwners(leaderIdx)
		if owners == nil {
			return errors.New("child leader owners unavailable")
		}
		meta := child.perNode[leaderIdx]
		state, err := owners.Probe(ctx, child.groupKey)
		if err != nil {
			return err
		}
		var clientID replication.ID128
		copy(clientID[:], child.groupKey.GroupID[:])
		clientID[0] ^= 0xCC

		openCmd := buildSplitCommand(meta.base, replication.CommandSessionOpen, clientID, 0, 1, nil)
		openCmd.NextDeadlineUnixNano = time.Now().Add(24 * time.Hour).UnixNano()
		openBytes, err := replication.AppendCommand(nil, openCmd)
		if err != nil {
			return err
		}
		openRes, err := owners.SubmitOwned(ctx, state.Fence(), exactBytes(openBytes))
		if err != nil {
			return fmt.Errorf("child %s open session: %w", child.shardID, err)
		}
		sessionEpoch := openRes.Outcome.AppliedIndex
		if sessionEpoch == 0 {
			return fmt.Errorf("child %s open session returned zero epoch", child.shardID)
		}

		const chunkSize = 64
		seq := uint64(2)
		for start := 0; start < len(rows); start += chunkSize {
			end := min(start+chunkSize, len(rows))
			muts := make([]replication.Mutation, 0, end-start)
			for _, row := range rows[start:end] {
				muts = append(muts, replication.Mutation{
					Kind:  replication.MutationPutAbsent,
					Key:   row.key,
					Value: row.value,
				})
			}
			cmd := buildSplitCommand(meta.base, replication.CommandMutationBatch, clientID, sessionEpoch, seq, muts)
			cmd.AckThrough = seq - 1
			seq++
			cmdBytes, err := replication.AppendCommand(nil, cmd)
			if err != nil {
				return err
			}
			state, err = owners.Probe(ctx, child.groupKey)
			if err != nil {
				return err
			}
			if _, err := owners.SubmitOwned(ctx, state.Fence(), exactBytes(cmdBytes)); err != nil {
				return fmt.Errorf("child %s replicate batch: %w", child.shardID, err)
			}
		}
		return nil
	}

	if err := replicateRows(leftChild, leftRows); err != nil {
		c.cutoverMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, err
	}
	if err := replicateRows(rightChild, rightRows); err != nil {
		c.cutoverMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, err
	}

	// Atomically swap parent -> [leftChild, rightChild] in topology and publish new CatalogHolder generation.
	c.rangesMu.Lock()
	nextRanges := make([]*rangeInfo, 0, len(topo.ranges)+1)
	nextRanges = append(nextRanges, topo.ranges[:parentPos]...)
	nextRanges = append(nextRanges, leftChild, rightChild)
	nextRanges = append(nextRanges, topo.ranges[parentPos+1:]...)
	topo.ranges = nextRanges
	parent.retired = true
	nextSnap, snapBuildErr := c.buildCatalogSnapshotLocked()
	c.rangesMu.Unlock()
	if snapBuildErr != nil {
		c.cutoverMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, snapBuildErr
	}
	c.holder.PublishNewer(nextSnap)
	splitCommitted = true
	c.cutoverMu.Unlock()

	// Phase 3: Unregister retired parent group from all 3 nodes and close its SQL handles.
	if err := c.cleanupRangeOnNodes(parent); err != nil {
		return rf3bench.FaultTargetInfo{Target: string(parent.shardID)}, err
	}

	return rf3bench.FaultTargetInfo{
		Target: string(parent.shardID),
		Details: map[string]string{
			"table":      parent.table,
			"left":       string(leftChild.shardID),
			"right":      string(rightChild.shardID),
			"left_rows":  fmt.Sprintf("%d", len(leftRows)),
			"right_rows": fmt.Sprintf("%d", len(rightRows)),
		},
	}, nil
}

func (c *Cluster) selectSplittableRange(preferredTable string, rangeHint int) (*rangeInfo, *tableTopology, int) {
	c.rangesMu.RLock()
	defer c.rangesMu.RUnlock()

	tryTable := func(name string) (*rangeInfo, *tableTopology, int) {
		idx, ok := c.tableIdx.GetString(name)
		if !ok {
			return nil, nil, -1
		}
		topo := c.tableTopos[idx]
		if len(topo.ranges) == 0 {
			return nil, nil, -1
		}
		n := len(topo.ranges)
		for offset := 0; offset < n; offset++ {
			pos := (rangeHint + offset) % n
			r := topo.ranges[pos]
			if !r.retired && r.endBucket-r.startBucket >= 2 {
				return r, topo, pos
			}
		}
		return nil, nil, -1
	}

	if preferredTable != "" {
		if r, topo, pos := tryTable(preferredTable); r != nil {
			return r, topo, pos
		}
	}
	for _, name := range c.tableOrder {
		if r, topo, pos := tryTable(name); r != nil {
			return r, topo, pos
		}
	}
	return nil, nil, -1
}

func (c *Cluster) registerLiveChildGroup(ctx context.Context, child *rangeInfo, spec tableSpec) error {
	bootstrap := makeBootstrapSnapshot()
	roster := make([]rafttransport.Member, rf3Voters)
	for m := 0; m < rf3Voters; m++ {
		roster[m] = rafttransport.Member{
			Group:             child.groupKey,
			ReplicaSetVersion: 1,
			MemberID:          uint64(m + 1),
			Node:              c.nodes[m].nodeID,
			Role:              rafttransport.MemberVoter,
		}
	}

	var wg sync.WaitGroup
	errs := make([]error, rf3Voters)
	for nodeIdx := 0; nodeIdx < rf3Voters; nodeIdx++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			node := c.nodes[idx]
			node.mu.Lock()
			seq := node.sequencer
			checkpoints := node.checkpoints
			store := node.store
			pr := node.peerRuntime
			down := node.down
			node.mu.Unlock()
			if down || seq == nil || checkpoints == nil || store == nil || pr == nil {
				errs[idx] = fmt.Errorf("node %d unavailable during live split", idx+1)
				return
			}

			// Register child group into the live NodeStore through the active NodeSubmissionSequencer.
			var sub raftstore.Submission
			if err := sub.Initialize(); err != nil {
				errs[idx] = err
				return
			}
			desc := c.makeGroupDescriptor(idx, child)
			if err := sub.PrepareRegisterGroupWithSnapshot(desc, bootstrap); err != nil {
				errs[idx] = fmt.Errorf("PrepareRegisterGroupWithSnapshot(node=%d): %w", idx+1, err)
				return
			}
			if _, err := seq.TrySubmit(&sub); err != nil {
				errs[idx] = fmt.Errorf("TrySubmit register group(node=%d): %w", idx+1, err)
				return
			}
			if _, err := sub.Wait(); err != nil {
				errs[idx] = fmt.Errorf("Wait register group(node=%d): %w", idx+1, err)
				return
			}

			meta, err := c.prepareShardOnNode(ctx, node, child, spec, bootstrap)
			if err != nil {
				errs[idx] = err
				return
			}
			persistence, err := raftmember.BindNodeRuntimePersistence(store, seq, meta.identity)
			if err != nil {
				_ = meta.apply.Close()
				_ = meta.db.Close()
				errs[idx] = err
				return
			}
			rt, err := c.adoptNodeRuntime(checkpoints, persistence, meta)
			if err != nil {
				_ = meta.apply.Close()
				_ = meta.db.Close()
				errs[idx] = err
				return
			}
			if err := pr.RegisterExecutionGroup(roster, raftservice.ExecutionGroup{
				Runtime:  rt,
				Identity: meta.identity,
				Command:  meta.commandFence,
				Read:     meta.apply,
				Recovery: meta.apply,
			}); err != nil {
				_ = rt.Close()
				_ = meta.apply.Close()
				_ = meta.db.Close()
				errs[idx] = fmt.Errorf("RegisterExecutionGroup(node=%d): %w", idx+1, err)
				return
			}

			node.mu.Lock()
			node.shards[child.groupKey] = meta
			node.mu.Unlock()
			child.perNode[idx] = meta
		}(nodeIdx)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	c.populateRangeDescriptor(child)
	return nil
}

// cleanupRangeOnNodes removes r from every node. A range the node started with
// is part of its fixed transport roster and cannot be unregistered: its replica
// stays open, idle, until stopNode closes it. Closing it earlier would fail the
// whole node at the group's next entry.
func (c *Cluster) cleanupRangeOnNodes(r *rangeInfo) error {
	if r == nil {
		return nil
	}
	var errs []error
	for nodeIdx := 0; nodeIdx < rf3Voters; nodeIdx++ {
		node := c.nodes[nodeIdx]
		meta := r.perNode[nodeIdx]
		if meta == nil {
			continue
		}
		node.mu.Lock()
		pr := node.peerRuntime
		node.mu.Unlock()
		if pr != nil {
			err := pr.UnregisterExecutionGroup(meta.identity)
			if errors.Is(err, rafttransport.ErrInvalidGroup) {
				continue
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("unregister %s on node-%d: %w", r.shardID, nodeIdx+1, err))
				continue
			}
		}
		node.mu.Lock()
		delete(node.shards, r.groupKey)
		node.mu.Unlock()
		if meta.apply != nil {
			_ = meta.apply.Close()
			meta.apply = nil
		}
		if meta.db != nil {
			_ = meta.db.Close()
			meta.db = nil
		}
	}
	return errors.Join(errs...)
}

func exactBytes(src []byte) []byte {
	out := make([]byte, len(src))
	copy(out, src)
	return out
}

func buildSplitCommand(
	base sqldriver.ReplicatedShardStoreIdentity,
	kind replication.CommandKind,
	clientID replication.ID128,
	epoch, sequence uint64,
	mutations []replication.Mutation,
) replication.Command {
	b := base.Binding
	fpInput := fmt.Sprintf("split/%d/%d/%d/%d", kind, epoch, sequence, len(mutations))
	cmd := replication.Command{
		Kind:                   kind,
		ClusterID:              b.ClusterID,
		ClusterIncarnation:     b.ClusterIncarnation,
		TopologyRecoveryEpoch:  b.TopologyRecoveryEpoch,
		Distribution:           b.Distribution,
		Shard:                  b.Shard,
		AllocationGeneration:   b.AllocationGeneration,
		ShardIncarnation:       b.ShardIncarnation,
		GroupID:                b.GroupID,
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: b.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        b.Authority.ProtectionEpoch,
		OwnershipEpoch:         b.Authority.OwnershipEpoch,
		SchemaGeneration:       b.Authority.SchemaGeneration,
		RoutingVersion:         b.Authority.RoutingVersion,
		RouteGeneration:        b.Authority.RouteGeneration,
		Tenant:                 []byte("soak-split"),
		ClientID:               clientID,
		ClientEpoch:            epoch,
		ClientSequence:         sequence,
		Fingerprint:            sha256.Sum256([]byte(fpInput)),
	}
	if len(mutations) != 0 {
		cmd.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}}
	}
	return cmd
}

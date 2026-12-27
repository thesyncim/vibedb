package rf3cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// TransferLeader forces a real Raft leadership change on an active range by
// campaigning a caught-up follower and waiting for the new term leader to serve.
func (c *Cluster) TransferLeader(ctx context.Context, rangeHint int) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	ranges := c.activeRangesSnapshot()
	if len(ranges) == 0 {
		return rf3bench.FaultTargetInfo{}, errors.New("rf3cluster: no active ranges")
	}
	target := ranges[rangeHint%len(ranges)]

	oldLeader, err := c.waitRangeLeader(ctx, target.groupKey, 0)
	if err != nil {
		return rf3bench.FaultTargetInfo{Target: string(target.shardID)}, fmt.Errorf("probe old leader: %w", err)
	}
	oldOwners := c.nodeOwners(oldLeader)
	var oldTerm uint64
	if oldOwners != nil {
		if st, pErr := oldOwners.Probe(ctx, target.groupKey); pErr == nil {
			oldTerm = st.Status.Term
		}
	}

	// Pick a live follower to campaign.
	candidate := (oldLeader + 1) % rf3Voters
	if c.net.nodeDown[candidate].Load() {
		candidate = (oldLeader + 2) % rf3Voters
	}
	candOwners := c.nodeOwners(candidate)
	if candOwners == nil {
		return rf3bench.FaultTargetInfo{Target: string(target.shardID)}, errors.New("no live follower available for transfer")
	}
	// Isolate oldLeader's Raft links briefly so CheckQuorum/PreVote lease expires
	// on the remaining 2/3 quorum, then campaign candidate onto oldTerm+1 and heal.
	c.net.isolate(oldLeader)
	defer c.net.heal(oldLeader)

	// Wait slightly past one election timeout (10 ticks) so followers grant PreVote/Vote.
	electionWait := max(c.cfg.TickInterval*12, 240*time.Millisecond)
	timer := time.NewTimer(electionWait)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		return rf3bench.FaultTargetInfo{Target: string(target.shardID)}, ctx.Err()
	}

	if err := candOwners.Campaign(ctx, target.groupKey); err != nil {
		return rf3bench.FaultTargetInfo{Target: string(target.shardID)}, fmt.Errorf("campaign node %d: %w", candidate+1, err)
	}

	newLeader, err := c.waitRangeLeader(ctx, target.groupKey, oldTerm+1)
	if err != nil {
		return rf3bench.FaultTargetInfo{Target: string(target.shardID)}, fmt.Errorf("wait new leader: %w", err)
	}
	c.net.heal(oldLeader)
	if err := c.waitNodeCaughtUp(ctx, oldLeader); err != nil {
		return rf3bench.FaultTargetInfo{Target: string(target.shardID)}, fmt.Errorf("heal old leader: %w", err)
	}
	var newTerm uint64
	if owners := c.nodeOwners(newLeader); owners != nil {
		if st, pErr := owners.Probe(ctx, target.groupKey); pErr == nil {
			newTerm = st.Status.Term
		}
	}
	return rf3bench.FaultTargetInfo{
		Target: string(target.shardID),
		Details: map[string]string{
			"old_leader": fmt.Sprintf("node-%d", oldLeader+1),
			"new_leader": fmt.Sprintf("node-%d", newLeader+1),
			"old_term":   fmt.Sprintf("%d", oldTerm),
			"new_term":   fmt.Sprintf("%d", newTerm),
		},
	}, nil
}

func normalizeNodeIdx(nodeIdx int) int {
	nodeIdx %= rf3Voters
	if nodeIdx < 0 {
		nodeIdx += rf3Voters
	}
	return nodeIdx
}

func (c *Cluster) ensureQuorumFailover(ctx context.Context) error {
	ranges := c.activeRangesSnapshot()
	var failWG sync.WaitGroup
	failErrs := make([]error, len(ranges))
	for i, r := range ranges {
		failWG.Add(1)
		go func(idx int, rng *rangeInfo) {
			defer failWG.Done()
			if _, err := c.waitRangeLeader(ctx, rng.groupKey, 0); err != nil {
				failErrs[idx] = fmt.Errorf("quorum failover for %s: %w", rng.shardID, err)
			}
		}(i, r)
	}
	failWG.Wait()
	return errors.Join(failErrs...)
}

// CrashAndRestartNode performs an ungraceful stop of one RF3 physical node
// (preserving 2/3 quorum while live OLTP traffic continues), holds it down for
// hold, then reopens its NodeStore and every shard SQL database from disk and
// verifies full Raft catch-up across all active ranges.
func (c *Cluster) CrashAndRestartNode(ctx context.Context, nodeIdx int, hold time.Duration) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	nodeIdx = normalizeNodeIdx(nodeIdx)
	targetName := fmt.Sprintf("node-%d", nodeIdx+1)

	releaseHold := c.holdCheckpoints()
	defer releaseHold()

	if err := c.stopNode(nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("stop %s: %w", targetName, err)
	}

	// Ensure surviving 2/3 quorum elects leaders for any ranges previously led by nodeIdx (in parallel).
	if err := c.ensureQuorumFailover(ctx); err != nil {
		// Always attempt restart before returning so cluster stays clean.
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, err
	}

	if hold > 0 {
		timer := time.NewTimer(hold)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}

	// Reopen from disk even if ctx is tight so no node is left down.
	restartCtx, cancelRestart := context.WithTimeout(context.WithoutCancel(ctx), 25*time.Second)
	defer cancelRestart()
	if err := c.restartNodeFromDisk(restartCtx, nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("restart %s: %w", targetName, err)
	}

	// Wait for the restarted node to catch up Raft applied index on every active range.
	if err := c.waitNodeCaughtUp(restartCtx, nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("catchup %s: %w", targetName, err)
	}

	return rf3bench.FaultTargetInfo{
		Target: targetName,
		Details: map[string]string{
			"hold_ms":         fmt.Sprintf("%d", hold.Milliseconds()),
			"ranges_reopened": fmt.Sprintf("%d", len(c.activeRangesSnapshot())),
		},
	}, nil
}

func (c *Cluster) restartNodeFromDisk(ctx context.Context, nodeIdx int) error {
	_, err := c.restartNodeFromDiskWithWALCheck(ctx, nodeIdx, "")
	return err
}

func (c *Cluster) restartNodeFromDiskWithWALCheck(ctx context.Context, nodeIdx int, inspectWALPath string) (int64, error) {
	node := c.nodes[nodeIdx]
	ranges := c.activeRangesSnapshot()

	store, err := raftstore.OpenNodeStore(node.storeDir, node.nodeIdentity, c.walKey, c.nodeStoreOpts)
	if err != nil {
		return -1, fmt.Errorf("OpenNodeStore: %w", err)
	}
	recoveredWALSize := int64(-1)
	if inspectWALPath != "" {
		if st, statErr := os.Stat(inspectWALPath); statErr == nil {
			recoveredWALSize = st.Size()
		}
	}
	seq, err := raftstore.NewNodeSubmissionSequencer(store, submissionCapacity(c.cfg.MaxRanges))
	if err != nil {
		_ = store.Close()
		return recoveredWALSize, fmt.Errorf("NewNodeSubmissionSequencer: %w", err)
	}
	checkpoints, err := raftmember.NewNodeCheckpointCoordinator(seq, c.nodeStoreOpts.MaxGroups)
	if err != nil {
		_ = seq.Close()
		_ = store.Close()
		return recoveredWALSize, fmt.Errorf("NewNodeCheckpointCoordinator: %w", err)
	}
	checkpoints.SetCheckpointHold(c.holdCheckpoint)

	reopenedShards := make(map[raftmember.GroupKey]*nodeShardMeta, len(ranges))
	closeOpened := func() {
		_ = checkpoints.Close()
		for _, meta := range reopenedShards {
			if meta.apply != nil {
				_ = meta.apply.Close()
				meta.apply = nil
			}
			if meta.db != nil {
				_ = meta.db.Close()
				meta.db = nil
			}
		}
		_ = seq.Close()
		_ = store.Close()
	}

	type reopenRes struct {
		r        *rangeInfo
		prev     *nodeShardMeta
		db       *sqldriver.Database
		apply    *sqldriver.ReplicatedApply
		identity raftmember.RuntimeIdentity
		err      error
	}
	results := make([]reopenRes, len(ranges))
	workers := min(max(runtime.GOMAXPROCS(0), 2), max(len(ranges), 1))
	jobs := make(chan int, len(ranges))
	for i := range ranges {
		jobs <- i
	}
	close(jobs)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				r := ranges[idx]
				prev := r.perNode[nodeIdx]
				if prev == nil {
					continue
				}
				groupView, ok := store.GroupByID(r.groupKey.GroupID)
				if !ok {
					results[idx] = reopenRes{err: fmt.Errorf("group %s missing in reopened NodeStore", r.shardID)}
					continue
				}
				db, apply, openErr := raftmember.OpenBoundNodeSQLWithApply(
					prev.sqlPath,
					groupView,
					prev.authority,
					prev.base,
					prev.applyIdentity,
				)
				if openErr != nil {
					results[idx] = reopenRes{err: fmt.Errorf("OpenBoundNodeSQLWithApply(%s): %w", r.shardID, openErr)}
					continue
				}
				rtIdentity, idErr := raftmember.RuntimeIdentityFromNodeGroup(groupView, apply)
				if idErr != nil {
					_ = apply.Close()
					_ = db.Close()
					results[idx] = reopenRes{err: fmt.Errorf("RuntimeIdentityFromNodeGroup(%s): %w", r.shardID, idErr)}
					continue
				}
				results[idx] = reopenRes{r: r, prev: prev, db: db, apply: apply, identity: rtIdentity}
			}
		}()
	}
	wg.Wait()

	for _, res := range results {
		if res.err != nil {
			for _, other := range results {
				if other.apply != nil {
					_ = other.apply.Close()
				}
				if other.db != nil {
					_ = other.db.Close()
				}
			}
			closeOpened()
			return recoveredWALSize, res.err
		}
		if res.prev == nil {
			continue
		}
		res.prev.db = res.db
		res.prev.apply = res.apply
		res.prev.identity = res.identity
		res.prev.commandFence = commandFenceFor(res.identity, res.prev.authority)
		reopenedShards[res.r.groupKey] = res.prev
	}

	node.mu.Lock()
	node.store = store
	node.sequencer = seq
	node.checkpoints = checkpoints
	node.shards = reopenedShards
	node.mu.Unlock()

	if err := c.startNodeRuntime(nodeIdx, ranges); err != nil {
		closeOpened()
		node.mu.Lock()
		node.store, node.sequencer, node.checkpoints = nil, nil, nil
		node.mu.Unlock()
		return recoveredWALSize, err
	}
	_ = ctx
	return recoveredWALSize, nil
}

func (c *Cluster) waitNodeCaughtUp(ctx context.Context, nodeIdx int) error {
	ranges := c.activeRangesSnapshot()
	owners := c.nodeOwners(nodeIdx)
	if owners == nil {
		return errors.New("restarted node owners unavailable")
	}
	var wg sync.WaitGroup
	errs := make([]error, len(ranges))
	for i, r := range ranges {
		wg.Add(1)
		go func(idx int, rng *rangeInfo) {
			defer wg.Done()
			leaderIdx, err := c.waitRangeLeader(ctx, rng.groupKey, 0)
			if err != nil {
				errs[idx] = err
				return
			}
			var targetApplied uint64
			if lOwners := c.nodeOwners(leaderIdx); lOwners != nil {
				if st, pErr := lOwners.Probe(ctx, rng.groupKey); pErr == nil {
					targetApplied = st.Status.Applied
				}
			}
			for ctx.Err() == nil {
				st, pErr := owners.Probe(ctx, rng.groupKey)
				if pErr == nil && st.Status.LeaderID != 0 && st.Status.Applied >= targetApplied {
					return
				}
				select {
				case <-ctx.Done():
					errs[idx] = fmt.Errorf("node-%d did not catch up %s (want applied>=%d): %w", nodeIdx+1, rng.shardID, targetApplied, ctx.Err())
					return
				case <-time.After(15 * time.Millisecond):
				}
			}
			errs[idx] = ctx.Err()
		}(i, r)
	}
	wg.Wait()
	return errors.Join(errs...)
}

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

// FailoverGateway simulates an ungraceful gateway loss: the current
// gateway stops renewing its leases and resolving anything, and a cold
// replacement with its own random salt and no shared files takes over. It
// settles what it can at once (decided records); a record the lost gateway
// left staging is pushed inline by the first read or write its intents
// block once its lease expired.
func (c *Cluster) FailoverGateway(ctx context.Context) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	c.cutoverMu.Lock()
	defer c.cutoverMu.Unlock()

	c.gwMu.Lock()
	_ = c.gw.stop()
	next, err := c.openGatewayStack()
	if err != nil {
		c.gwMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: "gateway"}, err
	}
	c.gw = next
	c.gwMu.Unlock()

	if _, err := next.participants.RecoverInteractiveRecords(ctx); err != nil {
		return rf3bench.FaultTargetInfo{Target: "gateway"}, fmt.Errorf("gateway recovery: %w", err)
	}
	return rf3bench.FaultTargetInfo{
		Target: "gateway-replacement",
		Details: map[string]string{
			"catalog_gen": fmt.Sprintf("%d", c.holder.Current().Generation()),
		},
	}, nil
}

type pinnedBackupExporter struct {
	cut    *raftservice.LinearizableSnapshotCut
	cutTS  hlc.Timestamp
	member uint64
}

func (e *pinnedBackupExporter) ExportAt(_ context.Context, req clusterbackup.ConsistentLiveRequest, dst io.Writer) (clusterbackup.ConsistentGroupCut, error) {
	buf := make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
	gcut, _, err := clusterbackup.ExportLinearizableGroupCut(
		dst,
		e.cut.Snapshot(),
		req.Group,
		e.member,
		replicatedstate.DefaultSnapshotArtifactChunkBytes,
		buf,
	)
	if err != nil {
		return clusterbackup.ConsistentGroupCut{}, err
	}
	return clusterbackup.ConsistentGroupCut{
		Cut:               gcut,
		SnapshotTimestamp: req.SnapshotTimestamp,
		CutTimestamp:      e.cutTS,
	}, nil
}

// BackupAndVerifyRestore coordinates a cluster-wide HLC-consistent backup across
// every active range into a real clusterbackup.BackupRepository, verifies the
// certificate & RestoreStagingPermit via VerifyRestoreArtifacts, and streams
// every restored accounts/ledger_entries artifact through VerifySnapshotArtifact
// to verify full conservation-of-money and ledger reconciliation out-of-band.
func (c *Cluster) BackupAndVerifyRestore(
	ctx context.Context,
	expectedTotal int64,
	expectedAccounts int,
	initialBalance int64,
) (rf3bench.BackupVerifyInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	started := time.Now()
	info := rf3bench.BackupVerifyInfo{ExpectedTotal: expectedTotal}

	// Pin consistent immutable LinearizableSnapshotCuts across all ranges under a brief cutover barrier,
	// then immediately release the barrier so live OLTP continues during out-of-band export & restore verify.
	c.cutoverMu.Lock()
	ranges := sortRangesByGroupKey(c.activeRangesSnapshot())
	snapTime := c.currentGateway().clock.Now()
	catGen := c.holder.Current().Generation()

	pinned := make([]*pinnedBackupExporter, len(ranges))
	var pinErr error
	for i, r := range ranges {
		cut, member, err := c.openRangeLeaderSnapshot(ctx, r)
		if err != nil {
			pinErr = fmt.Errorf("pin snapshot %s: %w", r.shardID, err)
			break
		}
		pinned[i] = &pinnedBackupExporter{cut: cut, cutTS: snapTime, member: member}
	}
	c.cutoverMu.Unlock()

	defer func() {
		for _, p := range pinned {
			if p != nil && p.cut != nil {
				_ = p.cut.Close()
			}
		}
	}()
	if pinErr != nil {
		info.Summary = pinErr.Error()
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, pinErr
	}

	backupDir := filepath.Join(c.rootDir, fmt.Sprintf("backup-verify-%d", started.UnixNano()))
	if err := os.MkdirAll(backupDir, 0o700); err != nil {
		return info, err
	}
	defer os.RemoveAll(backupDir)

	repo, err := clusterbackup.OpenBackupRepository(backupDir, clusterbackup.RepositoryLimits{
		MaxBackups:       4,
		MaxArtifacts:     max(len(ranges)*2, 64),
		MaxArtifactBytes: 64 << 20,
		MaxDiskBytes:     512 << 20,
	})
	if err != nil {
		return info, fmt.Errorf("OpenBackupRepository: %w", err)
	}
	defer repo.Close()

	opDigest := sha256.Sum256([]byte(fmt.Sprintf("rf3soak-backup-%d-%d", catGen, started.UnixNano())))
	info.OperationHex = hex.EncodeToString(opDigest[:8])
	info.SnapshotHLCWall = snapTime.WallTime
	info.SnapshotHLCLogic = snapTime.Logical
	info.RangesBackedUp = len(ranges)

	groups := make([]raftmember.GroupKey, len(ranges))
	sources := make([]clusterbackup.ConsistentArtifactSource, len(ranges))
	groupTable := make(map[raftmember.GroupKey]string, len(ranges))
	for i, r := range ranges {
		groups[i] = r.groupKey
		groupTable[r.groupKey] = r.table
		ts := snapTime
		sources[i] = clusterbackup.ConsistentArtifactSource{
			Group:        r.groupKey,
			SourceMember: pinned[i].member,
			Exporter:     pinned[i],
			ProbeClock: func(context.Context) (clusterbackup.ClockProbeResult, error) {
				return clusterbackup.ClockProbeResult{CommitClock: ts, AsOfFloor: ts, AsOfArmed: true}, nil
			},
		}
	}

	authority := clusterbackup.CatalogCut{
		Generation:       catGen,
		Digest:           sha256.Sum256([]byte(fmt.Sprintf("catalog-gen-%d-ranges-%d", catGen, len(ranges)))),
		PolicyGeneration: 5,
		Groups:           groups,
	}
	cc, err := repo.CollectConsistentLive(
		ctx,
		opDigest,
		authority,
		hlc.Timestamp{},
		sources,
		func(context.Context, []clusterbackup.GroupCut) error { return nil },
	)
	if err != nil {
		info.Summary = fmt.Sprintf("CollectConsistentLive failed: %v", err)
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, err
	}
	if err := clusterbackup.VerifyConsistentCertificate(cc); err != nil {
		info.Summary = fmt.Sprintf("VerifyConsistentCertificate failed: %v", err)
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, err
	}
	for _, gcut := range cc.Certificate.Groups {
		info.ArtifactBytes += gcut.ArtifactBytes
	}

	// Out-of-band restore artifact verification into a fresh target cluster identity.
	restoreID := sha256.Sum256(append([]byte("restore-"), opDigest[:]...))
	targetClusterID := c.domain.ClusterID
	targetClusterID[0] ^= 0xFF
	targetClusterInc := c.domain.ClusterIncarnation
	targetClusterInc[0] ^= 0xFF
	payloadBuf := make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
	permit, err := clusterbackup.VerifyRestoreArtifacts(
		ctx,
		cc.Certificate,
		restoreID,
		targetClusterID,
		targetClusterInc,
		clusterbackup.RestoreVerifyOptions{
			Source:           repo,
			MaxArtifactBytes: 64 << 20,
			MaxTotalBytes:    512 << 20,
			PayloadBuffer:    payloadBuf,
		},
	)
	if err != nil {
		info.Summary = fmt.Sprintf("VerifyRestoreArtifacts failed: %v", err)
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, err
	}
	info.PermitVerified = int(permit.Groups) == len(ranges)

	// Decode every accounts & ledger_entries row straight out of the verified backup
	// artifacts and prove the restored snapshot satisfies conservation-of-money!
	var (
		restoredAccounts []rf3bench.AccountRecord
		restoredLedgers  []rf3bench.LedgerRecord
	)
	for _, gcut := range cc.Certificate.Groups {
		table := groupTable[gcut.Group]
		if table != "accounts" && table != "ledger_entries" {
			continue
		}
		reader, err := repo.OpenBackupArtifact(ctx, cc.Certificate.Operation, gcut.Group)
		if err != nil {
			info.Summary = fmt.Sprintf("OpenBackupArtifact(%s): %v", table, err)
			info.ElapsedMS = time.Since(started).Milliseconds()
			return info, err
		}
		_, verifyErr := replicatedstate.VerifySnapshotArtifact(reader, replicatedstate.SnapshotArtifactCallbacks{
			PayloadBuffer: payloadBuf[:0],
			Rows: func(_ replicatedstate.SnapshotArtifactCheckpoint, rows replicatedstate.SnapshotArtifactRows) error {
				if rows.Table() != replicatedstate.SnapshotArtifactUser {
					return nil
				}
				it := rows.Iterator()
				for {
					_, val, ok := it.Next()
					if !ok {
						break
					}
					switch table {
					case "accounts":
						var acct rf3bench.AccountRecord
						if err := json.Unmarshal(val, &acct); err != nil {
							return err
						}
						restoredAccounts = append(restoredAccounts, acct)
					case "ledger_entries":
						var entry rf3bench.LedgerRecord
						if err := json.Unmarshal(val, &entry); err != nil {
							return err
						}
						restoredLedgers = append(restoredLedgers, entry)
					}
				}
				return nil
			},
		})
		closeErr := reader.Close()
		if verifyErr != nil || closeErr != nil {
			info.Summary = fmt.Sprintf("restore decode(%s): %v", table, errors.Join(verifyErr, closeErr))
			info.ElapsedMS = time.Since(started).Milliseconds()
			return info, errors.Join(verifyErr, closeErr)
		}
	}

	inv := rf3bench.EvaluateConsistencySnapshot(
		"backup_restore",
		time.Since(started).Milliseconds(),
		rf3bench.ConsistencySnapshot{
			Accounts:       restoredAccounts,
			LedgerEntries:  restoredLedgers,
			PendingIntents: 0,
			ActiveRanges:   len(ranges),
		},
		expectedAccounts,
		initialBalance,
		nil,
		nil,
	)
	info.RestoredAccounts = inv.AccountCount
	info.RestoredLedger = inv.LedgerCount
	info.RestoredTotal = inv.TotalBalance
	info.ConservationOK = inv.Passed && inv.TotalBalance == expectedTotal
	info.LedgerReconciled = inv.LedgerReconciled
	info.ElapsedMS = time.Since(started).Milliseconds()
	info.Summary = inv.Summary
	return info, nil
}

// InjectLatencyAndCancelStorm injects transient TCP dial latency on nodeIdx and
// drives a concurrent burst of short-deadline cancelled queries & transactions
// to stress backpressure and cancellation cleanup paths.
func (c *Cluster) InjectLatencyAndCancelStorm(
	ctx context.Context,
	nodeIdx int,
	delay time.Duration,
	cancelOps int,
) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	releaseHold := c.holdCheckpoints()
	defer releaseHold()

	nodeIdx = normalizeNodeIdx(nodeIdx)
	if cancelOps <= 0 {
		cancelOps = 6
	}

	c.net.delayNS[nodeIdx].Store(delay.Nanoseconds())
	defer c.net.delayNS[nodeIdx].Store(0)

	var wg sync.WaitGroup
	for i := 0; i < cancelOps; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			timeout := time.Duration(3+(idx%10)) * time.Millisecond
			shortCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			if idx%2 == 0 {
				_, _ = c.RangeScanAccounts(shortCtx, 16)
			} else {
				authCtx, err := c.authContext(shortCtx)
				if err == nil {
					_, _ = c.executor.Query(authCtx, gateway.Query{
						SQL:    `SELECT id, customer_id, balance, version FROM accounts WHERE id = ?`,
						Params: []shardservice.Param{shardservice.StringParam("acct-00000")},
					})
				}
			}
		}(i)
	}
	wg.Wait()

	return rf3bench.FaultTargetInfo{
		Target: fmt.Sprintf("node-%d", nodeIdx+1),
		Details: map[string]string{
			"delay_ms":   fmt.Sprintf("%d", delay.Milliseconds()),
			"cancel_ops": fmt.Sprintf("%d", cancelOps),
		},
	}, nil
}

// InjectDiskPressureENOSPC drives the cluster's resourceguard.DiskSpaceGuard
// through a full Normal -> SoftPressure -> HardReserve -> Normal ENOSPC cycle:
//   - SoftPressure: rejects bulk writes with retryable SQLSTATE 53100, triggers
//     live WAL/checkpoint reclamation hooks, and keeps user DML admitted.
//   - HardReserve: rejects user DML/DDL writes cleanly with retryable SQLSTATE
//     53100 (ErrDiskHardReserve) while reads, Raft WAL appends, checkpoints,
//     reclamation, and 3/3 quorum heartbeats remain 100% alive.
//   - Normal: clears pressure past hysteresis and proves live user writes
//     immediately resume succeeding with zero corruption or wedged state.
func (c *Cluster) InjectDiskPressureENOSPC(ctx context.Context, hold time.Duration) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	target := rf3bench.FaultTargetInfo{Target: "cluster-disk-guard"}
	if c.diskGuard == nil || c.diskProbe == nil {
		return target, errors.New("rf3cluster: disk space guard not configured")
	}

	// Always restore disk headroom to Normal on exit so cancellation or error
	// can never leave the cluster wedged in HardReserve.
	defer func() {
		c.diskProbe.setNormal()
		c.diskGuard.Refresh()
	}()

	beforeSnap := c.diskGuard.Snapshot()

	// Phase 1: Normal -> SoftPressure.
	c.diskProbe.setSoftPressure()
	c.diskGuard.Refresh()
	if got := c.diskGuard.Tier(); got != resourceguard.DiskTierSoftPressure {
		return target, fmt.Errorf("expected DiskTierSoftPressure, got %s", got)
	}
	bulkErr := c.diskGuard.AdmitBulkWrite()
	if err := verifyDiskPressure53100(bulkErr, resourceguard.ErrDiskSoftPressure, "soft_pressure bulk write"); err != nil {
		return target, err
	}
	if err := c.diskGuard.AdmitUserWrite(); err != nil {
		return target, fmt.Errorf("user write rejected prematurely in SoftPressure: %w", err)
	}
	softSnap := c.diskGuard.Snapshot()
	if softSnap.ReclaimTriggers <= beforeSnap.ReclaimTriggers {
		return target, fmt.Errorf("OnReclaim hook did not fire in SoftPressure (before=%d after=%d)",
			beforeSnap.ReclaimTriggers, softSnap.ReclaimTriggers)
	}

	// Phase 2: SoftPressure -> HardReserve.
	c.diskProbe.setHardReserve()
	c.diskGuard.Refresh()
	if got := c.diskGuard.Tier(); got != resourceguard.DiskTierHardReserve {
		return target, fmt.Errorf("expected DiskTierHardReserve, got %s", got)
	}
	if err := verifyDiskPressure53100(c.diskGuard.AdmitUserWrite(), resourceguard.ErrDiskHardReserve, "hard_reserve guard AdmitUserWrite"); err != nil {
		return target, err
	}
	if err := c.diskGuard.AdmitCriticalWrite(); err != nil {
		return target, fmt.Errorf("critical write rejected in HardReserve: %w", err)
	}

	// Verify live distributed transfer, batch upsert, and gateway SQL Exec all
	// fail cleanly with retryable SQLSTATE 53100 (ErrDiskHardReserve).
	probeCtx, cancelProbe := context.WithTimeout(ctx, 5*time.Second)
	defer cancelProbe()

	transferOutcome, transferErr := c.ExecuteTransfer(probeCtx, rf3bench.TransferOp{
		TransferID:  "enospc-probe-transfer",
		FromAccount: "acct-00000",
		ToAccount:   "acct-00001",
		Amount:      1,
		Seq:         1,
	})
	if transferOutcome != rf3bench.TransferOutcomeAbortedDiskFull {
		return target, fmt.Errorf("ExecuteTransfer under HardReserve outcome=%v err=%v, want TransferOutcomeAbortedDiskFull", transferOutcome, transferErr)
	}
	if err := verifyDiskPressure53100(transferErr, resourceguard.ErrDiskHardReserve, "hard_reserve ExecuteTransfer"); err != nil {
		return target, err
	}

	batchErr := c.BatchUpsertCustomers(probeCtx, []rf3bench.CustomerRecord{
		{ID: "cust-00000", Name: "Customer 00000", Tier: "gold", Version: 1},
	})
	if err := verifyDiskPressure53100(batchErr, resourceguard.ErrDiskHardReserve, "hard_reserve BatchUpsertCustomers"); err != nil {
		return target, err
	}

	authCtx, err := c.authContext(probeCtx)
	if err != nil {
		return target, err
	}
	_, execErr := c.executor.Exec(authCtx, gateway.Query{
		SQL: `UPDATE customers SET tier = 'gold' WHERE id = 'cust-00000'`,
	})
	if err := verifyDiskPressure53100(execErr, resourceguard.ErrDiskHardReserve, "hard_reserve gateway.Exec"); err != nil {
		return target, err
	}

	// Reads must continue succeeding cleanly while user writes are fenced by HardReserve.
	// Retry briefly only if a pre-existing in-flight 2PC transaction still holds a
	// transient intent on acct-00000 while finishing its commit/release.
	var readErr error
	for attempt := 0; attempt < 10; attempt++ {
		_, _, readErr = c.PointReadAccount(probeCtx, "acct-00000")
		if readErr == nil {
			break
		}
		if !errors.Is(readErr, gateway.ErrReplicatedReadIntentActive) {
			return target, fmt.Errorf("PointReadAccount failed during HardReserve: %w", readErr)
		}
		select {
		case <-probeCtx.Done():
			return target, fmt.Errorf("PointReadAccount timed out waiting for in-flight intent during HardReserve: %w", probeCtx.Err())
		case <-time.After(15 * time.Millisecond):
		}
	}
	if readErr != nil {
		return target, fmt.Errorf("PointReadAccount remained blocked by active intent during HardReserve: %w", readErr)
	}

	// Prove critical Raft WAL appends (catalog checkpoint publication through
	// NodeSubmissionSequencer), checkpoint reclamation, and quorum heartbeats
	// stay 100% alive under HardReserve.
	for i := 0; i < rf3Voters; i++ {
		node := c.nodes[i]
		node.mu.Lock()
		store := node.store
		down := node.down
		node.mu.Unlock()
		if down || store == nil {
			return target, fmt.Errorf("node-%d unexpectedly down during HardReserve", i+1)
		}
		if cpErr := store.CheckpointDescriptorCatalog(); cpErr != nil {
			return target, fmt.Errorf("node-%d critical CheckpointDescriptorCatalog failed during HardReserve: %w", i+1, cpErr)
		}
		if gcErr := store.ReclaimCheckpoints(); gcErr != nil {
			return target, fmt.Errorf("node-%d critical ReclaimCheckpoints failed during HardReserve: %w", i+1, gcErr)
		}
		if recErr := store.StartReclaimDeadNodeLogPrefix(); recErr != nil && !errors.Is(recErr, raftstore.ErrBounds) {
			return target, fmt.Errorf("node-%d critical StartReclaimDeadNodeLogPrefix failed during HardReserve: %w", i+1, recErr)
		}
	}
	if healthErr := c.WaitClusterHealthy(probeCtx); healthErr != nil {
		return target, fmt.Errorf("cluster quorum unhealthy during HardReserve: %w", healthErr)
	}

	// Hold HardReserve briefly so concurrent OLTP workers actively encounter
	// retryable 53100 rejections while Raft heartbeats continue running.
	effectiveHold := max(hold, 80*time.Millisecond)
	holdTimer := time.NewTimer(effectiveHold)
	select {
	case <-holdTimer.C:
	case <-ctx.Done():
		holdTimer.Stop()
	}

	// Phase 3: HardReserve -> Normal recovery past hysteresis.
	c.diskProbe.setNormal()
	c.diskGuard.Refresh()
	if got := c.diskGuard.Tier(); got != resourceguard.DiskTierNormal {
		return target, fmt.Errorf("expected DiskTierNormal after space freed, got %s", got)
	}
	if err := c.diskGuard.AdmitUserWrite(); err != nil {
		return target, fmt.Errorf("AdmitUserWrite still failing after recovery: %w", err)
	}
	if err := c.diskGuard.AdmitBulkWrite(); err != nil {
		return target, fmt.Errorf("AdmitBulkWrite still failing after recovery: %w", err)
	}

	// Prove live 2PC user writes immediately resume succeeding post-recovery
	// (retrying briefly on retriable 40001 write conflicts with live workers).
	recCtx, cancelRec := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancelRec()
	var recoveryErr error
	for attempt := 0; attempt < 8; attempt++ {
		recoveryErr = c.BatchUpsertCustomers(recCtx, []rf3bench.CustomerRecord{
			{ID: "cust-00000", Name: "Customer 00000", Tier: "platinum", Version: time.Now().UnixNano()},
		})
		if recoveryErr == nil {
			break
		}
		if !isConflictError(recoveryErr) {
			return target, fmt.Errorf("live user write failed to resume after ENOSPC recovery: %w", recoveryErr)
		}
		select {
		case <-recCtx.Done():
			return target, fmt.Errorf("live user write recovery timed out: %w", recCtx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if recoveryErr != nil {
		return target, fmt.Errorf("live user write conflicted through all retries after ENOSPC recovery: %w", recoveryErr)
	}

	afterSnap := c.diskGuard.Snapshot()
	return rf3bench.FaultTargetInfo{
		Target: "cluster-disk-guard",
		Details: map[string]string{
			"transitions":        "normal->soft_pressure->hard_reserve->normal",
			"sqlstate":           resourceguard.SQLStateDiskFull,
			"hold_ms":            fmt.Sprintf("%d", effectiveHold.Milliseconds()),
			"user_rejections":    fmt.Sprintf("%d", afterSnap.UserRejections-beforeSnap.UserRejections),
			"bulk_rejections":    fmt.Sprintf("%d", afterSnap.BulkRejections-beforeSnap.BulkRejections),
			"reclaim_triggers":   fmt.Sprintf("%d", afterSnap.ReclaimTriggers-beforeSnap.ReclaimTriggers),
			"critical_wal_alive": "true",
			"recovery_write_ok":  "true",
		},
	}, nil
}

func verifyDiskPressure53100(err error, wantSentinel error, label string) error {
	if err == nil {
		return fmt.Errorf("%s: succeeded unexpectedly, want %v", label, wantSentinel)
	}
	if !errors.Is(err, wantSentinel) {
		return fmt.Errorf("%s: err=%v, want errors.Is(_, %v)", label, err, wantSentinel)
	}
	if !errors.Is(err, resourceguard.ErrDiskWatermarkExceeded) {
		return fmt.Errorf("%s: err=%v does not unwrap to ErrDiskWatermarkExceeded", label, err)
	}
	var coded interface {
		SQLState() string
		Retryable() bool
	}
	if !errors.As(err, &coded) {
		return fmt.Errorf("%s: err=%v missing SQLState()/Retryable() contract", label, err)
	}
	if coded.SQLState() != resourceguard.SQLStateDiskFull || !coded.Retryable() {
		return fmt.Errorf("%s: SQLState=%q Retryable=%t, want %q/true",
			label, coded.SQLState(), coded.Retryable(), resourceguard.SQLStateDiskFull)
	}
	return nil
}

// CrashWithTornWALAndRestartNode simulates sudden power loss on a single
// non-quorum-breaking RF3 node: stops the node, appends torn trailing bytes to
// its active seglog Raft WAL segment file on disk, holds the node offline while
// the surviving 2/3 quorum continues committing live OLTP writes, reopens
// NodeStore verifying seglog truncates the torn tail cleanly without losing any
// committed entry, and waits for full replica catch-up across all active ranges.
func (c *Cluster) CrashWithTornWALAndRestartNode(
	ctx context.Context,
	nodeIdx int,
	hold time.Duration,
	seq uint64,
) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	nodeIdx = normalizeNodeIdx(nodeIdx)
	targetName := fmt.Sprintf("node-%d", nodeIdx+1)
	node := c.nodes[nodeIdx]

	releaseHold := c.holdCheckpoints()
	defer releaseHold()

	if err := c.stopNode(nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("stop %s: %w", targetName, err)
	}

	// Ensure surviving 2/3 quorum serves all ranges while nodeIdx is offline.
	if err := c.ensureQuorumFailover(ctx); err != nil {
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, err
	}

	// Locate the exact active Raft WAL segment from seglog META and append a
	// realistic power-loss torn tail before reopening from disk.
	activeSegPath, activeCapacity, locErr := locateActiveRaftWALSegment(node.storeDir)
	if locErr != nil {
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("locate active WAL on %s: %w", targetName, locErr)
	}
	origSize, tornBytes, tornPattern, tearErr := injectTornRaftWALTail(activeSegPath, activeCapacity, seq)
	if tearErr != nil {
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("inject torn WAL tail on %s: %w", targetName, tearErr)
	}

	if hold > 0 {
		timer := time.NewTimer(hold)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}

	restartCtx, cancelRestart := context.WithTimeout(context.WithoutCancel(ctx), 25*time.Second)
	defer cancelRestart()
	recoveredSize, err := c.restartNodeFromDiskWithWALCheck(restartCtx, nodeIdx, activeSegPath)
	if err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("torn-WAL restart %s (%s): %w", targetName, tornPattern, err)
	}
	tailTruncated := tornBytes == 0 || (recoveredSize >= 0 && recoveredSize <= origSize)
	if !tailTruncated {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf(
			"torn WAL tail was not truncated on %s: orig=%d torn=%d recovered=%d",
			targetName, origSize, tornBytes, recoveredSize,
		)
	}

	if err := c.waitNodeCaughtUp(restartCtx, nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("catchup after torn-WAL restart %s: %w", targetName, err)
	}

	return rf3bench.FaultTargetInfo{
		Target: targetName,
		Details: map[string]string{
			"active_segment":  filepath.Base(activeSegPath),
			"torn_pattern":    tornPattern,
			"orig_bytes":      fmt.Sprintf("%d", origSize),
			"torn_bytes":      fmt.Sprintf("%d", tornBytes),
			"recovered_bytes": fmt.Sprintf("%d", recoveredSize),
			"tail_truncated":  fmt.Sprintf("%t", tailTruncated),
			"hold_ms":         fmt.Sprintf("%d", hold.Milliseconds()),
			"ranges_reopened": fmt.Sprintf("%d", len(c.activeRangesSnapshot())),
		},
	}, nil
}

var seglogMetaCRCTable = crc32c.Table

// locateActiveRaftWALSegment reads the dual-slot seglog META file inside a
// stopped NodeStore's log directory to find the exact active segment-*.dat
// path and its immutable segment capacity.
func locateActiveRaftWALSegment(storeDir string) (string, uint64, error) {
	const (
		slotBytes       = 4096
		slotCRCOffset   = slotBytes - 4
		activeDescStart = 184
	)
	metaPath := filepath.Join(storeDir, "log", "META")
	f, err := os.Open(metaPath)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()

	var (
		slotBuf        [slotBytes]byte
		bestGen        uint64
		bestFileID     [16]byte
		bestCapacity   uint64
		foundValidSlot bool
	)
	for slot := 0; slot < 2; slot++ {
		if _, err := f.ReadAt(slotBuf[:], int64(slot*slotBytes)); err != nil {
			continue
		}
		if string(slotBuf[:8]) != "VDBSMETA" {
			continue
		}
		wantCRC := binary.LittleEndian.Uint32(slotBuf[slotCRCOffset:])
		if crc32.Checksum(slotBuf[:slotCRCOffset], seglogMetaCRCTable) != wantCRC {
			continue
		}
		gen := binary.LittleEndian.Uint64(slotBuf[16:24])
		var fileID [16]byte
		copy(fileID[:], slotBuf[activeDescStart:activeDescStart+16])
		capBytes := binary.LittleEndian.Uint64(slotBuf[activeDescStart+72 : activeDescStart+80])
		if gen == 0 || fileID == ([16]byte{}) || capBytes == 0 {
			continue
		}
		if !foundValidSlot || gen > bestGen {
			foundValidSlot = true
			bestGen = gen
			bestFileID = fileID
			bestCapacity = capBytes
		}
	}
	if !foundValidSlot {
		return "", 0, fmt.Errorf("no valid seglog META slot in %s", metaPath)
	}
	segPath := filepath.Join(storeDir, "log", "segment-"+hex.EncodeToString(bestFileID[:])+".dat")
	if _, err := os.Stat(segPath); err != nil {
		return "", 0, err
	}
	return segPath, bestCapacity, nil
}

// injectTornRaftWALTail appends realistic power-loss torn trailing bytes to the
// EOF of a stopped node's active seglog WAL segment while staying within
// capacity, cycling across partial-header and zero-filled EOF growth patterns.
func injectTornRaftWALTail(segPath string, capacity uint64, seq uint64) (origSize int64, tornBytes int64, pattern string, err error) {
	info, err := os.Stat(segPath)
	if err != nil {
		return 0, 0, "", err
	}
	origSize = info.Size()
	if origSize < 0 || uint64(origSize) >= capacity {
		return origSize, 0, "at_capacity_skip", nil
	}
	avail := capacity - uint64(origSize)

	var scratch [512]byte
	var payload []byte
	switch seq % 3 {
	case 0:
		n := int(min(avail, 23))
		payload = scratch[:n]
		if n >= 8 {
			binary.LittleEndian.PutUint32(payload[0:4], 512) // claimed wave length
			binary.LittleEndian.PutUint16(payload[4:6], 1)   // RecordWave
			binary.LittleEndian.PutUint16(payload[6:8], 1)   // canonicalFormatMarker
		}
		for i := 8; i < n; i++ {
			payload[i] = 0xA5
		}
		pattern = "partial_header_23b"
	case 1:
		if avail >= 512 {
			payload = scratch[:512] // all zeros: simulated inode EOF growth before payload flush
			pattern = "zero_eof_growth_512b"
		} else {
			n := int(min(avail, 23))
			payload = scratch[:n]
			pattern = "zero_eof_short"
		}
	default:
		if avail >= 512 {
			payload = scratch[:512]
			binary.LittleEndian.PutUint32(payload[0:4], 512)
			binary.LittleEndian.PutUint16(payload[4:6], 1)
			binary.LittleEndian.PutUint16(payload[6:8], 1)
			payload[8], payload[9], payload[10], payload[11] = 0xDE, 0xAD, 0xBE, 0xEF
			// Remaining bytes [12:512] stay zeroed: torn header + unwritten payload tail.
			pattern = "partial_header_zero_payload_512b"
		} else {
			n := int(min(avail, 23))
			payload = scratch[:n]
			for i := range payload {
				payload[i] = 0x5A
			}
			pattern = "partial_header_short"
		}
	}

	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return origSize, 0, pattern, err
	}
	n, writeErr := f.Write(payload)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return origSize, 0, pattern, err
	}
	return origSize, int64(n), pattern, nil
}

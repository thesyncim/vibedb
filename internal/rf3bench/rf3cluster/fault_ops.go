package rf3cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

// CrashAndRestartNode performs an ungraceful stop of one RF3 physical node
// (preserving 2/3 quorum while live OLTP traffic continues), holds it down for
// hold, then reopens its NodeStore and every shard SQL database from disk and
// verifies full Raft catch-up across all active ranges.
func (c *Cluster) CrashAndRestartNode(ctx context.Context, nodeIdx int, hold time.Duration) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	nodeIdx = nodeIdx % rf3Voters
	if nodeIdx < 0 {
		nodeIdx += rf3Voters
	}
	targetName := fmt.Sprintf("node-%d", nodeIdx+1)

	if err := c.stopNode(nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("stop %s: %w", targetName, err)
	}

	// Ensure surviving 2/3 quorum elects leaders for any ranges previously led by nodeIdx (in parallel).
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
	if err := errors.Join(failErrs...); err != nil {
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
	node := c.nodes[nodeIdx]
	ranges := c.activeRangesSnapshot()

	store, err := raftstore.OpenNodeStore(node.storeDir, node.nodeIdentity, c.walKey, c.nodeStoreOpts)
	if err != nil {
		return fmt.Errorf("OpenNodeStore: %w", err)
	}
	seq, err := raftstore.NewNodeSubmissionSequencer(store, max(c.cfg.MaxRanges*2, 128))
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("NewNodeSubmissionSequencer: %w", err)
	}

	reopenedShards := make(map[raftmember.GroupKey]*nodeShardMeta, len(ranges))
	closeOpened := func() {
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
			return res.err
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
	node.shards = reopenedShards
	node.mu.Unlock()

	if err := c.startNodeRuntime(nodeIdx, ranges); err != nil {
		closeOpened()
		node.mu.Lock()
		node.store, node.sequencer = nil, nil
		node.mu.Unlock()
		return err
	}
	_ = ctx
	return nil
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
				c.cleanupRangeOnNodes(child)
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
	c.cleanupRangeOnNodes(parent)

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
		topo, ok := c.tables[name]
		if !ok || len(topo.ranges) == 0 {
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
			store := node.store
			pr := node.peerRuntime
			down := node.down
			node.mu.Unlock()
			if down || seq == nil || store == nil || pr == nil {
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
			rt, err := raftmember.AdoptNodeRuntime(persistence, meta.db, meta.apply)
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

func (c *Cluster) cleanupRangeOnNodes(r *rangeInfo) {
	if r == nil {
		return
	}
	for nodeIdx := 0; nodeIdx < rf3Voters; nodeIdx++ {
		node := c.nodes[nodeIdx]
		meta := r.perNode[nodeIdx]
		if meta == nil {
			continue
		}
		node.mu.Lock()
		pr := node.peerRuntime
		delete(node.shards, r.groupKey)
		node.mu.Unlock()
		if pr != nil {
			_ = pr.UnregisterExecutionGroup(meta.identity)
		}
		if meta.apply != nil {
			_ = meta.apply.Close()
			meta.apply = nil
		}
		if meta.db != nil {
			_ = meta.db.Close()
			meta.db = nil
		}
	}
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

// FailoverGateway simulates an ungraceful gateway replacement by closing the
// current durable 2PC decision journal, instantiating a cold participant store
// + coordinator with zero in-memory cache on the same durable journal + salt,
// and running durable 2PC recovery.
func (c *Cluster) FailoverGateway(ctx context.Context) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	c.cutoverMu.Lock()
	defer c.cutoverMu.Unlock()

	c.gwMu.Lock()
	old := c.gw
	if old != nil && old.journal != nil {
		_ = old.journal.Close()
	}
	next, err := c.openGatewayStack()
	if err != nil {
		c.gwMu.Unlock()
		return rf3bench.FaultTargetInfo{Target: "gateway"}, err
	}
	c.gw = next
	c.gwMu.Unlock()

	if err := next.coord.Recover(ctx); err != nil {
		return rf3bench.FaultTargetInfo{Target: "gateway"}, fmt.Errorf("gateway Recover: %w", err)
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
			CurrentHLC:   func(context.Context) (hlc.Timestamp, error) { return ts, nil },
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
				if rows.Collection() != replicatedstate.SnapshotArtifactUser {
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

	nodeIdx = nodeIdx % rf3Voters
	if nodeIdx < 0 {
		nodeIdx += rf3Voters
	}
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

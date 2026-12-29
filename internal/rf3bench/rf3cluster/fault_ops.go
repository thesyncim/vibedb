package rf3cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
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
		apply    *clusterdriver.ReplicatedApply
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

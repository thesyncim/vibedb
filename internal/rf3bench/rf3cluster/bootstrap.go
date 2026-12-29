package rf3cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"path/filepath"
	"runtime"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func splitInitialRangeCounts(total int) (accounts, ledger, customers int) {
	accounts = max(total/2, 1)
	remaining := total - accounts
	ledger = max(remaining/2, 1)
	customers = max(remaining-ledger, 1)
	for accounts+ledger+customers > total {
		if accounts > 1 {
			accounts--
		} else if ledger > 1 {
			ledger--
		} else {
			customers--
		}
	}
	for accounts+ledger+customers < total {
		accounts++
	}
	return accounts, ledger, customers
}

type bucketSpan struct {
	start uint32
	end   uint32
}

func partitionVirtualBuckets(count int) []bucketSpan {
	totalBuckets := distribution.VirtualBucketCount(distribution.DefaultVirtualBucketBits)
	out := make([]bucketSpan, count)
	for i := 0; i < count; i++ {
		start := uint32((uint64(i) * uint64(totalBuckets)) / uint64(count))
		end := uint32((uint64(i+1) * uint64(totalBuckets)) / uint64(count))
		out[i] = bucketSpan{start: start, end: end}
	}
	return out
}

func keyRangeForBuckets(startBucket, endBucket uint32) distribution.KeyRange {
	totalBuckets := distribution.VirtualBucketCount(distribution.DefaultVirtualBucketBits)
	shift := uint(64 - distribution.DefaultVirtualBucketBits)
	var startPt distribution.KeyspacePoint
	binary.BigEndian.PutUint64(startPt[:], uint64(startBucket)<<shift)
	if endBucket >= totalBuckets {
		return distribution.KeyRange{
			Start: startPt,
			End:   distribution.KeyspaceEnd{Max: true},
		}
	}
	var endPt distribution.KeyspacePoint
	binary.BigEndian.PutUint64(endPt[:], uint64(endBucket)<<shift)
	return distribution.KeyRange{
		Start: startPt,
		End:   distribution.KeyspaceEnd{Point: endPt},
	}
}

func (c *Cluster) newRangeSpec(spec tableSpec, startBucket, endBucket uint32) *rangeInfo {
	seq := c.nextRangeSeq.Add(1)
	allocGen := c.nextAllocGen.Add(1)
	shardID := distribution.ShardID(fmt.Sprintf("%s-r%04d", spec.name, seq))
	var groupID, shardInc [16]byte
	binary.BigEndian.PutUint64(groupID[0:8], 0x50a4000000000000|seq)
	binary.BigEndian.PutUint64(groupID[8:16], allocGen)
	binary.BigEndian.PutUint64(shardInc[0:8], 0x51a4000000000000|seq)
	binary.BigEndian.PutUint64(shardInc[8:16], allocGen)

	return &rangeInfo{
		table:        spec.name,
		distribution: spec.distribution,
		shardID:      shardID,
		allocGen:     allocGen,
		groupKey: raftmember.GroupKey{
			ClusterID:             c.domain.ClusterID,
			ClusterIncarnation:    c.domain.ClusterIncarnation,
			TopologyRecoveryEpoch: topologyRecoveryEpoch,
			ShardIncarnation:      shardInc,
			GroupID:               groupID,
		},
		keyRange:    keyRangeForBuckets(startBucket, endBucket),
		startBucket: startBucket,
		endBucket:   endBucket,
	}
}

func makeBootstrapSnapshot() *pb.Snapshot {
	idx, term := uint64(1), uint64(1)
	return &pb.Snapshot{
		Data: []byte("vibedb-rf3-soak-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &idx,
			Term:      &term,
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
}

func defaultAuthorityProfile() clusterdriver.ReplicatedAuthorityProfile {
	return clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5,
		ProtectionEpoch:        7,
		OwnershipEpoch:         11,
		SchemaGeneration:       13,
		RoutingVersion:         17,
		RouteGeneration:        19,
	}
}

func defaultApplyOptions(kr distribution.KeyRange) clusterdriver.ReplicatedApplyOptions {
	return clusterdriver.ReplicatedApplyOptions{
		MaxSessions: 32,
		RetryWindow: 8,
		TxnLimits: durable.TxnLimits{
			MaxTables:    16,
			MaxDocuments: 1024,
			MaxBytes:     256 << 20,
		},
		Placement: clusterdriver.ReplicatedPlacementProfile{
			Format:        clusterdriver.ReplicatedPlacementProfileFormat,
			ShardKeys:     []string{"/id"},
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			Range:         kr,
		},
	}
}

func (c *Cluster) makeGroupDescriptor(nodeIdx int, r *rangeInfo) raftstore.GroupDescriptor {
	var storeID [16]byte
	copy(storeID[:], r.groupKey.GroupID[:])
	storeID[0] ^= byte(0x80 + nodeIdx + 1)
	return raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: topologyRecoveryEpoch,
		AllocationGeneration:  r.allocGen,
		MemberID:              uint64(nodeIdx + 1),
		GroupID:               r.groupKey.GroupID,
		ShardIncarnation:      r.groupKey.ShardIncarnation,
		StoreID:               storeID,
		Distribution:          string(r.distribution),
		Shard:                 string(r.shardID),
	}
}

func (c *Cluster) provisionAllNodesInitial(ctx context.Context, ranges []*rangeInfo) error {
	var wg sync.WaitGroup
	errs := make([]error, rf3Voters)
	for nodeIdx := 0; nodeIdx < rf3Voters; nodeIdx++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = c.provisionNodeInitial(ctx, idx, ranges)
		}(nodeIdx)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			return fmt.Errorf("rf3cluster: provision node %d: %w", i+1, err)
		}
	}
	for _, r := range ranges {
		c.populateRangeDescriptor(r)
	}
	return nil
}

// submissionCapacity is a node's submission ring size: at least two slots per
// range, as the power of two the sequencer requires.
func submissionCapacity(maxRanges int) int {
	return 1 << bits.Len(uint(max(2*maxRanges, 128)-1))
}

func (c *Cluster) provisionNodeInitial(ctx context.Context, nodeIdx int, ranges []*rangeInfo) error {
	node := c.nodes[nodeIdx]
	bootstrap := makeBootstrapSnapshot()

	// CreateNodeStore admits up to MaxPersistGroupBatches-1 initial bootstraps;
	// any additional groups (for 16..128+ ranges) are registered cleanly via
	// RegisterGroupWithSnapshot before starting the sequencer.
	initialBatch := min(len(ranges), raftstore.MaxPersistGroupBatches-1)
	boots := make([]raftstore.NodeBootstrap, initialBatch)
	for i := 0; i < initialBatch; i++ {
		boots[i] = raftstore.NodeBootstrap{
			Descriptor: c.makeGroupDescriptor(nodeIdx, ranges[i]),
			Snapshot:   bootstrap,
		}
	}
	store, err := raftstore.CreateNodeStore(node.storeDir, node.nodeIdentity, c.walKey, boots, c.nodeStoreOpts)
	if err != nil {
		return fmt.Errorf("CreateNodeStore: %w", err)
	}
	node.store = store

	// Begin incarnations for the initial CreateNodeStore groups in chunks <= MaxPersistGroupBatches.
	initKeys := make([]uint64, initialBatch)
	for i := 0; i < initialBatch; i++ {
		initKeys[i] = uint64(i + 1)
	}
	if _, err := store.BeginIncarnations(initKeys); err != nil {
		return fmt.Errorf("BeginIncarnations: %w", err)
	}

	// Register remaining initial groups (when InitialRanges >= 16).
	for i := initialBatch; i < len(ranges); i++ {
		desc := c.makeGroupDescriptor(nodeIdx, ranges[i])
		if _, err := store.RegisterGroupWithSnapshot(desc, bootstrap); err != nil {
			return fmt.Errorf("RegisterGroupWithSnapshot(%s): %w", ranges[i].shardID, err)
		}
	}

	seq, err := raftstore.NewNodeSubmissionSequencer(store, submissionCapacity(c.cfg.MaxRanges))
	if err != nil {
		return fmt.Errorf("NewNodeSubmissionSequencer: %w", err)
	}
	node.sequencer = seq
	if node.checkpoints, err = raftmember.NewNodeCheckpointCoordinator(seq, c.nodeStoreOpts.MaxGroups); err != nil {
		return fmt.Errorf("NewNodeCheckpointCoordinator: %w", err)
	}
	node.checkpoints.SetCheckpointHold(c.holdCheckpoint)

	// Prepare and bind each shard's SQL database and ReplicatedApply in parallel
	// across CPU cores so multi-range startup stays fast even under -race.
	type shardResult struct {
		r    *rangeInfo
		meta *nodeShardMeta
		err  error
	}
	results := make([]shardResult, len(ranges))
	workers := min(max(runtime.GOMAXPROCS(0), 2), len(ranges))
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
				tidx, _ := c.tableIdx.GetString(r.table)
				spec := c.tableTopos[tidx].spec
				meta, prepErr := c.prepareShardOnNode(ctx, node, r, spec, bootstrap)
				results[idx] = shardResult{r: r, meta: meta, err: prepErr}
			}
		}()
	}
	wg.Wait()
	for _, res := range results {
		if res.err != nil {
			// Close any opened handles cleanly on failure.
			for _, other := range results {
				if other.meta != nil {
					if other.meta.apply != nil {
						_ = other.meta.apply.Close()
					}
					if other.meta.db != nil {
						_ = other.meta.db.Close()
					}
				}
			}
			return res.err
		}
		node.shards[res.r.groupKey] = res.meta
		res.r.perNode[nodeIdx] = res.meta
	}
	return nil
}

func (c *Cluster) prepareShardOnNode(
	ctx context.Context,
	node *rf3Node,
	r *rangeInfo,
	spec tableSpec,
	bootstrap *pb.Snapshot,
) (*nodeShardMeta, error) {
	groupView, ok := node.store.GroupByID(r.groupKey.GroupID)
	if !ok {
		return nil, fmt.Errorf("group %s missing in node %d store", r.shardID, node.index+1)
	}
	desc, err := groupView.Descriptor()
	if err != nil {
		return nil, err
	}
	sqlPath := filepath.Join(node.rootDir, "shards", fmt.Sprintf("%s.vdb", r.shardID))
	db, err := clusterdriver.InitializeShardStore(sqlPath, clusterdriver.ShardStoreBinding{
		Distribution:         r.distribution,
		Shard:                r.shardID,
		AllocationGeneration: distribution.ShardAllocationGeneration(r.allocGen),
	})
	if err != nil {
		return nil, fmt.Errorf("InitializeShardStore(%s): %w", r.shardID, err)
	}
	if err := execSchemaStatements(ctx, db, spec.createSQL, spec.indexSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("schema(%s): %w", r.shardID, err)
	}
	authority := defaultAuthorityProfile()
	base, err := raftmember.BindPreparedNodeSQL(groupView, db, authority, spec.name)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("BindPreparedNodeSQL(%s): %w", r.shardID, err)
	}
	applyOpts := defaultApplyOptions(r.keyRange)
	apply, applyIdentity, err := raftmember.OpenPreparedNodeApply(groupView, db, authority, base, applyOpts)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("OpenPreparedNodeApply(%s): %w", r.shardID, err)
	}
	if _, err := apply.InstallSnapshot(bootstrap); err != nil {
		_ = apply.Close()
		_ = db.Close()
		return nil, fmt.Errorf("InstallSnapshot(%s): %w", r.shardID, err)
	}
	rtIdentity, err := raftmember.RuntimeIdentityFromNodeGroup(groupView, apply)
	if err != nil {
		_ = apply.Close()
		_ = db.Close()
		return nil, fmt.Errorf("RuntimeIdentityFromNodeGroup(%s): %w", r.shardID, err)
	}
	return &nodeShardMeta{
		sqlPath:       sqlPath,
		base:          base,
		applyIdentity: applyIdentity,
		authority:     authority,
		applyOpts:     applyOpts,
		descriptor:    desc,
		identity:      rtIdentity,
		commandFence:  commandFenceFor(rtIdentity, authority),
		db:            db,
		apply:         apply,
	}, nil
}

func execSchemaStatements(ctx context.Context, db *sqldriver.Database, stmts ...string) error {
	sess, err := db.NewSession(ctx)
	if err != nil {
		return err
	}
	var runErr error
	for _, stmtSQL := range stmts {
		if stmtSQL == "" {
			continue
		}
		prep, prepErr := sess.Prepare(ctx, stmtSQL)
		if prepErr != nil {
			runErr = prepErr
			break
		}
		_, execErr := prep.Exec(ctx, nil)
		closeErr := prep.Close()
		if execErr != nil || closeErr != nil {
			runErr = errors.Join(execErr, closeErr)
			break
		}
	}
	return errors.Join(runErr, sess.Close())
}

func commandFenceFor(identity raftmember.RuntimeIdentity, auth clusterdriver.ReplicatedAuthorityProfile) raftservice.CommandFence {
	return raftservice.CommandFence{
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: auth.ActivePolicyGeneration,
		ProtectionEpoch:        auth.ProtectionEpoch,
		OwnershipEpoch:         auth.OwnershipEpoch,
		SchemaGeneration:       auth.SchemaGeneration,
		RelationManifestDigest: identity.RelationManifestDigest,
		RoutingVersion:         auth.RoutingVersion,
		RouteGeneration:        auth.RouteGeneration,
	}
}

func (c *Cluster) populateRangeDescriptor(r *rangeInfo) {
	tidx, _ := c.tableIdx.GetString(r.table)
	spec := c.tableTopos[tidx].spec
	meta0 := r.perNode[0]
	rangeDigest := sha256.Sum256([]byte(fmt.Sprintf("range/%s/%s/%d", r.distribution, r.shardID, r.allocGen)))
	lineageDigest := sha256.Sum256([]byte(fmt.Sprintf("lineage/%s/%s/%d", r.distribution, r.shardID, r.allocGen)))
	fwdDigest := sha256.Sum256([]byte(fmt.Sprintf("fwd/%s/%s/%d", r.distribution, r.shardID, r.allocGen)))

	replicas := make([]gateway.ReplicatedReplicaDescriptor, rf3Voters)
	for m := 0; m < rf3Voters; m++ {
		meta := r.perNode[m]
		replicas[m] = gateway.ReplicatedReplicaDescriptor{
			Member:          uint64(m + 1),
			Node:            c.nodes[m].nodeID,
			StoreID:         meta.identity.StoreID,
			NodeIncarnation: meta.identity.NodeIncarnation,
			Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-data-n%d", r.shardID, m+1)),
			NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-n%d", r.shardID, m+1)),
			ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-n%d", r.shardID, m+1)),
		}
	}
	r.descriptor = gateway.ReplicatedShardDescriptor{
		Distribution:         r.distribution,
		Shard:                r.shardID,
		Group:                r.groupKey,
		AllocationGeneration: distribution.ShardAllocationGeneration(r.allocGen),
		RangeIdentity:        replication.Digest(rangeDigest),
		LineageDigest:        replication.Digest(lineageDigest),
		ForwardingRuleDigest: replication.Digest(fwdDigest),
		LogicalSchemaDigest:  spec.logicalSchema,
		Command:              meta0.commandFence,
		Replicas:             replicas,
	}
}

func compareGroupKeys(left, right raftmember.GroupKey) int {
	var a, b [72]byte
	appendGroupKeyBytes(a[:0], left)
	appendGroupKeyBytes(b[:0], right)
	return bytes.Compare(a[:], b[:])
}

func appendGroupKeyBytes(dst []byte, g raftmember.GroupKey) []byte {
	dst = append(dst, g.ClusterID[:]...)
	dst = append(dst, g.ClusterIncarnation[:]...)
	dst = binary.BigEndian.AppendUint64(dst, g.TopologyRecoveryEpoch)
	dst = append(dst, g.ShardIncarnation[:]...)
	return append(dst, g.GroupID[:]...)
}

func sortRangesByGroupKey(ranges []*rangeInfo) []*rangeInfo {
	sorted := slices.Clone(ranges)
	slices.SortFunc(sorted, func(a, b *rangeInfo) int {
		return compareGroupKeys(a.groupKey, b.groupKey)
	})
	return sorted
}

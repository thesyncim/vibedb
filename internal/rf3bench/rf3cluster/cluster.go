// Package rf3cluster hosts a real multi-node, multi-range RF3 VibeDB cluster
// (3 physical NodeStore + ExecutionLanes + AuthenticatedExecutionPeerRuntime +
// mTLS shardservice.ReplicatedServer nodes behind a real gateway.Executor +
// ReplicatedShardParticipantStore + distributedtxn.InteractiveCoordinator)
// implementing rf3bench.SoakCluster.
package rf3cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/resourceguard"
)

const (
	rf3Voters             = 3
	topologyRecoveryEpoch = uint64(3)
	defaultLanesPerNode   = 4
	defaultTickInterval   = 25 * time.Millisecond
	// defaultCheckpointInterval compresses the serving node's ten-minute
	// checkpoint cadence so multi-minute soaks exercise Raft log truncation
	// and prefix reclamation.
	defaultCheckpointInterval = 10 * time.Second

	diskProbeTotalBytes      = uint64(10) << 30 // 10 GiB virtual filesystem size
	diskProbeNormalAvail     = uint64(8) << 30  // 8 GiB free (well above SoftClearBytes)
	diskProbeSoftReserve     = uint64(128) << 20
	diskProbeHardReserve     = uint64(64) << 20
	diskProbeHysteresis      = uint64(4) << 20
	diskProbeSoftInjectAvail = uint64(96) << 20 // inside SoftPressure band [64 MiB, 128 MiB)
	diskProbeHardInjectAvail = uint64(16) << 20 // inside HardReserve band < 64 MiB
)

// controllableDiskProbe provides a lock-free, zero-alloc Statfs probe so the
// RF3 soak harness can deterministically drive resourceguard.DiskSpaceGuard
// through Normal -> SoftPressure -> HardReserve -> Normal transitions.
type controllableDiskProbe struct {
	totalBytes atomic.Uint64
	availBytes atomic.Uint64
}

func newControllableDiskProbe() *controllableDiskProbe {
	p := &controllableDiskProbe{}
	p.totalBytes.Store(diskProbeTotalBytes)
	p.availBytes.Store(diskProbeNormalAvail)
	return p
}

func (p *controllableDiskProbe) setNormal() {
	p.availBytes.Store(diskProbeNormalAvail)
}

func (p *controllableDiskProbe) setSoftPressure() {
	p.availBytes.Store(diskProbeSoftInjectAvail)
}

func (p *controllableDiskProbe) setHardReserve() {
	p.availBytes.Store(diskProbeHardInjectAvail)
}

func (p *controllableDiskProbe) Probe(_ string) (resourceguard.DiskStat, error) {
	avail := p.availBytes.Load()
	return resourceguard.DiskStat{
		TotalBytes:     p.totalBytes.Load(),
		AvailableBytes: avail,
		FreeBytes:      avail,
	}, nil
}

// diskGuardAdmission adapts resourceguard.DiskSpaceGuard to gateway.ResourceAdmissionGuard:
// reads stay available under ENOSPC pressure while user writes cleanly fail
// with retryable SQLSTATE 53100 (ErrDiskHardReserve).
type diskGuardAdmission struct {
	guard *resourceguard.DiskSpaceGuard
}

func (d diskGuardAdmission) AdmitRead() error { return nil }

func (d diskGuardAdmission) AdmitWrite() error {
	if d.guard == nil {
		return nil
	}
	return d.guard.AdmitUserWrite()
}

// Config controls the physical RF3 multi-range cluster created for a soak run.
type Config struct {
	InitialRanges      int
	MaxRanges          int
	DataDir            string
	LanesPerNode       int
	TickInterval       time.Duration
	CheckpointInterval time.Duration
}

type tableSpec struct {
	name          string
	distribution  distribution.DistributionName
	createSQL     string
	indexSQL      string
	indexDesc     gateway.IndexDescriptor
	logicalSchema replication.Digest
}

type nodeShardMeta struct {
	sqlPath       string
	base          clusterdriver.ReplicatedShardStoreIdentity
	applyIdentity clusterdriver.ReplicatedApplyIdentity
	authority     clusterdriver.ReplicatedAuthorityProfile
	applyOpts     clusterdriver.ReplicatedApplyOptions
	descriptor    raftstore.GroupDescriptor
	identity      raftmember.RuntimeIdentity
	commandFence  raftservice.CommandFence
	db            *sqldriver.Database
	apply         *clusterdriver.ReplicatedApply
}

type rangeInfo struct {
	table        string
	distribution distribution.DistributionName
	shardID      distribution.ShardID
	allocGen     uint64
	groupKey     raftmember.GroupKey
	keyRange     distribution.KeyRange
	startBucket  uint32
	endBucket    uint32
	descriptor   gateway.ReplicatedShardDescriptor
	perNode      [rf3Voters]*nodeShardMeta
	retired      bool
}

type tableTopology struct {
	spec   tableSpec
	ranges []*rangeInfo
}

// Cluster is a live 3-node RF3 multi-range VibeDB cluster backed by real
// NodeStores, ExecutionLanes, mTLS shardservice servers, and a gateway 2PC stack.
type Cluster struct {
	cfg           Config
	rootDir       string
	ownsRootDir   bool
	domain        rafttransport.TrustDomain
	walKey        raftstore.Key
	nodeStoreOpts raftstore.NodeStoreOptions
	tlsAuth       *tlsAuthority
	authGate      *serviceauthz.Gate
	gatewayNode   rafttransport.NodeID
	userNode      rafttransport.NodeID
	userAuth      serviceauthz.Authority
	peersDir      []rafttransport.PhysicalPeer
	net           *faultNet
	nodes         [rf3Voters]*rf3Node

	// Topology & range state.
	rangesMu          sync.RWMutex
	tableIdx          bytemap.Table[uint32]
	tableTopos        []*tableTopology
	tableOrder        []string
	nextAllocGen      atomic.Uint64
	nextRangeSeq      atomic.Uint64
	catalogGeneration atomic.Uint64

	// Gateway stack.
	holder         *gateway.CatalogHolder
	muxClient      *gateway.AuthenticatedReplicatedClient
	replicatedExec *gateway.ReplicatedExecutor
	executor       *gateway.Executor
	gwMu           sync.RWMutex
	gw             *gatewayStack

	// ENOSPC disk headroom guard and controllable fault probe.
	diskProbe     *controllableDiskProbe
	diskGuard     *resourceguard.DiskSpaceGuard
	diskAdmission diskGuardAdmission

	// cutoverMu serializes brief split cutover, snapshot pinning, and gateway failover
	// against active transactions without blocking concurrent OLTP workers during steady state.
	cutoverMu       sync.RWMutex
	faultOpMu       sync.Mutex
	checkpointHolds atomic.Int64

	// Pulse goroutine lifecycle.
	stopPulse chan struct{}
	pulseDone chan struct{}
	closed    atomic.Bool
}

var _ rf3bench.SoakCluster = (*Cluster)(nil)

// New starts a live 3-node RF3 cluster hosting cfg.InitialRanges ranges across
// accounts, ledger_entries, and customers with local secondary indexes.
func New(ctx context.Context, cfg Config) (*Cluster, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.InitialRanges == 0 {
		cfg.InitialRanges = rf3bench.DefaultSoakInitialRanges
	}
	if cfg.InitialRanges < 3 || cfg.InitialRanges > 512 {
		return nil, fmt.Errorf("rf3cluster: initial_ranges=%d must be in [3, 512]", cfg.InitialRanges)
	}
	if cfg.MaxRanges == 0 {
		cfg.MaxRanges = max(cfg.InitialRanges*2, cfg.InitialRanges+16)
	}
	if cfg.MaxRanges < cfg.InitialRanges {
		cfg.MaxRanges = cfg.InitialRanges
	}
	if cfg.LanesPerNode <= 0 {
		cfg.LanesPerNode = defaultLanesPerNode
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = defaultTickInterval
	}
	if cfg.CheckpointInterval <= 0 {
		cfg.CheckpointInterval = defaultCheckpointInterval
	}

	rootDir := cfg.DataDir
	ownsRoot := false
	if rootDir == "" {
		dir, err := os.MkdirTemp("", "vibedb-rf3soak-")
		if err != nil {
			return nil, fmt.Errorf("rf3cluster: create temp dir: %w", err)
		}
		rootDir = dir
		ownsRoot = true
	} else if err := os.MkdirAll(rootDir, 0o700); err != nil {
		return nil, fmt.Errorf("rf3cluster: mkdir data dir: %w", err)
	}

	tlsAuth, err := newTLSAuthority()
	if err != nil {
		if ownsRoot {
			_ = os.RemoveAll(rootDir)
		}
		return nil, fmt.Errorf("rf3cluster: tls authority: %w", err)
	}

	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{0x50, 0x0a, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e},
		ClusterIncarnation: [16]byte{0x50, 0x0b, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e},
	}
	walKey := raftstore.Key{ID: "rf3-soak-node-key", Wrapped: []byte("rf3-soak-wrapped-key")}
	for i := range walKey.Material {
		walKey.Material[i] = byte(0x31 + i)
	}

	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayNode, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilityBackup |
			serviceauthz.CapabilityTransactionRecovery},
	})
	if err != nil {
		return nil, err
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		return nil, err
	}

	maxGroupSlots := max(cfg.MaxRanges+16, 64)
	nodeStoreOpts := raftstore.NodeStoreOptions{
		SegmentBytes:       4 << 20,
		MaxWaveBytes:       2 << 20,
		MaxSegmentEvents:   max(maxGroupSlots*32, 2048),
		RecentWaves:        max(maxGroupSlots*2, 128),
		MaxEntriesPerGroup: 512,
		ReaderSlots:        4,
		MaxGroups:          maxGroupSlots,
	}

	diskProbe := newControllableDiskProbe()
	c := &Cluster{
		cfg:           cfg,
		rootDir:       rootDir,
		ownsRootDir:   ownsRoot,
		domain:        domain,
		walKey:        walKey,
		nodeStoreOpts: nodeStoreOpts,
		tlsAuth:       tlsAuth,
		authGate:      gate,
		gatewayNode:   gatewayNode,
		userNode:      userNode,
		userAuth:      userAuth,
		net:           newFaultNet(),
		tableTopos:    make([]*tableTopology, 0, 3),
		tableOrder:    []string{"accounts", "ledger_entries", "customers"},
		diskProbe:     diskProbe,
		stopPulse:     make(chan struct{}),
		pulseDone:     make(chan struct{}),
	}
	// Build physical node identities and TLS profiles.
	c.peersDir = make([]rafttransport.PhysicalPeer, rf3Voters)
	for i := 0; i < rf3Voters; i++ {
		var nid rafttransport.NodeID
		nid[0] = byte(0x10 + i)
		nodeDir := filepath.Join(rootDir, fmt.Sprintf("node-%d", i+1))
		if err := os.MkdirAll(filepath.Join(nodeDir, "shards"), 0o700); err != nil {
			_ = c.Close()
			return nil, err
		}
		peerTLS, err := tlsAuth.profile(rafttransport.PeerIdentity{TrustDomain: domain, Node: nid})
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		srvTLS, err := shardservice.NewReplicatedServerTLS(peerTLS, []rafttransport.NodeID{gatewayNode})
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		c.nodes[i] = &rf3Node{
			index:    i,
			memberID: uint64(i + 1),
			nodeID:   nid,
			nodeIdentity: raftstore.NodeIdentity{
				ClusterID:          domain.ClusterID,
				ClusterIncarnation: domain.ClusterIncarnation,
				NodeID:             nid,
			},
			rootDir:   nodeDir,
			storeDir:  filepath.Join(nodeDir, "nodestore"),
			peerTLS:   peerTLS,
			serverTLS: srvTLS,
			pulse:     make(chan struct{}, 1),
			shards:    make(map[raftmember.GroupKey]*nodeShardMeta, maxGroupSlots),
		}
		c.peersDir[i] = rafttransport.PhysicalPeer{
			NodeID:           peerTLS.LocalIdentity().Node,
			TrustDomain:      peerTLS.LocalIdentity().TrustDomain,
			Incarnation:      1,
			Revision:         1,
			ServiceKeyDigest: peerTLS.LocalServiceKeyDigest(),
			State:            rafttransport.PeerEnrolled,
		}
	}

	// Configure the cluster-wide DiskSpaceGuard monitoring all 3 RF3 node data/WAL
	// directories with live compaction/reclaim triggers on soft/hard pressure.
	monitoredPaths := make([]string, 0, rf3Voters+1)
	monitoredPaths = append(monitoredPaths, rootDir)
	for i := 0; i < rf3Voters; i++ {
		monitoredPaths = append(monitoredPaths, c.nodes[i].storeDir)
	}
	c.diskGuard = resourceguard.NewDiskSpaceGuard(resourceguard.DiskSpaceOptions{
		Paths:            monitoredPaths,
		HardReserveBytes: diskProbeHardReserve,
		SoftReserveBytes: diskProbeSoftReserve,
		HysteresisBytes:  diskProbeHysteresis,
		SampleInterval:   25 * time.Millisecond,
		Probe:            c.diskProbe.Probe,
		OnReclaim: func(_ resourceguard.DiskPressureEvent) {
			c.triggerLiveReclamation()
		},
	})
	c.diskAdmission = diskGuardAdmission{guard: c.diskGuard}

	// Partition InitialRanges across accounts (~50%), ledger_entries (~25%), customers (~25%).
	acctRanges, ledgerRanges, custRanges := splitInitialRangeCounts(cfg.InitialRanges)
	specs := []struct {
		spec  tableSpec
		count int
	}{
		{
			spec: tableSpec{
				name:          "accounts",
				distribution:  "accounts_dist",
				createSQL:     `CREATE TABLE accounts (PRIMARY KEY (id))`,
				indexSQL:      `CREATE INDEX idx_accounts_customer ON accounts (customer_id)`,
				logicalSchema: replication.Digest{0xA1},
				indexDesc: gateway.IndexDescriptor{
					IndexID:     101,
					Incarnation: 1,
					Table:       "accounts",
					Name:        "idx_accounts_customer",
					Paths:       []string{"/customer_id"},
					Flags:       gateway.IndexLocal,
					Lifecycle:   gateway.IndexReady,
				},
			},
			count: acctRanges,
		},
		{
			spec: tableSpec{
				name:          "ledger_entries",
				distribution:  "ledger_dist",
				createSQL:     `CREATE TABLE ledger_entries (PRIMARY KEY (id))`,
				indexSQL:      `CREATE INDEX idx_ledger_from ON ledger_entries (from_account)`,
				logicalSchema: replication.Digest{0xA2},
				indexDesc: gateway.IndexDescriptor{
					IndexID:     102,
					Incarnation: 1,
					Table:       "ledger_entries",
					Name:        "idx_ledger_from",
					Paths:       []string{"/from_account"},
					Flags:       gateway.IndexLocal,
					Lifecycle:   gateway.IndexReady,
				},
			},
			count: ledgerRanges,
		},
		{
			spec: tableSpec{
				name:          "customers",
				distribution:  "customers_dist",
				createSQL:     `CREATE TABLE customers (PRIMARY KEY (id))`,
				indexSQL:      `CREATE INDEX idx_customers_tier ON customers (tier)`,
				logicalSchema: replication.Digest{0xA3},
				indexDesc: gateway.IndexDescriptor{
					IndexID:     103,
					Incarnation: 1,
					Table:       "customers",
					Name:        "idx_customers_tier",
					Paths:       []string{"/tier"},
					Flags:       gateway.IndexLocal,
					Lifecycle:   gateway.IndexReady,
				},
			},
			count: custRanges,
		},
	}

	allInitialRanges := make([]*rangeInfo, 0, cfg.InitialRanges)
	for _, entry := range specs {
		topo := &tableTopology{
			spec:   entry.spec,
			ranges: make([]*rangeInfo, 0, entry.count),
		}
		buckets := partitionVirtualBuckets(entry.count)
		for i := 0; i < entry.count; i++ {
			r := c.newRangeSpec(entry.spec, buckets[i].start, buckets[i].end)
			topo.ranges = append(topo.ranges, r)
			allInitialRanges = append(allInitialRanges, r)
		}
		c.tableIdx.PutString(entry.spec.name, uint32(len(c.tableTopos)))
		c.tableTopos = append(c.tableTopos, topo)
	}

	// Provision NodeStore + SQL shards on all 3 nodes in parallel for fast startup.
	if err := c.provisionAllNodesInitial(ctx, allInitialRanges); err != nil {
		_ = c.Close()
		return nil, err
	}

	// Start the 3 RF3 node peer runtimes + mTLS shardservice servers.
	for i := 0; i < rf3Voters; i++ {
		if err := c.startNodeRuntime(i, allInitialRanges); err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("rf3cluster: start node %d: %w", i+1, err)
		}
	}

	// Start shared Raft tick pulse goroutine.
	go c.pulseLoop()

	// Campaign & elect leaders across all initial ranges in parallel.
	electTimeout := max(30*time.Second, time.Duration(cfg.InitialRanges)*time.Second)
	electCtx, cancelElect := context.WithTimeout(ctx, electTimeout)
	defer cancelElect()
	if err := c.electAllRanges(electCtx, allInitialRanges); err != nil {
		_ = c.Close()
		return nil, err
	}

	// Build initial gateway catalog snapshot, mTLS client pool, executor, and 2PC coordinator.
	snap, err := c.buildCatalogSnapshotLocked()
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	c.holder = gateway.NewCatalogHolder(snap)

	gwProfile, err := tlsAuth.profile(rafttransport.PeerIdentity{TrustDomain: domain, Node: gatewayNode})
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	muxClient, err := gateway.NewAuthenticatedReplicatedClient(gateway.AuthenticatedReplicatedClientOptions{
		TLS:                      gwProfile,
		Dial:                     c.net.dialRPC,
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           24,
		MaxPerEndpoint:           4,
		MaxIdlePerEndpoint:       4,
		MaxHandshakes:            12,
		MaxWaiters:               128,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 256,
	})
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("rf3cluster: new gateway client: %w", err)
	}
	c.muxClient = muxClient

	replicatedExec, err := gateway.NewReplicatedExecutor(muxClient, 6, 8*time.Second)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("rf3cluster: new replicated executor: %w", err)
	}
	c.replicatedExec = replicatedExec
	c.executor = gateway.NewExecutor(
		&gateway.ReplicatedSQLTransport{Executor: replicatedExec},
		c.holder,
		gateway.Options{ResourceGuard: c.diskAdmission},
	)

	stack, err := c.openGatewayStack()
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	c.gw = stack
	return c, nil
}

func (c *Cluster) activeRangesSnapshot() []*rangeInfo {
	c.rangesMu.RLock()
	defer c.rangesMu.RUnlock()
	var out []*rangeInfo
	for _, name := range c.tableOrder {
		if idx, ok := c.tableIdx.GetString(name); ok {
			out = append(out, c.tableTopos[idx].ranges...)
		}
	}
	return out
}

// RangeCount reports the current total number of active ranges across all relations.
func (c *Cluster) RangeCount() int {
	c.rangesMu.RLock()
	defer c.rangesMu.RUnlock()
	total := 0
	for _, topo := range c.tableTopos {
		total += len(topo.ranges)
	}
	return total
}

// TableRangeCounts returns a caller-owned snapshot of the active range counts.
func (c *Cluster) TableRangeCounts() map[string]int {
	c.rangesMu.RLock()
	defer c.rangesMu.RUnlock()
	if len(c.tableTopos) == 0 {
		return nil
	}
	out := make(map[string]int, len(c.tableTopos))
	for _, topo := range c.tableTopos {
		out[topo.spec.name] = len(topo.ranges)
	}
	return out
}

// RangeIDs returns all active shard/range identifiers in deterministic table order.
func (c *Cluster) RangeIDs() []string {
	ranges := c.activeRangesSnapshot()
	out := make([]string, len(ranges))
	for i, r := range ranges {
		out[i] = string(r.shardID)
	}
	return out
}

// NodeCount returns the physical RF3 voter node count (3).
func (c *Cluster) NodeCount() int {
	return rf3Voters
}

// MeasureDiskFootprint samples exact on-disk bytes across all RF3 node data
// directories (.vjc, .rjournal, Raft WAL segments, checkpoints, snapshots),
// which also hold the replicated transaction records, excluding transient
// out-of-band backup verification scratch directories.
func (c *Cluster) MeasureDiskFootprint() (rf3bench.DiskFootprintSample, error) {
	roots := [rf3Voters]string{
		c.nodes[0].rootDir,
		c.nodes[1].rootDir,
		c.nodes[2].rootDir,
	}
	return rf3bench.MeasureClusterDiskFootprint(roots[:]...)
}

// DiskGuardStats exposes live resourceguard.DiskSpaceGuard telemetry.
func (c *Cluster) DiskGuardStats() rf3bench.DiskGuardTelemetry {
	if c.diskGuard == nil {
		return rf3bench.DiskGuardTelemetry{Tier: resourceguard.DiskTierNormal.String()}
	}
	snap := c.diskGuard.Snapshot()
	return rf3bench.DiskGuardTelemetry{
		Tier:            snap.Tier.String(),
		UserRejections:  snap.UserRejections,
		BulkRejections:  snap.BulkRejections,
		ReclaimTriggers: snap.ReclaimTriggers,
	}
}

// triggerLiveReclamation drives non-blocking Raft WAL dead-prefix and checkpoint
// reclamation across all currently running RF3 nodes when disk pressure activates.
func (c *Cluster) triggerLiveReclamation() {
	for i := 0; i < rf3Voters; i++ {
		node := c.nodes[i]
		if node == nil {
			continue
		}
		node.mu.Lock()
		store := node.store
		down := node.down
		node.mu.Unlock()
		if down || store == nil {
			continue
		}
		_ = store.ReclaimCheckpoints()
		_ = store.StartReclaimDeadNodeLogPrefix()
	}
}

// WaitClusterHealthy blocks until every active range has an elected leader
// agreed upon by a quorum and all live nodes are serving.
func (c *Cluster) WaitClusterHealthy(ctx context.Context) error {
	ranges := c.activeRangesSnapshot()
	var wg sync.WaitGroup
	errs := make([]error, len(ranges))
	for i, r := range ranges {
		wg.Add(1)
		go func(idx int, rng *rangeInfo) {
			defer wg.Done()
			if _, err := c.waitRangeLeader(ctx, rng.groupKey, 0); err != nil {
				errs[idx] = fmt.Errorf("range %s unhealthy: %w", rng.shardID, err)
			}
		}(i, r)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Close shuts down every gateway, server, peer runtime, sequencer, NodeStore,
// and SQL database cleanly so zero goroutines or file descriptors leak.
func (c *Cluster) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	var errs []error
	if c.stopPulse != nil {
		close(c.stopPulse)
		select {
		case <-c.pulseDone:
		case <-time.After(5 * time.Second):
		}
	}
	c.gwMu.Lock()
	if c.gw != nil {
		errs = append(errs, c.gw.stop())
		c.gw = nil
	}
	c.gwMu.Unlock()

	if c.muxClient != nil {
		errs = append(errs, c.muxClient.Close())
	}

	for i := 0; i < rf3Voters; i++ {
		if c.nodes[i] != nil {
			errs = append(errs, c.stopNode(i))
		}
	}
	if c.ownsRootDir && c.rootDir != "" {
		errs = append(errs, os.RemoveAll(c.rootDir))
	}
	return errors.Join(errs...)
}

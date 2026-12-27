// Package rf3cluster hosts a real multi-node, multi-range RF3 VibeDB cluster
// (3 physical NodeStore + ExecutionLanes + AuthenticatedExecutionPeerRuntime +
// mTLS shardservice.ReplicatedServer nodes behind a real gateway.Executor +
// ReplicatedShardParticipantStore + distributedtxn.InteractiveCoordinator)
// implementing rf3bench.SoakCluster.
package rf3cluster

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"math/bits"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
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

var (
	soakPeerIdentityOID = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	soakCertBaseTime    = time.Now().UTC().Add(-time.Hour)
)

// Config controls the physical RF3 multi-range cluster created for a soak run.
type Config struct {
	InitialRanges      int
	MaxRanges          int
	DataDir            string
	LanesPerNode       int
	TickInterval       time.Duration
	CheckpointInterval time.Duration
}

type tlsAuthority struct {
	mu          sync.Mutex
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	roots       *x509.CertPool
	serial      int64
}

func newTLSAuthority() (*tlsAuthority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "vibedb-rf3-soak-ca"},
		NotBefore:             soakCertBaseTime.Add(-24 * time.Hour),
		NotAfter:              soakCertBaseTime.Add(365 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(raw)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return &tlsAuthority{certificate: cert, key: key, roots: roots, serial: 1}, nil
}

func (a *tlsAuthority) profile(identity rafttransport.PeerIdentity) (*rafttransport.PeerTLS, error) {
	a.mu.Lock()
	a.serial++
	serial := a.serial
	a.mu.Unlock()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	ext, err := rafttransport.PeerIdentityExtension(soakPeerIdentityOID, identity)
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber:    big.NewInt(serial),
		Subject:         pkix.Name{CommonName: "vibedb-rf3-soak-node"},
		NotBefore:       soakCertBaseTime.Add(-24 * time.Hour),
		NotAfter:        soakCertBaseTime.Add(365 * 24 * time.Hour),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{ext},
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, a.certificate, &key.PublicKey, a.key)
	if err != nil {
		return nil, err
	}
	return rafttransport.NewPeerTLS(rafttransport.PeerTLSOptions{
		IdentityOID: soakPeerIdentityOID,
		Identity:    identity,
		Certificate: tls.Certificate{
			Certificate: [][]byte{raw, a.certificate.Raw},
			PrivateKey:  key,
		},
		Roots: a.roots,
		Now:   time.Now,
	})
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
	base          sqldriver.ReplicatedShardStoreIdentity
	applyIdentity sqldriver.ReplicatedApplyIdentity
	authority     sqldriver.ReplicatedAuthorityProfile
	applyOpts     sqldriver.ReplicatedApplyOptions
	descriptor    raftstore.GroupDescriptor
	identity      raftmember.RuntimeIdentity
	commandFence  raftservice.CommandFence
	db            *sqldriver.Database
	apply         *sqldriver.ReplicatedApply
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

type trackedRaftConn struct {
	net.Conn
	fn   *faultNet
	from int
	to   int
	once sync.Once
}

func (tc *trackedRaftConn) Close() error {
	err := tc.Conn.Close()
	tc.once.Do(func() {
		tc.fn.mu.Lock()
		delete(tc.fn.raftConns, tc)
		tc.fn.mu.Unlock()
	})
	return err
}

type faultNet struct {
	mu           sync.RWMutex
	raftAddrs    [rf3Voters]string
	rpcAddrs     [rf3Voters]string
	virtualToIdx bytemap.Table[uint32]
	raftConns    map[*trackedRaftConn]struct{}
	nodeDown     [rf3Voters]atomic.Bool
	isolated     [rf3Voters]atomic.Bool
	delayNS      [rf3Voters]atomic.Int64
}

func newFaultNet() *faultNet {
	fn := &faultNet{
		raftConns: make(map[*trackedRaftConn]struct{}),
	}
	fn.virtualToIdx.Reserve(rf3Voters)
	for i := 0; i < rf3Voters; i++ {
		fn.virtualToIdx.PutString(logicalRPCAddr(i), uint32(i))
	}
	return fn
}

func (fn *faultNet) isolate(nodeIdx int) {
	fn.isolated[nodeIdx].Store(true)
	fn.mu.RLock()
	toClose := make([]*trackedRaftConn, 0, len(fn.raftConns))
	for c := range fn.raftConns {
		if c.from == nodeIdx || c.to == nodeIdx {
			toClose = append(toClose, c)
		}
	}
	fn.mu.RUnlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (fn *faultNet) heal(nodeIdx int) {
	fn.isolated[nodeIdx].Store(false)
}

func logicalRPCAddr(nodeIdx int) string {
	return fmt.Sprintf("127.0.0.1:%d", 19101+nodeIdx)
}

func (fn *faultNet) setAddrs(nodeIdx int, raftAddr, rpcAddr string) {
	fn.mu.Lock()
	fn.raftAddrs[nodeIdx] = raftAddr
	fn.rpcAddrs[nodeIdx] = rpcAddr
	fn.mu.Unlock()
}

func (fn *faultNet) dialRaft(ctx context.Context, fromIdx, toIdx int) (net.Conn, error) {
	if fn.nodeDown[fromIdx].Load() || fn.nodeDown[toIdx].Load() ||
		fn.isolated[fromIdx].Load() || fn.isolated[toIdx].Load() {
		return nil, errors.New("rf3cluster: peer node is unavailable or isolated")
	}
	if err := fn.maybeDelay(ctx, fromIdx, toIdx); err != nil {
		return nil, err
	}
	fn.mu.RLock()
	addr := fn.raftAddrs[toIdx]
	fn.mu.RUnlock()
	if addr == "" {
		return nil, errors.New("rf3cluster: peer address unavailable")
	}
	raw, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	tc := &trackedRaftConn{Conn: raw, fn: fn, from: fromIdx, to: toIdx}
	fn.mu.Lock()
	if fn.isolated[fromIdx].Load() || fn.isolated[toIdx].Load() || fn.nodeDown[fromIdx].Load() || fn.nodeDown[toIdx].Load() {
		fn.mu.Unlock()
		_ = raw.Close()
		return nil, errors.New("rf3cluster: peer node isolated during dial")
	}
	fn.raftConns[tc] = struct{}{}
	fn.mu.Unlock()
	return tc, nil
}

func (fn *faultNet) dialRPC(ctx context.Context, virtualAddr string) (net.Conn, error) {
	fn.mu.RLock()
	idx, ok := fn.virtualToIdx.GetString(virtualAddr)
	var realAddr string
	if ok {
		realAddr = fn.rpcAddrs[idx]
	}
	fn.mu.RUnlock()
	if !ok {
		return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", virtualAddr)
	}
	if fn.nodeDown[idx].Load() {
		return nil, errors.New("rf3cluster: target shard node is down")
	}
	if err := fn.maybeDelay(ctx, int(idx), int(idx)); err != nil {
		return nil, err
	}
	if realAddr == "" {
		return nil, errors.New("rf3cluster: target rpc address unavailable")
	}
	return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", realAddr)
}

func (fn *faultNet) maybeDelay(ctx context.Context, a, b int) error {
	d := fn.delayNS[a].Load()
	if db := fn.delayNS[b].Load(); db > d {
		d = db
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(time.Duration(d))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type gatewayStack struct {
	decisions    *gateway.ReplicatedDecisionStore
	participants *gateway.ReplicatedShardParticipantStore
	coord        *distributedtxn.InteractiveCoordinator
	clock        *hlc.Clock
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

func defaultAuthorityProfile() sqldriver.ReplicatedAuthorityProfile {
	return sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5,
		ProtectionEpoch:        7,
		OwnershipEpoch:         11,
		SchemaGeneration:       13,
		RoutingVersion:         17,
		RouteGeneration:        19,
	}
}

func defaultApplyOptions(kr distribution.KeyRange) sqldriver.ReplicatedApplyOptions {
	return sqldriver.ReplicatedApplyOptions{
		MaxSessions: 32,
		RetryWindow: 8,
		TxnLimits: durable.TxnLimits{
			MaxTables:    16,
			MaxDocuments: 1024,
			MaxBytes:     256 << 20,
		},
		Placement: sqldriver.ReplicatedPlacementProfile{
			Format:        sqldriver.ReplicatedPlacementProfileFormat,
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
	db, err := sqldriver.InitializeShardStore(sqlPath, sqldriver.ShardStoreBinding{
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

func commandFenceFor(identity raftmember.RuntimeIdentity, auth sqldriver.ReplicatedAuthorityProfile) raftservice.CommandFence {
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

func (c *Cluster) buildCatalogSnapshotLocked() (*gateway.Snapshot, error) {
	gen := c.catalogGeneration.Add(1)
	cfg := distribution.ClusterConfig{
		Distributions: make([]distribution.DistributionSpec, 0, len(c.tableOrder)),
		Placements:    make([]distribution.TablePlacement, 0, len(c.tableOrder)),
		Manifests:     make([]*distribution.Manifest, 0, len(c.tableOrder)),
	}
	endpoints := make(map[distribution.EndpointID]string)
	descriptors := make([]gateway.ReplicatedShardDescriptor, 0)
	profiles := make([]gateway.ReplicatedTableProfile, 0, len(c.tableOrder))
	indexes := make([]gateway.IndexDescriptor, 0, len(c.tableOrder))

	for _, tableName := range c.tableOrder {
		tidx, _ := c.tableIdx.GetString(tableName)
		topo := c.tableTopos[tidx]
		spec := topo.spec
		cfg.Distributions = append(cfg.Distributions, distribution.DistributionSpec{
			Name:          spec.distribution,
			Arity:         1,
			MapperVersion: distribution.NativeMapperVersion,
		})
		cfg.Placements = append(cfg.Placements, distribution.TablePlacement{
			Table:        spec.name,
			Distribution: spec.distribution,
			Columns:      []string{"/id"},
		})

		shards := make([]distribution.Shard, 0, len(topo.ranges))
		for _, r := range topo.ranges {
			leaders := make([]distribution.EndpointID, rf3Voters)
			for m := 0; m < rf3Voters; m++ {
				rep := r.descriptor.Replicas[m]
				leaders[m] = rep.Endpoint
				endpoints[rep.Endpoint] = fmt.Sprintf("fixture-data/%s-n%d", r.shardID, m+1)
				endpoints[rep.NativeEndpoint] = logicalRPCAddr(m)
				endpoints[rep.ControlEndpoint] = fmt.Sprintf("fixture-control/%s-n%d", r.shardID, m+1)
			}
			shards = append(shards, distribution.Shard{
				ID:                   r.shardID,
				AllocationGeneration: distribution.ShardAllocationGeneration(r.allocGen),
				Range:                r.keyRange,
				Leaders:              leaders,
				Epoch:                distribution.OwnershipEpoch(r.descriptor.Command.OwnershipEpoch),
			})
			descriptors = append(descriptors, r.descriptor)
		}
		manifest, err := distribution.NewManifest(spec.distribution, distribution.RoutingVersion(17+gen-1), shards)
		if err != nil {
			return nil, fmt.Errorf("NewManifest(%s): %w", spec.name, err)
		}
		cfg.Manifests = append(cfg.Manifests, manifest)

		auth0 := defaultAuthorityProfile()
		profiles = append(profiles, gateway.ReplicatedTableProfile{
			Table:               spec.name,
			Relation:            1,
			PrimaryKeys:         []string{"/id"},
			SchemaGeneration:    auth0.SchemaGeneration,
			LogicalSchemaDigest: spec.logicalSchema,
			MaxKeyBytes:         256,
			MaxDocumentBytes:    4 << 20,
		})
		indexes = append(indexes, spec.indexDesc)
	}

	return gateway.NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, gen, indexes, nil, descriptors, profiles,
	)
}

// gatewayLease is the interactive record lease of the cluster's gateway.
const gatewayLease = 2 * time.Second

// openGatewayStack opens one gateway incarnation. Each draws a fresh random
// salt and keeps its decisions in replicated records, so a replacement
// shares nothing with the gateway it replaces.
func (c *Cluster) openGatewayStack() (*gatewayStack, error) {
	clock := hlc.NewClock(nil, 50*time.Millisecond)
	store, err := gateway.NewReplicatedShardParticipantStore(gateway.ReplicatedShardParticipantStoreOptions{
		Catalog:   c.holder,
		Executor:  c.replicatedExec,
		Authority: c.userAuth,
		Clock:     clock,
	})
	if err != nil {
		return nil, fmt.Errorf("NewReplicatedShardParticipantStore: %w", err)
	}
	decisions, err := gateway.NewReplicatedDecisionStore(gateway.ReplicatedDecisionStoreOptions{
		Participants: store, Lease: gatewayLease,
	})
	if err != nil {
		return nil, fmt.Errorf("NewReplicatedDecisionStore: %w", err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:         clock,
		Decisions:     decisions,
		Participants:  store,
		Isolation:     distributedtxn.IsolationSerializable,
		PendingTxnTTL: -1,
	})
	if err != nil {
		return nil, fmt.Errorf("NewInteractiveCoordinator: %w", err)
	}
	return &gatewayStack{
		decisions:    decisions,
		participants: store,
		coord:        coord,
		clock:        clock,
	}, nil
}

// stop abandons the stack without resolving anything, as a lost gateway
// does: its leases are no longer renewed by its traffic.
func (st *gatewayStack) stop() error {
	if st == nil {
		return nil
	}
	return st.decisions.Close()
}

func (c *Cluster) currentGateway() *gatewayStack {
	c.gwMu.RLock()
	st := c.gw
	c.gwMu.RUnlock()
	return st
}

func (c *Cluster) authContext(ctx context.Context) (context.Context, error) {
	return serviceauthz.WithAuthority(ctx, c.userAuth)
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

// TableRangeCounts returns the active range count per relation.
func (c *Cluster) TableRangeCounts() map[string]int {
	c.rangesMu.RLock()
	defer c.rangesMu.RUnlock()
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

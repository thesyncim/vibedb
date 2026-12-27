package main

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"time"
)

const (
	// Format 2 is the first format that records physical-node composition.
	// Format 1 described one OS process per role/member and is deliberately
	// rejected on restart; there is no migration path for that unreleased
	// development layout.
	devClusterFormat                                           = 2
	devClusterRF3                                              = 3
	devClusterRF1                                              = 1
	devClusterPhysicalNodes3                                   = 3
	devClusterPhysicalNodes6                                   = 6
	devClusterOID                                              = "1.3.6.1.4.1.32473.1.1"
	devReadyTimeout                                            = 30 * time.Second
	devStartupWriterLockWait                                   = 2 * time.Second
	devChildDiagnosticBytes                                    = 64 << 10
	devChildLogDrainTimeout                                    = 250 * time.Millisecond
	devChildReadyMarkerBytes                                   = 256
	devLedgerDistribution        distribution.DistributionName = "request-ledger"
	devLedgerShard               distribution.ShardID          = "all"
	devLedgerTable                                             = "request_ledger"
	devLedgerPrimaryKey                                        = "/id"
	devLedgerCapacityBytes                                     = 64 << 20
	devLedgerCleanupReserveBytes                               = 8 << 20
	devDataDistribution          distribution.DistributionName = "data"
	devDataShard                 distribution.ShardID          = "all"
	devDataTable                                               = "documents"
	devDataPrimaryKey                                          = "/id"
	devSQLCatalogMaxBytes                                      = 16 << 20
)

var errDevCluster = errors.New("vibedb: invalid local development cluster")

type devClusterOptions struct {
	promotionHosts     [3]string
	issued             *bytemap.Table[devIssuedIdentity]
	promotion          bool
	root, shardBinary  string
	replicas           int
	nodeLog            bool
	physicalNodes      int
	pgListen           string
	pgListens          []string
	metricsHTTPListens []string
	tlsCACertificate   string
	tlsCAKey           string
	readAuthority      bool
	readAuthoritySet   bool
}

func runClusterDev(args []string) int {
	fs := flag.NewFlagSet("cluster dev", flag.ContinueOnError)
	root := fs.String("root", "", "absolute durable cluster directory")
	replicas := fs.Int("replicas", devClusterRF3, "Raft replicas: 1 for dev-only/no-HA or 3 for RF3")
	physicalNodes := fs.Int("physical-nodes", 0, "serving physical nodes: 3 or 6 for RF3; defaults to 3")
	nodeLog := fs.Bool("node-log", false, "use shared node logs for a fresh RF3 cluster")
	shardBinary := fs.String("shard-binary", "", "vibedb-shard executable; defaults beside vibedb or PATH")
	diagnosticsOnExit := fs.Bool("diagnostics-on-exit", false, "print bounded child log tails when the development cluster stops")
	pgListen := fs.String("pg-listen", "", "optional loopback PostgreSQL endpoint (RF3 only)")
	pgListens := fs.String("pg-listens", "", "comma-separated PostgreSQL loopback endpoints, one per physical node (RF3 only)")
	nodeMaxMemoryBytes := fs.Uint64("node-max-memory-bytes", 0, "-max-memory-bytes for every physical node (RF3 only; 0 lets each node derive its memory bound from a cgroup limit; not retained)")
	nodeDiskSoftPressurePct := fs.Int("node-disk-soft-pressure-pct", -1, "-disk-soft-pressure-pct for every physical node (RF3 only; -1 keeps the node default; not retained)")
	nodeDiskHardReservePct := fs.Int("node-disk-hard-reserve-pct", -1, "-disk-hard-reserve-pct for every physical node (RF3 only; -1 keeps the node default; not retained)")
	nodeDiskMinFreeBytes := fs.String("node-disk-min-free-bytes", "", "-disk-min-free-bytes for every physical node (RF3 only; empty keeps the node default; not retained)")
	metricsHTTPListens := fs.String("metrics-http-listens", "", "comma-separated loopback HTTP observability endpoints (/healthz, /readyz, /metrics), one per physical node (RF3 only; not retained)")
	tlsCACertificate := fs.String("tls-ca-certificate", "", "optional PEM CA certificate used to sign this local cluster's leaf identities")
	tlsCAKey := fs.String("tls-ca-key", "", "optional PEM CA private key paired with --tls-ca-certificate (never transmitted)")
	readAuthority := fs.Bool("read-authority", false, "enable quorum read authority on every supported RF3 physical-node voter; omit to use the retained or platform default")
	var tableSchemas []string
	fs.Func("table-schema", "CREATE TABLE file, optionally followed by CREATE [UNIQUE] INDEX statements, to provision as an additional RF3 group; repeatable and retained on restart", func(path string) error {
		tableSchemas = append(tableSchemas, path)
		return nil
	})
	var globalIndexes []string
	fs.Func("global-index", "name of a non-unique index declared in one --table-schema to store as a global index; repeatable (UNIQUE indexes are always global)", func(name string) error {
		globalIndexes = append(globalIndexes, name)
		return nil
	})
	const cmd = "cluster dev"
	if !parseCommandFlags(os.Stderr, fs, cmd, args) {
		return 2
	}
	if *root == "" {
		return usageError(os.Stderr, cmd, "--root is required")
	}
	if (*tlsCACertificate == "") != (*tlsCAKey == "") {
		return usageError(os.Stderr, cmd, "--tls-ca-certificate and --tls-ca-key must be given together")
	}
	if *tlsCACertificate != "" {
		for _, path := range []string{*tlsCACertificate, *tlsCAKey} {
			if !filepath.IsAbs(path) || filepath.Clean(path) != path {
				return usageError(os.Stderr, cmd, "TLS CA path %q must be absolute and clean", path)
			}
		}
	}
	physicalNodesSet, readAuthoritySet := false, false
	fs.Visit(func(f *flag.Flag) {
		physicalNodesSet = physicalNodesSet || f.Name == "physical-nodes"
		readAuthoritySet = readAuthoritySet || f.Name == "read-authority"
	})
	if *replicas != devClusterRF1 && *replicas != devClusterRF3 {
		return usageError(os.Stderr, cmd, "--replicas must be 1 or 3")
	}
	if *nodeLog && *replicas != devClusterRF3 || *readAuthority && *replicas != devClusterRF3 {
		return usageError(os.Stderr, cmd, "--node-log and --read-authority require --replicas 3")
	}
	if *replicas == devClusterRF1 {
		if *physicalNodes != 0 {
			return usageError(os.Stderr, cmd, "--physical-nodes requires --replicas 3")
		}
	} else {
		if physicalNodesSet && *physicalNodes == 0 {
			return usageError(os.Stderr, "cluster dev", "--physical-nodes=0 is not a managed RF3 topology")
		}
		if *physicalNodes == 0 {
			*physicalNodes = devClusterPhysicalNodes3
		}
		if *physicalNodes != devClusterPhysicalNodes3 && *physicalNodes != devClusterPhysicalNodes6 {
			return usageError(os.Stderr, "cluster dev", "--physical-nodes requires 3 or 6 for RF3")
		}
	}
	listeners, err := devPhysicalPGListens(*pgListen, *pgListens, *replicas, *physicalNodes)
	if err != nil {
		return usageError(os.Stderr, "cluster dev", "PostgreSQL endpoints: %v", err)
	}
	metricsListeners, err := devPhysicalMetricsListens(*metricsHTTPListens, *replicas, *physicalNodes)
	if err != nil {
		return usageError(os.Stderr, "cluster dev", "metrics endpoints: %v", err)
	}
	if !filepath.IsAbs(*root) || filepath.Clean(*root) != *root {
		return usageError(os.Stderr, "cluster dev", "%v", errDevCluster)
	}
	abs, err := filepath.Abs(*root)
	if err != nil || filepath.Clean(abs) != abs || abs == string(filepath.Separator) {
		return usageError(os.Stderr, "cluster dev", "%v", errDevCluster)
	}
	shard, err := resolveDevBinary(*shardBinary, "vibedb-shard")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster dev: %v\n", err)
		return 1
	}
	// Refuse an unknown or ambiguous --global-index before any durable effect.
	schemaGlobals, err := partitionDevGlobalIndexes(tableSchemas, globalIndexes)
	if err != nil {
		return usageError(os.Stderr, "cluster dev", "table schema: %v", err)
	}
	unlock, err := lockDevCluster(abs)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster dev: acquire supervisor ownership: %v\n", err)
		return 1
	}
	defer unlock()
	manifest, err := ensureDevCluster(devClusterOptions{
		root: abs, shardBinary: shard, replicas: *replicas,
		nodeLog: *nodeLog, physicalNodes: *physicalNodes,
		pgListen: *pgListen, pgListens: listeners, metricsHTTPListens: metricsListeners,
		tlsCACertificate: *tlsCACertificate, tlsCAKey: *tlsCAKey,
		readAuthority: *readAuthority, readAuthoritySet: readAuthoritySet,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster dev: %v\n", err)
		return 1
	}
	if len(tableSchemas) == 0 {
		tableSchemas, schemaGlobals = []string{""}, [][]string{nil}
	}
	for index, schema := range tableSchemas {
		if err := ensureDevTables(abs, shard, &manifest, schema, schemaGlobals[index]); err != nil {
			fmt.Fprintf(os.Stderr, "cluster dev: prepare additional tables: %v\n", err)
			return 1
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var diagnostics io.Writer
	if *diagnosticsOnExit {
		diagnostics = os.Stderr
	}
	var nodeArgs []string
	if *nodeMaxMemoryBytes != 0 {
		nodeArgs = append(nodeArgs, "-max-memory-bytes", strconv.FormatUint(*nodeMaxMemoryBytes, 10))
	}
	if *nodeDiskSoftPressurePct >= 0 {
		nodeArgs = append(nodeArgs, "-disk-soft-pressure-pct", strconv.Itoa(*nodeDiskSoftPressurePct))
	}
	if *nodeDiskHardReservePct >= 0 {
		nodeArgs = append(nodeArgs, "-disk-hard-reserve-pct", strconv.Itoa(*nodeDiskHardReservePct))
	}
	if *nodeDiskMinFreeBytes != "" {
		if _, err := strconv.ParseUint(*nodeDiskMinFreeBytes, 10, 64); err != nil {
			fmt.Fprintf(os.Stderr, "cluster dev: --node-disk-min-free-bytes: %v\n", err)
			return 2
		}
		nodeArgs = append(nodeArgs, "-disk-min-free-bytes", *nodeDiskMinFreeBytes)
	}
	if err := publishDevDoctorEndpoints(abs, metricsListeners); err != nil {
		fmt.Fprintf(os.Stderr, "cluster dev: publish doctor endpoints: %v\n", err)
		return 1
	}
	if err := serveDevCluster(ctx, manifest, shard, diagnostics, metricsListeners, nodeArgs); err != nil {
		fmt.Fprintf(os.Stderr, "cluster dev: %v\n", err)
		return 1
	}
	return 0
}

func resolveDevBinary(explicit, name string) (string, error) {
	if explicit != "" {
		path, err := filepath.Abs(explicit)
		if err != nil {
			return "", err
		}
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
			return "", errors.Join(errDevCluster, err)
		}
		return path, nil
	}
	self, err := os.Executable()
	if err == nil {
		sibling := filepath.Join(filepath.Dir(self), name)
		if info, e := os.Stat(sibling); e == nil && info.Mode().IsRegular() && info.Mode()&0o111 != 0 {
			return sibling, nil
		}
	}
	return exec.LookPath(name)
}

func ensureDevCluster(options devClusterOptions) (devClusterManifest, error) {
	if options.readAuthority {
		options.readAuthoritySet = true
	}
	if options.replicas != devClusterRF1 && options.replicas != devClusterRF3 {
		return devClusterManifest{}, errDevCluster
	}
	if options.replicas == devClusterRF3 && options.physicalNodes != 0 &&
		options.physicalNodes != devClusterPhysicalNodes3 && options.physicalNodes != devClusterPhysicalNodes6 {
		return devClusterManifest{}, fmt.Errorf("%w: physical node count must be 3 or 6", errDevCluster)
	}
	if options.replicas == devClusterRF1 && options.physicalNodes != 0 {
		return devClusterManifest{}, fmt.Errorf("%w: RF1 does not support physical-node composition", errDevCluster)
	}
	if options.readAuthority && (options.replicas != devClusterRF3 || options.physicalNodes == 0) {
		return devClusterManifest{}, fmt.Errorf("%w: read authority requires RF3 physical-node serving", errDevCluster)
	}
	manifestPath := filepath.Join(options.root, "cluster.vibejson")
	if raw, err := readDevFile(manifestPath, 1<<20); err == nil {
		var m devClusterManifest
		if vibejson.Unmarshal(raw, &m) != nil {
			return m, errDevCluster
		}
		canonical, e := vibejson.Marshal(&m)
		if e != nil || !bytes.Equal(raw, canonical) || !validDevManifest(m, options.root) ||
			m.Nodes != uint8(options.replicas) ||
			options.physicalNodes == 0 && m.NodeLog != options.nodeLog ||
			options.physicalNodes != 0 && !m.NodeLog ||
			options.physicalNodes != 0 && m.PhysicalNodes != uint8(options.physicalNodes) {
			return m, errDevCluster
		}
		resolved, resolveErr := resolveDevReadAuthority(options, &m)
		if resolveErr != nil {
			return m, resolveErr
		}
		options = resolved
		if m.PhysicalNodes != 0 {
			if err := validateDevPhysicalPGOptions(m, options); err != nil {
				return m, err
			}
			return m, completeDevPhysicalCluster(options, m)
		}
		return m, completeDevCluster(options, m)
	} else if !errors.Is(err, os.ErrNotExist) {
		return devClusterManifest{}, err
	}
	if entries, err := os.ReadDir(options.root); err == nil {
		for _, entry := range entries {
			if options.promotion && entry.Name() == promotionName && entry.IsDir() {
				continue
			}
			if entry.Name() != devClusterLockName || !entry.Type().IsRegular() {
				return devClusterManifest{}, errDevCluster
			}
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return devClusterManifest{}, err
	}
	resolved, err := resolveDevReadAuthority(options, nil)
	if err != nil {
		return devClusterManifest{}, err
	}
	if err := os.MkdirAll(options.root, 0o700); err != nil {
		return devClusterManifest{}, err
	}
	return initializeDevCluster(resolved, manifestPath)
}

func initializeDevCluster(options devClusterOptions, manifestPath string) (devClusterManifest, error) {
	if options.replicas == devClusterRF3 && options.physicalNodes != 0 {
		return initializeDevPhysicalCluster(options, manifestPath)
	}
	var clusterID, clusterIncarnation [16]byte
	var catalogShardIncarnation, catalogGroupID [16]byte
	var ledgerShardIncarnation, ledgerGroupID [16]byte
	var dataShardIncarnation, dataGroupID [16]byte
	for _, dst := range [][]byte{
		clusterID[:], clusterIncarnation[:], catalogShardIncarnation[:], catalogGroupID[:],
		ledgerShardIncarnation[:], ledgerGroupID[:], dataShardIncarnation[:], dataGroupID[:],
	} {
		if _, err := io.ReadFull(cryptorand.Reader, dst); err != nil {
			return devClusterManifest{}, err
		}
	}
	// Each independently serving process owns one physical NodeID. Sharing a
	// NodeID across role-local control listeners would make authenticated
	// replica routing ambiguous and cannot be represented by the strict control
	// manifest. The final two identities belong to the gateway and its client.
	// A client must never authenticate to a service using that service's key.
	nodes := make([]rafttransport.NodeID, options.replicas*3+2)
	gatewayIndex, clientIndex := options.replicas*3, options.replicas*3+1
	stores := make([][16]byte, options.replicas*3)
	for i := range nodes {
		if _, err := io.ReadFull(cryptorand.Reader, nodes[i][:]); err != nil {
			return devClusterManifest{}, err
		}
	}
	for i := range stores {
		if _, err := io.ReadFull(cryptorand.Reader, stores[i][:]); err != nil {
			return devClusterManifest{}, err
		}
	}
	ports, err := reserveDevPorts(2 + options.replicas*12)
	if err != nil {
		return devClusterManifest{}, err
	}
	credentials, roots, err := writeDevCredentialsWithCA(options.root, rafttransport.TrustDomain{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation}, nodes, options.tlsCACertificate, options.tlsCAKey)
	if err != nil {
		return devClusterManifest{}, err
	}
	policyPath := filepath.Join(options.root, "authorization-policy.vibejson")
	if err := writeDevPolicy(policyPath, nodes[:clientIndex], nodes[clientIndex]); err != nil {
		return devClusterManifest{}, err
	}
	durableAckKeyPath := filepath.Join(options.root, "durable-ack-key")
	var durableAckKey [sha256.Size]byte
	if _, err := io.ReadFull(cryptorand.Reader, durableAckKey[:]); err != nil {
		return devClusterManifest{}, err
	}
	var durableAckKeyHex [sha256.Size * 2]byte
	hex.Encode(durableAckKeyHex[:], durableAckKey[:])
	clear(durableAckKey[:])
	if err := writeDevExclusive(durableAckKeyPath, durableAckKeyHex[:]); err != nil {
		clear(durableAckKeyHex[:])
		return devClusterManifest{}, err
	}
	clear(durableAckKeyHex[:])
	keySource := filepath.Join(options.root, "wal-key-source")
	keyMaterial := make([]byte, 32)
	if _, err := io.ReadFull(cryptorand.Reader, keyMaterial); err != nil {
		return devClusterManifest{}, err
	}
	if err := writeDevExclusive(keySource, keyMaterial); err != nil {
		return devClusterManifest{}, err
	}
	clear(keyMaterial)
	m := devClusterManifest{Format: devClusterFormat, Nodes: uint8(options.replicas), NodeLog: options.nodeLog, ReadAuthority: newDevReadAuthority(options.readAuthority), ClientEndpoint: ports[0], CatalogPath: filepath.Join(options.root, "catalog.vibejson"), GatewayCertificate: credentials[gatewayIndex][0], GatewayKey: credentials[gatewayIndex][1], Roots: roots, AuthorizationPolicy: policyPath, HotShardCapacity: filepath.Join(options.root, "hot-shard-capacity.vibejson"), ReplicaControl: filepath.Join(options.root, "replica-control.vibejson"), DurableAckKey: durableAckKeyPath, GatewayNode: hex.EncodeToString(nodes[gatewayIndex][:]), GatewayControl: ports[1+options.replicas*12], Members: make([]devClusterMember, options.replicas), LedgerMembers: make([]devClusterMember, options.replicas), DataMembers: make([]devClusterMember, options.replicas)}
	m.ClientCertificate, m.ClientKey = credentials[clientIndex][0], credentials[clientIndex][1]
	m.ClientNode = hex.EncodeToString(nodes[clientIndex][:])
	catalogPrepareMembers := make([]devPrepareMember, options.replicas)
	ledgerPrepareMembers := make([]devPrepareMember, options.replicas)
	dataPrepareMembers := make([]devPrepareMember, options.replicas)
	for i := 0; i < options.replicas; i++ {
		catalogBase := 1 + i*4
		ledgerBase := 1 + options.replicas*4 + i*4
		dataBase := 1 + options.replicas*8 + i*4
		catalogPrepareMembers[i] = devPrepareMember{MemberID: uint64(i + 1), NodeID: hex.EncodeToString(nodes[i][:]), PeerAddress: ports[catalogBase]}
		ledgerPrepareMembers[i] = devPrepareMember{MemberID: uint64(i + 1), NodeID: hex.EncodeToString(nodes[options.replicas+i][:]), PeerAddress: ports[ledgerBase]}
		dataPrepareMembers[i] = devPrepareMember{MemberID: uint64(i + 1), NodeID: hex.EncodeToString(nodes[options.replicas*2+i][:]), PeerAddress: ports[dataBase]}
		if options.readAuthority {
			catalogPrepareMembers[i].NativeAddress = ports[catalogBase+1]
			ledgerPrepareMembers[i].NativeAddress = ports[ledgerBase+1]
			dataPrepareMembers[i].NativeAddress = ports[dataBase+1]
		}
	}
	authority := devPrepareAuthority{ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1}
	ledgerGroup := raftmember.GroupKey{
		ClusterID: clusterID, ClusterIncarnation: clusterIncarnation,
		TopologyRecoveryEpoch: 1, ShardIncarnation: ledgerShardIncarnation,
		GroupID: ledgerGroupID,
	}
	ledgerHomeIdentity := deriveDevLedgerHomeIdentity(ledgerGroup)
	for roleIndex, role := range []struct {
		name, distribution, shard, table, createTable, shardKey string
		shardIncarnation, groupID                               [16]byte
		prepareMembers                                          []devPrepareMember
		members                                                 *[]devClusterMember
		requestLedger                                           bool
	}{
		{"catalog", string(gateway.ReplicatedCatalogDistribution), string(gateway.ReplicatedCatalogShard), gateway.ReplicatedCatalogTable, "CREATE TABLE controlplane (PRIMARY KEY (id))", gateway.ReplicatedCatalogPrimaryKey, catalogShardIncarnation, catalogGroupID, catalogPrepareMembers, &m.Members, false},
		{"ledger", string(devLedgerDistribution), string(devLedgerShard), devLedgerTable, "CREATE TABLE request_ledger (PRIMARY KEY (id))", devLedgerPrimaryKey, ledgerShardIncarnation, ledgerGroupID, ledgerPrepareMembers, &m.LedgerMembers, true},
		{"data", string(devDataDistribution), string(devDataShard), devDataTable, "CREATE TABLE documents (PRIMARY KEY (id))", devDataPrimaryKey, dataShardIncarnation, dataGroupID, dataPrepareMembers, &m.DataMembers, false},
	} {
		apply := devPrepareApplyProfile([]string{role.shardKey}, replication.Digest{})
		if role.requestLedger {
			apply = devPrepareApplyProfile([]string{role.shardKey}, ledgerHomeIdentity)
		}
		splitControl := devPrepareSplitControlProfile(role.prepareMembers, m.GatewayNode)
		for i := 0; i < options.replicas; i++ {
			base := 1 + roleIndex*options.replicas*4 + i*4
			memberRoot := filepath.Join(options.root, fmt.Sprintf("%s-member-%d", role.name, i+1))
			if options.nodeLog {
				memberRoot = filepath.Join(memberRoot, "group-0")
			}
			identityIndex := roleIndex*options.replicas + i
			members := make([]devPrepareMember, len(role.prepareMembers))
			copy(members, role.prepareMembers)
			if options.readAuthority {
				for memberIndex := range members {
					storeIndex := roleIndex*options.replicas + memberIndex
					members[memberIndex].StoreID = hex.EncodeToString(stores[storeIndex][:])
				}
			}
			prep := devPrepareManifest{Root: memberRoot, Distribution: role.distribution, Shard: role.shard, ClusterID: hex.EncodeToString(clusterID[:]), ClusterIncarnation: hex.EncodeToString(clusterIncarnation[:]), TopologyRecoveryEpoch: 1, AllocationGeneration: 1, ShardIncarnation: hex.EncodeToString(role.shardIncarnation[:]), GroupID: hex.EncodeToString(role.groupID[:]), MemberID: uint64(i + 1), StoreID: hex.EncodeToString(stores[identityIndex][:]), Table: role.table, CreateTable: role.createTable, Authority: authority, WAL: devPrepareWAL{KeyID: "dev-cluster-key", KeyMaterialPath: keySource, WrappedKey: "local-development-only", MaxFileBytes: raftstore.DefaultMaxFileBytes, MaxRecordBytes: raftstore.DefaultMaxRecordBytes, MaxRecords: raftstore.DefaultMaxRecords, MaxEntries: raftstore.DefaultMaxEntries, MaxLiveBytes: raftstore.DefaultMaxLiveBytes}, Apply: apply, Listeners: devPrepareListeners{Peer: ports[base], Native: ports[base+1], Snapshot: ports[base+2], Control: ports[base+3]}, TLS: devPrepareTLS{Certificate: credentials[identityIndex][0], Key: credentials[identityIndex][1], Roots: roots, IdentityOID: devClusterOID}, AuthorizationPolicy: policyPath, SplitControl: splitControl, DevelopmentOnly: options.replicas == devClusterRF1, ReadAuthority: newDevReadAuthority(options.readAuthority), Members: members}
			prepPath := filepath.Join(options.root, fmt.Sprintf("prepare-%s-member-%d.vibejson", role.name, i+1))
			raw, e := vibejson.Marshal(&prep)
			if e != nil {
				return m, e
			}
			if e = writeDevExclusive(prepPath, raw); e != nil {
				return m, e
			}
			(*role.members)[i] = devClusterMember{Member: uint64(i + 1), Node: role.prepareMembers[i].NodeID, Store: hex.EncodeToString(stores[identityIndex][:]), Peer: ports[base], Native: ports[base+1], Snapshot: ports[base+2], Control: ports[base+3], ServeManifest: filepath.Join(memberRoot, "serve-rf3.vibejson")}
		}
	}
	if err = writeDevHotShardCapacity(m.HotShardCapacity, m.Members, m.LedgerMembers, m.DataMembers); err != nil {
		return m, err
	}
	if m.Nodes == devClusterRF1 {
		if err = writeDevReplicaControl(m.ReplicaControl, m); err != nil {
			return m, err
		}
	}
	raw, err := vibejson.Marshal(&m)
	if err != nil {
		return m, err
	}
	if err = writeDevExclusive(manifestPath, raw); err != nil {
		return m, err
	}
	if err = syncDevDir(options.root); err != nil {
		return m, err
	}
	return m, completeDevCluster(options, m)
}

func devPrepareApplyProfile(
	shardKeys []string,
	requestLedgerIdentity replication.Digest,
) devPrepareApply {
	result := devPrepareApply{
		MaxSessions: 128, RetryWindow: 8, MaxTables: 16,
		MaxDocuments: 4096, MaxBytes: 384 << 20, ShardKeys: slices.Clone(shardKeys),
	}
	if requestLedgerIdentity == (replication.Digest{}) {
		return result
	}
	var boundary [sha256.Size]byte
	result.RequestLedgerCapacityBytes = devLedgerCapacityBytes
	result.RequestLedgerCleanupReserveBytes = devLedgerCleanupReserveBytes
	result.RequestLedgerRangeStart = hex.EncodeToString(boundary[:])
	result.RequestLedgerRangeEnd = hex.EncodeToString(boundary[:])
	result.RequestLedgerRangeIdentity = hex.EncodeToString(requestLedgerIdentity[:])
	return result
}

func devPrepareSplitControlProfile(members []devPrepareMember, gatewayNode string) devPrepareSplitControl {
	result := devPrepareSplitControl{
		MaxRecords: 4096, MaxFileBytes: 64 << 20,
		MaxChildOperations: 8, StageCheckpointBytes: 32 << 20,
		Grants: make([]devPrepareActionGrant, len(members)+1),
	}
	for index, member := range members {
		result.Grants[index] = devPrepareActionGrant{NodeID: member.NodeID, Actions: ^uint16(0)}
	}
	// The gateway owns reconciliation and submits the fenced actions. TLS and
	// the broad service policy do not replace this exact node/action grant.
	result.Grants[len(members)] = devPrepareActionGrant{NodeID: gatewayNode, Actions: ^uint16(0)}
	return result
}

func completeDevCluster(options devClusterOptions, manifest devClusterManifest) error {
	for _, role := range []struct {
		name    string
		members []devClusterMember
	}{{"catalog", manifest.Members}, {"ledger", manifest.LedgerMembers}, {"data", manifest.DataMembers}} {
		for index, member := range role.members {
			if _, err := os.Stat(member.ServeManifest); err == nil {
				if err := validateDevReadAuthorityFile(member.ServeManifest, manifest.ReadAuthority); err != nil {
					return err
				}
				preparePath := filepath.Join(options.root, fmt.Sprintf("prepare-%s-member-%d.vibejson", role.name, index+1))
				if _, prepareErr := os.Stat(preparePath); prepareErr == nil {
					if err := validateDevReadAuthorityFile(preparePath, manifest.ReadAuthority); err != nil {
						return err
					}
				} else if !errors.Is(prepareErr, os.ErrNotExist) {
					return prepareErr
				}
				continue
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			preparePath := filepath.Join(options.root, fmt.Sprintf("prepare-%s-member-%d.vibejson", role.name, index+1))
			if _, prepareErr := os.Stat(preparePath); prepareErr == nil {
				if err := validateDevReadAuthorityFile(preparePath, manifest.ReadAuthority); err != nil {
					return err
				}
			} else if !errors.Is(prepareErr, os.ErrNotExist) {
				return prepareErr
			}
			if manifest.NodeLog {
				if err := prepareDevNode(options.shardBinary, preparePath); err != nil {
					return err
				}
			} else if err := runDevCommand(options.shardBinary, "prepare-rf3", "-manifest", preparePath); err != nil {
				return err
			}
		}
	}
	if manifest.Nodes == devClusterRF1 {
		return nil
	}
	// RF3 source inventory includes real prepared storage identities. Keep
	// creation resumable after the durable cluster manifest, before serving.
	if _, err := os.Stat(manifest.ReplicaControl); errors.Is(err, os.ErrNotExist) {
		if err := writeDevReplicaControl(manifest.ReplicaControl, manifest); err != nil {
			return err
		}
		if err := syncDevDir(options.root); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	raw, err := readDevFile(filepath.Join(options.root, "prepare-catalog-member-1.vibejson"), 1<<20)
	if err != nil {
		return err
	}
	var prepare devPrepareManifest
	if err := vibejson.Unmarshal(raw, &prepare); err != nil {
		return errors.Join(errDevCluster, err)
	}
	clusterID, err := decodeDev16(prepare.ClusterID)
	if err != nil {
		return err
	}
	clusterIncarnation, err := decodeDev16(prepare.ClusterIncarnation)
	if err != nil {
		return err
	}
	catalogShardIncarnation, err := decodeDev16(prepare.ShardIncarnation)
	if err != nil {
		return err
	}
	catalogGroupID, err := decodeDev16(prepare.GroupID)
	if err != nil {
		return err
	}
	ledgerRaw, err := readDevFile(filepath.Join(options.root, "prepare-ledger-member-1.vibejson"), 1<<20)
	if err != nil {
		return err
	}
	var ledgerPrepare devPrepareManifest
	if err := vibejson.Unmarshal(ledgerRaw, &ledgerPrepare); err != nil {
		return errors.Join(errDevCluster, err)
	}
	ledgerShardIncarnation, err := decodeDev16(ledgerPrepare.ShardIncarnation)
	if err != nil {
		return err
	}
	ledgerGroupID, err := decodeDev16(ledgerPrepare.GroupID)
	if err != nil {
		return err
	}
	if ledgerPrepare.ClusterID != prepare.ClusterID || ledgerPrepare.ClusterIncarnation != prepare.ClusterIncarnation {
		return fmt.Errorf("%w: request-ledger group belongs to another cluster", errDevCluster)
	}
	dataRaw, err := readDevFile(filepath.Join(options.root, "prepare-data-member-1.vibejson"), 1<<20)
	if err != nil {
		return err
	}
	var dataPrepare devPrepareManifest
	if err := vibejson.Unmarshal(dataRaw, &dataPrepare); err != nil {
		return errors.Join(errDevCluster, err)
	}
	dataShardIncarnation, err := decodeDev16(dataPrepare.ShardIncarnation)
	if err != nil {
		return err
	}
	dataGroupID, err := decodeDev16(dataPrepare.GroupID)
	if err != nil {
		return err
	}
	if dataPrepare.ClusterID != prepare.ClusterID || dataPrepare.ClusterIncarnation != prepare.ClusterIncarnation {
		return fmt.Errorf("%w: data group belongs to another cluster", errDevCluster)
	}
	catalogGroup := raftmember.GroupKey{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: catalogShardIncarnation, GroupID: catalogGroupID}
	ledgerGroup := raftmember.GroupKey{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: ledgerShardIncarnation, GroupID: ledgerGroupID}
	dataGroup := raftmember.GroupKey{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: dataShardIncarnation, GroupID: dataGroupID}
	if _, err := os.Stat(manifest.CatalogPath); err == nil {
		return validateExistingDevCatalog(
			manifest.CatalogPath, manifest, catalogGroup, ledgerGroup, dataGroup,
		)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return writeDevCatalog(
		manifest, clusterID, clusterIncarnation,
		catalogShardIncarnation, catalogGroupID,
		ledgerShardIncarnation, ledgerGroupID,
		dataShardIncarnation, dataGroupID,
	)
}

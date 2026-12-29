package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pkg/dbjob"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

const sequentialSchemaTestTableDDL = `CREATE TABLE prisma_mig_target (id BIGINT PRIMARY KEY, title TEXT NOT NULL, legacy_code TEXT, score INTEGER)`

type sequentialSchemaPipeConn struct {
	net.Conn
	peer rafttransport.PeerIdentity
	head []byte
}

func (c *sequentialSchemaPipeConn) Read(p []byte) (int, error) {
	if len(c.head) > 0 {
		n := copy(p, c.head)
		c.head = c.head[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

func (c *sequentialSchemaPipeConn) PeerIdentity() rafttransport.PeerIdentity { return c.peer }
func (c *sequentialSchemaPipeConn) PeerKeyDigest() [sha256.Size]byte         { return [sha256.Size]byte{1} }
func (c *sequentialSchemaPipeConn) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardControl
}

type sequentialSchemaReplica struct {
	mu          sync.Mutex
	fixture     *sequentialSchemaFixture
	index       int
	memberID    uint64
	node        rafttransport.NodeID
	storeID     [16]byte
	vdbPath     string
	db          *sqldriver.Database
	apply       *clusterdriver.ReplicatedApply
	base        clusterdriver.ReplicatedShardStoreIdentity
	applyID     clusterdriver.ReplicatedApplyIdentity
	bootstrap   *pb.Snapshot
	applyOpts   clusterdriver.ReplicatedApplyOptions
	backend     *schemainstall.DirectoryBackend
	journal     *schemainstall.FileJournal
	installer   *schemainstall.Installer
	controlSvc  *schemainstall.ControlService
	buildSvc    *schemainstall.BuildControlService
	fenced      bool
	verified    *clusterdriver.VerifiedReplicatedSchemaTarget
	committed   []byte
	committedAt uint64
}

type sequentialSchemaFixture struct {
	afterShadow        func()
	t                  *testing.T
	mu                 sync.Mutex
	authorityIdentity  serviceauthz.Authority
	domain             rafttransport.TrustDomain
	group              raftmember.GroupKey
	catalogRoute       gateway.ReplicatedRoute
	dataRoute          gateway.ReplicatedRoute
	catalogRows        map[string][]byte
	catalogApplied     uint64
	logMu              sync.Mutex
	logApplied         uint64
	committedByOp      map[[32]byte]sequentialSchemaCommitted
	replicas           [gateway.ServingReplicaCount]*sequentialSchemaReplica
	authority          *gateway.ReplicatedCatalogAuthority
	executor           *gateway.ReplicatedExecutor
	runtime            *gatewaySchemaDDLRuntime
	refreshCalls       atomic.Int64
	fencedReadAttempts atomic.Int64
	gateReadAuthGate   atomic.Int32
	onActivate         func(member uint64, req schemainstall.Request) error
	onDrain            func(member uint64, req schemainstall.Request) error
	onOpenControl      func(node rafttransport.NodeID) error
}

type sequentialSchemaCommitted struct {
	command []byte
	applied uint64
}

func newSequentialSchemaFixture(t *testing.T) *sequentialSchemaFixture {
	t.Helper()
	makeGroup := func(seed byte) raftmember.GroupKey {
		var key raftmember.GroupKey
		key.TopologyRecoveryEpoch = 1
		for i := range key.ClusterID {
			key.ClusterID[i] = 0x11 + byte(i)
			key.ClusterIncarnation[i] = 0x31 + byte(i)
			key.ShardIncarnation[i] = seed + 0x40 + byte(i)
			key.GroupID[i] = seed + 0x60 + byte(i)
		}
		return key
	}
	dataGroup := makeGroup(0x11)
	catalogGroup := makeGroup(0x21)
	domain := rafttransport.TrustDomain{
		ClusterID:          dataGroup.ClusterID,
		ClusterIncarnation: dataGroup.ClusterIncarnation,
	}
	baseIndex, baseTerm := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("seq-schema-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &baseIndex,
			Term:      &baseTerm,
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	limits := durable.TxnLimits{
		MaxTables:    16,
		MaxDocuments: 1024,
		MaxBytes:     384 << 20,
	}
	applyOpts := clusterdriver.ReplicatedApplyOptions{
		MaxSessions: 128,
		RetryWindow: 8,
		TxnLimits:   limits,
		Placement: clusterdriver.ReplicatedPlacementProfile{
			Format:        clusterdriver.ReplicatedPlacementProfileFormat,
			ShardKeys:     []string{"/id"},
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		},
	}

	const distName = distribution.DistributionName("table-prisma_mig_target")
	const shardID = distribution.ShardID("all")
	const tableName = "prisma_mig_target"

	authorityIdentity := serviceauthz.Authority{Generation: 9}
	authorityIdentity.Node[0] = 0x71

	f := &sequentialSchemaFixture{
		t:                 t,
		authorityIdentity: authorityIdentity,
		domain:            domain,
		group:             dataGroup,
		catalogRows:       make(map[string][]byte),
		catalogApplied:    1,
		logApplied:        1,
		committedByOp:     make(map[[32]byte]sequentialSchemaCommitted),
	}

	endpoints := make(map[distribution.EndpointID]string, 9)
	replicaDescs := make([]gateway.ReplicatedReplicaDescriptor, gateway.ServingReplicaCount)
	var manifestDigest [32]byte
	var logicalDigest [32]byte
	for m := 0; m < gateway.ServingReplicaCount; m++ {
		memberID := uint64(m + 1)
		node := rafttransport.NodeID{byte(0x40 + memberID)}
		storeID := [16]byte{byte(0x50 + memberID)}
		repDir := t.TempDir()
		vdbPath := filepath.Join(repDir, fmt.Sprintf("member-%d.vdb", memberID))

		db, err := clusterdriver.InitializeShardStore(vdbPath, clusterdriver.ShardStoreBinding{
			Distribution:         distName,
			Shard:                shardID,
			AllocationGeneration: 1,
		})
		if err != nil {
			t.Fatalf("InitializeShardStore(m%d): %v", memberID, err)
		}
		sess, err := db.NewSession(context.Background())
		if err != nil {
			_ = db.Close()
			t.Fatalf("NewSession(m%d): %v", memberID, err)
		}
		prep, prepErr := sess.Prepare(context.Background(), sequentialSchemaTestTableDDL)
		if prepErr == nil {
			_, prepErr = prep.Exec(context.Background(), nil)
		}
		if prep != nil {
			prepErr = errors.Join(prepErr, prep.Close())
		}
		if err := errors.Join(prepErr, sess.Close()); err != nil {
			_ = db.Close()
			t.Fatalf("seed CREATE TABLE(m%d): %v", memberID, err)
		}
		binding := clusterdriver.ReplicatedShardStoreBinding{
			ClusterID:             dataGroup.ClusterID,
			ClusterIncarnation:    dataGroup.ClusterIncarnation,
			TopologyRecoveryEpoch: dataGroup.TopologyRecoveryEpoch,
			Distribution:          string(distName),
			Shard:                 string(shardID),
			AllocationGeneration:  1,
			ShardIncarnation:      dataGroup.ShardIncarnation,
			GroupID:               dataGroup.GroupID,
			MemberID:              memberID,
			StoreID:               storeID,
			Authority: clusterdriver.ReplicatedAuthorityProfile{
				ActivePolicyGeneration: 1,
				ProtectionEpoch:        1,
				OwnershipEpoch:         1,
				SchemaGeneration:       1,
				RoutingVersion:         1,
				RouteGeneration:        1,
			},
		}
		base, err := db.BindReplicatedShardStore(binding, tableName)
		if err != nil {
			_ = db.Close()
			t.Fatalf("BindReplicatedShardStore(m%d): %v", memberID, err)
		}
		apply, applyID, err := db.OpenReplicatedApply(base, bootstrap, applyOpts)
		if err != nil {
			_ = db.Close()
			t.Fatalf("OpenReplicatedApply(m%d): %v", memberID, err)
		}
		if _, err := apply.InstallSnapshot(bootstrap); err != nil {
			_ = apply.Close()
			_ = db.Close()
			t.Fatalf("InstallSnapshot(m%d): %v", memberID, err)
		}
		gotManifest, err := apply.RangeSplitRelationManifestDigest()
		if err != nil {
			t.Fatalf("RangeSplitRelationManifestDigest(m%d): %v", memberID, err)
		}
		if m == 0 {
			manifestDigest = gotManifest
			logicalDigest, err = clusterdriver.ReplicatedRelationManifestDigest(base)
			if err != nil {
				t.Fatalf("ReplicatedRelationManifestDigest: %v", err)
			}
		}

		rep := &sequentialSchemaReplica{
			fixture:   f,
			index:     m,
			memberID:  memberID,
			node:      node,
			storeID:   storeID,
			vdbPath:   vdbPath,
			db:        db,
			apply:     apply,
			base:      base,
			applyID:   applyID,
			bootstrap: bootstrap,
			applyOpts: applyOpts,
		}
		backend, err := schemainstall.OpenDirectoryBackend(schemainstall.DirectoryOptions{
			Path:         filepath.Join(repDir, "artifacts"),
			MaxArtifacts: 64,
			MaxDiskBytes: 64 << 20,
			Activator:    rep,
		})
		if err != nil {
			t.Fatalf("OpenDirectoryBackend(m%d): %v", memberID, err)
		}
		journal, err := schemainstall.OpenFileJournal(filepath.Join(repDir, "journal"), 64)
		if err != nil {
			t.Fatalf("OpenFileJournal(m%d): %v", memberID, err)
		}
		installer, err := schemainstall.New(schemainstall.Options{
			Journal:       journal,
			Backend:       backend,
			MaxConcurrent: 8,
		})
		if err != nil {
			t.Fatalf("schemainstall.New(m%d): %v", memberID, err)
		}
		deadline := func() time.Time { return time.Now().Add(30 * time.Second) }
		controlSvc, err := schemainstall.NewControlService(schemainstall.ControlOptions{
			Installer:      installer,
			Authorize:      func(rafttransport.PeerIdentity, schemainstall.Request, schemainstall.Command) bool { return true },
			ReadDeadline:   deadline,
			WriteDeadline:  deadline,
			MaxBundleBytes: 16 << 20,
		})
		if err != nil {
			t.Fatalf("NewControlService(m%d): %v", memberID, err)
		}
		buildSvc, err := schemainstall.NewBuildControlService(schemainstall.BuildControlOptions{
			Builder:       rep,
			Authorize:     func(rafttransport.PeerIdentity, schemainstall.BuildRequest) bool { return true },
			ReadDeadline:  deadline,
			WriteDeadline: deadline,
			MaxConcurrent: 8,
			BuildTimeout:  30 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewBuildControlService(m%d): %v", memberID, err)
		}
		rep.backend = backend
		rep.journal = journal
		rep.installer = installer
		rep.controlSvc = controlSvc
		rep.buildSvc = buildSvc
		f.replicas[m] = rep
		t.Cleanup(func() {
			rep.mu.Lock()
			if rep.apply != nil {
				_ = rep.apply.Close()
			}
			if rep.db != nil {
				_ = rep.db.Close()
			}
			rep.mu.Unlock()
			_ = rep.journal.Close()
			_ = rep.backend.Close()
		})

		dataEp := distribution.EndpointID(fmt.Sprintf("data-%d", memberID))
		nativeEp := distribution.EndpointID(fmt.Sprintf("native-%d", memberID))
		ctrlEp := distribution.EndpointID(fmt.Sprintf("control-%d", memberID))
		endpoints[dataEp] = fmt.Sprintf("127.0.0.1:%d", 8001+m)
		endpoints[nativeEp] = fmt.Sprintf("127.0.0.1:%d", 8101+m)
		endpoints[ctrlEp] = fmt.Sprintf("127.0.0.1:%d", 8201+m)
		replicaDescs[m] = gateway.ReplicatedReplicaDescriptor{
			Member: memberID, Node: node, StoreID: storeID, NodeIncarnation: 1,
			Endpoint: dataEp, NativeEndpoint: nativeEp, ControlEndpoint: ctrlEp,
		}
	}

	dataManifest, err := distribution.NewManifest(distName, 1, []distribution.Shard{{
		ID: shardID, AllocationGeneration: 1,
		Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		Leaders: []distribution.EndpointID{"data-1", "data-2", "data-3"}, Epoch: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	ledgerGroup := makeGroup(0x31)
	ledgerManifest, err := distribution.NewManifest("ledger_data", 1, []distribution.Shard{{
		ID: shardID, AllocationGeneration: 1,
		Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		Leaders: []distribution.EndpointID{"data-1", "data-2", "data-3"}, Epoch: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	descriptor := gateway.ReplicatedShardDescriptor{
		Distribution: distName, Shard: shardID, Group: dataGroup,
		AllocationGeneration: 1, RangeIdentity: replication.Digest{9},
		LineageDigest: replication.Digest{10}, ForwardingRuleDigest: replication.Digest{11},
		Command: raftservice.CommandFence{
			ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
			OwnershipEpoch: 1, SchemaGeneration: 1, RelationManifestDigest: manifestDigest,
			RoutingVersion: 1, RouteGeneration: 1,
		},
		LogicalSchemaDigest: logicalDigest,
		Replicas:            replicaDescs,
	}
	ledgerDescriptor := descriptor
	ledgerDescriptor.Distribution = "ledger_data"
	ledgerDescriptor.Group = ledgerGroup
	ledgerDescriptor.RequestLedgerRanges = []gateway.DurableRequestLedgerRangeDescriptor{{
		Identity: replication.Digest{12},
	}}
	profile := gateway.ReplicatedTableProfile{
		Table:               tableName,
		Relation:            1,
		PrimaryKeys:         f.replicas[0].base.UserPrimaryKeys,
		SchemaGeneration:    1,
		LogicalSchemaDigest: logicalDigest,
		MaxKeyBytes:         uint16(f.replicas[0].base.UserLimits.MaxKeyBytes),
		MaxDocumentBytes:    uint32(f.replicas[0].base.UserLimits.MaxDocumentBytes),
	}
	declaration := gateway.ReplicatedTableDeclaration{
		Table: tableName, CreateTable: sequentialSchemaTestTableDDL,
	}
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: distName, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "ledger_data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{{
			Table: tableName, Distribution: distName, Columns: []string{"/id"},
		}},
		Manifests: []*distribution.Manifest{dataManifest, ledgerManifest},
	}
	current, err := gateway.NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 1, nil, nil,
		[]gateway.ReplicatedShardDescriptor{descriptor, ledgerDescriptor},
		[]gateway.ReplicatedTableProfile{profile},
		[]gateway.ReplicatedTableDeclaration{declaration},
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}

	var dataReplicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	dataRoute, ok := current.ResolveReplicatedRoute(distName, shardID, dataReplicas[:0])
	if !ok {
		t.Fatal("failed to resolve initial data route")
	}
	f.dataRoute = dataRoute
	catalogRoute := dataRoute
	catalogRoute.Distribution = gateway.ReplicatedCatalogDistribution
	catalogRoute.Shard = gateway.ReplicatedCatalogShard
	catalogRoute.Group = catalogGroup
	f.catalogRoute = catalogRoute

	nodeRecords := make([]gateway.NodeRecord, gateway.ServingReplicaCount)
	for i, replica := range replicaDescs {
		nodeRecords[i] = gateway.NodeRecord{
			NodeID: replica.Node, Incarnation: 1,
			ServiceKeyDigest: replication.Digest{byte(0x70 + i)},
			DataEndpoint:     replica.Endpoint, NativeEndpoint: replica.NativeEndpoint,
			ControlEndpoint: replica.ControlEndpoint,
			DataAddress:     endpoints[replica.Endpoint], NativeAddress: endpoints[replica.NativeEndpoint],
			ControlAddress: endpoints[replica.ControlEndpoint], FailureDomain: fmt.Sprintf("zone-%d", i),
			Roles:     gateway.NodeRoleStorage | gateway.NodeRoleCatalog | gateway.NodeRoleControl,
			Lifecycle: gateway.NodeActive, Revision: 1, CatalogGeneration: 1,
		}
	}
	genesis, err := gateway.BuildReplicatedCatalogGenesisMutations(current, nodeRecords)
	if err != nil {
		t.Fatalf("BuildReplicatedCatalogGenesisMutations: %v", err)
	}
	for _, mutation := range genesis {
		f.catalogRows[string(mutation.Key)] = append([]byte(nil), mutation.Value...)
	}

	executor, err := gateway.NewReplicatedExecutor(f, 4, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
		Executor: executor, Route: f.catalogRoute,
		Distribution: string(f.catalogRoute.Distribution), Shard: string(f.catalogRoute.Shard),
		Tenant: []byte("control-plane"), ClientID: replication.ID128{0x77},
		Resolver:           gateway.BaseRelationResolver{Relation: 1},
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: 8,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	authCtx, err := serviceauthz.WithAuthority(context.Background(), f.authorityIdentity)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(authCtx, time.Now().Add(time.Hour).UnixNano()); err != nil {
		t.Fatalf("open catalog session: %v", err)
	}
	authority, err := gateway.NewReplicatedCatalogAuthority(gateway.ReplicatedCatalogAuthorityOptions{
		Executor: executor, Route: f.catalogRoute, Relation: 1,
		Holder: gateway.NewCatalogHolder(current), Session: session, Authority: f.authorityIdentity,
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := func() time.Time { return time.Now().Add(30 * time.Second) }
	installClient, err := schemainstall.NewClient(schemainstall.ClientOptions{
		Opener:        f,
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime := &gatewaySchemaDDLRuntime{
		authority: authority,
		executor:  executor,
		client:    installClient,
		builder:   installClient,
		resumer:   installClient,
		journal:   t.TempDir(),
		principal: f.authorityIdentity,
		refresh: func(context.Context) error {
			f.refreshCalls.Add(1)
			f.gateReadAuthGate.Store(0)
			return nil
		},
	}
	f.authority = authority
	f.executor = executor
	f.runtime = runtime
	return f
}

func (f *sequentialSchemaFixture) OpenShardControl(ctx context.Context, node rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	if f.onOpenControl != nil {
		if err := f.onOpenControl(node); err != nil {
			return nil, err
		}
	}
	var target *sequentialSchemaReplica
	for _, rep := range f.replicas {
		if rep.node == node {
			target = rep
			break
		}
	}
	if target == nil {
		return nil, schemainstall.ErrMissing
	}
	clientRaw, serverRaw := net.Pipe()
	clientConn := &sequentialSchemaPipeConn{
		Conn: clientRaw,
		peer: rafttransport.PeerIdentity{Node: node, TrustDomain: f.domain},
	}
	go func() {
		var magic [8]byte
		if _, err := io.ReadFull(serverRaw, magic[:]); err != nil {
			_ = serverRaw.Close()
			return
		}
		serverConn := &sequentialSchemaPipeConn{
			Conn: serverRaw,
			peer: rafttransport.PeerIdentity{Node: rafttransport.NodeID{0xFF}, TrustDomain: f.domain},
			head: magic[:],
		}
		switch magic {
		case schemainstall.RequestDiscriminator():
			_ = target.controlSvc.Serve(ctx, serverConn)
		case schemainstall.BuildRequestDiscriminator(),
			schemainstall.BuildResumeRequestDiscriminator(),
			schemainstall.DiscardShadowRequestDiscriminator(), schemainstall.BuildShadowRequestDiscriminator():
			_ = target.buildSvc.Serve(ctx, serverConn)
		default:
			_ = serverRaw.Close()
		}
	}()
	return clientConn, nil
}

func (f *sequentialSchemaFixture) DoReplicated(
	ctx context.Context, endpoint gateway.ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if ctx == nil || request == nil {
		return nil, gateway.ErrReplicatedRoute
	}
	if request.Authority != f.authorityIdentity {
		return nil, gateway.ErrReplicatedUnauthorized
	}
	switch request.Fence.Group {
	case f.catalogRoute.Group:
		return f.doCatalog(endpoint, request)
	case f.group:
		return f.doData(endpoint, request)
	default:
		return nil, gateway.ErrReplicatedRoute
	}
}

func (f *sequentialSchemaFixture) doCatalog(
	endpoint gateway.ReplicatedEndpoint, request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	state := dropTableRuntimeState(f.catalogRoute, endpoint, f.catalogApplied)
	if request.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	if request.Operation == shardservice.ReplicatedReadLeader ||
		request.Operation == shardservice.ReplicatedReadFollower {
		value, found := f.catalogRows[string(request.Key)]
		resp := &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedReadMissing,
			HasState: true, State: state, ReadApplied: f.catalogApplied}
		if found {
			resp.Kind = shardservice.ReplicatedReadFound
			resp.Value = append([]byte(nil), value...)
		}
		return resp, nil
	}
	// Reuse catalog command application semantics via a helper delegating to catalogRows.
	view, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	if view.Kind() == replication.CommandSessionRelease {
		f.catalogApplied++
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalDeterministic,
			HasState: true, State: dropTableRuntimeState(f.catalogRoute, endpoint, f.catalogApplied),
			RequestDigest: sha256.Sum256(request.Command),
			Outcome:       raftserve.Outcome{Code: raftserve.OutcomeSessionReleased, AppliedIndex: f.catalogApplied},
		}, nil
	}
	var (
		resultCode   = replicatedstate.ResultApplied
		resultFormat = replicatedstate.ResultFormatMutation
		result       []byte
		clientEpoch  = view.ClientEpoch
	)
	switch view.Kind() {
	case replication.CommandSessionOpen:
		f.catalogApplied++
		clientEpoch = f.catalogApplied
		resultCode = replicatedstate.ResultSessionOpened
	case replication.CommandSessionRetire:
		f.catalogApplied++
		resultCode = replicatedstate.ResultSessionRetired
	case replication.CommandMutationBatch:
		c := &dropTableRuntimeClient{catalogRows: f.catalogRows}
		resultCode, err = c.applyCatalogMutationsLocked(view)
		if err != nil {
			return nil, err
		}
		result, err = replicatedstate.AppendMutationCompletionResult(nil, resultCode, 0)
		if err != nil {
			return nil, err
		}
		f.catalogApplied++
	default:
		return nil, gateway.ErrReplicatedRoute
	}
	completion, err := dropTableRuntimeCompletion(view, clientEpoch, f.catalogApplied, resultCode, resultFormat, result)
	if err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true,
		State:         dropTableRuntimeState(f.catalogRoute, endpoint, f.catalogApplied),
		RequestDigest: sha256.Sum256(request.Command), Completion: completion,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: f.catalogApplied,
			CompletionAppliedSequence: f.catalogApplied, CompletionBytes: len(completion),
		},
	}, nil
}

func (f *sequentialSchemaFixture) replicaForEndpoint(endpoint gateway.ReplicatedEndpoint) *sequentialSchemaReplica {
	for _, rep := range f.replicas {
		if rep.memberID == endpoint.Member {
			return rep
		}
	}
	return f.replicas[0]
}

func (f *sequentialSchemaFixture) replicaState(rep *sequentialSchemaReplica, endpoint gateway.ReplicatedEndpoint) (shardservice.ReplicatedMemberState, bool, error) {
	rep.mu.Lock()
	defer rep.mu.Unlock()
	if rep.apply == nil {
		return shardservice.ReplicatedMemberState{}, true, nil
	}
	manifest, err := rep.apply.RangeSplitRelationManifestDigest()
	if err != nil {
		return shardservice.ReplicatedMemberState{}, rep.fenced, err
	}
	applied := rep.apply.Applied()
	cmdFence := raftservice.CommandFence{
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: rep.base.Binding.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        rep.base.Binding.Authority.ProtectionEpoch,
		OwnershipEpoch:         rep.base.Binding.Authority.OwnershipEpoch,
		SchemaGeneration:       rep.base.Binding.Authority.SchemaGeneration,
		RelationManifestDigest: manifest,
		RoutingVersion:         rep.base.Binding.Authority.RoutingVersion,
		RouteGeneration:        rep.base.Binding.Authority.RouteGeneration,
	}
	return shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: f.group, AllocationGeneration: rep.base.Binding.AllocationGeneration,
			Command: cmdFence, MemberID: endpoint.Member, StoreID: endpoint.StoreID,
			NodeIncarnation: endpoint.NodeIncarnation, Term: 1,
		},
		LeaderID: 1, Commit: applied, Applied: applied, CheckpointApplied: applied,
	}, rep.fenced, nil
}

func (f *sequentialSchemaFixture) doData(
	endpoint gateway.ReplicatedEndpoint, request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	rep := f.replicaForEndpoint(endpoint)
	state, fenced, err := f.replicaState(rep, endpoint)
	if err != nil {
		return nil, err
	}
	if request.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	// Enforce strict schema-generation fencing just like live RF3 shards.
	if fenced || state.Fence.Command.SchemaGeneration != request.Fence.Command.SchemaGeneration ||
		state.Fence.Command.RelationManifestDigest != request.Fence.Command.RelationManifestDigest {
		if request.Operation == shardservice.ReplicatedRouteGateRead {
			f.fencedReadAttempts.Add(1)
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalStaleFence,
			HasState: true, State: state,
		}, nil
	}
	if request.Operation == shardservice.ReplicatedRouteGateRead {
		if f.gateReadAuthGate.Load() > 0 {
			return &shardservice.ReplicatedResponse{
				Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalUnauthorized,
				HasState: true, State: state,
			}, nil
		}
		rep.mu.Lock()
		gateRes, readErr := rep.apply.RouteGateRead(max(uint64(1), request.MinimumApplied))
		rep.mu.Unlock()
		if readErr != nil {
			f.fencedReadAttempts.Add(1)
			return nil, readErr
		}
		value, encErr := shardservice.AppendReplicatedRouteGateReadValue(nil, gateRes.Status)
		if encErr != nil {
			return nil, encErr
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedRouteGateReadResult, HasState: true, State: state,
			ReadApplied: gateRes.Fence.Applied, Value: value,
		}, nil
	}
	// Apply data-group command across all 3 replicas synchronously through the
	// real sqldriver.ReplicatedApply machines so applied indices & route-gate
	// state match identically across all 3 replicas.
	applied, completion, err := f.applyDataCommand(request.Command)
	if err != nil {
		return nil, err
	}
	state, _, err = f.replicaState(rep, endpoint)
	if err != nil {
		return nil, err
	}
	view, openErr := replication.OpenCommand(request.Command)
	if openErr == nil && view.Kind() == replication.CommandSessionRelease {
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalDeterministic,
			HasState: true, State: state, RequestDigest: sha256.Sum256(request.Command),
			Outcome: raftserve.Outcome{Code: raftserve.OutcomeSessionReleased, AppliedIndex: applied},
		}, nil
	}
	compSeq := applied
	if compView, compErr := replication.OpenCompletion(completion); compErr == nil {
		compSeq = compView.AppliedSequence
	} else {
		return nil, fmt.Errorf("doData op=%d commandKind=%d len(comp)=%d openCompletion: %w",
			request.Operation, view.Kind(), len(completion), compErr)
	}
	resp := &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: sha256.Sum256(request.Command), Completion: completion,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: applied,
			CompletionAppliedSequence: compSeq, CompletionBytes: len(completion),
		},
	}
	if vErr := shardservice.ValidateReplicatedResponse(resp); vErr != nil {
		return nil, fmt.Errorf("doData invalid resp op=%d: %w", request.Operation, vErr)
	}
	return resp, nil
}

func (f *sequentialSchemaFixture) applyDataCommand(command []byte) (uint64, []byte, error) {
	f.logMu.Lock()
	defer f.logMu.Unlock()
	next := f.logApplied + 1
	meta := raftmodel.ApplyMeta{
		Index: next, Term: 1, Type: pb.EntryNormal,
	}
	var leaderCompletion []byte
	for i, rep := range f.replicas {
		rep.mu.Lock()
		if i == 0 {
			if admitErr := rep.apply.AdmitCommand(command); admitErr != nil {
				rep.mu.Unlock()
				return 0, nil, fmt.Errorf("admit member %d index=%d: %w", rep.memberID, next, admitErr)
			}
		}
		_, comp, err := rep.apply.ApplyNormalWithCompletion(meta, command)
		if err == nil && i == 0 {
			if len(comp) == 0 {
				if lookup, lErr := rep.apply.LookupCompletion(command); lErr == nil {
					comp = lookup.Bytes
				}
			}
			leaderCompletion = comp
		}
		rep.mu.Unlock()
		if err != nil {
			return 0, nil, fmt.Errorf("apply normal member %d index=%d: %w", rep.memberID, next, err)
		}
	}
	f.logApplied = next
	return next, leaderCompletion, nil
}

func (f *sequentialSchemaFixture) settlePriorLocked(ctx context.Context, rep *sequentialSchemaReplica) error {
	transition, found, err := clusterdriver.ObservePublishedReplicatedSchemaTransition(rep.vdbPath)
	if err != nil || !found {
		return err
	}
	drained, err := clusterdriver.ObserveDrainedReplicatedSchemaSource(rep.vdbPath, transition.Bytes())
	if err != nil {
		return err
	}
	if !drained {
		if _, err = clusterdriver.DrainPublishedReplicatedSchemaSource(rep.vdbPath, transition.Bytes()); err != nil {
			return err
		}
	}
	for {
		done, reclaimErr := rep.apply.ReclaimReplicatedSchemaCapture(ctx, transition.Bytes(), 1024)
		if reclaimErr != nil || done {
			return reclaimErr
		}
	}
}

func (rep *sequentialSchemaReplica) DiscardSchemaShadow(ctx context.Context, r schemainstall.BuildRequest) error {
	rep.mu.Lock()
	defer rep.mu.Unlock()
	if rep.fenced || rep.apply == nil {
		return schemainstall.ErrConflict
	}
	return rep.apply.DiscardReplicatedSchemaDDLShadow(ctx, r.Operation)
}

func (rep *sequentialSchemaReplica) BuildSchemaShadow(ctx context.Context, request schemainstall.BuildRequest, sql string) (bool, error) {
	if _, err := schemainstall.BuildRequestDigest(request); err != nil || !request.Shadow ||
		uint64(len(sql)) != request.SQLBytes || sha256.Sum256([]byte(sql)) != request.SQLDigest {
		return false, errors.Join(err, schemainstall.ErrInvalid)
	}
	rep.mu.Lock()
	defer rep.mu.Unlock()
	if rep.fenced || rep.apply == nil {
		return false, schemainstall.ErrConflict
	}
	retained, observeErr := rep.apply.ObserveReplicatedSchemaDDLShadow(request.Operation)
	if observeErr != nil && !errors.Is(observeErr, clusterdriver.ErrReplicatedSchemaDDLConflict) {
		return false, observeErr
	}
	if !retained {
		if err := rep.fixture.settlePriorLocked(ctx, rep); err != nil {
			return false, err
		}
	}
	manifest, err := rep.apply.RangeSplitRelationManifestDigest()
	if err != nil || rep.base.Binding.AllocationGeneration != uint64(request.AllocationGeneration) ||
		rep.base.Binding.Authority.SchemaGeneration != request.FromSchemaGeneration ||
		manifest != request.FromRelationManifestDigest {
		return false, errors.Join(err, schemainstall.ErrConflict)
	}
	shadow, err := rep.apply.BuildReplicatedSchemaDDLShadow(ctx, request.Operation, sql, 1<<16, 16<<20)
	if err == nil && rep.fixture.afterShadow != nil {
		// Pause the coordinator after replica work. A separate control
		// connection must still be able to discard the completed shadow.
		rep.mu.Unlock()
		defer rep.mu.Lock()
		rep.fixture.afterShadow()
	}
	return shadow.NoOp, err
}

func (rep *sequentialSchemaReplica) BuildSchema(ctx context.Context, request schemainstall.BuildRequest, sql string) (clusterdriver.ReplicatedSchemaDDLTarget, error) {
	var target clusterdriver.ReplicatedSchemaDDLTarget
	if _, err := schemainstall.BuildRequestDigest(request); err != nil ||
		uint64(len(sql)) != request.SQLBytes || sha256.Sum256([]byte(sql)) != request.SQLDigest {
		return target, errors.Join(err, schemainstall.ErrInvalid)
	}
	rep.mu.Lock()
	defer rep.mu.Unlock()
	if rep.fenced || rep.apply == nil {
		return target, schemainstall.ErrConflict
	}
	manifest, err := rep.apply.RangeSplitRelationManifestDigest()
	if err != nil || rep.base.Binding.AllocationGeneration != uint64(request.AllocationGeneration) ||
		rep.base.Binding.Authority.SchemaGeneration != request.FromSchemaGeneration ||
		manifest != request.FromRelationManifestDigest {
		return target, errors.Join(err, schemainstall.ErrConflict)
	}
	if online, observeErr := rep.apply.ObserveReplicatedSchemaDDLShadow(request.Operation); observeErr != nil {
		return target, observeErr
	} else if online {
		return rep.apply.FinalizeReplicatedSchemaDDLShadow(ctx, request.Operation, request.SourceApplied)
	}
	if err := rep.fixture.settlePriorLocked(ctx, rep); err != nil {
		return target, err
	}
	return rep.apply.BuildJournaledReplicatedSchemaDDLTarget(ctx, request.Operation, request.SourceApplied, sql)
}

func (rep *sequentialSchemaReplica) ResumeSchemaBuild(ctx context.Context, operation [32]byte, group raftmember.GroupKey) (
	schemainstall.BuildRequest, string, clusterdriver.ReplicatedSchemaDDLTarget, bool, error,
) {
	var request schemainstall.BuildRequest
	var target clusterdriver.ReplicatedSchemaDDLTarget
	if ctx == nil || operation == ([32]byte{}) || group != rep.fixture.group {
		return request, "", target, false, schemainstall.ErrInvalid
	}
	rep.mu.Lock()
	defer rep.mu.Unlock()
	if rep.apply == nil {
		return request, "", target, false, schemainstall.ErrConflict
	}
	record, found, err := rep.apply.ObserveJournaledReplicatedSchemaDDLBuild(operation)
	if err != nil {
		detached, retained, detachedErr := rep.apply.ObserveRetainedReplicatedSchemaDDLBuild(operation)
		manifest, manifestErr := rep.apply.RangeSplitRelationManifestDigest()
		if detachedErr == nil && manifestErr == nil && retained &&
			(detached.SourceSchemaGeneration == rep.base.Binding.Authority.SchemaGeneration ||
				detached.SourceSchemaGeneration+1 == rep.base.Binding.Authority.SchemaGeneration) {
			if detached.SourceSchemaGeneration == rep.base.Binding.Authority.SchemaGeneration {
				detached.SourceRelationManifestDigest = manifest
			}
			record, found, err = detached, true, nil
		} else {
			err = errors.Join(err, detachedErr, manifestErr)
		}
	}
	if err != nil || !found {
		return request, "", target, false, errors.Join(err, schemainstall.ErrMissing)
	}
	publishedTransition, published, err := clusterdriver.ObservePublishedReplicatedSchemaTransition(rep.vdbPath)
	if err != nil {
		return request, "", target, false, err
	}
	completed := published && publishedTransition.RequestDigest == operation &&
		publishedTransition.ToSchemaGeneration == rep.base.Binding.Authority.SchemaGeneration
	if record.SourceRelationManifestDigest == ([32]byte{}) {
		if !completed {
			return request, "", target, false, schemainstall.ErrConflict
		}
		record.SourceRelationManifestDigest = publishedTransition.FromManifest
	}
	request = schemainstall.BuildRequest{
		Operation: operation, Group: group,
		AllocationGeneration:       distribution.ShardAllocationGeneration(rep.base.Binding.AllocationGeneration),
		FromSchemaGeneration:       record.SourceSchemaGeneration,
		FromRelationManifestDigest: record.SourceRelationManifestDigest,
		SourceApplied:              record.SourceApplied,
		SQLBytes:                   uint64(len(record.SQL)),
		SQLDigest:                  sha256.Sum256([]byte(record.SQL)),
	}
	return request, record.SQL, record.Target, completed, nil
}

func (rep *sequentialSchemaReplica) readArtifact(request schemainstall.Request) ([]byte, error) {
	file, err := rep.backend.OpenArtifact(request)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, int64(request.BundleBytes)+1))
	err = errors.Join(readErr, file.Close())
	if err != nil || uint64(len(raw)) != request.BundleBytes || sha256.Sum256(raw) != request.BundleDigest {
		return nil, errors.Join(err, schemainstall.ErrConflict)
	}
	return raw, nil
}

func (rep *sequentialSchemaReplica) ObserveStaged(_ context.Context, request schemainstall.Request, _ [32]byte, _ string) ([32]byte, bool, error) {
	raw, err := rep.readArtifact(request)
	if err != nil {
		return [32]byte{}, false, err
	}
	return clusterdriver.ObservePreparedReplicatedSchemaTarget(rep.vdbPath, raw, request.Operation)
}

func (rep *sequentialSchemaReplica) Stage(ctx context.Context, request schemainstall.Request, _ [32]byte, _ string) ([32]byte, error) {
	raw, err := rep.readArtifact(request)
	if err != nil {
		return [32]byte{}, err
	}
	rep.mu.Lock()
	defer rep.mu.Unlock()
	applied, built, err := rep.apply.ReplicatedSchemaDDLSourceApplied(raw)
	if err != nil {
		return [32]byte{}, err
	}
	if !built {
		applied = rep.apply.Applied()
	}
	verified, err := rep.apply.PreflightReplicatedSchemaTarget(ctx, raw, applied)
	if err != nil {
		return [32]byte{}, errors.Join(err, schemainstall.ErrConflict)
	}
	proof, prepareErr := verified.Prepare(ctx, request.Operation)
	if err := errors.Join(prepareErr, verified.Close()); err != nil {
		return [32]byte{}, errors.Join(err, schemainstall.ErrConflict)
	}
	rep.verified = verified
	return proof.Witness, nil
}

func (rep *sequentialSchemaReplica) ObserveActive(_ context.Context, request schemainstall.Request, _ schemainstall.Authorization, _ [32]byte, _ string) (bool, error) {
	rep.mu.Lock()
	defer rep.mu.Unlock()
	return rep.base.Binding.Authority.SchemaGeneration == request.ToSchemaGeneration && !rep.fenced, nil
}

func (rep *sequentialSchemaReplica) Commit(ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization, _ [32]byte, _ string) error {
	raw, err := rep.readArtifact(request)
	if err != nil {
		return err
	}
	f := rep.fixture
	f.logMu.Lock()
	committed, exists := f.committedByOp[request.Operation]
	if !exists {
		leader := f.replicas[0]
		leaderRec, recReadErr := leader.journal.Read(ctx, request.Operation)
		if recReadErr != nil {
			f.logMu.Unlock()
			return recReadErr
		}
		leaderRaw, rErr := leader.readArtifact(leaderRec.Request)
		if rErr != nil {
			f.logMu.Unlock()
			return rErr
		}
		leader.mu.Lock()
		proof, recErr := leader.apply.RecoverPreparedReplicatedSchemaTarget(leaderRaw, request.Operation)
		if recErr != nil {
			leader.mu.Unlock()
			f.logMu.Unlock()
			return recErr
		}
		authDigest := schemainstall.AuthorizationDigest(authorization)
		cas, casErr := leader.apply.ReplicatedSchemaCatalogCASDigest(proof, request.Operation, authDigest)
		if casErr != nil {
			leader.mu.Unlock()
			f.logMu.Unlock()
			return casErr
		}
		coordTarget := sha256.Sum256(authorization.PreparedGroupRoot[:])
		auth := clusterdriver.ReplicatedSchemaTransitionAuthority{
			RequestDigest: request.Operation, AuthorizationDigest: authDigest,
			CatalogCASDigest: cas, CoordinationSequence: authorization.TargetCatalogGeneration,
			CoordinationSource: authorization.PreparedGroupRoot, CoordinationTarget: coordTarget,
		}
		cmd, appErr := leader.apply.AppendReplicatedSchemaTransition(nil, proof, auth)
		if appErr == nil {
			appErr = leader.apply.PersistReplicatedSchemaTransition(cmd)
		}
		leader.mu.Unlock()
		if appErr != nil {
			f.logMu.Unlock()
			return appErr
		}
		next := f.logApplied + 1
		meta := raftmodel.ApplyMeta{Index: next, Term: 1, Type: pb.EntryNormal}
		for _, r := range f.replicas {
			r.mu.Lock()
			_, applyErr := r.apply.ApplyNormal(meta, cmd)
			r.mu.Unlock()
			if applyErr != nil {
				f.logMu.Unlock()
				return fmt.Errorf("apply schema transition member %d: %w", r.memberID, applyErr)
			}
		}
		f.logApplied = next
		committed = sequentialSchemaCommitted{command: cmd, applied: next}
		f.committedByOp[request.Operation] = committed
	}
	f.logMu.Unlock()

	rep.mu.Lock()
	defer rep.mu.Unlock()
	rep.committed = committed.command
	rep.committedAt = committed.applied
	if rep.base.Binding.Authority.SchemaGeneration == request.ToSchemaGeneration || rep.fenced {
		return nil
	}
	if rep.index != 0 {
		proof, recErr := rep.apply.RecoverCommittedReplicatedSchemaTarget(raw, request.Operation)
		if recErr != nil {
			return fmt.Errorf("recover follower %d prepared target: %w", rep.memberID, recErr)
		}
		authDigest := schemainstall.AuthorizationDigest(authorization)
		coordTarget := sha256.Sum256(authorization.PreparedGroupRoot[:])
		auth := clusterdriver.ReplicatedSchemaTransitionAuthority{
			RequestDigest: request.Operation, AuthorizationDigest: authDigest,
			CoordinationSequence: authorization.TargetCatalogGeneration,
			CoordinationSource:   authorization.PreparedGroupRoot, CoordinationTarget: coordTarget,
		}
		aliasCmd, aliasErr := rep.apply.AppendReplicatedSchemaTransitionAlias(nil, proof, auth, committed.command, committed.applied)
		if aliasErr != nil {
			return fmt.Errorf("append follower %d alias: %w", rep.memberID, aliasErr)
		}
		if err := rep.apply.PersistReplicatedSchemaTransition(aliasCmd); err != nil {
			return fmt.Errorf("persist follower %d alias: %w", rep.memberID, err)
		}
	}
	if _, err := rep.apply.PublishReplicatedSchemaCatalog(); err != nil {
		return fmt.Errorf("publish member %d catalog: %w", rep.memberID, err)
	}
	rep.fenced = true
	return nil
}

func (rep *sequentialSchemaReplica) Activate(ctx context.Context, request schemainstall.Request, _ schemainstall.Authorization, _ [32]byte, _ string) error {
	if rep.fixture.onActivate != nil {
		if err := rep.fixture.onActivate(rep.memberID, request); err != nil {
			return err
		}
	}
	rep.mu.Lock()
	defer rep.mu.Unlock()
	if rep.base.Binding.Authority.SchemaGeneration == request.ToSchemaGeneration && !rep.fenced {
		return nil
	}
	targetBase, targetApply, found, err := clusterdriver.PublishedReplicatedSchemaActivationIdentity(rep.vdbPath)
	if err != nil || !found {
		return errors.Join(err, schemainstall.ErrOutcomeUnknown)
	}
	if rep.apply != nil {
		_ = rep.apply.Close()
		rep.apply = nil
	}
	if rep.db != nil {
		_ = rep.db.Close()
		rep.db = nil
	}
	var openOpts []clusterdriver.ReplicatedOpenOptions
	if rep.index != 0 {
		openOpts = []clusterdriver.ReplicatedOpenOptions{{SchemaCommittedTransition: string(rep.committed)}}
	}
	nextDB, err := clusterdriver.OpenReplicatedShardStoreWithApply(rep.vdbPath, targetBase, targetApply, openOpts...)
	if err != nil {
		return err
	}
	nextApply, gotApplyID, err := nextDB.OpenReplicatedApply(targetBase, rep.bootstrap, rep.applyOpts)
	if err != nil || !gotApplyID.Equal(targetApply) {
		_ = nextDB.Close()
		return errors.Join(err, schemainstall.ErrOutcomeUnknown)
	}
	rep.db, rep.apply, rep.base, rep.applyID = nextDB, nextApply, targetBase, targetApply
	rep.verified = nil
	rep.fenced = false
	return nil
}

func (rep *sequentialSchemaReplica) ObserveDrained(ctx context.Context, _ schemainstall.Request, _ schemainstall.Authorization, _ schemainstall.DrainProof, _ [32]byte) (bool, error) {
	rep.mu.Lock()
	defer rep.mu.Unlock()
	transition, found, err := clusterdriver.ObservePublishedReplicatedSchemaTransition(rep.vdbPath)
	if err != nil || !found {
		return false, err
	}
	drained, err := clusterdriver.ObserveDrainedReplicatedSchemaSource(rep.vdbPath, transition.Bytes())
	if err != nil || !drained {
		return false, err
	}
	return rep.apply.ObserveReclaimedReplicatedSchemaCapture(ctx, transition.Bytes())
}

func (rep *sequentialSchemaReplica) DrainOld(ctx context.Context, request schemainstall.Request, _ schemainstall.Authorization, _ schemainstall.DrainProof, _ [32]byte) error {
	if rep.fixture.onDrain != nil {
		if err := rep.fixture.onDrain(rep.memberID, request); err != nil {
			return err
		}
	}
	rep.mu.Lock()
	defer rep.mu.Unlock()
	transition, found, err := clusterdriver.ObservePublishedReplicatedSchemaTransition(rep.vdbPath)
	if err != nil || !found {
		return errors.Join(err, schemainstall.ErrConflict)
	}
	if _, err = clusterdriver.DrainPublishedReplicatedSchemaSource(rep.vdbPath, transition.Bytes()); err != nil {
		return err
	}
	for {
		done, reclaimErr := rep.apply.ReclaimReplicatedSchemaCapture(ctx, transition.Bytes(), 1024)
		if reclaimErr != nil || done {
			return reclaimErr
		}
	}
}

func (f *sequentialSchemaFixture) tableSchemaGeneration(snap *gateway.Snapshot) uint64 {
	for _, d := range snap.ReplicatedShardDescriptors() {
		if d.Group == f.group {
			return d.Command.SchemaGeneration
		}
	}
	return 0
}

func TestGatewaySchemaDDLSequentialOnlineRollouts(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	ctx := t.Context()

	rollouts := []struct {
		sql     string
		wantGen uint64
	}{
		{`ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`, 2},
		{`CREATE INDEX idx_prisma_mig_score ON prisma_mig_target (score)`, 3},
		{`ALTER TABLE prisma_mig_target ALTER COLUMN score SET DEFAULT 42`, 4},
		// Idempotent repeat must not confuse completed operation records with an
		// active recovery and must stay at schema generation 4.
		{`ALTER TABLE prisma_mig_target ADD COLUMN IF NOT EXISTS subtitle TEXT`, 4},
	}

	for _, step := range rollouts {
		if err := f.runtime.Execute(ctx, step.sql); err != nil {
			t.Fatalf("Execute(%q): %v", step.sql, err)
		}
		snap, err := f.authority.Read(ctx)
		if err != nil {
			t.Fatalf("authority.Read after %q: %v", step.sql, err)
		}
		if got := f.tableSchemaGeneration(snap); got != step.wantGen {
			t.Fatalf("after %q: catalog schema generation=%d, want %d", step.sql, got, step.wantGen)
		}
		for _, rep := range f.replicas {
			rep.mu.Lock()
			gotGen := rep.base.Binding.Authority.SchemaGeneration
			fenced := rep.fenced
			gate, gateErr := rep.apply.RouteGateRead(1)
			rep.mu.Unlock()
			if gotGen != step.wantGen || fenced || gateErr != nil {
				t.Fatalf("after %q member %d: gen=%d want=%d fenced=%t gateErr=%v",
					step.sql, rep.memberID, gotGen, step.wantGen, fenced, gateErr)
			}
			if gate.Status.Drain.State == routegate.DrainActive || gate.Status.Drain.State == routegate.DrainPending {
				t.Fatalf("after %q member %d: route gate still held: %+v", step.sql, rep.memberID, gate.Status.Drain)
			}
		}
	}
}

func TestGatewaySchemaDDLPartialActivationRecoveryUnblocksNextRollout(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	ctx := t.Context()

	// Rollout #1 completes cleanly (gen 1 -> gen 2).
	if err := f.runtime.Execute(ctx, `ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`); err != nil {
		t.Fatalf("rollout #1 ADD COLUMN: %v", err)
	}

	// Rollout #2 crosses Running, commits & fences gen 2 on all 3 replicas,
	// activates Member 1 to gen 3, and fails deterministically on Member 2's
	// Activate (reproducing the #642 partial-activation wedge).
	injected := errors.Join(schemainstall.ErrBound, errors.New("injected member 2 activation failure"))
	f.onActivate = func(member uint64, req schemainstall.Request) error {
		if member == 2 && req.ToSchemaGeneration == 3 {
			return injected
		}
		return nil
	}
	err := f.runtime.Execute(ctx, `CREATE INDEX idx_prisma_mig_score ON prisma_mig_target (score)`)
	if !errors.Is(err, schemainstall.ErrBound) {
		t.Fatalf("rollout #2 with member 2 fault = %v, want ErrBound", err)
	}

	// Verify exact partial-activation state: catalog is still gen 2, Member 1
	// is already at gen 3, Members 2 & 3 are fenced at gen 2.
	snap, err := f.authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.tableSchemaGeneration(snap); got != 2 {
		t.Fatalf("catalog schema generation after partial activation = %d, want 2", got)
	}
	if got := f.replicas[0].base.Binding.Authority.SchemaGeneration; got != 3 {
		t.Fatalf("member 1 schema generation = %d, want 3", got)
	}
	if !f.replicas[1].fenced || !f.replicas[2].fenced {
		t.Fatalf("expected members 2 & 3 fenced at gen 2: m2=%t m3=%t", f.replicas[1].fenced, f.replicas[2].fenced)
	}

	// Clear fault and run Rollout #3 directly. Before the fix this failed
	// immediately with SQLSTATE 40001 ("build online schema shadow member 1:
	// schemainstall: request conflicts with durable state").
	f.onActivate = nil
	f.fencedReadAttempts.Store(0)
	if err := f.runtime.Execute(ctx, `ALTER TABLE prisma_mig_target ALTER COLUMN score SET DEFAULT 42`); err != nil {
		t.Fatalf("rollout #3 after partial activation failed: %v", err)
	}
	if fencedReads := f.fencedReadAttempts.Load(); fencedReads != 0 {
		t.Fatalf("recovery touched fenced gen-2 route gate %d times, want 0", fencedReads)
	}

	finalSnap, err := f.authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.tableSchemaGeneration(finalSnap); got != 4 {
		t.Fatalf("final catalog schema generation = %d, want 4", got)
	}
	for _, rep := range f.replicas {
		rep.mu.Lock()
		gotGen := rep.base.Binding.Authority.SchemaGeneration
		fenced := rep.fenced
		gate, gateErr := rep.apply.RouteGateRead(1)
		rep.mu.Unlock()
		if gotGen != 4 || fenced || gateErr != nil {
			t.Fatalf("member %d final state: gen=%d fenced=%t gateErr=%v", rep.memberID, gotGen, fenced, gateErr)
		}
		if gate.Status.Drain.State == routegate.DrainActive || gate.Status.Drain.State == routegate.DrainPending {
			t.Fatalf("member %d route gate remained held: %+v", rep.memberID, gate.Status.Drain)
		}
	}
}

func TestGatewaySchemaDDLPartialActivationSameSQLRetryIsIdempotent(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	ctx := t.Context()

	if err := f.runtime.Execute(ctx, `ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`); err != nil {
		t.Fatalf("rollout #1: %v", err)
	}
	const createIdx = `CREATE INDEX idx_prisma_mig_score ON prisma_mig_target (score)`
	f.onActivate = func(member uint64, req schemainstall.Request) error {
		if member == 2 && req.ToSchemaGeneration == 3 {
			return schemainstall.ErrBound
		}
		return nil
	}
	if err := f.runtime.Execute(ctx, createIdx); !errors.Is(err, schemainstall.ErrBound) {
		t.Fatalf("injected rollout #2 = %v, want ErrBound", err)
	}

	f.onActivate = nil
	f.fencedReadAttempts.Store(0)
	if err := f.runtime.Execute(ctx, createIdx); err != nil {
		t.Fatalf("idempotent retry of same SQL after partial activation failed: %v", err)
	}
	if fencedReads := f.fencedReadAttempts.Load(); fencedReads != 0 {
		t.Fatalf("same-SQL recovery touched fenced gen-2 route gate %d times, want 0", fencedReads)
	}
	snap, err := f.authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.tableSchemaGeneration(snap); got != 3 {
		t.Fatalf("catalog schema generation after same-SQL retry = %d, want 3", got)
	}
}

func TestGatewaySchemaDDLDrainAndRouteGateTransientRetries(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	ctx := t.Context()

	// Inject one transient ErrOutcomeUnknown during DrainOld on Member 2, one
	// transient EOF during ShardControl open on Member 3, and one
	// ReplicatedRefusalUnauthorized on ReadRouteGate (cleared by r.refresh).
	var drainAttempts atomic.Int32
	f.onDrain = func(member uint64, _ schemainstall.Request) error {
		if member == 2 && drainAttempts.Add(1) == 1 {
			return schemainstall.ErrOutcomeUnknown
		}
		return nil
	}
	var openEOFs atomic.Int32
	f.onOpenControl = func(node rafttransport.NodeID) error {
		if node == f.replicas[2].node && openEOFs.Add(1) == 1 {
			return io.EOF
		}
		return nil
	}
	f.gateReadAuthGate.Store(1)

	if err := f.runtime.Execute(ctx, `ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`); err != nil {
		t.Fatalf("Execute with transient Drain/Open/ReadRouteGate faults failed: %v", err)
	}
	if drainAttempts.Load() < 2 {
		t.Fatalf("expected Drain retry on ErrOutcomeUnknown, attempts=%d", drainAttempts.Load())
	}
	if f.refreshCalls.Load() < 2 {
		t.Fatalf("expected directory refresh on ReadRouteGate unauthorized + completion, refreshes=%d", f.refreshCalls.Load())
	}

	// Deterministic ErrConflict on Drain must return immediately without looping.
	var conflictAttempts atomic.Int32
	f.onDrain = func(member uint64, _ schemainstall.Request) error {
		if member == 2 {
			conflictAttempts.Add(1)
			return schemainstall.ErrConflict
		}
		return nil
	}
	err := f.runtime.Execute(ctx, `CREATE INDEX idx_prisma_mig_score ON prisma_mig_target (score)`)
	if !errors.Is(err, schemainstall.ErrConflict) {
		t.Fatalf("deterministic Drain conflict = %v, want ErrConflict", err)
	}
	if conflictAttempts.Load() != 1 {
		t.Fatalf("deterministic Drain conflict retried: attempts=%d, want 1", conflictAttempts.Load())
	}
}

func TestGatewaySchemaDDLIndependentQueues(t *testing.T) {
	var q schemaJobs
	a, err := q.enter(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := q.enter(t.Context(), "b")
	if err != nil {
		t.Fatal(err)
	}
	b.leave()
	a.leave()
	if len(q.tails) != 0 {
		t.Fatal("leaked jobs")
	}
}

func TestSchemaJobCancelAfterShadowRF3(t *testing.T)   { testShadowInterruption(t, false) }
func TestSchemaJobTakeoverAfterShadowRF3(t *testing.T) { testShadowInterruption(t, true) }
func testShadowInterruption(t *testing.T, takeover bool) {
	f := newSequentialSchemaFixture(t)
	owner := dbjob.Registry{Store: f.authority, Coordinator: "owner"}
	peer := dbjob.Registry{Store: f.authority, Coordinator: "peer"}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	jobCtx, j, err := owner.Begin(ctx, "alice", "prisma_mig_target", "CREATE INDEX")
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	resume := make(chan struct{})
	var stopped atomic.Bool
	f.afterShadow = func() {
		if stopped.CompareAndSwap(false, true) {
			close(started)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() {
		err := f.runtime.Execute(jobCtx, "CREATE INDEX old_score ON prisma_mig_target (score)")
		done <- j.Complete(jobCtx, err)
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("before shadow: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	jobs, err := peer.Inspect(ctx, "alice")
	if err != nil || len(jobs) != 1 || jobs[0].ID != j.ID {
		t.Fatalf("jobs=%+v err=%v", jobs, err)
	}
	expected := "cancelled"
	if takeover {
		expected = "succeeded"
		m := dbjob.Monitor{Registry: &peer}
		var abandoned dbjob.Record
		start := time.Now()
		for _, now := range []time.Time{start, start.Add(time.Minute)} {
			if err := m.Tick(ctx, now, func(rec dbjob.Record) bool { abandoned = rec; return true }); err != nil {
				t.Fatal(err)
			}
		}
		if abandoned.ID != j.ID {
			t.Fatal("missing takeover")
		}
		old := f.runtime
		replacement := &gatewaySchemaDDLRuntime{authority: old.authority, executor: old.executor, client: old.client, builder: old.builder, resumer: old.resumer, principal: old.principal, refresh: old.refresh, journal: t.TempDir()}
		if err := peer.ResumeBuild(ctx, abandoned, replacement.resumeSchemaJob); err != nil {
			t.Fatal(err)
		}
	} else if ok, err := peer.RequestCancel(ctx, "alice", j.ID); !ok || err != nil {
		t.Fatalf("cancel=%v err=%v", ok, err)
	}
	close(resume)
	if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, dbjob.ErrJobLost) {
		t.Fatalf("result=%v", err)
	}
	jobs, err = peer.Inspect(ctx, "alice")
	if err != nil || len(jobs) != 1 || jobs[0].State != expected {
		t.Fatalf("jobs=%+v err=%v", jobs, err)
	}
	if err := f.runtime.Execute(ctx, "CREATE INDEX new_score ON prisma_mig_target (score)"); err != nil {
		t.Fatal(err)
	}
}

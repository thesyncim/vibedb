package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterrestore"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestRestoredApplyMatchesCurrentFormatAndExactOptions(t *testing.T) {
	options := clusterdriver.ReplicatedApplyOptions{MaxSessions: 8, RetryWindow: 4}
	identity := clusterdriver.ReplicatedApplyIdentity{Format: clusterdriver.ReplicatedApplyFormat,
		Storage: "prepared", ValidationDigest: [32]byte{1}, MaxSessions: 8, RetryWindow: 4}
	if !restoredApplyMatchesPrepare(identity, options) {
		t.Fatal("exact current-format restored apply rejected")
	}
	for _, mutate := range []func(*clusterdriver.ReplicatedApplyIdentity){
		func(i *clusterdriver.ReplicatedApplyIdentity) { i.Format++ },
		func(i *clusterdriver.ReplicatedApplyIdentity) { i.MaxSessions++ },
		func(i *clusterdriver.ReplicatedApplyIdentity) { i.RetryWindow++ },
		func(i *clusterdriver.ReplicatedApplyIdentity) { i.Storage = "" },
		func(i *clusterdriver.ReplicatedApplyIdentity) { i.ValidationDigest = [32]byte{} },
		func(i *clusterdriver.ReplicatedApplyIdentity) { i.RequestLedgerCapacityBytes++ },
	} {
		changed := identity
		mutate(&changed)
		if restoredApplyMatchesPrepare(changed, options) {
			t.Fatal("mismatched restored apply accepted")
		}
	}
}

func TestWriteRestoredRF3ArtifactIsExactAndIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "restore_preparing")
	if err := writeRestoredRF3Artifact(path, []byte("exact")); err != nil {
		t.Fatal(err)
	}
	if err := writeRestoredRF3Artifact(path, []byte("exact")); err != nil {
		t.Fatal(err)
	}
	if err := writeRestoredRF3Artifact(path, []byte("different")); err == nil {
		t.Fatal("different retained artifact accepted")
	}
	raw, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, []byte("exact")) {
		t.Fatalf("raw=%q err=%v", raw, err)
	}
}

func TestRestoredRosterMatchesOnlyAuthenticatedTargets(t *testing.T) {
	var nodes [3]rafttransport.NodeID
	state := kubeoperator.RestoredReplicaState{}
	input := prepareRF3Manifest{Members: make([]prepareRF3Member, 3)}
	for index := range input.Members {
		nodes[index][0] = byte(index + 1)
		state.Targets[index] = kubeoperator.RestoredReplicaTarget{
			Member: uint64(index + 1), Node: [16]byte(nodes[index]), NodeIncarnation: 1,
		}
		input.Members[index] = prepareRF3Member{MemberID: uint64(index + 1)}
	}
	if !restoredRosterMatchesTargets(input, nodes, state) {
		t.Fatal("exact target roster rejected")
	}
	nodes[1][0] ^= 0xff
	if restoredRosterMatchesTargets(input, nodes, state) {
		t.Fatal("unauthenticated target node accepted")
	}
}

type adoptTestRestoreSchema struct {
	Format               uint16                        `json:"format"`
	Distribution         string                        `json:"distribution"`
	Shard                string                        `json:"shard"`
	AllocationGeneration uint64                        `json:"allocation_generation"`
	BaseTable            string                        `json:"base_table"`
	DDL                  []string                      `json:"ddl"`
	GlobalIndexes        []adoptTestRestoreGlobalIndex `json:"global_indexes"`
	Apply                prepareRF3Apply               `json:"apply"`
}

type adoptTestRestoreGlobalIndex struct {
	Relation      uint16 `json:"relation"`
	Table         string `json:"table"`
	IndexID       uint64 `json:"index_id"`
	Incarnation   uint64 `json:"incarnation"`
	LocatorCount  uint8  `json:"locator_count"`
	Unique        bool   `json:"unique"`
	KeyEncoding   uint8  `json:"key_encoding"`
	KeyArity      uint8  `json:"key_arity"`
	TupleVersion  uint32 `json:"tuple_version"`
	MapperVersion uint32 `json:"mapper_version"`
	BucketBits    uint8  `json:"bucket_bits"`
}

func adoptTestCreateSourceArtifact(
	t *testing.T,
	schema adoptTestRestoreSchema,
	sourceBinding, targetBinding clusterdriver.ReplicatedShardStoreBinding,
) ([]byte, replicatedstate.SnapshotArtifactManifest, [32]byte, [32]byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), schema.BaseTable+".vdb")
	db, err := clusterdriver.InitializeShardStore(path, clusterdriver.ShardStoreBinding{
		Distribution:         distribution.DistributionName(schema.Distribution),
		Shard:                distribution.ShardID(schema.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(schema.AllocationGeneration),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range schema.DDL {
		prepared, err := sess.Prepare(context.Background(), stmt)
		if err != nil {
			t.Fatalf("Prepare %q: %v", stmt, err)
		}
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			_ = prepared.Close()
			t.Fatalf("Exec %q: %v", stmt, err)
		}
		if err := prepared.Close(); err != nil {
			t.Fatalf("Close %q: %v", stmt, err)
		}
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
	var identity clusterdriver.ReplicatedShardStoreIdentity
	if len(schema.GlobalIndexes) == 0 {
		identity, err = db.BindReplicatedShardStore(sourceBinding, schema.BaseTable)
	} else {
		relations := make([]clusterdriver.ReplicatedGlobalIndexRelation, 0, len(schema.GlobalIndexes))
		for _, g := range schema.GlobalIndexes {
			relations = append(relations, clusterdriver.ReplicatedGlobalIndexRelation{
				Relation: g.Relation, Table: g.Table, IndexID: g.IndexID, Incarnation: g.Incarnation,
				LocatorCount: g.LocatorCount, Unique: g.Unique,
				KeyEncoding: clusterdriver.ReplicatedRelationKeyEncoding(g.KeyEncoding),
				KeyArity:    g.KeyArity, TupleVersion: distribution.TupleVersion(g.TupleVersion),
				MapperVersion: distribution.MapperVersion(g.MapperVersion), BucketBits: g.BucketBits,
			})
		}
		identity, err = db.BindReplicatedShardStoreBundle(sourceBinding, schema.BaseTable, relations)
	}
	if err != nil {
		t.Fatal(err)
	}
	applyOpts, err := prepareRF3ApplyOptions(schema.Apply)
	if err != nil {
		t.Fatal(err)
	}
	machineDigest, err := db.ReplicatedRelationManifestForBinding(identity, applyOpts.Placement, targetBinding)
	if err != nil {
		t.Fatal(err)
	}
	logicalDigest, err := clusterdriver.ReplicatedRelationManifestDigest(identity)
	if err != nil {
		t.Fatal(err)
	}
	idx, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("adopt-test-source-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &idx, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	apply, _, err := db.OpenReplicatedApply(identity, bootstrap, applyOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer apply.Close()
	if _, err := apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err := apply.ApplyConfiguration(
		raftmodel.ApplyMeta{Index: 2, Term: 1, Type: pb.EntryConfChange},
		bootstrap.Metadata.ConfState,
	); err != nil {
		t.Fatal(err)
	}
	cut, err := apply.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	var buf bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&buf, cut, replicatedstate.SnapshotArtifactOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), manifest, machineDigest, logicalDigest
}

// TestAdoptRestoredRF3MultiRelationBundleLazyCapture exercises the exact
// kubeoperator.RestoreGroup -> adoptRestoredRF3Member boundary on a
// multi-relation bundle whose split/schema capture table is lazily
// unmaterialized, ensuring ResumeReplicatedSnapshotActivation and
// InstallSnapshot agree on the canonical absent-capture bundle image.
func TestAdoptRestoredRF3MultiRelationBundleLazyCapture(t *testing.T) {
	root := t.TempDir()
	nodes := rf3CommandNodes()
	targetClusterID := [16]byte{0x41, 1}
	targetIncarnation := [16]byte{0x42, 1}
	sourceClusterID := [16]byte{0x31, 1}
	sourceIncarnation := [16]byte{0x32, 1}
	authority := clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5, ProtectionEpoch: 1, OwnershipEpoch: 1,
		SchemaGeneration: 13, RoutingVersion: 1, RouteGeneration: 1,
	}
	sourceAuthority := authority
	sourceAuthority.RoutingVersion, sourceAuthority.RouteGeneration = 7, 9

	baseApply := prepareRF3Apply{
		MaxSessions: 32, RetryWindow: 8, MaxTables: 16,
		MaxDocuments: 1024, MaxBytes: 384 << 20, ShardKeys: []string{"/id"},
	}
	schemas := [2]adoptTestRestoreSchema{
		{
			Format: 1, Distribution: "catalog", Shard: "controlplane", AllocationGeneration: 23,
			BaseTable: "controlplane", DDL: []string{"CREATE TABLE controlplane (PRIMARY KEY (id))"},
			Apply: baseApply,
		},
		{
			Format: 1, Distribution: "items", Shard: "items-0", AllocationGeneration: 23,
			BaseTable: "items",
			DDL: []string{
				"CREATE TABLE items (PRIMARY KEY (id))",
				"CREATE TABLE email_claims (PRIMARY KEY (key))",
			},
			GlobalIndexes: []adoptTestRestoreGlobalIndex{{
				Relation: 2, Table: "email_claims", IndexID: 41, Incarnation: 7,
				LocatorCount: 1, Unique: true,
				KeyEncoding:   uint8(clusterdriver.ReplicatedRelationKeyCanonicalTuple),
				KeyArity:      1,
				TupleVersion:  uint32(distribution.CurrentTupleVersion),
				MapperVersion: uint32(distribution.NativeMapperVersion),
				BucketBits:    distribution.DefaultVirtualBucketBits,
			}},
			Apply: baseApply,
		},
	}

	var (
		artifacts      [2][]byte
		cuts           [2]clusterbackup.GroupCut
		evidence       [2]clusterbackup.ArtifactEvidence
		targets        [2]clusterrestore.TargetGroup
		machineDigests [2][32]byte
		logicalDigests [2][32]byte
	)
	for ord := range schemas {
		sourceGroup := raftmember.GroupKey{
			ClusterID: sourceClusterID, ClusterIncarnation: sourceIncarnation, TopologyRecoveryEpoch: 1,
			ShardIncarnation: [16]byte{0x50, byte(ord + 1)}, GroupID: [16]byte{0x60, byte(ord + 1)},
		}
		targetGroup := raftmember.GroupKey{
			ClusterID: targetClusterID, ClusterIncarnation: targetIncarnation, TopologyRecoveryEpoch: 2,
			ShardIncarnation: [16]byte{0x70, byte(ord + 1)}, GroupID: [16]byte{0x80, byte(ord + 1)},
		}
		sourceBinding := clusterdriver.ReplicatedShardStoreBinding{
			ClusterID: sourceGroup.ClusterID, ClusterIncarnation: sourceGroup.ClusterIncarnation,
			TopologyRecoveryEpoch: sourceGroup.TopologyRecoveryEpoch,
			Distribution:          schemas[ord].Distribution, Shard: schemas[ord].Shard,
			AllocationGeneration: schemas[ord].AllocationGeneration,
			ShardIncarnation:     sourceGroup.ShardIncarnation, GroupID: sourceGroup.GroupID,
			MemberID: 1, StoreID: [16]byte{0x90, byte(ord + 1)}, Authority: sourceAuthority,
		}
		targetBinding := clusterdriver.ReplicatedShardStoreBinding{
			ClusterID: targetGroup.ClusterID, ClusterIncarnation: targetGroup.ClusterIncarnation,
			TopologyRecoveryEpoch: targetGroup.TopologyRecoveryEpoch,
			Distribution:          schemas[ord].Distribution, Shard: schemas[ord].Shard,
			AllocationGeneration: schemas[ord].AllocationGeneration,
			ShardIncarnation:     targetGroup.ShardIncarnation, GroupID: targetGroup.GroupID,
			MemberID: 1, StoreID: [16]byte{0xa0, byte(ord + 1), 1}, Authority: authority,
		}
		var manifest replicatedstate.SnapshotArtifactManifest
		artifacts[ord], manifest, machineDigests[ord], logicalDigests[ord] = adoptTestCreateSourceArtifact(
			t, schemas[ord], sourceBinding, targetBinding,
		)
		cut, err := clusterbackup.GroupCutFromVerifiedArtifact(1, manifest, sha256.Sum256(artifacts[ord]), uint64(len(artifacts[ord])))
		if err != nil {
			t.Fatal(err)
		}
		cuts[ord] = cut
		evidence[ord] = clusterbackup.ArtifactEvidence{
			Group: cut.Group, SnapshotIndex: cut.SnapshotIndex, SnapshotTerm: cut.SnapshotTerm,
			Lineage: cut.Lineage, RelationManifestDigest: cut.RelationManifestDigest,
			ArtifactHash: cut.ArtifactHash, ArtifactBytes: cut.ArtifactBytes,
			ArtifactManifestDigest: cut.ArtifactManifestDigest,
		}
		targets[ord] = clusterrestore.TargetGroup{Group: targetGroup}
		for m := range targets[ord].Replicas {
			node := nodes[m]
			if ord == 0 {
				node[0] += 0x40
			}
			targets[ord].Replicas[m] = clusterrestore.ReplicaIdentity{
				Member: uint64(m + 1), Node: node,
				Store: [16]byte{0xa0, byte(ord + 1), byte(m + 1)}, NodeIncarnation: 1,
			}
		}
	}

	certificate, err := clusterbackup.Certify(
		[32]byte{9},
		clusterbackup.CatalogCut{
			Generation: 1, Digest: [32]byte{10}, PolicyGeneration: 5,
			Groups: []raftmember.GroupKey{cuts[0].Group, cuts[1].Group},
		},
		cuts[:],
	)
	if err != nil {
		t.Fatal(err)
	}
	permit, err := clusterbackup.AdmitRestore(certificate, evidence[:], sha256.Sum256([]byte("adopt-bundle-op")), targetClusterID, targetIncarnation)
	if err != nil {
		t.Fatal(err)
	}

	policyRaw := rf3CommandPolicy(nodes)
	config := distribution.ClusterConfig{}
	endpoints := make(map[distribution.EndpointID]string)
	descriptors := make([]gateway.ReplicatedShardDescriptor, 0, 2)
	profiles := make([]gateway.ReplicatedTableProfile, 0, 2)
	var indexes []gateway.IndexDescriptor
	for ord, schema := range schemas {
		dist, shard := distribution.DistributionName(schema.Distribution), distribution.ShardID(schema.Shard)
		leaders := make([]distribution.EndpointID, 3)
		replicas := make([]gateway.ReplicatedReplicaDescriptor, 3)
		for m := range 3 {
			ep := distribution.EndpointID(fmt.Sprintf("g%d-m%d", ord, m))
			native, ctrl := ep+"-native", ep+"-control"
			endpoints[ep] = fmt.Sprintf("127.0.0.1:%d", 24000+ord*30+m)
			endpoints[native] = fmt.Sprintf("127.0.0.1:%d", 25000+ord*30+m)
			endpoints[ctrl] = fmt.Sprintf("127.0.0.1:%d", 26000+ord*30+m)
			leaders[m] = ep
			rep := targets[ord].Replicas[m]
			replicas[m] = gateway.ReplicatedReplicaDescriptor{
				Member: rep.Member, Node: rep.Node, StoreID: rep.Store, NodeIncarnation: rep.NodeIncarnation,
				Endpoint: ep, NativeEndpoint: native, ControlEndpoint: ctrl,
			}
		}
		m, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
			ID: shard, AllocationGeneration: 23,
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			Leaders: leaders, Epoch: 1,
		}})
		if err != nil {
			t.Fatal(err)
		}
		config.Distributions = append(config.Distributions, distribution.DistributionSpec{
			Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		})
		config.Placements = append(config.Placements, distribution.TablePlacement{
			Table: schema.BaseTable, Distribution: dist, Columns: []string{"/id"},
		})
		for _, g := range schema.GlobalIndexes {
			config.Placements = append(config.Placements, distribution.TablePlacement{
				Table: g.Table, Distribution: dist, Columns: []string{"/email"},
			})
		}
		config.Manifests = append(config.Manifests, m)
		fence := raftservice.CommandFence{
			ReplicaSetVersion: 1, ActivePolicyGeneration: authority.ActivePolicyGeneration,
			ProtectionEpoch: authority.ProtectionEpoch, OwnershipEpoch: authority.OwnershipEpoch,
			SchemaGeneration: authority.SchemaGeneration, RelationManifestDigest: machineDigests[ord],
			RoutingVersion: authority.RoutingVersion, RouteGeneration: authority.RouteGeneration,
		}
		descriptors = append(descriptors, gateway.ReplicatedShardDescriptor{
			Distribution: dist, Shard: shard, Group: targets[ord].Group, AllocationGeneration: 23,
			Command: fence, LogicalSchemaDigest: logicalDigests[ord],
			RangeIdentity:        sha256.Sum256(append([]byte("adopt/range/"), targets[ord].Group.GroupID[:]...)),
			LineageDigest:        sha256.Sum256(append([]byte("adopt/lineage/"), targets[ord].Group.GroupID[:]...)),
			ForwardingRuleDigest: sha256.Sum256(append([]byte("adopt/forward/"), targets[ord].Group.GroupID[:]...)),
			Replicas:             replicas,
		})
		if ord == 0 {
			descriptors[0].RequestLedgerRanges = []gateway.DurableRequestLedgerRangeDescriptor{{
				Identity: sha256.Sum256(append([]byte("adopt/ledger/"), targets[0].Group.GroupID[:]...)),
			}}
		}
		profiles = append(profiles, gateway.ReplicatedTableProfile{
			Table: schema.BaseTable, Relation: 1, PrimaryKeys: []string{"/id"},
			SchemaGeneration: authority.SchemaGeneration, LogicalSchemaDigest: logicalDigests[ord],
			MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
		})
		for _, g := range schema.GlobalIndexes {
			profiles = append(profiles, gateway.ReplicatedTableProfile{
				Table: g.Table, Relation: replication.RelationID(g.Relation), PrimaryKeys: []string{"/email"},
				SchemaGeneration: authority.SchemaGeneration, LogicalSchemaDigest: logicalDigests[ord],
				MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
			})
			indexes = append(indexes, gateway.IndexDescriptor{
				IndexID: g.IndexID, Incarnation: g.Incarnation, Table: schema.BaseTable,
				Name: "by_email_global", Relation: g.Table,
				Paths: []string{"/email"}, LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
				Flags: gateway.IndexGlobal | gateway.IndexOrdered | gateway.IndexUnique, Lifecycle: gateway.IndexReady,
			})
		}
	}
	snapshot, err := gateway.NewSnapshotWithReplicatedTableMetadata(config, endpoints, 1, indexes, nil, descriptors, profiles)
	if err != nil {
		t.Fatal(err)
	}
	catalogRaw, err := gateway.AppendSnapshotDocument(nil, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	type adoptTestSchemaSlot struct {
		Ordinal uint32                 `json:"ordinal"`
		Schema  adoptTestRestoreSchema `json:"schema"`
	}
	schemaSetRaw, err := vibejson.Marshal(&struct {
		Format  uint16                `json:"format"`
		Groups  []adoptTestSchemaSlot `json:"groups"`
		Catalog []byte                `json:"catalog"`
		Policy  []byte                `json:"policy"`
	}{1, []adoptTestSchemaSlot{{0, schemas[0]}, {1, schemas[1]}}, catalogRaw, policyRaw})
	if err != nil {
		t.Fatal(err)
	}
	operation, err := clusterrestore.NewOperation(permit, certificate, 0, 5, sha256.Sum256(policyRaw), sha256.Sum256(schemaSetRaw), targets[:])
	if err != nil {
		t.Fatal(err)
	}

	restoredRoot := filepath.Join(root, "restored")
	if err := os.Mkdir(restoredRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := kubeoperator.RestoreGroup(context.Background(), kubeoperator.RestoreGroupConfig{
		Root: restoredRoot, Template: schemaSetRaw, Operation: operation, Ordinal: 1,
		Artifact: bytes.NewReader(artifacts[1]),
	}); err != nil {
		t.Fatalf("RestoreGroup(bundle): %v", err)
	}

	memberRoot := filepath.Join(restoredRoot, "roots", "group-00000001", "replica-1")
	state, err := kubeoperator.OpenRestoredReplicaState(memberRoot)
	if err != nil {
		t.Fatalf("OpenRestoredReplicaState: %v", err)
	}
	capturePath := filepath.Join(memberRoot, "member.vdb.tables", state.Apply.CaptureStorage+".vjc")
	if _, statErr := os.Stat(capturePath); !os.IsNotExist(statErr) {
		t.Fatalf("restored bundle eagerly materialized capture file %s: %v", capturePath, statErr)
	}

	credentials, roots, err := rf3testfixture.WriteCredentials(
		root, rf3CommandIdentityOID,
		rafttransport.TrustDomain{ClusterID: targetClusterID, ClusterIncarnation: targetIncarnation},
		nodes[:],
	)
	if err != nil {
		t.Fatal(err)
	}
	policyPath := filepath.Join(root, "policy.vibejson")
	if err := os.WriteFile(policyPath, policyRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(root, "key-source")
	if err := os.WriteFile(keyPath, []byte("0123456789abcdef0123456789abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}

	manifest := prepareRF3Manifest{
		Root: memberRoot, Distribution: schemas[1].Distribution, Shard: schemas[1].Shard,
		ClusterID: idString(targetClusterID[:]), ClusterIncarnation: idString(targetIncarnation[:]),
		TopologyRecoveryEpoch: targets[1].Group.TopologyRecoveryEpoch,
		AllocationGeneration:  schemas[1].AllocationGeneration,
		ShardIncarnation:      idString(targets[1].Group.ShardIncarnation[:]),
		GroupID:               idString(targets[1].Group.GroupID[:]),
		MemberID:              1, StoreID: idString(targets[1].Replicas[0].Store[:]),
		Table: schemas[1].BaseTable, CreateTable: schemas[1].DDL[0],
		SchemaStatements: schemas[1].DDL[1:],
		GlobalIndexes: []clusterdriver.ReplicatedGlobalIndexRelation{{
			Relation: 2, Table: "email_claims", IndexID: 41, Incarnation: 7,
			LocatorCount: 1, Unique: true,
			KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    distribution.DefaultVirtualBucketBits,
		}},
		Apply: schemas[1].Apply,
		Authority: prepareRF3Authority{
			ActivePolicyGeneration: authority.ActivePolicyGeneration,
			ProtectionEpoch:        authority.ProtectionEpoch,
			OwnershipEpoch:         authority.OwnershipEpoch,
			SchemaGeneration:       authority.SchemaGeneration,
			RoutingVersion:         authority.RoutingVersion,
			RouteGeneration:        authority.RouteGeneration,
		},
		WAL: prepareRF3WAL{
			KeyID: "adopt-key", KeyMaterialPath: keyPath, WrappedKey: "wrapped-adopt-key",
			MaxFileBytes: 256 << 20, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
			MaxRecords: 4096, MaxEntries: 16384, MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
		},
		Listeners: rf3ManifestListeners{
			Peer: "127.0.0.1:24030", Native: "127.0.0.1:25030",
			Snapshot: "127.0.0.1:25530", Control: "127.0.0.1:26030",
		},
		TLS: rf3ManifestTLS{
			PeerKeys: rf3CommandPeerKeys(credentials[0]), Certificate: credentials[0].Certificate,
			Key: credentials[0].Key, Roots: roots, IdentityOID: rf3CommandIdentityOID.String(),
		},
		AuthorizationPolicy: policyPath,
		SplitControl: prepareRF3SplitControl{
			MaxRecords: 4096, MaxFileBytes: 64 << 20, MaxChildOperations: 8, StageCheckpointBytes: 32 << 20,
		},
	}
	for m := range 3 {
		manifest.Members = append(manifest.Members, prepareRF3Member{
			MemberID: uint64(m + 1), NodeID: idString(nodes[m][:]),
			PeerAddress: fmt.Sprintf("127.0.0.1:%d", 24030+m),
		})
		manifest.SplitControl.Grants = append(manifest.SplitControl.Grants, prepareRF3ActionGrant{
			NodeID: idString(nodes[m][:]), Actions: ^uint16(0),
		})
	}

	if err := adoptRestoredRF3Member(manifest); err != nil {
		t.Fatalf("adoptRestoredRF3Member(bundle, lazy capture): %v", err)
	}
	if err := adoptRestoredRF3Member(manifest); err != nil {
		t.Fatalf("idempotent adoptRestoredRF3Member(bundle): %v", err)
	}
	if _, statErr := os.Stat(capturePath); !os.IsNotExist(statErr) {
		t.Fatalf("adoptRestoredRF3Member unexpectedly materialized capture file %s: %v", capturePath, statErr)
	}
}

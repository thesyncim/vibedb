//go:build linux

package kubeoperator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterrestore"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestRestoreReplicaFactoryBindsExactBundle(t *testing.T) {
	template := validRestoreTestTemplate()
	template.Apply.MaxSessions, template.Apply.RetryWindow = 128, 8
	template.Apply.MaxTables, template.Apply.MaxDocuments, template.Apply.MaxBytes = 16, 4*replicatedstate.MaxDistinctMutations, 384<<20
	template.Apply.ShardKeys = []string{"/id"}
	template.DDL = append(template.DDL,
		"CREATE INDEX by_email ON items (email)",
		"CREATE TABLE email_claims (PRIMARY KEY (key))",
	)
	template.GlobalIndexes = []restoreGlobalIndexTemplate{{
		Relation: 2, Table: "email_claims", IndexID: 41, Incarnation: 7,
		LocatorCount: 1, Unique: true, KeyEncoding: uint8(clusterdriver.ReplicatedRelationKeyCanonicalTuple),
		KeyArity: 1, TupleVersion: uint32(distribution.CurrentTupleVersion),
		MapperVersion: uint32(distribution.NativeMapperVersion), BucketBits: distribution.DefaultVirtualBucketBits,
	}}
	root := t.TempDir()
	factory := restoreReplicaFactory{root: root, template: template}
	operation := clusterrestore.Operation{Digest: sha256.Sum256([]byte("bundle-operation"))}
	binding := clusterdriver.ReplicatedShardStoreBinding{
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}, TopologyRecoveryEpoch: 1,
		Distribution: template.Distribution, Shard: template.Shard,
		AllocationGeneration: template.AllocationGeneration,
		ShardIncarnation:     [16]byte{3}, GroupID: [16]byte{4}, MemberID: 1, StoreID: [16]byte{5},
		Authority: clusterdriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1,
			SchemaGeneration: 1, RoutingVersion: 17, RouteGeneration: 19,
		},
	}
	directory := filepath.Join(root, "replica")
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	_, database, identity, err := factory.openOrCreateRoot(
		filepath.Join(directory, "member.vdb"), filepath.Join(directory, "allocation.vibejson"),
		operation, 0, 0, binding,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if identity.RelationCount != 2 || identity.RelationManifestDigest == ([32]byte{}) ||
		identity.Relations[1].Kind != clusterdriver.ReplicatedShardRelationGlobalIndex ||
		identity.Relations[1].IndexID != 41 || identity.Relations[1].Table != "email_claims" {
		t.Fatalf("identity=%+v", identity)
	}
	options, err := restoreApplyOptions(template.Apply)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := restoreRF3Bootstrap(operation, 0, [32]byte{1})
	apply, _, err := database.OpenReplicatedApply(identity, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err = apply.ApplyConfiguration(raftmodel.ApplyMeta{Index: 2, Term: 1, Type: pb.EntryConfChange}, bootstrap.Metadata.ConfState); err != nil {
		t.Fatal(err)
	}
	cut, err := apply.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&artifact, cut, replicatedstate.SnapshotArtifactOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = cut.Close(); err != nil {
		t.Fatal(err)
	}
	if err = apply.Close(); err != nil {
		t.Fatal(err)
	}
	freshBinding := binding
	freshBinding.ClusterID, freshBinding.ClusterIncarnation = [16]byte{11}, [16]byte{12}
	freshBinding.TopologyRecoveryEpoch = 2
	freshBinding.ShardIncarnation, freshBinding.GroupID = [16]byte{13}, [16]byte{14}
	freshBinding.MemberID, freshBinding.StoreID = 1, [16]byte{30}
	freshBinding.Authority.RoutingVersion, freshBinding.Authority.RouteGeneration = 1, 1
	targetDigest, err := database.ReplicatedRelationManifestForBinding(identity, options.Placement, freshBinding)
	// Restoring the same schema and placement into fresh physical identities
	// preserves the immutable apply contract. Current binding/publication fences
	// below establish the new cluster and routing authority independently.
	if err != nil || targetDigest != manifest.RelationManifestDigest {
		t.Fatalf("identical restored schema changed apply contract: %x source=%x err=%v", targetDigest, manifest.RelationManifestDigest, err)
	}
	logicalDigest, err := clusterdriver.ReplicatedRelationManifestDigest(identity)
	if err != nil {
		t.Fatal(err)
	}
	targetSchema := restoreTestSchemaDigests{Machine: targetDigest, Logical: logicalDigest}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	groupCut, err := clusterbackup.GroupCutFromVerifiedArtifact(1, manifest, sha256.Sum256(artifact.Bytes()), uint64(artifact.Len()))
	if err != nil {
		t.Fatal(err)
	}
	sourceGroup := raftmember.GroupKey{ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch, ShardIncarnation: binding.ShardIncarnation, GroupID: binding.GroupID}
	catalogTemplate := template
	catalogTemplate.Distribution = "catalog"
	catalogTemplate.Shard = "controlplane"
	catalogTemplate.BaseTable = "controlplane"
	catalogTemplate.DDL = []string{"CREATE TABLE controlplane (PRIMARY KEY (id))"}
	catalogTemplate.GlobalIndexes = nil
	catalogBinding := binding
	catalogBinding.Distribution, catalogBinding.Shard = catalogTemplate.Distribution, catalogTemplate.Shard
	catalogBinding.GroupID[0]++
	catalogBinding.ShardIncarnation[0]++
	catalogFreshBinding := freshBinding
	catalogFreshBinding.Distribution, catalogFreshBinding.Shard = catalogTemplate.Distribution, catalogTemplate.Shard
	catalogFreshBinding.GroupID[0]++
	catalogFreshBinding.ShardIncarnation[0]++
	catalogFreshBinding.StoreID[0] += 10
	catalogArtifact, catalogManifest, catalogDigest := restoreTestSourceArtifact(t, catalogTemplate, catalogBinding, catalogFreshBinding)
	catalogCut, err := clusterbackup.GroupCutFromVerifiedArtifact(1, catalogManifest, sha256.Sum256(catalogArtifact), uint64(len(catalogArtifact)))
	if err != nil {
		t.Fatal(err)
	}
	catalogGroup := catalogCut.Group
	certificate, err := clusterbackup.Certify([32]byte{9}, clusterbackup.CatalogCut{Generation: 1, Digest: [32]byte{10}, PolicyGeneration: 1, Groups: []raftmember.GroupKey{sourceGroup, catalogGroup}}, []clusterbackup.GroupCut{groupCut, catalogCut})
	if err != nil {
		t.Fatal(err)
	}
	target := clusterrestore.TargetGroup{Group: raftmember.GroupKey{ClusterID: [16]byte{11}, ClusterIncarnation: [16]byte{12}, TopologyRecoveryEpoch: 2, ShardIncarnation: [16]byte{13}, GroupID: [16]byte{14}}}
	for i := range target.Replicas {
		target.Replicas[i] = clusterrestore.ReplicaIdentity{Member: uint64(i + 1), Node: rafttransport.NodeID{byte(20 + i)}, Store: [16]byte{byte(30 + i)}, NodeIncarnation: 1}
	}
	evidence := []clusterbackup.ArtifactEvidence{{Group: groupCut.Group, SnapshotIndex: groupCut.SnapshotIndex, SnapshotTerm: groupCut.SnapshotTerm,
		Lineage: groupCut.Lineage, RelationManifestDigest: groupCut.RelationManifestDigest, ArtifactHash: groupCut.ArtifactHash,
		ArtifactBytes: groupCut.ArtifactBytes, ArtifactManifestDigest: groupCut.ArtifactManifestDigest}}
	evidence = append(evidence, clusterbackup.ArtifactEvidence{Group: catalogCut.Group, SnapshotIndex: catalogCut.SnapshotIndex, SnapshotTerm: catalogCut.SnapshotTerm, Lineage: catalogCut.Lineage, RelationManifestDigest: catalogCut.RelationManifestDigest, ArtifactHash: catalogCut.ArtifactHash, ArtifactBytes: catalogCut.ArtifactBytes, ArtifactManifestDigest: catalogCut.ArtifactManifestDigest})
	permit, err := clusterbackup.AdmitRestore(certificate, evidence, [32]byte{15}, target.Group.ClusterID, target.Group.ClusterIncarnation)
	if err != nil {
		t.Fatal(err)
	}
	catalogTarget := target
	catalogTarget.Group.GroupID[0]++
	catalogTarget.Group.ShardIncarnation[0]++
	for i := range catalogTarget.Replicas {
		catalogTarget.Replicas[i].Node[0] += 10
		catalogTarget.Replicas[i].Store[0] += 10
	}
	targets := []clusterrestore.TargetGroup{target, catalogTarget}
	plan := clusterrestore.Operation{Targets: targets, Certificate: certificate}
	schemaRaw, policy := restoreTestSchemaProjection(t, []restoreSchemaTemplate{template, catalogTemplate}, plan, targetSchema, catalogDigest)
	operation, err = clusterrestore.NewOperation(permit, certificate, 1, 1, sha256.Sum256(policy), sha256.Sum256(schemaRaw), targets)
	if err != nil {
		t.Fatal(err)
	}
	wrongDigest := targetSchema
	wrongDigest.Machine[0] ^= 1
	wrongSchema, wrongPolicy := restoreTestSchemaProjection(t, []restoreSchemaTemplate{template, catalogTemplate}, plan, wrongDigest, catalogDigest)
	wrongOperation, err := clusterrestore.NewOperation(permit, certificate, 1, 1, sha256.Sum256(wrongPolicy), sha256.Sum256(wrongSchema), targets)
	if err != nil {
		t.Fatal(err)
	}
	wrongRoot := t.TempDir()
	if _, err := RestoreGroup(context.Background(), RestoreGroupConfig{Root: wrongRoot, Template: wrongSchema, Operation: wrongOperation, Artifact: bytes.NewReader(artifact.Bytes())}); err == nil {
		t.Fatal("sealed but incorrect fresh target machine digest accepted")
	}
	if _, err := os.Stat(filepath.Join(restoreGroupDirectory(wrongRoot, 0), "replica-1", "activation.vibejson")); !os.IsNotExist(err) {
		t.Fatalf("rejected schema published activation receipt: %v", err)
	}
	wrongLogical := targetSchema
	wrongLogical.Logical[0] ^= 1
	wrongSchema, wrongPolicy = restoreTestSchemaProjection(t, []restoreSchemaTemplate{template, catalogTemplate}, plan, wrongLogical, catalogDigest)
	wrongOperation, err = clusterrestore.NewOperation(permit, certificate, 1, 1, sha256.Sum256(wrongPolicy), sha256.Sum256(wrongSchema), targets)
	if err != nil {
		t.Fatal(err)
	}
	wrongRoot = t.TempDir()
	if _, err := RestoreGroup(context.Background(), RestoreGroupConfig{Root: wrongRoot, Template: wrongSchema, Operation: wrongOperation, Artifact: bytes.NewReader(artifact.Bytes())}); err == nil {
		t.Fatal("sealed incorrect logical schema accepted despite exact machine digest")
	}
	if _, err := os.Stat(filepath.Join(restoreGroupDirectory(wrongRoot, 0), "replica-1", "activation.vibejson")); !os.IsNotExist(err) {
		t.Fatalf("rejected logical schema published activation receipt: %v", err)
	}
	restoredRoot := filepath.Join(t.TempDir(), "restored")
	if err = os.Mkdir(restoredRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	config := RestoreGroupConfig{Root: restoredRoot, Template: schemaRaw, Operation: operation, Artifact: bytes.NewReader(artifact.Bytes())}
	first, err := RestoreGroup(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	if first.Witness.SanitizedImageDigest != manifest.ImageDigest {
		t.Fatal("unchanged rows/schema changed their immutable image digest")
	}
	memberRoot := filepath.Join(restoreGroupDirectory(restoredRoot, 0), "replica-1")
	state, err := OpenRestoredReplicaState(memberRoot)
	if err != nil {
		t.Fatal(err)
	}
	if state.Identity.Binding.ClusterID != freshBinding.ClusterID ||
		state.Identity.Binding.ClusterIncarnation != freshBinding.ClusterIncarnation ||
		state.Identity.Binding.GroupID != freshBinding.GroupID ||
		state.Identity.Binding.StoreID != freshBinding.StoreID ||
		state.Identity.Binding.Authority.RoutingVersion != freshBinding.Authority.RoutingVersion ||
		state.Identity.Binding.Authority.RouteGeneration != freshBinding.Authority.RouteGeneration {
		t.Fatal("restored schema reused source identity or routing authority")
	}
	held, _, err := clusterdriver.OpenReplicatedShardStoreWithApplyForSettlement(filepath.Join(memberRoot, "member.vdb"), state.Identity, options)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	config.Artifact = bytes.NewReader(artifact.Bytes())
	replayed, err := RestoreGroup(context.Background(), config)
	if err != nil || replayed.Witness != first.Witness {
		t.Fatalf("read-only sealed replay=%+v err=%v", replayed, err)
	}
	receiptPath := filepath.Join(memberRoot, "activation.vibejson")
	receipt, err := os.ReadFile(receiptPath)
	if err != nil {
		t.Fatal(err)
	}
	receipt[len(receipt)/2] ^= 1
	if err = os.WriteFile(receiptPath, receipt, 0o600); err != nil {
		t.Fatal(err)
	}
	config.Artifact = bytes.NewReader(artifact.Bytes())
	if _, err = RestoreGroup(context.Background(), config); err == nil {
		t.Fatal("corrupt sealed receipt accepted")
	}
}

// Build a real source artifact rather than relabeling another group's cut.
// The target digest uses the same live schema with its exact fresh binding.
func restoreTestSourceArtifact(t *testing.T, template restoreSchemaTemplate, source, target clusterdriver.ReplicatedShardStoreBinding) ([]byte, replicatedstate.SnapshotArtifactManifest, restoreTestSchemaDigests) {
	t.Helper()
	root := t.TempDir()
	factory := restoreReplicaFactory{root: root, template: template}
	operation := clusterrestore.Operation{Digest: sha256.Sum256([]byte("catalog-source-operation"))}
	_, database, identity, err := factory.openOrCreateRoot(filepath.Join(root, "member.vdb"), filepath.Join(root, "allocation.vibejson"), operation, 0, 0, source)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	options, err := restoreApplyOptions(template.Apply)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := database.ReplicatedRelationManifestForBinding(identity, options.Placement, target)
	if err != nil {
		t.Fatal(err)
	}
	logical, err := clusterdriver.ReplicatedRelationManifestDigest(identity)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := restoreRF3Bootstrap(operation, 0, [32]byte{1})
	apply, _, err := database.OpenReplicatedApply(identity, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	defer apply.Close()
	if _, err = apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err = apply.ApplyConfiguration(raftmodel.ApplyMeta{Index: 2, Term: 1, Type: pb.EntryConfChange}, bootstrap.Metadata.ConfState); err != nil {
		t.Fatal(err)
	}
	cut, err := apply.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	var artifact bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&artifact, cut, replicatedstate.SnapshotArtifactOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return artifact.Bytes(), manifest, restoreTestSchemaDigests{Machine: digest, Logical: logical}
}

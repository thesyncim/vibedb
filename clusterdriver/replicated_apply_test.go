package clusterdriver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"io"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func testReplicatedApplyOptions() ReplicatedApplyOptions {
	const captureQualifiedTxnBytes = 384 << 20
	limits := sqldriver.DefaultDriverTxnLimits()
	limits.MaxDocuments = max(limits.MaxDocuments, 4*replicatedMaxDistinctMutations)
	limits.MaxBytes = captureQualifiedTxnBytes
	return ReplicatedApplyOptions{
		MaxSessions: 128,
		RetryWindow: 8,
		TxnLimits:   limits,
		Placement: ReplicatedPlacementProfile{
			Format: ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
			TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
			Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		},
	}
}

func testReplicatedApplyBootstrap() *pb.Snapshot {
	index, term := uint64(1), uint64(1)
	return &pb.Snapshot{
		Data: []byte("sql-replicated-apply-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &index, Term: &term,
			ConfState: &pb.ConfState{Voters: []uint64{1}},
		},
	}
}

func bindReplicatedApplyTestRoot(
	t *testing.T,
	name string,
) (string, *Database, ReplicatedShardStoreIdentity) {
	t.Helper()
	path, database, binding, _ := prepareReplicatedTestRoot(t, name, false)
	identity := requireReplicatedShardStoreBind(t, database, binding, "docs")
	return path, database, identity
}

// corruptReplicatedApplyTableForTest injects a deliberately invalid
// logical image through the owning checkpoint group's same-applied transition.
// Keeping this seam in test code preserves the production direct-write fence.
func corruptReplicatedApplyTableForTest(
	t *testing.T,
	database *Database,
	identity ReplicatedShardStoreIdentity,
	limits durable.TxnLimits,
	name string,
	mutate func(*durable.WriteBatch) error,
) {
	t.Helper()
	core := database.connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	table := core.tables.get(identity.UserTable)
	if core.checkpointGroup == nil || core.getReplicatedApplyTable() == nil ||
		table == nil || table.collection == nil {
		t.Fatal("replicated apply checkpoint group is unavailable")
	}
	members, err := replicatedApplyCheckpointMembers(identity, core)
	if err != nil || !core.checkpointGroup.Owns(members) {
		t.Fatalf("replicated apply checkpoint group has unexpected membership: %v", err)
	}
	if err := core.checkpointGroup.Update(
		core.checkpointGroup.AppliedIndex(), members, limits,
		func(batch *durable.DatabaseBatch) error {
			collection, err := batch.Table(name)
			if err != nil {
				return err
			}
			return mutate(collection)
		},
	); err != nil {
		t.Fatalf("inject replicated apply corruption into %q: %v", name, err)
	}
}

func testReplicatedApplyCommand(
	identity ReplicatedShardStoreIdentity,
	clientEpoch uint64,
	sequence uint64,
	mutations ...replication.Mutation,
) []byte {
	command := testReplicatedApplyCommandValue(identity, clientEpoch, sequence, mutations)
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		panic(err)
	}
	return encoded
}

func testReplicatedApplyCommandValue(
	identity ReplicatedShardStoreIdentity,
	clientEpoch, sequence uint64,
	mutations []replication.Mutation,
) replication.Command {
	fingerprint := sha256.Sum256([]byte{byte(sequence), 0x4a})
	binding := identity.Binding
	return replication.Command{
		ClusterID:             replication.ID128(binding.ClusterID),
		ClusterIncarnation:    replication.ID128(binding.ClusterIncarnation),
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration:   binding.AllocationGeneration,
		ShardIncarnation:       replication.ID128(binding.ShardIncarnation),
		GroupID:                replication.ID128(binding.GroupID),
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: binding.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        binding.Authority.ProtectionEpoch,
		OwnershipEpoch:         binding.Authority.OwnershipEpoch,
		SchemaGeneration:       binding.Authority.SchemaGeneration,
		RoutingVersion:         binding.Authority.RoutingVersion,
		RouteGeneration:        binding.Authority.RouteGeneration,
		Tenant:                 []byte("tenant"), ClientID: replication.ID128{9},
		ClientEpoch: clientEpoch, ClientSequence: sequence, Fingerprint: fingerprint,
		Batches: []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}},
	}
}

func testReplicatedApplySessionOpen(identity ReplicatedShardStoreIdentity) []byte {
	encoded, err := replication.AppendCommand(nil, testReplicatedApplySessionOpenValue(identity))
	if err != nil {
		panic(err)
	}
	return encoded
}

func testReplicatedApplySessionOpenValue(identity ReplicatedShardStoreIdentity) replication.Command {
	command := testReplicatedApplyCommandValue(identity, 0, 1, nil)
	command.Kind = replication.CommandSessionOpen
	command.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	command.Fingerprint = sha256.Sum256([]byte("driver/test-session-open"))
	command.Batches = nil
	return command
}

func applyReplicatedApplySessionOpen(
	t testing.TB,
	claim *ReplicatedApply,
	identity ReplicatedShardStoreIdentity,
	index uint64,
) uint64 {
	t.Helper()
	return applyReplicatedApplySessionOpenCommand(t, claim, testReplicatedApplySessionOpen(identity), index)
}

func applyReplicatedApplySessionOpenCommand(t testing.TB, claim *ReplicatedApply, command []byte, index uint64) uint64 {
	t.Helper()
	if err := claim.AdmitCommand(command); err != nil {
		t.Fatalf("AdmitCommand session open at %d: %v", index, err)
	}
	publication, err := claim.ApplyNormal(testReplicatedApplyMeta(index), command)
	if err != nil || publication.Applied != index {
		t.Fatalf("ApplyNormal session open at %d = %+v, %v", index, publication, err)
	}
	lookup, err := claim.LookupCompletion(command)
	if err != nil {
		t.Fatalf("LookupCompletion session open at %d: %v", index, err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || completion.ResultCode != replicatedstate.ResultSessionOpened ||
		completion.ClientEpoch != index || completion.ClientSequence != 1 ||
		completion.AppliedSequence != index {
		t.Fatalf("session open completion at %d = %+v, %v", index, completion, err)
	}
	return completion.ClientEpoch
}

func testReplicatedApplyMeta(index uint64) raftmodel.ApplyMeta {
	return raftmodel.ApplyMeta{Index: index, Term: 2, Type: pb.EntryNormal}
}

func testReplicatedApplyKey(t testing.TB, database *Database, document []byte) []byte {
	t.Helper()
	core := database.connector.db
	core.mu.RLock()
	table := core.tables.get("docs")
	key, err := documentKey(document, table.meta.PrimaryKey, table.primary, table.collection.MaxKeyBytes())
	core.mu.RUnlock()
	if err != nil {
		t.Fatalf("documentKey(%s): %v", document, err)
	}
	return []byte(key)
}

func TestReplicatedApplyUsesReplayBackedCheckpointGroup(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "checkpoint-group")
	bootstrap := testReplicatedApplyBootstrap()
	claim, _, err := database.OpenReplicatedApply(
		base, bootstrap, testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	// The machine certifies its first state: a restart qualifies the log
	// against an initialized durable cut, and no read does that for it.
	if claim.Applied() != 1 || claim.CheckpointAppliedIndex() != 1 {
		t.Fatalf("bootstrap cuts = applied %d checkpoint %d",
			claim.Applied(), claim.CheckpointAppliedIndex())
	}
	core := database.connector.db
	core.mu.RLock()
	group := core.checkpointGroup
	system := core.getReplicatedApplyTable()
	user := core.tables.get(base.UserTable).collection
	capture := core.getReplicatedCaptureTable()
	core.mu.RUnlock()
	if group == nil {
		t.Fatal("replicated apply did not attach a checkpoint group")
	}
	if capture != nil {
		t.Fatal("fresh replicated apply eagerly materialized capture table")
	}
	members := []durable.NamedTable{
		{Name: replicatedstate.SystemTableName, Table: system},
		{Name: base.UserTable, Table: user},
	}
	if !group.Owns(members) {
		t.Fatal("replicated apply checkpoint group has unexpected membership")
	}
	bootstrapStats := group.Stats()
	if !group.IsWALBacked() {
		t.Fatal("replicated apply checkpoint group is not WAL-backed")
	}
	if bootstrapStats.Updates != 1 ||
		bootstrapStats.BarrierSyncs != 1 ||
		bootstrapStats.JournalSyncs != 0 ||
		bootstrapStats.PhysicalCheckpoints != 1 ||
		bootstrapStats.CertificateSyncs != 1 || bootstrapStats.MarkerSyncs != 0 {
		t.Fatalf("bootstrap certification sync stats = %+v", bootstrapStats)
	}
	if _, err := user.Put([]byte("direct"), []byte(`{"id":"direct"}`)); !errors.Is(err, durable.ErrCheckpointGroupOwned) {
		t.Fatalf("direct replicated user Put = %v", err)
	}
	// Every apply after the first state is device-silent until a checkpoint.
	applyReplicatedApplySessionOpen(t, claim, base, 2)
	stats := group.Stats()
	if claim.Applied() != 2 || claim.CheckpointAppliedIndex() != 1 ||
		stats.Updates != 2 ||
		stats.BarrierSyncs != bootstrapStats.BarrierSyncs ||
		stats.JournalSyncs != bootstrapStats.JournalSyncs ||
		stats.PhysicalCheckpoints != bootstrapStats.PhysicalCheckpoints ||
		stats.CertificateSyncs != bootstrapStats.CertificateSyncs ||
		stats.MarkerSyncs != 0 {
		t.Fatalf("apply sync stats = %+v after bootstrap %+v", stats, bootstrapStats)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if claim.CheckpointAppliedIndex() != 2 {
		t.Fatalf("checkpoint cut = %d", claim.CheckpointAppliedIndex())
	}
	stats = group.Stats()
	if stats.CertificateSyncs != bootstrapStats.CertificateSyncs+1 ||
		stats.BarrierSyncs <= bootstrapStats.BarrierSyncs ||
		stats.MarkerSyncs != 0 {
		t.Fatalf("checkpoint sync stats = %+v after bootstrap %+v", stats, bootstrapStats)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	reacquired, _, err := database.OpenReplicatedApply(
		base, bootstrap, testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatalf("reacquire checkpoint-owned apply: %v", err)
	}
	if reacquired.Applied() != 2 || reacquired.CheckpointAppliedIndex() != 2 {
		t.Fatalf("reacquired cuts = applied %d checkpoint %d",
			reacquired.Applied(), reacquired.CheckpointAppliedIndex())
	}
	if err := reacquired.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyAuthenticatesAndMaintainsNativeExactIndexes(t *testing.T) {
	path, database, binding, _ := prepareReplicatedTestRoot(t, "native-exact-index", false)
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, `CREATE INDEX by_email ON docs (email)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	base := requireReplicatedShardStoreBind(t, database, binding, "docs")
	bootstrap := testReplicatedApplyBootstrap()
	options := testReplicatedApplyOptions()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)

	document := []byte(`{"id":"indexed","email":"a"}`)
	key := testReplicatedApplyKey(t, database, document)
	command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: document,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
		t.Fatal(err)
	}
	core := database.connector.db
	core.mu.RLock()
	group := core.checkpointGroup
	core.mu.RUnlock()
	if group == nil {
		t.Fatal("native exact index apply has no checkpoint group")
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	probe := func(raw []byte) [][]byte {
		t.Helper()
		core.mu.RLock()
		collection := core.tables.get(base.UserTable).collection
		core.mu.RUnlock()
		snapshot, err := collection.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := snapshot.Close(); err != nil {
				t.Fatal(err)
			}
		}()
		var entries [1]vibejson.IndexEntry
		needle, err := vibejson.BuildIndex(raw, entries[:])
		if err != nil {
			t.Fatal(err)
		}
		masks, err := snapshot.AppendIndexMasks(nil, "by_email", needle)
		if err != nil {
			t.Fatal(err)
		}
		var keys [][]byte
		if err := snapshot.RangeMasksRaw(masks, func(indexedKey, _ []byte) error {
			keys = append(keys, bytes.Clone(indexedKey))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return keys
	}
	if keys := probe([]byte(`"a"`)); len(keys) != 1 || !bytes.Equal(keys[0], key) {
		t.Fatalf("native exact index keys = %q, want %q", keys, key)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if err != nil || !reopenedIdentity.Equal(identity) || reopenedClaim.Applied() != 3 {
		t.Fatalf("indexed replicated reopen = %+v, %v", reopenedIdentity, err)
	}
	if err := reopenedClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func testReplicatedGlobalIndexKey(t *testing.T, relation ReplicatedShardRelationIdentity, value string) []byte {
	t.Helper()
	key, err := distribution.CurrentTupleCodec.AppendTuple(nil, []distribution.Scalar{distribution.NewString(value)})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := relation.GlobalIndexStorageKeyPoint(key); !ok {
		t.Fatalf("fixture global key is invalid for retained relation: %x", key)
	}
	return key
}

func TestReplicatedGlobalIndexFixtureKeyPreflight(t *testing.T) {
	relation := ReplicatedShardRelationIdentity{
		Relation: 2, Kind: ReplicatedShardRelationGlobalIndex,
		IndexID: 41, Incarnation: 7, LocatorCount: 1, Unique: true,
		KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		BucketBits: distribution.DefaultVirtualBucketBits,
	}
	validator := replicatedGlobalIndexMutationValidator{
		relation: relation, placement: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	for _, value := range []string{"a", "restore@example"} {
		key := testReplicatedGlobalIndexKey(t, relation, value)
		if got := validator.ValidatePut(key, nil); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("canonical key %x rejected: %v", key, got)
		}
	}
	if got := validator.ValidatePut([]byte{0x91, 0x01, 'a'}, nil); got != replicatedstate.MutationValidationInvalid {
		t.Fatalf("obsolete handwritten key accepted: %v", got)
	}
}

func TestReplicatedApplyServesAuthenticatedBaseAndGlobalRelationBundle(t *testing.T) {
	path, database, binding, _ := prepareReplicatedTestRoot(t, "global-relation-bundle", false)
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`CREATE INDEX by_email ON docs (email)`,
		`CREATE TABLE email_claims (PRIMARY KEY (key))`,
	} {
		if err := testRuntimeExec(session, statement, nil); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := database.BindReplicatedShardStoreBundle(
		binding, "docs", []ReplicatedGlobalIndexRelation{{
			Relation: 2, Table: "email_claims", IndexID: 41,
			Incarnation: 7, LocatorCount: 1, Unique: true,
			KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    distribution.DefaultVirtualBucketBits,
		}},
	)
	rejectReplicatedStrictAllocationUnsupported(t, database, base, err)
	if err != nil {
		t.Fatal(err)
	}
	if base.RelationCount != 2 ||
		base.RelationSchemaGeneration != binding.Authority.SchemaGeneration ||
		base.RelationManifestDigest == ([sha256.Size]byte{}) ||
		base.Relations[0].Kind != ReplicatedShardRelationJSON ||
		base.Relations[0].LocalIndexDigest == ([sha256.Size]byte{}) ||
		base.Relations[1].Kind != ReplicatedShardRelationGlobalIndex ||
		base.Relations[1].IndexID != 41 || base.Relations[1].Incarnation != 7 {
		t.Fatalf("bundle identity = %+v", base)
	}
	bootstrap := testReplicatedApplyBootstrap()
	options := testReplicatedApplyOptions()
	claim, applyIdentity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	capture, err := claim.BeginRangeSplitCapture(bindReplicatedApplyCapturePartitioner(
		t, claim, base, replicatedApplyCapturePartitioner(t, base),
	))
	if err != nil || capture.Head() != 2 {
		t.Fatalf("bundle capture head=%d err=%v", capture.Head(), err)
	}
	document := []byte(`{"email":"a","id":"doc-1"}`)
	baseKey := testReplicatedApplyKey(t, database, document)
	globalKey := testReplicatedGlobalIndexKey(t, base.Relations[1], "a")
	locator := []byte(`["doc-1"]`)
	commandValue := testReplicatedApplyCommandValue(base, epoch, 2, nil)
	commandValue.Fingerprint = sha256.Sum256([]byte("sql-global-relation-bundle-put"))
	commandValue.Batches = []replication.RelationMutationBatch{
		{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: baseKey, Value: document,
		}}},
		{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: globalKey, Value: locator,
		}}},
	}
	command, err := replication.AppendCommand(nil, commandValue)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
		t.Fatal(err)
	}
	if got := completionResultCode(t, claim, command); got != replicatedstate.ResultApplied {
		t.Fatalf("bundle result = %d", got)
	}
	if capture.Head() != 3 {
		t.Fatalf("bundle capture mutation head=%d", capture.Head())
	}
	core := database.connector.db
	core.mu.RLock()
	baseTable := core.tables.get("docs").collection
	globalTable := core.tables.get("email_claims").collection
	systemTable := core.getReplicatedApplyTable()
	captureTable := core.getReplicatedCaptureTable()
	group := core.checkpointGroup
	core.mu.RUnlock()
	if group == nil || !group.Owns([]durable.NamedTable{
		{Name: replicatedstate.SystemTableName, Table: systemTable},
		{Name: "docs", Table: baseTable},
		{Name: "email_claims", Table: globalTable},
		{Name: replicatedstate.TransitionCaptureTableName, Table: captureTable},
	}) {
		t.Fatal("bundle was not activated as one checkpoint group")
	}
	if value, found, err := baseTable.AppendRaw(nil, baseKey); err != nil || !found ||
		!bytes.Equal(value, document) {
		t.Fatalf("base value = %q,%v,%v", value, found, err)
	}
	if value, found, err := globalTable.AppendRaw(nil, globalKey); err != nil || !found ||
		!bytes.Equal(value, locator) {
		t.Fatalf("global value = %q,%v,%v", value, found, err)
	}
	splitPlan := [sha256.Size]byte{1}
	placementCut, err := claim.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	firstPlacementState := placementCut.State().RelationPlacementDigest
	firstPlacementProof, proofErr := placementCut.GlobalIndexPlacementProof(
		2, options.Placement.Range, splitPlan,
	)
	badRange := options.Placement.Range
	badRange.Start[7]++
	_, badRangeErr := placementCut.GlobalIndexPlacementProof(2, badRange, splitPlan)
	_, zeroPlanErr := placementCut.GlobalIndexPlacementProof(
		2, options.Placement.Range, [sha256.Size]byte{},
	)
	placementCloseErr := placementCut.Close()
	if proofErr != nil || firstPlacementState == ([sha256.Size]byte{}) ||
		firstPlacementProof == ([sha256.Size]byte{}) || badRangeErr == nil ||
		zeroPlanErr == nil || placementCloseErr != nil {
		t.Fatalf(
			"global placement proof=%x state=%x proofErr=%v badRange=%v zeroPlan=%v close=%v",
			firstPlacementProof, firstPlacementState, proofErr, badRangeErr, zeroPlanErr,
			placementCloseErr,
		)
	}

	conflictDocument := []byte(`{"email":"a","id":"doc-2"}`)
	conflictKey := testReplicatedApplyKey(t, database, conflictDocument)
	conflictValue := testReplicatedApplyCommandValue(base, epoch, 3, nil)
	conflictValue.Fingerprint = sha256.Sum256([]byte("sql-global-relation-bundle-conflict"))
	conflictValue.Batches = []replication.RelationMutationBatch{
		{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: conflictKey, Value: conflictDocument,
		}}},
		{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: globalKey,
			Value: []byte(`["doc-2"]`),
		}}},
	}
	conflict, err := replication.AppendCommand(nil, conflictValue)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(4), conflict); err != nil {
		t.Fatal(err)
	}
	if got := completionResultCode(t, claim, conflict); got != replicatedstate.ResultUniqueIndexViolation {
		t.Fatalf("conflict result = %d", got)
	}
	conflictCut, err := claim.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	secondPlacementState := conflictCut.State().RelationPlacementDigest
	secondPlacementProof, proofErr := conflictCut.GlobalIndexPlacementProof(
		2, options.Placement.Range, splitPlan,
	)
	conflictCloseErr := conflictCut.Close()
	if proofErr != nil || conflictCloseErr != nil ||
		secondPlacementState != firstPlacementState ||
		secondPlacementProof == firstPlacementProof {
		t.Fatalf(
			"conflict placement proof=%x state=%x proofErr=%v close=%v",
			secondPlacementProof, secondPlacementState, proofErr, conflictCloseErr,
		)
	}
	if _, found, err := baseTable.AppendRaw(nil, conflictKey); err != nil || found {
		t.Fatalf("conflicting base row escaped atomic bundle: found=%v err=%v", found, err)
	}
	cut, err := claim.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	streamedManifest, writeErr := replicatedstate.WriteSnapshotArtifact(
		io.Discard, cut, replicatedstate.SnapshotArtifactOptions{},
	)
	closeErr := cut.Close()
	if writeErr != nil || closeErr != nil || !streamedManifest.Bundle ||
		len(streamedManifest.Relations) != 2 || streamedManifest.Relations[0].Rows != 1 ||
		streamedManifest.Relations[1].Rows != 1 || streamedManifest.CaptureRows == 0 {
		t.Fatalf("streamed bundle manifest=%+v write=%v close=%v",
			streamedManifest, writeErr, closeErr)
	}
	preparation, err := claim.CaptureWALBase(WALBaseCaptureOptions{
		Workspace: walBaseWorkspace(),
	})
	if err != nil || preparation == nil {
		t.Fatalf("bundle WAL base = %p,%v", preparation, err)
	}
	walCertificate, err := replicatedstate.OpenSnapshotBase(preparation.snapshotBase)
	if err != nil || !walCertificate.Manifest.Bundle ||
		len(walCertificate.Manifest.Relations) != 2 ||
		walCertificate.Manifest.Digest != streamedManifest.Digest {
		t.Fatalf("bundle WAL certificate=%+v err=%v", walCertificate.Manifest, err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	snapshotBase, bundleManifest, err := claim.BuildBundleSnapshotBase()
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(snapshotBase)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := replicatedstate.BuildSnapshotBase(certificate.Manifest, bootstrap)
	if err != nil || !proto.Equal(reencoded, snapshotBase) {
		t.Fatalf("active-capture bundle re-encode differs: %v", err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*replicatedstate.SnapshotArtifactManifest)
	}{
		{"missing", func(m *replicatedstate.SnapshotArtifactManifest) {
			m.CaptureRows = 0
			m.CaptureImageDigest = [sha256.Size]byte{}
		}},
		{"mismatched_rows", func(m *replicatedstate.SnapshotArtifactManifest) {
			m.CaptureRows++
		}},
		{"forged_digest", func(m *replicatedstate.SnapshotArtifactManifest) {
			m.CaptureImageDigest[0] ^= 1
		}},
	} {
		t.Run("bundle_capture_proof_"+test.name, func(t *testing.T) {
			candidate := bundleManifest
			test.mutate(&candidate)
			if _, err := replicatedstate.BuildSnapshotBase(candidate, bootstrap); err == nil {
				t.Fatal("modified capture proof retained the manifest certificate")
			}
		})
	}
	capacity, err := claim.CapacityQualificationProfile()
	if err != nil {
		t.Fatal(err)
	}
	if group.CheckpointAppliedIndex() != 4 || !bundleManifest.Bundle ||
		bundleManifest.State.Applied != 4 || len(bundleManifest.Relations) != 2 ||
		bundleManifest.Relations[0].Rows != 1 || bundleManifest.Relations[1].Rows != 1 ||
		bundleManifest.CaptureRows == 0 ||
		bundleManifest.CaptureImageDigest == ([sha256.Size]byte{}) ||
		certificate.Manifest.Digest != bundleManifest.Digest ||
		certificate.Manifest.RelationManifestDigest != bundleManifest.RelationManifestDigest ||
		capacity.RelationManifestDigest != bundleManifest.RelationManifestDigest ||
		capacity.Binding.Authority.SchemaGeneration != base.RelationSchemaGeneration {
		t.Fatalf("bundle checkpoint/certificate cut = group=%d manifest=%+v cert=%+v",
			group.CheckpointAppliedIndex(), bundleManifest, certificate.Manifest)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenReplicatedShardStoreWithApply(path, base, applyIdentity)
	if err != nil {
		t.Fatal(err)
	}
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if err != nil || !reopenedIdentity.Equal(applyIdentity) || reopenedClaim.Applied() != 4 {
		t.Fatalf("bundle reopen = %+v,%v", reopenedIdentity, err)
	}
	reopenedCore := reopened.connector.db
	reopenedCore.mu.RLock()
	reopenedBase := reopenedCore.tables.get("docs").collection
	reopenedGlobal := reopenedCore.tables.get("email_claims").collection
	reopenedGroup := reopenedCore.checkpointGroup
	reopenedCore.mu.RUnlock()
	if value, found, readErr := reopenedBase.AppendRaw(nil, baseKey); readErr != nil ||
		!found || !bytes.Equal(value, document) {
		t.Fatalf("reopened base value = %q,%v,%v", value, found, readErr)
	}
	if value, found, readErr := reopenedGlobal.AppendRaw(nil, globalKey); readErr != nil ||
		!found || !bytes.Equal(value, locator) {
		t.Fatalf("reopened global value = %q,%v,%v", value, found, readErr)
	}
	if reopenedGroup == nil || reopenedGroup.CheckpointAppliedIndex() != 4 {
		t.Fatalf("reopened checkpoint cut = %v", reopenedGroup)
	}
	reopenedCut, err := reopenedClaim.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	reopenedProof, proofErr := reopenedCut.GlobalIndexPlacementProof(
		2, options.Placement.Range, splitPlan,
	)
	reopenedCloseErr := reopenedCut.Close()
	if proofErr != nil || reopenedCloseErr != nil || reopenedProof != secondPlacementProof {
		t.Fatalf(
			"reopened placement proof=%x want=%x proofErr=%v close=%v",
			reopenedProof, secondPlacementProof, proofErr, reopenedCloseErr,
		)
	}
	recoveredCapture, err := reopenedClaim.BeginRangeSplitCapture(bindReplicatedApplyCapturePartitioner(
		t, reopenedClaim, base, replicatedApplyCapturePartitioner(t, base),
	))
	if err != nil || recoveredCapture.Head() != 4 {
		t.Fatalf("reopened bundle capture head=%d err=%v", recoveredCapture.Head(), err)
	}
	if err := reopenedClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if _, found, readErr := reopenedGlobal.AppendRaw(nil, []byte(globalIndexMarkerKey)); readErr != nil || found {
		t.Fatalf("replicated global relation retained standalone marker: found=%v err=%v",
			found, readErr)
	}
	reader, err := reopened.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var locators [][]byte
	collect := func(value []byte) error {
		locators = append(locators, bytes.Clone(value))
		return nil
	}
	if err := reader.LookupGlobalIndex(
		context.Background(), "email_claims", 41, 7, globalKey, 1, true,
		8, 1024, collect,
	); err != nil || len(locators) != 1 || !bytes.Equal(locators[0], locator) {
		t.Fatalf("replicated global lookup = %q,%v", locators, err)
	}
	if err := reader.LookupGlobalIndex(
		context.Background(), "email_claims", 41, 8, globalKey, 1, true,
		8, 1024, collect,
	); !errors.Is(err, ErrGlobalIndexFence) {
		t.Fatalf("replicated global stale-incarnation lookup = %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

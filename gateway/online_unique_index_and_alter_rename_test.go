package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func setupOnlineUniqueIndexTestCluster(
	t *testing.T,
	extraBaseDocs []struct {
		shard int
		key   string
		doc   string
	},
) (*e2eCluster, *CatalogHolder, *Executor) {
	t.Helper()
	c := newE2ECluster(t)
	seedClient := NewClient(plainDial(c.dialer.servers))
	defer seedClient.Close()

	// Make column n nullable on every base shard so tests can exercise SQL
	// standard multiple-NULL semantics in the unique global index.
	for i := range c.shards {
		shard := c.shards[i]
		_, err := seedClient.Do(context.Background(), shard.address, &shardservice.ShardRequest{
			SQL:          `ALTER TABLE messages ALTER COLUMN n DROP NOT NULL`,
			Distribution: c.dist, Shard: shard.id,
			AllocationGeneration: shard.allocationGeneration,
			RoutingVersion:       c.man.Version(), OwnershipEpoch: shard.epoch,
			ExecutionMode: shardservice.ExecutionReadWrite,
		})
		if err != nil {
			t.Fatalf("drop NOT NULL on shard %s: %v", shard.id, err)
		}
	}

	// Seed any extra documents (for example NULL keys or duplicate values)
	// directly onto the chosen base shards before Stage 1 begins.
	for _, extra := range extraBaseDocs {
		shard := c.shards[extra.shard]
		_, err := seedClient.Do(context.Background(), shard.address, &shardservice.ShardRequest{
			SQL:          `INSERT INTO messages VALUES (?)`,
			Params:       []shardservice.Param{shardservice.DocumentParam(extra.doc)},
			Distribution: c.dist, Shard: shard.id,
			AllocationGeneration: shard.allocationGeneration,
			RoutingVersion:       c.man.Version(), OwnershipEpoch: shard.epoch,
			ExecutionMode: shardservice.ExecutionReadWrite,
		})
		if err != nil {
			t.Fatalf("seed extra doc %s on shard %s: %v", extra.doc, shard.id, err)
		}
	}

	const indexDistribution = distribution.DistributionName("messages_by_n")
	const indexVersion = distribution.RoutingVersion(1)
	type indexShard struct {
		id                   distribution.ShardID
		allocationGeneration distribution.ShardAllocationGeneration
		epoch                distribution.OwnershipEpoch
		endpoint             distribution.EndpointID
		address              string
		kr                   distribution.KeyRange
	}
	indexShards := []indexShard{
		{id: "i0", allocationGeneration: 101, epoch: 31, endpoint: "ep-i0", address: "index-i0", kr: e2eRange(0, false, 0x80)},
		{id: "i1", allocationGeneration: 102, epoch: 32, endpoint: "ep-i1", address: "index-i1", kr: e2eRange(0x80, true, 0)},
	}
	manifestShards := make([]distribution.Shard, len(indexShards))
	for i := range indexShards {
		shard := &indexShards[i]
		ownership := shardservice.Ownership{
			Distribution: indexDistribution, Shard: shard.id,
			AllocationGeneration: shard.allocationGeneration, Epoch: shard.epoch,
			RoutingVersion: indexVersion,
		}
		database := initializeTestShardStore(
			t, filepath.Join(t.TempDir(), string(shard.id)+".vdb"), ownership,
		)
		server, err := shardservice.NewServer(database, ownership, shardservice.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		c.dialer.mu.Lock()
		c.dialer.servers[shard.address] = server
		c.dialer.mu.Unlock()
		manifestShards[i] = distribution.Shard{
			ID: shard.id, AllocationGeneration: shard.allocationGeneration,
			Range: shard.kr, Leaders: []distribution.EndpointID{shard.endpoint},
			Epoch: shard.epoch,
		}
	}
	indexManifest, err := distribution.NewManifest(indexDistribution, indexVersion, manifestShards)
	if err != nil {
		t.Fatal(err)
	}
	for i := range indexShards {
		shard := &indexShards[i]
		_, err := seedClient.Do(context.Background(), shard.address, &shardservice.ShardRequest{
			SQL:          `CREATE TABLE messages_by_n (PRIMARY KEY (id))`,
			Distribution: indexDistribution, Shard: shard.id,
			AllocationGeneration: shard.allocationGeneration,
			RoutingVersion:       indexVersion, OwnershipEpoch: shard.epoch,
			ExecutionMode: shardservice.ExecutionReadWrite,
		})
		if err != nil {
			t.Fatalf("create index relation on %s: %v", shard.id, err)
		}
	}

	endpoints := make(map[distribution.EndpointID]string, len(c.shards)+len(indexShards))
	for i := range c.shards {
		endpoints[c.shards[i].endpoint] = c.shards[i].address
	}
	for i := range indexShards {
		endpoints[indexShards[i].endpoint] = indexShards[i].address
	}
	clusterConfig := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: c.dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: indexDistribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "messages", Distribution: c.dist, Columns: []string{"/tenant_id"}},
			{Table: "messages_by_n", Distribution: indexDistribution, Columns: []string{"/n"}},
		},
		Manifests: []*distribution.Manifest{c.man, indexManifest},
	}
	descriptor := IndexDescriptor{
		IndexID: 91, Incarnation: 1, Table: "messages", Name: "by_n",
		Relation: "messages_by_n", Paths: []string{"/n"},
		LocatorPaths: []string{"/tenant_id"},
		PrimaryPaths: []string{"/tenant_id"},
		Flags:        IndexGlobal | IndexUnique | IndexOrdered,
		Lifecycle:    IndexBuilding,
	}
	snapshot, err := NewSnapshotWithIndexes(clusterConfig, endpoints, 2, []IndexDescriptor{descriptor})
	if err != nil {
		t.Fatal(err)
	}
	holder := NewCatalogHolder(snapshot)
	executor := NewExecutor(c.client, holder, Options{})
	return c, holder, executor
}

func TestOnlineCreateUniqueIndexPopulatedTableDistinctAndNulls(t *testing.T) {
	// Pre-populate cluster with distinct values across all 4 base shards PLUS
	// two pre-existing rows with NULL / omitted indexed column n.
	c := newE2ECluster(t)
	nullKey1 := c.freshKeysForShard(t, c.shards[0].id, 1)[0]
	nullKey2 := c.freshKeysForShard(t, c.shards[2].id, 1)[0]
	c, holder, executor := setupOnlineUniqueIndexTestCluster(t, []struct {
		shard int
		key   string
		doc   string
	}{
		{shard: 0, key: nullKey1, doc: `{"tenant_id":"` + nullKey1 + `","n":null}`},
		{shard: 2, key: nullKey2, doc: `{"tenant_id":"` + nullKey2 + `"}`},
	})

	// Stage 1 is active (IndexBuilding): concurrent foreground writes maintain
	// the unique index and allow multiple NULLs before backfill starts.
	shard1Fresh := c.freshKeysForShard(t, c.shards[1].id, 2)
	concurrentKey := shard1Fresh[0]
	anotherNullKey := shard1Fresh[1]
	if _, err := executor.Exec(context.Background(), Query{
		SQL: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`,
		Params: []shardservice.Param{
			shardservice.StringParam(concurrentKey), shardservice.NumberParam("777"),
		},
		Class: ClassInteractive,
	}); err != nil {
		t.Fatalf("concurrent insert during IndexBuilding: %v", err)
	}
	concurrentNullKey := c.freshKeysForShard(t, c.shards[3].id, 1)[0]
	if _, err := executor.Exec(context.Background(), Query{
		SQL:    `INSERT INTO messages VALUES (?)`,
		Params: []shardservice.Param{shardservice.DocumentParam(`{"tenant_id":"` + concurrentNullKey + `","n":null}`)},
		Class:  ClassInteractive,
	}); err != nil {
		t.Fatalf("concurrent NULL insert during IndexBuilding: %v", err)
	}

	publish := func(_ context.Context, expected uint64, next *Snapshot) error {
		if holder.Current().Generation() != expected {
			return ErrStaleGeneration
		}
		if !holder.PublishNewer(next) {
			return ErrStaleGeneration
		}
		return nil
	}

	// Stage 2 + Stage 3: backfill succeeds across all shards (skipping NULLs)
	// and promotes by_n to IndexReady.
	if err := ExecuteOnlineUniqueIndexLifecycle(context.Background(), holder, executor, publish, "messages", "by_n"); err != nil {
		t.Fatalf("ExecuteOnlineUniqueIndexLifecycle: %v", err)
	}
	promoted, ok := holder.Current().Indexes("messages").Lookup("by_n")
	if !ok || promoted.Lifecycle != IndexReady {
		t.Fatalf("post-lifecycle index = %+v ok=%t, want IndexReady", promoted, ok)
	}

	// Historical pre-existing row is readable via the IndexReady unique index.
	res, err := executor.Query(context.Background(), Query{
		SQL:    `SELECT tenant_id, n FROM messages WHERE n = ?`,
		Params: []shardservice.Param{shardservice.NumberParam("1")},
		Class:  ClassInteractive,
	})
	if err != nil || res.Rows.Len() != 1 || string(shardtest.JSONRow(&res.Rows, 0)[0].Bytes) != `"`+c.shards[0].keys[0]+`"` {
		t.Fatalf("historical indexed lookup = %+v err=%v", res, err)
	}

	// Subsequent duplicate non-NULL insert is rejected (unique violation).
	dupKey := c.freshKeysForShard(t, c.shards[2].id, 1)[0]
	_, dupErr := executor.Exec(context.Background(), Query{
		SQL: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`,
		Params: []shardservice.Param{
			shardservice.StringParam(dupKey), shardservice.NumberParam("1"),
		},
		Class: ClassInteractive,
	})
	if dupErr == nil {
		t.Fatal("duplicate non-NULL insert succeeded after unique index became IndexReady")
	}

	// Subsequent NULL insert succeeds (SQL standard: multiple NULLs allowed).
	if _, err := executor.Exec(context.Background(), Query{
		SQL:    `INSERT INTO messages VALUES (?)`,
		Params: []shardservice.Param{shardservice.DocumentParam(`{"tenant_id":"` + anotherNullKey + `","n":null}`)},
		Class:  ClassInteractive,
	}); err != nil {
		t.Fatalf("post-IndexReady NULL insert failed: %v", err)
	}

	// UPDATE transitioning NULL -> non-NULL and non-NULL -> NULL works cleanly.
	if _, err := executor.Exec(context.Background(), Query{
		SQL: `UPDATE messages SET "$doc" = ? WHERE tenant_id = ?`,
		Params: []shardservice.Param{
			shardservice.DocumentParam(`{"tenant_id":"` + anotherNullKey + `","n":888}`),
			shardservice.StringParam(anotherNullKey),
		},
		Class: ClassInteractive,
	}); err != nil {
		t.Fatalf("UPDATE NULL -> non-NULL failed: %v", err)
	}
	res888, err := executor.Query(context.Background(), Query{
		SQL:    `SELECT tenant_id FROM messages WHERE n = ?`,
		Params: []shardservice.Param{shardservice.NumberParam("888")},
		Class:  ClassInteractive,
	})
	if err != nil || res888.Rows.Len() != 1 || string(shardtest.JSONRow(&res888.Rows, 0)[0].Bytes) != `"`+anotherNullKey+`"` {
		t.Fatalf("lookup after NULL -> 888 = %+v err=%v", res888, err)
	}
	if _, err := executor.Exec(context.Background(), Query{
		SQL: `UPDATE messages SET "$doc" = ? WHERE tenant_id = ?`,
		Params: []shardservice.Param{
			shardservice.DocumentParam(`{"tenant_id":"` + anotherNullKey + `","n":null}`),
			shardservice.StringParam(anotherNullKey),
		},
		Class: ClassInteractive,
	}); err != nil {
		t.Fatalf("UPDATE non-NULL -> NULL failed: %v", err)
	}
}

func TestOnlineCreateUniqueIndexPopulatedTableDuplicateAbortsCleanly(t *testing.T) {
	cases := []struct {
		name     string
		dupShard int // shard 0 = intra-shard duplicate with n=1; shard 3 = cross-shard duplicate with n=1
	}{
		{"intra-shard-duplicate", 0},
		{"cross-shard-duplicate", 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe := newE2ECluster(t)
			dupKey := probe.freshKeysForShard(t, probe.shards[tc.dupShard].id, 1)[0]
			_, holder, executor := setupOnlineUniqueIndexTestCluster(t, []struct {
				shard int
				key   string
				doc   string
			}{
				// newTestCluster already puts n=1 on shard 0; adding another row
				// with n=1 creates an existing duplicate before backfill.
				{shard: tc.dupShard, key: dupKey, doc: `{"tenant_id":"` + dupKey + `","n":1}`},
			})

			publish := func(_ context.Context, expected uint64, next *Snapshot) error {
				if holder.Current().Generation() != expected {
					return ErrStaleGeneration
				}
				if !holder.PublishNewer(next) {
					return ErrStaleGeneration
				}
				return nil
			}

			err := ExecuteOnlineUniqueIndexLifecycle(context.Background(), holder, executor, publish, "messages", "by_n")
			if err == nil {
				t.Fatal("ExecuteOnlineUniqueIndexLifecycle succeeded on populated table with duplicate keys")
			}
			var refusal *ReplicatedDataRefusalError
			if !errors.As(err, &refusal) || refusal.SQLState() != "23505" || refusal.Code != replicatedstate.ResultUniqueIndexViolation {
				t.Fatalf("duplicate backfill err = %T %v, want ReplicatedDataRefusalError(23505)", err, err)
			}
			if !errors.Is(err, sqldriver.ErrUniqueConstraint) {
				t.Fatalf("duplicate backfill err = %v, want errors.Is(sqldriver.ErrUniqueConstraint)", err)
			}

			// Stage 3a must have cleanly removed the incomplete IndexBuilding
			// descriptor and its hidden placement from the catalog.
			after := holder.Current()
			if after.Indexes("messages").Len() != 0 {
				t.Fatalf("dangling index remained after duplicate abort: count=%d", after.Indexes("messages").Len())
			}
			if _, placed := after.Placement("messages_by_n"); placed {
				t.Fatal("dangling global index placement remained after duplicate abort")
			}
			if nextID, ok := after.NextIndexID(); !ok || nextID <= 91 {
				t.Fatalf("NextIndexID after abort = %d ok=%t, want > 91", nextID, ok)
			}
		})
	}
}

// schemaDDLReplicas opens the three replica stores of one shard with
// createSQL and returns the catalog that serves them. build returns every
// replica's receipt for one formatted DDL statement.
func schemaDDLReplicas(t *testing.T, createSQL string) (*Snapshot, func(op [32]byte, sql string) []SchemaDDLReplicaBuild) {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	descriptor.Replicas[0].StoreID = [16]byte{1}
	descriptor.Replicas[1].StoreID = [16]byte{2}
	descriptor.Replicas[2].StoreID = [16]byte{3}

	type replicaHandle struct {
		dir   string
		db    *clusterdriver.Database
		base  clusterdriver.ReplicatedShardStoreIdentity
		apply *clusterdriver.ReplicatedApply
	}
	replicas := make([]replicaHandle, ServingReplicaCount)
	manifest, _ := config.Manifests[0], true
	_, shard := manifestShardOrdinal(manifest, descriptor.Shard)

	for j := range ServingReplicaCount {
		r := descriptor.Replicas[j]
		dir := t.TempDir()
		db, err := clusterdriver.InitializeShardStore(filepath.Join(dir, "schema.vdb"), clusterdriver.ShardStoreBinding{
			Distribution: descriptor.Distribution, Shard: descriptor.Shard, AllocationGeneration: descriptor.AllocationGeneration,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		sess, err := db.NewSession(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		st, err := sess.Prepare(t.Context(), createSQL)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Exec(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(st.Close(), sess.Close()); err != nil {
			t.Fatal(err)
		}
		c := descriptor.Command
		binding := clusterdriver.ReplicatedShardStoreBinding{
			ClusterID: descriptor.Group.ClusterID, ClusterIncarnation: descriptor.Group.ClusterIncarnation,
			TopologyRecoveryEpoch: descriptor.Group.TopologyRecoveryEpoch,
			Distribution:          string(descriptor.Distribution), Shard: string(descriptor.Shard),
			AllocationGeneration: uint64(descriptor.AllocationGeneration),
			ShardIncarnation:     descriptor.Group.ShardIncarnation, GroupID: descriptor.Group.GroupID,
			MemberID: r.Member, StoreID: r.StoreID,
			Authority: clusterdriver.ReplicatedAuthorityProfile{
				ActivePolicyGeneration: c.ActivePolicyGeneration, ProtectionEpoch: c.ProtectionEpoch,
				OwnershipEpoch: c.OwnershipEpoch, SchemaGeneration: c.SchemaGeneration,
				RoutingVersion: c.RoutingVersion, RouteGeneration: c.RouteGeneration,
			},
		}
		base, err := db.BindReplicatedShardStore(binding, "messages")
		if err != nil {
			t.Fatal(err)
		}
		idx, term := uint64(1), uint64(1)
		bootstrap := &pb.Snapshot{Data: []byte("uq-plan"), Metadata: &pb.SnapshotMetadata{Index: &idx, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
		apply, _, err := db.OpenReplicatedApply(base, bootstrap, clusterdriver.ReplicatedApplyOptions{
			MaxSessions: 96, RetryWindow: 8,
			TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 2048, MaxBytes: 256 << 20},
			Placement: clusterdriver.ReplicatedPlacementProfile{
				Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
				TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
				Range: shard.Range,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = apply.Close() })
		if _, err := apply.InstallSnapshot(bootstrap); err != nil {
			t.Fatal(err)
		}
		if j == 0 {
			logical, err := clusterdriver.ReplicatedRelationManifestDigest(base)
			if err != nil {
				t.Fatal(err)
			}
			manifestDigest, err := clusterdriver.ReplicatedSchemaManifest(base, clusterdriver.ReplicatedPlacementProfile{
				Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
				TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
				Range: shard.Range,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			descriptor.Command.RelationManifestDigest = manifestDigest
			descriptor.LogicalSchemaDigest = logical
			profile.LogicalSchemaDigest = logical
			profile.MaxKeyBytes = uint16(base.UserLimits.MaxKeyBytes)
			profile.MaxDocumentBytes = uint32(base.UserLimits.MaxDocumentBytes)
		}
		replicas[j] = replicaHandle{dir: dir, db: db, base: base, apply: apply}
	}

	current, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{descriptor}, []ReplicatedTableProfile{profile},
		[]ReplicatedTableDeclaration{{Table: "messages", CreateTable: createSQL}},
	)
	if err != nil {
		t.Fatal(err)
	}

	build := func(op [32]byte, sql string) []SchemaDDLReplicaBuild {
		t.Helper()
		builds := make([]SchemaDDLReplicaBuild, ServingReplicaCount)
		for j := range ServingReplicaCount {
			r := descriptor.Replicas[j]
			applied := replicas[j].apply.Applied()
			target, err := replicas[j].apply.BuildReplicatedSchemaDDLTarget(t.Context(), applied, sql)
			if err != nil {
				t.Fatalf("replica %d BuildReplicatedSchemaDDLTarget(%s): %v", j, sql, err)
			}
			builds[j] = SchemaDDLReplicaBuild{
				Node: r.Node, Member: r.Member,
				Request: schemainstall.BuildRequest{
					Operation: op, Group: descriptor.Group,
					AllocationGeneration:       descriptor.AllocationGeneration,
					FromSchemaGeneration:       descriptor.Command.SchemaGeneration,
					FromRelationManifestDigest: descriptor.Command.RelationManifestDigest,
					SourceApplied:              applied,
					SQLBytes:                   uint64(len(sql)),
					SQLDigest:                  sha256.Sum256([]byte(sql)),
				},
				Target: target,
			}
		}
		return builds
	}
	return current, build
}

func TestOnlineCreateUniqueIndexPlanLifecycleAndDropGlobalIndex(t *testing.T) {
	// Build real shard DDL receipts for Stage 1 (CREATE UNIQUE INDEX), promote
	// to IndexReady, then run DROP INDEX removing the global unique index from
	// both shard bundle and gateway catalog cleanly.
	current, build := schemaDDLReplicas(t, `CREATE TABLE messages (id TEXT PRIMARY KEY, email TEXT)`)

	// Stage 1: Format + Build shard targets + BuildReplicatedSchemaDDLPlan.
	rawCreate := `CREATE UNIQUE INDEX uq_email ON messages (email)`
	formattedCreate, uniqueName, err := FormatReplicatedSchemaDDLSQL(current, "messages", rawCreate)
	if err != nil || uniqueName != "uq_email" {
		t.Fatalf("FormatReplicatedSchemaDDLSQL = %q %q err=%v", formattedCreate, uniqueName, err)
	}
	op1 := [32]byte{0x11}
	stage1Snap, plans1, err := BuildReplicatedSchemaDDLPlan(current, op1, "messages", formattedCreate, build(op1, formattedCreate))
	if err != nil || len(plans1) != ServingReplicaCount {
		t.Fatalf("Stage 1 BuildReplicatedSchemaDDLPlan: plans=%d err=%v", len(plans1), err)
	}
	idxMeta, ok := stage1Snap.Indexes("messages").Lookup("uq_email")
	if !ok || idxMeta.Lifecycle != IndexBuilding || idxMeta.Flags != (IndexGlobal|IndexUnique|IndexOrdered) || idxMeta.Relation != "messages__uq_email" {
		t.Fatalf("Stage 1 index metadata = %+v ok=%t", idxMeta, ok)
	}
	if _, ok := stage1Snap.Placement("messages__uq_email"); !ok {
		t.Fatal("Stage 1 missing placement for messages__uq_email")
	}
	// IF NOT EXISTS on existing unique index returns noOp=true.
	noOp, err := ValidateReplicatedSchemaDDL(stage1Snap, "messages", `CREATE UNIQUE INDEX IF NOT EXISTS uq_email ON messages (email)`)
	if err != nil || !noOp {
		t.Fatalf("ValidateReplicatedSchemaDDL(IF NOT EXISTS) = noOp=%t err=%v, want true, nil", noOp, err)
	}

	// Stage 3b: Promote IndexBuilding -> IndexReady via pure catalog transition.
	readySnap, err := BuildGlobalIndexLifecycleTransition(stage1Snap, "messages", "uq_email", IndexReady)
	if err != nil {
		t.Fatalf("BuildGlobalIndexLifecycleTransition(IndexReady): %v", err)
	}
	readyMeta, ok := readySnap.Indexes("messages").Lookup("uq_email")
	if !ok || readyMeta.Lifecycle != IndexReady {
		t.Fatalf("Stage 3b index metadata = %+v ok=%t, want IndexReady", readyMeta, ok)
	}
	if readySnap.Generation() != stage1Snap.Generation()+1 {
		t.Fatalf("Stage 3b generation = %d, want %d", readySnap.Generation(), stage1Snap.Generation()+1)
	}
	if _, err := readySnap.CompileGlobalIndex("messages", "uq_email"); err != nil {
		t.Fatalf("CompileGlobalIndex on IndexReady unique index failed: %v", err)
	}

	// Stage 3a: Clean abort transition on IndexBuilding removes descriptor + placement + profile.
	abortedSnap, err := stage1Snap.BuildGlobalIndexAbortTransition("messages", "uq_email")
	if err != nil {
		t.Fatalf("BuildGlobalIndexAbortTransition: %v", err)
	}
	if abortedSnap.Indexes("messages").Len() != 0 {
		t.Fatalf("aborted snapshot still has %d indexes", abortedSnap.Indexes("messages").Len())
	}
	if _, placed := abortedSnap.Placement("messages__uq_email"); placed {
		t.Fatal("aborted snapshot still has placement for messages__uq_email")
	}
}

func TestReplicatedSQLTransactionGlobalUniqueIndexNullHandling(t *testing.T) {
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	config.Placements = append(config.Placements, distribution.TablePlacement{
		Table: "messages__uq_email", Distribution: descriptor.Distribution, Columns: []string{"/email"},
	})
	idxProfile := profile
	idxProfile.Table = "messages__uq_email"
	idxProfile.Relation = 2
	idxProfile.PrimaryKeys = []string{"/email"}
	indexes := []IndexDescriptor{{
		IndexID: 55, Incarnation: 1, Table: "messages", Name: "uq_email",
		Relation: "messages__uq_email", Paths: []string{"/email"},
		LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
		Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
	}}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 10, indexes, nil,
		[]ReplicatedShardDescriptor{descriptor},
		[]ReplicatedTableProfile{profile, idxProfile},
		[]ReplicatedTableDeclaration{{Table: "messages", CreateTable: `CREATE TABLE messages (id TEXT PRIMARY KEY, email TEXT)`}},
	)
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(nil, NewCatalogHolder(snapshot), Options{})
	prof := executor.profileFor(ClassInteractive)

	// 1. Flat INSERT with explicit NULL in unique indexed column emits 0 index mutations.
	targets, handled, err := executor.planReplicatedSQLTransaction(t.Context(), snapshot, []Query{{
		SQL:    `INSERT INTO messages (id, email) VALUES (?, NULL)`,
		Params: []shardservice.Param{shardservice.StringParam("m-null-1")},
	}}, prof)
	if err != nil || !handled || len(targets) != 1 || len(targets[0].Batches) != 1 || targets[0].Batches[0].Relation != 1 {
		t.Fatalf("INSERT explicit NULL = targets=%+v handled=%t err=%v, want only base relation 1", targets, handled, err)
	}

	// 2. Flat INSERT omitting nullable unique indexed column emits 0 index mutations.
	targets, handled, err = executor.planReplicatedSQLTransaction(t.Context(), snapshot, []Query{{
		SQL:    `INSERT INTO messages (id) VALUES (?)`,
		Params: []shardservice.Param{shardservice.StringParam("m-omit-1")},
	}}, prof)
	if err != nil || !handled || len(targets) != 1 || len(targets[0].Batches) != 1 || targets[0].Batches[0].Relation != 1 {
		t.Fatalf("INSERT omitted unique col = targets=%+v handled=%t err=%v, want only base relation 1", targets, handled, err)
	}

	// 3. Multi-row INSERT mixing NULL, non-NULL, and NULL rows emits 3 base puts and 1 unique index put.
	targets, handled, err = executor.planReplicatedSQLTransaction(t.Context(), snapshot, []Query{{
		SQL: `INSERT INTO messages (id, email) VALUES (?, NULL), (?, ?), (?, NULL)`,
		Params: []shardservice.Param{
			shardservice.StringParam("m1"),
			shardservice.StringParam("m2"), shardservice.StringParam("only@example.com"),
			shardservice.StringParam("m3"),
		},
	}}, prof)
	if err != nil || !handled || len(targets) != 1 || len(targets[0].Batches) != 2 {
		t.Fatalf("multi-row mixed NULL/non-NULL = targets=%+v handled=%t err=%v", targets, handled, err)
	}
	if len(targets[0].Batches[0].Mutations) != 3 || len(targets[0].Batches[1].Mutations) != 1 {
		t.Fatalf("batch counts = base:%d idx:%d, want 3, 1",
			len(targets[0].Batches[0].Mutations), len(targets[0].Batches[1].Mutations))
	}

	// 4. Multi-row INSERT with duplicate non-NULL unique values fails with SQLSTATE 23505.
	_, handled, err = executor.planReplicatedSQLTransaction(t.Context(), snapshot, []Query{{
		SQL: `INSERT INTO messages (id, email) VALUES (?, ?), (?, ?)`,
		Params: []shardservice.Param{
			shardservice.StringParam("m4"), shardservice.StringParam("dup@example.com"),
			shardservice.StringParam("m5"), shardservice.StringParam("dup@example.com"),
		},
	}}, prof)
	var refusal *ReplicatedDataRefusalError
	if !handled || !errors.As(err, &refusal) || refusal.SQLState() != "23505" || !errors.Is(err, sqldriver.ErrUniqueConstraint) {
		t.Fatalf("multi-row duplicate unique err = %T %v (handled=%t), want 23505", err, err, handled)
	}
}

func TestClusterAlterTableRenameConstraintAndRenameColumnPlan(t *testing.T) {
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	config.Placements = append(config.Placements,
		distribution.TablePlacement{Table: "messages__uq_email", Distribution: descriptor.Distribution, Columns: []string{"/email"}},
		distribution.TablePlacement{Table: "children", Distribution: descriptor.Distribution, Columns: []string{"/id"}},
	)
	idxProfile := profile
	idxProfile.Table = "messages__uq_email"
	idxProfile.Relation = 2
	idxProfile.PrimaryKeys = []string{"/email"}
	childProfile := profile
	childProfile.Table = "children"
	childProfile.Relation = 3
	childProfile.PrimaryKeys = []string{"/id"}

	initialCreate := `CREATE TABLE messages (id TEXT PRIMARY KEY, score INTEGER NOT NULL DEFAULT 10 CONSTRAINT chk_inline CHECK (score >= 0), email TEXT, tag TEXT, doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED, parent_id TEXT REFERENCES parents (id) ON DELETE CASCADE, CONSTRAINT chk_max CHECK (score <= 100), CONSTRAINT fk_owner FOREIGN KEY (tag) REFERENCES owners (id))`
	childCreate := `CREATE TABLE children (id TEXT PRIMARY KEY, msg_note TEXT REFERENCES messages (note))`

	indexes := []IndexDescriptor{
		{IndexID: 10, Incarnation: 1, Table: "messages", Name: "by_tag", Paths: []string{"/tag"}, Flags: IndexLocal, Lifecycle: IndexReady},
		{IndexID: 11, Incarnation: 1, Table: "messages", Name: "uq_email", Relation: "messages__uq_email", Paths: []string{"/email"}, LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"}, Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady},
	}

	makeSnap := func(t *testing.T, decl string) *Snapshot {
		t.Helper()
		snap, err := NewSnapshotWithReplicatedTableMetadata(
			config, endpoints, 10, indexes, nil,
			[]ReplicatedShardDescriptor{descriptor},
			[]ReplicatedTableProfile{profile, idxProfile, childProfile},
			[]ReplicatedTableDeclaration{
				{Table: "messages", CreateTable: decl},
				{Table: "children", CreateTable: childCreate},
			},
		)
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}

	findMessagesDecl := func(t *testing.T, decls []ReplicatedTableDeclaration) string {
		t.Helper()
		for _, d := range decls {
			if d.Table == "messages" {
				return d.CreateTable
			}
		}
		t.Fatal("messages declaration not found")
		return ""
	}

	t.Run("global-index-numeric-widening", func(t *testing.T) {
		snap := makeSnap(t, `CREATE TABLE messages (id TEXT PRIMARY KEY, email INTEGER, tag TEXT, note TEXT)`)
		const alter = "ALTER TABLE messages ALTER COLUMN email TYPE "
		if noOp, err := ValidateReplicatedSchemaDDL(snap, "messages", alter+"DOUBLE PRECISION"); err != nil || noOp {
			t.Fatalf("widen global index key: noOp=%t err=%v", noOp, err)
		}
		for _, change := range []string{"TEXT", "DOUBLE PRECISION USING email + 1", "JSONB"} {
			if _, err := ValidateReplicatedSchemaDDL(snap, "messages", alter+change); !errors.Is(err, sqldriver.ErrDependentObjects) {
				t.Fatalf("unsafe change %s: %v", change, err)
			}
		}
	})

	t.Run("rename-constraint-check-and-fk-then-drop", func(t *testing.T) {
		snap := makeSnap(t, initialCreate)
		// Missing -> 42704; duplicate -> 42710.
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME CONSTRAINT nope TO x`); !errors.Is(err, sqldriver.ErrConstraintNotFound) {
			t.Fatalf("missing constraint err = %v, want ErrConstraintNotFound", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME CONSTRAINT chk_max TO chk_inline`); !errors.Is(err, sqldriver.ErrConstraintExists) {
			t.Fatalf("duplicate constraint err = %v, want ErrConstraintExists", err)
		}

		// Rename table CHECK chk_max -> chk_upper.
		decls, noOp, err := snap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages RENAME CONSTRAINT chk_max TO chk_upper`)
		if err != nil || noOp {
			t.Fatalf("rename chk_max: noOp=%t err=%v", noOp, err)
		}
		snap = makeSnap(t, findMessagesDecl(t, decls))

		// Rename inline CHECK chk_inline -> chk_nonneg.
		decls, noOp, err = snap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages RENAME CONSTRAINT chk_inline TO chk_nonneg`)
		if err != nil || noOp {
			t.Fatalf("rename chk_inline: noOp=%t err=%v", noOp, err)
		}
		snap = makeSnap(t, findMessagesDecl(t, decls))

		// Rename inline REFERENCES FK (unified name messages_parent_id_fkey) -> fk_parent.
		decls, noOp, err = snap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages RENAME CONSTRAINT messages_parent_id_fkey TO fk_parent`)
		if err != nil || noOp {
			t.Fatalf("rename inline FK: noOp=%t err=%v", noOp, err)
		}
		snap = makeSnap(t, findMessagesDecl(t, decls))

		// Rename table-level FK fk_owner -> fk_owner_v2.
		decls, noOp, err = snap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages RENAME CONSTRAINT fk_owner TO fk_owner_v2`)
		if err != nil || noOp {
			t.Fatalf("rename table FK: noOp=%t err=%v", noOp, err)
		}
		snap = makeSnap(t, findMessagesDecl(t, decls))

		// Subsequent DROP CONSTRAINT on every renamed constraint succeeds cleanly!
		for _, dropName := range []string{"chk_upper", "chk_nonneg", "fk_parent", "fk_owner_v2"} {
			decls, noOp, err = snap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages DROP CONSTRAINT `+dropName)
			if err != nil || noOp {
				t.Fatalf("DROP CONSTRAINT %s after rename: noOp=%t err=%v", dropName, noOp, err)
			}
			snap = makeSnap(t, findMessagesDecl(t, decls))
		}
	})

	t.Run("rename-column-rewrites-metadata-and-enforces-guards", func(t *testing.T) {
		snap := makeSnap(t, `CREATE TABLE messages (id TEXT PRIMARY KEY, val INTEGER NOT NULL DEFAULT 7 CONSTRAINT chk_val CHECK (val > 0), note TEXT, email TEXT, tag TEXT, doubled INTEGER GENERATED ALWAYS AS (tag) STORED, CONSTRAINT chk_tbl CHECK (val < 1000))`)
		// Guards:
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN id TO msg_id`); err == nil {
			t.Fatal("RENAME COLUMN on PK succeeded")
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN missing TO x`); !errors.Is(err, query.ErrUndefinedColumn) {
			t.Fatalf("missing col err = %v, want ErrUndefinedColumn", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN val TO note`); !errors.Is(err, sqldriver.ErrColumnExists) {
			t.Fatalf("duplicate col err = %v, want ErrColumnExists", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN email TO mail`); !errors.Is(err, sqldriver.ErrDependentObjects) {
			t.Fatalf("global-unique-indexed col err = %v, want ErrDependentObjects", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN tag TO label`); !errors.Is(err, sqldriver.ErrDependentObjects) {
			t.Fatalf("local-indexed col err = %v, want ErrDependentObjects", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN doubled TO twice`); err == nil {
			t.Fatal("RENAME COLUMN on generated column succeeded")
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME COLUMN note TO memo`); !errors.Is(err, sqldriver.ErrDependentObjects) {
			t.Fatalf("child-FK-referenced col err = %v, want ErrDependentObjects", err)
		}

		// Valid rename of ordinary column with NOT NULL, DEFAULT, inline CHECK, and table CHECK!
		decls, noOp, err := snap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages RENAME COLUMN val TO amount`)
		if err != nil || noOp {
			t.Fatalf("RENAME COLUMN val TO amount: noOp=%t err=%v", noOp, err)
		}
		msgDecl := findMessagesDecl(t, decls)
		parsed, err := sqlast.ParseStatement(msgDecl)
		if err != nil || parsed.CreateTable == nil {
			t.Fatalf("re-parse rendered CreateTable %q: %v", msgDecl, err)
		}
		info, ok := declaredTableInfoFromDeclarations(decls, "messages", []string{"/id"})
		if !ok {
			t.Fatal("declaredTableInfoFromDeclarations failed")
		}
		foundAmount := false
		for _, col := range info.Columns {
			if col.Path == "/val" {
				t.Fatalf("old column /val still present in %q", msgDecl)
			}
			if col.Path == "/amount" {
				foundAmount = true
				if !col.Required || col.DefaultSQL != "7" {
					t.Fatalf("/amount info = %+v, want Required=true DefaultSQL=7", col)
				}
			}
		}
		if !foundAmount {
			t.Fatalf("renamed /amount missing from %q", msgDecl)
		}
		if !slices.Contains(info.Checks, "amount > 0") || !slices.Contains(info.Checks, "amount < 1000") {
			t.Fatalf("rewritten Checks = %q, want amount > 0 and amount < 1000", info.Checks)
		}
		if strings.Contains(strings.Join(info.Checks, " "), "val") {
			t.Fatalf("old column name remained in Checks: %q", info.Checks)
		}
	})
}

var _ = replication.MutationPut

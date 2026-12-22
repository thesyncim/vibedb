package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestClusterAlterTableFullParityPlanAndGuards(t *testing.T) {
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	// Add a second independent distribution for table "orders" so cross-table FK
	// RefTable rewrite across unchanged-generation distributions is exercised.
	ordersManifest, err := distribution.NewManifest("orders_dist", 1, []distribution.Shard{{
		ID:                   "o0",
		AllocationGeneration: 1,
		Epoch:                1,
		Leaders:              []distribution.EndpointID{"ord-a", "ord-b", "ord-c"},
		Range:                distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ordersDesc := descriptor
	ordersDesc.Distribution = "orders_dist"
	ordersDesc.Shard = "o0"
	ordersDesc.Group.GroupID[0] ^= 0x55
	ordersDesc.Group.ShardIncarnation[0] ^= 0x55
	ordersDesc.Command.OwnershipEpoch = 1
	ordersDesc.Command.RoutingVersion = 1
	ordersDesc.Replicas = slices.Clone(descriptor.Replicas)
	ordersDesc.Replicas[0].Endpoint = "ord-a"
	ordersDesc.Replicas[1].Endpoint = "ord-b"
	ordersDesc.Replicas[2].Endpoint = "ord-c"
	ordersDesc.Replicas[0].NativeEndpoint = "ord-native-a"
	ordersDesc.Replicas[1].NativeEndpoint = "ord-native-b"
	ordersDesc.Replicas[2].NativeEndpoint = "ord-native-c"
	ordersDesc.Replicas[0].ControlEndpoint = "ord-control-a"
	ordersDesc.Replicas[1].ControlEndpoint = "ord-control-b"
	ordersDesc.Replicas[2].ControlEndpoint = "ord-control-c"
	for k, v := range map[distribution.EndpointID]string{
		"ord-a": "127.0.0.1:21001", "ord-b": "127.0.0.1:21002", "ord-c": "127.0.0.1:21003",
		"ord-native-a": "127.0.0.1:21101", "ord-native-b": "127.0.0.1:21102", "ord-native-c": "127.0.0.1:21103",
		"ord-control-a": "127.0.0.1:21201", "ord-control-b": "127.0.0.1:21202", "ord-control-c": "127.0.0.1:21203",
	} {
		endpoints[k] = v
	}

	config.Distributions = append(config.Distributions, distribution.DistributionSpec{
		Name: "orders_dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion,
	})
	config.Manifests = append(config.Manifests, ordersManifest)
	config.Placements = append(config.Placements,
		distribution.TablePlacement{Table: "messages__uq_email", Distribution: descriptor.Distribution, Columns: []string{"/email"}},
		distribution.TablePlacement{Table: "orders", Distribution: "orders_dist", Columns: []string{"/id"}},
	)
	idxProfile := profile
	idxProfile.Table = "messages__uq_email"
	idxProfile.Relation = 2
	idxProfile.PrimaryKeys = []string{"/email"}
	ordersProfile := profile
	ordersProfile.Table = "orders"
	ordersProfile.Relation = 1
	ordersProfile.PrimaryKeys = []string{"/id"}

	indexes := []IndexDescriptor{
		{IndexID: 10, Incarnation: 1, Table: "messages", Name: "by_tag", Paths: []string{"/tag"}, Flags: IndexLocal, Lifecycle: IndexReady},
		{IndexID: 11, Incarnation: 1, Table: "messages", Name: "uq_email", Relation: "messages__uq_email", Paths: []string{"/email"}, LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"}, Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady},
	}
	stats := []TableStatistics{{
		Table:    "messages",
		Rows:     Estimate{Value: 100, Lower: 90, Upper: 120, Confidence: .95},
		RowBytes: Estimate{Value: 128, Lower: 64, Upper: 256, Confidence: .9},
	}}
	messagesCreate := `CREATE TABLE messages (id TEXT PRIMARY KEY, qty TEXT DEFAULT '5', score INTEGER NOT NULL DEFAULT 10 CONSTRAINT chk_score CHECK (score > 0), email TEXT, tag TEXT, legacy TEXT CONSTRAINT chk_leg CHECK (legacy <> ''), parent_id TEXT REFERENCES messages (id), doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED, flag BOOLEAN, ident BIGINT GENERATED ALWAYS AS IDENTITY, CONSTRAINT chk_multi CHECK (score > 0 AND tag <> 'bad'))`
	ordersCreate := `CREATE TABLE orders (id TEXT PRIMARY KEY, msg_id TEXT REFERENCES messages (id), msg_note TEXT REFERENCES messages (note_ref))`
	// Include note_ref column on messages so child FK referencing non-PK column can be guarded too.
	messagesCreate = strings.Replace(messagesCreate, ", flag BOOLEAN", ", note_ref TEXT, flag BOOLEAN", 1)

	// Attach a durable request-ledger distribution so SaveSnapshot / LoadSnapshot
	// validates the complete persistable RF3 catalog format.
	ledger, _ := testRequestLedgerCatalogSnapshot(t, 10)
	ledgerCfg := cloneConfig(ledger.config)
	ledgerCfg.Placements[0].Table = "ledger_control"
	config.Distributions = append(config.Distributions, ledgerCfg.Distributions...)
	config.Placements = append(config.Placements, ledgerCfg.Placements...)
	config.Manifests = append(config.Manifests, ledgerCfg.Manifests...)
	for k, v := range ledger.endpoints {
		endpoints[k] = v
	}
	ledgerDescs := ledger.replicatedDescriptors()
	ledgerDescs[0].Group.GroupID[0] ^= 0x80
	ledgerDescs[0].Group.ShardIncarnation[0] ^= 0x80

	snap, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 10, indexes, stats,
		append([]ReplicatedShardDescriptor{descriptor, ordersDesc}, ledgerDescs...),
		[]ReplicatedTableProfile{profile, idxProfile, ordersProfile},
		[]ReplicatedTableDeclaration{
			{Table: "messages", CreateTable: messagesCreate},
			{Table: "orders", CreateTable: ordersCreate},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("rename-table-guards-and-cross-generation-transition", func(t *testing.T) {
		// Resolve missing table: without IF EXISTS returns table name (-> 42P01), with IF EXISTS returns "".
		tbl, err := ResolveReplicatedSchemaDDLTable(snap, `ALTER TABLE missing RENAME TO other`)
		if err != nil || tbl != "missing" {
			t.Fatalf("Resolve(missing) = %q, %v", tbl, err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, tbl, `ALTER TABLE missing RENAME TO other`); !errors.Is(err, sqldriver.ErrTableNotFound) {
			t.Fatalf("Validate(missing) err = %v, want ErrTableNotFound", err)
		}
		tbl, err = ResolveReplicatedSchemaDDLTable(snap, `ALTER TABLE IF EXISTS missing RENAME TO other`)
		if err != nil || tbl != "" {
			t.Fatalf("Resolve(IF EXISTS missing) = %q, %v, want empty no-op", tbl, err)
		}
		// Collisions: self, existing table, hidden global index relation.
		for _, bad := range []string{
			`ALTER TABLE messages RENAME TO messages`,
			`ALTER TABLE messages RENAME TO orders`,
			`ALTER TABLE messages RENAME TO messages__uq_email`,
		} {
			if _, err := ValidateReplicatedSchemaDDL(snap, "messages", bad); !errors.Is(err, sqldriver.ErrTableExists) {
				t.Fatalf("%s err = %v, want ErrTableExists (42P07)", bad, err)
			}
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages RENAME TO `+replicatedstate.SystemTableName); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
			t.Fatalf("reserved table name err = %v, want ErrInvalidTableDefinition", err)
		}

		// Plan declarations + indexes for ALTER TABLE messages RENAME TO articles.
		decls, noOp, err := schemaDDLPlanDeclarations(snap, "messages", `ALTER TABLE messages RENAME TO articles`)
		if err != nil || noOp {
			t.Fatalf("schemaDDLPlanDeclarations(RENAME TO): noOp=%t err=%v", noOp, err)
		}
		nextIndexes, idxNoOp, err := schemaDDLPlanIndexes(snap, "messages", `ALTER TABLE messages RENAME TO articles`)
		if err != nil || idxNoOp {
			t.Fatalf("schemaDDLPlanIndexes(RENAME TO): noOp=%t err=%v", idxNoOp, err)
		}
		// Verify self-FK on articles AND cross-table FK on orders were rewritten to "articles".
		foundArticles, foundOrders := false, false
		for _, d := range decls {
			switch d.Table {
			case "articles":
				foundArticles = true
				if !strings.Contains(d.CreateTable, `REFERENCES "articles"`) {
					t.Fatalf("self-FK not rewritten in articles decl: %s", d.CreateTable)
				}
			case "orders":
				foundOrders = true
				if !strings.Contains(d.CreateTable, `REFERENCES "articles"`) || strings.Contains(d.CreateTable, `REFERENCES "messages"`) {
					t.Fatalf("orders FK not rewritten to articles: %s", d.CreateTable)
				}
			case "messages":
				t.Fatalf("old table 'messages' still present in declarations")
			}
		}
		if !foundArticles || !foundOrders {
			t.Fatalf("missing declarations: articles=%t orders=%t", foundArticles, foundOrders)
		}
		// Verify local index incremented Incarnation and global unique index kept Relation.
		for _, idx := range nextIndexes {
			if idx.Table != "articles" {
				t.Fatalf("index %s still references table %q, want articles", idx.Name, idx.Table)
			}
			if idx.Name == "by_tag" && idx.Incarnation != 2 {
				t.Fatalf("local index Incarnation = %d, want 2", idx.Incarnation)
			}
			if idx.Name == "uq_email" && (idx.Incarnation != 1 || idx.Relation != "messages__uq_email") {
				t.Fatalf("global index = %+v, want Incarnation=1 Relation=messages__uq_email", idx)
			}
		}

		// Construct the successor Snapshot and validate through advanceCatalogState + Save/LoadSnapshot!
		nextCfg := cloneConfig(snap.config)
		for i := range nextCfg.Placements {
			if nextCfg.Placements[i].Table == "messages" {
				nextCfg.Placements[i].Table = "articles"
			}
		}
		nextDigest := replication.Digest{0xAB}
		nextDescs := snap.replicatedDescriptors()
		nextDescs[0].Command.SchemaGeneration++
		nextDescs[0].Command.RelationManifestDigest[0] ^= 0xFF
		nextDescs[0].LogicalSchemaDigest = nextDigest
		nextProfs := snap.replicatedTableProfiles()
		for i := range nextProfs {
			if nextProfs[i].Table == "messages" {
				nextProfs[i].Table = "articles"
				nextProfs[i].SchemaGeneration++
				nextProfs[i].LogicalSchemaDigest = nextDigest
			} else if nextProfs[i].Table == "messages__uq_email" {
				nextProfs[i].SchemaGeneration++
				nextProfs[i].LogicalSchemaDigest = nextDigest
			}
		}
		nextStats := renameSchemaDDLStatistics(snap.statistics.Descriptors(), "messages", "articles")
		nextSnap, err := NewSnapshotWithReplicatedTableMetadata(
			nextCfg, snap.endpoints, snap.Generation()+1, nextIndexes, nextStats,
			nextDescs, nextProfs, decls,
		)
		if err != nil {
			t.Fatalf("NewSnapshotWithReplicatedTableMetadata(renamed): %v", err)
		}
		baseState, err := initialCatalogState(snap)
		if err != nil {
			t.Fatal(err)
		}
		advanced, err := advanceCatalogState(baseState, nextSnap)
		if err != nil {
			t.Fatalf("advanceCatalogState(RENAME TO): %v", err)
		}
		// Persist & reload catalog snapshot to prove durability across restart!
		catPath := filepath.Join(t.TempDir(), "catalog.vjson")
		if err := SaveSnapshot(catPath, advanced); err != nil {
			t.Fatalf("SaveSnapshot: %v", err)
		}
		reloaded, err := LoadSnapshot(catPath)
		if err != nil {
			t.Fatalf("LoadSnapshot: %v", err)
		}
		if _, ok := reloaded.Placement("messages"); ok {
			t.Fatal("reloaded snapshot still has placement for old name 'messages'")
		}
		if _, ok := reloaded.Placement("articles"); !ok {
			t.Fatal("reloaded snapshot missing placement for 'articles'")
		}
		if _, ok := reloaded.Indexes("articles").Lookup("uq_email"); !ok {
			t.Fatal("reloaded snapshot missing global unique index on 'articles'")
		}

		// Fail-closed: sneaking a non-FK change into unchanged-generation "orders"
		// during a rename MUST be rejected by advanceCatalogState!
		tamperedDecls := slices.Clone(decls)
		for i := range tamperedDecls {
			if tamperedDecls[i].Table == "orders" {
				tamperedDecls[i].CreateTable = `CREATE TABLE "orders" ("id" TEXT NOT NULL, "msg_id" TEXT REFERENCES "articles" ("id"), "msg_note" TEXT REFERENCES "articles" ("note_ref"), "sneaky" INTEGER, PRIMARY KEY ("id"))`
			}
		}
		tamperedSnap, err := NewSnapshotWithReplicatedTableMetadata(
			nextCfg, snap.endpoints, snap.Generation()+1, nextIndexes, nextStats,
			nextDescs, nextProfs, tamperedDecls,
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := advanceCatalogState(baseState, tamperedSnap); err == nil {
			t.Fatal("advanceCatalogState accepted non-FK mutation on unchanged-generation table during rename")
		}
	})

	t.Run("rename-table-view-and-sequence-collision-42P07", func(t *testing.T) {
		holder := NewCatalogHolder(snap)
		exec := NewExecutor(nil, holder, Options{})
		authority := serviceauthz.Authority{Generation: 1}
		authority.Node[0] = 1
		dispatched := 0
		backend := &PostgreSQLBackend{
			Executor: exec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			DDL: func(context.Context, serviceauthz.Authority, string) error {
				dispatched++
				return nil
			},
		}
		srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()
		sess := openSQLDiagnosticWireSession(t, srv)
		wireRequireOK(t, sess.query(t, `CREATE VIEW v_taken AS SELECT 1 AS n`), 'I')
		wireRequireOK(t, sess.query(t, `CREATE SEQUENCE seq_taken`), 'I')

		if code := sqlDiagnosticErrorFields(t, sess.query(t, `ALTER TABLE messages RENAME TO v_taken`))['C']; code != "42P07" {
			t.Fatalf("rename colliding with view SQLSTATE = %q, want 42P07", code)
		}
		if code := sqlDiagnosticErrorFields(t, sess.query(t, `ALTER TABLE messages RENAME TO seq_taken`))['C']; code != "42P07" {
			t.Fatalf("rename colliding with sequence SQLSTATE = %q, want 42P07", code)
		}
		if dispatched != 0 {
			t.Fatalf("colliding renames dispatched DDL %d times, want 0", dispatched)
		}
	})

	t.Run("drop-column-guards-and-single-col-check-cleanup", func(t *testing.T) {
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages DROP COLUMN missing`); !errors.Is(err, query.ErrUndefinedColumn) {
			t.Fatalf("missing col err = %v, want ErrUndefinedColumn", err)
		}
		if noOp, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages DROP COLUMN IF EXISTS missing`); err != nil || !noOp {
			t.Fatalf("IF EXISTS missing = noOp=%t err=%v, want true, nil", noOp, err)
		}
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"pk", `ALTER TABLE messages DROP COLUMN id`},
			{"local-index", `ALTER TABLE messages DROP COLUMN tag`},
			{"global-index", `ALTER TABLE messages DROP COLUMN email`},
			{"own-fk", `ALTER TABLE messages DROP COLUMN parent_id`},
			{"child-fk", `ALTER TABLE messages DROP COLUMN note_ref`},
			{"generated-dep", `ALTER TABLE messages DROP COLUMN score`},
		} {
			if _, err := ValidateReplicatedSchemaDDL(snap, "messages", tc.sql); !errors.Is(err, sqldriver.ErrDependentObjects) {
				t.Fatalf("DROP COLUMN %s err = %v, want ErrDependentObjects (2BP01)", tc.name, err)
			}
		}
		// Dropping "legacy" succeeds and drops its single-column CHECK chk_leg while keeping chk_score and chk_multi!
		decls, noOp, err := schemaDDLPlanDeclarations(snap, "messages", `ALTER TABLE messages DROP COLUMN legacy`)
		if err != nil || noOp {
			t.Fatalf("DROP COLUMN legacy: noOp=%t err=%v", noOp, err)
		}
		info, ok := declaredTableInfoFromDeclarations(decls, "messages", []string{"/id"})
		if !ok {
			t.Fatal("declaredTableInfoFromDeclarations failed")
		}
		for _, col := range info.Columns {
			if col.Path == "/legacy" {
				t.Fatal("/legacy still present after DROP COLUMN")
			}
		}
		if slices.Contains(info.Checks, "legacy <> ''") {
			t.Fatalf("single-col CHECK was not dropped: %q", info.Checks)
		}
		if !slices.Contains(info.Checks, "score > 0") {
			t.Fatalf("unrelated CHECK lost: %q", info.Checks)
		}
	})

	t.Run("default-and-not-null-guards", func(t *testing.T) {
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN nope SET DEFAULT 1`); !errors.Is(err, query.ErrUndefinedColumn) {
			t.Fatalf("SET DEFAULT missing err = %v, want ErrUndefinedColumn", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN doubled SET DEFAULT 1`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
			t.Fatalf("SET DEFAULT generated err = %v, want ErrInvalidTableDefinition (42P16)", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN doubled DROP DEFAULT`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
			t.Fatalf("DROP DEFAULT generated err = %v, want ErrInvalidTableDefinition (42P16)", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN ident SET DEFAULT 1`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
			t.Fatalf("SET DEFAULT identity err = %v, want ErrInvalidTableDefinition (42P16)", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN ident DROP DEFAULT`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
			t.Fatalf("DROP DEFAULT identity err = %v, want ErrInvalidTableDefinition (42P16)", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN score SET DEFAULT 'oops'`); !errors.Is(err, query.ErrScalarType) {
			t.Fatalf("SET DEFAULT incompatible err = %v, want ErrScalarType (42804)", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN id DROP NOT NULL`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
			t.Fatalf("DROP NOT NULL on PK err = %v, want ErrInvalidTableDefinition (42P16)", err)
		}
		if noOp, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN score SET NOT NULL`); err != nil || !noOp {
			t.Fatalf("SET NOT NULL on already NOT NULL = noOp=%t err=%v, want true, nil", noOp, err)
		}
		if noOp, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN legacy DROP NOT NULL`); err != nil || !noOp {
			t.Fatalf("DROP NOT NULL on already nullable = noOp=%t err=%v, want true, nil", noOp, err)
		}
	})

	t.Run("alter-column-type-guards-and-planning", func(t *testing.T) {
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN nope TYPE TEXT`); !errors.Is(err, query.ErrUndefinedColumn) {
			t.Fatalf("missing col TYPE err = %v, want ErrUndefinedColumn", err)
		}
		var unsupported *sqlast.FeatureNotSupportedError
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN id TYPE INTEGER`); !errors.As(err, &unsupported) {
			t.Fatalf("PK TYPE err = %v, want 0A000", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN doubled TYPE TEXT`); !errors.As(err, &unsupported) {
			t.Fatalf("generated col TYPE err = %v, want 0A000", err)
		}
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"referenced-by-generated", `ALTER TABLE messages ALTER COLUMN score TYPE TEXT`},
			{"global-unique-indexed", `ALTER TABLE messages ALTER COLUMN email TYPE INTEGER`},
			{"own-fk", `ALTER TABLE messages ALTER COLUMN parent_id TYPE INTEGER`},
			{"child-fk", `ALTER TABLE messages ALTER COLUMN note_ref TYPE INTEGER`},
		} {
			if _, err := ValidateReplicatedSchemaDDL(snap, "messages", tc.sql); !errors.Is(err, sqldriver.ErrDependentObjects) {
				t.Fatalf("ALTER TYPE %s err = %v, want ErrDependentObjects (2BP01)", tc.name, err)
			}
		}
		// Incompatible static cast without USING -> 42804.
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN flag TYPE INTEGER`); !errors.Is(err, query.ErrScalarType) {
			t.Fatalf("BOOLEAN -> INTEGER without USING err = %v, want ErrScalarType (42804)", err)
		}
		// Existing text default '5' is not automatically castable to INTEGER or BOOLEAN -> 42804 (matching PostgreSQL).
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN qty TYPE BOOLEAN`); !errors.Is(err, query.ErrScalarType) {
			t.Fatalf("existing default incompatible with BOOLEAN err = %v, want ErrScalarType (42804)", err)
		}
		if _, err := ValidateReplicatedSchemaDDL(snap, "messages", `ALTER TABLE messages ALTER COLUMN qty TYPE INTEGER`); !errors.Is(err, query.ErrScalarType) {
			t.Fatalf("existing text default '5' incompatible with INTEGER err = %v, want ErrScalarType (42804)", err)
		}
		// Valid: nullable column without default (legacy TEXT -> INTEGER) succeeds!
		decls, noOp, err := schemaDDLPlanDeclarations(snap, "messages", `ALTER TABLE messages ALTER COLUMN legacy TYPE INTEGER`)
		if err != nil || noOp {
			t.Fatalf("legacy TEXT -> INTEGER: noOp=%t err=%v", noOp, err)
		}
		info, ok := declaredTableInfoFromDeclarations(decls, "messages", []string{"/id"})
		if !ok {
			t.Fatal("declaredTableInfoFromDeclarations failed")
		}
		for _, col := range info.Columns {
			if col.Path == "/legacy" && col.Types != (sqlast.TypeInteger|sqlast.TypeNull) {
				t.Fatalf("/legacy type = %v, want INTEGER|NULL", col.Types)
			}
		}
	})
}

// -----------------------------------------------------------------------------
// Live Multi-Shard RF3 End-to-End ALTER TABLE Parity + Disk Restart Harness
// -----------------------------------------------------------------------------

type liveRF3AlterReplica struct {
	memberID       uint64
	node           rafttransport.NodeID
	dir            string
	walPath        string
	vdbPath        string
	walKey         raftstore.Key
	identity       raftstore.Identity
	wal            *raftstore.Store
	db             *sqldriver.Database
	genesisBase    sqldriver.ReplicatedShardStoreIdentity
	genesisApplyID sqldriver.ReplicatedApplyIdentity
	base           sqldriver.ReplicatedShardStoreIdentity
	applyID        sqldriver.ReplicatedApplyIdentity
	apply          *sqldriver.ReplicatedApply
	applyOpts      sqldriver.ReplicatedApplyOptions
	owner          *raftservice.Owner
	peer           *raftservice.AuthenticatedPeerRuntime
	server         *shardservice.ReplicatedServer
	rpcAddr        string
	stopMember     func()
}

type liveRF3AlterShardGroup struct {
	distName   distribution.DistributionName
	shard      distribution.ShardID
	allocGen   uint64
	keyRange   distribution.KeyRange
	group      raftmember.GroupKey
	table      string
	createDDL  string
	replicas   [3]*liveRF3AlterReplica
	stopPulses func()
	descriptor ReplicatedShardDescriptor
	profile    ReplicatedTableProfile
}

func startLiveRF3AlterShardGroup(
	t *testing.T,
	tlsAuth *gatewayTLSAuthority,
	domain rafttransport.TrustDomain,
	gatewayNode, userNode rafttransport.NodeID,
	distName distribution.DistributionName,
	shard distribution.ShardID,
	allocGen uint64,
	keyRange distribution.KeyRange,
	table, createDDL string,
	nodeBase, groupSalt byte,
	existingDirs *[3]string,
	existingIdentities *[3]raftstore.Identity,
	existingBases *[3]sqldriver.ReplicatedShardStoreIdentity,
	existingApplyIDs *[3]sqldriver.ReplicatedApplyIdentity,
) *liveRF3AlterShardGroup {
	t.Helper()
	g := &liveRF3AlterShardGroup{
		distName:  distName,
		shard:     shard,
		allocGen:  allocGen,
		keyRange:  keyRange,
		table:     table,
		createDDL: createDDL,
	}
	walOpts := raftstore.Options{
		MaxFileBytes: 256 << 20, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords: 4096, MaxEntries: 16384, MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
	}
	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5, ProtectionEpoch: 7, OwnershipEpoch: 11,
		SchemaGeneration: 13, RoutingVersion: 17, RouteGeneration: 19,
	}
	walKey := raftstore.Key{ID: "live-rf3-alter-key", Wrapped: []byte("opaque-wrapped-key")}
	for i := range walKey.Material {
		walKey.Material[i] = byte(i + 1)
	}
	applyOpts := sqldriver.ReplicatedApplyOptions{
		MaxSessions: 32, RetryWindow: 8,
		TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 2048, MaxBytes: 64 << 20},
		Placement: sqldriver.ReplicatedPlacementProfile{
			Format:        sqldriver.ReplicatedPlacementProfileFormat,
			ShardKeys:     []string{"/id"},
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			Range:         keyRange,
		},
	}

	var runtimes [3]*raftmember.Runtime
	for member := 0; member < 3; member++ {
		memberID := uint64(member + 1)
		rep := &liveRF3AlterReplica{
			memberID:  memberID,
			walKey:    walKey,
			applyOpts: applyOpts,
		}
		rep.node[0] = nodeBase + byte(member)
		reopening := existingDirs != nil
		if reopening {
			rep.dir = existingDirs[member]
			rep.identity = existingIdentities[member]
		} else {
			rep.dir = t.TempDir()
			rep.identity = raftstore.Identity{
				Distribution: string(distName), Shard: string(shard),
				AllocationGeneration: allocGen, MemberID: memberID,
				ClusterID: domain.ClusterID, ClusterIncarnation: domain.ClusterIncarnation,
			}
			for i := range rep.identity.ShardIncarnation {
				rep.identity.ShardIncarnation[i] = byte(i+41) ^ groupSalt
				rep.identity.GroupID[i] = byte(i+61) ^ groupSalt
				rep.identity.StoreID[i] = byte(i+81) ^ groupSalt ^ byte(memberID)
			}
		}
		rep.walPath = filepath.Join(rep.dir, "member.wal")
		rep.vdbPath = filepath.Join(rep.dir, "member.vdb")

		var err error
		if reopening {
			rep.wal, err = raftstore.Open(rep.walPath, rep.identity, 3, walKey, walOpts)
			if err != nil {
				t.Fatalf("reopen WAL %s/%d: %v", shard, memberID, err)
			}
			base, applyID, found, linErr := sqldriver.RetainedReplicatedSchemaLineageIdentity(
				rep.vdbPath, existingBases[member], existingApplyIDs[member],
			)
			if linErr != nil {
				_ = rep.wal.Close()
				t.Fatalf("RetainedReplicatedSchemaLineageIdentity(%s/%d): found=%t err=%v", shard, memberID, found, linErr)
			}
			if !found {
				base, applyID = existingBases[member], existingApplyIDs[member]
			}
			rep.genesisBase, rep.genesisApplyID = existingBases[member], existingApplyIDs[member]
			rep.base, rep.applyID = base, applyID
			var openOpts []sqldriver.ReplicatedOpenOptions
			if tr, trFound, trErr := sqldriver.ObservePersistedReplicatedSchemaTransition(rep.vdbPath); trErr == nil && trFound {
				if _, idx, idxErr := sqldriver.ObservePersistedReplicatedSchemaCut(rep.vdbPath, tr.Bytes()); idxErr == nil && idx != 0 {
					if entries, entErr := rep.wal.Entries(idx, idx+1, 64<<20); entErr == nil && len(entries) == 1 && len(entries[0].Data) > 0 {
						if _, cmdBytes, splitErr := raftmodel.SplitEntryData(entries[0].GetData()); splitErr == nil && len(cmdBytes) > 0 {
							openOpts = []sqldriver.ReplicatedOpenOptions{{SchemaCommittedTransition: string(cmdBytes)}}
						}
					}
				}
			}
			rep.db, err = sqldriver.OpenReplicatedShardStoreWithApply(rep.vdbPath, base, applyID, openOpts...)
			if err != nil {
				_ = rep.wal.Close()
				t.Fatalf("OpenReplicatedShardStoreWithApply(%s/%d): %v", shard, memberID, err)
			}
			bootstrap, err := rep.wal.Snapshot()
			if err != nil {
				_ = rep.db.Close()
				_ = rep.wal.Close()
				t.Fatal(err)
			}
			rep.apply, _, err = rep.db.OpenReplicatedApply(base, bootstrap, applyOpts)
			if err != nil {
				_ = rep.db.Close()
				_ = rep.wal.Close()
				t.Fatalf("OpenReplicatedApply(%s/%d): %v", shard, memberID, err)
			}
			rt, err := raftmember.AdoptPipelinedRuntime(rep.wal, rep.db, rep.apply)
			if err != nil {
				_ = rep.apply.Close()
				_ = rep.db.Close()
				_ = rep.wal.Close()
				t.Fatalf("AdoptPipelinedRuntime(%s/%d): %v", shard, memberID, err)
			}
			runtimes[member] = rt
		} else {
			baseIndex, baseTerm := uint64(1), uint64(1)
			rep.wal, err = raftstore.Create(
				rep.walPath, rep.identity, walKey,
				raftstore.Bootstrap{TopologyRecoveryEpoch: 3, Snapshot: &pb.Snapshot{
					Data: []byte("live-rf3-alter-bootstrap"),
					Metadata: &pb.SnapshotMetadata{
						Index: &baseIndex, Term: &baseTerm,
						ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
					},
				}},
				walOpts,
			)
			if err != nil {
				t.Fatal(err)
			}
			rep.db, err = sqldriver.InitializeShardStore(
				rep.vdbPath, sqldriver.ShardStoreBinding{
					Distribution:         distName,
					Shard:                shard,
					AllocationGeneration: distribution.ShardAllocationGeneration(allocGen),
				},
			)
			if err != nil {
				_ = rep.wal.Close()
				t.Fatal(err)
			}
			sess, err := rep.db.NewSession(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			prep, prepErr := sess.Prepare(context.Background(), createDDL)
			if prepErr == nil {
				_, prepErr = prep.Exec(context.Background(), nil)
			}
			if prep != nil {
				prepErr = errors.Join(prepErr, prep.Close())
			}
			if err := errors.Join(prepErr, sess.Close()); err != nil {
				t.Fatal(err)
			}
			base, err := raftmember.BindPreparedSQL(rep.wal, rep.db, authority, table)
			if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
				_ = rep.db.Close()
				_ = rep.wal.Close()
				if os.Getenv("VIBEDB_RF3_QUORUM_QUALIFICATION") == "1" {
					t.Fatalf("strict allocation required: %v", err)
				}
				t.Skipf("strict allocation unsupported: %v", err)
			}
			if err != nil {
				t.Fatal(err)
			}
			apply, applyID, err := raftmember.OpenPreparedApply(rep.wal, rep.db, authority, base, applyOpts)
			if err != nil {
				t.Fatal(err)
			}
			bootstrap, err := rep.wal.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := apply.InstallSnapshot(bootstrap); err != nil {
				t.Fatal(err)
			}
			rt, err := raftmember.AdoptPipelinedRuntime(rep.wal, rep.db, apply)
			if err != nil {
				t.Fatal(err)
			}
			rep.genesisBase, rep.genesisApplyID = base, applyID
			rep.base, rep.applyID, rep.apply = base, applyID, apply
			runtimes[member] = rt
		}
		g.replicas[member] = rep
	}
	g.group = runtimes[0].Identity().Group

	members := make([]rafttransport.Member, 0, 3)
	var peerTLS [3]*rafttransport.PeerTLS
	var raftListeners [3]net.Listener
	var raftAddrs [3]string
	for member := 0; member < 3; member++ {
		members = append(members, rafttransport.Member{
			Group: g.group, ReplicaSetVersion: 1,
			MemberID: uint64(member + 1), Node: g.replicas[member].node,
			Role: rafttransport.MemberVoter,
		})
		peerTLS[member] = tlsAuth.profile(t, rafttransport.PeerIdentity{
			TrustDomain: domain, Node: g.replicas[member].node,
		})
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		raftListeners[member] = ln
		raftAddrs[member] = ln.Addr().String()
	}
	peersDir := make([]rafttransport.PhysicalPeer, 3)
	for member := 0; member < 3; member++ {
		peersDir[member] = rafttransport.PhysicalPeer{
			NodeID:           peerTLS[member].LocalIdentity().Node,
			TrustDomain:      peerTLS[member].LocalIdentity().TrustDomain,
			Incarnation:      1,
			Revision:         1,
			ServiceKeyDigest: peerTLS[member].LocalServiceKeyDigest(),
			State:            rafttransport.PeerEnrolled,
		}
	}

	limits := rafttransport.Limits{MaxGroups: 1, MaxMembers: 3}
	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	var pulses [3]chan struct{}
	var peerCancels [3]context.CancelFunc

	for member := 0; member < 3; member++ {
		rep := g.replicas[member]
		registry, err := rafttransport.NewStaticRegistryWithDirectory(rep.node, members, peersDir, 1, limits)
		if err != nil {
			t.Fatal(err)
		}
		serving, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups: 1, MaxOutstandingIdentities: 64,
			MaxOutstandingAttempts: 128, MaxWaiters: 128,
			MaxAttemptsPerIdentity:     4,
			MaxRetainedCompletionBytes: 64 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatal(err)
		}
		host, err := serving.NewHost(multiraft.Limits{
			MaxGroups: 1, MaxQueueItems: 256, MaxQueueBytes: 64 << 20,
			MaxGroupItems: 128, MaxGroupBytes: 32 << 20,
			MaxOutboxItems: 256, MaxOutboxBytes: 64 << 20,
			MaxPendingTicks: 16,
		})
		if err != nil {
			t.Fatal(err)
		}
		rt := runtimes[member]
		if err := host.Add(rt); err != nil {
			t.Fatal(err)
		}
		identities := []raftmember.RuntimeIdentity{rt.Identity()}
		auth := rep.base.Binding.Authority
		fences := []raftservice.CommandFence{{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: auth.ActivePolicyGeneration,
			ProtectionEpoch:        auth.ProtectionEpoch,
			OwnershipEpoch:         auth.OwnershipEpoch,
			SchemaGeneration:       auth.SchemaGeneration,
			RelationManifestDigest: rt.Identity().RelationManifestDigest,
			RoutingVersion:         auth.RoutingVersion,
			RouteGeneration:        auth.RouteGeneration,
		}}
		pulses[member] = make(chan struct{}, 1)
		metrics := new(raftservice.ProgressMetrics)
		if err := metrics.ConfigureGroups(identities); err != nil {
			t.Fatal(err)
		}
		remoteNodes := make([]rafttransport.NodeID, 0, 2)
		for remote := 0; remote < 3; remote++ {
			if remote != member {
				remoteNodes = append(remoteNodes, g.replicas[remote].node)
			}
		}
		peer, err := raftservice.NewAuthenticatedPeerRuntime(raftservice.AuthenticatedPeerOptions{
			Registry: registry, TLS: peerTLS[member],
			Dial: func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
				for remote := range g.replicas {
					if g.replicas[remote].node == node {
						return (&net.Dialer{}).DialContext(ctx, "tcp", raftAddrs[remote])
					}
				}
				return nil, rafttransport.ErrNodeNotFound
			},
			Listener: raftListeners[member], HandshakeDeadline: deadline, MaxInboundStreams: 8,
			Owner: raftservice.Options{
				Registry: serving, Host: host, Members: identities, CommandFences: fences,
				ReadSources:                []raftservice.ReadSource{rep.apply},
				TransactionRecoverySources: []raftservice.TransactionRecoverySource{rep.apply},
				Pulse:                      pulses[member],
				ProgressMetrics:            metrics,
				Limits: raftservice.Limits{
					MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
					MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
					MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
					MaxPendingOutboundBytes: 64 << 20,
				},
			},
			Transport: rafttransport.OrdinaryTransportOptions{
				Peers: remoteNodes,
				Queue: rafttransport.QueueLimits{
					PerPeerFrames: 64, PerPeerBytes: 8 << 20,
					GlobalFrames: 128, GlobalBytes: 16 << 20,
				},
				Coalesce: rafttransport.CoalesceLimits{
					MaxFrames: 8, MaxBytes: 1 << 20,
					RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
				},
				Wait: rafttransport.WaitWithTimer,
				Backoff: func(failures uint32) time.Duration {
					return time.Duration(failures) * time.Millisecond
				},
				MaxReconnectDelay:  time.Second,
				WriteDeadline:      deadline,
				RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
			Receiver: rafttransport.OrdinaryReceiverOptions{
				ReadDeadline:       deadline,
				RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		rep.peer = peer
		rep.owner = peer.Owner()
	}

	for member := 0; member < 3; member++ {
		peerCtx, cancel := context.WithCancel(context.Background())
		peerCancels[member] = cancel
		go func(m int, c context.Context) {
			_ = g.replicas[m].peer.Run(c)
		}(member, peerCtx)
	}
	for member := 0; member < 3; member++ {
		select {
		case <-g.replicas[member].peer.Started():
		case <-time.After(5 * time.Second):
			t.Fatalf("shard %s peer %d did not start", shard, member)
		}
	}

	stopPulsesCh := make(chan struct{})
	var stopPulsesOnce sync.Once
	g.stopPulses = func() {
		stopPulsesOnce.Do(func() { close(stopPulsesCh) })
	}
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPulsesCh:
				return
			case <-ticker.C:
				for _, pulse := range pulses {
					select {
					case pulse <- struct{}{}:
					default:
					}
				}
			}
		}
	}()

	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayNode, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	var rpcListeners [3]net.Listener
	var rpcCancels [3]context.CancelFunc
	for member := 0; member < 3; member++ {
		rep := g.replicas[member]
		srvTLS, err := shardservice.NewReplicatedServerTLS(peerTLS[member], []rafttransport.NodeID{gatewayNode})
		if err != nil {
			t.Fatal(err)
		}
		srv, err := shardservice.NewReplicatedServer(rep.owner, shardservice.DefaultReplicatedInFlightFrameBytes, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.BindAuthorization(gate, nil); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		rpcListeners[member] = ln
		rep.rpcAddr = ln.Addr().String()
		rep.server = srv
		rpcCtx, rpcCancel := context.WithCancel(context.Background())
		rpcCancels[member] = rpcCancel
		go func(ctx context.Context, s *shardservice.ReplicatedServer, l net.Listener, stls *shardservice.ReplicatedServerTLS) {
			_ = s.ServeAuthenticated(ctx, l, stls, deadline, 64, 16)
		}(rpcCtx, srv, ln, srvTLS)

		var stopOnce sync.Once
		m := member
		rep.stopMember = func() {
			stopOnce.Do(func() {
				if rpcCancels[m] != nil {
					rpcCancels[m]()
				}
				if rpcListeners[m] != nil {
					_ = rpcListeners[m].Close()
				}
				if peerCancels[m] != nil {
					peerCancels[m]()
				}
				if raftListeners[m] != nil {
					_ = raftListeners[m].Close()
				}
				if rep.owner != nil {
					select {
					case <-rep.owner.Done():
					case <-time.After(5 * time.Second):
					}
				}
				if rep.apply != nil {
					_ = rep.apply.Close()
				}
				if rep.db != nil {
					_ = rep.db.Close()
				}
				if rep.wal != nil {
					_ = rep.wal.Close()
				}
			})
		}
	}

	// Wait for RF3 leader election on this shard group.
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	elected := false
	for waitCtx.Err() == nil {
		var leaderID, term uint64
		okCount := 0
		for member := 0; member < 3; member++ {
			st, probeErr := g.replicas[member].owner.Probe(waitCtx, g.group)
			if probeErr == nil && st.Status.LeaderID != 0 {
				if leaderID == 0 {
					leaderID = st.Status.LeaderID
					term = st.Status.Term
				}
				if st.Status.LeaderID == leaderID && st.Status.Term == term {
					okCount++
				}
			}
		}
		if okCount == 3 && leaderID != 0 {
			elected = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !elected {
		t.Fatalf("shard %s did not elect RF3 leader within timeout", shard)
	}

	logicalDigest, err := sqldriver.ReplicatedRelationManifestDigest(g.replicas[0].base)
	if err != nil {
		t.Fatalf("ReplicatedRelationManifestDigest(%s): %v", shard, err)
	}
	machineDigest, err := g.replicas[0].apply.RangeSplitRelationManifestDigest()
	if err != nil {
		t.Fatalf("RangeSplitRelationManifestDigest(%s): %v", shard, err)
	}
	auth0 := g.replicas[0].base.Binding.Authority
	g.descriptor = ReplicatedShardDescriptor{
		Distribution:         distName,
		Shard:                shard,
		Group:                g.group,
		AllocationGeneration: distribution.ShardAllocationGeneration(allocGen),
		RangeIdentity:        replication.Digest{0x71, groupSalt},
		LineageDigest:        replication.Digest{0x72, groupSalt},
		ForwardingRuleDigest: replication.Digest{0x73, groupSalt},
		LogicalSchemaDigest:  logicalDigest,
		Command: raftservice.CommandFence{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: auth0.ActivePolicyGeneration,
			ProtectionEpoch:        auth0.ProtectionEpoch,
			OwnershipEpoch:         auth0.OwnershipEpoch,
			SchemaGeneration:       auth0.SchemaGeneration,
			RelationManifestDigest: machineDigest,
			RoutingVersion:         auth0.RoutingVersion,
			RouteGeneration:        auth0.RouteGeneration,
		},
		Replicas: []ReplicatedReplicaDescriptor{
			{
				Member: 1, Node: g.replicas[0].node, StoreID: g.replicas[0].identity.StoreID,
				NodeIncarnation: runtimes[0].Identity().NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-a", shard)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-a", shard)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-a", shard)),
			},
			{
				Member: 2, Node: g.replicas[1].node, StoreID: g.replicas[1].identity.StoreID,
				NodeIncarnation: runtimes[1].Identity().NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-b", shard)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-b", shard)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-b", shard)),
			},
			{
				Member: 3, Node: g.replicas[2].node, StoreID: g.replicas[2].identity.StoreID,
				NodeIncarnation: runtimes[2].Identity().NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-c", shard)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-c", shard)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-c", shard)),
			},
		},
	}
	g.profile = ReplicatedTableProfile{
		Table:               g.replicas[0].base.UserTable,
		Relation:            1,
		PrimaryKeys:         g.replicas[0].base.UserPrimaryKeys,
		SchemaGeneration:    auth0.SchemaGeneration,
		LogicalSchemaDigest: logicalDigest,
		MaxKeyBytes:         uint16(g.replicas[0].base.UserLimits.MaxKeyBytes),
		MaxDocumentBytes:    uint32(g.replicas[0].base.UserLimits.MaxDocumentBytes),
	}
	return g
}

func (g *liveRF3AlterShardGroup) shutdown() {
	if g == nil {
		return
	}
	if g.stopPulses != nil {
		g.stopPulses()
	}
	for m := 0; m < 3; m++ {
		if g.replicas[m] != nil && g.replicas[m].stopMember != nil {
			g.replicas[m].stopMember()
		}
	}
}

type liveRF3AlterCluster struct {
	t           *testing.T
	tlsAuth     *gatewayTLSAuthority
	domain      rafttransport.TrustDomain
	gatewayNode rafttransport.NodeID
	userNode    rafttransport.NodeID
	userAuth    serviceauthz.Authority
	left        *liveRF3AlterShardGroup
	right       *liveRF3AlterShardGroup
	orders      *liveRF3AlterShardGroup
	muxClient   *AuthenticatedReplicatedClient
	replicated  *ReplicatedExecutor
	holder      *CatalogHolder
	executor    *Executor
	server      *pgwire.Server
	routines    procedureTestStore
	ddlSeq      uint64
}

func newLiveRF3AlterCluster(t *testing.T, itemsDDL, ordersDDL string) *liveRF3AlterCluster {
	t.Helper()
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{11, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{31, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	left := startLiveRF3AlterShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "items_dist", "left", 1, leftRange, "items", itemsDDL, 0x10, 0x01, nil, nil, nil, nil)
	right := startLiveRF3AlterShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "items_dist", "right", 2, rightRange, "items", itemsDDL, 0x20, 0x02, nil, nil, nil, nil)
	orders := startLiveRF3AlterShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "orders_dist", "o0", 1, fullRange, "orders", ordersDDL, 0x30, 0x03, nil, nil, nil, nil)

	itemsManifest, err := distribution.NewManifest("items_dist", 17, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"left-a", "left-b", "left-c"}, Range: leftRange},
		{ID: "right", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"right-a", "right-b", "right-c"}, Range: rightRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	ordersManifest, err := distribution.NewManifest("orders_dist", 17, []distribution.Shard{
		{ID: "o0", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"o0-a", "o0-b", "o0-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "items_dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "orders_dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "items", Distribution: "items_dist", Columns: []string{"/id"}},
			{Table: "orders", Distribution: "orders_dist", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{itemsManifest, ordersManifest},
	}
	endpoints := buildLiveRF3AlterEndpoints(left, right, orders)
	// Attach durable request-ledger distribution so SaveSnapshot / LoadSnapshot
	// persists the full catalog cleanly across full cluster restarts.
	ledger, _ := testRequestLedgerCatalogSnapshot(t, 5)
	ledgerCfg := cloneConfig(ledger.config)
	ledgerCfg.Placements[0].Table = "ledger_control"
	cfg.Distributions = append(cfg.Distributions, ledgerCfg.Distributions...)
	cfg.Placements = append(cfg.Placements, ledgerCfg.Placements...)
	cfg.Manifests = append(cfg.Manifests, ledgerCfg.Manifests...)
	for k, v := range ledger.endpoints {
		endpoints[k] = v
	}
	ledgerDescs := ledger.replicatedDescriptors()
	ledgerDescs[0].Group.GroupID[0] ^= 0x80
	ledgerDescs[0].Group.ShardIncarnation[0] ^= 0x80

	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		append([]ReplicatedShardDescriptor{left.descriptor, right.descriptor, orders.descriptor}, ledgerDescs...),
		[]ReplicatedTableProfile{left.profile, orders.profile},
		[]ReplicatedTableDeclaration{
			{Table: "items", CreateTable: itemsDDL},
			{Table: "orders", CreateTable: ordersDDL},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	c := &liveRF3AlterCluster{
		t:           t,
		tlsAuth:     tlsAuth,
		domain:      domain,
		gatewayNode: gatewayNode,
		userNode:    userNode,
		userAuth:    userAuth,
		left:        left,
		right:       right,
		orders:      orders,
	}
	c.attachGateway(snap)
	t.Cleanup(func() { c.shutdown() })
	return c
}

func buildLiveRF3AlterEndpoints(left, right, orders *liveRF3AlterShardGroup) map[distribution.EndpointID]string {
	return map[distribution.EndpointID]string{
		"left-a": "127.0.0.1:27001", "left-b": "127.0.0.1:27002", "left-c": "127.0.0.1:27003",
		"left-native-a": left.replicas[0].rpcAddr, "left-native-b": left.replicas[1].rpcAddr, "left-native-c": left.replicas[2].rpcAddr,
		"left-control-a": "127.0.0.1:27201", "left-control-b": "127.0.0.1:27202", "left-control-c": "127.0.0.1:27203",
		"right-a": "127.0.0.1:28001", "right-b": "127.0.0.1:28002", "right-c": "127.0.0.1:28003",
		"right-native-a": right.replicas[0].rpcAddr, "right-native-b": right.replicas[1].rpcAddr, "right-native-c": right.replicas[2].rpcAddr,
		"right-control-a": "127.0.0.1:28201", "right-control-b": "127.0.0.1:28202", "right-control-c": "127.0.0.1:28203",
		"o0-a": "127.0.0.1:29001", "o0-b": "127.0.0.1:29002", "o0-c": "127.0.0.1:29003",
		"o0-native-a": orders.replicas[0].rpcAddr, "o0-native-b": orders.replicas[1].rpcAddr, "o0-native-c": orders.replicas[2].rpcAddr,
		"o0-control-a": "127.0.0.1:29201", "o0-control-b": "127.0.0.1:29202", "o0-control-c": "127.0.0.1:29203",
	}
}

func (c *liveRF3AlterCluster) attachGateway(snap *Snapshot) {
	c.t.Helper()
	gatewayProfile := c.tlsAuth.profile(c.t, rafttransport.PeerIdentity{
		TrustDomain: c.domain, Node: c.gatewayNode,
	})
	dialer := &net.Dialer{}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           18,
		MaxPerEndpoint:           2,
		MaxIdlePerEndpoint:       2,
		MaxHandshakes:            6,
		MaxWaiters:               32,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	replicatedExec, err := NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		c.t.Fatal(err)
	}
	holder := NewCatalogHolder(snap)
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: replicatedExec}, holder, Options{})
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:   holder,
		Executor:  replicatedExec,
		Authority: c.userAuth,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: store,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	srv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: exec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return c.userAuth, nil
			},
			DistributedTxn: coord,
			DDL:            c.executeDDL,
			ProcedureStore: &c.routines,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		c.t.Fatal(err)
	}
	c.muxClient = muxClient
	c.replicated = replicatedExec
	c.holder = holder
	c.executor = exec
	c.server = srv
}

func (c *liveRF3AlterCluster) shutdown() {
	if c.server != nil {
		_ = c.server.Close()
		c.server = nil
	}
	if c.muxClient != nil {
		_ = c.muxClient.Close()
		c.muxClient = nil
	}
	c.left.shutdown()
	c.right.shutdown()
	c.orders.shutdown()
}

func (c *liveRF3AlterCluster) restartFromDisk() {
	c.t.Helper()
	// Persist the current catalog snapshot to disk before tearing everything down.
	catPath := filepath.Join(c.t.TempDir(), "catalog.vjson")
	current := c.holder.Current()
	if err := SaveSnapshot(catPath, current); err != nil {
		c.t.Fatalf("SaveSnapshot before restart: %v", err)
	}

	captureGroup := func(g *liveRF3AlterShardGroup) ([3]string, [3]raftstore.Identity, [3]sqldriver.ReplicatedShardStoreIdentity, [3]sqldriver.ReplicatedApplyIdentity) {
		var dirs [3]string
		var ids [3]raftstore.Identity
		var bases [3]sqldriver.ReplicatedShardStoreIdentity
		var applyIDs [3]sqldriver.ReplicatedApplyIdentity
		for m := 0; m < 3; m++ {
			dirs[m] = g.replicas[m].dir
			ids[m] = g.replicas[m].identity
			bases[m] = g.replicas[m].genesisBase
			applyIDs[m] = g.replicas[m].genesisApplyID
		}
		return dirs, ids, bases, applyIDs
	}
	lDirs, lIDs, lBases, lApplyIDs := captureGroup(c.left)
	rDirs, rIDs, rBases, rApplyIDs := captureGroup(c.right)
	oDirs, oIDs, oBases, oApplyIDs := captureGroup(c.orders)

	c.shutdown()

	// Reopen all 9 Raft replicas from their retained disk storage!
	c.left = startLiveRF3AlterShardGroup(c.t, c.tlsAuth, c.domain, c.gatewayNode, c.userNode, "items_dist", "left", 1, c.left.keyRange, "", "", 0x10, 0x01, &lDirs, &lIDs, &lBases, &lApplyIDs)
	c.right = startLiveRF3AlterShardGroup(c.t, c.tlsAuth, c.domain, c.gatewayNode, c.userNode, "items_dist", "right", 2, c.right.keyRange, "", "", 0x20, 0x02, &rDirs, &rIDs, &rBases, &rApplyIDs)
	c.orders = startLiveRF3AlterShardGroup(c.t, c.tlsAuth, c.domain, c.gatewayNode, c.userNode, "orders_dist", "o0", 1, c.orders.keyRange, "", "", 0x30, 0x03, &oDirs, &oIDs, &oBases, &oApplyIDs)

	reloaded, err := LoadSnapshot(catPath)
	if err != nil {
		c.t.Fatalf("LoadSnapshot after restart: %v", err)
	}
	// Update ephemeral TCP ports in reloaded snapshot's endpoint directory while
	// preserving every table name, declaration, index, ledger, and schema generation.
	reboundEndpoints := cloneEndpoints(reloaded.endpoints)
	for k, v := range buildLiveRF3AlterEndpoints(c.left, c.right, c.orders) {
		reboundEndpoints[k] = v
	}
	nextSnap, err := NewSnapshotWithReplicatedTableMetadata(
		cloneConfig(reloaded.config),
		reboundEndpoints,
		reloaded.Generation(),
		reloaded.indexDescriptors(),
		reloaded.statistics.Descriptors(),
		reloaded.replicatedDescriptors(),
		reloaded.replicatedTableProfiles(),
		reloaded.ReplicatedTableDeclarations(),
	)
	if err != nil {
		c.t.Fatalf("rebind endpoints after restart: %v", err)
	}
	c.attachGateway(nextSnap)
}

func (c *liveRF3AlterCluster) groupsForDistribution(dist distribution.DistributionName) []*liveRF3AlterShardGroup {
	var groups []*liveRF3AlterShardGroup
	for _, g := range []*liveRF3AlterShardGroup{c.left, c.right, c.orders} {
		if g.distName == dist {
			groups = append(groups, g)
		}
	}
	return groups
}

// executeDDL runs the exact production cluster online schema DDL pipeline
// against the live multi-shard RF3 cluster: resolve, format, catalog validate,
// live shard data preflight, online shadow build + finalize across all replicas
// of every shard, catalog plan verification, Raft schema transition proposal +
// commit + quiesce + live handle install, and atomic catalog publication.
func (c *liveRF3AlterCluster) executeDDL(ctx context.Context, _ serviceauthz.Authority, sqlText string) error {
	current := c.holder.Current()
	table, err := ResolveReplicatedSchemaDDLTable(current, sqlText)
	if err != nil {
		return err
	}
	if table == "" {
		return nil
	}
	formattedSQL, _, err := FormatReplicatedSchemaDDLSQL(current, table, sqlText)
	if err != nil {
		return err
	}
	noOp, err := ValidateReplicatedSchemaDDL(current, table, formattedSQL)
	if err != nil {
		return err
	}
	if noOp {
		return nil
	}
	if err := ValidateReplicatedSchemaDDLData(ctx, current, c.replicated, table, formattedSQL); err != nil {
		return err
	}
	placement, found := current.Placement(table)
	if !found {
		return sqldriver.ErrTableNotFound
	}
	groups := c.groupsForDistribution(placement.Distribution)
	if len(groups) == 0 {
		return ErrSchemaRollout
	}

	c.ddlSeq++
	op := sha256.Sum256([]byte(fmt.Sprintf("live-rf3-alter-%d-%s", c.ddlSeq, formattedSQL)))
	authDigest := sha256.Sum256(append([]byte("auth-"), op[:]...))
	sqlDigest := sha256.Sum256([]byte(formattedSQL))

	type shardActivation struct {
		group   *liveRF3AlterShardGroup
		applied uint64
		targets [3]sqldriver.ReplicatedSchemaDDLTarget
	}
	activations := make([]shardActivation, 0, len(groups))
	builds := make([]SchemaDDLReplicaBuild, 0, len(groups)*ServingReplicaCount)
	descByShard := make(map[distribution.ShardID]ReplicatedShardDescriptor)
	for _, d := range current.ReplicatedShardDescriptors() {
		if d.Distribution == placement.Distribution {
			descByShard[d.Shard] = d
		}
	}

	for _, g := range groups {
		desc := descByShard[g.shard]
		// Wait until all 3 replicas of the shard agree on the highest applied index.
		var targetApplied uint64
		for m := 0; m < 3; m++ {
			if a := g.replicas[m].apply.Applied(); a > targetApplied {
				targetApplied = a
			}
		}
		waitDeadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(waitDeadline) {
			allCaughtUp := true
			for m := 0; m < 3; m++ {
				if g.replicas[m].apply.Applied() < targetApplied {
					allCaughtUp = false
					break
				}
				if a := g.replicas[m].apply.Applied(); a > targetApplied {
					targetApplied = a
					allCaughtUp = false
				}
			}
			if allCaughtUp {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		act := shardActivation{group: g, applied: targetApplied}
		var wg sync.WaitGroup
		var shadowErrs [3]error
		var shadowNoOps [3]bool
		for m := 0; m < 3; m++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				rep := g.replicas[idx]
				shadow, sErr := rep.apply.BuildReplicatedSchemaDDLShadow(ctx, op, formattedSQL, 256, 4<<20)
				if sErr != nil {
					shadowErrs[idx] = sErr
					return
				}
				if shadow.NoOp {
					shadowNoOps[idx] = true
					return
				}
				if _, rErr := rep.apply.ReplayReplicatedSchemaDDLShadow(ctx, op, 128); rErr != nil {
					shadowErrs[idx] = rErr
					return
				}
				target, fErr := rep.apply.FinalizeReplicatedSchemaDDLShadow(ctx, op, targetApplied)
				if fErr != nil {
					shadowErrs[idx] = fErr
					return
				}
				act.targets[idx] = target
			}(m)
		}
		wg.Wait()
		for m := 0; m < 3; m++ {
			if shadowErrs[m] != nil {
				return shadowErrs[m]
			}
			if shadowNoOps[m] {
				return nil
			}
			rep := g.replicas[m]
			builds = append(builds, SchemaDDLReplicaBuild{
				Node:   rep.node,
				Member: rep.memberID,
				Request: schemainstall.BuildRequest{
					Operation:                  op,
					Group:                      desc.Group,
					AllocationGeneration:       desc.AllocationGeneration,
					FromSchemaGeneration:       desc.Command.SchemaGeneration,
					FromRelationManifestDigest: desc.Command.RelationManifestDigest,
					SourceApplied:              targetApplied,
					SQLBytes:                   uint64(len(formattedSQL)),
					SQLDigest:                  sqlDigest,
				},
				Target: act.targets[m],
			})
		}
		activations = append(activations, act)
	}

	nextSnap, plans, err := BuildReplicatedSchemaDDLPlan(current, op, table, formattedSQL, builds)
	if err != nil {
		return fmt.Errorf("BuildReplicatedSchemaDDLPlan: %w", err)
	}
	if len(plans) == 0 {
		return nil
	}
	coordSource := sha256.Sum256([]byte(fmt.Sprintf("coord-src-%d", current.Generation())))
	coordTarget := sha256.Sum256([]byte(fmt.Sprintf("coord-dst-%d", nextSnap.Generation())))
	coordSeq := nextSnap.Generation()

	// Stage, propose via live RF3 Raft (leader proposes, followers adopt alias),
	// quiesce, and install on every shard group.
	for _, act := range activations {
		g := act.group
		desc := descByShard[g.shard]
		var verified [3]*sqldriver.VerifiedReplicatedSchemaTarget
		var proofs [3]sqldriver.ReplicatedSchemaTargetProof
		for m := 0; m < 3; m++ {
			rep := g.replicas[m]
			v, preErr := rep.apply.PreflightReplicatedSchemaTarget(ctx, act.targets[m].Catalog, act.applied)
			if preErr != nil {
				return fmt.Errorf("preflight %s/%d: %w", g.shard, rep.memberID, preErr)
			}
			verified[m] = v
			proof, prepErr := v.Prepare(ctx, op)
			closeErr := v.Close()
			if prepErr != nil || closeErr != nil {
				return fmt.Errorf("prepare %s/%d: %w", g.shard, rep.memberID, errors.Join(prepErr, closeErr))
			}
			proofs[m] = proof
		}

		// Discover current Raft leader and build+persist+propose its transition command.
		leaderIdx := -1
		leaderDeadline := time.Now().Add(10 * time.Second)
		for leaderIdx < 0 && time.Now().Before(leaderDeadline) {
			for m := 0; m < 3; m++ {
				if st, pErr := g.replicas[m].owner.Probe(ctx, g.group); pErr == nil && st.Status.LeaderID >= 1 && st.Status.LeaderID <= 3 {
					leaderIdx = int(st.Status.LeaderID - 1)
					break
				}
			}
			if leaderIdx < 0 {
				time.Sleep(15 * time.Millisecond)
			}
		}
		if leaderIdx < 0 {
			return fmt.Errorf("no Raft leader found for shard %s", g.shard)
		}
		leaderRep := g.replicas[leaderIdx]
		cas, casErr := leaderRep.apply.ReplicatedSchemaCatalogCASDigest(proofs[leaderIdx], op, authDigest)
		if casErr != nil {
			return fmt.Errorf("cas %s/%d: %w", g.shard, leaderRep.memberID, casErr)
		}
		committedCmd, appErr := leaderRep.apply.AppendReplicatedSchemaTransition(nil, proofs[leaderIdx], sqldriver.ReplicatedSchemaTransitionAuthority{
			RequestDigest:        op,
			AuthorizationDigest:  authDigest,
			CatalogCASDigest:     cas,
			CoordinationSequence: coordSeq,
			CoordinationSource:   coordSource,
			CoordinationTarget:   coordTarget,
		})
		if appErr != nil {
			return fmt.Errorf("append transition %s/%d: %w", g.shard, leaderRep.memberID, appErr)
		}
		if pErr := leaderRep.apply.PersistReplicatedSchemaTransition(committedCmd); pErr != nil {
			return fmt.Errorf("persist leader transition %s/%d: %w", g.shard, leaderRep.memberID, pErr)
		}

		proposed := false
		var lastProposeErr error
		proposeDeadline := time.Now().Add(10 * time.Second)
		for !proposed && time.Now().Before(proposeDeadline) {
			for m := 0; m < 3; m++ {
				rep := g.replicas[m]
				st, probeErr := rep.owner.Probe(ctx, g.group)
				if probeErr != nil || st.Status.LeaderID != rep.memberID {
					continue
				}
				// A restarted member advances its process incarnation. Mirror the
				// authenticated probe before proposing another schema change.
				endpoint := desc.Replicas[m]
				if st.Identity.MemberID != endpoint.Member || st.Identity.StoreID != endpoint.StoreID ||
					st.Identity.NodeIncarnation < endpoint.NodeIncarnation {
					return raftservice.ErrServingFence
				}
				fence := raftservice.ServingFence{
					Group:                g.group,
					AllocationGeneration: g.allocGen,
					Command:              desc.Command,
					MemberID:             rep.memberID,
					StoreID:              rep.identity.StoreID,
					NodeIncarnation:      st.Identity.NodeIncarnation,
					Term:                 st.Status.Term,
				}
				if pErr := rep.owner.ProposeSchemaTransition(ctx, fence, committedCmd); pErr == nil {
					proposed = true
					break
				} else {
					lastProposeErr = pErr
				}
			}
			if !proposed {
				time.Sleep(15 * time.Millisecond)
			}
		}
		if !proposed {
			return fmt.Errorf("failed to propose schema transition on shard %s: %v", g.shard, lastProposeErr)
		}

		// Wait for all 3 replicas to observe the committed schema transition.
		obsDeadline := time.Now().Add(10 * time.Second)
		for m := 0; m < 3; m++ {
			rep := g.replicas[m]
			for {
				committed, obsErr := rep.owner.ObserveSchemaTransition(ctx, g.group, committedCmd)
				if obsErr == nil && committed {
					break
				}
				if time.Now().After(obsDeadline) {
					return fmt.Errorf("replica %s/%d did not observe schema transition: %v", g.shard, rep.memberID, obsErr)
				}
				time.Sleep(15 * time.Millisecond)
			}
		}

		// Followers adopt the committed transition as a replica-local alias, then
		// every replica fences, publishes, quiesces, installs, drains, and reclaims.
		for m := 0; m < 3; m++ {
			rep := g.replicas[m]
			localCmd := committedCmd
			if m != leaderIdx {
				committedIndex := rep.apply.Applied()
				aliasCmd, aliasErr := rep.apply.AppendReplicatedSchemaTransitionAlias(
					nil, proofs[m],
					sqldriver.ReplicatedSchemaTransitionAuthority{
						RequestDigest:        op,
						AuthorizationDigest:  authDigest,
						CoordinationSequence: coordSeq,
						CoordinationSource:   coordSource,
						CoordinationTarget:   coordTarget,
					},
					committedCmd, committedIndex,
				)
				if aliasErr != nil {
					return fmt.Errorf("append alias %s/%d (sourceApplied=%d committedIndex=%d): %w", g.shard, rep.memberID, proofs[m].SourceApplied, committedIndex, aliasErr)
				}
				if committedIndex > proofs[m].SourceApplied+1 {
					if pErr := rep.apply.PersistReplicatedSchemaTransitionAfterEmptySuffix(aliasCmd, proofs[m].SourceApplied, committedIndex-1); pErr != nil {
						return fmt.Errorf("persist alias empty-suffix %s/%d: %w", g.shard, rep.memberID, pErr)
					}
				} else if pErr := rep.apply.PersistReplicatedSchemaTransition(aliasCmd); pErr != nil {
					return fmt.Errorf("persist alias %s/%d: %w", g.shard, rep.memberID, pErr)
				}
				localCmd = aliasCmd
			}
			if fErr := rep.owner.FenceCommittedSchemaGeneration(ctx, g.group, committedCmd); fErr != nil {
				return fmt.Errorf("fence %s/%d: %w", g.shard, rep.memberID, fErr)
			}
			// A leader change between the record and the proposal commits an
			// empty entry first, moving the leader's transition past the index
			// it recorded.
			if bErr := sqldriver.BindReplicatedSchemaTransitionCommit(rep.vdbPath, localCmd, rep.apply.Applied()); bErr != nil {
				return fmt.Errorf("bind commit %s/%d: %w", g.shard, rep.memberID, bErr)
			}
			if _, pubErr := rep.apply.PublishReplicatedSchemaCatalog(); pubErr != nil {
				return fmt.Errorf("publish catalog %s/%d: %w", g.shard, rep.memberID, pubErr)
			}
			qDeadline := time.Now().Add(10 * time.Second)
			for {
				qErr := rep.owner.QuiesceCommittedSchemaGeneration(ctx, g.group, committedCmd)
				if qErr == nil {
					break
				}
				if time.Now().After(qDeadline) {
					return fmt.Errorf("quiesce %s/%d: %w", g.shard, rep.memberID, qErr)
				}
				time.Sleep(5 * time.Millisecond)
			}
			targetBase, targetApply, ok, actErr := sqldriver.PublishedReplicatedSchemaActivationIdentity(rep.vdbPath)
			if actErr != nil || !ok {
				return fmt.Errorf("PublishedReplicatedSchemaActivationIdentity %s/%d: ok=%t err=%v", g.shard, rep.memberID, ok, actErr)
			}
			var openOpts []sqldriver.ReplicatedOpenOptions
			if m != leaderIdx {
				openOpts = []sqldriver.ReplicatedOpenOptions{{SchemaCommittedTransition: string(committedCmd)}}
			}
			nextDB, openErr := sqldriver.OpenReplicatedShardStoreWithApply(rep.vdbPath, targetBase, targetApply, openOpts...)
			if openErr != nil {
				return fmt.Errorf("OpenReplicatedShardStoreWithApply %s/%d: %w", g.shard, rep.memberID, openErr)
			}
			bootstrap, snapErr := rep.wal.Snapshot()
			if snapErr != nil {
				_ = nextDB.Close()
				return snapErr
			}
			nextApply, gotApplyID, appErr := verified[m].OpenActivatedApply(nextDB, targetBase, bootstrap, rep.applyOpts)
			if appErr != nil || !gotApplyID.Equal(targetApply) {
				_ = nextDB.Close()
				return fmt.Errorf("OpenActivatedApply %s/%d: match=%t err=%v", g.shard, rep.memberID, gotApplyID.Equal(targetApply), appErr)
			}
			if instErr := rep.owner.InstallSchemaGeneration(ctx, g.group, nextDB, nextApply, targetBase, targetApply); instErr != nil {
				_ = nextApply.Close()
				_ = nextDB.Close()
				return fmt.Errorf("InstallSchemaGeneration %s/%d: %w", g.shard, rep.memberID, instErr)
			}
			if _, dErr := sqldriver.DrainPublishedReplicatedSchemaSource(rep.vdbPath, localCmd); dErr != nil {
				return fmt.Errorf("DrainPublishedReplicatedSchemaSource %s/%d: %w", g.shard, rep.memberID, dErr)
			}
			for {
				done, rErr := nextApply.ReclaimReplicatedSchemaCapture(ctx, localCmd, 1024)
				if rErr != nil {
					return fmt.Errorf("ReclaimReplicatedSchemaCapture %s/%d: %w", g.shard, rep.memberID, rErr)
				}
				if done {
					break
				}
			}
			rep.db = nextDB
			rep.apply = nextApply
			rep.base = targetBase
			rep.applyID = targetApply
		}
	}

	if !c.holder.PublishNewer(nextSnap) {
		return ErrStaleGeneration
	}
	return nil
}

func TestLiveRF3PGWireAlterTableFullParityMultiShardAndRestart(t *testing.T) {
	const itemsDDL = `CREATE TABLE items (id TEXT PRIMARY KEY, qty TEXT, price DOUBLE PRECISION, note TEXT, active TEXT, legacy TEXT CONSTRAINT chk_leg CHECK (legacy <> ''), tag TEXT)`
	const ordersDDL = `CREATE TABLE orders (id TEXT PRIMARY KEY, item_id TEXT REFERENCES items (id))`

	c := newLiveRF3AlterCluster(t, itemsDDL, ordersDDL)

	// Discover two deterministic keys routing to shard "left" and two to shard "right".
	snap := c.holder.Current()
	var leftKeys, rightKeys []string
	for i := 0; i < 400 && (len(leftKeys) < 3 || len(rightKeys) < 3); i++ {
		k := fmt.Sprintf("item-%03d", i)
		shard, ok := snap.routeSingleKeyShard("items", distribution.NewString(k))
		if !ok {
			continue
		}
		if shard == "left" && len(leftKeys) < 3 {
			leftKeys = append(leftKeys, k)
		} else if shard == "right" && len(rightKeys) < 3 {
			rightKeys = append(rightKeys, k)
		}
	}
	if len(leftKeys) < 3 || len(rightKeys) < 3 {
		t.Fatalf("failed to discover left/right keys: left=%v right=%v", leftKeys, rightKeys)
	}
	l1, l2, l3 := leftKeys[0], leftKeys[1], leftKeys[2]
	r1, r2 := rightKeys[0], rightKeys[1]

	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(s sqlDiagnosticWireSession, sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, s, sqlText, 30*time.Second)
	}

	// 1. Seed rows across BOTH shards (l1 on left with non-NULL note; r1 on right
	// with NULL note!) plus a referencing row in orders and a local index on tag.
	wireRequireOK(t, q(sess, fmt.Sprintf(`INSERT INTO items (id, qty, price, note, active, legacy, tag) VALUES ('%s', '10', 12.6, 'hello', 'true', 'old-l1', 't1')`, l1)), 'I')
	wireRequireOK(t, q(sess, fmt.Sprintf(`INSERT INTO items (id, qty, price, note, active, legacy, tag) VALUES ('%s', '20', 3.5, NULL, 'false', 'old-r1', 't2')`, r1)), 'I')
	wireRequireOK(t, q(sess, fmt.Sprintf(`INSERT INTO orders (id, item_id) VALUES ('ord-1', '%s')`, l1)), 'I')
	wireRequireOK(t, q(sess, `CREATE INDEX idx_tag ON items (tag)`), 'I')

	// 2. SET NOT NULL / DROP NOT NULL across multi-shard table!
	// Shard "right" has r1.note = NULL -> MUST reject with 23502 without mutating schema.
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items ALTER COLUMN note SET NOT NULL`))['C']; code != "23502" {
		t.Fatalf("SET NOT NULL with NULL on right shard SQLSTATE = %q, want 23502", code)
	}
	// Verify schema was NOT mutated (we can fix r1 and then SET NOT NULL succeeds).
	wireRequireOK(t, q(sess, fmt.Sprintf(`UPDATE items SET note = 'fixed' WHERE id = '%s'`, r1)), 'I')
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN note SET NOT NULL`), 'I')
	// Idempotent repeat is a clean no-op.
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN note SET NOT NULL`), 'I')
	// Subsequent NULL insert on left shard is rejected with 23502!
	if code := sqlDiagnosticErrorFields(t, q(sess, fmt.Sprintf(`INSERT INTO items (id, qty, price, note, active, legacy, tag) VALUES ('%s', '1', 1.0, NULL, 'true', 'x', 't')`, l2)))['C']; code != "23502" {
		t.Fatalf("NULL insert after SET NOT NULL SQLSTATE = %q, want 23502", code)
	}
	// DROP NOT NULL on PK fails with 42P16; on note succeeds and re-allows NULLs.
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items ALTER COLUMN id DROP NOT NULL`))['C']; code != "42P16" {
		t.Fatalf("DROP NOT NULL on PK SQLSTATE = %q, want 42P16", code)
	}
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN note DROP NOT NULL`), 'I')

	// 3. SET DEFAULT / DROP DEFAULT (verified via INSERT omission AND UPDATE SET col = DEFAULT)!
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN note SET DEFAULT 'pending'`), 'I')
	wireRequireOK(t, q(sess, fmt.Sprintf(`INSERT INTO items (id, qty, price, active, legacy, tag) VALUES ('%s', '7', 2.5, 'true', 'old-l2', 't3')`, l2)), 'I')
	rows := wireRows(t, q(sess, fmt.Sprintf(`SELECT note FROM items WHERE id = '%s'`, l2)))
	if len(rows) != 1 || rows[0][0] != `"pending"` {
		t.Fatalf("INSERT omitting note after SET DEFAULT = %v, want [[\"pending\"]]", rows)
	}
	wireRequireOK(t, q(sess, fmt.Sprintf(`UPDATE items SET note = DEFAULT WHERE id = '%s'`, r1)), 'I')
	rows = wireRows(t, q(sess, fmt.Sprintf(`SELECT note FROM items WHERE id = '%s'`, r1)))
	if len(rows) != 1 || rows[0][0] != `"pending"` {
		t.Fatalf("UPDATE SET note = DEFAULT = %v, want [[\"pending\"]]", rows)
	}
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN note DROP DEFAULT`), 'I')
	wireRequireOK(t, q(sess, fmt.Sprintf(`UPDATE items SET note = DEFAULT WHERE id = '%s'`, l2)), 'I')
	rows = wireRows(t, q(sess, fmt.Sprintf(`SELECT note FROM items WHERE id = '%s'`, l2)))
	if len(rows) != 1 || rows[0][0] != "<NULL>" {
		t.Fatalf("UPDATE SET note = DEFAULT after DROP DEFAULT = %v, want [[<NULL>]]", rows)
	}

	// 4. DROP COLUMN (+ IF EXISTS, guards, row key stripping across both shards, clean re-add)!
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items DROP COLUMN id`))['C']; code != "2BP01" {
		t.Fatalf("DROP COLUMN pk SQLSTATE = %q, want 2BP01", code)
	}
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items DROP COLUMN tag`))['C']; code != "2BP01" {
		t.Fatalf("DROP COLUMN indexed SQLSTATE = %q, want 2BP01", code)
	}
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items DROP COLUMN nonexistent`))['C']; code != "42703" {
		t.Fatalf("DROP COLUMN missing SQLSTATE = %q, want 42703", code)
	}
	wireRequireOK(t, q(sess, `ALTER TABLE items DROP COLUMN IF EXISTS nonexistent`), 'I')
	wireRequireOK(t, q(sess, `ALTER TABLE items DROP COLUMN legacy`), 'I')
	// Re-add legacy as INTEGER: succeeds cleanly because old TEXT values were stripped from both shards!
	wireRequireOK(t, q(sess, `ALTER TABLE items ADD COLUMN legacy INTEGER`), 'I')
	wireRequireOK(t, q(sess, fmt.Sprintf(`UPDATE items SET legacy = 77 WHERE id = '%s'`, l1)), 'I')

	// 5. ALTER COLUMN [SET DATA] TYPE [USING ...] across both shards (including 22P02 & 42804 rejection)!
	wireRequireOK(t, q(sess, fmt.Sprintf(`INSERT INTO items (id, qty, price, note, active, tag) VALUES ('%s', 'bad-int', 1.0, 'tmp', 'false', 't4')`, r2)), 'I')
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items ALTER COLUMN qty TYPE INTEGER`))['C']; code != "22P02" {
		t.Fatalf("ALTER COLUMN TYPE with invalid text row SQLSTATE = %q, want 22P02", code)
	}
	// Clean up invalid row; now convert qty TEXT -> INTEGER, price DOUBLE -> INTEGER, active TEXT -> BOOLEAN, and qty USING qty * 10!
	wireRequireOK(t, q(sess, fmt.Sprintf(`DELETE FROM items WHERE id = '%s'`, r2)), 'I')
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN qty TYPE INTEGER`), 'I')
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN price SET DATA TYPE INTEGER`), 'I')
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN active TYPE BOOLEAN`), 'I')
	wireRequireOK(t, q(sess, `ALTER TABLE items ALTER COLUMN qty TYPE INTEGER USING qty * 10`), 'I')
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items ALTER COLUMN active TYPE INTEGER`))['C']; code != "42804" {
		t.Fatalf("incompatible BOOLEAN -> INTEGER SQLSTATE = %q, want 42804", code)
	}

	// Verify converted values across BOTH shards before rename!
	gotBeforeRename := wireRows(t, q(sess, `SELECT id, qty, price, active, legacy FROM items ORDER BY id`))
	byID := make(map[string][]string, len(gotBeforeRename))
	for _, r := range gotBeforeRename {
		byID[r[0]] = r[1:]
	}
	if !slices.Equal(byID[strconv.Quote(l1)], []string{"100", "13", "true", "77"}) {
		t.Fatalf("l1 before rename = %v, want [100 13 true 77]", byID[strconv.Quote(l1)])
	}
	if !slices.Equal(byID[strconv.Quote(l2)], []string{"70", "3", "true", "<NULL>"}) {
		t.Fatalf("l2 before rename = %v, want [70 3 true <NULL>]", byID[strconv.Quote(l2)])
	}
	if !slices.Equal(byID[strconv.Quote(r1)], []string{"200", "4", "false", "<NULL>"}) {
		t.Fatalf("r1 before rename = %v, want [200 4 false <NULL>]", byID[strconv.Quote(r1)])
	}

	// 6. ALTER TABLE items RENAME TO products (+ guards & cross-table FK rewrite)!
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE no_such_tbl RENAME TO x`))['C']; code != "42P01" {
		t.Fatalf("RENAME missing table SQLSTATE = %q, want 42P01", code)
	}
	wireRequireOK(t, q(sess, `ALTER TABLE IF EXISTS no_such_tbl RENAME TO x`), 'I')
	if code := sqlDiagnosticErrorFields(t, q(sess, `ALTER TABLE items RENAME TO orders`))['C']; code != "42P07" {
		t.Fatalf("RENAME collision SQLSTATE = %q, want 42P07", code)
	}
	wireRequireOK(t, q(sess, `ALTER TABLE items RENAME TO products`), 'I')

	// Old name is now 42P01; new name serves all rows across BOTH shards!
	if code := sqlDiagnosticErrorFields(t, q(sess, `SELECT id FROM items`))['C']; code != "42P01" {
		t.Fatalf("SELECT old table name after rename SQLSTATE = %q, want 42P01", code)
	}
	gotRenamed := wireRows(t, q(sess, `SELECT id, qty, price, active FROM products ORDER BY id`))
	if len(gotRenamed) != 3 {
		t.Fatalf("SELECT products rows = %v, want 3", gotRenamed)
	}
	// Cross-table FK on orders now validates against "products"!
	if code := sqlDiagnosticErrorFields(t, q(sess, `INSERT INTO orders (id, item_id) VALUES ('ord-bad', 'does-not-exist')`))['C']; code != "23503" {
		t.Fatalf("FK violation against renamed table SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, q(sess, fmt.Sprintf(`INSERT INTO orders (id, item_id) VALUES ('ord-2', '%s')`, r1)), 'I')

	// Set a new DEFAULT before full cluster restart so we verify DEFAULT + RENAME
	// + TYPE + DROP COLUMN all persist cleanly across disk restart!
	wireRequireOK(t, q(sess, `ALTER TABLE products ALTER COLUMN note SET DEFAULT 'durable-def'`), 'I')

	// 7. FULL CLUSTER RESTART FROM DISK (all 9 Raft replicas + catalog snapshot)!
	c.restartFromDisk()
	afterRestart := openSQLDiagnosticWireSession(t, c.server)

	if code := sqlDiagnosticErrorFields(t, q(afterRestart, `SELECT id FROM items`))['C']; code != "42P01" {
		t.Fatalf("post-restart SELECT old table name SQLSTATE = %q, want 42P01", code)
	}
	gotAfter := wireRows(t, q(afterRestart, `SELECT id, qty, price, active, legacy FROM products ORDER BY id`))
	if len(gotAfter) != 3 {
		t.Fatalf("post-restart SELECT products rows = %v, want 3", gotAfter)
	}
	afterByID := make(map[string][]string, len(gotAfter))
	for _, r := range gotAfter {
		afterByID[r[0]] = r[1:]
	}
	if !slices.Equal(afterByID[strconv.Quote(l1)], []string{"100", "13", "true", "77"}) ||
		!slices.Equal(afterByID[strconv.Quote(r1)], []string{"200", "4", "false", "<NULL>"}) {
		t.Fatalf("post-restart values = %v", afterByID)
	}

	// Post-restart INSERT omitting note uses persisted DEFAULT 'durable-def', and
	// post-restart FK validation on orders -> products remains enforced!
	wireRequireOK(t, q(afterRestart, fmt.Sprintf(`INSERT INTO products (id, qty, price, active, tag) VALUES ('%s', 300, 9, true, 't5')`, l3)), 'I')
	l3Rows := wireRows(t, q(afterRestart, fmt.Sprintf(`SELECT qty, note, active FROM products WHERE id = '%s'`, l3)))
	if len(l3Rows) != 1 || !slices.Equal(l3Rows[0], []string{"300", `"durable-def"`, "true"}) {
		t.Fatalf("post-restart INSERT with persisted DEFAULT = %v, want [[300 \"durable-def\" true]]", l3Rows)
	}
	if code := sqlDiagnosticErrorFields(t, q(afterRestart, `INSERT INTO orders (id, item_id) VALUES ('ord-bad-2', 'missing-after-restart')`))['C']; code != "23503" {
		t.Fatalf("post-restart FK violation SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, q(afterRestart, fmt.Sprintf(`INSERT INTO orders (id, item_id) VALUES ('ord-3', '%s')`, l3)), 'I')
}

func wireQueryWithTimeout(t *testing.T, session sqlDiagnosticWireSession, sqlText string, timeout time.Duration) map[byte][][]byte {
	t.Helper()
	body := typedProtocolCString(nil, sqlText)
	typedProtocolPipeline(session.conn, typedProtocolFrame('Q', body))
	messages := make(map[byte][][]byte)
	for {
		if err := session.conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			t.Fatal(err)
		}
		var header [5]byte
		if _, err := io.ReadFull(session.reader, header[:]); err != nil {
			t.Fatalf("%s: %v", sqlText, err)
		}
		length := int(binary.BigEndian.Uint32(header[1:])) - 4
		if length < 0 || length > 1<<20 {
			t.Fatalf("backend message length = %d", length)
		}
		msgBody := make([]byte, length)
		if _, err := io.ReadFull(session.reader, msgBody); err != nil {
			t.Fatalf("%s: %v", sqlText, err)
		}
		messages[header[0]] = append(messages[header[0]], msgBody)
		if header[0] == 'Z' {
			return messages
		}
	}
}

var _ *bufio.Reader

func (s *Snapshot) routeSingleKeyShard(table string, scalar distribution.Scalar) (distribution.ShardID, bool) {
	_, spec, manifest, ok := s.plannerTableFor(table)
	if !ok || manifest == nil {
		return "", false
	}
	mapper := distribution.NewNativeMapperWithBucketBits(1, spec.EffectiveBucketBits())
	pt, err := mapper.PointFor([]distribution.Scalar{scalar})
	if err != nil {
		return "", false
	}
	target, ok := manifest.ResolvePointTarget(pt)
	if !ok {
		return "", false
	}
	return target.Shard, true
}

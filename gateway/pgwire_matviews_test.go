package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestFileViewStoreV1BackwardCompatAndMatViewV2Persistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compat.views")

	// 1. Hand-craft a legacy v1 VDBVIEW frame and verify FileViewStore decodes it cleanly.
	var v1 []byte
	v1 = append(v1, viewStoreMagic[:]...)
	v1 = binary.LittleEndian.AppendUint16(v1, 1) // version 1
	v1 = binary.LittleEndian.AppendUint32(v1, 1) // 1 view
	appendV1Str := func(s string) {
		v1 = binary.LittleEndian.AppendUint32(v1, uint32(len(s)))
		v1 = append(v1, s...)
	}
	appendV1Str("legacy_view")
	appendV1Str("SELECT id, name FROM users")
	v1 = binary.LittleEndian.AppendUint32(v1, 2)
	appendV1Str("uid")
	appendV1Str("uname")
	v1Sum := sha256.Sum256(v1)
	v1 = append(v1, v1Sum[:]...)
	if err := os.WriteFile(path, v1, 0o600); err != nil {
		t.Fatalf("write v1 frame: %v", err)
	}

	store1, err := NewFileViewStore(path)
	if err != nil {
		t.Fatalf("NewFileViewStore: %v", err)
	}
	loadedV1, err := store1.Load(context.Background())
	if err != nil {
		t.Fatalf("Load legacy v1 frame: %v", err)
	}
	if len(loadedV1) != 1 || loadedV1[0].Name != "legacy_view" ||
		loadedV1[0].Query != "SELECT id, name FROM users" ||
		!slices.Equal(loadedV1[0].Columns, []string{"uid", "uname"}) ||
		loadedV1[0].Materialized || loadedV1[0].Populated || loadedV1[0].BackingTable != "" {
		t.Fatalf("unexpected v1 decode: %+v", loadedV1)
	}

	// 2. Save mixed ordinary views + populated & unpopulated materialized views (v2 frame).
	mixed := []sqldriver.ViewInfo{
		{
			Name:    "legacy_view",
			Query:   "SELECT id, name FROM users",
			Columns: []string{"uid", "uname"},
		},
		{
			Name:         "mv_populated",
			Query:        "SELECT id, total FROM orders",
			Columns:      []string{"order_id", "order_total"},
			Outputs:      []string{"order_id", "order_total"},
			Materialized: true,
			Populated:    true,
			BackingTable: "__vibedb_mv_mv_populated_abcd1234_g2",
		},
		{
			Name:         "mv_unpopulated",
			Query:        "SELECT id FROM orders",
			Outputs:      []string{"id"},
			Materialized: true,
			Populated:    false,
			BackingTable: "__vibedb_mv_mv_unpopulated_11223344_g1",
		},
	}
	if err := store1.Save(context.Background(), mixed); err != nil {
		t.Fatalf("Save v2 frame: %v", err)
	}

	store2, err := NewFileViewStore(path)
	if err != nil {
		t.Fatalf("NewFileViewStore 2: %v", err)
	}
	loadedV2, err := store2.Load(context.Background())
	if err != nil {
		t.Fatalf("Load v2 frame: %v", err)
	}
	if len(loadedV2) != 3 {
		t.Fatalf("loaded v2 count = %d, want 3: %+v", len(loadedV2), loadedV2)
	}
	byName := make(map[string]sqldriver.ViewInfo, len(loadedV2))
	for _, v := range loadedV2 {
		byName[v.Name] = v
	}
	if v := byName["legacy_view"]; v.Materialized || v.Query != "SELECT id, name FROM users" {
		t.Fatalf("legacy_view mismatch: %+v", v)
	}
	if v := byName["mv_populated"]; !v.Materialized || !v.Populated ||
		v.BackingTable != "__vibedb_mv_mv_populated_abcd1234_g2" ||
		!slices.Equal(v.Outputs, []string{"order_id", "order_total"}) ||
		!slices.Equal(v.Columns, []string{"order_id", "order_total"}) {
		t.Fatalf("mv_populated mismatch: %+v", v)
	}
	if v := byName["mv_unpopulated"]; !v.Materialized || v.Populated ||
		v.BackingTable != "__vibedb_mv_mv_unpopulated_11223344_g1" ||
		!slices.Equal(v.Outputs, []string{"id"}) {
		t.Fatalf("mv_unpopulated mismatch: %+v", v)
	}

	// 3. Corruption detection fails closed.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store2.Load(context.Background()); err == nil {
		t.Fatal("expected checksum error on corrupted v2 view store")
	}
}

func TestMatViewReadRewritingAndTransparency(t *testing.T) {
	reg := newDistributedViewRegistry(nil)
	reg.views["mv_pop"] = sqldriver.ViewInfo{
		Name:         "mv_pop",
		Query:        "SELECT id, cat, price FROM items",
		Outputs:      []string{"item_id", "cat", "price"},
		Materialized: true,
		Populated:    true,
		BackingTable: "__vibedb_mv_mv_pop_12345678_g1",
	}
	reg.views["mv_empty"] = sqldriver.ViewInfo{
		Name:         "mv_empty",
		Query:        "SELECT id, cat FROM items",
		Outputs:      []string{"id", "cat"},
		Materialized: true,
		Populated:    false,
		BackingTable: "__vibedb_mv_mv_empty_87654321_g1",
	}
	reg.views["v_over_pop"] = sqldriver.ViewInfo{
		Name:  "v_over_pop",
		Query: "SELECT item_id, price FROM mv_pop WHERE cat = 'books'",
	}
	reg.views["v_over_empty"] = sqldriver.ViewInfo{
		Name:  "v_over_empty",
		Query: "SELECT id FROM mv_empty",
	}
	reg.views["mv_over_empty"] = sqldriver.ViewInfo{
		Name:         "mv_over_empty",
		Query:        "SELECT id FROM mv_empty",
		Outputs:      []string{"id"},
		Materialized: true,
		Populated:    true,
		BackingTable: "__vibedb_mv_mv_over_empty_abcdef01_g1",
	}

	// 1. Single-table SELECT * on populated matview inlines directly and hides __vibedb_mv_row.
	got, changed, err := reg.expandViewAndMatViewSQL(`SELECT * FROM mv_pop WHERE cat = 'books'`, nil)
	if err != nil || !changed {
		t.Fatalf("expand SELECT * FROM mv_pop = (%q, %v, %v)", got, changed, err)
	}
	if strings.Contains(strings.ToUpper(got), "WITH ") {
		t.Fatalf("expected transparent direct inlining without WITH CTE, got: %s", got)
	}
	if !strings.Contains(got, `"__vibedb_mv_mv_pop_12345678_g1"`) ||
		!strings.Contains(got, `"mv_pop"."item_id"`) ||
		strings.Contains(got, clusterMatViewRowIDColumn) {
		t.Fatalf("unexpected inlined matview SQL: %s", got)
	}

	// 2. Ordinary view over populated matview peels directly onto backing table.
	gotView, changed, err := reg.expandViewAndMatViewSQL(`SELECT * FROM v_over_pop WHERE price > 10`, nil)
	if err != nil || !changed {
		t.Fatalf("expand v_over_pop = (%q, %v, %v)", gotView, changed, err)
	}
	if strings.Contains(strings.ToUpper(gotView), "WITH ") ||
		!strings.Contains(gotView, `"__vibedb_mv_mv_pop_12345678_g1"`) {
		t.Fatalf("expected v_over_pop to inline onto matview backing table, got: %s", gotView)
	}

	// 3. JOIN falls back cleanly to CTE exposing only Outputs from backing table (not defining query!).
	gotJoin, changed, err := reg.expandViewAndMatViewSQL(`SELECT i.id, m.price FROM items i JOIN mv_pop m ON i.id = m.item_id`, nil)
	if err != nil || !changed {
		t.Fatalf("expand JOIN mv_pop = (%q, %v, %v)", gotJoin, changed, err)
	}
	if !strings.Contains(gotJoin, `"mv_pop" AS (SELECT "item_id", "cat", "price" FROM "__vibedb_mv_mv_pop_12345678_g1")`) {
		t.Fatalf("unexpected JOIN expansion: %s", gotJoin)
	}

	// 4. Unpopulated matview (direct, JOIN, or behind ordinary view) returns ErrMaterializedViewNotPopulated.
	for _, q := range []string{
		`SELECT id FROM mv_empty`,
		`SELECT * FROM mv_empty`,
		`SELECT i.id FROM items i JOIN mv_empty m ON i.id = m.id`,
		`SELECT id FROM v_over_empty`,
	} {
		if _, _, err := reg.expandViewAndMatViewSQL(q, nil); !errors.Is(err, sqldriver.ErrMaterializedViewNotPopulated) {
			t.Fatalf("%s: err = %v, want ErrMaterializedViewNotPopulated", q, err)
		}
	}

	// 5. Populated matview whose defining query originally referenced mv_empty STILL reads its own backing table!
	gotIndependent, changed, err := reg.expandViewAndMatViewSQL(`SELECT id FROM mv_over_empty`, nil)
	if err != nil || !changed || !strings.Contains(gotIndependent, `"__vibedb_mv_mv_over_empty_abcdef01_g1"`) {
		t.Fatalf("populated mv_over_empty should not fail on unpopulated parent mv_empty: got=(%q, %v, %v)", gotIndependent, changed, err)
	}

	// 6. CTE shadowing mv_empty must NOT trigger unpopulated matview error.
	if _, changed, err := reg.expandViewAndMatViewSQL(`WITH mv_empty AS (SELECT 1 AS a) SELECT a FROM mv_empty`, nil); err != nil || changed {
		t.Fatalf("CTE shadowing mv_empty = (changed=%v, err=%v), want (false, nil)", changed, err)
	}

	// 7. WITH RECURSIVE combined with a populated matview keeps valid WITH RECURSIVE prefix.
	gotRec, changed, err := reg.expandViewAndMatViewSQL(
		`WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2) SELECT r.n, m.cat FROM r JOIN mv_pop m ON m.price = r.n`,
		nil,
	)
	if err != nil || !changed {
		t.Fatalf("WITH RECURSIVE + matview = (%q, %v, %v)", gotRec, changed, err)
	}
	if !strings.HasPrefix(gotRec, "WITH RECURSIVE ") {
		t.Fatalf("expected WITH RECURSIVE prefix, got: %s", gotRec)
	}
	var p sqlast.Parser
	var st sqlast.Statement
	if err := p.ParseStatement(&st, gotRec); err != nil {
		t.Fatalf("re-parse expanded WITH RECURSIVE failed: %v (sql=%s)", err, gotRec)
	}

	// 8. list() excludes matviews; listMatViews() returns only matviews; ResolveSQLView skips matviews.
	if views := reg.list(); len(views) != 2 || views[0].Name != "v_over_empty" || views[1].Name != "v_over_pop" {
		t.Fatalf("list() = %+v, want only ordinary views", views)
	}
	if mvs := reg.listMatViews(); len(mvs) != 3 {
		t.Fatalf("listMatViews() count = %d, want 3", len(mvs))
	}
	if _, ok, _ := reg.ResolveSQLView("mv_pop"); ok {
		t.Fatal("ResolveSQLView must not resolve materialized view as ordinary view")
	}
}

// liveRF3MatViewHarness hosts a real multi-shard RF3 cluster with live Raft
// shard groups, dynamic RF3 table/index DDL provisioning, and real pgwire
// servers that can be restarted against the same durable FileViewStore and RF3
// cluster state.
type liveRF3MatViewHarness struct {
	t           *testing.T
	tlsAuth     *gatewayTLSAuthority
	domain      rafttransport.TrustDomain
	gatewayNode rafttransport.NodeID
	userNode    rafttransport.NodeID
	userAuth    serviceauthz.Authority

	mu           sync.Mutex
	nextAlloc    uint64
	nextPort     int
	nextSalt     byte
	nextNodeBase byte
	nextIndexID  uint64
	gen          uint64

	dists       []distribution.DistributionSpec
	placements  []distribution.TablePlacement
	manifests   []*distribution.Manifest
	endpoints   map[distribution.EndpointID]string
	indexes     []IndexDescriptor
	descriptors []ReplicatedShardDescriptor
	profiles    []ReplicatedTableProfile
	decls       []ReplicatedTableDeclaration

	holder     *CatalogHolder
	replicated *ReplicatedExecutor
	executor   *Executor
	coord      *distributedtxn.InteractiveCoordinator
}

func newLiveRF3MatViewHarness(t *testing.T) *liveRF3MatViewHarness {
	t.Helper()
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{21, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{41, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x51}
	userNode := rafttransport.NodeID{0x61}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	ordersDDL := `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, cat TEXT, amount INTEGER)`
	customersDDL := `CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, tier TEXT)`

	ordersLeft := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "orders-data",
		shard:         "left",
		allocGen:      1,
		keyRange:      leftRange,
		baseTable:     "orders",
		baseCreateSQL: ordersDDL,
		nodeBase:      0x10,
		groupSalt:     0x21,
		endpointPref:  "oleft",
	})
	ordersRight := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "orders-data",
		shard:         "right",
		allocGen:      2,
		keyRange:      rightRange,
		baseTable:     "orders",
		baseCreateSQL: ordersDDL,
		nodeBase:      0x20,
		groupSalt:     0x22,
		endpointPref:  "oright",
	})
	customersAll := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "customers-data",
		shard:         "all",
		allocGen:      3,
		keyRange:      fullRange,
		baseTable:     "customers",
		baseCreateSQL: customersDDL,
		nodeBase:      0x30,
		groupSalt:     0x23,
		endpointPref:  "cust",
	})

	ordersManifest, err := distribution.NewManifest("orders-data", 17, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"oleft-a", "oleft-b", "oleft-c"}, Range: leftRange},
		{ID: "right", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"oright-a", "oright-b", "oright-c"}, Range: rightRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	customersManifest, err := distribution.NewManifest("customers-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 3, Epoch: 11, Leaders: []distribution.EndpointID{"cust-a", "cust-b", "cust-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}

	h := &liveRF3MatViewHarness{
		t:            t,
		tlsAuth:      tlsAuth,
		domain:       domain,
		gatewayNode:  gatewayNode,
		userNode:     userNode,
		userAuth:     userAuth,
		nextAlloc:    10,
		nextPort:     31000,
		nextSalt:     0x40,
		nextNodeBase: 0x70,
		nextIndexID:  1,
		gen:          5,
		dists: []distribution.DistributionSpec{
			{Name: "orders-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "customers-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		placements: []distribution.TablePlacement{
			{Table: "orders", Distribution: "orders-data", Columns: []string{"/id"}},
			{Table: "customers", Distribution: "customers-data", Columns: []string{"/id"}},
		},
		manifests: []*distribution.Manifest{ordersManifest, customersManifest},
		endpoints: map[distribution.EndpointID]string{
			"oleft-a": "127.0.0.1:30001", "oleft-b": "127.0.0.1:30002", "oleft-c": "127.0.0.1:30003",
			"oleft-native-a": ordersLeft.rpcAddrs[0], "oleft-native-b": ordersLeft.rpcAddrs[1], "oleft-native-c": ordersLeft.rpcAddrs[2],
			"oleft-control-a": "127.0.0.1:30201", "oleft-control-b": "127.0.0.1:30202", "oleft-control-c": "127.0.0.1:30203",

			"oright-a": "127.0.0.1:30011", "oright-b": "127.0.0.1:30012", "oright-c": "127.0.0.1:30013",
			"oright-native-a": ordersRight.rpcAddrs[0], "oright-native-b": ordersRight.rpcAddrs[1], "oright-native-c": ordersRight.rpcAddrs[2],
			"oright-control-a": "127.0.0.1:30211", "oright-control-b": "127.0.0.1:30212", "oright-control-c": "127.0.0.1:30213",

			"cust-a": "127.0.0.1:30021", "cust-b": "127.0.0.1:30022", "cust-c": "127.0.0.1:30023",
			"cust-native-a": customersAll.rpcAddrs[0], "cust-native-b": customersAll.rpcAddrs[1], "cust-native-c": customersAll.rpcAddrs[2],
			"cust-control-a": "127.0.0.1:30221", "cust-control-b": "127.0.0.1:30222", "cust-control-c": "127.0.0.1:30223",
		},
		descriptors: []ReplicatedShardDescriptor{ordersLeft.descriptor, ordersRight.descriptor, customersAll.descriptor},
		profiles:    []ReplicatedTableProfile{ordersLeft.profile, customersAll.profile},
		decls: []ReplicatedTableDeclaration{
			{Table: "orders", CreateTable: ordersDDL},
			{Table: "customers", CreateTable: customersDDL},
		},
	}

	snap := h.buildSnapshotLocked()
	h.holder = NewCatalogHolder(snap)

	gatewayProfile := tlsAuth.profile(t, rafttransport.PeerIdentity{
		TrustDomain: domain, Node: gatewayNode,
	})
	dialer := &net.Dialer{}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           32,
		MaxPerEndpoint:           4,
		MaxIdlePerEndpoint:       4,
		MaxHandshakes:            16,
		MaxWaiters:               64,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = muxClient.Close() })

	replicatedExec, err := NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	h.replicated = replicatedExec
	h.executor = NewExecutor(&ReplicatedSQLTransport{Executor: replicatedExec}, h.holder, Options{})
	participants, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:   h.holder,
		Executor:  replicatedExec,
		Authority: userAuth,
		Tenant:    []byte("matview-rf3-tenant"),
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: participants,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.coord = coord
	return h
}

func (h *liveRF3MatViewHarness) buildSnapshotLocked() *Snapshot {
	cfg := distribution.ClusterConfig{
		Distributions: slices.Clone(h.dists),
		Placements:    slices.Clone(h.placements),
		Manifests:     slices.Clone(h.manifests),
	}
	epCopy := make(map[distribution.EndpointID]string, len(h.endpoints))
	for k, v := range h.endpoints {
		epCopy[k] = v
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, epCopy, h.gen,
		slices.Clone(h.indexes), nil,
		slices.Clone(h.descriptors),
		slices.Clone(h.profiles),
		slices.Clone(h.decls),
	)
	if err != nil {
		h.t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}
	return snap
}

func (h *liveRF3MatViewHarness) publishLocked() {
	h.gen++
	snap := h.buildSnapshotLocked()
	h.holder.leaseMu.Lock()
	h.holder.initLeaseTrackerLocked()
	h.holder.installSnapshotLocked(snap)
	h.holder.signalLeaseChangeLocked()
	h.holder.leaseMu.Unlock()
}

func (h *liveRF3MatViewHarness) execDDL(ctx context.Context, _ serviceauthz.Authority, text string) error {
	parsed, err := sqlast.ParseStatement(text)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	switch parsed.Kind {
	case sqlast.KindCreateTable:
		ct := parsed.CreateTable
		for _, p := range h.placements {
			if p.Table == ct.Table {
				if ct.IfNotExists {
					return nil
				}
				return fmt.Errorf("%w: %q", sqldriver.ErrTableExists, ct.Table)
			}
		}
		h.addRF3TableLocked(ct.Table, text)
		h.publishLocked()
		return nil

	case sqlast.KindDropTable:
		dt := parsed.DropTable
		found := false
		for _, p := range h.placements {
			if p.Table == dt.Table {
				found = true
				break
			}
		}
		if !found {
			if dt.IfExists {
				return nil
			}
			return fmt.Errorf("%w: %q", sqldriver.ErrTableNotFound, dt.Table)
		}
		h.removeTableLocked(dt.Table)
		h.publishLocked()
		return nil

	case sqlast.KindTruncate:
		tbl := parsed.Truncate.Table
		var createSQL string
		for _, d := range h.decls {
			if d.Table == tbl {
				createSQL = d.CreateTable
				break
			}
		}
		if createSQL == "" {
			return fmt.Errorf("%w: %q", sqldriver.ErrTableNotFound, tbl)
		}
		savedIndexes := make([]IndexDescriptor, 0)
		for _, idx := range h.indexes {
			if idx.Table == tbl {
				savedIndexes = append(savedIndexes, idx)
			}
		}
		h.removeTableLocked(tbl)
		h.addRF3TableLocked(tbl, createSQL)
		h.indexes = append(h.indexes, savedIndexes...)
		h.publishLocked()
		return nil

	case sqlast.KindCreateIndex:
		ci := parsed.CreateIndex
		found := false
		for _, p := range h.placements {
			if p.Table == ci.Table {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%w: %q", sqldriver.ErrTableNotFound, ci.Table)
		}
		idxName := ci.Name
		if idxName == "" {
			idxName = fmt.Sprintf("%s_idx_%d", ci.Table, h.nextIndexID)
		}
		for _, existing := range h.indexes {
			if existing.Table == ci.Table && existing.Name == idxName {
				if ci.IfNotExists {
					return nil
				}
				return fmt.Errorf("%w: %q", sqldriver.ErrIndexExists, idxName)
			}
		}
		paths := make([]string, len(ci.Paths))
		for i, p := range ci.Paths {
			paths[i] = string(p.AppendPointer(nil))
		}
		flags := IndexLocal
		if ci.Unique {
			flags |= IndexUnique
		}
		h.indexes = append(h.indexes, IndexDescriptor{
			IndexID:     h.nextIndexID,
			Incarnation: 1,
			Table:       ci.Table,
			Name:        idxName,
			Paths:       paths,
			Flags:       flags,
			Lifecycle:   IndexReady,
		})
		h.nextIndexID++
		h.publishLocked()
		return nil

	case sqlast.KindDropIndex:
		di := parsed.DropIndex
		removed := false
		kept := h.indexes[:0]
		for _, idx := range h.indexes {
			if idx.Name == di.Name && (!di.HasTable || idx.Table == di.Table) {
				removed = true
				continue
			}
			kept = append(kept, idx)
		}
		h.indexes = kept
		if !removed {
			if di.IfExists {
				return nil
			}
			return fmt.Errorf("%w: %q", sqldriver.ErrIndexNotFound, di.Name)
		}
		h.publishLocked()
		return nil

	default:
		return fmt.Errorf("unsupported test DDL: %s", text)
	}
}

func (h *liveRF3MatViewHarness) addRF3TableLocked(tableName, createSQL string) {
	alloc := h.nextAlloc
	h.nextAlloc++
	salt := h.nextSalt
	h.nextSalt++
	nodeBase := h.nextNodeBase
	h.nextNodeBase += 4
	portBase := h.nextPort
	h.nextPort += 10

	distName := distribution.DistributionName(fmt.Sprintf("dist-%s-%d", tableName, alloc))
	epPref := fmt.Sprintf("t%d", alloc)
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	group := startLiveRF3BundleShardGroup(h.t, h.tlsAuth, h.domain, h.gatewayNode, h.userNode, liveRF3BundleShardSpec{
		dist:          distName,
		shard:         "all",
		allocGen:      alloc,
		keyRange:      fullRange,
		baseTable:     tableName,
		baseCreateSQL: createSQL,
		nodeBase:      nodeBase,
		groupSalt:     salt,
		endpointPref:  epPref,
	})
	manifest, err := distribution.NewManifest(distName, 17, []distribution.Shard{{
		ID: "all", AllocationGeneration: distribution.ShardAllocationGeneration(alloc), Epoch: 11,
		Leaders: []distribution.EndpointID{
			distribution.EndpointID(epPref + "-a"),
			distribution.EndpointID(epPref + "-b"),
			distribution.EndpointID(epPref + "-c"),
		},
		Range: fullRange,
	}})
	if err != nil {
		h.t.Fatalf("NewManifest(%s): %v", tableName, err)
	}

	pkCol := "/id"
	if parsed, err := sqlast.ParseStatement(createSQL); err == nil && parsed.CreateTable != nil && len(parsed.CreateTable.PrimaryKey) == 1 {
		pkCol = string(parsed.CreateTable.PrimaryKey[0].AppendPointer(nil))
	}

	h.dists = append(h.dists, distribution.DistributionSpec{
		Name: distName, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
	})
	h.placements = append(h.placements, distribution.TablePlacement{
		Table: tableName, Distribution: distName, Columns: []string{pkCol},
	})
	h.manifests = append(h.manifests, manifest)
	for i, suffix := range []string{"a", "b", "c"} {
		h.endpoints[distribution.EndpointID(epPref+"-"+suffix)] = fmt.Sprintf("127.0.0.1:%d", portBase+i)
		h.endpoints[distribution.EndpointID(epPref+"-native-"+suffix)] = group.rpcAddrs[i]
		h.endpoints[distribution.EndpointID(epPref+"-control-"+suffix)] = fmt.Sprintf("127.0.0.1:%d", portBase+5+i)
	}
	h.descriptors = append(h.descriptors, group.descriptor)
	h.profiles = append(h.profiles, group.profile)
	h.decls = append(h.decls, ReplicatedTableDeclaration{Table: tableName, CreateTable: createSQL})
}

func (h *liveRF3MatViewHarness) removeTableLocked(tableName string) {
	var distName distribution.DistributionName
	keptPlacements := h.placements[:0]
	for _, p := range h.placements {
		if p.Table == tableName {
			distName = p.Distribution
			continue
		}
		keptPlacements = append(keptPlacements, p)
	}
	h.placements = keptPlacements

	keptDists := h.dists[:0]
	for _, d := range h.dists {
		if d.Name == distName {
			continue
		}
		keptDists = append(keptDists, d)
	}
	h.dists = keptDists

	keptManifests := h.manifests[:0]
	for _, m := range h.manifests {
		if m.Distribution() == distName {
			continue
		}
		keptManifests = append(keptManifests, m)
	}
	h.manifests = keptManifests

	keptDescs := h.descriptors[:0]
	for _, d := range h.descriptors {
		if d.Distribution == distName {
			continue
		}
		keptDescs = append(keptDescs, d)
	}
	h.descriptors = keptDescs

	keptProfiles := h.profiles[:0]
	for _, p := range h.profiles {
		if p.Table == tableName {
			continue
		}
		keptProfiles = append(keptProfiles, p)
	}
	h.profiles = keptProfiles

	keptDecls := h.decls[:0]
	for _, d := range h.decls {
		if d.Table == tableName {
			continue
		}
		keptDecls = append(keptDecls, d)
	}
	h.decls = keptDecls

	keptIndexes := h.indexes[:0]
	for _, idx := range h.indexes {
		if idx.Table == tableName {
			continue
		}
		keptIndexes = append(keptIndexes, idx)
	}
	h.indexes = keptIndexes
}

// execAutocommitWrite executes a gateway Query against the live RF3 cluster via
// an ephemeral InteractiveCoordinator transaction so standalone pgwire reads
// run directly through ReplicatedSQLTransport (including transparent inlining)
// while writes commit durably to live RF3 Raft groups.
func (h *liveRF3MatViewHarness) execAutocommitWrite(ctx context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
	args := make([]any, len(q.Params))
	for i, p := range q.Params {
		switch p.Kind {
		case shardservice.ParamNull:
			args[i] = nil
		case shardservice.ParamBool:
			args[i] = p.Bool
		case shardservice.ParamString, shardservice.ParamDocument:
			args[i] = string(p.Bytes)
		case shardservice.ParamNumber:
			n, err := strconv.ParseInt(string(p.Bytes), 10, 64)
			if err == nil {
				args[i] = n
			} else {
				f, ferr := strconv.ParseFloat(string(p.Bytes), 64)
				if ferr != nil {
					return nil, ferr
				}
				args[i] = f
			}
		default:
			return nil, fmt.Errorf("unsupported param kind %d", p.Kind)
		}
	}
	dtx, err := h.executor.BeginDistributedTx(ctx, h.coord, sqldriver.TxOptions{})
	if err != nil {
		return nil, err
	}
	res, returningDocs, err := dtx.ExecSQLWithReturning(ctx, q.SQL, args)
	if err != nil {
		_ = dtx.Rollback(ctx)
		return nil, err
	}
	if _, err := dtx.Commit(ctx); err != nil {
		return nil, err
	}
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  res.RowsAffected,
		ReturningDocs: returningDocs,
	}, nil
}

func (h *liveRF3MatViewHarness) openServer(t *testing.T, viewStore DistributedViewStore, withDirectWrite bool) (*pgwire.Server, *PostgreSQLBackend) {
	t.Helper()
	backend := &PostgreSQLBackend{
		Executor:       h.executor,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return h.userAuth, nil },
		DistributedTxn: h.coord,
		DDL:            h.execDDL,
		ViewStore:      viewStore,
	}
	if withDirectWrite {
		backend.Write = h.execAutocommitWrite
	}
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	return server, backend
}

func wireColumnNames(t *testing.T, msgs map[byte][][]byte) []string {
	t.Helper()
	if len(msgs['E']) != 0 {
		t.Fatalf("unexpected error: %+v", sqlDiagnosticErrorFields(t, msgs))
	}
	if len(msgs['T']) == 0 {
		t.Fatalf("missing RowDescription message")
	}
	body := msgs['T'][0]
	if len(body) < 2 {
		t.Fatalf("truncated RowDescription")
	}
	n := int(binary.BigEndian.Uint16(body[:2]))
	pos := 2
	cols := make([]string, 0, n)
	for i := 0; i < n; i++ {
		nul := strings.IndexByte(string(body[pos:]), 0)
		if nul < 0 {
			t.Fatalf("unterminated column name in RowDescription")
		}
		cols = append(cols, string(body[pos:pos+nul]))
		pos += nul + 1 + 18 // 4 tableOID + 2 attnum + 4 typeOID + 2 typlen + 4 typmod + 2 format
	}
	return cols
}

func TestLiveRF3MaterializedViewFullLifecycleAndRefresh(t *testing.T) {
	h := newLiveRF3MatViewHarness(t)
	viewStorePath := filepath.Join(t.TempDir(), "cluster.views")
	viewStore1, err := NewFileViewStore(viewStorePath)
	if err != nil {
		t.Fatalf("NewFileViewStore 1: %v", err)
	}
	server1, _ := h.openServer(t, viewStore1, true)
	defer func() {
		if server1 != nil {
			_ = server1.Close()
		}
	}()
	c := openSQLDiagnosticWireSession(t, server1)

	// 1. Seed base tables across multiple RF3 shards.
	wireRequireOK(t, c.query(t, `INSERT INTO customers (id, name, tier) VALUES (1, 'Alice', 'gold'), (2, 'Bob', 'silver')`), 'I')
	wireRequireOK(t, c.query(t, `INSERT INTO orders (id, customer_id, cat, amount) VALUES (1, 1, 'books', 10), (2, 1, 'books', 25), (3, 2, 'games', 50), (100, 1, 'games', 40)`), 'I')

	// Verify base table has 4 rows across both orders shards.
	if rows := wireRows(t, c.query(t, `SELECT COUNT(*) FROM orders`)); len(rows) != 1 || rows[0][0] != "4" {
		t.Fatalf("orders count = %v, want [[4]]", rows)
	}

	// 2. CREATE MATERIALIZED VIEW ... WITH NO DATA + column list aliases.
	if tag := wireCommandTag(t, c.query(t, `CREATE MATERIALIZED VIEW mv_empty (order_id, cust_id, amount) AS SELECT id, customer_id, amount FROM orders WITH NO DATA`)); tag != "CREATE MATERIALIZED VIEW" {
		t.Fatalf("CREATE MATERIALIZED VIEW tag = %q, want CREATE MATERIALIZED VIEW", tag)
	}

	// Unpopulated matview returns SQLSTATE 55000 across SELECT, SELECT *, JOIN, explicit tx, INSERT...SELECT, and ordinary view.
	requireWireSQLState(t, "SELECT unpopulated mv", c.query(t, `SELECT order_id FROM mv_empty`), "55000")
	requireWireSQLState(t, "SELECT * unpopulated mv", c.query(t, `SELECT * FROM mv_empty`), "55000")
	requireWireSQLState(t, "JOIN unpopulated mv", c.query(t, `SELECT c.name, m.amount FROM customers c JOIN mv_empty m ON c.id = m.cust_id`), "55000")
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	requireWireSQLState(t, "tx SELECT unpopulated mv", c.query(t, `SELECT order_id FROM mv_empty`), "55000")
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
	requireWireSQLState(t, "INSERT SELECT unpopulated mv", c.query(t, `INSERT INTO customers (id, name, tier) SELECT order_id, 'x', 'y' FROM mv_empty`), "55000")

	wireRequireOK(t, c.query(t, `CREATE VIEW v_over_empty AS SELECT order_id, amount FROM mv_empty`), 'I')
	requireWireSQLState(t, "ordinary view over unpopulated mv", c.query(t, `SELECT * FROM v_over_empty`), "55000")
	requireWireSQLState(t, "ANALYZE unpopulated mv", c.query(t, `ANALYZE mv_empty`), "55000")
	requireWireSQLState(t, "ANALYZE ordinary view", c.query(t, `ANALYZE v_over_empty`), "42809")

	// pg_matviews & pg_class introspection while unpopulated; pg_tables & pg_views exclude matview and backing table.
	matStarMsgs := c.query(t, `SELECT * FROM pg_matviews`)
	matCols := wireColumnNames(t, matStarMsgs)
	wantMatCols := []string{"schemaname", "matviewname", "matviewowner", "tablespace", "hasindexes", "ispopulated", "definition"}
	if !slices.Equal(matCols, wantMatCols) {
		t.Fatalf("SELECT * FROM pg_matviews columns = %v, want %v", matCols, wantMatCols)
	}
	matRows := wireRows(t, matStarMsgs)
	if len(matRows) != 1 || matRows[0][0] != "public" || matRows[0][1] != "mv_empty" || matRows[0][5] != "false" ||
		matRows[0][6] != "SELECT id, customer_id, amount FROM orders" {
		t.Fatalf("pg_matviews before refresh = %v", matRows)
	}
	classRows := wireRows(t, c.query(t, `SELECT relname, relkind, relispopulated FROM pg_catalog.pg_class WHERE relkind = 'm'`))
	if len(classRows) != 1 || !slices.Equal(classRows[0], []string{"mv_empty", "m", "false"}) {
		t.Fatalf("pg_class relkind='m' before refresh = %v, want [[mv_empty m false]]", classRows)
	}
	for _, r := range wireRows(t, c.query(t, `SELECT tablename FROM pg_tables`)) {
		if r[0] == "mv_empty" || strings.HasPrefix(r[0], clusterMatViewBackingPrefix) {
			t.Fatalf("pg_tables leaked matview or backing table: %q", r[0])
		}
	}
	for _, r := range wireRows(t, c.query(t, `SELECT viewname FROM pg_views`)) {
		if r[0] == "mv_empty" {
			t.Fatalf("pg_views leaked matview: %q", r[0])
		}
	}

	// 3. REFRESH MATERIALIZED VIEW populates mv_empty; SELECT * exposes ONLY declared columns (hiding __vibedb_mv_row).
	if tag := wireCommandTag(t, c.query(t, `REFRESH MATERIALIZED VIEW mv_empty`)); tag != "REFRESH MATERIALIZED VIEW" {
		t.Fatalf("REFRESH tag = %q, want REFRESH MATERIALIZED VIEW", tag)
	}
	mvEmptyMsgs := c.query(t, `SELECT * FROM mv_empty ORDER BY order_id`)
	if cols := wireColumnNames(t, mvEmptyMsgs); !slices.Equal(cols, []string{"order_id", "cust_id", "amount"}) {
		t.Fatalf("SELECT * FROM mv_empty columns = %v, want [order_id cust_id amount]", cols)
	}
	mvEmptyRows := wireRows(t, mvEmptyMsgs)
	if len(mvEmptyRows) != 4 || mvEmptyRows[0][0] != "1" || mvEmptyRows[3][0] != "100" {
		t.Fatalf("mv_empty rows = %v, want 4 ordered rows", mvEmptyRows)
	}
	// Ordinary view over mv_empty now succeeds cleanly.
	if vRows := wireRows(t, c.query(t, `SELECT order_id FROM v_over_empty ORDER BY order_id`)); len(vRows) != 4 {
		t.Fatalf("v_over_empty rows = %v, want 4", vRows)
	}
	// pg_attribute lists only declared columns (no __vibedb_mv_row).
	attrRows := wireRows(t, c.query(t, `SELECT a.attname FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON a.attrelid = c.oid WHERE c.relname = 'mv_empty' AND a.attnum > 0 ORDER BY a.attnum`))
	wantAttrs := [][]string{{"order_id"}, {"cust_id"}, {"amount"}}
	if len(attrRows) != len(wantAttrs) {
		t.Fatalf("pg_attribute(mv_empty) = %v, want %v", attrRows, wantAttrs)
	}
	for i := range wantAttrs {
		if attrRows[i][0] != wantAttrs[i][0] {
			t.Fatalf("pg_attribute(mv_empty)[%d] = %v, want %v", i, attrRows[i], wantAttrs[i])
		}
	}

	// 4. CREATE MATERIALIZED VIEW (default WITH DATA) over multi-shard JOIN + aggregate + ordinary view.
	wireRequireOK(t, c.query(t, `CREATE VIEW v_big_orders AS SELECT id, customer_id, amount FROM orders WHERE amount >= 20`), 'I')
	if tag := wireCommandTag(t, c.query(t, `
		CREATE MATERIALIZED VIEW mv_customer_totals (customer_name, order_count, total_amount) AS
		SELECT c.name, COUNT(*) AS cnt, SUM(o.amount) AS total
		FROM customers c
		JOIN v_big_orders o ON c.id = o.customer_id
		GROUP BY c.name
	`)); tag != "CREATE MATERIALIZED VIEW" {
		t.Fatalf("CREATE MATERIALIZED VIEW mv_customer_totals tag = %q", tag)
	}

	// IF NOT EXISTS is a no-op; collisions return 42P07.
	wireRequireOK(t, c.query(t, `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_customer_totals (a, b, c) AS SELECT 1, 2, 3`), 'I')
	requireWireSQLState(t, "duplicate matview", c.query(t, `CREATE MATERIALIZED VIEW mv_customer_totals AS SELECT id FROM orders`), "42P07")
	requireWireSQLState(t, "collide with table", c.query(t, `CREATE MATERIALIZED VIEW orders AS SELECT id FROM customers`), "42P07")
	requireWireSQLState(t, "collide with view", c.query(t, `CREATE MATERIALIZED VIEW v_big_orders AS SELECT id FROM customers`), "42P07")

	// Verify initial materialized snapshot (Alice: 25+40=65 count=2; Bob: 50 count=1).
	totRows := wireRows(t, c.query(t, `SELECT customer_name, order_count, total_amount FROM mv_customer_totals ORDER BY customer_name`))
	wantInitial := [][]string{
		{`"Alice"`, "2", "65"},
		{`"Bob"`, "1", "50"},
	}
	if len(totRows) != 2 || !slices.Equal(totRows[0], wantInitial[0]) || !slices.Equal(totRows[1], wantInitial[1]) {
		t.Fatalf("initial mv_customer_totals = %v, want %v", totRows, wantInitial)
	}

	// EXPLAIN, ANALYZE, and CREATE INDEX on populated matview.
	explainRows := wireRows(t, c.query(t, `EXPLAIN SELECT customer_name, total_amount FROM mv_customer_totals WHERE customer_name = 'Alice'`))
	if len(explainRows) == 0 {
		t.Fatal("EXPLAIN on matview returned 0 rows")
	}
	wireRequireOK(t, c.query(t, `ANALYZE mv_customer_totals`), 'I')
	wireRequireOK(t, c.query(t, `CREATE INDEX idx_mv_cust_name ON mv_customer_totals (customer_name)`), 'I')
	idxCheck := wireRows(t, c.query(t, `SELECT hasindexes, ispopulated FROM pg_catalog.pg_matviews WHERE matviewname = 'mv_customer_totals'`))
	if len(idxCheck) != 1 || idxCheck[0][0] != "true" || idxCheck[0][1] != "true" {
		t.Fatalf("pg_matviews after CREATE INDEX = %v, want [[true true]]", idxCheck)
	}

	// 5. Mutate base tables -> matview retains its frozen snapshot (proving no defining-query re-execution!).
	wireRequireOK(t, c.query(t, `INSERT INTO orders (id, customer_id, cat, amount) VALUES (200, 1, 'books', 35), (201, 2, 'games', 100)`), 'I')
	staleRows := wireRows(t, c.query(t, `SELECT customer_name, order_count, total_amount FROM mv_customer_totals ORDER BY customer_name`))
	if len(staleRows) != 2 || !slices.Equal(staleRows[0], wantInitial[0]) || !slices.Equal(staleRows[1], wantInitial[1]) {
		t.Fatalf("stale mv_customer_totals changed before REFRESH: got %v, want %v", staleRows, wantInitial)
	}

	// 6. REFRESH MATERIALIZED VIEW CONCURRENTLY with concurrent reader goroutine verifying atomicity!
	var stop atomic.Bool
	var readErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		readerSess := openSQLDiagnosticWireSession(t, server1)
		for !stop.Load() {
			msgs := readerSess.query(t, `SELECT SUM(total_amount) FROM mv_customer_totals`)
			if len(msgs['E']) != 0 {
				readErr.Store(fmt.Errorf("concurrent read failed: %+v", sqlDiagnosticErrorFields(t, msgs)))
				return
			}
			r := wireRows(t, msgs)
			if len(r) != 1 || (r[0][0] != "115" && r[0][0] != "250") {
				readErr.Store(fmt.Errorf("concurrent reader observed partial sum %v (want 115 or 250)", r))
				return
			}
		}
	}()

	if tag := wireCommandTag(t, c.query(t, `REFRESH MATERIALIZED VIEW CONCURRENTLY mv_customer_totals`)); tag != "REFRESH MATERIALIZED VIEW" {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("REFRESH CONCURRENTLY tag = %q", tag)
	}
	stop.Store(true)
	wg.Wait()
	if v := readErr.Load(); v != nil {
		t.Fatalf("concurrent reader error: %v", v)
	}

	// Refreshed snapshot sees Alice: 65+35=100 (count=3), Bob: 50+100=150 (count=2), and index is preserved!
	freshRows := wireRows(t, c.query(t, `SELECT customer_name, order_count, total_amount FROM mv_customer_totals ORDER BY customer_name`))
	wantFresh := [][]string{
		{`"Alice"`, "3", "100"},
		{`"Bob"`, "2", "150"},
	}
	if len(freshRows) != 2 || !slices.Equal(freshRows[0], wantFresh[0]) || !slices.Equal(freshRows[1], wantFresh[1]) {
		t.Fatalf("refreshed mv_customer_totals = %v, want %v", freshRows, wantFresh)
	}
	idxAfterRefresh := wireRows(t, c.query(t, `SELECT hasindexes, ispopulated FROM pg_catalog.pg_matviews WHERE matviewname = 'mv_customer_totals'`))
	if len(idxAfterRefresh) != 1 || idxAfterRefresh[0][0] != "true" || idxAfterRefresh[0][1] != "true" {
		t.Fatalf("pg_matviews after REFRESH = %v, want [[true true]]", idxAfterRefresh)
	}

	// 7. REFRESH MATERIALIZED VIEW ... WITH NO DATA marks unpopulated again.
	wireRequireOK(t, c.query(t, `REFRESH MATERIALIZED VIEW mv_empty WITH NO DATA`), 'I')
	requireWireSQLState(t, "SELECT after REFRESH WITH NO DATA", c.query(t, `SELECT order_id FROM mv_empty`), "55000")

	// 8. DML & wrong-object-type DDL refusals (SQLSTATE 42809 / 42P01 / 2BP01).
	for _, stmt := range []string{
		`INSERT INTO mv_customer_totals (customer_name, order_count, total_amount) VALUES ('Eve', 1, 10)`,
		`UPDATE mv_customer_totals SET order_count = 99 WHERE customer_name = 'Alice'`,
		`DELETE FROM mv_customer_totals WHERE customer_name = 'Alice'`,
		`MERGE INTO mv_customer_totals USING customers ON mv_customer_totals.customer_name = customers.name WHEN MATCHED THEN DELETE`,
		`TRUNCATE TABLE mv_customer_totals`,
		`DROP VIEW mv_customer_totals`,
		`DROP VIEW IF EXISTS mv_customer_totals`,
		`DROP TABLE mv_customer_totals`,
		`ALTER TABLE mv_customer_totals ADD COLUMN note TEXT`,
		`DROP MATERIALIZED VIEW orders`,
		`DROP MATERIALIZED VIEW IF EXISTS orders`,
		`DROP MATERIALIZED VIEW v_big_orders`,
		`DROP MATERIALIZED VIEW IF EXISTS v_big_orders`,
		`REFRESH MATERIALIZED VIEW orders`,
		`REFRESH MATERIALIZED VIEW v_big_orders`,
	} {
		requireWireSQLState(t, stmt, c.query(t, stmt), "42809")
	}
	requireWireSQLState(t, "DROP missing matview", c.query(t, `DROP MATERIALIZED VIEW no_such_mv`), "42P01")
	requireWireSQLState(t, "REFRESH missing matview", c.query(t, `REFRESH MATERIALIZED VIEW no_such_mv`), "42P01")
	wireRequireOK(t, c.query(t, `DROP MATERIALIZED VIEW IF EXISTS no_such_mv`), 'I')
	requireWireSQLState(t, "DROP matview with dependent view", c.query(t, `DROP MATERIALIZED VIEW mv_empty`), "2BP01")

	// 9. Simulate gateway restart against the same FileViewStore + RF3 backing tables!
	_ = server1.Close()
	server1 = nil

	viewStore2, err := NewFileViewStore(viewStorePath)
	if err != nil {
		t.Fatalf("NewFileViewStore 2: %v", err)
	}
	server2, _ := h.openServer(t, viewStore2, true)
	defer server2.Close()
	c2 := openSQLDiagnosticWireSession(t, server2)

	reloadedRows := wireRows(t, c2.query(t, `SELECT customer_name, order_count, total_amount FROM mv_customer_totals ORDER BY customer_name`))
	if len(reloadedRows) != 2 || !slices.Equal(reloadedRows[0], wantFresh[0]) || !slices.Equal(reloadedRows[1], wantFresh[1]) {
		t.Fatalf("mv_customer_totals after gateway restart = %v, want %v", reloadedRows, wantFresh)
	}
	requireWireSQLState(t, "unpopulated mv_empty after restart", c2.query(t, `SELECT order_id FROM mv_empty`), "55000")

	reloadedCatalog := wireRows(t, c2.query(t, `SELECT matviewname, ispopulated, hasindexes FROM pg_catalog.pg_matviews ORDER BY matviewname`))
	wantCatalog := [][]string{
		{"mv_customer_totals", "true", "true"},
		{"mv_empty", "false", "false"},
	}
	if len(reloadedCatalog) != 2 || !slices.Equal(reloadedCatalog[0], wantCatalog[0]) || !slices.Equal(reloadedCatalog[1], wantCatalog[1]) {
		t.Fatalf("pg_matviews after restart = %v, want %v", reloadedCatalog, wantCatalog)
	}
	reloadedClass := wireRows(t, c2.query(t, `SELECT relname, relkind, relispopulated FROM pg_catalog.pg_class WHERE relkind = 'm' ORDER BY relname`))
	wantClass := [][]string{
		{"mv_customer_totals", "m", "true"},
		{"mv_empty", "m", "false"},
	}
	if len(reloadedClass) != 2 || !slices.Equal(reloadedClass[0], wantClass[0]) || !slices.Equal(reloadedClass[1], wantClass[1]) {
		t.Fatalf("pg_class relkind='m' after restart = %v, want %v", reloadedClass, wantClass)
	}

	// 10. Clean DROP MATERIALIZED VIEW removes metadata and drops backing RF3 tables.
	wireRequireOK(t, c2.query(t, `DROP VIEW v_over_empty`), 'I')
	if tag := wireCommandTag(t, c2.query(t, `DROP MATERIALIZED VIEW mv_empty`)); tag != "DROP MATERIALIZED VIEW" {
		t.Fatalf("DROP MATERIALIZED VIEW mv_empty tag = %q", tag)
	}
	if tag := wireCommandTag(t, c2.query(t, `DROP MATERIALIZED VIEW mv_customer_totals`)); tag != "DROP MATERIALIZED VIEW" {
		t.Fatalf("DROP MATERIALIZED VIEW mv_customer_totals tag = %q", tag)
	}
	if rows := wireRows(t, c2.query(t, `SELECT * FROM pg_matviews`)); len(rows) != 0 {
		t.Fatalf("pg_matviews after DROP = %v, want empty", rows)
	}
	snap := h.holder.Current()
	for _, prof := range snap.ReplicatedTableProfiles() {
		if isMatViewBackingTable(prof.Table) {
			t.Fatalf("backing table %q was not dropped after DROP MATERIALIZED VIEW", prof.Table)
		}
	}
	requireWireSQLState(t, "SELECT dropped matview", c2.query(t, `SELECT * FROM mv_customer_totals`), "42P01")
}

func TestLiveRF3MaterializedViewBatchChunkingAndDistributedTxnOnlyBackend(t *testing.T) {
	h := newLiveRF3MatViewHarness(t)
	// Test DistributedTxn-only backend (Write == nil) AND batch chunking > MaxDistinctMutations (64)!
	server, _ := h.openServer(t, nil, false)
	defer server.Close()
	c := openSQLDiagnosticWireSession(t, server)

	totalRows := replicatedstate.MaxDistinctMutations + 25 // 89 rows > 64 per-batch limit
	for batchStart := 1; batchStart <= totalRows; batchStart += 20 {
		var b strings.Builder
		b.WriteString("INSERT INTO orders (id, customer_id, cat, amount) VALUES ")
		batchEnd := min(batchStart+19, totalRows)
		for id := batchStart; id <= batchEnd; id++ {
			if id > batchStart {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, %d, 'c%d', %d)", id, (id%3)+1, id%4, id*10)
		}
		wireRequireOK(t, c.query(t, b.String()), 'I')
	}

	// Create materialized view with SELECT * over declared cluster table (auto-expands columns) and >64 rows.
	wireRequireOK(t, c.query(t, `CREATE MATERIALIZED VIEW mv_all_orders AS SELECT * FROM orders`), 'I')

	cntRows := wireRows(t, c.query(t, `SELECT COUNT(*) FROM mv_all_orders`))
	if len(cntRows) != 1 || cntRows[0][0] != strconv.Itoa(totalRows) {
		t.Fatalf("mv_all_orders count = %v, want [[%d]]", cntRows, totalRows)
	}
	cols := wireColumnNames(t, c.query(t, `SELECT * FROM mv_all_orders LIMIT 1`))
	if slices.Contains(cols, clusterMatViewRowIDColumn) || len(cols) != 4 {
		t.Fatalf("SELECT * FROM mv_all_orders columns = %v, want 4 declared columns without %q", cols, clusterMatViewRowIDColumn)
	}

	// Also test local scalar materialized view (no base tables) + REFRESH.
	wireRequireOK(t, c.query(t, `CREATE MATERIALIZED VIEW mv_const (k, v) AS SELECT 42, 'hello'`), 'I')
	constRows := wireRows(t, c.query(t, `SELECT k, v FROM mv_const`))
	if len(constRows) != 1 || constRows[0][0] != "42" || constRows[0][1] != `"hello"` {
		t.Fatalf("mv_const = %v, want [[42 \"hello\"]]", constRows)
	}
}

func TestRefreshJobCancelBeforePublish(t *testing.T) {
	h := newLiveRF3MatViewHarness(t)
	server, b := h.openServer(t, nil, true)
	defer server.Close()
	ctx := t.Context()
	s, err := b.OpenSession(ctx, pgwire.SessionIdentity{User: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	inspector, err := b.OpenSession(ctx, pgwire.SessionIdentity{User: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	defer inspector.Close()
	exec := func(text string) {
		if _, err := s.Exec(ctx, text); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
	}
	exec("INSERT INTO customers (id, name, tier) VALUES (1, 'Alice', 'gold')")
	exec("CREATE MATERIALIZED VIEW frozen AS SELECT id FROM customers")
	old, ok := b.viewRegistry().lookupRelation("frozen")
	if !ok {
		t.Fatal("missing materialized view")
	}
	exec("INSERT INTO customers (id, name, tier) VALUES (2, 'Bob', 'silver')")
	write := b.Write
	cancelled := false
	b.Write = func(c context.Context, a serviceauthz.Authority, q Query) (*Result, error) {
		result, err := write(c, a, q)
		if err != nil {
			return result, err
		}
		jobs, e := inspector.Jobs(ctx)
		if e != nil {
			t.Fatal(e)
		}
		for _, j := range jobs {
			if j.Operation == "REFRESH MATERIALIZED VIEW" && j.State == "running" && j.Table == "frozen" {
				cancelled, e = inspector.CancelJob(ctx, j.ID)
				if e != nil {
					t.Fatal(e)
				}
				break
			}
		}
		return result, nil
	}
	if _, err := s.Exec(ctx, "REFRESH MATERIALIZED VIEW frozen"); !cancelled || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled=%v err=%v", cancelled, err)
	}
	b.Write = write
	cur, _ := b.viewRegistry().lookupRelation("frozen")
	if cur.BackingTable != old.BackingTable {
		t.Fatal("published cancelled generation")
	}
	check := func(want int64) {
		rows, err := inspector.Query(ctx, "SELECT COUNT(*) FROM frozen")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatal("no count")
		}
		if n, ok := rows.Cell(0).Int64(); !ok || n != want {
			t.Fatalf("rows=%d want %d", n, want)
		}
	}
	check(1)
	exec("REFRESH MATERIALIZED VIEW frozen")
	check(2)
}

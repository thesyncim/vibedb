//go:build !norepl

package driver

import (
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// Temporary test-only compatibility bridge keeping the unmoved !norepl tests
// inside package driver compiling and passing until Shards S1/S2/S3 relocate
// them to clusterdriver.

func init() {
	RegisterClusterSeam(testCompatClusterSeam{})
}

type testCompatClusterSeam struct{}

func (testCompatClusterSeam) Enabled() bool           { return true }
func (testCompatClusterSeam) Codec() ClusterCodec     { return nil }
func (testCompatClusterSeam) Routing() RoutingSeam    { return testCompatRoutingSeam{} }
func (testCompatClusterSeam) SystemTableName() string { return clusterSystemTableName }
func (testCompatClusterSeam) TransitionCaptureTableName() string {
	return clusterTransitionCaptureTableName
}
func (testCompatClusterSeam) MigrateCatalogFormat(c CatalogHost) (int, error) {
	return repldriver.MigrateCatalogFormatOnOpen(testCompatCatalogHost{c: c})
}
func (testCompatClusterSeam) ValidateDatabase(DriverHost) error { return nil }
func (testCompatClusterSeam) HasReplicatedBinding(c CatalogHost) bool {
	return c != nil && c.HasReplicatedShardStore()
}
func (testCompatClusterSeam) HasActiveApply(DriverHost) bool      { return false }
func (testCompatClusterSeam) HasActiveChildStage(DriverHost) bool { return false }

func wrapTestCompatErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, repldriver.ErrCrossShardWrite):
		return errors.Join(err, ErrCrossShardWrite)
	case errors.Is(err, repldriver.ErrShardKeyImmutable):
		return errors.Join(err, ErrShardKeyImmutable)
	case errors.Is(err, repldriver.ErrScatterWrite):
		return errors.Join(err, ErrScatterWrite)
	case errors.Is(err, repldriver.ErrShardKeyNotLocal):
		return errors.Join(err, ErrShardKeyNotLocal)
	default:
		return err
	}
}

type testCompatRoutingAdapter struct {
	inner    *repldriver.ClusterRouting
	bindings map[string]*PlacementBinding
}

func (a *testCompatRoutingAdapter) Binding(table string) *PlacementBinding {
	raw := a.inner.Binding(table)
	if raw == nil {
		return nil
	}
	if b, ok := a.bindings[table]; ok && b.Raw() == raw {
		return b
	}
	b := NewPlacementBinding(raw)
	a.bindings[table] = b
	return b
}
func (a *testCompatRoutingAdapter) ValidatePlacementLocality(table string, pk []string) error {
	return wrapTestCompatErr(a.inner.ValidatePlacementLocality(table, pk))
}
func (a *testCompatRoutingAdapter) ValidateUniqueIndexLocality(table, idx string, paths []string) error {
	return wrapTestCompatErr(a.inner.ValidateUniqueIndexLocality(table, idx, paths))
}
func (a *testCompatRoutingAdapter) ValidateOpenedSchema(host DriverHost) error {
	return wrapTestCompatErr(a.inner.ValidateOpenedSchema(testCompatDriverHost{h: host}))
}

type testCompatRoutingSeam struct{}

func testCompatRouter(host ConnHost) *replread.Router {
	if r, ok := host.ClusterRouterRaw().(*replread.Router); ok && r != nil {
		return r
	}
	r := replread.NewRouter()
	host.SetClusterRouter(r)
	return r
}

func (testCompatRoutingSeam) AddPreflight(raw any, state *InsertPreflight, doc []byte, row int) error {
	b, ok := raw.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return nil
	}
	ps, ok := state.State.(*repldriver.InsertPreflightState)
	if !ok || ps == nil {
		ps = &repldriver.InsertPreflightState{}
		state.State = ps
	}
	if row == 0 {
		*ps = repldriver.InsertPreflightState{Text: state.Text}
	} else {
		ps.Text = state.Text
	}
	err := ps.Add(b, doc, row)
	state.Text = ps.Text
	return wrapTestCompatErr(err)
}

func (testCompatRoutingSeam) CheckUpsertShardKeyImmutable(host ConnHost, raw any, current, replacement []byte) error {
	b, ok := raw.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return nil
	}
	return wrapTestCompatErr(replread.CheckUpsertShardKeyImmutable(b, testCompatRouter(host), current, replacement))
}

func (testCompatRoutingSeam) RouteUpdateInto(host ConnHost, raw any, stmt *query.DMLStatement, args []any, doc, text []byte) ([]byte, error) {
	b, ok := raw.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return text, nil
	}
	out, err := replread.RouteUpdateInto(b, testCompatRouter(host), stmt, args, doc, text)
	return out, wrapTestCompatErr(err)
}

func (testCompatRoutingSeam) RouteDelete(host ConnHost, raw any, stmt *query.DMLStatement, args []any) error {
	b, ok := raw.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return nil
	}
	return wrapTestCompatErr(replread.RouteDelete(b, testCompatRouter(host), stmt, args))
}

type testCompatCatalogHost struct{ c CatalogHost }

func (h testCompatCatalogHost) ExtensionRaw(k string) json.RawMessage { return h.c.ExtensionRaw(k) }
func (h testCompatCatalogHost) SetExtensionRaw(k string, v json.RawMessage) {
	h.c.SetExtensionRaw(k, v)
}
func (h testCompatCatalogHost) HasClusterBinding() bool       { return h.c.HasClusterBinding() }
func (h testCompatCatalogHost) HasShardStore() bool           { return h.c.HasShardStore() }
func (h testCompatCatalogHost) HasShardStoreFence() bool      { return h.c.HasShardStoreFence() }
func (h testCompatCatalogHost) HasReplicatedShardStore() bool { return h.c.HasReplicatedShardStore() }
func (h testCompatCatalogHost) HasReplicatedApply() bool      { return h.c.HasReplicatedApply() }
func (h testCompatCatalogHost) HasReplicatedChildApply() bool { return h.c.HasReplicatedChildApply() }
func (h testCompatCatalogHost) FormatVersion() string         { return h.c.FormatVersion() }
func (h testCompatCatalogHost) SetFormatVersion(v string)     { h.c.SetFormatVersion(v) }
func (h testCompatCatalogHost) TableCount() int               { return h.c.TableCount() }
func (h testCompatCatalogHost) ViewCount() int                { return h.c.ViewCount() }
func (h testCompatCatalogHost) EnsureObjectMaps()             { h.c.EnsureObjectMaps() }
func (h testCompatCatalogHost) TableMeta(name string) (repldriver.TableMetaHost, bool) {
	m, ok := h.c.TableMeta(name)
	if !ok {
		return nil, false
	}
	return replTableMetaHost{m: m}, true
}

type testCompatDriverHost struct{ h DriverHost }

func (h testCompatDriverHost) Lock()                 { h.h.Lock() }
func (h testCompatDriverHost) RLock()                { h.h.RLock() }
func (h testCompatDriverHost) Unlock()               { h.h.Unlock() }
func (h testCompatDriverHost) RUnlock()              { h.h.RUnlock() }
func (h testCompatDriverHost) ClusterState() any     { return h.h.ClusterState() }
func (h testCompatDriverHost) SetClusterState(s any) { h.h.SetClusterState(s) }
func (h testCompatDriverHost) Catalog() repldriver.CatalogHost {
	return testCompatCatalogHost{c: h.h.Catalog()}
}
func (h testCompatDriverHost) Path() string    { return h.h.Path() }
func (h testCompatDriverHost) DataDir() string { return h.h.DataDir() }
func (h testCompatDriverHost) Closed() bool    { return h.h.Closed() }
func (h testCompatDriverHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.h.CheckpointGroup()
}
func (h testCompatDriverHost) TxnLog() *durable.TxnLog      { return h.h.TxnLog() }
func (h testCompatDriverHost) TxnLimits() durable.TxnLimits { return h.h.TxnLimits() }
func (h testCompatDriverHost) TableCount() int              { return h.h.TableCount() }
func (h testCompatDriverHost) TableDurable(name string) *durable.Table {
	return h.h.TableDurable(name)
}
func (h testCompatDriverHost) ValidateReplicatedCatalog() error {
	return h.h.ValidateReplicatedCatalog()
}
func (h testCompatDriverHost) PersistCatalogLocked() (bool, error) {
	return h.h.PersistCatalogLocked()
}
func (h testCompatDriverHost) NextTableSchemaRevLocked() uint64 {
	return h.h.NextTableSchemaRevLocked()
}
func (h testCompatDriverHost) AdvanceLayoutEpochLocked() { h.h.AdvanceLayoutEpochLocked() }

func OpenClusterConnector(dsn string, cfg replread.ClusterConfig) (sqldriver.Connector, error) {
	routing, err := replread.ValidateAndCompileCluster(cfg)
	if err != nil {
		return nil, err
	}
	adapter := &testCompatRoutingAdapter{inner: routing, bindings: make(map[string]*PlacementBinding)}
	return OpenConnectorWithSetup(dsn, func(host DriverHost) error {
		host.SetClusterRouting(adapter)
		return wrapTestCompatErr(routing.ValidateOpenedSchema(host.(databaseHost).d.replDriverHost()))
	})
}

func OpenCluster(dsn string, cfg replread.ClusterConfig) (*stdsql.DB, error) {
	connector, err := OpenClusterConnector(dsn, cfg)
	if err != nil {
		return nil, err
	}
	return stdsql.OpenDB(connector), nil
}

func documentShardKey(doc []byte, binding *placementBinding, dst []repldriver.Scalar, textScratch []byte) ([]repldriver.Scalar, []byte, error) {
	return repldriver.DocumentShardKey(doc, binding.Raw().(*repldriver.PlacementBinding), dst, textScratch)
}

func fullManifest(t *testing.T) *distribution.Manifest {
	t.Helper()
	m, err := distribution.NewManifest("d", 1, []distribution.Shard{{
		ID: "s0", AllocationGeneration: 1,
		Range:   distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Max: true}},
		Leaders: []distribution.EndpointID{"e0"},
	}})
	if err != nil {
		t.Fatalf("NewManifest full: %v", err)
	}
	return m
}

func newTestBinding(t *testing.T, columns []string, manifest *distribution.Manifest) *placementBinding {
	t.Helper()
	pointers := make([]vibejson.CompiledPointer, len(columns))
	for i, col := range columns {
		p, err := vibejson.CompilePointer(col)
		if err != nil {
			t.Fatalf("CompilePointer(%q): %v", col, err)
		}
		pointers[i] = p
	}
	native := distribution.NewNativeMapper(len(columns))
	return NewPlacementBinding(&repldriver.PlacementBinding{
		Placement: distribution.TablePlacement{Table: "t", Distribution: "d", Columns: columns},
		Spec:      distribution.DistributionSpec{Name: "d", Arity: len(columns), MapperVersion: distribution.NativeMapperVersion},
		Mapper:    native,
		Native:    native,
		Manifest:  manifest,
		Pointers:  pointers,
	})
}

func doc(t *testing.T, value string) []byte {
	t.Helper()
	return []byte(fmt.Sprintf(`{"tenant_id":%s}`, strconv.Quote(value)))
}

func twoShardFixture(t *testing.T) (binding *placementBinding, router *distribution.Router, same, diff [2]string) {
	t.Helper()
	mapper := distribution.NewNativeMapper(1)
	type valuePoint struct {
		value string
		point distribution.KeyspacePoint
	}
	points := make([]valuePoint, 0, 64)
	for i := 0; i < 64; i++ {
		v := fmt.Sprintf("tenant-%d", i)
		p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(v)})
		if err != nil {
			t.Fatalf("PointFor(%q): %v", v, err)
		}
		points = append(points, valuePoint{v, p})
	}
	sort.Slice(points, func(i, j int) bool {
		return distribution.ComparePoints(points[i].point, points[j].point) < 0
	})
	mid := -1
	for k := len(points) / 2; k < len(points); k++ {
		if distribution.ComparePoints(points[k-1].point, points[k].point) < 0 {
			mid = k
			break
		}
	}
	if mid < 2 {
		t.Fatalf("probe values did not yield a usable shard boundary")
	}
	boundary := points[mid].point
	manifest, err := distribution.NewManifest("d", 1, []distribution.Shard{
		{
			ID: "s0", AllocationGeneration: 1,
			Range:   distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Point: boundary}},
			Leaders: []distribution.EndpointID{"e0"},
		},
		{
			ID: "s1", AllocationGeneration: 2,
			Range:   distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}},
			Leaders: []distribution.EndpointID{"e1"},
		},
	})
	if err != nil {
		t.Fatalf("NewManifest two-shard: %v", err)
	}
	binding = newTestBinding(t, []string{"/tenant_id"}, manifest)
	router = distribution.NewRouter()
	same = [2]string{points[0].value, points[1].value}
	diff = [2]string{points[0].value, points[mid].value}
	return binding, router, same, diff
}

func twoShardClusterConfig(t *testing.T, table string) (cfg distribution.ClusterConfig, same, diff [2]string) {
	t.Helper()
	binding, _, same, diff := twoShardFixture(t)
	cfg = distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "d", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: table, Distribution: "d", Columns: []string{"/tenant_id"}},
		},
		Manifests: []*distribution.Manifest{binding.Raw().(*repldriver.PlacementBinding).Manifest},
	}
	return cfg, same, diff
}

func tenantDoc(tenant, state string) string {
	return fmt.Sprintf(`{"tenant_id":%s,"state":%s}`, strconv.Quote(tenant), strconv.Quote(state))
}

func openTwoShardDocs(t *testing.T) (db *stdsql.DB, same, diff [2]string) {
	t.Helper()
	cfg, same, diff := twoShardClusterConfig(t, "docs")
	db = openTestCluster(t, cfg)
	if _, err := db.Exec(`CREATE TABLE docs (tenant_id STRING PRIMARY KEY, state STRING)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	return db, same, diff
}

func countDocs(t *testing.T, db *stdsql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM docs`).Scan(&n); err != nil {
		t.Fatalf("SELECT count: %v", err)
	}
	return n
}

func oneShardConfig(t *testing.T, table string, columns ...string) distribution.ClusterConfig {
	t.Helper()
	return distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "d", Arity: len(columns), MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: table, Distribution: "d", Columns: columns},
		},
		Manifests: []*distribution.Manifest{fullManifest(t)},
	}
}

func openTestCluster(t *testing.T, cfg distribution.ClusterConfig) *stdsql.DB {
	t.Helper()
	db, err := OpenCluster(filepath.Join(t.TempDir(), "catalog.vdb"), cfg)
	if err != nil {
		t.Fatalf("OpenCluster: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

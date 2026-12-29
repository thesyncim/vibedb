package clusterdriver

import (
	"encoding/json"

	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func init() {
	sqldriver.RegisterClusterSeam(clusterSeam{})
}

type clusterSeam struct{}

func (clusterSeam) Enabled() bool                      { return true }
func (clusterSeam) Codec() sqldriver.ClusterCodec      { return nil }
func (clusterSeam) Routing() sqldriver.RoutingSeam     { return routingSeam{} }
func (clusterSeam) SystemTableName() string            { return SystemTableName }
func (clusterSeam) TransitionCaptureTableName() string { return TransitionCaptureTableName }
func (clusterSeam) MigrateCatalogFormat(c sqldriver.CatalogHost) (int, error) {
	return MigrateCatalogFormatOnOpen(c)
}
func (clusterSeam) ValidateDatabase(sqldriver.DriverHost) error { return nil }
func (clusterSeam) HasReplicatedBinding(c sqldriver.CatalogHost) bool {
	return c != nil && c.HasReplicatedShardStore()
}
func (clusterSeam) HasActiveApply(sqldriver.DriverHost) bool      { return false }
func (clusterSeam) HasActiveChildStage(sqldriver.DriverHost) bool { return false }
func (clusterSeam) SchemaDigest(m *sqldriver.SchemaMeta) [32]byte {
	return replstore.SchemaDigest(toRSSchemaView(m))
}

type routingAdapter struct {
	inner    *repldriver.ClusterRouting
	bindings map[string]*sqldriver.PlacementBinding
}

func newRoutingAdapter(r *repldriver.ClusterRouting) sqldriver.ClusterRouting {
	if r == nil {
		return nil
	}
	return &routingAdapter{
		inner:    r,
		bindings: make(map[string]*sqldriver.PlacementBinding),
	}
}

func (a *routingAdapter) Binding(table string) *sqldriver.PlacementBinding {
	if a == nil || a.inner == nil {
		return nil
	}
	raw := a.inner.Binding(table)
	if raw == nil {
		return nil
	}
	if b, ok := a.bindings[table]; ok && b.Raw() == raw {
		return b
	}
	b := sqldriver.NewPlacementBinding(raw)
	a.bindings[table] = b
	return b
}

func (a *routingAdapter) ValidatePlacementLocality(table string, primaryKeys []string) error {
	return wrapShardErr(a.inner.ValidatePlacementLocality(table, primaryKeys))
}

func (a *routingAdapter) ValidateUniqueIndexLocality(table, index string, paths []string) error {
	return wrapShardErr(a.inner.ValidateUniqueIndexLocality(table, index, paths))
}

func (a *routingAdapter) ValidateOpenedSchema(host sqldriver.DriverHost) error {
	return wrapShardErr(a.inner.ValidateOpenedSchema(driverHostAdapter{h: host}))
}

type routingSeam struct{}

func connRouter(host sqldriver.ConnHost) *replread.Router {
	if r, ok := host.ClusterRouterRaw().(*replread.Router); ok && r != nil {
		return r
	}
	r := replread.NewRouter()
	host.SetClusterRouter(r)
	return r
}

func (routingSeam) AddPreflight(rawBinding any, state *sqldriver.InsertPreflight, document []byte, row int) error {
	b, ok := rawBinding.(*repldriver.PlacementBinding)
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
	err := ps.Add(b, document, row)
	state.Text = ps.Text
	return wrapShardErr(err)
}

func (routingSeam) CheckUpsertShardKeyImmutable(host sqldriver.ConnHost, rawBinding any, current, replacement []byte) error {
	b, ok := rawBinding.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return nil
	}
	return wrapShardErr(replread.CheckUpsertShardKeyImmutable(b, connRouter(host), current, replacement))
}

func (routingSeam) RouteUpdateInto(host sqldriver.ConnHost, rawBinding any, statement *query.DMLStatement, args []any, document, text []byte) ([]byte, error) {
	b, ok := rawBinding.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return text, nil
	}
	out, err := replread.RouteUpdateInto(b, connRouter(host), statement, args, document, text)
	return out, wrapShardErr(err)
}

func (routingSeam) RouteDelete(host sqldriver.ConnHost, rawBinding any, statement *query.DMLStatement, args []any) error {
	b, ok := rawBinding.(*repldriver.PlacementBinding)
	if !ok || b == nil {
		return nil
	}
	return wrapShardErr(replread.RouteDelete(b, connRouter(host), statement, args))
}

type tableMetaHostAdapter struct {
	m sqldriver.TableMetaHost
}

func (h tableMetaHostAdapter) PrimaryKeyPaths() []string { return h.m.PrimaryKeyPaths() }
func (h tableMetaHostAdapter) HasChecks() bool           { return h.m.HasChecks() }
func (h tableMetaHostAdapter) HasTriggers() bool         { return h.m.HasTriggers() }
func (h tableMetaHostAdapter) IsColumnar() bool          { return h.m.IsColumnar() }
func (h tableMetaHostAdapter) ReplicatedDigest() [32]byte {
	return h.m.ReplicatedDigest()
}
func (h tableMetaHostAdapter) Indexes() []repldriver.IndexMetaView {
	src := h.m.Indexes()
	if len(src) == 0 {
		return nil
	}
	out := make([]repldriver.IndexMetaView, len(src))
	for i, idx := range src {
		out[i] = repldriver.IndexMetaView{Name: idx.Name, Paths: idx.Paths, Unique: idx.Unique}
	}
	return out
}

type catalogHostAdapter struct {
	c sqldriver.CatalogHost
}

func (h catalogHostAdapter) ExtensionRaw(key string) json.RawMessage { return h.c.ExtensionRaw(key) }
func (h catalogHostAdapter) SetExtensionRaw(key string, raw json.RawMessage) {
	h.c.SetExtensionRaw(key, raw)
}
func (h catalogHostAdapter) HasClusterBinding() bool       { return h.c.HasClusterBinding() }
func (h catalogHostAdapter) HasShardStore() bool           { return h.c.HasShardStore() }
func (h catalogHostAdapter) HasShardStoreFence() bool      { return h.c.HasShardStoreFence() }
func (h catalogHostAdapter) HasReplicatedShardStore() bool { return h.c.HasReplicatedShardStore() }
func (h catalogHostAdapter) HasReplicatedApply() bool      { return h.c.HasReplicatedApply() }
func (h catalogHostAdapter) HasReplicatedChildApply() bool { return h.c.HasReplicatedChildApply() }
func (h catalogHostAdapter) FormatVersion() string         { return h.c.FormatVersion() }
func (h catalogHostAdapter) SetFormatVersion(v string)     { h.c.SetFormatVersion(v) }
func (h catalogHostAdapter) TableCount() int               { return h.c.TableCount() }
func (h catalogHostAdapter) ViewCount() int                { return h.c.ViewCount() }
func (h catalogHostAdapter) EnsureObjectMaps()             { h.c.EnsureObjectMaps() }
func (h catalogHostAdapter) TableMeta(name string) (repldriver.TableMetaHost, bool) {
	m, ok := h.c.LookupTableMeta(name)
	if !ok {
		return nil, false
	}
	return tableMetaHostAdapter{m: m}, true
}

type driverHostAdapter struct {
	h sqldriver.DriverHost
}

func (h driverHostAdapter) Lock()                 { h.h.Lock() }
func (h driverHostAdapter) RLock()                { h.h.RLock() }
func (h driverHostAdapter) Unlock()               { h.h.Unlock() }
func (h driverHostAdapter) RUnlock()              { h.h.RUnlock() }
func (h driverHostAdapter) ClusterState() any     { return h.h.ClusterState() }
func (h driverHostAdapter) SetClusterState(s any) { h.h.SetClusterState(s) }
func (h driverHostAdapter) Catalog() repldriver.CatalogHost {
	return catalogHostAdapter{c: h.h.Catalog()}
}
func (h driverHostAdapter) Path() string    { return h.h.Path() }
func (h driverHostAdapter) DataDir() string { return h.h.DataDir() }
func (h driverHostAdapter) Closed() bool    { return h.h.Closed() }
func (h driverHostAdapter) CheckpointGroup() *durable.CheckpointGroup {
	return h.h.CheckpointGroup()
}
func (h driverHostAdapter) TxnLog() *durable.TxnLog      { return h.h.TxnLog() }
func (h driverHostAdapter) TxnLimits() durable.TxnLimits { return h.h.TxnLimits() }
func (h driverHostAdapter) TableCount() int              { return h.h.TableCount() }
func (h driverHostAdapter) TableDurable(name string) *durable.Table {
	return h.h.TableDurable(name)
}
func (h driverHostAdapter) ValidateReplicatedCatalog() error {
	return h.h.ValidateReplicatedCatalog()
}
func (h driverHostAdapter) PersistCatalogLocked() (bool, error) {
	return h.h.PersistCatalogLocked()
}
func (h driverHostAdapter) NextTableSchemaRevLocked() uint64 {
	return h.h.NextTableSchemaRevLocked()
}
func (h driverHostAdapter) AdvanceLayoutEpochLocked() { h.h.AdvanceLayoutEpochLocked() }

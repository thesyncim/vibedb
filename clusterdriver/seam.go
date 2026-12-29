package clusterdriver

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func init() {
	sqldriver.RegisterClusterSeam(clusterSeam{})
}

type clusterSeam struct{}

func (clusterSeam) Enabled() bool                      { return true }
func (clusterSeam) Codec() sqldriver.ClusterCodec      { return clusterCodec{} }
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

func (clusterSeam) LockWriter(openOptions any, lockFile *os.File) error {
	var opts ReplicatedOpenOptions
	if v, ok := openOptions.(ReplicatedOpenOptions); ok {
		opts = v
	}
	return lockReplicatedWriter(opts, lockFile)
}

func (clusterSeam) VerifyOpenPolicy(
	absolute, dataDir string,
	catalog sqldriver.CatalogHost,
	exists bool,
	policy sqldriver.OpenPolicy,
) (json.RawMessage, error) {
	shardStore, err := catalogGetShardStoreErr(catalog)
	if err != nil {
		return nil, err
	}
	replicatedShardStore, err := catalogGetReplicatedShardStoreErr(catalog)
	if err != nil {
		return nil, err
	}
	replicatedApply, err := catalogGetReplicatedApplyErr(catalog)
	if err != nil {
		return nil, err
	}
	replicatedChildApply, err := catalogGetReplicatedChildApplyErr(catalog)
	if err != nil {
		return nil, err
	}
	expectedBinding, _ := policy.Expected.(ShardStoreBinding)
	expectedIdentity, _ := policy.ExpectedIdentity.(ShardStoreIdentity)
	expectedReplicated, _ := policy.ExpectedReplicated.(ReplicatedShardStoreIdentity)
	expectedApply, _ := policy.ExpectedReplicatedApply.(ReplicatedApplyIdentity)
	expectedOpts, _ := policy.ExpectedReplicatedOptions.(ReplicatedApplyOptions)
	ssErr := func(op string, expected ShardStoreBinding, actual ShardStoreIdentity, cause error) error {
		return &ShardStoreError{Op: op, Path: absolute, Expected: expected, Actual: actual, Err: cause}
	}
	switch policy.Mode {
	case sqldriver.ShardStoreOpenGeneric:
		if shardStore != nil {
			return nil, ssErr("open generic catalog", ShardStoreBinding{}, *shardStore, ErrShardStoreIdentityMismatch)
		}
	case sqldriver.ShardStoreOpenInitialize:
		if expectedIdentity != (ShardStoreIdentity{}) &&
			(expectedIdentity.Binding() != expectedBinding ||
				validateShardStoreIdentity(expectedIdentity) != nil) {
			return nil, ErrShardStoreIdentityMismatch
		}
		if replicatedShardStore != nil {
			return nil, fmt.Errorf("vibedb: initialize local shard store %s: %w", absolute, ErrDirectWriteFenced)
		}
		if shardStore != nil &&
			(shardStore.Binding() != expectedBinding ||
				expectedIdentity != (ShardStoreIdentity{}) && *shardStore != expectedIdentity) {
			return nil, ssErr("initialize", expectedBinding, *shardStore, ErrShardStoreIdentityMismatch)
		}
		if shardStore == nil {
			if exists {
				return nil, ssErr("initialize existing unbound catalog", expectedBinding, ShardStoreIdentity{}, ErrShardStoreIdentityMismatch)
			}
			if _, statErr := os.Lstat(dataDir); statErr == nil {
				return nil, ssErr("initialize existing unbound storage root", expectedBinding, ShardStoreIdentity{}, ErrShardStoreIdentityMismatch)
			} else if !os.IsNotExist(statErr) {
				return nil, statErr
			}
			identity := expectedIdentity
			if identity == (ShardStoreIdentity{}) {
				if identity, err = randomShardStoreIdentity(expectedBinding); err != nil {
					return nil, err
				}
			}
			enc := shardStoreIdentityVibe(identity)
			return vibejson.Marshal(&enc)
		}
	case sqldriver.ShardStoreOpenExisting:
		if !exists || shardStore == nil {
			return nil, ssErr("open", expectedBinding, ShardStoreIdentity{}, ErrShardStoreUnbound)
		}
		if replicatedShardStore != nil {
			return nil, fmt.Errorf("vibedb: open local shard store %s: %w", absolute, ErrDirectWriteFenced)
		}
		if shardStore.Binding() != expectedBinding {
			return nil, ssErr("open", expectedBinding, *shardStore, ErrShardStoreIdentityMismatch)
		}
	case sqldriver.ShardStoreOpenReplicatedExisting:
		if !exists || replicatedShardStore == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreUnbound, absolute)
		}
		if !replicatedShardStore.Equal(expectedReplicated) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreIdentityMismatch, absolute)
		}
		if replicatedApply != nil {
			return nil, fmt.Errorf("%w: activated root requires exact replicated apply identity", ErrReplicatedApplyMismatch)
		}
	case sqldriver.ShardStoreOpenReplicatedSettlement:
		if !exists || replicatedShardStore == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreUnbound, absolute)
		}
		if replicatedShardStore.Binding != expectedReplicated.Binding ||
			replicatedShardStore.LogID != policy.ExpectedReplicatedLogID ||
			replicatedShardStore.UserTable != policy.ExpectedReplicatedUserTable ||
			replicatedShardStore.Sidecars != expectedReplicated.Sidecars {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreIdentityMismatch, absolute)
		}
		if replicatedApply != nil {
			return nil, fmt.Errorf("%w: activated root requires replicated apply settlement", ErrReplicatedApplyMismatch)
		}
	case sqldriver.ShardStoreOpenReplicatedApplyExisting, sqldriver.ShardStoreOpenReplicatedSchemaTransition:
		if !exists || replicatedShardStore == nil || replicatedApply == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		if !replicatedShardStore.Equal(expectedReplicated) ||
			!replicatedApply.identity().Equal(expectedApply) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyMismatch, absolute)
		}
	case sqldriver.ShardStoreOpenReplicatedSnapshotTarget:
		if !exists || replicatedShardStore == nil || !replicatedShardStore.Equal(expectedReplicated) {
			return nil, ErrReplicatedShardStoreIdentityMismatch
		}
		retained := replicatedChildApply
		if replicatedApply != nil {
			retained = replicatedApply
		}
		if retained == nil || !retained.identity().Equal(expectedApply) {
			return nil, ErrReplicatedApplyMismatch
		}
	case sqldriver.ShardStoreOpenReplicatedApplySettlement, sqldriver.ShardStoreOpenReplicatedChildStageResume:
		if !exists || replicatedShardStore == nil || replicatedApply == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		if !replicatedShardStore.Equal(expectedReplicated) ||
			!replicatedApply.matchesOptions(*replicatedShardStore, expectedOpts) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyMismatch, absolute)
		}
	default:
		return nil, errors.New("vibedb: invalid shard store open policy")
	}
	return nil, nil
}

const (
	maxShardStoreIdentityJSONBytes = 2*(6*(1<<16-1)+2) + 256
	maxShardStoreFenceJSONBytes    = 256
)

type clusterCodec struct{}

func (clusterCodec) AppendCatalogExtensions(w vibejson.TrustedAppender, catalog sqldriver.CatalogHost) vibejson.TrustedAppender {
	for _, key := range []string{
		replCatalogKeyShardStore,
		replCatalogKeyShardStoreFence,
		replCatalogKeyReplicatedShardStore,
		replCatalogKeyReplicatedApply,
		replCatalogKeyReplicatedChildApply,
	} {
		if raw := catalog.ExtensionRaw(key); len(raw) != 0 {
			w = w.RawUnchecked(`,"` + key + `":`).RawBytesUnchecked(raw)
		}
	}
	return w
}

func (clusterCodec) DecodeCatalogExtension(c *vibejson.DecodeCursor, key string, catalog sqldriver.CatalogHost) error {
	var (
		raw []byte
		err error
	)
	switch key {
	case replCatalogKeyShardStore:
		if err = sqldriver.CheckReplicatedValueByteBound(c, maxShardStoreIdentityJSONBytes, "vibedb: shard store identity exceeds its byte bound"); err != nil {
			return err
		}
		var v ShardStoreIdentity
		if err = decodeShardStoreIdentityVibe(c, &v); err != nil {
			return err
		}
		enc := shardStoreIdentityVibe(v)
		raw, err = vibejson.Marshal(&enc)
	case replCatalogKeyShardStoreFence:
		if err = sqldriver.CheckReplicatedValueByteBound(c, maxShardStoreFenceJSONBytes, "vibedb: shard store fence exceeds its byte bound"); err != nil {
			return err
		}
		var v ShardStoreFence
		if err = decodeShardStoreFenceVibe(c, &v); err != nil {
			return err
		}
		enc := shardStoreFenceVibe(v)
		raw, err = vibejson.Marshal(&enc)
	case replCatalogKeyReplicatedShardStore:
		if err = sqldriver.CheckReplicatedValueByteBound(c, maxReplicatedStoreJSONBytes, "vibedb: replicated shard store identity exceeds its byte bound"); err != nil {
			return err
		}
		var v ReplicatedShardStoreIdentity
		if err = decodeReplicatedStoreIdentityVibe(c, &v); err != nil {
			return err
		}
		enc := replicatedStoreIdentityVibe{identity: v}
		raw, err = vibejson.Marshal(&enc)
	case replCatalogKeyReplicatedApply, replCatalogKeyReplicatedChildApply:
		var v replicatedApplyMeta
		if err = decodeReplicatedApplyMetaVibe(c, &v); err != nil {
			return err
		}
		enc := replicatedApplyMetaVibe{meta: v}
		raw, err = vibejson.Marshal(&enc)
	}
	if err != nil {
		return err
	}
	catalog.SetExtensionRaw(key, raw)
	return nil
}

func (clusterCodec) ValidateCatalogExtensions(catalog sqldriver.CatalogHost) error {
	ss, err := catalogGetShardStoreErr(catalog)
	if err != nil {
		return fmt.Errorf("vibedb: invalid shard store identity: %w", err)
	}
	if ss != nil {
		if err := validateShardStoreIdentity(*ss); err != nil {
			return fmt.Errorf("vibedb: invalid shard store identity: %w", err)
		}
	}
	fence, err := catalogGetShardStoreFenceErr(catalog)
	if err != nil {
		return fmt.Errorf("vibedb: invalid shard store fence: %w", err)
	}
	if fence != nil {
		if ss == nil {
			return errors.New("vibedb: shard store fence requires a shard store identity")
		}
		if err := validateShardStoreFence(*fence); err != nil {
			return fmt.Errorf("vibedb: invalid shard store fence: %w", err)
		}
	}
	rs, err := catalogGetReplicatedShardStoreErr(catalog)
	if err != nil {
		return fmt.Errorf("vibedb: invalid replicated shard store identity: %w", err)
	}
	apply, err := catalogGetReplicatedApplyErr(catalog)
	if err != nil {
		return fmt.Errorf("vibedb: invalid replicated apply metadata: %w", err)
	}
	childApply, err := catalogGetReplicatedChildApplyErr(catalog)
	if err != nil {
		return fmt.Errorf("vibedb: invalid replicated child apply metadata: %w", err)
	}
	if rs != nil {
		if err := validateReplicatedShardStoreIdentity(*rs); err != nil {
			return fmt.Errorf("vibedb: invalid replicated shard store identity: %w", err)
		}
		if apply != nil {
			if err := apply.validate(rs); err != nil {
				return fmt.Errorf("vibedb: invalid replicated apply metadata: %w", err)
			}
		}
		if childApply != nil {
			if err := childApply.validate(rs); err != nil {
				return fmt.Errorf("vibedb: invalid replicated child apply metadata: %w", err)
			}
		}
	} else if apply != nil || childApply != nil {
		return errors.New("vibedb: replicated apply metadata requires a replicated shard store identity")
	}
	return nil
}

func (clusterCodec) ExtensionsSizeUpperBound(catalog sqldriver.CatalogHost) (int, error) {
	total := 0
	for _, key := range []string{
		replCatalogKeyShardStore,
		replCatalogKeyShardStoreFence,
		replCatalogKeyReplicatedShardStore,
		replCatalogKeyReplicatedApply,
		replCatalogKeyReplicatedChildApply,
	} {
		if raw := catalog.ExtensionRaw(key); len(raw) != 0 {
			total += len(key) + 4 + len(raw)
		}
	}
	if total == 0 {
		return 0, nil
	}
	// Reserve generous headroom for indented encoding and metadata fields.
	return total*2 + 1024, nil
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

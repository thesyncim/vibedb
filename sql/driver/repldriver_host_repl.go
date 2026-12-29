//go:build !norepl

package driver

import (
	"encoding/json"

	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/store/durable"
)

// replTableMetaHost adapts *tableMeta to repldriver.TableMetaHost without
// exposing *tableMeta across the package boundary.
type replTableMetaHost struct {
	m *tableMeta
}

func (h replTableMetaHost) PrimaryKeyPaths() []string {
	if h.m == nil {
		return nil
	}
	return h.m.primaryKeyPaths()
}

func (h replTableMetaHost) Indexes() []repldriver.IndexMetaView {
	if h.m == nil || len(h.m.Indexes) == 0 {
		return nil
	}
	out := make([]repldriver.IndexMetaView, len(h.m.Indexes))
	for i, idx := range h.m.Indexes {
		out[i] = repldriver.IndexMetaView{
			Name:   idx.Name,
			Paths:  idx.Paths,
			Unique: idx.Unique,
		}
	}
	return out
}

func (h replTableMetaHost) HasChecks() bool {
	return h.m != nil && len(h.m.Checks) != 0
}

func (h replTableMetaHost) HasTriggers() bool {
	return h.m != nil && len(h.m.Triggers) != 0
}

func (h replTableMetaHost) IsColumnar() bool {
	return h.m != nil && h.m.Columnar
}

func (h replTableMetaHost) ReplicatedDigest() [32]byte {
	if h.m == nil {
		return [32]byte{}
	}
	return h.m.replicatedDigest()
}

// replCatalogHost adapts *catalogFile to repldriver.CatalogHost.
type replCatalogHost struct {
	c *catalogFile
}

func (c *catalogFile) replCatalogHost() repldriver.CatalogHost {
	return replCatalogHost{c: c}
}

func (h replCatalogHost) ExtensionRaw(key string) json.RawMessage {
	if h.c == nil {
		return nil
	}
	return h.c.clusterExtensionRaw(key)
}

func (h replCatalogHost) SetExtensionRaw(key string, raw json.RawMessage) {
	if h.c == nil {
		return
	}
	h.c.setClusterExtensionRaw(key, raw)
}

func (h replCatalogHost) HasClusterBinding() bool {
	return h.c != nil && h.c.hasAnyClusterMetadata()
}

func (h replCatalogHost) HasShardStore() bool {
	return h.c != nil && len(h.c.shardStoreRaw) != 0
}

func (h replCatalogHost) HasShardStoreFence() bool {
	return h.c != nil && len(h.c.shardStoreFenceRaw) != 0
}

func (h replCatalogHost) HasReplicatedShardStore() bool {
	return h.c != nil && len(h.c.replicatedShardStoreRaw) != 0
}

func (h replCatalogHost) HasReplicatedApply() bool {
	return h.c != nil && len(h.c.replicatedApplyRaw) != 0
}

func (h replCatalogHost) HasReplicatedChildApply() bool {
	return h.c != nil && len(h.c.replicatedChildApplyRaw) != 0
}

func (h replCatalogHost) FormatVersion() string {
	if h.c == nil {
		return ""
	}
	return h.c.FormatVersion
}

func (h replCatalogHost) SetFormatVersion(version string) {
	if h.c == nil {
		return
	}
	h.c.FormatVersion = version
}

func (h replCatalogHost) TableCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.Tables.len()
}

func (h replCatalogHost) ViewCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.Views.len()
}

func (h replCatalogHost) TableMeta(name string) (repldriver.TableMetaHost, bool) {
	if h.c == nil {
		return nil, false
	}
	meta, ok := h.c.Tables.find(name)
	if !ok {
		return nil, false
	}
	return replTableMetaHost{m: meta}, true
}

func (h replCatalogHost) EnsureObjectMaps() {
	if h.c == nil {
		return
	}
	h.c.ensureObjectMaps()
}

// replDriverHost adapts *database to repldriver.DriverHost.
type replDriverHost struct {
	d *database
}

func (d *database) replDriverHost() repldriver.DriverHost {
	return replDriverHost{d: d}
}

func (h replDriverHost) Lock()                           { h.d.mu.Lock() }
func (h replDriverHost) RLock()                          { h.d.mu.RLock() }
func (h replDriverHost) Unlock()                         { h.d.mu.Unlock() }
func (h replDriverHost) RUnlock()                        { h.d.mu.RUnlock() }
func (h replDriverHost) ClusterState() any               { return h.d.clusterStateValue() }
func (h replDriverHost) SetClusterState(s any)           { h.d.setClusterStateValue(s) }
func (h replDriverHost) Catalog() repldriver.CatalogHost { return h.d.catalog.replCatalogHost() }
func (h replDriverHost) Path() string                    { return h.d.path }
func (h replDriverHost) DataDir() string                 { return h.d.dataDir }
func (h replDriverHost) Closed() bool                    { return h.d == nil || h.d.closed }
func (h replDriverHost) CheckpointGroup() *durable.CheckpointGroup {
	if h.d == nil {
		return nil
	}
	return h.d.checkpointGroup
}
func (h replDriverHost) TxnLog() *durable.TxnLog {
	if h.d == nil {
		return nil
	}
	return h.d.txnLog
}
func (h replDriverHost) TxnLimits() durable.TxnLimits {
	if h.d == nil {
		return durable.TxnLimits{}
	}
	return h.d.txnLimits
}
func (h replDriverHost) TableCount() int {
	if h.d == nil {
		return 0
	}
	return h.d.tables.len()
}
func (h replDriverHost) TableDurable(name string) *durable.Table {
	if h.d == nil {
		return nil
	}
	t := h.d.tables.get(name)
	if t == nil {
		return nil
	}
	return t.collection
}
func (h replDriverHost) ValidateReplicatedCatalog() error {
	return h.d.validateReplicatedCatalog()
}
func (h replDriverHost) PersistCatalogLocked() (bool, error) {
	return h.d.persistCatalogLocked()
}
func (h replDriverHost) NextTableSchemaRevLocked() uint64 {
	return h.d.nextTableSchemaRevLocked()
}
func (h replDriverHost) AdvanceLayoutEpochLocked() {
	h.d.advanceLayoutEpochLocked()
}

// replConnectorHost adapts *dbConnector to repldriver.ConnectorHost.
type replConnectorHost struct {
	c *dbConnector
}

func (c *dbConnector) replConnectorHost() repldriver.ConnectorHost {
	return replConnectorHost{c: c}
}

func (h replConnectorHost) Lock()                         { h.c.mu.Lock() }
func (h replConnectorHost) Unlock()                       { h.c.mu.Unlock() }
func (h replConnectorHost) Closed() bool                  { return h.c == nil || h.c.closed }
func (h replConnectorHost) Refs() int                     { return h.c.refs }
func (h replConnectorHost) Exclusive() bool               { return h.c.isExclusive() }
func (h replConnectorHost) SetExclusive(v bool)           { h.c.setExclusive(v) }
func (h replConnectorHost) Driver() repldriver.DriverHost { return h.c.db.replDriverHost() }
func (h replConnectorHost) ReleaseLocked() error          { return h.c.releaseLocked() }
func (h replConnectorHost) CloseDatabaseLocked() error    { return h.c.closeDatabaseLocked() }

var (
	_ repldriver.TableMetaHost = replTableMetaHost{}
	_ repldriver.CatalogHost   = replCatalogHost{}
	_ repldriver.DriverHost    = replDriverHost{}
	_ repldriver.ConnectorHost = replConnectorHost{}
)

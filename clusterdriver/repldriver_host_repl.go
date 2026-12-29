package clusterdriver

import (
	"encoding/json"

	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// replTableMetaHost adapts sqldriver.TableMetaHost to repldriver.TableMetaHost.
type replTableMetaHost struct {
	m sqldriver.TableMetaHost
}

func (h replTableMetaHost) PrimaryKeyPaths() []string {
	if h.m == nil {
		return nil
	}
	return h.m.PrimaryKeyPaths()
}

func (h replTableMetaHost) Indexes() []repldriver.IndexMetaView {
	if h.m == nil {
		return nil
	}
	src := h.m.Indexes()
	if len(src) == 0 {
		return nil
	}
	out := make([]repldriver.IndexMetaView, len(src))
	for i, idx := range src {
		out[i] = repldriver.IndexMetaView{
			Name:   idx.Name,
			Paths:  idx.Paths,
			Unique: idx.Unique,
		}
	}
	return out
}

func (h replTableMetaHost) HasChecks() bool   { return h.m != nil && h.m.HasChecks() }
func (h replTableMetaHost) HasTriggers() bool { return h.m != nil && h.m.HasTriggers() }
func (h replTableMetaHost) IsColumnar() bool  { return h.m != nil && h.m.IsColumnar() }
func (h replTableMetaHost) ReplicatedDigest() [32]byte {
	if h.m == nil {
		return [32]byte{}
	}
	return h.m.ReplicatedDigest()
}

// replCatalogHost adapts sqldriver.CatalogHost to repldriver.CatalogHost.
type replCatalogHost struct {
	c sqldriver.CatalogHost
}

func (h replCatalogHost) ExtensionRaw(key string) json.RawMessage {
	if h.c == nil {
		return nil
	}
	return h.c.ExtensionRaw(key)
}

func (h replCatalogHost) SetExtensionRaw(key string, raw json.RawMessage) {
	if h.c == nil {
		return
	}
	h.c.SetExtensionRaw(key, raw)
}

func (h replCatalogHost) HasClusterBinding() bool {
	return h.c != nil && h.c.HasClusterBinding()
}
func (h replCatalogHost) HasShardStore() bool      { return h.c != nil && h.c.HasShardStore() }
func (h replCatalogHost) HasShardStoreFence() bool { return h.c != nil && h.c.HasShardStoreFence() }
func (h replCatalogHost) HasReplicatedShardStore() bool {
	return h.c != nil && h.c.HasReplicatedShardStore()
}
func (h replCatalogHost) HasReplicatedApply() bool { return h.c != nil && h.c.HasReplicatedApply() }
func (h replCatalogHost) HasReplicatedChildApply() bool {
	return h.c != nil && h.c.HasReplicatedChildApply()
}
func (h replCatalogHost) FormatVersion() string {
	if h.c == nil {
		return ""
	}
	return h.c.FormatVersion()
}
func (h replCatalogHost) SetFormatVersion(version string) {
	if h.c == nil {
		return
	}
	h.c.SetFormatVersion(version)
}
func (h replCatalogHost) TableCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.TableCount()
}
func (h replCatalogHost) ViewCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.ViewCount()
}
func (h replCatalogHost) TableMeta(name string) (repldriver.TableMetaHost, bool) {
	if h.c == nil {
		return nil, false
	}
	meta, ok := h.c.LookupTableMeta(name)
	if !ok {
		return nil, false
	}
	return replTableMetaHost{m: meta}, true
}
func (h replCatalogHost) EnsureObjectMaps() {
	if h.c == nil {
		return
	}
	h.c.EnsureObjectMaps()
}

// replDriverHost adapts sqldriver.DriverHost to repldriver.DriverHost.
type replDriverHost struct {
	d sqldriver.DriverHost
}

func (h replDriverHost) Lock()                           { h.d.Lock() }
func (h replDriverHost) RLock()                          { h.d.RLock() }
func (h replDriverHost) Unlock()                         { h.d.Unlock() }
func (h replDriverHost) RUnlock()                        { h.d.RUnlock() }
func (h replDriverHost) ClusterState() any               { return h.d.ClusterState() }
func (h replDriverHost) SetClusterState(s any)           { h.d.SetClusterState(s) }
func (h replDriverHost) Catalog() repldriver.CatalogHost { return replCatalogHost{c: h.d.Catalog()} }
func (h replDriverHost) Path() string                    { return h.d.Path() }
func (h replDriverHost) DataDir() string                 { return h.d.DataDir() }
func (h replDriverHost) Closed() bool                    { return h.d == nil || h.d.Closed() }
func (h replDriverHost) CheckpointGroup() *durable.CheckpointGroup {
	if h.d == nil {
		return nil
	}
	return h.d.CheckpointGroup()
}
func (h replDriverHost) TxnLog() *durable.TxnLog {
	if h.d == nil {
		return nil
	}
	return h.d.TxnLog()
}
func (h replDriverHost) TxnLimits() durable.TxnLimits {
	if h.d == nil {
		return durable.TxnLimits{}
	}
	return h.d.TxnLimits()
}
func (h replDriverHost) TableCount() int {
	if h.d == nil {
		return 0
	}
	return h.d.TableCount()
}
func (h replDriverHost) TableDurable(name string) *durable.Table {
	if h.d == nil {
		return nil
	}
	return h.d.TableDurable(name)
}
func (h replDriverHost) ValidateReplicatedCatalog() error {
	return h.d.ValidateReplicatedCatalog()
}
func (h replDriverHost) PersistCatalogLocked() (bool, error) {
	return h.d.PersistCatalogLocked()
}
func (h replDriverHost) NextTableSchemaRevLocked() uint64 {
	return h.d.NextTableSchemaRevLocked()
}
func (h replDriverHost) AdvanceLayoutEpochLocked() {
	h.d.AdvanceLayoutEpochLocked()
}

// replConnectorHost adapts sqldriver.ConnectorHost to repldriver.ConnectorHost.
type replConnectorHost struct {
	c sqldriver.ConnectorHost
}

func (h replConnectorHost) Lock()                         { h.c.Lock() }
func (h replConnectorHost) Unlock()                       { h.c.Unlock() }
func (h replConnectorHost) Closed() bool                  { return h.c == nil || h.c.Closed() }
func (h replConnectorHost) Refs() int                     { return h.c.Refs() }
func (h replConnectorHost) Exclusive() bool               { return h.c.Exclusive() }
func (h replConnectorHost) SetExclusive(v bool)           { h.c.SetExclusive(v) }
func (h replConnectorHost) Driver() repldriver.DriverHost { return replDriverHost{d: h.c.Driver()} }
func (h replConnectorHost) ReleaseLocked() error          { return h.c.ReleaseLocked() }
func (h replConnectorHost) CloseDatabaseLocked() error    { return h.c.CloseDatabaseLocked() }

var (
	_ repldriver.TableMetaHost = replTableMetaHost{}
	_ repldriver.CatalogHost   = replCatalogHost{}
	_ repldriver.DriverHost    = replDriverHost{}
	_ repldriver.ConnectorHost = replConnectorHost{}
)

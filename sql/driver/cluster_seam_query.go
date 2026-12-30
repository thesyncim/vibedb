package driver

import "github.com/thesyncim/vibedb/store/durable"

// databaseHost adapts *database to DriverHost.
type databaseHost struct {
	d *database
}

func (d *database) driverHost() DriverHost {
	return databaseHost{d: d}
}

func (h databaseHost) Lock()                 { h.d.mu.Lock() }
func (h databaseHost) RLock()                { h.d.mu.RLock() }
func (h databaseHost) Unlock()               { h.d.mu.Unlock() }
func (h databaseHost) RUnlock()              { h.d.mu.RUnlock() }
func (h databaseHost) ClusterState() any     { return h.d.clusterStateValue() }
func (h databaseHost) SetClusterState(s any) { h.d.setClusterStateValue(s) }
func (h databaseHost) Catalog() CatalogHost  { return h.d.catalog.catalogHost() }
func (h databaseHost) Path() string          { return h.d.path }
func (h databaseHost) DataDir() string       { return h.d.dataDir }
func (h databaseHost) Closed() bool          { return h.d == nil || h.d.closedAtomic.Load() }
func (h databaseHost) CheckpointGroup() *durable.CheckpointGroup {
	if h.d == nil {
		return nil
	}
	return h.d.checkpointGroup
}
func (h databaseHost) TxnLog() *durable.TxnLog {
	if h.d == nil {
		return nil
	}
	return h.d.txnLog
}
func (h databaseHost) TxnLimits() durable.TxnLimits {
	if h.d == nil {
		return durable.TxnLimits{}
	}
	return h.d.txnLimits
}
func (h databaseHost) TableCount() int {
	if h.d == nil {
		return 0
	}
	return h.d.tables.len()
}
func (h databaseHost) TableDurable(name string) *durable.Table {
	if h.d == nil {
		return nil
	}
	t := h.d.tables.get(name)
	if t == nil {
		return nil
	}
	return t.collection
}
func (h databaseHost) ClusterRouting() ClusterRouting {
	return h.d.clusterRoutingState().inner
}
func (h databaseHost) SetClusterRouting(routing ClusterRouting) {
	if routing == nil {
		h.d.setClusterRoutingState(nil)
		return
	}
	h.d.setClusterRoutingState(&clusterRouting{inner: routing})
}
func (h databaseHost) ValidateReplicatedCatalog() error { return h.d.validateReplicatedCatalog() }
func (h databaseHost) EnsureDataDir() error             { return h.d.ensureDataDir() }
func (h databaseHost) DirectorySync(path string) error  { return h.d.directorySync(path) }
func (h databaseHost) PersistCatalogLocked() (bool, error) {
	return h.d.persistCatalogLocked()
}
func (h databaseHost) SettleCatalogLocked() error { return h.d.settleCatalogLocked() }
func (h databaseHost) StoragePathInUseLocked(path string) bool {
	return h.d.storagePathInUseLocked(path)
}
func (h databaseHost) TablePathForMeta(meta *tableMeta) string { return h.d.tablePathForMeta(meta) }
func (h databaseHost) NextTableSchemaRevLocked() uint64        { return h.d.nextTableSchemaRevLocked() }
func (h databaseHost) AdvanceLayoutEpochLocked()               { h.d.advanceLayoutEpochLocked() }
func (h databaseHost) CatalogWritePending() bool {
	return h.d != nil && h.d.catalogWritePending
}
func (h databaseHost) SetCatalogWritePending(pending bool) {
	if h.d != nil {
		h.d.catalogWritePending = pending
	}
}
func (h databaseHost) CatalogFencePending() bool {
	return h.d != nil && h.d.catalogFencePending
}
func (h databaseHost) SetCatalogFencePending(pending bool) {
	if h.d != nil {
		h.d.catalogFencePending = pending
	}
}
func (h databaseHost) GetClusterSlot(key string) any {
	return h.d.getClusterSlot(key)
}
func (h databaseHost) SetClusterSlot(key string, val any) {
	h.d.setClusterSlot(key, val)
}
func (h databaseHost) GetSchemaTransition() []byte {
	return h.d.getSchemaTransition()
}
func (h databaseHost) GetSchemaMembership() durable.CheckpointMembershipWitness {
	return h.d.getSchemaMembership()
}
func (h databaseHost) GetSchemaAuthorization() [32]byte {
	return h.d.getSchemaAuthorization()
}
func (h databaseHost) GetSchemaCatalogCAS() [32]byte {
	return h.d.getSchemaCatalogCAS()
}
func (h databaseHost) CachedReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return h.d.cachedReplicatedShardStore()
}
func (h databaseHost) Close() error {
	return h.d.close()
}

type connHost struct {
	c *conn
}

func (c *conn) connHost() ConnHost { return connHost{c: c} }

func (h connHost) ClusterRouterRaw() any        { return h.c.clusterRouterRaw() }
func (h connHost) SetClusterRouter(router any)  { h.c.setClusterRouter(router) }
func (h connHost) PointRaw() []byte             { return h.c.pointRaw }
func (h connHost) SetPointRaw(buf []byte)       { h.c.pointRaw = buf }
func (h connHost) IsDirectWritesFenced() bool   { return h.c.isDirectWritesFenced() }
func (h connHost) SetDirectWritesFenced(v bool) { h.c.setDirectWritesFenced(v) }
func (h connHost) ResetForReadReuse() error     { return h.c.resetForReadReuse() }

// connectorHost adapts *dbConnector to ConnectorHost.
type connectorHost struct {
	c *dbConnector
}

func (c *dbConnector) connectorHost() ConnectorHost {
	return connectorHost{c: c}
}

func (h connectorHost) Lock()        { h.c.mu.Lock() }
func (h connectorHost) Unlock()      { h.c.mu.Unlock() }
func (h connectorHost) Closed() bool { return h.c == nil || h.c.closed }
func (h connectorHost) SetClosed(v bool) {
	if h.c != nil {
		h.c.closed = v
	}
}
func (h connectorHost) Refs() int { return h.c.refs }
func (h connectorHost) IncrementRefs() {
	if h.c != nil {
		h.c.refs++
	}
}
func (h connectorHost) AddRef()              { h.IncrementRefs() }
func (h connectorHost) Exclusive() bool      { return h.c.isExclusive() }
func (h connectorHost) SetExclusive(v bool)  { h.c.setExclusive(v) }
func (h connectorHost) Driver() DriverHost   { return h.c.db.driverHost() }
func (h connectorHost) ReleaseLocked() error { return h.c.releaseLocked() }
func (h connectorHost) CloseDatabaseLocked() error {
	return h.c.closeDatabaseLocked()
}

func getConnClusterField[T any](c *conn, field func(*connClusterState) *T) T {
	var zero T
	if c == nil || c.db == nil {
		return zero
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return zero
	}
	cs.connMu.RLock()
	if st := cs.conns[c]; st != nil {
		zero = *field(st)
	}
	cs.connMu.RUnlock()
	return zero
}

func setConnClusterField[T comparable](c *conn, field func(*connClusterState) *T, v T) {
	if c == nil || c.db == nil {
		return
	}
	var zero T
	if v == zero {
		cs := c.db.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.connMu.Lock()
		if st := cs.conns[c]; st != nil {
			*field(st) = zero
		}
		cs.connMu.Unlock()
		return
	}
	cs := c.db.ensureClusterState()
	cs.connMu.Lock()
	if cs.conns == nil {
		cs.conns = make(map[*conn]*connClusterState)
	}
	st := cs.conns[c]
	if st == nil {
		st = &connClusterState{}
		cs.conns[c] = st
	}
	*field(st) = v
	cs.connMu.Unlock()
}

// Unexported dbConnector and conn seam accessors backed by database.clusterState.
func (c *dbConnector) isExclusive() bool {
	if c == nil {
		return false
	}
	return getDBClusterField(c.db, func(cs *databaseClusterState) *bool { return &cs.exclusive })
}
func (c *dbConnector) setExclusive(v bool) {
	if c == nil {
		return
	}
	setDBClusterField(c.db, func(cs *databaseClusterState) *bool { return &cs.exclusive }, v)
}

func (c *conn) isDirectWritesFenced() bool {
	return getConnClusterField(c, func(st *connClusterState) *bool { return &st.directWritesFenced })
}
func (c *conn) setDirectWritesFenced(v bool) {
	setConnClusterField(c, func(st *connClusterState) *bool { return &st.directWritesFenced }, v)
}

func (c *conn) pointExecution() any {
	return getConnClusterField(c, func(st *connClusterState) *any { return &st.pointRead })
}
func (c *conn) setPointExecution(v any) {
	setConnClusterField(c, func(st *connClusterState) *any { return &st.pointRead }, v)
}

func (c *conn) clusterRouterRaw() any {
	return getConnClusterField(c, func(st *connClusterState) *any { return &st.routing })
}
func (c *conn) setClusterRouter(router any) {
	setConnClusterField(c, func(st *connClusterState) *any { return &st.routing }, router)
}

func (c *conn) resetClusterStateForReadReuse() {
	if c == nil || c.db == nil {
		return
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return
	}
	cs.connMu.Lock()
	if st := cs.conns[c]; st != nil {
		st.pointRead = nil
		st.routing = nil
	}
	cs.connMu.Unlock()
}

func (c *conn) releaseClusterState() {
	if c == nil || c.db == nil {
		return
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return
	}
	cs.connMu.Lock()
	delete(cs.conns, c)
	cs.connMu.Unlock()
}

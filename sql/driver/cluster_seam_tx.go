package driver

import (
	"bytes"
	"os"
	"sync"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// databaseClusterState holds all optional cluster, replication, schema
// transition, distributed-transaction, connector exclusivity, and per-conn
// cluster state behind the single opaque database.clusterState slot. It stays
// nil for standalone databases.
type databaseClusterState struct {
	routing                      *clusterRouting
	servingClaim                 *ShardStoreServingClaim
	replicatedApplyFile          *os.File
	replicatedApplyTable         *durable.Table
	replicatedCaptureFile        *os.File
	replicatedCaptureTable       *durable.Table
	replicatedRelationDirectory  []replicatedAddedRelation
	replicatedRelations          []ReplicatedOpenRelation
	replicatedApplyClaim         *ReplicatedApply
	replicatedChildStageClaim    *ReplicatedChildStage
	replicatedSnapshotStageClaim *ReplicatedSnapshotStage
	replicatedRestoreStageClaim  *ReplicatedRestoreStage
	schemaTransition             []byte
	schemaMembership             durable.CheckpointMembershipWitness
	schemaCheckpointAuthority    [32]byte
	schemaAuthorization          [32]byte
	schemaCatalogCAS             [32]byte
	schemaSourceRecovery         any
	distributedTxnFile           *os.File
	distributedTxnTable          *durable.Table
	replicatedSeedRecovery       bool
	replicatedSeedPending        bool
	replicatedSnapshotRecovery   bool
	schemaMembershipSelected     bool
	exclusive                    bool

	cacheMu                  sync.RWMutex
	cachedReplicatedStoreRaw []byte
	cachedReplicatedStore    *ReplicatedShardStoreIdentity
	slots                    map[string]any

	connMu sync.RWMutex
	conns  map[*conn]*connClusterState
}

type connClusterState struct {
	pointRead          any
	routing            any
	directWritesFenced bool
}

// cachedReplicatedShardStore returns the decoded replicated shard store
// identity for d.catalog without allocating on warm reads, invalidating
// automatically whenever d.catalog.replicatedShardStoreRaw changes. Callers
// must treat the returned pointer as read-only.
func (d *database) cachedReplicatedShardStore() *ReplicatedShardStoreIdentity {
	if d == nil || !d.catalog.hasReplicatedShardStore() {
		return nil
	}
	raw := d.catalog.replicatedShardStoreRaw
	if cs := d.clusterStatePtr(); cs != nil {
		cs.cacheMu.RLock()
		cached := cs.cachedReplicatedStore
		match := cached != nil && bytes.Equal(cs.cachedReplicatedStoreRaw, raw)
		cs.cacheMu.RUnlock()
		if match {
			return cached
		}
	}
	rs := d.catalog.getReplicatedShardStore()
	if rs == nil {
		return nil
	}
	cs := d.ensureClusterState()
	cs.cacheMu.Lock()
	cs.cachedReplicatedStore = rs
	cs.cachedReplicatedStoreRaw = bytes.Clone(raw)
	cs.cacheMu.Unlock()
	return rs
}

// Unexported database seam accessors backed exclusively by the single opaque
// database.clusterState slot.
func (d *database) clusterStateValue() any {
	if d == nil {
		return nil
	}
	return d.clusterState
}

func (d *database) setClusterStateValue(state any) {
	if d == nil {
		return
	}
	d.clusterState = state
}

func (d *database) clusterStatePtr() *databaseClusterState {
	if d == nil || d.clusterState == nil {
		return nil
	}
	cs, _ := d.clusterState.(*databaseClusterState)
	return cs
}

func (d *database) ensureClusterState() *databaseClusterState {
	if d == nil {
		return nil
	}
	if cs, ok := d.clusterState.(*databaseClusterState); ok && cs != nil {
		return cs
	}
	cs := &databaseClusterState{}
	if routing, ok := d.clusterState.(*clusterRouting); ok {
		cs.routing = routing
	}
	d.clusterState = cs
	return cs
}

func (d *database) clusterRoutingState() *clusterRouting {
	if d == nil || d.clusterState == nil {
		return nil
	}
	if cs, ok := d.clusterState.(*databaseClusterState); ok && cs != nil {
		return cs.routing
	}
	if routing, ok := d.clusterState.(*clusterRouting); ok {
		return routing
	}
	return nil
}

func getDBClusterField[T any](d *database, field func(*databaseClusterState) *T) T {
	if cs := d.clusterStatePtr(); cs != nil {
		return *field(cs)
	}
	var zero T
	return zero
}

func setDBClusterField[T comparable](d *database, field func(*databaseClusterState) *T, v T) {
	if d == nil {
		return
	}
	var zero T
	if v == zero {
		if cs := d.clusterStatePtr(); cs != nil {
			*field(cs) = zero
		}
		return
	}
	*field(d.ensureClusterState()) = v
}

func setDBClusterSlice[T any](d *database, field func(*databaseClusterState) *[]T, v []T) {
	if d == nil {
		return
	}
	if len(v) == 0 {
		if cs := d.clusterStatePtr(); cs != nil {
			*field(cs) = nil
		}
		return
	}
	*field(d.ensureClusterState()) = v
}

func (d *database) setClusterRoutingState(routing *clusterRouting) {
	setDBClusterField(d, func(cs *databaseClusterState) **clusterRouting { return &cs.routing }, routing)
}

func (d *database) getClusterSlot(key string) any {
	cs := d.clusterStatePtr()
	if cs == nil {
		return nil
	}
	cs.cacheMu.RLock()
	v := cs.slots[key]
	cs.cacheMu.RUnlock()
	return v
}

func (d *database) setClusterSlot(key string, val any) {
	if d == nil {
		return
	}
	if val == nil {
		cs := d.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.cacheMu.Lock()
		delete(cs.slots, key)
		cs.cacheMu.Unlock()
		return
	}
	cs := d.ensureClusterState()
	cs.cacheMu.Lock()
	if cs.slots == nil {
		cs.slots = make(map[string]any)
	}
	cs.slots[key] = val
	cs.cacheMu.Unlock()
}

func (d *database) getReplicatedApplyFile() *os.File {
	return getDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedApplyFile })
}
func (d *database) setReplicatedApplyFile(f *os.File) {
	setDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedApplyFile }, f)
}

func (d *database) getReplicatedApplyTable() *durable.Table {
	return getDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedApplyTable })
}
func (d *database) setReplicatedApplyTable(t *durable.Table) {
	setDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedApplyTable }, t)
}

func (d *database) getReplicatedCaptureFile() *os.File {
	return getDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedCaptureFile })
}
func (d *database) setReplicatedCaptureFile(f *os.File) {
	setDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedCaptureFile }, f)
}

func (d *database) getReplicatedCaptureTable() *durable.Table {
	return getDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedCaptureTable })
}
func (d *database) setReplicatedCaptureTable(t *durable.Table) {
	setDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedCaptureTable }, t)
}

func (d *database) getReplicatedRelationDirectory() []replicatedAddedRelation {
	return getDBClusterField(d, func(cs *databaseClusterState) *[]replicatedAddedRelation { return &cs.replicatedRelationDirectory })
}
func (d *database) setReplicatedRelationDirectory(dir []replicatedAddedRelation) {
	setDBClusterSlice(d, func(cs *databaseClusterState) *[]replicatedAddedRelation { return &cs.replicatedRelationDirectory }, dir)
}

func (d *database) getReplicatedRelations() []ReplicatedOpenRelation {
	return getDBClusterField(d, func(cs *databaseClusterState) *[]ReplicatedOpenRelation { return &cs.replicatedRelations })
}
func (d *database) setReplicatedRelations(rels []ReplicatedOpenRelation) {
	setDBClusterSlice(d, func(cs *databaseClusterState) *[]ReplicatedOpenRelation { return &cs.replicatedRelations }, rels)
}

func (d *database) appendReplicatedRelation(rel ReplicatedOpenRelation) {
	if d == nil {
		return
	}
	cs := d.ensureClusterState()
	cs.replicatedRelations = append(cs.replicatedRelations, rel)
}

func (d *database) getReplicatedChildStageClaim() *ReplicatedChildStage {
	return getDBClusterField(d, func(cs *databaseClusterState) **ReplicatedChildStage { return &cs.replicatedChildStageClaim })
}

func (d *database) isReplicatedSeedRecovery() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedRecovery })
}
func (d *database) setReplicatedSeedRecovery(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedRecovery }, v)
}

func (d *database) isReplicatedSeedPending() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedPending })
}
func (d *database) setReplicatedSeedPending(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedPending }, v)
}

func (d *database) isReplicatedSnapshotRecovery() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSnapshotRecovery })
}
func (d *database) setReplicatedSnapshotRecovery(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSnapshotRecovery }, v)
}

func (d *database) getSchemaTransition() []byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[]byte { return &cs.schemaTransition })
}
func (d *database) setSchemaTransition(v []byte) {
	setDBClusterSlice(d, func(cs *databaseClusterState) *[]byte { return &cs.schemaTransition }, v)
}

func (d *database) getSchemaMembership() durable.CheckpointMembershipWitness {
	return getDBClusterField(d, func(cs *databaseClusterState) *durable.CheckpointMembershipWitness { return &cs.schemaMembership })
}
func (d *database) setSchemaMembership(v durable.CheckpointMembershipWitness) {
	setDBClusterField(d, func(cs *databaseClusterState) *durable.CheckpointMembershipWitness { return &cs.schemaMembership }, v)
}

func (d *database) isSchemaMembershipSelected() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.schemaMembershipSelected })
}
func (d *database) setSchemaMembershipSelected(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.schemaMembershipSelected }, v)
}

func (d *database) getSchemaCheckpointAuthority() [32]byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCheckpointAuthority })
}
func (d *database) setSchemaCheckpointAuthority(v [32]byte) {
	setDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCheckpointAuthority }, v)
}

func (d *database) getSchemaAuthorization() [32]byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaAuthorization })
}
func (d *database) setSchemaAuthorization(v [32]byte) {
	setDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaAuthorization }, v)
}

func (d *database) getSchemaCatalogCAS() [32]byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCatalogCAS })
}
func (d *database) setSchemaCatalogCAS(v [32]byte) {
	setDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCatalogCAS }, v)
}

func (d *database) getSchemaSourceRecovery() any {
	return getDBClusterField(d, func(cs *databaseClusterState) *any { return &cs.schemaSourceRecovery })
}
func (d *database) setSchemaSourceRecovery(v any) {
	setDBClusterField(d, func(cs *databaseClusterState) *any { return &cs.schemaSourceRecovery }, v)
}

func (d *database) getDistributedTxnFile() *os.File {
	return getDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.distributedTxnFile })
}
func (d *database) setDistributedTxnFile(f *os.File) {
	setDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.distributedTxnFile }, f)
}

func (d *database) getDistributedTxnTable() *durable.Table {
	return getDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.distributedTxnTable })
}
func (d *database) setDistributedTxnTable(t *durable.Table) {
	setDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.distributedTxnTable }, t)
}

type txHost struct {
	t *tx
}

func (t *tx) txHost() TxHost { return txHost{t: t} }

func (h txHost) RefusesWrites() bool { return h.t.refusesWrites() }
func (h txHost) Finish()             { h.t.finish() }

type (
	placementBinding     = PlacementBinding
	insertPreflightState = InsertPreflight
)

type clusterRouting struct {
	inner ClusterRouting
}

func (r *clusterRouting) Binding(table string) *placementBinding {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.Binding(table)
}

func (r *clusterRouting) ValidatePlacementLocality(table string, primaryKeys []string) error {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.ValidatePlacementLocality(table, primaryKeys)
}

func (r *clusterRouting) ValidateUniqueIndexLocality(table, index string, paths []string) error {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.ValidateUniqueIndexLocality(table, index, paths)
}

func (c *conn) clusterBinding(table string) *placementBinding {
	if c == nil || c.db == nil {
		return nil
	}
	return c.db.clusterRoutingState().Binding(table)
}

func (c *conn) activeRoutingForTable(table string) (RoutingSeam, any) {
	binding := c.clusterBinding(table)
	if binding == nil || binding.raw == nil {
		return nil, nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil, nil
	}
	return rs, binding.raw
}

func (c *conn) routePreflightRows(binding *placementBinding, n int, doc func(int) []byte) error {
	if binding == nil || binding.raw == nil {
		return nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil
	}
	s := &c.routePreflight
	s.Text = c.pointRaw[:0]
	var err error
	for i := range n {
		if err = rs.AddPreflight(binding.raw, s, doc(i), i); err != nil {
			break
		}
	}
	c.pointRaw = s.Text[:0]
	return err
}

func (c *conn) routeInsertSeedsWithBinding(binding *placementBinding, seeds []seedDocument) error {
	return c.routePreflightRows(binding, len(seeds), func(i int) []byte { return seeds[i].document })
}

func (c *conn) routeInsertStagedWithBinding(binding *placementBinding, staged []stagedTxMutation) error {
	return c.routePreflightRows(binding, len(staged), func(i int) []byte { return staged[i].document })
}

func (c *conn) checkUpsertShardKeyImmutable(table string, current, replacement []byte) error {
	rs, raw := c.activeRoutingForTable(table)
	if rs == nil {
		return nil
	}
	return rs.CheckUpsertShardKeyImmutable(c.connHost(), raw, current, replacement)
}

func (c *conn) routeUpdate(statement *query.DMLStatement, args []any, document []byte) error {
	text, err := c.routeUpdateInto(statement, args, document, c.pointRaw[:0])
	c.pointRaw = text[:0]
	return err
}

func (c *conn) routeUpdateInto(statement *query.DMLStatement, args []any, document, text []byte) ([]byte, error) {
	rs, raw := c.activeRoutingForTable(statement.Table())
	if rs == nil {
		return text, nil
	}
	return rs.RouteUpdateInto(c.connHost(), raw, statement, args, document, text)
}

func (c *conn) routeDelete(statement *query.DMLStatement, args []any) error {
	rs, raw := c.activeRoutingForTable(statement.Table())
	if rs == nil {
		return nil
	}
	return rs.RouteDelete(c.connHost(), raw, statement, args)
}

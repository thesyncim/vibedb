package clusterdriver

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"sync"

	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const (
	replCatalogKeyShardStore           = "shard_store"
	replCatalogKeyShardStoreFence      = "shard_store_fence"
	replCatalogKeyReplicatedShardStore = "replicated_shard_store"
	replCatalogKeyReplicatedApply      = "replicated_apply"
	replCatalogKeyReplicatedChildApply = "replicated_child_apply"
)

func catalogGetReplicatedShardStore(c sqldriver.CatalogHost) *ReplicatedShardStoreIdentity {
	v, _ := catalogGetReplicatedShardStoreErr(c)
	return v
}

func catalogGetReplicatedShardStoreErr(c sqldriver.CatalogHost) (*ReplicatedShardStoreIdentity, error) {
	if c == nil {
		return nil, nil
	}
	raw := c.ExtensionRaw(replCatalogKeyReplicatedShardStore)
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded replicatedStoreIdentityVibe
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := decoded.identity
	return &v, nil
}

func catalogSetReplicatedShardStore(c sqldriver.CatalogHost, s *ReplicatedShardStoreIdentity) {
	if c == nil {
		return
	}
	if s == nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedShardStore, nil)
		return
	}
	encoded := replicatedStoreIdentityVibe{identity: *s}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedShardStore, json.RawMessage(`{invalid}`))
		return
	}
	c.SetExtensionRaw(replCatalogKeyReplicatedShardStore, raw)
}

type cachedReplicatedStoreEntry struct {
	mu       sync.RWMutex
	raw      []byte
	identity *ReplicatedShardStoreIdentity
}

const clusterSlotCachedReplicatedStore = "clusterdriver.cached_replicated_store"

func cachedReplicatedStore(db sqldriver.DriverHost) *ReplicatedShardStoreIdentity {
	if db == nil {
		return nil
	}
	cat := db.Catalog()
	if cat == nil || !cat.HasReplicatedShardStore() {
		return nil
	}
	raw := cat.ExtensionRaw(replCatalogKeyReplicatedShardStore)
	entry, _ := db.GetClusterSlot(clusterSlotCachedReplicatedStore).(*cachedReplicatedStoreEntry)
	if entry != nil {
		entry.mu.RLock()
		match := entry.identity != nil && bytes.Equal(entry.raw, raw)
		id := entry.identity
		entry.mu.RUnlock()
		if match {
			return id
		}
	}
	id := catalogGetReplicatedShardStore(cat)
	if id == nil {
		return nil
	}
	if entry == nil {
		entry = &cachedReplicatedStoreEntry{}
		db.SetClusterSlot(clusterSlotCachedReplicatedStore, entry)
	}
	entry.mu.Lock()
	entry.identity = id
	entry.raw = bytes.Clone(raw)
	entry.mu.Unlock()
	return id
}

func catalogGetReplicatedApply(c sqldriver.CatalogHost) *replicatedApplyMeta {
	v, _ := catalogGetReplicatedApplyErr(c)
	return v
}

func catalogGetReplicatedApplyErr(c sqldriver.CatalogHost) (*replicatedApplyMeta, error) {
	if c == nil {
		return nil, nil
	}
	raw := c.ExtensionRaw(replCatalogKeyReplicatedApply)
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded replicatedApplyMetaVibe
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := decoded.meta
	return &v, nil
}

func catalogSetReplicatedApply(c sqldriver.CatalogHost, m *replicatedApplyMeta) {
	if c == nil {
		return
	}
	if m == nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedApply, nil)
		return
	}
	encoded := replicatedApplyMetaVibe{meta: *m}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedApply, json.RawMessage(`{invalid}`))
		return
	}
	c.SetExtensionRaw(replCatalogKeyReplicatedApply, raw)
}

func catalogGetReplicatedChildApply(c sqldriver.CatalogHost) *replicatedApplyMeta {
	v, _ := catalogGetReplicatedChildApplyErr(c)
	return v
}

func catalogGetReplicatedChildApplyErr(c sqldriver.CatalogHost) (*replicatedApplyMeta, error) {
	if c == nil {
		return nil, nil
	}
	raw := c.ExtensionRaw(replCatalogKeyReplicatedChildApply)
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded replicatedApplyMetaVibe
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := decoded.meta
	return &v, nil
}

func catalogSetReplicatedChildApply(c sqldriver.CatalogHost, m *replicatedApplyMeta) {
	if c == nil {
		return
	}
	if m == nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedChildApply, nil)
		return
	}
	encoded := replicatedApplyMetaVibe{meta: *m}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedChildApply, json.RawMessage(`{invalid}`))
		return
	}
	c.SetExtensionRaw(replCatalogKeyReplicatedChildApply, raw)
}

func catalogGetShardStore(c sqldriver.CatalogHost) *ShardStoreIdentity {
	v, _ := catalogGetShardStoreErr(c)
	return v
}

func catalogGetShardStoreErr(c sqldriver.CatalogHost) (*ShardStoreIdentity, error) {
	if c == nil {
		return nil, nil
	}
	raw := c.ExtensionRaw(replCatalogKeyShardStore)
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded shardStoreIdentityVibe
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := ShardStoreIdentity(decoded)
	return &v, nil
}

func catalogGetShardStoreFence(c sqldriver.CatalogHost) *ShardStoreFence {
	v, _ := catalogGetShardStoreFenceErr(c)
	return v
}

func catalogGetShardStoreFenceErr(c sqldriver.CatalogHost) (*ShardStoreFence, error) {
	if c == nil {
		return nil, nil
	}
	raw := c.ExtensionRaw(replCatalogKeyShardStoreFence)
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded shardStoreFenceVibe
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := ShardStoreFence(decoded)
	return &v, nil
}

func catalogSetShardStoreFence(c sqldriver.CatalogHost, f *ShardStoreFence) {
	if c == nil {
		return
	}
	if f == nil {
		c.SetExtensionRaw(replCatalogKeyShardStoreFence, nil)
		return
	}
	encoded := shardStoreFenceVibe(*f)
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.SetExtensionRaw(replCatalogKeyShardStoreFence, json.RawMessage(`{invalid}`))
		return
	}
	c.SetExtensionRaw(replCatalogKeyShardStoreFence, raw)
}

func replApplyErrors() replapply.Errors {
	return replapply.Errors{
		Closed:                     ErrReplicatedApplyClosed,
		DatabaseClosed:             sqldriver.ErrDatabaseClosed,
		Mismatch:                   ErrReplicatedApplyMismatch,
		Busy:                       ErrReplicatedApplyBusy,
		BasePending:                ErrReplicatedApplyBasePending,
		Uninitialized:              ErrReplicatedApplyUninitialized,
		Profile:                    ErrReplicatedShardStoreProfile,
		IdentityMismatch:           ErrReplicatedShardStoreIdentityMismatch,
		WALBaseInvalid:             ErrWALBasePreparation,
		ShardStoreUnbound:          ErrShardStoreUnbound,
		ShardStoreIdentityMismatch: ErrShardStoreIdentityMismatch,
		ShardStoreServingClaimed:   ErrShardStoreServingClaimed,
		DirectWriteFenced:          ErrDirectWriteFenced,
		ChildStageBusy:             ErrReplicatedChildStageBusy,
		SnapshotStageProof:         ErrReplicatedSnapshotStageProof,
	}
}

func toReplLimits(l ReplicatedShardStoreLimits) replapply.Limits {
	return replapply.Limits(l)
}

func fromReplLimits(l replapply.Limits) ReplicatedShardStoreLimits {
	return ReplicatedShardStoreLimits(l)
}

func toReplBinding(b ReplicatedShardStoreBinding) replapply.StoreBinding {
	return replapply.StoreBinding{
		ClusterID:             b.ClusterID,
		ClusterIncarnation:    b.ClusterIncarnation,
		TopologyRecoveryEpoch: b.TopologyRecoveryEpoch,
		Distribution:          b.Distribution,
		Shard:                 b.Shard,
		AllocationGeneration:  b.AllocationGeneration,
		ShardIncarnation:      b.ShardIncarnation,
		GroupID:               b.GroupID,
		MemberID:              b.MemberID,
		StoreID:               b.StoreID,
		Authority: replapply.Authority{
			ActivePolicyGeneration: b.Authority.ActivePolicyGeneration,
			ProtectionEpoch:        b.Authority.ProtectionEpoch,
			OwnershipEpoch:         b.Authority.OwnershipEpoch,
			SchemaGeneration:       b.Authority.SchemaGeneration,
			RoutingVersion:         b.Authority.RoutingVersion,
			RouteGeneration:        b.Authority.RouteGeneration,
		},
	}
}

func fromReplBinding(b replapply.StoreBinding) ReplicatedShardStoreBinding {
	return ReplicatedShardStoreBinding{
		ClusterID:             b.ClusterID,
		ClusterIncarnation:    b.ClusterIncarnation,
		TopologyRecoveryEpoch: b.TopologyRecoveryEpoch,
		Distribution:          b.Distribution,
		Shard:                 b.Shard,
		AllocationGeneration:  b.AllocationGeneration,
		ShardIncarnation:      b.ShardIncarnation,
		GroupID:               b.GroupID,
		MemberID:              b.MemberID,
		StoreID:               b.StoreID,
		Authority: ReplicatedAuthorityProfile{
			ActivePolicyGeneration: b.Authority.ActivePolicyGeneration,
			ProtectionEpoch:        b.Authority.ProtectionEpoch,
			OwnershipEpoch:         b.Authority.OwnershipEpoch,
			SchemaGeneration:       b.Authority.SchemaGeneration,
			RoutingVersion:         b.Authority.RoutingVersion,
			RouteGeneration:        b.Authority.RouteGeneration,
		},
	}
}

func toReplRelation(r ReplicatedShardRelationIdentity) replapply.RelationIdentity {
	return replapply.RelationIdentity{
		Relation:         r.Relation,
		Kind:             replapply.RelationKind(r.Kind),
		Table:            r.Table,
		Storage:          r.Storage,
		Limits:           toReplLimits(r.Limits),
		LocalIndexDigest: r.LocalIndexDigest,
		SchemaDigest:     r.SchemaDigest,
		Columnar:         r.Columnar,
		IndexID:          r.IndexID,
		Incarnation:      r.Incarnation,
		LocatorCount:     r.LocatorCount,
		Unique:           r.Unique,
		KeyEncoding:      replapply.RelationKeyEncoding(r.KeyEncoding),
		KeyArity:         r.KeyArity,
		TupleVersion:     r.TupleVersion,
		MapperVersion:    r.MapperVersion,
		BucketBits:       r.BucketBits,
	}
}

func toReplRelations(rs []ReplicatedShardRelationIdentity) []replapply.RelationIdentity {
	if len(rs) == 0 {
		return nil
	}
	out := make([]replapply.RelationIdentity, len(rs))
	for i := range rs {
		out[i] = toReplRelation(rs[i])
	}
	return out
}

func toReplStoreIdentity(id ReplicatedShardStoreIdentity) replapply.StoreIdentity {
	return replapply.StoreIdentity{
		Format:                   id.Format,
		Binding:                  toReplBinding(id.Binding),
		LogID:                    id.LogID,
		UserTable:                id.UserTable,
		UserStorage:              id.UserStorage,
		UserPrimaryKeys:          id.UserPrimaryKeys,
		UserLimits:               toReplLimits(id.UserLimits),
		RelationCount:            id.RelationCount,
		RelationSchemaGeneration: id.RelationSchemaGeneration,
		Relations:                toReplRelations(id.Relations),
		Sidecars:                 id.Sidecars,
	}
}

func toReplApplyIdentity(id ReplicatedApplyIdentity) replapply.ApplyIdentity {
	return replapply.ApplyIdentity{
		Format:                           id.Format,
		Storage:                          id.Storage,
		CaptureStorage:                   id.CaptureStorage,
		ValidationProfile:                id.ValidationProfile,
		ValidationDigest:                 id.ValidationDigest,
		SystemLimits:                     toReplLimits(id.SystemLimits),
		CaptureLimits:                    toReplLimits(id.CaptureLimits),
		MaxSessions:                      id.MaxSessions,
		RetryWindow:                      id.RetryWindow,
		TxnLimits:                        id.TxnLimits,
		Placement:                        id.Placement,
		RequestLedgerCapacityBytes:       id.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: id.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          id.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            id.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       id.RequestLedgerRangeIdentity,
		Sidecars:                         id.Sidecars,
	}
}

func fromReplApplyIdentity(id replapply.ApplyIdentity) ReplicatedApplyIdentity {
	return ReplicatedApplyIdentity{
		Format:                           id.Format,
		Storage:                          id.Storage,
		CaptureStorage:                   id.CaptureStorage,
		ValidationProfile:                id.ValidationProfile,
		ValidationDigest:                 id.ValidationDigest,
		SystemLimits:                     fromReplLimits(id.SystemLimits),
		CaptureLimits:                    fromReplLimits(id.CaptureLimits),
		MaxSessions:                      id.MaxSessions,
		RetryWindow:                      id.RetryWindow,
		TxnLimits:                        id.TxnLimits,
		Placement:                        id.Placement,
		RequestLedgerCapacityBytes:       id.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: id.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          id.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            id.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       id.RequestLedgerRangeIdentity,
		Sidecars:                         id.Sidecars,
	}
}

func toReplApplyMeta(m replicatedApplyMeta) replapply.ApplyMeta {
	return replapply.ApplyMeta{
		Format:                           m.Format,
		Storage:                          m.Storage,
		CaptureStorage:                   m.CaptureStorage,
		ValidationProfile:                m.ValidationProfile,
		ValidationDigest:                 m.ValidationDigest,
		SystemLimits:                     toReplLimits(m.SystemLimits),
		CaptureLimits:                    toReplLimits(m.CaptureLimits),
		MaxSessions:                      m.MaxSessions,
		RetryWindow:                      m.RetryWindow,
		TxnMaxTables:                     m.TxnMaxTables,
		TxnMaxDocuments:                  m.TxnMaxDocuments,
		TxnMaxBytes:                      m.TxnMaxBytes,
		Placement:                        m.Placement,
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
		Sidecars:                         m.Sidecars,
	}
}

func fromReplApplyMeta(m replapply.ApplyMeta) replicatedApplyMeta {
	return replicatedApplyMeta{
		Format:                           m.Format,
		Storage:                          m.Storage,
		CaptureStorage:                   m.CaptureStorage,
		ValidationProfile:                m.ValidationProfile,
		ValidationDigest:                 m.ValidationDigest,
		SystemLimits:                     fromReplLimits(m.SystemLimits),
		CaptureLimits:                    fromReplLimits(m.CaptureLimits),
		MaxSessions:                      m.MaxSessions,
		RetryWindow:                      m.RetryWindow,
		TxnMaxTables:                     m.TxnMaxTables,
		TxnMaxDocuments:                  m.TxnMaxDocuments,
		TxnMaxBytes:                      m.TxnMaxBytes,
		Placement:                        m.Placement,
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
		Sidecars:                         m.Sidecars,
	}
}

func toReplAddedRelation(e replicatedAddedRelation) replapply.AddedRelation {
	return replapply.AddedRelation{
		Name:             e.Name,
		Storage:          e.Storage,
		IndexID:          e.IndexID,
		Incarnation:      e.Incarnation,
		LocatorCount:     e.LocatorCount,
		Unique:           e.Unique,
		KeyEncoding:      e.KeyEncoding,
		KeyArity:         e.KeyArity,
		TupleVersion:     e.TupleVersion,
		MapperVersion:    e.MapperVersion,
		BucketBits:       e.BucketBits,
		ValidationDigest: e.ValidationDigest,
		Limits:           toReplLimits(e.Limits),
	}
}

func fromReplAddedRelation(e replapply.AddedRelation) replicatedAddedRelation {
	return replicatedAddedRelation{
		Name:             e.Name,
		Storage:          e.Storage,
		IndexID:          e.IndexID,
		Incarnation:      e.Incarnation,
		LocatorCount:     e.LocatorCount,
		Unique:           e.Unique,
		KeyEncoding:      e.KeyEncoding,
		KeyArity:         e.KeyArity,
		TupleVersion:     e.TupleVersion,
		MapperVersion:    e.MapperVersion,
		BucketBits:       e.BucketBits,
		ValidationDigest: e.ValidationDigest,
		Limits:           fromReplLimits(e.Limits),
	}
}

func toReplAddedRelations(es []replicatedAddedRelation) []replapply.AddedRelation {
	if len(es) == 0 {
		return nil
	}
	out := make([]replapply.AddedRelation, len(es))
	for i := range es {
		out[i] = toReplAddedRelation(es[i])
	}
	return out
}

func fromReplAddedRelations(es []replapply.AddedRelation) []replicatedAddedRelation {
	if len(es) == 0 {
		return nil
	}
	out := make([]replicatedAddedRelation, len(es))
	for i := range es {
		out[i] = fromReplAddedRelation(es[i])
	}
	return out
}

func toReplOpenRelation(r replicatedOpenRelation) replapply.OpenRelation {
	return replapply.OpenRelation{
		Entry: toReplAddedRelation(r.entry),
		File:  r.file,
		Table: r.table,
	}
}

func toReplOpenRelations(rs []replicatedOpenRelation) []replapply.OpenRelation {
	if len(rs) == 0 {
		return nil
	}
	out := make([]replapply.OpenRelation, len(rs))
	for i := range rs {
		out[i] = toReplOpenRelation(rs[i])
	}
	return out
}

// replApplyHost adapts *ReplicatedApply to replapply.ApplyHost and replapply.WALBaseHost.
type replApplyHost struct {
	a *ReplicatedApply
}

func (a *ReplicatedApply) replApplyHost() replApplyHost {
	return replApplyHost{a: a}
}

func (h replApplyHost) Valid() bool {
	return h.a != nil && h.a.database != nil
}

func (h replApplyHost) Errors() replapply.Errors { return replApplyErrors() }
func (h replApplyHost) Lock()                    { h.a.database.Lock() }
func (h replApplyHost) RLock()                   { h.a.database.RLock() }
func (h replApplyHost) Unlock()                  { h.a.database.Unlock() }
func (h replApplyHost) RUnlock()                 { h.a.database.RUnlock() }
func (h replApplyHost) CheckLocked() error       { return h.a.checkLocked() }
func (h replApplyHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}
func (h replApplyHost) CheckActiveLocked() error { return h.a.checkActiveLocked() }
func (h replApplyHost) Machine() *replapply.Machine {
	return h.a.machine
}
func (h replApplyHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.a.database.CheckpointGroup()
}
func (h replApplyHost) BaseIdentity() (replapply.StoreIdentity, bool) {
	base := catalogGetReplicatedShardStore(h.a.database.Catalog())
	if base == nil {
		return replapply.StoreIdentity{}, false
	}
	return toReplStoreIdentity(*base), true
}
func (h replApplyHost) BundleIdentityLocked(base replapply.StoreIdentity) replapply.StoreIdentity {
	rels, _ := h.a.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	return replapply.BundleIdentity(base, toReplOpenRelations(rels))
}
func (h replApplyHost) ApplyTable() *durable.Table {
	return h.a.database.ReplicatedApplyTable()
}
func (h replApplyHost) CaptureTable() *durable.Table {
	return h.a.database.ReplicatedCaptureTable()
}
func (h replApplyHost) EnsureCaptureStorageLocked() (*durable.Table, error) {
	return ensureReplicatedCaptureStorageLocked(h.a.database)
}
func (h replApplyHost) RelationTable(name string) *durable.Table {
	return h.a.database.TableDurable(name)
}
func (h replApplyHost) WALBaseState() replapply.WALBaseState {
	return replapply.WALBaseState(h.a.walBaseState)
}
func (h replApplyHost) SetWALBaseState(state replapply.WALBaseState) {
	h.a.walBaseState = replicatedWALBaseState(state)
}
func (h replApplyHost) WALBasePending() replapply.GenerationActivationIdentity {
	return h.a.walBasePending
}
func (h replApplyHost) SetWALBasePending(id replapply.GenerationActivationIdentity) {
	h.a.walBasePending = id
}
func (h replApplyHost) WakeWALBaseWaitersLocked() {
	h.a.wakeWALBaseWaitersLocked()
}
func (h replApplyHost) ActivationBasePending() [sha256.Size]byte {
	return h.a.activationBasePending
}
func (h replApplyHost) ClearActivationBasePending() {
	h.a.activationBasePending = [sha256.Size]byte{}
}
func (h replApplyHost) SetSeedPending(pending bool) {
	h.a.database.SetReplicatedSeedPending(pending)
}
func (h replApplyHost) SetAttempt(state replapply.AttemptState, generation uint64) {
	h.a.attemptState = replicatedApplyAttemptState(state)
	h.a.attemptGeneration = generation
}
func (h replApplyHost) UserGeneration() uint64 {
	return h.a.table.Durable().Generation()
}
func (h replApplyHost) RecordBatchCompletionStats(captured uint64, complete bool) {
	h.a.batchCompletionBatches++
	h.a.batchCompletionEntries += captured
	if complete {
		h.a.batchCompletionComplete++
	}
}
func (h replApplyHost) ApplyIdentity() replapply.ApplyIdentity {
	return toReplApplyIdentity(h.a.identity)
}
func (h replApplyHost) PlacementRange() replapply.KeyRange {
	return h.a.identity.Placement.Range
}
func (h replApplyHost) CaptureGenerationLocked() uint64 {
	return captureGenerationLocked(h.a.database)
}
func (h replApplyHost) ScanHook() func() {
	return captureWALBaseScanHook
}

// replStorageHost adapts sqldriver.DriverStoreOps to replapply.StorageHost.
type replStorageHost struct {
	d sqldriver.DriverStoreOps
}

func newReplStorageHost(d sqldriver.DriverStoreOps) replStorageHost {
	return replStorageHost{d: d}
}

func (h replStorageHost) Errors() replapply.Errors                  { return replApplyErrors() }
func (h replStorageHost) Closed() bool                              { return h.d == nil || h.d.Closed() }
func (h replStorageHost) DataDir() string                           { return h.d.DataDir() }
func (h replStorageHost) TxnLog() *durable.TxnLog                   { return h.d.TxnLog() }
func (h replStorageHost) CheckpointGroup() *durable.CheckpointGroup { return h.d.CheckpointGroup() }
func (h replStorageHost) MetaCallbacks() replapply.MetaCallbacks {
	return replapply.MetaCallbacks{
		ValidateStorageIdentity:      sqldriver.ValidateStorageIdentity,
		RelationApplyManifestDigest:  replapply.RelationApplyManifestDigest,
		DefaultDriverTxnMaxDocuments: sqldriver.DefaultDriverTxnLimits().MaxDocuments,
	}
}
func (h replStorageHost) ExistingApply() (*replapply.ApplyMeta, bool) {
	m := catalogGetReplicatedApply(h.d.Catalog())
	if m == nil {
		return nil, false
	}
	conv := toReplApplyMeta(*m)
	return &conv, true
}
func (h replStorageHost) ReservedChildApply() (*replapply.ApplyMeta, bool) {
	m := catalogGetReplicatedChildApply(h.d.Catalog())
	if m == nil {
		return nil, false
	}
	conv := toReplApplyMeta(*m)
	return &conv, true
}
func (h replStorageHost) ApplyTable() *durable.Table   { return h.d.ReplicatedApplyTable() }
func (h replStorageHost) ApplyFile() *os.File          { return h.d.ReplicatedApplyFile() }
func (h replStorageHost) CaptureTable() *durable.Table { return h.d.ReplicatedCaptureTable() }
func (h replStorageHost) CaptureFile() *os.File        { return h.d.ReplicatedCaptureFile() }
func (h replStorageHost) SetApplyStorage(table *durable.Table, file *os.File) {
	h.d.SetReplicatedApplyTable(table)
	h.d.SetReplicatedApplyFile(file)
}
func (h replStorageHost) SetCaptureStorage(table *durable.Table, file *os.File) {
	h.d.SetReplicatedCaptureTable(table)
	h.d.SetReplicatedCaptureFile(file)
}
func (h replStorageHost) SetApplyMeta(meta *replapply.ApplyMeta) {
	if meta == nil {
		catalogSetReplicatedApply(h.d.Catalog(), nil)
		return
	}
	conv := fromReplApplyMeta(*meta)
	catalogSetReplicatedApply(h.d.Catalog(), &conv)
}
func (h replStorageHost) SetChildApplyMeta(meta *replapply.ApplyMeta) {
	if meta == nil {
		catalogSetReplicatedChildApply(h.d.Catalog(), nil)
		return
	}
	conv := fromReplApplyMeta(*meta)
	catalogSetReplicatedChildApply(h.d.Catalog(), &conv)
}
func (h replStorageHost) CatalogWritePending() bool     { return h.d.CatalogWritePending() }
func (h replStorageHost) SetCatalogWritePending(p bool) { h.d.SetCatalogWritePending(p) }
func (h replStorageHost) PersistCatalogLocked(custom func() (bool, error)) (bool, error) {
	if custom != nil {
		return custom()
	}
	return h.d.PersistCatalogLocked()
}
func (h replStorageHost) CheckRetirementCapacityLocked(count int) error {
	return h.d.CheckRetirementCapacityLocked(count)
}
func (h replStorageHost) EnsureDataDir() error {
	return h.d.EnsureDataDir()
}
func (h replStorageHost) NewStorageIdentityLocked() (string, error) {
	return h.d.NewStorageIdentityLocked()
}
func (h replStorageHost) CreatePublishableTemp(prefix string) (*os.File, error) {
	return sqldriver.CreatePublishableTableTemp(h.d.DataDir(), prefix)
}
func (h replStorageHost) PublishTableStorageLocked(
	tmpPath, finalPath string, file *os.File, table *durable.Table, opts durable.Options,
) (*os.File, *durable.Table, error) {
	return h.d.PublishTableStorageLocked(tmpPath, finalPath, file, table, opts)
}
func (h replStorageHost) DiscardUnpublishedStorageLocked(table *durable.Table, file *os.File, path string) error {
	return h.d.DiscardUnpublishedStorageLocked(table, file, path)
}
func (h replStorageHost) AdoptTable(table *durable.Table) error {
	return adoptReplicatedApplyTable(h.d, table)
}
func (h replStorageHost) DetachTable(table *durable.Table) error {
	return detachReplicatedApplyTable(h.d, table)
}

// replRelationDirHost adapts *ReplicatedApply to replapply.RelationDirHost.
type replRelationDirHost struct {
	a *ReplicatedApply
}

func (a *ReplicatedApply) replRelationDirHost() replRelationDirHost {
	return replRelationDirHost{a: a}
}

func (h replRelationDirHost) Errors() replapply.Errors { return replApplyErrors() }
func (h replRelationDirHost) DataDir() string          { return h.a.database.DataDir() }
func (h replRelationDirHost) ApplyMeta() (*replapply.ApplyMeta, bool) {
	m := catalogGetReplicatedApply(h.a.database.Catalog())
	if m == nil {
		return nil, false
	}
	conv := toReplApplyMeta(*m)
	return &conv, true
}
func (h replRelationDirHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.a.database.CheckpointGroup()
}
func (h replRelationDirHost) BaseRelations() []replapply.RelationIdentity {
	return toReplRelations(h.a.baseRelations())
}
func (h replRelationDirHost) OpenRelations() []replapply.OpenRelation {
	rels, _ := h.a.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	return toReplOpenRelations(rels)
}
func (h replRelationDirHost) AppendOpenRelation(rel replapply.OpenRelation) {
	rels, _ := h.a.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	rels = append(rels, replicatedOpenRelation{
		entry: fromReplAddedRelation(rel.Entry),
		file:  rel.File,
		table: rel.Table,
	})
	h.a.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedRelations, rels)
}
func (h replRelationDirHost) RelationDirectory() []replapply.AddedRelation {
	dir, _ := h.a.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelationDirectory).([]replicatedAddedRelation)
	return toReplAddedRelations(dir)
}
func (h replRelationDirHost) SetRelationDirectory(entries []replapply.AddedRelation) {
	h.a.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedRelationDirectory, fromReplAddedRelations(entries))
}
func (h replRelationDirHost) DirectorySync(dir string) error {
	return h.a.database.DirectorySync(dir)
}
func (h replRelationDirHost) PlacementRange() replapply.KeyRange {
	return h.a.identity.Placement.Range
}
func (h replRelationDirHost) ValidateBundleRelationName(name string) error {
	return validateReplicatedBundleRelationName(name)
}

// replShardStoreHost adapts *sqldriver.Database to replapply.ShardStoreHost.
type replShardStoreHost struct {
	d    *sqldriver.Database
	core sqldriver.DriverStoreOps
}

func (h *replShardStoreHost) Errors() replapply.Errors { return replApplyErrors() }
func (h *replShardStoreHost) ConnectorReady() (bool, error) {
	if h.d == nil {
		return false, sqldriver.ErrDatabaseClosed
	}
	connector := h.d.ConnectorHost()
	if connector == nil {
		return false, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	if connector.Closed() || connector.Driver() == nil {
		connector.Unlock()
		return false, sqldriver.ErrDatabaseClosed
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	connector.Unlock()
	if !ok {
		return false, sqldriver.ErrDatabaseClosed
	}
	h.core = core
	return true, nil
}
func (h *replShardStoreHost) Lock()        { h.core.Lock() }
func (h *replShardStoreHost) Unlock()      { h.core.Unlock() }
func (h *replShardStoreHost) Closed() bool { return h.core.Closed() }
func (h *replShardStoreHost) Path() string { return h.core.Path() }
func (h *replShardStoreHost) HasReplicatedShardStore() bool {
	return h.core.Catalog().HasReplicatedShardStore()
}
func (h *replShardStoreHost) ShardStore() (*replapply.ShardStoreIdentity, bool) {
	ss := catalogGetShardStore(h.core.Catalog())
	if ss == nil {
		return nil, false
	}
	return ss, true
}
func (h *replShardStoreHost) ShardStoreFence() (replapply.ShardStoreFence, bool) {
	f := catalogGetShardStoreFence(h.core.Catalog())
	if f == nil {
		return replapply.ShardStoreFence{}, false
	}
	return *f, true
}
func (h *replShardStoreHost) HasServingClaim() bool {
	claim, _ := h.core.GetClusterSlot(sqldriver.ClusterSlotServingClaim).(*ShardStoreServingClaim)
	return claim != nil
}
func (h *replShardStoreHost) SettleCatalogLocked() error {
	return h.core.SettleCatalogLocked()
}
func (h *replShardStoreHost) CatalogWritePending() bool     { return h.core.CatalogWritePending() }
func (h *replShardStoreHost) SetCatalogWritePending(p bool) { h.core.SetCatalogWritePending(p) }
func (h *replShardStoreHost) SetShardStoreFence(fence *replapply.ShardStoreFence) {
	catalogSetShardStoreFence(h.core.Catalog(), fence)
}
func (h *replShardStoreHost) PersistCatalogLocked(custom func() (bool, error)) (bool, error) {
	if custom != nil {
		return custom()
	}
	return h.core.PersistCatalogLocked()
}
func (h *replShardStoreHost) InstallServingClaim(identity replapply.ShardStoreIdentity, fence replapply.ShardStoreFence) {
	h.core.SetClusterSlot(sqldriver.ClusterSlotServingClaim, &ShardStoreServingClaim{
		database: h.core,
		identity: identity,
		fence:    fence,
	})
}

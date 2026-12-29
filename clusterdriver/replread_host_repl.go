package clusterdriver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibegraph/graphwalk"
)

func replReadErrors() replread.Errors {
	return replread.Errors{
		Closed:              ErrReplicatedApplyClosed,
		Mismatch:            ErrReplicatedApplyMismatch,
		ReadReuseUnsupport:  sqldriver.ErrReplicatedReadReuseUnsupported,
		LeaseClosed:         ErrReplicatedReadLeaseClosed,
		CursorOpen:          sqldriver.ErrCursorOpen,
		SessionClosed:       sqldriver.ErrSessionClosed,
		ReadOnlyTx:          sqldriver.ErrReadOnlyTransaction,
		DatabaseClosed:      sqldriver.ErrDatabaseClosed,
		NoTransaction:       sqldriver.ErrNoTransaction,
		TransactionActive:   sqldriver.ErrTransactionActive,
		TransactionConflict: sqldriver.ErrTransactionConflict,
		TransactionTooLarge: sqldriver.ErrTransactionTooLarge,
		TableNotFound:       sqldriver.ErrTableNotFound,
		GraphLimit:          sqldriver.ErrGraphLimit,
		GraphProjection:     errGraphProjection,
		GraphID:             errGraphID,
		GraphWeight:         errGraphWeight,
		GraphEdgeID:         errGraphEdgeID,
		InvalidForeignKey:   sqldriver.ErrInvalidForeignKey,
		ShardStoreProfile:   ErrReplicatedShardStoreProfile,
	}
}

func relationKindToReplRead(kind ReplicatedShardRelationKind) replread.RelationKind {
	switch kind {
	case ReplicatedShardRelationJSON:
		return replread.RelationKindJSON
	case ReplicatedShardRelationGlobalIndex:
		return replread.RelationKindGlobalIndex
	default:
		return 0
	}
}

func relationDescriptorToReplRead(r ReplicatedShardRelationIdentity) replread.RelationDescriptor {
	return replread.RelationDescriptor{
		Relation:     r.Relation,
		Kind:         relationKindToReplRead(r.Kind),
		Table:        r.Table,
		Storage:      r.Storage,
		IndexID:      r.IndexID,
		Incarnation:  r.Incarnation,
		LocatorCount: r.LocatorCount,
		KeyArity:     r.KeyArity,
		TupleVersion: r.TupleVersion,
		Unique:       r.Unique,
		MaxKeyBytes:  r.Limits.MaxKeyBytes,
		MaxDocBytes:  r.Limits.MaxDocumentBytes,
	}
}

// replReadFenceHost adapts *ReplicatedApply to replread.ReadFenceHost.
type replReadFenceHost struct{ a *ReplicatedApply }

func (h replReadFenceHost) Valid() bool        { return h.a != nil && h.a.database != nil }
func (h replReadFenceHost) RLock()             { h.a.database.RLock() }
func (h replReadFenceHost) RUnlock()           { h.a.database.RUnlock() }
func (h replReadFenceHost) CheckLocked() error { return h.a.checkLocked() }
func (h replReadFenceHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}
func (h replReadFenceHost) PointReadBatchAdmittedInto(
	packed []byte, minimumApplied uint64, maxResultBytes int, dst []byte,
	admission replread.PointReadBatchAdmission,
) (replread.PointReadBatchResult, error) {
	return h.a.machine.PointReadBatchAdmittedInto(packed, minimumApplied, maxResultBytes, dst, admission)
}
func (h replReadFenceHost) ExecutionPinRead(pin replread.ExecutionPinID, minimumApplied uint64) (replread.ExecutionPinReadResult, error) {
	return h.a.machine.ExecutionPinRead(pin, minimumApplied)
}
func (h replReadFenceHost) ScanActiveExecutionPins(group replread.ExecutionPinGroupID, after replread.ExecutionPinID, limit int, minimumApplied uint64) (replread.ExecutionPinScanResult, error) {
	return h.a.machine.ScanActiveExecutionPins(group, after, limit, minimumApplied)
}
func (h replReadFenceHost) RouteGateRead(minimumApplied uint64) (replread.RouteGateReadResult, error) {
	return h.a.machine.RouteGateRead(minimumApplied)
}
func (h replReadFenceHost) Errors() replread.Errors { return replReadErrors() }

// replReadKeyHost adapts *ReplicatedApply to replread.ReadKeyHost.
type replReadKeyHost struct{ a *ReplicatedApply }

func (h replReadKeyHost) Valid() bool        { return h.a != nil && h.a.database != nil }
func (h replReadKeyHost) RLock()             { h.a.database.RLock() }
func (h replReadKeyHost) RUnlock()           { h.a.database.RUnlock() }
func (h replReadKeyHost) CheckLocked() error { return h.a.checkLocked() }
func (h replReadKeyHost) HasReplicatedShardStore() bool {
	return h.a.database.Catalog().HasReplicatedShardStore()
}
func (h replReadKeyHost) BaseStoreMeta() (userTable string, relationCount uint16, schemaGen, allocationGen uint64, layoutToken any, ok bool) {
	base := sqldriver.DriverCachedReplicatedStore(h.a.database)
	if base == nil {
		return "", 0, 0, 0, nil, false
	}
	return base.UserTable, base.RelationCount, uint64(base.Binding.Authority.SchemaGeneration), uint64(base.Binding.AllocationGeneration), sqldriver.DriverLayoutTokenPtr(h.a.database), true
}
func (h replReadKeyHost) RelationTableAt(id uint16) (string, bool) {
	base := sqldriver.DriverCachedReplicatedStore(h.a.database)
	if base == nil || id == 0 || int(id) > len(base.Relations) {
		return "", false
	}
	return base.Relations[int(id)-1].Table, true
}
func (h replReadKeyHost) TablePrimaryPaths(tableName string) ([]string, bool) {
	m, ok := h.a.database.Catalog().LookupTableMeta(tableName)
	if !ok {
		return nil, false
	}
	return m.PrimaryKeyPaths(), true
}
func (h replReadKeyHost) PrimaryPathsMatchTable(paths [][]byte, tableName string) bool {
	t, ok := h.a.database.LookupTableHost(tableName)
	if !ok || t == nil || t.MetaOps() == nil {
		return false
	}
	pks := t.MetaOps().PrimaryKeyPaths()
	pk := ""
	if len(pks) == 1 {
		pk = pks[0]
	}
	return sqldriver.PrimaryPathsMatchTable(paths, pk, pks)
}
func (h replReadKeyHost) RelationManifestDigest() ([32]byte, error) {
	return h.a.machine.RelationManifestDigest()
}
func (h replReadKeyHost) Errors() replread.Errors { return replReadErrors() }

func relationIdentityFromDriver(r sqldriver.ReplicatedShardRelationIdentity) ReplicatedShardRelationIdentity {
	return ReplicatedShardRelationIdentity{
		Relation:         r.Relation,
		Kind:             ReplicatedShardRelationKind(r.Kind),
		Table:            r.Table,
		Storage:          r.Storage,
		Limits:           ReplicatedShardStoreLimits(r.Limits),
		LocalIndexDigest: r.LocalIndexDigest,
		SchemaDigest:     r.SchemaDigest,
		Columnar:         r.Columnar,
		IndexID:          r.IndexID,
		Incarnation:      r.Incarnation,
		LocatorCount:     r.LocatorCount,
		Unique:           r.Unique,
		KeyEncoding:      ReplicatedRelationKeyEncoding(r.KeyEncoding),
		KeyArity:         r.KeyArity,
		TupleVersion:     r.TupleVersion,
		MapperVersion:    r.MapperVersion,
		BucketBits:       r.BucketBits,
	}
}

func replicatedStoreFromDriver(s *sqldriver.ReplicatedShardStoreIdentity) ReplicatedShardStoreIdentity {
	if s == nil {
		return ReplicatedShardStoreIdentity{}
	}
	rels := make([]ReplicatedShardRelationIdentity, len(s.Relations))
	for i, r := range s.Relations {
		rels[i] = relationIdentityFromDriver(r)
	}
	return ReplicatedShardStoreIdentity{
		Format: s.Format,
		Binding: ReplicatedShardStoreBinding{
			ClusterID:             s.Binding.ClusterID,
			ClusterIncarnation:    s.Binding.ClusterIncarnation,
			TopologyRecoveryEpoch: s.Binding.TopologyRecoveryEpoch,
			Distribution:          s.Binding.Distribution,
			Shard:                 s.Binding.Shard,
			AllocationGeneration:  s.Binding.AllocationGeneration,
			ShardIncarnation:      s.Binding.ShardIncarnation,
			GroupID:               s.Binding.GroupID,
			MemberID:              s.Binding.MemberID,
			StoreID:               s.Binding.StoreID,
			Authority:             ReplicatedAuthorityProfile(s.Binding.Authority),
		},
		LogID:                    s.LogID,
		UserTable:                s.UserTable,
		UserStorage:              s.UserStorage,
		UserPrimaryKeys:          s.UserPrimaryKeys,
		UserLimits:               ReplicatedShardStoreLimits(s.UserLimits),
		Sidecars:                 s.Sidecars,
		RelationCount:            s.RelationCount,
		RelationSchemaGeneration: s.RelationSchemaGeneration,
		RelationManifestDigest:   s.RelationManifestDigest,
		Relations:                rels,
	}
}

func replicatedStoreEqualDriver(local ReplicatedShardStoreIdentity, s *sqldriver.ReplicatedShardStoreIdentity) bool {
	if s == nil ||
		local.Format != s.Format ||
		local.LogID != s.LogID ||
		local.UserTable != s.UserTable ||
		local.UserStorage != s.UserStorage ||
		local.UserLimits != ReplicatedShardStoreLimits(s.UserLimits) ||
		local.Sidecars != s.Sidecars ||
		local.RelationCount != s.RelationCount ||
		local.RelationSchemaGeneration != s.RelationSchemaGeneration ||
		local.RelationManifestDigest != s.RelationManifestDigest ||
		len(local.UserPrimaryKeys) != len(s.UserPrimaryKeys) ||
		len(local.Relations) != len(s.Relations) ||
		local.Binding.ClusterID != s.Binding.ClusterID ||
		local.Binding.ClusterIncarnation != s.Binding.ClusterIncarnation ||
		local.Binding.TopologyRecoveryEpoch != s.Binding.TopologyRecoveryEpoch ||
		local.Binding.Distribution != s.Binding.Distribution ||
		local.Binding.Shard != s.Binding.Shard ||
		local.Binding.AllocationGeneration != s.Binding.AllocationGeneration ||
		local.Binding.ShardIncarnation != s.Binding.ShardIncarnation ||
		local.Binding.GroupID != s.Binding.GroupID ||
		local.Binding.MemberID != s.Binding.MemberID ||
		local.Binding.StoreID != s.Binding.StoreID ||
		local.Binding.Authority != ReplicatedAuthorityProfile(s.Binding.Authority) {
		return false
	}
	for i := range local.UserPrimaryKeys {
		if local.UserPrimaryKeys[i] != s.UserPrimaryKeys[i] {
			return false
		}
	}
	for i := range local.Relations {
		if local.Relations[i] != relationIdentityFromDriver(s.Relations[i]) {
			return false
		}
	}
	return true
}

// replReadGraphHost adapts *ReplicatedApply + *graphPredicate to replread.GraphHost.
type replReadGraphHost struct {
	a      *ReplicatedApply
	filter *sqldriver.GraphPredicateFilter
}

func (h *replReadGraphHost) Valid() bool        { return h.a != nil && h.a.database != nil }
func (h *replReadGraphHost) RLock()             { h.a.database.RLock() }
func (h *replReadGraphHost) RUnlock()           { h.a.database.RUnlock() }
func (h *replReadGraphHost) CheckLocked() error { return h.a.checkLocked() }
func (h *replReadGraphHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}
func (h *replReadGraphHost) OwnsDataReadCut(cut *replread.DataReadCut) bool {
	return h.a.machine.OwnsDataReadCut(cut)
}
func (h *replReadGraphHost) RelationDescriptorAt(id uint16) (replread.RelationDescriptor, uint64, uint16, bool) {
	base := sqldriver.DriverCachedReplicatedStore(h.a.database)
	if base == nil || id == 0 || id > base.RelationCount {
		return replread.RelationDescriptor{}, 0, 0, false
	}
	return relationDescriptorToReplRead(relationIdentityFromDriver(base.Relations[id-1])), uint64(base.Binding.Authority.SchemaGeneration), base.RelationCount, true
}
func (h *replReadGraphHost) GraphRelationInfo(tableName string) (
	schema *store.Schema, primaryKey string, primaryKeyCount int, primaryIsInt bool,
	columnar bool, ok bool,
) {
	t, found := h.a.database.LookupTableHost(tableName)
	if !found || t == nil || t.MetaOps() == nil {
		return nil, "", 0, false, false, false
	}
	pk, pks := sqldriver.TableHostPrimaryPointers(t)
	return t.Schema(), pk, len(pks), sqldriver.TableMetaGraphInteger(t.MetaOps(), pk), t.IsColumnar(), true
}
func (h *replReadGraphHost) FindGraphIndex(tableName, fromPath string) string {
	m, ok := h.a.database.Catalog().LookupTableMeta(tableName)
	if !ok {
		return ""
	}
	for _, candidate := range m.Indexes() {
		if candidate.Method == "" && len(candidate.Paths) == 1 && candidate.Paths[0] == fromPath && candidate.Name != "" {
			return candidate.Name
		}
	}
	return ""
}
func (h *replReadGraphHost) ValidProjection(schema *store.Schema, p graphwalk.Projection) bool {
	return sqldriver.ValidProjection(schema, p)
}
func (h *replReadGraphHost) ProjectEdge(schema *store.Schema, p graphwalk.Projection, doc []byte) (uint64, bool, error) {
	return sqldriver.ProjectEdge(schema, p, doc)
}
func (h *replReadGraphHost) GraphEdgeID(schema *store.Schema, col uint16, doc []byte) (int64, error) {
	return sqldriver.GraphEdgeID(schema, col, doc)
}
func (h *replReadGraphHost) ParseGraphID(raw []byte) (uint32, error) {
	return sqldriver.ParseGraphID(raw)
}
func (h *replReadGraphHost) AppendOrderedScalar(dst, raw []byte) ([]byte, bool) {
	return sqldriver.AppendOrderedScalarFromRaw(dst, raw)
}
func (h *replReadGraphHost) PreparePredicate(key string) error {
	return h.filter.Prepare(key)
}
func (h *replReadGraphHost) MatchPredicate(doc []byte, budget int64) (bool, error) {
	return h.filter.Match(doc, budget)
}
func (h *replReadGraphHost) Errors() replread.Errors { return replReadErrors() }

// globalIndexWriteHost adapts *sqldriver.GlobalIndexMutationHandle to replread.GlobalIndexWriteHost.
type globalIndexWriteHost struct {
	gh       *sqldriver.GlobalIndexMutationHandle
	relation string
}

func (h *globalIndexWriteHost) ValidateTarget() (int, error) {
	return h.gh.MaxKeyBytes(), nil
}
func (h *globalIndexWriteHost) TrackSerializablePointRead(key string) {
	h.gh.TrackRead(key)
}
func (h *globalIndexWriteHost) AppendRaw(dst []byte, key string) ([]byte, bool, error) {
	return h.gh.AppendRaw(dst, key)
}
func (h *globalIndexWriteHost) PointRaw() []byte     { return h.gh.PointRaw() }
func (h *globalIndexWriteHost) SetPointRaw(b []byte) { h.gh.SetPointRaw(b) }
func (h *globalIndexWriteHost) AdmitStaged(relation string, staged []replread.GlobalIndexStagedEntry) error {
	var buf [2]sqldriver.GlobalIndexMutationEntry
	out := buf[:0]
	for _, e := range staged {
		out = append(out, sqldriver.GlobalIndexMutationEntry{Key: e.Key, Document: e.Document, Remove: e.Remove, Existed: e.Existed})
	}
	return h.gh.AdmitStaged(relation, out)
}
func (h *globalIndexWriteHost) ApplyResolved(staged []replread.GlobalIndexStagedEntry) error {
	var buf [2]sqldriver.GlobalIndexMutationEntry
	out := buf[:0]
	for _, e := range staged {
		out = append(out, sqldriver.GlobalIndexMutationEntry{Key: e.Key, Document: e.Document, Remove: e.Remove, Existed: e.Existed})
	}
	return h.gh.ApplyResolved(out)
}
func (h *globalIndexWriteHost) Checkpoint(ctx context.Context) error {
	return sqldriver.ContextCheckpoint(ctx)
}
func (h *globalIndexWriteHost) Errors() replread.Errors { return replReadErrors() }

func schemaMetaToFieldViews(s *schemaMeta) []replread.SchemaFieldView {
	if s == nil || len(s.Fields) == 0 {
		return nil
	}
	out := make([]replread.SchemaFieldView, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = replread.SchemaFieldView{
			Path:             f.Path,
			SQLType:          f.SQLType,
			DefaultSQL:       f.DefaultSQL,
			GeneratedExpr:    f.GeneratedExpr,
			Identity:         f.Identity,
			IdentitySequence: f.IdentitySequence,
		}
	}
	return out
}

func tableMetaToDeclView(m *tableMeta) replread.TableDeclView {
	if m == nil {
		return replread.TableDeclView{}
	}
	fks := make([]replread.ForeignKeyView, len(m.ForeignKeys))
	for i, fk := range m.ForeignKeys {
		fks[i] = replread.ForeignKeyView{
			Columns:    fk.Columns,
			RefTable:   fk.RefTable,
			RefColumns: fk.RefColumns,
			OnDelete:   fk.OnDelete,
			OnUpdate:   fk.OnUpdate,
		}
	}
	return replread.TableDeclView{
		Columnar:    m.Columnar,
		CheckNames:  m.CheckNames,
		Checks:      m.Checks,
		Fields:      schemaMetaToFieldViews(m.Schema),
		ForeignKeys: fks,
		PrimaryKeys: sqldriver.AsTableMetaOps(m).PrimaryKeyPointers(),
	}
}

func clusterFKsToDeclViews(declared *tableMeta, fks []sqldriver.ClusterForeignKey) replread.TableDeclView {
	if declared == nil {
		declared = &tableMeta{}
	}
	view := replread.TableDeclView{
		Columnar:   declared.Columnar,
		CheckNames: declared.CheckNames,
		Checks:     declared.Checks,
		Fields:     schemaMetaToFieldViews(declared.Schema),
	}
	if len(fks) != 0 {
		view.ForeignKeys = make([]replread.ForeignKeyView, len(fks))
		for i, fk := range fks {
			view.ForeignKeys[i] = replread.ForeignKeyView{
				Name:       fk.Name,
				Columns:    fk.Pointers,
				RefTable:   fk.RefTable,
				RefColumns: fk.RefColumns,
				OnDelete:   sqldriver.ReferentialActionToMeta(fk.OnDelete),
				OnUpdate:   sqldriver.ReferentialActionToMeta(fk.OnUpdate),
			}
		}
	}
	return view
}

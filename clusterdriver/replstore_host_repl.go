package clusterdriver

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

func replstoreErrors() replstore.Errors {
	return replstore.Errors{
		DatabaseClosed:     sqldriver.ErrDatabaseClosed,
		StoreUnbound:       ErrReplicatedShardStoreUnbound,
		StoreIdentity:      ErrReplicatedShardStoreIdentityMismatch,
		StoreProfile:       ErrReplicatedShardStoreProfile,
		StoreBusy:          ErrReplicatedShardStoreBusy,
		ShardStoreUnbound:  ErrShardStoreUnbound,
		ApplyMismatch:      ErrReplicatedApplyMismatch,
		ChildStageBusy:     ErrReplicatedChildStageBusy,
		ChildStageClosed:   ErrReplicatedChildStageClosed,
		ChildStageProof:    ErrReplicatedChildStageProof,
		SnapshotStageProof: ErrReplicatedSnapshotStageProof,
		CommitOutcomeUnk:   durable.ErrCommitOutcomeUnknown,
		ConflictProgram:    errReplicatedConflictProgram,
	}
}

func toRSAuthority(a ReplicatedAuthorityProfile) replstore.AuthorityProfile {
	return replstore.AuthorityProfile(a)
}

func fromRSAuthority(a replstore.AuthorityProfile) ReplicatedAuthorityProfile {
	return ReplicatedAuthorityProfile(a)
}

func toRSBinding(b ReplicatedShardStoreBinding) replstore.StoreBinding {
	return replstore.StoreBinding{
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
		Authority:             toRSAuthority(b.Authority),
	}
}

func fromRSBinding(b replstore.StoreBinding) ReplicatedShardStoreBinding {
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
		Authority:             fromRSAuthority(b.Authority),
	}
}

func toRSLimits(l ReplicatedShardStoreLimits) replstore.StoreLimits {
	return replstore.StoreLimits(l)
}

func fromRSLimits(l replstore.StoreLimits) ReplicatedShardStoreLimits {
	return ReplicatedShardStoreLimits(l)
}

func toRSSidecars(s ReplicatedShardStoreSidecarProfile) replstore.SidecarProfile {
	return replstore.SidecarProfile(s)
}

func fromRSSidecars(s replstore.SidecarProfile) ReplicatedShardStoreSidecarProfile {
	return ReplicatedShardStoreSidecarProfile(s)
}

func toRSGlobal(g ReplicatedGlobalIndexRelation) replstore.GlobalIndexRelation {
	return replstore.GlobalIndexRelation{
		Relation:      g.Relation,
		Table:         g.Table,
		IndexID:       g.IndexID,
		Incarnation:   g.Incarnation,
		LocatorCount:  g.LocatorCount,
		Unique:        g.Unique,
		KeyEncoding:   replstore.KeyEncoding(g.KeyEncoding),
		KeyArity:      g.KeyArity,
		TupleVersion:  g.TupleVersion,
		MapperVersion: g.MapperVersion,
		BucketBits:    g.BucketBits,
	}
}

func toRSGlobals(src []ReplicatedGlobalIndexRelation) []replstore.GlobalIndexRelation {
	if len(src) == 0 {
		return nil
	}
	out := make([]replstore.GlobalIndexRelation, len(src))
	for i := range src {
		out[i] = toRSGlobal(src[i])
	}
	return out
}

func toRSRelation(r ReplicatedShardRelationIdentity) replstore.RelationIdentity {
	return replstore.RelationIdentity{
		Relation:         r.Relation,
		Kind:             replstore.RelationKind(r.Kind),
		Table:            r.Table,
		Storage:          r.Storage,
		Limits:           toRSLimits(r.Limits),
		LocalIndexDigest: r.LocalIndexDigest,
		SchemaDigest:     r.SchemaDigest,
		Columnar:         r.Columnar,
		IndexID:          r.IndexID,
		Incarnation:      r.Incarnation,
		LocatorCount:     r.LocatorCount,
		Unique:           r.Unique,
		KeyEncoding:      replstore.KeyEncoding(r.KeyEncoding),
		KeyArity:         r.KeyArity,
		TupleVersion:     r.TupleVersion,
		MapperVersion:    r.MapperVersion,
		BucketBits:       r.BucketBits,
	}
}

func fromRSRelation(r replstore.RelationIdentity) ReplicatedShardRelationIdentity {
	return ReplicatedShardRelationIdentity{
		Relation:         r.Relation,
		Kind:             ReplicatedShardRelationKind(r.Kind),
		Table:            r.Table,
		Storage:          r.Storage,
		Limits:           fromRSLimits(r.Limits),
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

func toRSIdentity(id ReplicatedShardStoreIdentity) replstore.StoreIdentity {
	var rels []replstore.RelationIdentity
	if len(id.Relations) > 0 {
		rels = make([]replstore.RelationIdentity, len(id.Relations))
		for i := range id.Relations {
			rels[i] = toRSRelation(id.Relations[i])
		}
	}
	return replstore.StoreIdentity{
		Format:                   id.Format,
		Binding:                  toRSBinding(id.Binding),
		LogID:                    id.LogID,
		UserTable:                id.UserTable,
		UserStorage:              id.UserStorage,
		UserPrimaryKeys:          id.UserPrimaryKeys,
		UserLimits:               toRSLimits(id.UserLimits),
		Sidecars:                 toRSSidecars(id.Sidecars),
		RelationCount:            id.RelationCount,
		RelationSchemaGeneration: id.RelationSchemaGeneration,
		RelationManifestDigest:   id.RelationManifestDigest,
		Relations:                rels,
	}
}

func fromRSIdentity(id replstore.StoreIdentity) ReplicatedShardStoreIdentity {
	var rels []ReplicatedShardRelationIdentity
	if len(id.Relations) > 0 {
		rels = make([]ReplicatedShardRelationIdentity, len(id.Relations))
		for i := range id.Relations {
			rels[i] = fromRSRelation(id.Relations[i])
		}
	}
	return ReplicatedShardStoreIdentity{
		Format:                   id.Format,
		Binding:                  fromRSBinding(id.Binding),
		LogID:                    id.LogID,
		UserTable:                id.UserTable,
		UserStorage:              id.UserStorage,
		UserPrimaryKeys:          id.UserPrimaryKeys,
		UserLimits:               fromRSLimits(id.UserLimits),
		Sidecars:                 fromRSSidecars(id.Sidecars),
		RelationCount:            id.RelationCount,
		RelationSchemaGeneration: id.RelationSchemaGeneration,
		RelationManifestDigest:   id.RelationManifestDigest,
		Relations:                rels,
	}
}

func toRSShardStoreIdentity(i ShardStoreIdentity) replstore.ShardStoreIdentity {
	return replstore.ShardStoreIdentity(i)
}

func fromRSShardStoreIdentity(i replstore.ShardStoreIdentity) ShardStoreIdentity {
	return ShardStoreIdentity(i)
}

func toRSShardStoreFence(f ShardStoreFence) replstore.ShardStoreFence {
	return replstore.ShardStoreFence(f)
}

func fromRSShardStoreFence(f replstore.ShardStoreFence) ShardStoreFence {
	return ShardStoreFence(f)
}

func toRSIndexViews(indexes []indexMeta) []replstore.IndexMetaView {
	if len(indexes) == 0 {
		return nil
	}
	out := make([]replstore.IndexMetaView, len(indexes))
	for i := range indexes {
		out[i] = replstore.IndexMetaView{
			Name:   indexes[i].Name,
			Paths:  indexes[i].Paths,
			Unique: indexes[i].Unique,
			Method: indexes[i].Method,
		}
	}
	return out
}

func toRSIndexMetaViews(indexes []sqldriver.IndexMetaView) []replstore.IndexMetaView {
	if len(indexes) == 0 {
		return nil
	}
	out := make([]replstore.IndexMetaView, len(indexes))
	for i := range indexes {
		out[i] = replstore.IndexMetaView{
			Name:   indexes[i].Name,
			Paths:  indexes[i].Paths,
			Unique: indexes[i].Unique,
			Method: indexes[i].Method,
		}
	}
	return out
}

func toRSSchemaView(meta *schemaMeta) *replstore.SchemaMetaView {
	if meta == nil {
		return nil
	}
	fields := make([]replstore.SchemaFieldMetaView, len(meta.Fields))
	for i, f := range meta.Fields {
		fields[i] = replstore.SchemaFieldMetaView{
			Path:     f.Path,
			Types:    f.Types,
			Required: f.Required,
		}
	}
	return &replstore.SchemaMetaView{Root: meta.Root, Fields: fields}
}

func toRSTableValidationView(t sqldriver.TableHost) replstore.TableValidationView {
	if t == nil || t.Meta() == nil {
		return replstore.TableValidationView{}
	}
	meta := t.Meta()
	ops := t.MetaOps()
	v := replstore.TableValidationView{
		Exists:          true,
		Materialized:    meta.Materialized,
		Storage:         meta.Storage,
		PrimaryKeyPaths: ops.PrimaryKeyPaths(),
		Indexes:         toRSIndexMetaViews(ops.Indexes()),
		HasSchema:       t.Schema() != nil,
		Schema:          toRSSchemaView(meta.Schema),
		Columnar:        ops.IsColumnar(),
		SchemaMatches:   replicatedSchemaMatches(t),
	}
	if coll := t.Durable(); coll != nil {
		v.CollectionPresent = true
		v.CollectionHasSchema = coll.HasSchema()
		v.CollectionHasIndexes = coll.HasIndexes()
		v.CollectionHasTinIndexes = coll.HasTinIndexes()
		v.CollectionIsColumnar = coll.IsColumnar()
		v.CollectionSyncDurability = coll.HasSynchronousDurability()
		v.CollectionSupportsUpdate = coll.SupportsUpdate()
		v.CollectionSealedJournal = coll.SealedRecoveryJournalBytes()
		v.CollectionLen = int64(coll.Len())
		v.CollectionMaxKeyBytes = coll.MaxKeyBytes()
		v.CollectionMaxDocBytes = coll.MaxDocumentBytes()
		v.CollectionMaxBatchDocs = coll.MaxBatchDocuments()
		v.CollectionMaxBatchBytes = coll.MaxBatchBytes()
		v.Table = coll
	}
	return v
}

func replstoreValidationHost() replstore.ValidationHost {
	return replstore.ValidationHost{
		Errors:         replstoreErrors(),
		IndexMethodTin: sqldriver.IndexMethodTin,
		CanonicalSidecars: func() replstore.SidecarProfile {
			return toRSSidecars(canonicalReplicatedShardStoreSidecars())
		},
		ValidateStorageIdentity:  sqldriver.ValidateStorageIdentity,
		ValidateCatalogTableName: sqldriver.ValidateCatalogTableName,
		ValidateShardStoreIdentity: func(i replstore.ShardStoreIdentity) error {
			return validateShardStoreIdentity(fromRSShardStoreIdentity(i))
		},
		ValidateShardStoreFence: func(f replstore.ShardStoreFence) error {
			return validateShardStoreFence(fromRSShardStoreFence(f))
		},
		ValidateSidecarGrammar: func(s replstore.SidecarProfile) error {
			return validateReplicatedShardStoreSidecarGrammar(fromRSSidecars(s))
		},
		ValidateSidecarsForLimits: func(s replstore.SidecarProfile, l replstore.StoreLimits) error {
			return validateReplicatedShardStoreSidecarsForLimits(fromRSSidecars(s), fromRSLimits(l))
		},
		UnknownCatalogMember: sqldriver.UnknownCatalogMember,
		MarkCatalogField:     markReplicatedCatalogField,
		CheckValueByteBound:  sqldriver.CheckReplicatedValueByteBound,
		DecodeSystemLimits: func(c *vibejson.DecodeCursor, dst *replstore.StoreLimits) error {
			var limits ReplicatedShardStoreLimits
			if err := decodeReplicatedSystemLimitsVibe(c, &limits); err != nil {
				return err
			}
			*dst = toRSLimits(limits)
			return nil
		},
		DecodeSidecars: func(c *vibejson.DecodeCursor, dst *replstore.SidecarProfile) error {
			var sidecars ReplicatedShardStoreSidecarProfile
			if err := decodeReplicatedShardSidecarsVibe(c, &sidecars); err != nil {
				return err
			}
			*dst = toRSSidecars(sidecars)
			return nil
		},
	}
}

func replstoreChildSchemaHost() replstore.ChildSchemaHost {
	return replstore.ChildSchemaHost{
		Errors:                   replstoreErrors(),
		IndexMethodTin:           sqldriver.IndexMethodTin,
		ValidateStorageIdentity:  sqldriver.ValidateStorageIdentity,
		ValidateCatalogTableName: sqldriver.ValidateCatalogTableName,
		ValidateStoreIdentity: func(id replstore.StoreIdentity) error {
			return validateReplicatedShardStoreIdentity(fromRSIdentity(id))
		},
		ValidateClusterSchemaStmt: func(sqlText string, stmt *sqlast.Statement) error {
			return ValidateClusterSchemaStatement(sqlText, stmt, ClusterSchemaProvisioning)
		},
		ValidatePrimarySchema: sqldriver.ValidatePrimarySchema,
		DeclaredTriggersAndValidate: func(ct *sqlast.CreateTableStmt, schema *store.Schema, columnar bool) ([sha256.Size]byte, error) {
			triggers, err := ReplicatedDeclaredTriggers(ct)
			if err != nil {
				return [sha256.Size]byte{}, err
			}
			target := &tableMeta{Schema: sqldriver.SchemaMetaFrom(schema), Triggers: triggers, Columnar: columnar}
			targetOps := sqldriver.AsTableMetaOps(target)
			if err := targetOps.ValidateReplicatedTriggers(); err != nil {
				return [sha256.Size]byte{}, err
			}
			return targetOps.ReplicatedDigest(), nil
		},
		CompileLocalIndex: func(def store.IndexDefinition) (replstore.IndexMetaView, error) {
			meta, err := sqldriver.CompileReplicatedLocalIndex(def)
			if err != nil {
				return replstore.IndexMetaView{}, err
			}
			return replstore.IndexMetaView{
				Name:   meta.Name,
				Paths:  meta.Paths,
				Unique: meta.Unique,
				Method: meta.Method,
			}, nil
		},
	}
}

func (v *replicatedSQLMutationValidator) conflictHost() replstore.ConflictHost {
	return replstore.ConflictHost{
		ValidateUpsertAction: func(tableName, alias, primaryKey string, primaryKeys []string, cols []replstore.ConflictColumnInfo, action *sqlast.InsertConflictUpdate) error {
			meta := &tableMeta{PrimaryKey: primaryKey, PrimaryKeys: sqldriver.CloneStringSlice(primaryKeys), Schema: &schemaMeta{}}
			for _, col := range cols {
				meta.Schema.Fields = append(meta.Schema.Fields, schemaFieldMeta{
					Path:          col.Path,
					Types:         col.Types,
					Required:      col.Required,
					DefaultSQL:    col.DefaultSQL,
					GeneratedExpr: col.GeneratedExpr,
				})
			}
			return sqldriver.ValidateUpsertConflictAction(tableName, alias, meta, action)
		},
		ValidateTemplateSchema: validateConflictTemplateSchema,
		BindConflictDefaults: func(action *sqlast.InsertConflictUpdate) (*sqlast.InsertConflictUpdate, error) {
			return BindConflictDefaults(action, nil, 0, sqldriver.ExprEnv{})
		},
		EncodeAssignmentScalar: sqldriver.EncodeAssignmentScalar,
		ValidJSONNumber:        sqldriver.ValidJSONNumber,
		ValidatePutAt: func(key, candidate []byte, times *hlc.StatementTimes) replstore.MutationValidation {
			if v == nil {
				return replstore.MutationValidationInvalid
			}
			return v.ValidatePutAt(key, candidate, times)
		},
		MaterializeUpdate: func(stmt *query.DMLStatement, exec *query.Exec, current, candidate []byte, args []any, maxDocBytes int, times *hlc.StatementTimes) ([]byte, bool, error) {
			env := replayEnv(times)
			env.bind(&exec.Options)
			return sqldriver.MaterializeConflictUpdateWithMeta(stmt, exec, current, candidate, args, maxDocBytes, v.meta, env)
		},
		TypedInputReadsClock: func() bool {
			return v != nil && v.meta != nil && sqldriver.AsTableMetaOps(v.meta).TypedInputReadsClock()
		},
		CoerceTypedColumnsAt: func(value []byte, maxDocBytes int, times *hlc.StatementTimes) ([]byte, error) {
			return sqldriver.CoerceTypedColumnsAt(value, v.meta, maxDocBytes, time.UnixMicro(times.Transaction()).UTC())
		},
		ApplyGeneratedColumns: func(value []byte, maxDocBytes int) ([]byte, error) {
			if v == nil || v.meta == nil {
				return value, nil
			}
			return sqldriver.ApplyGeneratedColumns(value, v.meta, maxDocBytes, false)
		},
		CanonicalCapturePostimage: sqldriver.CanonicalMutationCapturePostimage,
		IsTargetBoundError: func(err error) bool {
			return errors.Is(err, durable.ErrDocumentTooLarge) || errors.Is(err, query.ErrResultBudget) ||
				errors.Is(err, query.ErrIntermediateBudget) || errors.Is(err, query.ErrAggregateBudget) ||
				errors.Is(err, query.ErrWorkBudget)
		},
	}
}

type bindHostAdapter struct {
	d        *Database
	core     sqldriver.DriverStoreOps
	persist  func(*database) (bool, error)
	origs    map[string]sqldriver.TableHost
	bindOp   string
	expected replstore.StoreBinding
	localErr error
}

func (h *bindHostAdapter) Errors() replstore.Errors                 { return replstoreErrors() }
func (h *bindHostAdapter) ValidationHost() replstore.ValidationHost { return replstoreValidationHost() }
func (h *bindHostAdapter) ConnectorLock()                           { h.d.ConnectorHost().Lock() }
func (h *bindHostAdapter) ConnectorUnlock()                         { h.d.ConnectorHost().Unlock() }
func (h *bindHostAdapter) ConnectorClosed() bool {
	c := h.d.ConnectorHost()
	return c == nil || c.Closed() || c.Driver() == nil
}
func (h *bindHostAdapter) ConnectorRefs() int { return h.d.ConnectorHost().Refs() }
func (h *bindHostAdapter) CoreLock() {
	h.core, _ = sqldriver.AsDriverStoreOps(h.d.ConnectorHost().Driver())
	h.core.Lock()
}
func (h *bindHostAdapter) CoreUnlock()         { h.core.Unlock() }
func (h *bindHostAdapter) CoreClosed() bool    { return h.core.Closed() }
func (h *bindHostAdapter) CorePath() string    { return h.core.Path() }
func (h *bindHostAdapter) CoreDataDir() string { return h.core.DataDir() }
func (h *bindHostAdapter) CurrentReplicated() *replstore.StoreIdentity {
	cur := h.core.Catalog().getReplicatedShardStore()
	if cur == nil {
		return nil
	}
	v := toRSIdentity(*cur)
	return &v
}
func (h *bindHostAdapter) SetCurrentReplicated(id *replstore.StoreIdentity) {
	if id == nil {
		h.core.Catalog().setReplicatedShardStore(nil)
		return
	}
	stored := fromRSIdentity(*id)
	h.core.Catalog().setReplicatedShardStore(&stored)
}
func (h *bindHostAdapter) SettleCatalogLocked() error { return h.core.SettleCatalogLocked() }
func (h *bindHostAdapter) TxnLog() *durable.TxnLog    { return h.core.TxnLog() }
func (h *bindHostAdapter) HasServingClaimOrFenceOrRetired() bool {
	// TODO(seam): DriverStoreOps does not expose getServingClaim() or len(retired).
	return h.core.Core().getServingClaim() != nil || h.core.Catalog().HasShardStoreFence() || len(h.core.Core().retired) != 0
}
func (h *bindHostAdapter) LocalShardStore() *replstore.ShardStoreIdentity {
	local := h.core.Catalog().getShardStore()
	if local == nil {
		return nil
	}
	v := toRSShardStoreIdentity(*local)
	return &v
}
func (h *bindHostAdapter) CatalogTableCount() int { return h.core.Catalog().TableCount() }
func (h *bindHostAdapter) CatalogViewCount() int  { return h.core.Catalog().ViewCount() }
func (h *bindHostAdapter) TableInfoForBind(name string) (exists, schemaMatches, materialized, hasColl, hasFile, hasIndexes, hasSchema bool, storage string, primaryKeys []string, indexCount int, err error) {
	t, ok := h.core.LookupTableHost(name)
	meta, hasMeta := h.core.Catalog().TableMeta(name)
	if !ok || t == nil || !hasMeta || meta == nil {
		return false, false, false, false, false, false, false, "", nil, 0, nil
	}
	h.origs[name] = t
	ops := t.MetaOps()
	idxs := ops.Indexes()
	return true, replicatedSchemaMatches(t), t.Meta().Materialized, t.Durable() != nil, t.File() != nil,
		len(idxs) != 0, t.Meta().Schema != nil, t.Meta().Storage, ops.PrimaryKeyPaths(), len(idxs), nil
}
func (h *bindHostAdapter) ValidateTableCatalogProfile(name string) error {
	return validateReplicatedTableCatalogProfile(name, h.origs[name])
}
func (h *bindHostAdapter) ValidateReservedBundleLocked(expected replstore.StoreIdentity, sidecars replstore.SidecarProfile, logID [16]byte) error {
	return validateReservedReplicatedBundleLocked(h.core, fromRSIdentity(expected), fromRSSidecars(sidecars), logID)
}
func (h *bindHostAdapter) CheckRetirementCapacityLocked(n int) error {
	return h.core.CheckRetirementCapacityLocked(n)
}
func (h *bindHostAdapter) StoragePathInUseLocked(path string) bool {
	return h.core.StoragePathInUseLocked(path)
}
func (h *bindHostAdapter) PrepareCandidate(name, storage string, isBundle bool, sidecars replstore.SidecarProfile) (any, *durable.Table, error) {
	orig := h.origs[name]
	if storage == "" {
		var err error
		storage, err = h.core.NewStorageIdentityLocked()
		if err != nil {
			return nil, nil, err
		}
	}
	meta := orig.MetaOps().Clone()
	if err := sqldriver.AsTableMetaOps(meta).BindReplicatedTriggers(); err != nil {
		return nil, nil, err
	}
	meta.Storage = storage
	meta.Materialized = false
	meta.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
	// TODO(seam): TableHost does not expose underlying *table for CloneTableForReplacement/BuildReplacementStorageLocked/DiscardTableStorageLocked.
	candidate := sqldriver.CloneTableForReplacement(orig.(*table), meta)
	candHost := sqldriver.AsTableHost(candidate)
	if err := durable.ValidateOptions(candHost.DurableOptions()); err != nil {
		return candHost, nil, fmt.Errorf("%w: relation %q sealed options: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	if err := h.core.BuildReplacementStorageLocked(
		context.Background(), name, orig.(*table), candidate, false,
	); err != nil {
		return candHost, nil, err
	}
	if err := h.core.TxnLog().AdoptTable(candHost.Durable()); err != nil {
		cleanupErr := h.core.DiscardTableStorageLocked(name, candidate)
		candidate.collection = nil
		candidate.file = nil
		return candHost, nil, errors.Join(err, cleanupErr)
	}
	return candHost, candHost.Durable(), nil
}
func (h *bindHostAdapter) RollbackCandidate(name string, candidate any, unpubTag string) []error {
	candHost, ok := candidate.(sqldriver.TableHost)
	if !ok || candHost == nil || candHost.Durable() == nil {
		return nil
	}
	if detachErr := h.core.TxnLog().DetachTable(candHost.Durable()); detachErr != nil {
		candPath := h.core.TablePathForMeta(candHost.Meta())
		// TODO(seam): DriverStoreOps does not expose retired-table queue append or TableCore field setters.
		h.core.Core().retired = append(h.core.Core().retired, retiredTable{
			name: name + unpubTag, path: candPath,
			journal: durable.RecoveryJournalPath(candPath),
			file:    candHost.File(), collection: candHost.Durable(),
		})
		return []error{detachErr}
	}
	return []error{h.core.DiscardTableStorageLocked(name, candHost.(*table))}
}
func (h *bindHostAdapter) IdentityForCandidate(binding replstore.StoreBinding, logID [16]byte, userTable string, candidate any, sidecars replstore.SidecarProfile) (replstore.StoreIdentity, error) {
	id, err := replicatedIdentityForTable(fromRSBinding(binding), logID, userTable, candidate.(sqldriver.TableHost), fromRSSidecars(sidecars), true)
	if err != nil {
		return replstore.StoreIdentity{}, err
	}
	return toRSIdentity(id), nil
}
func (h *bindHostAdapter) CandidateRelationMeta(candidate any) (storage string, limits replstore.StoreLimits, localIndexDigest, schemaDigest [sha256.Size]byte, columnar bool) {
	cand := candidate.(sqldriver.TableHost)
	coll := cand.Durable()
	ops := cand.MetaOps()
	return cand.Meta().Storage, replstore.StoreLimits{
		MaxKeyBytes:       coll.MaxKeyBytes(),
		MaxDocumentBytes:  coll.MaxDocumentBytes(),
		MaxBatchDocuments: coll.MaxBatchDocuments(),
		MaxBatchBytes:     coll.MaxBatchBytes(),
	}, replicatedLocalIndexDigest(cand.Meta().Indexes), ops.ReplicatedDigest(), ops.IsColumnar()
}
func (h *bindHostAdapter) ApplyPublished(names []string, candidates []any, stored replstore.StoreIdentity) bool {
	// TODO(seam): DriverStoreOps/CatalogHost do not expose SetTableMeta/SetTable or catalogWritePending getter/setter.
	core := h.core.Core()
	prev := core.catalogWritePending
	for i, name := range names {
		cand := candidates[i].(sqldriver.TableHost)
		core.catalog.Tables.set(name, cand.Meta())
		core.tables.set(name, cand.(*table))
	}
	s := fromRSIdentity(stored)
	h.core.Catalog().setReplicatedShardStore(&s)
	core.catalogWritePending = true
	h.core.AdvanceLayoutEpochLocked()
	return prev
}
func (h *bindHostAdapter) RestorePrevious(names []string, previousPending bool) {
	// TODO(seam): DriverStoreOps/CatalogHost do not expose SetTableMeta/SetTable or catalogWritePending setter.
	core := h.core.Core()
	for _, name := range names {
		orig := h.origs[name]
		core.catalog.Tables.set(name, orig.Meta())
		core.tables.set(name, orig.(*table))
	}
	h.core.Catalog().setReplicatedShardStore(nil)
	core.catalogWritePending = previousPending
	h.core.AdvanceLayoutEpochLocked()
}
func (h *bindHostAdapter) MarkCatalogPending() {
	// TODO(seam): DriverStoreOps does not expose catalogWritePending setter.
	h.core.Core().catalogWritePending = true
}
func (h *bindHostAdapter) PersistCatalogLocked(custom bool) (bool, error) {
	if custom && h.persist != nil {
		return h.persist(h.core.Core())
	}
	return h.core.PersistCatalogLocked()
}

type childReservationHostAdapter struct {
	d        *Database
	core     sqldriver.DriverStoreOps
	meta     replicatedApplyMeta
	reserved ReplicatedApplyIdentity
}

func (h *childReservationHostAdapter) Errors() replstore.Errors { return replstoreErrors() }
func (h *childReservationHostAdapter) ConnectorLock()           { h.d.ConnectorHost().Lock() }
func (h *childReservationHostAdapter) ConnectorUnlock()         { h.d.ConnectorHost().Unlock() }
func (h *childReservationHostAdapter) ConnectorReady() (busy bool, closed bool) {
	c := h.d.ConnectorHost()
	if c == nil || c.Closed() || c.Driver() == nil {
		return true, true
	}
	if c.Refs() != 0 || c.Exclusive() {
		return true, false
	}
	return false, false
}
func (h *childReservationHostAdapter) CoreLock() {
	h.core, _ = sqldriver.AsDriverStoreOps(h.d.ConnectorHost().Driver())
	h.core.Lock()
}
func (h *childReservationHostAdapter) CoreRLock() {
	h.core, _ = sqldriver.AsDriverStoreOps(h.d.ConnectorHost().Driver())
	h.core.RLock()
}
func (h *childReservationHostAdapter) CoreUnlock()  { h.core.Unlock() }
func (h *childReservationHostAdapter) CoreRUnlock() { h.core.RUnlock() }
func (h *childReservationHostAdapter) CanReserve(expected replstore.StoreIdentity, coldSnapshot bool) (bool, error) {
	exp := fromRSIdentity(expected)
	// TODO(seam): DriverStoreOps does not expose claim getters (*Claim()).
	if h.core.Closed() || h.core.Core().getReplicatedChildStageClaim() != nil || h.core.Core().getReplicatedApplyClaim() != nil ||
		h.core.Catalog().getReplicatedShardStore() == nil || !h.core.Catalog().getReplicatedShardStore().Equal(exp) {
		return false, nil
	}
	if coldSnapshot {
		if h.core.CheckpointGroup() != nil || h.core.Catalog().HasReplicatedApply() ||
			h.core.Core().getReplicatedSnapshotStageClaim() != nil {
			return false, ErrReplicatedSnapshotStageProof
		}
		for ordinal := 0; ordinal < int(exp.RelationCount); ordinal++ {
			tbl := h.core.TableDurable(exp.Relations[ordinal].Table)
			if tbl == nil || tbl.Len() != 0 {
				return false, ErrReplicatedSnapshotStageProof
			}
		}
		h.core.SetReplicatedSeedPending(true)
	}
	return true, nil
}
func (h *childReservationHostAdapter) CheckApplyAndReservation(_ replstore.StoreIdentity, _, _ func() bool) (bool, error) {
	if apply := h.core.Catalog().getReplicatedApply(); apply != nil {
		if apply.identity().Equal(h.reserved) {
			return true, h.core.SettleCatalogLocked()
		}
		return false, ErrReplicatedApplyMismatch
	}
	if current := h.core.Catalog().getReplicatedChildApply(); current != nil {
		if current.identity().Equal(h.reserved) {
			return true, h.core.SettleCatalogLocked()
		}
		return false, ErrReplicatedApplyMismatch
	}
	return false, nil
}
func (h *childReservationHostAdapter) SettleCatalogLocked() error {
	return h.core.SettleCatalogLocked()
}
func (h *childReservationHostAdapter) ReservationPaths() [2]string {
	return [2]string{replicatedApplyPath(h.core, &h.meta), replicatedCapturePath(h.core, &h.meta)}
}
func (h *childReservationHostAdapter) PublishReservation() (bool, error) {
	owned := h.meta
	h.core.Catalog().setReplicatedChildApply(&owned)
	// TODO(seam): DriverStoreOps does not expose catalogWritePending setter.
	h.core.Core().catalogWritePending = true
	return h.core.PersistCatalogLocked()
}
func (h *childReservationHostAdapter) ReservationState(expected replstore.StoreIdentity) (found, pending bool, err error) {
	exp := fromRSIdentity(expected)
	if h.core.Catalog().getReplicatedShardStore() == nil || !h.core.Catalog().getReplicatedShardStore().Equal(exp) {
		return false, false, ErrReplicatedShardStoreIdentityMismatch
	}
	// TODO(seam): DriverStoreOps does not expose catalogWritePending / catalogFencePending getters.
	if h.core.Core().catalogWritePending || h.core.Core().catalogFencePending {
		return false, true, nil
	}
	return h.core.Catalog().HasReplicatedChildApply(), false, nil
}
func (h *childReservationHostAdapter) ReadReservation(dst any) error {
	*(dst.(*ReplicatedApplyIdentity)) = h.core.Catalog().getReplicatedChildApply().identity()
	return nil
}

type childStageOpenHostAdapter struct {
	d            *Database
	core         sqldriver.DriverStoreOps
	applyOptions ReplicatedApplyOptions
	claim        *ReplicatedChildStage
}

func (h *childStageOpenHostAdapter) Errors() replstore.Errors { return replstoreErrors() }
func (h *childStageOpenHostAdapter) ValidateApplyOptions(expected replstore.StoreIdentity) error {
	return validateReplicatedApplyOptions(fromRSIdentity(expected), h.applyOptions)
}
func (h *childStageOpenHostAdapter) ConnectorLock()   { h.d.ConnectorHost().Lock() }
func (h *childStageOpenHostAdapter) ConnectorUnlock() { h.d.ConnectorHost().Unlock() }
func (h *childStageOpenHostAdapter) ConnectorClosed() bool {
	c := h.d.ConnectorHost()
	return c == nil || c.Closed() || c.Driver() == nil
}
func (h *childStageOpenHostAdapter) ConnectorRefs() int       { return h.d.ConnectorHost().Refs() }
func (h *childStageOpenHostAdapter) ConnectorExclusive() bool { return h.d.ConnectorHost().Exclusive() }
func (h *childStageOpenHostAdapter) SetConnectorExclusive(v bool) {
	h.d.ConnectorHost().SetExclusive(v)
}
func (h *childStageOpenHostAdapter) CoreLock() {
	h.core, _ = sqldriver.AsDriverStoreOps(h.d.ConnectorHost().Driver())
	h.core.Lock()
}
func (h *childStageOpenHostAdapter) CoreUnlock()      { h.core.Unlock() }
func (h *childStageOpenHostAdapter) CoreClosed() bool { return h.core.Closed() }
func (h *childStageOpenHostAdapter) HasStageOrApplyClaim() bool {
	// TODO(seam): DriverStoreOps does not expose claim getters (*Claim()).
	return h.core.Core().getReplicatedChildStageClaim() != nil || h.core.Core().getReplicatedApplyClaim() != nil
}
func (h *childStageOpenHostAdapter) MatchesBaseIdentity(expected replstore.StoreIdentity) bool {
	return h.core.Catalog().getReplicatedShardStore() != nil &&
		h.core.Catalog().getReplicatedShardStore().Equal(fromRSIdentity(expected))
}
func (h *childStageOpenHostAdapter) SettleCatalogLocked() error { return h.core.SettleCatalogLocked() }
func (h *childStageOpenHostAdapter) TxnLog() *durable.TxnLog    { return h.core.TxnLog() }
func (h *childStageOpenHostAdapter) QualifyMarker() error {
	if h.core.CheckpointGroup() != nil || h.core.ReplicatedSeedPending() ||
		h.core.Catalog().HasReplicatedApply() {
		return h.core.TxnLog().QualifyMinted()
	}
	return h.core.TxnLog().EnsureMinted()
}
func (h *childStageOpenHostAdapter) RelationCollection(name string) *durable.Table {
	return h.core.TableDurable(name)
}
func (h *childStageOpenHostAdapter) ValidatePublishedApplyForStage(expected replstore.StoreIdentity, stage *replstore.ChildStage) error {
	if apply := h.core.Catalog().getReplicatedApply(); apply != nil {
		cursor, ok := stage.Cursor()
		if !ok || cursor.Phase() != replstore.ChildStageSealed ||
			!apply.matchesOptions(fromRSIdentity(expected), h.applyOptions) || h.core.ReplicatedApplyTable() == nil {
			return ErrReplicatedChildStageProof
		}
	}
	return nil
}
func (h *childStageOpenHostAdapter) InstallStageClaim(stage *replstore.ChildStage, owned replstore.KeyRange) {
	t, _ := h.core.LookupTableHost(h.claim.base.UserTable)
	c := h.d.ConnectorHost()
	h.claim.owner = c
	h.claim.database = h.core
	h.claim.table = t
	h.claim.stage = stage
	h.claim.owned = owned
	// TODO(seam): DriverStoreOps does not expose setReplicatedChildStageClaim().
	h.core.Core().setReplicatedChildStageClaim(h.claim)
	c.SetExclusive(true)
	c.IncrementRefs()
}

type childStageActivateHostAdapter struct {
	s        *ReplicatedChildStage
	persist  func(*database) (bool, error)
	identity ReplicatedApplyIdentity
	claim    *ReplicatedApply
	result   ReplicatedChildActivation
}

func (h *childStageActivateHostAdapter) Errors() replstore.Errors { return replstoreErrors() }
func (h *childStageActivateHostAdapter) Base() replstore.StoreIdentity {
	return toRSIdentity(h.s.base)
}
func (h *childStageActivateHostAdapter) Owned() replstore.KeyRange { return h.s.owned }
func (h *childStageActivateHostAdapter) Stage() *replstore.ChildStage {
	return h.s.stage
}
func (h *childStageActivateHostAdapter) StateBinding() replstore.Binding {
	return replicatedStateBindingAt(h.s.base, h.s.owned)
}
func (h *childStageActivateHostAdapter) LockAndVerifyForActivate() (bool, error) {
	connector := h.s.owner
	connector.Lock()
	core := h.s.database
	core.Lock()
	t, _ := core.LookupTableHost(h.s.base.UserTable)
	// TODO(seam): DriverStoreOps does not expose claim getters (*Claim()).
	if connector.Closed() || connector.Driver() != core || !connector.Exclusive() ||
		connector.Refs() != 1 || core.Closed() || core.Core().getReplicatedChildStageClaim() != h.s ||
		core.Core().getReplicatedApplyClaim() != nil || core.Catalog().getReplicatedShardStore() == nil ||
		!core.Catalog().getReplicatedShardStore().Equal(h.s.base) ||
		t != h.s.table {
		core.Unlock()
		connector.Unlock()
		return false, nil
	}
	return true, nil
}
func (h *childStageActivateHostAdapter) UnlockAfterActivate() {
	h.s.database.Unlock()
	h.s.owner.Unlock()
}
func (h *childStageActivateHostAdapter) SettleCatalogLocked() error {
	return h.s.database.SettleCatalogLocked()
}
func (h *childStageActivateHostAdapter) TxnLog() *durable.TxnLog { return h.s.database.TxnLog() }
func (h *childStageActivateHostAdapter) QualifyMarker() error {
	core := h.s.database
	if core.CheckpointGroup() != nil || core.ReplicatedSeedPending() ||
		core.Catalog().HasReplicatedApply() {
		return core.TxnLog().QualifyMinted()
	}
	return core.TxnLog().EnsureMinted()
}
func (h *childStageActivateHostAdapter) PrepareApplyStorage() (bool, *durable.Table, *durable.Table, replstore.StoreLimits, durable.TxnLimits, error) {
	core := h.s.database
	var custom func(sqldriver.DriverStoreOps) (bool, error)
	if h.persist != nil {
		custom = func(d sqldriver.DriverStoreOps) (bool, error) { return h.persist(d.Core()) }
	}
	identity, err := prepareReplicatedApplyStorageLocked(core, h.s.base, h.s.options, custom)
	h.identity = identity
	h.result.ApplyIdentity = identity
	if err != nil {
		return identity.IsZero(), nil, nil, replstore.StoreLimits{}, durable.TxnLimits{}, err
	}
	h.claim = &ReplicatedApply{
		owner: h.s.owner, database: core, table: h.s.table, identity: identity,
		exclusiveConnector: true,
	}
	return identity.IsZero(), core.ReplicatedApplyTable(), core.ReplicatedCaptureTable(), toRSLimits(identity.SystemLimits), identity.TxnLimits, nil
}
func (h *childStageActivateHostAdapter) MarkSeedPending() {
	h.s.database.SetReplicatedSeedPending(true)
}
func (h *childStageActivateHostAdapter) CheckpointGroup() *durable.CheckpointGroup {
	return h.s.database.CheckpointGroup()
}
func (h *childStageActivateHostAdapter) SetCheckpointGroup(g *durable.CheckpointGroup) {
	h.s.database.SetCheckpointGroup(g)
}
func (h *childStageActivateHostAdapter) PrepareSingleTarget(
	certificate replstore.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	system replstore.TableTarget,
	artifactOptions replstore.SnapshotArtifactOptions,
) (*replstore.StagedSnapshotPreparation, []durable.NamedTable, *durable.Table, error) {
	core := h.s.database
	validator := newReplicatedSQLMutationValidator(h.s.base, h.s.table, h.identity.Placement)
	groupMembers, err := replicatedApplyCheckpointMembers(h.s.base, core)
	if err != nil {
		return nil, nil, nil, err
	}
	prepared, err := h.s.stage.PrepareReplicatedChild(
		certificate,
		replstore.ChildActivationTarget{
			Binding: replicatedStateBindingAt(h.s.base, h.s.owned), StaticBootstrap: staticBootstrap,
			System: system,
			User: replstore.UserTable{
				Name:         h.s.base.UserTable,
				LocalIndexes: replicatedApplyLocalIndexes(h.s.table),
				Target: replstore.TableTarget{
					Table:                  h.s.table.Durable(),
					Validation:             replstore.ValidationProfile(h.identity.ValidationProfile),
					ValidationDigest:       h.identity.ValidationDigest,
					Validator:              validator,
					ObserveMutationAttempt: h.claim.observeMutationAttempt,
					Limits:                 replicatedStateTableLimits(h.s.base.UserLimits),
				},
			},
			TxnLog: core.TxnLog(), MachineOptions: h.claim.servingMachineOptions(h.s.base),
			ArtifactOptions: artifactOptions,
		},
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("vibedb: activate replicated child: %w", err)
	}
	return prepared, groupMembers, h.s.table.Durable(), nil
}
func (h *childStageActivateHostAdapter) PrepareBundleTarget(
	certificate replstore.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	system replstore.TableTarget,
	artifactOptions replstore.SnapshotArtifactOptions,
) (*replstore.StagedSnapshotPreparation, []durable.NamedTable, []replstore.RelationTable, error) {
	core := h.s.database
	groupMembers, err := replicatedApplyCheckpointMembers(h.s.base, core)
	if err != nil {
		return nil, nil, nil, err
	}
	relations, err := replicatedApplyRelations(h.s.base, h.identity, core, h.claim)
	if err != nil {
		return nil, nil, nil, err
	}
	prepared, err := h.s.stage.PrepareReplicatedChildBundle(
		certificate,
		replstore.ChildBundleActivationTarget{
			Binding: replicatedStateBindingAt(h.s.base, h.s.owned), StaticBootstrap: staticBootstrap,
			System: system, Relations: relations,
			TxnLog: core.TxnLog(), MachineOptions: h.claim.servingMachineOptions(h.s.base),
			ArtifactOptions: artifactOptions,
		},
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("vibedb: activate replicated child: %w", err)
	}
	return prepared, groupMembers, relations, nil
}
func (h *childStageActivateHostAdapter) InstallActivatedClaim(machine *replstore.Machine, baseDigest [32]byte) {
	h.claim.machine = machine
	h.claim.activationBasePending = baseDigest
	// TODO(seam): DriverStoreOps does not expose setReplicatedChildStageClaim()/setReplicatedApplyClaim().
	h.s.database.Core().setReplicatedChildStageClaim(nil)
	h.s.database.Core().setReplicatedApplyClaim(h.claim)
	h.s.closed = true
	h.s.stage = nil
	h.result.Apply = h.claim
}
func (h *childStageActivateHostAdapter) LockAndVerifyForClose() bool { return false }
func (h *childStageActivateHostAdapter) UnlockAndReleaseForClose() error {
	return nil
}

func replstoreCatalogFileView(catalog catalogFile) replstore.CatalogFileView {
	r, rErr := catalog.getReplicatedShardStoreErr()
	apply, applyErr := catalog.getReplicatedApplyErr()
	childApply, childApplyErr := catalog.getReplicatedChildApplyErr()
	local, localErr := catalog.getShardStoreErr()
	var rsPtr *replstore.StoreIdentity
	if r != nil {
		v := toRSIdentity(*r)
		rsPtr = &v
	}
	var localPtr *replstore.ShardStoreIdentity
	if local != nil {
		v := toRSShardStoreIdentity(*local)
		localPtr = &v
	}
	return replstore.CatalogFileView{
		Replicated:        rsPtr,
		ReplicatedErr:     rErr,
		ApplyPresent:      apply != nil,
		ApplyErr:          applyErr,
		ChildApplyPresent: childApply != nil,
		ChildApplyErr:     childApplyErr,
		ChildApplyValid: func(rs *replstore.StoreIdentity) error {
			var orig *ReplicatedShardStoreIdentity
			if rs != nil {
				v := fromRSIdentity(*rs)
				orig = &v
			}
			return childApply.validate(orig)
		},
		ApplyValid: func(rs *replstore.StoreIdentity) error {
			var orig *ReplicatedShardStoreIdentity
			if rs != nil {
				v := fromRSIdentity(*rs)
				orig = &v
			}
			return apply.validate(orig)
		},
		Local:              localPtr,
		LocalErr:           localErr,
		HasShardStoreFence: catalog.hasShardStoreFence(),
		TableCount:         catalog.Tables.len(),
		ViewCount:          catalog.Views.len(),
		TableMeta: func(name string) replstore.TableMetaValidationView {
			meta := catalog.Tables.get(name)
			if meta == nil {
				return replstore.TableMetaValidationView{}
			}
			ops := sqldriver.AsTableMetaOps(meta)
			normalized, err := durable.NormalizeOptions(sqldriver.AsTableHost(sqldriver.CloneTableForReplacement(nil, meta)).DurableOptions())
			return replstore.TableMetaValidationView{
				Exists:                     true,
				Materialized:               meta.Materialized,
				Storage:                    meta.Storage,
				PrimaryKeyPaths:            ops.PrimaryKeyPaths(),
				Indexes:                    toRSIndexViews(meta.Indexes),
				Schema:                     toRSSchemaView(meta.Schema),
				Columnar:                   ops.IsColumnar(),
				SealedRecoveryJournalBytes: meta.SealedRecoveryJournalBytes,
				TriggersValid:              ops.ValidateReplicatedTriggers() == nil,
				NormalizedLimits: replstore.StoreLimits{
					MaxKeyBytes:       normalized.MaxKeyBytes,
					MaxDocumentBytes:  normalized.MaxDocumentBytes,
					MaxBatchDocuments: normalized.MaxBatchDocuments,
					MaxBatchBytes:     normalized.MaxBatchBytes,
				},
				NormalizeErr: err,
			}
		},
	}
}

func replstoreOpenedDBView(d sqldriver.DriverStoreOps) replstore.OpenedDatabaseView {
	r := d.Catalog().getReplicatedShardStore()
	var rsPtr *replstore.StoreIdentity
	if r != nil {
		v := toRSIdentity(*r)
		rsPtr = &v
	}
	apply := d.Catalog().getReplicatedApply()
	var captureLimits replstore.StoreLimits
	if apply != nil {
		captureLimits = toRSLimits(apply.CaptureLimits)
	}
	return replstore.OpenedDatabaseView{
		Replicated: rsPtr,
		Table: func(name string) replstore.TableValidationView {
			t, _ := d.LookupTableHost(name)
			return toRSTableValidationView(t)
		},
		HasApply: apply != nil,
		ValidateApplyTable: func() error {
			return validateReplicatedApplyTable(d.ReplicatedApplyTable(), apply.SystemLimits, apply.Sidecars)
		},
		ApplyTable:        d.ReplicatedApplyTable(),
		CaptureTable:      d.ReplicatedCaptureTable(),
		CaptureLimits:     captureLimits,
		ValidateTxnTables: d.TxnLog().ValidateTables,
		TxnLogOptions:     d.TxnLog().Options(),
	}
}

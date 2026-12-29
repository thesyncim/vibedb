//go:build !norepl

package driver

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

func replstoreErrors() replstore.Errors {
	return replstore.Errors{
		DatabaseClosed:     ErrDatabaseClosed,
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

func toRSTableValidationView(t *table) replstore.TableValidationView {
	if t == nil || t.meta == nil {
		return replstore.TableValidationView{}
	}
	v := replstore.TableValidationView{
		Exists:          true,
		Materialized:    t.meta.Materialized,
		Storage:         t.meta.Storage,
		PrimaryKeyPaths: t.meta.primaryKeyPaths(),
		Indexes:         toRSIndexViews(t.meta.Indexes),
		HasSchema:       t.schema != nil,
		Schema:          toRSSchemaView(t.meta.Schema),
		Columnar:        t.meta.Columnar,
		SchemaMatches:   t.replicatedSchemaMatches(),
	}
	if t.collection != nil {
		v.CollectionPresent = true
		v.CollectionHasSchema = t.collection.HasSchema()
		v.CollectionHasIndexes = t.collection.HasIndexes()
		v.CollectionHasTinIndexes = t.collection.HasTinIndexes()
		v.CollectionIsColumnar = t.collection.IsColumnar()
		v.CollectionSyncDurability = t.collection.HasSynchronousDurability()
		v.CollectionSupportsUpdate = t.collection.SupportsUpdate()
		v.CollectionSealedJournal = t.collection.SealedRecoveryJournalBytes()
		v.CollectionLen = int64(t.collection.Len())
		v.CollectionMaxKeyBytes = t.collection.MaxKeyBytes()
		v.CollectionMaxDocBytes = t.collection.MaxDocumentBytes()
		v.CollectionMaxBatchDocs = t.collection.MaxBatchDocuments()
		v.CollectionMaxBatchBytes = t.collection.MaxBatchBytes()
		v.Table = t.collection
	}
	return v
}

func replstoreValidationHost() replstore.ValidationHost {
	return replstore.ValidationHost{
		Errors:         replstoreErrors(),
		IndexMethodTin: indexMethodTin,
		CanonicalSidecars: func() replstore.SidecarProfile {
			return toRSSidecars(canonicalReplicatedShardStoreSidecars())
		},
		ValidateStorageIdentity:  validateStorageIdentity,
		ValidateCatalogTableName: validateCatalogTableName,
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
		UnknownCatalogMember: unknownCatalogMember,
		MarkCatalogField:     markReplicatedCatalogField,
		CheckValueByteBound:  checkReplicatedValueByteBound,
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
		IndexMethodTin:           indexMethodTin,
		ValidateStorageIdentity:  validateStorageIdentity,
		ValidateCatalogTableName: validateCatalogTableName,
		ValidateStoreIdentity: func(id replstore.StoreIdentity) error {
			return validateReplicatedShardStoreIdentity(fromRSIdentity(id))
		},
		ValidateClusterSchemaStmt: func(sqlText string, stmt *sqlast.Statement) error {
			return ValidateClusterSchemaStatement(sqlText, stmt, ClusterSchemaProvisioning)
		},
		ValidatePrimarySchema: validatePrimarySchema,
		DeclaredTriggersAndValidate: func(ct *sqlast.CreateTableStmt, schema *store.Schema, columnar bool) ([sha256.Size]byte, error) {
			triggers, err := ReplicatedDeclaredTriggers(ct)
			if err != nil {
				return [sha256.Size]byte{}, err
			}
			target := &tableMeta{Schema: schemaMetaFrom(schema), Triggers: triggers, Columnar: columnar}
			if err := target.validateReplicatedTriggers(); err != nil {
				return [sha256.Size]byte{}, err
			}
			return target.replicatedDigest(), nil
		},
		CompileLocalIndex: func(def store.IndexDefinition) (replstore.IndexMetaView, error) {
			meta, err := compileReplicatedLocalIndex(def)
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
			meta := &tableMeta{PrimaryKey: primaryKey, PrimaryKeys: cloneStringSlice(primaryKeys), Schema: &schemaMeta{}}
			for _, col := range cols {
				meta.Schema.Fields = append(meta.Schema.Fields, schemaFieldMeta{
					Path:          col.Path,
					Types:         col.Types,
					Required:      col.Required,
					DefaultSQL:    col.DefaultSQL,
					GeneratedExpr: col.GeneratedExpr,
				})
			}
			return validateUpsertConflictAction(tableName, alias, meta, action)
		},
		ValidateTemplateSchema: validateConflictTemplateSchema,
		BindConflictDefaults: func(action *sqlast.InsertConflictUpdate) (*sqlast.InsertConflictUpdate, error) {
			return BindConflictDefaults(action, nil, 0, ExprEnv{})
		},
		EncodeAssignmentScalar: encodeAssignmentScalar,
		ValidJSONNumber:        validJSONNumber,
		ValidatePutAt: func(key, candidate []byte, times *hlc.StatementTimes) replicatedstate.MutationValidation {
			if v == nil {
				return replicatedstate.MutationValidationInvalid
			}
			return v.ValidatePutAt(key, candidate, times)
		},
		MaterializeUpdate: func(stmt *query.DMLStatement, exec *query.Exec, current, candidate []byte, args []any, maxDocBytes int, times *hlc.StatementTimes) ([]byte, bool, error) {
			env := replayEnv(times)
			env.bind(&exec.Options)
			return materializeConflictUpdateWithMeta(stmt, exec, current, candidate, args, maxDocBytes, v.meta, env)
		},
		TypedInputReadsClock: func() bool {
			return v != nil && v.meta != nil && v.meta.typedInputReadsClock()
		},
		CoerceTypedColumnsAt: func(value []byte, maxDocBytes int, times *hlc.StatementTimes) ([]byte, error) {
			return coerceTypedColumnsAt(value, v.meta, maxDocBytes, time.UnixMicro(times.Transaction()).UTC())
		},
		ApplyGeneratedColumns: func(value []byte, maxDocBytes int) ([]byte, error) {
			if v == nil || v.meta == nil {
				return value, nil
			}
			return applyGeneratedColumns(value, v.meta, maxDocBytes, false)
		},
		CanonicalCapturePostimage: canonicalMutationCapturePostimage,
		IsTargetBoundError: func(err error) bool {
			return errors.Is(err, durable.ErrDocumentTooLarge) || errors.Is(err, query.ErrResultBudget) ||
				errors.Is(err, query.ErrIntermediateBudget) || errors.Is(err, query.ErrAggregateBudget) ||
				errors.Is(err, query.ErrWorkBudget)
		},
	}
}

type bindHostAdapter struct {
	d        *Database
	core     *database
	persist  func(*database) (bool, error)
	origs    map[string]*table
	bindOp   string
	expected replstore.StoreBinding
	localErr error
}

func (h *bindHostAdapter) Errors() replstore.Errors                 { return replstoreErrors() }
func (h *bindHostAdapter) ValidationHost() replstore.ValidationHost { return replstoreValidationHost() }
func (h *bindHostAdapter) ConnectorLock()                           { h.d.connector.mu.Lock() }
func (h *bindHostAdapter) ConnectorUnlock()                         { h.d.connector.mu.Unlock() }
func (h *bindHostAdapter) ConnectorClosed() bool {
	return h.d.connector.closed || h.d.connector.db == nil
}
func (h *bindHostAdapter) ConnectorRefs() int { return h.d.connector.refs }
func (h *bindHostAdapter) CoreLock() {
	h.core = h.d.connector.db
	h.core.mu.Lock()
}
func (h *bindHostAdapter) CoreUnlock()         { h.core.mu.Unlock() }
func (h *bindHostAdapter) CoreClosed() bool    { return h.core.closed }
func (h *bindHostAdapter) CorePath() string    { return h.core.path }
func (h *bindHostAdapter) CoreDataDir() string { return h.core.dataDir }
func (h *bindHostAdapter) CurrentReplicated() *replstore.StoreIdentity {
	cur := h.core.catalog.getReplicatedShardStore()
	if cur == nil {
		return nil
	}
	v := toRSIdentity(*cur)
	return &v
}
func (h *bindHostAdapter) SetCurrentReplicated(id *replstore.StoreIdentity) {
	if id == nil {
		h.core.catalog.setReplicatedShardStore(nil)
		return
	}
	stored := fromRSIdentity(*id)
	h.core.catalog.setReplicatedShardStore(&stored)
}
func (h *bindHostAdapter) SettleCatalogLocked() error { return h.core.settleCatalogLocked() }
func (h *bindHostAdapter) TxnLog() *durable.TxnLog    { return h.core.txnLog }
func (h *bindHostAdapter) HasServingClaimOrFenceOrRetired() bool {
	return h.core.getServingClaim() != nil || h.core.catalog.getShardStoreFence() != nil || len(h.core.retired) != 0
}
func (h *bindHostAdapter) LocalShardStore() *replstore.ShardStoreIdentity {
	local := h.core.catalog.getShardStore()
	if local == nil {
		return nil
	}
	v := toRSShardStoreIdentity(*local)
	return &v
}
func (h *bindHostAdapter) CatalogTableCount() int { return h.core.catalog.Tables.len() }
func (h *bindHostAdapter) CatalogViewCount() int  { return h.core.catalog.Views.len() }
func (h *bindHostAdapter) TableInfoForBind(name string) (exists, schemaMatches, materialized, hasColl, hasFile, hasIndexes, hasSchema bool, storage string, primaryKeys []string, indexCount int, err error) {
	t := h.core.tables.get(name)
	if t == nil || h.core.catalog.Tables.get(name) == nil {
		return false, false, false, false, false, false, false, "", nil, 0, nil
	}
	h.origs[name] = t
	return true, t.replicatedSchemaMatches(), t.meta.Materialized, t.collection != nil, t.file != nil,
		len(t.meta.Indexes) != 0, t.meta.Schema != nil, t.meta.Storage, t.meta.primaryKeyPaths(), len(t.meta.Indexes), nil
}
func (h *bindHostAdapter) ValidateTableCatalogProfile(name string) error {
	return validateReplicatedTableCatalogProfile(name, h.origs[name])
}
func (h *bindHostAdapter) ValidateReservedBundleLocked(expected replstore.StoreIdentity, sidecars replstore.SidecarProfile, logID [16]byte) error {
	return h.core.validateReservedReplicatedBundleLocked(fromRSIdentity(expected), fromRSSidecars(sidecars), logID)
}
func (h *bindHostAdapter) CheckRetirementCapacityLocked(n int) error {
	return h.core.checkRetirementCapacityLocked(n)
}
func (h *bindHostAdapter) StoragePathInUseLocked(path string) bool {
	return h.core.storagePathInUseLocked(path)
}
func (h *bindHostAdapter) PrepareCandidate(name, storage string, isBundle bool, sidecars replstore.SidecarProfile) (any, *durable.Table, error) {
	orig := h.origs[name]
	if storage == "" {
		var err error
		storage, err = h.core.newStorageIdentityLocked()
		if err != nil {
			return nil, nil, err
		}
	}
	meta := orig.meta.clone()
	if err := meta.bindReplicatedTriggers(); err != nil {
		return nil, nil, err
	}
	meta.Storage = storage
	meta.Materialized = false
	meta.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
	candidate := &table{
		meta: meta, schema: orig.schema, primary: orig.primary, primaries: orig.primaries,
	}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return candidate, nil, fmt.Errorf("%w: relation %q sealed options: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	if err := h.core.buildReplacementStorageLocked(
		context.Background(), name, orig, candidate, false,
	); err != nil {
		return candidate, nil, err
	}
	if err := h.core.txnLog.AdoptTable(candidate.collection); err != nil {
		cleanupErr := h.core.discardTableStorageLocked(name, candidate)
		candidate.collection = nil
		candidate.file = nil
		return candidate, nil, errors.Join(err, cleanupErr)
	}
	return candidate, candidate.collection, nil
}
func (h *bindHostAdapter) RollbackCandidate(name string, candidate any, unpubTag string) []error {
	cand, ok := candidate.(*table)
	if !ok || cand == nil || cand.collection == nil {
		return nil
	}
	if detachErr := h.core.txnLog.DetachTable(cand.collection); detachErr != nil {
		candPath := h.core.tablePathForMeta(cand.meta)
		h.core.retired = append(h.core.retired, retiredTable{
			name: name + unpubTag, path: candPath,
			journal: durable.RecoveryJournalPath(candPath),
			file:    cand.file, collection: cand.collection,
		})
		cand.file = nil
		cand.collection = nil
		return []error{detachErr}
	}
	return []error{h.core.discardTableStorageLocked(name, cand)}
}
func (h *bindHostAdapter) IdentityForCandidate(binding replstore.StoreBinding, logID [16]byte, userTable string, candidate any, sidecars replstore.SidecarProfile) (replstore.StoreIdentity, error) {
	id, err := replicatedIdentityForTable(fromRSBinding(binding), logID, userTable, candidate.(*table), fromRSSidecars(sidecars), true)
	if err != nil {
		return replstore.StoreIdentity{}, err
	}
	return toRSIdentity(id), nil
}
func (h *bindHostAdapter) CandidateRelationMeta(candidate any) (storage string, limits replstore.StoreLimits, localIndexDigest, schemaDigest [sha256.Size]byte, columnar bool) {
	cand := candidate.(*table)
	return cand.meta.Storage, replstore.StoreLimits{
		MaxKeyBytes:       cand.collection.MaxKeyBytes(),
		MaxDocumentBytes:  cand.collection.MaxDocumentBytes(),
		MaxBatchDocuments: cand.collection.MaxBatchDocuments(),
		MaxBatchBytes:     cand.collection.MaxBatchBytes(),
	}, replicatedLocalIndexDigest(cand.meta.Indexes), cand.meta.replicatedDigest(), cand.meta.Columnar
}
func (h *bindHostAdapter) ApplyPublished(names []string, candidates []any, stored replstore.StoreIdentity) bool {
	prev := h.core.catalogWritePending
	for i, name := range names {
		cand := candidates[i].(*table)
		h.core.catalog.Tables.set(name, cand.meta)
		h.core.tables.set(name, cand)
	}
	s := fromRSIdentity(stored)
	h.core.catalog.setReplicatedShardStore(&s)
	h.core.catalogWritePending = true
	h.core.advanceLayoutEpochLocked()
	return prev
}
func (h *bindHostAdapter) RestorePrevious(names []string, previousPending bool) {
	for _, name := range names {
		orig := h.origs[name]
		h.core.catalog.Tables.set(name, orig.meta)
		h.core.tables.set(name, orig)
	}
	h.core.catalog.setReplicatedShardStore(nil)
	h.core.catalogWritePending = previousPending
	h.core.advanceLayoutEpochLocked()
}
func (h *bindHostAdapter) MarkCatalogPending() { h.core.catalogWritePending = true }
func (h *bindHostAdapter) PersistCatalogLocked(custom bool) (bool, error) {
	if custom && h.persist != nil {
		return h.persist(h.core)
	}
	return h.core.persistCatalogLocked()
}

type childReservationHostAdapter struct {
	d        *Database
	core     *database
	meta     replicatedApplyMeta
	reserved ReplicatedApplyIdentity
}

func (h *childReservationHostAdapter) Errors() replstore.Errors { return replstoreErrors() }
func (h *childReservationHostAdapter) ConnectorLock()           { h.d.connector.mu.Lock() }
func (h *childReservationHostAdapter) ConnectorUnlock()         { h.d.connector.mu.Unlock() }
func (h *childReservationHostAdapter) ConnectorReady() (busy bool, closed bool) {
	c := h.d.connector
	if c.closed || c.db == nil {
		return true, true
	}
	if c.refs != 0 || c.isExclusive() {
		return true, false
	}
	return false, false
}
func (h *childReservationHostAdapter) CoreLock() {
	h.core = h.d.connector.db
	h.core.mu.Lock()
}
func (h *childReservationHostAdapter) CoreRLock() {
	h.core = h.d.connector.db
	h.core.mu.RLock()
}
func (h *childReservationHostAdapter) CoreUnlock()  { h.core.mu.Unlock() }
func (h *childReservationHostAdapter) CoreRUnlock() { h.core.mu.RUnlock() }
func (h *childReservationHostAdapter) CanReserve(expected replstore.StoreIdentity, coldSnapshot bool) (bool, error) {
	exp := fromRSIdentity(expected)
	if h.core.closed || h.core.getReplicatedChildStageClaim() != nil || h.core.getReplicatedApplyClaim() != nil ||
		h.core.catalog.getReplicatedShardStore() == nil || !h.core.catalog.getReplicatedShardStore().Equal(exp) {
		return false, nil
	}
	if coldSnapshot {
		if h.core.checkpointGroup != nil || h.core.catalog.getReplicatedApply() != nil ||
			h.core.getReplicatedSnapshotStageClaim() != nil {
			return false, ErrReplicatedSnapshotStageProof
		}
		for ordinal := 0; ordinal < int(exp.RelationCount); ordinal++ {
			tbl := h.core.tables.get(exp.Relations[ordinal].Table)
			if tbl == nil || tbl.collection == nil || tbl.collection.Len() != 0 {
				return false, ErrReplicatedSnapshotStageProof
			}
		}
		h.core.setReplicatedSeedPending(true)
	}
	return true, nil
}
func (h *childReservationHostAdapter) CheckApplyAndReservation(_ replstore.StoreIdentity, _, _ func() bool) (bool, error) {
	if apply := h.core.catalog.getReplicatedApply(); apply != nil {
		if apply.identity().Equal(h.reserved) {
			return true, h.core.settleCatalogLocked()
		}
		return false, ErrReplicatedApplyMismatch
	}
	if current := h.core.catalog.getReplicatedChildApply(); current != nil {
		if current.identity().Equal(h.reserved) {
			return true, h.core.settleCatalogLocked()
		}
		return false, ErrReplicatedApplyMismatch
	}
	return false, nil
}
func (h *childReservationHostAdapter) SettleCatalogLocked() error {
	return h.core.settleCatalogLocked()
}
func (h *childReservationHostAdapter) ReservationPaths() [2]string {
	return [2]string{h.core.replicatedApplyPath(&h.meta), h.core.replicatedCapturePath(&h.meta)}
}
func (h *childReservationHostAdapter) PublishReservation() (bool, error) {
	owned := h.meta
	h.core.catalog.setReplicatedChildApply(&owned)
	h.core.catalogWritePending = true
	return h.core.persistCatalogLocked()
}
func (h *childReservationHostAdapter) ReservationState(expected replstore.StoreIdentity) (found, pending bool, err error) {
	exp := fromRSIdentity(expected)
	if h.core.catalog.getReplicatedShardStore() == nil || !h.core.catalog.getReplicatedShardStore().Equal(exp) {
		return false, false, ErrReplicatedShardStoreIdentityMismatch
	}
	if h.core.catalogWritePending || h.core.catalogFencePending {
		return false, true, nil
	}
	return h.core.catalog.getReplicatedChildApply() != nil, false, nil
}
func (h *childReservationHostAdapter) ReadReservation(dst any) error {
	*(dst.(*ReplicatedApplyIdentity)) = h.core.catalog.getReplicatedChildApply().identity()
	return nil
}

type childStageOpenHostAdapter struct {
	d            *Database
	core         *database
	applyOptions ReplicatedApplyOptions
	claim        *ReplicatedChildStage
}

func (h *childStageOpenHostAdapter) Errors() replstore.Errors { return replstoreErrors() }
func (h *childStageOpenHostAdapter) ValidateApplyOptions(expected replstore.StoreIdentity) error {
	return validateReplicatedApplyOptions(fromRSIdentity(expected), h.applyOptions)
}
func (h *childStageOpenHostAdapter) ConnectorLock()   { h.d.connector.mu.Lock() }
func (h *childStageOpenHostAdapter) ConnectorUnlock() { h.d.connector.mu.Unlock() }
func (h *childStageOpenHostAdapter) ConnectorClosed() bool {
	return h.d.connector.closed || h.d.connector.db == nil
}
func (h *childStageOpenHostAdapter) ConnectorRefs() int           { return h.d.connector.refs }
func (h *childStageOpenHostAdapter) ConnectorExclusive() bool     { return h.d.connector.isExclusive() }
func (h *childStageOpenHostAdapter) SetConnectorExclusive(v bool) { h.d.connector.setExclusive(v) }
func (h *childStageOpenHostAdapter) CoreLock() {
	h.core = h.d.connector.db
	h.core.mu.Lock()
}
func (h *childStageOpenHostAdapter) CoreUnlock()      { h.core.mu.Unlock() }
func (h *childStageOpenHostAdapter) CoreClosed() bool { return h.core.closed }
func (h *childStageOpenHostAdapter) HasStageOrApplyClaim() bool {
	return h.core.getReplicatedChildStageClaim() != nil || h.core.getReplicatedApplyClaim() != nil
}
func (h *childStageOpenHostAdapter) MatchesBaseIdentity(expected replstore.StoreIdentity) bool {
	return h.core.catalog.getReplicatedShardStore() != nil &&
		h.core.catalog.getReplicatedShardStore().Equal(fromRSIdentity(expected))
}
func (h *childStageOpenHostAdapter) SettleCatalogLocked() error { return h.core.settleCatalogLocked() }
func (h *childStageOpenHostAdapter) TxnLog() *durable.TxnLog    { return h.core.txnLog }
func (h *childStageOpenHostAdapter) QualifyMarker() error {
	if h.core.checkpointGroup != nil || h.core.isReplicatedSeedPending() ||
		h.core.catalog.getReplicatedApply() != nil {
		return h.core.txnLog.QualifyMinted()
	}
	return h.core.txnLog.EnsureMinted()
}
func (h *childStageOpenHostAdapter) RelationCollection(name string) *durable.Table {
	t := h.core.tables.get(name)
	if t == nil {
		return nil
	}
	return t.collection
}
func (h *childStageOpenHostAdapter) ValidatePublishedApplyForStage(expected replstore.StoreIdentity, stage *rangesplit.ChildStage) error {
	if apply := h.core.catalog.getReplicatedApply(); apply != nil {
		cursor, ok := stage.Cursor()
		if !ok || cursor.Phase() != rangesplit.ChildStageSealed ||
			!apply.matchesOptions(fromRSIdentity(expected), h.applyOptions) || h.core.getReplicatedApplyTable() == nil {
			return ErrReplicatedChildStageProof
		}
	}
	return nil
}
func (h *childStageOpenHostAdapter) InstallStageClaim(stage *rangesplit.ChildStage, owned distribution.KeyRange) {
	t := h.core.tables.get(h.claim.base.UserTable)
	h.claim.owner = h.d.connector
	h.claim.database = h.core
	h.claim.table = t
	h.claim.stage = stage
	h.claim.owned = owned
	h.core.setReplicatedChildStageClaim(h.claim)
	h.d.connector.setExclusive(true)
	h.d.connector.refs++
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
func (h *childStageActivateHostAdapter) Owned() distribution.KeyRange { return h.s.owned }
func (h *childStageActivateHostAdapter) Stage() *rangesplit.ChildStage {
	return h.s.stage
}
func (h *childStageActivateHostAdapter) StateBinding() replicatedstate.Binding {
	return replicatedStateBindingAt(h.s.base, h.s.owned)
}
func (h *childStageActivateHostAdapter) LockAndVerifyForActivate() (bool, error) {
	connector := h.s.owner
	connector.mu.Lock()
	core := h.s.database
	core.mu.Lock()
	if connector.closed || connector.db != core || !connector.isExclusive() ||
		connector.refs != 1 || core.closed || core.getReplicatedChildStageClaim() != h.s ||
		core.getReplicatedApplyClaim() != nil || core.catalog.getReplicatedShardStore() == nil ||
		!core.catalog.getReplicatedShardStore().Equal(h.s.base) ||
		core.tables.get(h.s.base.UserTable) != h.s.table {
		core.mu.Unlock()
		connector.mu.Unlock()
		return false, nil
	}
	return true, nil
}
func (h *childStageActivateHostAdapter) UnlockAfterActivate() {
	h.s.database.mu.Unlock()
	h.s.owner.mu.Unlock()
}
func (h *childStageActivateHostAdapter) SettleCatalogLocked() error {
	return h.s.database.settleCatalogLocked()
}
func (h *childStageActivateHostAdapter) TxnLog() *durable.TxnLog { return h.s.database.txnLog }
func (h *childStageActivateHostAdapter) QualifyMarker() error {
	core := h.s.database
	if core.checkpointGroup != nil || core.isReplicatedSeedPending() ||
		core.catalog.getReplicatedApply() != nil {
		return core.txnLog.QualifyMinted()
	}
	return core.txnLog.EnsureMinted()
}
func (h *childStageActivateHostAdapter) PrepareApplyStorage() (bool, *durable.Table, *durable.Table, replstore.StoreLimits, durable.TxnLimits, error) {
	core := h.s.database
	identity, err := core.prepareReplicatedApplyStorageLocked(h.s.base, h.s.options, h.persist)
	h.identity = identity
	h.result.ApplyIdentity = identity
	if err != nil {
		return identity.IsZero(), nil, nil, replstore.StoreLimits{}, durable.TxnLimits{}, err
	}
	h.claim = &ReplicatedApply{
		owner: h.s.owner, database: core, table: h.s.table, identity: identity,
		exclusiveConnector: true,
	}
	return identity.IsZero(), core.getReplicatedApplyTable(), core.getReplicatedCaptureTable(), toRSLimits(identity.SystemLimits), identity.TxnLimits, nil
}
func (h *childStageActivateHostAdapter) MarkSeedPending() {
	h.s.database.setReplicatedSeedPending(true)
}
func (h *childStageActivateHostAdapter) CheckpointGroup() *durable.CheckpointGroup {
	return h.s.database.checkpointGroup
}
func (h *childStageActivateHostAdapter) SetCheckpointGroup(g *durable.CheckpointGroup) {
	h.s.database.checkpointGroup = g
}
func (h *childStageActivateHostAdapter) PrepareSingleTarget(
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	system replicatedstate.TableTarget,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
) (*replicatedstate.StagedSnapshotPreparation, []durable.NamedTable, *durable.Table, error) {
	core := h.s.database
	validator := newReplicatedSQLMutationValidator(h.s.base, h.s.table, h.identity.Placement)
	groupMembers, err := replicatedApplyCheckpointMembers(h.s.base, core)
	if err != nil {
		return nil, nil, nil, err
	}
	prepared, err := h.s.stage.PrepareReplicatedChild(
		certificate,
		rangesplit.ChildActivationTarget{
			Binding: replicatedStateBindingAt(h.s.base, h.s.owned), StaticBootstrap: staticBootstrap,
			System: system,
			User: replicatedstate.UserTable{
				Name:         h.s.base.UserTable,
				LocalIndexes: h.s.table.replicatedApplyLocalIndexes(),
				Target: replicatedstate.TableTarget{
					Table:                  h.s.table.collection,
					Validation:             replicatedstate.ValidationProfile(h.identity.ValidationProfile),
					ValidationDigest:       h.identity.ValidationDigest,
					Validator:              validator,
					ObserveMutationAttempt: h.claim.observeMutationAttempt,
					Limits:                 replicatedStateTableLimits(h.s.base.UserLimits),
				},
			},
			TxnLog: core.txnLog, MachineOptions: h.claim.servingMachineOptions(h.s.base),
			ArtifactOptions: artifactOptions,
		},
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("vibedb: activate replicated child: %w", err)
	}
	return prepared, groupMembers, h.s.table.collection, nil
}
func (h *childStageActivateHostAdapter) PrepareBundleTarget(
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	system replicatedstate.TableTarget,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
) (*replicatedstate.StagedSnapshotPreparation, []durable.NamedTable, []replicatedstate.RelationTable, error) {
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
		rangesplit.ChildBundleActivationTarget{
			Binding: replicatedStateBindingAt(h.s.base, h.s.owned), StaticBootstrap: staticBootstrap,
			System: system, Relations: relations,
			TxnLog: core.txnLog, MachineOptions: h.claim.servingMachineOptions(h.s.base),
			ArtifactOptions: artifactOptions,
		},
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("vibedb: activate replicated child: %w", err)
	}
	return prepared, groupMembers, relations, nil
}
func (h *childStageActivateHostAdapter) InstallActivatedClaim(machine *replicatedstate.Machine, baseDigest [32]byte) {
	h.claim.machine = machine
	h.claim.activationBasePending = baseDigest
	h.s.database.setReplicatedChildStageClaim(nil)
	h.s.database.setReplicatedApplyClaim(h.claim)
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
			normalized, err := durable.NormalizeOptions((&table{meta: meta}).durableOptions())
			return replstore.TableMetaValidationView{
				Exists:                     true,
				Materialized:               meta.Materialized,
				Storage:                    meta.Storage,
				PrimaryKeyPaths:            meta.primaryKeyPaths(),
				Indexes:                    toRSIndexViews(meta.Indexes),
				Schema:                     toRSSchemaView(meta.Schema),
				Columnar:                   meta.Columnar,
				SealedRecoveryJournalBytes: meta.SealedRecoveryJournalBytes,
				TriggersValid:              meta.validateReplicatedTriggers() == nil,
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

func replstoreOpenedDBView(d *database) replstore.OpenedDatabaseView {
	r := d.catalog.getReplicatedShardStore()
	var rsPtr *replstore.StoreIdentity
	if r != nil {
		v := toRSIdentity(*r)
		rsPtr = &v
	}
	apply := d.catalog.getReplicatedApply()
	var captureLimits replstore.StoreLimits
	if apply != nil {
		captureLimits = toRSLimits(apply.CaptureLimits)
	}
	return replstore.OpenedDatabaseView{
		Replicated: rsPtr,
		Table: func(name string) replstore.TableValidationView {
			return toRSTableValidationView(d.tables.get(name))
		},
		HasApply: apply != nil,
		ValidateApplyTable: func() error {
			return validateReplicatedApplyTable(d.getReplicatedApplyTable(), apply.SystemLimits, apply.Sidecars)
		},
		ApplyTable:        d.getReplicatedApplyTable(),
		CaptureTable:      d.getReplicatedCaptureTable(),
		CaptureLimits:     captureLimits,
		ValidateTxnTables: d.txnLog.ValidateTables,
		TxnLogOptions:     d.txnLog.Options(),
	}
}

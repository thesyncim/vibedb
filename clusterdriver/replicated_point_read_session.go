package clusterdriver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// NewPointReadSession builds a read-only SQL session over one exact point
// result returned by the replicated apply machine.
func (a *ReplicatedApply) NewPointReadSession(
	ctx context.Context,
	relation replread.RelationID,
	key []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	options query.ExecOptions,
) (*ReplicatedReadSession, error) {
	return a.newPointReadSessionInto(ctx, relation, key, found, raw, primaryPaths, options, nil)
}

func (a *ReplicatedApply) newPointReadSessionInto(
	ctx context.Context,
	relation replread.RelationID,
	key []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	options query.ExecOptions,
	reuse *ReplicatedReadSession,
) (*ReplicatedReadSession, error) {
	if a == nil || a.database == nil || ctx == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return nil, err
	}
	reader := reuse
	if reader == nil {
		reader = &ReplicatedReadSession{}
	}

	a.database.RLock()
	defer a.database.RUnlock()

	if err := a.checkActiveLocked(); err != nil {
		return nil, err
	}
	capacity, err := a.machine.SessionCapacityState()
	if err != nil {
		return nil, err
	}
	if !capacity.Initialized {
		return nil, fmt.Errorf("%w: replicated apply has no initialized publication", ErrReplicatedApplyMismatch)
	}
	layout, _, _, err := a.pointReadSessionLayoutLocked(
		relation, primaryPaths, key, found, raw, &reader.pointProof,
	)
	if err != nil {
		return nil, err
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return nil, err
	}

	if options.Workers == 0 {
		options.Workers = sqldriver.DriverQueryWorkers
	}
	base := a.database.cachedReplicatedShardStore()
	state, err := sqldriver.NewTransactionTableState(base.UserTable, layout, false)
	if err != nil {
		return nil, err
	}
	state.pointBacked = true
	state.pointKey = string(key)
	state.pointFound = found
	if found {
		state.pointDocument = append([]byte(nil), raw...)
	}
	state.filterSource = query.NewFileFilterSource(state)

	// TODO(seam): Session/conn/tx/transactionTableLayout unexported internals are not exposed.
	var prepared []*sqldriver.Prepared
	if reuse != nil {
		if reader.session.current != nil || reader.conn.open {
			return nil, sqldriver.ErrCursorOpen
		}
		if reader.conn.tx != nil {
			return nil, errors.New("vibedb: reusable replicated read has an active transaction")
		}
		prepared = reader.session.prepared
	}
	reader.conn.db = a.database
	reader.conn.setDirectWritesFenced(true)
	reader.conn.exec.Options = options
	sqldriver.AdoptConnClock(&reader.conn, options.Clock)
	transaction := &tx{
		conn:        &reader.conn,
		readOnly:    true,
		isolation:   sqldriver.IsolationRepeatableRead,
		layoutEpoch: a.database.layoutEpoch.Load(),
		tables:      sqldriver.NewNameTable[*txTable](1),
	}
	transaction.tables.set(state.name, state)
	transaction.views = transaction.layoutEpoch.views
	transaction.conn.tx = transaction
	reader.session = sqldriver.Session{
		conn: &reader.conn, state: sqldriver.SessionInTransaction, prepared: prepared,
	}
	return reader, nil
}

func (a *ReplicatedApply) pointReadSessionLayoutLocked(
	relation replread.RelationID,
	primaryPaths [][]byte,
	key []byte,
	found bool,
	raw []byte,
	proof *replicatedPointSessionProof,
) (transactionTableLayout, sqldriver.TableHost, ReplicatedShardRelationIdentity, error) {
	return a.pointReadSessionLayoutCheckedLocked(relation, primaryPaths, key, found, raw, proof, false)
}

func (a *ReplicatedApply) pointReadSessionLayoutCheckedLocked(
	relation replread.RelationID,
	primaryPaths [][]byte,
	key []byte,
	found bool,
	raw []byte,
	proof *replicatedPointSessionProof,
	trustedPoint bool,
) (transactionTableLayout, sqldriver.TableHost, ReplicatedShardRelationIdentity, error) {
	base := a.database.cachedReplicatedShardStore()
	if base == nil {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			ErrReplicatedApplyMismatch
	}
	warmProof := proof.valid && proof.base.Equal(*base) && proof.apply.Equal(a.identity)
	if !warmProof {
		if err := validateReplicatedShardStoreIdentity(*base); err != nil {
			return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
				fmt.Errorf("%w: invalid replicated shard store identity: %v", ErrReplicatedApplyMismatch, err)
		}
		if err := validateReplicatedApplyIdentity(a.identity, *base); err != nil {
			return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
				fmt.Errorf("%w: invalid replicated apply identity: %v", ErrReplicatedApplyMismatch, err)
		}
	}
	if relation == 0 || int(relation) > len(base.Relations) ||
		int(base.RelationCount) != len(base.Relations) {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: relation %d is outside the live manifest", ErrReplicatedApplyMismatch, relation)
	}
	descriptor := base.Relations[int(relation)-1]
	if relation != 1 || descriptor.Relation != uint16(relation) ||
		descriptor.Kind != ReplicatedShardRelationJSON ||
		descriptor.Table != base.UserTable {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: relation %d is not the live JSON base relation", ErrReplicatedApplyMismatch, relation)
	}

	table, tableOK := a.database.LookupTableHost(base.UserTable)
	if !tableOK || table == nil || table != a.table || table.MetaOps() == nil ||
		!slices.Equal(table.MetaOps().PrimaryKeyPaths(), base.UserPrimaryKeys) ||
		!openedReplicatedRelationMatches(table, descriptor, base.Sidecars) {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: live replicated relation metadata differs", ErrReplicatedApplyMismatch)
	}
	epoch := a.database.layoutEpoch.Load()
	if epoch == nil {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: live catalog layout is unavailable", ErrReplicatedApplyMismatch)
	}
	layout, ok := epoch.tableLayout(base.UserTable)
	if !ok || layout.incarnation != table || !layoutPrimaryKeysMatch(layout, base.UserPrimaryKeys) ||
		layout.schema != table.schema {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: live catalog layout differs from the apply relation", ErrReplicatedApplyMismatch)
	}
	manifest, err := a.machine.RelationManifestDigest()
	if err != nil {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{}, err
	}
	expectedManifest := proof.manifest
	if !warmProof {
		expectedManifest, err = replicatedSchemaManifestValidated(
			*base, a.identity, replicatedApplyLocalIndexes(table),
		)
	}
	if err != nil || manifest != expectedManifest {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: live relation manifest differs from the apply claim", ErrReplicatedApplyMismatch)
	}
	if !warmProof {
		proof.base = base.Clone()
		proof.apply = a.identity
		proof.apply.Storage = strings.Clone(a.identity.Storage)
		proof.apply.CaptureStorage = strings.Clone(a.identity.CaptureStorage)
		proof.apply.Placement = ownedReplicatedPlacementProfile(a.identity.Placement)
		proof.manifest, proof.valid = expectedManifest, true
	}
	if err := replread.ValidatePointReadDescriptorBounds(
		relationDescriptorToReplRead(descriptor),
		base.UserPrimaryKeys,
		primaryPaths, key, found, raw,
		sqldriver.PrimaryPathsMatchStrings, ErrReplicatedApplyMismatch,
	); err != nil {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{}, err
	}
	if trustedPoint {
		return layout, table, descriptor, nil
	}

	validator := &proof.validator
	arity := len(base.UserPrimaryKeys)
	if validator.placement.mapper == nil || len(validator.primaryKeys) != arity {
		validator.placement.mapper = replread.NewNativeMapper(arity)
	}
	validator.primaryKeys, validator.primary, validator.primaries = base.UserPrimaryKeys, table.primary, table.primaries
	validator.maxKeyBytes = base.UserLimits.MaxKeyBytes
	validator.schema, validator.maxDocumentBytes = table.schema, base.UserLimits.MaxDocumentBytes
	validator.placement.target = a.identity.Placement.Range
	defer func() {
		validator.primaryKeys, validator.primary, validator.primaries, validator.schema = nil, vibejson.CompiledPointer{}, nil, nil
		clear(validator.keyScratch[:cap(validator.keyScratch)])
		clear(validator.decodeScratch[:cap(validator.decodeScratch)])
		clear(validator.schemaTape[:cap(validator.schemaTape)])
		if proof.validatorBytes() > sqldriver.ReplicatedReadReuseResultBytes {
			validator.keyScratch, validator.decodeScratch, validator.schemaTape = nil, nil, nil
		}
	}()
	var validation replread.MutationValidation
	if found {
		validation = validator.ValidatePutOwnership(key, raw, a.identity.Placement.Range)
	} else {
		validation = validator.ValidatePointOwnership(key, a.identity.Placement.Range)
	}
	if validation != replread.MutationValidationAccept {
		return transactionTableLayout{}, nil, ReplicatedShardRelationIdentity{},
			fmt.Errorf("%w: point key or value failed the live relation proof", ErrReplicatedApplyMismatch)
	}
	return layout, table, descriptor, nil
}

type replicatedPointSessionProof struct {
	base      ReplicatedShardStoreIdentity
	apply     ReplicatedApplyIdentity
	manifest  [32]byte
	valid     bool
	validator replicatedSQLMutationValidator
}

const replicatedReadReuseFixedBytes = int64(unsafe.Sizeof(ReplicatedReadSession{})) +
	int64(unsafe.Sizeof(replicatedReadReuseCache{})) +
	int64(sqldriver.ReadReusePreparedSize) +
	int64(sqldriver.ReadReuseCatalogLayoutIdentitySize) + 1024

func (p *replicatedPointSessionProof) validatorBytes() int64 {
	v := &p.validator
	return int64(cap(v.keyScratch)) + int64(cap(v.decodeScratch)) +
		int64(cap(v.schemaTape))*int64(unsafe.Sizeof(vibejson.IndexEntry{})) + int64(unsafe.Sizeof(replread.NativeMapper{}))
}

func (p *replicatedPointSessionProof) retainedBytes() int64 {
	if p == nil || !p.valid {
		return 0
	}
	n := int64(cap(p.base.Relations)) * int64(unsafe.Sizeof(ReplicatedShardRelationIdentity{}))
	for _, s := range []string{p.base.Binding.Distribution, p.base.Binding.Shard,
		p.base.UserTable, p.base.UserStorage,
		p.apply.Storage, p.apply.CaptureStorage} {
		n += int64(len(s))
	}
	for _, s := range p.base.UserPrimaryKeys {
		n += int64(len(s))
	}
	for _, s := range p.apply.Placement.ShardKeys {
		n += int64(len(s))
	}
	for _, r := range p.base.Relations {
		n += int64(len(r.Table)) + int64(len(r.Storage))
	}
	return n + p.validatorBytes()
}

var _ interface {
	NewPointReadSession(
		context.Context,
		replread.RelationID,
		[]byte,
		bool,
		[]byte,
		[][]byte,
		query.ExecOptions,
	) (*ReplicatedReadSession, error)
} = (*ReplicatedApply)(nil)

func layoutPrimaryKeysMatch(layout transactionTableLayout, want []string) bool {
	return replread.LayoutPrimaryKeysMatch(layout.primaryKey, layout.primaryKeys, want)
}

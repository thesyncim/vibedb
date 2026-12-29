//go:build !norepl

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	// ErrGlobalIndexUniqueConflict reports two base locators claiming the same
	// key in one globally unique index incarnation.
	ErrGlobalIndexUniqueConflict = replread.ErrGlobalIndexUniqueConflict
	// ErrGlobalIndexFence reports a command whose index ID/incarnation does not
	// match the shard-local relation marker or the replicated relation manifest.
	ErrGlobalIndexFence = replread.ErrGlobalIndexFence
	// ErrGlobalIndexRelation reports a physical relation that is not suitable
	// for raw canonical index keys and compact locator-array documents.
	ErrGlobalIndexRelation = replread.ErrGlobalIndexRelation
	// ErrGlobalIndexLookupTooLarge reports a raw index lookup that crossed its
	// caller-supplied row or locator-byte cap.
	ErrGlobalIndexLookupTooLarge = replread.ErrGlobalIndexLookupTooLarge
)

const globalIndexMarkerKey = replread.GlobalIndexMarkerKey

// ApplyGlobalIndexMutation stages one byte-native global-index entry in the
// active SQL transaction.
func (s *Session) ApplyGlobalIndexMutation(
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	entryKey, value []byte,
	locatorCount uint8,
	unique, remove bool,
) (changed bool, err error) {
	if err := s.ready(ctx); err != nil {
		return false, err
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return false, ErrNoTransaction
	}
	if s.conn.tx.refusesWrites() {
		return false, s.fail(ErrReadOnlyTransaction)
	}
	host := globalIndexWriteHost{s: s, tx: s.conn.tx, relation: relation}
	changed, err = replread.ApplyGlobalIndexMutation(ctx, &host, replread.GlobalIndexMutation{
		Relation:     relation,
		IndexID:      indexID,
		Incarnation:  incarnation,
		EntryKey:     entryKey,
		Value:        value,
		LocatorCount: locatorCount,
		Unique:       unique,
		Remove:       remove,
	})
	if err != nil {
		return false, s.fail(err)
	}
	return changed, nil
}

// LookupGlobalIndex reads one complete key from a gateway-maintained global
// index relation at a single durable snapshot.
func (s *Session) LookupGlobalIndex(
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	keyTuple []byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	keys := [...][]byte{keyTuple}
	return s.LookupGlobalIndexKeys(
		ctx, relation, indexID, incarnation, keys[:], locatorCount,
		unique, maxRows, maxBytes, visit,
	)
}

func (core *database) validateGlobalIndexRelationLocked(
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	requireReplicated bool,
) (*table, bool, error) {
	if core.closed {
		return nil, false, sqldriver.ErrBadConn
	}
	table := core.tables.get(relation)
	if table == nil {
		return nil, false, fmt.Errorf("%w: %q", ErrTableNotFound, relation)
	}
	if table.schema != nil || len(table.meta.Indexes) != 0 {
		return nil, false, fmt.Errorf(
			"%w: relation %q must be schemaless and locally unindexed",
			ErrGlobalIndexRelation, relation,
		)
	}
	replicatedRelation, replicated := core.catalog.getReplicatedShardStore().globalIndexRelation(relation)
	checkLimits := requireReplicated || table.collection != nil
	maxKeyBytes := 0
	if checkLimits {
		limits, limitsErr := table.mutationLimits()
		if limitsErr != nil {
			return nil, false, limitsErr
		}
		maxKeyBytes = limits.MaxKeyBytes
	}
	if err := replread.ValidateGlobalIndexRelation(
		relation, indexID, incarnation, keyTuples, locatorCount, unique,
		requireReplicated, relationDescriptorToReplRead(replicatedRelation), replicated,
		maxKeyBytes, checkLimits,
	); err != nil {
		return nil, false, err
	}
	return table, replicated, nil
}

// LookupGlobalIndexKeys reads a strictly ordered, deduplicated finite key set
// from one gateway-maintained global index relation at one durable snapshot.
func (s *Session) LookupGlobalIndexKeys(
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	if err := replread.ValidateGlobalIndexLookupArgs(relation, indexID, incarnation, keyTuples, locatorCount, maxRows, maxBytes, visit); err != nil {
		return err
	}

	core := s.conn.db
	if err := rlockContext(ctx, &core.mu); err != nil {
		return err
	}
	table, replicated, vErr := core.validateGlobalIndexRelationLocked(relation, indexID, incarnation, keyTuples, locatorCount, unique, false)
	if vErr != nil {
		core.mu.RUnlock()
		return vErr
	}
	if table.collection == nil {
		core.mu.RUnlock()
		return nil
	}
	snapshot, snapshotErr := table.collection.Snapshot()
	core.mu.RUnlock()
	if snapshotErr != nil {
		return snapshotErr
	}
	defer snapshot.Close()

	if !replicated {
		if err := replread.VerifyGlobalIndexMarker(snapshot, &s.conn.pointRaw, relation, indexID, incarnation); err != nil {
			return err
		}
	}
	return replread.LookupGlobalIndexSnapshotKeys(
		ctx, contextCheckpoint, snapshot, &s.conn.pointRaw, keyTuples, locatorCount, unique, maxRows, maxBytes, visit,
	)
}

// LookupGlobalIndexKeys serves the raw byte-native global-index lookup lane
// directly from the borrowed, quorum-fenced RF3 data read cut pinned by this
// session.
func (reader *ReplicatedReadSession) LookupGlobalIndexKeys(
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	if reader == nil || reader.conn.db == nil || reader.conn.tx == nil {
		return ErrSessionClosed
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if err := replread.ValidateGlobalIndexLookupArgs(relation, indexID, incarnation, keyTuples, locatorCount, maxRows, maxBytes, visit); err != nil {
		return err
	}

	core := reader.conn.db
	if err := rlockContext(ctx, &core.mu); err != nil {
		return err
	}
	_, _, vErr := core.validateGlobalIndexRelationLocked(relation, indexID, incarnation, keyTuples, locatorCount, unique, true)
	core.mu.RUnlock()
	if vErr != nil {
		return vErr
	}
	state := reader.conn.tx.tables.get(relation)
	if state == nil || state.snapshot == nil {
		return nil
	}
	return replread.LookupGlobalIndexSnapshotKeys(
		ctx, contextCheckpoint, state.snapshot, &reader.conn.pointRaw, keyTuples, locatorCount, unique, maxRows, maxBytes, visit,
	)
}

func (identity *ReplicatedShardStoreIdentity) globalIndexRelation(table string) (ReplicatedShardRelationIdentity, bool) {
	if identity == nil || identity.RelationCount < 2 || table == "" {
		return ReplicatedShardRelationIdentity{}, false
	}
	for ordinal := 1; ordinal < int(identity.RelationCount); ordinal++ {
		relation := identity.Relations[ordinal]
		if relation.Table == table {
			return relation, true
		}
	}
	return ReplicatedShardRelationIdentity{}, false
}

func (state *txTable) admitGlobalIndexStaged(
	relation string,
	staged []stagedTxMutation,
) error {
	distinct := max(state.highWaterKeys, state.writes.count())
	stagedBytes := max(state.highWaterBytes, state.stagedBytes)
	probeBytes := state.stagedBytes
	for i := range staged {
		mutation := &staged[i]
		if previous, present := state.writes.get(mutation.key); present {
			probeBytes -= len(mutation.key) + len(previous.document())
		} else {
			distinct++
		}
		probeBytes += len(mutation.key) + len(mutation.document)
		stagedBytes = max(stagedBytes, probeBytes)
	}
	if distinct > state.limits.MaxBatchDocuments {
		return fmt.Errorf(
			"%w: global index relation %q would stage %d keys, limit %d: %w",
			ErrTransactionTooLarge, relation, distinct,
			state.limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
		)
	}
	if stagedBytes > state.limits.MaxBatchBytes {
		return fmt.Errorf(
			"%w: global index relation %q would stage %d bytes, limit %d: %w",
			ErrTransactionTooLarge, relation, stagedBytes,
			state.limits.MaxBatchBytes, durable.ErrBatchTooLarge,
		)
	}
	return nil
}

func globalIndexLocatorsEqual(a, b []byte, count uint8) bool {
	return replread.GlobalIndexLocatorsEqual(a, b, count)
}

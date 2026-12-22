package driver

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// ReplicatedReadSession executes SQL against a borrowed, quorum-fenced cut.
// It never opens an ordinary SQL connector or takes independent snapshots.
// The owner must keep the cut and its serving-generation lease alive until
// Close returns. Only SELECT preparation is exposed; writes remain canonical
// replicated commands, not direct SQL mutations on a replica.
type ReplicatedReadSession struct {
	session        Session
	conn           conn
	pointProof     replicatedPointSessionProof
	pointExecution replicatedPointExecution
}

func (a *ReplicatedApply) NewDataReadSession(
	ctx context.Context, cut *replicatedstate.DataReadCut, options query.ExecOptions,
) (*ReplicatedReadSession, error) {
	return a.newDataReadSessionInto(ctx, cut, options, nil)
}

// NewAsOfReadSession creates a read-only SQL session answering every query at
// the historical timestamp pinned by cut. Rows modified, inserted, or deleted
// after cut.Timestamp() are reconstructed from cut's bounded before-image
// window and overlaid onto the base snapshot.
func (a *ReplicatedApply) NewAsOfReadSession(
	ctx context.Context, cut *replicatedstate.AsOfReadCut, options query.ExecOptions,
) (*ReplicatedReadSession, error) {
	if a == nil || a.database == nil || ctx == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, err
	}
	base := a.database.catalog.ReplicatedShardStore
	baseCut := cut.BaseDataCut()
	if base == nil || baseCut == nil || !a.machine.OwnsAsOfReadCut(cut) ||
		cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return nil, ErrReplicatedApplyMismatch
	}
	if options.Workers == 0 {
		options.Workers = driverQueryWorkers
	}
	reader := &ReplicatedReadSession{}
	transaction := &tx{
		conn: &reader.conn, readOnly: true, isolation: IsolationRepeatableRead,
		borrowedSnapshots: true, layoutEpoch: a.database.layoutEpoch.Load(),
		tables: make(map[string]*txTable, int(base.RelationCount)),
	}
	transaction.views = transaction.layoutEpoch.views
	for ordinal := uint16(0); ordinal < base.RelationCount; ordinal++ {
		id := replication.RelationID(ordinal + 1)
		snapshot, admitted := baseCut.Relation(id)
		if !admitted {
			continue
		}
		name := base.Relations[ordinal].Table
		layout, exists := transaction.layoutEpoch.tables[name]
		if !exists || snapshot == nil {
			return nil, ErrReplicatedApplyMismatch
		}
		state, err := newTransactionTableState(name, layout, true)
		if err != nil {
			return nil, err
		}
		state.snapshot, state.readCut, state.readRelation = snapshot, baseCut, id
		state.filterSource = query.NewFileFilterSource(state)
		if err := cut.ForEachUndoAbove(id, func(key, before []byte, existedAtT bool) error {
			if !cut.OwnsKey(id, key) {
				return nil
			}
			var currentlyExists bool
			var checkErr error
			if state.incarnation.isColumnar() {
				currentlyExists, checkErr = hasColumnarKeyInSnapshot(snapshot, key)
			} else {
				currentlyExists, checkErr = snapshot.ContainsKey(key)
			}
			if checkErr != nil {
				return checkErr
			}
			if !currentlyExists && !existedAtT {
				return nil
			}
			keyStr := string(key)
			var mutation *txMutation
			if !existedAtT {
				// Inserted after cut.Timestamp(): hide from historical view.
				mutation = &txMutation{remove: true, existed: true}
			} else {
				// Updated or deleted after cut.Timestamp(): restore pre-change image.
				mutation = &txMutation{
					bytes:   bytes.Clone(before),
					remove:  false,
					existed: currentlyExists,
				}
			}
			state.writes.insert(keyStr, mutation)
			return nil
		}); err != nil {
			return nil, err
		}
		transaction.tables[name] = state
	}
	reader.conn.db = a.database
	reader.conn.directWritesFenced = true
	reader.conn.exec.Options = options
	reader.conn.adoptClock(options.Clock)
	transaction.conn = &reader.conn
	reader.conn.tx = transaction
	reader.session = Session{
		conn: &reader.conn, state: SessionInTransaction,
	}
	return reader, nil
}

// newDataReadSessionInto is the constructor used by both the public cold path
// and the bounded replicated-read reuse lane. When reuse is non-nil its
// ReplicatedReadSession and conn objects are retained at the same addresses;
// the transaction, read cut, and executor are replaced with fresh state. A
// prepared statement retained by the reuse lane points at those addresses, so
// it never observes an old cut or a closed connection.
func (a *ReplicatedApply) newDataReadSessionInto(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	options query.ExecOptions,
	reuse *ReplicatedReadSession,
) (*ReplicatedReadSession, error) {
	if a == nil || a.database == nil || ctx == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || !a.machine.OwnsDataReadCut(cut) ||
		cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return nil, ErrReplicatedApplyMismatch
	}
	if options.Workers == 0 {
		options.Workers = driverQueryWorkers
	}
	reader := reuse
	var prepared map[*Prepared]struct{}
	if reader == nil {
		reader = &ReplicatedReadSession{}
	} else {
		if reader.session.current != nil || reader.conn.open {
			return nil, ErrCursorOpen
		}
		if reader.conn.tx != nil {
			return nil, errors.New("vibedb: reusable replicated read has an active transaction")
		}
		prepared = reader.session.prepared
	}
	transaction := &tx{
		conn: &reader.conn, readOnly: true, isolation: IsolationRepeatableRead,
		borrowedSnapshots: true, layoutEpoch: a.database.layoutEpoch.Load(),
		tables: make(map[string]*txTable, int(base.RelationCount)),
	}
	transaction.views = transaction.layoutEpoch.views
	if cut.HasIntents() {
		transaction.intentCut = cut
	}
	for ordinal := uint16(0); ordinal < base.RelationCount; ordinal++ {
		id := replication.RelationID(ordinal + 1)
		snapshot, admitted := cut.Relation(id)
		if !admitted {
			continue
		}
		name := base.Relations[ordinal].Table
		layout, exists := transaction.layoutEpoch.tables[name]
		if !exists || snapshot == nil {
			return nil, ErrReplicatedApplyMismatch
		}
		state, err := newTransactionTableState(name, layout, false)
		if err != nil {
			return nil, err
		}
		state.snapshot, state.readCut, state.readRelation = snapshot, cut, id
		state.filterSource = query.NewFileFilterSource(state)
		transaction.tables[name] = state
	}
	// Only the reuse lane supplies a reader, after scrubbing and charging its
	// bounded result/scalar arrays. Preserve those across the fresh cut bind.
	reader.conn.db = a.database
	reader.conn.directWritesFenced = true
	reader.conn.exec.Options = options
	reader.conn.adoptClock(options.Clock)
	transaction.conn = &reader.conn
	reader.conn.tx = transaction
	reader.session = Session{
		conn: &reader.conn, state: SessionInTransaction, prepared: prepared,
	}
	return reader, nil
}

func (reader *ReplicatedReadSession) Prepare(ctx context.Context, text string) (*Prepared, error) {
	return reader.prepare(ctx, text, false, nil)
}

func (reader *ReplicatedReadSession) PrepareWithParameterTypes(
	ctx context.Context,
	text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	return reader.prepare(ctx, text, false, parameterTypes)
}

func (reader *ReplicatedReadSession) PreparePartialAggregate(ctx context.Context, text string) (*Prepared, error) {
	return reader.prepare(ctx, text, true, nil)
}

func (reader *ReplicatedReadSession) PreparePartialAggregateWithParameterTypes(
	ctx context.Context,
	text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	return reader.prepare(ctx, text, true, parameterTypes)
}

func (reader *ReplicatedReadSession) prepare(
	ctx context.Context,
	text string,
	partial bool,
	parameterTypes []ParamType,
) (*Prepared, error) {
	if reader == nil {
		return nil, ErrSessionClosed
	}
	var prepared *Prepared
	var err error
	if partial && len(parameterTypes) != 0 {
		prepared, err = reader.session.PreparePartialAggregateWithParameterTypes(
			ctx, text, parameterTypes,
		)
	} else if partial {
		prepared, err = reader.session.PreparePartialAggregate(ctx, text)
	} else if len(parameterTypes) != 0 {
		prepared, err = reader.session.PrepareWithParameterTypes(
			ctx, text, parameterTypes,
		)
	} else {
		prepared, err = reader.session.Prepare(ctx, text)
	}
	if err != nil {
		return nil, err
	}
	if prepared.Kind() != sqlast.KindSelect {
		return nil, errors.Join(ErrReadOnlyTransaction, prepared.Close())
	}
	return prepared, nil
}

func (reader *ReplicatedReadSession) Close() error {
	if reader == nil {
		return nil
	}
	return reader.session.Close()
}

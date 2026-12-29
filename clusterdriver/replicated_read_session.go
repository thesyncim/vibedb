package clusterdriver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type replReadCutAdapter struct {
	cut *replread.DataReadCut
}

func (a replReadCutAdapter) FullOwnership() bool {
	return a.cut.FullOwnership()
}

func (a replReadCutAdapter) OwnsKey(relation uint16, key []byte) bool {
	return a.cut.OwnsKey(replread.RelationID(relation), key)
}

// ReplicatedReadSession executes SQL against a borrowed, quorum-fenced cut.
type ReplicatedReadSession struct {
	session sqldriver.Session
	// TODO(seam): conn is unexported in sql/driver; expose a read-session host/factory API.
	conn           conn
	pointProof     replicatedPointSessionProof
	pointExecution replicatedPointExecution
}

func (a *ReplicatedApply) NewDataReadSession(
	ctx context.Context, cut *replread.DataReadCut, options query.ExecOptions,
) (*ReplicatedReadSession, error) {
	return a.newDataReadSessionInto(ctx, cut, options, nil)
}

// NewAsOfReadSession creates a read-only SQL session answering every query at
// the historical timestamp pinned by cut.
func (a *ReplicatedApply) NewAsOfReadSession(
	ctx context.Context, cut *replread.AsOfReadCut, options query.ExecOptions,
) (*ReplicatedReadSession, error) {
	if a == nil || a.database == nil || ctx == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return nil, err
	}
	a.database.RLock()
	defer a.database.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return nil, err
	}
	base := a.database.cachedReplicatedShardStore()
	baseCut := cut.BaseDataCut()
	if base == nil || baseCut == nil || !a.machine.OwnsAsOfReadCut(cut) ||
		cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return nil, ErrReplicatedApplyMismatch
	}
	if options.Workers == 0 {
		options.Workers = sqldriver.DriverQueryWorkers
	}
	reader := &ReplicatedReadSession{}
	transaction := newReplicatedReadTx(a.database, reader, base.RelationCount)
	for ordinal := uint16(0); ordinal < base.RelationCount; ordinal++ {
		id := replread.RelationID(ordinal + 1)
		snapshot, admitted := baseCut.Relation(id)
		if !admitted {
			continue
		}
		name := base.Relations[ordinal].Table
		layout, exists := transaction.layoutEpoch.tableLayout(name)
		if !exists || snapshot == nil {
			return nil, ErrReplicatedApplyMismatch
		}
		state, err := sqldriver.NewTransactionTableState(name, layout, true)
		if err != nil {
			return nil, err
		}
		state.snapshot, state.readCut, state.readRelation = snapshot, replReadCutAdapter{cut: baseCut}, uint16(id)
		state.filterSource = query.NewFileFilterSource(state)
		if err := replread.OverlayAsOfUndo(
			cut, id, snapshot, state.incarnation.isColumnar(), sqldriver.HasColumnarKeyInSnapshot,
			func(m replread.AsOfUndoMutation) error {
				// TODO(seam): txMutation and state.writes are unexported in sql/driver.
				state.writes.insertBytes(m.Key, txMutation{
					bytes:   m.Before,
					remove:  m.Remove,
					existed: m.Existed,
				})
				return nil
			},
		); err != nil {
			return nil, err
		}
		transaction.tables.set(name, state)
	}
	return finishReplicatedReadSession(a.database, reader, transaction, options, nil), nil
}

// TODO(seam): database.layoutEpoch, tx, txTable, and Session internals are unexported in sql/driver.
func newReplicatedReadTx(db sqldriver.DriverHost, reader *ReplicatedReadSession, relationCount uint16) *tx {
	epoch := db.layoutEpoch.Load()
	return &tx{
		conn: &reader.conn, readOnly: true, isolation: sqldriver.IsolationRepeatableRead,
		borrowedSnapshots: true, layoutEpoch: epoch, views: epoch.views,
		tables: sqldriver.NewNameTable[*txTable](int(relationCount)),
	}
}

func finishReplicatedReadSession(
	db sqldriver.DriverHost,
	reader *ReplicatedReadSession,
	transaction *tx,
	options query.ExecOptions,
	prepared []*sqldriver.Prepared,
) *ReplicatedReadSession {
	reader.conn.db = db
	reader.conn.setDirectWritesFenced(true)
	reader.conn.exec.Options = options
	sqldriver.AdoptConnClock(&reader.conn, options.Clock)
	transaction.conn = &reader.conn
	reader.conn.tx = transaction
	reader.session = sqldriver.Session{
		conn: &reader.conn, state: sqldriver.SessionInTransaction, prepared: prepared,
	}
	return reader
}

func (a *ReplicatedApply) newDataReadSessionInto(
	ctx context.Context,
	cut *replread.DataReadCut,
	options query.ExecOptions,
	reuse *ReplicatedReadSession,
) (*ReplicatedReadSession, error) {
	if a == nil || a.database == nil || ctx == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return nil, err
	}
	a.database.RLock()
	defer a.database.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return nil, err
	}
	base := a.database.cachedReplicatedShardStore()
	if base == nil || !a.machine.OwnsDataReadCut(cut) ||
		cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return nil, ErrReplicatedApplyMismatch
	}
	if options.Workers == 0 {
		options.Workers = sqldriver.DriverQueryWorkers
	}
	reader := reuse
	var prepared []*sqldriver.Prepared
	if reader == nil {
		reader = &ReplicatedReadSession{}
	} else {
		if reader.session.current != nil || reader.conn.open {
			return nil, sqldriver.ErrCursorOpen
		}
		if reader.conn.tx != nil {
			return nil, errors.New("vibedb: reusable replicated read has an active transaction")
		}
		prepared = reader.session.prepared
	}
	transaction := newReplicatedReadTx(a.database, reader, base.RelationCount)
	for ordinal := uint16(0); ordinal < base.RelationCount; ordinal++ {
		id := replread.RelationID(ordinal + 1)
		snapshot, admitted := cut.Relation(id)
		if !admitted {
			continue
		}
		name := base.Relations[ordinal].Table
		layout, exists := transaction.layoutEpoch.tableLayout(name)
		if !exists || snapshot == nil {
			return nil, ErrReplicatedApplyMismatch
		}
		state, err := sqldriver.NewTransactionTableState(name, layout, false)
		if err != nil {
			return nil, err
		}
		state.snapshot, state.readCut, state.readRelation = snapshot, replReadCutAdapter{cut: cut}, uint16(id)
		state.filterSource = query.NewFileFilterSource(state)
		transaction.tables.set(name, state)
	}
	return finishReplicatedReadSession(a.database, reader, transaction, options, prepared), nil
}

func (reader *ReplicatedReadSession) Prepare(ctx context.Context, text string) (*sqldriver.Prepared, error) {
	return reader.prepare(ctx, text, false, nil)
}

func (reader *ReplicatedReadSession) PrepareWithParameterTypes(
	ctx context.Context, text string, parameterTypes []sqldriver.ParamType,
) (*sqldriver.Prepared, error) {
	return reader.prepare(ctx, text, false, parameterTypes)
}

func (reader *ReplicatedReadSession) PreparePartialAggregate(ctx context.Context, text string) (*sqldriver.Prepared, error) {
	return reader.prepare(ctx, text, true, nil)
}

func (reader *ReplicatedReadSession) PreparePartialAggregateWithParameterTypes(
	ctx context.Context, text string, parameterTypes []sqldriver.ParamType,
) (*sqldriver.Prepared, error) {
	return reader.prepare(ctx, text, true, parameterTypes)
}

func (reader *ReplicatedReadSession) prepare(
	ctx context.Context, text string, partial bool, parameterTypes []sqldriver.ParamType,
) (*sqldriver.Prepared, error) {
	if reader == nil {
		return nil, sqldriver.ErrSessionClosed
	}
	var prepared *sqldriver.Prepared
	var err error
	if partial && len(parameterTypes) != 0 {
		prepared, err = reader.session.PreparePartialAggregateWithParameterTypes(ctx, text, parameterTypes)
	} else if partial {
		prepared, err = reader.session.PreparePartialAggregate(ctx, text)
	} else if len(parameterTypes) != 0 {
		prepared, err = reader.session.PrepareWithParameterTypes(ctx, text, parameterTypes)
	} else {
		prepared, err = reader.session.Prepare(ctx, text)
	}
	if err != nil {
		return nil, err
	}
	if err := replread.CheckReadSessionSelectOnly(prepared.Kind() == sqlast.KindSelect, prepared.Close, sqldriver.ErrReadOnlyTransaction); err != nil {
		return nil, err
	}
	return prepared, nil
}

func (reader *ReplicatedReadSession) Close() error {
	if reader == nil {
		return nil
	}
	return reader.session.Close()
}

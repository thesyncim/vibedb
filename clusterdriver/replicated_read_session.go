package clusterdriver

import (
	"context"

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
	handle         *sqldriver.ReadSessionHandle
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
	base := sqldriver.DriverCachedReplicatedStore(a.database)
	baseCut := cut.BaseDataCut()
	if base == nil || baseCut == nil || !a.machine.OwnsAsOfReadCut(cut) ||
		cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return nil, ErrReplicatedApplyMismatch
	}
	handle, err := sqldriver.NewReadCutSession(a.database, options, int(base.RelationCount), nil)
	if err != nil {
		return nil, err
	}
	for ordinal := uint16(0); ordinal < base.RelationCount; ordinal++ {
		id := replread.RelationID(ordinal + 1)
		snapshot, admitted := baseCut.Relation(id)
		if !admitted {
			continue
		}
		name := base.Relations[ordinal].Table
		rt, err := handle.AttachTable(name, snapshot, replReadCutAdapter{cut: baseCut}, uint16(id), true)
		if err != nil {
			return nil, ErrReplicatedApplyMismatch
		}
		if err := replread.OverlayAsOfUndo(
			cut, id, snapshot, rt.IsColumnar(), sqldriver.HasColumnarKeyInSnapshot,
			func(m replread.AsOfUndoMutation) error {
				rt.InsertUndoMutation(m.Key, m.Before, m.Remove, m.Existed)
				return nil
			},
		); err != nil {
			return nil, err
		}
	}
	return &ReplicatedReadSession{handle: handle}, nil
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
	base := sqldriver.DriverCachedReplicatedStore(a.database)
	if base == nil || !a.machine.OwnsDataReadCut(cut) ||
		cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return nil, ErrReplicatedApplyMismatch
	}
	var reuseHandle *sqldriver.ReadSessionHandle
	if reuse != nil {
		reuseHandle = reuse.handle
	}
	handle, err := sqldriver.NewReadCutSession(a.database, options, int(base.RelationCount), reuseHandle)
	if err != nil {
		return nil, err
	}
	for ordinal := uint16(0); ordinal < base.RelationCount; ordinal++ {
		id := replread.RelationID(ordinal + 1)
		snapshot, admitted := cut.Relation(id)
		if !admitted {
			continue
		}
		name := base.Relations[ordinal].Table
		if _, err := handle.AttachTable(name, snapshot, replReadCutAdapter{cut: cut}, uint16(id), false); err != nil {
			return nil, ErrReplicatedApplyMismatch
		}
	}
	if reuse != nil {
		reuse.handle = handle
		return reuse, nil
	}
	return &ReplicatedReadSession{handle: handle}, nil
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
	if reader == nil || reader.handle == nil {
		return nil, sqldriver.ErrSessionClosed
	}
	sess := reader.handle.Session()
	var prepared *sqldriver.Prepared
	var err error
	if partial && len(parameterTypes) != 0 {
		prepared, err = sess.PreparePartialAggregateWithParameterTypes(ctx, text, parameterTypes)
	} else if partial {
		prepared, err = sess.PreparePartialAggregate(ctx, text)
	} else if len(parameterTypes) != 0 {
		prepared, err = sess.PrepareWithParameterTypes(ctx, text, parameterTypes)
	} else {
		prepared, err = sess.Prepare(ctx, text)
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
	if reader == nil || reader.handle == nil {
		return nil
	}
	return reader.handle.Close()
}

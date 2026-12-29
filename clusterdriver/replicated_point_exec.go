package clusterdriver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// A warm point execution consumes the detached result directly. It has no
// transaction, table map, snapshot, or second storage-key lookup.
type replicatedPointExecution struct {
	replread.PointExecution
}

func (p *replicatedPointExecution) layoutToken() *sqldriver.LayoutToken {
	tok, _ := p.Layout.(*sqldriver.LayoutToken)
	return tok
}

func (p *replicatedPointExecution) reset() {
	p.PointExecution.Reset(sqldriver.ReplicatedReadReuseResultBytes)
}

func (a *ReplicatedApply) bindPointExecutionChecked(ctx context.Context, relation replread.RelationID,
	key []byte, found bool, raw []byte, paths [][]byte, options query.ExecOptions, reader *ReplicatedReadSession,
	trustedPoint bool,
) error {
	if a == nil || a.database == nil || ctx == nil || reader == nil || reader.handle == nil {
		return ErrReplicatedApplyClosed
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return err
	}
	if reader.handle.HasCursor() || reader.handle.HasActiveTx() {
		return sqldriver.ErrCursorOpen
	}
	a.database.RLock()
	defer a.database.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return err
	}
	capacity, err := a.machine.SessionCapacityState()
	if err != nil {
		return err
	}
	if !capacity.Initialized {
		return ErrReplicatedApplyMismatch
	}
	maxKeyBytes, _, _, err := a.pointReadSessionLayoutCheckedLocked(relation, paths, key, found, raw, &reader.pointProof, trustedPoint)
	if err != nil {
		return err
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return err
	}
	p := &reader.pointExecution
	p.Bind(key, raw, found, reader.pointProof.base.UserTable, reader.pointProof.base.UserPrimaryKeys,
		maxKeyBytes, sqldriver.DriverLayoutTokenPtr(a.database))
	return reader.handle.SetPointExecution(p, options)
}

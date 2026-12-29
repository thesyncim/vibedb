package clusterdriver

import (
	"bytes"
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

// A warm point execution consumes the detached result directly. It has no
// transaction, table map, snapshot, or second storage-key lookup.
type replicatedPointExecution struct {
	replread.PointExecution
}

func (p *replicatedPointExecution) layoutToken() *catalogLayoutIdentity {
	// TODO(seam): catalogLayoutIdentity is unexported in sql/driver.
	tok, _ := p.Layout.(*catalogLayoutIdentity)
	return tok
}

func (p *replicatedPointExecution) reset() {
	p.PointExecution.Reset(sqldriver.ReplicatedReadReuseResultBytes)
}

func (a *ReplicatedApply) bindPointExecutionChecked(ctx context.Context, relation replread.RelationID,
	key []byte, found bool, raw []byte, paths [][]byte, options query.ExecOptions, reader *ReplicatedReadSession,
	trustedPoint bool,
) error {
	if a == nil || a.database == nil || ctx == nil || reader == nil {
		return ErrReplicatedApplyClosed
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return err
	}
	// TODO(seam): Session/conn unexported fields (current, open, tx, exec, pointExecution, state) are not exposed.
	if reader.session.current != nil || reader.conn.open || reader.conn.tx != nil {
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
	layout, _, _, err := a.pointReadSessionLayoutCheckedLocked(relation, paths, key, found, raw, &reader.pointProof, trustedPoint)
	if err != nil {
		return err
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return err
	}
	if options.Workers == 0 {
		options.Workers = sqldriver.DriverQueryWorkers
	}
	p := &reader.pointExecution
	p.Bind(key, raw, found, reader.pointProof.base.UserTable, reader.pointProof.base.UserPrimaryKeys,
		layout.limits.MaxKeyBytes, a.database.layoutEpoch.Load().identityToken())
	reader.conn.setPointExecution(p)
	reader.conn.exec.Options = options
	sqldriver.AdoptConnClock(&reader.conn, options.Clock)
	reader.session.state = sqldriver.SessionIdle
	return nil
}

// TODO(seam): stmt, rows, pointMaterializationBudget, and stmt.pointExecution/conn.pointSource/pointDocs are unexported in sql/driver.
func queryPointExecution(s sqldriver.StmtHost, ctx context.Context, args []any, paths [][]byte, keys [][]byte) (*rows, error) {
	p := s.pointExecution()
	if !s.ReplicatedReadReuseEligible() || s.Query().Table() != p.Table {
		return nil, sqldriver.ErrReplicatedReadReuseUnsupported
	}
	found, err := p.ValidateCandidates(paths, keys, sqldriver.PrimaryPathsMatchStrings)
	if err != nil {
		return nil, err
	}
	source := query.FromSnapshot(store.Snapshot{})
	if found {
		if len(keys) <= 1 {
			if keys != nil {
				limit, err := sqldriver.DriverQueryMemory(s.conn.exec.Options)
				if err != nil {
					return nil, err
				}
				budget := pointMaterializationBudget{limit: limit}
				if err := budget.addBytes(len(p.Key), p.Raw); err != nil {
					return nil, err
				}
			}
			s.conn.pointSource.Bind(p.Raw)
			defer s.conn.pointSource.Bind(nil)
			source = query.FromValidatedRaw(&s.conn.pointSource)
		} else {
			s.conn.pointDocs.Reset()
			limit, err := sqldriver.DriverQueryMemory(s.conn.exec.Options)
			if err != nil {
				return nil, err
			}
			budget := pointMaterializationBudget{limit: limit}
			for _, key := range keys {
				if err := sqldriver.ContextCheckpoint(ctx); err != nil {
					return nil, err
				}
				if !bytes.Equal(key, p.Key) {
					continue
				}
				if err := budget.addBytes(len(key), p.Raw); err != nil {
					return nil, err
				}
				if _, err := s.conn.pointDocs.Append(p.Raw); err != nil {
					return nil, err
				}
			}
			source = query.FromSegment(&s.conn.pointDocs)
		}
	}
	cursor, err := s.Query().RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

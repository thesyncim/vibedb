//go:build !norepl

package driver

import (
	"bytes"
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// A warm point execution consumes the detached result directly. It has no
// transaction, table map, snapshot, or second storage-key lookup.
type replicatedPointExecution struct {
	replread.PointExecution
}

func (p *replicatedPointExecution) layoutToken() *catalogLayoutIdentity {
	tok, _ := p.Layout.(*catalogLayoutIdentity)
	return tok
}

func (p *replicatedPointExecution) reset() {
	p.PointExecution.Reset(replicatedReadReuseResultBytes)
}

func (a *ReplicatedApply) bindPointExecutionChecked(ctx context.Context, relation replication.RelationID,
	key []byte, found bool, raw []byte, paths [][]byte, options query.ExecOptions, reader *ReplicatedReadSession,
	trustedPoint bool,
) error {
	if a == nil || a.database == nil || ctx == nil || reader == nil {
		return ErrReplicatedApplyClosed
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if reader.session.current != nil || reader.conn.open || reader.conn.tx != nil {
		return ErrCursorOpen
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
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
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if options.Workers == 0 {
		options.Workers = driverQueryWorkers
	}
	p := &reader.pointExecution
	p.Bind(key, raw, found, reader.pointProof.base.UserTable, reader.pointProof.base.UserPrimaryKeys,
		layout.limits.MaxKeyBytes, a.database.layoutEpoch.Load().identityToken())
	reader.conn.setPointExecution(p)
	reader.conn.exec.Options = options
	reader.conn.adoptClock(options.Clock)
	reader.session.state = SessionIdle
	return nil
}

func (s *stmt) queryPointExecution(ctx context.Context, args []any, paths [][]byte, keys [][]byte) (*rows, error) {
	p := s.pointExecution()
	if !s.replicatedReadReuseEligible() || s.query.Table() != p.Table {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	found, err := p.ValidateCandidates(paths, keys, primaryPathsMatchStrings)
	if err != nil {
		return nil, err
	}
	source := query.FromSnapshot(store.Snapshot{})
	if found {
		if len(keys) <= 1 {
			if keys != nil {
				limit, err := driverQueryMemory(s.conn.exec.Options)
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
			limit, err := driverQueryMemory(s.conn.exec.Options)
			if err != nil {
				return nil, err
			}
			budget := pointMaterializationBudget{limit: limit}
			for _, key := range keys {
				if err := contextCheckpoint(ctx); err != nil {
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
	cursor, err := s.query.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

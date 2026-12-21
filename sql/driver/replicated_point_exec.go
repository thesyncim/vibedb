package driver

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A warm point execution consumes the detached result directly. It has no
// transaction, table map, snapshot, or second storage-key lookup.
type replicatedPointExecution struct {
	key, raw    []byte
	found       bool
	table       string
	paths       [distribution.KeyspaceWidth]string
	pathCount   uint8
	maxKeyBytes int
	layout      *catalogLayoutIdentity
}

func (p *replicatedPointExecution) reset() {
	key, raw := p.key, p.raw
	clear(key[:cap(key)])
	clear(raw[:cap(raw)])
	if cap(key)+cap(raw) > replicatedReadReuseResultBytes {
		key, raw = nil, nil
	}
	*p = replicatedPointExecution{key: key[:0], raw: raw[:0]}
}

func (a *ReplicatedApply) bindPointExecution(ctx context.Context, relation replication.RelationID,
	key []byte, found bool, raw []byte, paths [][]byte, options query.ExecOptions, reader *ReplicatedReadSession,
) error {
	return a.bindPointExecutionChecked(ctx, relation, key, found, raw, paths, options, reader, false)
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
	if err := a.checkLocked(); err != nil {
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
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
	p.key = append(p.key[:0], key...)
	p.raw = append(p.raw[:0], raw...)
	p.found, p.table = found, reader.pointProof.base.UserTable
	p.paths = [distribution.KeyspaceWidth]string{}
	p.pathCount = uint8(len(reader.pointProof.base.UserPrimaryKeys))
	copy(p.paths[:], reader.pointProof.base.UserPrimaryKeys)
	p.maxKeyBytes, p.layout = layout.limits.MaxKeyBytes, layoutIdentityToken(a.database.layoutEpoch.Load())
	reader.conn.pointRead = p
	reader.conn.exec.Options = options
	reader.conn.adoptClock(options.Clock)
	reader.session.state = SessionIdle
	return nil
}

func (s *stmt) queryPointExecution(ctx context.Context, args []any, paths [][]byte, keys [][]byte) (*rows, error) {
	p := s.conn.pointRead
	if !s.replicatedReadReuseEligible() || s.query.Table() != p.table {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	found := p.found
	if keys != nil {
		if !primaryPathsMatchStrings(paths, p.paths[:p.pathCount]) {
			return nil, errors.New("vibedb: candidate primary path does not match the live table")
		}
		for _, key := range keys {
			if len(key) == 0 || len(key) > p.maxKeyBytes {
				return nil, errors.New("vibedb: candidate primary key exceeds the live table bound")
			}
		}
		if len(keys) == 1 {
			found = found && bytes.Equal(keys[0], p.key)
		}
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
				if err := budget.addBytes(len(p.key), p.raw); err != nil {
					return nil, err
				}
			}
			s.conn.pointSource.Bind(p.raw)
			defer s.conn.pointSource.Bind(nil)
			source = query.FromValidatedRaw(&s.conn.pointSource)
		} else {
			// The RF3 point request has one key. Preserve the public lease's
			// multi-candidate semantics through the ordinary bounded materializer.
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
				if !bytes.Equal(key, p.key) {
					continue
				}
				if err := budget.addBytes(len(key), p.raw); err != nil {
					return nil, err
				}
				if _, err := s.conn.pointDocs.Append(p.raw); err != nil {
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

func primaryPathsMatchStrings(paths [][]byte, want []string) bool {
	if len(paths) == 0 || len(paths) != len(want) {
		return false
	}
	for i := range want {
		if !bytes.Equal(paths[i], byteview.Bytes(want[i])) {
			return false
		}
	}
	return true
}

func primaryPathsMatchTable(paths [][]byte, primaryKey string, primaryKeys []string) bool {
	if len(primaryKeys) > 1 {
		return primaryPathsMatchStrings(paths, primaryKeys)
	}
	return len(paths) == 1 && bytes.Equal(paths[0], byteview.Bytes(primaryKey))
}

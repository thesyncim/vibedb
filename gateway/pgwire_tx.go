package gateway

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// A statement borrows this workspace through its synchronous commit or
// rollback. Materialized query cursors have their own execution buffers.
func (s *postgresSession) beginStandaloneTx(ctx context.Context, opts driver.TxOptions) (*DistributedTxSession, error) {
	if s.autocommitTx == nil {
		s.autocommitTx = new(DistributedTxWorkspace)
	}
	s.applyWriteLimits(&opts)
	return s.backend.Executor.BeginDistributedTxInto(ctx, s.backend.DistributedTxn, opts, s.autocommitTx)
}

func (s *postgresSession) Begin(ctx context.Context, options driver.TxOptions) error {
	if s.state != driver.SessionIdle {
		return fmt.Errorf("%w: gateway transaction already active", driver.ErrTransactionActive)
	}
	if s.backend != nil && s.backend.DistributedTxn != nil {
		if s.explicitTx == nil {
			s.explicitTx = new(DistributedTxWorkspace)
		}
		s.applyWriteLimits(&options)
		dtx, err := s.backend.Executor.BeginDistributedTxInto(ctx, s.backend.DistributedTxn, options, s.explicitTx)
		if err != nil {
			return err
		}
		dtx.SetLockTimeout(s.lockTimeout)
		s.distTx = dtx
		s.beginTransactionClock()
		s.txReadOnly, s.txBeganReadOnly = options.ReadOnly, options.ReadOnly
		s.txWrites = s.txWrites[:0]
		s.savepoints = s.savepoints[:0]
		s.txDDL = nil
		s.ddlSavepoints = s.ddlSavepoints[:0]
		if err := s.beginTempTx(ctx, options); err != nil {
			_ = dtx.Rollback(ctx)
			s.distTx = nil
			return err
		}
		s.state = driver.SessionInTransaction
		return nil
	}
	if options.Isolation != driver.IsolationDefault && options.Isolation != driver.IsolationReadCommitted {
		return fmt.Errorf("%w: gateway RF3 PostgreSQL supports per-statement quorum reads, not repeatable-read or serializable snapshots", driver.ErrUnsupportedIsolation)
	}
	s.txReadOnly, s.txBeganReadOnly = options.ReadOnly, options.ReadOnly
	s.txWrites = s.txWrites[:0]
	s.savepoints = s.savepoints[:0]
	s.txDDL = nil
	s.ddlSavepoints = s.ddlSavepoints[:0]
	if err := s.beginTempTx(ctx, options); err != nil {
		return err
	}
	s.beginTransactionClock()
	s.state = driver.SessionInTransaction
	return nil
}

func (s *postgresSession) Commit(ctx context.Context) (err error) {
	s.portals.Reset()
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	txDDL := s.txDDL
	s.txDDL = nil
	s.ddlSavepoints = resetSavepointStack(s.ddlSavepoints)
	if s.distTx != nil {
		dtx := s.distTx
		s.distTx = nil
		failed := s.state == driver.SessionFailedTransaction
		s.txReadOnly = false
		s.txWrites = nil
		s.savepoints = resetSavepointStack(s.savepoints)
		s.state = driver.SessionIdle
		if failed {
			if authCtx, authErr := serviceauthz.WithAuthority(ctx, s.authority); authErr == nil {
				ctx = authCtx
			}
			_ = dtx.Rollback(ctx)
			s.rollbackTempTx(ctx)
			return driver.ErrTransactionFailed
		}
		stmtCtx, stmtErr := s.beginStatement(ctx)
		if stmtErr != nil {
			_ = dtx.Rollback(ctx)
			s.rollbackTempTx(ctx)
			return stmtErr
		}
		defer func() {
			err = s.statementError(err)
			s.endStatement()
		}()
		if txDDL != nil {
			err = s.commitTxDDL(stmtCtx, txDDL, dtx, nil)
			if err != nil {
				s.rollbackTempTx(ctx)
			} else {
				s.commitTempTx(ctx)
			}
			return err
		}
		_, err = dtx.Commit(stmtCtx)
		if err != nil {
			// Ensure an early ctx.Err() return from Commit cannot strand an
			// active transaction in InteractiveCoordinator.activeTxns.
			_ = dtx.Rollback(context.WithoutCancel(stmtCtx))
			s.rollbackTempTx(ctx)
			err = transactionCommitFailure(err)
		} else {
			s.commitTempTx(ctx)
		}
		return err
	}
	failed := s.state == driver.SessionFailedTransaction
	pending := s.txWrites
	s.txReadOnly = false
	s.txWrites = nil
	s.savepoints = resetSavepointStack(s.savepoints)
	s.state = driver.SessionIdle
	if failed {
		s.rollbackTempTx(ctx)
		return driver.ErrTransactionFailed
	}
	if txDDL == nil && len(pending) == 0 {
		s.commitTempTx(ctx)
		return nil
	}
	stmtCtx, stmtErr := s.beginStatement(ctx)
	if stmtErr != nil {
		s.rollbackTempTx(ctx)
		return stmtErr
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()
	if txDDL != nil {
		err = s.commitTxDDL(stmtCtx, txDDL, nil, pending)
		if err != nil {
			s.rollbackTempTx(ctx)
		} else {
			s.commitTempTx(ctx)
		}
		return err
	}
	// A block's buffered writes are sent at COMMIT, several requests for one
	// block, so no failure proves the block applied nothing: an unavailable
	// group here is an unknown outcome.
	if s.backend != nil && s.backend.WriteBatch != nil {
		_, err = s.backend.WriteBatch(stmtCtx, s.authority, pending)
		if err != nil {
			s.rollbackTempTx(ctx)
			return commitWriteFailure(stmtCtx, err)
		}
		s.commitTempTx(ctx)
		return nil
	}
	if s.backend != nil && s.backend.Write != nil {
		for _, q := range pending {
			if _, err = s.backend.Write(stmtCtx, s.authority, q); err != nil {
				s.rollbackTempTx(ctx)
				return commitWriteFailure(stmtCtx, err)
			}
		}
	}
	s.commitTempTx(ctx)
	return nil
}

func commitWriteFailure(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, durable.ErrCommitOutcomeUnknown) || errors.Is(err, ErrDurableSQLAborted) {
		return err
	}
	return postgresWriteFailure(ctx, err, false)
}

func (s *postgresSession) Rollback(ctx context.Context) error {
	s.portals.Reset()
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	s.txDDL = nil
	s.ddlSavepoints = resetSavepointStack(s.ddlSavepoints)
	if s.distTx != nil {
		dtx := s.distTx
		s.distTx = nil
		s.txReadOnly = false
		s.txWrites = nil
		s.savepoints = resetSavepointStack(s.savepoints)
		s.state = driver.SessionIdle
		// Rollback is local unless the transaction must release remote row
		// locks. The session owns this transaction until rollback completes.
		if dtx.txn.HasRowLocks() {
			if authCtx, authErr := serviceauthz.WithAuthority(ctx, s.authority); authErr == nil {
				ctx = authCtx
			}
		}
		s.rollbackTempTx(ctx)
		return dtx.Rollback(ctx)
	}
	s.txReadOnly = false
	s.txWrites = nil
	s.savepoints = resetSavepointStack(s.savepoints)
	s.state = driver.SessionIdle
	s.rollbackTempTx(ctx)
	return nil
}

// SetTransactionReadOnly changes the open transaction's access mode in place
// for SET TRANSACTION READ ONLY after a query or inside a savepoint, and for
// the return to read-write when that savepoint ends. Every layer that refuses
// writes moves together: the session, the distributed transaction, and the
// temporary-table session when one is open.
func (s *postgresSession) SetTransactionReadOnly(readOnly bool) error {
	if s.state != driver.SessionInTransaction {
		return driver.ErrNoTransaction
	}
	if !readOnly && s.txBeganReadOnly {
		return fmt.Errorf("%w: a transaction that began read-only cannot become read-write",
			driver.ErrReadOnlyTransaction)
	}
	if s.tempSession != nil && s.tempSession.State() == driver.SessionInTransaction {
		if err := s.tempSession.SetTransactionReadOnly(readOnly); err != nil {
			return err
		}
	}
	if s.distTx != nil {
		s.distTx.readOnly = readOnly
	}
	s.txReadOnly = readOnly
	return nil
}

func (s *postgresSession) Savepoint(ctx context.Context, name string) error {
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.state != driver.SessionInTransaction {
		return driver.ErrNoTransaction
	}
	if s.distTx != nil {
		if err := s.distTx.Savepoint(ctx, name); err != nil {
			return err
		}
		if err := s.savepointTempTx(ctx, name); err != nil {
			return err
		}
		s.ddlSavepoints = append(s.ddlSavepoints, sessionDDLSavepoint{
			portalMark: s.portals.Mark(),
			name:       name,
			state:      s.txDDL.clone(),
		})
		return nil
	}
	if len(s.savepoints) >= maxPostgresSavepoints {
		return driver.ErrTooManySavepoints
	}
	s.savepoints = append(s.savepoints, postgresSavepoint{
		name:       name,
		writeCount: len(s.txWrites),
	})
	if err := s.savepointTempTx(ctx, name); err != nil {
		s.savepoints = s.savepoints[:len(s.savepoints)-1]
		return err
	}
	s.ddlSavepoints = append(s.ddlSavepoints, sessionDDLSavepoint{
		portalMark: s.portals.Mark(),
		name:       name,
		state:      s.txDDL.clone(),
	})
	return nil
}

func (s *postgresSession) ReleaseSavepoint(ctx context.Context, name string) error {
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.state != driver.SessionInTransaction {
		return driver.ErrNoTransaction
	}
	if s.distTx != nil {
		if err := s.distTx.ReleaseSavepoint(ctx, name); err != nil {
			return err
		}
		s.releaseSavepointTempTx(ctx, name)
		for i := len(s.ddlSavepoints) - 1; i >= 0; i-- {
			if s.ddlSavepoints[i].name == name {
				s.ddlSavepoints = s.ddlSavepoints[:i]
				break
			}
		}
		return nil
	}
	for i := len(s.savepoints) - 1; i >= 0; i-- {
		if s.savepoints[i].name == name {
			s.savepoints = s.savepoints[:i]
			s.releaseSavepointTempTx(ctx, name)
			for j := len(s.ddlSavepoints) - 1; j >= 0; j-- {
				if s.ddlSavepoints[j].name == name {
					s.ddlSavepoints = s.ddlSavepoints[:j]
					break
				}
			}
			return nil
		}
	}
	return fmt.Errorf("%w: %q", driver.ErrSavepointNotFound, name)
}

func (s *postgresSession) RollbackTo(ctx context.Context, name string) error {
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state != driver.SessionInTransaction && s.state != driver.SessionFailedTransaction {
		return driver.ErrNoTransaction
	}
	restoreDDL := func() {
		for j := len(s.ddlSavepoints) - 1; j >= 0; j-- {
			if s.ddlSavepoints[j].name == name {
				s.portals.RollbackTo(s.ddlSavepoints[j].portalMark)
				s.txDDL = s.ddlSavepoints[j].state.clone()
				if s.txDDL != nil {
					s.txDDL.epoch++
				}
				s.ddlSavepoints = s.ddlSavepoints[:j+1]
				return
			}
		}
	}
	if s.distTx != nil {
		if err := s.distTx.RollbackTo(ctx, name); err != nil {
			return err
		}
		s.rollbackToTempTx(ctx, name)
		restoreDDL()
		s.state = driver.SessionInTransaction
		return nil
	}
	for i := len(s.savepoints) - 1; i >= 0; i-- {
		if s.savepoints[i].name == name {
			s.txWrites = s.txWrites[:s.savepoints[i].writeCount]
			s.savepoints = s.savepoints[:i+1]
			s.rollbackToTempTx(ctx, name)
			restoreDDL()
			s.state = driver.SessionInTransaction
			return nil
		}
	}
	return fmt.Errorf("%w: %q", driver.ErrSavepointNotFound, name)
}

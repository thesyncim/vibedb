//go:build !norepl

package driver

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	distributedTransactionStateFile       = replread.DistributedTransactionStateFile
	distributedTransactionMember          = replread.DistributedTransactionMember
	distributedTargetStateCodecSentinel   = replread.DistributedTargetStateCodecSentinel
	distributedTargetStateHeaderBytes     = replread.DistributedTargetStateHeaderBytes
	distributedTargetStateMaxBytes        = replread.DistributedTargetStateMaxBytes
	distributedTransactionStateKeyBytes   = replread.DistributedTransactionStateKeyBytes
	distributedTransactionStateBatchBytes = replread.DistributedTransactionStateBatch
)

var (
	ErrDistributedTransactionConflict = replread.ErrDistributedTransactionConflict
	errDistributedAlreadyApplied      = replread.ErrDistributedAlreadyApplied
	distributedTargetStateMagic       = replread.DistributedTargetStateMagic
)

type distributedTargetCommit struct {
	id           distributedtxn.ID
	revision     uint64
	rowsAffected int64
	document     []byte
	documentBuf  [distributedTargetStateMaxBytes]byte
}

func (t *tx) checkDistributedTargetLocked() error {
	commit := t.distributedTarget
	if commit == nil {
		return nil
	}
	rows, err := replread.CheckDistributedTarget(commit.id, commit.revision, t.conn.db.getDistributedTxnTable())
	if errors.Is(err, errDistributedAlreadyApplied) {
		commit.rowsAffected = rows
	}
	return err
}

func distributedTransactionStateOptions() durable.Options {
	return replread.DistributedTransactionStateOptions()
}

func validateDistributedTransactionStateTable(collection *durable.Table) error {
	return replread.ValidateDistributedTransactionStateTable(collection)
}

func (d *database) distributedTransactionStatePath() string {
	if d == nil {
		return ""
	}
	return replread.DistributedTransactionStatePath(d.dataDir, d.catalog.hasShardStore())
}

func (d *database) ensureDistributedTransactionStateLocked() error {
	if table := d.getDistributedTxnTable(); table != nil {
		return validateDistributedTransactionStateTable(table)
	}
	path := d.distributedTransactionStatePath()
	if path == "" {
		return errors.New("vibedb: distributed transactions require a direct shard store")
	}
	if _, err := os.Stat(path); err == nil {
		return errors.New("vibedb: distributed transaction state exists but was not recovered")
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := d.ensureDataDir(); err != nil {
		return err
	}
	file, err := createPublishableTableTemp(d.dataDir, ".distributed-transaction-state.tmp-")
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	options := distributedTransactionStateOptions()
	collection, err := durable.Create(file, options)
	if err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(tmpPath, path, file, collection, options)
	if err != nil {
		return fmt.Errorf("vibedb: publish distributed transaction state: %w", err)
	}
	if err := validateDistributedTransactionStateTable(collection); err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, path))
	}
	if err := d.txnLog.AdoptTable(collection); err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, path))
	}
	d.setDistributedTxnFile(file)
	d.setDistributedTxnTable(collection)
	return nil
}

func appendDistributedTargetState(dst []byte, revision uint64, rowsAffected int64) []byte {
	return replread.AppendDistributedTargetState(dst, revision, rowsAffected)
}

func openDistributedTargetState(src []byte) (revision uint64, rowsAffected int64, err error) {
	return replread.OpenDistributedTargetState(src)
}

// OpenDistributedTransactionJournal opens the shard-local transaction journal
// next to this catalog's owned table storage.
func (d *Database) OpenDistributedTransactionJournal() (*distributedtxn.Journal, error) {
	if d == nil || d.connector == nil {
		return nil, ErrDatabaseClosed
	}
	d.connector.mu.Lock()
	if d.connector.closed || d.connector.db == nil {
		d.connector.mu.Unlock()
		return nil, ErrDatabaseClosed
	}
	core := d.connector.db
	d.connector.mu.Unlock()

	core.mu.Lock()
	if core.closed {
		core.mu.Unlock()
		return nil, ErrDatabaseClosed
	}
	if err := core.ensureDistributedTransactionStateLocked(); err != nil {
		core.mu.Unlock()
		return nil, err
	}
	dataDir := core.dataDir
	core.mu.Unlock()
	return replread.OpenDistributedTransactionJournal(dataDir)
}

// DistributedTargetStatus reads the SQL-atomic target state by raw transaction ID.
func (d *Database) DistributedTargetStatus(id distributedtxn.ID) (revision uint64, rowsAffected int64, found bool, err error) {
	if d == nil || d.connector == nil {
		return 0, 0, false, ErrDatabaseClosed
	}
	d.connector.mu.Lock()
	if d.connector.closed || d.connector.db == nil {
		d.connector.mu.Unlock()
		return 0, 0, false, ErrDatabaseClosed
	}
	core := d.connector.db
	d.connector.mu.Unlock()
	core.mu.RLock()
	defer core.mu.RUnlock()
	distTable := core.getDistributedTxnTable()
	if core.closed || distTable == nil {
		return 0, 0, false, ErrDatabaseClosed
	}
	return replread.ReadDistributedTargetStatus(distTable, id)
}

// CommitDistributedTarget publishes the active SQL transaction and its
// APPLIED target state in one database transaction.
func (s *Session) CommitDistributedTarget(
	ctx context.Context,
	id distributedtxn.ID,
	expectedRevision uint64,
	rowsAffected int64,
) (int64, error) {
	if err := s.live(); err != nil {
		return 0, err
	}
	if s.current != nil {
		return 0, ErrCursorOpen
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return 0, ErrNoTransaction
	}
	meta, err := replread.NewDistributedTargetCommit(id, expectedRevision, rowsAffected)
	if err != nil {
		return 0, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.state = SessionFailedTransaction
		return 0, err
	}
	commit := &distributedTargetCommit{
		id:           meta.ID,
		revision:     meta.Revision,
		rowsAffected: meta.RowsAffected,
		documentBuf:  meta.DocumentBuf,
	}
	commit.document = commit.documentBuf[:len(meta.Document)]
	tx := s.conn.tx
	tx.distributedTarget = commit
	err = tx.Commit()
	s.state = SessionIdle
	if errors.Is(err, errDistributedAlreadyApplied) {
		return commit.rowsAffected, nil
	}
	if err != nil {
		return 0, err
	}
	return rowsAffected, nil
}

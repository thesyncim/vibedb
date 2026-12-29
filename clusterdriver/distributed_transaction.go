package clusterdriver

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
	id           replread.DistributedTxnID
	revision     uint64
	rowsAffected int64
	document     []byte
	documentBuf  [distributedTargetStateMaxBytes]byte
}

// TODO(seam): tx.distributedTarget and database.getDistributedTxnTable/setDistributedTxnTable/setDistributedTxnFile are unexported in sql/driver.
func checkDistributedTargetLocked(t sqldriver.TxHost, commit *distributedTargetCommit, table *durable.Table) error {
	if t == nil || commit == nil {
		return nil
	}
	rows, err := replread.CheckDistributedTarget(commit.id, commit.revision, table)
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

func distributedTransactionStatePath(d sqldriver.DriverHost) string {
	if d == nil {
		return ""
	}
	return replread.DistributedTransactionStatePath(d.DataDir(), d.Catalog().HasShardStore())
}

func ensureDistributedTransactionStateLocked(d sqldriver.DriverStoreOps) error {
	if table := d.DistributedTxnTable(); table != nil {
		return validateDistributedTransactionStateTable(table)
	}
	path := distributedTransactionStatePath(d)
	if path == "" {
		return errors.New("vibedb: distributed transactions require a direct shard store")
	}
	if _, err := os.Stat(path); err == nil {
		return errors.New("vibedb: distributed transaction state exists but was not recovered")
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := d.EnsureDataDir(); err != nil {
		return err
	}
	file, err := sqldriver.CreatePublishableTableTemp(d.DataDir(), ".distributed-transaction-state.tmp-")
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	options := distributedTransactionStateOptions()
	collection, err := durable.Create(file, options)
	if err != nil {
		return errors.Join(err, d.DiscardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.PublishTableStorageLocked(tmpPath, path, file, collection, options)
	if err != nil {
		return fmt.Errorf("vibedb: publish distributed transaction state: %w", err)
	}
	if err := validateDistributedTransactionStateTable(collection); err != nil {
		return errors.Join(err, d.DiscardUnpublishedStorageLocked(collection, file, path))
	}
	if err := d.TxnLog().AdoptTable(collection); err != nil {
		return errors.Join(err, d.DiscardUnpublishedStorageLocked(collection, file, path))
	}
	d.SetDistributedTxnFile(file)
	d.SetDistributedTxnTable(collection)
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
func OpenDistributedTransactionJournal(d *sqldriver.Database) (*replread.DistributedTxnJournal, error) {
	if d == nil {
		return nil, sqldriver.ErrDatabaseClosed
	}
	connector := d.ConnectorHost()
	if connector == nil {
		return nil, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	if connector.Closed() || connector.Driver() == nil {
		connector.Unlock()
		return nil, sqldriver.ErrDatabaseClosed
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	connector.Unlock()
	if !ok {
		return nil, sqldriver.ErrDatabaseClosed
	}

	core.Lock()
	if core.Closed() {
		core.Unlock()
		return nil, sqldriver.ErrDatabaseClosed
	}
	if err := ensureDistributedTransactionStateLocked(core); err != nil {
		core.Unlock()
		return nil, err
	}
	dataDir := core.DataDir()
	core.Unlock()
	return replread.OpenDistributedTransactionJournal(dataDir)
}

// DistributedTargetStatus reads the SQL-atomic target state by raw transaction ID.
func DistributedTargetStatus(d *sqldriver.Database, id replread.DistributedTxnID) (revision uint64, rowsAffected int64, found bool, err error) {
	if d == nil {
		return 0, 0, false, sqldriver.ErrDatabaseClosed
	}
	connector := d.ConnectorHost()
	if connector == nil {
		return 0, 0, false, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	if connector.Closed() || connector.Driver() == nil {
		connector.Unlock()
		return 0, 0, false, sqldriver.ErrDatabaseClosed
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	connector.Unlock()
	if !ok {
		return 0, 0, false, sqldriver.ErrDatabaseClosed
	}
	core.RLock()
	defer core.RUnlock()
	distTable := core.DistributedTxnTable()
	if core.Closed() || distTable == nil {
		return 0, 0, false, sqldriver.ErrDatabaseClosed
	}
	return replread.ReadDistributedTargetStatus(distTable, id)
}

// CommitDistributedTarget publishes the active SQL transaction and its
// APPLIED target state in one database transaction.
func CommitDistributedTarget(
	s *sqldriver.Session,
	ctx context.Context,
	id replread.DistributedTxnID,
	expectedRevision uint64,
	rowsAffected int64,
) (int64, error) {
	return sqldriver.RunDistributedTargetCommit(s, ctx, func() (*sqldriver.DistributedTargetCommit, int64, error) {
		meta, err := replread.NewDistributedTargetCommit(id, expectedRevision, rowsAffected)
		if err != nil {
			return nil, 0, err
		}
		return sqldriver.NewDistributedTargetCommit(
			meta.ID, meta.Revision, meta.RowsAffected, meta.Document,
		), rowsAffected, nil
	}, errDistributedAlreadyApplied)
}

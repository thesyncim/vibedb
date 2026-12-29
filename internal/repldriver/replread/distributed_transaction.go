package replread

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/store/durable"
)

// DistributedTargetCommit stores the staged atomic participant record for one commit.
type DistributedTargetCommit struct {
	ID           distributedtxn.ID
	Revision     uint64
	RowsAffected int64
	Document     []byte
	DocumentBuf  [DistributedTargetStateMaxBytes]byte
}

// NewDistributedTargetCommit validates and encodes an atomic participant apply record.
func NewDistributedTargetCommit(
	id distributedtxn.ID,
	expectedRevision uint64,
	rowsAffected int64,
) (*DistributedTargetCommit, error) {
	if id.IsZero() || expectedRevision == 0 || expectedRevision == math.MaxUint64 || rowsAffected < 0 {
		return nil, ErrDistributedTransactionConflict
	}
	commit := &DistributedTargetCommit{
		ID:           id,
		Revision:     expectedRevision + 1,
		RowsAffected: rowsAffected,
	}
	commit.Document = AppendDistributedTargetState(
		commit.DocumentBuf[:0], commit.Revision, rowsAffected,
	)
	return commit, nil
}

// CheckDistributedTarget verifies whether (id, expectedRev) was already applied
// or conflicts with the durable distributed transaction state table.
func CheckDistributedTarget(id distributedtxn.ID, expectedRev uint64, collection *durable.Table) (rowsAffected int64, err error) {
	if collection == nil {
		return 0, errors.New("vibedb: distributed transaction state table is not open")
	}
	var rawBuf [DistributedTargetStateMaxBytes]byte
	raw, found, err := collection.AppendRaw(rawBuf[:0], id[:])
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, nil
	}
	revision, rows, err := OpenDistributedTargetState(raw)
	if err != nil || revision != expectedRev {
		return 0, ErrDistributedTransactionConflict
	}
	return rows, ErrDistributedAlreadyApplied
}

// DistributedTransactionStateOptions returns the canonical durable profile for
// the distributed transaction participant state table.
func DistributedTransactionStateOptions() durable.Options {
	return durable.Options{
		Durability:        durable.DurabilitySync,
		OpaqueValues:      true,
		MaxKeyBytes:       DistributedTransactionStateKeyBytes,
		InlineValueBytes:  DistributedTargetStateMaxBytes,
		MaxDocumentBytes:  DistributedTargetStateMaxBytes,
		MaxBatchDocuments: 1,
		MaxBatchBytes:     DistributedTransactionStateBatch,
	}
}

// ValidateDistributedTransactionStateTable checks that collection matches the
// exact distributed transaction state table profile.
func ValidateDistributedTransactionStateTable(collection *durable.Table) error {
	if collection == nil || !collection.HasOpaqueValues() ||
		collection.HasSchema() || collection.HasIndexes() || collection.HasTinIndexes() ||
		!collection.HasSynchronousDurability() || !collection.SupportsUpdate() ||
		collection.MaxKeyBytes() != DistributedTransactionStateKeyBytes ||
		collection.MaxDocumentBytes() != DistributedTargetStateMaxBytes ||
		collection.MaxBatchDocuments() != 1 ||
		collection.MaxBatchBytes() != DistributedTransactionStateBatch {
		return errors.New("vibedb: distributed transaction state table profile mismatch")
	}
	return nil
}

// DistributedTransactionStatePath returns the state table path for a direct shard store.
func DistributedTransactionStatePath(dataDir string, hasShardStore bool) string {
	if !hasShardStore {
		return ""
	}
	return filepath.Join(dataDir, DistributedTransactionStateFile)
}

// AppendDistributedTargetState encodes a canonical target-applied record.
func AppendDistributedTargetState(dst []byte, revision uint64, rowsAffected int64) []byte {
	dst = append(dst, DistributedTargetStateMagic[:]...)
	dst = append(dst,
		DistributedTargetStateCodecSentinel,
		byte(distributedtxn.TargetApplied),
		0, 0,
	)
	dst = binary.AppendUvarint(dst, revision)
	return binary.AppendUvarint(dst, uint64(rowsAffected))
}

// OpenDistributedTargetState validates and decodes a canonical target-applied record.
func OpenDistributedTargetState(src []byte) (revision uint64, rowsAffected int64, err error) {
	if len(src) < DistributedTargetStateHeaderBytes+2 ||
		len(src) > DistributedTargetStateMaxBytes ||
		src[0] != DistributedTargetStateMagic[0] ||
		src[1] != DistributedTargetStateMagic[1] ||
		src[2] != DistributedTargetStateMagic[2] ||
		src[3] != DistributedTargetStateMagic[3] ||
		src[4] != DistributedTargetStateCodecSentinel ||
		src[5] != byte(distributedtxn.TargetApplied) ||
		src[6] != 0 || src[7] != 0 {
		return 0, 0, ErrDistributedTransactionConflict
	}
	revision, n := binary.Uvarint(src[DistributedTargetStateHeaderBytes:])
	if n <= 0 || revision == 0 || n != distributedTargetUvarintBytes(revision) {
		return 0, 0, ErrDistributedTransactionConflict
	}
	position := DistributedTargetStateHeaderBytes + n
	rows, n := binary.Uvarint(src[position:])
	if n <= 0 || rows > math.MaxInt64 || n != distributedTargetUvarintBytes(rows) {
		return 0, 0, ErrDistributedTransactionConflict
	}
	if position+n != len(src) {
		return 0, 0, ErrDistributedTransactionConflict
	}
	return revision, int64(rows), nil
}

func distributedTargetUvarintBytes(value uint64) int {
	return max(1, (bits.Len64(value)+6)/7)
}

// OpenDistributedTransactionJournal opens the shard-local transaction journal
// file next to owned table storage.
func OpenDistributedTransactionJournal(dataDir string) (*distributedtxn.Journal, error) {
	path := filepath.Join(dataDir, "distributed-transactions.vtj")
	journal, err := distributedtxn.OpenJournal(path)
	if err != nil {
		return nil, errors.Join(errors.New("vibedb: open distributed transaction journal"), err)
	}
	return journal, nil
}

// ReadDistributedTargetStatus reads and decodes the SQL-atomic target state by raw ID.
func ReadDistributedTargetStatus(distTable *durable.Table, id distributedtxn.ID) (revision uint64, rowsAffected int64, found bool, err error) {
	var rawBuf [DistributedTargetStateMaxBytes]byte
	raw, found, err := distTable.AppendRaw(rawBuf[:0], id[:])
	if err != nil || !found {
		return 0, 0, found, err
	}
	revision, rowsAffected, err = OpenDistributedTargetState(raw)
	return revision, rowsAffected, true, err
}

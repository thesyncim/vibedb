package snapshottransfer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	bootstrapJournalPrefixBytes = 328
	bootstrapJournalBaseBytes   = bootstrapJournalPrefixBytes + 144 + 4
	MaxBootstrapJournalBytes    = bootstrapJournalBaseBytes + 2*replication.MaxIdentityBytes
	AbsoluteMaxBootstrapRecords = 4096
)

var bootstrapJournalMagic = [8]byte{'V', 'B', 'B', 'J', 'R', 'N', 0, 0}

// BootstrapFileJournal retains one atomically replaceable file per operation.
// Bootstrap is an infrequent topology transition, so avoiding an append log
// also avoids a separate compaction/recovery protocol and bounds live space by
// MaxRecords * MaxBootstrapJournalBytes.
type BootstrapFileJournal struct {
	*fileJournal[BootstrapRecord]
}

// OpenBootstrapFileJournal opens or creates a single-writer durable journal.
// Recovery rejects noncanonical, duplicate, symlinked, or excess records.
func OpenBootstrapFileJournal(path string, maxRecords int) (*BootstrapFileJournal, error) {
	j, err := openFileJournal(path, maxRecords, journalConfig[BootstrapRecord]{
		prefix: 'b', minBytes: bootstrapJournalPrefixBytes, maxBytes: MaxBootstrapJournalBytes,
		maxLimit: AbsoluteMaxBootstrapRecords, invalidErr: ErrBootstrapControl,
		missingErr: ErrBootstrapMissing, conflictErr: ErrBootstrapConflict, outcomeErr: ErrBootstrapOutcomeUnknown,
		operation: func(r BootstrapRecord) [32]byte { return r.Request.Operation },
		valid:     validBootstrapRecord,
		revision:  func(r BootstrapRecord) uint64 { return r.Revision },
		append:    appendBootstrapJournalRecord,
		open:      openBootstrapJournalRecord,
	})
	if err != nil {
		return nil, err
	}
	return &BootstrapFileJournal{fileJournal: j}, nil
}

// Close releases the journal lock and directory handle.
func (journal *BootstrapFileJournal) Close() error {
	if journal == nil || journal.fileJournal == nil {
		return nil
	}
	return journal.fileJournal.Close()
}

func (journal *BootstrapFileJournal) ReadBootstrap(ctx context.Context, operation [32]byte) (BootstrapRecord, error) {
	if journal == nil || journal.fileJournal == nil {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	return journal.read(ctx, operation)
}

func (journal *BootstrapFileJournal) PublishBootstrap(ctx context.Context, expected uint64, record BootstrapRecord) error {
	if journal == nil || journal.fileJournal == nil {
		return ErrBootstrapControl
	}
	return journal.publish(ctx, expected, record)
}

func bootstrapJournalRecordName(operation [32]byte) string {
	return journalRecordName('b', operation)
}

func appendBootstrapJournalRecord(dst []byte, record BootstrapRecord) ([]byte, error) {
	if !validBootstrapRecord(record) {
		return dst, ErrBootstrapControl
	}
	identityBytes := 0
	if record.State == BootstrapComplete {
		identityBytes = 144 + 4 + len(record.Identity.Distribution) + len(record.Identity.Shard)
	}
	length := bootstrapJournalPrefixBytes + identityBytes
	start := len(dst)
	dst = append(dst, make([]byte, length)...)
	b := dst[start:]
	copy(b[:8], bootstrapJournalMagic[:])
	b[8] = byte(record.State)
	binary.BigEndian.PutUint64(b[16:24], record.Revision)
	request, err := AppendBootstrapRequest(b[24:24], record.Request)
	if err != nil || len(request) != BootstrapRequestBytes {
		return dst[:start], errors.Join(ErrBootstrapControl, err)
	}
	if record.State == BootstrapComplete {
		appendLenPrefixedRuntimeIdentity(b[bootstrapJournalPrefixBytes:], record.Identity)
	}
	return dst, nil
}

func openBootstrapJournalRecord(raw []byte) (BootstrapRecord, error) {
	if len(raw) < bootstrapJournalPrefixBytes || len(raw) > MaxBootstrapJournalBytes ||
		!bytes.Equal(raw[:8], bootstrapJournalMagic[:]) || !allZero(raw[9:16]) {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	state := BootstrapState(raw[8])
	request, err := OpenBootstrapRequest(raw[24:bootstrapJournalPrefixBytes])
	if err != nil {
		return BootstrapRecord{}, err
	}
	record := BootstrapRecord{
		Request: request, Revision: binary.BigEndian.Uint64(raw[16:24]), State: state,
	}
	if state == BootstrapRunning {
		if len(raw) != bootstrapJournalPrefixBytes || !validBootstrapRecord(record) {
			return BootstrapRecord{}, ErrBootstrapControl
		}
		return record, nil
	}
	if state != BootstrapComplete {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	identity, err := openLenPrefixedRuntimeIdentity(raw[bootstrapJournalPrefixBytes:], ErrBootstrapControl)
	if err != nil {
		return BootstrapRecord{}, err
	}
	record.Identity = identity
	if !validBootstrapRecord(record) {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	return record, nil
}

var _ BootstrapJournal = (*BootstrapFileJournal)(nil)

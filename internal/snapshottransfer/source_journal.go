package snapshottransfer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/thesyncim/vibekit/crc32c"
)

const (
	sourceJournalHeaderBytes   = 32
	sourceJournalChecksumBytes = 4
	MaxSourceJournalBytes      = sourceJournalHeaderBytes + SourceControlRequestBytes + DescriptorBytes + sourceJournalChecksumBytes
	AbsoluteMaxSourceRecords   = 4096
)

var sourceJournalMagic = [8]byte{'V', 'B', 'S', 'J', 'R', 'N', 0, 0}
var sourceJournalCRC = crc32c.Table

// SourceFileJournal retains one atomically replaceable, checksummed record per
// snapshot export operation. Records are never evicted automatically: losing a
// completed identity could make a retried replica move export a different
// snapshot. Live space is bounded by maxRecords * MaxSourceJournalBytes.
type SourceFileJournal struct {
	*fileJournal[SourceControlRecord]
}

// OpenSourceFileJournal opens or creates a single-writer durable source-export
// journal. Recovery fails closed on unknown entries, symlinks, corruption,
// noncanonical records, and retention-bound reductions.
func OpenSourceFileJournal(path string, maxRecords int) (*SourceFileJournal, error) {
	j, err := openFileJournal(path, maxRecords, journalConfig[SourceControlRecord]{
		prefix:   's',
		minBytes: sourceJournalHeaderBytes + SourceControlRequestBytes + sourceJournalChecksumBytes,
		maxBytes: MaxSourceJournalBytes, maxLimit: AbsoluteMaxSourceRecords,
		invalidErr: ErrSourceControl, missingErr: ErrSourceMissing,
		conflictErr: ErrSourceConflict, outcomeErr: ErrSourceOutcomeUnknown,
		operation:       func(r SourceControlRecord) [32]byte { return r.Request.Operation },
		valid:           validSourceControlRecord,
		revision:        func(r SourceControlRecord) uint64 { return r.Revision },
		checkTransition: validSourceJournalStep,
		append:          appendSourceJournalRecord,
		open:            openSourceJournalRecord,
	})
	if err != nil {
		return nil, err
	}
	return &SourceFileJournal{fileJournal: j}, nil
}

func (journal *SourceFileJournal) ReadSourceExport(ctx context.Context, operation [32]byte) (SourceControlRecord, error) {
	if journal == nil || journal.fileJournal == nil {
		return SourceControlRecord{}, ErrSourceControl
	}
	return journal.read(ctx, operation)
}

func (journal *SourceFileJournal) PublishSourceExport(ctx context.Context, expected uint64, record SourceControlRecord) error {
	if journal == nil || journal.fileJournal == nil {
		return ErrSourceControl
	}
	return journal.publish(ctx, expected, record)
}

func validSourceJournalStep(found bool, current, next SourceControlRecord) bool {
	if !found {
		return next.State == SourceControlRunning && next.Revision == 1
	}
	if current.Revision == ^uint64(0) || next.Revision != current.Revision+1 || current.Request != next.Request {
		return false
	}
	return current.State == SourceControlRunning && next.State == SourceControlComplete ||
		// The collector may tombstone a Running export only after validating an
		// exact replicated abandonment witness and deleting through Repository.
		current.State == SourceControlRunning && next.State == SourceControlReleased ||
		current.State == SourceControlComplete && next.State == SourceControlReleased
}

func appendSourceJournalRecord(dst []byte, record SourceControlRecord) ([]byte, error) {
	if !validSourceControlRecord(record) {
		return dst, ErrSourceControl
	}
	start := len(dst)
	dst = append(dst, make([]byte, sourceJournalHeaderBytes)...)
	out := dst[start:]
	copy(out[:8], sourceJournalMagic[:])
	out[8] = byte(record.State)
	binary.BigEndian.PutUint64(out[16:24], record.Revision)
	payloadStart := len(dst)
	var err error
	dst, err = AppendSourceControlRequest(dst, record.Request)
	if err != nil {
		return dst[:start], err
	}
	if record.State == SourceControlComplete || record.State == SourceControlReleased {
		dst, err = AppendDescriptor(dst, record.Descriptor)
		if err != nil {
			return dst[:start], err
		}
	}
	binary.BigEndian.PutUint32(dst[start+24:start+28], uint32(len(dst)-payloadStart))
	return binary.BigEndian.AppendUint32(dst, crc32.Checksum(dst[start:], sourceJournalCRC)), nil
}

func openSourceJournalRecord(raw []byte) (SourceControlRecord, error) {
	minimum := sourceJournalHeaderBytes + SourceControlRequestBytes + sourceJournalChecksumBytes
	if len(raw) < minimum || len(raw) > MaxSourceJournalBytes ||
		!bytes.Equal(raw[:8], sourceJournalMagic[:]) || !allZero(raw[9:16]) || !allZero(raw[28:32]) {
		return SourceControlRecord{}, ErrSourceControl
	}
	body := raw[:len(raw)-sourceJournalChecksumBytes]
	if binary.BigEndian.Uint32(raw[len(body):]) != crc32.Checksum(body, sourceJournalCRC) {
		return SourceControlRecord{}, ErrSourceControl
	}
	payloadBytes := int(binary.BigEndian.Uint32(raw[24:28]))
	if payloadBytes != len(raw)-sourceJournalHeaderBytes-sourceJournalChecksumBytes ||
		(payloadBytes != SourceControlRequestBytes && payloadBytes != SourceControlRequestBytes+DescriptorBytes) {
		return SourceControlRecord{}, ErrSourceControl
	}
	request, err := OpenSourceControlRequest(raw[sourceJournalHeaderBytes : sourceJournalHeaderBytes+SourceControlRequestBytes])
	if err != nil {
		return SourceControlRecord{}, err
	}
	record := SourceControlRecord{
		Request: request, Revision: binary.BigEndian.Uint64(raw[16:24]), State: SourceControlState(raw[8]),
	}
	if payloadBytes == SourceControlRequestBytes+DescriptorBytes {
		record.Descriptor, err = OpenDescriptor(body[sourceJournalHeaderBytes+SourceControlRequestBytes:])
		if err != nil {
			return SourceControlRecord{}, err
		}
	}
	if !validSourceControlRecord(record) {
		return SourceControlRecord{}, ErrSourceControl
	}
	var storage [MaxSourceJournalBytes]byte
	canonical, err := appendSourceJournalRecord(storage[:0], record)
	if err != nil || !bytes.Equal(canonical, raw) {
		return SourceControlRecord{}, errors.Join(ErrSourceControl, err)
	}
	return record, nil
}

func sourceJournalName(operation [32]byte) string {
	return journalRecordName('s', operation)
}

var _ SourceControlJournal = (*SourceFileJournal)(nil)

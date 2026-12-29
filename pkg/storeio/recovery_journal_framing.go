package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/thesyncim/vibecodec/vjw1"
)

const (
	RecoveryJournalHeaderSize                   = vjw1.JournalHeaderSize
	recoveryJournalHeaderSlots                  = vjw1.JournalHeaderSlots
	recoveryJournalRegionStart                  = vjw1.JournalRegionStart
	RecoveryJournalRecordPrefixSize             = vjw1.RecordPrefixSize
	RecoveryJournalRecordTrailerSize            = vjw1.RecordTrailerSize
	RecoveryJournalMinSectorSize                = vjw1.MinSectorSize
	RecoveryJournalPackedAlignment              = vjw1.PackedAlignment
	RecoveryJournalMaxCapacityBytes             = vjw1.MaxCapacityBytes
	ReplicaJournalMaxBytes                      = vjw1.ReplicaJournalMaxBytes
	RecoveryJournalFormat                       = vjw1.JournalFormat
	recoveryJournalMagic                        = vjw1.JournalMagic
	recoveryRecordMagic                         = vjw1.RecordMagic
	RecoveryJournalAdaptiveInitialCapacityBytes = vjw1.AdaptiveInitialCapacityBytes
	recoveryJournalAdaptiveGrowthFactor         = vjw1.AdaptiveGrowthFactor

	recoveryJournalFlagSealedCapacity   = vjw1.JournalFlagSealedCapacity
	recoveryJournalFlagPortableCapacity = vjw1.JournalFlagPortableCapacity
	recoveryJournalFlagAdaptiveCapacity = vjw1.JournalFlagAdaptiveCapacity
	recoveryJournalFlagImageProof       = vjw1.JournalFlagImageProof
	recoveryJournalFlagExtendedImage    = vjw1.JournalFlagExtendedImage

	recoveryRecordKindPut              = vjw1.RecordKindPut
	recoveryRecordKindDelete           = vjw1.RecordKindDelete
	recoveryRecordKindBatch            = vjw1.RecordKindBatch
	recoveryRecordKindConditionalBatch = vjw1.RecordKindConditionalBatch
	recoveryRecordKindDeltaBatch       = vjw1.RecordKindDeltaBatch
	recoveryRecordKindStampedPut       = vjw1.RecordKindStampedPut
	recoveryRecordKindFieldDelta       = vjw1.RecordKindFieldDelta

	RecoveryRecordKindPut              = vjw1.RecordKindPut
	RecoveryRecordKindDelete           = vjw1.RecordKindDelete
	RecoveryRecordKindBatch            = vjw1.RecordKindBatch
	RecoveryRecordKindConditionalBatch = vjw1.RecordKindConditionalBatch
	RecoveryRecordKindDeltaBatch       = vjw1.RecordKindDeltaBatch
	RecoveryRecordKindStampedPut       = vjw1.RecordKindStampedPut
	RecoveryRecordKindFieldDelta       = vjw1.RecordKindFieldDelta
	RecoveryFieldDeltaOpAddInt64       = vjw1.FieldDeltaOpAddInt64
	RecoveryFieldDeltaOpSetInt64       = vjw1.FieldDeltaOpSetInt64
	RecoveryStampBytes                 = vjw1.StampBytes

	RecoveryBatchEntryHeaderSize  = vjw1.BatchEntryHeaderSize
	RecoveryConditionalHeaderSize = vjw1.ConditionalHeaderSize
)

// RecoveryRecordPaddedSize returns the on-disk byte cost of one record whose key
// and value have the given lengths, padded to the sector granule.
func RecoveryRecordPaddedSize(sectorSize uint32, keyLen, valueLen int) int {
	return vjw1.RecordPaddedSize(sectorSize, keyLen, valueLen)
}

var (
	ErrRecoveryJournalCorrupt         = errors.New("vibedb: corrupt recovery journal header")
	ErrRecoveryJournalIdentity        = errors.New("vibedb: recovery journal identity mismatch")
	ErrRecoveryJournalGeometry        = errors.New("vibedb: recovery journal geometry mismatch")
	ErrRecoveryJournalEpoch           = errors.New("vibedb: recovery journal is ahead of the store root")
	ErrRecoveryJournalMissing         = errors.New("vibedb: referenced recovery journal is missing")
	ErrRecoveryJournalFull            = errors.New("vibedb: recovery journal is full")
	ErrRecoveryJournalRecord          = errors.New("vibedb: invalid recovery journal record")
	errRecoveryJournalTruncatableTail = errors.New("vibedb: truncatable recovery journal tail")
)

var errRecoveryTailMagic = recoveryJournalTailError("magic")

func recoveryJournalTailError(reason string) error {
	return fmt.Errorf(
		"%w: %w: %s",
		ErrRecoveryJournalRecord, errRecoveryJournalTruncatableTail, reason,
	)
}

func recoveryJournalSemanticError(reason string) error {
	return fmt.Errorf("%w: semantic: %s", ErrRecoveryJournalRecord, reason)
}

func mapVJW1Err(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, vjw1.ErrTruncatableTail):
		return errors.Join(ErrRecoveryJournalRecord, errRecoveryJournalTruncatableTail, err)
	case errors.Is(err, vjw1.ErrRecordInvalid):
		return errors.Join(ErrRecoveryJournalRecord, err)
	case errors.Is(err, vjw1.ErrJournalCorrupt):
		return errors.Join(ErrRecoveryJournalCorrupt, err)
	case errors.Is(err, vjw1.ErrInvalidWrite):
		return errors.Join(ErrInvalidWrite, err)
	default:
		return err
	}
}

type (
	// RecoveryConditionalHeader is the prepare binding carried by one
	// RecoveryRecordKindConditionalBatch record.
	RecoveryConditionalHeader = vjw1.ConditionalHeader
	// RecoveryRecord is one decoded redo record.
	RecoveryRecord = vjw1.Record
	// RecoveryBatchEntry is one entry inside an atomic, conditional, or delta batch.
	RecoveryBatchEntry = vjw1.Entry
)

func writeFullAtPos(writeAt func([]byte, int64) (int, error), p []byte, off int64) error {
	n, err := writeAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}

func crc32cTrailerValidAt(src []byte, bodyEnd uint64) bool {
	return vjw1.CRC32CTrailerValidAt(src, bodyEnd)
}

func writeCRC32CTrailer(dst []byte, bodyEnd int) uint32 {
	return vjw1.WriteCRC32CTrailer(dst, bodyEnd)
}

func sectorHeaderAuthenticated(src []byte, size int) bool {
	return vjw1.SectorHeaderAuthenticated(src, size)
}

func selectAlternatingHeader[H comparable](
	file *os.File, size int,
	decode func([]byte) (H, error),
	count func(H) uint64,
	corruptErr, noneErr error,
) (H, int, error) {
	var buf [RecoveryJournalHeaderSize]byte
	if size > len(buf) {
		panic("storeio: header slot exceeds buffer")
	}
	selected := -1
	var best H
	for slot := 0; slot < 2; slot++ {
		if _, err := readFullAt(file, buf[:size], int64(slot*size)); err != nil {
			return best, -1, err
		}
		h, err := decode(buf[:size])
		if err != nil {
			if sectorHeaderAuthenticated(buf[:size], size) {
				return best, -1, fmt.Errorf("%w: authenticated invalid header slot %d: %v", corruptErr, slot, err)
			}
			continue
		}
		if selected >= 0 && count(h) == count(best) && h != best {
			return best, -1, fmt.Errorf("%w: conflicting equal-count header slots", corruptErr)
		}
		if selected < 0 || count(h) > count(best) {
			selected, best = slot, h
		}
	}
	if selected < 0 {
		return best, -1, noneErr
	}
	return best, selected, nil
}

func allocateSealedTargetFile(file *os.File, total int64, portable bool, label string) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != 0 {
		return fmt.Errorf("%w: sealed %s create requires an empty regular file", ErrSealedCapacityMismatch, label)
	}
	if err := allocateSealedFile(file, total, portable); err != nil {
		return fmt.Errorf("%w: allocate sealed %s: %w", ErrSealedCapacityMismatch, label, err)
	}
	return nil
}

func verifySealedRegularFile(file *os.File, total int64, reprove bool, label string) error {
	if err := requireExactRegularFileSize(file, total); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrSealedCapacityMismatch, label, err)
	}
	if reprove {
		return reproveSealedAllocation(file, total, label)
	}
	return nil
}

func recoveryRecordPadded(sectorSize uint32, keyLen, valueLen int) int {
	return vjw1.RecordPaddedSize(sectorSize, keyLen, valueLen)
}

func checkedRecoveryPadRaw(sectorSize uint32, raw uint64) (int, bool) {
	return vjw1.CheckedPadRaw(sectorSize, raw)
}

func checkedRecoveryRecordPadded(sectorSize uint32, keyLen, valueLen int) (int, bool) {
	return vjw1.CheckedRecordPadded(sectorSize, keyLen, valueLen)
}

func AppendRecoveryStampedValue(dst []byte, stamp RowStamp, value []byte) ([]byte, error) {
	out, err := vjw1.AppendStampedValue(dst, vjw1.RowStamp{Wall: stamp.Wall, Logical: stamp.Logical}, value)
	return out, mapVJW1Err(err)
}

func decodeRecoveryStampedValue(raw []byte) (RowStamp, []byte, bool) {
	s, v, ok := vjw1.DecodeStampedValue(raw)
	if !ok {
		return RowStamp{}, nil, false
	}
	return RowStamp{Wall: s.Wall, Logical: s.Logical}, v, true
}

func AppendRecoveryFieldDeltaValue(dst []byte, op uint8, operand int64, fieldKey []byte) ([]byte, error) {
	out, err := vjw1.AppendFieldDeltaValue(dst, op, operand, fieldKey)
	return out, mapVJW1Err(err)
}

func DecodeRecoveryFieldDeltaValue(raw []byte) (op uint8, operand int64, fieldKey []byte, ok bool) {
	return vjw1.DecodeFieldDeltaValue(raw)
}

func rjCorrupt(reason string) error {
	return fmt.Errorf("%w: %s", ErrRecoveryJournalCorrupt, reason)
}

func validateRecoveryJournalHeader(h RecoveryJournalHeader) error {
	return mapVJW1Err(vjw1.ValidateJournalHeader(vjw1.JournalHeader(h)))
}

func validateRecoveryJournalGeometry(h RecoveryJournalHeader) error {
	return mapVJW1Err(vjw1.ValidateJournalGeometry(vjw1.JournalHeader(h)))
}

func EncodeRecoveryJournalHeader(dst []byte, h RecoveryJournalHeader) ([]byte, error) {
	out, err := vjw1.EncodeJournalHeader(dst, vjw1.JournalHeader(h))
	return out, mapVJW1Err(err)
}

func DecodeRecoveryJournalHeader(src []byte) (RecoveryJournalHeader, error) {
	h, err := vjw1.DecodeJournalHeader(src)
	return RecoveryJournalHeader(h), mapVJW1Err(err)
}

func recoveryJournalHeaderAuthenticated(src []byte) bool {
	return sectorHeaderAuthenticated(src, RecoveryJournalHeaderSize)
}

func sealRecoveryRecordTail(buf []byte, bodyEnd int, generation uint64, checksum uint32) {
	vjw1.SealRecordTail(buf, bodyEnd, generation, checksum)
}

func writeRecoveryRecordPrefix(buf []byte, kind uint16, sequence, generation uint64, word24, word28 uint32) {
	vjw1.WriteRecordPrefix(buf, kind, sequence, generation, word24, word28)
}

func writeRecoveryRecordTrailer(dst []byte, bodyEnd int, generation uint64, checksum uint32) {
	vjw1.WriteRecordTrailer(dst, bodyEnd, generation, checksum)
}

func EncodeRecoveryRecord(dst []byte, sectorSize uint32, rec RecoveryRecord) (int, error) {
	n, err := vjw1.EncodeRecord(dst, sectorSize, rec)
	return n, mapVJW1Err(err)
}

func DecodeRecoveryRecord(
	src []byte, sectorSize uint32, expectedSequence uint64,
) (RecoveryRecord, int, error) {
	return scanRecoveryRecord(src, sectorSize, expectedSequence, nil, false)
}

func scanRecoveryRecord(src []byte, sectorSize uint32, expectedSequence uint64, scratch []RecoveryBatchEntry, discard bool) (RecoveryRecord, int, error) {
	return scanRecoveryRecordWithVJW(src, sectorSize, expectedSequence, scratch, nil, discard)
}

func scanRecoveryRecordWithVJW(src []byte, sectorSize uint32, expectedSequence uint64, scratch []RecoveryBatchEntry, vjwSc *vjwDecodeScratch, discard bool) (RecoveryRecord, int, error) {
	if expectedSequence != 0 &&
		len(src) >= RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize &&
		binary.LittleEndian.Uint32(src[0:4]) != recoveryRecordMagic &&
		!vjw1.RecordHasAuthenticatedCurrentLayout(src) {
		return RecoveryRecord{}, 0, errRecoveryTailMagic
	}
	var sc *vjw1.Scratch
	var local vjw1.Scratch
	if vjwSc != nil {
		local = vjw1.Scratch{Raw: vjwSc.raw, Arena: vjwSc.arena}
		sc = &local
	}
	rec, n, err := vjw1.DecodeRecord(src, sectorSize, expectedSequence, scratch, sc, discard)
	if vjwSc != nil {
		vjwSc.raw = local.Raw
		vjwSc.arena = local.Arena
	}
	return rec, n, mapVJW1Err(err)
}

func recoveryRecordHasAuthenticatedCurrentLayout(src []byte) bool {
	return vjw1.RecordHasAuthenticatedCurrentLayout(src)
}

func recoveryStandaloneLayoutAuthenticated(src []byte) bool {
	return vjw1.StandaloneLayoutAuthenticated(src)
}

func recoveryBatchLayoutAuthenticated(src []byte) bool {
	return vjw1.BatchLayoutAuthenticated(src)
}

func validateRecoveryRecord(rec RecoveryRecord) error {
	return mapVJW1Err(vjw1.ValidateRecord(rec))
}

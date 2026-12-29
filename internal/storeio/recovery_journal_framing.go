package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

const (
	RecoveryJournalHeaderSize                   = 512
	recoveryJournalHeaderSlots                  = 2
	recoveryJournalRegionStart                  = RecoveryJournalHeaderSize * recoveryJournalHeaderSlots
	RecoveryJournalRecordPrefixSize             = 32
	RecoveryJournalRecordTrailerSize            = 8
	RecoveryJournalMinSectorSize                = 512
	RecoveryJournalPackedAlignment              = 8
	RecoveryJournalMaxCapacityBytes             = uint64(51563) * RecoveryJournalMinSectorSize
	ReplicaJournalMaxBytes                      = uint64(1<<63 - recoveryJournalRegionStart - RecoveryJournalMinSectorSize)
	RecoveryJournalFormat                       = uint32(0)
	recoveryJournalMagic                        = "VJOURNAL"
	recoveryRecordMagic                         = uint32(0x44455256) // "VRED", little-endian.
	RecoveryJournalAdaptiveInitialCapacityBytes = uint64(64 << 10)
	recoveryJournalAdaptiveGrowthFactor         = uint64(4)

	// Sealed capacity fixes the file geometry. Bit 0 alone additionally requires
	// private physical backing; bit 1 explicitly selects portable allocation.
	// Bit 2 enables adaptive growable capacity (mutually exclusive with bits 0
	// and 1). Every other flag remains invalid.
	recoveryJournalFlagSealedCapacity   = uint32(1 << 0)
	recoveryJournalFlagPortableCapacity = uint32(1 << 1)
	recoveryJournalFlagAdaptiveCapacity = uint32(1 << 2)
	recoveryJournalFlagImageProof       = uint32(1 << 3)
	recoveryJournalFlagExtendedImage    = uint32(1 << 4)

	// RecordKindPut marks a same-size inline value replacement.
	recoveryRecordKindPut = uint16(1)
	// recoveryRecordKindDelete marks a key removal.
	recoveryRecordKindDelete = uint16(2)
	// recoveryRecordKindBatch marks a group-commit record: a single sequence and
	// generation covering an ordered list of logical mutation entries, framed by
	// one CRC. The whole logical record is durable after one sync, and a torn
	// append is rejected before any entry is admitted for replay.
	recoveryRecordKindBatch = uint16(3)
	// recoveryRecordKindConditionalBatch marks a prepare-time batch whose body is
	// the ordinary batch entry grammar prefixed by a 32-byte conditional header
	// (MarkerID, MarkerEpoch, TxnID). One sequence, one generation, one CRC —
	// identical framing discipline to kind 3. Decide-time resolution is not this
	// package's job; decode surfaces the conditional header to the replay caller.
	recoveryRecordKindConditionalBatch = uint16(4)
	// recoveryRecordKindDeltaBatch marks an ordinary buffered-journal delta. Its
	// entries represent consecutive logical generations ending at the record's
	// Generation. A distinct authenticated top-level kind keeps those replay
	// semantics separate from the one-generation atomic batch grammar.
	recoveryRecordKindDeltaBatch = uint16(5)
	// recoveryRecordKindStampedPut is a batch entry (never a top-level record)
	// that puts a versioned row. Its value is the 12-byte row stamp (i64 wall,
	// i32 logical, both little-endian, nonzero and non-negative) followed by the
	// non-empty row value, so batch framing, sizing and streaming validation
	// are unchanged. A reader that does not carry stamps rejects the kind as
	// unknown instead of dropping the version.
	recoveryRecordKindStampedPut = uint16(6)
	// recoveryRecordKindFieldDelta marks a compact single-column integer field
	// mutation usable both standalone and as a batch entry (kinds 7 and 8 are
	// reserved by VJW compressed batch wire wrappers). Its value is:
	//   [op: 1 B (0=AddInt64, 1=SetInt64)][operand: zigzag uvarint][fieldKeyLen: 1 B][fieldKey]
	// where fieldKey is the canonical quoted JSON key token (`"col":`).
	recoveryRecordKindFieldDelta = uint16(9)

	// RecoveryRecordKindPut, RecoveryRecordKindDelete, RecoveryRecordKindBatch,
	// RecoveryRecordKindConditionalBatch, RecoveryRecordKindDeltaBatch, and
	// RecoveryRecordKindFieldDelta are the exported record kinds a store passes
	// to append operations and matches on during Replay. Batch is one atomic
	// generation, DeltaBatch is a consecutive-generation put/delete sequence,
	// and ConditionalBatch is one conditional atomic generation.
	RecoveryRecordKindPut              = recoveryRecordKindPut
	RecoveryRecordKindDelete           = recoveryRecordKindDelete
	RecoveryRecordKindBatch            = recoveryRecordKindBatch
	RecoveryRecordKindConditionalBatch = recoveryRecordKindConditionalBatch
	RecoveryRecordKindDeltaBatch       = recoveryRecordKindDeltaBatch
	// RecoveryRecordKindStampedPut is the batch entry kind of a versioned put.
	RecoveryRecordKindStampedPut = recoveryRecordKindStampedPut
	// RecoveryRecordKindFieldDelta is a compact integer field-delta record/entry.
	RecoveryRecordKindFieldDelta = recoveryRecordKindFieldDelta
	// RecoveryFieldDeltaOpAddInt64 adds a signed int64 delta to the field.
	RecoveryFieldDeltaOpAddInt64 = uint8(0)
	// RecoveryFieldDeltaOpSetInt64 replaces the field with a signed int64 value.
	RecoveryFieldDeltaOpSetInt64 = uint8(1)
	// RecoveryStampBytes prefixes a stamped put entry's value.
	RecoveryStampBytes = 12

	// RecoveryBatchEntryHeaderSize is the fixed per-entry framing inside a batch
	// record that precedes the entry's variable key and value bytes:
	// kind (2) + reserved (2) + keyLen (4) + valueLen (4).
	RecoveryBatchEntryHeaderSize = 12
	// RecoveryConditionalHeaderSize is the fixed wire prefix of a conditional
	// batch body: MarkerID (16) + MarkerEpoch (8) + TxnID (8).
	RecoveryConditionalHeaderSize = 32
)

// RecoveryRecordPaddedSize returns the on-disk byte cost of one record whose key
// and value have the given lengths, padded to the sector granule. A store sizes
// its preallocated journal capacity from this so a chosen record budget maps to
// an exact byte reservation. Inputs that cannot be represented by the wire
// format or the current architecture saturate at the largest int, so callers
// that use the result as an upper bound fail closed instead of under-reserving.
func RecoveryRecordPaddedSize(sectorSize uint32, keyLen, valueLen int) int {
	return recoveryRecordPadded(sectorSize, keyLen, valueLen)
}

var (
	// ErrRecoveryJournalCorrupt reports a header whose framing, checksum, or
	// identity is invalid. A corrupt header fails closed: the paired store
	// cannot prove which records belong to it.
	ErrRecoveryJournalCorrupt = errors.New("vibedb: corrupt recovery journal header")
	// ErrRecoveryJournalIdentity reports a header that framed correctly but does
	// not pair with the selected store root (StoreID or JournalID mismatch). A
	// referenced-but-mismatched journal must never be replayed onto the store.
	ErrRecoveryJournalIdentity = errors.New("vibedb: recovery journal identity mismatch")

	// ErrRecoveryJournalGeometry reports a paired journal whose page geometry
	// does not match the store that names it — the bundle halves were built
	// for different stores even though the identities collide.
	ErrRecoveryJournalGeometry = errors.New("vibedb: recovery journal geometry mismatch")

	// ErrRecoveryJournalEpoch reports a journal whose base generation is ahead
	// of the root that selected it: the store file is older than the journal
	// (a mixed-epoch bundle, typically a restored store beside a live
	// journal), so acknowledgements recycled during the gap are gone and the
	// pair must fail closed rather than open with silent loss.
	ErrRecoveryJournalEpoch = errors.New("vibedb: recovery journal is ahead of the store root")
	// ErrRecoveryJournalMissing reports a store root that references a journal
	// (non-zero JournalID) whose file is absent. This fails closed: the store
	// may have acknowledged mutations that only the missing journal records.
	ErrRecoveryJournalMissing = errors.New("vibedb: referenced recovery journal is missing")
	// ErrRecoveryJournalFull reports that the next record does not fit the
	// preallocated capacity. The caller must force a checkpoint, which recycles
	// the journal head, exactly as staging pressure forces one today.
	ErrRecoveryJournalFull = errors.New("vibedb: recovery journal is full")
	// ErrRecoveryJournalRecord reports a record that failed framing, checksum,
	// monotonic-sequence, or semantic validation. Framing/checksum-invalid tails
	// truncate replay; checksum-authenticated semantic failures are returned and
	// fail recovery closed.
	ErrRecoveryJournalRecord = errors.New("vibedb: invalid recovery journal record")
	// errRecoveryJournalTruncatableTail distinguishes damage consistent with an
	// incomplete/reordered append from a checksum-authenticated semantic error.
	// Both match ErrRecoveryJournalRecord; only this private marker may be
	// swallowed by scanTail and Replay.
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

// RecoveryJournalHeader is the pointer-free format, identity, and geometry of
// one journal file. Format gates the record grammar before scanning;
// BaseGeneration is the store root generation the current live region builds
// upon, and recovery replays only records strictly newer than it.
// BaseSequence anchors monotonic-sequence validation so stale bytes left in the
// preallocated region after a recycle can never be mistaken for live records —
// the first live record must carry exactly BaseSequence+1.
// RecoveryConditionalHeader is the pointer-free prepare binding carried by one
// RecoveryRecordKindConditionalBatch record. MarkerID identifies the decision
// log; MarkerEpoch is the epoch under which the record was written; TxnID is
// unique within that epoch. Replay callers receive these fields and decide
// apply/skip/fail-closed themselves — this package only decodes.
type RecoveryConditionalHeader struct {
	MarkerID    [16]byte
	MarkerEpoch uint64
	TxnID       uint64
}

// RecoveryRecord is one decoded redo record. During Replay, Entries, Key
// and Value borrow stream storage. Copy them before returning from fn
// if they must outlive the callback.
//
// For a batch record (Kind == RecoveryRecordKindBatch) the logical mutations are
// carried in Entries instead of Key/Value; Sequence and Generation are the
// group's single sequence and generation. For a conditional batch
// (Kind == RecoveryRecordKindConditionalBatch) Entries holds the same put/
// delete grammar and Conditional carries the prepare binding; Key/Value stay
// empty.
type RecoveryRecord struct {
	Sequence    uint64
	Generation  uint64
	Kind        uint16
	Key         []byte
	Value       []byte
	Entries     []RecoveryBatchEntry
	Conditional RecoveryConditionalHeader
}

// RecoveryBatchEntry is one put or delete inside an atomic, conditional, or
// delta batch. Key and Value borrow the decode buffer, exactly like
// RecoveryRecord's own fields.
type RecoveryBatchEntry struct {
	Kind  uint16
	Key   []byte
	Value []byte
}

// Shared framing, header, and sealed-file helpers used by both the recovery
// journal and the transaction decision log.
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
	if bodyEnd+8 > uint64(len(src)) {
		return false
	}
	checksum := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	return binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) == ^checksum &&
		PageChecksum(src[:bodyEnd]) == checksum
}

func writeCRC32CTrailer(dst []byte, bodyEnd int) uint32 {
	checksum := PageChecksum(dst[:bodyEnd])
	binary.LittleEndian.PutUint32(dst[bodyEnd:bodyEnd+4], checksum)
	binary.LittleEndian.PutUint32(dst[bodyEnd+4:bodyEnd+8], ^checksum)
	return checksum
}

func sectorHeaderAuthenticated(src []byte, size int) bool {
	return len(src) >= size && crc32cTrailerValidAt(src[:size], uint64(size-8))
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
	padded, ok := checkedRecoveryRecordPadded(sectorSize, keyLen, valueLen)
	if !ok {
		return maxIntValue
	}
	return padded
}

func checkedRecoveryPadRaw(sectorSize uint32, raw uint64) (int, bool) {
	if sectorSize == 0 {
		return 0, false
	}
	if rem := raw % uint64(sectorSize); rem != 0 {
		var ok bool
		if raw, ok = checkedSizeAdd(raw, uint64(sectorSize)-rem, uint64(maxIntValue)); !ok {
			return 0, false
		}
	}
	return checkedSizeInt(raw, ^uint64(0))
}

func checkedRecoveryRecordPadded(sectorSize uint32, keyLen, valueLen int) (int, bool) {
	if keyLen < 0 || valueLen < 0 {
		return 0, false
	}
	const wireLimit = uint64(^uint32(0))
	if uint64(keyLen) > wireLimit || uint64(valueLen) > wireLimit {
		return 0, false
	}
	raw, ok := checkedSizeAdd(RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize, uint64(keyLen), uint64(maxIntValue))
	if !ok {
		return 0, false
	}
	if raw, ok = checkedSizeAdd(raw, uint64(valueLen), uint64(maxIntValue)); !ok {
		return 0, false
	}
	return checkedRecoveryPadRaw(sectorSize, raw)
}

// AppendRecoveryStampedValue appends the value of a stamped put entry: stamp,
// then value. stamp must be nonzero and non-negative and value non-empty.
func AppendRecoveryStampedValue(dst []byte, stamp RowStamp, value []byte) ([]byte, error) {
	if stamp.IsZero() || !stamp.valid() || len(value) == 0 {
		return dst, fmt.Errorf("%w: stamped journal entry", ErrInvalidWrite)
	}
	dst = binary.LittleEndian.AppendUint64(dst, uint64(stamp.Wall))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(stamp.Logical))
	return append(dst, value...), nil
}

// StampedValue splits a stamped put entry's value into its stamp and row
// value. ok is false for any other kind or a malformed stamped value.
func (e RecoveryBatchEntry) StampedValue() (stamp RowStamp, value []byte, ok bool) {
	if e.Kind != recoveryRecordKindStampedPut {
		return RowStamp{}, nil, false
	}
	return decodeRecoveryStampedValue(e.Value)
}

func decodeRecoveryStampedValue(raw []byte) (RowStamp, []byte, bool) {
	if len(raw) <= RecoveryStampBytes {
		return RowStamp{}, nil, false
	}
	stamp := RowStamp{
		Wall:    int64(binary.LittleEndian.Uint64(raw)),
		Logical: int32(binary.LittleEndian.Uint32(raw[8:])),
	}
	if stamp.IsZero() || !stamp.valid() {
		return RowStamp{}, nil, false
	}
	return stamp, raw[RecoveryStampBytes:], true
}

// AppendRecoveryFieldDeltaValue appends a compact binary field-delta payload:
//
//	[op: 1 B][zigzag uvarint(operand): 1..10 B][fieldKeyLen: 1 B][fieldKey: N B]
//
// fieldKey must be a canonical JSON key token (`"name":`) between 3 and 255 bytes.
func AppendRecoveryFieldDeltaValue(dst []byte, op uint8, operand int64, fieldKey []byte) ([]byte, error) {
	if (op != RecoveryFieldDeltaOpAddInt64 && op != RecoveryFieldDeltaOpSetInt64) ||
		len(fieldKey) < 3 || len(fieldKey) > 255 ||
		fieldKey[0] != '"' || fieldKey[len(fieldKey)-1] != ':' {
		return dst, fmt.Errorf("%w: field-delta journal entry", ErrInvalidWrite)
	}
	zz := (uint64(operand) << 1) ^ uint64(operand>>63)
	dst = append(dst, op)
	dst = binary.AppendUvarint(dst, zz)
	dst = append(dst, byte(len(fieldKey)))
	return append(dst, fieldKey...), nil
}

// DecodeRecoveryFieldDeltaValue decodes and strictly validates a compact binary
// field-delta payload produced by AppendRecoveryFieldDeltaValue.
func DecodeRecoveryFieldDeltaValue(raw []byte) (op uint8, operand int64, fieldKey []byte, ok bool) {
	if len(raw) < 6 {
		return 0, 0, nil, false
	}
	op = raw[0]
	if op != RecoveryFieldDeltaOpAddInt64 && op != RecoveryFieldDeltaOpSetInt64 {
		return 0, 0, nil, false
	}
	zz, n := binary.Uvarint(raw[1:])
	if n <= 0 {
		return 0, 0, nil, false
	}
	pos := 1 + n
	if pos >= len(raw) {
		return 0, 0, nil, false
	}
	fkLen := int(raw[pos])
	pos++
	if fkLen < 3 || pos+fkLen != len(raw) {
		return 0, 0, nil, false
	}
	fk := raw[pos:]
	if fk[0] != '"' || fk[fkLen-1] != ':' {
		return 0, 0, nil, false
	}
	operand = int64(zz>>1) ^ -int64(zz&1)
	return op, operand, fk, true
}

func rjCorrupt(reason string) error {
	return fmt.Errorf("%w: %s", ErrRecoveryJournalCorrupt, reason)
}

func validateRecoveryJournalHeader(h RecoveryJournalHeader) error {
	if h.PortableCapacity && !h.SealedCapacity {
		return rjCorrupt("portable capacity requires sealed geometry")
	}
	if h.AdaptiveCapacity && (h.SealedCapacity || h.PortableCapacity) {
		return rjCorrupt("adaptive capacity conflicts with sealed geometry")
	}
	if h.Format != RecoveryJournalFormat {
		return rjCorrupt("format")
	}
	if h.StoreID == ([16]byte{}) || h.JournalID == ([16]byte{}) {
		return rjCorrupt("zero identity")
	}
	if err := validateRecoveryJournalGeometry(h); err != nil {
		return err
	}
	if h.BaseGeneration == 0 {
		return rjCorrupt("base generation")
	}
	sector := uint64(h.SectorSize)
	if h.Capacity == 0 || h.Capacity > ReplicaJournalMaxBytes ||
		(!h.AdaptiveCapacity && h.Capacity > RecoveryJournalMaxCapacityBytes) || h.Capacity%sector != 0 {
		return rjCorrupt("capacity")
	}
	if h.AdaptiveCapacity {
		if h.InitialCapacity == 0 || h.InitialCapacity > RecoveryJournalMaxCapacityBytes ||
			h.InitialCapacity%sector != 0 || h.MaxCapacity == 0 ||
			h.MaxCapacity > RecoveryJournalMaxCapacityBytes || h.MaxCapacity%sector != 0 ||
			h.InitialCapacity > h.MaxCapacity || h.Capacity < h.InitialCapacity {
			return rjCorrupt("adaptive capacity bounds")
		}
	} else if h.InitialCapacity != 0 || h.MaxCapacity != 0 {
		return rjCorrupt("non-adaptive header carries adaptive bounds")
	}
	if h.RecycleCount == 0 {
		return rjCorrupt("recycle count")
	}
	return nil
}

func validateRecoveryJournalGeometry(h RecoveryJournalHeader) error {
	if !validPhysicalPageSize(h.PageSize) {
		return rjCorrupt("page size")
	}
	if (h.SectorSize != RecoveryJournalMinSectorSize && h.SectorSize != RecoveryJournalPackedAlignment) ||
		h.SectorSize > h.PageSize || h.PageSize%h.SectorSize != 0 {
		return rjCorrupt("sector size")
	}
	return nil
}

// EncodeRecoveryJournalHeader writes one sealed header sector into dst.
func EncodeRecoveryJournalHeader(dst []byte, h RecoveryJournalHeader) ([]byte, error) {
	if len(dst) < RecoveryJournalHeaderSize {
		return nil, fmt.Errorf("%w: header buffer has %d bytes", ErrInvalidWrite, len(dst))
	}
	if err := validateRecoveryJournalHeader(h); err != nil {
		return nil, err
	}
	sector := dst[:RecoveryJournalHeaderSize]
	clear(sector)
	copy(sector[0:8], recoveryJournalMagic)
	binary.LittleEndian.PutUint32(sector[8:12], h.Format)
	binary.LittleEndian.PutUint32(sector[12:16], RecoveryJournalHeaderSize)
	copy(sector[16:32], h.StoreID[:])
	copy(sector[32:48], h.JournalID[:])
	binary.LittleEndian.PutUint32(sector[48:52], h.PageSize)
	binary.LittleEndian.PutUint32(sector[52:56], h.SectorSize)
	binary.LittleEndian.PutUint64(sector[56:64], h.BaseGeneration)
	binary.LittleEndian.PutUint64(sector[64:72], h.BaseSequence)
	binary.LittleEndian.PutUint64(sector[72:80], h.Capacity)
	binary.LittleEndian.PutUint64(sector[80:88], h.RecycleCount)
	var flags uint32
	if h.SealedCapacity {
		flags |= recoveryJournalFlagSealedCapacity
	}
	if h.PortableCapacity {
		flags |= recoveryJournalFlagPortableCapacity
	}
	if h.AdaptiveCapacity {
		flags |= recoveryJournalFlagAdaptiveCapacity
		if h.Capacity > RecoveryJournalMaxCapacityBytes {
			flags |= recoveryJournalFlagExtendedImage
		}
	}
	if h.ImageProof != ([32]byte{}) {
		flags |= recoveryJournalFlagImageProof
		copy(sector[108:140], h.ImageProof[:])
	}
	binary.LittleEndian.PutUint32(sector[88:92], flags)
	if h.AdaptiveCapacity {
		binary.LittleEndian.PutUint64(sector[92:100], h.MaxCapacity)
		binary.LittleEndian.PutUint64(sector[100:108], h.InitialCapacity)
	}
	writeCRC32CTrailer(sector, RecoveryJournalHeaderSize-8)
	return sector, nil
}

// DecodeRecoveryJournalHeader validates one header sector and returns its
// value-only identity and geometry. A cleanly-truncated (all-zero) header
// sector reports ErrRecoveryJournalCorrupt with the zero-magic path so callers
// can distinguish an uninitialized file from a live one.
func DecodeRecoveryJournalHeader(src []byte) (RecoveryJournalHeader, error) {
	if len(src) < RecoveryJournalHeaderSize {
		return RecoveryJournalHeader{}, rjCorrupt("short header")
	}
	src = src[:RecoveryJournalHeaderSize]
	if string(src[0:8]) != recoveryJournalMagic {
		return RecoveryJournalHeader{}, rjCorrupt("magic")
	}
	if !crc32cTrailerValidAt(src, RecoveryJournalHeaderSize-8) {
		return RecoveryJournalHeader{}, rjCorrupt("checksum")
	}
	format := binary.LittleEndian.Uint32(src[8:12])
	if format != RecoveryJournalFormat || binary.LittleEndian.Uint32(src[12:16]) != RecoveryJournalHeaderSize {
		return RecoveryJournalHeader{}, rjCorrupt("format or header size")
	}
	h := RecoveryJournalHeader{Format: format}
	copy(h.StoreID[:], src[16:32])
	copy(h.JournalID[:], src[32:48])
	h.PageSize = binary.LittleEndian.Uint32(src[48:52])
	h.SectorSize = binary.LittleEndian.Uint32(src[52:56])
	h.BaseGeneration = binary.LittleEndian.Uint64(src[56:64])
	h.BaseSequence = binary.LittleEndian.Uint64(src[64:72])
	h.Capacity = binary.LittleEndian.Uint64(src[72:80])
	h.RecycleCount = binary.LittleEndian.Uint64(src[80:88])
	flags := binary.LittleEndian.Uint32(src[88:92])
	const allowed = recoveryJournalFlagSealedCapacity | recoveryJournalFlagPortableCapacity |
		recoveryJournalFlagAdaptiveCapacity | recoveryJournalFlagImageProof | recoveryJournalFlagExtendedImage
	if flags&^allowed != 0 || (flags&recoveryJournalFlagExtendedImage != 0) != (h.Capacity > RecoveryJournalMaxCapacityBytes) {
		return RecoveryJournalHeader{}, rjCorrupt("header flags")
	}
	h.SealedCapacity = flags&recoveryJournalFlagSealedCapacity != 0
	h.PortableCapacity = flags&recoveryJournalFlagPortableCapacity != 0
	h.AdaptiveCapacity = flags&recoveryJournalFlagAdaptiveCapacity != 0
	if h.AdaptiveCapacity {
		h.MaxCapacity = binary.LittleEndian.Uint64(src[92:100])
		h.InitialCapacity = binary.LittleEndian.Uint64(src[100:108])
	} else if !allZero(src[92:108]) {
		return RecoveryJournalHeader{}, rjCorrupt("header reserved bytes")
	}
	reserved := 108
	if flags&recoveryJournalFlagImageProof != 0 {
		copy(h.ImageProof[:], src[108:140])
		if h.ImageProof == ([32]byte{}) {
			return RecoveryJournalHeader{}, rjCorrupt("empty image proof")
		}
		reserved = 140
	}
	if !allZero(src[reserved : RecoveryJournalHeaderSize-8]) {
		return RecoveryJournalHeader{}, rjCorrupt("header reserved bytes")
	}
	if err := validateRecoveryJournalHeader(h); err != nil {
		return RecoveryJournalHeader{}, err
	}
	return h, nil
}

func recoveryJournalHeaderAuthenticated(src []byte) bool {
	return sectorHeaderAuthenticated(src, RecoveryJournalHeaderSize)
}

func sealRecoveryRecordTail(buf []byte, bodyEnd int, generation uint64, checksum uint32) {
	tail := buf[bodyEnd+RecoveryJournalRecordTrailerSize:]
	if len(tail) == 0 {
		return
	}
	if len(tail) < 8 {
		clear(tail)
		return
	}
	binary.LittleEndian.PutUint64(tail[:8], ^(generation ^ (uint64(checksum)<<32 | uint64(^checksum))))
}

func writeRecoveryRecordPrefix(
	dst []byte, kind uint16, sequence, generation uint64, word24, word28 uint32,
) {
	hdr := dst[:RecoveryJournalRecordPrefixSize]
	_ = hdr[31]
	binary.LittleEndian.PutUint32(hdr[0:4], recoveryRecordMagic)
	binary.LittleEndian.PutUint16(hdr[4:6], kind)
	hdr[6], hdr[7] = 0, 0
	binary.LittleEndian.PutUint64(hdr[8:16], sequence)
	binary.LittleEndian.PutUint64(hdr[16:24], generation)
	binary.LittleEndian.PutUint32(hdr[24:28], word24)
	binary.LittleEndian.PutUint32(hdr[28:32], word28)
}

func writeRecoveryRecordTrailer(dst []byte, bodyEnd int, generation uint64, checksum uint32) {
	trl := dst[bodyEnd : bodyEnd+RecoveryJournalRecordTrailerSize]
	_ = trl[7]
	binary.LittleEndian.PutUint32(trl[0:4], checksum)
	binary.LittleEndian.PutUint32(trl[4:8], ^checksum)
	sealRecoveryRecordTail(dst, bodyEnd, generation, checksum)
}

// EncodeRecoveryRecord writes one sector-padded record into dst and returns the
// exact padded length. dst must be at least the padded length. The record CRC
// covers the fixed prefix, key, and value; the complement mirrors it so a
// single flipped bit in either fails validation.
func EncodeRecoveryRecord(dst []byte, sectorSize uint32, rec RecoveryRecord) (int, error) {
	if rec.Sequence == 0 || rec.Generation == 0 {
		return 0, fmt.Errorf("%w: zero sequence or generation", ErrInvalidWrite)
	}
	if rec.Kind != recoveryRecordKindPut && rec.Kind != recoveryRecordKindDelete && rec.Kind != recoveryRecordKindFieldDelta {
		return 0, fmt.Errorf("%w: record kind", ErrInvalidWrite)
	}
	if rec.Kind == recoveryRecordKindFieldDelta {
		if _, _, _, valid := DecodeRecoveryFieldDeltaValue(rec.Value); !valid {
			return 0, fmt.Errorf("%w: field-delta value", ErrInvalidWrite)
		}
	}
	if len(rec.Key) == 0 {
		return 0, fmt.Errorf("%w: record key or value length", ErrInvalidWrite)
	}
	padded, ok := checkedRecoveryRecordPadded(sectorSize, len(rec.Key), len(rec.Value))
	if !ok {
		return 0, fmt.Errorf("%w: record key or value length", ErrInvalidWrite)
	}
	if len(dst) < padded {
		return 0, fmt.Errorf("%w: record buffer has %d bytes, need %d", ErrInvalidWrite, len(dst), padded)
	}
	buf := dst[:padded]
	writeRecoveryRecordPrefix(buf, rec.Kind, rec.Sequence, rec.Generation, uint32(len(rec.Key)), uint32(len(rec.Value)))
	cursor := RecoveryJournalRecordPrefixSize
	cursor += copy(buf[cursor:], rec.Key)
	cursor += copy(buf[cursor:], rec.Value)
	writeRecoveryRecordTrailer(buf, cursor, rec.Generation, PageChecksum(buf[:cursor]))
	return padded, nil
}

// DecodeRecoveryRecord validates one record at the start of src against the
// expected sequence and returns the borrowed record and its padded size. A
// record whose magic, framing, checksum, or sequence is wrong returns a
// truncatable ErrRecoveryJournalRecord. Once a complete record's CRC validates,
// an unknown kind or impossible semantic payload instead returns a hard
// ErrRecoveryJournalRecord that scanTail and Replay propagate.
func DecodeRecoveryRecord(
	src []byte, sectorSize uint32, expectedSequence uint64,
) (RecoveryRecord, int, error) {
	return decodeRecoveryInto(src, sectorSize, expectedSequence, nil)
}

// decodeRecoveryInto may borrow entries from scratch for the returned record.
func decodeRecoveryInto(src []byte, sectorSize uint32, expectedSequence uint64, scratch []RecoveryBatchEntry) (RecoveryRecord, int, error) {
	return scanRecoveryRecord(src, sectorSize, expectedSequence, scratch, false)
}

// scanRecoveryRecord validates the same framing and semantics for replay and
// image publication. The latter needs only the length, never the row views.
func scanRecoveryRecord(src []byte, sectorSize uint32, expectedSequence uint64, scratch []RecoveryBatchEntry, discard bool) (RecoveryRecord, int, error) {
	return scanRecoveryRecordWithVJW(src, sectorSize, expectedSequence, scratch, nil, discard)
}

func scanRecoveryRecordWithVJW(src []byte, sectorSize uint32, expectedSequence uint64, scratch []RecoveryBatchEntry, vjwSc *vjwDecodeScratch, discard bool) (RecoveryRecord, int, error) {
	if expectedSequence == 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("record sequence space exhausted")
	}
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return RecoveryRecord{}, 0, recoveryJournalTailError("short record")
	}
	if binary.LittleEndian.Uint32(src[0:4]) != recoveryRecordMagic {
		if recoveryRecordHasAuthenticatedCurrentLayout(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid non-current record domain")
		}
		return RecoveryRecord{}, 0, errRecoveryTailMagic
	}
	kind := binary.LittleEndian.Uint16(src[4:6])
	switch kind {
	case recoveryRecordKindBatch, recoveryRecordKindDeltaBatch:
		return decodeRecoveryBatchRecord(src, sectorSize, expectedSequence, kind, scratch, discard)
	case recoveryRecordKindCompressedBatch, recoveryRecordKindCompressedDeltaBatch:
		return decodeRecoveryCompressedBatchRecord(src, sectorSize, expectedSequence, kind, scratch, vjwSc, discard)
	case recoveryRecordKindConditionalBatch:
		return decodeRecoveryConditionalBatchRecord(src, sectorSize, expectedSequence, scratch, discard)
	}
	sequence := binary.LittleEndian.Uint64(src[8:16])
	if sequence != expectedSequence && sequence != 0 {
		return RecoveryRecord{}, 0, recoveryJournalTailError("sequence")
	}
	standalone := kind == recoveryRecordKindPut || kind == recoveryRecordKindDelete || kind == recoveryRecordKindFieldDelta
	if !standalone && recoveryRecordHasAuthenticatedCurrentLayout(src) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid unknown record kind")
	}
	generation := binary.LittleEndian.Uint64(src[16:24])
	keyLen, valueLen := binary.LittleEndian.Uint32(src[24:28]), binary.LittleEndian.Uint32(src[28:32])
	keyStart := uint64(RecoveryJournalRecordPrefixSize)
	valueStart := keyStart + uint64(keyLen)
	bodyEnd := valueStart + uint64(valueLen)
	if bodyEnd+RecoveryJournalRecordTrailerSize > uint64(len(src)) {
		return RecoveryRecord{}, 0, recoveryJournalTailError("length overruns region")
	}
	if !crc32cTrailerValidAt(src, bodyEnd) {
		if recoveryBatchLayoutAuthenticated(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("standalone kind authenticates batch layout")
		}
		return RecoveryRecord{}, 0, recoveryJournalTailError("checksum")
	}
	if sequence == 0 || generation == 0 || keyLen == 0 || binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid standalone record framing")
	}
	if !standalone {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid standalone record kind")
	}
	if kind == recoveryRecordKindFieldDelta {
		if _, _, _, valid := DecodeRecoveryFieldDeltaValue(src[valueStart:bodyEnd]); !valid {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid field-delta record value")
		}
	}
	padded, ok := checkedRecoveryPadRaw(sectorSize, bodyEnd+RecoveryJournalRecordTrailerSize)
	if !ok {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid padded record length")
	}
	return RecoveryRecord{Sequence: sequence, Generation: generation, Kind: kind, Key: src[keyStart:valueStart], Value: src[valueStart:bodyEnd]}, padded, nil
}

func recoveryRecordHasAuthenticatedCurrentLayout(src []byte) bool {
	return recoveryStandaloneLayoutAuthenticated(src) || recoveryBatchLayoutAuthenticated(src)
}

func recoveryStandaloneLayoutAuthenticated(src []byte) bool {
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return false
	}
	return crc32cTrailerValidAt(src, RecoveryJournalRecordPrefixSize+uint64(binary.LittleEndian.Uint32(src[24:28]))+uint64(binary.LittleEndian.Uint32(src[28:32])))
}

func recoveryBatchLayoutAuthenticated(src []byte) bool {
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return false
	}
	return crc32cTrailerValidAt(src, RecoveryJournalRecordPrefixSize+uint64(binary.LittleEndian.Uint32(src[28:32])))
}

func validateRecoveryRecord(rec RecoveryRecord) error {
	switch rec.Kind {
	case recoveryRecordKindPut, recoveryRecordKindDelete:
		return nil
	case recoveryRecordKindFieldDelta:
		if _, _, _, ok := DecodeRecoveryFieldDeltaValue(rec.Value); !ok {
			return recoveryJournalSemanticError("invalid field-delta value")
		}
		return nil
	case recoveryRecordKindBatch, recoveryRecordKindConditionalBatch, recoveryRecordKindDeltaBatch:
		if rec.Kind == recoveryRecordKindDeltaBatch && rec.Generation < uint64(len(rec.Entries)) {
			return recoveryJournalSemanticError("invalid delta-batch generation range")
		}
		if _, ok := checkedRecoveryBatchEntriesAndBodyLen(rec.Kind, rec.Entries); !ok {
			return recoveryJournalSemanticError("invalid batch entries or order")
		}
		return nil
	default:
		return recoveryJournalSemanticError("unsupported record kind")
	}
}

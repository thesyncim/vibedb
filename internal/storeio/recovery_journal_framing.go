package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// RecoveryJournalHeaderSize is one full damage-granule-aligned header
	// sector. The header is rewritten only on create and on recycle, never per
	// record, so an acknowledgement sync never commits journal metadata.
	RecoveryJournalHeaderSize = 512
	// recoveryJournalHeaderSlots is the number of alternating header sectors.
	// Recycle rewrites the slot opposite the live one and syncs; a torn recycle
	// therefore leaves the previous header intact, and recovery falls back to it
	// and re-applies the records it still describes idempotently. This mirrors
	// the store's double-root publication for exactly the same reason: a single
	// in-place metadata sector cannot be rewritten crash-atomically.
	recoveryJournalHeaderSlots = 2
	// recoveryJournalRegionStart is the byte offset of the record region, past
	// both header slots.
	recoveryJournalRegionStart = RecoveryJournalHeaderSize * recoveryJournalHeaderSlots
	// RecoveryJournalRecordPrefixSize is the fixed record framing that precedes
	// the variable key and value bytes.
	RecoveryJournalRecordPrefixSize = 32
	// RecoveryJournalRecordTrailerSize is the CRC and its complement.
	RecoveryJournalRecordTrailerSize = 8
	// RecoveryJournalMinSectorSize is the smallest supported append/damage
	// granule. Record starts are aligned to the sector so a torn multi-sector
	// append cannot rewrite an already-synced earlier record.
	RecoveryJournalMinSectorSize = 512
	// RecoveryJournalPackedAlignment is the granule of a journal that packs its
	// records. An append then writes to a sector that has synced records, as the
	// last page of a write-ahead log does. It writes the same bytes over them, so
	// a torn write can't change them.
	RecoveryJournalPackedAlignment = 8
	// RecoveryJournalMaxCapacityBytes is the authoritative upper bound for the
	// ordinary record region and any individual record read by recovery. The maximum
	// transaction profile stores a 16 MiB command, 15,104 exact intent rows
	// (256 per relation), each under an ordered storage key of up to 256 bytes,
	// relation/control/manifest framing, and 15,182 entry headers. The cross-
	// package profile test derives this exact sector count from the codecs.
	// Individual owners still seal only their configured document budget;
	// this hard parsing ceiling is not the default allocation size.
	RecoveryJournalMaxCapacityBytes = uint64(51563) * RecoveryJournalMinSectorSize

	// ReplicaJournalMaxBytes bounds the cumulative records in a translated
	// restore file. The packed offset tag uses bit 63, so the complete file
	// must fit a signed file offset. Only read windows need to fit an int.
	// Ordinary writes and individual recovery records retain their own bound.
	ReplicaJournalMaxBytes = uint64(1<<63 - recoveryJournalRegionStart - RecoveryJournalMinSectorSize)

	// RecoveryJournalFormat is the sole admitted recovery-journal grammar.
	RecoveryJournalFormat = uint32(0)

	// The header and record domains are covered by their enclosing checksums.
	// Any checksum-authenticated non-current record domain is hard semantic
	// corruption rather than a truncatable tail.
	recoveryJournalMagic = "VJOURNAL"
	recoveryRecordMagic  = uint32(0x44455256) // "VRED", little-endian.

	// RecoveryJournalAdaptiveInitialCapacityBytes is the default compact
	// starting record-region capacity (64 KiB) for adaptive growable journals.
	// Tiny or idle tables start ~32x smaller than an eagerly preallocated 2 MiB
	// journal and grow geometrically on demand up to MaxCapacity.
	RecoveryJournalAdaptiveInitialCapacityBytes = uint64(64 << 10)
	// recoveryJournalAdaptiveGrowthFactor scales an adaptive journal's
	// preallocated capacity geometrically (64 KiB -> 256 KiB -> 1 MiB ->
	// MaxCapacity) so write bursts amortize growth syncs without eager bloat.
	recoveryJournalAdaptiveGrowthFactor = uint64(4)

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

// recoveryRecordPadded returns the sector-padded on-disk size of a record whose
// key and value have the given lengths.
func recoveryRecordPadded(sectorSize uint32, keyLen, valueLen int) int {
	padded, ok := checkedRecoveryRecordPadded(
		sectorSize, keyLen, valueLen,
	)
	if !ok {
		return maxIntValue
	}
	return padded
}

func checkedRecoveryPadRaw(sectorSize uint32, raw uint64) (int, bool) {
	if sectorSize == 0 {
		return 0, false
	}
	sector := uint64(sectorSize)
	if remainder := raw % sector; remainder != 0 {
		var ok bool
		raw, ok = checkedSizeAdd(
			raw, sector-remainder, uint64(maxIntValue),
		)
		if !ok {
			return 0, false
		}
	}
	return checkedSizeInt(raw, ^uint64(0))
}

func checkedRecoveryRecordPadded(
	sectorSize uint32, keyLen, valueLen int,
) (int, bool) {
	if keyLen < 0 || valueLen < 0 {
		return 0, false
	}
	wireLimit := uint64(^uint32(0))
	keyBytes, valueBytes := uint64(keyLen), uint64(valueLen)
	if keyBytes > wireLimit || valueBytes > wireLimit {
		return 0, false
	}
	raw := uint64(
		RecoveryJournalRecordPrefixSize +
			RecoveryJournalRecordTrailerSize,
	)
	var ok bool
	raw, ok = checkedSizeAdd(raw, keyBytes, uint64(maxIntValue))
	if !ok {
		return 0, false
	}
	raw, ok = checkedSizeAdd(raw, valueBytes, uint64(maxIntValue))
	if !ok {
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

// validateRecoveryJournalHeader enforces the geometry invariants every header
// must satisfy regardless of provenance.
func validateRecoveryJournalHeader(h RecoveryJournalHeader) error {
	if h.PortableCapacity && !h.SealedCapacity {
		return fmt.Errorf("%w: portable capacity requires sealed geometry", ErrRecoveryJournalCorrupt)
	}
	if h.AdaptiveCapacity && (h.SealedCapacity || h.PortableCapacity) {
		return fmt.Errorf("%w: adaptive capacity conflicts with sealed geometry", ErrRecoveryJournalCorrupt)
	}
	if h.Format != RecoveryJournalFormat {
		return fmt.Errorf("%w: format", ErrRecoveryJournalCorrupt)
	}
	if h.StoreID == ([16]byte{}) || h.JournalID == ([16]byte{}) {
		return fmt.Errorf("%w: zero identity", ErrRecoveryJournalCorrupt)
	}
	if err := validateRecoveryJournalGeometry(h); err != nil {
		return err
	}
	if h.BaseGeneration == 0 {
		return fmt.Errorf("%w: base generation", ErrRecoveryJournalCorrupt)
	}
	sector := uint64(h.SectorSize)
	if h.Capacity == 0 ||
		h.Capacity > ReplicaJournalMaxBytes || (!h.AdaptiveCapacity && h.Capacity > RecoveryJournalMaxCapacityBytes) ||
		h.Capacity%sector != 0 {
		return fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
	}
	if h.AdaptiveCapacity {
		if h.InitialCapacity == 0 ||
			h.InitialCapacity > RecoveryJournalMaxCapacityBytes ||
			h.InitialCapacity%sector != 0 ||
			h.MaxCapacity == 0 ||
			h.MaxCapacity > RecoveryJournalMaxCapacityBytes ||
			h.MaxCapacity%sector != 0 ||
			h.InitialCapacity > h.MaxCapacity ||
			h.Capacity < h.InitialCapacity {
			return fmt.Errorf("%w: adaptive capacity bounds", ErrRecoveryJournalCorrupt)
		}
	} else if h.InitialCapacity != 0 || h.MaxCapacity != 0 {
		return fmt.Errorf("%w: non-adaptive header carries adaptive bounds", ErrRecoveryJournalCorrupt)
	}
	if h.RecycleCount == 0 {
		return fmt.Errorf("%w: recycle count", ErrRecoveryJournalCorrupt)
	}
	return nil
}

func validateRecoveryJournalGeometry(h RecoveryJournalHeader) error {
	if !validPhysicalPageSize(h.PageSize) {
		return fmt.Errorf("%w: page size", ErrRecoveryJournalCorrupt)
	}
	if h.SectorSize != RecoveryJournalMinSectorSize && h.SectorSize != RecoveryJournalPackedAlignment ||
		h.SectorSize > h.PageSize || h.PageSize%h.SectorSize != 0 {
		return fmt.Errorf("%w: sector size", ErrRecoveryJournalCorrupt)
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
	checksum := PageChecksum(sector[:RecoveryJournalHeaderSize-8])
	binary.LittleEndian.PutUint32(sector[RecoveryJournalHeaderSize-8:RecoveryJournalHeaderSize-4], checksum)
	binary.LittleEndian.PutUint32(sector[RecoveryJournalHeaderSize-4:], ^checksum)
	return sector, nil
}

// DecodeRecoveryJournalHeader validates one header sector and returns its
// value-only identity and geometry. A cleanly-truncated (all-zero) header
// sector reports ErrRecoveryJournalCorrupt with the zero-magic path so callers
// can distinguish an uninitialized file from a live one.
func DecodeRecoveryJournalHeader(src []byte) (RecoveryJournalHeader, error) {
	if len(src) < RecoveryJournalHeaderSize {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: short header", ErrRecoveryJournalCorrupt)
	}
	src = src[:RecoveryJournalHeaderSize]
	if string(src[0:8]) != recoveryJournalMagic {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: magic", ErrRecoveryJournalCorrupt)
	}
	checksum := binary.LittleEndian.Uint32(src[RecoveryJournalHeaderSize-8 : RecoveryJournalHeaderSize-4])
	if binary.LittleEndian.Uint32(src[RecoveryJournalHeaderSize-4:]) != ^checksum ||
		PageChecksum(src[:RecoveryJournalHeaderSize-8]) != checksum {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: checksum", ErrRecoveryJournalCorrupt)
	}
	format := binary.LittleEndian.Uint32(src[8:12])
	if format != RecoveryJournalFormat ||
		binary.LittleEndian.Uint32(src[12:16]) != RecoveryJournalHeaderSize {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: format or header size", ErrRecoveryJournalCorrupt)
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
	extended := flags&recoveryJournalFlagExtendedImage != 0
	if flags&^allowed != 0 || extended != (h.Capacity > RecoveryJournalMaxCapacityBytes) {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: header flags", ErrRecoveryJournalCorrupt)
	}
	h.SealedCapacity = flags&recoveryJournalFlagSealedCapacity != 0
	h.PortableCapacity = flags&recoveryJournalFlagPortableCapacity != 0
	h.AdaptiveCapacity = flags&recoveryJournalFlagAdaptiveCapacity != 0
	if h.AdaptiveCapacity {
		h.MaxCapacity = binary.LittleEndian.Uint64(src[92:100])
		h.InitialCapacity = binary.LittleEndian.Uint64(src[100:108])
	} else if !allZero(src[92:108]) {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: header reserved bytes", ErrRecoveryJournalCorrupt)
	}
	reserved := 108
	if flags&recoveryJournalFlagImageProof != 0 {
		copy(h.ImageProof[:], src[108:140])
		if h.ImageProof == ([32]byte{}) {
			return RecoveryJournalHeader{}, fmt.Errorf("%w: empty image proof", ErrRecoveryJournalCorrupt)
		}
		reserved = 140
	}
	if !allZero(src[reserved : RecoveryJournalHeaderSize-8]) {
		return RecoveryJournalHeader{}, fmt.Errorf("%w: header reserved bytes", ErrRecoveryJournalCorrupt)
	}
	if err := validateRecoveryJournalHeader(h); err != nil {
		return RecoveryJournalHeader{}, err
	}
	return h, nil
}

// recoveryJournalHeaderAuthenticated reports whether a complete header sector
// carries a self-consistent checksum and complement. Header selection may
// ignore an uninitialized or torn alternate slot, but it must never fall back
// past a checksum-authenticated semantic error: doing so could select an older
// capacity/base and hide records acknowledged under the newer header.
func recoveryJournalHeaderAuthenticated(src []byte) bool {
	if len(src) < RecoveryJournalHeaderSize {
		return false
	}
	src = src[:RecoveryJournalHeaderSize]
	checksum := binary.LittleEndian.Uint32(
		src[RecoveryJournalHeaderSize-8 : RecoveryJournalHeaderSize-4],
	)
	return binary.LittleEndian.Uint32(src[RecoveryJournalHeaderSize-4:]) == ^checksum &&
		PageChecksum(src[:RecoveryJournalHeaderSize-8]) == checksum
}

// sealRecoveryRecordTail terminates a framed record with an 8-byte
// epoch-inverted sentinel guard when padding holds at least 8 bytes, avoiding
// full-sector zero-filling on small OLTP commits. Sub-8-byte remainders (such
// as packed 8-byte alignment) are cleared in a single write. Decoders bound
// every record by its prefix lengths and authenticate [crc32c, ^crc32c]; bytes
// past bodyEnd+8 are never read as record payload.
func sealRecoveryRecordTail(buf []byte, bodyEnd int, generation uint64, checksum uint32) {
	tail := buf[bodyEnd+RecoveryJournalRecordTrailerSize:]
	if len(tail) == 0 {
		return
	}
	if len(tail) < 8 {
		clear(tail)
		return
	}
	sentinel := ^(generation ^ (uint64(checksum)<<32 | uint64(^checksum)))
	binary.LittleEndian.PutUint64(tail[:8], sentinel)
}

// writeRecoveryRecordPrefix writes the 32-byte VRED record header into dst.
// Callers must guarantee len(dst) >= RecoveryJournalRecordPrefixSize.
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

// writeRecoveryRecordTrailer writes [crc32c, ^crc32c] and seals trailing padding.
// Callers must guarantee len(dst) >= bodyEnd+RecoveryJournalRecordTrailerSize.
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
func EncodeRecoveryRecord(
	dst []byte, sectorSize uint32, rec RecoveryRecord,
) (int, error) {
	if rec.Sequence == 0 || rec.Generation == 0 {
		return 0, fmt.Errorf("%w: zero sequence or generation", ErrInvalidWrite)
	}
	if rec.Kind != recoveryRecordKindPut && rec.Kind != recoveryRecordKindDelete &&
		rec.Kind != recoveryRecordKindFieldDelta {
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
	padded, ok := checkedRecoveryRecordPadded(
		sectorSize, len(rec.Key), len(rec.Value),
	)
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
	checksum := PageChecksum(buf[:cursor])
	writeRecoveryRecordTrailer(buf, cursor, rec.Generation, checksum)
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
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"record sequence space exhausted",
		)
	}
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return RecoveryRecord{}, 0, recoveryJournalTailError("short record")
	}
	magic := binary.LittleEndian.Uint32(src[0:4])
	if magic != recoveryRecordMagic {
		if recoveryRecordHasAuthenticatedCurrentLayout(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				"checksum-valid non-current record domain",
			)
		}
		return RecoveryRecord{}, 0, errRecoveryTailMagic
	}
	kind := binary.LittleEndian.Uint16(src[4:6])
	if kind == recoveryRecordKindBatch ||
		kind == recoveryRecordKindDeltaBatch {
		return decodeRecoveryBatchRecord(
			src, sectorSize, expectedSequence, kind, scratch, discard,
		)
	}
	if kind == recoveryRecordKindCompressedBatch ||
		kind == recoveryRecordKindCompressedDeltaBatch {
		return decodeRecoveryCompressedBatchRecord(
			src, sectorSize, expectedSequence, kind, scratch, vjwSc, discard,
		)
	}
	if kind == recoveryRecordKindConditionalBatch {
		return decodeRecoveryConditionalBatchRecord(
			src, sectorSize, expectedSequence, scratch, discard,
		)
	}
	sequence := binary.LittleEndian.Uint64(src[8:16])
	if sequence != expectedSequence && sequence != 0 {
		return RecoveryRecord{}, 0, recoveryJournalTailError("sequence")
	}
	if kind != recoveryRecordKindPut && kind != recoveryRecordKindDelete &&
		kind != recoveryRecordKindFieldDelta &&
		recoveryRecordHasAuthenticatedCurrentLayout(src) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid unknown record kind",
		)
	}
	generation := binary.LittleEndian.Uint64(src[16:24])
	keyLen := binary.LittleEndian.Uint32(src[24:28])
	valueLen := binary.LittleEndian.Uint32(src[28:32])
	keyStart := uint64(RecoveryJournalRecordPrefixSize)
	valueStart := keyStart + uint64(keyLen)
	bodyEnd := valueStart + uint64(valueLen)
	if bodyEnd+RecoveryJournalRecordTrailerSize > uint64(len(src)) {
		return RecoveryRecord{}, 0, recoveryJournalTailError("length overruns region")
	}
	checksum := PageChecksum(src[:bodyEnd])
	stored := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	if stored != checksum ||
		binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) != ^checksum {
		if recoveryBatchLayoutAuthenticated(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				"standalone kind authenticates batch layout",
			)
		}
		return RecoveryRecord{}, 0, recoveryJournalTailError("checksum")
	}
	if sequence == 0 || generation == 0 || keyLen == 0 ||
		binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid standalone record framing",
		)
	}
	if kind != recoveryRecordKindPut && kind != recoveryRecordKindDelete &&
		kind != recoveryRecordKindFieldDelta {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid standalone record kind",
		)
	}
	if kind == recoveryRecordKindFieldDelta {
		if _, _, _, valid := DecodeRecoveryFieldDeltaValue(src[valueStart:bodyEnd]); !valid {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				"checksum-valid field-delta record value",
			)
		}
	}
	padded, ok := checkedRecoveryPadRaw(
		sectorSize, bodyEnd+RecoveryJournalRecordTrailerSize,
	)
	if !ok {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid padded record length",
		)
	}
	rec := RecoveryRecord{
		Sequence:   sequence,
		Generation: generation,
		Kind:       kind,
		Key:        src[keyStart:valueStart],
		Value:      src[valueStart:bodyEnd],
	}
	return rec, padded, nil
}

// recoveryRecordHasAuthenticatedCurrentLayout distinguishes arbitrary/torn
// tail bytes from a complete checksummed current record whose authenticated
// kind word was forged or corrupted. Silently truncating the latter could omit
// an acknowledged mutation. The layouts are bounded by their own u32 framing;
// this helper authenticates only and leaves semantic validation to the decoder
// selected by the actual kind.
func recoveryRecordHasAuthenticatedCurrentLayout(src []byte) bool {
	return recoveryStandaloneLayoutAuthenticated(src) ||
		recoveryBatchLayoutAuthenticated(src)
}

func recoveryRecordChecksumValidAt(src []byte, bodyEnd uint64) bool {
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return false
	}
	if bodyEnd+RecoveryJournalRecordTrailerSize > uint64(len(src)) {
		return false
	}
	checksum := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	return binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) == ^checksum &&
		PageChecksum(src[:bodyEnd]) == checksum
}

func recoveryStandaloneLayoutAuthenticated(src []byte) bool {
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return false
	}
	// Standalone Put/Delete layout.
	standaloneEnd := uint64(RecoveryJournalRecordPrefixSize) +
		uint64(binary.LittleEndian.Uint32(src[24:28])) +
		uint64(binary.LittleEndian.Uint32(src[28:32]))
	return recoveryRecordChecksumValidAt(src, standaloneEnd)
}

func recoveryBatchLayoutAuthenticated(src []byte) bool {
	if len(src) < RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize {
		return false
	}
	// Batch, DeltaBatch, and ConditionalBatch share the bodyLen word.
	batchEnd := uint64(RecoveryJournalRecordPrefixSize) +
		uint64(binary.LittleEndian.Uint32(src[28:32]))
	return recoveryRecordChecksumValidAt(src, batchEnd)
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
	case recoveryRecordKindBatch:
		if !recoveryBatchEntriesAllowed(rec.Kind, rec.Entries) {
			return recoveryJournalSemanticError(
				"atomic batch entries are not canonical unique-key order",
			)
		}
		return nil
	case recoveryRecordKindDeltaBatch:
		if len(rec.Entries) == 0 ||
			rec.Generation < uint64(len(rec.Entries)) {
			return recoveryJournalSemanticError(
				"invalid delta-batch generation range",
			)
		}
		for i := range rec.Entries {
			if rec.Entries[i].Kind != recoveryRecordKindPut &&
				rec.Entries[i].Kind != recoveryRecordKindDelete &&
				rec.Entries[i].Kind != recoveryRecordKindStampedPut &&
				rec.Entries[i].Kind != recoveryRecordKindFieldDelta {
				return recoveryJournalSemanticError(
					"unsupported delta-batch entry",
				)
			}
		}
		return nil
	case recoveryRecordKindConditionalBatch:
		if !recoveryBatchEntriesAllowed(rec.Kind, rec.Entries) {
			return recoveryJournalSemanticError(
				"conditional batch entries are not canonical unique-key order",
			)
		}
		return nil
	default:
		return recoveryJournalSemanticError("unsupported record kind")
	}
}

package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/imageblock"
)

// The recovery journal is a bounded redo log kept in a SEPARATE preallocated
// file beside the store. It exists only to make a DurabilitySync in-place value
// replacement durable with one bounded append plus one sync, instead of the
// full copy-on-write chain and two ordered barriers a per-mutation root
// publication pays. Readers never consult it: visibility comes from the
// canonical frames exactly as before, and the journal is write-only until crash
// recovery replays it.
//
// It is a separate file, never an in-store region, because fdatasync flushes
// every dirty page of the file it is called on; a journal region inside the
// store file would drag concurrently pre-written checkpoint pages into every
// acknowledgement sync and make the acknowledgement latency unpredictable. A
// dedicated file keeps the sync domain to the journal's own preallocated pages,
// which is the same reason every production WAL is a separate file.
//
// Lifetime: a checkpoint materializes the dirty frames, publishes the alternate
// root, then recycles the journal head past the checkpointed generation in the
// same publication. Steady state without crashes never reads a record back.
//
// Durability protocol per record:
//
//  1. The mutation is applied to the canonical in-memory frames exactly as
//     buffered-visible mode does (an in-place same-size patch). Only that
//     eligibility class uses the journal; a ref-changing write falls back to
//     the ordinary full-chain sync path.
//  2. One redo record — sequence, generation, key, value, CRC — is appended at
//     the write cursor. The record is padded to the durable damage granule so a
//     torn append can only damage its own tail, never the previous record's
//     already-synced bytes.
//  3. The mode's sync primitive runs on the journal file alone
//     (F_FULLFSYNC-class for the power-safe lane, fdatasync-class for the
//     ordinary-filesystem lane). Acknowledgement returns after that single sync.
//
// Recovery selects the newest valid store root, opens the paired journal, and
// validates the complete live window before replay. Record-kind semantics then
// decide which covered prefix can be skipped. A torn or reordered append tail
// truncates before its incomplete record; checksum-authenticated semantic
// failures stop recovery.
//
// An atomic batch record (recoveryRecordKindBatch) is the group-commit form of
// the same protocol: one sequence, one generation, and an ordered list of put
// or delete entries, all under a single CRC and made durable by one append plus
// one sync. A delta batch (recoveryRecordKindDeltaBatch) instead carries one
// put/delete entry per consecutive generation.
// Because the whole record is framed by that one CRC, append recovery admits
// the complete logical record or truncates before it. Applying an admitted
// record may checkpoint in bounded prefixes during private recovery; the live
// journal remains until the full record is consumed.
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
type RecoveryJournalHeader struct {
	Format         uint32
	StoreID        [16]byte
	JournalID      [16]byte
	PageSize       uint32
	SectorSize     uint32
	BaseGeneration uint64
	BaseSequence   uint64
	Capacity       uint64
	// SealedCapacity requires an exact-size journal; allocation is strict unless
	// PortableCapacity is explicitly set.
	// The bit is immutable across recycle and disables capacity growth.
	SealedCapacity bool
	// PortableCapacity retains the exact sealed size without requiring private
	// physical reservation. It is valid only with SealedCapacity.
	PortableCapacity bool
	// AdaptiveCapacity enables compact initial preallocation (InitialCapacity,
	// defaulting to 64 KiB clamped to MaxCapacity), automatic crash-safe
	// geometric growth on append up to MaxCapacity (64 KiB -> 256 KiB -> 1 MiB
	// -> MaxCapacity), and automatic truncation back to InitialCapacity on clean
	// recycle. It is mutually exclusive with SealedCapacity/PortableCapacity.
	AdaptiveCapacity bool
	// InitialCapacity is the compact starting and post-recycle capacity for an
	// AdaptiveCapacity journal. Must be zero when AdaptiveCapacity is false.
	InitialCapacity uint64
	// MaxCapacity is the upper capacity ceiling for an AdaptiveCapacity journal
	// before Append reports ErrRecoveryJournalFull. Must be zero when
	// AdaptiveCapacity is false.
	MaxCapacity uint64
	// RecycleCount is strictly monotonic across header publications (recycle or
	// capacity growth). Recovery selects the semantically valid header slot with
	// the highest count. A checksum-invalid torn publication may fall back; a
	// checksum-authenticated semantic error fails closed.
	RecycleCount uint64
	// ImageProof binds a recycled base to an exact publisher checkpoint.
	ImageProof [32]byte `json:",omitzero"`
}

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

func recoveryBatchEntriesAllowed(
	recordKind uint16, entries []RecoveryBatchEntry,
) bool {
	if recordKind != recoveryRecordKindBatch &&
		recordKind != recoveryRecordKindDeltaBatch &&
		recordKind != recoveryRecordKindConditionalBatch {
		return false
	}
	for i := range entries {
		if !recoveryBatchEntryKindAllowed(recordKind, entries[i].Kind) {
			return false
		}
		if recordKind != recoveryRecordKindDeltaBatch && i != 0 &&
			bytes.Compare(entries[i-1].Key, entries[i].Key) >= 0 {
			return false
		}
	}
	return true
}

func recoveryBatchEntryKindAllowed(recordKind, entryKind uint16) bool {
	switch recordKind {
	case recoveryRecordKindBatch, recoveryRecordKindConditionalBatch,
		recoveryRecordKindDeltaBatch:
		return entryKind == recoveryRecordKindPut ||
			entryKind == recoveryRecordKindDelete ||
			entryKind == recoveryRecordKindStampedPut ||
			entryKind == recoveryRecordKindFieldDelta
	default:
		return false
	}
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

// recoveryBatchEntryWellFormed checks the value grammar an entry kind fixes.
func recoveryBatchEntryWellFormed(kind uint16, value []byte) bool {
	switch kind {
	case recoveryRecordKindStampedPut:
		_, _, ok := decodeRecoveryStampedValue(value)
		return ok
	case recoveryRecordKindFieldDelta:
		_, _, _, ok := DecodeRecoveryFieldDeltaValue(value)
		return ok
	default:
		return true
	}
}

func checkedRecoveryBatchBodyAdd(
	body, keyLen, valueLen uint64,
) (uint64, bool) {
	wireLimit := uint64(^uint32(0))
	if keyLen == 0 || keyLen > wireLimit || valueLen > wireLimit {
		return 0, false
	}
	next, ok := checkedSizeAdd(
		body, RecoveryBatchEntryHeaderSize, wireLimit,
	)
	if !ok {
		return 0, false
	}
	next, ok = checkedSizeAdd(next, keyLen, wireLimit)
	if !ok {
		return 0, false
	}
	return checkedSizeAdd(next, valueLen, wireLimit)
}

// checkedRecoveryBatchBodyLen sums the framed length of every entry in a batch
// record without allowing the uint32 body field or native int to wrap.
func checkedRecoveryBatchBodyLen(
	entries []RecoveryBatchEntry,
) (uint64, bool) {
	if len(entries) == 0 || uint64(len(entries)) > uint64(^uint32(0)) {
		return 0, false
	}
	var body uint64
	for i := range entries {
		if entries[i].Kind != recoveryRecordKindPut &&
			entries[i].Kind != recoveryRecordKindDelete &&
			entries[i].Kind != recoveryRecordKindStampedPut &&
			entries[i].Kind != recoveryRecordKindFieldDelta ||
			!recoveryBatchEntryWellFormed(entries[i].Kind, entries[i].Value) {
			return 0, false
		}
		var ok bool
		body, ok = checkedRecoveryBatchBodyAdd(
			body,
			uint64(len(entries[i].Key)),
			uint64(len(entries[i].Value)),
		)
		if !ok {
			return 0, false
		}
	}
	return body, true
}

func checkedRecoveryBatchRecordPaddedSize(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (int, bool) {
	if !recoveryBatchEntriesAllowed(recoveryRecordKindBatch, entries) {
		return 0, false
	}
	body, ok := checkedRecoveryBatchBodyLen(entries)
	if !ok {
		return 0, false
	}
	return checkedRecoveryBatchRecordPaddedSizeForBody(sectorSize, body)
}

func checkedRecoveryBatchRecordPaddedSizeForBody(
	sectorSize uint32, body uint64,
) (int, bool) {
	raw := uint64(
		RecoveryJournalRecordPrefixSize +
			RecoveryJournalRecordTrailerSize,
	)
	raw, ok := checkedSizeAdd(raw, body, uint64(maxIntValue))
	if !ok {
		return 0, false
	}
	return checkedRecoveryPadRaw(sectorSize, raw)
}

// RecoveryBatchPlan is an opaque, allocation-free sizing result for one batch
// record. Preparing once lets a caller use the same validated layout for its
// capacity decision, append, and byte accounting instead of rescanning every
// entry at each step. A plan is bound to the authenticated top-level record
// kind that prepared it, preventing a consecutive-generation delta plan from
// crossing into a one-generation atomic append. Its fields are deliberately
// private: only this package can mint an accepted layout.
type RecoveryBatchPlan struct {
	recordKind uint16
	sectorSize uint32
	entryCount int
	bodyLen    uint64
	padded     int
}

// PaddedSize returns the exact sector-padded bytes the prepared batch consumes.
func (p RecoveryBatchPlan) PaddedSize() int { return p.padded }

func prepareRecoveryBatch(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(
		recoveryRecordKindBatch, sectorSize, entries,
	)
}

func prepareRecoveryDeltaBatch(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(
		recoveryRecordKindDeltaBatch, sectorSize, entries,
	)
}

func prepareRecoveryBatchForKind(
	recordKind uint16, sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	if !recoveryBatchEntriesAllowed(recordKind, entries) {
		return RecoveryBatchPlan{}, false
	}
	body, ok := checkedRecoveryBatchBodyLen(entries)
	if !ok {
		return RecoveryBatchPlan{}, false
	}
	padded, ok := checkedRecoveryBatchRecordPaddedSizeForBody(
		sectorSize, body,
	)
	if !ok {
		return RecoveryBatchPlan{}, false
	}
	return RecoveryBatchPlan{
		recordKind: recordKind,
		sectorSize: sectorSize,
		entryCount: len(entries),
		bodyLen:    body,
		padded:     padded,
	}, true
}

func (p RecoveryBatchPlan) validFor(
	sectorSize uint32, entryCount int,
) bool {
	if (p.recordKind != recoveryRecordKindBatch &&
		p.recordKind != recoveryRecordKindDeltaBatch &&
		p.recordKind != recoveryRecordKindConditionalBatch) ||
		p.sectorSize != sectorSize || p.entryCount != entryCount ||
		p.entryCount <= 0 || p.bodyLen > uint64(^uint32(0)) ||
		p.padded <= 0 {
		return false
	}
	padded, ok := checkedRecoveryBatchRecordPaddedSizeForBody(
		p.sectorSize, p.bodyLen,
	)
	return ok && padded == p.padded
}

func (p RecoveryBatchPlan) validForKind(
	recordKind uint16, sectorSize uint32, entryCount int,
) bool {
	return p.recordKind == recordKind &&
		p.validFor(sectorSize, entryCount)
}

func recoveryBatchEntryArenaFits(entryCount uint64) bool {
	_, ok := checkedSizeMul(
		entryCount,
		uint64(unsafe.Sizeof(RecoveryBatchEntry{})),
		uint64(maxIntValue),
	)
	return ok
}

// RecoveryBatchRecordPaddedSize returns the on-disk byte cost of one batch
// record carrying entries, padded to the sector granule. A store sizes a batch's
// journal reservation from this so one Update maps to one bounded append.
// Unrepresentable inputs saturate at the largest int, matching
// RecoveryRecordPaddedSize's fail-closed sizing contract.
func RecoveryBatchRecordPaddedSize(sectorSize uint32, entries []RecoveryBatchEntry) int {
	padded, ok := checkedRecoveryBatchRecordPaddedSize(sectorSize, entries)
	if !ok {
		return maxIntValue
	}
	return padded
}

// RecoveryDeltaBatchRecordPaddedSize returns the on-disk byte cost of one
// consecutive-generation put/delete delta batch.

// RecoveryBatchRecordPaddedSizeForPayload returns the exact padded record size
// for a batch with entryCount fixed entry headers and totalPayloadBytes bytes
// after those headers. That payload is the sum of key and value bytes. Invalid
// or unrepresentable inputs saturate at the largest int.
func RecoveryBatchRecordPaddedSizeForPayload(
	sectorSize uint32, entryCount, totalPayloadBytes int,
) int {
	if entryCount <= 0 || totalPayloadBytes < 0 {
		return maxIntValue
	}
	count := uint64(entryCount)
	payload := uint64(totalPayloadBytes)
	wireLimit := uint64(^uint32(0))
	if count > wireLimit {
		return maxIntValue
	}
	body, ok := checkedSizeMul(
		count, RecoveryBatchEntryHeaderSize, wireLimit,
	)
	if !ok {
		return maxIntValue
	}
	body, ok = checkedSizeAdd(body, payload, wireLimit)
	if !ok {
		return maxIntValue
	}
	raw := uint64(
		RecoveryJournalRecordPrefixSize +
			RecoveryJournalRecordTrailerSize,
	)
	raw, ok = checkedSizeAdd(raw, body, uint64(maxIntValue))
	if !ok {
		return maxIntValue
	}
	padded, ok := checkedRecoveryPadRaw(sectorSize, raw)
	if !ok {
		return maxIntValue
	}
	return padded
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
	binary.LittleEndian.PutUint32(buf[0:4], recoveryRecordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], rec.Kind)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], rec.Sequence)
	binary.LittleEndian.PutUint64(buf[16:24], rec.Generation)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(rec.Key)))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(rec.Value)))
	cursor := RecoveryJournalRecordPrefixSize
	cursor += copy(buf[cursor:], rec.Key)
	cursor += copy(buf[cursor:], rec.Value)
	checksum := PageChecksum(buf[:cursor])
	binary.LittleEndian.PutUint32(buf[cursor:cursor+4], checksum)
	binary.LittleEndian.PutUint32(buf[cursor+4:cursor+8], ^checksum)
	if cursor+8 < len(buf) {
		clear(buf[cursor+8:])
	}
	return padded, nil
}

func encodeRecoveryBatchRecordPrepared(
	dst []byte, sectorSize uint32, rec RecoveryRecord,
	plan RecoveryBatchPlan,
) (int, error) {
	if rec.Sequence == 0 || rec.Generation == 0 {
		return 0, fmt.Errorf("%w: zero sequence or generation", ErrInvalidWrite)
	}
	if rec.Kind != recoveryRecordKindBatch &&
		rec.Kind != recoveryRecordKindDeltaBatch ||
		!plan.validForKind(rec.Kind, sectorSize, len(rec.Entries)) ||
		!recoveryBatchEntriesAllowed(rec.Kind, rec.Entries) {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	if rec.Kind == recoveryRecordKindDeltaBatch &&
		rec.Generation < uint64(len(rec.Entries)) {
		return 0, fmt.Errorf("%w: delta batch generation range", ErrInvalidWrite)
	}
	if len(dst) < plan.padded {
		return 0, fmt.Errorf("%w: batch record buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), plan.padded)
	}
	buf := dst[:plan.padded]
	binary.LittleEndian.PutUint32(buf[0:4], recoveryRecordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], rec.Kind)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], rec.Sequence)
	binary.LittleEndian.PutUint64(buf[16:24], rec.Generation)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(rec.Entries)))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(plan.bodyLen))
	cursor := uint64(RecoveryJournalRecordPrefixSize)
	bodyEnd := cursor + plan.bodyLen
	for i := range rec.Entries {
		entry := rec.Entries[i]
		if len(entry.Key) == 0 ||
			uint64(len(entry.Key)) > uint64(^uint32(0)) ||
			uint64(len(entry.Value)) > uint64(^uint32(0)) {
			return 0, fmt.Errorf("%w: batch entry key or value length", ErrInvalidWrite)
		}
		entryEnd := cursor + RecoveryBatchEntryHeaderSize +
			uint64(len(entry.Key)) + uint64(len(entry.Value))
		if entryEnd > bodyEnd {
			return 0, fmt.Errorf("%w: batch plan no longer matches entries", ErrInvalidWrite)
		}
		binary.LittleEndian.PutUint16(buf[cursor:cursor+2], entry.Kind)
		buf[cursor+2], buf[cursor+3] = 0, 0
		binary.LittleEndian.PutUint32(buf[cursor+4:cursor+8], uint32(len(entry.Key)))
		binary.LittleEndian.PutUint32(buf[cursor+8:cursor+12], uint32(len(entry.Value)))
		cursor += RecoveryBatchEntryHeaderSize
		cursor += uint64(copy(buf[cursor:], entry.Key))
		cursor += uint64(copy(buf[cursor:], entry.Value))
	}
	if cursor != bodyEnd {
		return 0, fmt.Errorf("%w: batch plan no longer matches entries", ErrInvalidWrite)
	}
	checksum := PageChecksum(buf[:cursor])
	binary.LittleEndian.PutUint32(buf[cursor:cursor+4], checksum)
	binary.LittleEndian.PutUint32(buf[cursor+4:cursor+8], ^checksum)
	if cursor+8 < uint64(len(buf)) {
		clear(buf[cursor+8:])
	}
	return plan.padded, nil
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

// decodeRecoveryBatchRecord validates one batch record at the start of src. The
// single CRC over the prefix and every framed entry makes append admission
// all-or-nothing: a torn append damages the record's own tail, the CRC fails,
// and replay truncates before any entry from that record is admitted.
func decodeRecoveryBatchRecord(
	src []byte, sectorSize uint32, expectedSequence uint64,
	recordKind uint16, scratch []RecoveryBatchEntry, discard bool,
) (RecoveryRecord, int, error) {
	if recordKind != recoveryRecordKindBatch &&
		recordKind != recoveryRecordKindDeltaBatch {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"unsupported batch record kind",
		)
	}
	sequence := binary.LittleEndian.Uint64(src[8:16])
	generation := binary.LittleEndian.Uint64(src[16:24])
	entryCount := binary.LittleEndian.Uint32(src[24:28])
	bodyLen := binary.LittleEndian.Uint32(src[28:32])
	if sequence != expectedSequence && sequence != 0 {
		return RecoveryRecord{}, 0, recoveryJournalTailError("batch sequence")
	}
	bodyEnd := uint64(RecoveryJournalRecordPrefixSize) + uint64(bodyLen)
	if bodyEnd+RecoveryJournalRecordTrailerSize > uint64(len(src)) {
		return RecoveryRecord{}, 0, recoveryJournalTailError("batch length overruns region")
	}
	checksum := PageChecksum(src[:bodyEnd])
	stored := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	if stored != checksum ||
		binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) != ^checksum {
		if recoveryStandaloneLayoutAuthenticated(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				"batch kind authenticates standalone layout",
			)
		}
		return RecoveryRecord{}, 0, recoveryJournalTailError("batch checksum")
	}
	if sequence == 0 || generation == 0 || entryCount == 0 ||
		binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid batch framing",
		)
	}
	// Every entry has a fixed header and a non-empty key. Prove the peer-chosen
	// count fits both the framed body and native slice capacity before make;
	// otherwise a tiny checksummed body could request a multi-gigabyte arena.
	if uint64(entryCount) >
		uint64(bodyLen)/(RecoveryBatchEntryHeaderSize+1) ||
		uint64(entryCount) > uint64(maxIntValue) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid batch entry count overruns body",
		)
	}
	if !recoveryBatchEntryArenaFits(uint64(entryCount)) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid batch entry arena overflows address space",
		)
	}
	entries, err := scanRecoveryEntries(src, RecoveryJournalRecordPrefixSize, bodyEnd, entryCount, recordKind, scratch, discard)
	if err != nil {
		return RecoveryRecord{}, 0, err
	}
	if recordKind == recoveryRecordKindDeltaBatch &&
		generation < uint64(entryCount) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid delta batch generation range",
		)
	}
	padded, ok := checkedRecoveryPadRaw(
		sectorSize, bodyEnd+RecoveryJournalRecordTrailerSize,
	)
	if !ok {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid padded batch length",
		)
	}
	rec := RecoveryRecord{
		Sequence:   sequence,
		Generation: generation,
		Kind:       recordKind,
		Entries:    entries,
	}
	return rec, padded, nil
}

// Callers have verified the checksum, entry count and arena size. Check
// ordering while walking the bytes so validation needs only the previous key.
func scanRecoveryEntries(src []byte, cursor, bodyEnd uint64, entryCount uint32, recordKind uint16, scratch []RecoveryBatchEntry, discard bool) ([]RecoveryBatchEntry, error) {
	entries := scratch[:0]
	if !discard && uint64(cap(entries)) < uint64(entryCount) {
		entries = make([]RecoveryBatchEntry, 0, entryCount)
	}
	var previous []byte
	for i := uint32(0); i < entryCount; i++ {
		if cursor+RecoveryBatchEntryHeaderSize > bodyEnd {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry header overruns",
			)
		}
		entryKind := binary.LittleEndian.Uint16(src[cursor : cursor+2])
		if binary.LittleEndian.Uint16(src[cursor+2:cursor+4]) != 0 ||
			!recoveryBatchEntryKindAllowed(recordKind, entryKind) {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry kind or reserved",
			)
		}
		keyLen := uint64(binary.LittleEndian.Uint32(src[cursor+4 : cursor+8]))
		valueLen := uint64(binary.LittleEndian.Uint32(src[cursor+8 : cursor+12]))
		if keyLen == 0 {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry key length",
			)
		}
		payloadStart := cursor + RecoveryBatchEntryHeaderSize
		keyStart := payloadStart
		valueStart := keyStart + keyLen
		entryEnd := valueStart + valueLen
		if entryEnd > bodyEnd {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry overruns body",
			)
		}
		if !recoveryBatchEntryWellFormed(entryKind, src[valueStart:entryEnd]) {
			return nil, recoveryJournalSemanticError(
				"checksum-valid stamped batch entry value",
			)
		}
		key := src[keyStart:valueStart]
		if recordKind != recoveryRecordKindDeltaBatch && i > 0 && bytes.Compare(previous, key) >= 0 {
			return nil, recoveryJournalSemanticError("batch entries are not in canonical unique-key order")
		}
		previous = key
		if !discard {
			entries = append(entries, RecoveryBatchEntry{Kind: entryKind, Key: key, Value: src[valueStart:entryEnd]})
		}
		cursor = entryEnd
	}
	if cursor != bodyEnd {
		return nil, recoveryJournalSemanticError(
			"checksum-valid batch body length mismatch",
		)
	}
	return entries, nil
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

type recoveryRecordFamily uint8

const (
	recoveryRecordFamilyEmpty recoveryRecordFamily = iota
	recoveryRecordFamilyAtomic
	recoveryRecordFamilyDelta
)

type recoveryConditionalChain struct {
	markerID [16]byte
	epoch    uint64
	lastTxn  uint64
	set      bool
}

func (chain recoveryConditionalChain) advance(
	rec RecoveryRecord,
) (recoveryConditionalChain, error) {
	if rec.Kind != recoveryRecordKindConditionalBatch {
		return chain, nil
	}
	if !chain.set {
		return recoveryConditionalChain{
			markerID: rec.Conditional.MarkerID,
			epoch:    rec.Conditional.MarkerEpoch,
			lastTxn:  rec.Conditional.TxnID,
			set:      true,
		}, nil
	}
	if rec.Conditional.MarkerID != chain.markerID ||
		rec.Conditional.MarkerEpoch != chain.epoch ||
		rec.Conditional.TxnID <= chain.lastTxn {
		return recoveryConditionalChain{}, recoveryJournalSemanticError(
			"conditional records do not share one marker epoch and increasing transaction ids",
		)
	}
	chain.lastTxn = rec.Conditional.TxnID
	return chain, nil
}

func recoveryRecordFamilyForKind(kind uint16) (recoveryRecordFamily, bool) {
	switch kind {
	case recoveryRecordKindPut, recoveryRecordKindDelete,
		recoveryRecordKindFieldDelta,
		recoveryRecordKindBatch, recoveryRecordKindConditionalBatch:
		return recoveryRecordFamilyAtomic, true
	case recoveryRecordKindDeltaBatch:
		return recoveryRecordFamilyDelta, true
	default:
		return recoveryRecordFamilyEmpty, false
	}
}

func recoveryRecordBuildsAfterBase(rec RecoveryRecord, count, baseGeneration uint64) bool {
	if rec.Kind != recoveryRecordKindDeltaBatch {
		return rec.Generation > baseGeneration
	}

	return count != 0 && rec.Generation >= count &&
		rec.Generation-count >= baseGeneration
}

func nextRecoveryRecordFamily(
	current recoveryRecordFamily, kind uint16,
) (recoveryRecordFamily, bool) {
	next, ok := recoveryRecordFamilyForKind(kind)
	if !ok || current != recoveryRecordFamilyEmpty && current != next {
		return recoveryRecordFamilyEmpty, false
	}
	return next, true
}

func validateRecoveryRecordInWindow(
	rec RecoveryRecord,
	count, baseGeneration uint64,
	current recoveryRecordFamily,
	deltaEndGeneration uint64,
	atomicLastGeneration uint64,
	atomicLastKind uint16,
) (recoveryRecordFamily, uint64, uint64, uint16, error) {
	if !recoveryRecordBuildsAfterBase(rec, count, baseGeneration) {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryJournalSemanticError(
			"record generation does not build beyond journal base",
		)
	}
	next, ok := nextRecoveryRecordFamily(current, rec.Kind)
	if !ok {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryJournalSemanticError(
			"mixed recovery-record families in one live window",
		)
	}
	if next == recoveryRecordFamilyAtomic {
		valid := false
		if current == recoveryRecordFamilyEmpty {
			valid = baseGeneration != ^uint64(0) &&
				rec.Generation == baseGeneration+1
		} else if rec.Generation == atomicLastGeneration {
			// A conditional prepare may abort without publishing its generation;
			// the immediately following record may therefore reuse it.
			valid = atomicLastKind == recoveryRecordKindConditionalBatch
		} else {
			valid = atomicLastGeneration != ^uint64(0) &&
				rec.Generation == atomicLastGeneration+1
		}
		if !valid {
			return recoveryRecordFamilyEmpty, 0, 0, 0,
				recoveryJournalSemanticError(
					"atomic records do not form a valid generation chain",
				)
		}
		return next, deltaEndGeneration, rec.Generation, rec.Kind, nil
	}
	chainEnd := baseGeneration
	if current == recoveryRecordFamilyDelta {
		chainEnd = deltaEndGeneration
	}

	firstGeneration := rec.Generation - count + 1
	if chainEnd == ^uint64(0) || firstGeneration != chainEnd+1 {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryJournalSemanticError(
			"delta batches do not form one contiguous generation chain",
		)
	}
	return next, rec.Generation, atomicLastGeneration, atomicLastKind, nil
}

func (rj *RecoveryJournal) validateAppendRecord(
	rec RecoveryRecord,
) (recoveryRecordFamily, uint64, uint64, uint16, recoveryConditionalChain, error) {
	if err := validateRecoveryRecord(rec); err != nil ||
		!recoveryRecordBuildsAfterBase(rec, uint64(len(rec.Entries)), rj.header.BaseGeneration) {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: record does not build beyond journal base", ErrInvalidWrite,
		)
	}
	next, deltaEnd, atomicLastGeneration, atomicLastKind, err :=
		validateRecoveryRecordInWindow(
			rec, uint64(len(rec.Entries)), rj.header.BaseGeneration, rj.family, rj.deltaEndGeneration,
			rj.atomicLastGeneration, rj.atomicLastKind,
		)
	if err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: invalid recovery-record window: %v", ErrInvalidWrite, err,
		)
	}
	conditional, err := rj.conditionalChain.advance(rec)
	if err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: invalid conditional chain: %v", ErrInvalidWrite, err,
		)
	}
	return next, deltaEnd, atomicLastGeneration, atomicLastKind, conditional, nil
}

// RecoveryJournal is the single-writer file-backed manager. It is owned by the
// table's serialized writer and is not safe for concurrent use, exactly
// like the durability device it complements.
type RecoveryJournal struct {
	// Invalidate outstanding image reads before a recycled window can be
	// overwritten. Ordinary appends and capacity growth preserve the prefix.
	imageEpoch atomic.Uint64
	// Only the opening scan sets this witness. It never advances on write.
	openedProof  [32]byte
	openedEnd    uint64
	foldOnReplay bool
	imageAnchor  *imageAnchor
	file         *os.File
	header       RecoveryJournalHeader
	// family is derived exclusively from authenticated live record kinds. One
	// unrecycled window is either atomic (kinds 1/2/3/4) or delta (kind 5), never
	// both; Recycle resets it with the window.
	family recoveryRecordFamily
	// deltaEndGeneration is the authenticated end of the current contiguous
	// kind-5 chain. It advances only after a successful append and resets to the
	// new base on recycle.
	deltaEndGeneration   uint64
	atomicLastGeneration uint64
	atomicLastKind       uint16
	conditionalChain     recoveryConditionalChain
	windowEnded          bool // see EndWindow
	// cursor is the in-memory byte offset within the record region (0-based
	// from the region start) where the next record will be appended. It is
	// derived by scanning on Open and reset to zero on Recycle; it is never
	// persisted, so an acknowledgement never writes header metadata.
	cursor uint64
	// nextSequence is the sequence the next appended record will carry.
	nextSequence uint64
	// headerSlot is the alternating slot the live header occupies. Recycle and
	// GrowCapacity write the opposite slot and flip this after sync succeeds.
	headerSlot    uint32
	scratch       []byte
	vjwRaw        []byte
	vjwComp       []byte
	vjwCompressor *lz4.Compressor
	replayScratch recoveryReplayScratch
	// journalSync and journalDataSync are injected so a fault seam can wrap the
	// real barriers; production wires the platform sync helpers.
	journalSync     func(*os.File) error
	journalDataSync func(*os.File) error
	journalBarrier  func(*os.File) error
	// syncs, when set, counts record and header fences; see SyncCounters.
	syncs *SyncCounters
	// deferral, when set and deferred, suspends record and header fences; see
	// SyncDeferral.
	deferral *SyncDeferral
	// writeAt is injected so a fault seam can intercept the append write.
	writeAt func(p []byte, off int64) (int, error)
	// bufferedWrites coalesces sequential record appends in user space until
	// the buffer fills or Flush/Sync/Replay/GrowCapacity/Close runs. writeBufMu
	// and hasBufferedBytes synchronize Flush called concurrently from group-
	// commit Sync against Recycle/writeRegionBytes without adding lock overhead
	// when bufferedWrites is disabled.
	bufferedWrites   atomic.Bool
	hasBufferedBytes atomic.Bool
	writeBufMu       sync.Mutex
	writeBuf         []byte
	writeBufOff      int64
	writeBufErr      error // of the last flush that failed
	// adaptivePowerSafe selects the header-sync barrier strength used when an
	// AdaptiveCapacity journal grows automatically on append. Defaults to true
	// (power-safe barrier) so tier transitions preserve full durability.
	adaptivePowerSafe       bool
	adaptiveWorkingCapacity uint64
}

const recoveryJournalWriteBufSize = 64 * 1024

// SetBufferedWrites enables or disables 64 KiB user-space write coalescing for
// record appends. Disabling flushes any buffered bytes immediately.
func (rj *RecoveryJournal) SetBufferedWrites(enabled bool) error {
	if rj == nil {
		return nil
	}
	rj.writeBufMu.Lock()
	defer rj.writeBufMu.Unlock()
	if !enabled {
		if err := rj.flushLocked(); err != nil {
			return err
		}
	}
	rj.bufferedWrites.Store(enabled)
	return nil
}

// Flush writes any buffered record bytes to the underlying file descriptor
// without issuing an OS fsync barrier.
func (rj *RecoveryJournal) Flush() error {
	if rj == nil || !rj.hasBufferedBytes.Load() {
		return nil
	}
	rj.writeBufMu.Lock()
	defer rj.writeBufMu.Unlock()
	return rj.flushLocked()
}

// flushLocked writes the buffer. The records in it can be of other writers than
// the caller, so after a failure every flush, and with it every sync, fails
// until a recycle drops the records.
func (rj *RecoveryJournal) flushLocked() error {
	if rj.writeBufErr != nil {
		return rj.writeBufErr
	}
	if len(rj.writeBuf) == 0 {
		rj.hasBufferedBytes.Store(false)
		return nil
	}
	rj.writeBufErr = writeRecoveryJournalFull(rj.writeAt, rj.writeBuf, rj.writeBufOff)
	rj.writeBuf = rj.writeBuf[:0]
	rj.hasBufferedBytes.Store(rj.writeBufErr != nil)
	return rj.writeBufErr
}

func (rj *RecoveryJournal) writeRegionBytes(data []byte, offset int64) error {
	if !rj.bufferedWrites.Load() {
		return writeRecoveryJournalFull(rj.writeAt, data, offset)
	}
	rj.writeBufMu.Lock()
	defer rj.writeBufMu.Unlock()
	if rj.writeBufErr != nil {
		return rj.writeBufErr
	}
	if len(rj.writeBuf) > 0 && rj.writeBufOff+int64(len(rj.writeBuf)) != offset {
		if err := rj.flushLocked(); err != nil {
			return err
		}
	}
	if len(rj.writeBuf)+len(data) > recoveryJournalWriteBufSize {
		if len(rj.writeBuf) > 0 {
			if err := rj.flushLocked(); err != nil {
				return err
			}
		}
		if len(data) >= recoveryJournalWriteBufSize {
			return writeRecoveryJournalFull(rj.writeAt, data, offset)
		}
	}
	if rj.writeBuf == nil {
		rj.writeBuf = make([]byte, 0, recoveryJournalWriteBufSize)
	}
	if len(rj.writeBuf) == 0 {
		rj.writeBufOff = offset
	}
	rj.writeBuf = append(rj.writeBuf, data...)
	rj.hasBufferedBytes.Store(len(rj.writeBuf) > 0)
	return nil
}

// RecoveryJournalPairing is an external exact identity and recovery-epoch
// assertion. Mutable open validates it immediately after header selection,
// before allocation proof or record scanning.
type RecoveryJournalPairing struct {
	StoreID        [16]byte
	JournalID      [16]byte
	PageSize       uint32
	RootGeneration uint64
}

// RecoveryJournalOpenOptions supplies external exact assertions. A zero
// SealedCapacityBytes requires an ordinary unsealed journal. A non-zero value
// requires the persisted sealed bit and an exact record-region byte match.
// Pairing, when non-nil, is checked before either allocation proof or scan.
type RecoveryJournalOpenOptions struct {
	SealedCapacityBytes uint64
	// AllowPortableCapacity also accepts the weaker, explicitly marked allocation.
	AllowPortableCapacity bool
	Pairing               *RecoveryJournalPairing
}

var recoveryJournalScanTail = func(journal *RecoveryJournal) error {
	return journal.scanTail()
}

// RecoveryJournalInspection is a read-only offline scan. It never proves
// physical allocation and exposes no append, sync, recycle, or growth method,
// so it cannot be confused with a qualified mutable journal handle.
type RecoveryJournalInspection struct {
	journal *RecoveryJournal
}

// Pair applies the recovery gate mutable open applies: it fails unless the
// inspected header pairs with the store root described by pairing. Offline
// verification uses it to report a bundle that open would refuse.
func (i *RecoveryJournalInspection) Pair(pairing RecoveryJournalPairing) error {
	return pairRecoveryJournalHeader(i.Header(), pairing)
}

func (i *RecoveryJournalInspection) Header() RecoveryJournalHeader {
	if i == nil || i.journal == nil {
		return RecoveryJournalHeader{}
	}
	return i.journal.Header()
}

func (i *RecoveryJournalInspection) Cursor() uint64 {
	if i == nil || i.journal == nil {
		return 0
	}
	return i.journal.Cursor()
}

func (i *RecoveryJournalInspection) BaseGeneration() uint64 {
	if i == nil || i.journal == nil {
		return 0
	}
	return i.journal.BaseGeneration()
}

// LastConditional returns the last prepare in the accepted window.
// Opening validates that all prepares share a marker and epoch and have
// increasing IDs. This summary carries no commit decision.
func (rj *RecoveryJournal) LastConditional() (RecoveryConditionalHeader, bool) {
	if rj == nil || !rj.conditionalChain.set {
		return RecoveryConditionalHeader{}, false
	}
	chain := rj.conditionalChain
	return RecoveryConditionalHeader{MarkerID: chain.markerID, MarkerEpoch: chain.epoch, TxnID: chain.lastTxn}, true
}

func (i *RecoveryJournalInspection) LastConditional() (RecoveryConditionalHeader, bool) {
	if i == nil {
		return RecoveryConditionalHeader{}, false
	}
	return i.journal.LastConditional()
}

func (i *RecoveryJournalInspection) Replay(
	afterGeneration uint64,
	apply func(RecoveryRecord) error,
) error {
	if i == nil || i.journal == nil {
		return fmt.Errorf("%w: closed recovery journal inspection", ErrInvalidWrite)
	}
	return i.journal.Replay(afterGeneration, apply)
}

func (i *RecoveryJournalInspection) Close() error {
	if i == nil || i.journal == nil {
		return nil
	}
	err := i.journal.Close()
	i.journal = nil
	return err
}

func roundUpRecoveryCapacity(capacity, sector uint64) (uint64, bool) {
	if capacity == 0 || capacity > RecoveryJournalMaxCapacityBytes || sector == 0 {
		return 0, false
	}
	if remainder := capacity % sector; remainder != 0 {
		return checkedSizeAdd(capacity, sector-remainder, RecoveryJournalMaxCapacityBytes)
	}
	return capacity, true
}

func nextAdaptiveJournalCapacity(current, needed, maxCap, sector uint64) (uint64, bool) {
	if needed > maxCap || sector == 0 || current == 0 || maxCap > RecoveryJournalMaxCapacityBytes {
		return 0, false
	}
	if needed <= current {
		return current, true
	}
	target := current
	for target < needed {
		if target > maxCap/recoveryJournalAdaptiveGrowthFactor {
			target = maxCap
			break
		}
		next := target * recoveryJournalAdaptiveGrowthFactor
		if next <= target {
			target = maxCap
			break
		}
		target = next
	}
	if target > maxCap {
		target = maxCap
	}
	if target < needed {
		target = needed
	}
	if remainder := target % sector; remainder != 0 {
		var ok bool
		target, ok = checkedSizeAdd(target, sector-remainder, maxCap)
		if !ok {
			target = maxCap
		}
	}
	return target, target >= needed && target <= maxCap && target%sector == 0
}

// CreateAdaptiveRecoveryJournal creates a compact, crash-safe adaptive journal
// that starts at InitialCapacity (defaulting to 64 KiB clamped to MaxCapacity)
// and grows geometrically on demand (64 KiB -> 256 KiB -> 1 MiB -> MaxCapacity)
// before automatically shrinking back on clean Recycle.
func CreateAdaptiveRecoveryJournal(
	file *os.File, h RecoveryJournalHeader,
) (*RecoveryJournal, error) {
	h.AdaptiveCapacity = true
	return CreateRecoveryJournal(file, h)
}

// CreateRecoveryJournal preallocates a fresh journal file, writes its header,
// and syncs both. capacity is the record-region byte budget; it is rounded up
// to a whole sector. The file is preallocated to header+capacity so no append
// extends it or commits filesystem metadata under an acknowledgement sync.
// When AdaptiveCapacity is set, the file starts compact at InitialCapacity
// (default 64 KiB clamped to MaxCapacity) and grows geometrically up to
// MaxCapacity on demand. An ordinary journal may explicitly GrowCapacity before
// a later append reaches its point of no return. A sealed journal is immutable.
func CreateRecoveryJournal(
	file *os.File, h RecoveryJournalHeader,
) (*RecoveryJournal, error) {
	if err := validateRecoveryJournalGeometry(h); err != nil {
		return nil, err
	}
	sector := uint64(h.SectorSize)
	if h.AdaptiveCapacity {
		if h.SealedCapacity || h.PortableCapacity {
			return nil, fmt.Errorf("%w: adaptive capacity conflicts with sealed geometry", ErrRecoveryJournalCorrupt)
		}
		maxCap := h.MaxCapacity
		inferredMax := false
		if maxCap == 0 {
			maxCap = h.Capacity
			inferredMax = true
		}
		roundedMax, ok := roundUpRecoveryCapacity(maxCap, sector)
		if !ok {
			return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
		}
		h.MaxCapacity = roundedMax
		if h.InitialCapacity == 0 {
			h.InitialCapacity = min(h.MaxCapacity, RecoveryJournalAdaptiveInitialCapacityBytes)
		} else {
			roundedInit, ok := roundUpRecoveryCapacity(h.InitialCapacity, sector)
			if !ok || roundedInit > h.MaxCapacity {
				return nil, fmt.Errorf("%w: adaptive initial capacity", ErrRecoveryJournalCorrupt)
			}
			h.InitialCapacity = roundedInit
		}
		if inferredMax || h.Capacity == 0 {
			h.Capacity = h.InitialCapacity
		} else {
			roundedStart, ok := roundUpRecoveryCapacity(h.Capacity, sector)
			if !ok || roundedStart < h.InitialCapacity || roundedStart > h.MaxCapacity {
				return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
			}
			h.Capacity = roundedStart
		}
	} else {
		if h.Capacity == 0 || h.Capacity > RecoveryJournalMaxCapacityBytes {
			return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
		}
		if remainder := h.Capacity % sector; remainder != 0 {
			if h.SealedCapacity {
				return nil, fmt.Errorf(
					"%w: sealed recovery journal capacity is not sector aligned",
					ErrSealedCapacityMismatch,
				)
			}
			rounded, ok := checkedSizeAdd(
				h.Capacity,
				sector-remainder,
				RecoveryJournalMaxCapacityBytes,
			)
			if !ok {
				return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
			}
			h.Capacity = rounded
		}
	}
	h.RecycleCount = 1
	if err := validateRecoveryJournalHeader(h); err != nil {
		return nil, err
	}
	total := int64(recoveryJournalRegionStart) + int64(h.Capacity)
	if h.SealedCapacity {
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return nil, fmt.Errorf(
				"%w: sealed journal create requires an empty regular file",
				ErrSealedCapacityMismatch,
			)
		}
		if err := allocateSealedFile(file, total, h.PortableCapacity); err != nil {
			return nil, fmt.Errorf("%w: allocate sealed recovery journal: %w", ErrSealedCapacityMismatch, err)
		}
	} else if err := recoveryJournalPreallocate(file, total); err != nil {
		return nil, err
	}
	rj := newRecoveryJournalManager(file, h)
	rj.headerSlot = 0
	if err := rj.writeHeader(0, rj.header); err != nil {
		return nil, err
	}
	syncFile := rj.journalDataSync
	if h.SealedCapacity {
		syncFile = strictAllocationDataSync
	}
	if err := syncFile(file); err != nil {
		return nil, err
	}
	if h.SealedCapacity {
		if err := requireExactRegularFileSize(file, total); err != nil {
			return nil, fmt.Errorf("%w: recovery journal after create sync: %w", ErrSealedCapacityMismatch, err)
		}
	}
	rj.cursor = 0
	rj.nextSequence = h.BaseSequence + 1
	return rj, nil
}

// OpenRecoveryJournal reads and validates the header of an existing journal
// file, then scans the record region to re-derive the append cursor and next
// sequence. Pairing against the store root is the caller's responsibility via
// Pair. A bare Open validates a sealed journal's self-described capacity and
// re-proves physical reservation when its header selects strict allocation.
// GrowCapacity remains unavailable on either kind of sealed handle.
func OpenRecoveryJournal(file *os.File) (*RecoveryJournal, error) {
	return openRecoveryJournal(file, RecoveryJournalOpenOptions{}, true, false)
}

// InspectRecoveryJournal scans a journal through a read-only descriptor without
// changing or qualifying its physical allocation. The returned inspection does
// not expose mutable journal operations.
func InspectRecoveryJournal(file *os.File) (*RecoveryJournalInspection, error) {
	journal, err := openRecoveryJournal(file, RecoveryJournalOpenOptions{}, true, true)
	if err != nil {
		return nil, err
	}
	return &RecoveryJournalInspection{journal: journal}, nil
}

// OpenRecoveryJournalWithOptions selects and validates the authoritative
// header before proving sealed allocation and before scanning any record byte.
func OpenRecoveryJournalWithOptions(
	file *os.File,
	options RecoveryJournalOpenOptions,
) (*RecoveryJournal, error) {
	return openRecoveryJournal(file, options, false, false)
}

func openRecoveryJournal(
	file *os.File,
	options RecoveryJournalOpenOptions,
	allowSelfDescribedSealed bool,
	inspectionOnly bool,
) (*RecoveryJournal, error) {
	if file == nil {
		return nil, fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if options.SealedCapacityBytes > RecoveryJournalMaxCapacityBytes {
		return nil, fmt.Errorf("%w: recovery journal capacity", ErrSealedCapacityMismatch)
	}
	var slots [recoveryJournalHeaderSlots][RecoveryJournalHeaderSize]byte
	selected := -1
	var header RecoveryJournalHeader
	for slot := 0; slot < recoveryJournalHeaderSlots; slot++ {
		off := int64(slot) * RecoveryJournalHeaderSize
		if _, err := readFullAt(file, slots[slot][:], off); err != nil {
			return nil, err
		}
		h, err := DecodeRecoveryJournalHeader(slots[slot][:])
		if err != nil {
			if recoveryJournalHeaderAuthenticated(slots[slot][:]) {
				return nil, fmt.Errorf(
					"%w: authenticated invalid header slot %d: %v",
					ErrRecoveryJournalCorrupt, slot, err,
				)
			}
			continue
		}
		if selected >= 0 && h.RecycleCount == header.RecycleCount && h != header {
			return nil, fmt.Errorf(
				"%w: conflicting equal-count header slots",
				ErrRecoveryJournalCorrupt,
			)
		}
		if selected < 0 || h.RecycleCount > header.RecycleCount {
			selected = slot
			header = h
		}
	}
	if selected < 0 {
		return nil, fmt.Errorf("%w: no valid header slot", ErrRecoveryJournalCorrupt)
	}
	if options.Pairing != nil {
		if err := pairRecoveryJournalHeader(header, *options.Pairing); err != nil {
			return nil, err
		}
	}
	if (header.PortableCapacity && !options.AllowPortableCapacity && !allowSelfDescribedSealed) ||
		(options.SealedCapacityBytes == 0 && header.SealedCapacity &&
			!allowSelfDescribedSealed) ||
		(options.SealedCapacityBytes != 0 &&
			(!header.SealedCapacity || header.Capacity != options.SealedCapacityBytes)) {
		return nil, fmt.Errorf(
			"%w: recovery journal expected=%d actual=%d sealed=%t portable=%t allow-portable=%t",
			ErrSealedCapacityMismatch, options.SealedCapacityBytes,
			header.Capacity, header.SealedCapacity, header.PortableCapacity, options.AllowPortableCapacity,
		)
	}
	if header.SealedCapacity {
		total := int64(recoveryJournalRegionStart) + int64(header.Capacity)
		if err := requireExactRegularFileSize(file, total); err != nil {
			return nil, fmt.Errorf("%w: recovery journal: %w", ErrSealedCapacityMismatch, err)
		}
		// Portable files promise fixed geometry, not renewed physical backing.
		// Their successful create/append fences already persist the selected
		// bytes. Opening them performs no allocation repair and needs no sync.
		if !inspectionOnly && !header.PortableCapacity {
			if err := StrictlyAllocateFile(file, total); err != nil {
				return nil, fmt.Errorf("%w: reprove recovery journal: %w", ErrSealedCapacityMismatch, err)
			}
			if err := strictAllocationDataSync(file); err != nil {
				return nil, fmt.Errorf("%w: sync recovery journal allocation: %w", ErrSealedCapacityMismatch, err)
			}
			if err := requireExactRegularFileSize(file, total); err != nil {
				return nil, fmt.Errorf("%w: recovery journal after allocation sync: %w", ErrSealedCapacityMismatch, err)
			}
		}
	}
	rj := newRecoveryJournalManager(file, header)
	rj.headerSlot = uint32(selected)
	if err := recoveryJournalScanTail(rj); err != nil {
		return nil, err
	}
	// If a crash occurred right after syncing a shrunk adaptive header and before
	// file.Truncate completed, self-heal the unreferenced trailing suffix on
	// mutable reopen so disk space is reclaimed cleanly.
	if !inspectionOnly && header.AdaptiveCapacity {
		want := int64(recoveryJournalRegionStart) + int64(header.Capacity)
		if info, statErr := file.Stat(); statErr == nil && info.Mode().IsRegular() && info.Size() > want {
			if err := file.Truncate(want); err == nil {
				_ = dataSync(file)
			}
		}
	}
	return rj, nil
}

func requireExactRegularFileSize(file *os.File, expected int64) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != expected {
		return fmt.Errorf(
			"file mode=%v size=%d want regular size=%d",
			info.Mode(), info.Size(), expected,
		)
	}
	return nil
}

func newRecoveryJournalManager(file *os.File, h RecoveryJournalHeader) *RecoveryJournal {
	rj := &RecoveryJournal{
		file:              file,
		header:            h,
		scratch:           make([]byte, RecoveryJournalHeaderSize),
		journalSync:       filesystemSync,
		journalDataSync:   dataSync,
		journalBarrier:    dataBarrier,
		adaptivePowerSafe: true,
	}
	rj.writeAt = file.WriteAt
	return rj
}

// SetAdaptiveGrowthPowerSafe selects the header-sync durability strength used
// when an AdaptiveCapacity journal automatically grows on append. By default
// automatic tier growth uses power-safe syncs.
func (rj *RecoveryJournal) SetAdaptiveGrowthPowerSafe(powerSafe bool) {
	if rj != nil {
		rj.adaptivePowerSafe = powerSafe
	}
}

// PromoteAdaptiveToFixedCapacity expands an AdaptiveCapacity journal to its
// full MaxCapacity and clears AdaptiveCapacity in the alternate durable header
// slot so subsequent recycles and reopens keep the fixed nominal capacity
// without shrinking back to InitialCapacity or issuing mid-apply growth syncs.
// It is a no-op when the journal is already fixed-capacity.
func (rj *RecoveryJournal) PromoteAdaptiveToFixedCapacity(powerSafe bool) error {
	if rj == nil || rj.file == nil {
		return fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if !rj.header.AdaptiveCapacity {
		return nil
	}
	if rj.header.SealedCapacity {
		return fmt.Errorf("%w: recovery journal is sealed", ErrSealedCapacityMismatch)
	}
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	target := max(rj.header.Capacity, rj.header.MaxCapacity)
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || target == 0 || target > RecoveryJournalMaxCapacityBytes || target%sector != 0 {
		return fmt.Errorf("%w: journal fixed capacity", ErrInvalidWrite)
	}
	if err := rj.Flush(); err != nil {
		return err
	}
	if target > rj.header.Capacity {
		total := int64(recoveryJournalRegionStart) + int64(target)
		if err := recoveryJournalPreallocate(rj.file, total); err != nil {
			return err
		}
	}
	next := rj.header
	next.Capacity = target
	next.AdaptiveCapacity = false
	next.InitialCapacity = 0
	next.MaxCapacity = 0
	next.RecycleCount++
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	return nil
}

// Capacity reports the current preallocated record-region byte capacity.
func (rj *RecoveryJournal) Capacity() uint64 {
	if rj == nil {
		return 0
	}
	return rj.header.Capacity
}

// MaxCapacity reports the maximum record-region capacity this journal can grow
// to automatically (MaxCapacity for adaptive journals, Capacity otherwise).
func (rj *RecoveryJournal) MaxCapacity() uint64 {
	if rj == nil {
		return 0
	}
	return rj.capacityLimit()
}

func (rj *RecoveryJournal) capacityLimit() uint64 {
	if rj.windowEnded {
		return rj.cursor
	}
	if rj.header.AdaptiveCapacity && rj.header.MaxCapacity > rj.header.Capacity {
		return rj.header.MaxCapacity
	}
	return min(rj.header.Capacity, RecoveryJournalMaxCapacityBytes)
}

func (rj *RecoveryJournal) ensureAppendCapacity(end uint64) error {
	if end <= rj.header.Capacity {
		return nil
	}
	if !rj.header.AdaptiveCapacity || end > rj.header.MaxCapacity {
		return ErrRecoveryJournalFull
	}
	target, ok := nextAdaptiveJournalCapacity(
		rj.header.Capacity, end, rj.header.MaxCapacity, uint64(rj.header.SectorSize),
	)
	if !ok {
		return ErrRecoveryJournalFull
	}
	return rj.GrowCapacity(target, rj.adaptivePowerSafe)
}

// Header returns the value-only journal identity and geometry.
func (rj *RecoveryJournal) Header() RecoveryJournalHeader { return rj.header }

// Pair fails closed unless this journal's header identity matches the selected
// store root. It is the recovery gate that forbids replaying a stray or
// mismatched journal onto a store.
func (rj *RecoveryJournal) Pair(
	storeID, journalID [16]byte, pageSize uint32, rootGeneration uint64,
) error {
	return pairRecoveryJournalHeader(rj.header, RecoveryJournalPairing{
		StoreID: storeID, JournalID: journalID, PageSize: pageSize,
		RootGeneration: rootGeneration,
	})
}

func pairRecoveryJournalHeader(
	header RecoveryJournalHeader,
	pairing RecoveryJournalPairing,
) error {
	if header.StoreID != pairing.StoreID ||
		header.JournalID != pairing.JournalID {
		return ErrRecoveryJournalIdentity
	}
	if header.PageSize != pairing.PageSize {
		return ErrRecoveryJournalGeometry
	}
	if header.BaseGeneration > pairing.RootGeneration {
		return ErrRecoveryJournalEpoch
	}
	return nil
}

// writeHeader encodes and positionally writes one header slot. It is called
// only on create and recycle, never per record. The header is passed by value
// rather than read from rj.header so Recycle can write a staged candidate and
// commit it to memory only after the device accepted it.
func (rj *RecoveryJournal) writeHeader(slot uint32, header RecoveryJournalHeader) error {
	if _, err := EncodeRecoveryJournalHeader(rj.scratch, header); err != nil {
		return err
	}
	off := int64(slot) * RecoveryJournalHeaderSize
	if err := writeRecoveryJournalFull(
		rj.writeAt, rj.scratch[:RecoveryJournalHeaderSize], off,
	); err != nil {
		return err
	}
	return nil
}

// writeRecoveryJournalFull preserves the journal manager's all-or-nothing
// in-memory cursor contract when a positional writer reports a short write.
// It cannot prove a definite on-disk rejection: a record's complete
// checksummed body can precede unwritten sector padding, so durable callers
// classify unexpected append errors as outcome-unknown.
func writeRecoveryJournalFull(
	writeAt func([]byte, int64) (int, error), p []byte, off int64,
) error {
	n, err := writeAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}

// scanTail walks the record region from its start, validating strict-monotonic
// sequence and framing, to re-derive the append cursor after Open. It stops only
// at a framing/checksum-invalid tail consistent with a torn or reordered append,
// leaving the cursor and next sequence positioned to overwrite it. A
// checksum-authenticated semantic error is returned and fails Open closed.
func (rj *RecoveryJournal) scanTail() error {
	rj.openedEnd = 0
	rj.foldOnReplay = false
	rj.cursor = 0
	rj.nextSequence = rj.header.BaseSequence + 1
	rj.family = recoveryRecordFamilyEmpty
	rj.deltaEndGeneration = rj.header.BaseGeneration
	rj.atomicLastGeneration = 0
	rj.atomicLastKind = 0
	rj.conditionalChain = recoveryConditionalChain{}
	// BaseSequence at the terminal value describes a clean, readable journal
	// whose sequence space is exhausted. Recycle deliberately leaves stale
	// record bytes in place, so an exhausted header must not inspect those bytes
	// as though sequence zero could begin another live window.
	if rj.nextSequence == 0 {
		return nil
	}
	// Only skip decoding when both layouts have zero lengths and an
	// all-zero (therefore invalid) checksum/complement pair. A zero
	// magic alone can belong to a checksum-valid foreign record.
	const probeSize = RecoveryJournalRecordPrefixSize + RecoveryJournalRecordTrailerSize
	prefix := rj.scratch[:probeSize]
	if _, err := readFullAt(rj.file, prefix, recoveryJournalRegionStart); err != nil {
		return err
	}
	if [probeSize]byte(prefix) == [probeSize]byte{} {
		return nil
	}
	// Hash before borrowing read-ahead so both phases share one block.
	rj.openedProof = rj.header.windowStart().imageProof([32]byte{})
	block := imageblock.Borrow()
	defer block.Release()
	stream := recoveryRecordStream{
		buffer:  block[:0],
		prefix:  prefix,
		discard: true,
		vjw:     rj.replayScratch.takeVJW(),
	}
	defer func() { rj.replayScratch.putVJW(stream.vjw) }()
	return rj.walkRecords(&stream, true, 0, nil)
}

// Opening and replay must agree on every accepted record and on the
// truncatable tail. Only opening installs the validated append position.
func (rj *RecoveryJournal) walkRecords(stream *recoveryRecordStream, restoreCursor bool, baseGeneration uint64, fn func(RecoveryRecord) error) error {
	if err := stream.open(rj.file, rj.header.Capacity); err != nil {
		return err
	}
	cursor := uint64(0)
	sequence := rj.header.BaseSequence + 1
	family := recoveryRecordFamilyEmpty
	deltaEndGeneration := rj.header.BaseGeneration
	var atomicLastGeneration uint64
	var atomicLastKind uint16
	conditionalChain := recoveryConditionalChain{}
	for cursor < rj.header.Capacity {
		rec, padded, err := stream.record(
			cursor, rj.header.SectorSize, sequence,
		)
		if err != nil {
			if err == errRecoveryTailMagic || errors.Is(err, errRecoveryJournalTruncatableTail) {
				break
			}
			return err
		}
		// The decoder validates every entry, including canonical order. Only
		// delta records need the authenticated count for generation checks.
		var count uint64
		if rec.Kind == recoveryRecordKindDeltaBatch {
			count = uint64(binary.LittleEndian.Uint32(stream.raw[24:28]))
		}
		family, deltaEndGeneration, atomicLastGeneration, atomicLastKind, err =
			validateRecoveryRecordInWindow(
				rec, count, rj.header.BaseGeneration, family, deltaEndGeneration,
				atomicLastGeneration, atomicLastKind,
			)
		if err != nil {
			return err
		}
		conditionalChain, err = conditionalChain.advance(rec)
		if err != nil {
			return err
		}
		if cursor+uint64(padded) > rj.header.Capacity {
			break
		}
		if restoreCursor && family == recoveryRecordFamilyAtomic {
			// Bind the exact sequence and payload while the accepted record is
			// still in read-ahead. There is no second read or on-disk change.
			rj.openedProof = chainRecord(rj.openedProof, stream.raw, rec.Kind)
			rj.openedEnd = cursor + uint64(padded)
		}
		if cap(rec.Entries) > cap(stream.entries) {
			stream.entries = rec.Entries[:0]
		}
		if !restoreCursor && rec.Generation > baseGeneration {
			if err := fn(rec); err != nil {
				return err
			}
		}
		cursor += uint64(padded)
		sequence++
		if sequence == 0 {
			break
		}
	}
	if !restoreCursor {
		return nil
	}
	rj.cursor = cursor
	rj.nextSequence = sequence
	rj.family = family
	rj.deltaEndGeneration = deltaEndGeneration
	rj.atomicLastGeneration = atomicLastGeneration
	rj.atomicLastKind = atomicLastKind
	rj.conditionalChain = conditionalChain
	return nil
}

// Append writes one redo record at the cursor and advances it. It never extends
// the file: a record that would overrun the preallocated capacity returns
// ErrRecoveryJournalFull so the caller forces a checkpoint. Append does not
// sync; the caller issues the lane's sync exactly once after the append so a
// group of appends can share one fence.
func (rj *RecoveryJournal) Append(kind uint16, generation uint64, key, value []byte) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	rec := RecoveryRecord{
		Sequence:   rj.nextSequence,
		Generation: generation,
		Kind:       kind,
		Key:        key,
		Value:      value,
	}
	nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional, err :=
		rj.validateAppendRecord(rec)
	if err != nil {
		return 0, err
	}
	padded, ok := checkedRecoveryRecordPadded(
		rj.header.SectorSize, len(key), len(value),
	)
	if !ok {
		return 0, fmt.Errorf("%w: record key or value length", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(rj.cursor, uint64(padded), ^uint64(0))
	if !ok || end > rj.capacityLimit() {
		return 0, ErrRecoveryJournalFull
	}
	if err := rj.ensureAppendCapacity(end); err != nil {
		return 0, err
	}
	if cap(rj.scratch) < padded {
		rj.scratch = make([]byte, padded)
	}
	if _, err := EncodeRecoveryRecord(rj.scratch[:padded], rj.header.SectorSize, rec); err != nil {
		return 0, err
	}
	offset := int64(recoveryJournalRegionStart) + int64(rj.cursor)
	if err := rj.writeRegionBytes(rj.scratch[:padded], offset); err != nil {
		return 0, err
	}
	rj.cursor += uint64(padded)
	rj.family = nextFamily
	rj.deltaEndGeneration = nextDeltaEnd
	rj.atomicLastGeneration = nextAtomicGeneration
	rj.atomicLastKind = nextAtomicKind
	rj.conditionalChain = nextConditional
	sequence := rj.nextSequence
	rj.nextSequence++
	return sequence, nil
}

// Fits reports whether a record of the given key and value lengths would fit in
// the remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) Fits(keyLen, valueLen int) bool {
	if rj.nextSequence == 0 {
		return false
	}
	padded, ok := checkedRecoveryRecordPadded(
		rj.header.SectorSize, keyLen, valueLen,
	)
	if !ok {
		return false
	}
	end, ok := checkedSizeAdd(rj.cursor, uint64(padded), ^uint64(0))
	return ok && end <= rj.capacityLimit()
}

// EndWindow leaves no room for another record until the next Recycle. A table
// whose generation moved without a record calls it, because the records of a
// window form one chain of generations.
func (rj *RecoveryJournal) EndWindow() { rj.windowEnded = true }

// WindowEnded reports whether the journal waits for Recycle after EndWindow.
func (rj *RecoveryJournal) WindowEnded() bool { return rj != nil && rj.windowEnded }

// UseAdaptiveWorkingCapacity restores the ordinary working window on the
// first growth after a compact close. Read-only opens never preallocate.
func (rj *RecoveryJournal) UseAdaptiveWorkingCapacity() {
	if rj.header.AdaptiveCapacity {
		rj.adaptiveWorkingCapacity = min(RecoveryJournalAdaptiveInitialCapacityBytes, rj.header.MaxCapacity)
	}
}

// RaiseAdaptiveFloor raises an adaptive journal's active capacity and working
// floor to at least target (clamped to MaxCapacity and sector-aligned) so
// populated tables stop paying repeated 4 KiB -> 64 KiB -> 256 KiB growth
// header syncs on autocommit writes. Fresh tables keep their compact 64 KiB
// initial capacity until a caller explicitly crosses its row threshold.
func (rj *RecoveryJournal) RaiseAdaptiveFloor(target uint64, powerSafe bool) error {
	if rj == nil || rj.file == nil {
		return nil
	}
	if !rj.header.AdaptiveCapacity || rj.header.SealedCapacity {
		return nil
	}
	if target > rj.header.MaxCapacity {
		target = rj.header.MaxCapacity
	}
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || target <= rj.header.Capacity {
		return nil
	}
	if remainder := target % sector; remainder != 0 {
		var ok bool
		target, ok = checkedSizeAdd(target, sector-remainder, rj.header.MaxCapacity)
		if !ok {
			target = rj.header.MaxCapacity
		}
	}
	if target <= rj.header.Capacity {
		return nil
	}
	prev := rj.adaptiveWorkingCapacity
	if target > rj.adaptiveWorkingCapacity {
		rj.adaptiveWorkingCapacity = target
	}
	if err := rj.GrowCapacity(target, powerSafe); err != nil {
		rj.adaptiveWorkingCapacity = prev
		return err
	}
	return nil
}

// RaiseAdaptiveMax lets an adaptive journal grow to target, and grows it there
// at once. The live records stay, and so does the size until the journal closes.
func (rj *RecoveryJournal) RaiseAdaptiveMax(target uint64, powerSafe bool) error {
	if rj == nil || !rj.header.AdaptiveCapacity || target <= rj.header.MaxCapacity {
		return nil
	}
	if target > RecoveryJournalMaxCapacityBytes || target%uint64(rj.header.SectorSize) != 0 {
		return fmt.Errorf("%w: journal growth capacity", ErrInvalidWrite)
	}
	prev := rj.header.MaxCapacity
	rj.header.MaxCapacity = target
	if err := rj.RaiseAdaptiveFloor(target, powerSafe); err != nil {
		rj.header.MaxCapacity = prev
		return err
	}
	return nil
}

// GrowCapacity raises the preallocated record-region capacity to at least
// minimum. It never shrinks the journal and never changes the live record
// cursor, sequence, base generation, or record grammar.
//
// Growth is published with the same alternating-header discipline as Recycle:
// the new file tail is reserved first, then the opposite header slot names it,
// and only a successful sync commits the larger geometry to this manager. A
// crash or error before the header write leaves the previous header
// authoritative. If a header or sync error still persists the new candidate,
// that candidate is also safe because preallocation completed before it could
// name the extension. Existing readers already accept any
// sector-aligned capacity through RecoveryJournalMaxCapacityBytes.
//
// powerSafe selects the same sync strength as Recycle. Callers grow before a
// mutation's point of no return, so allocation or header failures reject that
// mutation without consuming cursor or sequence state.
func (rj *RecoveryJournal) GrowCapacity(
	minimum uint64,
	powerSafe bool,
) error {
	if rj == nil || rj.file == nil {
		return fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if rj.header.SealedCapacity {
		return fmt.Errorf("%w: recovery journal is sealed", ErrSealedCapacityMismatch)
	}
	if minimum <= rj.header.Capacity {
		return nil
	}
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || minimum > RecoveryJournalMaxCapacityBytes {
		return fmt.Errorf("%w: journal growth capacity", ErrInvalidWrite)
	}
	if remainder := minimum % sector; remainder != 0 {
		var ok bool
		minimum, ok = checkedSizeAdd(
			minimum,
			sector-remainder,
			RecoveryJournalMaxCapacityBytes,
		)
		if !ok {
			return fmt.Errorf("%w: journal growth capacity", ErrInvalidWrite)
		}
	}
	// Growth publishes through the same alternating recycle generation as a
	// header recycle. Refuse exhaustion before preallocation: growing the file
	// and only then discovering the wrap would violate the method's
	// fail-before-mutation contract.
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	minimum = max(minimum, rj.adaptiveWorkingCapacity)
	if err := rj.Flush(); err != nil {
		return err
	}
	total := int64(recoveryJournalRegionStart) + int64(minimum)
	if minimum > 64<<10 {
		_ = PreallocateFile(rj.file, total)
	}
	if err := recoveryJournalPreallocate(rj.file, total); err != nil {
		return err
	}
	if err := rj.zeroNewSpace(int64(recoveryJournalRegionStart)+int64(rj.header.Capacity), total); err != nil {
		return err
	}
	next := rj.header
	next.Capacity = minimum
	if next.AdaptiveCapacity {
		next.InitialCapacity = max(next.InitialCapacity, rj.adaptiveWorkingCapacity)
	}
	next.RecycleCount++
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	return nil
}

// zeroNewSpace writes the file's new space once. A file system marks reserved
// space as unwritten, and the sync after each first write to it would also
// have to commit that it is written now. The header sync covers these zeros.
func (rj *RecoveryJournal) zeroNewSpace(from, to int64) error {
	for from < to {
		n := min(to-from, int64(len(recoveryJournalZeros)))
		if err := writeRecoveryJournalFull(rj.file.WriteAt, recoveryJournalZeros[:n], from); err != nil {
			return err
		}
		from += n
	}
	return nil
}

var recoveryJournalZeros [64 << 10]byte

// ShrinkCapacity lowers an empty, non-sealed recovery journal's record-region
// capacity back to at least target (sector-aligned) and truncates the
// underlying file once the smaller header is durable. It is a no-op when
// target >= the current capacity, and refuses non-empty or sealed journals.
//
// Crash safety: the smaller capacity is written to the alternate header slot
// and synced BEFORE truncating the file. A crash before the header sync leaves
// the larger file under the older header; a crash after the header sync selects
// the newer header whose smaller capacity fits within the file whether or not
// Truncate reached disk.
func (rj *RecoveryJournal) ShrinkCapacity(
	target uint64,
	powerSafe bool,
) error {
	if rj == nil || rj.file == nil {
		return fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if rj.header.SealedCapacity {
		return fmt.Errorf("%w: recovery journal is sealed", ErrSealedCapacityMismatch)
	}
	if rj.cursor != 0 {
		return fmt.Errorf("%w: cannot shrink non-empty recovery journal", ErrInvalidWrite)
	}
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || target == 0 || target > RecoveryJournalMaxCapacityBytes {
		return fmt.Errorf("%w: journal shrink capacity", ErrInvalidWrite)
	}
	if remainder := target % sector; remainder != 0 {
		var ok bool
		target, ok = checkedSizeAdd(
			target,
			sector-remainder,
			RecoveryJournalMaxCapacityBytes,
		)
		if !ok {
			return fmt.Errorf("%w: journal shrink capacity", ErrInvalidWrite)
		}
	}
	if target >= rj.header.Capacity {
		return nil
	}
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	if err := rj.Flush(); err != nil {
		return err
	}
	next := rj.header
	next.Capacity = target
	if next.AdaptiveCapacity && target < next.InitialCapacity {
		next.InitialCapacity = target
	}
	next.RecycleCount++
	rj.imageEpoch.Add(1)
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	if cap(rj.scratch) > max(int(target), 64<<10) {
		rj.scratch = make([]byte, RecoveryJournalHeaderSize)
	}
	total := int64(recoveryJournalRegionStart) + int64(target)
	if err := rj.file.Truncate(total); err == nil {
		_ = dataSync(rj.file)
	}
	return nil
}

// FitsBatch reports whether one batch record carrying entries would fit in the
// remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) FitsBatch(entries []RecoveryBatchEntry) bool {
	plan, err := rj.PrepareBatch(entries)
	if err != nil {
		return false
	}
	return rj.PreparedBatchFits(plan)
}

// PrepareBatch validates and sizes one batch without allocating. The returned
// opaque plan can be reused for the capacity decision, append, and accounting.
// AppendPreparedBatch still validates every entry while encoding: a body-size
// change fails closed before any write, while same-size content changes remain
// safe because framing and CRC are recomputed from the final bytes.
func (rj *RecoveryJournal) PrepareBatch(
	entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, error) {
	plan, ok := prepareRecoveryBatch(rj.header.SectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, fmt.Errorf(
			"%w: batch record length", ErrInvalidWrite,
		)
	}
	return plan, nil
}

// FitsDeltaBatch reports whether one consecutive-generation delta batch would
// fit in the remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) FitsDeltaBatch(entries []RecoveryBatchEntry) bool {
	plan, err := rj.PrepareDeltaBatch(entries)
	if err != nil {
		return false
	}
	return rj.PreparedBatchFits(plan)
}

// PrepareDeltaBatch validates and sizes one authenticated delta batch without
// allocating. The returned plan is bound to RecoveryRecordKindDeltaBatch and
// cannot be used by an atomic or conditional append.
func (rj *RecoveryJournal) PrepareDeltaBatch(
	entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, error) {
	plan, ok := prepareRecoveryDeltaBatch(rj.header.SectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, fmt.Errorf(
			"%w: delta batch record length", ErrInvalidWrite,
		)
	}
	return plan, nil
}

// PreparedBatchFitsAllocated reports whether a prepared batch fits within the
// journal's currently preallocated Capacity without requiring an adaptive
// GrowCapacity header sync.
func (rj *RecoveryJournal) PreparedBatchFitsAllocated(plan RecoveryBatchPlan) bool {
	if rj.nextSequence == 0 {
		return false
	}
	if !plan.validFor(rj.header.SectorSize, plan.entryCount) {
		return false
	}
	end, ok := checkedSizeAdd(
		rj.cursor, uint64(plan.padded), ^uint64(0),
	)
	return ok && end <= min(rj.header.Capacity, RecoveryJournalMaxCapacityBytes)
}

// EnsureAdaptiveCapacityForBatch pre-grows an AdaptiveCapacity journal to the
// next geometric tier needed to fit plan at the current cursor. Callers that
// must complete any journal growth before admitting dirty state (such as
// conditional batch staging) call this ahead of time so the later append never
// triggers GrowCapacity.
func (rj *RecoveryJournal) EnsureAdaptiveCapacityForBatch(
	plan RecoveryBatchPlan,
	powerSafe bool,
) error {
	if rj.nextSequence == 0 {
		return ErrRecoveryJournalFull
	}
	if !plan.validFor(rj.header.SectorSize, plan.entryCount) {
		return fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(
		rj.cursor, uint64(plan.padded), ^uint64(0),
	)
	if !ok {
		return ErrRecoveryJournalFull
	}
	if end <= rj.header.Capacity {
		return nil
	}
	if !rj.header.AdaptiveCapacity || end > rj.header.MaxCapacity {
		return ErrRecoveryJournalFull
	}
	target, ok := nextAdaptiveJournalCapacity(
		rj.header.Capacity, end, rj.header.MaxCapacity, uint64(rj.header.SectorSize),
	)
	if !ok {
		return ErrRecoveryJournalFull
	}
	return rj.GrowCapacity(target, powerSafe)
}

// PreparedBatchFits reports whether a prepared batch fits at the current
// cursor. A plan minted for another journal geometry fails closed.
func (rj *RecoveryJournal) PreparedBatchFits(plan RecoveryBatchPlan) bool {
	if rj.nextSequence == 0 {
		return false
	}
	if !plan.validFor(rj.header.SectorSize, plan.entryCount) {
		return false
	}
	end, ok := checkedSizeAdd(
		rj.cursor, uint64(plan.padded), ^uint64(0),
	)
	return ok && end <= rj.capacityLimit()
}

// AppendBatch writes one batch record carrying entries at the cursor and
// advances it, consuming a single sequence number. Like Append it never extends
// the file — a record that would overrun capacity returns ErrRecoveryJournalFull
// so the caller forces a checkpoint — and it does not sync: the caller issues the
// lane's single sync once after the append, which is the whole point of a batch
// record. The group is durable, atomically, after that one sync.
func (rj *RecoveryJournal) AppendBatch(
	generation uint64, entries []RecoveryBatchEntry,
) (uint64, error) {
	plan, err := rj.PrepareBatch(entries)
	if err != nil {
		return 0, err
	}
	return rj.AppendPreparedBatch(generation, entries, plan)
}

// AppendPreparedBatch appends a batch using a layout returned by PrepareBatch.
// It preserves AppendBatch's all-or-nothing framing and cursor semantics while
// eliminating repeated entry-length scans in callers that must preflight fit.
func (rj *RecoveryJournal) AppendPreparedBatch(
	generation uint64, entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	return rj.appendPreparedBatch(
		recoveryRecordKindBatch, generation, entries, plan,
	)
}

// AppendDeltaBatch appends one consecutive-generation delta batch. The record's
// generation is the final generation represented by its ordered entries.
func (rj *RecoveryJournal) AppendDeltaBatch(
	generation uint64, entries []RecoveryBatchEntry,
) (uint64, error) {
	plan, err := rj.PrepareDeltaBatch(entries)
	if err != nil {
		return 0, err
	}
	return rj.AppendPreparedDeltaBatch(generation, entries, plan)
}

// AppendPreparedDeltaBatch appends a delta batch using a plan returned by
// PrepareDeltaBatch.
func (rj *RecoveryJournal) AppendPreparedDeltaBatch(
	generation uint64, entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	return rj.appendPreparedBatch(
		recoveryRecordKindDeltaBatch, generation, entries, plan,
	)
}

func (rj *RecoveryJournal) appendPreparedBatch(
	recordKind uint16,
	generation uint64,
	entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	if !plan.validForKind(
		recordKind, rj.header.SectorSize, len(entries),
	) {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(
		rj.cursor, uint64(plan.padded), ^uint64(0),
	)
	if !ok || end > rj.capacityLimit() {
		return 0, ErrRecoveryJournalFull
	}
	rec := RecoveryRecord{
		Sequence:   rj.nextSequence,
		Generation: generation,
		Kind:       recordKind,
		Entries:    entries,
	}
	nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional, err :=
		rj.validateAppendRecord(rec)
	if err != nil {
		return 0, err
	}
	if err := rj.ensureAppendCapacity(end); err != nil {
		return 0, err
	}
	// Prefer VJW front-coded + LZ4 encoding whenever it strictly saves at
	// least one full sector on disk; otherwise fall back cleanly to the
	// uncompressed batch record with zero overhead on tiny commits.
	written := plan.padded
	if wireKind, ok := vjwWireKindFor(recordKind); ok {
		var vjwBody []byte
		var compPadded int
		var compressed bool
		vjwBody, rj.vjwRaw, rj.vjwComp, rj.vjwCompressor, compPadded, compressed = encodeVJWBatchBodyWith(
			entries, rj.header.SectorSize, plan.padded, rj.vjwRaw, rj.vjwComp, rj.vjwCompressor,
		)
		if compressed {
			if cap(rj.scratch) < compPadded {
				rj.scratch = make([]byte, compPadded)
			}
			if _, err := encodeRecoveryCompressedBatchRecord(
				rj.scratch[:compPadded], rj.header.SectorSize, wireKind,
				rec.Sequence, rec.Generation, uint32(len(entries)), vjwBody, compPadded,
			); err != nil {
				return 0, err
			}
			written = compPadded
			end = rj.cursor + uint64(compPadded)
		}
	}
	if written == plan.padded {
		if cap(rj.scratch) < plan.padded {
			rj.scratch = make([]byte, plan.padded)
		}
		if _, err := encodeRecoveryBatchRecordPrepared(
			rj.scratch[:plan.padded], rj.header.SectorSize, rec, plan,
		); err != nil {
			return 0, err
		}
	}
	offset := int64(recoveryJournalRegionStart) + int64(rj.cursor)
	if err := rj.writeRegionBytes(rj.scratch[:written], offset); err != nil {
		return 0, err
	}
	rj.cursor = end
	rj.family = nextFamily
	rj.deltaEndGeneration = nextDeltaEnd
	rj.atomicLastGeneration = nextAtomicGeneration
	rj.atomicLastKind = nextAtomicKind
	rj.conditionalChain = nextConditional
	sequence := rj.nextSequence
	rj.nextSequence++
	return sequence, nil
}

// Sync issues the lane's sync on the journal file alone. powerSafe selects the
// F_FULLFSYNC-class barrier that survives sudden power loss; otherwise the
// ordinary filesystem-strength barrier (fdatasync on Linux) that survives
// process failure without the device-cache drain.
// HasPendingBytes reports whether any records have been appended since the last
// recycle. Callers can skip redundant OS fsync calls on clean journals.
func (rj *RecoveryJournal) HasPendingBytes() bool {
	return rj != nil && rj.cursor != 0
}

// SetSyncCounters directs this journal's later record and header fences to
// counters. The owning Store passes the counters it shares with its Device.
// It must be called by the journal owner before concurrent use.
func (rj *RecoveryJournal) SetSyncCounters(counters *SyncCounters) {
	if rj != nil {
		rj.syncs = counters
	}
}

// SetSyncDeferral directs this journal's later record and header fences to
// deferral. The owning Store passes the deferral it shares with its Device. It
// must be called by the journal owner before concurrent use.
func (rj *RecoveryJournal) SetSyncDeferral(deferral *SyncDeferral) {
	if rj != nil {
		rj.deferral = deferral
	}
}

// fence counts and issues sync on the journal file unless the owner deferred
// barriers.
func (rj *RecoveryJournal) fence(
	sync func(*os.File) error, counter *atomic.Uint64,
) error {
	if rj.deferral.skip() {
		return nil
	}
	countSync(counter)
	return sync(rj.file)
}

func (rj *RecoveryJournal) Sync(powerSafe bool) error {
	if err := rj.Flush(); err != nil {
		return err
	}
	if powerSafe {
		return rj.fence(rj.journalDataSync, rj.syncs.journalSyncs())
	}
	return rj.fence(rj.journalSync, rj.syncs.journalSyncs())
}

// Recycle advances the journal head past a checkpointed generation. It rewrites
// the header with the new base generation and the current durable sequence,
// syncs at the same strength as the checkpoint that made baseGeneration safe,
// and resets the append cursor to the region start. Stale record bytes left in
// the preallocated region are never zeroed: the new BaseSequence anchor makes
// them fail monotonic-sequence validation, so a later recovery treats the
// recycled region as empty until fresh appends overwrite it.
//
// The header rewrite plus its sync is the journal half of the checkpoint's root
// publication. A crash between the store root publication and this sync leaves
// the old header, whose records recovery re-applies idempotently through the
// ordinary mutation path onto the newer root — the replay filter skips any
// record whose generation the root already covers.
func (rj *RecoveryJournal) Recycle(
	baseGeneration uint64,
	powerSafe bool,
) error {
	return rj.recycle(baseGeneration, powerSafe, false)
}

// RecycleForClose publishes a smaller empty adaptive window in the same
// durable header as the checkpoint. Sealed journal geometry never changes.
func (rj *RecoveryJournal) RecycleForClose(baseGeneration uint64, powerSafe bool) error {
	return rj.recycle(baseGeneration, powerSafe, true)
}

func (rj *RecoveryJournal) recycle(baseGeneration uint64, powerSafe, closing bool) error {
	if baseGeneration < rj.header.BaseGeneration {
		return fmt.Errorf("%w: recycle base generation regressed", ErrGenerationOrder)
	}
	if rj.cursor != 0 && baseGeneration < rj.LiveEndGeneration() {
		return fmt.Errorf(
			"%w: recycle generation %d does not cover live journal end %d",
			ErrGenerationOrder, baseGeneration, rj.LiveEndGeneration(),
		)
	}
	return rj.recycleHeader(baseGeneration, powerSafe, closing, false)
}

// RecoveryConditionalResolver supplies the durable outcome of one
// authenticated conditional record while RecycleResolved proves that a
// physical root may discard the live window.
type RecoveryConditionalResolver func(
	header RecoveryConditionalHeader, generation uint64,
) (committed bool, err error)

// RecycleResolved advances the journal head after proving the physical root
// covers every effective record. Nonconditional and delta records must end at
// or below baseGeneration. A conditional above baseGeneration is discardable
// only when resolve proves it aborted; a committed conditional must be covered
// by the physical root. The complete proof runs before either header is
// written, so a resolver or semantic failure leaves the journal unchanged.
func (rj *RecoveryJournal) RecycleResolved(
	baseGeneration uint64,
	powerSafe bool,
	resolve RecoveryConditionalResolver,
) error {
	if baseGeneration < rj.header.BaseGeneration {
		return fmt.Errorf("%w: recycle base generation regressed", ErrGenerationOrder)
	}
	if rj.cursor != 0 {
		logicalGeneration := rj.header.BaseGeneration
		if err := rj.Replay(
			rj.header.BaseGeneration, func(rec RecoveryRecord) error {
				if rec.Kind == recoveryRecordKindDeltaBatch {
					if rec.Generation > baseGeneration {
						return fmt.Errorf(
							"%w: recycle generation %d does not cover delta end %d",
							ErrGenerationOrder, baseGeneration, rec.Generation,
						)
					}
					return nil
				}
				if logicalGeneration == ^uint64(0) ||
					rec.Generation != logicalGeneration+1 {
					return recoveryJournalSemanticError(
						"resolved atomic records do not form one logical generation chain",
					)
				}
				if rec.Kind != recoveryRecordKindConditionalBatch {
					logicalGeneration = rec.Generation
					if logicalGeneration > baseGeneration {
						return fmt.Errorf(
							"%w: recycle generation %d does not cover atomic generation %d",
							ErrGenerationOrder, baseGeneration, logicalGeneration,
						)
					}
					return nil
				}
				if resolve == nil {
					return fmt.Errorf(
						"%w: conditional recycle requires a resolver",
						ErrInvalidWrite,
					)
				}
				committed, err := resolve(rec.Conditional, rec.Generation)
				if err != nil {
					return err
				}
				if committed {
					logicalGeneration = rec.Generation
					if logicalGeneration > baseGeneration {
						return fmt.Errorf(
							"%w: committed conditional generation %d is not covered by recycle generation %d",
							ErrGenerationOrder, logicalGeneration, baseGeneration,
						)
					}
				}
				return nil
			},
		); err != nil {
			return err
		}
	}
	return rj.recycleHeader(baseGeneration, powerSafe, false, false)
}

// RecycleCertifiedPrefix advances the journal head under a stronger prefix
// authority than an ordinary transaction resolver. The live window must
// contain only consecutive conditional prepares. Committed prepares form one
// prefix covered by baseGeneration; every later prepare is an aborted suffix
// whose physical generation is validated but need not be covered by the root.
// This is the narrow primitive used by a checkpoint-group certificate: the
// certificate, rather than txn.vtm, decides one contiguous transaction cut.
func (rj *RecoveryJournal) RecycleCertifiedPrefix(
	baseGeneration uint64,
	powerSafe bool,
	resolve RecoveryConditionalResolver,
) error {
	if baseGeneration < rj.header.BaseGeneration {
		return fmt.Errorf("%w: recycle base generation regressed", ErrGenerationOrder)
	}
	if resolve == nil {
		return fmt.Errorf(
			"%w: certified-prefix recycle requires a resolver",
			ErrInvalidWrite,
		)
	}
	if rj.cursor != 0 {
		preparedGeneration := rj.header.BaseGeneration
		abortedSuffix := false
		if err := rj.Replay(
			rj.header.BaseGeneration, func(rec RecoveryRecord) error {
				if rec.Kind != recoveryRecordKindConditionalBatch {
					return recoveryJournalSemanticError(
						"certified-prefix window contains a nonconditional record",
					)
				}
				if preparedGeneration == ^uint64(0) ||
					rec.Generation != preparedGeneration+1 {
					return recoveryJournalSemanticError(
						"certified-prefix prepares do not form one physical generation chain",
					)
				}
				preparedGeneration = rec.Generation
				committed, err := resolve(rec.Conditional, rec.Generation)
				if err != nil {
					return err
				}
				if !committed {
					abortedSuffix = true
					return nil
				}
				if abortedSuffix {
					return recoveryJournalSemanticError(
						"certified-prefix commit follows an aborted prepare",
					)
				}
				if rec.Generation > baseGeneration {
					return fmt.Errorf(
						"%w: committed conditional generation %d is not covered by recycle generation %d",
						ErrGenerationOrder, rec.Generation, baseGeneration,
					)
				}
				return nil
			},
		); err != nil {
			return err
		}
	}
	return rj.recycleHeader(baseGeneration, powerSafe, false, false)
}

// OrderRecycleBeforeBatch is only for a power-safe, writer-exclusive
// split whose root has already completed its full device sync. Order the
// alternate header before any record overwrite. The caller must complete
// Sync(true) before acknowledgement or physical reclamation, even on abort.
// Ordered recycles preserve the current adaptive working capacity so a split
// burst does not repeatedly shrink back to InitialCapacity mid-workload.
func (rj *RecoveryJournal) OrderRecycleBeforeBatch(base uint64) (bool, error) {
	if base < rj.header.BaseGeneration || base < rj.LiveEndGeneration() {
		return false, ErrGenerationOrder
	}
	if rj.journalBarrier == nil {
		return false, rj.Recycle(base, true)
	}
	err := rj.recycleHeader(base, true, false, true)
	return err == nil, err
}

func (rj *RecoveryJournal) recycleHeader(
	baseGeneration uint64, powerSafe, closing, ordered bool,
) error {
	var shrinkTarget uint64
	if !ordered && rj.header.AdaptiveCapacity &&
		rj.header.InitialCapacity != 0 &&
		rj.header.Capacity > rj.header.InitialCapacity &&
		rj.cursor <= rj.header.Capacity/4 {
		// This window left most of the space unused. One that used it keeps it
		// for the next: growing again takes several syncs, and the first write
		// to new space makes the sync commit file system metadata as well.
		half := rj.header.Capacity / 2
		shrinkTarget = max(half-half%uint64(rj.header.SectorSize), rj.header.InitialCapacity)
	}
	if closing && rj.header.AdaptiveCapacity && !rj.header.SealedCapacity {
		target := max(uint64(rj.header.SectorSize), uint64(4096))
		if rj.header.Capacity > target {
			shrinkTarget = target
		}
	}
	// An empty journal already anchored at the requested durable generation and
	// compact target capacity is the exact target header: cursor zero also proves
	// nextSequence-1 equals the retained BaseSequence, including the terminal
	// Max/zero-sentinel pair. Do not spend an alternating-slot generation or
	// issue a redundant barrier.
	if rj.cursor == 0 && baseGeneration == rj.header.BaseGeneration && shrinkTarget == 0 {
		return nil
	}
	// Stage the advanced header and commit it to memory only after the write and
	// its sync both succeed. On failure the live manager deliberately retains the
	// old base and cursor, but the opposite header may already be observable or
	// durable. Durable callers therefore poison the handle and require reopen to
	// select the authoritative slot before any later append.
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	next := rj.header
	next.BaseGeneration = baseGeneration
	next.BaseSequence = rj.nextSequence - 1
	if next.BaseGeneration != rj.header.BaseGeneration || next.BaseSequence != rj.header.BaseSequence {
		next.ImageProof = [32]byte{}
		if a := rj.imageAnchor; a != nil && a.position == rj.Position() && a.generation == baseGeneration {
			next.ImageProof = a.proof
			// Leave the previous window readable across a source crash.
			// The next recycle or close can reclaim its space normally.
			if !closing && a.unread && rj.cursor > shrinkTarget {
				shrinkTarget = 0
			}
		} else if rj.openedEnd != 0 && rj.openedEnd == rj.cursor && rj.foldOnReplay &&
			next.BaseGeneration > rj.header.BaseGeneration && next.BaseGeneration-rj.header.BaseGeneration == next.BaseSequence-rj.header.BaseSequence {
			// Bind the first recovery fold to the records accepted on open.
			// A later restart can verify the inactive window before reuse.
			next.ImageProof = rj.openedProof
		}
	}
	if shrinkTarget != 0 {
		next.Capacity = shrinkTarget
		next.InitialCapacity = min(next.InitialCapacity, shrinkTarget)
	}
	next.RecycleCount++
	rj.imageEpoch.Add(1)
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if ordered {
		sync = rj.journalBarrier
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	rj.foldOnReplay = false
	rj.imageAnchor = nil
	rj.cursor = 0
	rj.windowEnded = false
	if rj.hasBufferedBytes.Load() {
		rj.writeBufMu.Lock()
		rj.writeBuf = rj.writeBuf[:0]
		rj.writeBufErr = nil
		rj.hasBufferedBytes.Store(false)
		rj.writeBufMu.Unlock()
	}
	rj.family = recoveryRecordFamilyEmpty
	rj.deltaEndGeneration = baseGeneration
	rj.atomicLastGeneration = 0
	rj.atomicLastKind = 0
	rj.conditionalChain = recoveryConditionalChain{}
	if shrinkTarget != 0 {
		if cap(rj.scratch) > max(int(shrinkTarget), 64<<10) {
			rj.scratch = make([]byte, RecoveryJournalHeaderSize)
		}
		total := int64(recoveryJournalRegionStart) + int64(shrinkTarget)
		if err := rj.file.Truncate(total); err == nil {
			_ = dataSync(rj.file)
		}
	}
	return nil
}

// BaseGeneration reports the generation the current live region builds upon.
func (rj *RecoveryJournal) BaseGeneration() uint64 { return rj.header.BaseGeneration }

// LiveEndGeneration reports the greatest generation described by the current
// authenticated live window. An empty window ends at BaseGeneration. Recycle
// may discard a nonempty window only when its new base covers this value.
func (rj *RecoveryJournal) LiveEndGeneration() uint64 {
	if rj == nil || rj.cursor == 0 {
		if rj == nil {
			return 0
		}
		return rj.header.BaseGeneration
	}
	if rj.family == recoveryRecordFamilyDelta {
		return rj.deltaEndGeneration
	}
	return rj.atomicLastGeneration
}

// NextSequence reports the sequence the next appended record will carry.
func (rj *RecoveryJournal) NextSequence() uint64 { return rj.nextSequence }

// Cursor reports the in-region byte offset of the next append. It is exposed
// for tests and diagnostics.
func (rj *RecoveryJournal) Cursor() uint64 { return rj.cursor }

// Replay walks the live record region and invokes fn for every record whose
// generation is strictly newer than baseGeneration, in append order. It stops
// at the first framing/checksum-invalid record (the torn or reordered tail) and
// returns nil. A checksum-valid semantic error is not a truncation: it returns
// ErrRecoveryJournalRecord and fails recovery closed. fn's error aborts replay.
func (rj *RecoveryJournal) Replay(baseGeneration uint64, fn func(RecoveryRecord) error) error {
	if err := rj.Flush(); err != nil {
		return err
	}
	if rj.header.BaseSequence == ^uint64(0) {
		return nil
	}
	stream := recoveryRecordStream{
		buffer:  rj.replayScratch.take(),
		entries: rj.replayScratch.takeEntries(),
		vjw:     rj.replayScratch.takeVJW(),
	}
	var pooledEntries *[16]RecoveryBatchEntry
	if cap(stream.entries) == 0 {
		pooledEntries = replayEntries.Acquire()
		stream.entries = pooledEntries[:0]
	}
	// Short scans share a bounded block across journals. A nested replay
	// borrows its own block for the full lifetime of its callbacks.
	var block *imageblock.Block
	if cap(stream.buffer) == 0 {
		block = imageblock.Borrow()
		stream.buffer = block[:0]
	}
	err := rj.walkRecords(&stream, false, baseGeneration, fn)
	if block != nil {
		block.Release()
	}
	if cap(stream.buffer) > imageblock.Size {
		rj.replayScratch.put(stream.buffer)
	}
	if cap(stream.entries) > len([16]RecoveryBatchEntry{}) {
		rj.replayScratch.putEntries(stream.entries)
	}
	if pooledEntries != nil {
		replayEntries.Release(pooledEntries)
	}
	rj.replayScratch.putVJW(stream.vjw)
	return err
}

// Close closes the underlying journal file.
func (rj *RecoveryJournal) Close() error {
	if rj == nil || rj.file == nil {
		return nil
	}
	rj.imageEpoch.Add(1)
	flushErr := rj.Flush()
	rj.replayScratch.close()
	rj.vjwCompressor = nil
	return errors.Join(flushErr, rj.file.Close())
}

// encodeVJWBatchBodyWith mirrors encodeVJWBatchBody using a caller-owned lazy
// *lz4.Compressor so single-writer RecoveryJournal instances never lose their
// compressor state to sync.Pool eviction under aggressive GOGC settings.
func encodeVJWBatchBodyWith(
	entries []RecoveryBatchEntry,
	sectorSize uint32,
	uncompressedPadded int,
	rawScratch []byte,
	compScratch []byte,
	compressor *lz4.Compressor,
) (payload []byte, outRaw []byte, outComp []byte, outCompressor *lz4.Compressor, compressedPadded int, ok bool) {
	if len(entries) < vjwBatchMinCompressEntries || uncompressedPadded <= int(sectorSize) {
		return nil, rawScratch, compScratch, compressor, 0, false
	}
	if cap(rawScratch) < uncompressedPadded {
		rawScratch = make([]byte, 0, uncompressedPadded)
	}
	raw := rawScratch[:0]
	var prevKey []byte
	var arenaLen uint64

	for i := range entries {
		e := entries[i]
		if len(e.Key) == 0 || e.Kind > 255 {
			return nil, raw, compScratch, compressor, 0, false
		}
		shared := 0
		if i > 0 {
			shared = vjwCommonPrefix(prevKey, e.Key)
		}
		suffix := e.Key[shared:]
		if shared > 0 {
			nextArena, addOK := checkedSizeAdd(arenaLen, uint64(len(e.Key)), RecoveryJournalMaxCapacityBytes)
			if !addOK {
				return nil, raw, compScratch, compressor, 0, false
			}
			arenaLen = nextArena
		}
		raw = append(raw, byte(e.Kind))
		raw = appendVJWVarint(raw, uint64(shared))
		raw = appendVJWVarint(raw, uint64(len(suffix)))
		raw = appendVJWVarint(raw, uint64(len(e.Value)))
		raw = append(raw, suffix...)
		raw = append(raw, e.Value...)
		if uint64(len(raw)) > RecoveryJournalMaxCapacityBytes {
			return nil, raw, compScratch, compressor, 0, false
		}
		prevKey = e.Key
	}
	rawLen := len(raw)
	if rawLen == 0 || rawLen <= vjwBatchHeaderSize {
		return nil, raw, compScratch, compressor, 0, false
	}
	bound := lz4.CompressBlockBound(rawLen)
	if bound <= 0 {
		return nil, raw, compScratch, compressor, 0, false
	}
	needComp := vjwBatchHeaderSize + bound
	if cap(compScratch) < needComp {
		compScratch = make([]byte, needComp)
	}
	comp := compScratch[:needComp]
	if compressor == nil {
		compressor = new(lz4.Compressor)
	}
	n, err := compressor.CompressBlock(raw, comp[vjwBatchHeaderSize:])
	if err != nil || n <= 0 || n >= rawLen {
		return nil, raw, compScratch, compressor, 0, false
	}
	bodyLen := vjwBatchHeaderSize + n
	padded, padOK := checkedRecoveryPadRaw(
		sectorSize,
		uint64(RecoveryJournalRecordPrefixSize)+uint64(bodyLen)+uint64(RecoveryJournalRecordTrailerSize),
	)
	if !padOK || padded >= uncompressedPadded {
		return nil, raw, compScratch, compressor, 0, false
	}
	binary.LittleEndian.PutUint32(comp[0:4], vjwBatchMagic)
	binary.LittleEndian.PutUint32(comp[4:8], uint32(rawLen))
	binary.LittleEndian.PutUint32(comp[8:12], uint32(arenaLen))
	binary.LittleEndian.PutUint32(comp[12:16], 0)
	return comp[:bodyLen], raw, compScratch, compressor, padded, true
}

// readFullAt reads exactly len(buf) bytes at off, treating a short read as a
// corrupt-journal error rather than a silent truncation.
func readFullAt(file *os.File, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := file.ReadAt(buf[total:], off+int64(total))
		total += n
		if err != nil {
			if total == len(buf) {
				return total, nil
			}
			return total, err
		}
	}
	return total, nil
}

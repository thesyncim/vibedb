package distributedtxn

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	decisionFormatVersion      = 1
	decisionSharedClockVersion = 2
	intentFormatVersion        = 1

	// decisionHeaderBytes = VTX1(4) + version(1) + status(1) + reserved(2) +
	// txnID(8) + commitTS(12) + participantCount(4) = 32 bytes.
	decisionHeaderBytes = 32
	decisionTrailerSize = 4 // CRC32C

	// intentHeaderBytes = magic(4) + version(1) + op(1) + reserved(2) +
	// txnID(8) + groupID(8) + commitTS(12) + keyLen(4) + valLen(4) = 44 bytes.
	intentHeaderBytes = 44
	intentTrailerSize = 4 // CRC32C

	// MaxDecisionParticipants caps the number of participant group IDs in a
	// single encoded decision record to keep binary decoding strictly bounded.
	MaxDecisionParticipants = 4096

	// DefaultMaxResolvedDecisions caps the number of resolved historical
	// decisions retained in MemoryDecisionStore to guarantee bounded memory
	// under sustained 2PC workloads. Unresolved decisions are never evicted.
	DefaultMaxResolvedDecisions = 65536
)

var (
	decisionMagic = [4]byte{'V', 'T', 'X', '1'}
	intentMagic   = [4]byte{'V', 'T', 'I', '1'}

	// ErrDecisionConflict is returned when a DecisionStore rejects a conflicting
	// terminal transition (e.g., COMMITTED -> ABORTED or ABORTED -> COMMITTED).
	ErrDecisionConflict = errors.New("distributed transaction decision conflict")

	// ErrWriteConflict is returned when a write or read encounters a conflicting
	// write intent or newer committed version.
	ErrWriteConflict = errors.New("distributed transaction write conflict")

	// ErrSerializationFailure is returned when serializable read-set validation
	// detects that a read key was concurrently modified before commit.
	ErrSerializationFailure = errors.New("distributed transaction serialization failure")

	// ErrCommitOutcomeUnknown is returned when a commit decision or 1PC apply
	// could not be confirmed committed or aborted after submission.
	ErrCommitOutcomeUnknown = errors.New("distributed transaction commit outcome unknown")

	// ErrSingleGroupNeedsTwoPhase is returned by a SingleGroupCommitter,
	// before anything is proposed, when the group's write set needs more
	// than one replicated command. The coordinator then commits the group
	// with two-phase commit, whose paged prepare has no size ceiling.
	ErrSingleGroupNeedsTwoPhase = errors.New("distributed transaction single-group write set needs two-phase commit")
)

// TxnDecisionStatus represents the durable coordinator decision state of an
// interactive distributed transaction.
type TxnDecisionStatus uint8

const (
	TxnDecisionUnknown TxnDecisionStatus = iota
	TxnDecisionPending
	TxnDecisionCommitted
	TxnDecisionAborted
)

// String returns a human-readable name for TxnDecisionStatus.
func (s TxnDecisionStatus) String() string {
	switch s {
	case TxnDecisionUnknown:
		return "UNKNOWN"
	case TxnDecisionPending:
		return "PENDING"
	case TxnDecisionCommitted:
		return "COMMITTED"
	case TxnDecisionAborted:
		return "ABORTED"
	default:
		return "INVALID"
	}
}

func (s TxnDecisionStatus) valid() bool {
	return s >= TxnDecisionPending && s <= TxnDecisionAborted
}

// CanTransitionTo enforces the monotone transaction decision state machine.
// Repeating the same valid state is an idempotent retry.
func (s TxnDecisionStatus) CanTransitionTo(next TxnDecisionStatus) bool {
	if !next.valid() {
		return false
	}
	if s == TxnDecisionUnknown {
		return true
	}
	if s == next {
		return true
	}
	return s == TxnDecisionPending && (next == TxnDecisionCommitted || next == TxnDecisionAborted)
}

// DecisionRecord is the durable atomic commit/abort decision record written
// by the interactive distributed transaction coordinator.
type DecisionRecord struct {
	TxnID  uint64
	Status TxnDecisionStatus
	// SharedClock marks RF3 decisions made from durable prepare timestamps.
	SharedClock  bool
	CommitTS     hlc.Timestamp
	Participants []uint64
}

func uvarintEncodedLen(v uint64) int {
	return (bits.Len64(v|1) + 6) / 7
}

// AppendDecisionRecord encodes rec into compact binary format with delta-uvarint
// sorted participant IDs and a CRC32C trailer, and appends it to dst.
// Participants must be sorted and unique.
func AppendDecisionRecord(dst []byte, rec DecisionRecord) ([]byte, error) {
	if rec.TxnID == 0 || !rec.Status.valid() {
		return nil, ErrInvalidState
	}
	if len(rec.Participants) > MaxDecisionParticipants {
		return nil, ErrTooLarge
	}
	participantsBytes := 0
	for i, gid := range rec.Participants {
		if i == 0 {
			participantsBytes += uvarintEncodedLen(gid)
		} else {
			if gid <= rec.Participants[i-1] {
				return nil, ErrCorrupt
			}
			participantsBytes += uvarintEncodedLen(gid - rec.Participants[i-1])
		}
	}

	totalLen := decisionHeaderBytes + participantsBytes + decisionTrailerSize
	start := len(dst)
	dst = slices.Grow(dst, totalLen)
	dst = dst[:start+totalLen]
	buf := dst[start:]

	copy(buf[0:4], decisionMagic[:])
	buf[4] = decisionFormatVersion
	if rec.SharedClock {
		if rec.Status != TxnDecisionCommitted || rec.CommitTS.IsEmpty() {
			return nil, ErrInvalidState
		}
		buf[4] = decisionSharedClockVersion
	}
	buf[5] = byte(rec.Status)
	buf[6] = 0
	buf[7] = 0
	binary.LittleEndian.PutUint64(buf[8:16], rec.TxnID)
	binary.BigEndian.PutUint64(buf[16:24], uint64(rec.CommitTS.WallTime)^(uint64(1)<<63))
	binary.BigEndian.PutUint32(buf[24:28], uint32(rec.CommitTS.Logical)^(uint32(1)<<31))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(rec.Participants)))

	off := decisionHeaderBytes
	for i, gid := range rec.Participants {
		v := gid
		if i > 0 {
			v = gid - rec.Participants[i-1]
		}
		off += binary.PutUvarint(buf[off:], v)
	}
	crc := crc32.Checksum(buf[:off], castagnoli)
	binary.LittleEndian.PutUint32(buf[off:off+4], crc)
	return dst, nil
}

// DecodeDecisionRecord decodes a binary DecisionRecord produced by AppendDecisionRecord.
func DecodeDecisionRecord(src []byte) (DecisionRecord, error) {
	return DecodeDecisionRecordInto(src, nil)
}

// DecodeDecisionRecordInto decodes a binary DecisionRecord using participantsBuf
// as backing storage when its capacity is sufficient, enabling zero-allocation decoding.
func DecodeDecisionRecordInto(src []byte, participantsBuf []uint64) (DecisionRecord, error) {
	if len(src) < decisionHeaderBytes+decisionTrailerSize {
		return DecisionRecord{}, ErrCorrupt
	}
	bodyEnd := len(src) - decisionTrailerSize
	wantCRC := binary.LittleEndian.Uint32(src[bodyEnd:])
	if crc32.Checksum(src[:bodyEnd], castagnoli) != wantCRC {
		return DecisionRecord{}, ErrCorrupt
	}
	return decodeDecisionRecordNoCRC(src, participantsBuf)
}

// decodeDecisionRecordNoCRC parses a DecisionRecord whose integrity is already
// guaranteed by its caller (such as private in-memory DecisionShard storage).
func decodeDecisionRecordNoCRC(src []byte, participantsBuf []uint64) (DecisionRecord, error) {
	if len(src) < decisionHeaderBytes+decisionTrailerSize {
		return DecisionRecord{}, ErrCorrupt
	}
	if !equal4(src[0:4], decisionMagic) {
		return DecisionRecord{}, ErrCorrupt
	}
	if src[4] != decisionFormatVersion && src[4] != decisionSharedClockVersion {
		return DecisionRecord{}, ErrUnsupported
	}
	if src[6] != 0 || src[7] != 0 {
		return DecisionRecord{}, ErrCorrupt
	}
	status := TxnDecisionStatus(src[5])
	if !status.valid() {
		return DecisionRecord{}, ErrCorrupt
	}
	txnID := binary.LittleEndian.Uint64(src[8:16])
	if txnID == 0 {
		return DecisionRecord{}, ErrCorrupt
	}
	commitTS, err := hlc.DecodeBinary(src[16:28])
	if err != nil {
		return DecisionRecord{}, ErrCorrupt
	}
	count := binary.LittleEndian.Uint32(src[28:32])
	if count > MaxDecisionParticipants {
		return DecisionRecord{}, ErrTooLarge
	}
	payloadLen := len(src) - decisionHeaderBytes - decisionTrailerSize
	if payloadLen < int(count) || payloadLen > int(count)*binary.MaxVarintLen64 {
		return DecisionRecord{}, ErrCorrupt
	}
	bodyEnd := len(src) - decisionTrailerSize

	var participants []uint64
	if count > 0 {
		if cap(participantsBuf) >= int(count) {
			participants = participantsBuf[:count]
		} else {
			participants = make([]uint64, count)
		}
		off := decisionHeaderBytes
		var prev uint64
		for i := range participants {
			val, n := binary.Uvarint(src[off:bodyEnd])
			if n <= 0 || (n > 1 && src[off+n-1] == 0) {
				return DecisionRecord{}, ErrCorrupt
			}
			off += n
			if i == 0 {
				prev = val
			} else {
				if val == 0 || val > ^uint64(0)-prev {
					return DecisionRecord{}, ErrCorrupt
				}
				prev += val
			}
			participants[i] = prev
		}
		if off != bodyEnd {
			return DecisionRecord{}, ErrCorrupt
		}
	}

	shared := src[4] == decisionSharedClockVersion
	if shared && (status != TxnDecisionCommitted || commitTS.IsEmpty()) {
		return DecisionRecord{}, ErrCorrupt
	}
	return DecisionRecord{
		SharedClock:  shared,
		TxnID:        txnID,
		Status:       status,
		CommitTS:     commitTS,
		Participants: participants,
	}, nil
}

// WriteOp identifies the mutation kind of a write intent.
type WriteOp uint8

const (
	WriteOpInvalid WriteOp = iota
	WriteOpPut
	WriteOpDelete
)

func (op WriteOp) valid() bool {
	return op == WriteOpPut || op == WriteOpDelete
}

// WriteIntent is a single staged key mutation sent to a participant shard group.
type WriteIntent struct {
	Op    WriteOp
	Key   []byte
	Value []byte
	// Times are the writing statement's times, borrowed like Value, when a
	// rule of the row's table reads the clock. Otherwise nil.
	Times *hlc.StatementTimes
}

// IntentRecord is the durable binary representation of a single shard write intent.
type IntentRecord struct {
	TxnID    uint64
	GroupID  uint64
	CommitTS hlc.Timestamp
	Op       WriteOp
	Key      []byte
	Value    []byte
}

// AppendIntentRecord encodes rec into compact binary format with a CRC32C trailer.
func AppendIntentRecord(dst []byte, rec IntentRecord) ([]byte, error) {
	if rec.TxnID == 0 || !rec.Op.valid() {
		return nil, ErrInvalidState
	}
	if rec.Op == WriteOpDelete && len(rec.Value) != 0 {
		return nil, ErrCorrupt
	}
	if int64(len(rec.Key))+int64(len(rec.Value)) > int64(MaxMutationBytes) {
		return nil, ErrTooLarge
	}

	totalLen := intentHeaderBytes + len(rec.Key) + len(rec.Value) + intentTrailerSize
	start := len(dst)
	dst = slices.Grow(dst, totalLen)
	dst = dst[:start+totalLen]
	buf := dst[start:]

	copy(buf[0:4], intentMagic[:])
	buf[4] = intentFormatVersion
	buf[5] = byte(rec.Op)
	buf[6] = 0
	buf[7] = 0
	binary.LittleEndian.PutUint64(buf[8:16], rec.TxnID)
	binary.LittleEndian.PutUint64(buf[16:24], rec.GroupID)
	_ = rec.CommitTS.AppendBinary(buf[24:24])
	binary.LittleEndian.PutUint32(buf[36:40], uint32(len(rec.Key)))
	binary.LittleEndian.PutUint32(buf[40:44], uint32(len(rec.Value)))

	off := intentHeaderBytes
	off += copy(buf[off:], rec.Key)
	off += copy(buf[off:], rec.Value)
	crc := crc32.Checksum(buf[:off], castagnoli)
	binary.LittleEndian.PutUint32(buf[off:off+4], crc)
	return dst, nil
}

// DecodeIntentRecord decodes a binary IntentRecord produced by AppendIntentRecord.
// The returned Key and Value slices alias src without allocating.
func DecodeIntentRecord(src []byte) (IntentRecord, error) {
	if len(src) < intentHeaderBytes+intentTrailerSize {
		return IntentRecord{}, ErrCorrupt
	}
	if !equal4(src[0:4], intentMagic) {
		return IntentRecord{}, ErrCorrupt
	}
	if src[4] != intentFormatVersion {
		return IntentRecord{}, ErrUnsupported
	}
	if src[6] != 0 || src[7] != 0 {
		return IntentRecord{}, ErrCorrupt
	}
	op := WriteOp(src[5])
	if !op.valid() {
		return IntentRecord{}, ErrCorrupt
	}
	txnID := binary.LittleEndian.Uint64(src[8:16])
	if txnID == 0 {
		return IntentRecord{}, ErrCorrupt
	}
	groupID := binary.LittleEndian.Uint64(src[16:24])
	commitTS, err := hlc.DecodeBinary(src[24:36])
	if err != nil {
		return IntentRecord{}, ErrCorrupt
	}
	keyLen := uint64(binary.LittleEndian.Uint32(src[36:40]))
	valLen := uint64(binary.LittleEndian.Uint32(src[40:44]))
	if op == WriteOpDelete && valLen != 0 {
		return IntentRecord{}, ErrCorrupt
	}
	if keyLen+valLen > uint64(MaxMutationBytes) {
		return IntentRecord{}, ErrTooLarge
	}
	expectedLen := uint64(intentHeaderBytes) + keyLen + valLen + uint64(intentTrailerSize)
	if uint64(len(src)) != expectedLen {
		return IntentRecord{}, ErrCorrupt
	}
	bodyEnd := len(src) - intentTrailerSize
	wantCRC := binary.LittleEndian.Uint32(src[bodyEnd:])
	if crc32.Checksum(src[:bodyEnd], castagnoli) != wantCRC {
		return IntentRecord{}, ErrCorrupt
	}

	keyStart := intentHeaderBytes
	keyEnd := keyStart + int(keyLen)
	valEnd := keyEnd + int(valLen)

	var keySlice, valSlice []byte
	if keyLen > 0 {
		keySlice = src[keyStart:keyEnd:keyEnd]
	}
	if valLen > 0 {
		valSlice = src[keyEnd:valEnd:valEnd]
	}

	return IntentRecord{
		TxnID:    txnID,
		GroupID:  groupID,
		CommitTS: commitTS,
		Op:       op,
		Key:      keySlice,
		Value:    valSlice,
	}, nil
}

// WriteConflictError carries structured metadata about a write-write or intent conflict.
type WriteConflictError struct {
	GroupID       uint64
	Key           []byte
	ConflictTxnID uint64
	ConflictTS    hlc.Timestamp
	// ReadTimestampOnly is true when the conflict was caused solely by a
	// participant's timestamp-cache (lastReadTS/absentReadTS) with no active
	// intent and no newer committed write, allowing safe commit-TS bumping.
	ReadTimestampOnly bool
}

func (e *WriteConflictError) Error() string {
	return ErrWriteConflict.Error()
}

func (e *WriteConflictError) Unwrap() error {
	return ErrWriteConflict
}

// SerializationFailureError wraps ErrSerializationFailure with structured
// conflict metadata so coordinators can resolve orphaned intents or apply
// Wait-Die priority ordering during serializable read-set validation.
type SerializationFailureError struct {
	GroupID       uint64
	Key           []byte
	ConflictTxnID uint64
	ConflictTS    hlc.Timestamp
}

func (e *SerializationFailureError) Error() string {
	return ErrSerializationFailure.Error()
}

func (e *SerializationFailureError) Unwrap() error {
	return ErrSerializationFailure
}

// DecisionStore persists the atomic transaction decision record (PENDING -> COMMITTED | ABORTED).
type DecisionStore interface {
	PutDecision(ctx context.Context, rec DecisionRecord) error
	GetDecision(ctx context.Context, txnID uint64) (DecisionRecord, bool, error)
}

// DecisionEnumerator is an optional interface implemented by DecisionStore
// backends that can enumerate stored transaction decisions for crash recovery.
type DecisionEnumerator interface {
	ListDecisions(ctx context.Context) ([]DecisionRecord, error)
}

// DecisionResolutionStore is an optional interface implemented by durable
// DecisionStore backends that track intent-resolution completion so startup
// recovery skips already-resolved historical decisions and avoids TxnID reuse.
type DecisionResolutionStore interface {
	MarkDecisionResolved(ctx context.Context, txnID uint64) error
	ListUnresolvedDecisions(ctx context.Context) ([]DecisionRecord, error)
	MaxDecisionTxnID() uint64
}

// ParticipantReadResult is the MVCC read outcome from a participant shard group.
type ParticipantReadResult struct {
	Decision       hlc.ReadDecision
	Value          []byte
	VersionTS      hlc.Timestamp
	Found          bool
	IntentConflict bool
	ConflictTxnID  uint64
}

// ParticipantStore is the shard-level MVCC storage interface used by InteractiveCoordinator.
type ParticipantStore interface {
	// ReadMVCC reads key in groupID at cut for readerTxnID.
	ReadMVCC(ctx context.Context, groupID uint64, key []byte, cut hlc.ReadCut, readerTxnID uint64) (ParticipantReadResult, error)

	// StageIntents atomically validates write-write conflicts and stages write intents
	// for txnID on groupID at commitTS.
	StageIntents(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, intents []WriteIntent) error

	// ValidateReads verifies that no key in readKeys on groupID was modified or
	// intent-locked by another transaction after readTS.
	ValidateReads(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte) error

	// ResolveIntent commits (commit=true) or aborts (commit=false) all write intents
	// belonging to txnID on groupID. Implementations must be idempotent.
	ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error
}

// WriteSet is one participant group's staged writes at commit. Range visits
// every write once, in a stable order, and may be called again; the visited
// slices are valid only during the callback. A write set is read-only while
// a participant holds it.
type WriteSet interface {
	Len() int
	Range(fn func(WriteIntent) error) error
	// Has reports whether the set writes key.
	Has(key []byte) bool
}

// KeySet is one participant group's read keys at commit, with the same
// iteration contract as WriteSet.
type KeySet interface {
	Len() int
	Range(fn func(key []byte) error) error
}

// WriteSetStager is an optional ParticipantStore extension that stages and
// validates a group without the coordinator materializing its writes or
// reads, so neither side holds a whole write set in memory.
type WriteSetStager interface {
	StageWriteSet(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, writes WriteSet) error
	ValidateReadSet(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, reads KeySet) error
}

// SingleGroupCapacity is an optional SingleGroupCommitter extension: the
// most writes plus read keys one-phase commit accepts. A larger group goes
// straight to two-phase commit.
type SingleGroupCapacity interface {
	SingleGroupCapacity() int
}

// SingleGroupCommitter is an optional fast-path interface implemented by ParticipantStore
// backends that can atomically validate and commit a single-shard transaction in one phase.
type SingleGroupCommitter interface {
	CommitSingleGroup(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, intents []WriteIntent) error
}

// ParticipantBatchReader is an optional ParticipantStore extension that reads
// multiple keys from a single shard group in one batched RPC instead of N+1
// sequential point reads.
type ParticipantBatchReader interface {
	ReadMVCCBatch(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64) ([]ParticipantReadResult, error)
}

// ParticipantBatchScratchReader is an optional ParticipantStore extension that
// reads multiple keys directly into scratch so results and visible values are
// copied at most once without per-batch or per-row heap allocations.
//
// Implementations must allocate the returned slice via scratch.AllocBatchResults
// and populate each visible result's Value via scratch.AppendValue (or return
// slices valid for the lifetime of scratch's current page).
type ParticipantBatchScratchReader interface {
	ReadMVCCBatchInto(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64, scratch *ScanScratch) ([]ParticipantReadResult, error)
}

// ParticipantTxnCleaner is an optional ParticipantStore extension implemented
// by backends that retain per-transaction read-tracking state (such as SSI
// observed snapshots) and should release it when a transaction finishes without
// invoking ResolveIntent or CommitSingleGroup.
type ParticipantTxnCleaner interface {
	CleanupTxn(txnID uint64)
}

var castagnoliSlicing8 = makeCastagnoliSlicing8(castagnoli)

func makeCastagnoliSlicing8(base *crc32.Table) [8][256]uint32 {
	var t [8][256]uint32
	t[0] = *base
	for i := range 256 {
		crc := t[0][i]
		for k := 1; k < 8; k++ {
			crc = t[0][byte(crc)] ^ (crc >> 8)
			t[k][i] = crc
		}
	}
	return t
}

// checksumCastagnoliNoEscape computes Castagnoli CRC32C using slicing-by-8
// without calling hash/crc32.update (whose slice parameter escapes in Go's
// escape analysis, breaking PutDecision's zero-alloc inline fast path).
func checksumCastagnoliNoEscape(p []byte) uint32 {
	crc := ^uint32(0)
	t := &castagnoliSlicing8
	for len(p) >= 8 {
		crc ^= binary.LittleEndian.Uint32(p[0:4])
		hi := binary.LittleEndian.Uint32(p[4:8])
		crc = t[7][byte(crc)] ^
			t[6][byte(crc>>8)] ^
			t[5][byte(crc>>16)] ^
			t[4][byte(crc>>24)] ^
			t[3][byte(hi)] ^
			t[2][byte(hi>>8)] ^
			t[1][byte(hi>>16)] ^
			t[0][byte(hi>>24)]
		p = p[8:]
	}
	for _, b := range p {
		crc = t[0][byte(crc)^b] ^ (crc >> 8)
	}
	return ^crc
}

// encodeDecisionInto encodes rec directly into dst without returning a slice
// reference, so callers passing a stack array or inline struct field never
// force an escape allocation. Returns ErrTooLarge if dst is smaller than the
// encoded record.
func encodeDecisionInto(dst []byte, rec DecisionRecord) (int, error) {
	if rec.TxnID == 0 || !rec.Status.valid() {
		return 0, ErrInvalidState
	}
	if len(rec.Participants) > MaxDecisionParticipants {
		return 0, ErrTooLarge
	}
	if rec.SharedClock && (rec.Status != TxnDecisionCommitted || rec.CommitTS.IsEmpty()) {
		return 0, ErrInvalidState
	}
	participantsBytes := 0
	for i, gid := range rec.Participants {
		if i == 0 {
			participantsBytes += uvarintEncodedLen(gid)
		} else {
			if gid <= rec.Participants[i-1] {
				return 0, ErrCorrupt
			}
			participantsBytes += uvarintEncodedLen(gid - rec.Participants[i-1])
		}
	}
	totalLen := decisionHeaderBytes + participantsBytes + decisionTrailerSize
	if totalLen > len(dst) {
		return 0, ErrTooLarge
	}
	buf := dst[:totalLen]
	copy(buf[0:4], decisionMagic[:])
	buf[4] = decisionFormatVersion
	if rec.SharedClock {
		buf[4] = decisionSharedClockVersion
	}
	buf[5] = byte(rec.Status)
	buf[6] = 0
	buf[7] = 0
	binary.LittleEndian.PutUint64(buf[8:16], rec.TxnID)
	binary.BigEndian.PutUint64(buf[16:24], uint64(rec.CommitTS.WallTime)^(uint64(1)<<63))
	binary.BigEndian.PutUint32(buf[24:28], uint32(rec.CommitTS.Logical)^(uint32(1)<<31))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(rec.Participants)))

	off := decisionHeaderBytes
	for i, gid := range rec.Participants {
		v := gid
		if i > 0 {
			v = gid - rec.Participants[i-1]
		}
		off += binary.PutUvarint(buf[off:], v)
	}
	crc := checksumCastagnoliNoEscape(buf[:off])
	binary.LittleEndian.PutUint32(buf[off:off+4], crc)
	return totalLen, nil
}

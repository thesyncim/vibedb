package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	decisionFormatVersion      = 1
	decisionSharedClockVersion = 2
	intentFormatVersion        = 1

	// decisionHeaderBytes = magic(4) + version(1) + status(1) + reserved(2) +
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
	decisionMagic = [4]byte{'V', 'T', 'D', '1'}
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
	wantCRC := binary.LittleEndian.Uint32(src[bodyEnd:])
	if crc32.Checksum(src[:bodyEnd], castagnoli) != wantCRC {
		return DecisionRecord{}, ErrCorrupt
	}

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

// ParticipantTxnCleaner is an optional ParticipantStore extension implemented
// by backends that retain per-transaction read-tracking state (such as SSI
// observed snapshots) and should release it when a transaction finishes without
// invoking ResolveIntent or CommitSingleGroup.
type ParticipantTxnCleaner interface {
	CleanupTxn(txnID uint64)
}

const (
	decisionShardCount      = 16
	decisionShardMask       = decisionShardCount - 1
	memoryDecisionInlineCap = 64
)

// memoryDecisionEntry is pointer-free so Go stores map[uint64]memoryDecisionEntry
// buckets on noscan spans (zero GC mark scanning across retained decisions).
// Records larger than memoryDecisionInlineCap store their bytes in shard.overflow.
type memoryDecisionEntry struct {
	inline   [memoryDecisionInlineCap]byte
	rawLen   uint8
	status   TxnDecisionStatus
	resolved bool
	commitTS hlc.Timestamp
}

type decisionShard struct {
	mu            sync.RWMutex
	records       map[uint64]memoryDecisionEntry
	overflow      map[uint64][]byte // nil unless a record exceeds memoryDecisionInlineCap
	unresolved    map[uint64]struct{}
	resolvedOrder []uint64
	resolvedHead  int
	maxTxnID      uint64
	_             cpu.CacheLinePad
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

func (sh *decisionShard) rawBytesLocked(id uint64, entry *memoryDecisionEntry) []byte {
	if entry.rawLen > 0 {
		return entry.inline[:entry.rawLen]
	}
	return sh.overflow[id]
}

// MemoryDecisionStore is a thread-safe, sharded in-memory DecisionStore backed
// by the compact binary DecisionRecord codec to enforce strict durable
// invariants while keeping resolved-decision memory strictly bounded and
// pointer-free for GC efficiency.
type MemoryDecisionStore struct {
	// 64-bit atomics first for 32-bit alignment safety.
	totalRecords  atomic.Int64
	totalResolved atomic.Int64
	maxResolved   atomic.Int64
	_             cpu.CacheLinePad

	shards [decisionShardCount]decisionShard
}

// NewMemoryDecisionStore constructs a new MemoryDecisionStore with bounded
// resolved-decision retention (DefaultMaxResolvedDecisions).
func NewMemoryDecisionStore() *MemoryDecisionStore {
	s := &MemoryDecisionStore{}
	s.maxResolved.Store(DefaultMaxResolvedDecisions)
	for i := range s.shards {
		s.shards[i].records = make(map[uint64]memoryDecisionEntry)
		s.shards[i].unresolved = make(map[uint64]struct{})
	}
	return s
}

func (s *MemoryDecisionStore) shard(txnID uint64) *decisionShard {
	return &s.shards[txnID&decisionShardMask]
}

// SetMaxResolved configures the maximum number of resolved historical decisions
// retained in memory (<= 0 disables eviction). Unresolved decisions are never evicted.
func (s *MemoryDecisionStore) SetMaxResolved(limit int) {
	s.maxResolved.Store(int64(limit))
	if limit > 0 && s.totalResolved.Load() > int64(limit) {
		s.evictGlobal(int64(limit), 0)
	}
}

// Len returns the number of decision records currently retained in memory.
func (s *MemoryDecisionStore) Len() int {
	n := s.totalRecords.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}

// PruneResolvedBefore removes resolved decisions whose CommitTS is at or before
// safeTS and returns the number of pruned records. Unresolved decisions are untouched.
func (s *MemoryDecisionStore) PruneResolvedBefore(safeTS hlc.Timestamp) int {
	pruned := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		shardPruned := 0
		for id, entry := range sh.records {
			if entry.resolved && entry.commitTS.LessEq(safeTS) {
				delete(sh.records, id)
				if sh.overflow != nil {
					delete(sh.overflow, id)
				}
				shardPruned++
			}
		}
		if shardPruned > 0 {
			sh.compactResolvedOrderLocked()
			s.totalRecords.Add(-int64(shardPruned))
			s.totalResolved.Add(-int64(shardPruned))
			pruned += shardPruned
		}
		sh.mu.Unlock()
	}
	return pruned
}

// PutDecision durably records or transitions a transaction decision record.
func (s *MemoryDecisionStore) PutDecision(ctx context.Context, rec DecisionRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if rec.TxnID == 0 || !rec.Status.valid() {
		return ErrInvalidState
	}

	var entry memoryDecisionEntry
	entry.status = rec.Status
	entry.commitTS = rec.CommitTS
	var bigRaw []byte
	if n, err := encodeDecisionInto(entry.inline[:], rec); err == nil {
		entry.rawLen = uint8(n)
	} else if !errors.Is(err, ErrTooLarge) {
		return err
	} else {
		encoded, err := AppendDecisionRecord(nil, rec)
		if err != nil {
			return err
		}
		bigRaw = encoded
	}

	sh := s.shard(rec.TxnID)
	sh.mu.Lock()
	existing, exists := sh.records[rec.TxnID]
	if exists {
		if !existing.status.CanTransitionTo(rec.Status) {
			sh.mu.Unlock()
			return ErrDecisionConflict
		}
		if existing.status == rec.Status {
			sh.mu.Unlock()
			// Idempotent retry on identical state.
			return nil
		}
	}
	sh.records[rec.TxnID] = entry
	if bigRaw != nil {
		if sh.overflow == nil {
			sh.overflow = make(map[uint64][]byte)
		}
		sh.overflow[rec.TxnID] = bigRaw
	} else if sh.overflow != nil {
		delete(sh.overflow, rec.TxnID)
	}
	sh.unresolved[rec.TxnID] = struct{}{}
	if rec.TxnID > sh.maxTxnID {
		sh.maxTxnID = rec.TxnID
	}
	sh.mu.Unlock()
	if !exists {
		s.totalRecords.Add(1)
	}
	if exists && existing.resolved {
		s.totalResolved.Add(-1)
	}
	return nil
}

// GetDecision retrieves the durable decision record for txnID.
func (s *MemoryDecisionStore) GetDecision(ctx context.Context, txnID uint64) (DecisionRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return DecisionRecord{}, false, err
	}
	sh := s.shard(txnID)
	sh.mu.RLock()
	entry, ok := sh.records[txnID]
	if !ok {
		sh.mu.RUnlock()
		return DecisionRecord{}, false, nil
	}
	src := sh.rawBytesLocked(txnID, &entry)
	rec, err := DecodeDecisionRecord(src)
	sh.mu.RUnlock()
	if err != nil {
		return DecisionRecord{}, false, err
	}
	return rec, true, nil
}

// MarkDecisionResolved marks a terminal decision as resolved so recovery
// passes skip it and bounded retention may eventually reclaim it.
func (s *MemoryDecisionStore) MarkDecisionResolved(ctx context.Context, txnID uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	sh := s.shard(txnID)
	sh.mu.Lock()
	entry, ok := sh.records[txnID]
	if !ok {
		sh.mu.Unlock()
		return ErrJournalNotFound
	}
	if entry.resolved {
		sh.mu.Unlock()
		return nil
	}
	if entry.status != TxnDecisionCommitted && entry.status != TxnDecisionAborted {
		sh.mu.Unlock()
		return ErrInvalidState
	}
	entry.resolved = true
	sh.records[txnID] = entry
	delete(sh.unresolved, txnID)
	sh.resolvedOrder = append(sh.resolvedOrder, txnID)
	limit := s.maxResolved.Load()
	total := s.totalResolved.Add(1)
	var evictedLocal int64
	if limit > 0 && total > limit {
		evictedLocal = sh.evictOneBatchLocked(total - limit)
		if evictedLocal > 0 {
			s.totalResolved.Add(-evictedLocal)
			s.totalRecords.Add(-evictedLocal)
			total -= evictedLocal
		}
	}
	sh.mu.Unlock()
	if limit > 0 && total > limit {
		s.evictGlobal(limit, int(txnID&decisionShardMask)+1)
	}
	return nil
}

func (sh *decisionShard) evictOneBatchLocked(need int64) int64 {
	var evicted int64
	for evicted < need && sh.resolvedHead < len(sh.resolvedOrder) {
		victim := sh.resolvedOrder[sh.resolvedHead]
		sh.resolvedOrder[sh.resolvedHead] = 0
		sh.resolvedHead++
		if entry, ok := sh.records[victim]; ok && entry.resolved {
			delete(sh.records, victim)
			if sh.overflow != nil {
				delete(sh.overflow, victim)
			}
			evicted++
		}
	}
	if sh.resolvedHead > 0 && sh.resolvedHead*2 >= len(sh.resolvedOrder) {
		remaining := copy(sh.resolvedOrder, sh.resolvedOrder[sh.resolvedHead:])
		clear(sh.resolvedOrder[remaining:])
		sh.resolvedOrder = sh.resolvedOrder[:remaining]
		sh.resolvedHead = 0
	}
	return evicted
}

func (s *MemoryDecisionStore) evictGlobal(limit int64, start int) {
	for pass := 0; pass < decisionShardCount; pass++ {
		total := s.totalResolved.Load()
		if total <= limit {
			return
		}
		// Evict fairly across shards (one per shard per round when many remain,
		// or the full remainder on the last shard).
		sh := &s.shards[(start+pass)&decisionShardMask]
		sh.mu.Lock()
		excess := s.totalResolved.Load() - limit
		if excess > 0 {
			take := excess
			if perShard := (excess + decisionShardCount - 1) / decisionShardCount; perShard < take {
				take = perShard
			}
			if evicted := sh.evictOneBatchLocked(take); evicted > 0 {
				s.totalResolved.Add(-evicted)
				s.totalRecords.Add(-evicted)
			}
		}
		sh.mu.Unlock()
	}
	// Final sweep if one shard held the bulk of resolved entries.
	for i := range s.shards {
		excess := s.totalResolved.Load() - limit
		if excess <= 0 {
			return
		}
		sh := &s.shards[i]
		sh.mu.Lock()
		if excess = s.totalResolved.Load() - limit; excess > 0 {
			if evicted := sh.evictOneBatchLocked(excess); evicted > 0 {
				s.totalResolved.Add(-evicted)
				s.totalRecords.Add(-evicted)
			}
		}
		sh.mu.Unlock()
	}
}

func (sh *decisionShard) compactResolvedOrderLocked() {
	write := 0
	for i := sh.resolvedHead; i < len(sh.resolvedOrder); i++ {
		id := sh.resolvedOrder[i]
		if entry, ok := sh.records[id]; ok && entry.resolved {
			sh.resolvedOrder[write] = id
			write++
		}
	}
	clear(sh.resolvedOrder[write:])
	sh.resolvedOrder = sh.resolvedOrder[:write]
	sh.resolvedHead = 0
}

// ListDecisions returns all stored decision records sorted by TxnID ascending.
func (s *MemoryDecisionStore) ListDecisions(ctx context.Context) ([]DecisionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []DecisionRecord
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		if len(sh.records) > 0 {
			out = slices.Grow(out, len(sh.records))
			for id, entry := range sh.records {
				rec, err := DecodeDecisionRecord(sh.rawBytesLocked(id, &entry))
				if err != nil {
					sh.mu.RUnlock()
					return nil, err
				}
				out = append(out, rec)
			}
		}
		sh.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b DecisionRecord) int {
		if a.TxnID < b.TxnID {
			return -1
		}
		if a.TxnID > b.TxnID {
			return 1
		}
		return 0
	})
	return out, nil
}

// ListUnresolvedDecisions returns only unresolved decision records sorted by
// TxnID ascending in O(unresolved) time.
func (s *MemoryDecisionStore) ListUnresolvedDecisions(ctx context.Context) ([]DecisionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []DecisionRecord
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		if len(sh.unresolved) > 0 {
			out = slices.Grow(out, len(sh.unresolved))
			for id := range sh.unresolved {
				if entry, ok := sh.records[id]; ok && !entry.resolved {
					rec, err := DecodeDecisionRecord(sh.rawBytesLocked(id, &entry))
					if err != nil {
						sh.mu.RUnlock()
						return nil, err
					}
					out = append(out, rec)
				}
			}
		}
		sh.mu.RUnlock()
	}
	if len(out) == 0 {
		return nil, nil
	}
	slices.SortFunc(out, func(a, b DecisionRecord) int {
		if a.TxnID < b.TxnID {
			return -1
		}
		if a.TxnID > b.TxnID {
			return 1
		}
		return 0
	})
	return out, nil
}

func decodeAndSortDecisions(raws [][]byte) ([]DecisionRecord, error) {
	if len(raws) == 0 {
		return nil, nil
	}
	out := make([]DecisionRecord, 0, len(raws))
	for _, raw := range raws {
		rec, err := DecodeDecisionRecord(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	slices.SortFunc(out, func(a, b DecisionRecord) int {
		switch {
		case a.TxnID < b.TxnID:
			return -1
		case a.TxnID > b.TxnID:
			return 1
		default:
			return 0
		}
	})
	return out, nil
}

// MaxDecisionTxnID returns the highest TxnID recorded in the store in O(shards).
func (s *MemoryDecisionStore) MaxDecisionTxnID() uint64 {
	var maxID uint64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		if sh.maxTxnID > maxID {
			maxID = sh.maxTxnID
		}
		sh.mu.RUnlock()
	}
	return maxID
}

var (
	_ DecisionStore           = (*MemoryDecisionStore)(nil)
	_ DecisionEnumerator      = (*MemoryDecisionStore)(nil)
	_ DecisionResolutionStore = (*MemoryDecisionStore)(nil)
)

type mvccKeyState struct {
	chain           hlc.VersionChain[[]byte]
	latestCommitted hlc.Timestamp
	lastReadTS      hlc.Timestamp
	activeIntentTxn uint64
	activeIntentTS  hlc.Timestamp
}

type stagedIntentRef struct {
	key []byte
	ts  hlc.Timestamp
}

type memoryGroupStore struct {
	mu           sync.RWMutex
	keys         *bytemap.Table[*mvccKeyState]
	scanIndex    []scanEntry
	scanKeyArena []byte
	scanID       uint64
	txnIntents   map[uint64][]stagedIntentRef
	absentReadTS hlc.Timestamp
	locks        atomic.Pointer[memRowLockTable]
	valSlab      []byte
}

const (
	mvccValSlabBytes    = 64 << 10
	mvccValSlabMaxEntry = 1 << 10
)

func (g *memoryGroupStore) cloneValueLocked(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	if len(src) > mvccValSlabMaxEntry {
		return bytes.Clone(src)
	}
	if len(g.valSlab)+len(src) > cap(g.valSlab) {
		g.valSlab = make([]byte, 0, mvccValSlabBytes)
	}
	start := len(g.valSlab)
	g.valSlab = append(g.valSlab, src...)
	return g.valSlab[start:len(g.valSlab):len(g.valSlab)]
}

// MemoryParticipantStore is a thread-safe multi-group MVCC ParticipantStore
// built on internal/hlc.VersionChain.
type MemoryParticipantStore struct {
	groupsSnap atomic.Pointer[map[uint64]*memoryGroupStore]
	_          cpu.CacheLinePad
	mu         sync.Mutex
	groups     map[uint64]*memoryGroupStore
}

// NewMemoryParticipantStore constructs a new MemoryParticipantStore.
func NewMemoryParticipantStore() *MemoryParticipantStore {
	snap := make(map[uint64]*memoryGroupStore)
	s := &MemoryParticipantStore{
		groups: make(map[uint64]*memoryGroupStore),
	}
	s.groupsSnap.Store(&snap)
	return s
}

func (s *MemoryParticipantStore) getGroup(groupID uint64) *memoryGroupStore {
	m := s.groupsSnap.Load()
	if m == nil {
		return nil
	}
	return (*m)[groupID]
}

func (s *MemoryParticipantStore) getOrCreateGroup(groupID uint64) *memoryGroupStore {
	if g := s.getGroup(groupID); g != nil {
		return g
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if g := s.groups[groupID]; g != nil {
		return g
	}
	g := &memoryGroupStore{
		keys:       bytemap.NewTable[*mvccKeyState](0),
		txnIntents: make(map[uint64][]stagedIntentRef),
	}
	s.groups[groupID] = g
	cp := make(map[uint64]*memoryGroupStore, len(s.groups))
	for k, v := range s.groups {
		cp[k] = v
	}
	s.groupsSnap.Store(&cp)
	return g
}

// DirectPut inserts a committed MVCC version directly into groupID at ts.
// Intended for initial state seeding and fault/concurrency testing.
func (s *MemoryParticipantStore) DirectPut(groupID uint64, key, value []byte, ts hlc.Timestamp) {
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()
	ks, _ := g.keys.Get(key)
	if ks == nil {
		ks = &mvccKeyState{}
		g.indexKey(key, ks)
	}
	ks.chain.Put(ts, g.cloneValueLocked(value))
	if ks.latestCommitted.Less(ts) {
		ks.latestCommitted = ts
	}
}

// DirectDelete inserts a committed MVCC tombstone directly into groupID at ts.
func (s *MemoryParticipantStore) DirectDelete(groupID uint64, key []byte, ts hlc.Timestamp) {
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()
	ks, _ := g.keys.Get(key)
	if ks == nil {
		ks = &mvccKeyState{}
		g.indexKey(key, ks)
	}
	ks.chain.Delete(ts)
	if ks.latestCommitted.Less(ts) {
		ks.latestCommitted = ts
	}
}

// GC prunes shadowed committed versions at or before safeTS in groupID and
// reclaims empty key-state entries whose versions and tombstones have been
// fully collected (propagating lastReadTS into absentReadTS first so
// timestamp-cache guarantees remain intact).
func (s *MemoryParticipantStore) GC(groupID uint64, safeTS hlc.Timestamp) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	pruned := 0
	live := g.scanIndex[:0]
	writeOff := uint32(0)
	for _, e := range g.scanIndex {
		k := g.scanKeyArena[e.keyOff : e.keyOff+e.keyLen]
		ks, ok := g.keys.Get(k)
		if !ok || ks == nil {
			continue
		}
		pruned += ks.chain.GC(safeTS)
		if ks.chain.Len() == 0 && ks.activeIntentTxn == 0 &&
			ks.latestCommitted.LessEq(safeTS) && ks.lastReadTS.LessEq(safeTS) {
			if g.absentReadTS.Less(ks.lastReadTS) {
				g.absentReadTS = ks.lastReadTS
			}
			g.keys.Delete(k)
			continue
		}
		if e.keyOff != writeOff {
			copy(g.scanKeyArena[writeOff:], k)
			e.keyOff = writeOff
		}
		writeOff += e.keyLen
		live = append(live, e)
	}
	clear(g.scanIndex[len(live):])
	if len(live) < cap(live)/4 {
		live = slices.Clone(live)
	}
	g.scanIndex = live
	g.scanKeyArena = g.scanKeyArena[:writeOff]
	if len(g.scanKeyArena) < cap(g.scanKeyArena)/4 {
		g.scanKeyArena = bytes.Clone(g.scanKeyArena)
	}
	if g.keys.Len() == 0 {
		g.valSlab = g.valSlab[:0]
	}
	return pruned
}

// KeyCount returns the number of distinct key-state entries currently tracked on groupID.
func (s *MemoryParticipantStore) KeyCount(groupID uint64) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.RLock()
	n := g.keys.Len()
	g.mu.RUnlock()
	return n
}

// PendingIntentCount returns the number of unresolved write intents currently
// held on groupID. Useful for verifying zero leaked intents after commit/abort/recovery.
func (s *MemoryParticipantStore) PendingIntentCount(groupID uint64) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := 0
	for _, refs := range g.txnIntents {
		total += len(refs)
	}
	return total
}

// ReadMVCC implements ParticipantStore.
func (s *MemoryParticipantStore) ReadMVCC(ctx context.Context, groupID uint64, key []byte, cut hlc.ReadCut, readerTxnID uint64) (ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return ParticipantReadResult{}, err
	}
	g := s.getOrCreateGroup(groupID)

	g.mu.Lock()
	ks, _ := g.keys.Get(key)
	if ks == nil {
		if g.absentReadTS.Less(cut.ReadTS) {
			g.absentReadTS = cut.ReadTS
		}
		g.mu.Unlock()
		return ParticipantReadResult{Decision: hlc.ReadVisible, Found: false}, nil
	}
	res := ks.chain.Read(cut, readerTxnID)
	if res.Decision == hlc.ReadVisible && !res.IntentConflict {
		if ks.lastReadTS.Less(cut.ReadTS) {
			ks.lastReadTS = cut.ReadTS
		}
	}
	var valCopy []byte
	if res.Found && len(res.Entry.Value) > 0 {
		valCopy = bytes.Clone(res.Entry.Value)
	}
	g.mu.Unlock()

	return ParticipantReadResult{
		Decision:       res.Decision,
		Value:          valCopy,
		VersionTS:      res.Entry.TS,
		Found:          res.Found,
		IntentConflict: res.IntentConflict,
		ConflictTxnID:  res.Entry.TxnID,
	}, nil
}

// ReadMVCCBatch implements ParticipantBatchReader, acquiring the group lock
// once for the entire batch instead of once per key.
func (s *MemoryParticipantStore) ReadMVCCBatch(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64) ([]ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	g := s.getOrCreateGroup(groupID)
	out := make([]ParticipantReadResult, len(keys))

	g.mu.Lock()
	for i, key := range keys {
		ks, _ := g.keys.Get(key)
		if ks == nil {
			if g.absentReadTS.Less(cut.ReadTS) {
				g.absentReadTS = cut.ReadTS
			}
			out[i] = ParticipantReadResult{Decision: hlc.ReadVisible, Found: false}
			continue
		}
		res := ks.chain.Read(cut, readerTxnID)
		if res.Decision == hlc.ReadVisible && !res.IntentConflict {
			if ks.lastReadTS.Less(cut.ReadTS) {
				ks.lastReadTS = cut.ReadTS
			}
		}
		var valCopy []byte
		if res.Found && len(res.Entry.Value) > 0 {
			valCopy = bytes.Clone(res.Entry.Value)
		}
		out[i] = ParticipantReadResult{
			Decision:       res.Decision,
			Value:          valCopy,
			VersionTS:      res.Entry.TS,
			Found:          res.Found,
			IntentConflict: res.IntentConflict,
			ConflictTxnID:  res.Entry.TxnID,
		}
	}
	g.mu.Unlock()
	return out, nil
}

// StageIntents implements ParticipantStore.
func (s *MemoryParticipantStore) StageIntents(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, intents []WriteIntent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	if len(intents) == 0 {
		return nil
	}
	if err := s.gateMemoryRowLocks(ctx, groupID, txnID, readTS, intents); err != nil {
		return err
	}

	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()

	// Phase 1: Validate all keys and operations before mutating any state.
	var cachedKS [8]*mvccKeyState
	for i := range intents {
		if !intents[i].Op.valid() {
			return ErrInvalidState
		}
		ks, _ := g.keys.Get(intents[i].Key)
		if i < len(cachedKS) {
			cachedKS[i] = ks
		}
		if ks == nil {
			if commitTS.LessEq(g.absentReadTS) {
				return &WriteConflictError{
					GroupID:           groupID,
					Key:               bytes.Clone(intents[i].Key),
					ConflictTS:        g.absentReadTS,
					ReadTimestampOnly: true,
				}
			}
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(intents[i].Key),
				ConflictTxnID: ks.activeIntentTxn,
				ConflictTS:    ks.activeIntentTS,
			}
		}
		if readTS.Less(ks.latestCommitted) || commitTS.LessEq(ks.latestCommitted) {
			return &WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[i].Key),
				ConflictTS: ks.latestCommitted,
			}
		}
		// Timestamp-cache check: never stage a write at or before a timestamp
		// already observed by a reader on this key (prevents fractured reads and
		// lost updates across shards).
		if commitTS.LessEq(ks.lastReadTS) {
			return &WriteConflictError{
				GroupID:           groupID,
				Key:               bytes.Clone(intents[i].Key),
				ConflictTS:        ks.lastReadTS,
				ReadTimestampOnly: true,
			}
		}
	}

	// Phase 2: Stage intents atomically on this group.
	refs := g.txnIntents[txnID]
	for i := range intents {
		var ks *mvccKeyState
		if i < len(cachedKS) {
			ks = cachedKS[i]
		} else {
			ks, _ = g.keys.Get(intents[i].Key)
		}
		if ks == nil {
			ks, _ = g.keys.Get(intents[i].Key)
			if ks == nil {
				ks = &mvccKeyState{}
				g.indexKey(intents[i].Key, ks)
			}
		}
		if ks.activeIntentTxn == txnID {
			// Idempotent retry: replace existing intent if timestamp differs.
			if !ks.activeIntentTS.Equal(commitTS) {
				ks.chain.ResolveIntent(ks.activeIntentTS, txnID, false)
			}
		}
		switch intents[i].Op {
		case WriteOpPut:
			ks.chain.PutIntent(commitTS, txnID, g.cloneValueLocked(intents[i].Value))
		case WriteOpDelete:
			ks.chain.DeleteIntent(commitTS, txnID)
		default:
			return ErrInvalidState
		}
		ks.activeIntentTxn = txnID
		ks.activeIntentTS = commitTS
		updated := false
		for j := range refs {
			if bytes.Equal(refs[j].key, intents[i].Key) {
				refs[j].ts = commitTS
				updated = true
				break
			}
		}
		if !updated {
			refs = append(refs, stagedIntentRef{key: g.cloneValueLocked(intents[i].Key), ts: commitTS})
		}
	}
	g.txnIntents[txnID] = refs
	return nil
}

// ValidateReads implements ParticipantStore.
func (s *MemoryParticipantStore) ValidateReads(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(readKeys) == 0 {
		return nil
	}
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	for _, key := range readKeys {
		ks, _ := g.keys.Get(key)
		if ks == nil {
			continue
		}
		// Another transaction has an active intent on a key we read.
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &SerializationFailureError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: ks.activeIntentTxn,
				ConflictTS:    ks.activeIntentTS,
			}
		}
		// A committed version newer than our readTS appeared on a key we read.
		if readTS.Less(ks.latestCommitted) {
			return &SerializationFailureError{
				GroupID:    groupID,
				Key:        bytes.Clone(key),
				ConflictTS: ks.latestCommitted,
			}
		}
	}
	return nil
}

// ResolveIntent implements ParticipantStore.
func (s *MemoryParticipantStore) ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}

	var releaseLT *memRowLockTable
	defer func() {
		if releaseLT != nil && releaseLT.active.Load() > 0 {
			releaseLT.releaseAll(txnID)
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()
	releaseLT = g.locks.Load()

	refs, ok := g.txnIntents[txnID]
	if !ok {
		return nil
	}
	for _, ref := range refs {
		ks, _ := g.keys.Get(ref.key)
		if ks == nil {
			continue
		}
		resolved := ks.chain.ResolveIntent(ref.ts, txnID, commit)
		if !resolved && !ref.ts.Equal(commitTS) {
			resolved = ks.chain.ResolveIntent(commitTS, txnID, commit)
		}
		if resolved && commit {
			effectiveTS := ref.ts
			if effectiveTS.Less(commitTS) {
				effectiveTS = commitTS
			}
			if ks.latestCommitted.Less(effectiveTS) {
				ks.latestCommitted = effectiveTS
			}
		}
		if ks.activeIntentTxn == txnID {
			ks.activeIntentTxn = 0
			ks.activeIntentTS = hlc.Timestamp{}
		}
	}
	delete(g.txnIntents, txnID)
	return nil
}

// CommitSingleGroup implements SingleGroupCommitter for zero-overhead single-shard commits.
func (s *MemoryParticipantStore) CommitSingleGroup(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, intents []WriteIntent) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, nil, intents)
}

// CommitSingleGroupSpans implements SingleGroupSpanCommitter: the spans
// validate under the same group lock as the keys and the writes.
func (s *MemoryParticipantStore) CommitSingleGroupSpans(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, spans ReadSpanSet, intents []WriteIntent) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
}

func (s *MemoryParticipantStore) commitSingleGroup(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, spans ReadSpanSet, intents []WriteIntent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	if err := s.gateMemoryRowLocks(ctx, groupID, txnID, readTS, intents); err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	var releaseLT *memRowLockTable
	defer func() {
		if releaseLT != nil && releaseLT.active.Load() > 0 {
			releaseLT.releaseAll(txnID)
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()

	// Validate read set (serializable check) if provided.
	for _, key := range readKeys {
		ks, _ := g.keys.Get(key)
		if ks == nil {
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &SerializationFailureError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: ks.activeIntentTxn,
				ConflictTS:    ks.activeIntentTS,
			}
		}
		if readTS.Less(ks.latestCommitted) {
			return &SerializationFailureError{
				GroupID:    groupID,
				Key:        bytes.Clone(key),
				ConflictTS: ks.latestCommitted,
			}
		}
	}

	if spans != nil {
		if err := spans.Range(func(sp ReadSpan) error {
			return g.validateSpanLocked(groupID, txnID, readTS, sp)
		}); err != nil {
			return err
		}
	}

	// Validate write set (operations + write-write conflict + timestamp-cache check).
	var cachedKS [8]*mvccKeyState
	for i := range intents {
		if !intents[i].Op.valid() {
			return ErrInvalidState
		}
		ks, _ := g.keys.Get(intents[i].Key)
		if i < len(cachedKS) {
			cachedKS[i] = ks
		}
		if ks == nil {
			if commitTS.LessEq(g.absentReadTS) {
				return &WriteConflictError{
					GroupID:           groupID,
					Key:               bytes.Clone(intents[i].Key),
					ConflictTS:        g.absentReadTS,
					ReadTimestampOnly: true,
				}
			}
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(intents[i].Key),
				ConflictTxnID: ks.activeIntentTxn,
				ConflictTS:    ks.activeIntentTS,
			}
		}
		if readTS.Less(ks.latestCommitted) || commitTS.LessEq(ks.latestCommitted) {
			return &WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[i].Key),
				ConflictTS: ks.latestCommitted,
			}
		}
		if commitTS.LessEq(ks.lastReadTS) {
			return &WriteConflictError{
				GroupID:           groupID,
				Key:               bytes.Clone(intents[i].Key),
				ConflictTS:        ks.lastReadTS,
				ReadTimestampOnly: true,
			}
		}
	}

	// Commit directly in one atomic step under group lock.
	for i := range intents {
		var ks *mvccKeyState
		if i < len(cachedKS) {
			ks = cachedKS[i]
		} else {
			ks, _ = g.keys.Get(intents[i].Key)
		}
		if ks == nil {
			ks, _ = g.keys.Get(intents[i].Key)
			if ks == nil {
				ks = &mvccKeyState{}
				g.indexKey(intents[i].Key, ks)
			}
		}
		switch intents[i].Op {
		case WriteOpPut:
			ks.chain.Put(commitTS, g.cloneValueLocked(intents[i].Value))
		case WriteOpDelete:
			ks.chain.Delete(commitTS)
		default:
			return ErrInvalidState
		}
		if ks.latestCommitted.Less(commitTS) {
			ks.latestCommitted = commitTS
		}
	}
	releaseLT = g.locks.Load()
	return nil
}

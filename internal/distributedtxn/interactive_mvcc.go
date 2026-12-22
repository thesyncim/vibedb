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
	_ = rec.CommitTS.AppendBinary(buf[16:16])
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

type memoryDecisionEntry struct {
	raw      []byte
	status   TxnDecisionStatus
	commitTS hlc.Timestamp
	resolved bool
}

// MemoryDecisionStore is a thread-safe in-memory DecisionStore backed by the compact
// binary DecisionRecord codec to enforce strict durable invariants while keeping
// resolved-decision memory strictly bounded.
type MemoryDecisionStore struct {
	mu            sync.RWMutex
	records       map[uint64]memoryDecisionEntry
	unresolved    map[uint64]struct{}
	resolvedOrder []uint64
	resolvedHead  int
	maxResolved   int
	maxTxnID      uint64
}

// NewMemoryDecisionStore constructs a new MemoryDecisionStore with bounded
// resolved-decision retention (DefaultMaxResolvedDecisions).
func NewMemoryDecisionStore() *MemoryDecisionStore {
	return &MemoryDecisionStore{
		records:     make(map[uint64]memoryDecisionEntry),
		unresolved:  make(map[uint64]struct{}),
		maxResolved: DefaultMaxResolvedDecisions,
	}
}

// SetMaxResolved configures the maximum number of resolved historical decisions
// retained in memory (<= 0 disables eviction). Unresolved decisions are never evicted.
func (s *MemoryDecisionStore) SetMaxResolved(limit int) {
	s.mu.Lock()
	s.maxResolved = limit
	s.evictResolvedLocked()
	s.mu.Unlock()
}

// Len returns the number of decision records currently retained in memory.
func (s *MemoryDecisionStore) Len() int {
	s.mu.RLock()
	n := len(s.records)
	s.mu.RUnlock()
	return n
}

// PruneResolvedBefore removes resolved decisions whose CommitTS is at or before
// safeTS and returns the number of pruned records. Unresolved decisions are untouched.
func (s *MemoryDecisionStore) PruneResolvedBefore(safeTS hlc.Timestamp) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	pruned := 0
	for id, entry := range s.records {
		if entry.resolved && entry.commitTS.LessEq(safeTS) {
			delete(s.records, id)
			pruned++
		}
	}
	if pruned > 0 {
		s.compactResolvedOrderLocked()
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

	var encodedBuf [decisionHeaderBytes + 64 + decisionTrailerSize]byte
	encoded, err := AppendDecisionRecord(encodedBuf[:0], rec)
	if err != nil {
		return err
	}
	stored := bytes.Clone(encoded)

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.records[rec.TxnID]; ok {
		if !existing.status.CanTransitionTo(rec.Status) {
			return ErrDecisionConflict
		}
		if existing.status == rec.Status {
			// Idempotent retry on identical state.
			return nil
		}
	}
	s.records[rec.TxnID] = memoryDecisionEntry{
		raw:      stored,
		status:   rec.Status,
		commitTS: rec.CommitTS,
	}
	s.unresolved[rec.TxnID] = struct{}{}
	if rec.TxnID > s.maxTxnID {
		s.maxTxnID = rec.TxnID
	}
	return nil
}

// GetDecision retrieves the durable decision record for txnID.
func (s *MemoryDecisionStore) GetDecision(ctx context.Context, txnID uint64) (DecisionRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return DecisionRecord{}, false, err
	}
	s.mu.RLock()
	entry, ok := s.records[txnID]
	s.mu.RUnlock()
	if !ok {
		return DecisionRecord{}, false, nil
	}
	rec, err := DecodeDecisionRecord(entry.raw)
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
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.records[txnID]
	if !ok {
		return ErrJournalNotFound
	}
	if entry.resolved {
		return nil
	}
	if entry.status != TxnDecisionCommitted && entry.status != TxnDecisionAborted {
		return ErrInvalidState
	}
	entry.resolved = true
	s.records[txnID] = entry
	delete(s.unresolved, txnID)
	s.resolvedOrder = append(s.resolvedOrder, txnID)
	s.evictResolvedLocked()
	return nil
}

func (s *MemoryDecisionStore) evictResolvedLocked() {
	if s.maxResolved <= 0 {
		return
	}
	for len(s.resolvedOrder)-s.resolvedHead > s.maxResolved {
		victim := s.resolvedOrder[s.resolvedHead]
		s.resolvedOrder[s.resolvedHead] = 0
		s.resolvedHead++
		if entry, ok := s.records[victim]; ok && entry.resolved {
			delete(s.records, victim)
		}
	}
	if s.resolvedHead > 0 && s.resolvedHead*2 >= len(s.resolvedOrder) {
		remaining := copy(s.resolvedOrder, s.resolvedOrder[s.resolvedHead:])
		clear(s.resolvedOrder[remaining:])
		s.resolvedOrder = s.resolvedOrder[:remaining]
		s.resolvedHead = 0
	}
}

func (s *MemoryDecisionStore) compactResolvedOrderLocked() {
	write := 0
	for i := s.resolvedHead; i < len(s.resolvedOrder); i++ {
		id := s.resolvedOrder[i]
		if entry, ok := s.records[id]; ok && entry.resolved {
			s.resolvedOrder[write] = id
			write++
		}
	}
	clear(s.resolvedOrder[write:])
	s.resolvedOrder = s.resolvedOrder[:write]
	s.resolvedHead = 0
}

// ListDecisions returns all stored decision records sorted by TxnID ascending.
func (s *MemoryDecisionStore) ListDecisions(ctx context.Context) ([]DecisionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	raws := make([][]byte, 0, len(s.records))
	for _, entry := range s.records {
		raws = append(raws, entry.raw)
	}
	s.mu.RUnlock()
	return decodeAndSortDecisions(raws)
}

// ListUnresolvedDecisions returns only unresolved decision records sorted by
// TxnID ascending in O(unresolved) time.
func (s *MemoryDecisionStore) ListUnresolvedDecisions(ctx context.Context) ([]DecisionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	if len(s.unresolved) == 0 {
		s.mu.RUnlock()
		return nil, nil
	}
	raws := make([][]byte, 0, len(s.unresolved))
	for id := range s.unresolved {
		if entry, ok := s.records[id]; ok && !entry.resolved {
			raws = append(raws, entry.raw)
		}
	}
	s.mu.RUnlock()
	return decodeAndSortDecisions(raws)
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

// MaxDecisionTxnID returns the highest TxnID recorded in the store in O(1).
func (s *MemoryDecisionStore) MaxDecisionTxnID() uint64 {
	s.mu.RLock()
	maxID := s.maxTxnID
	s.mu.RUnlock()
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
	key string
	ts  hlc.Timestamp
}

type memoryGroupStore struct {
	mu           sync.RWMutex
	keys         map[string]*mvccKeyState
	scanIndex    []scanEntry
	scanID       uint64
	txnIntents   map[uint64][]stagedIntentRef
	absentReadTS hlc.Timestamp
	locks        *memRowLockTable
}

// MemoryParticipantStore is a thread-safe multi-group MVCC ParticipantStore
// built on internal/hlc.VersionChain.
type MemoryParticipantStore struct {
	mu     sync.RWMutex
	groups map[uint64]*memoryGroupStore
}

// NewMemoryParticipantStore constructs a new MemoryParticipantStore.
func NewMemoryParticipantStore() *MemoryParticipantStore {
	return &MemoryParticipantStore{
		groups: make(map[uint64]*memoryGroupStore),
	}
}

func (s *MemoryParticipantStore) getGroup(groupID uint64) *memoryGroupStore {
	s.mu.RLock()
	g := s.groups[groupID]
	s.mu.RUnlock()
	return g
}

func (s *MemoryParticipantStore) getOrCreateGroup(groupID uint64) *memoryGroupStore {
	s.mu.RLock()
	g := s.groups[groupID]
	s.mu.RUnlock()
	if g != nil {
		return g
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if g = s.groups[groupID]; g != nil {
		return g
	}
	g = &memoryGroupStore{
		keys:       make(map[string]*mvccKeyState),
		txnIntents: make(map[uint64][]stagedIntentRef),
	}
	s.groups[groupID] = g
	return g
}

// DirectPut inserts a committed MVCC version directly into groupID at ts.
// Intended for initial state seeding and fault/concurrency testing.
func (s *MemoryParticipantStore) DirectPut(groupID uint64, key, value []byte, ts hlc.Timestamp) {
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()
	ks := g.keys[string(key)]
	if ks == nil {
		ks = &mvccKeyState{}
		g.indexKey(string(key), ks)
	}
	ks.chain.Put(ts, bytes.Clone(value))
	if ks.latestCommitted.Less(ts) {
		ks.latestCommitted = ts
	}
}

// DirectDelete inserts a committed MVCC tombstone directly into groupID at ts.
func (s *MemoryParticipantStore) DirectDelete(groupID uint64, key []byte, ts hlc.Timestamp) {
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()
	ks := g.keys[string(key)]
	if ks == nil {
		ks = &mvccKeyState{}
		g.indexKey(string(key), ks)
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
	for k, ks := range g.keys {
		pruned += ks.chain.GC(safeTS)
		if ks.chain.Len() == 0 && ks.activeIntentTxn == 0 &&
			ks.latestCommitted.LessEq(safeTS) && ks.lastReadTS.LessEq(safeTS) {
			if g.absentReadTS.Less(ks.lastReadTS) {
				g.absentReadTS = ks.lastReadTS
			}
			delete(g.keys, k)
		}
	}
	if len(g.keys) != len(g.scanIndex) {
		live := g.scanIndex[:0]
		for _, e := range g.scanIndex {
			if g.keys[e.key] != nil {
				live = append(live, e)
			}
		}
		clear(g.scanIndex[len(live):])
		if len(live) < cap(live)/4 {
			live = slices.Clone(live)
		}
		g.scanIndex = live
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
	n := len(g.keys)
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
	ks := g.keys[string(key)]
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
		ks := g.keys[string(key)]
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
	for i := range intents {
		if !intents[i].Op.valid() {
			return ErrInvalidState
		}
		ks := g.keys[string(intents[i].Key)]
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
		kstr := string(intents[i].Key)
		ks := g.keys[kstr]
		if ks == nil {
			ks = &mvccKeyState{}
			g.indexKey(kstr, ks)
		}
		if ks.activeIntentTxn == txnID {
			// Idempotent retry: replace existing intent if timestamp differs.
			if !ks.activeIntentTS.Equal(commitTS) {
				ks.chain.ResolveIntent(ks.activeIntentTS, txnID, false)
			}
		}
		switch intents[i].Op {
		case WriteOpPut:
			ks.chain.PutIntent(commitTS, txnID, bytes.Clone(intents[i].Value))
		case WriteOpDelete:
			ks.chain.DeleteIntent(commitTS, txnID)
		default:
			return ErrInvalidState
		}
		ks.activeIntentTxn = txnID
		ks.activeIntentTS = commitTS
		updated := false
		for j := range refs {
			if refs[j].key == kstr {
				refs[j].ts = commitTS
				updated = true
				break
			}
		}
		if !updated {
			refs = append(refs, stagedIntentRef{key: kstr, ts: commitTS})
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
		ks := g.keys[string(key)]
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
			releaseLT.mu.Lock()
			releaseLT.releaseAllLocked(txnID)
			releaseLT.mu.Unlock()
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()
	releaseLT = g.locks

	refs, ok := g.txnIntents[txnID]
	if !ok {
		return nil
	}
	for _, ref := range refs {
		ks := g.keys[ref.key]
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
			releaseLT.mu.Lock()
			releaseLT.releaseAllLocked(txnID)
			releaseLT.mu.Unlock()
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()

	// Validate read set (serializable check) if provided.
	for _, key := range readKeys {
		ks := g.keys[string(key)]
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
	for i := range intents {
		if !intents[i].Op.valid() {
			return ErrInvalidState
		}
		ks := g.keys[string(intents[i].Key)]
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
		kstr := string(intents[i].Key)
		ks := g.keys[kstr]
		if ks == nil {
			ks = &mvccKeyState{}
			g.indexKey(kstr, ks)
		}
		switch intents[i].Op {
		case WriteOpPut:
			ks.chain.Put(commitTS, bytes.Clone(intents[i].Value))
		case WriteOpDelete:
			ks.chain.Delete(commitTS)
		default:
			return ErrInvalidState
		}
		if ks.latestCommitted.Less(commitTS) {
			ks.latestCommitted = commitTS
		}
	}
	releaseLT = g.locks
	return nil
}

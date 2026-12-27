package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"math"
)

const (
	transactionCodecSentinel = uint16(0)

	transactionControlHeaderBytes = 380
	// A paged target control extends the fixed header with three uint64
	// counters: pages staged, pages released and mutations staged. An
	// unpaged control keeps the 380-byte header byte for byte.
	transactionPagedControlHeaderBytes = transactionControlHeaderBytes + 24
	transactionPayloadHeaderBytes      = 96
	transactionManifestHeaderBytes     = 112
	transactionMutationHeaderBytes     = 160
	transactionIntentHeaderBytes       = 80
	transactionControlStorageKeyBytes  = 18
	transactionPayloadStorageKeyBytes  = 17
	transactionManifestKeyBytes        = 21
	transactionMutationKeyBytes        = 23
	// An intent's storage key is {prefix, relation, ordered key}: three
	// bytes and the raw key itself when it is at most
	// transactionIntentInlineKeyBytes long, else its first
	// transactionIntentInlineKeyBytes bytes and its SHA-256. The longest
	// form is exactly the store's key bound.
	transactionIntentKeyPrefixBytes = 3
	transactionIntentInlineKeyBytes = 221
	maxTransactionIntentKeyBytes    = transactionIntentKeyPrefixBytes + transactionIntentInlineKeyBytes + sha256.Size

	MaxTransactionControlRecordBytes = transactionPagedControlHeaderBytes +
		distributedtxn.MaxIntentScopes*8 + recordChecksumLen
	// maxUnpagedTransactionControlRecordBytes is the largest unpaged
	// control. The frozen system-table limits derive from it.
	maxUnpagedTransactionControlRecordBytes = transactionControlHeaderBytes +
		distributedtxn.MaxIntentScopes*8 + recordChecksumLen
	// PagedTargetPageFramingBytes is the most a paged page stores beyond
	// the same mutations staged unpaged: the control extension and the
	// page index in each relation row's key and header. A paged begin
	// carries its page 0 with the coordinator, so the gateway budgets page
	// 0 of a begin this much below the frozen batch bytes.
	PagedTargetPageFramingBytes = (transactionPagedControlHeaderBytes - transactionControlHeaderBytes) +
		replication.MaxRelationsPerBundle*((transactionPagedRelationPayloadKeyBytes-transactionRelationPayloadKeyBytes)+
			(transactionPagedRelationPayloadHeaderBytes-transactionRelationPayloadHeaderBytes))
	// maxTransactionCoordinatorPayloadBytes bounds a stored coordinator
	// payload of any kind. An interactive coordinator's VTCI is bounded only
	// by the begin command that carries it, which exceeds the inline VTC1
	// record bound; each kind still enforces its own bound.
	maxTransactionCoordinatorPayloadBytes = max(distributedtxn.MaxCoordinatorRecordBytes,
		distributedtxn.MaxInteractiveCoordinatorRecordBytes)
	MaxTransactionCoordinatorPayloadRecordBytes = transactionPayloadHeaderBytes +
		maxTransactionCoordinatorPayloadBytes + recordChecksumLen
	MaxTransactionManifestPageRecordBytes = transactionManifestHeaderBytes +
		distributedtxn.ManifestSegmentBytes + recordChecksumLen
	MaxTransactionNativeMutationRecordBytes = transactionMutationHeaderBytes +
		replication.MaxMutationKeyBytes + replication.MaxMutationValueBytes +
		hlc.StatementTimesBytes + recordChecksumLen
	MaxTransactionIntentRecordBytes = transactionIntentHeaderBytes +
		replication.MaxMutationKeyBytes + recordChecksumLen

	// MaxTransactionResidentBytes is the byte admission ceiling of one
	// unpaged target, whose single command is already bounded far below it.
	// A paged target has no ceiling: its resident bytes are uint64 counters
	// bounded only by the disk.
	MaxTransactionResidentBytes = 128 << 20
)

const (
	transactionControlPrefix byte = 0x10 + iota
	transactionPayloadPrefix
	transactionManifestPrefix
	transactionMutationPrefix
	transactionIntentPrefix
)

var (
	ErrTransactionStateCorrupt = errors.New("replicatedstate: corrupt transaction state")

	transactionControlMagic  = [8]byte{'V', 'D', 'B', 'T', 'C', 'T', 'L', 0}
	transactionPayloadMagic  = [8]byte{'V', 'D', 'B', 'T', 'P', 'A', 'Y', 0}
	transactionManifestMagic = [8]byte{'V', 'D', 'B', 'T', 'P', 'A', 'G', 0}
	transactionMutationMagic = [8]byte{'V', 'D', 'B', 'T', 'M', 'U', 'T', 0}
	transactionIntentMagic   = [8]byte{'V', 'D', 'B', 'T', 'I', 'N', 'T', 0}

	transactionControlChecksumDomain = []byte(
		"vibedb/replicated-state/transaction-control-checksum\x00",
	)
	transactionPayloadChecksumDomain = []byte(
		"vibedb/replicated-state/transaction-payload-checksum\x00",
	)
	transactionManifestChecksumDomain = []byte(
		"vibedb/replicated-state/transaction-manifest-checksum\x00",
	)
	transactionMutationChecksumDomain = []byte(
		"vibedb/replicated-state/transaction-mutation-checksum\x00",
	)
	transactionMutationDigestDomain = []byte(
		"vibedb/replicated-state/transaction-mutation-digest\x00",
	)
	transactionIntentChecksumDomain = []byte(
		"vibedb/replicated-state/transaction-intent-checksum\x00",
	)
	transactionManifestChainDomain = [8]byte{'V', 'T', 'M', 'C', 'H', 'N', '1', 0}
	transactionManifestRootDomain  = [8]byte{'V', 'T', 'M', 'R', 'O', 'T', '1', 0}
	transactionManifestCRC         = crc32c.Table
)

// TransactionControl is the compact durable authority for one coordinator or
// target. Creation identity survives retirement/release so delayed stage
// retries cannot become new. Last* retains the exact applied transition needed
// to settle a response-lost retry after the ordinary session ring is gone.
type TransactionControl struct {
	ID    distributedtxn.ID
	Role  distributedtxn.ReplicatedRole
	State uint8

	Revision           uint64
	ControllerEpoch    uint64
	ExecutionPinDigest distributedtxn.Digest
	PayloadKind        distributedtxn.ReplicatedPayloadKind
	PayloadDigest      distributedtxn.Digest
	PayloadBytes       uint64
	PayloadCount       uint64
	// PayloadRelationCount is zero for coordinators and the exact number of
	// packed native relation rows for a target stage.
	PayloadRelationCount uint16

	CoordinatorGroup            replication.ID128
	CoordinatorShardIncarnation replication.ID128
	CoordinatorAllocation       uint64
	MutationDigest              distributedtxn.Digest
	// BucketBits is a target's intent bucket width; a coordinator's is zero.
	BucketBits   uint8
	IntentScopes []distributedtxn.IntentScope

	AffectedRows      int64
	AffectedRowsValid bool
	// CoordinatorTargetOrdinal occupies the same durable scalar as
	// AffectedRows. Active coordinators never publish affected rows, while
	// targets never own a coordinator ordinal, so the role overlay keeps
	// the fixed control record compact.
	CoordinatorTargetOrdinal uint64
	// TargetOrdinal reuses the affected-row scalar only for compact
	// cancellation witnesses. It binds a missing target's exact manifest
	// position without growing every durable control.
	TargetOrdinal uint32
	// PrepareResultCode is the immutable prepare vote. Direct controls encode
	// ResultIntentBusy in the otherwise-unused zero vote bits; the
	// CancellationWitness flag distinguishes that from a cancellation witness,
	// which has no vote.
	PrepareResultCode uint32
	// CancellationWitness is the compact abort fence for a target whose
	// stage+prepare outcome was never observed. It carries no mutation image or
	// vote and permanently prevents a delayed creation command from installing
	// intents under the same transaction identity.
	CancellationWitness bool
	// CoordinatorDecision is invalid while staging, matches the live terminal
	// decision, and survives Retired so delayed Commit/Abort retries remain
	// distinguishable after child-row reclamation.
	CoordinatorDecision distributedtxn.CoordinatorState

	ResidentControlBytes  uint64
	ResidentPayloadBytes  uint64
	ResidentManifestBytes uint64
	ResidentMutationBytes uint64
	ResidentIntentBytes   uint64

	LastOperation        distributedtxn.ReplicatedOperation
	LastExpectedRevision uint64
	LastCommandDigest    replication.Digest
	LastResultCode       uint32
	LastAppliedIndex     uint64

	// Manifest* is the O(1) incremental seal witness for a segmented
	// coordinator. NextPage and NextTarget identify the only canonical
	// successor; EncodedBytes and ChainDigest bind every accepted page without
	// rescanning retained page rows. The tuple is zero before the first page and
	// for every non-manifest transaction.
	ManifestNextPage     uint32
	ManifestNextTarget   uint64
	ManifestEncodedBytes uint64
	ManifestChainDigest  distributedtxn.Digest
	// PrepareCommandDigest role-overlays ManifestChainDigest for targets.
	// Target controls never own manifest progress; retaining the original
	// prepare command digest makes response-lost vote lookup exact even after a
	// finish operation overwrites LastCommandDigest.
	PrepareCommandDigest replication.Digest
	// PrepareTimestamp is a target's commit clock after the entry that
	// prepared it; empty unless the prepare voted yes. It role-overlays
	// ManifestNextPage and ManifestNextTarget, which targets never own.
	PrepareTimestamp hlc.Timestamp
	// Paged marks a target staged as two or more pages. Its control uses the
	// extended header. PagesStaged and PagesReleased are the resumable
	// progress counters, and PayloadCount is the full uint64 mutation count.
	// PageChain is the running chain c_PagesStaged while the target stages
	// without a vote; it role-overlays PrepareCommandDigest, which a vote
	// replaces it with.
	Paged         bool
	PagesStaged   uint64
	PagesReleased uint64
	PageChain     distributedtxn.Digest
	// CommitTimestamp is the transaction's single commit timestamp. A
	// coordinator records it with a commit decision; a target records the one
	// its commit apply-release carried, which is the timestamp its rows became
	// visible at. Both survive release and retirement with the control.
	CommitTimestamp hlc.Timestamp
	// BeginWall is the begin wall the creating command carried (header
	// 372:380). Reclaiming the control raises the group's reclaim floor
	// above it, so no delayed creation of the same transaction can recreate
	// the control. A direct lane control keeps the greatest begin wall of its
	// applies.
	BeginWall int64
}

// TransactionControlView borrows the encoded row and uses caller-owned scope
// storage. Bytes and all borrowed slices are capacity-clamped.
type TransactionControlView struct {
	TransactionControl
	raw []byte
}

func (view TransactionControlView) Bytes() []byte {
	return view.raw[:len(view.raw):len(view.raw)]
}

func (view TransactionControlView) StorageKey() ([transactionControlStorageKeyBytes]byte, error) {
	return TransactionControlStorageKey(view.Role, view.ID)
}

func TransactionControlStorageKey(
	role distributedtxn.ReplicatedRole,
	id distributedtxn.ID,
) ([transactionControlStorageKeyBytes]byte, error) {
	var key [transactionControlStorageKeyBytes]byte
	if !transactionRoleValid(role) || id.IsZero() {
		return key, ErrTransactionStateCorrupt
	}
	key[0] = transactionControlPrefix
	key[1] = byte(role)
	copy(key[2:], id[:])
	return key, nil
}

func TransactionCoordinatorPayloadStorageKey(
	id distributedtxn.ID,
) ([transactionPayloadStorageKeyBytes]byte, error) {
	var key [transactionPayloadStorageKeyBytes]byte
	if id.IsZero() {
		return key, ErrTransactionStateCorrupt
	}
	key[0] = transactionPayloadPrefix
	copy(key[1:], id[:])
	return key, nil
}

func TransactionManifestPageStorageKey(
	id distributedtxn.ID,
	index uint32,
) ([transactionManifestKeyBytes]byte, error) {
	var key [transactionManifestKeyBytes]byte
	if id.IsZero() {
		return key, ErrTransactionStateCorrupt
	}
	key[0] = transactionManifestPrefix
	copy(key[1:17], id[:])
	binary.BigEndian.PutUint32(key[17:21], index)
	return key, nil
}

func TransactionNativeMutationStorageKey(
	id distributedtxn.ID,
	relation replication.RelationID,
	ordinal uint32,
) ([transactionMutationKeyBytes]byte, error) {
	var key [transactionMutationKeyBytes]byte
	if id.IsZero() || !transactionRelationValid(relation) || ordinal >= replication.MaxMutations {
		return key, ErrTransactionStateCorrupt
	}
	key[0] = transactionMutationPrefix
	copy(key[1:17], id[:])
	binary.BigEndian.PutUint16(key[17:19], uint16(relation))
	binary.BigEndian.PutUint32(key[19:23], ordinal)
	return key, nil
}

// TransactionIntentStorageKey is {intent-prefix, relation (big endian),
// ordered key}. The ordered key is the raw key when it is at most
// transactionIntentInlineKeyBytes long and otherwise that many leading bytes
// followed by the raw key's SHA-256, so the key fits the store's 256-byte
// bound. The two forms differ in length, so they never collide. Truncation is
// monotone, so the intents of one relation lie in row-key order up to their
// first transactionIntentInlineKeyBytes bytes: a range check seeks to a
// scanned span's truncated first key, stops past its truncated last key, and
// filters by the raw key the value repeats. A point lookup is the same single
// read as before.
func TransactionIntentStorageKey(
	relation replication.RelationID,
	rawKey []byte,
) ([]byte, error) {
	return AppendTransactionIntentStorageKey(nil, relation, rawKey)
}

// AppendTransactionIntentStorageKey appends TransactionIntentStorageKey to dst.
func AppendTransactionIntentStorageKey(
	dst []byte,
	relation replication.RelationID,
	rawKey []byte,
) ([]byte, error) {
	if !transactionRelationValid(relation) || len(rawKey) == 0 ||
		len(rawKey) > replication.MaxMutationKeyBytes {
		return dst, ErrTransactionStateCorrupt
	}
	dst = appendTransactionIntentRelationPrefix(dst, relation)
	if len(rawKey) <= transactionIntentInlineKeyBytes {
		return append(dst, rawKey...), nil
	}
	digest := sha256.Sum256(rawKey)
	dst = append(dst, rawKey[:transactionIntentInlineKeyBytes]...)
	return append(dst, digest[:]...), nil
}

// transactionIntentOrderPrefix is the part of a raw key that orders its
// intent: the raw key truncated to transactionIntentInlineKeyBytes.
func transactionIntentOrderPrefix(rawKey []byte) []byte {
	return rawKey[:min(len(rawKey), transactionIntentInlineKeyBytes)]
}

// transactionIntentStoredOrderPrefix is transactionIntentOrderPrefix of the
// raw key an intent storage key was built from, given the key past its
// relation prefix.
func transactionIntentStoredOrderPrefix(ordered []byte) []byte {
	return ordered[:min(len(ordered), transactionIntentInlineKeyBytes)]
}

// appendTransactionIntentRelationPrefix appends the key prefix every intent
// of relation shares.
func appendTransactionIntentRelationPrefix(dst []byte, relation replication.RelationID) []byte {
	return append(dst, transactionIntentPrefix, byte(relation>>8), byte(relation))
}

// isTransactionIntentStorageKey reports whether key has the intent key shape.
func isTransactionIntentStorageKey(key []byte) bool {
	return len(key) > transactionIntentKeyPrefixBytes && len(key) <= maxTransactionIntentKeyBytes &&
		key[0] == transactionIntentPrefix
}

// transactionControlHoldsPageChain reports a paged target that stages
// without a vote, whose digest slot holds the running page chain.
func transactionControlHoldsPageChain(control TransactionControl) bool {
	return control.Paged && control.Role == distributedtxn.ReplicatedRoleTarget &&
		distributedtxn.TargetState(control.State) == distributedtxn.TargetStaged &&
		control.PrepareResultCode == 0
}

// transactionControlRecordResidentBytes is the exact key and value charge of
// control, paged or not.
func transactionControlRecordResidentBytes(control TransactionControl) (uint64, error) {
	bytes, err := TransactionControlResidentBytes(len(control.IntentScopes))
	if control.Paged {
		bytes += transactionPagedControlHeaderBytes - transactionControlHeaderBytes
	}
	return bytes, err
}

func TransactionControlResidentBytes(scopeCount int) (uint64, error) {
	if scopeCount < 0 || scopeCount > distributedtxn.MaxIntentScopes {
		return 0, ErrTransactionStateCorrupt
	}
	return transactionControlStorageKeyBytes + transactionControlHeaderBytes +
		uint64(scopeCount*8+recordChecksumLen), nil
}

func TransactionCoordinatorPayloadResidentBytes(payloadBytes int) (uint64, error) {
	if payloadBytes <= 0 || payloadBytes > maxTransactionCoordinatorPayloadBytes {
		return 0, ErrTransactionStateCorrupt
	}
	return transactionPayloadStorageKeyBytes + transactionPayloadHeaderBytes +
		uint64(payloadBytes+recordChecksumLen), nil
}

func TransactionManifestPageResidentBytes(rawBytes int) (uint64, error) {
	if rawBytes <= 0 || rawBytes > distributedtxn.ManifestSegmentBytes {
		return 0, ErrTransactionStateCorrupt
	}
	return transactionManifestKeyBytes + transactionManifestHeaderBytes +
		uint64(rawBytes+recordChecksumLen), nil
}

func TransactionNativeMutationResidentBytes(mutation replication.Mutation) (uint64, error) {
	if !transactionMutationValid(mutation) {
		return 0, ErrTransactionStateCorrupt
	}
	return transactionMutationKeyBytes + transactionMutationHeaderBytes +
		uint64(len(mutation.Key)+len(mutation.Value)+recordChecksumLen), nil
}

func TransactionIntentResidentBytes(rawKeyBytes int) (uint64, error) {
	if rawKeyBytes <= 0 || rawKeyBytes > replication.MaxMutationKeyBytes {
		return 0, ErrTransactionStateCorrupt
	}
	keyBytes := rawKeyBytes
	if keyBytes > transactionIntentInlineKeyBytes {
		keyBytes = transactionIntentInlineKeyBytes + sha256.Size
	}
	return transactionIntentKeyPrefixBytes + transactionIntentHeaderBytes +
		uint64(keyBytes+rawKeyBytes+recordChecksumLen), nil
}

func AppendTransactionControl(dst []byte, control TransactionControl) ([]byte, error) {
	if !transactionControlValid(control) {
		return dst, ErrTransactionStateCorrupt
	}
	header := transactionControlHeaderBytes
	if control.Paged {
		header = transactionPagedControlHeaderBytes
	}
	total := header + len(control.IntentScopes)*8 + recordChecksumLen
	start := len(dst)
	dst = appendZeroBytes(dst, total)
	frame := dst[start:]
	copy(frame[0:8], transactionControlMagic[:])
	frame[8] = byte(transactionCodecSentinel)
	frame[10] = byte(control.Role)
	frame[11] = control.State
	frame[12] = byte(control.PayloadKind)
	frame[13] = byte(control.LastOperation)
	frame[14] = control.BucketBits
	frame[15] = byte(control.CoordinatorDecision) << 1
	if control.AffectedRowsValid {
		frame[15] |= 1
	}
	if control.CancellationWitness {
		frame[15] |= 1 << 7
	}
	switch control.PrepareResultCode {
	case 0:
	case ResultApplied:
		frame[15] |= 1 << 4
	case ResultIndexConflict:
		frame[15] |= 2 << 4
	case ResultKeyExists, ResultUniqueIndexViolation, ResultNotNullViolation, ResultTypeViolation:
		// A data refusal is a rejected vote whose reason rides in byte 9,
		// which is zero for every other control.
		frame[15] |= 2 << 4
		frame[9] = byte(control.PrepareResultCode-ResultKeyExists) + 1
	case ResultWrongShard:
		frame[15] |= 3 << 4
	case ResultIntentBusy:
		// Fused direct controls use the otherwise-unused zero vote as the
		// durable IntentBusy witness. Non-fused controls keep zero as "no vote".
		if !transactionDirectIntentBusyResult(control) {
			return dst[:start], ErrTransactionStateCorrupt
		}
	default:
		return dst[:start], ErrTransactionStateCorrupt
	}
	binary.LittleEndian.PutUint16(frame[16:18], uint16(header))
	binary.LittleEndian.PutUint16(frame[18:20], uint16(len(control.IntentScopes)))
	binary.LittleEndian.PutUint32(frame[20:24], uint32(total))
	copy(frame[24:40], control.ID[:])
	binary.LittleEndian.PutUint64(frame[40:48], control.Revision)
	copy(frame[48:80], control.PayloadDigest[:])
	binary.LittleEndian.PutUint64(frame[80:88], control.PayloadBytes)
	// PayloadCount is admission-bounded below 2^48; pack the relation-row count
	// into the otherwise unreachable high 16 bits without growing every control.
	if !control.Paged {
		binary.LittleEndian.PutUint64(
			frame[88:96], control.PayloadCount|uint64(control.PayloadRelationCount)<<48,
		)
	}
	copy(frame[96:112], control.CoordinatorGroup[:])
	copy(frame[112:128], control.CoordinatorShardIncarnation[:])
	binary.LittleEndian.PutUint64(frame[128:136], control.CoordinatorAllocation)
	copy(frame[136:168], control.MutationDigest[:])
	if control.Role == distributedtxn.ReplicatedRoleCoordinator &&
		distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired {
		binary.LittleEndian.PutUint64(frame[168:176], control.CoordinatorTargetOrdinal)
	} else if control.CancellationWitness {
		binary.LittleEndian.PutUint64(frame[168:176], uint64(control.TargetOrdinal))
	} else {
		binary.LittleEndian.PutUint64(frame[168:176], uint64(control.AffectedRows))
	}
	binary.LittleEndian.PutUint64(frame[176:184], control.ResidentControlBytes)
	binary.LittleEndian.PutUint64(frame[184:192], control.ResidentPayloadBytes)
	binary.LittleEndian.PutUint64(frame[192:200], control.ResidentManifestBytes)
	binary.LittleEndian.PutUint64(frame[200:208], control.ResidentMutationBytes)
	binary.LittleEndian.PutUint64(frame[208:216], control.ResidentIntentBytes)
	binary.LittleEndian.PutUint64(frame[216:224], control.LastExpectedRevision)
	binary.LittleEndian.PutUint64(frame[224:232], control.LastAppliedIndex)
	copy(frame[232:264], control.LastCommandDigest[:])
	binary.LittleEndian.PutUint32(frame[264:268], control.LastResultCode)
	if control.Role == distributedtxn.ReplicatedRoleCoordinator {
		binary.LittleEndian.PutUint32(frame[268:272], control.ManifestNextPage)
		binary.LittleEndian.PutUint64(frame[272:280], control.ManifestNextTarget)
	} else {
		putTransactionTimestamp(frame[268:280], control.PrepareTimestamp)
	}
	binary.LittleEndian.PutUint64(frame[280:288], control.ManifestEncodedBytes)
	if control.Role == distributedtxn.ReplicatedRoleCoordinator {
		copy(frame[288:320], control.ManifestChainDigest[:])
	} else if transactionControlHoldsPageChain(control) {
		copy(frame[288:320], control.PageChain[:])
	} else {
		copy(frame[288:320], control.PrepareCommandDigest[:])
	}
	binary.LittleEndian.PutUint64(frame[320:328], control.ControllerEpoch)
	copy(frame[328:360], control.ExecutionPinDigest[:])
	putTransactionTimestamp(frame[360:372], control.CommitTimestamp)
	binary.LittleEndian.PutUint64(frame[372:380], uint64(control.BeginWall))
	if control.Paged {
		binary.LittleEndian.PutUint64(frame[380:388], control.PagesStaged)
		binary.LittleEndian.PutUint64(frame[388:396], control.PagesReleased)
		binary.LittleEndian.PutUint64(frame[396:404], control.PayloadCount)
	}
	cursor := header
	for _, scope := range control.IntentScopes {
		binary.LittleEndian.PutUint32(frame[cursor:cursor+4], scope.Start)
		binary.LittleEndian.PutUint32(frame[cursor+4:cursor+8], scope.End)
		cursor += 8
	}
	sealRecord(frame, transactionControlChecksumDomain)
	return dst, nil
}

func OpenTransactionControl(src []byte) (TransactionControlView, error) {
	if len(src) < transactionControlHeaderBytes+recordChecksumLen {
		return TransactionControlView{}, ErrTransactionStateCorrupt
	}
	count := int(binary.LittleEndian.Uint16(src[18:20]))
	if count > distributedtxn.MaxIntentScopes {
		return TransactionControlView{}, ErrTransactionStateCorrupt
	}
	return OpenTransactionControlInto(src, make([]distributedtxn.IntentScope, count))
}

func OpenTransactionControlInto(
	src []byte,
	scopeScratch []distributedtxn.IntentScope,
) (TransactionControlView, error) {
	if len(src) < transactionControlHeaderBytes+recordChecksumLen ||
		len(src) > MaxTransactionControlRecordBytes ||
		!bytes.Equal(src[0:8], transactionControlMagic[:]) ||
		src[8] != byte(transactionCodecSentinel) ||
		src[9] > byte(ResultTypeViolation-ResultKeyExists)+1 ||
		src[9] != 0 && (src[15]>>4)&3 != 2 || src[15]&(1<<6) != 0 ||
		binary.LittleEndian.Uint32(src[20:24]) != uint32(len(src)) ||
		!verifyRecord(src, transactionControlChecksumDomain) {
		return TransactionControlView{}, ErrTransactionStateCorrupt
	}
	header := int(binary.LittleEndian.Uint16(src[16:18]))
	paged := header == transactionPagedControlHeaderBytes
	count := int(binary.LittleEndian.Uint16(src[18:20]))
	if header != transactionControlHeaderBytes && !paged ||
		count > distributedtxn.MaxIntentScopes || cap(scopeScratch) < count ||
		header+count*8+recordChecksumLen != len(src) {
		return TransactionControlView{}, ErrTransactionStateCorrupt
	}
	view := TransactionControlView{raw: src[:len(src):len(src)]}
	view.Paged = paged
	view.Role = distributedtxn.ReplicatedRole(src[10])
	view.State = src[11]
	view.PayloadKind = distributedtxn.ReplicatedPayloadKind(src[12])
	view.LastOperation = distributedtxn.ReplicatedOperation(src[13])
	view.BucketBits = src[14]
	view.AffectedRowsValid = src[15]&1 != 0
	view.CancellationWitness = src[15]&(1<<7) != 0
	view.CoordinatorDecision = distributedtxn.CoordinatorState((src[15] >> 1) & 7)
	switch (src[15] >> 4) & 3 {
	case 0:
		// A paged target never records IntentBusy (only a direct apply
		// does), so its zero vote means it has not voted. Every other zero
		// vote is a direct IntentBusy witness.
		if !view.CancellationWitness && !paged {
			view.PrepareResultCode = ResultIntentBusy
		}
	case 1:
		view.PrepareResultCode = ResultApplied
	case 2:
		view.PrepareResultCode = ResultIndexConflict
		if src[9] != 0 {
			view.PrepareResultCode = ResultKeyExists + uint32(src[9]) - 1
		}
	case 3:
		view.PrepareResultCode = ResultWrongShard
	}
	copy(view.ID[:], src[24:40])
	view.Revision = binary.LittleEndian.Uint64(src[40:48])
	copy(view.PayloadDigest[:], src[48:80])
	view.PayloadBytes = binary.LittleEndian.Uint64(src[80:88])
	packedPayloadCount := binary.LittleEndian.Uint64(src[88:96])
	view.PayloadCount = packedPayloadCount & (uint64(1)<<48 - 1)
	view.PayloadRelationCount = uint16(packedPayloadCount >> 48)
	if paged {
		if packedPayloadCount != 0 {
			return TransactionControlView{}, ErrTransactionStateCorrupt
		}
		view.PagesStaged = binary.LittleEndian.Uint64(src[380:388])
		view.PagesReleased = binary.LittleEndian.Uint64(src[388:396])
		view.PayloadCount = binary.LittleEndian.Uint64(src[396:404])
	}
	copy(view.CoordinatorGroup[:], src[96:112])
	copy(view.CoordinatorShardIncarnation[:], src[112:128])
	view.CoordinatorAllocation = binary.LittleEndian.Uint64(src[128:136])
	copy(view.MutationDigest[:], src[136:168])
	if view.Role == distributedtxn.ReplicatedRoleCoordinator &&
		distributedtxn.CoordinatorState(view.State) != distributedtxn.CoordinatorRetired {
		view.CoordinatorTargetOrdinal = binary.LittleEndian.Uint64(src[168:176])
	} else if view.CancellationWitness {
		ordinal := binary.LittleEndian.Uint64(src[168:176])
		if ordinal > math.MaxUint32 {
			return TransactionControlView{}, ErrTransactionStateCorrupt
		}
		view.TargetOrdinal = uint32(ordinal)
	} else {
		view.AffectedRows = int64(binary.LittleEndian.Uint64(src[168:176]))
	}
	view.ResidentControlBytes = binary.LittleEndian.Uint64(src[176:184])
	view.ResidentPayloadBytes = binary.LittleEndian.Uint64(src[184:192])
	view.ResidentManifestBytes = binary.LittleEndian.Uint64(src[192:200])
	view.ResidentMutationBytes = binary.LittleEndian.Uint64(src[200:208])
	view.ResidentIntentBytes = binary.LittleEndian.Uint64(src[208:216])
	view.LastExpectedRevision = binary.LittleEndian.Uint64(src[216:224])
	view.LastAppliedIndex = binary.LittleEndian.Uint64(src[224:232])
	copy(view.LastCommandDigest[:], src[232:264])
	view.LastResultCode = binary.LittleEndian.Uint32(src[264:268])
	if view.Role == distributedtxn.ReplicatedRoleCoordinator {
		view.ManifestNextPage = binary.LittleEndian.Uint32(src[268:272])
		view.ManifestNextTarget = binary.LittleEndian.Uint64(src[272:280])
	} else {
		view.PrepareTimestamp = transactionTimestampAt(src[268:280])
	}
	view.ManifestEncodedBytes = binary.LittleEndian.Uint64(src[280:288])
	view.CommitTimestamp = transactionTimestampAt(src[360:372])
	view.BeginWall = int64(binary.LittleEndian.Uint64(src[372:380]))
	if view.BeginWall < 0 {
		return TransactionControlView{}, ErrTransactionStateCorrupt
	}
	view.ControllerEpoch = binary.LittleEndian.Uint64(src[320:328])
	copy(view.ExecutionPinDigest[:], src[328:360])
	if view.Role == distributedtxn.ReplicatedRoleCoordinator {
		copy(view.ManifestChainDigest[:], src[288:320])
	} else if transactionControlHoldsPageChain(view.TransactionControl) {
		copy(view.PageChain[:], src[288:320])
	} else {
		copy(view.PrepareCommandDigest[:], src[288:320])
	}
	if count != 0 {
		view.IntentScopes = scopeScratch[:count:count]
		cursor := header
		for index := range view.IntentScopes {
			view.IntentScopes[index] = distributedtxn.IntentScope{
				Start: binary.LittleEndian.Uint32(src[cursor : cursor+4]),
				End:   binary.LittleEndian.Uint32(src[cursor+4 : cursor+8]),
			}
			cursor += 8
		}
	}
	if !transactionControlValid(view.TransactionControl) {
		return TransactionControlView{}, ErrTransactionStateCorrupt
	}
	return view, nil
}

// putTransactionTimestamp writes ts as wall i64 then logical i32.
func putTransactionTimestamp(dst []byte, ts hlc.Timestamp) {
	binary.LittleEndian.PutUint64(dst[0:8], uint64(ts.WallTime))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(ts.Logical))
}

func transactionTimestampAt(src []byte) hlc.Timestamp {
	return hlc.Timestamp{
		WallTime: int64(binary.LittleEndian.Uint64(src[0:8])),
		Logical:  int32(binary.LittleEndian.Uint32(src[8:12])),
	}
}

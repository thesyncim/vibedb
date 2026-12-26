package distributedtxn

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"unicode/utf8"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	replicatedCommandHeaderBytes   = 176
	replicatedCommandChecksumBytes = 4
	// ReplicatedManifestCoordinatorRecordBytes is the exact VTCM prefix length
	// in a manifest-start payload. A canonical sequence of one through
	// MaxManifestSegmentsPerCommand VTM1 pages follows it immediately.
	ReplicatedManifestCoordinatorRecordBytes = manifestCoordinatorHeaderBytes + 4
	// MaxManifestSegmentsPerCommand is a byte-packing bound, not a transaction
	// target bound. Fifteen worst-case 64 KiB pages keep the manifest page
	// pack below 1 MiB. The outer proposal's native relation mutations are not
	// manifest bytes and may legitimately raise the complete proposal above it.
	MaxManifestSegmentsPerCommand   = 15
	MaxManifestSegmentSequenceBytes = MaxManifestSegmentsPerCommand * ManifestSegmentBytes
	// ReplicatedRetirementSummaryBytes is the sole fixed retirement witness:
	// one canonical validity byte followed by one little-endian nonnegative
	// affected-row count. The enclosing VTRC checksum authenticates these bytes.
	ReplicatedRetirementSummaryBytes = 9

	// MaxReplicatedCommandBytes bounds this transaction control body, not the
	// complete outer proposal. Relation mutation bytes are carried once by the
	// outer replication command and may legitimately make that proposal larger.
	// The maximum control shape is a fused manifest coordinator begin: fixed
	// header, caller-owned intent scopes, VTCM, fifteen VTM1 pages, and checksum.
	MaxReplicatedCommandBytes = replicatedCommandHeaderBytes +
		MaxIntentScopes*8 + ReplicatedManifestCoordinatorRecordBytes +
		MaxManifestSegmentSequenceBytes + replicatedCommandChecksumBytes
	// MaxSingleTargetControlBytes is the exact maximum control body for
	// the one-proposal single-group apply lane: fixed header, the complete
	// bounded scope set, no copied mutation payload or range checks, and the
	// checksum. Callers can reserve this small buffer once instead of
	// provisioning the manifest coordinator's nearly-1-MiB command bound.
	MaxSingleTargetControlBytes = replicatedCommandHeaderBytes +
		MaxIntentScopes*8 + replicatedCommandChecksumBytes
)

var replicatedCommandMagic = [4]byte{'V', 'T', 'R', 'C'}

// ReplicatedRole identifies the transaction state machine that owns a command.
type ReplicatedRole uint8

const (
	ReplicatedRoleInvalid ReplicatedRole = iota
	ReplicatedRoleCoordinator
	ReplicatedRoleTarget
)

// ReplicatedOperation is one deterministic transaction state transition.
// A retired operation keeps its code as a gap: no command can acquire another
// operation's semantics by reusing a code.
type ReplicatedOperation uint8

const (
	ReplicatedOperationInvalid ReplicatedOperation = iota
	_                                              // 1 is retired; never reuse.
	_                                              // 2 is retired; never reuse.
	_                                              // 3 is retired; never reuse.
	ReplicatedCommitCoordinator
	ReplicatedAbortCoordinator
	ReplicatedRetireCoordinator
	_ // 7 is retired; never reuse.
	_ // 8 is retired; never reuse.
	_ // 9 is retired; never reuse.
	_ // 10 is retired; never reuse.
	_ // 11 is retired; never reuse.
	// ReplicatedBeginPrepareCoordinator creates the coordinator and stages and
	// prepares the coordinator group's own target in one proposal; the
	// manifest form also carries the first manifest pages.
	ReplicatedBeginPrepareCoordinator
	ReplicatedBeginPrepareManifestCoordinator
	ReplicatedAppendManifestSegments
	ReplicatedStagePrepareTarget
	ReplicatedApplyReleaseTarget
	ReplicatedAbortReleaseTarget
	// ReplicatedApplySingleTarget is the terminal one-proposal lane for a
	// request whose complete mutation set belongs to one Raft group.
	ReplicatedApplySingleTarget
	// replicatedRetiredPulseCoordinator is the slot of the retired logical
	// recovery pulse. No command carries it: a non-interactive coordinator's
	// liveness is its recovery lease (CoordinatorRecord.RecoveryLease).
	replicatedRetiredPulseCoordinator
	// ReplicatedStagePrepareTargetPage stages one page of a paged target
	// without voting. Page zero creates the target control unless it rides in
	// the coordinator begin. The last page is a ReplicatedStagePrepareTarget
	// carrying its page index, and that command votes.
	ReplicatedStagePrepareTargetPage
	// ReplicatedApplyReleaseTargetPage publishes one page of a prepared paged
	// target at the decision's commit timestamp. The last page is a
	// ReplicatedApplyReleaseTarget carrying its page index.
	ReplicatedApplyReleaseTargetPage
	// ReplicatedAbortReleaseTargetPage deletes one staged page of a paged
	// target. The last staged page is a ReplicatedAbortReleaseTarget carrying
	// its page index.
	ReplicatedAbortReleaseTargetPage
	// ReplicatedBeginInteractiveCoordinator creates an interactive
	// transaction's coordinator in its anchor group. Its payload is the VTCI
	// record with ExpiryWall zero; the state machine stamps the expiry from
	// its entry clock. It stages no target.
	ReplicatedBeginInteractiveCoordinator
	// ReplicatedHeartbeatInteractiveCoordinator renews a staging interactive
	// coordinator's lease from the entry clock and advances its revision.
	ReplicatedHeartbeatInteractiveCoordinator
	// ReplicatedPushAbortCoordinator aborts a staging interactive coordinator
	// whose lease expired before the entry clock. While the lease is live it
	// changes nothing.
	ReplicatedPushAbortCoordinator
)

// TargetPageIndexBytes is the fixed little-endian uint64 page index a paged
// target command carries as its whole payload. A coordinator begin carries
// page 0 implicitly, since its payload is the coordinator record.
const TargetPageIndexBytes = 8

// TargetPage places one command of a paged target. An ordinary one-command
// target has the zero value, and its bytes stay exactly as before: header
// byte 10 is the paged flag and the index rides as an 8-byte payload. The
// page count is never carried. The voting command's index fixes it, and the
// chain root binds it, so no field bounds the number of pages.
type TargetPage struct {
	Index uint64
	Paged bool
}

var (
	targetPageChainDomain = []byte("vibedb/txn/page-chain\x00")
	targetPageRootDomain  = []byte("vibedb/txn/page-root\x00")
)

// TargetPageChainSeed is c_0 of a paged target's chained mutation digest.
func TargetPageChainSeed(id ID) Digest {
	var material [32 + 16]byte
	n := copy(material[:], targetPageChainDomain)
	n += copy(material[n:], id[:])
	return sha256.Sum256(material[:n])
}

// AdvanceTargetPageChain is c_{i+1} = SHA-256(c_i || i || D_i), where i is a
// little-endian uint64 and D_i is the canonical mutation digest of page i.
func AdvanceTargetPageChain(chain Digest, index uint64, page Digest) Digest {
	var material [32 + 8 + 32]byte
	copy(material[0:32], chain[:])
	binary.LittleEndian.PutUint64(material[32:40], index)
	copy(material[40:72], page[:])
	return sha256.Sum256(material[:])
}

// FinishTargetPageChain is the MutationDigest every command of an n-page
// target carries: SHA-256(domain || c_n || n), n a little-endian uint64. Its
// domain differs from the single-command mutation digest, so a paged root
// never equals one.
func FinishTargetPageChain(chain Digest, pages uint64) Digest {
	var material [32 + 32 + 8]byte
	n := copy(material[:], targetPageRootDomain)
	n += copy(material[n:], chain[:])
	binary.LittleEndian.PutUint64(material[n:n+8], pages)
	return sha256.Sum256(material[:n+8])
}

// replicatedPageIndexPayload reports whether a paged command carries its
// page index as its payload.
func replicatedPageIndexPayload(operation ReplicatedOperation, page TargetPage) bool {
	return page.Paged && operation != ReplicatedBeginPrepareCoordinator &&
		operation != ReplicatedBeginPrepareManifestCoordinator
}

// ReplicatedPayloadKind binds the control body to one existing canonical
// durable record grammar. TransactionTargetStage is the compact exception: native
// relation mutations remain in the outer replication command.
type ReplicatedPayloadKind uint8

const (
	ReplicatedPayloadNone ReplicatedPayloadKind = iota
	ReplicatedPayloadCoordinator
	ReplicatedPayloadManifestCoordinator
	_ // payload kind 3 is retired; never reuse.
	ReplicatedPayloadTargetStage
	ReplicatedPayloadManifestSegments
	ReplicatedPayloadRetirement
	// ReplicatedPayloadInteractiveCoordinator is one canonical VTCI record.
	ReplicatedPayloadInteractiveCoordinator
)

// ReplicatedRetirementSummary is the authoritative aggregate retained by a
// retired coordinator. Committed retirement requires a valid nonnegative row
// count; aborted retirement uses the canonical invalid-zero form.
type ReplicatedRetirementSummary struct {
	AffectedRows      int64
	AffectedRowsValid bool
}

// TransactionTargetStage is the compact durable intent metadata paired with native
// relation batches in the outer replication command. MutationDigest binds
// those exact canonical relation bytes; the outer decoder recomputes it.
type TransactionTargetStage struct {
	CoordinatorGroup            ID
	CoordinatorShardIncarnation ID
	CoordinatorAllocation       uint64
	BucketBits                  uint8
	IntentScopes                []IntentScope
	MutationDigest              Digest
	// TargetOrdinal is the target's exact position in the canonical
	// coordinator manifest. Zero is a valid ordinal.
	TargetOrdinal uint32
}

// ReplicatedCommand is the construction form of one self-delimiting
// transaction control body. A manifest start contains VTCM immediately
// followed by a direct canonical VTM1 page sequence; later pages use the same
// zero-overhead sequence representation.
type ReplicatedCommand struct {
	Role             ReplicatedRole
	Operation        ReplicatedOperation
	ID               ID
	ExpectedRevision uint64
	PayloadKind      ReplicatedPayloadKind
	Payload          []byte
	Target           TransactionTargetStage
	// ControllerEpoch is the monotonic logical execution-pin lease epoch. Every
	// transaction transition carries it together with the immutable aggregate
	// pin digest so target apply can reject a stale controller locally.
	ControllerEpoch    uint64
	ExecutionPinDigest Digest
	// CommitTimestamp is the transaction's single commit timestamp. Only a
	// commit decision and a commit apply-release carry it, in the header bytes
	// a target stage uses for its coordinator group (wall i64 at 48:56,
	// logical i32 at 56:60), so no command grows. A decision carries the
	// maximum prepare timestamp of the participants outside the coordinator
	// group; an apply-release from the ledger runner carries the decision's.
	CommitTimestamp hlc.Timestamp
	// Page places a paged target's command. Payload stays empty for a target
	// page command: the encoder writes the index as the wire payload and the
	// decoder moves it back here.
	Page TargetPage
	// BeginWall is the transaction's creation begin, a wall time in
	// nanoseconds taken when its first creating command was issued: the
	// commit-phase begin of an interactive transaction, or the begin stamped
	// into an issuer-lane request ID. A command that can create a control (a
	// creation or a direct apply) carries it at header 168:176, and the group
	// refuses one whose BeginWall is below its reclaim floor, so a delayed
	// creation for a control the group already reclaimed cannot recreate it.
	// An interactive record heartbeat may carry a later begin, which raises
	// the record's: a live transaction refused by a floor moves its begin
	// past the floor this way, provided its record is still staging. Every
	// other command carries zero.
	BeginWall int64
}

// ReplicatedCommandView is checksum- and semantics-validated. Payload aliases
// the input; target scopes occupy caller scratch in Open...Into.
type ReplicatedCommandView struct {
	ReplicatedCommand
	raw []byte
}

// Bytes returns the exact complete transaction control body. It never includes
// the outer replication command's native relation batches.
func (v ReplicatedCommandView) Bytes() []byte { return v.raw[:len(v.raw):len(v.raw)] }

// Command returns a construction form. Payload remains a borrowed,
// capacity-clamped alias; target scopes use the decoder scratch.
func (v ReplicatedCommandView) Command() ReplicatedCommand { return v.ReplicatedCommand }

// AppendReplicatedRetirementSummary appends the sole fixed retirement-summary
// grammar. It has no inner checksum because it exists only as a VTRC payload.
func AppendReplicatedRetirementSummary(
	dst []byte,
	summary ReplicatedRetirementSummary,
) ([]byte, error) {
	if summary.AffectedRows < 0 || !summary.AffectedRowsValid && summary.AffectedRows != 0 {
		return dst, ErrCorrupt
	}
	start := len(dst)
	dst = slices.Grow(dst, ReplicatedRetirementSummaryBytes)
	dst = dst[:start+ReplicatedRetirementSummaryBytes]
	if summary.AffectedRowsValid {
		dst[start] = 1
	} else {
		dst[start] = 0
	}
	binary.LittleEndian.PutUint64(dst[start+1:start+9], uint64(summary.AffectedRows))
	return dst, nil
}

// OpenReplicatedRetirementSummary validates and opens one exact fixed
// retirement summary.
func OpenReplicatedRetirementSummary(raw []byte) (ReplicatedRetirementSummary, error) {
	if len(raw) != ReplicatedRetirementSummaryBytes || raw[0] > 1 {
		return ReplicatedRetirementSummary{}, ErrCorrupt
	}
	rows := int64(binary.LittleEndian.Uint64(raw[1:9]))
	valid := raw[0] == 1
	if rows < 0 || !valid && rows != 0 {
		return ReplicatedRetirementSummary{}, ErrCorrupt
	}
	return ReplicatedRetirementSummary{
		AffectedRows: rows, AffectedRowsValid: valid,
	}, nil
}

// ManifestSegmentSequence is a validated, borrowed, zero-overhead concatenation
// of canonical VTM1 pages. Its byte slice and every iterator page are capacity
// clamped aliases of the input.
type ManifestSegmentSequence struct {
	raw         []byte
	count       uint8
	firstIndex  uint32
	firstTarget uint64
	targetCount uint64
	chain       Digest
}

func (s ManifestSegmentSequence) Bytes() []byte {
	return s.raw[:len(s.raw):len(s.raw)]
}
func (s ManifestSegmentSequence) Count() int           { return int(s.count) }
func (s ManifestSegmentSequence) FirstIndex() uint32   { return s.firstIndex }
func (s ManifestSegmentSequence) FirstTarget() uint64  { return s.firstTarget }
func (s ManifestSegmentSequence) TargetCount() uint64  { return s.targetCount }
func (s ManifestSegmentSequence) EncodedBytes() uint64 { return uint64(len(s.raw)) }

// ManifestSegmentIterator walks an already validated sequence without
// revalidating or allocating.
type ManifestSegmentIterator struct {
	raw     []byte
	cursor  int
	current ManifestSegment
}

func (s ManifestSegmentSequence) Iterator() ManifestSegmentIterator {
	return ManifestSegmentIterator{raw: s.raw}
}

func (i *ManifestSegmentIterator) Next() bool {
	if !i.nextRaw() {
		return false
	}
	i.current.Digest = sha256.Sum256(i.current.Raw)
	return true
}

func (i *ManifestSegmentIterator) nextRaw() bool {
	if i.cursor == len(i.raw) {
		i.current = ManifestSegment{}
		return false
	}
	raw := i.raw[i.cursor:]
	total := manifestSegmentHeaderBytes + int(binary.LittleEndian.Uint32(raw[24:28])) + 4
	page := raw[:total:total]
	i.current = ManifestSegment{
		Index:       binary.LittleEndian.Uint32(page[8:12]),
		FirstTarget: binary.LittleEndian.Uint64(page[16:24]),
		TargetCount: binary.LittleEndian.Uint32(page[12:16]),
		Raw:         page,
	}
	i.cursor += total
	return true
}

func (i *ManifestSegmentIterator) Segment() ManifestSegment { return i.current }

// OpenManifestSegmentSequence validates one direct sequence of one through
// fifteen self-delimiting VTM1 pages. Page ordinals, target ordinals, and
// identities are strictly increasing across page boundaries.
func OpenManifestSegmentSequence(raw []byte) (ManifestSegmentSequence, error) {
	if len(raw) == 0 || len(raw) > MaxManifestSegmentSequenceBytes {
		if len(raw) > MaxManifestSegmentSequenceBytes {
			return ManifestSegmentSequence{}, ErrTooLarge
		}
		return ManifestSegmentSequence{}, ErrCorrupt
	}
	sequence := ManifestSegmentSequence{raw: raw[:len(raw):len(raw)]}
	cursor := 0
	var nextIndex uint32
	var nextTarget uint64
	var prior manifestSegmentSummary
	for cursor < len(raw) {
		if sequence.count == MaxManifestSegmentsPerCommand ||
			len(raw)-cursor < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		payloadBytes := uint64(binary.LittleEndian.Uint32(raw[cursor+24 : cursor+28]))
		total := uint64(manifestSegmentHeaderBytes+4) + payloadBytes
		if total > ManifestSegmentBytes || total > uint64(len(raw)-cursor) {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		page := raw[cursor : cursor+int(total) : cursor+int(total)]
		summary, ok := openCanonicalManifestSegment(page)
		if !ok {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		if sequence.count == 0 {
			sequence.firstIndex = summary.index
			sequence.firstTarget = summary.firstTarget
			nextIndex, nextTarget = summary.index, summary.firstTarget
		} else if compareIdentityBytes(
			prior.lastDistribution[:prior.lastDistributionLength],
			prior.lastShard[:prior.lastShardLength],
			summary.firstDistribution[:summary.firstDistributionLength],
			summary.firstShard[:summary.firstShardLength],
		) >= 0 {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		if summary.index != nextIndex || summary.index == ^uint32(0) ||
			summary.firstTarget != nextTarget ||
			uint64(summary.targetCount) > ^uint64(0)-nextTarget {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		nextIndex++
		nextTarget += uint64(summary.targetCount)
		sequence.targetCount += uint64(summary.targetCount)
		sequence.chain = appendManifestChain(sequence.chain, summary.index, summary.digest)
		sequence.count++
		prior = summary
		cursor += int(total)
	}
	if cursor != len(raw) || sequence.count == 0 {
		return ManifestSegmentSequence{}, ErrCorrupt
	}
	return sequence, nil
}

// ManifestSegmentSequenceFollows validates previous as one complete canonical
// VTM1 page and requires its final target identity to sort strictly before
// the first identity in next. The already-opened sequence remains borrowed and
// is inspected without decoding an identity arena or allocating.
func ManifestSegmentSequenceFollows(previous []byte, next ManifestSegmentSequence) error {
	prior, ok := openCanonicalManifestSegment(previous)
	if !ok || len(next.raw) < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 ||
		next.count == 0 {
		return ErrCorrupt
	}
	payloadBytes := uint64(binary.LittleEndian.Uint32(next.raw[24:28]))
	total := uint64(manifestSegmentHeaderBytes+4) + payloadBytes
	if total > ManifestSegmentBytes || total > uint64(len(next.raw)) {
		return ErrCorrupt
	}
	first, ok := openCanonicalManifestSegment(next.raw[:int(total):int(total)])
	if !ok || compareIdentityBytes(
		prior.lastDistribution[:prior.lastDistributionLength],
		prior.lastShard[:prior.lastShardLength],
		first.firstDistribution[:first.firstDistributionLength],
		first.firstShard[:first.firstShardLength],
	) >= 0 {
		return ErrCorrupt
	}
	return nil
}

// openReplicatedManifestStartRecord splits and validates VTCM plus its
// initial VTM1 sequence while returning the already-decoded coordinator record
// so callers do not decode and re-checksum the header twice.
func openReplicatedManifestStartRecord(payload []byte) (
	coordinator []byte,
	record ManifestCoordinatorRecord,
	segments ManifestSegmentSequence,
	err error,
) {
	if len(payload) <= ReplicatedManifestCoordinatorRecordBytes {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	coordinatorEnd := ReplicatedManifestCoordinatorRecordBytes
	coordinator = payload[:coordinatorEnd:coordinatorEnd]
	segmentBytes := payload[coordinatorEnd:len(payload):len(payload)]
	record, openErr := OpenManifestCoordinator(coordinator)
	if openErr != nil {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	segments, openErr = OpenManifestSegmentSequence(segmentBytes)
	if openErr != nil || segments.FirstIndex() != 0 || segments.FirstTarget() != 0 {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	descriptor := record.Manifest
	if segments.TargetCount() > descriptor.TargetCount ||
		segments.EncodedBytes() > descriptor.EncodedBytes {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	if uint32(segments.Count()) == descriptor.SegmentCount {
		got := ManifestDescriptor{
			TargetCount:  segments.TargetCount(),
			EncodedBytes: segments.EncodedBytes(), SegmentCount: uint32(segments.Count()),
		}
		got.Root = finishManifestRoot(segments.chain, got)
		if got != descriptor {
			return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
		}
	} else if segments.TargetCount() >= descriptor.TargetCount ||
		segments.EncodedBytes() >= descriptor.EncodedBytes {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	return coordinator, record, segments, nil
}

// OpenReplicatedManifestStart splits and validates the atomic VTCM plus its
// maximally packed initial VTM1 sequence. Both views borrow the payload.
func OpenReplicatedManifestStart(payload []byte) (
	coordinator []byte,
	segments ManifestSegmentSequence,
	err error,
) {
	coordinator, _, segments, err = openReplicatedManifestStartRecord(payload)
	return coordinator, segments, err
}

// ReplicatedCoordinatorBindsTarget validates an inline or segmented
// coordinator creation payload and exact-matches one target ordinal
// without allocating. For a segmented coordinator, present is false when the
// requested ordinal is valid for the descriptor but lies after the initial
// packed pages and must be checked when its durable page arrives.
func ReplicatedCoordinatorBindsTarget(
	payload []byte,
	ordinal uint64,
	want TransactionTargetRef) (present bool, matches bool, err error) {
	if len(payload) < 4 {
		return false, false, ErrCorrupt
	}
	if equal4(payload[:4], coordinatorMagic) {
		var scratch [MaxInlineTargets]TransactionTargetRef
		record, openErr := OpenCoordinatorInto(payload, scratch[:])
		if openErr != nil || !canonicalCoordinatorBytes(payload) {
			return false, false, ErrCorrupt
		}
		if ordinal >= uint64(len(record.Targets)) {
			return false, false, ErrCorrupt
		}
		return true, targetRefCoveredBy(record.Targets[ordinal], want), nil
	}
	if !equal4(payload[:4], manifestCoordinatorMagic) {
		return false, false, ErrCorrupt
	}
	_, record, segments, openErr := openReplicatedManifestStartRecord(payload)
	if openErr != nil {
		return false, false, openErr
	}
	if ordinal >= record.Manifest.TargetCount {
		return false, false, ErrCorrupt
	}
	iterator := segments.Iterator()
	for iterator.nextRaw() {
		page := iterator.Segment()
		if ordinal < page.FirstTarget ||
			ordinal >= page.FirstTarget+uint64(page.TargetCount) {
			continue
		}
		return ManifestSegmentMatchesTarget(page.Raw, ordinal, want)
	}
	return false, false, nil
}

// AppendReplicatedCommand appends one canonical transaction control body.
// Payload must not overlap the writable append region in dst's current backing
// array; aliases are rejected before any destination byte is changed.
func AppendReplicatedCommand(dst []byte, command ReplicatedCommand) ([]byte, error) {
	total, err := ReplicatedCommandSize(command)
	if err != nil {
		return dst, err
	}
	if replicatedPayloadOverlapsAppendRegion(dst, total, command.Payload) {
		return dst, ErrCorrupt
	}
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+total]
	out := dst[start:]
	clear(out[:replicatedCommandHeaderBytes])
	copy(out[:4], replicatedCommandMagic[:])
	out[4] = FormatVersion
	out[5] = byte(command.Role)
	out[6] = byte(command.Operation)
	out[7] = byte(command.PayloadKind)
	binary.LittleEndian.PutUint16(out[8:10], replicatedCommandHeaderBytes)
	binary.LittleEndian.PutUint32(out[12:16], uint32(total))
	payloadBytes := len(command.Payload)
	indexPayload := replicatedPageIndexPayload(command.Operation, command.Page)
	if indexPayload {
		payloadBytes = TargetPageIndexBytes
	}
	if command.Page.Paged {
		out[10] = 1
	}
	binary.LittleEndian.PutUint32(out[16:20], uint32(payloadBytes))
	binary.LittleEndian.PutUint64(out[24:32], command.ExpectedRevision)
	copy(out[32:48], command.ID[:])
	copy(out[48:64], command.Target.CoordinatorGroup[:])
	copy(out[64:80], command.Target.CoordinatorShardIncarnation[:])
	binary.LittleEndian.PutUint64(out[80:88], command.Target.CoordinatorAllocation)
	copy(out[88:120], command.Target.MutationDigest[:])
	out[120] = command.Target.BucketBits
	binary.LittleEndian.PutUint16(out[122:124], uint16(len(command.Target.IntentScopes)))
	binary.LittleEndian.PutUint32(out[124:128], command.Target.TargetOrdinal)
	binary.LittleEndian.PutUint64(out[128:136], command.ControllerEpoch)
	copy(out[136:168], command.ExecutionPinDigest[:])
	binary.LittleEndian.PutUint64(out[168:176], uint64(command.BeginWall))
	if replicatedCommandCarriesCommitTimestamp(command.Operation) {
		binary.LittleEndian.PutUint64(out[48:56], uint64(command.CommitTimestamp.WallTime))
		binary.LittleEndian.PutUint32(out[56:60], uint32(command.CommitTimestamp.Logical))
	}
	cursor := replicatedCommandHeaderBytes
	for i := range command.Target.IntentScopes {
		binary.LittleEndian.PutUint32(out[cursor:cursor+4], command.Target.IntentScopes[i].Start)
		binary.LittleEndian.PutUint32(out[cursor+4:cursor+8], command.Target.IntentScopes[i].End)
		cursor += 8
	}
	if indexPayload {
		binary.LittleEndian.PutUint64(out[cursor:cursor+TargetPageIndexBytes], command.Page.Index)
	} else {
		copy(out[cursor:], command.Payload)
	}
	binary.LittleEndian.PutUint32(out[total-4:], crc32.Checksum(out[:total-4], castagnoli))
	return dst, nil
}

// ReplicatedCommandSize returns the exact canonical control-body size without
// allocating or encoding. It performs the same semantic and byte-bound
// validation as AppendReplicatedCommand, allowing callers to reserve the
// complete proposal budget before either control or outer-command encoding.
func ReplicatedCommandSize(command ReplicatedCommand) (int, error) {
	if err := validateReplicatedCommand(command); err != nil {
		return 0, err
	}
	return replicatedCommandEncodedSize(command), nil
}

func replicatedCommandEncodedSize(command ReplicatedCommand) int {
	if replicatedPageIndexPayload(command.Operation, command.Page) {
		return ReplicatedCommandBytes(len(command.Target.IntentScopes), TargetPageIndexBytes)
	}
	return ReplicatedCommandBytes(len(command.Target.IntentScopes), len(command.Payload))
}

// ReplicatedCommandBytes is the exact control-body length for scopeCount
// intent scopes and payloadBytes of payload. Every other control field is
// fixed width, so callers can size a command before its route-dependent
// fields (controller epoch, coordinator allocation) are known.
func ReplicatedCommandBytes(scopeCount, payloadBytes int) int {
	return replicatedCommandHeaderBytes + scopeCount*8 + payloadBytes + replicatedCommandChecksumBytes
}

func replicatedPayloadOverlapsAppendRegion(dst []byte, total int, payload []byte) bool {
	if len(payload) == 0 || total <= 0 || total > cap(dst)-len(dst) {
		return false
	}
	region := dst[len(dst) : len(dst)+total : len(dst)+total]
	left := uintptr(unsafe.Pointer(unsafe.SliceData(region)))
	right := uintptr(unsafe.Pointer(unsafe.SliceData(payload)))
	if left <= right {
		return right-left < uintptr(len(region))
	}
	return left-right < uintptr(len(payload))
}

// OpenReplicatedCommand returns a borrowed command view. It allocates only the
// compact target scope slice, and only for target staging.
func OpenReplicatedCommand(src []byte) (ReplicatedCommandView, error) {
	if len(src) < replicatedCommandHeaderBytes+replicatedCommandChecksumBytes {
		return ReplicatedCommandView{}, ErrCorrupt
	}
	count := int(binary.LittleEndian.Uint16(src[122:124]))
	if count > MaxIntentScopes {
		return ReplicatedCommandView{}, ErrCorrupt
	}
	return OpenReplicatedCommandInto(src, make([]IntentScope, count))
}

// ValidateReplicatedCommand validates one complete canonical transaction
// control body without retaining a view or materializing target scopes.
// Replication admission uses this before retaining the immutable raw control
// bytes, keeping the hot path allocation-free.
func ValidateReplicatedCommand(src []byte) error {
	if len(src) < replicatedCommandHeaderBytes+replicatedCommandChecksumBytes ||
		len(src) > MaxReplicatedCommandBytes || !equal4(src[:4], replicatedCommandMagic) ||
		!checksumOK(src) {
		return ErrCorrupt
	}
	if src[4] != FormatVersion {
		return ErrUnsupported
	}
	if binary.LittleEndian.Uint16(src[8:10]) != replicatedCommandHeaderBytes ||
		src[10] > 1 || src[11] != 0 || binary.LittleEndian.Uint32(src[12:16]) != uint32(len(src)) ||
		binary.LittleEndian.Uint32(src[20:24]) != 0 {
		return ErrCorrupt
	}
	payloadLength := uint64(binary.LittleEndian.Uint32(src[16:20]))
	scopeCount := uint64(binary.LittleEndian.Uint16(src[122:124]))
	if scopeCount > MaxIntentScopes ||
		uint64(replicatedCommandHeaderBytes+replicatedCommandChecksumBytes)+scopeCount*8+payloadLength != uint64(len(src)) {
		return ErrCorrupt
	}
	role := ReplicatedRole(src[5])
	operation := ReplicatedOperation(src[6])
	payloadKind := ReplicatedPayloadKind(src[7])
	expectedRevision := binary.LittleEndian.Uint64(src[24:32])
	controllerEpoch := binary.LittleEndian.Uint64(src[128:136])
	var executionPinDigest Digest
	copy(executionPinDigest[:], src[136:168])
	var id ID
	copy(id[:], src[32:48])
	wantRole, wantPayload, creation, ok := replicatedOperationShape(operation)
	abortFence := operation == ReplicatedAbortReleaseTarget && expectedRevision == 0
	if abortFence {
		wantPayload, creation = ReplicatedPayloadTargetStage, true
	}
	page := TargetPage{Paged: src[10] == 1}
	scopeEnd := replicatedCommandHeaderBytes + int(scopeCount)*8
	payloadEnd := scopeEnd + int(payloadLength)
	payload := src[scopeEnd:payloadEnd:payloadEnd]
	if replicatedPageIndexPayload(operation, page) {
		if len(payload) != TargetPageIndexBytes {
			return ErrCorrupt
		}
		page.Index = binary.LittleEndian.Uint64(payload)
		payload = payload[:0:0]
	}
	creation, ok = replicatedPagedShape(operation, page, creation, ok, abortFence)
	if id.IsZero() || controllerEpoch == 0 || executionPinDigest == (Digest{}) ||
		!ok || role != wantRole || payloadKind != wantPayload ||
		(creation && expectedRevision != 0) || (!creation && expectedRevision == 0) {
		return ErrCorrupt
	}
	if src[121] != 0 {
		// The retired pulse byte is reserved.
		return ErrCorrupt
	}
	if !replicatedBeginWallValid(operation, creation, int64(binary.LittleEndian.Uint64(src[168:176]))) {
		return ErrCorrupt
	}
	if replicatedCommandCarriesTarget(operation, expectedRevision) {
		var coordinatorGroup, coordinatorShardIncarnation ID
		var mutationDigest Digest
		copy(coordinatorGroup[:], src[48:64])
		copy(coordinatorShardIncarnation[:], src[64:80])
		copy(mutationDigest[:], src[88:120])
		if coordinatorGroup.IsZero() || coordinatorShardIncarnation.IsZero() ||
			binary.LittleEndian.Uint64(src[80:88]) == 0 || mutationDigest == (Digest{}) ||
			!validateIntentScopeBytes(
				src[replicatedCommandHeaderBytes:scopeEnd], src[120], int(scopeCount),
			) {
			return ErrCorrupt
		}
		if abortFence && (src[120] != 0 || scopeCount != 0) {
			return ErrCorrupt
		}
		return validateReplicatedPayload(
			operation, wantPayload, id, payload,
			binary.LittleEndian.Uint32(src[124:128]), mutationDigest,
		)
	}
	zeroFrom := 48
	if replicatedCommandCarriesCommitTimestamp(operation) {
		zeroFrom = 60
		if !validCommitTimestamp(operation, hlc.Timestamp{
			WallTime: int64(binary.LittleEndian.Uint64(src[48:56])),
			Logical:  int32(binary.LittleEndian.Uint32(src[56:60])),
		}) {
			return ErrCorrupt
		}
	}
	if !allZero(src[zeroFrom:121]) || scopeCount != 0 ||
		binary.LittleEndian.Uint32(src[124:128]) != 0 {
		return ErrCorrupt
	}
	return validateReplicatedPayload(operation, wantPayload, id, payload, 0, Digest{})
}

// OpenReplicatedCommandInto decodes with caller-owned scope storage. A
// sufficiently sized slice makes target-stage decode allocation-free.
func OpenReplicatedCommandInto(src []byte, scopes []IntentScope) (ReplicatedCommandView, error) {
	if len(src) < replicatedCommandHeaderBytes+replicatedCommandChecksumBytes ||
		len(src) > MaxReplicatedCommandBytes || !equal4(src[:4], replicatedCommandMagic) ||
		!checksumOK(src) {
		return ReplicatedCommandView{}, ErrCorrupt
	}
	if src[4] != FormatVersion {
		return ReplicatedCommandView{}, ErrUnsupported
	}
	if binary.LittleEndian.Uint16(src[8:10]) != replicatedCommandHeaderBytes ||
		src[10] > 1 || src[11] != 0 || binary.LittleEndian.Uint32(src[12:16]) != uint32(len(src)) ||
		binary.LittleEndian.Uint32(src[20:24]) != 0 {
		return ReplicatedCommandView{}, ErrCorrupt
	}
	payloadLength := uint64(binary.LittleEndian.Uint32(src[16:20]))
	scopeCount := uint64(binary.LittleEndian.Uint16(src[122:124]))
	if scopeCount > MaxIntentScopes || scopeCount > uint64(cap(scopes)) ||
		uint64(replicatedCommandHeaderBytes+replicatedCommandChecksumBytes)+scopeCount*8+payloadLength != uint64(len(src)) {
		return ReplicatedCommandView{}, ErrCorrupt
	}
	view := ReplicatedCommandView{raw: src[:len(src):len(src)]}
	view.Role = ReplicatedRole(src[5])
	view.Operation = ReplicatedOperation(src[6])
	view.PayloadKind = ReplicatedPayloadKind(src[7])
	view.ExpectedRevision = binary.LittleEndian.Uint64(src[24:32])
	copy(view.ID[:], src[32:48])
	copy(view.Target.CoordinatorGroup[:], src[48:64])
	copy(view.Target.CoordinatorShardIncarnation[:], src[64:80])
	view.Target.CoordinatorAllocation = binary.LittleEndian.Uint64(src[80:88])
	copy(view.Target.MutationDigest[:], src[88:120])
	view.Target.BucketBits = src[120]
	if src[121] != 0 {
		// The retired recovery pulse byte is reserved.
		return ReplicatedCommandView{}, ErrCorrupt
	}
	view.Target.TargetOrdinal = binary.LittleEndian.Uint32(src[124:128])
	view.ControllerEpoch = binary.LittleEndian.Uint64(src[128:136])
	copy(view.ExecutionPinDigest[:], src[136:168])
	view.BeginWall = int64(binary.LittleEndian.Uint64(src[168:176]))
	if replicatedCommandCarriesCommitTimestamp(view.Operation) {
		if !allZero(src[60:64]) {
			return ReplicatedCommandView{}, ErrCorrupt
		}
		view.CommitTimestamp = hlc.Timestamp{
			WallTime: int64(binary.LittleEndian.Uint64(src[48:56])),
			Logical:  int32(binary.LittleEndian.Uint32(src[56:60])),
		}
		view.Target.CoordinatorGroup = ID{}
	}
	cursor := replicatedCommandHeaderBytes
	if scopeCount != 0 {
		view.Target.IntentScopes = scopes[:scopeCount]
		for i := range view.Target.IntentScopes {
			view.Target.IntentScopes[i] = IntentScope{
				Start: binary.LittleEndian.Uint32(src[cursor : cursor+4]),
				End:   binary.LittleEndian.Uint32(src[cursor+4 : cursor+8]),
			}
			cursor += 8
		}
	}
	payloadEnd := cursor + int(payloadLength)
	view.Payload = src[cursor:payloadEnd:payloadEnd]
	view.Page.Paged = src[10] == 1
	if replicatedPageIndexPayload(view.Operation, view.Page) {
		if len(view.Payload) != TargetPageIndexBytes {
			return ReplicatedCommandView{}, ErrCorrupt
		}
		view.Page.Index = binary.LittleEndian.Uint64(view.Payload)
		view.Payload = view.Payload[:0:0]
	}
	if err := validateReplicatedCommand(view.ReplicatedCommand); err != nil {
		if err == ErrTooLarge {
			return ReplicatedCommandView{}, err
		}
		return ReplicatedCommandView{}, ErrCorrupt
	}
	return view, nil
}

func validateReplicatedCommand(command ReplicatedCommand) error {
	if command.ID.IsZero() || command.ControllerEpoch == 0 ||
		command.ExecutionPinDigest == (Digest{}) {
		return ErrCorrupt
	}
	wantRole, wantPayload, creation, ok := replicatedOperationShape(command.Operation)
	abortFence := command.Operation == ReplicatedAbortReleaseTarget &&
		command.ExpectedRevision == 0
	if abortFence {
		wantPayload, creation = ReplicatedPayloadTargetStage, true
	}
	creation, ok = replicatedPagedShape(command.Operation, command.Page, creation, ok, abortFence)
	if replicatedPageIndexPayload(command.Operation, command.Page) && len(command.Payload) != 0 {
		return ErrCorrupt
	}
	if !ok || command.Role != wantRole || command.PayloadKind != wantPayload ||
		(creation && command.ExpectedRevision != 0) || (!creation && command.ExpectedRevision == 0) ||
		!replicatedBeginWallValid(command.Operation, creation, command.BeginWall) {
		return ErrCorrupt
	}
	if replicatedCommandCarriesCommitTimestamp(command.Operation) {
		if !validCommitTimestamp(command.Operation, command.CommitTimestamp) {
			return ErrCorrupt
		}
	} else if command.CommitTimestamp != (hlc.Timestamp{}) {
		return ErrCorrupt
	}
	carriesTarget := replicatedCommandCarriesTarget(
		command.Operation, command.ExpectedRevision,
	)
	if !carriesTarget && !targetStageZero(command.Target) {
		return ErrCorrupt
	}
	if carriesTarget {
		if command.Target.CoordinatorGroup.IsZero() ||
			command.Target.CoordinatorShardIncarnation.IsZero() ||
			command.Target.CoordinatorAllocation == 0 ||
			command.Target.MutationDigest == (Digest{}) ||
			!ValidateIntentScopes(command.Target.IntentScopes, command.Target.BucketBits) {
			return ErrCorrupt
		}
		if abortFence && (command.Target.BucketBits != 0 ||
			len(command.Target.IntentScopes) != 0) {
			return ErrCorrupt
		}
	}
	if err := validateReplicatedPayload(
		command.Operation, wantPayload, command.ID, command.Payload,
		command.Target.TargetOrdinal, command.Target.MutationDigest,
	); err != nil {
		return err
	}
	total := replicatedCommandEncodedSize(command)
	if total > MaxReplicatedCommandBytes || !replicatedCommandShapeWithinBound(command) {
		return ErrTooLarge
	}
	return nil
}

func validateReplicatedPayload(
	operation ReplicatedOperation,
	kind ReplicatedPayloadKind,
	id ID,
	payload []byte,
	targetOrdinal uint32,
	mutationDigest Digest,
) error {
	switch kind {
	case ReplicatedPayloadNone:
		if len(payload) != 0 {
			return ErrCorrupt
		}
	case ReplicatedPayloadCoordinator:
		if err := validateReplicatedCoordinatorPayload(
			operation, id, payload, targetOrdinal, mutationDigest,
		); err != nil {
			return err
		}
		return ValidateReplicatedCoordinatorAuthorityWitnesses(payload)
	case ReplicatedPayloadManifestCoordinator:
		_, record, segments, err := openReplicatedManifestStartRecord(payload)
		if err != nil || record.ID != id || record.State != CoordinatorStaging || record.Revision != 1 {
			return ErrCorrupt
		}
		want := int(record.Manifest.SegmentCount)
		if want > MaxManifestSegmentsPerCommand {
			want = MaxManifestSegmentsPerCommand
		}
		if operation != ReplicatedBeginPrepareManifestCoordinator || segments.Count() != want {
			return ErrCorrupt
		}
		ordinal := uint64(targetOrdinal)
		if ordinal >= record.Manifest.TargetCount {
			return ErrCorrupt
		}
		iterator := segments.Iterator()
		for iterator.nextRaw() {
			page := iterator.Segment()
			if ordinal < page.FirstTarget ||
				ordinal >= page.FirstTarget+uint64(page.TargetCount) {
				continue
			}
			if !manifestSegmentMatchesDigestOnly(page.Raw, ordinal, mutationDigest) {
				return ErrCorrupt
			}
			break
		}
		if err = segments.ValidateAuthorityWitnesses(); err != nil {
			return err
		}
	case ReplicatedPayloadManifestSegments:
		segments, err := OpenManifestSegmentSequence(payload)
		if err != nil {
			return err
		}
		if operation != ReplicatedAppendManifestSegments || segments.FirstIndex() == 0 ||
			segments.FirstTarget() == 0 {
			return ErrCorrupt
		}
		if err = segments.ValidateAuthorityWitnesses(); err != nil {
			return err
		}
	case ReplicatedPayloadTargetStage:
		// Only a single-target apply carries a payload: its range checks.
		if len(payload) != 0 {
			if operation != ReplicatedApplySingleTarget {
				return ErrCorrupt
			}
			if _, err := OpenRangeChecks(payload); err != nil {
				return err
			}
		}
	case ReplicatedPayloadRetirement:
		if operation != ReplicatedRetireCoordinator {
			return ErrCorrupt
		}
		if _, err := OpenReplicatedRetirementSummary(payload); err != nil {
			return err
		}
	case ReplicatedPayloadInteractiveCoordinator:
		if operation != ReplicatedBeginInteractiveCoordinator {
			return ErrCorrupt
		}
		record, err := OpenInteractiveCoordinator(payload)
		if err != nil {
			return err
		}
		if record.ID() != id || record.ExpiryWall() != 0 {
			return ErrCorrupt
		}
	default:
		return ErrCorrupt
	}
	return nil
}

func validateReplicatedCoordinatorPayload(
	operation ReplicatedOperation,
	id ID,
	payload []byte,
	targetOrdinal uint32,
	mutationDigest Digest,
) error {
	if len(payload) > MaxCoordinatorRecordBytes {
		return ErrTooLarge
	}
	var targetScratch [MaxInlineTargets]TransactionTargetRef
	record, err := OpenCoordinatorInto(payload, targetScratch[:])
	if err != nil || !canonicalCoordinatorBytes(payload) || record.ID != id ||
		record.State != CoordinatorStaging || record.Revision != 1 ||
		operation != ReplicatedBeginPrepareCoordinator {
		return ErrCorrupt
	}
	ordinal := uint64(targetOrdinal)
	if ordinal >= uint64(len(record.Targets)) ||
		record.Targets[ordinal].MutationDigest != mutationDigest {
		return ErrCorrupt
	}
	return nil
}

func replicatedCommandShapeWithinBound(command ReplicatedCommand) bool {
	scopeBytes := len(command.Target.IntentScopes) * 8
	switch command.Operation {
	case ReplicatedBeginPrepareManifestCoordinator:
		return len(command.Payload) <= ReplicatedManifestCoordinatorRecordBytes+
			MaxManifestSegmentSequenceBytes && scopeBytes <= MaxIntentScopes*8
	case ReplicatedAppendManifestSegments:
		return scopeBytes == 0 && len(command.Payload) <= MaxManifestSegmentSequenceBytes
	case ReplicatedBeginInteractiveCoordinator:
		return scopeBytes == 0 && len(command.Payload) <= MaxInteractiveCoordinatorRecordBytes
	case ReplicatedApplySingleTarget:
		return scopeBytes <= MaxIntentScopes*8 && len(command.Payload) <= MaxRangeCheckPayloadBytes
	case ReplicatedBeginPrepareCoordinator, ReplicatedStagePrepareTarget,
		ReplicatedStagePrepareTargetPage:
		return scopeBytes <= MaxIntentScopes*8
	default:
		return scopeBytes == 0
	}
}

func validateIntentScopeBytes(raw []byte, bucketBits uint8, count int) bool {
	if count == 0 {
		return bucketBits == 0 && len(raw) == 0
	}
	if count > MaxIntentScopes || bucketBits < 8 || bucketBits > 24 || len(raw) != count*8 {
		return false
	}
	limit := uint32(1) << bucketBits
	var priorEnd uint32
	for i := 0; i < count; i++ {
		start := binary.LittleEndian.Uint32(raw[i*8 : i*8+4])
		end := binary.LittleEndian.Uint32(raw[i*8+4 : i*8+8])
		if start >= end || end > limit || (i != 0 && priorEnd >= start) {
			return false
		}
		priorEnd = end
	}
	return true
}

func allZero(raw []byte) bool {
	var combined byte
	for i := range raw {
		combined |= raw[i]
	}
	return combined == 0
}

// replicatedBeginWallValid allows a begin wall only on a command that can
// create a control (a creation or a direct apply) and on an interactive
// record heartbeat, which may raise the record's begin. Every other command
// carries zero. The value is never negative.
//
// An abort-side transition (a coordinator abort, retirement or manifest
// segment append, or a target abort release) may carry the begin of a
// transaction whose creation the group refused at its reclaim floor. Its
// control can then never exist, so the group settles the transition as
// applied without writing anything (see replicatedstate).
func replicatedBeginWallValid(operation ReplicatedOperation, creation bool, beginWall int64) bool {
	if creation || operation == ReplicatedApplySingleTarget ||
		operation == ReplicatedHeartbeatInteractiveCoordinator ||
		ReplicatedOperationSettlesBelowFloor(operation) {
		return beginWall >= 0
	}
	return beginWall == 0
}

// ReplicatedOperationSettlesBelowFloor reports the abort-side transitions
// that settle as applied, writing nothing, on an absent control whose
// carried begin is below the group's reclaim floor: no creation of that
// control can ever apply, so the transaction holds nothing there and cannot
// commit through it.
func ReplicatedOperationSettlesBelowFloor(operation ReplicatedOperation) bool {
	switch operation {
	case ReplicatedAbortCoordinator, ReplicatedRetireCoordinator,
		ReplicatedAppendManifestSegments, ReplicatedAbortReleaseTarget:
		return true
	}
	return false
}

func replicatedOperationShape(operation ReplicatedOperation) (
	ReplicatedRole,
	ReplicatedPayloadKind,
	bool,
	bool,
) {
	switch operation {
	case ReplicatedCommitCoordinator, ReplicatedAbortCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadNone, false, true
	case ReplicatedRetireCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadRetirement, false, true
	case ReplicatedBeginPrepareCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadCoordinator, true, true
	case ReplicatedBeginPrepareManifestCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadManifestCoordinator, true, true
	case ReplicatedAppendManifestSegments:
		return ReplicatedRoleCoordinator, ReplicatedPayloadManifestSegments, false, true
	case ReplicatedBeginInteractiveCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadInteractiveCoordinator, true, true
	case ReplicatedHeartbeatInteractiveCoordinator, ReplicatedPushAbortCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadNone, false, true
	case ReplicatedStagePrepareTarget:
		return ReplicatedRoleTarget, ReplicatedPayloadTargetStage, true, true
	case ReplicatedApplySingleTarget:
		// Direct apply uses ExpectedRevision as the issuer-lane sequence. The
		// participant keeps one advancing terminal witness per lane instead of
		// retaining one transaction record per request.
		return ReplicatedRoleTarget, ReplicatedPayloadTargetStage, false, true
	case ReplicatedApplyReleaseTarget, ReplicatedAbortReleaseTarget:
		return ReplicatedRoleTarget, ReplicatedPayloadNone, false, true
	case ReplicatedStagePrepareTargetPage:
		// Page zero creates the control; replicatedPagedShape refines this.
		return ReplicatedRoleTarget, ReplicatedPayloadTargetStage, true, true
	case ReplicatedApplyReleaseTargetPage, ReplicatedAbortReleaseTargetPage:
		return ReplicatedRoleTarget, ReplicatedPayloadNone, false, true
	default:
		return ReplicatedRoleInvalid, ReplicatedPayloadNone, false, false
	}
}

// replicatedPagedShape validates a command's page placement and returns
// whether it creates its control. An unpaged command keeps a zero page and a
// page operation is always paged. A paged target stages pages 0..n-2 with
// ReplicatedStagePrepareTargetPage (page 0 creates the control, or rides in
// the coordinator begin) and votes with ReplicatedStagePrepareTarget at page
// n-1 >= 1. Release pages use the page operations and the last page the
// ordinary release. An abort's last page is the last staged page, which may
// be page 0.
func replicatedPagedShape(
	operation ReplicatedOperation,
	page TargetPage,
	creation, ok, abortFence bool,
) (bool, bool) {
	if !ok {
		return creation, false
	}
	pageOperation := operation == ReplicatedStagePrepareTargetPage ||
		operation == ReplicatedApplyReleaseTargetPage ||
		operation == ReplicatedAbortReleaseTargetPage
	if !page.Paged {
		return creation, page.Index == 0 && !pageOperation
	}
	if abortFence || page.Index == ^uint64(0) {
		return creation, false
	}
	switch operation {
	case ReplicatedBeginPrepareCoordinator, ReplicatedBeginPrepareManifestCoordinator:
		return true, page.Index == 0
	case ReplicatedStagePrepareTargetPage:
		return page.Index == 0, true
	case ReplicatedStagePrepareTarget, ReplicatedApplyReleaseTarget:
		return false, page.Index != 0
	case ReplicatedApplyReleaseTargetPage, ReplicatedAbortReleaseTargetPage,
		ReplicatedAbortReleaseTarget:
		return false, true
	default:
		return creation, false
	}
}

func replicatedCommandCarriesTarget(
	operation ReplicatedOperation,
	expectedRevision uint64,
) bool {
	switch operation {
	case ReplicatedBeginPrepareCoordinator,
		ReplicatedBeginPrepareManifestCoordinator, ReplicatedStagePrepareTarget,
		ReplicatedStagePrepareTargetPage, ReplicatedApplySingleTarget:
		return true
	case ReplicatedAbortReleaseTarget:
		return expectedRevision == 0
	default:
		return false
	}
}

// ReplicatedCommitTimestampFloor returns the commit timestamp an admitted
// control body carries, or an empty timestamp. It reads fixed offsets only
// and validates nothing: a leader calls it on a command it already admitted,
// to absorb the timestamp into its entry clock before stamping the entry.
func ReplicatedCommitTimestampFloor(control []byte) hlc.Timestamp {
	if len(control) < replicatedCommandHeaderBytes ||
		!replicatedCommandCarriesCommitTimestamp(ReplicatedOperation(control[6])) {
		return hlc.Timestamp{}
	}
	return hlc.Timestamp{
		WallTime: int64(binary.LittleEndian.Uint64(control[48:56])),
		Logical:  int32(binary.LittleEndian.Uint32(control[56:60])),
	}
}

// replicatedCommandCarriesCommitTimestamp reports the operations whose header
// carries the transaction commit timestamp.
func replicatedCommandCarriesCommitTimestamp(operation ReplicatedOperation) bool {
	return operation == ReplicatedCommitCoordinator || operation == ReplicatedApplyReleaseTarget ||
		operation == ReplicatedApplyReleaseTargetPage
}

// validCommitTimestamp bounds a carried commit timestamp. A decision may
// carry an empty one only when the coordinator group is the sole participant:
// the group raises it to its own prepare timestamp when it records the
// decision. An apply-release without one comes from the interactive
// participant store, which has no cross-group decision timestamp yet.
func validCommitTimestamp(_ ReplicatedOperation, ts hlc.Timestamp) bool {
	return ts.WallTime >= 0 && ts.Logical >= 0
}

func targetStageZero(stage TransactionTargetStage) bool {
	return stage.CoordinatorGroup.IsZero() && stage.CoordinatorShardIncarnation.IsZero() &&
		stage.CoordinatorAllocation == 0 && stage.BucketBits == 0 &&
		len(stage.IntentScopes) == 0 && stage.MutationDigest == (Digest{}) &&
		stage.TargetOrdinal == 0
}

func canonicalCoordinatorBytes(raw []byte) bool {
	if len(raw) < coordinatorHeaderBytes+4 {
		return false
	}
	count := int(binary.LittleEndian.Uint16(raw[6:8]))
	cursor, end := coordinatorHeaderBytes, len(raw)-4
	for i := 0; i < count; i++ {
		if end-cursor < coordinatorEntryBytes || raw[cursor+3] != 0 {
			return false
		}
		cursor += coordinatorEntryBytes + int(raw[cursor]) + int(raw[cursor+1])
		if cursor > end {
			return false
		}
	}
	return cursor == end
}

type manifestSegmentSummary struct {
	index       uint32
	firstTarget uint64
	targetCount uint32
	digest      Digest

	firstDistribution       [MaxShardIdentityBytes]byte
	firstShard              [MaxShardIdentityBytes]byte
	firstDistributionLength int
	firstShardLength        int
	lastDistribution        [MaxShardIdentityBytes]byte
	lastShard               [MaxShardIdentityBytes]byte
	lastDistributionLength  int
	lastShardLength         int
}

type manifestTargetMatch struct {
	ordinal uint64
	want    TransactionTargetRef
	exact   bool
	found   bool
	matched bool
}

func openCanonicalManifestSegment(raw []byte) (manifestSegmentSummary, bool) {
	return inspectCanonicalManifestSegment(raw, nil, true)
}

// targetRefCoveredBy reports that the coordinator group's own serving route
// (want) is the route recorded for its target in the manifest, or the same
// target after topology steps moved its ownership or routing forward: same
// identity, allocation, mutations and state, and no generation lower. The
// authority witness is compared only when neither generation moved, since a
// step changes it. A wave staged before an ownership step on the coordinator
// group is proposed later under the group's newer fences with its manifest
// unchanged; the envelope's binding check already proves those fences
// current.
func targetRefCoveredBy(recorded, want TransactionTargetRef) bool {
	if compareTargetIdentity(recorded, want) != 0 ||
		recorded.AllocationGeneration != want.AllocationGeneration ||
		recorded.MutationDigest != want.MutationDigest || recorded.State != want.State ||
		want.RoutingVersion < recorded.RoutingVersion || want.OwnershipEpoch < recorded.OwnershipEpoch {
		return false
	}
	if want.RoutingVersion == recorded.RoutingVersion && want.OwnershipEpoch == recorded.OwnershipEpoch {
		return want.AuthorityWitness == recorded.AuthorityWitness
	}
	return true
}

// ManifestSegmentMatchesTarget validates a complete VTM1 page and exact-
// matches one absolute target ordinal without a decoded-page arena.
// present distinguishes an ordinal outside the page from a mismatch.
func ManifestSegmentMatchesTarget(
	raw []byte,
	ordinal uint64,
	want TransactionTargetRef) (present bool, matches bool, err error) {
	match := manifestTargetMatch{ordinal: ordinal, want: want, exact: true}
	if _, ok := inspectCanonicalManifestSegment(raw, &match, false); !ok {
		return false, false, ErrCorrupt
	}
	return match.found, match.matched, nil
}

// manifestSegmentMatchesDigestOnly inspects an already validated canonical VTM1
// page to verify that ordinal carries mutationDigest without rehashing or
// revalidating UTF-8 and CRC32C.
func manifestSegmentMatchesDigestOnly(raw []byte, ordinal uint64, want Digest) bool {
	if len(raw) < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 {
		return false
	}
	first := binary.LittleEndian.Uint64(raw[16:24])
	count := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	if ordinal < first || ordinal >= first+count {
		return false
	}
	target := int(ordinal - first)
	cursor, end := manifestSegmentHeaderBytes, len(raw)-4
	for i := 0; i <= target; i++ {
		if end-cursor < manifestEntryFixedBytes {
			return false
		}
		entry := raw[cursor:]
		if i == target {
			var got Digest
			copy(got[:], entry[32:64])
			return got == want
		}
		cursor += manifestEntryFixedBytes + int(entry[1]) + int(entry[3])
		if cursor > end {
			return false
		}
	}
	return false
}

func inspectCanonicalManifestSegment(
	raw []byte,
	match *manifestTargetMatch,
	computeDigest bool,
) (manifestSegmentSummary, bool) {
	var summary manifestSegmentSummary
	if len(raw) < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 ||
		len(raw) > ManifestSegmentBytes || !equal4(raw[:4], manifestSegmentMagic) ||
		raw[4] != FormatVersion || raw[5] != 0 || raw[6] != 0 || raw[7] != 0 ||
		!checksumOK(raw) {
		return manifestSegmentSummary{}, false
	}
	summary.index = binary.LittleEndian.Uint32(raw[8:12])
	summary.firstTarget = binary.LittleEndian.Uint64(raw[16:24])
	count := int(binary.LittleEndian.Uint32(raw[12:16]))
	summary.targetCount = uint32(count)
	payloadBytes := int(binary.LittleEndian.Uint32(raw[24:28]))
	if count <= 0 || count > MaxManifestPageTargets ||
		uint64(count) > ^uint64(0)-summary.firstTarget ||
		binary.LittleEndian.Uint32(raw[28:32]) != 0 ||
		manifestSegmentHeaderBytes+payloadBytes+4 != len(raw) {
		return manifestSegmentSummary{}, false
	}
	cursor, end := manifestSegmentHeaderBytes, len(raw)-4
	var distBuf, shardBuf [MaxShardIdentityBytes]byte
	priorDistributionLength, priorShardLength := 0, 0
	distASCII, shardASCII := false, false
	for i := 0; i < count; i++ {
		if end-cursor < manifestEntryFixedBytes {
			return manifestSegmentSummary{}, false
		}
		entry := raw[cursor:]
		distributionPrefix, distributionSuffix := int(entry[0]), int(entry[1])
		shardPrefix, shardSuffix := int(entry[2]), int(entry[3])
		distributionLength := distributionPrefix + distributionSuffix
		shardLength := shardPrefix + shardSuffix
		if entry[5] != 0 || entry[6] != 0 || entry[7] != 0 ||
			(i == 0 && (distributionPrefix != 0 || shardPrefix != 0)) ||
			distributionPrefix > priorDistributionLength || shardPrefix > priorShardLength ||
			distributionLength == 0 || distributionLength > MaxShardIdentityBytes ||
			shardLength == 0 || shardLength > MaxShardIdentityBytes ||
			end-cursor-manifestEntryFixedBytes < distributionSuffix+shardSuffix ||
			!TargetState(entry[4]).valid() ||
			binary.LittleEndian.Uint64(entry[8:16]) == 0 ||
			binary.LittleEndian.Uint64(entry[16:24]) == 0 ||
			binary.LittleEndian.Uint64(entry[24:32]) == 0 {
			return manifestSegmentSummary{}, false
		}
		if binary.LittleEndian.Uint64(entry[32:40])|
			binary.LittleEndian.Uint64(entry[40:48])|
			binary.LittleEndian.Uint64(entry[48:56])|
			binary.LittleEndian.Uint64(entry[56:64]) == 0 {
			return manifestSegmentSummary{}, false
		}
		cursor += manifestEntryFixedBytes
		distSuffixBytes := raw[cursor : cursor+distributionSuffix]
		cursor += distributionSuffix
		shardSuffixBytes := raw[cursor : cursor+shardSuffix]
		cursor += shardSuffix
		sameDist := i != 0 && distributionSuffix == 0 && distributionPrefix == priorDistributionLength
		if i != 0 {
			// Because the new identity shares buf[:prefix] verbatim with the
			// prior identity, both lexicographic order and prefix maximality
			// depend only on the boundary lengths and the first suffix byte.
			if sameDist {
				order, maximal := comparePrefixShared(shardBuf[:priorShardLength], shardPrefix, shardSuffixBytes)
				if order >= 0 || !maximal {
					return manifestSegmentSummary{}, false
				}
			} else {
				order, maximal := comparePrefixShared(distBuf[:priorDistributionLength], distributionPrefix, distSuffixBytes)
				if order > 0 || !maximal {
					return manifestSegmentSummary{}, false
				}
				if order == 0 {
					shardOrder, shardMax := comparePrefixShared(shardBuf[:priorShardLength], shardPrefix, shardSuffixBytes)
					if shardOrder >= 0 || !shardMax {
						return manifestSegmentSummary{}, false
					}
				} else if shardPrefix < priorShardLength && shardSuffix > 0 && shardBuf[shardPrefix] == shardSuffixBytes[0] {
					return manifestSegmentSummary{}, false
				}
			}
		}
		if !sameDist {
			copy(distBuf[distributionPrefix:distributionLength], distSuffixBytes)
		}
		copy(shardBuf[shardPrefix:shardLength], shardSuffixBytes)
		currentDistribution := distBuf[:distributionLength]
		currentShard := shardBuf[:shardLength]
		if !sameDist {
			if (distributionPrefix == 0 || distASCII) && isASCIIBytes(distSuffixBytes) {
				distASCII = true
			} else if !utf8.Valid(currentDistribution) {
				return manifestSegmentSummary{}, false
			} else {
				distASCII = false
			}
		}
		if (shardPrefix == 0 || shardASCII) && isASCIIBytes(shardSuffixBytes) {
			shardASCII = true
		} else if !utf8.Valid(currentShard) {
			return manifestSegmentSummary{}, false
		} else {
			shardASCII = false
		}
		if i == 0 {
			copy(summary.firstDistribution[:], currentDistribution)
			copy(summary.firstShard[:], currentShard)
			summary.firstDistributionLength = distributionLength
			summary.firstShardLength = shardLength
		}
		absoluteOrdinal := summary.firstTarget + uint64(i)
		if match != nil && absoluteOrdinal == match.ordinal {
			match.found = true
			var mutationDigest Digest
			copy(mutationDigest[:], entry[32:64])
			var authorityWitness AuthorityWitness
			copy(authorityWitness[:], entry[64:80])
			current := TransactionTargetRef{
				Distribution: currentDistribution, Shard: currentShard,
				State:                TargetState(entry[4]),
				RoutingVersion:       binary.LittleEndian.Uint64(entry[8:16]),
				AllocationGeneration: binary.LittleEndian.Uint64(entry[16:24]),
				OwnershipEpoch:       binary.LittleEndian.Uint64(entry[24:32]),
				AuthorityWitness:     authorityWitness,
				MutationDigest:       mutationDigest,
			}
			if match.exact {
				match.matched = targetRefCoveredBy(current, match.want)
			} else {
				match.matched = current.MutationDigest == match.want.MutationDigest
			}
		}
		priorDistributionLength, priorShardLength = distributionLength, shardLength
	}
	if cursor != end {
		return manifestSegmentSummary{}, false
	}
	copy(summary.lastDistribution[:], distBuf[:priorDistributionLength])
	copy(summary.lastShard[:], shardBuf[:priorShardLength])
	summary.lastDistributionLength = priorDistributionLength
	summary.lastShardLength = priorShardLength
	if computeDigest {
		summary.digest = sha256.Sum256(raw)
	}
	return summary, true
}

// comparePrefixShared compares prior against (prior[:prefix] + suffix) in O(1)
// and reports whether prefix is the maximal common prefix length.
func comparePrefixShared(prior []byte, prefix int, suffix []byte) (order int, maximal bool) {
	if prefix == len(prior) {
		if len(suffix) == 0 {
			return 0, true
		}
		return -1, true
	}
	if len(suffix) == 0 {
		return 1, true
	}
	pb, sb := prior[prefix], suffix[0]
	if pb < sb {
		return -1, true
	}
	if pb > sb {
		return 1, true
	}
	return 0, false
}

// isASCIIBytes reports whether every byte in b is < 0x80 using word-wide checks.
func isASCIIBytes(b []byte) bool {
	i := 0
	for i+8 <= len(b) {
		if binary.LittleEndian.Uint64(b[i:i+8])&0x8080808080808080 != 0 {
			return false
		}
		i += 8
	}
	for ; i < len(b); i++ {
		if b[i]&0x80 != 0 {
			return false
		}
	}
	return true
}

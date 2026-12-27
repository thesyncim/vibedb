package distributedtxn

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"slices"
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

// validateReplicatedHeader verifies the framing shared by admission and
// decoding. Check lengths in uint64 before computing any slice offsets.
func validateReplicatedHeader(src []byte) (int, error) {
	if len(src) < replicatedCommandHeaderBytes+replicatedCommandChecksumBytes ||
		len(src) > MaxReplicatedCommandBytes || !equal4(src[:4], replicatedCommandMagic) ||
		!checksumOK(src) {
		return 0, ErrCorrupt
	}
	if src[4] != FormatVersion {
		return 0, ErrUnsupported
	}
	if binary.LittleEndian.Uint16(src[8:10]) != replicatedCommandHeaderBytes ||
		src[10] > 1 || src[11] != 0 || binary.LittleEndian.Uint32(src[12:16]) != uint32(len(src)) ||
		binary.LittleEndian.Uint32(src[20:24]) != 0 || src[121] != 0 {
		return 0, ErrCorrupt
	}
	payloadLength := uint64(binary.LittleEndian.Uint32(src[16:20]))
	count := uint64(binary.LittleEndian.Uint16(src[122:124]))
	if count > MaxIntentScopes ||
		uint64(replicatedCommandHeaderBytes+replicatedCommandChecksumBytes)+count*8+payloadLength != uint64(len(src)) {
		return 0, ErrCorrupt
	}
	return int(count), nil
}

// ValidateReplicatedCommand validates one complete canonical transaction
// control body without retaining a view or materializing target scopes.
// Replication admission uses this before retaining the immutable raw control
// bytes, keeping the hot path allocation-free.
func ValidateReplicatedCommand(src []byte) error {
	scopeCount, err := validateReplicatedHeader(src)
	if err != nil {
		return err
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
	scopeEnd := replicatedCommandHeaderBytes + scopeCount*8
	payloadEnd := len(src) - replicatedCommandChecksumBytes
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
				src[replicatedCommandHeaderBytes:scopeEnd], src[120], scopeCount,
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
	scopeCount, err := validateReplicatedHeader(src)
	if err != nil {
		return ReplicatedCommandView{}, err
	}
	if scopeCount > cap(scopes) {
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
	payloadEnd := len(src) - replicatedCommandChecksumBytes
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

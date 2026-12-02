package requestledger

import (
	"crypto/sha256"
	"encoding/binary"
)

// Two fused lifecycle operations replace a fixed sequence of CASes that a
// fault-free wave always proposes back to back. Each carries exactly the
// records of the sequence it replaces and applies as that sequence, in order,
// inside one replicated entry; it leaves the same durable records and returns
// the completion of the sequence's last step.
//
//   - OperationStageSinglePayload: BeginPayloadBuild, StagePayloadChunk and
//     SealPayload for a payload of one chunk. The payload is the Staging
//     build record at revision 1 followed by its only chunk; the command
//     moves the build from absent to revision 3.
//   - OperationReleaseRoutePinCleanupPayload: RecordRoutePinReleased and the
//     first CleanupPayload chunk. The payload is the Released route-pin
//     record followed by the cleanup request; the command moves the head two
//     revisions.

var releaseCleanupDomain = []byte("vibedb/request-ledger/release-route-pin-cleanup-payload\x00")

// ReleaseCleanupDigest binds the exact route-pin record and cleanup request
// one fused release-and-cleanup command carries.
func ReleaseCleanupDigest(route RoutePinRecord, request PayloadCleanupRequest) (Digest, error) {
	if validateRoutePin(route) != nil || validatePayloadCleanupRequest(request) != nil ||
		route.Phase != RoutePinReleased {
		return Digest{}, ErrCorrupt
	}
	var material [len("vibedb/request-ledger/release-route-pin-cleanup-payload\x00") + 2*32 + 6]byte
	at := copy(material[:], releaseCleanupDomain)
	at += copy(material[at:], route.RecordDigest[:])
	at += copy(material[at:], request.BuildDigest[:])
	binary.LittleEndian.PutUint16(material[at:at+2], request.MaxRows)
	binary.LittleEndian.PutUint32(material[at+2:at+6], request.MaxBytes)
	return Digest(sha256.Sum256(material[:])), nil
}

// AppendSinglePayload encodes the fused single-chunk payload: the Staging
// build at revision 1 and its only chunk.
func AppendSinglePayload(dst []byte, build PayloadBuildRecord, chunk PayloadChunkRecord) ([]byte, error) {
	if _, _, err := singlePayloadSteps(build, chunk); err != nil {
		return dst, err
	}
	start := len(dst)
	dst, err := AppendPayloadBuild(dst, build)
	if err != nil {
		return dst[:start], err
	}
	dst, err = AppendPayloadChunk(dst, chunk)
	if err != nil {
		return dst[:start], err
	}
	if len(dst)-start > MaxLifecyclePayloadBytes {
		return dst[:start], ErrTooLarge
	}
	return dst, nil
}

// SinglePayloadView is one decoded fused single-chunk payload with the build
// records of each step it replaces.
type SinglePayloadView struct {
	BeginRaw, ChunkRaw []byte
	Begin, Staged      PayloadBuildRecord
	Sealed             PayloadBuildRecord
	Chunk              PayloadChunkRecord
}

func openSinglePayload(raw []byte) (SinglePayloadView, error) {
	if len(raw) <= payloadBuildBytes {
		return SinglePayloadView{}, ErrCorrupt
	}
	begin, err := OpenPayloadBuild(raw[:payloadBuildBytes])
	if err != nil {
		return SinglePayloadView{}, ErrCorrupt
	}
	chunkRaw := raw[payloadBuildBytes:len(raw):len(raw)]
	chunk, err := OpenPayloadChunk(chunkRaw)
	if err != nil {
		return SinglePayloadView{}, ErrCorrupt
	}
	staged, sealed, err := singlePayloadSteps(begin, chunk)
	if err != nil {
		return SinglePayloadView{}, ErrCorrupt
	}
	return SinglePayloadView{
		BeginRaw: raw[:payloadBuildBytes:payloadBuildBytes], ChunkRaw: chunkRaw,
		Begin: begin, Staged: staged, Sealed: sealed, Chunk: chunk,
	}, nil
}

// singlePayloadSteps derives the staged and sealed build records the
// three-step path would write for a one-chunk payload.
func singlePayloadSteps(begin PayloadBuildRecord, chunk PayloadChunkRecord) (PayloadBuildRecord, PayloadBuildRecord, error) {
	if validatePayloadBuild(begin) != nil || begin.Phase != PayloadBuildStaging || begin.Revision != 1 ||
		begin.ChunkCount != 1 || begin.NextChunkOrdinal != 0 {
		return PayloadBuildRecord{}, PayloadBuildRecord{}, ErrInvalidState
	}
	staged, err := AdvancePayloadBuild(begin, chunk, 2)
	if err != nil {
		return PayloadBuildRecord{}, PayloadBuildRecord{}, err
	}
	sealed, err := SealPayloadBuild(staged, 3)
	if err != nil {
		return PayloadBuildRecord{}, PayloadBuildRecord{}, err
	}
	return staged, sealed, nil
}

// AppendReleaseCleanup encodes the fused release-and-cleanup payload: the
// Released route-pin record and the cleanup request.
func AppendReleaseCleanup(dst []byte, route RoutePinRecord, request PayloadCleanupRequest) ([]byte, error) {
	if _, err := ReleaseCleanupDigest(route, request); err != nil {
		return dst, err
	}
	start := len(dst)
	dst, err := AppendRoutePin(dst, route)
	if err != nil {
		return dst[:start], err
	}
	dst, err = AppendPayloadCleanupRequest(dst, request)
	if err != nil {
		return dst[:start], err
	}
	if len(dst)-start > MaxLifecyclePayloadBytes {
		return dst[:start], ErrTooLarge
	}
	return dst, nil
}

// ReleaseCleanupView is one decoded fused release-and-cleanup payload.
type ReleaseCleanupView struct {
	RouteRaw, CleanupRaw []byte
	Route                RoutePinRecord
	Cleanup              PayloadCleanupRequest
}

func openReleaseCleanup(raw []byte) (ReleaseCleanupView, error) {
	if len(raw) <= PayloadCleanupRequestBytes {
		return ReleaseCleanupView{}, ErrCorrupt
	}
	split := len(raw) - PayloadCleanupRequestBytes
	route, err := OpenRoutePin(raw[:split])
	if err != nil || route.Phase != RoutePinReleased {
		return ReleaseCleanupView{}, ErrCorrupt
	}
	request, err := OpenPayloadCleanupRequest(raw[split:])
	if err != nil {
		return ReleaseCleanupView{}, ErrCorrupt
	}
	return ReleaseCleanupView{
		RouteRaw: raw[:split:split], CleanupRaw: raw[split:len(raw):len(raw)],
		Route: route, Cleanup: request,
	}, nil
}

// FusedSteps returns the commands a fused operation applies, in order, each
// exactly as the unfused gateway would have proposed it. It returns false for
// any other operation.
func (view CommandView) FusedSteps() ([]CommandView, bool) {
	base := view.Command
	base.Payload, base.Seal = nil, false
	switch view.Operation {
	case OperationStageSinglePayload:
		single := view.singlePayload
		sealedRaw, err := AppendPayloadBuild(nil, single.Sealed)
		if err != nil {
			return nil, false
		}
		begin, stage, seal := base, base, base
		begin.Operation, begin.ExpectedRevision, begin.Revision, begin.Payload =
			OperationBeginPayloadBuild, 0, 1, single.BeginRaw
		stage.Operation, stage.ExpectedRevision, stage.Revision, stage.Payload =
			OperationStagePayloadChunk, 1, 2, single.ChunkRaw
		seal.Operation, seal.ExpectedRevision, seal.Revision, seal.Payload =
			OperationSealPayload, 2, 3, sealedRaw
		return []CommandView{
			{Command: begin, raw: view.raw, payloadBuild: single.Begin},
			{Command: stage, raw: view.raw, payloadChunk: single.Chunk},
			{Command: seal, raw: view.raw, payloadBuild: single.Sealed},
		}, true
	case OperationReleaseRoutePinCleanupPayload:
		fused := view.releaseCleanup
		release, cleanup := base, base
		release.Operation, release.ExpectedRevision, release.Revision = OperationRecordRoutePinReleased,
			view.ExpectedRevision, view.ExpectedRevision+1
		release.SubjectDigest, release.Payload = fused.Route.RecordDigest, fused.RouteRaw
		cleanup.Operation, cleanup.ExpectedRevision, cleanup.Revision = OperationCleanupPayload,
			view.ExpectedRevision+1, view.Revision
		cleanup.SubjectDigest, cleanup.Payload = fused.Cleanup.BuildDigest, fused.CleanupRaw
		return []CommandView{
			{Command: release, raw: view.raw, routePin: fused.Route},
			{Command: cleanup, raw: view.raw, cleanup: fused.Cleanup},
		}, true
	default:
		return nil, false
	}
}

// SinglePayload returns the decoded fused single-chunk payload.
func (view CommandView) SinglePayload() (SinglePayloadView, bool) {
	return view.singlePayload, view.Operation == OperationStageSinglePayload
}

// ReleaseCleanup returns the decoded fused release-and-cleanup payload.
func (view CommandView) ReleaseCleanup() (ReleaseCleanupView, bool) {
	return view.releaseCleanup, view.Operation == OperationReleaseRoutePinCleanupPayload
}

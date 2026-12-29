package shardservice

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	// ReplicatedTransactionReadValueHeaderBytes is the fixed canonical value
	// envelope above the request-owned record and payload byte budget.
	ReplicatedTransactionReadValueHeaderBytes = 10
	replicatedTransactionReadValueHeaderBytes = ReplicatedTransactionReadValueHeaderBytes
)

func (request ReplicatedTransactionReadRequest) recoveryRead() (replicatedstate.TransactionRecoveryReadRequest, bool) {
	var kind replicatedstate.TransactionRecoveryReadKind
	switch request.Kind {
	case ReplicatedTransactionLookupCoordinator:
		kind = replicatedstate.TransactionRecoveryLookupCoordinator
	case ReplicatedTransactionLookupTarget:
		kind = replicatedstate.TransactionRecoveryLookupTarget
	case ReplicatedTransactionReadManifestPage:
		kind = replicatedstate.TransactionRecoveryReadManifestPage
	case ReplicatedTransactionScanCoordinators:
		kind = replicatedstate.TransactionRecoveryScanCoordinator
	default:
		return replicatedstate.TransactionRecoveryReadRequest{}, false
	}
	read := replicatedstate.TransactionRecoveryReadRequest{
		Kind: kind, ID: request.ID, ManifestPage: request.SegmentIndex,
		MinimumApplied: request.MinimumApplied,
		MaxRows:        request.MaxRows, MaxBytes: request.MaxBytes,
	}
	return read, replicatedstate.ValidateTransactionRecoveryReadRequest(read) == nil
}

// ReplicatedTransactionReadValue is the detached canonical recovery result
// carried by one native response. Records and their optional sole payload
// alias the decoded frame and remain capacity-clamped.
type ReplicatedTransactionReadValue struct {
	Kind     ReplicatedTransactionReadKind
	Complete bool
	Records  []replicatedstate.TransactionRecoveryRecord
}

// AppendReplicatedTransactionReadValue emits the sole unreleased recovery
// result grammar. The outer native frame already selects its grammar, so this
// body carries no redundant version ladder or string discriminator.
func AppendReplicatedTransactionReadValue(
	dst []byte,
	value ReplicatedTransactionReadValue,
) ([]byte, error) {
	if len(value.Records) > MaxReplicatedTransactionScanItems ||
		!validReplicatedTransactionReadRecords(value.Kind, value.Complete, value.Records) {
		return dst, ErrReplicatedWire
	}
	payloadBytes := 0
	if len(value.Records) == 1 {
		payloadBytes = len(value.Records[0].Payload)
	}
	recordBytes := len(value.Records) * replicatedstate.TransactionRecoverySummaryBytes
	if recordBytes+payloadBytes > MaxReplicatedTransactionReadBytes {
		return dst, ErrReplicatedWire
	}
	start := len(dst)
	total := replicatedTransactionReadValueHeaderBytes + recordBytes + payloadBytes
	dst = appendZeroReplicatedBytes(dst, total)
	out := dst[start:]
	out[0] = byte(value.Kind)
	if value.Complete {
		out[1] = 1
	}
	binary.BigEndian.PutUint32(out[2:6], uint32(len(value.Records)))
	binary.BigEndian.PutUint32(out[6:10], uint32(payloadBytes))
	cursor := replicatedTransactionReadValueHeaderBytes
	for index := range value.Records {
		appendReplicatedTransactionRecoveryRecord(
			out[cursor:cursor+replicatedstate.TransactionRecoverySummaryBytes],
			value.Records[index],
		)
		cursor += replicatedstate.TransactionRecoverySummaryBytes
	}
	if payloadBytes != 0 {
		copy(out[cursor:], value.Records[0].Payload)
	}
	return dst, nil
}

func walkReplicatedTransactionReadValue(
	src []byte,
	records []replicatedstate.TransactionRecoveryRecord,
) (ReplicatedTransactionReadKind, bool, int, bool) {
	kind, complete, count, payload, summaries, ok := inspectReplicatedTransactionReadValue(src)
	if !ok || (records != nil && count > cap(records)) {
		return 0, false, 0, false
	}
	if records == nil {
		if !validReplicatedTransactionReadShape(kind, complete, count) {
			return 0, false, 0, false
		}
		if count == 0 {
			return kind, complete, 0, validReplicatedTransactionReadRecords(kind, complete, nil) && len(payload) == 0
		}
		var prior distributedtxn.ID
		for index := 0; index < count; index++ {
			offset := index * replicatedstate.TransactionRecoverySummaryBytes
			summary := summaries[offset : offset+replicatedstate.TransactionRecoverySummaryBytes]
			if !validReplicatedTransactionRecoverySummary(summary) {
				return 0, false, 0, false
			}
			record := openReplicatedTransactionRecoveryRecord(summary)
			if index == 0 {
				record.Payload = payload
			} else if len(payload) != 0 {
				return 0, false, 0, false
			}
			if !validReplicatedTransactionRecoveryRecord(kind, record, record.Payload) ||
				(kind == ReplicatedTransactionScanCoordinators && index != 0 && bytes.Compare(prior[:], record.ID[:]) >= 0) {
				return 0, false, 0, false
			}
			prior = record.ID
		}
		return kind, complete, count, true
	}
	records = records[:count]
	for index := range records {
		offset := index * replicatedstate.TransactionRecoverySummaryBytes
		summary := summaries[offset : offset+replicatedstate.TransactionRecoverySummaryBytes]
		if !validReplicatedTransactionRecoverySummary(summary) {
			return 0, false, 0, false
		}
		records[index] = openReplicatedTransactionRecoveryRecord(summary)
	}
	if len(payload) != 0 {
		records[0].Payload = payload[:len(payload):len(payload)]
	}
	return kind, complete, count, validReplicatedTransactionReadRecords(kind, complete, records)
}

// OpenReplicatedTransactionReadValueInto opens one canonical result without
// sizing memory from the peer. records is caller-owned and must cover the
// encoded count before any summaries are decoded.
func OpenReplicatedTransactionReadValueInto(
	src []byte,
	records []replicatedstate.TransactionRecoveryRecord,
) (ReplicatedTransactionReadValue, error) {
	if records == nil {
		records = []replicatedstate.TransactionRecoveryRecord{}
	}
	kind, complete, count, ok := walkReplicatedTransactionReadValue(src, records)
	if !ok {
		return ReplicatedTransactionReadValue{}, ErrReplicatedWire
	}
	return ReplicatedTransactionReadValue{
		Kind: kind, Complete: complete, Records: records[:count:count],
	}, nil
}

func inspectReplicatedTransactionReadValue(
	src []byte,
) (
	kind ReplicatedTransactionReadKind,
	complete bool,
	count int,
	payload []byte,
	summaries []byte,
	ok bool,
) {
	if len(src) < replicatedTransactionReadValueHeaderBytes || src[1] > 1 {
		return 0, false, 0, nil, nil, false
	}
	kind = ReplicatedTransactionReadKind(src[0])
	complete = src[1] == 1
	encodedCount := binary.BigEndian.Uint32(src[2:6])
	payloadBytes := binary.BigEndian.Uint32(src[6:10])
	if encodedCount > MaxReplicatedTransactionScanItems ||
		uint64(encodedCount)*replicatedstate.TransactionRecoverySummaryBytes > uint64(len(src)) ||
		uint64(payloadBytes) > uint64(len(src)) {
		return 0, false, 0, nil, nil, false
	}
	summaryBytes := int(encodedCount) * replicatedstate.TransactionRecoverySummaryBytes
	want := replicatedTransactionReadValueHeaderBytes + summaryBytes + int(payloadBytes)
	if want != len(src) || summaryBytes+int(payloadBytes) > MaxReplicatedTransactionReadBytes {
		return 0, false, 0, nil, nil, false
	}
	summaries = src[replicatedTransactionReadValueHeaderBytes : replicatedTransactionReadValueHeaderBytes+summaryBytes]
	payload = src[replicatedTransactionReadValueHeaderBytes+summaryBytes:]
	return kind, complete, int(encodedCount), payload, summaries, true
}

func validReplicatedTransactionReadValue(src []byte) bool {
	_, _, _, ok := walkReplicatedTransactionReadValue(src, nil)
	return ok
}

func appendReplicatedTransactionRecoveryRecord(
	dst []byte,
	record replicatedstate.TransactionRecoveryRecord,
) {
	copy(dst[0:16], record.ID[:])
	dst[16] = byte(record.Role)
	dst[17] = record.State
	binary.BigEndian.PutUint64(dst[18:26], record.Revision)
	dst[26] = byte(record.PayloadKind)
	binary.BigEndian.PutUint64(dst[27:35], record.PayloadCount)
	copy(dst[35:51], record.CoordinatorGroup[:])
	copy(dst[51:67], record.CoordinatorShardIncarnation[:])
	binary.BigEndian.PutUint64(dst[67:75], record.CoordinatorAllocation)
	copy(dst[75:107], record.MutationDigest[:])
	if record.CancellationWitness {
		binary.BigEndian.PutUint64(dst[107:115], uint64(record.TargetOrdinal))
	} else {
		binary.BigEndian.PutUint64(dst[107:115], uint64(record.AffectedRows))
	}
	if record.AffectedRowsValid {
		dst[115] = 1
	}
	if record.CancellationWitness {
		dst[115] |= 1 << 1
	}
	if record.Paged {
		dst[115] |= 1 << 2
	}
	dst[116] = byte(record.CoordinatorDecision)
	binary.BigEndian.PutUint32(dst[117:121], record.ManifestPage)
	dst[121] = 0 // the retired recovery pulse, reserved
	binary.BigEndian.PutUint64(dst[122:130], uint64(record.PrepareTimestamp.WallTime))
	binary.BigEndian.PutUint32(dst[130:134], uint32(record.PrepareTimestamp.Logical))
	binary.BigEndian.PutUint64(dst[134:142], uint64(record.CommitTimestamp.WallTime))
	binary.BigEndian.PutUint32(dst[142:146], uint32(record.CommitTimestamp.Logical))
	binary.BigEndian.PutUint64(dst[146:154], record.PagesStaged)
	binary.BigEndian.PutUint64(dst[154:162], record.PagesReleased)
	binary.BigEndian.PutUint64(dst[162:170], uint64(record.BeginWall))
}

func openReplicatedTransactionRecoveryRecord(
	src []byte,
) replicatedstate.TransactionRecoveryRecord {
	var record replicatedstate.TransactionRecoveryRecord
	copy(record.ID[:], src[0:16])
	record.Role = distributedtxn.ReplicatedRole(src[16])
	record.State = src[17]
	record.Revision = binary.BigEndian.Uint64(src[18:26])
	record.PayloadKind = distributedtxn.ReplicatedPayloadKind(src[26])
	record.PayloadCount = binary.BigEndian.Uint64(src[27:35])
	copy(record.CoordinatorGroup[:], src[35:51])
	copy(record.CoordinatorShardIncarnation[:], src[51:67])
	record.CoordinatorAllocation = binary.BigEndian.Uint64(src[67:75])
	copy(record.MutationDigest[:], src[75:107])
	record.AffectedRowsValid = src[115]&1 != 0
	record.CancellationWitness = src[115]&(1<<1) != 0
	record.Paged = src[115]&(1<<2) != 0
	record.PagesStaged = binary.BigEndian.Uint64(src[146:154])
	record.PagesReleased = binary.BigEndian.Uint64(src[154:162])
	record.BeginWall = int64(binary.BigEndian.Uint64(src[162:170]))
	if record.CancellationWitness {
		record.TargetOrdinal = uint32(binary.BigEndian.Uint64(src[107:115]))
	} else {
		record.AffectedRows = int64(binary.BigEndian.Uint64(src[107:115]))
	}
	record.CoordinatorDecision = distributedtxn.CoordinatorState(src[116])
	record.ManifestPage = binary.BigEndian.Uint32(src[117:121])
	// Byte 121 is the retired recovery pulse, reserved zero.
	record.PrepareTimestamp = hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(src[122:130])),
		Logical:  int32(binary.BigEndian.Uint32(src[130:134])),
	}
	record.CommitTimestamp = hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(src[134:142])),
		Logical:  int32(binary.BigEndian.Uint32(src[142:146])),
	}
	return record
}

func validReplicatedTransactionRecoverySummary(src []byte) bool {
	if len(src) != replicatedstate.TransactionRecoverySummaryBytes || src[115]&^byte(7) != 0 {
		return false
	}
	cancellation := src[115]&(1<<1) != 0
	paged := src[115]&(1<<2) != 0
	staged := binary.BigEndian.Uint64(src[146:154])
	released := binary.BigEndian.Uint64(src[154:162])
	if paged && cancellation || !paged && (staged != 0 || released != 0) || released > staged {
		return false
	}
	return !cancellation || src[115]&1 == 0 &&
		binary.BigEndian.Uint64(src[107:115]) <= math.MaxUint32
}

func validReplicatedTransactionReadRecords(
	kind ReplicatedTransactionReadKind,
	complete bool,
	records []replicatedstate.TransactionRecoveryRecord,
) bool {
	if !validReplicatedTransactionReadShape(kind, complete, len(records)) {
		return false
	}
	for index := range records {
		payload := records[index].Payload
		if index != 0 && len(payload) != 0 ||
			!validReplicatedTransactionRecoveryRecord(kind, records[index], payload) {
			return false
		}
		if kind == ReplicatedTransactionScanCoordinators && index != 0 &&
			bytes.Compare(records[index-1].ID[:], records[index].ID[:]) >= 0 {
			return false
		}
	}
	return true
}

func validReplicatedTransactionReadShape(
	kind ReplicatedTransactionReadKind,
	complete bool,
	count int,
) bool {
	point := kind == ReplicatedTransactionLookupCoordinator ||
		kind == ReplicatedTransactionLookupTarget ||
		kind == ReplicatedTransactionReadManifestPage
	return point && complete && count <= 1 ||
		kind == ReplicatedTransactionScanCoordinators &&
			count <= MaxReplicatedTransactionScanItems && (complete || count != 0)
}

func validReplicatedTransactionRecoveryRecord(
	kind ReplicatedTransactionReadKind,
	record replicatedstate.TransactionRecoveryRecord,
	payload []byte,
) bool {
	if record.BeginWall < 0 ||
		record.PrepareTimestamp.WallTime < 0 || record.PrepareTimestamp.Logical < 0 ||
		record.CommitTimestamp.WallTime < 0 || record.CommitTimestamp.Logical < 0 ||
		record.Role == distributedtxn.ReplicatedRoleCoordinator && !record.PrepareTimestamp.IsEmpty() ||
		!record.CommitTimestamp.IsEmpty() && record.CommitTimestamp.Less(record.PrepareTimestamp) {
		return false
	}
	if record.ID.IsZero() || record.Revision == 0 ||
		record.CoordinatorGroup == (replication.ID128{}) ||
		record.CoordinatorShardIncarnation == (replication.ID128{}) ||
		record.CoordinatorAllocation == 0 || record.MutationDigest == (distributedtxn.Digest{}) ||
		record.AffectedRows < 0 {
		return false
	}
	wantRole := distributedtxn.ReplicatedRoleCoordinator
	if kind == ReplicatedTransactionLookupTarget {
		wantRole = distributedtxn.ReplicatedRoleTarget
	}
	if record.Role != wantRole {
		return false
	}
	if record.Paged && (wantRole != distributedtxn.ReplicatedRoleTarget || record.CancellationWitness) ||
		!record.Paged && (record.PagesStaged != 0 || record.PagesReleased != 0) ||
		record.PagesReleased > record.PagesStaged {
		return false
	}
	if wantRole == distributedtxn.ReplicatedRoleCoordinator {
		state := distributedtxn.CoordinatorState(record.State)
		if record.PayloadCount == 0 || record.CancellationWitness || record.TargetOrdinal != 0 ||
			!state.CanTransitionTo(state) || !validReplicatedCoordinatorAffectedRows(state, record) ||
			(record.PayloadKind != distributedtxn.ReplicatedPayloadCoordinator &&
				record.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator &&
				record.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator) ||
			!validReplicatedCoordinatorDecision(state, record.CoordinatorDecision) {
			return false
		}
	} else {
		state := distributedtxn.TargetState(record.State)
		if record.CancellationWitness {
			if state != distributedtxn.TargetReleased || record.Revision != 1 ||
				record.PayloadCount != 0 || record.AffectedRowsValid || record.AffectedRows != 0 {
				return false
			}
		} else if record.PayloadCount == 0 || record.TargetOrdinal != 0 {
			return false
		}
		// Releasing is a paged target's own state between release pages.
		known := state.CanTransitionTo(state) ||
			record.Paged && state == distributedtxn.TargetReleasing
		if !known ||
			record.PayloadKind != distributedtxn.ReplicatedPayloadTargetStage ||
			record.CoordinatorDecision != distributedtxn.CoordinatorInvalid ||
			!validReplicatedTargetAffectedRows(state, record) {
			return false
		}
	}
	if kind != ReplicatedTransactionReadManifestPage && record.ManifestPage != 0 {
		return false
	}
	switch kind {
	case ReplicatedTransactionLookupCoordinator:
		return validReplicatedCoordinatorRecoveryPayload(record, payload)
	case ReplicatedTransactionLookupTarget,
		ReplicatedTransactionScanCoordinators:
		return len(payload) == 0
	case ReplicatedTransactionReadManifestPage:
		if record.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator || len(payload) == 0 {
			return false
		}
		meta, err := inspectTransactionManifestSegment(payload)
		return err == nil && meta.index == record.ManifestPage &&
			meta.firstTarget <= record.PayloadCount &&
			uint64(meta.targetCount) <= record.PayloadCount-meta.firstTarget
	default:
		return false
	}
}

func validReplicatedCoordinatorAffectedRows(
	state distributedtxn.CoordinatorState,
	record replicatedstate.TransactionRecoveryRecord,
) bool {
	if state != distributedtxn.CoordinatorRetired {
		return !record.AffectedRowsValid && record.AffectedRows == 0
	}
	if record.CoordinatorDecision == distributedtxn.CoordinatorCommitted {
		return record.AffectedRowsValid
	}
	return record.CoordinatorDecision == distributedtxn.CoordinatorAborted &&
		!record.AffectedRowsValid && record.AffectedRows == 0
}

func validReplicatedCoordinatorDecision(
	state distributedtxn.CoordinatorState,
	decision distributedtxn.CoordinatorState,
) bool {
	switch state {
	case distributedtxn.CoordinatorStaging:
		return decision == distributedtxn.CoordinatorInvalid
	case distributedtxn.CoordinatorCommitted:
		return decision == distributedtxn.CoordinatorCommitted
	case distributedtxn.CoordinatorAborted:
		return decision == distributedtxn.CoordinatorAborted
	case distributedtxn.CoordinatorRetired:
		return decision == distributedtxn.CoordinatorCommitted ||
			decision == distributedtxn.CoordinatorAborted
	default:
		return false
	}
}

func validReplicatedTargetAffectedRows(
	state distributedtxn.TargetState,
	record replicatedstate.TransactionRecoveryRecord,
) bool {
	switch state {
	case distributedtxn.TargetReleased:
		return record.AffectedRowsValid || record.AffectedRows == 0
	case distributedtxn.TargetReleasing:
		// An applying paged release accumulates the rows of the pages it
		// already released; the count becomes valid only when the final page
		// releases the target. An aborting release keeps zero.
		return !record.AffectedRowsValid && record.AffectedRows >= 0
	default:
		return !record.AffectedRowsValid && record.AffectedRows == 0
	}
}

func validReplicatedCoordinatorRecoveryPayload(
	record replicatedstate.TransactionRecoveryRecord,
	payload []byte,
) bool {
	if distributedtxn.CoordinatorState(record.State) == distributedtxn.CoordinatorRetired {
		return len(payload) == 0
	}
	if len(payload) == 0 {
		return false
	}
	switch record.PayloadKind {
	case distributedtxn.ReplicatedPayloadCoordinator:
		var scratch [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
		opened, err := distributedtxn.OpenCoordinatorInto(payload, scratch[:])
		return err == nil && opened.ID == record.ID &&
			uint64(len(opened.Targets)) == record.PayloadCount
	case distributedtxn.ReplicatedPayloadManifestCoordinator:
		opened, err := distributedtxn.OpenManifestCoordinator(payload)
		return err == nil && opened.ID == record.ID &&
			opened.Manifest.TargetCount == record.PayloadCount
	case distributedtxn.ReplicatedPayloadInteractiveCoordinator:
		// The VTCI carries the live lease expiry; PayloadCount is its
		// participant count.
		opened, err := distributedtxn.OpenInteractiveCoordinator(payload)
		return err == nil && opened.ID() == record.ID &&
			uint64(opened.ParticipantCount()) == record.PayloadCount
	default:
		return false
	}
}

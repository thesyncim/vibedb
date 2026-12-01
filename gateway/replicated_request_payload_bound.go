package gateway

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibejson/x/byteview"
)

// durableRequestWaveTargetBytes is the dynamic payload's target prefix: the
// resolved route's 16-byte Raft group ID (see durableDistributedProgress.command).
const durableRequestWaveTargetBytes = len(replication.ID128{})

// durableRequestPayloadBound derives a request's MaxActivePayloadBytes: the
// exact largest target||command payload any one wave of its program stages,
// over every branch (commit, abort, conflict) of the typed runner. It reads
// only the sealed logical program, so every gateway, the stream replay
// validator, and the program builder compute the same value.
//
// Each wave's command is a replication.CommandTransaction carrying one
// distributedtxn control body. Every route fence, epoch, controller epoch,
// authority witness and pin digest in either encoding is fixed width; the
// variable fields are the tenant, the target's distribution and shard (bound
// to the logical target by durableRequestRouteMatchesTarget), its intent
// scopes, its relation batches, and the manifest pages (whose layout depends
// only on distribution and shard bytes). The waves, as emitted by
// durableDistributedProgress, are:
//
//	manifest begin   coordinator: scopes, VTCM record + pages [0, 15), its batches
//	manifest append  coordinator: each further pack of up to 15 pages
//	prepare          each other target: its scopes and its batches
//	decide           coordinator: empty control
//	abort fence      each target (abort branch): empty control
//	release          each target: empty control
//	retire           coordinator: 9-byte retirement summary
//
// The envelope size is a sum of independent field terms
// (replication.TransactionEnvelopeBytes), so a coordinator command whose
// control grows by n bytes grows by exactly n bytes.
type durableRequestPayloadBound struct {
	tenant             []byte
	coordinatorOrdinal uint64
	layout             distributedtxn.ManifestLayout
	segments           uint32
	startPageBytes     int
	packPageBytes      int
	maxPackPageBytes   int
	largest            int
	// Coordinator terms: the empty-control envelope, the extra bytes of its
	// relation batches, and its intent-scope count.
	coordinatorSeen       bool
	coordinatorEmpty      int
	coordinatorBatchBytes int
	coordinatorScopes     int
}

func newDurableRequestPayloadBound(tenant []byte, coordinatorOrdinal uint32) durableRequestPayloadBound {
	return durableRequestPayloadBound{tenant: tenant, coordinatorOrdinal: uint64(coordinatorOrdinal)}
}

// observe accounts one target in program order.
func (bound *durableRequestPayloadBound) observe(ordinal uint64, target *DurableRequestLogicalTarget) error {
	closed, err := bound.layout.Append(
		byteview.Bytes(string(target.Distribution)), byteview.Bytes(string(target.Shard)),
	)
	if err != nil {
		return errors.Join(err, ErrDurableRequestBound)
	}
	bound.addPage(closed)
	emptyControl := distributedtxn.ReplicatedCommandBytes(0, 0)
	// Fence and release carry an empty control and no batches.
	empty, err := replication.TransactionEnvelopeBytes(
		bound.tenant, string(target.Distribution), string(target.Shard), emptyControl, nil,
	)
	if err != nil {
		return errors.Join(err, ErrDurableRequestBound)
	}
	bound.largest = max(bound.largest, empty)
	if ordinal == bound.coordinatorOrdinal {
		withBatches, batchErr := replication.TransactionEnvelopeBytes(
			bound.tenant, string(target.Distribution), string(target.Shard), emptyControl, target.Batches,
		)
		if batchErr != nil {
			return errors.Join(batchErr, ErrDurableRequestBound)
		}
		bound.coordinatorSeen = true
		bound.coordinatorEmpty = empty
		bound.coordinatorBatchBytes = withBatches - empty
		bound.coordinatorScopes = len(target.IntentScopes)
		return nil
	}
	prepare, err := replication.TransactionEnvelopeBytes(
		bound.tenant, string(target.Distribution), string(target.Shard),
		distributedtxn.ReplicatedCommandBytes(len(target.IntentScopes), 0), target.Batches,
	)
	if err != nil {
		return errors.Join(err, ErrDurableRequestBound)
	}
	bound.largest = max(bound.largest, prepare)
	return nil
}

// addPage assigns one closed manifest page to its command, mirroring
// durableDistributedProgress.beginManifest: pages [0, 15) ride the begin
// command and every further 15 pages form one append command.
func (bound *durableRequestPayloadBound) addPage(closed int) {
	if closed == 0 {
		return
	}
	index := bound.segments
	bound.segments++
	if index < distributedtxn.MaxManifestSegmentsPerCommand {
		bound.startPageBytes += closed
		return
	}
	bound.packPageBytes += closed
	if (index-distributedtxn.MaxManifestSegmentsPerCommand+1)%distributedtxn.MaxManifestSegmentsPerCommand == 0 {
		bound.maxPackPageBytes = max(bound.maxPackPageBytes, bound.packPageBytes)
		bound.packPageBytes = 0
	}
}

// finish returns the exact largest dynamic payload (target prefix included)
// and its chunk count. A program with a wave above replication.MaxCommandBytes
// cannot execute and fails here, before any ledger row exists.
func (bound *durableRequestPayloadBound) finish() (payloadBytes, chunks uint64, err error) {
	if !bound.coordinatorSeen {
		return 0, 0, ErrDurableRequestBound
	}
	closed, err := bound.layout.Seal()
	if err != nil {
		return 0, 0, errors.Join(err, ErrDurableRequestBound)
	}
	bound.addPage(closed)
	bound.maxPackPageBytes = max(bound.maxPackPageBytes, bound.packPageBytes)
	bound.packPageBytes = 0

	emptyControl := distributedtxn.ReplicatedCommandBytes(0, 0)
	coordinator := func(control int, batches bool) (int, error) {
		if control > distributedtxn.MaxReplicatedCommandBytes {
			return 0, errors.Join(replication.ErrEnvelopeTooLarge, ErrDurableRequestBound)
		}
		size := bound.coordinatorEmpty + control - emptyControl
		if batches {
			size += bound.coordinatorBatchBytes
		}
		if size > replication.MaxCommandBytes {
			return 0, errors.Join(replication.ErrEnvelopeTooLarge, ErrDurableRequestBound)
		}
		return size, nil
	}
	begin, err := coordinator(distributedtxn.ReplicatedCommandBytes(bound.coordinatorScopes,
		distributedtxn.ReplicatedManifestCoordinatorRecordBytes+bound.startPageBytes), true)
	if err != nil {
		return 0, 0, err
	}
	largest := max(bound.largest, begin)
	if bound.maxPackPageBytes != 0 {
		pack, packErr := coordinator(distributedtxn.ReplicatedCommandBytes(0, bound.maxPackPageBytes), false)
		if packErr != nil {
			return 0, 0, packErr
		}
		largest = max(largest, pack)
	}
	retire, err := coordinator(
		distributedtxn.ReplicatedCommandBytes(0, distributedtxn.ReplicatedRetirementSummaryBytes), false,
	)
	if err != nil {
		return 0, 0, err
	}
	largest = max(largest, retire)
	payloadBytes = uint64(durableRequestWaveTargetBytes + largest)
	chunks = (payloadBytes + requestledger.MaxPlanPageBytes - 1) / requestledger.MaxPlanPageBytes
	if payloadBytes > requestledger.MaxDynamicWavePayloadBytes || chunks > requestledger.MaxDynamicWavePayloadChunks {
		return 0, 0, ErrDurableRequestBound
	}
	return payloadBytes, chunks, nil
}

// durableRequestProgramActivePayload derives the bound for an in-memory
// program in its canonical target order.
func durableRequestProgramActivePayload(
	tenant []byte, coordinatorOrdinal uint32, targets []DurableRequestLogicalTarget,
) (payloadBytes, chunks uint64, err error) {
	bound := newDurableRequestPayloadBound(tenant, coordinatorOrdinal)
	for index := range targets {
		if err = bound.observe(uint64(index), &targets[index]); err != nil {
			return 0, 0, err
		}
	}
	return bound.finish()
}

package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// DurableRequestDynamicPayload owns the exact physical bytes for one wave.
// Target and Command alias Bytes; retaining this value therefore retains one
// bounded allocation rather than three copies.
type DurableRequestDynamicPayload struct {
	Build   requestledger.PayloadBuildRecord
	Step    requestledger.StepRef
	Bytes   []byte
	Target  []byte
	Command []byte
}

// DurableRequestDynamicPayloadStore stages and reopens the exact physical
// bytes named by a dynamic StepRef. It deliberately has no route resolver:
// once a build exists, a retry must reopen its authenticated chunks instead of
// rebuilding a command from possibly newer topology.
type DurableRequestDynamicPayloadStore struct {
	ledger DurableRequestLedger
}

func NewDurableRequestDynamicPayloadStore(
	ledger DurableRequestLedger,
) (*DurableRequestDynamicPayloadStore, error) {
	if ledger == nil {
		return nil, ErrDurableRequest
	}
	return &DurableRequestDynamicPayloadStore{ledger: ledger}, nil
}

// ExistingCommandEpoch reads only the bounded, authenticated build header.
// It remains available even when a crash followed Begin before any chunk was
// stored. Zero means no winner yet; a nonzero epoch is immutable, including
// across later controller takeovers. Stage still verifies the exact full root.
func (store *DurableRequestDynamicPayloadStore) ExistingCommandEpoch(
	ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey, ordinal uint64,
) (uint64, error) {
	epoch, _, err := store.ObserveCommandEpoch(ctx, home, key, ordinal, nil)
	return epoch, err
}

// DurableRequestPayloadObservation is the head and payload-build rows one
// wave admission read. Staging the same wave reuses them instead of reading
// them again: every staging CAS still names its expected revision, so a row
// that moved in between refuses the CAS rather than being overwritten.
type DurableRequestPayloadObservation struct {
	Ordinal uint64
	Head    DurableRequestLifecycleRow
	Build   DurableRequestLifecycleRow
}

// ObserveCommandEpoch is ExistingCommandEpoch that also returns the rows it
// read, for the same wave's staging. A prior observation of this ordinal,
// carried from the previous wave's verified cleanup, stands in for both
// reads: that cleanup deleted the build row and its CAS reply named the head.
func (store *DurableRequestDynamicPayloadStore) ObserveCommandEpoch(
	ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey, ordinal uint64,
	prior *DurableRequestPayloadObservation,
) (uint64, *DurableRequestPayloadObservation, error) {
	if store == nil || store.ledger == nil || ctx == nil || !key.Valid() {
		return 0, nil, ErrDurableRequest
	}
	if prior != nil && prior.Ordinal == ordinal && prior.Head.Found &&
		prior.Head.Head.NextStepOrdinal == ordinal && !prior.Build.Found {
		return 0, prior, nil
	}
	head, err := store.readHead(ctx, home, key)
	if err != nil {
		return 0, nil, err
	}
	if head.Head.NextStepOrdinal != ordinal {
		return 0, nil, ErrDurableRequestConflict
	}
	row, err := store.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadPayloadBuild, MinimumApplied: head.Applied,
	})
	if err != nil {
		return 0, nil, err
	}
	observation := &DurableRequestPayloadObservation{Ordinal: ordinal, Head: head, Build: row}
	if !row.Found {
		return 0, observation, nil
	}
	build := row.PayloadBuild
	if row.Kind != replicatedstate.RequestLedgerReadPayloadBuild || build.CommandEpoch == 0 ||
		!durableRequestDynamicBuildMatches(build, head.Head, build.ContentRoot, build.TotalBytes) {
		return 0, nil, ErrDurableRequestConflict
	}
	var storage [requestledger.PayloadBuildRecordBytes]byte
	if _, err := requestledger.AppendPayloadBuild(storage[:0], build); err != nil {
		return 0, nil, errors.Join(err, ErrDurableRequestConflict)
	}
	return build.CommandEpoch, observation, nil
}

// Stage seals target||command under the expected head wave. Repeated calls with
// the same bytes resume the winning build; different bytes lose deterministically.
func (store *DurableRequestDynamicPayloadStore) Stage(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	ordinal uint64,
	target []byte,
	command []byte,
	commandEpoch uint64,
) (DurableRequestDynamicPayload, error) {
	return store.StageObserved(ctx, home, key, ordinal, target, command, commandEpoch, nil)
}

// stageSinglePayload begins, stages and seals a fresh one-chunk payload in
// one fused proposal that leaves exactly the records the three separate
// proposals would. fused is false, and nothing was proposed, when the payload
// needs more than one chunk or does not fit one command.
func (store *DurableRequestDynamicPayloadStore) stageSinglePayload(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	build requestledger.PayloadBuildRecord,
	exact []byte,
) (requestledger.PayloadBuildRecord, bool, error) {
	if build.ChunkCount != 1 {
		return requestledger.PayloadBuildRecord{}, false, nil
	}
	chunk, err := requestledger.NewPayloadChunk(build, exact)
	if err != nil {
		return requestledger.PayloadBuildRecord{}, true, errors.Join(err, ErrDurableRequestConflict)
	}
	if _, err = requestledger.AppendSinglePayload(nil, build, chunk); errors.Is(err, requestledger.ErrTooLarge) {
		return requestledger.PayloadBuildRecord{}, false, nil
	} else if err != nil {
		return requestledger.PayloadBuildRecord{}, true, errors.Join(err, ErrDurableRequestConflict)
	}
	staged, err := requestledger.AdvancePayloadBuild(build, chunk, build.Revision+1)
	if err != nil {
		return requestledger.PayloadBuildRecord{}, true, errors.Join(err, ErrDurableRequestConflict)
	}
	sealed, err := requestledger.SealPayloadBuild(staged, staged.Revision+1)
	if err != nil {
		return requestledger.PayloadBuildRecord{}, true, errors.Join(err, ErrDurableRequestConflict)
	}
	result, err := store.ledger.ApplyCAS(ctx, home, key, DurableRequestLifecycleCAS{
		Operation:        requestledger.OperationStageSinglePayload,
		ExpectedRevision: 0, Revision: sealed.Revision,
		PayloadBuild: build, PayloadChunk: chunk,
	})
	if err != nil {
		return requestledger.PayloadBuildRecord{}, true, err
	}
	if result.Ledger.ResultCode != replicatedstate.ResultApplied {
		return requestledger.PayloadBuildRecord{}, true, durableRequestLedgerRefusal(result.Ledger.ResultCode)
	}
	return sealed, true, nil
}

// StageObserved is Stage that starts from the head and build rows the same
// wave's admission already read, when observation names this wave.
func (store *DurableRequestDynamicPayloadStore) StageObserved(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	ordinal uint64,
	target []byte,
	command []byte,
	commandEpoch uint64,
	observation *DurableRequestPayloadObservation,
) (DurableRequestDynamicPayload, error) {
	if store == nil || store.ledger == nil || ctx == nil || !key.Valid() ||
		len(target) == 0 || len(target) > requestledger.MaxTargetBytes ||
		len(command) == 0 || len(command) > replication.MaxCommandBytes || commandEpoch == 0 ||
		uint64(len(target)) > requestledger.MaxDynamicWavePayloadBytes-uint64(len(command)) {
		return DurableRequestDynamicPayload{}, ErrDurableRequest
	}
	exact := make([]byte, len(target)+len(command))
	copy(exact, target)
	copy(exact[len(target):], command)
	root, err := durableRequestDynamicPayloadRoot(key, exact)
	if err != nil {
		return DurableRequestDynamicPayload{}, err
	}

	var headRow, buildRow DurableRequestLifecycleRow
	if observation != nil && observation.Ordinal == ordinal && observation.Head.Head.NextStepOrdinal == ordinal {
		headRow, buildRow = observation.Head, observation.Build
	} else {
		headRow, err = store.readHead(ctx, home, key)
		if err != nil {
			return DurableRequestDynamicPayload{}, err
		}
		if headRow.Head.NextStepOrdinal != ordinal {
			return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
		}
		buildRow, err = store.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
			Key: key, Kind: replicatedstate.RequestLedgerReadPayloadBuild,
			MinimumApplied: headRow.Applied,
		})
		if err != nil {
			return DurableRequestDynamicPayload{}, err
		}
	}
	head := headRow.Head
	var build requestledger.PayloadBuildRecord
	if buildRow.Found {
		if buildRow.Kind != replicatedstate.RequestLedgerReadPayloadBuild {
			return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
		}
		build = buildRow.PayloadBuild
	} else {
		// The head's sealed reservation is derived from this program's own
		// largest wave; exceeding it is named rather than reported as the
		// identity conflict NewPayloadBuild and apply would otherwise return.
		if uint64(len(exact)) > head.MaxActivePayloadBytes ||
			(uint64(len(exact))+requestledger.MaxPlanPageBytes-1)/requestledger.MaxPlanPageBytes > head.MaxActivePayloadChunks {
			return DurableRequestDynamicPayload{}, fmt.Errorf("%w: wave %d payload %d bytes, reserved %d",
				ErrDurableRequestPayloadOverReservation, ordinal, len(exact), head.MaxActivePayloadBytes)
		}
		build, err = requestledger.NewPayloadBuild(
			head, root, uint64(len(exact)),
			(uint64(len(exact))+requestledger.MaxPlanPageBytes-1)/requestledger.MaxPlanPageBytes,
			commandEpoch,
		)
		if err != nil {
			return DurableRequestDynamicPayload{}, errors.Join(err, ErrDurableRequestConflict)
		}
		if sealed, fused, fusedErr := store.stageSinglePayload(ctx, home, key, build, exact); fused || fusedErr != nil {
			if fusedErr != nil {
				return DurableRequestDynamicPayload{}, fusedErr
			}
			return durableRequestDynamicPayload(sealed, exact, uint64(len(target)))
		}
		result, applyErr := store.ledger.ApplyCAS(ctx, home, key, DurableRequestLifecycleCAS{
			Operation: requestledger.OperationBeginPayloadBuild,
			// The build row has its own revision domain, beginning at absent->1.
			// Its authenticated head identity, wave and continuation remain bound
			// inside PayloadBuild; the head's revision is not a build revision.
			ExpectedRevision: 0, Revision: build.Revision,
			PayloadBuild: build,
		})
		if applyErr != nil {
			return DurableRequestDynamicPayload{}, applyErr
		}
		if result.Ledger.ResultCode != replicatedstate.ResultApplied {
			return DurableRequestDynamicPayload{}, durableRequestLedgerRefusal(result.Ledger.ResultCode)
		}
	}
	if build.CommandEpoch != commandEpoch || !durableRequestDynamicBuildMatches(build, head, root, uint64(len(exact))) {
		return DurableRequestDynamicPayload{}, ErrDurableRequestPayloadMismatch
	}

	for build.Phase == requestledger.PayloadBuildStaging && build.NextChunkOrdinal < build.ChunkCount {
		offset := build.StagedBytes
		end := min(offset+requestledger.MaxPlanPageBytes, uint64(len(exact)))
		chunk, chunkErr := requestledger.NewPayloadChunk(build, exact[offset:end])
		if chunkErr != nil {
			return DurableRequestDynamicPayload{}, errors.Join(chunkErr, ErrDurableRequestConflict)
		}
		next, advanceErr := requestledger.AdvancePayloadBuild(build, chunk, build.Revision+1)
		if advanceErr != nil {
			return DurableRequestDynamicPayload{}, errors.Join(advanceErr, ErrDurableRequestConflict)
		}
		result, applyErr := store.ledger.ApplyCAS(ctx, home, key, DurableRequestLifecycleCAS{
			Operation:        requestledger.OperationStagePayloadChunk,
			ExpectedRevision: build.Revision, Revision: next.Revision,
			Head: head, PayloadChunk: chunk,
		})
		if applyErr != nil {
			return DurableRequestDynamicPayload{}, applyErr
		}
		if result.Ledger.ResultCode != replicatedstate.ResultApplied {
			return DurableRequestDynamicPayload{}, durableRequestLedgerRefusal(result.Ledger.ResultCode)
		}
		build = next
	}
	if build.Phase == requestledger.PayloadBuildStaging {
		sealed, sealErr := requestledger.SealPayloadBuild(build, build.Revision+1)
		if sealErr != nil {
			return DurableRequestDynamicPayload{}, errors.Join(sealErr, ErrDurableRequestConflict)
		}
		result, applyErr := store.ledger.ApplyCAS(ctx, home, key, DurableRequestLifecycleCAS{
			Operation:        requestledger.OperationSealPayload,
			ExpectedRevision: build.Revision, Revision: sealed.Revision,
			PayloadBuild: sealed,
		})
		if applyErr != nil {
			return DurableRequestDynamicPayload{}, applyErr
		}
		if result.Ledger.ResultCode != replicatedstate.ResultApplied {
			return DurableRequestDynamicPayload{}, durableRequestLedgerRefusal(result.Ledger.ResultCode)
		}
		build = sealed
	}
	return durableRequestDynamicPayload(build, exact, uint64(len(target)))
}

// Open reassembles one sealed build from authenticated chunks. The caller
// supplies the persisted build-digest and StepRef witnesses, never
// reconstructed routing bytes.
func (store *DurableRequestDynamicPayloadStore) Open(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	buildDigest requestledger.Digest,
	step requestledger.StepRef,
	minimumApplied uint64,
) (DurableRequestDynamicPayload, error) {
	if store == nil || store.ledger == nil || ctx == nil || !key.Valid() ||
		minimumApplied == 0 || buildDigest == (requestledger.Digest{}) ||
		step.TargetSource != requestledger.PayloadSourceDynamic ||
		step.CommandSource != requestledger.PayloadSourceDynamic ||
		step.TargetOffset != 0 || step.CommandOffset != step.TargetLength {
		return DurableRequestDynamicPayload{}, ErrDurableRequest
	}
	buildRow, err := store.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadPayloadBuild,
		MinimumApplied: minimumApplied,
	})
	if err != nil {
		return DurableRequestDynamicPayload{}, err
	}
	if !buildRow.Found || buildRow.Kind != replicatedstate.RequestLedgerReadPayloadBuild ||
		buildRow.PayloadBuild.BuildDigest != buildDigest {
		return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
	}
	build := buildRow.PayloadBuild
	if build.Phase != requestledger.PayloadBuildSealed ||
		build.TotalBytes > requestledger.MaxDynamicWavePayloadBytes ||
		step.CommandOffset > build.TotalBytes ||
		step.CommandLength > build.TotalBytes-step.CommandOffset ||
		step.CommandOffset+step.CommandLength != build.TotalBytes {
		return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
	}
	keyDigest, err := requestledger.KeyDigest(key)
	if err != nil || keyDigest != build.KeyDigest {
		return DurableRequestDynamicPayload{}, errors.Join(err, ErrDurableRequestConflict)
	}
	exact, err := store.openPayloadBytes(ctx, home, key, build, minimumApplied)
	if err != nil {
		return DurableRequestDynamicPayload{}, err
	}
	return durableRequestDynamicPayloadWithStep(build, step, exact)
}

// OpenAdvanced reopens, without staging writes, the payload retained until an
// advanced wave's physical route has been released. The head cleanup witness
// and continuation bind the old build even though the head ordinal moved on.
func (store *DurableRequestDynamicPayloadStore) OpenAdvanced(
	ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey,
	head requestledger.HeadRecord, route requestledger.RoutePinRecord,
	continuation requestledger.ContinuationRecord, targetLength, minimumApplied uint64,
) (DurableRequestDynamicPayload, error) {
	if store == nil || store.ledger == nil || ctx == nil || !key.Valid() || minimumApplied == 0 ||
		targetLength == 0 || targetLength > requestledger.MaxTargetBytes ||
		head.CleanupBuildDigest == (requestledger.Digest{}) || head.CleanupNextChunk != 0 ||
		route.WaveOrdinal == math.MaxUint64 || route.WaveOrdinal+1 != head.NextStepOrdinal ||
		route.KeyDigest != head.KeyDigest || route.RequestDigest != head.RequestDigest || route.PlanRoot != head.PlanRoot ||
		continuation.KeyDigest != head.KeyDigest || continuation.RequestDigest != head.RequestDigest ||
		continuation.PlanRoot != head.PlanRoot || continuation.ContinuationDigest != head.ContinuationDigest ||
		continuation.WaveRevision != head.ContinuationRevision ||
		continuation.SettledOrdinal != route.WaveOrdinal || continuation.RoutePinDigest != route.AcquiredEvidenceDigest ||
		continuation.PriorContinuationDigest != route.PriorContinuationDigest {
		return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
	}
	keyDigest, err := requestledger.KeyDigest(key)
	if err != nil || keyDigest != head.KeyDigest {
		return DurableRequestDynamicPayload{}, errors.Join(err, ErrDurableRequestConflict)
	}
	row, err := store.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadPayloadBuild, MinimumApplied: minimumApplied,
	})
	if err != nil {
		return DurableRequestDynamicPayload{}, err
	}
	build := row.PayloadBuild
	if !row.Found || row.Kind != replicatedstate.RequestLedgerReadPayloadBuild ||
		build.Phase != requestledger.PayloadBuildSealed || build.BuildDigest != head.CleanupBuildDigest ||
		build.KeyDigest != head.KeyDigest || build.RequestDigest != head.RequestDigest || build.PlanRoot != head.PlanRoot ||
		build.PriorContinuationDigest != route.PriorContinuationDigest || build.WaveOrdinal != route.WaveOrdinal ||
		build.TotalBytes != head.CleanupTotalDataBytes || build.ChunkCount != head.CleanupChunkCount ||
		build.TotalBytes > requestledger.MaxDynamicWavePayloadBytes || targetLength >= build.TotalBytes {
		return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
	}
	exact, err := store.openPayloadBytes(ctx, home, key, build, minimumApplied)
	if err != nil {
		return DurableRequestDynamicPayload{}, err
	}
	return durableRequestDynamicPayload(build, exact, targetLength)
}

func (store *DurableRequestDynamicPayloadStore) openPayloadBytes(
	ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey,
	build requestledger.PayloadBuildRecord, minimumApplied uint64,
) ([]byte, error) {
	exact := make([]byte, 0, build.TotalBytes)
	var previous requestledger.Digest
	for ordinal := uint64(0); ordinal < build.ChunkCount; ordinal++ {
		row, readErr := store.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
			Key: key, Kind: replicatedstate.RequestLedgerReadPayloadChunk,
			Ordinal: ordinal, ContentRoot: build.ContentRoot,
			MinimumApplied: minimumApplied,
		})
		if readErr != nil {
			return nil, readErr
		}
		chunk := row.PayloadChunk
		if !row.Found || row.Kind != replicatedstate.RequestLedgerReadPayloadChunk ||
			chunk.KeyDigest != build.KeyDigest || chunk.PlanRoot != build.PlanRoot ||
			chunk.BuildDigest != build.BuildDigest || chunk.ContentRoot != build.ContentRoot ||
			chunk.Ordinal != ordinal || chunk.Count != build.ChunkCount ||
			chunk.TotalBytes != build.TotalBytes || chunk.PreviousChain != previous ||
			chunk.Offset != uint64(len(exact)) || uint64(len(chunk.Data)) > build.TotalBytes-uint64(len(exact)) {
			return nil, ErrDurableRequestConflict
		}
		exact = append(exact, chunk.Data...)
		previous = chunk.Chain
	}
	if uint64(len(exact)) != build.TotalBytes || previous != build.ContentRoot {
		return nil, ErrDurableRequestConflict
	}
	return exact, nil
}

// Cleanup retires an advanced wave's dynamic chunks in bounded replicated
// batches. It is safe to call after every restart and is a no-op when no
// cleanup remains.
func (store *DurableRequestDynamicPayloadStore) Cleanup(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
) (uint64, error) {
	if store == nil || store.ledger == nil || ctx == nil || !key.Valid() {
		return 0, ErrDurableRequest
	}
	final, _, err := store.CleanupFrom(ctx, home, key, DurableRequestLifecycleRow{})
	return final.Head.Revision, err
}

// CleanupFrom is Cleanup starting from a head row the caller already holds
// verified (Found false reads it). It returns the final head and whether this
// call deleted the payload build row. Each applied chunk's head is derived by
// the same transition the replicas ran and checked against the CAS reply's
// state digest, so the loop reads the head only when that check fails.
func (store *DurableRequestDynamicPayloadStore) CleanupFrom(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	start DurableRequestLifecycleRow,
) (DurableRequestLifecycleRow, bool, error) {
	if store == nil || store.ledger == nil || ctx == nil || !key.Valid() {
		return DurableRequestLifecycleRow{}, false, ErrDurableRequest
	}
	headRow, buildDeleted := start, false
	for {
		if !headRow.Found {
			var err error
			headRow, err = store.readHead(ctx, home, key)
			if err != nil {
				return DurableRequestLifecycleRow{}, false, err
			}
		}
		head := headRow.Head
		if head.CleanupBuildDigest == (requestledger.Digest{}) {
			return headRow, buildDeleted, nil
		}
		request, requestErr := requestledger.NewPayloadCleanupRequest(
			head, requestledger.MaxAckGCDeleteRows, math.MaxUint32,
		)
		if requestErr != nil {
			return DurableRequestLifecycleRow{}, false, errors.Join(requestErr, ErrDurableRequestConflict)
		}
		chunk, planErr := requestledger.PlanPayloadCleanup(head, request)
		if planErr != nil {
			return DurableRequestLifecycleRow{}, false, errors.Join(planErr, ErrDurableRequestConflict)
		}
		result, applyErr := store.ledger.ApplyCAS(ctx, home, key, DurableRequestLifecycleCAS{
			Operation:        requestledger.OperationCleanupPayload,
			ExpectedRevision: head.Revision, Revision: head.Revision + 1,
			Head: head, PayloadCleanup: request,
		})
		if applyErr != nil {
			return DurableRequestLifecycleRow{}, false, applyErr
		}
		if result.Ledger.ResultCode != replicatedstate.ResultApplied {
			return DurableRequestLifecycleRow{}, false, durableRequestLedgerRefusal(result.Ledger.ResultCode)
		}
		next, advanceErr := requestledger.AdvancePayloadCleanup(
			head, request, chunk, head.Revision+1,
		)
		if advanceErr != nil {
			return DurableRequestLifecycleRow{}, false, errors.Join(advanceErr, ErrDurableRequestConflict)
		}
		buildDeleted = buildDeleted || chunk.Final
		var verified bool
		headRow, verified = durableRequestVerifiedHead(result, next)
		if !verified {
			headRow = DurableRequestLifecycleRow{}
		}
	}
}

func (store *DurableRequestDynamicPayloadStore) readHead(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
) (DurableRequestLifecycleRow, error) {
	row, err := store.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadHead, MinimumApplied: 1,
	})
	if err != nil || !row.Found || row.Kind != replicatedstate.RequestLedgerReadHead {
		return DurableRequestLifecycleRow{}, errors.Join(err, ErrDurableRequestConflict)
	}
	return row, nil
}

func durableRequestDynamicPayloadRoot(
	key requestledger.RequestKey,
	exact []byte,
) (requestledger.Digest, error) {
	keyDigest, err := requestledger.KeyDigest(key)
	if err != nil {
		return requestledger.Digest{}, errors.Join(err, ErrDurableRequest)
	}
	accumulator, err := requestledger.NewPayloadRootAccumulator(keyDigest, uint64(len(exact)))
	if err != nil {
		return requestledger.Digest{}, errors.Join(err, ErrDurableRequest)
	}
	for offset := 0; offset < len(exact); offset += requestledger.MaxPlanPageBytes {
		end := min(offset+requestledger.MaxPlanPageBytes, len(exact))
		if err = accumulator.Append(exact[offset:end]); err != nil {
			return requestledger.Digest{}, errors.Join(err, ErrDurableRequest)
		}
	}
	root, err := accumulator.Root()
	return root, err
}

func durableRequestDynamicBuildMatches(
	build requestledger.PayloadBuildRecord,
	head requestledger.HeadRecord,
	root requestledger.Digest,
	total uint64,
) bool {
	return build.KeyDigest == head.KeyDigest && build.RequestDigest == head.RequestDigest &&
		build.PlanRoot == head.PlanRoot &&
		build.PriorContinuationDigest == head.ContinuationDigest &&
		build.WaveOrdinal == head.NextStepOrdinal && build.ContentRoot == root &&
		build.TotalBytes == total &&
		build.ChunkCount == (total+requestledger.MaxPlanPageBytes-1)/requestledger.MaxPlanPageBytes
}

func durableRequestDynamicPayload(
	build requestledger.PayloadBuildRecord,
	exact []byte,
	targetLength uint64,
) (DurableRequestDynamicPayload, error) {
	step := requestledger.StepRef{
		TargetSource: requestledger.PayloadSourceDynamic, CommandSource: requestledger.PayloadSourceDynamic,
		TargetOffset: 0, TargetLength: targetLength,
		CommandOffset: targetLength, CommandLength: uint64(len(exact)) - targetLength,
		TargetDigest:  requestledger.Digest(sha256.Sum256(exact[:targetLength])),
		CommandDigest: requestledger.Digest(sha256.Sum256(exact[targetLength:])),
	}
	return durableRequestDynamicPayloadWithStep(build, step, exact)
}

func durableRequestDynamicPayloadWithStep(
	build requestledger.PayloadBuildRecord,
	step requestledger.StepRef,
	exact []byte,
) (DurableRequestDynamicPayload, error) {
	if build.Phase != requestledger.PayloadBuildSealed ||
		step.TargetOffset > uint64(len(exact)) || step.TargetLength > uint64(len(exact))-step.TargetOffset ||
		step.CommandOffset > uint64(len(exact)) || step.CommandLength > uint64(len(exact))-step.CommandOffset {
		return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
	}
	target := exact[step.TargetOffset : step.TargetOffset+step.TargetLength]
	command := exact[step.CommandOffset : step.CommandOffset+step.CommandLength]
	if requestledger.Digest(sha256.Sum256(target)) != step.TargetDigest ||
		requestledger.Digest(sha256.Sum256(command)) != step.CommandDigest {
		return DurableRequestDynamicPayload{}, ErrDurableRequestConflict
	}
	return DurableRequestDynamicPayload{
		Build: build, Step: step, Bytes: exact,
		Target: target, Command: command,
	}, nil
}

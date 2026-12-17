package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

var errDynamicPayloadFault = errors.New("dynamic payload fault")

type dynamicPayloadLedger struct {
	head   requestledger.HeadRecord
	build  requestledger.PayloadBuildRecord
	chunks map[uint64]requestledger.PayloadChunkRecord
	fault  requestledger.Operation
}

func (ledger *dynamicPayloadLedger) ApplyCAS(
	_ context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	cas DurableRequestLifecycleCAS,
) (DurableRequestLifecycleCASResult, error) {
	// Exercise the production command grammar before applying the fake's
	// deterministic rows. Otherwise its independent build revision can silently
	// accept a head revision that real RF3 encoding rejects before submission.
	keyDigest, err := requestledger.KeyDigest(key)
	if err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	command, err := durableRequestLifecycleCommand(keyDigest, cas)
	if err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	command.Home, command.ExpectedRangeIdentity = home.Point, requestledger.Digest(home.Identity)
	raw, err := requestledger.AppendCommand(nil, command)
	if err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	if _, err = requestledger.OpenCommandInto(raw, nil); err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	switch cas.Operation {
	case requestledger.OperationBeginPayloadBuild:
		if ledger.build != (requestledger.PayloadBuildRecord{}) {
			if ledger.build.BuildDigest != cas.PayloadBuild.BuildDigest {
				return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
			}
		} else {
			ledger.build = cas.PayloadBuild
		}
	case requestledger.OperationStagePayloadChunk:
		if cas.ExpectedRevision != ledger.build.Revision ||
			cas.PayloadChunk.Ordinal != ledger.build.NextChunkOrdinal {
			return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
		}
		var next requestledger.PayloadBuildRecord
		next, err = requestledger.AdvancePayloadBuild(
			ledger.build, cas.PayloadChunk, cas.Revision,
		)
		if err == nil {
			chunk := cas.PayloadChunk
			chunk.Data = bytes.Clone(chunk.Data)
			ledger.chunks[chunk.Ordinal] = chunk
			ledger.build = next
		}
	case requestledger.OperationSealPayload:
		if cas.ExpectedRevision != ledger.build.Revision {
			return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
		}
		var next requestledger.PayloadBuildRecord
		next, err = requestledger.SealPayloadBuild(ledger.build, cas.Revision)
		if err == nil && next != cas.PayloadBuild {
			err = ErrDurableRequestConflict
		}
		if err == nil {
			ledger.build = next
		}
	case requestledger.OperationStageSinglePayload:
		// The fused begin, stage and seal of a one-chunk payload.
		if ledger.build != (requestledger.PayloadBuildRecord{}) {
			if ledger.build.BuildDigest != cas.PayloadBuild.BuildDigest {
				return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
			}
			break
		}
		var staged, sealed requestledger.PayloadBuildRecord
		staged, err = requestledger.AdvancePayloadBuild(cas.PayloadBuild, cas.PayloadChunk, 2)
		if err == nil {
			sealed, err = requestledger.SealPayloadBuild(staged, 3)
		}
		if err == nil {
			chunk := cas.PayloadChunk
			chunk.Data = bytes.Clone(chunk.Data)
			ledger.chunks[chunk.Ordinal] = chunk
			ledger.build = sealed
		}
	case requestledger.OperationCleanupPayload:
		if cas.ExpectedRevision != ledger.head.Revision {
			return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
		}
		var chunk requestledger.PayloadCleanupChunk
		chunk, err = requestledger.PlanPayloadCleanup(ledger.head, cas.PayloadCleanup)
		if err == nil {
			for ordinal := chunk.FirstOrdinal; ordinal < chunk.FirstOrdinal+chunk.ChunkCount; ordinal++ {
				delete(ledger.chunks, ordinal)
			}
			ledger.head, err = requestledger.AdvancePayloadCleanup(
				ledger.head, cas.PayloadCleanup, chunk, cas.Revision,
			)
			if chunk.Final {
				ledger.build = requestledger.PayloadBuildRecord{}
			}
		}
	default:
		err = fmt.Errorf("unexpected operation %d", cas.Operation)
	}
	if err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	result := DurableRequestLifecycleCASResult{
		Ledger: replicatedstate.RequestLedgerCompletionResult{
			ResultCode: replicatedstate.ResultApplied,
		},
		Applied: max(ledger.head.Revision, ledger.build.Revision),
	}
	if ledger.fault == cas.Operation {
		ledger.fault = requestledger.OperationInvalid
		return DurableRequestLifecycleCASResult{}, errDynamicPayloadFault
	}
	return result, nil
}

func (ledger *dynamicPayloadLedger) ReadRow(
	_ context.Context,
	_ DurableRequestLedgerHome,
	read DurableRequestLifecycleRead,
) (DurableRequestLifecycleRow, error) {
	applied := max(uint64(1), max(ledger.head.Revision, ledger.build.Revision))
	switch read.Kind {
	case replicatedstate.RequestLedgerReadHead:
		return DurableRequestLifecycleRow{
			Applied: applied, Found: true, Kind: read.Kind, Head: ledger.head,
		}, nil
	case replicatedstate.RequestLedgerReadPayloadBuild:
		return DurableRequestLifecycleRow{
			Applied: applied, Found: ledger.build != (requestledger.PayloadBuildRecord{}),
			Kind: read.Kind, PayloadBuild: ledger.build,
		}, nil
	case replicatedstate.RequestLedgerReadPayloadChunk:
		chunk, found := ledger.chunks[read.Ordinal]
		if found && chunk.ContentRoot != read.ContentRoot {
			found = false
		}
		return DurableRequestLifecycleRow{
			Applied: applied, Found: found, Kind: read.Kind, PayloadChunk: chunk,
		}, nil
	default:
		return DurableRequestLifecycleRow{}, ErrDurableRequestConflict
	}
}

func newDynamicPayloadFixture(t testing.TB) (
	*DurableRequestDynamicPayloadStore,
	*dynamicPayloadLedger,
	DurableRequestLedgerHome,
	requestledger.RequestKey,
	[]byte,
	[]byte,
) {
	t.Helper()
	wave, head, _ := lifecycleRunnerFixture(t)
	ledger := &dynamicPayloadLedger{
		head: head, chunks: make(map[uint64]requestledger.PayloadChunkRecord),
	}
	store, err := NewDurableRequestDynamicPayloadStore(ledger)
	if err != nil {
		t.Fatal(err)
	}
	target := bytes.Repeat([]byte{0x71}, 64)
	command := bytes.Repeat([]byte{0x42}, requestledger.MaxPlanPageBytes+31)
	return store, ledger, wave.Home, wave.Key, target, command
}

func TestDurableRequestDynamicPayloadResumesEveryStageBoundary(t *testing.T) {
	for _, operation := range []requestledger.Operation{
		requestledger.OperationBeginPayloadBuild,
		requestledger.OperationStagePayloadChunk,
		requestledger.OperationSealPayload,
	} {
		t.Run(fmt.Sprintf("operation_%d", operation), func(t *testing.T) {
			store, ledger, home, key, target, command := newDynamicPayloadFixture(t)
			ledger.fault = operation
			if _, err := store.Stage(context.Background(), home, key, ledger.head.NextStepOrdinal, target, command, 1); !errors.Is(err, errDynamicPayloadFault) {
				t.Fatalf("first stage err=%v", err)
			}
			payload, err := store.Stage(context.Background(), home, key, ledger.head.NextStepOrdinal, target, command, 1)
			if err != nil {
				t.Fatal(err)
			}
			if payload.Build.Phase != requestledger.PayloadBuildSealed ||
				!bytes.Equal(payload.Target, target) || !bytes.Equal(payload.Command, command) ||
				len(ledger.chunks) != 2 {
				t.Fatal("resumed payload differs from exact staged bytes")
			}
		})
	}
}

func TestDurableRequestDynamicPayloadFreezesEpochBeforeFirstChunk(t *testing.T) {
	store, ledger, home, key, target, command := newDynamicPayloadFixture(t)
	ledger.fault = requestledger.OperationBeginPayloadBuild
	if _, err := store.Stage(t.Context(), home, key, 0, target, command, 1); !errors.Is(err, errDynamicPayloadFault) {
		t.Fatal("missing after-Begin crash cut", err)
	}
	if len(ledger.chunks) != 0 || ledger.build.CommandEpoch != 1 {
		t.Fatal("Begin did not retain command epoch before chunks")
	}
	original, err := requestledger.AppendPayloadBuild(nil, ledger.build)
	if err != nil {
		t.Fatal(err)
	}
	for _, takeover := range []uint64{2, 3} {
		// Reconstruct from the persisted canonical header, with no local epoch
		// cache and no chunk from which to extract a transaction command.
		ledger.build, err = requestledger.OpenPayloadBuild(original)
		if err != nil {
			t.Fatal(err)
		}
		store, err = NewDurableRequestDynamicPayloadStore(ledger)
		if err != nil {
			t.Fatal(err)
		}
		epoch, err := store.ExistingCommandEpoch(t.Context(), home, key, 0)
		if err != nil || epoch != 1 || epoch >= takeover {
			t.Fatal("lost prior epoch", epoch, err)
		}
		_, err = store.Stage(t.Context(), home, key, 0, target, command, takeover)
		requireDurableRequestStall(t, err, DurableRequestStallPayloadMismatch)
		if len(ledger.chunks) != 0 {
			t.Fatal("conflicting epoch wrote chunks")
		}
	}
	payload, err := store.Stage(t.Context(), home, key, 0, target, command, 1)
	if err != nil || payload.Build.CommandEpoch != 1 || !bytes.Equal(payload.Command, command) {
		t.Fatal("exact old command failed recovery", err)
	}
}

func TestDurableRequestDynamicPayloadRejectsDelayedWaveBeforeWrites(t *testing.T) {
	store, ledger, home, key, target, command := newDynamicPayloadFixture(t)
	ordinal := ledger.head.NextStepOrdinal
	ledger.head.NextStepOrdinal++
	before := ledger.head
	if _, err := store.Stage(t.Context(), home, key, ordinal, target, command, 1); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("delayed wave accepted: %v", err)
	}
	if !reflect.DeepEqual(ledger.head, before) || ledger.build != (requestledger.PayloadBuildRecord{}) || len(ledger.chunks) != 0 {
		t.Fatal("delayed wave changed ledger state")
	}
}

func TestDurableRequestDynamicPayloadStartsIndependentBuildRevision(t *testing.T) {
	for _, revision := range []uint64{1, 37} {
		t.Run(fmt.Sprintf("head_revision_%d", revision), func(t *testing.T) {
			store, ledger, home, key, target, command := newDynamicPayloadFixture(t)
			ledger.head.Revision = revision
			before := ledger.head
			beforeRaw, err := requestledger.AppendHead(nil, before)
			if err != nil {
				t.Fatal(err)
			}
			payload, err := store.Stage(t.Context(), home, key, ledger.head.NextStepOrdinal, target, command, 1)
			if err != nil {
				t.Fatalf("new build encoded against head revision instead of absent build: %v", err)
			}
			afterRaw, err := requestledger.AppendHead(nil, ledger.head)
			if err != nil || !bytes.Equal(afterRaw, beforeRaw) || payload.Build.PriorContinuationDigest != before.ContinuationDigest ||
				payload.Build.WaveOrdinal != before.NextStepOrdinal || payload.Build.KeyDigest != before.KeyDigest ||
				payload.Build.RequestDigest != before.RequestDigest || payload.Build.PlanRoot != before.PlanRoot {
				t.Fatal("independent build revision changed its sealed head binding")
			}
			retry, err := store.Stage(t.Context(), home, key, ledger.head.NextStepOrdinal, target, command, 1)
			if err != nil || retry.Build != payload.Build || !bytes.Equal(retry.Bytes, payload.Bytes) {
				t.Fatalf("exact retry changed winning build: %v", err)
			}
		})
	}
}

func TestDurableRequestDynamicPayloadReopensExactChunksAndRejectsReplacement(t *testing.T) {
	store, ledger, home, key, target, command := newDynamicPayloadFixture(t)
	payload, err := store.Stage(context.Background(), home, key, ledger.head.NextStepOrdinal, target, command, 1)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(
		context.Background(), home, key, payload.Build.BuildDigest, payload.Step, 1,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reopened.Bytes, payload.Bytes) ||
		!bytes.Equal(reopened.Target, target) || !bytes.Equal(reopened.Command, command) {
		t.Fatal("reopened payload changed exact bytes")
	}
	// Different bytes for the same wave lose to the sealed build: the stage
	// returns the bytes the ledger holds and writes nothing.
	loser, err := store.Stage(context.Background(), home, key, ledger.head.NextStepOrdinal, target, append(bytes.Clone(command), 1), 1)
	if err != nil || loser.Build != payload.Build || !bytes.Equal(loser.Bytes, payload.Bytes) {
		t.Fatalf("replacement stage = %+v, %v; want the sealed build", loser.Build, err)
	}
	// A different target never adopts another group's wave.
	otherTarget := bytes.Clone(target)
	otherTarget[0] ^= 0xff
	_, err = store.Stage(context.Background(), home, key, ledger.head.NextStepOrdinal, otherTarget, command, 1)
	requireDurableRequestStall(t, err, DurableRequestStallPayloadMismatch)
	chunk := ledger.chunks[1]
	chunk.Data = bytes.Clone(chunk.Data)
	chunk.Data[0] ^= 0xff
	ledger.chunks[1] = chunk
	if _, err = store.Open(context.Background(), home, key, payload.Build.BuildDigest, payload.Step, 1); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("corrupt reopen err=%v", err)
	}
}

func TestDurableRequestDynamicPayloadCleanupResumesUnknownOutcome(t *testing.T) {
	store, ledger, home, key, target, command := newDynamicPayloadFixture(t)
	payload, err := store.Stage(context.Background(), home, key, ledger.head.NextStepOrdinal, target, command, 1)
	if err != nil {
		t.Fatal(err)
	}
	ledger.head.CleanupBuildDigest = payload.Build.BuildDigest
	ledger.head.CleanupChunkCount = payload.Build.ChunkCount
	ledger.head.CleanupTotalDataBytes = payload.Build.TotalBytes
	for ordinal, chunk := range ledger.chunks {
		raw, appendErr := requestledger.AppendPayloadChunk(nil, chunk)
		if appendErr != nil {
			t.Fatal(appendErr)
		}
		keyBytes := requestledger.AppendPayloadChunkKey(
			nil, home.Point, ledger.head.KeyDigest, payload.Build.ContentRoot, ordinal,
		)
		ledger.head.CleanupPayloadBytes += uint64(len(keyBytes) + len(raw))
	}
	buildRaw, err := requestledger.AppendPayloadBuild(nil, payload.Build)
	if err != nil {
		t.Fatal(err)
	}
	ledger.head.CleanupPayloadBytes += uint64(len(requestledger.AppendPayloadBuildKey(
		nil, home.Point, ledger.head.KeyDigest,
	)) + len(buildRaw))
	ledger.fault = requestledger.OperationCleanupPayload
	if _, err = store.Cleanup(context.Background(), home, key); !errors.Is(err, errDynamicPayloadFault) {
		t.Fatalf("first cleanup err=%v", err)
	}
	revision, err := store.Cleanup(context.Background(), home, key)
	if err != nil {
		t.Fatal(err)
	}
	if revision != ledger.head.Revision || ledger.head.CleanupBuildDigest != (requestledger.Digest{}) ||
		ledger.build != (requestledger.PayloadBuildRecord{}) || len(ledger.chunks) != 0 {
		t.Fatal("payload cleanup did not converge after unknown outcome")
	}
}

func TestDurableRequestDynamicPayloadResumesPartialAfterOwnershipStep(t *testing.T) {
	store, ledger, home, key, target, _ := newDynamicPayloadFixture(t)
	route, _, _ := testReplicatedRouteCommand(t)
	wave := refenceWave{id: distributedtxn.ID{0x91}, operation: distributedtxn.ReplicatedStagePrepareTarget, home: 3, key: "row", value: string(bytes.Repeat([]byte("x"), requestledger.MaxPlanPageBytes))}
	original := wave.encode(t, route)
	ledger.fault = requestledger.OperationStagePayloadChunk
	if _, e := store.Stage(t.Context(), home, key, 0, target, original, 7); !errors.Is(e, errDynamicPayloadFault) || len(ledger.chunks) != 1 {
		t.Fatal(e)
	}
	next := wave.encode(t, steppedRoute(route))
	changed := bytes.Clone(next)
	changed[len(changed)-12] ^= 1
	if _, e := store.Stage(t.Context(), home, key, 0, target, changed, 7); !errors.Is(e, ErrDurableRequestPayloadMismatch) || len(ledger.chunks) != 1 {
		t.Fatal(e)
	}
	got, e := store.Stage(t.Context(), home, key, 0, target, next, 7)
	if e != nil || !bytes.Equal(got.Command, original) || got.Build.Phase != requestledger.PayloadBuildSealed {
		t.Fatal(e)
	}
}

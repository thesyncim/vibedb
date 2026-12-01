package raftmember

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replication"
)

// BenchmarkPipelinedProposalCommit drives a single-voter pipelined Runtime on
// the production WAL geometry: each iteration admits one proposal, and the
// owner captures whenever a proposal window closes. Captures that happen while
// earlier appends are still in the worker are the pipelining depth this
// benchmark exposes as max-inflight-appends.
func BenchmarkPipelinedProposalCommit(b *testing.B) {
	options := raftstore.Options{
		MaxFileBytes: raftstore.DefaultMaxFileBytes, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords: raftstore.DefaultMaxRecords, MaxEntries: raftstore.DefaultMaxEntries,
		MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
	}
	fixture := newRuntimeFixtureWithPipeline(b, 240, nil, options, true)
	owner := fixture.runtime
	wake := make(chan struct{}, 1)
	owner.SetPipelinedWake(func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	var workspace ReadyWorkspace
	send := func(OutboundMessage) error { return nil }
	maxDepth := 0
	step := func() {
		result, err := owner.DriveReady(&workspace, send, settleTestApplied)
		if err != nil && !errors.Is(err, raftstore.ErrFull) {
			b.Fatalf("drive: %v", err)
		}
		if depth := owner.pipelined.appendOutstanding; depth > maxDepth {
			maxDepth = depth
		}
		if result.Progressed() {
			return
		}
		if errors.Is(err, raftstore.ErrFull) && owner.pipelined.quiescent() {
			b.Fatalf("WAL full at a settled cut: %v", err)
		}
		if !owner.pipelined.quiescent() {
			select {
			case <-wake:
			case <-time.After(testAsyncDeadline):
				b.Fatalf("pipeline stalled: %s", owner.pipelined)
			}
		}
	}
	settle := func() {
		for !owner.walGenerationQuiescent() {
			step()
		}
	}
	settle()
	if err := owner.Campaign(); err != nil {
		b.Fatal(err)
	}
	settle()
	open := testApplySessionOpen(fixture.base)
	if err := owner.Propose(open); err != nil {
		b.Fatal(err)
	}
	settle()
	lookup, err := fixture.apply.LookupCompletion(open)
	if err != nil {
		b.Fatal(err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		b.Fatal(err)
	}
	if err := owner.ConfigureWALGeneration(WALGenerationDriverOptions{IntervalTicks: 12000, Key: fixture.walKey}); err != nil {
		b.Fatal(err)
	}
	key, document := generationDriverMutation(b, 2)
	command := testApplyCommand(fixture.base, completion.ClientEpoch, 2, key, document)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for {
			err := owner.Propose(command)
			if err == nil {
				break
			}
			if !errors.Is(err, raftmodel.ErrReadyPending) {
				b.Fatalf("propose: %v", err)
			}
			step()
		}
	}
	settle()
	b.StopTimer()
	b.ReportMetric(float64(maxDepth), "max-inflight-appends")
	if failure := owner.Failure(); failure != nil {
		b.Fatal(failure)
	}
}

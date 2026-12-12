package autosplit

import (
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

func TestRecommendGuardsDegenerateAndAppendOnlyHotspots(t *testing.T) {
	source := testSource(balancedRange())

	t.Run("rejects empty half and isolates right-edge append-only hot bucket", func(t *testing.T) {
		sketch, err := NewSketch(source, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Put 100% of load into the rightmost virtual bucket (bin 63).
		lastBucket := distribution.VirtualBucket(distribution.VirtualBucketCount(source.BucketBits) - 1)
		hotRange, ok := distribution.VirtualBucketRange(lastBucket, source.BucketBits)
		if !ok {
			t.Fatal("missing last virtual bucket")
		}
		for range 80 {
			sketch.ObservePoint(hotRange.Start, LoadVector{
				ResourceWriteCPU: 10, ResourceRequests: 1, ResourceLiveBytes: 1,
			}, 10)
		}
		// Child capacity is larger than current so an unguarded planner would
		// slice an empty sliver at k=1 ([0, 1/64)).
		capacities := CapacitySet{
			Source: source, WindowSequence: 1,
			Current:  capFor(500, 100, 100),
			Left:     capFor(1_200, 200, 200),
			Right:    capFor(1_200, 200, 200),
			Isolated: capFor(1_200, 200, 200),
		}
		rec := Recommend(sketch, capacities, DefaultPolicy())
		if rec.Kind == RecommendationBinarySplit {
			t.Fatalf("empty-half binary split emitted at bin %d: %+v", rec.CandidateBin, rec)
		}
		if rec.Kind != RecommendationIsolateBucket || rec.HotBucketStart != hotRange.Start || rec.BoundaryCount != 1 {
			t.Fatalf("expected clean right-edge isolation, got %+v", rec)
		}
		if rec.Boundaries[0] != hotRange.Start {
			t.Fatalf("isolation boundary = %x, want %x", rec.Boundaries[0], hotRange.Start)
		}
	})

	t.Run("rejects degenerate 1pct-99pct sliver under DefaultPolicy", func(t *testing.T) {
		sketch, err := NewSketch(source, 1)
		if err != nil {
			t.Fatal(err)
		}
		// 1 stray cold write in bin 0, 99 writes spread across 10 buckets in bin 63
		// so no single celebrity bucket dominates.
		sketch.ObservePoint(testPoint(0), LoadVector{ResourceWriteCPU: 1, ResourceRequests: 1, ResourceLiveBytes: 1}, 1)
		bucketsPerBin := distribution.VirtualBucketCount(source.BucketBits) / BinCount
		bin63StartBucket := uint32(BinCount-1) * bucketsPerBin
		for i := range 99 {
			bucket := distribution.VirtualBucket(bin63StartBucket + uint32(i%10))
			br, _ := distribution.VirtualBucketRange(bucket, source.BucketBits)
			sketch.ObservePoint(br.Start, LoadVector{ResourceWriteCPU: 10, ResourceRequests: 1, ResourceLiveBytes: 1}, 10)
		}
		capacities := CapacitySet{
			Source: source, WindowSequence: 1,
			Current:  capFor(500, 100, 100),
			Left:     capFor(1_500, 200, 200),
			Right:    capFor(1_500, 200, 200),
			Isolated: capFor(1_500, 200, 200),
		}
		rec := Recommend(sketch, capacities, DefaultPolicy())
		if rec.Kind == RecommendationBinarySplit {
			t.Fatalf("degenerate 1%%/99%% sliver split emitted at bin %d: %+v", rec.CandidateBin, rec)
		}
	})

	t.Run("splits monotonic append-only load cleanly across last two bins", func(t *testing.T) {
		sketch, err := NewSketch(source, 1)
		if err != nil {
			t.Fatal(err)
		}
		load := LoadVector{ResourceWriteCPU: 500, ResourceRequests: 50, ResourceLiveBytes: 500}
		sketch.ObservePoint(testPoint(uint64(62)<<58), load, 0)
		sketch.ObservePoint(testPoint(uint64(63)<<58), load, 0)
		cap := capFor(650, 100, 1000)
		rec := Recommend(sketch, CapacitySet{
			Source: source, WindowSequence: 1,
			Current: cap, Left: cap, Right: cap, Isolated: cap,
		}, DefaultPolicy())
		if rec.Kind != RecommendationBinarySplit || rec.CandidateBin != 63 {
			t.Fatalf("append-only last-two-bin split = %+v, want bin 63", rec)
		}
	})

	t.Run("tie-breaks empty keyspace gap to balanced center", func(t *testing.T) {
		sketch, err := NewSketch(source, 1)
		if err != nil {
			t.Fatal(err)
		}
		load := LoadVector{ResourceWriteCPU: 500, ResourceRequests: 50, ResourceLiveBytes: 500}
		sketch.ObservePoint(testPoint(uint64(0)<<58), load, 0)
		sketch.ObservePoint(testPoint(uint64(63)<<58), load, 0)
		cap := capFor(650, 100, 1000)
		rec := Recommend(sketch, CapacitySet{
			Source: source, WindowSequence: 1,
			Current: cap, Left: cap, Right: cap, Isolated: cap,
		}, DefaultPolicy())
		if rec.Kind != RecommendationBinarySplit || rec.CandidateBin != BinCount/2 {
			t.Fatalf("bimodal gap split = bin %d (%+v), want balanced center %d", rec.CandidateBin, rec, BinCount/2)
		}
	})
}

func TestTrackerFailureBackoffAndCheckpointRoundTrip(t *testing.T) {
	policy := DefaultTrackerPolicy()
	policy.WindowCount = 2
	policy.RequiredWindows = 2
	policy.CooldownWindows = 4
	policy.FailureCooldownWindows = 4
	policy.MaxFailureCooldownWindows = 32

	source := testSource(balancedRange())
	var tracker Tracker
	rec := testBinaryRecommendation(source, 1, 32)
	if tracker.Qualify(rec, policy) {
		t.Fatal("first window qualified")
	}
	rec.WindowSequence = 2
	if !tracker.Qualify(rec, policy) {
		t.Fatal("second window did not qualify")
	}

	// Simulate repeated split failures: backoff must grow exponentially and cap.
	wantDelays := []uint16{4, 8, 16, 32, 32}
	for i, want := range wantDelays {
		got := tracker.RecordFailure(policy)
		if got != want {
			t.Fatalf("failure %d cooldown = %d, want %d", i+1, got, want)
		}
		if tracker.FailureCount() != uint8(i+1) {
			t.Fatalf("failure count = %d, want %d", tracker.FailureCount(), i+1)
		}
		// Checkpoint and restore must preserve exact backoff & failure count.
		cp := tracker.Checkpoint()
		restored, ok := RestoreTracker(cp)
		if !ok || restored.Checkpoint() != cp || restored.CooldownRemaining() != want ||
			restored.FailureCount() != uint8(i+1) {
			t.Fatalf("checkpoint restore mismatch at failure %d: ok=%t got=%+v want=%+v",
				i+1, ok, restored.Checkpoint(), cp)
		}
		// Cooling windows must suppress qualification.
		for step := uint16(0); step < want; step++ {
			rec.WindowSequence++
			if tracker.Qualify(rec, policy) {
				t.Fatalf("qualified during failure backoff step %d/%d", step+1, want)
			}
		}
	}

	// New source incarnation clears failure backoff immediately.
	nextSource := source
	nextSource.OwnershipEpoch++
	nextRec := testBinaryRecommendation(nextSource, 1, 32)
	tracker.Qualify(nextRec, policy)
	if tracker.FailureCount() != 0 || tracker.CooldownRemaining() != 0 {
		t.Fatalf("new incarnation retained failure state: failures=%d cooldown=%d",
			tracker.FailureCount(), tracker.CooldownRemaining())
	}

	// Verify RecordFailure allocates zero bytes.
	if allocs := testing.AllocsPerRun(500, func() {
		tracker.RecordFailure(policy)
		tracker.RecordSuccess()
	}); allocs != 0 {
		t.Fatalf("RecordFailure/RecordSuccess allocs = %v, want 0", allocs)
	}
}

func TestRecorderRotateIntoZeroAllocAndRaceSafe(t *testing.T) {
	source := testSource(balancedRange())
	recorder, err := NewRecorder(source, 1, DefaultRecorderLanes)
	if err != nil {
		t.Fatal(err)
	}
	point := testPoint(uint64(17) << (64 - source.BucketBits))
	load := LoadVector{ResourceWriteCPU: 5, ResourceRequests: 1, ResourceLiveBytes: 2}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					recorder.ObservePoint(point, load, 1)
				}
			}
		}()
	}
	var scratch Sketch
	seq := uint64(2)
	for range 16 {
		got, rotateErr := recorder.RotateInto(seq, &scratch)
		if rotateErr != nil || got != &scratch || got.sequence != seq-1 {
			close(stop)
			wg.Wait()
			t.Fatalf("RotateInto seq=%d got=%v err=%v", seq, got, rotateErr)
		}
		seq++
	}
	close(stop)
	wg.Wait()

	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := recorder.RotateInto(seq, &scratch); err != nil {
			t.Fatal(err)
		}
		seq++
	}); allocs != 0 {
		t.Fatalf("RotateInto allocs = %v, want 0", allocs)
	}
}

package autosplit

import "testing"

func TestTrackerUnsplittableStreakIsContiguousPeriodicAndCheckpointed(t *testing.T) {
	policy := DefaultTrackerPolicy()
	unsplittable := Recommendation{Source: testSource(balancedRange()), Kind: RecommendationUnsplittableBucket,
		CurrentPressurePPM: 950_000}
	var tracker Tracker
	for sequence := uint64(1); sequence <= 3; sequence++ {
		unsplittable.WindowSequence = sequence
		tracker.Observe(unsplittable, policy)
	}
	if tracker.UnsplittableStreak() != 3 {
		t.Fatalf("streak=%d", tracker.UnsplittableStreak())
	}
	// Replayed evidence neither extends nor resets the streak.
	tracker.Observe(unsplittable, policy)
	restored, ok := RestoreTracker(tracker.Checkpoint())
	if !ok || restored.UnsplittableStreak() != 3 || restored.Checkpoint() != tracker.Checkpoint() {
		t.Fatalf("restored streak=%d ok=%t", restored.UnsplittableStreak(), ok)
	}
	unsplittable.WindowSequence = 5
	tracker.Observe(unsplittable, policy)
	if tracker.UnsplittableStreak() != 1 {
		t.Fatalf("gap kept streak=%d", tracker.UnsplittableStreak())
	}
	splittable := testBinaryRecommendation(unsplittable.Source, 6, 32)
	tracker.Observe(splittable, policy)
	if tracker.UnsplittableStreak() != 0 {
		t.Fatalf("splittable window kept streak=%d", tracker.UnsplittableStreak())
	}
	checkpoint := tracker.Checkpoint()
	checkpoint.Unsplittable = ^uint16(0)
	saturated, ok := RestoreTracker(checkpoint)
	if !ok {
		t.Fatal("full-width streak rejected")
	}
	// Outgrowing the counter folds back to the period, never to a short streak,
	// and the period recurs every UnsplittableStreakPeriod windows.
	unsplittable.WindowSequence = 7
	saturated.Observe(unsplittable, policy)
	if saturated.UnsplittableStreak() != UnsplittableStreakPeriod {
		t.Fatalf("streak folded to %d", saturated.UnsplittableStreak())
	}
	for window := 1; window < int(UnsplittableStreakPeriod); window++ {
		unsplittable.WindowSequence++
		saturated.Observe(unsplittable, policy)
		if saturated.UnsplittableStreak() < UnsplittableStreakPeriod {
			t.Fatalf("long streak shortened to %d", saturated.UnsplittableStreak())
		}
	}
	unsplittable.WindowSequence++
	saturated.Observe(unsplittable, policy)
	if saturated.UnsplittableStreak() != UnsplittableStreakPeriod {
		t.Fatalf("period did not recur: streak=%d", saturated.UnsplittableStreak())
	}
}

func TestTrackerCheckpointRestoresExactLogicalCooldown(t *testing.T) {
	policy := TrackerPolicy{WindowCount: 2, RequiredWindows: 2, CooldownWindows: 3,
		MaxBoundaryDrift: 1, TriggerPressurePPM: 900_000}
	recommendation := testBinaryRecommendation(testSource(balancedRange()), 1, 32)
	recommendation.CurrentPressurePPM = 950_000
	var original Tracker
	if original.Observe(recommendation, policy) {
		t.Fatal("first evidence window qualified")
	}
	recommendation.WindowSequence = 2
	if !original.Observe(recommendation, policy) {
		t.Fatal("second evidence window did not qualify")
	}
	restored, ok := RestoreTracker(original.Checkpoint())
	if !ok {
		t.Fatal("valid tracker checkpoint rejected")
	}
	for sequence := uint64(3); sequence <= 7; sequence++ {
		recommendation.WindowSequence = sequence
		want := original.Observe(recommendation, policy)
		if got := restored.Observe(recommendation, policy); got != want ||
			restored.Checkpoint() != original.Checkpoint() {
			t.Fatalf("restored tracker diverged at logical window %d: got=%t want=%t", sequence, got, want)
		}
	}
}

func TestRestoreTrackerRejectsManufacturedHistory(t *testing.T) {
	recommendation := testBinaryRecommendation(testSource(balancedRange()), 1, 32)
	recommendation.CurrentPressurePPM = 950_000
	var tracker Tracker
	tracker.Observe(recommendation, DefaultTrackerPolicy())
	checkpoint := tracker.Checkpoint()
	checkpoint.Seen = 1
	checkpoint.History = 2
	if _, ok := RestoreTracker(checkpoint); ok {
		t.Fatal("restore accepted history outside the observed logical window count")
	}
	checkpoint = tracker.Checkpoint()
	checkpoint.Stable = false
	if _, ok := RestoreTracker(checkpoint); ok {
		t.Fatal("restore accepted an anchor while marked unstable")
	}
}

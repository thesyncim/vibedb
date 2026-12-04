package seglog

import (
	"errors"
	"testing"
)

func TestOldestSealedStragglersIdentifiesPinningGroupAndUnblocksReclaim(t *testing.T) {
	oldMin, oldMax := reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 2, 4
	t.Cleanup(func() { reclaimMinSegments, reclaimMaxSegments = oldMin, oldMax })

	dir := t.TempDir()
	engine := newEngineAt(t, dir, 1, 99)
	defer engine.Close()

	// Segment 1: both busy group 1 and quiet straggler group 99 write 1 entry.
	if err := engine.PersistWave(Wave{
		ID: waveID(1),
		Batches: []ReadyBatch{
			{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1}}},
			{GroupID: 99, Entries: []Entry{{Index: 1, Term: 1}}, Hard: &HardState{Term: 1, Vote: 1, Commit: 1}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	// Segments 2 and 3: only group 1 writes and advances its checkpoint past seg 1 & 2.
	if err := engine.PersistWave(Wave{
		ID:      waveID(2),
		Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 1}}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	cp1 := Checkpoint{ID: [16]byte{1}, Index: 2, Term: 1}
	hs1 := HardState{Term: 1, Vote: 1, Commit: 2}
	if err := engine.PersistWave(Wave{
		ID:      waveID(3),
		Batches: []ReadyBatch{{GroupID: 1, Checkpoint: &cp1, Hard: &hs1}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	// Head-of-line reclaim is blocked by quiet group 99 in segment 1, even
	// though segments 2 and 3 are completely dead.
	if err := engine.ReclaimDeadPrefix(); !errors.Is(err, ErrBounds) {
		t.Fatalf("ReclaimDeadPrefix while pinned = %v, want ErrBounds", err)
	}

	pins, blockedDead := engine.OldestSealedStragglers(1)
	if blockedDead < 1 {
		t.Fatalf("blockedDead = %d, want >= 1", blockedDead)
	}
	if len(pins) != 1 || pins[0].GroupID != 99 || pins[0].FirstIndex != 1 || pins[0].LastIndex != 1 {
		t.Fatalf("OldestSealedStragglers = %+v, want group 99 [1..1]", pins)
	}

	// Checkpoint the straggler group 99 and seal, then reclaim succeeds!
	cp99 := Checkpoint{ID: [16]byte{99}, Index: 1, Term: 1}
	hs99 := HardState{Term: 1, Vote: 1, Commit: 1}
	if err := engine.PersistWave(Wave{
		ID:      waveID(4),
		Batches: []ReadyBatch{{GroupID: 99, Checkpoint: &cp99, Hard: &hs99}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	if err := engine.ReclaimDeadPrefix(); err != nil {
		t.Fatalf("ReclaimDeadPrefix after straggler checkpoint: %v", err)
	}
	if pinsAfter, _ := engine.OldestSealedStragglers(1); len(pinsAfter) != 0 {
		t.Fatalf("remaining pins after reclaim = %+v, want none", pinsAfter)
	}
}

package gateway

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

// A pass behind a pin walks on from where the previous one stopped and
// wraps, so a tail longer than one budget is covered across passes.
func TestWalkBeyondPinContinuesAndWraps(t *testing.T) {
	walk := func(first, last, from uint64, budget uint32) ([]uint64, uint64) {
		var visited []uint64
		next, err := walkBeyondPin(first, last, from, budget, func(sequence uint64) error {
			visited = append(visited, sequence)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return visited, next
	}
	visited, next := walk(11, 110, 0, 64)
	if len(visited) != 64 || visited[0] != 11 || visited[63] != 74 || next != 75 {
		t.Fatalf("first pass visited %v, next %d", visited, next)
	}
	visited, next = walk(11, 110, next, 64)
	if len(visited) != 64 || visited[0] != 75 || visited[35] != 110 || visited[36] != 11 || next != 39 {
		t.Fatalf("second pass visited %v, next %d", visited, next)
	}
	// A budget past the tail visits each sequence once.
	visited, next = walk(5, 7, 6, 64)
	if len(visited) != 3 || visited[0] != 6 || visited[1] != 7 || visited[2] != 5 || next != 6 {
		t.Fatalf("short tail visited %v, next %d", visited, next)
	}
	// No sequence past the pin.
	if visited, next = walk(9, 8, 0, 64); len(visited) != 0 || next != 9 {
		t.Fatalf("empty tail visited %v, next %d", visited, next)
	}
	// A failed visit is where the next pass starts.
	next, err := walkBeyondPin(1, 10, 4, 64, func(sequence uint64) error {
		if sequence == 6 {
			return io.ErrUnexpectedEOF
		}
		return nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) || next != 6 {
		t.Fatalf("failed walk next %d err %v", next, err)
	}
	// The last sequence wraps without overflowing.
	visited, next = walk(^uint64(0)-1, ^uint64(0), ^uint64(0), 2)
	if len(visited) != 2 || visited[0] != ^uint64(0) || visited[1] != ^uint64(0)-1 || next != ^uint64(0) {
		t.Fatalf("wrap at the top visited %v, next %d", visited, next)
	}
}

// A COMMIT waits for a lane another COMMIT holds instead of counting a
// pinned lane met twice as every lane pinned; only distinct pinned lanes
// refuse it.
func TestInteractiveCommitLanesRefuseOnlyWhenEveryLaneIsPinned(t *testing.T) {
	committer := &InteractiveCommitter{lanes: newInteractiveCommitLanes(2,
		func(context.Context, int) (InteractiveCommitLaneIdentity, error) {
			return testLaneIdentity(1), nil
		}, 0)}
	pinned, err := committer.lanes.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	busy, err := committer.lanes.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// An unopened lane at its tail bound is passed over and returned at once.
	pinned.tail = committer.lanes.pinnedTail
	committer.lanes.release(pinned)
	type acquired struct {
		lane *interactiveCommitLane
		err  error
	}
	got := make(chan acquired, 1)
	go func() {
		lane, err := committer.acquireUnpinned(t.Context())
		got <- acquired{lane, err}
	}()
	select {
	case result := <-got:
		t.Fatalf("acquire returned %v while the unpinned lane was only busy", result.err)
	case <-time.After(50 * time.Millisecond):
	}
	committer.lanes.release(busy)
	if result := <-got; result.err != nil || result.lane != busy {
		t.Fatalf("acquire err=%v, want the released unpinned lane", result.err)
	}
	busy.tail = committer.lanes.pinnedTail
	committer.lanes.release(busy)
	if _, err := committer.acquireUnpinned(t.Context()); !errors.Is(err, ErrInteractiveLanesPinned) {
		t.Fatalf("every lane pinned: err=%v, want 53000", err)
	}
}

// A lane that can never admit is refused with its own SQLSTATE, not a
// serialization failure the client would retry into the same refusal.
func TestInteractiveLaneUnusableIsNotRetryable(t *testing.T) {
	committer := &InteractiveCommitter{lanes: newInteractiveCommitLanes(1,
		func(context.Context, int) (InteractiveCommitLaneIdentity, error) {
			return InteractiveCommitLaneIdentity{}, nil
		}, 0)}
	lane, err := committer.lanes.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = committer.prepareLane(t.Context(), lane)
	var diagnostic interface{ SQLState() string }
	if !errors.Is(err, ErrInteractiveLaneUnusable) || !errors.As(err, &diagnostic) ||
		diagnostic.SQLState() != "XX000" || errors.Is(err, ErrInteractiveCommitNotAdmitted) {
		t.Fatalf("invalid lane identity err=%v", err)
	}
}

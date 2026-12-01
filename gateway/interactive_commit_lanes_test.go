package gateway

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// scriptedBegin returns one scripted Begin answer per call.
func scriptedBegin(t *testing.T, answers ...error) (func(context.Context, DurableRequest) (DurableRequestBeginResult, error), *int) {
	t.Helper()
	calls := 0
	return func(context.Context, DurableRequest) (DurableRequestBeginResult, error) {
		if calls >= len(answers) {
			t.Fatalf("Begin called %d times, script has %d answers", calls+1, len(answers))
		}
		err := answers[calls]
		calls++
		if err == nil {
			return DurableRequestBeginResult{ProgramMatches: true, Applied: 1}, nil
		}
		return DurableRequestBeginResult{}, err
	}, &calls
}

func TestBeginDurableTargetsSettlements(t *testing.T) {
	transport := errors.Join(io.ErrUnexpectedEOF, ErrDurableRequestUnresolved)
	capacity := ErrDurableRequestCapacity
	refused := errors.Join(ErrDurableRequestConflict, errDurableRequestCreateRefused, ErrDurableRequestUnresolved)
	notProposed := errors.Join(ErrDurableRequestUnavailable, errDurableRequestNotProposed)
	expired := ErrDurableRequestExpired
	for _, tc := range []struct {
		name    string
		answers []error
		want    durableBeginSettlement
		calls   int
		// backpressure is set when the error must carry SQLSTATE 53000.
		backpressure bool
	}{
		{"Admitted", []error{nil}, durableBeginAdmitted, 1, false},
		{"AmbiguousThenAdmitted", []error{transport, nil}, durableBeginAdmitted, 2, false},
		{"Capacity", []error{capacity}, durableBeginCapacity, 1, true},
		// After an ambiguous Create a capacity refusal proves nothing about
		// the earlier proposal: the outcome stays unknown, never 53000.
		{"AmbiguousThenCapacity", []error{transport, capacity, capacity, capacity}, durableBeginUnknown, 4, false},
		{"Refused", []error{refused}, durableBeginRefused, 1, false},
		{"AmbiguousThenRefused", []error{transport, refused, refused, refused}, durableBeginUnknown, 4, false},
		{"NotProposed", []error{notProposed}, durableBeginNotProposed, 1, false},
		{"AmbiguousThenNotProposed", []error{transport, notProposed, notProposed, notProposed}, durableBeginUnknown, 4, false},
		{"Expired", []error{expired}, durableBeginExpired, 1, false},
		{"AmbiguousThenExpired", []error{transport, expired}, durableBeginExpired, 2, false},
		{"AlwaysAmbiguous", []error{transport, transport, transport, transport}, durableBeginUnknown, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			begin, calls := scriptedBegin(t, tc.answers...)
			_, settlement, err := beginDurableTargets(t.Context(), begin, DurableRequest{})
			if settlement != tc.want || *calls != tc.calls {
				t.Fatalf("settlement=%d calls=%d err=%v, want settlement %d after %d calls", settlement, *calls, err, tc.want, tc.calls)
			}
			if (settlement == durableBeginAdmitted) != (err == nil) {
				t.Fatalf("settlement %d with err=%v", settlement, err)
			}
			if got := errors.Is(err, ErrDurableSQLAdmissionBackpressure); got != tc.backpressure {
				t.Fatalf("backpressure (53000) in the error = %v, want %v: %v", got, tc.backpressure, err)
			}
			if settlement == durableBeginUnknown && errors.Is(err, ErrDurableSQLNotAdmitted) {
				t.Fatalf("an unknown outcome reported as not admitted: %v", err)
			}
		})
	}
}

// A definite non-admission carries its own SQLSTATE, not 40003.
func TestInteractiveNotAdmittedSQLState(t *testing.T) {
	err := interactiveNotAdmitted(errors.Join(ErrDurableRequestUnavailable, errDurableRequestNotProposed))
	var diagnostic interface{ SQLState() string }
	if !errors.As(err, &diagnostic) || diagnostic.SQLState() != "57P03" ||
		!errors.Is(err, ErrDurableSQLNotAdmitted) {
		t.Fatalf("not-admitted COMMIT error %v", err)
	}
}

func TestBeginDurableTargetsStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	begin := func(context.Context, DurableRequest) (DurableRequestBeginResult, error) {
		cancel()
		return DurableRequestBeginResult{}, io.ErrUnexpectedEOF
	}
	start := time.Now()
	_, settlement, err := beginDurableTargets(ctx, begin, DurableRequest{})
	if settlement != durableBeginUnknown || err == nil || time.Since(start) > time.Second {
		t.Fatalf("settlement=%d err=%v after %v", settlement, err, time.Since(start))
	}
}

func testLaneIdentity(secret byte) InteractiveCommitLaneIdentity {
	return InteractiveCommitLaneIdentity{
		Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest{1},
		Principal: requestledger.PrincipalID{2}, IssuerEpoch: 1, IssuerLane: requestledger.IssuerLane{3},
		RequestSecret: [32]byte{secret},
	}
}

// A lane's request key of a sequence is a pure function of the lane's
// persisted identity and the sequence: a restarted issuer rebuilds the key
// of every sequence it admitted.
func TestInteractiveCommitLaneKeysAreReconstructible(t *testing.T) {
	lane := &interactiveCommitLane{identity: testLaneIdentity(9)}
	restarted := &interactiveCommitLane{identity: testLaneIdentity(9)}
	other := &interactiveCommitLane{identity: testLaneIdentity(10)}
	seen := make(map[requestledger.RequestID]uint64)
	for sequence := uint64(1); sequence <= 64; sequence++ {
		key := lane.keyFor(sequence)
		if !key.Valid() || key.IssuerSequence != sequence {
			t.Fatalf("key of sequence %d = %+v", sequence, key)
		}
		if restarted.keyFor(sequence) != key {
			t.Fatalf("sequence %d key differs after restart", sequence)
		}
		if other.keyFor(sequence).Request == key.Request {
			t.Fatalf("two lane secrets derive one request ID for sequence %d", sequence)
		}
		if previous, ok := seen[key.Request]; ok {
			t.Fatalf("sequences %d and %d share request ID", previous, sequence)
		}
		seen[key.Request] = sequence
	}
}

// The pool hands each slot to one holder at a time and opens nothing until a
// COMMIT needs a lane; releasing a lane below the reclamation threshold
// returns it at once.
func TestInteractiveCommitLanePoolAcquireRelease(t *testing.T) {
	opens := 0
	committer := &InteractiveCommitter{lanes: newInteractiveCommitLanes(2,
		func(context.Context, int) (InteractiveCommitLaneIdentity, error) {
			opens++
			return testLaneIdentity(1), nil
		}, 0)}
	first, err := committer.lanes.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second, err := committer.lanes.acquire(t.Context())
	if err != nil || first == second || first.slot == second.slot {
		t.Fatalf("second acquire=%v err=%v", second, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := committer.lanes.acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquire from an empty pool err=%v", err)
	}
	first.opened, first.known, first.sinceReclaim = true, true, DefaultInteractiveLaneReclaimEvery-1
	committer.releaseLane(first, false)
	committer.releaseLane(second, false)
	committer.Close()
	if opens != 0 {
		t.Fatalf("the pool opened %d lanes without a COMMIT", opens)
	}
	for range 2 {
		lane, err := committer.lanes.acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if lane.slot == first.slot && (lane.sinceReclaim != DefaultInteractiveLaneReclaimEvery-1 || !lane.known) {
			t.Fatalf("released lane lost its state: %+v", lane)
		}
	}
}

// A failed lane open leaves the slot unopened; the next attempt opens the
// same slot again, so a ledger outage costs no lane identity.
func TestInteractiveCommitLaneOpenFailureReusesTheSlot(t *testing.T) {
	var slots []int
	fail := true
	committer := &InteractiveCommitter{lanes: newInteractiveCommitLanes(1,
		func(_ context.Context, slot int) (InteractiveCommitLaneIdentity, error) {
			slots = append(slots, slot)
			if fail {
				return InteractiveCommitLaneIdentity{}, ErrDurableRequestUnavailable
			}
			return InteractiveCommitLaneIdentity{}, nil
		}, 0)}
	lane, err := committer.lanes.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := committer.prepareLane(t.Context(), lane); !errors.Is(err, errInteractiveLaneUnavailable) || lane.opened {
		t.Fatalf("failed open err=%v opened=%v", err, lane.opened)
	}
	fail = false
	// The zero identity is invalid: still unopened, same slot again.
	if err := committer.prepareLane(t.Context(), lane); err == nil || lane.opened {
		t.Fatalf("invalid identity err=%v opened=%v", err, lane.opened)
	}
	if len(slots) != 2 || slots[0] != lane.slot || slots[1] != lane.slot {
		t.Fatalf("open attempts=%v, want the same slot twice", slots)
	}
}

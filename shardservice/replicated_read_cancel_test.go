package shardservice

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// contextBoundReadSource stands for a read that is executing when its context
// ends: it reports that it started and then returns the context's own error.
type contextBoundReadSource struct{ started chan struct{} }

func (s contextBoundReadSource) NewDataReadSession(ctx context.Context, _ *replicatedstate.DataReadCut, _ query.ExecOptions) (*sqldriver.ReplicatedReadSession, error) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// abortedContext is a context its caller canceled with a cause of its own, as
// a gateway does when it aborts one attempt of a statement: Err reports that
// cause rather than context.Canceled.
type abortedContext struct {
	context.Context
	done  chan struct{}
	cause error
}

func newAbortedContext(parent context.Context, cause error) *abortedContext {
	return &abortedContext{Context: parent, done: make(chan struct{}), cause: cause}
}

func (c *abortedContext) abort()                { close(c.done) }
func (c *abortedContext) Done() <-chan struct{} { return c.done }
func (c *abortedContext) Err() error {
	select {
	case <-c.done:
		return c.cause
	default:
		return nil
	}
}

var errTestAttemptAborted = errors.New("caller aborted this attempt")

// cancelingQuorumOwner fails the quorum phase of both read lanes. With cancel
// set it first cancels the call's context, as a closing server, a closing
// binding or an aborting caller does while the read waits for its cut.
type cancelingQuorumOwner struct {
	*replicatedSQLPointPathOwner
	cancel context.CancelFunc
	err    error
}

func (owner *cancelingQuorumOwner) fail(ctx context.Context) error {
	if owner.cancel != nil {
		owner.cancel()
		<-ctx.Done()
	}
	if owner.err != nil {
		return owner.err
	}
	return ctx.Err()
}

func (owner *cancelingQuorumOwner) ReadLinearizablePointInto(
	ctx context.Context,
	_ raftservice.LinearizablePointReadRequest,
	_ *raftservice.LinearizablePointReadCut,
) error {
	owner.pointCall++
	return owner.fail(ctx)
}

func (owner *cancelingQuorumOwner) ReadLinearizableDataInto(
	ctx context.Context,
	_ raftservice.LinearizableDataReadRequest,
	_ *raftservice.LinearizableDataReadCut,
) error {
	owner.dataCall++
	return owner.fail(ctx)
}

// requireStateFreeUnavailable checks every field a gateway requires before it
// treats an Unavailable refusal as "probe another source" and retries the read.
func requireStateFreeUnavailable(t *testing.T, response *ReplicatedResponse) {
	t.Helper()
	if response == nil || response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnavailable ||
		response.HasState || response.State != (ReplicatedMemberState{}) || response.sqlResult != nil ||
		response.RequestDigest != ([sha256.Size]byte{}) || response.Outcome != (raftserve.Outcome{}) ||
		len(response.Completion) != 0 || len(response.Value) != 0 || response.ReadApplied != 0 {
		var sql *ShardResponse
		if response != nil {
			sql = response.sqlResult
		}
		t.Fatalf("response=%+v (sql=%+v), want the state-free Unavailable refusal", response, sql)
	}
}

// A read that is executing when the server, its binding or the caller cancels
// the context must not be answered with a query result that carries
// "context canceled" as the statement's error: a gateway hands a query result
// to the client as the statement's outcome. Nor may it vouch for this
// replica's state. It is the state-free availability refusal, which gateways
// answer by probing another source. A read whose own deadline elapses keeps
// its deadline error.
func TestReplicatedSQLReadCanceledWhileExecutingIsStateFreeUnavailable(t *testing.T) {
	state := testReplicatedServingState()
	state.Identity.Distribution, state.Identity.Shard = "data", "all"
	state.Identity.MemberID = 2
	state.Status.MemberID = 2
	state.Status.LeaderID = 1
	state.Status.Applied = 10
	closed := hlc.Timestamp{WallTime: 5_000, Logical: 1}
	state.Status.ClosedTimestamp = closed

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	newCall := func(deadline time.Duration) (*ReplicatedRequest, *ShardRequest) {
		inner := &ShardRequest{
			Authority: authority, SQL: `SELECT 1`,
			Distribution:         distribution.DistributionName(state.Identity.Distribution),
			Shard:                distribution.ShardID(state.Identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(state.Identity.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(state.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(state.Command.OwnershipEpoch),
			ReadPolicy:           ReadStale,
			ReadCut:              closed,
			ExecutionMode:        ExecutionReadOnly,
			MaxRows:              1,
			MaxResultBytes:       MaxReplicatedSQLResultBytes,
			Deadline:             deadline,
		}
		request := &ReplicatedRequest{
			Operation:     ReplicatedQueryLeader,
			Authority:     authority,
			Capability:    serviceauthz.CapabilityDataRead,
			Fence:         replicatedWireState(state).Fence,
			MaxValueBytes: MaxReplicatedSQLResultBytes,
		}
		return request, inner
	}

	t.Run("canceled from outside", func(t *testing.T) {
		source := contextBoundReadSource{started: make(chan struct{}, 1)}
		owner := &followerTestOwner{state: state, source: source}
		server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			<-source.started
			cancel()
		}()
		request, inner := newCall(0)
		response := server.executeReplicatedAuthenticatedCallValidated(ctx, request, true, inner, true)
		requireStateFreeUnavailable(t, response)
		if server.frames.used.Load() != 0 {
			t.Fatalf("canceled read left %d frame bytes reserved", server.frames.used.Load())
		}
	})

	t.Run("aborted by the caller with its own cause", func(t *testing.T) {
		source := contextBoundReadSource{started: make(chan struct{}, 1)}
		owner := &followerTestOwner{state: state, source: source}
		server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		ctx := newAbortedContext(t.Context(), errTestAttemptAborted)
		go func() {
			<-source.started
			ctx.abort()
		}()
		request, inner := newCall(0)
		response := server.executeReplicatedAuthenticatedCallValidated(ctx, request, true, inner, true)
		requireStateFreeUnavailable(t, response)
		if server.frames.used.Load() != 0 {
			t.Fatalf("aborted read left %d frame bytes reserved", server.frames.used.Load())
		}
	})

	t.Run("own deadline", func(t *testing.T) {
		source := contextBoundReadSource{started: make(chan struct{}, 1)}
		owner := &followerTestOwner{state: state, source: source}
		server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		request, inner := newCall(20 * time.Millisecond)
		response := server.executeReplicatedAuthenticatedCallValidated(t.Context(), request, true, inner, true)
		if response.Kind != ReplicatedQueryResult || response.sqlResult == nil ||
			response.sqlResult.Kind != ResponseError || response.sqlResult.ErrorKind != ErrorDeadlineExceeded {
			t.Fatalf("read past its own deadline = %+v (sql=%+v), want a deadline error result", response, response.sqlResult)
		}
	})
}

// The same holds while a read waits for its cut, in the point lane and in the
// data snapshot lane: a context canceled from outside, or a closed raft
// owner, is this replica leaving, not the group's answer. An error that only
// reads like a cancellation, on a context that is still live, keeps the
// stateful refusal.
func TestReplicatedSQLReadQuorumOnAReplicaThatIsGoneIsStateFreeUnavailable(t *testing.T) {
	point := PrimaryKeyReadRequest{
		Relation: 1, MaxDocumentBytes: 1024,
		PrimaryPaths: [][]byte{[]byte("/id")}, Keys: [][]byte{[]byte("k")},
	}
	lanes := []struct {
		name    string
		primary PrimaryKeyReadRequest
		point   bool
	}{
		{name: "point lane", primary: point, point: true},
		{name: "data lane", primary: PrimaryKeyReadRequest{}},
	}
	causes := []struct {
		name      string
		cancel    bool
		err       error
		stateFree bool
	}{
		{name: "canceled from outside", cancel: true, stateFree: true},
		{name: "canceled from outside, wrapped", cancel: true, err: fmt.Errorf("read index: %w", context.Canceled), stateFree: true},
		{name: "owner closed", err: raftservice.ErrOwnerClosed, stateFree: true},
		{name: "cancellation text on a live context", err: context.Canceled},
		{name: "unknown failure", err: errors.New("disk on fire")},
	}
	for _, lane := range lanes {
		for _, cause := range causes {
			t.Run(lane.name+"/"+cause.name, func(t *testing.T) {
				state := testReplicatedServingState()
				state.Identity.Distribution, state.Identity.Shard = "data", "all"
				request, inner := testReplicatedSQLPointCall(state, lane.primary)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				owner := &cancelingQuorumOwner{
					replicatedSQLPointPathOwner: &replicatedSQLPointPathOwner{
						fakeReplicatedOwner: &fakeReplicatedOwner{state: state},
					},
					err: cause.err,
				}
				if cause.cancel {
					owner.cancel = cancel
				}
				server := testReplicatedServer(owner)
				response := server.executeReplicatedQueryCallDirectInto(
					ctx, request, state, inner, nil, false, inner != nil, false, nil, nil, nil,
				)
				if lane.point && (owner.pointCall != 1 || owner.dataCall != 0) ||
					!lane.point && (owner.pointCall != 0 || owner.dataCall != 1) {
					t.Fatalf("point/data calls=%d/%d", owner.pointCall, owner.dataCall)
				}
				if cause.stateFree {
					requireStateFreeUnavailable(t, response)
				} else if response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnavailable || !response.HasState {
					t.Fatalf("response=%+v, want the stateful Unavailable refusal", response)
				}
				if server.frames.used.Load() != 0 {
					t.Fatalf("refused read left %d frame bytes reserved", server.frames.used.Load())
				}
			})
		}
	}
}

func TestReplicatedReadSourceGoneKeysOffTheContextNotTheErrorText(t *testing.T) {
	live := t.Context()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, release := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer release()
	aborted := newAbortedContext(t.Context(), errTestAttemptAborted)
	aborted.abort()
	for _, test := range []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{name: "canceled context, cancellation", ctx: canceled, err: context.Canceled, want: true},
		{name: "canceled context, executor cancellation", ctx: canceled, err: query.ErrCanceled, want: true},
		{name: "canceled context, wrapped", ctx: canceled, err: fmt.Errorf("scan: %w", context.Canceled), want: true},
		{name: "canceled context, other error", ctx: canceled, err: errors.New("corrupt page")},
		{name: "live context, cancellation", ctx: live, err: context.Canceled},
		{name: "expired context, deadline", ctx: expired, err: context.DeadlineExceeded},
		{name: "expired context, cancellation", ctx: expired, err: context.Canceled},
		{name: "aborted context, its cause", ctx: aborted, err: errTestAttemptAborted, want: true},
		{name: "aborted context, executor cancellation", ctx: aborted, err: query.ErrCanceled, want: true},
		{name: "aborted context, other error", ctx: aborted, err: errors.New("corrupt page")},
		{name: "live context, an abort cause", ctx: live, err: errTestAttemptAborted},
		{name: "owner closed", ctx: live, err: raftservice.ErrOwnerClosed, want: true},
		{name: "owner closed, wrapped", ctx: live, err: errors.Join(errors.New("read"), raftservice.ErrOwnerClosed), want: true},
	} {
		if got := replicatedReadSourceGone(test.ctx, test.err); got != test.want {
			t.Errorf("%s: gone=%v, want %v", test.name, got, test.want)
		}
	}
}

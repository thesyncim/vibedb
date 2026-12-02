package raftservice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// The production lane budget (cmd/vibedb-shard serve_rf3.go).
const (
	productionPendingReadItems = 64
	productionPendingReadBytes = 64 << 20
)

// admissionTestSource is a ReadSource that behaves like the replicated
// machine: it consults the admission with the located value's exact length
// and copies the value only after a successful admission.
type admissionTestSource struct {
	result replicatedstate.PointReadResult
	err    error
	copies atomic.Int64
	// fenceAfterAdmit makes the returned fence stale after a successful
	// admission, so the owner refuses the read after phase two.
	fenceAfterAdmit bool
	// staleOnce makes only the first call's fence stale.
	staleOnce atomic.Bool
}

func (source *admissionTestSource) PointReadAdmittedInto(
	_ replication.RelationID, _ []byte, _ uint64, _ int, dst []byte,
	admission replicatedstate.PointReadAdmission,
) (replicatedstate.PointReadResult, error) {
	if source.err != nil {
		return replicatedstate.PointReadResult{}, source.err
	}
	result := source.result
	if result.Found {
		if admission != nil && !admission.AdmitRead(len(result.Value)) {
			return replicatedstate.PointReadResult{}, replicatedstate.ErrPointReadNotAdmitted
		}
		source.copies.Add(1)
		result.Value = append(dst[:0], result.Value...)
	}
	if source.fenceAfterAdmit || source.staleOnce.CompareAndSwap(true, false) {
		result.Fence.Applied = 0
	}
	return result, nil
}

type admissionTestFixture struct {
	owner   *Owner
	source  *admissionTestSource
	request PointReadRequest
	stop    chan struct{}
	done    sync.WaitGroup
}

func newAdmissionTestFixture(
	t testing.TB, valueBytes int, items int, bytes int64,
) *admissionTestFixture {
	t.Helper()
	group := peerServerTestGroup()
	serving := ServingFence{Group: group, AllocationGeneration: 3,
		Command: CommandFence{ReplicaSetVersion: 7, ActivePolicyGeneration: 5,
			ProtectionEpoch: 6, OwnershipEpoch: 8, SchemaGeneration: 9,
			RelationManifestDigest: [32]byte{4}, RoutingVersion: 10, RouteGeneration: 11},
		MemberID: 2, StoreID: [16]byte{3}, NodeIncarnation: 4, Term: 5}
	source := &admissionTestSource{result: replicatedstate.PointReadResult{
		Fence: replicatedstate.SnapshotFence{Binding: replicatedstate.Binding{
			ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
			TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
			AllocationGeneration:  serving.AllocationGeneration,
			ShardIncarnation:      group.ShardIncarnation, GroupID: group.GroupID,
			ActivePolicyGeneration: serving.Command.ActivePolicyGeneration,
			ProtectionEpoch:        serving.Command.ProtectionEpoch,
			OwnershipEpoch:         serving.Command.OwnershipEpoch,
			SchemaGeneration:       serving.Command.SchemaGeneration,
			RoutingVersion:         serving.Command.RoutingVersion,
			RouteGeneration:        serving.Command.RouteGeneration,
		}, RelationManifestDigest: serving.Command.RelationManifestDigest,
			ReplicaSetVersion: serving.Command.ReplicaSetVersion, Applied: 9},
		Found: true, Value: make([]byte, valueBytes),
	}}
	fixture := &admissionTestFixture{
		owner: &Owner{state: ownerRunning, ingress: make(chan ownerRequest, items), limits: Limits{
			MaxIngressItems: items, MaxIngressBytes: int64(items) * 64,
			MaxPendingReadItems: items, MaxPendingReadBytes: bytes,
		}},
		source: source,
		// Callers size MaxValueBytes to the relation's document bound, not to
		// the row: the old charge used it as the per-read worst case.
		request: PointReadRequest{Fence: serving, Relation: 1, Key: []byte("k"),
			MinimumApplied: 9, MaxValueBytes: replication.MaxMutationValueBytes},
		stop: make(chan struct{}),
	}
	return fixture
}

// serve answers every owner authorization with reply until stopped.
func (fixture *admissionTestFixture) serve(reply func(ownerRequest) ownerReply) {
	fixture.done.Add(1)
	go func() {
		defer fixture.done.Done()
		for {
			select {
			case <-fixture.stop:
				return
			case request := <-fixture.owner.ingress:
				request.reply.send(reply(request))
				fixture.owner.release(request.bytes)
			}
		}
	}()
}

func (fixture *admissionTestFixture) authorized(request ownerRequest) ownerReply {
	return ownerReply{read: readAuthorization{
		source: fixture.source, minimumApplied: request.read.minimumApplied,
	}}
}

func (fixture *admissionTestFixture) close() {
	close(fixture.stop)
	fixture.done.Wait()
}

func (fixture *admissionTestFixture) assertDrained(t testing.TB) {
	t.Helper()
	if items, bytes := fixture.owner.pendingReadItems.Load(), fixture.owner.pendingReadBytes.Load(); items != 0 || bytes != 0 {
		t.Fatalf("pending reads not released: items=%d bytes=%d", items, bytes)
	}
}

func TestReadPointChargesTheLocatedValueNotTheRequestBound(t *testing.T) {
	const valueBytes = 100
	for _, linearizable := range []bool{false, true} {
		fixture := newAdmissionTestFixture(t, valueBytes, productionPendingReadItems, productionPendingReadBytes)
		fixture.serve(fixture.authorized)
		request := fixture.request
		request.Linearizable = linearizable
		result, lease, err := fixture.owner.ReadPoint(context.Background(), request)
		if err != nil || lease == nil || !result.Found || len(result.Value) != valueBytes {
			t.Fatalf("linearizable=%t result=%+v lease=%T err=%v", linearizable, result, lease, err)
		}
		valueCharge, _ := pointReadValueCharge(valueBytes)
		want := pointReadEncodedFrameFixedBytes + valueCharge
		if got := fixture.owner.pendingReadBytes.Load(); got != want || fixture.owner.pendingReadItems.Load() != 1 {
			t.Fatalf("linearizable=%t charged bytes=%d items=%d want bytes=%d items=1",
				linearizable, got, fixture.owner.pendingReadItems.Load(), want)
		}
		worst, _ := pointReadResponseCharge(request.MaxValueBytes)
		if want*100 > worst {
			t.Fatalf("small row charge %d is not far below the request-bound charge %d", want, worst)
		}
		lease.Release()
		lease.Release()
		fixture.assertDrained(t)
		fixture.close()
	}
}

func TestReadPointMissingRowChargesOnlyAdmission(t *testing.T) {
	fixture := newAdmissionTestFixture(t, 0, 1, pointReadEncodedFrameFixedBytes)
	fixture.source.result.Found = false
	fixture.source.result.Value = nil
	fixture.serve(fixture.authorized)
	defer fixture.close()
	result, lease, err := fixture.owner.ReadPoint(context.Background(), fixture.request)
	if err != nil || result.Found || lease == nil {
		t.Fatalf("result=%+v lease=%T err=%v", result, lease, err)
	}
	if got := fixture.owner.pendingReadBytes.Load(); got != pointReadEncodedFrameFixedBytes {
		t.Fatalf("missing row charged %d bytes, want %d", got, pointReadEncodedFrameFixedBytes)
	}
	lease.Release()
	fixture.assertDrained(t)
}

func TestReadPointRefusesAValueLargerThanTheRemainingBudgetWithoutCopying(t *testing.T) {
	const valueBytes = 1 << 20
	valueCharge, _ := pointReadValueCharge(valueBytes)
	// Phase one fits, phase two does not by one byte.
	budget := pointReadEncodedFrameFixedBytes + valueCharge - 1
	for _, linearizable := range []bool{false, true} {
		fixture := newAdmissionTestFixture(t, valueBytes, 2, budget)
		fixture.serve(fixture.authorized)
		request := fixture.request
		request.Linearizable = linearizable
		result, lease, err := fixture.owner.ReadPoint(context.Background(), request)
		if !errors.Is(err, ErrPendingReadsFull) || lease != nil || result.Value != nil {
			t.Fatalf("linearizable=%t result=%+v lease=%T err=%v", linearizable, result, lease, err)
		}
		if copies := fixture.source.copies.Load(); copies != 0 {
			t.Fatalf("linearizable=%t refused read copied the value %d times", linearizable, copies)
		}
		fixture.assertDrained(t)
		// The same read fits once the budget allows the exact charge.
		fixture.owner.limits.MaxPendingReadBytes = budget + 1
		result, lease, err = fixture.owner.ReadPoint(context.Background(), request)
		if err != nil || lease == nil || len(result.Value) != valueBytes {
			t.Fatalf("linearizable=%t exact budget result=%d lease=%T err=%v",
				linearizable, len(result.Value), lease, err)
		}
		lease.Release()
		fixture.assertDrained(t)
		fixture.close()
	}
}

func TestReadPointReleasesExactlyOnEveryFailurePath(t *testing.T) {
	const valueBytes = 4096
	cases := []struct {
		name  string
		setup func(*admissionTestFixture) (context.Context, func(ownerRequest) ownerReply)
		want  error
	}{
		{"source error", func(fixture *admissionTestFixture) (context.Context, func(ownerRequest) ownerReply) {
			fixture.source.err = replicatedstate.ErrReadBehind
			return context.Background(), fixture.authorized
		}, replicatedstate.ErrReadBehind},
		{"stale fence after admission", func(fixture *admissionTestFixture) (context.Context, func(ownerRequest) ownerReply) {
			fixture.source.fenceAfterAdmit = true
			return context.Background(), fixture.authorized
		}, ErrServingFence},
		{"leadership lost", func(fixture *admissionTestFixture) (context.Context, func(ownerRequest) ownerReply) {
			return context.Background(), func(ownerRequest) ownerReply {
				return ownerReply{err: raftmodel.ErrReadLeadershipLost}
			}
		}, raftmodel.ErrReadLeadershipLost},
		{"canceled", func(fixture *admissionTestFixture) (context.Context, func(ownerRequest) ownerReply) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, fixture.authorized
		}, context.Canceled},
	}
	for _, tc := range cases {
		for _, linearizable := range []bool{false, true} {
			fixture := newAdmissionTestFixture(t, valueBytes, 2, productionPendingReadBytes)
			ctx, reply := tc.setup(fixture)
			fixture.serve(reply)
			request := fixture.request
			request.Linearizable = linearizable
			_, lease, err := fixture.owner.ReadPoint(ctx, request)
			if !errors.Is(err, tc.want) || lease != nil {
				t.Fatalf("%s linearizable=%t lease=%T err=%v want %v", tc.name, linearizable, lease, err, tc.want)
			}
			fixture.close()
			fixture.assertDrained(t)
		}
	}
}

func TestReadPointReleasesADiscardedAuthorityAttemptBeforeRetrying(t *testing.T) {
	const valueBytes = 8192
	fixture := newAdmissionTestFixture(t, valueBytes, 1, productionPendingReadBytes)
	var calls atomic.Int64
	fixture.serve(func(request ownerRequest) ownerReply {
		reply := fixture.authorized(request)
		// The first authorization is the authority fast path; its value is
		// discarded because the source returns a stale fence once.
		reply.read.authorityFast = calls.Add(1) == 1
		return reply
	})
	defer fixture.close()
	// The first attempt copies a value under a fence that is stale; the
	// retry serves a fresh one. Both attempts charge; the first charge is
	// returned before the retry, so the two never overlap.
	fixture.source.staleOnce.Store(true)
	var maxCharged atomic.Int64
	observe := func(owner *Owner, total int64) {
		if owner == fixture.owner && total > maxCharged.Load() {
			maxCharged.Store(total)
		}
	}
	pendingReadBytesReservedHook.Store(&observe)
	defer pendingReadBytesReservedHook.Store(nil)
	request := fixture.request
	request.Linearizable = true
	result, lease, err := fixture.owner.ReadPoint(context.Background(), request)
	if err != nil || lease == nil || len(result.Value) != valueBytes || calls.Load() != 2 {
		t.Fatalf("result=%d lease=%T calls=%d err=%v", len(result.Value), lease, calls.Load(), err)
	}
	valueCharge, _ := pointReadValueCharge(valueBytes)
	want := pointReadEncodedFrameFixedBytes + valueCharge
	if got := fixture.owner.pendingReadBytes.Load(); got != want {
		t.Fatalf("after retry charged=%d want one value charge %d", got, want)
	}
	if maxCharged.Load() != want {
		t.Fatalf("attempts overlapped: high-water %d want %d", maxCharged.Load(), want)
	}
	lease.Release()
	fixture.assertDrained(t)
}

// TestReadPointAdmitsTheProductionItemBudgetOfSmallRows pins the measured
// regression: under the production lane budget, 64 concurrent small-row
// reads must all admit. The request-bound charge admitted only seven.
func TestReadPointAdmitsTheProductionItemBudgetOfSmallRows(t *testing.T) {
	const valueBytes = 200
	worst, _ := pointReadResponseCharge(replication.MaxMutationValueBytes)
	if oldLimit := productionPendingReadBytes / worst; oldLimit >= productionPendingReadItems/4 {
		t.Fatalf("request-bound charge admitted %d reads; the regression premise changed", oldLimit)
	}
	fixture := newAdmissionTestFixture(t, valueBytes, productionPendingReadItems, productionPendingReadBytes)
	fixture.serve(fixture.authorized)
	defer fixture.close()
	leases := make([]PointReadLease, productionPendingReadItems)
	errs := make([]error, productionPendingReadItems)
	var wait sync.WaitGroup
	for index := range leases {
		wait.Add(1)
		go func() {
			defer wait.Done()
			request := fixture.request
			request.Linearizable = index%2 == 0
			_, leases[index], errs[index] = fixture.owner.ReadPoint(context.Background(), request)
		}()
	}
	wait.Wait()
	for index, err := range errs {
		if err != nil || leases[index] == nil {
			t.Fatalf("read %d of %d refused while all are held: lease=%T err=%v",
				index, len(leases), leases[index], err)
		}
	}
	if items := fixture.owner.pendingReadItems.Load(); items != productionPendingReadItems {
		t.Fatalf("held items=%d want %d", items, productionPendingReadItems)
	}
	// The item budget, not bytes, is now the bound for small rows.
	if _, extra, err := fixture.owner.ReadPoint(context.Background(), fixture.request); !errors.Is(err, ErrPendingReadsFull) || extra != nil {
		t.Fatalf("read beyond the item budget lease=%T err=%v", extra, err)
	}
	for _, lease := range leases {
		lease.Release()
	}
	fixture.assertDrained(t)
}

// TestReadPointLargeValuesNeverExceedTheByteBudget runs concurrent readers of
// values that do not all fit and checks, through every successful
// reservation, that the admitted total never exceeds MaxPendingReadBytes.
func TestReadPointLargeValuesNeverExceedTheByteBudget(t *testing.T) {
	const (
		valueBytes = 1 << 20
		readers    = 16
		rounds     = 20
	)
	valueCharge, _ := pointReadValueCharge(valueBytes)
	perRead := pointReadEncodedFrameFixedBytes + valueCharge
	budget := 3*perRead + perRead/2
	fixture := newAdmissionTestFixture(t, valueBytes, readers, budget)
	fixture.serve(fixture.authorized)
	defer fixture.close()
	var highWater atomic.Int64
	observe := func(owner *Owner, total int64) {
		if owner != fixture.owner {
			return
		}
		for {
			current := highWater.Load()
			if total <= current || highWater.CompareAndSwap(current, total) {
				return
			}
		}
	}
	pendingReadBytesReservedHook.Store(&observe)
	defer pendingReadBytesReservedHook.Store(nil)
	var admitted, refused atomic.Int64
	var wait sync.WaitGroup
	for reader := 0; reader < readers; reader++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for round := 0; round < rounds; round++ {
				request := fixture.request
				request.Linearizable = (reader+round)%2 == 0
				result, lease, err := fixture.owner.ReadPoint(context.Background(), request)
				switch {
				case err == nil:
					if len(result.Value) != valueBytes {
						t.Errorf("value bytes=%d", len(result.Value))
					}
					admitted.Add(1)
					lease.Release()
				case errors.Is(err, ErrPendingReadsFull):
					refused.Add(1)
				default:
					t.Errorf("unexpected error %v", err)
				}
			}
		}()
	}
	wait.Wait()
	if got := highWater.Load(); got > budget {
		t.Fatalf("admitted pending-read bytes reached %d above budget %d", got, budget)
	}
	if admitted.Load() == 0 {
		t.Fatal("no large read was admitted")
	}
	t.Logf("admitted=%d refused=%d high-water=%d budget=%d", admitted.Load(), refused.Load(), highWater.Load(), budget)
	fixture.assertDrained(t)
}

// TestReadPointAdmissionAddsNoAllocations measures the follower point read
// end to end, including the fake owner lane. The two-phase lease is the same
// single response-lease allocation the read made before, now taken at
// admission, and AdmitRead passes it as an interface without boxing.
func TestReadPointAdmissionAddsNoAllocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector changes allocation counts")
	}
	for _, found := range []bool{true, false} {
		fixture := newAdmissionTestFixture(t, 128, 1, productionPendingReadBytes)
		fixture.source.result.Found = found
		fixture.serve(fixture.authorized)
		read := func() {
			_, lease, err := fixture.owner.ReadPoint(context.Background(), fixture.request)
			if err != nil {
				t.Fatal(err)
			}
			lease.Release()
		}
		read()
		// Key copy and lease, plus the source's value copy when found.
		want := 2.0
		if found {
			want = 3
		}
		allocs := testing.AllocsPerRun(500, read)
		if allocs > want {
			t.Fatalf("found=%t ReadPoint allocs=%.1f want <= %.0f", found, allocs, want)
		}
		t.Logf("found=%t allocs/read=%.1f", found, allocs)
		fixture.close()
		fixture.assertDrained(t)
	}
}

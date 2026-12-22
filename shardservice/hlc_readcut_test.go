package shardservice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

func TestReadCutWireRoundTripAndBackwardCompat(t *testing.T) {
	baseReq := ownedRequest(`SELECT id FROM docs`)
	baseReq.ExecutionMode = ExecutionReadOnly
	baseBytes, err := EncodeRequestBytes(baseReq)
	if err != nil {
		t.Fatalf("EncodeRequestBytes(zero ReadCut) = %v", err)
	}
	baseFrameBytes, err := RequestFrameBytes(baseReq)
	if err != nil {
		t.Fatalf("RequestFrameBytes(zero ReadCut) = %v", err)
	}
	if len(baseBytes) != baseFrameBytes {
		t.Fatalf("zero ReadCut frame len = %d, RequestFrameBytes = %d", len(baseBytes), baseFrameBytes)
	}

	ts := hlc.Timestamp{WallTime: 1_700_000_000_123_456_789, Logical: 42}
	withCut := ownedRequest(`SELECT id FROM docs`)
	withCut.ExecutionMode = ExecutionReadOnly
	withCut.ReadCut = ts
	cutBytes, err := EncodeRequestBytes(withCut)
	if err != nil {
		t.Fatalf("EncodeRequestBytes(with ReadCut) = %v", err)
	}
	cutFrameBytes, err := RequestFrameBytes(withCut)
	if err != nil {
		t.Fatalf("RequestFrameBytes(with ReadCut) = %v", err)
	}
	if len(cutBytes) != cutFrameBytes {
		t.Fatalf("with ReadCut frame len = %d, RequestFrameBytes = %d", len(cutBytes), cutFrameBytes)
	}
	// Present ReadCut adds exactly 1 marker byte + 12 HLC timestamp bytes.
	if diff := len(cutBytes) - len(baseBytes); diff != 1+hlc.BinarySize {
		t.Fatalf("ReadCut wire overhead = %d bytes, want %d", diff, 1+hlc.BinarySize)
	}

	decoded, err := DecodeRequest(bytes.NewReader(cutBytes))
	if err != nil {
		t.Fatalf("DecodeRequest(with ReadCut) = %v", err)
	}
	if !decoded.ReadCut.Equal(ts) {
		t.Fatalf("decoded ReadCut = %v, want %v", decoded.ReadCut, ts)
	}

	// Response ObservedTimestamp: 0 bytes when absent, 13 bytes when present.
	respZero := RowsResponse([]Column{{Name: "id", TypeOID: 25}}, colwire.Rows{})
	var zeroBuf bytes.Buffer
	if err := EncodeResponse(&zeroBuf, respZero); err != nil {
		t.Fatalf("EncodeResponse(zero) = %v", err)
	}
	respObs := RowsResponse([]Column{{Name: "id", TypeOID: 25}}, colwire.Rows{})
	respObs.SetObservedTimestamp(ts)
	var obsBuf bytes.Buffer
	if err := EncodeResponse(&obsBuf, respObs); err != nil {
		t.Fatalf("EncodeResponse(obs) = %v", err)
	}
	if diff := obsBuf.Len() - zeroBuf.Len(); diff != 1+hlc.BinarySize {
		t.Fatalf("ObservedTimestamp wire overhead = %d bytes, want %d", diff, 1+hlc.BinarySize)
	}
	decResp, err := DecodeResponse(bytes.NewReader(obsBuf.Bytes()))
	if err != nil {
		t.Fatalf("DecodeResponse(obs) = %v", err)
	}
	if !decResp.ObservedTimestamp().Equal(ts) {
		t.Fatalf("decoded ObservedTimestamp = %v, want %v", decResp.ObservedTimestamp(), ts)
	}

	// Canonical enforcement: encoding an explicit zero timestamp after readCutMarker must fail closed.
	badFrame := append([]byte(nil), baseBytes...)
	badFrame = append(badFrame, readCutMarker)
	badFrame = (hlc.Timestamp{}).AppendBinary(badFrame)
	// Update 4-byte length field (bytes 1..5 = len(badFrame)-1).
	n := uint32(len(badFrame) - 1)
	badFrame[1], badFrame[2], badFrame[3], badFrame[4] = byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	if _, err := DecodeRequest(bytes.NewReader(badFrame)); !errors.Is(err, errBadReadCut) {
		t.Fatalf("DecodeRequest(zero ReadCut marker) err = %v, want %v", err, errBadReadCut)
	}
}

func TestServerReadStaleClosedTimestampAdmission(t *testing.T) {
	tracker := hlc.NewClosedTimestampTracker()
	const groupID = uint64(42)
	srv, _ := newServer(t, Options{
		ClosedTimestamps:       tracker,
		ClosedTimestampGroupID: groupID,
	})
	conn := dial(t, srv)
	exec(t, conn, ownedRequest(ddlDocs))
	exec(t, conn, ownedRequest(
		`INSERT INTO docs (id, name, n) VALUES (?, ?, ?)`,
		StringParam("a"), StringParam("Ada"), NumberParam("7"),
	))

	t1 := hlc.Timestamp{WallTime: 1000, Logical: 0}
	t2 := hlc.Timestamp{WallTime: 2000, Logical: 5}
	t3 := hlc.Timestamp{WallTime: 2000, Logical: 6}

	// Before any closed timestamp is established, ReadStale must fail closed.
	req := ownedRequest(`SELECT id FROM docs WHERE id = 'a'`)
	req.ExecutionMode = ExecutionReadOnly
	req.ReadPolicy = ReadStale
	req.ReadCut = t1
	if resp := roundTrip(t, conn, req); resp.Kind != ResponseError || resp.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("unclosed ReadStale = %+v, want ErrorReadCutNotClosed", resp)
	}

	// Advance closed timestamp to t2.
	if !srv.AdvanceClosedTimestamp(t2) {
		t.Fatal("AdvanceClosedTimestamp(t2) = false, want true")
	}

	// ReadCut <= ClosedTimestamp (strictly less) succeeds.
	req.ReadCut = t1
	resp := roundTrip(t, conn, req)
	if resp.Kind != ResponseRows || resp.Rows.Len() != 1 {
		t.Fatalf("ReadStale(t1 <= t2) = %+v, want 1 row", resp)
	}
	if !resp.ObservedTimestamp().Equal(t1) {
		t.Fatalf("ReadStale(t1) ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), t1)
	}

	// ReadCut == ClosedTimestamp succeeds.
	req.ReadCut = t2
	resp = roundTrip(t, conn, req)
	if resp.Kind != ResponseRows || resp.Rows.Len() != 1 {
		t.Fatalf("ReadStale(t2 == t2) = %+v, want 1 row", resp)
	}
	if !resp.ObservedTimestamp().Equal(t2) {
		t.Fatalf("ReadStale(t2) ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), t2)
	}

	// Empty ReadCut uses ClosedTimestamp directly.
	req.ReadCut = hlc.Timestamp{}
	resp = roundTrip(t, conn, req)
	if resp.Kind != ResponseRows || resp.Rows.Len() != 1 {
		t.Fatalf("ReadStale(empty) = %+v, want 1 row", resp)
	}
	if !resp.ObservedTimestamp().Equal(t2) {
		t.Fatalf("ReadStale(empty) ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), t2)
	}

	// ReadCut > ClosedTimestamp must be rejected with ErrorReadCutNotClosed.
	req.ReadCut = t3
	if resp := roundTrip(t, conn, req); resp.Kind != ResponseError || resp.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("ReadStale(t3 > t2) = %+v, want ErrorReadCutNotClosed", resp)
	}
}

func TestServerReadSessionCausalOrdering(t *testing.T) {
	var phys atomic.Int64
	phys.Store(10_000_000_000)
	clock := hlc.NewClock(phys.Load, 500*time.Millisecond)

	srv, _ := newServer(t, Options{Clock: clock})
	conn := dial(t, srv)
	exec(t, conn, ownedRequest(ddlDocs))
	exec(t, conn, ownedRequest(
		`INSERT INTO docs (id, name, n) VALUES (?, ?, ?)`,
		StringParam("k1"), StringParam("Grace"), NumberParam("10"),
	))

	// Request a ReadSession with a remote ReadCut slightly ahead of local physical clock.
	remoteCut := hlc.Timestamp{WallTime: phys.Load() + int64(50*time.Millisecond), Logical: 3}
	req := ownedRequest(`SELECT id, n FROM docs WHERE id = 'k1'`)
	req.ExecutionMode = ExecutionReadOnly
	req.ReadPolicy = ReadSession
	req.ReadCut = remoteCut

	resp1 := roundTrip(t, conn, req)
	if resp1.Kind != ResponseRows || resp1.Rows.Len() != 1 {
		t.Fatalf("ReadSession #1 = %+v, want 1 row", resp1)
	}
	obs1 := resp1.ObservedTimestamp()
	if !remoteCut.Less(obs1) {
		t.Fatalf("ReadSession #1 ObservedTimestamp = %v, want strictly > %v", obs1, remoteCut)
	}
	if !remoteCut.Less(clock.Peek()) {
		t.Fatalf("server clock after ReadSession = %v, want strictly > %v", clock.Peek(), remoteCut)
	}

	// Update the row, then chain a second ReadSession at obs1 to verify read-your-writes + monotonicity.
	exec(t, conn, ownedRequest(
		`UPDATE docs SET "$doc" = ? WHERE id = 'k1'`,
		DocumentParam(`{"id":"k1","name":"Grace","n":11}`),
	))
	req.ReadCut = obs1
	resp2 := roundTrip(t, conn, req)
	if resp2.Kind != ResponseRows || resp2.Rows.Len() != 1 {
		t.Fatalf("ReadSession #2 = %+v, want 1 row", resp2)
	}
	if got := cellText(t, resp2, 0, 1); got != `11` {
		t.Fatalf("ReadSession #2 n = %s, want 11", got)
	}
	obs2 := resp2.ObservedTimestamp()
	if !obs1.Less(obs2) {
		t.Fatalf("ReadSession #2 ObservedTimestamp = %v, want strictly > %v", obs2, obs1)
	}

	// A ReadCut exceeding MaxOffset fails closed without mutating local clock.
	beforeOverflow := clock.Peek()
	req.ReadCut = hlc.Timestamp{WallTime: phys.Load() + int64(2*time.Second), Logical: 0}
	resp3 := roundTrip(t, conn, req)
	if resp3.Kind != ResponseError || resp3.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("ReadSession(offset exceeded) = %+v, want ErrorReadCutNotClosed", resp3)
	}
	if !clock.Peek().Equal(beforeOverflow) {
		t.Fatalf("clock mutated on rejected ReadSession: got %v, want %v", clock.Peek(), beforeOverflow)
	}
}

// followerTestOwner is a ReplicatedServer owner representing a Raft FOLLOWER
// (LeaderID != MemberID): linearizable ReadIndex fails with ErrNotLeader, while
// ReadFollowerData serves local snapshots without ReadIndex.
type followerTestOwner struct {
	state            raftservice.ServingState
	readIndexCalls   atomic.Int64
	followerCutCalls atomic.Int64
	followerErr      error
	// source, when set, replaces the sentinel read source handed to execution.
	source interface {
		NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
	}
}

func (o *followerTestOwner) Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
	return o.state, nil
}
func (o *followerTestOwner) SubmitOwned(context.Context, raftservice.ServingFence, []byte) (raftservice.Result, error) {
	return raftservice.Result{}, raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ApplyMembership(context.Context, raftservice.MembershipRequest) error {
	return raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ReadPoint(context.Context, raftservice.PointReadRequest) (raftservice.PointReadResult, raftservice.PointReadLease, error) {
	return raftservice.PointReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ReadTransaction(context.Context, raftservice.TransactionReadRequest) (raftservice.TransactionReadResult, raftservice.TransactionReadLease, error) {
	return raftservice.TransactionReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ReadRequestLedger(context.Context, raftservice.RequestLedgerReadRequest) (raftservice.RequestLedgerReadResult, raftservice.RequestLedgerReadLease, error) {
	return raftservice.RequestLedgerReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ReadExecutionPin(context.Context, raftservice.ExecutionPinReadRequest) (raftservice.ExecutionPinReadResult, raftservice.ExecutionPinReadLease, error) {
	return raftservice.ExecutionPinReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ReadRouteGate(context.Context, raftservice.RouteGateReadRequest) (raftservice.RouteGateReadResult, raftservice.RouteGateReadLease, error) {
	return raftservice.RouteGateReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerTestOwner) ReadLinearizableDataInto(context.Context, raftservice.LinearizableDataReadRequest, *raftservice.LinearizableDataReadCut) error {
	o.readIndexCalls.Add(1)
	return raftmodel.ErrNotLeader
}

// ReadFollowerData admits readCut against the closed timestamp the replica
// published, as the raftservice owner does.
func (o *followerTestOwner) ReadFollowerData(_ context.Context, _ raftservice.ServingFence, readCut hlc.Timestamp) (*ReplicatedFollowerDataCut, error) {
	o.followerCutCalls.Add(1)
	if o.followerErr != nil {
		return nil, o.followerErr
	}
	if closed := o.state.Status.ClosedTimestamp; closed.IsEmpty() || !readCut.LessEq(closed) {
		return nil, raftservice.ErrReadCutNotClosed
	}
	cut := &ReplicatedFollowerDataCut{
		State:  o.state,
		Source: followerSentinelReadSource{},
		Data:   &replicatedstate.DataReadCut{},
	}
	if o.source != nil {
		cut.Source = o.source
	}
	return cut, nil
}

var errFollowerSnapshotReached = errors.New("follower snapshot reached without ReadIndex")

type followerSentinelReadSource struct{}

func (followerSentinelReadSource) NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error) {
	return nil, errFollowerSnapshotReached
}

func TestReplicatedServerFollowerReadStaleWithoutReadIndex(t *testing.T) {
	state := testReplicatedServingState()
	state.Identity.Distribution, state.Identity.Shard = "data", "all"
	// Make this replica explicitly a FOLLOWER (MemberID=2, LeaderID=1).
	state.Identity.MemberID = 2
	state.Status.MemberID = 2
	state.Status.LeaderID = 1
	state.Status.Applied = 10

	owner := &followerTestOwner{state: state}
	server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	makeReq := func(policy ReadPolicy, cut hlc.Timestamp) (*ReplicatedRequest, *ShardRequest) {
		inner := &ShardRequest{
			Authority: authority, SQL: `SELECT 1`,
			Distribution:         distribution.DistributionName(state.Identity.Distribution),
			Shard:                distribution.ShardID(state.Identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(state.Identity.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(state.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(state.Command.OwnershipEpoch),
			ReadPolicy:           policy,
			ReadCut:              cut,
			ExecutionMode:        ExecutionReadOnly,
			MaxRows:              1,
			MaxResultBytes:       MaxReplicatedSQLResultBytes,
		}
		req := &ReplicatedRequest{
			Operation:     ReplicatedQueryLeader,
			Authority:     authority,
			Capability:    serviceauthz.CapabilityDataRead,
			Fence:         replicatedWireState(state).Fence,
			MaxValueBytes: MaxReplicatedSQLResultBytes,
		}
		return req, inner
	}

	t1 := hlc.Timestamp{WallTime: 5_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 5_000, Logical: 2}

	// 1) With nothing closed, ReadStale fails closed with ErrorReadCutNotClosed
	//    from the follower read, and ReadIndex is never invoked.
	req, inner := makeReq(ReadStale, t1)
	resp := server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
		resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("unclosed follower ReadStale = %+v (sql=%+v), want ErrorReadCutNotClosed", resp, resp.sqlResult)
	}
	if owner.readIndexCalls.Load() != 0 || owner.followerCutCalls.Load() != 1 {
		t.Fatalf("unclosed ReadStale calls: readIndex=%d follower=%d, want 0/1",
			owner.readIndexCalls.Load(), owner.followerCutCalls.Load())
	}

	// 2) The replica publishes t1 as closed: ReadStale at t1 bypasses ReadIndex
	//    and is served by ReadFollowerData on the follower.
	owner.state.Status.ClosedTimestamp = t1
	req, inner = makeReq(ReadStale, t1)
	resp = server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil {
		t.Fatalf("admitted follower ReadStale = %+v, want ReplicatedQueryResult", resp)
	}
	if owner.readIndexCalls.Load() != 0 {
		t.Fatalf("admitted follower ReadStale called ReadIndex %d times, want 0", owner.readIndexCalls.Load())
	}
	if owner.followerCutCalls.Load() != 2 {
		t.Fatalf("admitted follower ReadStale called ReadFollowerData %d times, want 2", owner.followerCutCalls.Load())
	}

	// 3) ReadStale at t2 > t1 fails closed with ErrorReadCutNotClosed.
	req, inner = makeReq(ReadStale, t2)
	resp = server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
		resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("future follower ReadStale = %+v (sql=%+v), want ErrorReadCutNotClosed", resp, resp.sqlResult)
	}
	if owner.readIndexCalls.Load() != 0 || owner.followerCutCalls.Load() != 3 {
		t.Fatalf("future ReadStale calls: readIndex=%d follower=%d, want 0/3",
			owner.readIndexCalls.Load(), owner.followerCutCalls.Load())
	}

	// 4) ReadStrong on the same follower still requires ReadIndex and returns ReplicatedNotLeader.
	req, inner = makeReq(ReadStrong, hlc.Timestamp{})
	resp = server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
	if resp.Kind != ReplicatedNotLeader {
		t.Fatalf("follower ReadStrong = %+v, want ReplicatedNotLeader", resp)
	}
	if owner.readIndexCalls.Load() != 1 {
		t.Fatalf("follower ReadStrong readIndexCalls = %d, want 1", owner.readIndexCalls.Load())
	}

	// 5) Invalid/unknown ReadPolicy still fails closed with ErrorUnsupportedReadPolicy.
	req, inner = makeReq(ReadPolicy(99), hlc.Timestamp{})
	resp = server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
		resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != ErrorUnsupportedReadPolicy {
		t.Fatalf("unknown ReadPolicy = %+v (sql=%+v), want ErrorUnsupportedReadPolicy", resp, resp.sqlResult)
	}
}

func TestServerReadPolicyConcurrentRace(t *testing.T) {
	tracker := hlc.NewClosedTimestampTracker()
	srv, _ := newServer(t, Options{ClosedTimestamps: tracker, ClosedTimestampGroupID: 99})
	initConn := dial(t, srv)
	exec(t, initConn, ownedRequest(ddlDocs))
	exec(t, initConn, ownedRequest(
		`INSERT INTO docs (id, name, n) VALUES (?, ?, ?)`,
		StringParam("r1"), StringParam("Race"), NumberParam("1"),
	))
	baseTS := hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 1}
	srv.AdvanceClosedTimestamp(baseTS)

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn := dial(t, srv)
			for iter := range 20 {
				req := ownedRequest(`SELECT id FROM docs WHERE id = 'r1'`)
				req.ExecutionMode = ExecutionReadOnly
				switch (id + iter) % 3 {
				case 0:
					req.ReadPolicy = ReadStrong
					req.ReadCut = hlc.Timestamp{WallTime: baseTS.WallTime, Logical: int32(iter + 1)}
				case 1:
					req.ReadPolicy = ReadSession
					req.ReadCut = hlc.Timestamp{WallTime: baseTS.WallTime, Logical: int32(iter + 1)}
				case 2:
					req.ReadPolicy = ReadStale
					req.ReadCut = baseTS
				}
				resp := roundTrip(t, conn, req)
				if resp.Kind != ResponseRows || resp.Rows.Len() != 1 {
					t.Errorf("goroutine %d iter %d policy %s = %+v, want 1 row", id, iter, req.ReadPolicy, resp)
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int32(2); i <= 40; i++ {
			srv.AdvanceClosedTimestamp(hlc.Timestamp{WallTime: baseTS.WallTime, Logical: i})
		}
	}()
	wg.Wait()
}

func TestServerSharedClosedTimestampTrackerShardIsolation(t *testing.T) {
	sharedTracker := hlc.NewClosedTimestampTracker()

	ownA := Ownership{
		Distribution:         "docs",
		Shard:                "-80",
		AllocationGeneration: 1,
		RoutingVersion:       1,
		Epoch:                1,
	}
	ownB := Ownership{
		Distribution:         "docs",
		Shard:                "80-",
		AllocationGeneration: 1,
		RoutingVersion:       1,
		Epoch:                1,
	}
	if ShardClosedTimestampGroupID(ownA) == ShardClosedTimestampGroupID(ownB) {
		t.Fatalf("distinct shards collided on default ClosedTimestampGroupID: %d", ShardClosedTimestampGroupID(ownA))
	}

	openOwned := func(own Ownership, name string) *Server {
		db, err := sqldriver.InitializeShardStore(filepath.Join(t.TempDir(), name), sqldriver.ShardStoreBinding{
			Distribution: own.Distribution, Shard: own.Shard, AllocationGeneration: own.AllocationGeneration,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		srv, err := NewServer(db, own, Options{ClosedTimestamps: sharedTracker})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		return srv
	}
	srvA := openOwned(ownA, "shardA.vdb")
	srvB := openOwned(ownB, "shardB.vdb")

	ts := hlc.Timestamp{WallTime: 5_000, Logical: 1}
	if !srvA.AdvanceClosedTimestamp(ts) {
		t.Fatal("srvA.AdvanceClosedTimestamp = false, want true")
	}

	connA := dial(t, srvA)
	reqA := &ShardRequest{
		SQL: `SELECT 1`, Distribution: ownA.Distribution, Shard: ownA.Shard,
		AllocationGeneration: ownA.AllocationGeneration, RoutingVersion: ownA.RoutingVersion,
		OwnershipEpoch: ownA.Epoch, ReadPolicy: ReadStale, ReadCut: ts,
		ExecutionMode: ExecutionReadOnly, MaxRows: 1, MaxResultBytes: 1 << 20,
	}
	if resp := roundTrip(t, connA, reqA); resp.Kind != ResponseRows {
		t.Fatalf("srvA ReadStale = %+v, want ResponseRows", resp)
	}

	connB := dial(t, srvB)
	reqB := &ShardRequest{
		SQL: `SELECT 1`, Distribution: ownB.Distribution, Shard: ownB.Shard,
		AllocationGeneration: ownB.AllocationGeneration, RoutingVersion: ownB.RoutingVersion,
		OwnershipEpoch: ownB.Epoch, ReadPolicy: ReadStale, ReadCut: ts,
		ExecutionMode: ExecutionReadOnly, MaxRows: 1, MaxResultBytes: 1 << 20,
	}
	if resp := roundTrip(t, connB, reqB); resp.Kind != ResponseError || resp.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("srvB ReadStale = %+v, want ErrorReadCutNotClosed (shard isolation violated)", resp)
	}
}

type fusedReadSessionTestOwner struct {
	followerTestOwner
}

func (o *fusedReadSessionTestOwner) ReadLinearizablePointInto(context.Context, raftservice.LinearizablePointReadRequest, *raftservice.LinearizablePointReadCut) error {
	o.readIndexCalls.Add(1)
	return raftmodel.ErrNotLeader
}

func TestReplicatedServerFusedQueryReadSessionOffsetExceededReturnsTypedError(t *testing.T) {
	state := testReplicatedServingState()
	state.Identity.Distribution, state.Identity.Shard = "data", "all"
	state.Status.Applied = 10

	owner := &fusedReadSessionTestOwner{followerTestOwner: followerTestOwner{state: state}}
	server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var phys atomic.Int64
	phys.Store(10_000_000_000)
	server.BindHLCClock(hlc.NewClock(phys.Load, 500*time.Millisecond))

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	inner := &ShardRequest{
		Authority: authority, SQL: `SELECT 1`,
		Distribution:         distribution.DistributionName(state.Identity.Distribution),
		Shard:                distribution.ShardID(state.Identity.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(state.Identity.AllocationGeneration),
		RoutingVersion:       distribution.RoutingVersion(state.Command.RoutingVersion),
		OwnershipEpoch:       distribution.OwnershipEpoch(state.Command.OwnershipEpoch),
		ReadPolicy:           ReadSession,
		ReadCut:              hlc.Timestamp{WallTime: phys.Load() + int64(2*time.Second), Logical: 0},
		ExecutionMode:        ExecutionReadOnly,
		MaxRows:              1,
		MaxResultBytes:       MaxReplicatedSQLResultBytes,
	}
	req := &ReplicatedRequest{
		Operation:     ReplicatedQueryLeader,
		Authority:     authority,
		Capability:    serviceauthz.CapabilityDataRead,
		Fence:         replicatedWireState(state).Fence,
		MaxValueBytes: MaxReplicatedSQLResultBytes,
	}

	resp := server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
		resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("fused ReadSession offset-exceeded = %+v (sql=%+v), want ReplicatedQueryResult(ErrorReadCutNotClosed)",
			resp, resp.sqlResult)
	}
	if owner.readIndexCalls.Load() != 0 {
		t.Fatalf("rejected ReadSession called ReadIndex %d times, want 0", owner.readIndexCalls.Load())
	}
}

func TestStampEncodedSQLObservedTimestampRoundTrip(t *testing.T) {
	base := RowsResponse([]Column{{Name: "id", TypeOID: 25}}, colwire.Rows{})
	var buf bytes.Buffer
	if err := EncodeResponse(&buf, base); err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	ts := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 99}
	stamped, err := stampEncodedSQLObservedTimestamp(buf.Bytes(), ts, MaxReplicatedSQLResultBytes)
	if err != nil {
		t.Fatalf("stampEncodedSQLObservedTimestamp: %v", err)
	}
	decoded, err := DecodeReplicatedSQLResponse(stamped)
	if err != nil {
		t.Fatalf("DecodeReplicatedSQLResponse: %v", err)
	}
	if !decoded.ObservedTimestamp().Equal(ts) {
		t.Fatalf("decoded ObservedTimestamp = %v, want %v", decoded.ObservedTimestamp(), ts)
	}
	if _, err := stampEncodedSQLObservedTimestamp(buf.Bytes(), ts, len(buf.Bytes())+4); !errors.Is(err, errSQLReadFrameBound) {
		t.Fatalf("tight limit err = %v, want %v", err, errSQLReadFrameBound)
	}
}

func BenchmarkEncodeDecodeReadCutWarm(b *testing.B) {
	req := ownedRequest(`SELECT id FROM docs WHERE id = ?`, StringParam("a"))
	req.ExecutionMode = ExecutionReadOnly
	req.ReadPolicy = ReadSession
	req.ReadCut = hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 7}

	var enc FrameEncoder
	if err := enc.EncodeRequest(io.Discard, req); err != nil {
		b.Fatalf("warmup EncodeRequest: %v", err)
	}
	raw, err := EncodeRequestBytes(req)
	if err != nil {
		b.Fatalf("EncodeRequestBytes: %v", err)
	}
	body := raw[5:] // strip 1-byte tag + 4-byte frame length

	b.Run("Encode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := enc.EncodeRequest(io.Discard, req); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DecodeWarm", func(b *testing.B) {
		var dst ShardRequest
		b.ReportAllocs()
		for b.Loop() {
			dst = ShardRequest{}
			if err := decodeRequestBody(body, &dst); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ReadCutFieldCodec", func(b *testing.B) {
		ts := req.ReadCut
		var encBuf encbuf
		encBuf.b = make([]byte, 0, 1+hlc.BinarySize)
		b.ReportAllocs()
		for b.Loop() {
			encBuf.b = encBuf.b[:0]
			encBuf.u8(readCutMarker)
			encBuf.hlcTimestamp(ts)
			d := deccur{b: encBuf.b[1:]}
			got := d.hlcTimestamp()
			if d.bad() || !got.Equal(ts) {
				b.Fatalf("roundtrip = (%v, %v)", got, d.why)
			}
		}
	})
}

func BenchmarkAdmitFollowerReadCut(b *testing.B) {
	tracker := hlc.NewClosedTimestampTracker()
	const groupID = uint64(777)
	closedTS := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 100}
	tracker.Advance(groupID, closedTS)

	admittedCut := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 50}
	rejectedCut := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 101}

	b.Run("Admitted", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cut, err := admitFollowerReadCut(tracker, groupID, admittedCut)
			if err != nil || !cut.IsClosed() {
				b.Fatalf("admitFollowerReadCut = (%v, %v)", cut, err)
			}
		}
	})

	b.Run("Rejected", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := admitFollowerReadCut(tracker, groupID, rejectedCut)
			if !errors.Is(err, ErrReadCutNotClosed) {
				b.Fatalf("admitFollowerReadCut err = %v", err)
			}
		}
	})
}

func TestShardRequestReadCutJSONOmitZero(t *testing.T) {
	codecs := []struct {
		name      string
		marshal   func(*ShardRequest) ([]byte, error)
		unmarshal func([]byte, *ShardRequest) error
	}{
		{"encoding/json", func(r *ShardRequest) ([]byte, error) { return json.Marshal(r) }, func(b []byte, r *ShardRequest) error { return json.Unmarshal(b, r) }},
		{"vibejson", vibejson.Marshal[ShardRequest], vibejson.Unmarshal[ShardRequest]},
	}

	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			zero := ownedRequest(`SELECT id FROM docs`)
			rawZero, err := codec.marshal(zero)
			if err != nil {
				t.Fatalf("marshal zero ReadCut: %v", err)
			}
			if bytes.Contains(rawZero, []byte(`"ReadCut"`)) {
				t.Fatalf("zero ReadCut must be omitted from JSON, got %s", rawZero)
			}
			var decodedZero ShardRequest
			if err := codec.unmarshal(rawZero, &decodedZero); err != nil {
				t.Fatalf("unmarshal zero ReadCut: %v", err)
			}
			if !decodedZero.ReadCut.IsEmpty() {
				t.Fatalf("decoded zero ReadCut = %+v, want zero", decodedZero.ReadCut)
			}

			for _, ts := range []hlc.Timestamp{
				{WallTime: 1_700_000_000_123_456_789, Logical: 0},
				{WallTime: 0, Logical: 1},
				{WallTime: 1_700_000_000_123_456_789, Logical: 42},
			} {
				withCut := ownedRequest(`SELECT id FROM docs`)
				withCut.ReadCut = ts
				raw, err := codec.marshal(withCut)
				if err != nil {
					t.Fatalf("marshal ReadCut=%+v: %v", ts, err)
				}
				if !bytes.Contains(raw, []byte(`"ReadCut"`)) {
					t.Fatalf("non-zero ReadCut=%+v omitted from JSON: %s", ts, raw)
				}
				var decoded ShardRequest
				if err := codec.unmarshal(raw, &decoded); err != nil {
					t.Fatalf("unmarshal ReadCut=%+v: %v", ts, err)
				}
				if !decoded.ReadCut.Equal(ts) {
					t.Fatalf("decoded ReadCut = %+v, want %+v", decoded.ReadCut, ts)
				}
			}
		})
	}
}

package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestZeroAllocHotPathsWireCursorAndMux(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector changes allocation counts")
	}

	t.Run("mux_point_read_deadline_ctx", func(t *testing.T) {
		state := testReplicatedServingState()
		val := []byte(`{"id":42,"v":"payload"}`)
		owner := &muxTestOwner{
			state: state,
			readHook: func(_ context.Context, _ raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
				return raftservice.PointReadResult{State: state, Applied: state.Status.Applied, Found: true, Value: val}, nil
			},
		}
		addr, _, cleanup := startMuxTestServer(t, owner)
		defer cleanup()

		raw, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8})
		if err != nil {
			_ = raw.Close()
			t.Fatal(err)
		}
		defer func() { _ = mux.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		req := testMuxPointReadRequest(state, []byte("k42"))
		var dst ReplicatedResponse
		var payloadBuf []byte
		for range DefaultReplicatedMuxMaxInFlight + 2 {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				t.Fatalf("warmup RoundTripInto: %v", err)
			}
		}
		allocs := alloctest.PerRun(200, func() {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				t.Fatalf("RoundTripInto: %v", err)
			}
			if dst.Kind != ReplicatedReadFound || !bytes.Equal(dst.Value, val) {
				t.Fatalf("unexpected response: %+v", dst)
			}
		})
		if allocs != 0 {
			t.Fatalf("mux RoundTripInto(deadline ctx) allocs/op = %.1f, want 0", allocs)
		}
	})

	t.Run("mux_batch_point_read", func(t *testing.T) {
		state := testReplicatedServingState()
		fence := replicatedWireState(state).Fence
		packedReq, err := replicatedstate.AppendPointReadBatch(nil, []replicatedstate.PointRead{
			{Relation: 1, Key: []byte("a")},
			{Relation: 1, Key: []byte("b")},
		})
		if err != nil {
			t.Fatal(err)
		}
		packedResp := binary.LittleEndian.AppendUint32(nil, 2)
		packedResp = append(packedResp, 0b00000011)
		packedResp = binary.LittleEndian.AppendUint32(packedResp, 5)
		packedResp = binary.LittleEndian.AppendUint32(packedResp, 4)
		packedResp = append(packedResp, "alpha"...)
		packedResp = append(packedResp, "beta"...)

		owner := &fakeBatchReadOwner{
			fakeReplicatedOwner: &fakeReplicatedOwner{state: state},
			result: raftservice.PointReadBatchResult{
				State:   state,
				Applied: state.Status.Applied,
				Data:    packedResp,
			},
		}
		addr, _, cleanup := startMuxTestServer(t, owner)
		defer cleanup()

		raw, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8})
		if err != nil {
			_ = raw.Close()
			t.Fatal(err)
		}
		defer func() { _ = mux.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		req := &ReplicatedRequest{
			Operation:      ReplicatedReadBatchLeader,
			Authority:      serviceauthz.Authority{Node: rafttransport.NodeID{7}, Generation: 1},
			Capability:     serviceauthz.CapabilityDataRead,
			Fence:          fence,
			BatchRead:      packedReq,
			MinimumApplied: 1,
			MaxValueBytes:  4096,
		}
		var dst ReplicatedResponse
		var payloadBuf []byte
		for range DefaultReplicatedMuxMaxInFlight + 2 {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				t.Fatalf("warmup batch RoundTripInto: %v", err)
			}
		}
		allocs := alloctest.PerRun(200, func() {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				t.Fatalf("batch RoundTripInto: %v", err)
			}
			if dst.Kind != ReplicatedReadBatchResult || !bytes.Equal(dst.Value, packedResp) {
				t.Fatalf("unexpected batch response: %+v", dst)
			}
		})
		if allocs != 0 {
			t.Fatalf("mux batch RoundTripInto allocs/op = %.1f, want 0", allocs)
		}
	})

	t.Run("mux_propose_completion", func(t *testing.T) {
		state := testReplicatedServingState()
		fence := replicatedWireState(state).Fence
		cmd := testReplicatedCommand(t, fence)
		completion := testReplicatedCompletion(t, fence, state.Status.Applied)
		owner := &fakeAuthorizedReplicatedOwner{
			fakeReplicatedOwner: &fakeReplicatedOwner{
				state: state,
				result: raftservice.Result{
					State: state,
					Outcome: raftserve.Outcome{
						Code:                      raftserve.OutcomeCompletion,
						AppliedIndex:              state.Status.Applied,
						CompletionAppliedSequence: state.Status.Applied,
						CompletionBytes:           len(completion),
					},
					Completion: completion,
				},
			},
		}
		addr, _, cleanup := startMuxTestServer(t, owner)
		defer cleanup()

		raw, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8})
		if err != nil {
			_ = raw.Close()
			t.Fatal(err)
		}
		defer func() { _ = mux.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		req := &ReplicatedRequest{
			Operation:  ReplicatedPropose,
			Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{7}, Generation: 1},
			Capability: serviceauthz.CapabilityDataWrite,
			Fence:      fence,
			Command:    cmd,
		}
		var dst ReplicatedResponse
		var payloadBuf []byte
		for range DefaultReplicatedMuxMaxInFlight + 2 {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				t.Fatalf("warmup propose RoundTripInto: %v", err)
			}
		}
		allocs := alloctest.PerRun(200, func() {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				t.Fatalf("propose RoundTripInto: %v", err)
			}
			if dst.Kind != ReplicatedCompletion || !bytes.Equal(dst.Completion, completion) {
				t.Fatalf("unexpected propose response: %+v", dst)
			}
		})
		// ReplicatedPropose performs exactly 1 unavoidable owned detach of
		// req.Command on the server (so Raft can retain proposal bytes beyond
		// the RPC lifetime), with 0 allocations across the mux client, wire
		// encoder, coalesced writer, server watchdog, authorization, and
		// completion decode path.
		if allocs > 1 {
			t.Fatalf("mux propose RoundTripInto allocs/op = %.1f, want <= 1", allocs)
		}
	})

	t.Run("encode_large_4mib_response", func(t *testing.T) {
		fence := testReplicatedFence()
		value := bytes.Repeat([]byte{7}, replication.MaxMutationValueBytes)
		resp := &ReplicatedResponse{
			Kind: ReplicatedReadFound, HasState: true,
			State: ReplicatedMemberState{
				Fence: fence, LeaderID: fence.MemberID,
				Commit: 9, Applied: 9, CheckpointApplied: 8,
			},
			ReadApplied: 9,
			Value:       value,
		}
		if err := EncodeReplicatedResponse(io.Discard, resp); err != nil {
			t.Fatalf("warmup EncodeReplicatedResponse: %v", err)
		}
		allocs := alloctest.PerRun(100, func() {
			if err := EncodeReplicatedResponse(io.Discard, resp); err != nil {
				t.Fatalf("EncodeReplicatedResponse: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("EncodeReplicatedResponse(4 MiB) allocs/op = %.1f, want 0", allocs)
		}
	})

	t.Run("encode_sql_cursor_into_and_stamp", func(t *testing.T) {
		result := query.Result{
			RowCount: 4,
			Columns:  []query.ResultColumn{{Header: "id"}, {Header: "score"}},
		}
		for i := range 4 {
			for col, raw := range []string{fmt.Sprintf(`"key-%08d"`, i), fmt.Sprint(i % 100)} {
				cell, parseErr := query.ParseJSONCell([]byte(raw))
				if parseErr != nil {
					t.Fatal(parseErr)
				}
				result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
			}
		}
		cursor, err := query.NewResultCursor(&result)
		if err != nil {
			t.Fatal(err)
		}
		names := []string{"id", "score"}
		ts := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 9}
		buf := make([]byte, 0, 4096)
		buf, err = encodeSQLReadCursorInto(buf, cursor, names, 64<<10, nil)
		if err != nil {
			t.Fatalf("warmup encodeSQLReadCursorInto: %v", err)
		}
		buf, err = stampEncodedSQLObservedTimestampInto(buf, ts, 64<<10)
		if err != nil {
			t.Fatalf("warmup stampEncodedSQLObservedTimestampInto: %v", err)
		}
		allocs := alloctest.PerRun(500, func() {
			var encErr error
			buf, encErr = encodeSQLReadCursorInto(buf, cursor, names, 64<<10, nil)
			if encErr != nil {
				t.Fatal(encErr)
			}
			buf, encErr = stampEncodedSQLObservedTimestampInto(buf, ts, 64<<10)
			if encErr != nil {
				t.Fatal(encErr)
			}
		})
		if allocs != 0 {
			t.Fatalf("encodeSQLReadCursorInto+stamp allocs/op = %.1f, want 0", allocs)
		}
	})

	t.Run("decode_pooled_sql_request", func(t *testing.T) {
		req := ownedRequest(`SELECT id FROM docs WHERE id = ?`, StringParam("user-42"))
		req.ExecutionMode = ExecutionReadOnly
		req.ReadPolicy = ReadStrong
		req.ParamTypes = []sqldriver.ParamType{sqldriver.ParamTypeText}
		req.PrimaryKeyRead = PrimaryKeyReadRequest{
			Relation:         1,
			MaxDocumentBytes: 4096,
			PrimaryPaths:     [][]byte{[]byte("id")},
			Keys:             [][]byte{[]byte("user-42")},
		}
		raw, err := EncodeRequestBytes(req)
		if err != nil {
			t.Fatal(err)
		}
		pooled := acquirePooledShardRequest()
		if err := decodeReplicatedSQLRequestInto(raw, pooled); err != nil {
			t.Fatalf("warmup decodeReplicatedSQLRequestInto: %v", err)
		}
		releasePooledShardRequest(pooled)

		allocs := alloctest.PerRun(500, func() {
			dst := acquirePooledShardRequest()
			if decErr := decodeReplicatedSQLRequestInto(raw, dst); decErr != nil {
				t.Fatal(decErr)
			}
			releasePooledShardRequest(dst)
		})
		if allocs != 0 {
			t.Fatalf("pooled decodeReplicatedSQLRequestInto allocs/op = %.1f, want 0", allocs)
		}
	})
}

func TestBoundedBufferRetentionAfterGiantFrames(t *testing.T) {
	state := testReplicatedServingState()
	giantPayload := bytes.Repeat([]byte{'G'}, 1<<20) // 1 MiB >> 64 KiB pool cap & 256 KiB writer cap
	smallPayload := []byte("small-ok")

	var serveGiant atomic.Bool
	serveGiant.Store(true)
	owner := &muxTestOwner{
		state: state,
		readHook: func(_ context.Context, _ raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			v := smallPayload
			if serveGiant.Load() {
				v = giantPayload
			}
			return raftservice.PointReadResult{State: state, Applied: state.Status.Applied, Found: true, Value: v}, nil
		},
	}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 4})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer func() { _ = mux.Close() }()

	ctx := context.Background()
	req := testMuxPointReadRequest(state, []byte("k-giant"))
	req.MaxValueBytes = uint32(len(giantPayload))

	var dst ReplicatedResponse
	var payloadBuf []byte
	if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
		t.Fatalf("giant RoundTripInto: %v", err)
	}
	if len(dst.Value) != len(giantPayload) {
		t.Fatalf("giant len = %d, want %d", len(dst.Value), len(giantPayload))
	}

	// Follow with small responses: both client slots and caller's payloadBuf must
	// drop the 1 MiB backing array instead of pinning it across future RPCs.
	serveGiant.Store(false)
	for range 8 {
		if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
			t.Fatalf("small RoundTripInto: %v", err)
		}
		if !bytes.Equal(dst.Value, smallPayload) {
			t.Fatalf("small payload = %q, want %q", dst.Value, smallPayload)
		}
	}
	if cap(payloadBuf) > replicatedReadScratchMaxPoolCap {
		t.Fatalf("caller payloadBuf retained cap=%d > %d after small RPCs",
			cap(payloadBuf), replicatedReadScratchMaxPoolCap)
	}
	for i := range mux.slots {
		mux.slots[i].mu.Lock()
		slotCap := cap(mux.slots[i].payloadBuf)
		mux.slots[i].mu.Unlock()
		if slotCap > replicatedReadScratchMaxPoolCap {
			t.Fatalf("mux.slots[%d].payloadBuf retained cap=%d > %d",
				i, slotCap, replicatedReadScratchMaxPoolCap)
		}
	}
	mux.writer.mu.Lock()
	pendingCap := cap(mux.writer.pending.buf)
	flushCap := cap(mux.writer.flushBuf)
	mux.writer.mu.Unlock()
	if pendingCap > muxCoalesceMaxRetainBytes || flushCap > muxCoalesceMaxRetainBytes {
		t.Fatalf("mux.writer retained oversized caps: pending=%d flush=%d max=%d",
			pendingCap, flushCap, muxCoalesceMaxRetainBytes)
	}

	// Verify replicatedSQLLease drops oversized pointBuf & encodedBuf on Release.
	var budget replicatedFrameByteBudget
	budget.limit = DefaultReplicatedInFlightFrameBytes
	lease := acquireReplicatedSQLLease(&budget, 0)
	lease.pointBuf = make([]byte, 16, maxPooledPointReadScratchBytes*4)
	lease.encodedBuf = make([]byte, 16, maxPooledPointReadScratchBytes*4)
	lease.Release()
	if lease.pointBuf != nil || lease.encodedBuf != nil {
		t.Fatalf("replicatedSQLLease retained oversized buffers: pointCap=%d encodedCap=%d",
			cap(lease.pointBuf), cap(lease.encodedBuf))
	}

	// Verify releasePooledShardRequest drops oversized slices (> 32) and scrubs small ones.
	reqPool := acquirePooledShardRequest()
	reqPool.Params = make([]Param, 64)
	reqPool.PrimaryKeyRead.Keys = [][]byte{[]byte("a"), []byte("b")}
	releasePooledShardRequest(reqPool)
	if reqPool.Params != nil {
		t.Fatalf("oversized Params cap=%d was retained in pooled ShardRequest", cap(reqPool.Params))
	}
	if len(reqPool.PrimaryKeyRead.Keys) != 0 || cap(reqPool.PrimaryKeyRead.Keys) != 2 {
		t.Fatalf("small PrimaryKeyRead.Keys len=%d cap=%d, want len=0 cap=2",
			len(reqPool.PrimaryKeyRead.Keys), cap(reqPool.PrimaryKeyRead.Keys))
	}
	full := reqPool.PrimaryKeyRead.Keys[:cap(reqPool.PrimaryKeyRead.Keys)]
	for i, k := range full {
		if k != nil {
			t.Fatalf("PrimaryKeyRead.Keys[%d] was not scrubbed on release", i)
		}
	}
}

func TestMuxOverloadFrameBudgetAndHalfOpenTeardownZeroLeaks(t *testing.T) {
	state := testReplicatedServingState()
	gate := make(chan struct{})
	var entered atomic.Int32
	owner := &muxTestOwner{
		state: state,
		readHook: func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			entered.Add(1)
			select {
			case <-gate:
				return raftservice.PointReadResult{
					State: state, Applied: state.Status.Applied, Found: true, Value: []byte("ok"),
				}, nil
			case <-ctx.Done():
				return raftservice.PointReadResult{State: state}, ctx.Err()
			}
		},
	}

	addr, server, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	// Pre-occupy almost the entire server frame budget so only ~2 concurrent
	// max-key requests (~450B wire frames) fit while the remaining burst
	// requests cleanly receive retryable ReplicatedRefusalFrameBudget.
	preReserved := server.frames.limit - 1200
	if !server.frames.reserve(preReserved) {
		t.Fatalf("failed to pre-reserve %d bytes of frame budget", preReserved)
	}
	preReleased := false
	defer func() {
		if !preReleased {
			server.frames.release(preReserved)
		}
	}()

	baseGoroutines := runtime.NumGoroutine()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{
		MaxInFlight:        32,
		DisableRouteHandle: true,
	})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}

	bigKey := bytes.Repeat([]byte{'k'}, replication.MaxMutationKeyBytes)
	var (
		wg       sync.WaitGroup
		refused  atomic.Int32
		admitted atomic.Int32
		callErrs atomic.Int32
	)
	const burst = 20
	for range burst {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := testMuxPointReadRequest(state, bigKey)
			resp, callErr := mux.RoundTrip(context.Background(), req)
			if callErr != nil {
				callErrs.Add(1)
				return
			}
			if resp.Kind == ReplicatedRefusal && resp.Refusal == ReplicatedRefusalFrameBudget {
				refused.Add(1)
			} else if resp.Kind == ReplicatedReadFound {
				admitted.Add(1)
			}
		}()
	}
	// Wait for the burst to fill the remaining budget and trigger fast-fail
	// frame budget refusals, then release the gate.
	waitDeadline := time.Now().Add(2 * time.Second)
	for refused.Load() == 0 && time.Now().Before(waitDeadline) {
		time.Sleep(2 * time.Millisecond)
	}
	close(gate)
	wg.Wait()
	server.frames.release(preReserved)
	preReleased = true

	if callErrs.Load() != 0 {
		t.Fatalf("unexpected transport errors during overload burst: %d", callErrs.Load())
	}

	if refused.Load() == 0 {
		t.Fatalf("expected ReplicatedRefusalFrameBudget under tight budget (admitted=%d)", admitted.Load())
	}
	if admitted.Load() == 0 {
		t.Fatalf("expected admitted requests to complete once released (refused=%d)", refused.Load())
	}

	// Half-open teardown mid-flight: start blocked calls on a fresh gate, hard-close
	// the underlying TCP socket, and verify all callers wake promptly with error.
	blockGate := make(chan struct{})
	owner.setReadHook(func(ctx context.Context, _ raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
		select {
		case <-blockGate:
			return raftservice.PointReadResult{State: state, Applied: state.Status.Applied, Found: true, Value: []byte("x")}, nil
		case <-ctx.Done():
			return raftservice.PointReadResult{State: state}, ctx.Err()
		}
	})
	var dropWG sync.WaitGroup
	var dropErrs atomic.Int32
	for range 8 {
		dropWG.Add(1)
		go func() {
			defer dropWG.Done()
			req := testMuxPointReadRequest(state, []byte("drop"))
			if _, callErr := mux.RoundTrip(context.Background(), req); callErr != nil {
				dropErrs.Add(1)
			}
		}()
	}
	time.Sleep(15 * time.Millisecond)
	_ = raw.Close()
	dropWG.Wait()
	close(blockGate)
	if err := mux.Close(); err != nil {
		t.Fatalf("mux.Close: %v", err)
	}
	if dropErrs.Load() != 8 {
		t.Fatalf("drop errors = %d, want 8", dropErrs.Load())
	}

	// Verify server frame budget drains completely to zero (no leaked reservations)
	// as server workers finish tearing down the closed connection.
	drainDeadline := time.Now().Add(2 * time.Second)
	for server.frames.used.Load() != 0 && time.Now().Before(drainDeadline) {
		time.Sleep(time.Millisecond)
	}
	if usedFrames := server.frames.used.Load(); usedFrames != 0 {
		t.Fatalf("server.frames.used = %d after connection teardown, want 0", usedFrames)
	}

	// Verify goroutine count settles without leaks.
	settle := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseGoroutines+6 && time.Now().Before(settle) {
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - baseGoroutines; leaked > 6 {
		t.Fatalf("goroutine count after mux teardown grew by %d (base=%d now=%d)",
			leaked, baseGoroutines, runtime.NumGoroutine())
	}
}

func BenchmarkShardServiceZeroAllocHotPaths(b *testing.B) {
	b.Run("MuxRoundTripInto/point_read_deadline_ctx", func(b *testing.B) {
		state := testReplicatedServingState()
		val := []byte(`{"id":42,"v":"payload"}`)
		owner := &muxTestOwner{
			state: state,
			readHook: func(_ context.Context, _ raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
				return raftservice.PointReadResult{State: state, Applied: state.Status.Applied, Found: true, Value: val}, nil
			},
		}
		addr, _, cleanup := startMuxTestServer(b, owner)
		defer cleanup()

		raw, err := net.Dial("tcp", addr)
		if err != nil {
			b.Fatal(err)
		}
		mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8})
		if err != nil {
			_ = raw.Close()
			b.Fatal(err)
		}
		defer func() { _ = mux.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		req := testMuxPointReadRequest(state, []byte("k42"))
		var dst ReplicatedResponse
		var payloadBuf []byte
		for range DefaultReplicatedMuxMaxInFlight + 2 {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("SQLReadCursorInto/rows=1", func(b *testing.B) {
		cursor, names := indexedWireCursor(b, 1)
		buf := make([]byte, 0, 4096)
		var err error
		buf, err = encodeSQLReadCursorInto(buf, cursor, names, 64<<10, nil)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			buf, err = encodeSQLReadCursorInto(buf, cursor, names, 64<<10, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DecodePooledSQLRequest", func(b *testing.B) {
		req := ownedRequest(`SELECT id FROM docs WHERE id = ?`, StringParam("user-42"))
		req.ExecutionMode = ExecutionReadOnly
		req.ReadPolicy = ReadStrong
		req.ParamTypes = []sqldriver.ParamType{sqldriver.ParamTypeText}
		req.PrimaryKeyRead = PrimaryKeyReadRequest{
			Relation:         1,
			MaxDocumentBytes: 4096,
			PrimaryPaths:     [][]byte{[]byte("id")},
			Keys:             [][]byte{[]byte("user-42")},
		}
		raw, err := EncodeRequestBytes(req)
		if err != nil {
			b.Fatal(err)
		}
		pooled := acquirePooledShardRequest()
		if err := decodeReplicatedSQLRequestInto(raw, pooled); err != nil {
			b.Fatal(err)
		}
		releasePooledShardRequest(pooled)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst := acquirePooledShardRequest()
			if err := decodeReplicatedSQLRequestInto(raw, dst); err != nil {
				b.Fatal(err)
			}
			releasePooledShardRequest(dst)
		}
	})
}

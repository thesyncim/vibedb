package shardservice

import (
	"bytes"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/query"
)

func TestDecodeReplicatedSQLResponseIntoZeroAlloc(t *testing.T) {
	resp := &ShardResponse{
		Kind: ResponseRows,
		Columns: []Column{
			{Name: "doc", TypeOID: 3802},
		},
		Rows: rowsOfJSON([][]Cell{
			{{Bytes: []byte(`{"id":1,"v":"ok"}`)}},
		}),
	}
	var enc FrameEncoder
	var frameBuf bytes.Buffer
	if err := enc.EncodeResponse(&frameBuf, resp); err != nil {
		t.Fatalf("encode response: %v", err)
	}
	frame := frameBuf.Bytes()
	var ws ResponseDecodeWorkspace
	if _, err := DecodeReplicatedSQLResponseInto(frame, &ws); err != nil {
		t.Fatalf("warmup decode: %v", err)
	}
	allocs := alloctest.PerRun(200, func() {
		got, err := DecodeReplicatedSQLResponseInto(frame, &ws)
		if err != nil || got.Rows.Len() != 1 {
			t.Fatalf("decode failed: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeReplicatedSQLResponseInto allocs/op = %.1f, want 0", allocs)
	}
}

func TestAppendRequestBytesZeroAlloc(t *testing.T) {
	req := &ShardRequest{
		Distribution:         "users",
		Shard:                distribution.ShardID("shard-1"),
		AllocationGeneration: 1,
		RoutingVersion:       1,
		OwnershipEpoch:       1,
		ExecutionMode:        ExecutionReadOnly,
		ReadPolicy:           ReadStrong,
		SQL:                  "SELECT * FROM users WHERE id = $1",
		Params:               []Param{StringParam("user-42")},
		MaxRows:              100,
		MaxResultBytes:       65536,
	}
	var buf []byte
	var err error
	buf, err = AppendRequestBytes(buf, req)
	if err != nil {
		t.Fatalf("warmup encode: %v", err)
	}
	allocs := alloctest.PerRun(200, func() {
		var encErr error
		buf, encErr = AppendRequestBytes(buf[:0], req)
		if encErr != nil || len(buf) == 0 {
			t.Fatalf("encode failed: %v", encErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("AppendRequestBytes allocs/op = %.1f, want 0", allocs)
	}
}

func TestParamRuntimeRefZeroAlloc(t *testing.T) {
	params := []Param{
		NullParam(),
		BoolParam(true),
		NumberParam("42"),
		StringParam("hello"),
		DocumentParam(`{"a":1}`),
	}
	var nums [5]query.Number
	var strs [5]string
	var dst [5]any
	allocs := alloctest.PerRun(200, func() {
		for i := range params {
			dst[i] = params[i].RuntimeRef(&nums[i], &strs[i])
		}
	})
	if allocs != 0 {
		t.Fatalf("Param.RuntimeRef allocs/op = %.1f, want 0", allocs)
	}
	_ = dst
}

func TestReplicatedMuxRoundTripIntoZeroAlloc(t *testing.T) {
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
		t.Fatalf("dial: %v", err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 4})
	if err != nil {
		_ = raw.Close()
		t.Fatalf("NewReplicatedMuxConn: %v", err)
	}
	defer func() { _ = mux.Close() }()

	ctx := context.Background()
	req := testMuxPointReadRequest(state, []byte("k42"))
	var dst ReplicatedResponse
	var payloadBuf []byte
	// Warm route handle registration + all server/client slot buffers.
	for range DefaultReplicatedMuxMaxInFlight + 2 {
		if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
			t.Fatalf("warmup RoundTripInto: %v", err)
		}
	}
	allocs := alloctest.PerRun(200, func() {
		if err := mux.RoundTripInto(ctx, req, &dst, &payloadBuf); err != nil {
			t.Fatalf("RoundTripInto: %v", err)
		}
		if dst.Kind != ReplicatedReadFound || len(dst.Value) == 0 {
			t.Fatalf("unexpected response: %+v", dst)
		}
	})
	if allocs != 0 {
		t.Fatalf("ReplicatedMuxConn.RoundTripInto allocs/op = %.1f, want 0", allocs)
	}
}

func TestReplicatedMuxSlotFreelistZeroAlloc(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	mux, err := NewReplicatedMuxConn(c1, ReplicatedMuxOptions{MaxInFlight: 32})
	if err != nil {
		_ = c1.Close()
		t.Fatalf("NewReplicatedMuxConn: %v", err)
	}
	defer func() { _ = mux.Close() }()
	ctx := context.Background()
	if allocs := alloctest.PerRun(500, func() {
		idx, err := mux.acquireSlotIdx(ctx)
		if err != nil {
			t.Fatal(err)
		}
		mux.releaseSlotIdx(idx)
	}); allocs != 0 {
		t.Fatalf("acquireSlotIdx/releaseSlotIdx allocs/op = %.1f, want 0", allocs)
	}

	mc := &muxServerConn{
		connCtx:  ctx,
		slots:    make([]muxServerSlot, 32),
		slotWake: make(chan struct{}, 1),
	}
	for s := range mc.freeShards {
		mc.freeShards[s].idx = uint32(s)
		mc.freeShards[s].head.Store(uint64(muxFreeEmpty))
	}
	for i := range mc.slots {
		mc.slots[i].idx = uint32(i)
		mc.slots[i].nextFree.Store(muxFreeEmpty)
	}
	for i := len(mc.slots) - 1; i >= 0; i-- {
		mc.pushFreeShard(&mc.freeShards[i&muxServerFreeMask], uint32(i))
	}
	if allocs := alloctest.PerRun(500, func() {
		slot, err := mc.acquireSlot()
		if err != nil {
			t.Fatal(err)
		}
		mc.releaseSlot(slot)
	}); allocs != 0 {
		t.Fatalf("muxServerConn acquireSlot/releaseSlot allocs/op = %.1f, want 0", allocs)
	}
}

func TestReplicatedMuxHighConcurrencyCancelStress(t *testing.T) {
	state := testReplicatedServingState()
	val := []byte(`{"id":7,"v":"stress"}`)
	owner := &muxTestOwner{
		state: state,
		readHook: func(ctx context.Context, _ raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			return raftservice.PointReadResult{State: state, Applied: state.Status.Applied, Found: true, Value: val}, nil
		},
	}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8})
	if err != nil {
		_ = raw.Close()
		t.Fatalf("NewReplicatedMuxConn: %v", err)
	}
	defer func() { _ = mux.Close() }()

	req := testMuxPointReadRequest(state, []byte("k7"))
	var wg sync.WaitGroup
	var okCount atomic.Int64
	for g := range 24 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var dst ReplicatedResponse
			var buf []byte
			for i := range 60 {
				var ctx context.Context
				var cancel context.CancelFunc
				if (id+i)%11 == 0 {
					ctx, cancel = context.WithTimeout(context.Background(), 15*time.Millisecond)
				} else {
					ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
				}
				if err := mux.RoundTripInto(ctx, req, &dst, &buf); err == nil {
					okCount.Add(1)
				}
				cancel()
				if (id+i)%47 == 0 {
					mux.InvalidateRouteHandles()
				}
			}
		}(g)
	}
	wg.Wait()
	if mux.Closed() {
		t.Fatalf("mux unexpectedly closed during cancel stress: %v", mux.closedErr())
	}
	if okCount.Load() == 0 {
		t.Fatalf("expected successful RPCs during stress")
	}
	if gotFree, gotWaiters := mux.freeSlotCount(), mux.freeWaiters.Load(); gotFree != 8 || gotWaiters != 0 {
		t.Fatalf("leaked slots after cancel stress: free=%d waiters=%d, want 8 and 0", gotFree, gotWaiters)
	}
}

func BenchmarkReplicatedMuxSlotFreelistParallel(b *testing.B) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	mux, err := NewReplicatedMuxConn(c1, ReplicatedMuxOptions{MaxInFlight: 256})
	if err != nil {
		_ = c1.Close()
		b.Fatal(err)
	}
	defer func() { _ = mux.Close() }()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx, err := mux.acquireSlotIdx(ctx)
			if err != nil {
				b.Fatal(err)
			}
			mux.releaseSlotIdx(idx)
		}
	})
}

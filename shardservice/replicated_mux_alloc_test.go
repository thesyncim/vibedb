package shardservice

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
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
	allocs := testing.AllocsPerRun(200, func() {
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
	allocs := testing.AllocsPerRun(200, func() {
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
	allocs := testing.AllocsPerRun(200, func() {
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
	allocs := testing.AllocsPerRun(200, func() {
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

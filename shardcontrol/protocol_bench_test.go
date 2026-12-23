package shardcontrol

import (
	"io"
	"testing"
)

func testControlRequest() Request {
	return Request{
		Action:     ActionCatchUpTail,
		Child:      1,
		Operation:  [32]byte{1, 2, 3},
		Step:       [32]byte{4, 5, 6},
		PlanDigest: [32]byte{7, 8, 9},
		Fence: Fence{
			CatalogGeneration: 1, Allocation: 2, OwnershipEpoch: 3, SchemaGeneration: 4,
			RoutingVersion: 5, RouteGeneration: 6, ReplicaSetVersion: 7, Applied: 8,
		},
		Payload: []byte(`{"child":1,"epoch":3,"ok":true}`),
	}
}

func testControlResponse() Response {
	return Response{
		Code:         ResultAccepted,
		Operation:    [32]byte{1, 2, 3},
		Step:         [32]byte{4, 5, 6},
		ResultDigest: [32]byte{9, 8, 7},
		Payload:      []byte(`{"accepted":true}`),
	}
}

func TestShardControlProtocolZeroAllocs(t *testing.T) {
	req := testControlRequest()
	resp := testControlResponse()
	var reqBuf, respBuf [512]byte
	reqFrame, err := AppendRequest(reqBuf[:0], &req)
	if err != nil {
		t.Fatal(err)
	}
	respFrame, err := AppendResponse(respBuf[:0], &resp)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := AppendRequest(reqBuf[:0], &req); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("AppendRequest allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := OpenRequest(reqFrame); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("OpenRequest allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := AppendResponse(respBuf[:0], &resp); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("AppendResponse allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := OpenResponse(respFrame); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("OpenResponse allocs = %.2f, want 0", allocs)
	}
	if err := WriteRequest(io.Discard, &req); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := WriteRequest(io.Discard, &req); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("WriteRequest allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkShardControlProtocol(b *testing.B) {
	req := testControlRequest()
	resp := testControlResponse()
	var buf [512]byte
	reqFrame, err := AppendRequest(buf[:0], &req)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("append_request", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := AppendRequest(buf[:0], &req); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("open_request", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := OpenRequest(reqFrame); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("write_request", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := WriteRequest(io.Discard, &req); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("append_response", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := AppendResponse(buf[:0], &resp); err != nil {
				b.Fatal(err)
			}
		}
	})
}

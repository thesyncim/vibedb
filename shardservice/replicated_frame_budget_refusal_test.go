package shardservice

import (
	"bytes"
	"context"
	"net"
	"testing"
)

// fillFrameBudget leaves room for fewer bytes than any request frame.
func fillFrameBudget(t testing.TB, server *ReplicatedServer) int64 {
	t.Helper()
	rest := server.frames.limit - server.frames.used.Load() - 1
	if !server.frames.reserve(rest) {
		t.Fatal("reserve the frame budget")
	}
	return rest
}

func requireFrameBudgetRefusal(t testing.TB, response *ReplicatedResponse, err error) {
	t.Helper()
	// The build manifest names this wire value (frame-budget-refusal=refusal-20).
	if ReplicatedRefusalFrameBudget != 20 || !ReplicatedRefusalFrameBudget.ResourcePressure() {
		t.Fatalf("frame budget refusal code=%d", ReplicatedRefusalFrameBudget)
	}
	if err != nil || response == nil || response.Kind != ReplicatedRefusal ||
		response.Refusal != ReplicatedRefusalFrameBudget || response.HasState ||
		ValidateReplicatedResponse(response) != nil {
		t.Fatalf("full frame budget response=%+v err=%v", response, err)
	}
}

// TestFrameBudgetRefusalIsTypedAndKeepsTheMuxConnection: a request frame the
// server's budget cannot hold is answered on its stream with the state-free
// FrameBudget refusal; the body is discarded unparsed, nothing is charged,
// and the same connection serves the next request once the budget frees.
func TestFrameBudgetRefusalIsTypedAndKeepsTheMuxConnection(t *testing.T) {
	state := testReplicatedServingState()
	addr, server, cleanup := startMuxTestServer(t, &muxTestOwner{state: state})
	defer cleanup()
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8, DisableRouteHandle: true})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()
	rest := fillFrameBudget(t, server)
	used := server.frames.used.Load()
	response, err := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("refused")))
	requireFrameBudgetRefusal(t, response, err)
	if server.frames.used.Load() != used || server.frameRejected.Load() == 0 || mux.Closed() {
		t.Fatalf("used=%d want %d rejected=%d closed=%t",
			server.frames.used.Load(), used, server.frameRejected.Load(), mux.Closed())
	}
	server.frames.release(rest)
	response, err = mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("after")))
	if err != nil || !bytes.Equal(response.Value, []byte("val:after")) {
		t.Fatalf("request after the budget freed=%+v err=%v", response, err)
	}
}

// TestFrameBudgetRefusalIsTypedOnTheSequentialConnection covers the
// one-request-at-a-time framing: the refused body is drained and answered,
// and the connection carries the next request.
func TestFrameBudgetRefusalIsTypedOnTheSequentialConnection(t *testing.T) {
	state := testReplicatedServingState()
	addr, server, cleanup := startMuxTestServer(t, &muxTestOwner{state: state})
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var enc FrameEncoder
	rest := fillFrameBudget(t, server)
	response, err := enc.RoundTripReplicated(context.Background(), conn, testMuxPointReadRequest(state, []byte("refused")))
	requireFrameBudgetRefusal(t, response, err)
	server.frames.release(rest)
	response, err = enc.RoundTripReplicated(context.Background(), conn, testMuxPointReadRequest(state, []byte("after")))
	if err != nil || !bytes.Equal(response.Value, []byte("val:after")) {
		t.Fatalf("request after the budget freed=%+v err=%v", response, err)
	}
}

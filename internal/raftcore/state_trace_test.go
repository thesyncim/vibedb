//go:build with_tla

package raft

import (
	"testing"

	upstream "go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

type traceCapture struct {
	last *TracingEvent
}

func (c *traceCapture) TraceEvent(event *TracingEvent) { c.last = event }

func TestActiveTracePropertiesAndMessageLifetime(t *testing.T) {
	var capture traceCapture
	r := newRaft(&Config{
		ID: 1, Storage: upstream.NewMemoryStorage(), ElectionTick: 10,
		HeartbeatTick: 1, MaxInflightMsgs: 8, TraceLogger: &capture, Logger: nopLogger{},
	})
	r.allocSyncMsgSlab()
	if r.syncMsgBusy != 0 {
		t.Fatal("active trace borrowed a reusable message")
	}
	r.trk.Progress[1] = &tracker.Progress{Match: 4, Next: 5}
	r.traceSendMessage(&pb.Message{Type: pb.MsgApp.Enum(), From: new(uint64(1))})
	appendEvent := capture.last
	if appendEvent.Properties["match"] != uint64(4) || appendEvent.Properties["next"] != uint64(5) {
		t.Fatalf("append progress %v", appendEvent.Properties)
	}
	r.traceSendMessage(&pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1))})
	if len(capture.last.Properties) != 0 || appendEvent.Properties["match"] != uint64(4) {
		t.Fatal("heartbeat changed a previous trace or inherited its progress")
	}
	r.traceChangeConfEvent(&pb.ConfChange{NodeId: new(uint64(2)), Type: pb.ConfChangeAddNode.Enum()})
	change, ok := capture.last.Properties["cc"].(*TracingConfChange)
	if !ok || len(change.Changes) != 1 || change.Changes[0].NodeID != "2" || change.Changes[0].Action != ConfChangeAddNewServer {
		t.Fatalf("configuration properties %v", capture.last.Properties)
	}
}

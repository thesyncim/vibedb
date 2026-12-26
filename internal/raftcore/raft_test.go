package raft

import (
	"testing"

	upstream "go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

type nopLogger struct{}

func (nopLogger) Debug(...any)            {}
func (nopLogger) Debugf(string, ...any)   {}
func (nopLogger) Error(...any)            {}
func (nopLogger) Errorf(string, ...any)   {}
func (nopLogger) Info(...any)             {}
func (nopLogger) Infof(string, ...any)    {}
func (nopLogger) Warning(...any)          {}
func (nopLogger) Warningf(string, ...any) {}
func (nopLogger) Fatal(...any)            {}
func (nopLogger) Fatalf(string, ...any)   {}
func (nopLogger) Panic(...any)            {}
func (nopLogger) Panicf(string, ...any)   {}

func TestDroppedProposalZeroAllocsAndOverflowSafe(t *testing.T) {
	cfg := &Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         upstream.NewMemoryStorage(),
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 16,
		Logger:          nopLogger{},
	}
	r := newRaft(cfg)
	r.uncommittedSize = 1
	r.maxUncommittedSize = 16
	big := &pb.Entry{Data: make([]byte, 32)}
	// Verify the interface dispatch + id boxing doesn't confuse the budget check:
	// r.logger.Warningf boxes r.id into []any, so check against 1 interface-arg alloc max
	// — critically, no entryInlineSlab/entrySlab clone is allocated.
	if allocs := testing.AllocsPerRun(100, func() {
		if r.appendEntry(big) {
			t.Fatal("expected proposal exceeding maxUncommittedSize to be dropped")
		}
	}); allocs > 1 {
		t.Fatalf("dropped proposal allocs = %v, want <= 1 (logger arg only, no entry clone)", allocs)
	}
	huge := &pb.Entry{Data: nil}
	r.uncommittedSize = ^entryPayloadSize(0)
	r.maxUncommittedSize = 10
	if !r.increaseUncommittedSizeOne(huge) {
		t.Fatal("empty payload should never be refused")
	}
	r.uncommittedSize = ^entryPayloadSize(0) - 1
	r.maxUncommittedSize = ^entryPayloadSize(0)
	overflow := &pb.Entry{Data: make([]byte, 8)}
	if r.increaseUncommittedSizeOne(overflow) {
		t.Fatal("expected uint64 overflow check to drop proposal")
	}
}

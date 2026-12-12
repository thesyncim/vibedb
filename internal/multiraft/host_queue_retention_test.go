package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestHostQueuesRetainBoundedCapacityAndClearPointers(t *testing.T) {
	t.Run("messageQueue", func(t *testing.T) {
		var q messageQueue
		msg := &pb.Message{Type: pb.MsgHeartbeat.Enum()}
		auth := &raftauthority.Message{}
		// Warm up bounded capacity.
		for range 8 {
			q.push(queuedMessage{message: msg, authority: auth, size: 16})
		}
		for range 8 {
			if _, ok := q.pop(); !ok {
				t.Fatal("expected popped message")
			}
		}
		if cap(q.items) == 0 || len(q.items) != 0 || q.head != 0 {
			t.Fatalf("messageQueue after bounded drain: len=%d cap=%d head=%d", len(q.items), cap(q.items), q.head)
		}
		// Verify every slot in backing array has cleared pointers for GC.
		backing := q.items[:cap(q.items)]
		for i, slot := range backing {
			if slot.message != nil || slot.authority != nil {
				t.Fatalf("messageQueue slot %d retained pointer: %+v", i, slot)
			}
		}
		// Warm push/pop cycle must allocate 0 times.
		warmCap := cap(q.items)
		allocs := testing.AllocsPerRun(500, func() {
			q.push(queuedMessage{message: msg, size: 16})
			got, ok := q.pop()
			if !ok || got.message != msg {
				panic("unexpected messageQueue pop")
			}
		})
		if allocs != 0 || cap(q.items) != warmCap {
			t.Fatalf("messageQueue warm cycle: allocs=%.2f cap=%d->%d", allocs, warmCap, cap(q.items))
		}
		// Oversized burst must drop backing array to nil upon empty transition.
		for range 256 {
			q.push(queuedMessage{message: msg, size: 16})
		}
		for range 256 {
			if _, ok := q.pop(); !ok {
				t.Fatal("expected popped oversized message")
			}
		}
		if q.items != nil || cap(q.items) != 0 || q.head != 0 {
			t.Fatalf("messageQueue retained oversized slice: len=%d cap=%d head=%d", len(q.items), cap(q.items), q.head)
		}
	})

	t.Run("proposalQueue", func(t *testing.T) {
		var q proposalQueue
		payload := []byte("proposal-bytes")
		for range 8 {
			q.push(queuedProposal{data: payload, token: ProposalToken{1}, tracked: true})
		}
		for range 8 {
			if _, ok := q.pop(); !ok {
				t.Fatal("expected popped proposal")
			}
		}
		if cap(q.items) == 0 || len(q.items) != 0 || q.head != 0 {
			t.Fatalf("proposalQueue after bounded drain: len=%d cap=%d head=%d", len(q.items), cap(q.items), q.head)
		}
		for i, slot := range q.items[:cap(q.items)] {
			if slot.data != nil {
				t.Fatalf("proposalQueue slot %d retained slice pointer", i)
			}
		}
		warmCap := cap(q.items)
		allocs := testing.AllocsPerRun(500, func() {
			q.push(queuedProposal{data: payload, token: ProposalToken{1}, tracked: true})
			got, ok := q.pop()
			if !ok || len(got.data) != len(payload) {
				panic("unexpected proposalQueue pop")
			}
		})
		if allocs != 0 || cap(q.items) != warmCap {
			t.Fatalf("proposalQueue warm cycle: allocs=%.2f cap=%d->%d", allocs, warmCap, cap(q.items))
		}
		for range 256 {
			q.push(queuedProposal{data: payload, token: ProposalToken{1}, tracked: true})
		}
		for range 256 {
			if _, ok := q.pop(); !ok {
				t.Fatal("expected popped oversized proposal")
			}
		}
		if q.items != nil || cap(q.items) != 0 || q.head != 0 {
			t.Fatalf("proposalQueue retained oversized slice: len=%d cap=%d head=%d", len(q.items), cap(q.items), q.head)
		}
	})

	t.Run("outboundQueue", func(t *testing.T) {
		var q outboundQueue
		msg := &pb.Message{Type: pb.MsgApp.Enum()}
		auth := &raftauthority.Message{}
		item := outboundItem{
			message: raftmember.OutboundMessage{From: 1, To: 2, Message: msg, Authority: auth},
			size:    32,
		}
		for range 8 {
			q.push(item)
		}
		for range 8 {
			if _, ok := q.pop(); !ok {
				t.Fatal("expected popped outbound item")
			}
		}
		if cap(q.items) == 0 || len(q.items) != 0 || q.head != 0 {
			t.Fatalf("outboundQueue after bounded drain: len=%d cap=%d head=%d", len(q.items), cap(q.items), q.head)
		}
		for i, slot := range q.items[:cap(q.items)] {
			if slot.message.Message != nil || slot.message.Authority != nil {
				t.Fatalf("outboundQueue slot %d retained pointer: %+v", i, slot)
			}
		}
		warmCap := cap(q.items)
		allocs := testing.AllocsPerRun(500, func() {
			q.push(item)
			got, ok := q.pop()
			if !ok || got.message.Message != msg {
				panic("unexpected outboundQueue pop")
			}
		})
		if allocs != 0 || cap(q.items) != warmCap {
			t.Fatalf("outboundQueue warm cycle: allocs=%.2f cap=%d->%d", allocs, warmCap, cap(q.items))
		}
		for range 256 {
			q.push(item)
		}
		for range 256 {
			if _, ok := q.pop(); !ok {
				t.Fatal("expected popped oversized outbound item")
			}
		}
		if q.items != nil || cap(q.items) != 0 || q.head != 0 {
			t.Fatalf("outboundQueue retained oversized slice: len=%d cap=%d head=%d", len(q.items), cap(q.items), q.head)
		}
	})
}

func BenchmarkHostQueuePushPopCycles(b *testing.B) {
	msg := &pb.Message{Type: pb.MsgHeartbeat.Enum()}
	payload := []byte("proposal-payload")
	out := outboundItem{
		message: raftmember.OutboundMessage{From: 1, To: 2, Message: msg},
		size:    32,
	}

	b.Run("MessageQueue_1", func(b *testing.B) {
		var q messageQueue
		q.push(queuedMessage{message: msg, size: 16})
		_, _ = q.pop()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			q.push(queuedMessage{message: msg, size: 16})
			_, _ = q.pop()
		}
	})

	b.Run("ProposalQueue_1", func(b *testing.B) {
		var q proposalQueue
		q.push(queuedProposal{data: payload, token: ProposalToken{1}, tracked: true})
		_, _ = q.pop()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			q.push(queuedProposal{data: payload, token: ProposalToken{1}, tracked: true})
			_, _ = q.pop()
		}
	})

	b.Run("OutboundQueue_1", func(b *testing.B) {
		var q outboundQueue
		q.push(out)
		_, _ = q.pop()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			q.push(out)
			_, _ = q.pop()
		}
	})

	b.Run("OutboundQueue_Burst16", func(b *testing.B) {
		var q outboundQueue
		for range 16 {
			q.push(out)
		}
		for range 16 {
			_, _ = q.pop()
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for range 16 {
				q.push(out)
			}
			for range 16 {
				_, _ = q.pop()
			}
		}
	})
}

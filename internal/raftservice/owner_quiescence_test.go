package raftservice

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type activeTickFakeHost struct {
	ownerHost
	active      atomic.Bool
	activeTicks atomic.Int64
	wakeCalls   atomic.Int64
	mu          sync.Mutex
	wokenGroup  raftmember.GroupKey
	tickSignal  chan struct{}
}

func (h *activeTickFakeHost) HasActiveGroups() bool {
	return h.active.Load()
}

func (h *activeTickFakeHost) RequestTickActive() (int, int, error) {
	if !h.active.Load() {
		return 0, 1, nil
	}
	h.activeTicks.Add(1)
	select {
	case h.tickSignal <- struct{}{}:
	default:
	}
	return 1, 0, nil
}

func (h *activeTickFakeHost) WakeGroup(group raftmember.GroupKey) error {
	h.mu.Lock()
	h.wokenGroup = group
	h.mu.Unlock()
	h.active.Store(true)
	h.wakeCalls.Add(1)
	return nil
}

func (h *activeTickFakeHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (h *activeTickFakeHost) RunOne() (multiraft.Progress, bool, error) {
	return multiraft.Progress{}, false, nil
}

func (h *activeTickFakeHost) Close() error { return nil }

func TestOwnerUsesActiveTickHostAndWakeGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	group := peerServerTestGroup()
	host := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	host.active.Store(true)
	pulse := make(chan struct{}, 1)
	owner := &Owner{
		host:    host,
		groups:  []raftmember.GroupKey{group},
		pulse:   pulse,
		ingress: make(chan ownerRequest, 4),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		limits:  Limits{MaxIngressItems: 4, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096},
	}

	done := make(chan error, 1)
	go func() { done <- owner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	<-owner.ready

	// Active host receives RequestTickActive.
	pulse <- struct{}{}
	select {
	case <-host.tickSignal:
	case <-ctx.Done():
		t.Fatal("active host did not receive RequestTickActive")
	}
	if !owner.hasActiveGroups() {
		t.Fatal("hasActiveGroups()=false while active")
	}

	// Quiesce host -> hasActiveGroups() becomes false and pulses do not tick.
	host.active.Store(false)
	if owner.hasActiveGroups() {
		t.Fatal("hasActiveGroups()=true while quiescent")
	}
	beforeTicks := host.activeTicks.Load()
	for range 5 {
		pulse <- struct{}{}
		time.Sleep(2 * time.Millisecond)
	}
	if got := host.activeTicks.Load(); got != beforeTicks {
		t.Fatalf("quiescent host received %d active ticks, want 0", got-beforeTicks)
	}

	// WakeGroup immediately restores active state and resumes ticking.
	if err := owner.WakeGroup(ctx, group); err != nil {
		t.Fatalf("WakeGroup: %v", err)
	}
	if !owner.hasActiveGroups() || host.wakeCalls.Load() != 1 {
		t.Fatalf("WakeGroup did not wake host: active=%v wakes=%d",
			owner.hasActiveGroups(), host.wakeCalls.Load())
	}
	pulse <- struct{}{}
	select {
	case <-host.tickSignal:
	case <-ctx.Done():
		t.Fatal("woken host did not resume RequestTickActive")
	}
}

func TestExecutionOwnersFanoutTicksSkipsQuiescentLanes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	activeHost := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	activeHost.active.Store(true)
	quiescentHost := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	quiescentHost.active.Store(false)

	pulse := make(chan struct{}, 1)
	tick0 := make(chan struct{}, 8)
	tick1 := make(chan struct{}, 8)
	owners := &ExecutionOwners{
		owners: []*Owner{
			{host: activeHost},
			{host: quiescentHost},
		},
		pulse: pulse,
		ticks: []chan struct{}{tick0, tick1},
	}

	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		owners.fanoutTicks(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-fanoutDone
	})

	for range 5 {
		pulse <- struct{}{}
		select {
		case <-tick0:
		case <-ctx.Done():
			t.Fatal("active lane did not receive fanout tick")
		}
	}
	select {
	case <-tick1:
		t.Fatal("quiescent lane unexpectedly received fanout tick")
	default:
	}

	// Un-quiesce lane 1 -> immediately receives the very next pulse.
	quiescentHost.active.Store(true)
	pulse <- struct{}{}
	select {
	case <-tick1:
	case <-ctx.Done():
		t.Fatal("woken lane did not receive next fanout tick")
	}
}

package distributedtxn

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

type fanoutParticipant struct {
	ParticipantStore
	active, staged, resolved atomic.Int32
	stageReady, releaseReady chan struct{}
	violation                atomic.Bool
	groups                   int32
}

func (p *fanoutParticipant) barrier(ctx context.Context, n int32, ready chan struct{}) error {
	count := p.active.Add(1)
	defer p.active.Add(-1)
	if count > participantWidth {
		p.violation.Store(true)
	}
	if n == participantWidth {
		close(ready)
	}
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *fanoutParticipant) StageIntents(ctx context.Context, group, id uint64, read, ts hlc.Timestamp, intents []WriteIntent) error {
	if err := p.barrier(ctx, p.staged.Add(1), p.stageReady); err != nil {
		return err
	}
	return p.ParticipantStore.StageIntents(ctx, group, id, read, ts, intents)
}

func (p *fanoutParticipant) ResolveIntent(ctx context.Context, group, id uint64, ts hlc.Timestamp, commit bool) error {
	if p.staged.Load() != p.groups || !commit {
		p.violation.Store(true)
	}
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if err := p.barrier(wait, p.resolved.Add(1), p.releaseReady); err != nil {
		return err
	}
	return p.ParticipantStore.ResolveIntent(ctx, group, id, ts, commit)
}

func TestInteractiveBoundedParticipants(t *testing.T) {
	p := &fanoutParticipant{ParticipantStore: NewMemoryParticipantStore(), groups: 17, stageReady: make(chan struct{}), releaseReady: make(chan struct{})}
	c, err := NewInteractiveCoordinator(InteractiveConfig{Clock: hlc.NewClock(nil, 0), Participants: p, Decisions: NewMemoryDecisionStore()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= int(p.groups); i++ {
		if err = tx.Put(ctx, uint64(i), []byte{byte(i)}, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if p.violation.Load() || p.active.Load() != 0 || p.resolved.Load() != p.groups {
		t.Fatalf("invalid fanout, active=%d resolved=%d", p.active.Load(), p.resolved.Load())
	}
}

type fanoutResolver struct {
	ParticipantStore
	calls atomic.Int32
	fail  error
}

func (p *fanoutResolver) ResolveIntent(_ context.Context, group, id uint64, ts hlc.Timestamp, commit bool) error {
	p.calls.Add(1)
	if group == 2 {
		return p.fail
	}
	return nil
}

func TestInteractiveFanoutCompletesFailedRelease(t *testing.T) {
	p := &fanoutResolver{fail: errors.New("fail")}
	c := InteractiveCoordinator{cfg: InteractiveConfig{Participants: p}}
	for _, commit := range []bool{false, true} {
		p.calls.Store(0)
		if err := c.resolveAllParticipants(t.Context(), []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}, 1, hlc.Timestamp{}, commit); err != p.fail || p.calls.Load() != 9 {
			t.Fatal(err, p.calls.Load())
		}
	}
}

func BenchmarkInteractiveParticipantResolution(b *testing.B) {
	p := &fanoutResolver{}
	c := InteractiveCoordinator{cfg: InteractiveConfig{Participants: p}}
	groups := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := c.resolveAllParticipants(ctx, groups, 1, hlc.Timestamp{}, true); err != nil {
			b.Fatal(err)
		}
	}
}

// A cancelled prepare must join its sibling proposals before the abort
// decision is released. Subsequent transactions must be able to borrow all
// helpers again, even if the refused request held every slot.
type cancelledPrepareStore struct {
	ParticipantStore
	started, active, resolved atomic.Int32
	ready                     chan struct{}
	violation                 atomic.Bool
	refusal                   error
}

func (p *cancelledPrepareStore) StageIntents(ctx context.Context, group, id uint64, read, ts hlc.Timestamp, intents []WriteIntent) error {
	p.active.Add(1)
	defer p.active.Add(-1)
	if p.started.Add(1) == participantWidth {
		close(p.ready)
	}
	if group == 1 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.ready:
			return p.refusal
		}
	}
	<-ctx.Done()
	return ctx.Err()
}
func (p *cancelledPrepareStore) ResolveIntent(_ context.Context, group, id uint64, ts hlc.Timestamp, commit bool) error {
	if commit || p.active.Load() != 0 {
		p.violation.Store(true)
	}
	p.resolved.Add(1)
	return nil
}
func TestInteractivePrepareCancellationJoinsAndReturnsWorkers(t *testing.T) {
	p := &cancelledPrepareStore{ParticipantStore: NewMemoryParticipantStore(), ready: make(chan struct{}), refusal: errors.New("refused")}
	c, err := NewInteractiveCoordinator(InteractiveConfig{Clock: hlc.NewClock(nil, 0), Participants: p, Decisions: NewMemoryDecisionStore()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 9; i++ {
		if err := tx.Put(ctx, uint64(i), []byte{byte(i)}, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, p.refusal) {
		t.Fatalf("commit error %v", err)
	}
	if p.violation.Load() || p.active.Load() != 0 || p.resolved.Load() != 9 || len(availableParticipants) != participantWidth-1 {
		t.Fatalf("unjoined prepare: active=%d resolved=%d available=%d", p.active.Load(), p.resolved.Load(), len(availableParticipants))
	}
}

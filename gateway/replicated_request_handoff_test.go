package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

type handoffLedger struct {
	typedServiceLedger
	first     DurableRequestLedgerHome
	calls     int
	ambiguous bool
}

func (l *handoffLedger) ApplyCAS(ctx context.Context, h DurableRequestLedgerHome, k requestledger.RequestKey, cas DurableRequestLifecycleCAS) (DurableRequestLifecycleCASResult, error) {
	l.calls++
	if l.calls == 1 {
		l.first = h
		if l.ambiguous {
			return DurableRequestLifecycleCASResult{}, ErrDurableRequestStaleHome
		}
		return DurableRequestLifecycleCASResult{Applied: 200, Ledger: replicatedstate.RequestLedgerCompletionResult{ResultCode: replicatedstate.ResultRequestLedgerWrongRange}}, nil
	}
	if h.Identity == l.first.Identity || h.Point != l.first.Point || h.TopologyGeneration <= l.first.TopologyGeneration {
		return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
	}
	return l.typedServiceLedger.ApplyCAS(ctx, h, k, cas)
}

func TestLedgerHandoffAdmission(t *testing.T) {
	base, plan := splitLedgerFixture(t)
	tr, err := plan.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	req := durableFaultRequest(t, durableFaultTargets(t))
	for _, ambiguous := range []bool{false, true} {
		cat := NewCatalogHolder(base)
		holder, err := NewCatalogDurableRequestLedgerTopologyHolder(cat)
		if err != nil {
			t.Fatal(err)
		}
		reads := 0
		holder.readCertified = func(context.Context) (*Snapshot, error) {
			reads++
			if reads == 1 {
				return base, nil
			}
			cat.ptr.Store(tr.next)
			return tr.next, nil
		}
		ledger := &handoffLedger{ambiguous: ambiguous}
		svc, err := newDurableRequestService(holder, ledger, typedServiceRunnerStop{}, new(typedServicePinStop))
		if err != nil {
			t.Fatal(err)
		}
		res, err := svc.Begin(t.Context(), req)
		if ambiguous {
			if err == nil || ledger.calls != 1 || reads != 0 {
				t.Fatal("ambiguous create was retried", err, ledger.calls, reads)
			}
			continue
		}
		if err != nil || !res.Created || res.Home.Identity == plan.Parent || res.Applied != 2 || ledger.applies != 1 || ledger.calls != 2 || reads != 2 {
			t.Fatal(err, ledger.calls, ledger.applies, reads, res.Applied)
		}
	}
}

func TestLedgerHandoffCancel(t *testing.T) {
	base, _ := splitLedgerFixture(t)
	holder, _ := NewCatalogDurableRequestLedgerTopologyHolder(NewCatalogHolder(base))
	h, _, _ := holder.Lookup(requestledger.LedgerHome{3})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	holder.readCertified = func(context.Context) (*Snapshot, error) { cancel(); return base, nil }
	if _, err := holder.successor(ctx, h); !errors.Is(err, context.Canceled) || holder.catalog.refresh.active != nil {
		t.Fatal(err)
	}
}
func BenchmarkLedgerHandoffPublished(b *testing.B) {
	base, p := splitLedgerFixture(b)
	tr, err := p.prepare(base)
	if err != nil {
		b.Fatal(err)
	}
	h, _ := NewCatalogDurableRequestLedgerTopologyHolder(NewCatalogHolder(base))
	old, _, _ := h.Lookup(requestledger.LedgerHome{1})
	h.catalog.ptr.Store(tr.next)
	if err = h.RefreshFromCatalog(); err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err = h.successor(ctx, old); err != nil {
			b.Fatal(err)
		}
	}
}

// A cancelled owner must not cancel another gateway request that is waiting
// for the same catalog. Neither request may mutate the stale route.
func TestLedgerHandoffRefreshOwnerCancellation(t *testing.T) {
	base, plan := splitLedgerFixture(t)
	tr, err := plan.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	c := NewCatalogHolder(base)
	holder, err := NewCatalogDurableRequestLedgerTopologyHolder(c)
	if err != nil {
		t.Fatal(err)
	}
	old, _, _ := holder.Lookup(requestledger.LedgerHome{0x81})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	holder.readCertified = func(owner context.Context) (*Snapshot, error) {
		if owner == ctx {
			close(started)
			<-owner.Done()
			return nil, owner.Err()
		}
		c.leaseMu.Lock()
		c.installSnapshotLocked(tr.next)
		c.leaseMu.Unlock()
		return tr.next, nil
	}
	failed := make(chan error, 1)
	go func() { _, err := holder.successor(ctx, old); failed <- err }()
	select {
	case <-started:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	live := make(chan error, 1)
	go func() {
		next, err := holder.successor(t.Context(), old)
		if err == nil && (next.Identity != plan.Right.Identity || next.Point != old.Point) {
			err = ErrDurableRequestConflict
		}
		live <- err
	}()
	cancel()
	if err = <-failed; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = <-live; err != nil {
		t.Fatal(err)
	}
}

package gateway

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

type splitScheduleLease uint64

func (l *splitScheduleLease) BindEpoch(ctx context.Context, epoch uint64) (context.Context, context.CancelFunc, error) {
	return ctx, func() {}, l.VerifyEpoch(epoch)
}

func (l *splitScheduleLease) Lease() (uint64, bool) { return uint64(*l), *l != 0 }
func (l *splitScheduleLease) VerifyEpoch(epoch uint64) error {
	if epoch == 0 || epoch != uint64(*l) {
		return ErrReplicatedCatalogConflict
	}
	return nil
}

func TestRequestLedgerSplitPressure(t *testing.T) {
	u := replicatedstate.RequestLedgerUsage{Enabled: true, CapacityBytes: 110, CleanupReserveBytes: 10, ResidentBytes: 72, ReservedBytes: 7}
	if ledgerSplitDue(u) {
		t.Fatal("below threshold")
	}
	u.ReservedBytes++
	if !ledgerSplitDue(u) {
		t.Fatal("missed budget")
	}
	u.CapacityBytes++
	if ledgerSplitDue(u) {
		t.Fatal("rounded down")
	}
	u.Frozen = true
	if !ledgerSplitDue(u) {
		t.Fatal("frozen handoff")
	}
	u.Frozen = false
	u.CapacityBytes = math.MaxUint64
	u.ResidentBytes = math.MaxUint64
	if !ledgerSplitDue(u) {
		t.Fatal("overflow")
	}
}

func TestRequestLedgerSplitSchedule(t *testing.T) {
	if !catalogDurabilitySupported() {
		t.Skip("requires workspace locks")
	}
	ctx := t.Context()
	lease := splitScheduleLease(0)
	base, p := splitLedgerFixture(t)
	a := &ReplicatedCatalogAuthority{holder: NewCatalogHolder(base)}
	c := &RequestLedgerSplitController{Plan: p, Workspace: &RequestLedgerSplitWorkspace{Directory: filepath.Join(t.TempDir(), "split"), Key: [32]byte{1}}, Source: &replicatedstate.Machine{}}
	s, err := NewRequestLedgerSplitScheduler(a, &lease, []*RequestLedgerSplitController{c})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewRequestLedgerSplitScheduler(a, &lease, []*RequestLedgerSplitController{c, c}); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatal("duplicate ownership")
	}
	standby := &RequestLedgerSplitController{Plan: p, Workspace: c.Workspace, Source: &replicatedstate.Machine{}}
	waiting, err := NewRequestLedgerSplitScheduler(a, &lease, []*RequestLedgerSplitController{standby})
	if err != nil {
		t.Fatal(err)
	}
	var u replicatedstate.RequestLedgerUsage
	u.Enabled, u.CapacityBytes = true, 100
	copy(u.Range.Identity[:], p.Parent[:])
	reads, runs := 0, 0
	read := func(*replicatedstate.Machine) (replicatedstate.RequestLedgerUsage, error) { reads++; return u, nil }
	run := func(worker *RequestLedgerSplitController, ctx context.Context) error {
		runs++
		if worker != c || worker.Authority != a {
			t.Fatal("unexpected owner")
		}
		if busy, e := s.pass(ctx, read, nil); busy || e != nil {
			t.Fatal("overlapping split")
		}
		if runs == 1 {
			var w ledgerWorkspace
			_, e := w.open(ctx, c.Workspace, base, c.Plan)
			if e = errors.Join(e, w.close()); e != nil {
				t.Fatal(e)
			}
			lease++
		}
		return worker.guard.check(ctx)
	}
	if started, e := s.pass(ctx, read, run); started || e != nil || reads != 0 {
		t.Fatal("not leader")
	}
	lease++
	if started, e := s.pass(ctx, read, run); started || e != nil || reads != 1 {
		t.Fatal("cold split")
	}
	u.ResidentBytes = 80
	if started, e := s.pass(ctx, read, run); !started || !errors.Is(e, ErrReplicatedCatalogConflict) || runs != 1 {
		t.Fatal("lost lease", e)
	}
	// The new lease owner sees a cold range but the durable plan survives.
	u.ResidentBytes = 0
	if started, e := waiting.pass(ctx, nil, func(worker *RequestLedgerSplitController, ctx context.Context) error { return worker.guard.check(ctx) }); !started || e != nil {
		t.Fatal("already-open standby missed saved plan", e)
	}
	c.Plan = RequestLedgerSplit{}
	s, err = NewRequestLedgerSplitScheduler(a, &lease, []*RequestLedgerSplitController{c})
	if err != nil {
		t.Fatal(err)
	}
	if c.Plan.Parent != p.Parent || c.Plan.Epoch != p.Epoch {
		t.Fatal("missing saved plan")
	}
	if started, e := s.pass(ctx, read, run); !started || e != nil || runs != 2 || reads != 2 {
		t.Fatal("missed handoff", e)
	}
	if started, e := s.pass(ctx, read, run); started || e != nil || runs != 2 {
		t.Fatal("completed transfer repeated")
	}
}

func TestRequestLedgerSplitScheduleFairRetry(t *testing.T) {
	var s RequestLedgerSplitScheduler
	for i := 1; i <= 2; i++ {
		c := &RequestLedgerSplitController{Plan: RequestLedgerSplit{Parent: replication.Digest{byte(i)}}}
		s.slots = append(s.slots, ledgerSplitSlot{controller: c, pending: true})
	}
	for i, want := range []byte{1, 2, 1} {
		started, err := s.pass(t.Context(), nil, func(c *RequestLedgerSplitController, _ context.Context) error {
			if c.Plan.Parent[0] != want {
				t.Fatal("starved unrelated transfer")
			}
			if i == 0 {
				return context.DeadlineExceeded
			}
			return nil
		})
		if !started || (i == 0) != errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(i, err)
		}
	}
}

func BenchmarkRequestLedgerSplitSchedule(b *testing.B) {
	ctx := b.Context()
	var s RequestLedgerSplitScheduler
	for i := 0; i < 64; i++ {
		c := &RequestLedgerSplitController{Plan: RequestLedgerSplit{Parent: replication.Digest{1}}}
		s.slots = append(s.slots, ledgerSplitSlot{controller: c})
	}
	read := func(*replicatedstate.Machine) (replicatedstate.RequestLedgerUsage, error) {
		u := replicatedstate.RequestLedgerUsage{Enabled: true, CapacityBytes: 100, ResidentBytes: 79}
		u.Range.Identity[0] = 1
		return u, nil
	}
	b.ReportAllocs()
	for b.Loop() {
		if started, err := s.pass(ctx, read, nil); started || err != nil {
			b.Fatal(err)
		}
	}
}

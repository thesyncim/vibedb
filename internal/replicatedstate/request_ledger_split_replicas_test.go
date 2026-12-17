package replicatedstate

import (
	"context"
	"errors"
	"testing"
)

type splitReplicaFixture struct {
	*liveSplit
	replicas [2][3]*Machine
	stores   [2][3]normalBatchFixture
}

func preStageReplicas(t testing.TB) *splitReplicaFixture {
	t.Helper()
	c := &splitReplicaFixture{liveSplit: preStage(t)}
	for side, group := range c.replicas {
		binding, image := c.journal.Left, c.pair.Left
		if side == 1 {
			binding, image = c.journal.Right, c.pair.Right
		}
		for i := range group {
			f := newLedgerBootstrapFixture(t, binding, image.Child)
			c.stores[side][i] = f
			c.replicas[side][i] = f.machine
			if err := f.machine.PreStageRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
				t.Fatal(err)
			}
		}
	}
	return c
}

func (c *splitReplicaFixture) release(ctx context.Context) ([2][3]RequestLedgerBootstrapProof, error) {
	return c.source.machine.BootstrapRequestLedgerSplitReplicas(ctx, c.replicas, c.journal, c.a, c.b, &c.scratch)
}

func TestRequestLedgerSplitReplicas(t *testing.T) {
	c := preStageReplicas(t)
	var zero [2][3]RequestLedgerBootstrapProof
	if got, err := c.release(t.Context()); err == nil || got != zero {
		t.Fatal("released without freeze", err)
	}
	c.freeze(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := c.release(ctx); !errors.Is(err, context.Canceled) || got != zero {
		t.Fatal("cancel", err)
	}
	saved := c.replicas[1][2]
	c.replicas[1][2] = c.replicas[1][0]
	if got, err := c.release(t.Context()); !errors.Is(err, ErrWrongBinding) || got != zero {
		t.Fatal("alias", err)
	}
	c.replicas[1][2] = saved
	for _, group := range c.replicas {
		for _, m := range group {
			if _, err := m.RequestLedgerUsage(); !errors.Is(err, ErrLedgerImportPending) {
				t.Fatal("premature release", err)
			}
		}
	}
	// Fail one member after the gate. Other commits can complete, but no
	// partial set of receipts may escape to the catalog authority.
	capacity := saved.options.RequestLedgerCapacityBytes
	saved.options.RequestLedgerCapacityBytes = 0
	if got, err := c.release(t.Context()); !errors.Is(err, ErrInvalidOptions) || got != zero {
		t.Fatal("partial proofs", err)
	}
	saved.options.RequestLedgerCapacityBytes = capacity
	if _, err := c.replicas[0][0].RequestLedgerUsage(); err != nil {
		t.Fatal("independent release", err)
	}
	if _, err := saved.RequestLedgerUsage(); !errors.Is(err, ErrLedgerImportPending) {
		t.Fatal("pending child", err)
	}
	// Recover one released root, lose all cached witnesses and retry.
	reopened, _ := crashReopenWALBackedFixture(t, c.stores[0][0], 4096)
	c.replicas[0][0] = reopened.machine
	c.scratch = RequestLedgerSplitScratch{}
	got, err := c.release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for side, group := range got {
		image := c.pair.Left
		if side == 1 {
			image = c.pair.Right
		}
		for _, root := range group {
			if !root.Valid() || root.Image() != image || root.Drain() != got[0][0].Drain() {
				t.Fatal("mismatched receipt")
			}
		}
	}
	if retry, err := c.release(t.Context()); err != nil || retry != got {
		t.Fatal("retry", err)
	}
}

func BenchmarkRequestLedgerSplitReplicas(b *testing.B) {
	for _, name := range []string{"serial", "parallel"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.StopTimer()
			scope := &ledgerReleaseScope{TB: b}
			defer scope.close()
			for i := 0; i < b.N; i++ {
				c := preStageReplicas(scope)
				c.freeze(scope)
				b.StartTimer()
				if name == "parallel" {
					if _, err := c.release(b.Context()); err != nil {
						b.Fatal(err)
					}
				} else {
					for _, group := range c.replicas {
						for _, m := range group {
							if _, err := m.BootstrapRequestLedgerSplit(b.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
								b.Fatal(err)
							}
						}
					}
				}
				b.StopTimer()
				scope.close()
			}
		})
	}
}

func BenchmarkRequestLedgerSplitReplicasRetry(b *testing.B) {
	c := preStageReplicas(b)
	c.freeze(b)
	roots, err := c.release(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	if got, err := c.release(b.Context()); err != nil || got != roots {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got, err := c.release(b.Context()); err != nil || got != roots {
			b.Fatal(err)
		}
	}
}

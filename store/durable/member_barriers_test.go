package durable

import (
	"errors"
	"testing"
)

func TestCheckpointGroupBarrierReuse(t *testing.T) {
	_, members, log, g := newCheckpointGroupTestStoreWithNames(t, 1, "a", "b", "c", "d", "e", "f", "system")
	checkpointGroupPut(t, g, 1, members, "first")
	if err := g.MaybeCheckpoint(); err != nil {
		t.Fatal(err)
	}
	b := log.barriers
	if b == nil || b.workers != 3 {
		t.Fatal("expected three workers for seven members")
	}
	if err := g.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointGroupPut(t, g, 2, members, "reuse")
	if err := g.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if log.barriers != b || b.op.group != nil || b.op.prepare != nil || b.op.resolver != nil {
		t.Fatal("barriers retained participant state or were replaced")
	}
	for _, r := range b.results {
		if r != (memberResult{}) {
			t.Fatal("retained result", r)
		}
	}
	if err := log.Close(); !errors.Is(err, ErrCheckpointGroupOwned) || log.barriers != nil {
		t.Fatal("owned close", err)
	}
	checkpointGroupPut(t, g, 3, members, "second")
	if err := g.MaybeCheckpoint(); err != nil {
		t.Fatal(err)
	}
	if log.barriers == nil || log.barriers == b {
		t.Fatal("workers did not restart")
	}
	if err := g.Checkpoint(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkCheckpointGroupCleanMemberBarriers(b *testing.B) {
	_, _, log, g := newCheckpointGroupTestStore(b, 1)
	g.mu.Lock()
	defer g.mu.Unlock()
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	op := memberOperation{group: g, phase: syncCertificate}
	if err := log.runBarriersLocked(op); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := log.runBarriersLocked(op); err != nil {
			b.Fatal(err)
		}
	}
}

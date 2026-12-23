package raftmember

import "testing"

func TestStragglerUrgentLockFreeAndZeroAllocsWarm(t *testing.T) {
	var c NodeCheckpointCoordinator
	c.urgentStraggler0.Store(11)
	c.urgentStraggler1.Store(22)

	if c.consumeStragglerUrgent(99) {
		t.Fatal("unexpected urgent hit for 99")
	}
	if !c.consumeStragglerUrgent(11) {
		t.Fatal("expected urgent hit for 11")
	}
	if c.consumeStragglerUrgent(11) {
		t.Fatal("expected second consume of 11 to return false")
	}
	c.clearUrgentStragglers()
	if c.consumeStragglerUrgent(22) {
		t.Fatal("expected clear to drop 22")
	}

	missAllocs := testing.AllocsPerRun(200, func() {
		if c.consumeStragglerUrgent(99) {
			t.Fatal("unexpected hit")
		}
	})
	if missAllocs != 0 {
		t.Fatalf("warm consumeStragglerUrgent miss allocs = %v, want 0", missAllocs)
	}
}

func BenchmarkConsumeStragglerUrgentParallel(b *testing.B) {
	var c NodeCheckpointCoordinator
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if c.consumeStragglerUrgent(42) {
				b.Fatal("unexpected hit")
			}
		}
	})
}

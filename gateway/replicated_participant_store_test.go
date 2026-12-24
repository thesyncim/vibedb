package gateway

import (
	"testing"
)

func TestParticipantGroupTableZeroAllocs(t *testing.T) {
	s := &ReplicatedShardParticipantStore{
		groups: make(map[uint64]*replicatedParticipantGroup),
	}
	const count = 64
	for i := range uint64(count) {
		g := s.getOrCreateGroup(i + 1)
		if g == nil {
			t.Fatalf("nil group for %d", i+1)
		}
	}
	for i := range uint64(count) {
		if s.getGroup(i+1) == nil {
			t.Fatalf("missing group %d", i+1)
		}
	}
	if s.getGroup(999999) != nil {
		t.Fatal("unexpected hit for missing group")
	}

	if a := testing.AllocsPerRun(500, func() {
		if s.getGroup(32) == nil {
			t.Fatal("missing")
		}
	}); a != 0 {
		t.Fatalf("getGroup allocated %v times warm, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		s.CleanupTxn(42)
	}); a != 0 {
		t.Fatalf("CleanupTxn allocated %v times warm, want 0", a)
	}
}

func BenchmarkParticipantGroupLookupAndCleanup(b *testing.B) {
	s := &ReplicatedShardParticipantStore{
		groups: make(map[uint64]*replicatedParticipantGroup),
	}
	const count = 64
	for i := range uint64(count) {
		s.getOrCreateGroup(i + 1)
	}
	b.Run("GetGroup_Map_64", func(b *testing.B) {
		b.ReportAllocs()
		var id uint64
		for b.Loop() {
			id = (id + 1) & 63
			if s.groups[id+1] == nil {
				b.Fatal("missing")
			}
		}
	})
	b.Run("GetGroup_Flat_64", func(b *testing.B) {
		b.ReportAllocs()
		var id uint64
		for b.Loop() {
			id = (id + 1) & 63
			if s.getGroup(id+1) == nil {
				b.Fatal("missing")
			}
		}
	})
	b.Run("CleanupTxn_Alloc_64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			groups := make([]*replicatedParticipantGroup, 0, len(s.groups))
			for _, g := range s.groups {
				groups = append(groups, g)
			}
			for _, g := range groups {
				g.mu.Lock()
				g.clearTxnReadsLocked(42)
				s.maybeAmortizedGCLocked(g)
				g.mu.Unlock()
			}
		}
	})
	b.Run("CleanupTxn_Flat_64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.CleanupTxn(42)
		}
	})
}

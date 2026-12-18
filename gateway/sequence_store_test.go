package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func createSequenceStmt(t *testing.T, text string) *sqlast.CreateSequenceStmt {
	t.Helper()
	tree, err := sqlast.ParseStatement(text)
	if err != nil || tree.CreateSequence == nil {
		t.Fatal(text, err)
	}
	return tree.CreateSequence
}

// Two gateways share one replicated sequence. Every value must be issued
// exactly once, including across block reservations and a drop/recreate.
func TestReplicatedSequenceStoreDisjointAcrossGateways(t *testing.T) {
	authority, _, snap := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(snap), 0x73)
	a := newClusterSequenceManager(ReplicatedSequenceStore{Authority: authority})
	b := newClusterSequenceManager(ReplicatedSequenceStore{Authority: peer})
	ctx := t.Context()
	if err := a.CreateSequence(ctx, createSequenceStmt(t, "CREATE SEQUENCE ids CACHE 3"), nil); err != nil {
		t.Fatal(err)
	}
	if err := b.CreateSequence(ctx, createSequenceStmt(t, "CREATE SEQUENCE ids"), nil); !errors.Is(err, driver.ErrSequenceExists) {
		t.Fatalf("duplicate create: %v", err)
	}
	if !b.Exists("ids") {
		t.Fatal("peer cannot see sequence")
	}
	seen := make(map[int64]bool)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, m := range []*clusterSequenceManager{a, b, a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				v, err := m.NextVal("ids")
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				if seen[v] {
					t.Errorf("value %d issued twice", v)
				}
				seen[v] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != 100 {
		t.Fatalf("issued %d values", len(seen))
	}
	// setval on one gateway moves the other past it at its next reservation.
	if _, err := b.SetVal("ids", 1000, true); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		v, err := a.NextVal("ids")
		if err != nil {
			t.Fatal(err)
		}
		if seen[v] {
			t.Fatalf("value %d reissued after setval", v)
		}
		seen[v] = true
	}
	if v, err := a.NextVal("ids"); err != nil || v <= 1000 {
		t.Fatalf("after peer setval got %d, %v", v, err)
	}
	listed, err := b.ListSequences()
	if err != nil || len(listed) != 1 || listed[0].Name != "ids" {
		t.Fatalf("list %+v %v", listed, err)
	}
	drop, err := sqlast.ParseStatement("DROP SEQUENCE ids")
	if err != nil {
		t.Fatal(err)
	}
	if err = b.DropSequence(ctx, drop.DropSequence); err != nil {
		t.Fatal(err)
	}
	// a still caches a block; its next reservation must observe the drop.
	for range 4 {
		if _, err = a.NextVal("ids"); errors.Is(err, driver.ErrSequenceNotFound) {
			break
		}
	}
	if !errors.Is(err, driver.ErrSequenceNotFound) {
		t.Fatalf("dropped sequence still served: %v", err)
	}
	if err = a.CreateSequence(ctx, createSequenceStmt(t, "CREATE SEQUENCE ids START 5"), nil); err != nil {
		t.Fatal(err)
	}
	if v, err := b.NextVal("ids"); err != nil || v != 5 {
		t.Fatalf("recreated sequence on peer: %d %v", v, err)
	}
	if listed, err = a.ListSequences(); err != nil || len(listed) != 1 {
		t.Fatalf("list after recreate %+v %v", listed, err)
	}
	// A fresh gateway loads the shared state.
	c := newClusterSequenceManager(ReplicatedSequenceStore{Authority: peer})
	if v, err := c.NextVal("ids"); err != nil || v != 6 {
		t.Fatalf("fresh gateway: %d %v", v, err)
	}
}

// The cached path must stay free of store I/O and allocation.
func BenchmarkClusterSequenceNextValCached(b *testing.B) {
	m := newClusterSequenceManager(&memoryKeyedSequences{rows: map[string]ClusterSequenceRecord{}})
	tree, err := sqlast.ParseStatement("CREATE SEQUENCE ids CACHE 1000000000")
	if err != nil {
		b.Fatal(err)
	}
	if err = m.CreateSequence(b.Context(), tree.CreateSequence, nil); err != nil {
		b.Fatal(err)
	}
	if _, err = m.NextVal("ids"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err = m.NextVal("ids"); err != nil {
			b.Fatal(err)
		}
	}
}

type memoryKeyedSequences struct {
	mu   sync.Mutex
	rows map[string]ClusterSequenceRecord
}

func (s *memoryKeyedSequences) LoadSequence(_ context.Context, name string) (ClusterSequenceRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.rows[name]
	return rec, ok, nil
}

func (s *memoryKeyedSequences) SwapSequence(_ context.Context, name string, prior, next *ClusterSequenceRecord) (ClusterSequenceRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.rows[name]
	if prior == nil && ok || prior != nil && (!ok || cur != *prior) {
		return cur, false, nil
	}
	if next == nil {
		delete(s.rows, name)
		return cur, true, nil
	}
	s.rows[name] = *next
	return *next, true, nil
}

func (s *memoryKeyedSequences) ListSequences(context.Context) ([]ClusterSequenceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ClusterSequenceRecord, 0, len(s.rows))
	for _, rec := range s.rows {
		out = append(out, rec)
	}
	return out, nil
}

func (s *memoryKeyedSequences) Load(ctx context.Context) ([]ClusterSequenceRecord, error) {
	return s.ListSequences(ctx)
}
func (s *memoryKeyedSequences) Save(context.Context, []ClusterSequenceRecord) error { return nil }

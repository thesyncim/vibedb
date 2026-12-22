package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/sequence"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func newSequenceState(t testing.TB, text string) sequence.State {
	t.Helper()
	tree, err := sqlast.ParseStatement(text)
	if err != nil || tree.CreateSequence == nil {
		t.Fatal(text, err)
	}
	state, err := sequence.Create(tree.CreateSequence.Options, "BIGINT")
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// countingCatalog counts the round trips to the replicated catalog.
type countingCatalog struct {
	DistributedProcedureStore
	loads, swaps int
}

func (c *countingCatalog) LoadProcedure(ctx context.Context, name string) ([]byte, error) {
	c.loads++
	return c.DistributedProcedureStore.LoadProcedure(ctx, name)
}

func (c *countingCatalog) SwapProcedure(ctx context.Context, name string, old, next []byte) (bool, error) {
	c.swaps++
	return c.DistributedProcedureStore.SwapProcedure(ctx, name, old, next)
}

// A nextval is one write, and none while a CACHE block lasts.
func TestClusterSequenceNextValRoundTrips(t *testing.T) {
	catalog := &countingCatalog{DistributedProcedureStore: new(procedureTestStore)}
	c := newClusterSequences(catalog)
	for name, ddl := range map[string]string{"one": "CREATE SEQUENCE one", "cached": "CREATE SEQUENCE cached CACHE 10"} {
		if _, err := c.create(t.Context(), name, newSequenceState(t, ddl), 0); err != nil {
			t.Fatal(err)
		}
	}
	for name, writes := range map[string]int{"one": 20, "cached": 2} {
		catalog.loads, catalog.swaps = 0, 0
		for want := int64(1); want <= 20; want++ {
			if v, err := c.NextVal(name); err != nil || v != want {
				t.Fatal(name, v, err)
			}
		}
		if catalog.loads != 0 || catalog.swaps != writes {
			t.Fatalf("%s: 20 values took %d reads and %d writes, want 0 and %d", name, catalog.loads, catalog.swaps, writes)
		}
	}
}

// The catalog compares records by their bytes, so a state has one encoding.
func TestClusterSequenceRecordRoundTrip(t *testing.T) {
	for _, ddl := range []string{
		"CREATE SEQUENCE s",
		"CREATE SEQUENCE s AS SMALLINT INCREMENT BY -3 MINVALUE -30000 MAXVALUE 7 START 7 CACHE 12 CYCLE",
		"CREATE SEQUENCE s MINVALUE -9223372036854775808 MAXVALUE 9223372036854775807 START 0",
	} {
		state := newSequenceState(t, ddl)
		state.Called, state.Version, state.OwnerTable, state.OwnerColumn = true, 42, "a.b", "c/d"
		doc := encodeSequence(state)
		if got, err := decodeSequence("s", doc); err != nil || got != state {
			t.Fatalf("%s: %+v, %v, want %+v", ddl, got, err, state)
		}
		for cut := range len(doc) {
			if _, err := decodeSequence("s", doc[:cut]); err == nil {
				t.Fatalf("%s: record cut at %d was accepted", ddl, cut)
			}
		}
	}
}

func TestClusterSequencesNeedCatalog(t *testing.T) {
	server, _ := newClusterSequenceTestServer(t, nil)
	c := openSQLDiagnosticWireSession(t, server)
	requireWireSQLState(t, "CREATE", c.query(t, `CREATE SEQUENCE s`), "0A000")
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	requireWireSQLState(t, "CREATE in a transaction", c.query(t, `CREATE SEQUENCE s`), "0A000")
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
	// Looking for a sequence finds none.
	requireWireSQLState(t, "nextval", c.query(t, `SELECT nextval('s')`), "42P01")
	requireWireSQLState(t, "ALTER", c.query(t, `ALTER SEQUENCE s MAXVALUE 9`), "42P01")
	requireWireSQLState(t, "DROP", c.query(t, `DROP SEQUENCE s`), "42P01")
	wireRequireOK(t, c.query(t, `ALTER SEQUENCE IF EXISTS s MAXVALUE 9`), 'I')
	wireRequireOK(t, c.query(t, `DROP SEQUENCE IF EXISTS s`), 'I')
}

// Two gateways share one replicated sequence. Every value must be issued
// exactly once, including across block reservations and a drop/recreate.
func TestClusterSequencesDisjointAcrossGateways(t *testing.T) {
	authority, _, snap := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(snap), 0x73)
	a := newClusterSequences(authority)
	b := newClusterSequences(peer)
	ctx := t.Context()
	if taken, err := a.create(ctx, "ids", newSequenceState(t, "CREATE SEQUENCE ids CACHE 3"), 0); err != nil || taken {
		t.Fatal(taken, err)
	}
	if taken, err := b.create(ctx, "ids", newSequenceState(t, "CREATE SEQUENCE ids"), 0); err != nil || !taken {
		t.Fatalf("duplicate create: taken=%v, %v", taken, err)
	}
	if !b.exists(ctx, "ids") {
		t.Fatal("peer cannot see sequence")
	}
	seen := make(map[int64]bool)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, m := range []*clusterSequences{a, b, a, b} {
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
	ids, err := b.find(ctx, "ids")
	if err != nil {
		t.Fatal(err)
	}
	if err := ids.Set(ctx, 1000, true); err != nil {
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
	listed := func(c *clusterSequences) (names []string) {
		if err := c.all(ctx, func(name string, _ sequence.State) { names = append(names, name) }); err != nil {
			t.Fatal(err)
		}
		return names
	}
	if names := listed(b); !slices.Equal(names, []string{"ids"}) {
		t.Fatalf("list %q", names)
	}
	if dropped, err := b.drop(ctx, "ids", 0); err != nil || !dropped {
		t.Fatal(dropped, err)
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
	if taken, err := a.create(ctx, "ids", newSequenceState(t, "CREATE SEQUENCE ids START 5"), 0); err != nil || taken {
		t.Fatal(taken, err)
	}
	if v, err := b.NextVal("ids"); err != nil || v != 5 {
		t.Fatalf("recreated sequence on peer: %d %v", v, err)
	}
	if names := listed(a); !slices.Equal(names, []string{"ids"}) {
		t.Fatalf("list after recreate %q", names)
	}
	// A fresh gateway loads the shared state.
	c := newClusterSequences(peer)
	if v, err := c.NextVal("ids"); err != nil || v != 6 {
		t.Fatalf("fresh gateway: %d %v", v, err)
	}
}

func TestClusterSequenceCachedNextValAllocs(t *testing.T) {
	c := newClusterSequences(new(procedureTestStore))
	if _, err := c.create(t.Context(), "ids", newSequenceState(t, "CREATE SEQUENCE ids CACHE 1000000000"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.NextVal("ids"); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(1000, func() {
		if _, err := c.NextVal("ids"); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("a cached nextval allocates %v times", n)
	}
}

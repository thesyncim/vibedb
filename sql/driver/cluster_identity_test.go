package driver

import (
	"errors"
	"strings"
	"sync"
	"testing"

	vibesql "github.com/thesyncim/vibedb/sql"
)

func TestClusterIDGeneratorMonotonicUniqueAndClockRegressionSafe(t *testing.T) {
	now := clusterIDEpochMs + 10_000
	gen := NewClusterIDGenerator(7)
	gen.nowFn = func() int64 { return now }

	prev := gen.Next()
	if prev <= 0 {
		t.Fatalf("first ID = %d, want > 0", prev)
	}
	for i := 0; i < 5000; i++ {
		if i == 2500 {
			// Simulate backwards wall-clock jump of 5 seconds.
			now -= 5000
		}
		id := gen.Next()
		if id <= prev {
			t.Fatalf("non-monotonic ID at step %d: %d <= %d", i, id, prev)
		}
		prev = id
	}

	// Concurrent uniqueness across 8 goroutines and 2 distinct worker IDs.
	gA := NewClusterIDGenerator(1)
	gB := NewClusterIDGenerator(2)
	const perWorker = 500
	ch := make(chan int64, 8*perWorker)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		g := gA
		if w%2 == 1 {
			g = gB
		}
		go func(gen *ClusterIDGenerator) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				ch <- gen.Next()
			}
		}(g)
	}
	wg.Wait()
	close(ch)
	seen := make(map[int64]struct{}, 8*perWorker)
	for id := range ch {
		if id <= 0 {
			t.Fatalf("non-positive ID %d", id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate ID %d", id)
		}
		seen[id] = struct{}{}
	}
}

func TestClusterTableConstraintsSerialAndIdentityEnforcement(t *testing.T) {
	gen := NewClusterIDGenerator(3)

	// SERIAL PRIMARY KEY populates omitted id.
	serialC, err := CompileClusterTableConstraints(`CREATE TABLE items (id SERIAL PRIMARY KEY, name TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints(SERIAL): %v", err)
	}
	if !serialC.HasIdentity() || !serialC.HasAutoValueFor("/id") {
		t.Fatalf("expected HasIdentity and HasAutoValueFor(/id)")
	}
	doc, err := serialC.ApplyDefaultsWithIdentity([]byte(`{"name":"bolt"}`), 64<<10, InsertedColumns{}, ExprEnv{Sequences: gen})
	if err != nil {
		t.Fatalf("ApplyDefaultsWithIdentity(SERIAL): %v", err)
	}
	if !strings.Contains(string(doc), `"id":`) || !strings.Contains(string(doc), `"name":"bolt"`) {
		t.Fatalf("SERIAL doc = %s, want generated id", doc)
	}

	// GENERATED ALWAYS AS IDENTITY rejects explicit override unless OVERRIDING SYSTEM VALUE.
	alwaysC, err := CompileClusterTableConstraints(`CREATE TABLE logs (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, msg TEXT)`)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints(ALWAYS): %v", err)
	}
	if _, err := alwaysC.ApplyDefaultsWithIdentity([]byte(`{"id":99,"msg":"hi"}`), 64<<10, InsertedColumns{}, ExprEnv{Sequences: gen}); !errors.Is(err, ErrIdentityAlwaysViolation) {
		t.Fatalf("explicit override without OVERRIDING SYSTEM VALUE err = %v, want ErrIdentityAlwaysViolation", err)
	}
	overridden, err := alwaysC.ApplyDefaultsWithIdentity([]byte(`{"id":99,"msg":"hi"}`), 64<<10, InsertedColumns{Overriding: vibesql.InsertOverridingSystemValue}, ExprEnv{Sequences: gen})
	if err != nil || !strings.Contains(string(overridden), `"id":99`) {
		t.Fatalf("OVERRIDING SYSTEM VALUE = (%s, %v), want id=99", overridden, err)
	}
}

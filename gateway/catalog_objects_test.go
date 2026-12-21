package gateway

import (
	"errors"
	"testing"

	driver "github.com/thesyncim/vibedb/sql/driver"
)

func TestApplyCatalogObjectChangesCompareAndSwap(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	ctx := t.Context()
	v1 := []byte(`{"Name":"big","Query":"SELECT 1"}`)
	if err := ApplyCatalogObjectChanges(ctx, authority, "view", []CatalogObjectChange{{Name: "big", Payload: v1}}); err != nil {
		t.Fatalf("create view object: %v", err)
	}
	if err := ApplyCatalogObjectChanges(ctx, authority, "view", []CatalogObjectChange{{Name: "big", Payload: v1}}); !errors.Is(err, ErrCatalogObjectConflict) {
		t.Fatalf("create of an existing object: %v, want ErrCatalogObjectConflict", err)
	}
	head, err := authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ref, ok := head.objects.lookup(catalogObjectView, "big")
	if !ok {
		t.Fatalf("head does not list view big: %+v", head.objects)
	}
	payload, err := authority.loadCatalogObject(ctx, ref)
	if err != nil || string(payload) != string(v1) {
		t.Fatalf("load view object: %q %v", payload, err)
	}
	stats := []byte(`{"table":"t"}`)
	if err := ApplyCatalogObjectChanges(ctx, authority, "statistics", []CatalogObjectChange{{Name: "t", Payload: stats}}); err != nil {
		t.Fatalf("statistics object: %v", err)
	}

	// A table step publishes a head assembled without objects; it keeps
	// the predecessor's list.
	head, err = authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.Publish(ctx, head.Generation(), testCatalogAuthoritySnapshot(t, head.Generation()+1)); err != nil {
		t.Fatalf("table step: %v", err)
	}
	head, err = authority.Read(ctx)
	if err != nil || len(head.objects.of(catalogObjectView)) != 1 || len(head.objects.of(catalogObjectStatistics)) != 1 {
		t.Fatalf("objects after a table step: %+v %v", head.objects, err)
	}

	// The old document no longer matches once replaced.
	v2 := []byte(`{"Name":"big","Query":"SELECT 2"}`)
	if err := ApplyCatalogObjectChanges(ctx, authority, "view", []CatalogObjectChange{{Name: "big", Expected: ref.digest, Payload: v2}}); err != nil {
		t.Fatalf("replace view object: %v", err)
	}
	if _, err := authority.loadCatalogObject(ctx, ref); !errors.Is(err, errCatalogObjectStale) {
		t.Fatalf("load replaced document: %v, want errCatalogObjectStale", err)
	}
	if err := ApplyCatalogObjectChanges(ctx, authority, "view", []CatalogObjectChange{{Name: "big", Expected: ref.digest}}); !errors.Is(err, ErrCatalogObjectConflict) {
		t.Fatalf("delete with a stale digest: %v, want ErrCatalogObjectConflict", err)
	}
	head, _ = authority.Read(ctx)
	ref, _ = head.objects.lookup(catalogObjectView, "big")
	if err := ApplyCatalogObjectChanges(ctx, authority, "view", []CatalogObjectChange{{Name: "big", Expected: ref.digest}}); err != nil {
		t.Fatalf("delete view object: %v", err)
	}
	head, _ = authority.Read(ctx)
	if _, ok := head.objects.lookup(catalogObjectView, "big"); ok || len(head.objects.of(catalogObjectStatistics)) != 1 {
		t.Fatalf("objects after delete: %+v", head.objects)
	}
	if err := ApplyCatalogObjectChanges(ctx, authority, "view", []CatalogObjectChange{{Name: "x", Payload: []byte(`{ "a":1}`)}}); err == nil {
		t.Fatal("noncanonical payload accepted")
	}
}

// A view and a table's statistics published by one gateway reach another
// gateway that follows the same catalog, and DROP TABLE removes the
// statistics so a re-created table starts without them.
func TestCatalogObjectsFollowAcrossGateways(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	ctx := t.Context()
	newBackend := func() *PostgreSQLBackend {
		head, err := authority.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b := &PostgreSQLBackend{Executor: &Executor{catalog: NewCatalogHolder(head)}}
		b.UseSchemaJobs(authority, nil)
		return b
	}
	a, b := newBackend(), newBackend()
	follow := func(backend *PostgreSQLBackend) {
		t.Helper()
		head, err := authority.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		backend.Executor.catalog.Publish(head)
		backend.syncCatalogObjects()
	}
	rows := func(backend *PostgreSQLBackend) float64 {
		t.Helper()
		live := backend.Executor.catalog.liveStats.Load()
		if live == nil {
			return 0
		}
		for _, desc := range live.Descriptors() {
			if desc.Table == "messages" {
				return desc.Rows.Value
			}
		}
		return 0
	}

	analyzed := []TableStatistics{{Table: "messages", Rows: Estimate{Value: 42, Lower: 42, Upper: 42, Confidence: 1}}}
	if err := a.StatsStore.Save(ctx, analyzed); err != nil {
		t.Fatalf("ANALYZE save on gateway a: %v", err)
	}
	if err := a.ViewStore.Save(ctx, []driver.ViewInfo{{Name: "recent", Query: "SELECT 1"}}); err != nil {
		t.Fatalf("CREATE VIEW save on gateway a: %v", err)
	}
	follow(b)
	if got := rows(b); got != 42 {
		t.Fatalf("gateway b statistics rows = %v, want 42", got)
	}
	if _, ok := b.viewRegistry().lookupRelation("recent"); !ok {
		t.Fatal("gateway b does not hold view recent")
	}
	// A view named like a placed table is refused on every gateway.
	if err := b.ViewStore.Save(ctx, []driver.ViewInfo{{Name: "recent", Query: "SELECT 1"}, {Name: "messages", Query: "SELECT 1"}}); err == nil {
		t.Fatal("view named like a table accepted")
	}
	if err := a.ViewStore.Save(ctx, nil); err != nil {
		t.Fatalf("DROP VIEW save on gateway a: %v", err)
	}
	follow(b)
	if _, ok := b.viewRegistry().lookupRelation("recent"); ok {
		t.Fatal("gateway b still holds dropped view recent")
	}

	if err := DropCatalogTableStatistics(ctx, authority, "messages"); err != nil {
		t.Fatalf("drop statistics: %v", err)
	}
	head, _ := authority.Read(ctx)
	if _, ok := head.objects.lookup(catalogObjectStatistics, "messages"); ok {
		t.Fatal("statistics still listed after DROP TABLE")
	}
	follow(a)
	follow(b)
	// The same statistics published again after a re-creation are applied.
	if err := a.StatsStore.Save(ctx, analyzed); err != nil {
		t.Fatalf("ANALYZE save after re-creation: %v", err)
	}
	head, _ = authority.Read(ctx)
	if _, ok := head.objects.lookup(catalogObjectStatistics, "messages"); !ok {
		t.Fatal("identical statistics were not published again after the table's statistics were removed")
	}
}

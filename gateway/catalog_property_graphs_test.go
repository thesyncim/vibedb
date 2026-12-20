package gateway

import (
	"testing"
)

// TestCatalogPropertyGraphsPersistAndInherit proves persistent property graphs
// round-trip through the catalog document, inherit across snapshots assembled
// from parts, preserve explicit empty sets on DROP, and leave catalogs without
// property graphs byte-identical.
func TestCatalogPropertyGraphsPersistAndInherit(t *testing.T) {
	_, _, base := newCatalogAuthorityFixture(t)
	plain, err := AppendSnapshotDocument(nil, base)
	if err != nil {
		t.Fatal(err)
	}
	set, err := newCatalogPropertyGraphs([]persistedCatalogPropertyGraph{
		{
			Name:      "rail",
			Vertices:  "cities",
			Edges:     "services",
			Source:    "/origin",
			Target:    "/destination",
			EdgeAlias: "services",
			EdgeWhere: "mode = 'rail'",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	withGraphs := base.withCatalogPropertyGraphs(set, base.Generation())
	raw, err := AppendSnapshotDocument(nil, withGraphs)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenSnapshotDocument(raw)
	if err != nil {
		t.Fatal(err)
	}
	def, ok := opened.PropertyGraph("rail")
	if !ok || def.Vertices != "cities" || def.Edges != "services" || def.Source != "/origin" || def.Target != "/destination" || def.Predicate != "services\x00mode = 'rail'" {
		t.Fatalf("reopened catalog graph = %+v, %t", def, ok)
	}
	if dep := opened.DependentPropertyGraph("cities"); dep != "rail" {
		t.Fatalf("DependentPropertyGraph(cities) = %q, want rail", dep)
	}
	if dep := opened.DependentPropertyGraph("services"); dep != "rail" {
		t.Fatalf("DependentPropertyGraph(services) = %q, want rail", dep)
	}
	if dep := opened.DependentPropertyGraph("other"); dep != "" {
		t.Fatalf("DependentPropertyGraph(other) = %q, want empty", dep)
	}

	// A snapshot built from parts (nil set) inherits the predecessor's set.
	assembled := base.withCatalogPropertyGraphs(nil, base.Generation())
	if inherited := inheritCatalogPropertyGraphs(opened, assembled); !inherited.HasPropertyGraphs() {
		t.Fatal("assembled snapshot did not inherit property graphs")
	}
	// An explicit empty set (DROP PROPERTY GRAPH) is not overridden.
	dropped := base.withCatalogPropertyGraphs(noCatalogPropertyGraphs, base.Generation())
	if inherited := inheritCatalogPropertyGraphs(opened, dropped); inherited.HasPropertyGraphs() {
		t.Fatal("explicit empty set was overridden")
	}

	// No property graphs: document is byte-identical.
	reopenedPlain, err := OpenSnapshotDocument(plain)
	if err != nil {
		t.Fatal(err)
	}
	again, err := AppendSnapshotDocument(nil, reopenedPlain)
	if err != nil || string(again) != string(plain) {
		t.Fatalf("catalog without property graphs changed bytes: %v", err)
	}
	if reopenedPlain.HasPropertyGraphs() {
		t.Fatal("empty catalog reported property graphs")
	}

	// Canonical sorting and duplicate rejection.
	if _, err := newCatalogPropertyGraphs([]persistedCatalogPropertyGraph{
		{Name: "z", Vertices: "v", Edges: "e", Source: "/a", Target: "/b"},
		{Name: "a", Vertices: "v", Edges: "e", Source: "/a", Target: "/b"},
	}); err == nil {
		t.Fatal("unsorted property graphs accepted")
	}
	if _, err := newCatalogPropertyGraphs([]persistedCatalogPropertyGraph{
		{Name: "a", Vertices: "v", Edges: "e", Source: "/a", Target: "/b", EdgeAlias: "e"},
	}); err == nil {
		t.Fatal("incomplete edge predicate accepted")
	}

	// Bootstrap generated wire codec round-trip (generation == 1).
	gen1 := base.withCatalogPropertyGraphs(set, 1)
	raw1, err := AppendSnapshotDocument(nil, gen1)
	if err != nil {
		t.Fatalf("AppendSnapshotDocument(gen1): %v", err)
	}
	opened1, err := OpenSnapshotDocument(raw1)
	if err != nil {
		t.Fatalf("OpenSnapshotDocument(raw1): %v", err)
	}
	if _, ok := opened1.PropertyGraph("rail"); !ok {
		t.Fatal("bootstrap canonical document dropped property graph")
	}
	pc := toPersisted(gen1)
	wireBytes, err := marshalBootstrapCatalog(&pc)
	if err != nil {
		t.Fatalf("marshalBootstrapCatalog: %v", err)
	}
	wireOpened, err := decodeSnapshotBytes(wireBytes)
	if err != nil {
		t.Fatalf("decodeSnapshotBytes(wireBytes): %v", err)
	}
	if _, ok := wireOpened.PropertyGraph("rail"); !ok {
		t.Fatal("bootstrap wire codec dropped property graph")
	}
}

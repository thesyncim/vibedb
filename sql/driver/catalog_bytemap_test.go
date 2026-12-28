package driver

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func newTestPropertyGraphTables() *nameTable[*table] {
	vMeta := &tableMeta{
		PrimaryKey: "/id",
		Schema: &schemaMeta{
			Root: uint16(store.SchemaObject),
			Fields: []schemaFieldMeta{
				{Path: "/id", Types: uint16(store.SchemaInteger), Required: true},
			},
		},
		Indexes: []indexMeta{{Name: "pk", Paths: []string{"/id"}, Unique: true}},
	}
	eMeta := &tableMeta{
		PrimaryKey: "/id",
		Schema: &schemaMeta{
			Root: uint16(store.SchemaObject),
			Fields: []schemaFieldMeta{
				{Path: "/id", Types: uint16(store.SchemaInteger), Required: true},
				{Path: "/src", Types: uint16(store.SchemaInteger), Required: true},
				{Path: "/dst", Types: uint16(store.SchemaInteger), Required: true},
			},
		},
		ForeignKeys: []foreignKeyMeta{
			{Name: "fk_src", Columns: []string{"/src"}, RefTable: "v", RefColumns: []string{"/id"}},
			{Name: "fk_dst", Columns: []string{"/dst"}, RefTable: "v", RefColumns: []string{"/id"}},
		},
		Indexes: []indexMeta{
			{Name: "e_src", Paths: []string{"/src"}},
			{Name: "e_dst", Paths: []string{"/dst"}},
		},
	}
	return testNameTable(map[string]*table{"v": {meta: vMeta}, "e": {meta: eMeta}})
}

func TestCatalogLayoutEpochCompiledPropertyGraphs(t *testing.T) {
	tables := newTestPropertyGraphTables()
	vTable, eTable := tables.get("v"), tables.get("e")

	const count = 24
	metas := newNameTable[*propertyGraphMeta](count)
	live := newNameTable[*propertyGraph](count)
	for i := range count {
		name := fmt.Sprintf("g_%02d", i)
		meta := &propertyGraphMeta{
			Vertices: "v",
			Edges:    "e",
			Source:   "/src",
			Target:   "/dst",
		}
		metas.set(name, meta)
		live.set(name, &propertyGraph{
			SessionGraphDefinition: propertyGraphDefFromMeta(name, meta),
		})
	}
	// Uncompiled graph (missing live entry) must stay in propertyGraphs without entering compiledGraphs.
	metas.set("g_uncompiled", &propertyGraphMeta{
		Vertices: "v",
		Edges:    "e",
		Source:   "/src",
		Target:   "/dst",
	})

	epoch := newCatalogLayoutEpochWithGraphs(tables, nil, metas, live)
	if len(epoch.compiledGraphs) != count {
		t.Fatalf("compiledGraphs len = %d, want %d", len(epoch.compiledGraphs), count)
	}
	if epoch.compiledPropertyGraph("g_uncompiled") != nil {
		t.Fatal("expected nil compiled graph for uncompiled entry")
	}
	if epoch.compiledPropertyGraph("missing") != nil {
		t.Fatal("expected nil compiled graph for missing entry")
	}
	for i := range count {
		name := fmt.Sprintf("g_%02d", i)
		got := epoch.compiledPropertyGraph(name)
		if got == nil || got.graph != live.get(name) || got.meta != metas.get(name) || got.vTable != vTable || got.eTable != eTable {
			t.Fatalf("compiledPropertyGraph(%q) mismatch: %+v", name, got)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if epoch.compiledPropertyGraph("g_17") == nil {
			t.Fatal("lookup miss")
		}
		if epoch.compiledPropertyGraph("missing") != nil {
			t.Fatal("unexpected hit")
		}
	}); allocs != 0 {
		t.Fatalf("compiledPropertyGraph warm lookup allocated %.2f times, want 0", allocs)
	}
}

func TestViewOverlayResolverResetAndNilEntry(t *testing.T) {
	base := testNameTable(map[string]*viewMeta{
		"v_00": {Query: "SELECT 1", Outputs: []string{"x"}},
	})
	r := &viewOverlayResolver{base: base}
	for i := range 12 {
		name := fmt.Sprintf("v_%02d", i)
		r.set(name, &viewMeta{Query: "SELECT 2", Outputs: []string{"x"}})
	}
	// Overlay nil tombstone shadows base entry.
	r.set("v_00", nil)
	if def, ok, err := r.ResolveSQLView("v_00"); err == nil || ok || def.Name != "" {
		t.Fatalf("expected null-metadata error for shadowed nil view, got (%+v, %v, %v)", def, ok, err)
	}
	if r.lookup("v_00") != nil {
		t.Fatal("expected nil lookup for shadowed nil view")
	}
	r.reset()
	if r.index.Len() != 0 || r.len() != 0 {
		t.Fatalf("reset left index.Len()=%d overlay=%d", r.index.Len(), r.len())
	}
	if got := r.lookup("v_00"); got != base.get("v_00") {
		t.Fatalf("after reset lookup(v_00) = %v, want base %v", got, base.get("v_00"))
	}
	// Reuse after reset below and above index threshold.
	r.set("v_01", &viewMeta{Query: "SELECT 3", Outputs: []string{"x"}})
	if got := r.lookup("v_01"); got == nil || got.Query != "SELECT 3" {
		t.Fatalf("post-reset lookup(v_01) = %+v", got)
	}
}

func BenchmarkCatalogEpochCompiledPropertyGraphLookup(b *testing.B) {
	tables := newTestPropertyGraphTables()
	metas := newNameTable[*propertyGraphMeta](32)
	live := newNameTable[*propertyGraph](32)
	for i := range 32 {
		name := fmt.Sprintf("graph_%02d", i)
		meta := &propertyGraphMeta{Vertices: "v", Edges: "e", Source: "/src", Target: "/dst"}
		metas.set(name, meta)
		live.set(name, &propertyGraph{SessionGraphDefinition: propertyGraphDefFromMeta(name, meta)})
	}
	epoch := newCatalogLayoutEpochWithGraphs(tables, nil, metas, live)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if epoch.compiledPropertyGraph("graph_19") == nil {
			b.Fatal("miss")
		}
	}
}

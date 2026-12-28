package driver

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestNoscanAppendPropertyGraphInfos(t *testing.T) {
	metas := testNameTable(map[string]*propertyGraphMeta{
		"g_b": {Vertices: "v", Edges: "e", Source: "/src", Target: "/dst"},
		"g_a": {Vertices: "v", Edges: "e", Source: "/src", Target: "/dst", EdgeAlias: "e", EdgeWhere: "e.w > 0"},
		"g_n": nil,
	})
	buf := make([]PropertyGraphInfo, 0, 4)
	got := appendCatalogPropertyGraphInfos(buf, metas)
	if len(got) != 2 || got[0].Name != "g_a" || got[1].Name != "g_b" {
		t.Fatalf("appendCatalogPropertyGraphInfos = %+v", got)
	}
	if got[0].EdgeAlias != "e" || got[0].EdgeWhere != "e.w > 0" {
		t.Fatalf("unexpected predicate metadata: %+v", got[0])
	}
	if allocs := testing.AllocsPerRun(50, func() {
		buf = appendCatalogPropertyGraphInfos(buf[:0], metas)
		if len(buf) != 2 {
			t.Fatal(len(buf))
		}
	}); allocs != 0 {
		t.Fatalf("warm appendCatalogPropertyGraphInfos allocated %.2f times, want 0", allocs)
	}

	graphs := testNameTable(map[string]*propertyGraph{
		"g_b": {SessionGraphDefinition: SessionGraphDefinition{Name: "g_b", Vertices: "v", Edges: "e", Source: "/src", Target: "/dst"}},
		"g_a": {SessionGraphDefinition: SessionGraphDefinition{Name: "g_a", Vertices: "v", Edges: "e", Source: "/src", Target: "/dst"}},
		"g_n": nil,
	})
	if allocs := testing.AllocsPerRun(50, func() {
		buf = appendPropertyGraphInfos(buf[:0], graphs)
		if len(buf) != 2 || buf[0].Name != "g_a" || buf[1].Name != "g_b" {
			t.Fatalf("unexpected infos: %+v", buf)
		}
	}); allocs != 0 {
		t.Fatalf("warm appendPropertyGraphInfos allocated %.2f times, want 0", allocs)
	}
}

func TestNoscanPropertyGraphChecksUnrelatedZeroAlloc(t *testing.T) {
	graphs := newNameTable[*propertyGraphMeta](12)
	for i := range 12 {
		graphs.set(fmt.Sprintf("g_%02d", i), &propertyGraphMeta{
			Vertices: "other_v",
			Edges:    "other_e",
			Source:   "/src",
			Target:   "/dst",
		})
	}
	d := &database{
		tables: testNameTable(map[string]*table{"unrelated": {meta: &tableMeta{}}}),
	}
	d.catalog.PropertyGraphs = graphs
	if allocs := testing.AllocsPerRun(50, func() {
		if err := d.checkDropIndexPropertyGraphLocked("unrelated", "idx_x"); err != nil {
			t.Fatal(err)
		}
		if err := checkPropertyGraphsForTableAlter(graphs, "unrelated", sqlast.AlterRenameTable, "", &tableMeta{}, nil, false); err != nil {
			t.Fatal(err)
		}
		if dropped := d.dropDependentPropertyGraphsLocked("unrelated"); dropped != nil {
			t.Fatalf("unexpected drop: %v", dropped)
		}
	}); allocs != 0 {
		t.Fatalf("unrelated property graph checks allocated %.2f times, want 0", allocs)
	}
}

func TestNoscanViewOverlayResolverSmallAndSpill(t *testing.T) {
	base := testNameTable(map[string]*viewMeta{
		"base_only": {Query: "SELECT 1", Outputs: []string{"x"}},
		"v0":        {Query: "SELECT 0", Outputs: []string{"x"}},
	})
	r := &viewOverlayResolver{base: base}

	// Small overlay (<=8) uses linear scan without allocating bytemap table.
	for i := range 8 {
		name := fmt.Sprintf("v%d", i)
		r.set(name, &viewMeta{Query: fmt.Sprintf("SELECT %d", i), Outputs: []string{"x"}})
	}
	if r.index != nil {
		t.Fatal("unexpected index for 8 overlays")
	}
	if got := r.lookup("v5"); got == nil || got.Query != "SELECT 5" {
		t.Fatalf("small lookup v5 = %+v", got)
	}
	if got := r.lookup("base_only"); got == nil || got.Query != "SELECT 1" {
		t.Fatalf("base lookup = %+v", got)
	}
	// Overwrite existing entry in linear mode.
	r.set("v5", &viewMeta{Query: "SELECT 55", Outputs: []string{"x"}})
	if got := r.lookup("v5"); got == nil || got.Query != "SELECT 55" {
		t.Fatalf("small overwrite v5 = %+v", got)
	}

	// Crossing threshold spills into a bytemap index.
	for i := 8; i < 20; i++ {
		name := fmt.Sprintf("v%d", i)
		r.set(name, &viewMeta{Query: fmt.Sprintf("SELECT %d", i), Outputs: []string{"x"}})
	}
	if r.index == nil || r.index.Len() != 20 {
		t.Fatalf("expected spilled bytemap index len=20, got %v", r.index)
	}
	r.set("v12", &viewMeta{Query: "SELECT 120", Outputs: []string{"x"}})
	if got := r.lookup("v12"); got == nil || got.Query != "SELECT 120" {
		t.Fatalf("spilled overwrite v12 = %+v", got)
	}
	if def, ok, err := r.ResolveSQLView("v19"); err != nil || !ok || def.Query != "SELECT 19" {
		t.Fatalf("ResolveSQLView(v19) = (%+v, %v, %v)", def, ok, err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if got := r.lookup("v12"); got == nil || got.Query != "SELECT 120" {
			t.Fatal("mismatch")
		}
		if def, ok, err := r.ResolveSQLView("base_only"); err != nil || !ok || def.Query != "SELECT 1" {
			t.Fatal("mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("warm viewOverlayResolver lookup allocated %.2f times, want 0", allocs)
	}
}

func TestNoscanDependentViewsAndFirstDependentZeroAlloc(t *testing.T) {
	small := testNameTable(map[string]*viewMeta{
		"v_c": {TableDependencies: []string{"base"}},
		"v_a": {TableDependencies: []string{"base"}},
		"v_b": {ViewDependencies: []string{"v_a"}},
	})
	var d database
	d.catalog.Views = small
	if got := d.firstDependentViewLocked("base", false); got != "v_a" {
		t.Fatalf("firstDependentViewLocked = %q, want v_a", got)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if got := d.firstDependentViewLocked("base", false); got != "v_a" {
			t.Fatal(got)
		}
	}); allocs != 0 {
		t.Fatalf("firstDependentViewLocked allocated %.2f times, want 0", allocs)
	}

	buf := make([]string, 0, 8)
	got := appendDependentViews(buf, small, "base", false)
	want := []string{"v_a", "v_b", "v_c"}
	if !slices.Equal(got, want) {
		t.Fatalf("appendDependentViews(small) = %v, want %v", got, want)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		buf = appendDependentViews(buf[:0], small, "base", false)
		if len(buf) != 3 {
			t.Fatal(len(buf))
		}
	}); allocs != 0 {
		t.Fatalf("warm appendDependentViews(small) allocated %.2f times, want 0", allocs)
	}

	// Verify >8 spill path produces exact sorted transitive closure without duplicates.
	large := newNameTable[*viewMeta](32)
	large.set("v_00", &viewMeta{TableDependencies: []string{"base"}})
	wantLarge := make([]string, 32)
	wantLarge[0] = "v_00"
	for i := 1; i < 32; i++ {
		name := fmt.Sprintf("v_%02d", i)
		prev := fmt.Sprintf("v_%02d", i-1)
		wantLarge[i] = name
		large.set(name, &viewMeta{ViewDependencies: []string{prev, "v_00"}})
	}
	gotLarge := dependentViews(large, "base", false)
	if !slices.Equal(gotLarge, wantLarge) {
		t.Fatalf("dependentViews(large) mismatch: got len=%d want len=%d", len(gotLarge), len(wantLarge))
	}

	// An existing destination prefix is neither a dependency nor part of the sort.
	large.set("unrelated", &viewMeta{ViewDependencies: []string{"z_prefix"}})
	large.get("v_00").ViewDependencies = []string{"v_31"}
	gotLarge = appendDependentViews([]string{"z_prefix"}, large, "v_00", true)
	if gotLarge[0] != "z_prefix" || !slices.Equal(gotLarge[1:], wantLarge[1:]) {
		t.Fatalf("view dependencies with a cycle = %v", gotLarge)
	}
}

func TestNoscanProcedureSnapValueEmbedded(t *testing.T) {
	var pc procedureCatalog
	empty := buildProcedureSnap(nil, 7)
	pc.snap.Store(empty)
	if p, gen, ok := pc.lookup("missing"); p != nil || gen != 7 || !ok {
		t.Fatalf("empty lookup = (%v, %d, %v)", p, gen, ok)
	}

	p1 := Procedure{spec: sqlfunc.FuncSpec{Name: "alpha"}}
	p2 := Procedure{spec: sqlfunc.FuncSpec{Name: "beta"}}
	snap := buildProcedureSnap([]Procedure{p1, p2}, 8)
	pc.snap.Store(snap)
	if p, gen, ok := pc.lookup("alpha"); p == nil || p.spec.Name != p1.spec.Name || gen != 8 || !ok {
		t.Fatalf("alpha lookup = (%v, %d, %v)", p, gen, ok)
	}
	if p, gen, ok := pc.lookup("missing"); p != nil || gen != 8 || !ok {
		t.Fatalf("missing lookup = (%v, %d, %v)", p, gen, ok)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if p, _, ok := pc.lookup("beta"); !ok || p == nil || p.spec.Name != p2.spec.Name {
			t.Fatal("beta mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("warm procedureCatalog.lookup allocated %.2f times, want 0", allocs)
	}
}

func BenchmarkAppendDependentViewsReuse(b *testing.B) {
	views := newNameTable[*viewMeta](32)
	views.set("v_00", &viewMeta{TableDependencies: []string{"base"}})
	for i := 1; i < 32; i++ {
		views.set(fmt.Sprintf("v_%02d", i), &viewMeta{
			ViewDependencies: []string{fmt.Sprintf("v_%02d", i-1)},
		})
	}
	dst := make([]string, 0, 32)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = appendDependentViews(dst[:0], views, "base", false)
		if len(dst) != 32 {
			b.Fatalf("len = %d, want 32", len(dst))
		}
	}
}

func BenchmarkFirstDependentViewLocked(b *testing.B) {
	views := newNameTable[*viewMeta](32)
	for i := range 32 {
		views.set(fmt.Sprintf("v_%02d", i), &viewMeta{TableDependencies: []string{"base"}})
	}
	var d database
	d.catalog.Views = views
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if got := d.firstDependentViewLocked("base", false); got != "v_00" {
			b.Fatal(got)
		}
	}
}

func BenchmarkBuildProcedureSnap(b *testing.B) {
	entries := make([]Procedure, 16)
	for i := range 16 {
		entries[i] = Procedure{spec: sqlfunc.FuncSpec{Name: fmt.Sprintf("proc_%02d", i)}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		snap := buildProcedureSnap(entries, uint64(i))
		if snap.index.Len() != 16 {
			b.Fatal(snap.index.Len())
		}
	}
}

func BenchmarkViewOverlayResolverLookup(b *testing.B) {
	base := newNameTable[*viewMeta](32)
	r := &viewOverlayResolver{base: base}
	for i := range 16 {
		name := fmt.Sprintf("v_%02d", i)
		m := &viewMeta{Query: "SELECT 1", Outputs: []string{"x"}}
		base.set(name, m)
		r.set(name, m)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if r.lookup("v_09") == nil {
			b.Fatal("miss")
		}
	}
}

func TestPropertyGraphCascadeRestoresMetadataAndLiveGraphs(t *testing.T) {
	d := &database{propertyGraphs: newNameTable[*propertyGraph](0)}
	d.catalog.PropertyGraphs = newNameTable[*propertyGraphMeta](0)
	unrelated := &propertyGraphMeta{Vertices: "others", Edges: "edges"}
	d.catalog.PropertyGraphs.set("keep", unrelated)
	var names []string
	var metas []*propertyGraphMeta
	var live []*propertyGraph
	for i := range 12 {
		name := fmt.Sprintf("g_%02d", i)
		meta := &propertyGraphMeta{Vertices: "target", Edges: "edges"}
		if i%2 == 0 {
			meta.Vertices, meta.Edges = "vertices", "target"
		}
		d.catalog.PropertyGraphs.set(name, meta)
		if i != 0 {
			d.propertyGraphs.set(name, &propertyGraph{})
		}
		names = append(names, name)
		metas = append(metas, meta)
		live = append(live, d.propertyGraphs.get(name))
	}
	dropped := d.dropDependentPropertyGraphsLocked("target")
	if len(dropped) != len(names) || d.propertyGraphs.len() != 0 || d.catalog.PropertyGraphs.len() != 1 || d.catalog.PropertyGraphs.get("keep") != unrelated {
		t.Fatalf("cascade left %d definitions, %d live graphs and %d saved entries", d.catalog.PropertyGraphs.len(), d.propertyGraphs.len(), len(dropped))
	}
	d.restorePropertyGraphsLocked(dropped)
	for i, name := range names {
		if dropped[i].name != name || d.catalog.PropertyGraphs.get(name) != metas[i] || d.propertyGraphs.get(name) != live[i] {
			t.Fatalf("graph %q did not round-trip", name)
		}
	}
	if _, ok := d.propertyGraphs.find(names[0]); ok {
		t.Fatal("restored a missing compiled graph")
	}
}

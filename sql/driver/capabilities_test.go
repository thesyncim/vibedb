package driver

import "testing"

func TestTableCapsComputationAndEpochRefresh(t *testing.T) {
	base := func() *tableMeta {
		return &tableMeta{
			PrimaryKey: "/id",
			Schema: &schemaMeta{
				Fields: []schemaFieldMeta{
					{Path: "/id", SQLType: "INT"},
					{Path: "/name", SQLType: "TEXT"},
				},
			},
		}
	}

	m := base()
	c := m.tableCaps()
	wantAll := TableCapSinglePK | TableCapNoCompositePK | TableCapHasSchema |
		TableCapNoSecondaryIdx | TableCapNoTriggers | TableCapNoChecks |
		TableCapNoFK | TableCapNoGenerated | TableCapNoDefaults |
		TableCapNoIdentity | TableCapNotColumnar | TableCapNotMatView |
		TableCapPopulated | TableCapSimpleInsertEligible |
		TableCapCopyBulkEligible
	if !c.Has(wantAll) {
		t.Fatalf("clean table caps = %#x, missing bits from %#x", uint64(c), uint64(wantAll))
	}

	// DefaultSQL blocks simple literal INSERT, while preserving COPY bulk.
	mDef := base()
	mDef.Schema.Fields[1].DefaultSQL = "'anon'"
	cDef := mDef.tableCaps()
	if cDef.Has(TableCapNoDefaults) || cDef.Has(TableCapSimpleInsertEligible) {
		t.Fatalf("default column should clear NoDefaults and SimpleInsertEligible: %#x", uint64(cDef))
	}
	if !cDef.Has(TableCapCopyBulkEligible) {
		t.Fatalf("default column should preserve CopyBulk: %#x", uint64(cDef))
	}

	// GeneratedExpr and Identity block both simple INSERT and COPY bulk.
	for _, tc := range []struct {
		name   string
		mutate func(*tableMeta)
		clear  TableCaps
	}{
		{"generated", func(m *tableMeta) { m.Schema.Fields[1].GeneratedExpr = "name" }, TableCapNoGenerated | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"identity", func(m *tableMeta) { m.Schema.Fields[0].Identity = "ALWAYS" }, TableCapNoIdentity | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"secondary_index", func(m *tableMeta) { m.Indexes = []indexMeta{{Name: "idx"}} }, TableCapNoSecondaryIdx | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"trigger", func(m *tableMeta) { m.Triggers = []triggerMeta{{Name: "trg"}} }, TableCapNoTriggers | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"check", func(m *tableMeta) { m.Checks = []string{"id > 0"} }, TableCapNoChecks | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"fk", func(m *tableMeta) { m.ForeignKeys = []foreignKeyMeta{{Name: "fk"}} }, TableCapNoFK | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"columnar", func(m *tableMeta) { m.Columnar = true }, TableCapNotColumnar | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"composite_pk", func(m *tableMeta) { m.PrimaryKeys = []string{"/id", "/name"} }, TableCapSinglePK | TableCapNoCompositePK | TableCapSimpleInsertEligible | TableCapCopyBulkEligible},
		{"single_primary_keys_slice", func(m *tableMeta) { m.PrimaryKeys = []string{"/id"} }, TableCapNoCompositePK | TableCapSimpleInsertEligible},
		{"unpopulated_matview", func(m *tableMeta) { m.MaterializedView = &materializedViewMeta{Populated: false} }, TableCapNotMatView | TableCapPopulated | TableCapSimpleInsertEligible},
		{"populated_matview", func(m *tableMeta) { m.MaterializedView = &materializedViewMeta{Populated: true} }, TableCapNotMatView | TableCapSimpleInsertEligible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm := base()
			tc.mutate(tm)
			got := tm.tableCaps()
			if got&tc.clear != 0 {
				t.Fatalf("%s: expected bits %#x cleared, got %#x", tc.name, uint64(tc.clear), uint64(got&tc.clear))
			}
		})
	}

	// Refreshing after mutation updates cached caps deterministically.
	m.addCheckConstraint("chk_pos", "id > 0")
	m.invalidateCompiledConstraints()
	if m.tableCaps().Has(TableCapNoChecks | TableCapSimpleInsertEligible | TableCapCopyBulkEligible) {
		t.Fatalf("expected caps refreshed after addCheckConstraint: %#x", uint64(m.tableCaps()))
	}

	// Warm tableCaps() lookup is allocation-free.
	_ = m.tableCaps()
	if allocs := testing.AllocsPerRun(100, func() {
		if m.tableCaps().Has(TableCapSimpleInsertEligible) {
			t.Fatal("unexpected cap")
		}
	}); allocs != 0 {
		t.Fatalf("tableCaps allocs/run = %.2f, want 0", allocs)
	}
}

package driver

import "github.com/thesyncim/vibedb/store/durable"

// TableCaps is an immutable bitmask summarizing static schema, constraint,
// index, and storage-layout eligibility for a table-layout epoch.
//
// Bits are computed once from tableMeta via computeTableCaps whenever
// advanceLayoutEpochLocked publishes a new catalog epoch (and lazily cached on
// first read for standalone test fixtures), turning repeated multi-field
// fast-path eligibility checks into a single bitmask test.
type TableCaps uint64

const (
	// TableCapSinglePK is set when PrimaryKey is non-empty and at most one
	// column appears in PrimaryKeys.
	TableCapSinglePK TableCaps = 1 << iota
	// TableCapNoCompositePK is set when len(PrimaryKeys) == 0.
	TableCapNoCompositePK
	// TableCapHasSchema is set when Schema is non-nil and has at least one field.
	TableCapHasSchema
	// TableCapNoSecondaryIdx is set when len(Indexes) == 0.
	TableCapNoSecondaryIdx
	// TableCapNoTriggers is set when len(Triggers) == 0.
	TableCapNoTriggers
	// TableCapNoChecks is set when len(Checks) == 0.
	TableCapNoChecks
	// TableCapNoFK is set when len(ForeignKeys) == 0.
	TableCapNoFK
	// TableCapNoGenerated is set when no schema field declares GeneratedExpr.
	TableCapNoGenerated
	// TableCapNoDefaults is set when no schema field declares DefaultSQL.
	TableCapNoDefaults
	// TableCapNoIdentity is set when no schema field declares Identity.
	TableCapNoIdentity
	// TableCapNotColumnar is set when the table does not use columnar storage.
	TableCapNotColumnar
	// TableCapNotMatView is set when the table is not a materialized view.
	TableCapNotMatView
	// TableCapPopulated is set when the table is not an unpopulated materialized view.
	TableCapPopulated
	// TableCapSimpleInsertEligible is set when a table satisfies the static
	// metadata requirements for tryExecSimpleInsertLiteral.
	TableCapSimpleInsertEligible
	// TableCapCopyBulkEligible is set when a table satisfies the static metadata
	// requirements for BeginCopyBulk (runtime tx, sidecar, and column-type
	// checks still apply).
	TableCapCopyBulkEligible
	// TableCapVRS1Eligible is set when a table satisfies the static metadata
	// requirements for compileTableVRS1Schema.
	TableCapVRS1Eligible
	// TableCapWideColumnarCopyEligible is set when a USING columnar table
	// (non-partitioned or partitioned parent) satisfies the static metadata
	// requirements for direct-to-wide-columnar streaming COPY FROM.
	TableCapWideColumnarCopyEligible

	tableCapInitialized TableCaps = 1 << 63
)

const (
	simpleInsertRequiredCaps = TableCapHasSchema |
		TableCapNotColumnar |
		TableCapNotMatView |
		TableCapNoCompositePK |
		TableCapNoSecondaryIdx |
		TableCapNoTriggers |
		TableCapNoChecks |
		TableCapNoFK |
		TableCapNoGenerated |
		TableCapNoDefaults |
		TableCapNoIdentity

	copyBulkRequiredCaps = TableCapHasSchema |
		TableCapNotColumnar |
		TableCapSinglePK |
		TableCapNoSecondaryIdx |
		TableCapNoTriggers |
		TableCapNoChecks |
		TableCapNoFK |
		TableCapNoGenerated |
		TableCapNoIdentity

	wideColumnarCopyRequiredCaps = TableCapHasSchema |
		TableCapSinglePK |
		TableCapNoSecondaryIdx |
		TableCapNoTriggers |
		TableCapNoChecks |
		TableCapNoFK |
		TableCapNoGenerated |
		TableCapNoIdentity

	vrs1RequiredCaps = TableCapHasSchema |
		TableCapNotMatView |
		TableCapPopulated
)

// Has reports whether every bit in want is set in c.
func (c TableCaps) Has(want TableCaps) bool {
	return (c & want) == want
}

// computeTableCaps derives the immutable TableCaps bitmask for meta.
func computeTableCaps(meta *tableMeta) TableCaps {
	if meta == nil {
		return tableCapInitialized
	}
	caps := tableCapInitialized
	if meta.PrimaryKey != "" && len(meta.PrimaryKeys) <= 1 {
		caps |= TableCapSinglePK
	}
	if len(meta.PrimaryKeys) == 0 {
		caps |= TableCapNoCompositePK
	}
	if len(meta.Indexes) == 0 {
		caps |= TableCapNoSecondaryIdx
	}
	if len(meta.Triggers) == 0 {
		caps |= TableCapNoTriggers
	}
	if len(meta.Checks) == 0 {
		caps |= TableCapNoChecks
	}
	if len(meta.ForeignKeys) == 0 {
		caps |= TableCapNoFK
	}
	if !meta.Columnar {
		caps |= TableCapNotColumnar
	}
	if meta.MaterializedView == nil {
		caps |= TableCapNotMatView | TableCapPopulated
	} else if meta.MaterializedView.Populated {
		caps |= TableCapPopulated
	}

	noGen, noDef, noIdent := true, true, true
	if meta.Schema != nil && len(meta.Schema.Fields) > 0 {
		caps |= TableCapHasSchema
		for i := range meta.Schema.Fields {
			f := &meta.Schema.Fields[i]
			if f.GeneratedExpr != "" {
				noGen = false
			}
			if f.DefaultSQL != "" {
				noDef = false
			}
			if f.Identity != "" {
				noIdent = false
			}
		}
	}
	if noGen {
		caps |= TableCapNoGenerated
	}
	if noDef {
		caps |= TableCapNoDefaults
	}
	if noIdent {
		caps |= TableCapNoIdentity
	}

	if caps.Has(simpleInsertRequiredCaps) && meta.Partitioning == nil && meta.Schema != nil && len(meta.Schema.Fields) <= simpleInsertMaxCols {
		caps |= TableCapSimpleInsertEligible
	}
	if caps.Has(copyBulkRequiredCaps) && meta.Partitioning == nil {
		caps |= TableCapCopyBulkEligible
	}
	if meta.Columnar && caps.Has(wideColumnarCopyRequiredCaps) && !meta.Partitioning.isChild() {
		caps |= TableCapWideColumnarCopyEligible
	}
	if caps.Has(vrs1RequiredCaps) && len(meta.PrimaryKeys) <= 1 && meta.Schema != nil && len(meta.Schema.Fields) <= durable.MaxTypedTupleColumns {
		caps |= TableCapVRS1Eligible
	}
	return caps
}

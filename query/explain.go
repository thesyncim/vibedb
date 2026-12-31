package query

import (
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const columnarScanPath = "columnar_scan"

// ExplainOptions supplies immutable source metadata to an EXPLAIN request.
// It is deliberately cold: ordinary execution does not construct or inspect
// one. When IndexCatalogKnown is false, the renderer reports logical
// capabilities only; when it is true, access-path candidates are checked
// against the exact catalog the source exposes.
type ExplainOptions struct {
	IndexCatalogKnown bool
	Indexes           []store.IndexInfo
	IndexRanges       bool
	PrimaryPoint      bool
	PrimaryRange      bool
	ColumnarStorage   bool
	ColumnarSchema    *ColumnarSchema
}

// ExplainAnalysis is the measured result attached to EXPLAIN ANALYZE. The
// driver fills it from the same Exec that ran the target statement; no second
// scan or approximate counter path exists.
type ExplainAnalysis struct {
	ElapsedNanoseconds int64
	Rows               int
	ActualAccessPath   string
	Stats              ExecStats
	EngineStats        *ExplainEngineStats
	CompressedStats    *CompressedExecStats
}

// Explain renders the prepared logical plan as compact, versioned JSON. It
// inspects only immutable plan metadata; it does not open a source, collect
// runtime counters, or add work to ordinary execution.
func (q *Query) Explain() (string, error) {
	if q == nil {
		return "", errNilQueryExplain
	}
	p, err := q.compiled()
	if err != nil {
		return "", err
	}
	return p.explainJSON("", len(p.headers), ExplainOptions{})
}

var errNilQueryExplain = queryExplainError("query: cannot explain a nil Query")

type queryExplainError string

func (e queryExplainError) Error() string { return string(e) }

type explainDocument struct {
	Version uint8       `json:"version"`
	Plan    explainPlan `json:"plan"`
}

type explainPlan struct {
	Node                  string            `json:"node"`
	Table                 string            `json:"table,omitempty"`
	AccessPath            string            `json:"access_path"`
	Engine                string            `json:"engine,omitempty"`
	ColumnarProjectedCols *int              `json:"columnar_projected_cols,omitempty"`
	Scope                 string            `json:"scope"`
	FilterColumns         []string          `json:"filter_columns,omitempty"`
	LateColumns           []string          `json:"late_columns,omitempty"`
	Output                []string          `json:"output,omitempty"`
	Where                 string            `json:"where,omitempty"`
	Predicate             *explainPredicate `json:"predicate,omitempty"`
	GroupBy               []string          `json:"group_by,omitempty"`
	OrderBy               []string          `json:"order_by,omitempty"`
	Limit                 *int              `json:"limit,omitempty"`
	Aggregate             bool              `json:"aggregate,omitempty"`
	SingleRow             bool              `json:"single_row,omitempty"`
	// ColumnPlan reports that the statement ran, or without ANALYZE may run,
	// over whole columns. Joins then lists the column plan's joins.
	ColumnPlan bool            `json:"column_plan,omitempty"`
	Joins      []explainJoin   `json:"joins,omitempty"`
	Marks      []explainMark   `json:"marks,omitempty"`
	CTEs       []explainCTE    `json:"ctes,omitempty"`
	Windows    []explainWindow `json:"windows,omitempty"`
	Analyze    *explainAnalyze `json:"analyze,omitempty"`
}

type explainWindow struct {
	Algorithm   string                  `json:"algorithm"`
	PartitionBy []string                `json:"partition_by,omitempty"`
	OrderBy     []explainWindowOrder    `json:"order_by,omitempty"`
	Functions   []explainWindowFunction `json:"functions"`
	SortReused  bool                    `json:"sort_reused"`
	Rows        *uint64                 `json:"rows,omitempty"`
}

type explainWindowOrder struct {
	Path      string `json:"path"`
	Direction string `json:"direction"`
	Nulls     string `json:"nulls"`
}

type explainWindowFunction struct {
	Name     string              `json:"name"`
	Window   string              `json:"window,omitempty"`
	Argument string              `json:"argument,omitempty"`
	Offset   *int                `json:"offset,omitempty"`
	Buckets  *int                `json:"buckets,omitempty"`
	Nth      *int                `json:"nth,omitempty"`
	Default  bool                `json:"default"`
	Frame    *explainWindowFrame `json:"frame,omitempty"`
}

type explainWindowFrame struct {
	Mode      string `json:"mode"`
	Unit      string `json:"unit"`
	Start     string `json:"start"`
	End       string `json:"end"`
	Exclusion string `json:"exclusion"`
}

type explainCTE struct {
	Name        string `json:"name"`
	Mode        string `json:"mode"`
	Reason      string `json:"reason"`
	References  int    `json:"references"`
	Evaluations uint64 `json:"evaluations,omitempty"`
}

type explainJoin struct {
	Table           string           `json:"table"`
	Type            string           `json:"type"`
	AccessPath      string           `json:"access_path"`
	OuterPath       string           `json:"outer_path,omitempty"`
	InnerPath       string           `json:"inner_path,omitempty"`
	Algorithm       string           `json:"algorithm,omitempty"`
	ActualAlgorithm string           `json:"actual_algorithm,omitempty"`
	BuildSide       string           `json:"build_side,omitempty"`
	Keys            []explainJoinKey `json:"keys,omitempty"`
	KeyCount        int              `json:"key_count"`
	Using           []string         `json:"using,omitempty"`
	Residual        bool             `json:"residual"`
	Cross           bool             `json:"cross"`
	Pairs           *uint64          `json:"pairs,omitempty"`
}

// explainMark reports a grouped predicate-subquery operator separately from a
// relation join. A mark filters one driving row at most once and never emits a
// relation pair, so presenting it as a join would make cardinality and runtime
// counters misleading. The access-path spelling is the stable public contract;
// Kind and Operator retain the authored SQL distinction needed to interpret
// NULL and cardinality behavior.
type explainMark struct {
	Table      string           `json:"table"`
	Kind       string           `json:"kind"`
	AccessPath string           `json:"access_path"`
	Keys       []explainJoinKey `json:"keys"`
	KeyCount   int              `json:"key_count"`
	Probe      string           `json:"probe,omitempty"`
	Value      string           `json:"value,omitempty"`
	Operator   string           `json:"operator,omitempty"`
}

type explainJoinKey struct {
	Left  string `json:"left"`
	Right string `json:"right"`
}

type explainPredicate struct {
	Kind       string             `json:"kind"`
	Path       string             `json:"path,omitempty"`
	RightPath  string             `json:"right_path,omitempty"`
	Operator   string             `json:"operator,omitempty"`
	ValueCount int                `json:"value_count,omitempty"`
	Children   []explainPredicate `json:"children,omitempty"`
}

func (p *plan) explainJSON(collection string, outputCount int, options ExplainOptions) (string, error) {
	return p.explainJSONAnalysis(collection, outputCount, options, nil, nil)
}

type explainStatementContext struct {
	columnPlan    bool
	ctes          []explainCTE
	relationJoins []explainJoin
	windows       []explainWindow
	windowInput   *plan
}

type explainAnalyze struct {
	ElapsedNS               int64              `json:"elapsed_ns"`
	Rows                    int                `json:"rows"`
	ActualAccessPath        string             `json:"actual_access_path,omitempty"`
	Engine                  string             `json:"engine,omitempty"`
	WireCodec               string             `json:"wire_codec,omitempty"`
	WireBytes               uint64             `json:"wire_bytes,omitempty"`
	ZonemapSkippedLeaves    uint64             `json:"zonemap_skipped_leaves,omitempty"`
	ZonemapScannedLeaves    uint64             `json:"zonemap_scanned_leaves,omitempty"`
	FallbackReason          string             `json:"fallback_reason,omitempty"`
	BuffersHit              uint64             `json:"buffers_hit,omitempty"`
	BuffersRead             uint64             `json:"buffers_read,omitempty"`
	Allocs                  uint64             `json:"allocs,omitempty"`
	AllocBytes              uint64             `json:"alloc_bytes,omitempty"`
	Workers                 int                `json:"workers"`
	RowsTotal               uint64             `json:"rows_total"`
	RowsScanned             uint64             `json:"rows_scanned"`
	ProjectedRows           uint64             `json:"projected_rows"`
	Batches                 uint64             `json:"batches"`
	PeakBatchRows           int                `json:"peak_batch_rows"`
	PeakBatchBytes          int64              `json:"peak_batch_bytes"`
	BufferedBytes           int64              `json:"buffered_bytes"`
	SpillRuns               uint64             `json:"spill_runs"`
	SpilledBytes            int64              `json:"spilled_bytes"`
	PrimaryRangeBounded     bool               `json:"primary_range_bounded"`
	IndexBounded            bool               `json:"index_bounded"`
	IndexLookups            int                `json:"index_lookups"`
	IndexPostingPages       int                `json:"index_posting_pages"`
	IndexCertificateRows    uint64             `json:"index_certificate_rows"`
	IndexRecheckRows        uint64             `json:"index_recheck_rows"`
	CandidateRows           uint64             `json:"candidate_rows"`
	CandidateChunks         int                `json:"candidate_chunks"`
	CoveringColumns         int                `json:"covering_columns"`
	ColumnarScan            bool               `json:"columnar_scan,omitempty"`
	ColumnarProjectedCols   int                `json:"columnar_projected_cols,omitempty"`
	TokenFilterRows         uint64             `json:"token_filter_rows"`
	TokenFilterFallbackRows uint64             `json:"token_filter_fallback_rows"`
	JoinMemberships         int                `json:"join_memberships"`
	JoinLookups             int                `json:"join_lookups"`
	JoinKeys                uint64             `json:"join_keys"`
	JoinProbes              uint64             `json:"join_probes"`
	JoinFilters             int                `json:"join_filters"`
	JoinFilterKeys          uint64             `json:"join_filter_keys"`
	JoinFilterRejected      uint64             `json:"join_filter_rejected"`
	JoinBuilds              int                `json:"join_builds"`
	JoinBuildRows           uint64             `json:"join_build_rows"`
	JoinPairs               uint64             `json:"join_pairs"`
	Compressed              *explainCompressed `json:"compressed,omitempty"`
}

type explainCompressed struct {
	StripesSkipped          int    `json:"stripes_skipped"`
	DictEntriesEvaluated    uint64 `json:"dict_entries_evaluated"`
	FactStringsExpanded     uint64 `json:"fact_strings_expanded"`
	JoinPairsMaterialized   uint64 `json:"join_pairs_materialized"`
	FullColumnsDecoded      uint64 `json:"full_columns_decoded"`
	NumericValuesUnpacked   uint64 `json:"numeric_values_unpacked"`
	JITHits                 uint64 `json:"jit_hits"`
	JITFallbacks            uint64 `json:"jit_fallbacks"`
	DirectEncodedAggStripes uint64 `json:"direct_encoded_agg_stripes"`
	JoinFreqFastPath        uint64 `json:"join_freq_fast_path"`
	OutputGroups            uint64 `json:"output_groups"`
}

func (analysis *ExplainAnalysis) explainAnalyze() *explainAnalyze {
	if analysis == nil {
		return nil
	}
	s := analysis.Stats
	out := &explainAnalyze{
		ElapsedNS:               analysis.ElapsedNanoseconds,
		Rows:                    analysis.Rows,
		ActualAccessPath:        analysis.ActualAccessPath,
		Engine:                  analysis.resolveEngine().String(),
		ZonemapSkippedLeaves:    s.DataSkippedStripes,
		Workers:                 s.Workers,
		RowsTotal:               s.RowsTotal,
		RowsScanned:             s.RowsScanned,
		ProjectedRows:           s.ProjectedRows,
		Batches:                 s.Batches,
		PeakBatchRows:           s.PeakBatchRows,
		PeakBatchBytes:          s.PeakBatchBytes,
		BufferedBytes:           s.BufferedBytes,
		SpillRuns:               s.SpillRuns,
		SpilledBytes:            s.SpilledBytes,
		PrimaryRangeBounded:     s.PrimaryRangeBounded,
		IndexBounded:            s.IndexBounded,
		IndexLookups:            s.IndexLookups,
		IndexPostingPages:       s.IndexPostingPages,
		IndexCertificateRows:    s.IndexCertificateRows,
		IndexRecheckRows:        s.IndexRecheckRows,
		CandidateRows:           s.CandidateRows,
		CandidateChunks:         s.CandidateChunks,
		CoveringColumns:         s.CoveringColumns,
		ColumnarScan:            s.ColumnarScan,
		ColumnarProjectedCols:   s.ColumnarProjectedCols,
		TokenFilterRows:         s.TokenFilterRows,
		TokenFilterFallbackRows: s.TokenFilterFallbackRows,
		JoinMemberships:         s.JoinMemberships,
		JoinLookups:             s.JoinLookups,
		JoinKeys:                s.JoinKeys,
		JoinProbes:              s.JoinProbes,
		JoinFilters:             s.JoinFilters,
		JoinFilterKeys:          s.JoinFilterKeys,
		JoinFilterRejected:      s.JoinFilterRejected,
		JoinBuilds:              s.JoinBuilds,
		JoinBuildRows:           s.JoinBuildRows,
		JoinPairs:               s.JoinPairs,
	}
	if es := analysis.EngineStats; es != nil {
		out.WireCodec = es.WireCodec.String()
		out.WireBytes = es.WireBytes
		if es.ZonemapSkippedLeaves != 0 {
			out.ZonemapSkippedLeaves = es.ZonemapSkippedLeaves
		}
		out.ZonemapScannedLeaves = es.ZonemapScannedLeaves
		out.FallbackReason = es.FallbackReason.String()
		out.BuffersHit = es.BuffersHit
		out.BuffersRead = es.BuffersRead
		out.Allocs = es.Allocs
		out.AllocBytes = es.AllocBytes
	}
	if cs := analysis.CompressedStats; cs != nil {
		out.Compressed = &explainCompressed{
			StripesSkipped:          cs.BlocksSkippedMinMax + cs.BlocksSkippedVTT1,
			DictEntriesEvaluated:    cs.DictEntriesEvaluated,
			FactStringsExpanded:     cs.FactStringsExpanded,
			JoinPairsMaterialized:   cs.JoinPairsEmitted,
			FullColumnsDecoded:      cs.FullColumnsDecoded,
			NumericValuesUnpacked:   cs.NumericValuesUnpacked,
			JITHits:                 cs.JITHits,
			JITFallbacks:            cs.JITDeclines,
			DirectEncodedAggStripes: cs.DirectEncodedAggStripes,
			JoinFreqFastPath:        cs.JoinFreqFastPath,
			OutputGroups:            cs.OutputGroups,
		}
	}
	return out
}

func (p *plan) explainJSONAnalysis(
	collection string,
	outputCount int,
	options ExplainOptions,
	analysis *ExplainAnalysis,
	context *explainStatementContext,
) (string, error) {
	sourcePlan := p
	node := "scan"
	var ctes []explainCTE
	var relationJoins []explainJoin
	var windows []explainWindow
	columnPlan := false
	if context != nil {
		columnPlan = context.columnPlan
		ctes = context.ctes
		relationJoins = context.relationJoins
		windows = context.windows
		if context.windowInput != nil {
			sourcePlan = context.windowInput
			node = "window"
		}
	}
	plan := explainPlan{
		Node:          node,
		Table:         collection,
		AccessPath:    sourcePlan.where.explainAccessPath(sourcePlan.valuePaths, len(sourcePlan.joins), options),
		Engine:        sourcePlan.predictExplainEngine(options).String(),
		Scope:         "logical",
		FilterColumns: explainColumns(sourcePlan.valuePaths, sourcePlan.filterCols),
		LateColumns:   explainColumns(sourcePlan.valuePaths, sourcePlan.lateCols),
		Aggregate:     sourcePlan.hasAggregate,
		SingleRow:     sourcePlan.singleRow,
		ColumnPlan:    columnPlan,
		CTEs:          ctes,
		Joins:         relationJoins,
		Windows:       windows,
		Analyze:       analysis.explainAnalyze(),
	}
	if options.ColumnarStorage && !options.PrimaryPoint {
		if projCols, ok := sourcePlan.columnarProjectedCount(options.ColumnarSchema); ok {
			plan.AccessPath = columnarScanPath
			plan.ColumnarProjectedCols = &projCols
		}
	}
	if analysis != nil && analysis.Stats.ColumnarScan {
		if plan.Analyze != nil && plan.Analyze.ActualAccessPath == "" {
			plan.Analyze.ActualAccessPath = columnarScanPath
		}
		if plan.ColumnarProjectedCols == nil {
			projCols := analysis.Stats.ColumnarProjectedCols
			plan.ColumnarProjectedCols = &projCols
		}
	}
	if outputCount < 0 || outputCount > len(p.headers) {
		outputCount = len(p.headers)
	}
	plan.Output = append([]string(nil), p.headers[:outputCount]...)
	if sourcePlan.where != nil {
		plan.Where = sourcePlan.where.explainSummary()
		plan.Predicate = sourcePlan.where.explainTree(sourcePlan.valuePaths)
	}
	if options.IndexCatalogKnown {
		plan.Scope = "source-aware"
	}
	for _, col := range sourcePlan.groupCols {
		if col >= 0 && col < len(sourcePlan.valuePaths) {
			plan.GroupBy = append(plan.GroupBy, sourcePlan.valuePaths[col].spec)
		}
	}
	for _, order := range p.order {
		if order.value < 0 || order.value >= len(p.valuePaths) {
			continue
		}
		direction := "ASC"
		if order.dir.descending() {
			direction = "DESC"
		}
		if order.dir == DescNullsLast {
			direction += " NULLS LAST"
		}
		if order.dir == AscNullsFirst {
			direction += " NULLS FIRST"
		}
		plan.OrderBy = append(plan.OrderBy,
			p.valuePaths[order.value].spec+" "+direction)
	}
	if p.hasLimit {
		plan.Limit = &p.limit
	}
	for _, join := range sourcePlan.joins {
		inner := "PRIMARY KEY"
		if join.inner != nil && join.innerPath >= 0 &&
			join.innerPath < len(join.inner.valuePaths) {
			inner = join.inner.valuePaths[join.innerPath].spec
		}
		joinType := "inner"
		if join.left {
			joinType = "left"
		}
		access := "adaptive-semi-join"
		if join.fanOut {
			access = "hash-build-and-probe"
		} else if bareJoinOrigin(join.origin) == joinOriginDecorrelatedExists {
			access = "decorrelated-exists-semi"
			if join.anti {
				access = "decorrelated-exists-anti"
			}
		}
		plan.Joins = append(plan.Joins, explainJoin{
			Table:      join.collection,
			Type:       joinType,
			AccessPath: access,
			OuterPath:  sourcePlan.valuePaths[join.outerPath].spec,
			InnerPath:  inner,
			Algorithm:  access,
			BuildSide:  "right",
			KeyCount:   1,
		})
	}
	for i := range sourcePlan.marks {
		mark := &sourcePlan.marks[i]
		explained := explainMark{
			Table:      mark.collection,
			Kind:       explainCorrelatedMarkKind(mark.kind),
			AccessPath: explainCorrelatedMarkAccessPath(mark.kind),
			KeyCount:   min(len(mark.outer), len(mark.innerKeys)),
		}
		for key := 0; key < explained.KeyCount; key++ {
			explained.Keys = append(explained.Keys, explainJoinKey{
				Left:  sourcePlan.explainPath(mark.outer[key]),
				Right: mark.inner.explainPath(mark.innerKeys[key]),
			})
		}
		if mark.probe >= 0 {
			explained.Probe = sourcePlan.explainPath(mark.probe)
		}
		if mark.value >= 0 {
			explained.Value = mark.inner.explainPath(mark.value)
		}
		if mark.kind == correlatedMarkScalar {
			explained.Operator = explainOperator(mark.op)
		}
		plan.Marks = append(plan.Marks, explained)
	}
	encoded, err := vibejson.Marshal(&explainDocument{Version: 1, Plan: plan})
	if err != nil {
		return "", err
	}
	return byteview.String(encoded), nil
}

func (plan *plan) explainPath(column int) string {
	if plan == nil || column < 0 || column >= len(plan.valuePaths) {
		return ""
	}
	return plan.valuePaths[column].spec
}

func explainCorrelatedMarkKind(kind correlatedMarkKind) string {
	switch kind {
	case correlatedMarkExists:
		return "exists"
	case correlatedMarkNotExists:
		return "not-exists"
	case correlatedMarkIn:
		return "in"
	case correlatedMarkNotIn:
		return "not-in"
	case correlatedMarkScalar:
		return "scalar"
	default:
		return "unknown"
	}
}

func explainCorrelatedMarkAccessPath(kind correlatedMarkKind) string {
	switch kind {
	case correlatedMarkExists:
		return "decorrelated-composite-exists-semi"
	case correlatedMarkNotExists:
		return "decorrelated-composite-exists-anti"
	case correlatedMarkIn:
		return "decorrelated-correlated-in"
	case correlatedMarkNotIn:
		return "decorrelated-correlated-not-in"
	case correlatedMarkScalar:
		return "decorrelated-correlated-scalar"
	default:
		return "decorrelated-correlated-unknown"
	}
}

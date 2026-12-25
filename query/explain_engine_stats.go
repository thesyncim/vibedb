package query

import "strconv"

// ExplainEngine identifies the execution engine selected or executed for a query.
type ExplainEngine uint8

const (
	ExplainEngineUnknown ExplainEngine = iota
	ExplainEngineCWPT
	ExplainEngineCSBA
	ExplainEngineBSI1
	ExplainEngineVBD1
	ExplainEngineVCC1
	ExplainEngineLateMat
	ExplainEngineDirectPoint
	ExplainEngineBP128
	ExplainEngineSwissHashJoin
	ExplainEngineRowScan
	ExplainEngineColumnPlan
)

// String returns the canonical EXPLAIN name of e.
func (e ExplainEngine) String() string {
	switch e {
	case ExplainEngineCWPT:
		return "CWPT"
	case ExplainEngineCSBA:
		return "CSBA"
	case ExplainEngineBSI1:
		return "BSI1"
	case ExplainEngineVBD1:
		return "VBD1"
	case ExplainEngineVCC1:
		return "VCC1"
	case ExplainEngineLateMat:
		return "LateMat"
	case ExplainEngineDirectPoint:
		return "DirectPoint"
	case ExplainEngineBP128:
		return "BP128"
	case ExplainEngineSwissHashJoin:
		return "SwissHashJoin"
	case ExplainEngineRowScan:
		return "RowScan"
	case ExplainEngineColumnPlan:
		return "ColumnPlan"
	default:
		return ""
	}
}

// ExplainWireCodec identifies the wire framing codec used by a stream.
type ExplainWireCodec uint8

const (
	ExplainWireNone ExplainWireCodec = iota
	ExplainWireCWPT
	ExplainWireCSBA
	ExplainWireXCB2
)

// String returns the canonical EXPLAIN name of c.
func (c ExplainWireCodec) String() string {
	switch c {
	case ExplainWireCWPT:
		return "CWPT"
	case ExplainWireCSBA:
		return "CSBA"
	case ExplainWireXCB2:
		return "XCB2"
	default:
		return ""
	}
}

// ExplainFallbackReason records why a fast execution path was declined.
// It is a compact pointer-free enum so ExplainEngineStats stays noscan.
type ExplainFallbackReason uint8

const (
	ExplainFallbackNone ExplainFallbackReason = iota
	ExplainFallbackDisabled
	ExplainFallbackOverlayDirty
	ExplainFallbackMultiShape
	ExplainFallbackOverflow
	ExplainFallbackUnsupportedPredicate
	ExplainFallbackUnsupportedProjection
	ExplainFallbackUnsupportedCodec
	ExplainFallbackMissingMetadata
	ExplainFallbackTypeMismatch
	ExplainFallbackMemoryBudget
	ExplainFallbackCorruptOrInvalid
	ExplainFallbackNegativeOrNull
)

// String returns the canonical EXPLAIN fallback reason string.
func (r ExplainFallbackReason) String() string {
	switch r {
	case ExplainFallbackDisabled:
		return "disabled"
	case ExplainFallbackOverlayDirty:
		return "overlay-dirty"
	case ExplainFallbackMultiShape:
		return "multi-shape"
	case ExplainFallbackOverflow:
		return "overflow"
	case ExplainFallbackUnsupportedPredicate:
		return "unsupported-predicate"
	case ExplainFallbackUnsupportedProjection:
		return "unsupported-projection"
	case ExplainFallbackUnsupportedCodec:
		return "unsupported-codec"
	case ExplainFallbackMissingMetadata:
		return "missing-metadata"
	case ExplainFallbackTypeMismatch:
		return "type-mismatch"
	case ExplainFallbackMemoryBudget:
		return "memory-budget"
	case ExplainFallbackCorruptOrInvalid:
		return "corrupt-or-invalid"
	case ExplainFallbackNegativeOrNull:
		return "negative-or-null"
	default:
		return ""
	}
}

// ExplainEngineStats holds optional execution-engine observability counters
// collected strictly when EXPLAIN (ANALYZE, BUFFERS) is enabled. It contains
// zero Go pointers so it imposes zero GC scan overhead. Ordinary execution
// passes a nil *ExplainEngineStats pointer and pays zero allocations.
type ExplainEngineStats struct {
	Engine               ExplainEngine
	WireCodec            ExplainWireCodec
	FallbackReason       ExplainFallbackReason
	_                    [5]byte
	WireBytes            uint64
	ZonemapSkippedLeaves uint64
	ZonemapScannedLeaves uint64
	BuffersHit           uint64
	BuffersRead          uint64
	Allocs               uint64
	AllocBytes           uint64
}

// Reset clears all counters in place for reuse.
func (s *ExplainEngineStats) Reset() {
	if s == nil {
		return
	}
	*s = ExplainEngineStats{}
}

// SetEngine records the execution engine. Nil-safe (zero overhead when disabled).
func (s *ExplainEngineStats) SetEngine(e ExplainEngine) {
	if s == nil {
		return
	}
	s.Engine = e
}

// SetWire records the wire codec and framed byte count. Nil-safe.
func (s *ExplainEngineStats) SetWire(codec ExplainWireCodec, wireBytes uint64) {
	if s == nil {
		return
	}
	s.WireCodec = codec
	s.WireBytes = wireBytes
}

// AddZonemap accumulates VZM1 leaf pruning counters. Nil-safe.
func (s *ExplainEngineStats) AddZonemap(skipped, scanned uint64) {
	if s == nil {
		return
	}
	s.ZonemapSkippedLeaves += skipped
	s.ZonemapScannedLeaves += scanned
}

// SetFallback records the reason a fast path was declined. Nil-safe.
func (s *ExplainEngineStats) SetFallback(reason ExplainFallbackReason) {
	if s == nil {
		return
	}
	s.FallbackReason = reason
}

// AddBuffers accumulates buffer cache hit/read counts. Nil-safe.
func (s *ExplainEngineStats) AddBuffers(hit, read uint64) {
	if s == nil {
		return
	}
	s.BuffersHit += hit
	s.BuffersRead += read
}

// AddAllocs accumulates allocation counts and bytes. Nil-safe.
func (s *ExplainEngineStats) AddAllocs(allocs, bytes uint64) {
	if s == nil {
		return
	}
	s.Allocs += allocs
	s.AllocBytes += bytes
}

// AppendSummary appends a concise single-line human-readable observability
// summary (engine, zonemap pruning, wire codec/bytes, buffers, allocs, and
// fallback reason) into dst with 0 B/op, 0 allocs/op when cap(dst) suffices.
func (s *ExplainEngineStats) AppendSummary(dst []byte) []byte {
	if s == nil {
		return dst
	}
	if name := s.Engine.String(); name != "" {
		dst = append(dst, "Engine: "...)
		dst = append(dst, name...)
	} else {
		dst = append(dst, "Engine: RowScan"...)
	}
	if s.ZonemapSkippedLeaves != 0 || s.ZonemapScannedLeaves != 0 {
		dst = append(dst, " | Zonemap: "...)
		dst = strconv.AppendUint(dst, s.ZonemapSkippedLeaves, 10)
		dst = append(dst, " skipped / "...)
		dst = strconv.AppendUint(dst, s.ZonemapScannedLeaves, 10)
		dst = append(dst, " scanned"...)
	}
	if wc := s.WireCodec.String(); wc != "" {
		dst = append(dst, " | Wire: "...)
		dst = append(dst, wc...)
		dst = append(dst, " ("...)
		dst = strconv.AppendUint(dst, s.WireBytes, 10)
		dst = append(dst, " B)"...)
	}
	if s.BuffersHit != 0 || s.BuffersRead != 0 {
		dst = append(dst, " | Buffers: hit="...)
		dst = strconv.AppendUint(dst, s.BuffersHit, 10)
		dst = append(dst, " read="...)
		dst = strconv.AppendUint(dst, s.BuffersRead, 10)
	}
	if s.Allocs != 0 || s.AllocBytes != 0 {
		dst = append(dst, " | Allocs: "...)
		dst = strconv.AppendUint(dst, s.Allocs, 10)
		dst = append(dst, " ("...)
		dst = strconv.AppendUint(dst, s.AllocBytes, 10)
		dst = append(dst, " B)"...)
	}
	if fb := s.FallbackReason.String(); fb != "" {
		dst = append(dst, " | Fallback: "...)
		dst = append(dst, fb...)
	}
	return dst
}

// resolveExplainEngine returns the explicit engine recorded on EngineStats, or
// derives the truthful engine name from ExecStats and ActualAccessPath.
func resolveExplainEngine(analysis *ExplainAnalysis) ExplainEngine {
	if analysis == nil {
		return ExplainEngineUnknown
	}
	if es := analysis.EngineStats; es != nil && es.Engine != ExplainEngineUnknown {
		return es.Engine
	}
	switch {
	case analysis.Stats.ColumnPlan:
		return ExplainEngineColumnPlan
	case analysis.ActualAccessPath == "primary-key-point":
		return ExplainEngineDirectPoint
	case analysis.Stats.ColumnarScan || analysis.ActualAccessPath == "columnar_vcsb_scan":
		return ExplainEngineLateMat
	case analysis.Stats.JoinBuilds != 0 || analysis.ActualAccessPath == "hash-build-and-probe":
		return ExplainEngineSwissHashJoin
	default:
		return ExplainEngineRowScan
	}
}

// predictExplainEngine predicts the logical engine label for plain EXPLAIN
// from immutable plan and catalog metadata without executing the query.
func predictExplainEngine(sourcePlan *plan, options ExplainOptions) ExplainEngine {
	if options.PrimaryPoint {
		return ExplainEngineDirectPoint
	}
	if options.ColumnarStorage && !options.PrimaryPoint && sourcePlan != nil {
		if _, ok := sourcePlan.columnarProjectedCount(options.ColumnarSchema); ok {
			return ExplainEngineLateMat
		}
	}
	if sourcePlan != nil {
		for i := range sourcePlan.joins {
			if sourcePlan.joins[i].fanOut {
				return ExplainEngineSwissHashJoin
			}
		}
	}
	return ExplainEngineRowScan
}

// FormatExplainBuffersText formats the execution-engine observability summary
// for analysis as a single plain-text line (useful for EXPLAIN ANALYZE BUFFERS
// renderers and diagnostics).
func FormatExplainBuffersText(analysis ExplainAnalysis) string {
	var es ExplainEngineStats
	if analysis.EngineStats != nil {
		es = *analysis.EngineStats
	}
	if es.Engine == ExplainEngineUnknown {
		es.Engine = resolveExplainEngine(&analysis)
	}
	if es.ZonemapSkippedLeaves == 0 && analysis.Stats.DataSkippedStripes > 0 {
		es.ZonemapSkippedLeaves = analysis.Stats.DataSkippedStripes
	}
	var buf [192]byte
	return string(es.AppendSummary(buf[:0]))
}

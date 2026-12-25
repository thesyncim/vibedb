package query

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestExplainEngineStatsPointerFree(t *testing.T) {
	rt := reflect.TypeOf(ExplainEngineStats{})
	for i := 0; i < rt.NumField(); i++ {
		kind := rt.Field(i).Type.Kind()
		switch kind {
		case reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Array:
		default:
			t.Fatalf("ExplainEngineStats.%s has non-noscan kind %v", rt.Field(i).Name, kind)
		}
	}
}

func TestExplainEngineObservabilityAllEnginesAndFallback(t *testing.T) {
	stmt, err := PrepareStatement(`SELECT id FROM docs WHERE score > 10 LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	engines := []struct {
		engine ExplainEngine
		name   string
	}{
		{ExplainEngineCWPT, "CWPT"},
		{ExplainEngineCSBA, "CSBA"},
		{ExplainEngineBSI1, "BSI1"},
		{ExplainEngineVBD1, "VBD1"},
		{ExplainEngineVCC1, "VCC1"},
		{ExplainEngineLateMat, "LateMat"},
		{ExplainEngineDirectPoint, "DirectPoint"},
		{ExplainEngineSwissHashJoin, "SwissHashJoin"},
		{ExplainEngineRowScan, "RowScan"},
	}
	for _, tc := range engines {
		t.Run(tc.name, func(t *testing.T) {
			es := &ExplainEngineStats{}
			es.SetEngine(tc.engine)
			es.SetWire(ExplainWireXCB2, 4096)
			es.AddZonemap(14, 2)
			es.AddBuffers(11, 3)
			es.AddAllocs(0, 0)
			if tc.engine == ExplainEngineRowScan {
				es.SetFallback(ExplainFallbackOverlayDirty)
			}
			raw, err := stmt.ExplainAnalyze(ExplainOptions{}, ExplainAnalysis{
				ElapsedNanoseconds: 12345,
				Rows:               5,
				ActualAccessPath:   "full-scan",
				EngineStats:        es,
			})
			if err != nil {
				t.Fatal(err)
			}
			if !vibejson.Valid([]byte(raw)) {
				t.Fatalf("invalid JSON: %s", raw)
			}
			var doc struct {
				Plan struct {
					Analyze struct {
						Engine               string `json:"engine"`
						WireCodec            string `json:"wire_codec"`
						WireBytes            uint64 `json:"wire_bytes"`
						ZonemapSkippedLeaves uint64 `json:"zonemap_skipped_leaves"`
						ZonemapScannedLeaves uint64 `json:"zonemap_scanned_leaves"`
						FallbackReason       string `json:"fallback_reason"`
						BuffersHit           uint64 `json:"buffers_hit"`
						BuffersRead          uint64 `json:"buffers_read"`
					} `json:"analyze"`
				} `json:"plan"`
			}
			if err := json.Unmarshal([]byte(raw), &doc); err != nil {
				t.Fatal(err)
			}
			got := doc.Plan.Analyze
			if got.Engine != tc.name {
				t.Fatalf("engine = %q, want %q", got.Engine, tc.name)
			}
			if got.WireCodec != "XCB2" || got.WireBytes != 4096 {
				t.Fatalf("wire = (%q, %d), want (XCB2, 4096)", got.WireCodec, got.WireBytes)
			}
			if got.ZonemapSkippedLeaves != 14 || got.ZonemapScannedLeaves != 2 {
				t.Fatalf("zonemap = (%d, %d), want (14, 2)", got.ZonemapSkippedLeaves, got.ZonemapScannedLeaves)
			}
			if got.BuffersHit != 11 || got.BuffersRead != 3 {
				t.Fatalf("buffers = (%d, %d), want (11, 3)", got.BuffersHit, got.BuffersRead)
			}
			if tc.engine == ExplainEngineRowScan && got.FallbackReason != "overlay-dirty" {
				t.Fatalf("fallback_reason = %q, want overlay-dirty", got.FallbackReason)
			}
			if tc.engine != ExplainEngineRowScan && got.FallbackReason != "" {
				t.Fatalf("unexpected fallback_reason = %q", got.FallbackReason)
			}

			summary := FormatExplainBuffersText(ExplainAnalysis{EngineStats: es})
			for _, want := range []string{
				"Engine: " + tc.name,
				"Zonemap: 14 skipped / 2 scanned",
				"Wire: XCB2 (4096 B)",
				"Buffers: hit=11 read=3",
			} {
				if !strings.Contains(summary, want) {
					t.Errorf("summary %q missing %q", summary, want)
				}
			}
			if tc.engine == ExplainEngineRowScan && !strings.Contains(summary, "Fallback: overlay-dirty") {
				t.Errorf("summary %q missing fallback reason", summary)
			}
		})
	}
}

func TestExplainEngineInferenceAndPlainExplain(t *testing.T) {
	stmt, err := PrepareStatement(`SELECT id FROM docs WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	plain, err := stmt.ExplainWith(ExplainOptions{PrimaryPoint: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plain, `"engine":"DirectPoint"`) {
		t.Fatalf("plain EXPLAIN missing DirectPoint engine: %s", plain)
	}

	cases := []struct {
		name     string
		analysis ExplainAnalysis
		want     string
	}{
		{"DirectPoint", ExplainAnalysis{ActualAccessPath: "primary-key-point"}, "DirectPoint"},
		{"LateMat", ExplainAnalysis{Stats: ExecStats{ColumnarScan: true, ColumnarProjectedCols: 2}}, "LateMat"},
		{"SwissHashJoin", ExplainAnalysis{Stats: ExecStats{JoinBuilds: 1}}, "SwissHashJoin"},
		{"RowScanWithZonemap", ExplainAnalysis{Stats: ExecStats{DataSkippedStripes: 7}}, "RowScan"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := stmt.ExplainAnalyze(ExplainOptions{}, tc.analysis)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(raw, `"engine":"`+tc.want+`"`) {
				t.Fatalf("missing engine %q in %s", tc.want, raw)
			}
			if tc.analysis.Stats.DataSkippedStripes == 7 &&
				!strings.Contains(raw, `"zonemap_skipped_leaves":7`) {
				t.Fatalf("missing zonemap_skipped_leaves in %s", raw)
			}
		})
	}

	// Set SQL EXPLAIN ANALYZE propagates engine.
	setStmt, err := PrepareStatement(`SELECT id FROM a UNION ALL SELECT id FROM b`)
	if err != nil {
		t.Fatal(err)
	}
	defer setStmt.Release()
	var es ExplainEngineStats
	es.SetEngine(ExplainEngineCWPT)
	es.SetWire(ExplainWireCWPT, 512)
	setRaw, err := setStmt.ExplainAnalyze(ExplainOptions{}, ExplainAnalysis{EngineStats: &es})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(setRaw, `"engine":"CWPT"`) || !strings.Contains(setRaw, `"wire_codec":"CWPT"`) {
		t.Fatalf("set EXPLAIN ANALYZE missing CWPT engine/wire: %s", setRaw)
	}
}

func TestExplainEngineStatsZeroOverhead(t *testing.T) {
	var nilStats *ExplainEngineStats
	if got := alloctest.PerRun(1000, func() {
		nilStats.SetEngine(ExplainEngineCWPT)
		nilStats.SetWire(ExplainWireCSBA, 1024)
		nilStats.AddZonemap(5, 1)
		nilStats.SetFallback(ExplainFallbackMultiShape)
		nilStats.AddBuffers(8, 2)
		nilStats.AddAllocs(1, 64)
		nilStats.Reset()
	}); got != 0 {
		t.Fatalf("nil ExplainEngineStats methods allocated %v allocs/op, want 0", got)
	}

	es := ExplainEngineStats{
		Engine:               ExplainEngineBSI1,
		WireCodec:            ExplainWireCSBA,
		WireBytes:            2048,
		ZonemapSkippedLeaves: 9,
		ZonemapScannedLeaves: 3,
		BuffersHit:           12,
		BuffersRead:          4,
		Allocs:               0,
		AllocBytes:           0,
		FallbackReason:       ExplainFallbackNone,
	}
	buf := make([]byte, 0, 256)
	if got := alloctest.PerRun(1000, func() {
		buf = es.AppendSummary(buf[:0])
	}); got != 0 {
		t.Fatalf("AppendSummary allocated %v allocs/op, want 0", got)
	}
	if !strings.Contains(string(buf), "Engine: BSI1") || !strings.Contains(string(buf), "Wire: CSBA (2048 B)") {
		t.Fatalf("unexpected summary: %q", string(buf))
	}
}

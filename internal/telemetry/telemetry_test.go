package telemetry

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseAndFormatW3CTraceparent(t *testing.T) {
	const validSampled = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sc, err := ParseTraceparent(validSampled)
	if err != nil {
		t.Fatalf("ParseTraceparent(%q) unexpected error: %v", validSampled, err)
	}
	if !sc.IsValid() || !sc.IsSampled() || !sc.Remote {
		t.Fatalf("unexpected SpanContext flags: %+v", sc)
	}
	if got := sc.Traceparent(); got != validSampled {
		t.Fatalf("Traceparent() = %q, want %q", got, validSampled)
	}
	if got := sc.TraceID.String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("TraceID = %q", got)
	}
	if got := sc.SpanID.String(); got != "00f067aa0ba902b7" {
		t.Fatalf("SpanID = %q", got)
	}

	// Unsampled with surrounding OWS is valid per HTTP header rules.
	const validUnsampled = " \t00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00 "
	sc2, err := ParseTraceparent(validUnsampled)
	if err != nil {
		t.Fatalf("ParseTraceparent(unsampled) error: %v", err)
	}
	if sc2.IsSampled() {
		t.Fatal("expected unsampled SpanContext")
	}
	if got := sc2.Traceparent(); got != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00" {
		t.Fatalf("unsampled Traceparent() = %q", got)
	}

	// Strict rejection cases per W3C Trace Context spec.
	invalidCases := []struct {
		name  string
		input string
	}{
		{"empty", ""},
		{"short", "00-4bf92f35-00f067aa-01"},
		{"long_trailing", validSampled + "-extra"},
		{"version_ff", "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"version_01", "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"uppercase_traceid", "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"},
		{"uppercase_spanid", "00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA0BA902B7-01"},
		{"uppercase_flags", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0A"},
		{"all_zero_traceid", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"},
		{"all_zero_spanid", "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"},
		{"all_zero_both", "00-00000000000000000000000000000000-0000000000000000-01"},
		{"bad_delimiters", "00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"non_hex_char", "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseTraceparent(tc.input); err == nil {
				t.Fatalf("ParseTraceparent(%q) succeeded, expected error", tc.input)
			}
		})
	}
}

func TestParseW3CTracestate(t *testing.T) {
	valid := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"rojo=00f067aa0ba902b7,congo=t61rcWkgMzE", "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE"},
		{" tenant1@vibedb=abc , , key2=val 2 ", "tenant1@vibedb=abc,key2=val 2"},
	}
	for _, tc := range valid {
		got, err := ParseTracestate(tc.in)
		if err != nil {
			t.Fatalf("ParseTracestate(%q) error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseTracestate(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalid := []string{
		"UPPER=val",
		"noequals",
		"key=",
		"=val",
		"dup=1,dup=2",
		"key=bad=val",
		"key= ",
		"key=bad\tval",
		"key=bad\x7fval",
		"@sys=val",
		"ten@SYS=val",
	}
	for _, in := range invalid {
		if _, err := ParseTracestate(in); err == nil {
			t.Fatalf("ParseTracestate(%q) succeeded, want error", in)
		}
	}

	// 33 members must be rejected.
	var parts []string
	for i := 0; i < 33; i++ {
		parts = append(parts, "k"+string(rune('a'+i%26))+string(rune('0'+i/26))+"=v")
	}
	if _, err := ParseTracestate(strings.Join(parts, ",")); err == nil {
		t.Fatal("expected >32 tracestate members to fail")
	}
}

func TestBinaryCarrierRoundTripAndValidation(t *testing.T) {
	sc, err := ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := EncodeBinary(sc)
	if err != nil {
		t.Fatalf("EncodeBinary error: %v", err)
	}
	if len(encoded) != BinaryCarrierSize || BinaryCarrierSize != 25 {
		t.Fatalf("BinaryCarrierSize = %d, want 25", len(encoded))
	}
	decoded, err := DecodeBinary(encoded[:])
	if err != nil {
		t.Fatalf("DecodeBinary error: %v", err)
	}
	if decoded.TraceID != sc.TraceID || decoded.SpanID != sc.SpanID || decoded.Flags != sc.Flags || !decoded.Remote {
		t.Fatalf("decoded = %+v, want %+v", decoded, sc)
	}

	// Reject wrong length.
	if _, err := DecodeBinary(encoded[:24]); err == nil {
		t.Fatal("expected short binary carrier to fail")
	}
	if _, err := DecodeBinary(make([]byte, 26)); err == nil {
		t.Fatal("expected oversized binary carrier to fail")
	}
	// Reject all-zero traceID or spanID.
	zeroTrace := encoded
	for i := 0; i < 16; i++ {
		zeroTrace[i] = 0
	}
	if _, err := DecodeBinary(zeroTrace[:]); err == nil {
		t.Fatal("expected all-zero traceID binary carrier to fail")
	}
	zeroSpan := encoded
	for i := 16; i < 24; i++ {
		zeroSpan[i] = 0
	}
	if _, err := DecodeBinary(zeroSpan[:]); err == nil {
		t.Fatal("expected all-zero spanID binary carrier to fail")
	}
	if _, err := EncodeBinary(SpanContext{}); err == nil {
		t.Fatal("expected invalid SpanContext EncodeBinary to fail")
	}

	// Verify EncodeBinaryInto and DecodeBinary are 0 allocs.
	var buf [BinaryCarrierSize]byte
	allocs := testing.AllocsPerRun(500, func() {
		if err := EncodeBinaryInto(sc, buf[:]); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeBinary(buf[:])
		if err != nil || !got.IsValid() {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("binary carrier round-trip allocs = %v, want 0", allocs)
	}
}

func TestSamplers(t *testing.T) {
	if AlwaysSample().ShouldSample(SamplingParameters{}) != RecordAndSample {
		t.Fatal("AlwaysSample should return RecordAndSample")
	}
	if NeverSample().ShouldSample(SamplingParameters{}) != Drop {
		t.Fatal("NeverSample should return Drop")
	}

	// RatioSample boundary checks.
	if RatioSample(0).ShouldSample(SamplingParameters{TraceID: TraceID{1}}) != Drop {
		t.Fatal("RatioSample(0) should drop")
	}
	if RatioSample(-0.5).ShouldSample(SamplingParameters{TraceID: TraceID{1}}) != Drop {
		t.Fatal("RatioSample(-0.5) should drop")
	}
	if RatioSample(math.NaN()).ShouldSample(SamplingParameters{TraceID: TraceID{1}}) != Drop {
		t.Fatal("RatioSample(NaN) should drop")
	}
	if RatioSample(1.0).ShouldSample(SamplingParameters{TraceID: TraceID{1}}) != RecordAndSample {
		t.Fatal("RatioSample(1.0) should sample")
	}
	if RatioSample(2.0).ShouldSample(SamplingParameters{TraceID: TraceID{1}}) != RecordAndSample {
		t.Fatal("RatioSample(2.0) should sample")
	}

	// RatioSample determinism & approximate ratio across 10,000 evenly distributed trace IDs.
	ratio := RatioSample(0.25)
	sampled := 0
	const total = 10000
	for i := uint64(1); i <= total; i++ {
		var tid TraceID
		// Mix bits with SplitMix64 for uniform coverage.
		z := i + 0x9e3779b97f4a7c15
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		binary.BigEndian.PutUint64(tid[8:16], z)
		d1 := ratio.ShouldSample(SamplingParameters{TraceID: tid})
		d2 := ratio.ShouldSample(SamplingParameters{TraceID: tid})
		if d1 != d2 {
			t.Fatalf("RatioSample not deterministic for TraceID %s", tid)
		}
		if d1 == RecordAndSample {
			sampled++
		}
	}
	gotRatio := float64(sampled) / float64(total)
	if gotRatio < 0.22 || gotRatio > 0.28 {
		t.Fatalf("RatioSample(0.25) observed ratio = %.4f (%d/%d)", gotRatio, sampled, total)
	}

	// ParentBased checks for all 5 cases.
	pb := ParentBased(NeverSample())
	if pb.ShouldSample(SamplingParameters{}) != Drop {
		t.Fatal("ParentBased(NeverSample) root should Drop")
	}
	remoteSampled := SpanContext{TraceID: TraceID{1}, SpanID: SpanID{1}, Flags: FlagSampled, Remote: true}
	remoteUnsampled := SpanContext{TraceID: TraceID{1}, SpanID: SpanID{1}, Flags: 0, Remote: true}
	localSampled := SpanContext{TraceID: TraceID{1}, SpanID: SpanID{1}, Flags: FlagSampled, Remote: false}
	localUnsampled := SpanContext{TraceID: TraceID{1}, SpanID: SpanID{1}, Flags: 0, Remote: false}

	if pb.ShouldSample(SamplingParameters{ParentContext: remoteSampled}) != RecordAndSample {
		t.Fatal("ParentBased should sample remote sampled parent")
	}
	if pb.ShouldSample(SamplingParameters{ParentContext: remoteUnsampled}) != Drop {
		t.Fatal("ParentBased should drop remote unsampled parent")
	}
	if pb.ShouldSample(SamplingParameters{ParentContext: localSampled}) != RecordAndSample {
		t.Fatal("ParentBased should sample local sampled parent")
	}
	if pb.ShouldSample(SamplingParameters{ParentContext: localUnsampled}) != Drop {
		t.Fatal("ParentBased should drop local unsampled parent")
	}
}

func TestNoopAndDisabledTracerZeroAllocs(t *testing.T) {
	ctx := context.Background()
	sampleErr := errors.New("boom")

	cases := []struct {
		name   string
		tracer *Tracer
	}{
		{"nil_tracer", nil},
		{"noop_tracer", NewNoopTracer()},
		{"disabled_config", NewTracer(TracerConfig{Disabled: true})},
		{"never_sample", NewTracer(TracerConfig{Sampler: NeverSample()})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(1000, func() {
				c, span := tc.tracer.StartSpan(ctx, "sql.execute")
				if span.IsRecording() {
					t.Fatal("disabled/never span must not record")
				}
				span.SetAttribute("db.system", "vibedb")
				span.SetAttribute("db.rows", 42)
				span.SetAttribute("db.cached", true)
				span.SetAttribute("db.ratio", 0.5)
				span.AddEvent("plan.done")
				span.RecordError(sampleErr)
				span.SetStatus(StatusError, "failed")
				span.End()
				_ = c
			})
			if allocs != 0 {
				t.Fatalf("%s allocs/op = %v, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkStartSpanDisabled(b *testing.B) {
	tracer := NewNoopTracer()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_, span := tracer.StartSpan(ctx, "query.exec")
		span.SetAttribute("db.system", "vibedb")
		span.SetAttribute("rows", 10)
		span.End()
	}
}

func BenchmarkStartSpanSampled(b *testing.B) {
	exp := NewInMemoryExporter(16)
	tracer := NewTracer(TracerConfig{
		Sampler:  AlwaysSample(),
		Exporter: exp,
	})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_, span := tracer.StartSpan(ctx, "query.exec")
		span.SetAttribute("db.system", "vibedb")
		span.SetAttribute("rows", 10)
		span.End()
	}
}

func TestConcurrentSpanRecordingAndStatusSemantics(t *testing.T) {
	exp := NewInMemoryExporter(0)
	tracer := NewTracer(TracerConfig{
		ServiceName: "vibedb-gateway",
		Sampler:     AlwaysSample(),
		Exporter:    exp,
	})

	// Status semantics: OK cannot be overridden by Error; End is idempotent.
	_, sp := tracer.StartSpan(context.Background(), "status-check")
	sp.SetStatus(StatusError, "transient")
	sp.SetStatus(StatusOK, "ignored-desc")
	sp.SetStatus(StatusError, "must-not-override-ok")
	sp.RecordError(errors.New("err1"), AttrString("phase", "exec"))
	sp.End()
	sp.End() // second End must be ignored
	sp.SetAttribute("after_end", true)

	got := exp.Spans()
	if len(got) != 1 {
		t.Fatalf("span count = %d, want 1", len(got))
	}
	if got[0].StatusCode != StatusOK || got[0].StatusMessage != "" {
		t.Fatalf("status = (%v, %q), want (StatusOK, \"\")", got[0].StatusCode, got[0].StatusMessage)
	}
	if len(got[0].Events) != 1 || got[0].Events[0].Name != "exception" {
		t.Fatalf("events = %+v, want 1 exception event", got[0].Events)
	}

	exp.Reset()

	// Concurrent span creation and child nesting under -race.
	const workers = 16
	const spansPerWorker = 100
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < spansPerWorker; i++ {
				ctx, root := tracer.StartSpan(context.Background(), "gateway.query")
				root.SetAttribute("worker", id)
				root.SetAttribute("iter", i)
				_, child := tracer.StartSpan(ctx, "shard.rpc", WithSpanKind(SpanKindClient))
				child.AddEvent("sent", AttrInt("bytes", 128))
				child.End()
				root.End()
			}
		}(w)
	}
	wg.Wait()

	recorded := exp.Spans()
	if len(recorded) != workers*spansPerWorker*2 {
		t.Fatalf("recorded spans = %d, want %d", len(recorded), workers*spansPerWorker*2)
	}
	for _, s := range recorded {
		if !s.SpanContext.IsValid() {
			t.Fatalf("invalid span context: %+v", s.SpanContext)
		}
		if s.Name == "shard.rpc" && s.ParentSpanID.IsZero() {
			t.Fatalf("child span missing ParentSpanID: %+v", s)
		}
	}
}

func TestHTTPMiddlewareAndTransportPropagation(t *testing.T) {
	exp := NewInMemoryExporter(0)
	tracer := NewTracer(TracerConfig{
		ServiceName: "vibedb-gateway",
		Sampler:     ParentBased(AlwaysSample()),
		Exporter:    exp,
	})

	var serverTraceID TraceID
	var serverTraceState string

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sc := SpanContextFromContext(r.Context())
		serverTraceID = sc.TraceID
		serverTraceState = sc.TraceState
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	})

	srv := httptest.NewServer(HTTPMiddleware(tracer, nil)(inner))
	defer srv.Close()

	client := &http.Client{Transport: HTTPTransport(tracer, http.DefaultTransport)}

	// Start with an inbound parent with tracestate.
	inHeaders := http.Header{}
	inHeaders.Set(TraceparentHeader, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	inHeaders.Set(TracestateHeader, "vibedb=gw1")
	ctx := ExtractHTTP(context.Background(), inHeaders)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/debug/v1/stat_activity", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want 201", resp.StatusCode)
	}

	spans := exp.Spans()
	if len(spans) != 2 {
		t.Fatalf("span count = %d, want 2 (server + client)", len(spans))
	}
	wantTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	if serverTraceID.String() != wantTraceID {
		t.Fatalf("server TraceID = %q, want %q", serverTraceID.String(), wantTraceID)
	}
	if serverTraceState != "vibedb=gw1" {
		t.Fatalf("server TraceState = %q, want vibedb=gw1", serverTraceState)
	}

	var clientSpan, serverSpan ReadOnlySpan
	for _, s := range spans {
		if s.Kind == SpanKindClient {
			clientSpan = s
		} else if s.Kind == SpanKindServer {
			serverSpan = s
		}
	}
	if clientSpan.SpanContext.TraceID.String() != wantTraceID || serverSpan.SpanContext.TraceID.String() != wantTraceID {
		t.Fatalf("trace ID mismatch: client=%s server=%s", clientSpan.SpanContext.TraceID, serverSpan.SpanContext.TraceID)
	}
	if serverSpan.ParentSpanID != clientSpan.SpanContext.SpanID {
		t.Fatalf("server parentSpanID = %s, want client spanID %s", serverSpan.ParentSpanID, clientSpan.SpanContext.SpanID)
	}
}

func TestOTLPExporterDeliversSpecCompliantJSON(t *testing.T) {
	var mu sync.Mutex
	var received []otlpExportTraceServiceRequest
	var gotContentType string
	var gotAuthHeader string

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req otlpExportTraceServiceRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, "bad json: "+err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotContentType = r.Header.Get("Content-Type")
		gotAuthHeader = r.Header.Get("X-Vibe-Token")
		received = append(received, req)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer collector.Close()

	fixedStart := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	var tick atomic.Int64
	clock := func() time.Time {
		n := tick.Add(1)
		return fixedStart.Add(time.Duration(n) * time.Millisecond)
	}

	exp, err := NewOTLPExporter(OTLPConfig{
		Endpoint:       collector.URL + "/v1/traces",
		Headers:        map[string]string{"X-Vibe-Token": "secret-123"},
		ServiceName:    "vibedb-gateway",
		ServiceVersion: "1.1.0",
		ResourceAttributes: []Attribute{
			AttrString("deployment.environment", "prod"),
		},
		BatchSize:     4,
		FlushInterval: 50 * time.Millisecond,
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewOTLPExporter: %v", err)
	}

	tracer := NewTracer(TracerConfig{
		Sampler:  AlwaysSample(),
		Exporter: exp,
		Clock:    clock,
	})

	ctx, root := tracer.StartSpan(context.Background(), "pgwire.query", WithSpanKind(SpanKindServer))
	root.SetAttribute("db.system", "postgresql")
	root.SetAttribute("db.rows", int64(7))
	root.SetAttribute("db.cache_hit", true)
	root.SetAttribute("db.cost", 12.5)
	root.AddEvent("plan.compiled", AttrString("plan.type", "index_scan"))
	_, child := tracer.StartSpan(ctx, "shard.read", WithSpanKind(SpanKindClient))
	child.RecordError(errors.New("retryable timeout"))
	child.SetStatus(StatusError, "retryable timeout")
	child.End()
	root.End()

	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tracer.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotContentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotContentType)
	}
	if gotAuthHeader != "secret-123" {
		t.Fatalf("X-Vibe-Token = %q, want secret-123", gotAuthHeader)
	}
	totalSpans := 0
	var spans []otlpSpan
	var resAttrs []otlpKeyValue
	var scope otlpInstrumentationScope
	for _, batch := range received {
		for _, rs := range batch.ResourceSpans {
			resAttrs = rs.Resource.Attributes
			for _, ss := range rs.ScopeSpans {
				scope = ss.Scope
				totalSpans += len(ss.Spans)
				spans = append(spans, ss.Spans...)
			}
		}
	}
	if totalSpans != 2 {
		t.Fatalf("exported spans = %d, want 2 (stats=%+v)", totalSpans, exp.Stats())
	}
	if exp.ExportedSpans() != 2 || exp.DroppedSpans() != 0 || exp.ExportErrors() != 0 {
		t.Fatalf("unexpected exporter stats: %+v", exp.Stats())
	}
	if scope.Name != DefaultScopeName {
		t.Fatalf("scope.Name = %q, want %q", scope.Name, DefaultScopeName)
	}

	// Verify resource attributes contain service.name, service.version, deployment.environment.
	resMap := make(map[string]string)
	for _, kv := range resAttrs {
		if kv.Value.StringValue != nil {
			resMap[kv.Key] = *kv.Value.StringValue
		}
	}
	if resMap["service.name"] != "vibedb-gateway" || resMap["service.version"] != "1.1.0" || resMap["deployment.environment"] != "prod" {
		t.Fatalf("resource attrs = %v", resMap)
	}

	// Verify span fields including string-encoded int64/uint64 timestamps & values.
	var foundRoot, foundChild bool
	for _, sp := range spans {
		if len(sp.TraceID) != 32 || len(sp.SpanID) != 16 {
			t.Fatalf("invalid hex IDs: trace=%q span=%q", sp.TraceID, sp.SpanID)
		}
		if sp.StartTimeUnixNano == "" || sp.EndTimeUnixNano == "" {
			t.Fatalf("missing timestamps: %+v", sp)
		}
		switch sp.Name {
		case "pgwire.query":
			foundRoot = true
			if sp.Kind != int(SpanKindServer) || sp.ParentSpanID != "" {
				t.Fatalf("root span mismatch: %+v", sp)
			}
			if len(sp.Events) != 1 || sp.Events[0].Name != "plan.compiled" {
				t.Fatalf("root events = %+v", sp.Events)
			}
			// Check all 4 attribute types.
			seenTypes := map[string]bool{}
			for _, a := range sp.Attributes {
				if a.Key == "db.system" && a.Value.StringValue != nil && *a.Value.StringValue == "postgresql" {
					seenTypes["string"] = true
				}
				if a.Key == "db.rows" && a.Value.IntValue != nil && *a.Value.IntValue == "7" {
					seenTypes["int"] = true
				}
				if a.Key == "db.cache_hit" && a.Value.BoolValue != nil && *a.Value.BoolValue {
					seenTypes["bool"] = true
				}
				if a.Key == "db.cost" && a.Value.DoubleValue != nil && *a.Value.DoubleValue == 12.5 {
					seenTypes["double"] = true
				}
			}
			if len(seenTypes) != 4 {
				t.Fatalf("expected all 4 OTLP attribute types, got %v (attrs=%+v)", seenTypes, sp.Attributes)
			}
		case "shard.read":
			foundChild = true
			if sp.Kind != int(SpanKindClient) || len(sp.ParentSpanID) != 16 {
				t.Fatalf("child span mismatch: %+v", sp)
			}
			if sp.Status == nil || sp.Status.Code != int(StatusError) || sp.Status.Message != "retryable timeout" {
				t.Fatalf("child status = %+v", sp.Status)
			}
			if len(sp.Events) != 1 || sp.Events[0].Name != "exception" {
				t.Fatalf("child events = %+v", sp.Events)
			}
		}
	}
	if !foundRoot || !foundChild {
		t.Fatalf("foundRoot=%v foundChild=%v", foundRoot, foundChild)
	}
}

func TestOTLPExporterBoundedQueueDropsCleanlyWhenCollectorSlowOrUnreachable(t *testing.T) {
	for _, policy := range []DropPolicy{DropNewest, DropOldest} {
		name := "drop_newest"
		if policy == DropOldest {
			name = "drop_oldest"
		}
		t.Run(name, func(t *testing.T) {
			unblock := make(chan struct{})
			slowCollector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-unblock:
				case <-r.Context().Done():
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer func() {
				close(unblock)
				slowCollector.Close()
			}()

			exp, err := NewOTLPExporter(OTLPConfig{
				Endpoint:      slowCollector.URL + "/v1/traces",
				MaxQueueSize:  16,
				BatchSize:     8,
				FlushInterval: 10 * time.Second,
				ExportTimeout: 100 * time.Millisecond,
				DropPolicy:    policy,
			})
			if err != nil {
				t.Fatal(err)
			}

			// Rapidly enqueue 500 spans — must NEVER block!
			start := time.Now()
			for i := 0; i < 500; i++ {
				exp.Enqueue(ReadOnlySpan{
					Name: "hot.query",
					SpanContext: SpanContext{
						TraceID: TraceID{1},
						SpanID:  SpanID{byte(i%254 + 1)},
						Flags:   FlagSampled,
					},
					StartTime: start,
					EndTime:   start.Add(time.Microsecond),
				})
			}
			elapsed := time.Since(start)
			if elapsed > 200*time.Millisecond {
				t.Fatalf("Enqueue blocked for %v, expected non-blocking", elapsed)
			}
			if dropped := exp.DroppedSpans(); dropped == 0 {
				t.Fatalf("expected non-zero DroppedSpans for queue size 16 with 500 spans, got 0")
			}

			shutCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			_ = exp.Shutdown(shutCtx)

			// Enqueue after shutdown must drop immediately without panic.
			if exp.Enqueue(ReadOnlySpan{Name: "after-shutdown"}) {
				t.Fatal("expected Enqueue after Shutdown to return false")
			}
		})
	}
}

func TestResolveOTLPEndpointEnvVars(t *testing.T) {
	t.Setenv(envOTLPTracesEndpoint, "http://traces.local:4318/v1/traces")
	t.Setenv(envOTLPEndpoint, "http://base.local:4318")
	if got := ResolveOTLPEndpoint("http://explicit:4318/v1/traces"); got != "http://explicit:4318/v1/traces" {
		t.Fatalf("explicit override = %q", got)
	}
	if got := ResolveOTLPEndpoint(""); got != "http://traces.local:4318/v1/traces" {
		t.Fatalf("traces env = %q", got)
	}
	t.Setenv(envOTLPTracesEndpoint, "")
	if got := ResolveOTLPEndpoint(""); got != "http://base.local:4318/v1/traces" {
		t.Fatalf("base env = %q", got)
	}
	t.Setenv(envOTLPEndpoint, "http://base.local:4318/v1/traces/")
	if got := ResolveOTLPEndpoint(""); got != "http://base.local:4318/v1/traces" {
		t.Fatalf("base env with suffix = %q", got)
	}
}

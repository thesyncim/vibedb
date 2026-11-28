package tracing

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibejson"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func assertRawEquals(t *testing.T, doc []byte, pointer, want string) {
	t.Helper()
	raw, found, err := vibejson.GetRaw(doc, pointer)
	if err != nil {
		t.Fatalf("vibejson.GetRaw(%q) error: %v", pointer, err)
	}
	if !found {
		t.Fatalf("vibejson.GetRaw(%q) not found in:\n%s", pointer, string(doc))
	}
	if got := string(raw.Bytes()); got != want {
		t.Fatalf("pointer %q = %s, want %s", pointer, got, want)
	}
}

func TestOTLPBatchJSONSchemaAndEscaping(t *testing.T) {
	parentID := SpanID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	traceID := TraceID{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36}
	spanID := SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7}

	rootSpan := SpanData{
		Name:              "sql.exec \"SELECT\"\n\t\\\x01\xff",
		Context:           SpanContext{TraceID: traceID, SpanID: parentID, Flags: FlagSampled},
		Kind:              SpanKindServer,
		StartTimeUnixNano: 1700000000123456789,
		EndTimeUnixNano:   1700000000223456789,
		StatusCode:        StatusOK,
		AttrCount:         8,
		DroppedAttrs:      3,
		Attrs: [MaxInlineAttrs]Attr{
			StringAttr("db.system", "vibedb"),
			Int64Attr("db.rows", -17),
			Uint64Attr("db.bytes", 18446744073709551615),
			Float64Attr("db.latency_ms", 12.5),
			BoolAttr("db.cached", true),
			Float64Attr("edge.nan", math.NaN()),
			Float64Attr("edge.pinf", math.Inf(1)),
			Float64Attr("edge.ninf", math.Inf(-1)),
		},
	}

	childSpan := SpanData{
		Name:              "raft.append",
		Context:           SpanContext{TraceID: traceID, SpanID: spanID, Flags: FlagSampled},
		ParentSpanID:      parentID,
		Kind:              SpanKindClient,
		StartTimeUnixNano: 1700000000130000000,
		EndTimeUnixNano:   1700000000190000000,
		StatusCode:        StatusError,
		StatusMessage:     "quorum \"lost\"",
		AttrCount:         1,
		Attrs: [MaxInlineAttrs]Attr{
			Uint64Attr("raft.term", 42),
		},
	}

	res := Resource{
		ServiceName: "vibedb-node",
		Attributes:  []Attr{StringAttr("deployment.environment", "prod")},
	}
	scope := Scope{Name: "vibedb/tracing", Version: "2.0.0"}

	doc := AppendOTLPBatch(nil, res, scope, []SpanData{rootSpan, childSpan})

	if err := vibejson.Validate(doc); err != nil {
		t.Fatalf("vibejson.Validate failed: %v\npayload:\n%s", err, string(doc))
	}

	// Resource & Scope checks.
	assertRawEquals(t, doc, "/resourceSpans/0/resource/attributes/0/key", `"service.name"`)
	assertRawEquals(t, doc, "/resourceSpans/0/resource/attributes/0/value/stringValue", `"vibedb-node"`)
	assertRawEquals(t, doc, "/resourceSpans/0/resource/attributes/1/key", `"deployment.environment"`)
	assertRawEquals(t, doc, "/resourceSpans/0/resource/attributes/1/value/stringValue", `"prod"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/scope/name", `"vibedb/tracing"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/scope/version", `"2.0.0"`)

	// Root span checks.
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/traceId", `"4bf92f3577b34da6a3ce929d0e0e4736"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/spanId", `"0102030405060708"`)
	if _, found, err := vibejson.GetRaw(doc, "/resourceSpans/0/scopeSpans/0/spans/0/parentSpanId"); err != nil || found {
		t.Fatalf("root span should not emit parentSpanId (found=%v, err=%v)", found, err)
	}
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/kind", `2`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/startTimeUnixNano", `"1700000000123456789"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/endTimeUnixNano", `"1700000000223456789"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/droppedAttributesCount", `3`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/status/code", `1`)

	// Attribute types.
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/0/value/stringValue", `"vibedb"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/1/value/intValue", `"-17"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/2/value/stringValue", `"18446744073709551615"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/3/value/doubleValue", `12.5`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/4/value/boolValue", `true`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/5/value/doubleValue", `"NaN"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/6/value/doubleValue", `"Infinity"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/0/attributes/7/value/doubleValue", `"-Infinity"`)

	// Child span checks.
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/1/spanId", `"00f067aa0ba902b7"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/1/parentSpanId", `"0102030405060708"`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/1/kind", `3`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/1/status/code", `2`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/1/status/message", `"quorum \"lost\""`)
	assertRawEquals(t, doc, "/resourceSpans/0/scopeSpans/0/spans/1/attributes/0/value/intValue", `"42"`)

	// Zero-alloc proof when buffer has capacity.
	buf := make([]byte, 0, len(doc)*2)
	spans := []SpanData{rootSpan, childSpan}
	if allocs := testing.AllocsPerRun(500, func() {
		buf = AppendOTLPBatch(buf[:0], res, scope, spans)
	}); allocs != 0 {
		t.Fatalf("AppendOTLPBatch with pre-sized buffer allocs = %v, want 0", allocs)
	}
}

func TestOTLPExporterGzipHeadersAndRetries(t *testing.T) {
	var attempts atomic.Int32
	var capturedBody []byte
	var capturedAuth string
	var capturedEnc string

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := attempts.Add(1)
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if n == 1 {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}
		if n == 2 {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}
		capturedBody = body
		capturedAuth = req.Header.Get("Authorization")
		capturedEnc = req.Header.Get("Content-Encoding")
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader([]byte("{}"))),
			Header:     make(http.Header),
		}, nil
	})

	exp := NewOTLPExporter(OTLPExporterConfig{
		Endpoint:     "http://otlp.local/v1/traces",
		Headers:      map[string]string{"Authorization": "Bearer test-token"},
		Gzip:         true,
		MaxRetries:   2,
		RetryBackoff: time.Millisecond,
		Transport:    rt,
		Resource:     Resource{ServiceName: "vibedb"},
	})

	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       AlwaysSample(),
		FlushInterval: time.Hour,
	})

	_, sp := tr.StartSpan(context.Background(), "query.plan", WithAttr(Int64Attr("cost", 10)))
	sp.End()

	if err := tr.Flush(context.Background()); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("HTTP attempts = %d, want 3", got)
	}
	if capturedAuth != "Bearer test-token" {
		t.Fatalf("Authorization = %q, want Bearer test-token", capturedAuth)
	}
	if capturedEnc != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", capturedEnc)
	}

	gzr, err := gzip.NewReader(bytes.NewReader(capturedBody))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	plain, err := io.ReadAll(gzr)
	_ = gzr.Close()
	if err != nil {
		t.Fatalf("gzip read: %v", err)
	}
	if err := vibejson.Validate(plain); err != nil {
		t.Fatalf("decompressed OTLP JSON invalid: %v", err)
	}
	assertRawEquals(t, plain, "/resourceSpans/0/scopeSpans/0/spans/0/name", `"query.plan"`)

	if err := tr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := exp.ExportSpans(context.Background(), []SpanData{{Name: "after"}}); !errors.Is(err, ErrExporterShutdown) {
		t.Fatalf("ExportSpans after Shutdown = %v, want ErrExporterShutdown", err)
	}
}

func TestOTLPExporterNoRetryOn400(t *testing.T) {
	var attempts atomic.Int32
	exp := NewOTLPExporter(OTLPExporterConfig{
		Endpoint:     "http://otlp.local/v1/traces",
		MaxRetries:   3,
		RetryBackoff: time.Millisecond,
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}),
	})

	err := exp.ExportSpans(context.Background(), []SpanData{{
		Name:    "bad",
		Context: SpanContext{TraceID: TraceID{1}, SpanID: SpanID{1}, Flags: FlagSampled},
	}})
	if err == nil {
		t.Fatal("expected error on HTTP 400")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("HTTP attempts on 400 = %d, want 1 (no retry)", got)
	}
}

func TestOTLPExporterNilBodyAndBoundedBackoff(t *testing.T) {
	// 1. Nil response body must not panic.
	expNilBody := NewOTLPExporter(OTLPExporterConfig{
		Endpoint:   "http://otlp.local/v1/traces",
		MaxRetries: -1,
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       nil,
				Header:     make(http.Header),
			}, nil
		}),
	})
	if err := expNilBody.ExportSpans(context.Background(), []SpanData{{
		Name:    "nil-body",
		Context: SpanContext{TraceID: TraceID{1}, SpanID: SpanID{1}, Flags: FlagSampled},
	}}); err != nil {
		t.Fatalf("ExportSpans with nil resp.Body failed: %v", err)
	}

	// 2. High MaxRetries must not shift-overflow backoff into a tight spin loop;
	// canceling context during retry backoff must exit promptly.
	var attempts atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	expBackoff := NewOTLPExporter(OTLPExporterConfig{
		Endpoint:     "http://otlp.local/v1/traces",
		MaxRetries:   70,
		RetryBackoff: 5 * time.Millisecond,
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}),
	})
	err := expBackoff.ExportSpans(ctx, []SpanData{{
		Name:    "backoff",
		Context: SpanContext{TraceID: TraceID{2}, SpanID: SpanID{2}, Flags: FlagSampled},
	}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ExportSpans error = %v, want context.DeadlineExceeded", err)
	}
	if got := attempts.Load(); got < 1 || got > 10 {
		t.Fatalf("unexpected retry attempts = %d (want bounded exponential backoff)", got)
	}
}

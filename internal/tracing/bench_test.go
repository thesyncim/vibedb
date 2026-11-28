package tracing

import (
	"context"
	"testing"
	"time"
)

type discardExporter struct{}

func (discardExporter) ExportSpans(context.Context, []SpanData) error { return nil }
func (discardExporter) Shutdown(context.Context) error                { return nil }

func BenchmarkStartEndSpanDisabled(b *testing.B) {
	ctx := context.Background()

	b.Run("NilTracer", func(b *testing.B) {
		var tr *Tracer
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, sp := tr.StartSpan(ctx, "db.query")
				sp.SetAttr(Int64Attr("rows", 10))
				sp.End()
			}
		})
	})

	b.Run("NeverSample", func(b *testing.B) {
		tr := NewTracer(TracerConfig{
			Exporter:      discardExporter{},
			Sampler:       NeverSample(),
			FlushInterval: time.Hour,
		})
		defer func() { _ = tr.Shutdown(context.Background()) }()

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, sp := tr.StartSpan(ctx, "db.query")
				sp.SetAttr(Int64Attr("rows", 10))
				sp.End()
			}
		})
	})
}

func BenchmarkStartEndSpanSampled(b *testing.B) {
	tr := NewTracer(TracerConfig{
		Exporter:      discardExporter{},
		Sampler:       AlwaysSample(),
		QueueCapacity: DefaultQueueCapacity,
		MaxBatchSize:  DefaultMaxBatchSize,
		FlushInterval: 10 * time.Millisecond,
	})
	defer func() { _ = tr.Shutdown(context.Background()) }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, sp := tr.StartSpan(ctx, "db.query", WithSpanKind(SpanKindServer))
			sp.SetAttr(StringAttr("db.system", "vibedb"))
			sp.SetAttr(Int64Attr("db.rows", 42))
			sp.SetStatus(StatusOK, "")
			sp.End()
		}
	})
}

func BenchmarkParseTraceparent(b *testing.B) {
	const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			sc, ok := ParseTraceparent(header)
			if !ok || !sc.IsValid() {
				b.Fatal("unexpected parse error")
			}
		}
	})
}

func BenchmarkOTLPEncodeBatch(b *testing.B) {
	res := Resource{
		ServiceName: "vibedb-node",
		Attributes:  []Attr{StringAttr("env", "prod")},
	}
	scope := Scope{Name: DefaultScopeName, Version: DefaultScopeVersion}

	batch := make([]SpanData, 64)
	for i := range batch {
		batch[i] = SpanData{
			Name:              "sql.execute",
			Context:           SpanContext{TraceID: TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, byte(i + 1)}, SpanID: SpanID{1, 2, 3, 4, 5, 6, 7, byte(i + 1)}, Flags: FlagSampled},
			ParentSpanID:      SpanID{9, 8, 7, 6, 5, 4, 3, 2},
			Kind:              SpanKindServer,
			StartTimeUnixNano: 1700000000000000000 + int64(i)*1000,
			EndTimeUnixNano:   1700000000000500000 + int64(i)*1000,
			StatusCode:        StatusOK,
			AttrCount:         4,
			Attrs: [MaxInlineAttrs]Attr{
				StringAttr("db.system", "vibedb"),
				StringAttr("db.operation", "SELECT"),
				Int64Attr("db.rows", int64(i)),
				BoolAttr("db.cached", i%2 == 0),
			},
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 0, 32*1024)
		for pb.Next() {
			buf = AppendOTLPBatch(buf[:0], res, scope, batch)
			if len(buf) == 0 {
				b.Fatal("empty OTLP payload")
			}
		}
	})
}

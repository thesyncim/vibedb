package tracing

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memoryExporter struct {
	mu       sync.Mutex
	spans    []SpanData
	shutdown atomic.Bool
	blockCh  chan struct{}
	err      error
}

func (m *memoryExporter) ExportSpans(ctx context.Context, spans []SpanData) error {
	if m.blockCh != nil {
		select {
		case <-m.blockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if m.err != nil {
		return m.err
	}
	m.mu.Lock()
	m.spans = append(m.spans, spans...)
	m.mu.Unlock()
	return nil
}

func (m *memoryExporter) Shutdown(context.Context) error {
	m.shutdown.Store(true)
	return nil
}

func (m *memoryExporter) snapshot() []SpanData {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SpanData, len(m.spans))
	copy(out, m.spans)
	return out
}

func TestDisabledAndUnsampledZeroAllocs(t *testing.T) {
	ctx := context.Background()

	t.Run("nil_tracer", func(t *testing.T) {
		var nilTracer *Tracer
		allocs := testing.AllocsPerRun(1000, func() {
			c, sp := nilTracer.StartSpan(ctx, "db.query", WithSpanKind(SpanKindServer), WithAttr(Int64Attr("rows", 42)))
			sp.SetAttr(StringAttr("sql.op", "SELECT"))
			sp.SetStatus(StatusOK, "")
			sp.End()
			if c != ctx {
				t.Fatal("nil tracer modified ctx")
			}
			if sp.IsRecording() {
				t.Fatal("nil tracer span should not be recording")
			}
		})
		if allocs != 0 {
			t.Fatalf("nil tracer StartSpan+End allocs = %v, want 0", allocs)
		}
	})

	t.Run("never_sample_tracer", func(t *testing.T) {
		tr := NewTracer(TracerConfig{
			Sampler:       NeverSample(),
			FlushInterval: time.Hour,
		})
		defer func() { _ = tr.Shutdown(context.Background()) }()

		allocs := testing.AllocsPerRun(1000, func() {
			c, sp := tr.StartSpan(ctx, "db.query", WithSpanKind(SpanKindClient))
			sp.SetAttr(BoolAttr("cache.hit", true))
			sp.SetStatus(StatusOK, "")
			sp.End()
			if c != ctx {
				t.Fatal("unsampled tracer modified ctx")
			}
		})
		if allocs != 0 {
			t.Fatalf("NeverSample StartSpan+End allocs = %v, want 0", allocs)
		}
	})

	t.Run("parent_based_unsampled_parent", func(t *testing.T) {
		tr := NewTracer(TracerConfig{
			Sampler:       ParentBasedSampler(AlwaysSample()),
			FlushInterval: time.Hour,
		})
		defer func() { _ = tr.Shutdown(context.Background()) }()

		parentCtx := ContextWithSpanContext(ctx, SpanContext{
			TraceID: TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			SpanID:  SpanID{1, 2, 3, 4, 5, 6, 7, 8},
			Flags:   0, // unsampled!
			Remote:  true,
		})

		allocs := testing.AllocsPerRun(1000, func() {
			c, sp := tr.StartSpan(parentCtx, "child.op")
			sp.SetAttr(Int64Attr("n", 1))
			sp.End()
			if c != parentCtx {
				t.Fatal("unsampled child modified ctx")
			}
		})
		if allocs != 0 {
			t.Fatalf("ParentBased unsampled StartSpan+End allocs = %v, want 0", allocs)
		}
	})
}

func TestParentChildSpanTreePropagation(t *testing.T) {
	exp := &memoryExporter{}
	now := time.Unix(1700000000, 0)
	var tick atomic.Int64
	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       ParentBasedSampler(AlwaysSample()),
		FlushInterval: time.Hour,
		Clock: func() time.Time {
			return now.Add(time.Duration(tick.Add(1)) * time.Millisecond)
		},
	})
	defer func() { _ = tr.Shutdown(context.Background()) }()

	// Seed with a remote incoming traceparent.
	remoteSC, ok := ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if !ok {
		t.Fatal("ParseTraceparent failed")
	}
	rootCtx := ContextWithSpanContext(context.Background(), remoteSC)

	// Wrap with standard context.WithValue to ensure SpanContextFromContext traverses wrappers.
	type ctxKey string
	wrappedCtx := context.WithValue(rootCtx, ctxKey("req"), "abc")

	parentCtx, parentSpan := tr.StartSpan(wrappedCtx, "gateway.handle", WithSpanKind(SpanKindServer))
	parentSC := parentSpan.SpanContext()
	if parentSC.TraceID != remoteSC.TraceID {
		t.Fatalf("parent TraceID = %s, want %s", parentSC.TraceID, remoteSC.TraceID)
	}
	if parentSC.SpanID == remoteSC.SpanID {
		t.Fatalf("parent SpanID must be newly generated")
	}

	// Child span created under a cancelable context wrapping parentCtx.
	childBaseCtx, cancel := context.WithCancel(parentCtx)
	defer cancel()
	_, childSpan := tr.StartSpan(childBaseCtx, "raft.propose", WithSpanKind(SpanKindClient), WithAttr(StringAttr("shard", "s1")))
	childSC := childSpan.SpanContext()
	if childSC.TraceID != remoteSC.TraceID {
		t.Fatalf("child TraceID = %s, want %s", childSC.TraceID, remoteSC.TraceID)
	}
	if childSC.SpanID == parentSC.SpanID {
		t.Fatalf("child SpanID must differ from parent SpanID")
	}

	childSpan.SetStatus(StatusOK, "")
	childSpan.End()
	// Double End must be a no-op.
	childSpan.End()
	if childSpan.IsRecording() {
		t.Fatal("childSpan still recording after End")
	}

	parentSpan.RecordError(errors.New("timeout"))
	parentSpan.End()

	if err := tr.Flush(context.Background()); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	spans := exp.snapshot()
	if len(spans) != 2 {
		t.Fatalf("exported %d spans, want 2", len(spans))
	}

	// child ended first, parent ended second.
	gotChild, gotParent := spans[0], spans[1]
	if gotChild.Name != "raft.propose" || gotParent.Name != "gateway.handle" {
		t.Fatalf("unexpected span order: %q, %q", gotChild.Name, gotParent.Name)
	}
	if gotChild.ParentSpanID != parentSC.SpanID {
		t.Fatalf("child ParentSpanID = %s, want %s", gotChild.ParentSpanID, parentSC.SpanID)
	}
	if gotParent.ParentSpanID != remoteSC.SpanID {
		t.Fatalf("parent ParentSpanID = %s, want %s", gotParent.ParentSpanID, remoteSC.SpanID)
	}
	if gotParent.StatusCode != StatusError || gotParent.StatusMessage != "timeout" {
		t.Fatalf("parent status = (%d, %q), want (ERROR, timeout)", gotParent.StatusCode, gotParent.StatusMessage)
	}
	if gotChild.EndTimeUnixNano <= gotChild.StartTimeUnixNano {
		t.Fatalf("child timestamps invalid: start=%d end=%d", gotChild.StartTimeUnixNano, gotChild.EndTimeUnixNano)
	}
}

func TestInlineAttributesAndOverflow(t *testing.T) {
	exp := &memoryExporter{}
	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       AlwaysSample(),
		FlushInterval: time.Hour,
	})
	defer func() { _ = tr.Shutdown(context.Background()) }()

	_, sp := tr.StartSpan(context.Background(), "attr.test")
	sp.SetAttr(StringAttr("k0", "v0"))
	sp.SetAttr(Int64Attr("k1", -42))
	sp.SetAttr(Uint64Attr("k2", 99))
	sp.SetAttr(Float64Attr("k3", 3.25))
	sp.SetAttr(BoolAttr("k4", true))
	sp.SetAttr(StringAttr("k5", "v5"))
	sp.SetAttr(StringAttr("k6", "v6"))
	sp.SetAttr(StringAttr("k7", "v7"))
	// Overwrite existing key should not drop.
	sp.SetAttr(StringAttr("k0", "v0_updated"))
	// Exceeding MaxInlineAttrs (8) drops and increments DroppedAttrs.
	sp.SetAttr(StringAttr("k8", "overflow1"))
	sp.SetAttr(StringAttr("k9", "overflow2"))
	sp.End()

	if err := tr.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	spans := exp.snapshot()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	got := spans[0]
	if got.AttrCount != MaxInlineAttrs {
		t.Fatalf("AttrCount = %d, want %d", got.AttrCount, MaxInlineAttrs)
	}
	if got.DroppedAttrs != 2 {
		t.Fatalf("DroppedAttrs = %d, want 2", got.DroppedAttrs)
	}
	if got.Attrs[0].StringValue() != "v0_updated" {
		t.Fatalf("k0 = %q, want v0_updated", got.Attrs[0].StringValue())
	}
}

func TestSamplerConsistencyAndEdges(t *testing.T) {
	// Edge rates.
	if RatioSample(0).ShouldSample(SamplingParams{TraceID: TraceID{1}}) != DecisionDrop {
		t.Fatal("RatioSample(0) should drop")
	}
	if RatioSample(-0.5).ShouldSample(SamplingParams{TraceID: TraceID{1}}) != DecisionDrop {
		t.Fatal("RatioSample(-0.5) should drop")
	}
	if RatioSample(math.NaN()).ShouldSample(SamplingParams{TraceID: TraceID{1}}) != DecisionDrop {
		t.Fatal("RatioSample(NaN) should drop")
	}
	if RatioSample(1.0).ShouldSample(SamplingParams{TraceID: TraceID{1}}) != DecisionRecordAndSample {
		t.Fatal("RatioSample(1.0) should sample")
	}
	if RatioSample(2.5).ShouldSample(SamplingParams{TraceID: TraceID{1}}) != DecisionRecordAndSample {
		t.Fatal("RatioSample(2.5) should sample")
	}

	// Trace-wide determinism and statistical rate accuracy.
	sampler := RatioSample(0.25)
	const total = 10000
	sampled := 0
	for i := 1; i <= total; i++ {
		var tid TraceID
		tid[0] = byte(i >> 24)
		tid[1] = byte(i >> 16)
		tid[2] = byte(i >> 8)
		tid[3] = byte(i)
		tid[15] = byte(i*31 + 7)
		d1 := sampler.ShouldSample(SamplingParams{TraceID: tid, Name: "opA"})
		d2 := sampler.ShouldSample(SamplingParams{TraceID: tid, Name: "opB"})
		if d1 != d2 {
			t.Fatalf("RatioSample not deterministic for TraceID %s", tid)
		}
		if d1 == DecisionRecordAndSample {
			sampled++
		}
	}
	ratio := float64(sampled) / float64(total)
	if ratio < 0.21 || ratio > 0.29 {
		t.Fatalf("RatioSample(0.25) sampled %d/%d (%.4f), outside [0.21, 0.29]", sampled, total, ratio)
	}
}

func TestBoundedQueueNonBlockingOverflow(t *testing.T) {
	blockCh := make(chan struct{})
	exp := &memoryExporter{blockCh: blockCh}

	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       AlwaysSample(),
		QueueCapacity: 16,
		MaxBatchSize:  8,
		FlushInterval: 10 * time.Millisecond,
	})

	// Push far more spans than QueueCapacity while exporter is blocked.
	// Producers must never block.
	start := time.Now()
	const produced = 200
	for i := 0; i < produced; i++ {
		_, sp := tr.StartSpan(context.Background(), "overflow.op")
		sp.End()
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("producing %d spans blocked for %v", produced, elapsed)
	}

	dropped := tr.DroppedSpans()
	if dropped == 0 {
		t.Fatalf("expected DroppedSpans > 0 on full bounded ring, got 0")
	}

	// Unblock exporter and cleanly shut down.
	close(blockCh)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tr.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if !exp.shutdown.Load() {
		t.Fatal("exporter Shutdown was not called")
	}
	if gotTotal := tr.ExportedSpans() + tr.DroppedSpans(); gotTotal != produced {
		t.Fatalf("exported(%d) + dropped(%d) = %d, want %d", tr.ExportedSpans(), tr.DroppedSpans(), gotTotal, produced)
	}
}

func TestConcurrentStartEndFlushShutdownRace(t *testing.T) {
	exp := &memoryExporter{}
	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       AlwaysSample(),
		QueueCapacity: 256,
		MaxBatchSize:  32,
		FlushInterval: 5 * time.Millisecond,
	})

	const workers = 8
	const perWorker = 200
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				ctx, sp := tr.StartSpan(context.Background(), "parent.work", WithAttr(Int64Attr("worker", int64(id))))
				_, child := tr.StartSpan(ctx, "child.work")
				child.SetAttr(Int64Attr("iter", int64(i)))
				child.End()
				sp.End()
				if i%50 == 0 {
					_ = tr.Flush(context.Background())
				}
			}
		}(w)
	}
	wg.Wait()

	if err := tr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	// Idempotent second Shutdown.
	if err := tr.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}

	const totalSpans = workers * perWorker * 2
	if got := tr.ExportedSpans() + tr.DroppedSpans(); got != totalSpans {
		t.Fatalf("exported(%d) + dropped(%d) = %d, want %d", tr.ExportedSpans(), tr.DroppedSpans(), got, totalSpans)
	}
}

func TestFlushCanceledContextPreservesQueuedSpans(t *testing.T) {
	exp := &memoryExporter{}
	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       AlwaysSample(),
		FlushInterval: time.Hour,
	})
	defer func() { _ = tr.Shutdown(context.Background()) }()

	const n = 5
	for i := 0; i < n; i++ {
		_, sp := tr.StartSpan(context.Background(), "queued.op")
		sp.End()
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 20; i++ {
		if err := tr.Flush(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Flush(canceledCtx) = %v, want context.Canceled", err)
		}
	}

	// Queued spans must still be intact and exportable on a subsequent Flush.
	if err := tr.Flush(context.Background()); err != nil {
		t.Fatalf("Flush(Background) failed: %v", err)
	}
	if got := len(exp.snapshot()); got != n {
		t.Fatalf("exported %d spans after canceled Flush, want %d", got, n)
	}
}

func TestShutdownCanceledContextWhileExporterBlockedExitsWorker(t *testing.T) {
	entered := make(chan struct{}, 1)
	blockCh := make(chan struct{})
	exp := &blockingExporter{
		entered: entered,
		blockCh: blockCh,
	}

	tr := NewTracer(TracerConfig{
		Exporter:      exp,
		Sampler:       AlwaysSample(),
		QueueCapacity: 16,
		MaxBatchSize:  1,
		FlushInterval: time.Hour,
		ExportTimeout: 10 * time.Second,
	})

	// Enqueue 1 span (= MaxBatchSize) to trigger immediate background export and block.
	_, sp := tr.StartSpan(context.Background(), "blocked.op")
	sp.End()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for worker to enter ExportSpans")
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tr.Shutdown(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown(canceledCtx) = %v, want context.Canceled", err)
	}

	// Worker must cancel its in-flight background export, shut down the exporter,
	// and close doneCh promptly without leaking the worker goroutine.
	select {
	case <-tr.doneCh:
	case <-time.After(time.Second):
		close(blockCh)
		t.Fatal("workerLoop leaked and did not exit after Shutdown(canceledCtx)")
	}
	if !exp.shutdown.Load() {
		t.Fatal("exporter Shutdown was not called on worker exit")
	}
}

type blockingExporter struct {
	entered  chan struct{}
	blockCh  chan struct{}
	shutdown atomic.Bool
}

func (b *blockingExporter) ExportSpans(ctx context.Context, _ []SpanData) error {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	select {
	case <-b.blockCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *blockingExporter) Shutdown(context.Context) error {
	b.shutdown.Store(true)
	return nil
}

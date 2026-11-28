package tracing

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxBatchSize is the default maximum number of spans per export batch.
	DefaultMaxBatchSize = 512

	// DefaultFlushInterval is the default periodic flush interval for queued spans.
	DefaultFlushInterval = 2 * time.Second

	// DefaultExportTimeout is the default per-batch export timeout.
	DefaultExportTimeout = 5 * time.Second
)

// SpanExporter receives batches of completed spans for downstream delivery.
type SpanExporter interface {
	ExportSpans(ctx context.Context, spans []SpanData) error
	Shutdown(ctx context.Context) error
}

// TracerConfig configures a Tracer instance.
type TracerConfig struct {
	Exporter      SpanExporter
	Sampler       Sampler
	QueueCapacity int
	MaxBatchSize  int
	FlushInterval time.Duration
	ExportTimeout time.Duration
	Clock         func() time.Time
}

type flushReq struct {
	ctx  context.Context
	done chan error
}

type idGen struct {
	pcg rand.PCG
}

// Tracer creates, samples, batches, and asynchronously exports spans.
// A nil *Tracer is valid and acts as a zero-allocation no-op tracer.
type Tracer struct {
	exporter      SpanExporter
	sampler       Sampler
	neverSample   bool
	ring          *spanRing
	maxBatchSize  int
	flushInterval time.Duration
	exportTimeout time.Duration
	clock         func() time.Time

	recordPool sync.Pool
	idPool     sync.Pool
	seedSeq    atomic.Uint64

	stopped       atomic.Bool
	exportedSpans atomic.Uint64
	exportErrors  atomic.Uint64

	notifyCh     chan struct{}
	flushCh      chan flushReq
	shutdownCh   chan flushReq
	doneCh       chan struct{}
	workerCtx    context.Context
	workerCancel context.CancelFunc
	shutdownOnce sync.Once
	shutdownErr  error
}

// NewTracer creates and starts a new Tracer with a bounded lock-free ring buffer
// and a single background batch-export worker.
func NewTracer(cfg TracerConfig) *Tracer {
	sampler := cfg.Sampler
	if sampler == nil {
		sampler = ParentBasedSampler(AlwaysSample())
	}
	queueCap := cfg.QueueCapacity
	if queueCap <= 0 {
		queueCap = DefaultQueueCapacity
	}
	maxBatch := cfg.MaxBatchSize
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchSize
	}
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = DefaultFlushInterval
	}
	exportTimeout := cfg.ExportTimeout
	if exportTimeout <= 0 {
		exportTimeout = DefaultExportTimeout
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	workerCtx, workerCancel := context.WithCancel(context.Background())
	t := &Tracer{
		exporter:      cfg.Exporter,
		sampler:       sampler,
		neverSample:   isNeverSampler(sampler),
		ring:          newSpanRing(queueCap),
		maxBatchSize:  maxBatch,
		flushInterval: flushInterval,
		exportTimeout: exportTimeout,
		clock:         clock,
		notifyCh:      make(chan struct{}, 1),
		flushCh:       make(chan flushReq),
		shutdownCh:    make(chan flushReq, 1),
		doneCh:        make(chan struct{}),
		workerCtx:     workerCtx,
		workerCancel:  workerCancel,
	}
	if t.maxBatchSize > t.ring.Cap() {
		t.maxBatchSize = t.ring.Cap()
	}

	t.recordPool.New = func() any {
		return &spanRecord{}
	}
	t.idPool.New = func() any {
		return t.newIDGen()
	}

	go t.workerLoop()
	return t
}

func (t *Tracer) newIDGen() *idGen {
	var seed [16]byte
	if _, err := crand.Read(seed[:]); err != nil {
		now := uint64(time.Now().UnixNano())
		seq := t.seedSeq.Add(1)
		binary.LittleEndian.PutUint64(seed[0:8], now^0x9e3779b97f4a7c15)
		binary.LittleEndian.PutUint64(seed[8:16], seq*0xbf58476d1ce4e5b9)
	}
	s1 := binary.LittleEndian.Uint64(seed[0:8])
	s2 := binary.LittleEndian.Uint64(seed[8:16])
	return &idGen{pcg: *rand.NewPCG(s1, s2)}
}

func (t *Tracer) newTraceID() TraceID {
	g := t.idPool.Get().(*idGen)
	hi := g.pcg.Uint64()
	lo := g.pcg.Uint64()
	t.idPool.Put(g)

	var id TraceID
	binary.BigEndian.PutUint64(id[0:8], hi)
	binary.BigEndian.PutUint64(id[8:16], lo)
	if (hi | lo) == 0 {
		id[15] = 1
	}
	return id
}

func (t *Tracer) newSpanID() SpanID {
	g := t.idPool.Get().(*idGen)
	v := g.pcg.Uint64()
	t.idPool.Put(g)

	if v == 0 {
		v = 1
	}
	var id SpanID
	binary.BigEndian.PutUint64(id[:], v)
	return id
}

func (t *Tracer) nowUnixNano() int64 {
	return t.clock().UnixNano()
}

// StartSpan starts a new span, propagating any parent SpanContext from ctx.
// When t is nil, stopped, or the sampling decision is DecisionDrop, StartSpan
// returns ctx unchanged and a zero-value no-op Span with zero heap allocations.
func (t *Tracer) StartSpan(ctx context.Context, name string, opts ...SpanOption) (context.Context, Span) {
	if t == nil || t.neverSample || t.stopped.Load() {
		return ctx, Span{}
	}

	parent, hasParent := SpanContextFromContext(ctx)

	kind := SpanKindInternal
	for i := range opts {
		if opts[i].hasKind && opts[i].kind != SpanKindUnspecified {
			kind = opts[i].kind
		}
	}

	var traceID TraceID
	if hasParent {
		traceID = parent.TraceID
	} else {
		traceID = t.newTraceID()
	}

	decision := t.sampler.ShouldSample(SamplingParams{
		ParentContext: parent,
		TraceID:       traceID,
		Name:          name,
		Kind:          kind,
	})
	if decision != DecisionRecordAndSample {
		return ctx, Span{}
	}

	rec := t.recordPool.Get().(*spanRecord)
	rec.data.Name = name
	rec.data.Context = SpanContext{
		TraceID: traceID,
		SpanID:  t.newSpanID(),
		Flags:   FlagSampled,
	}
	if hasParent {
		rec.data.ParentSpanID = parent.SpanID
	}
	rec.data.Kind = kind

	var startNano int64
	hasStart := false
	for i := range opts {
		if opts[i].hasStart {
			startNano = opts[i].startNano
			hasStart = true
		}
		if opts[i].hasAttr {
			rec.setAttr(opts[i].attr)
		}
	}
	if !hasStart {
		startNano = t.nowUnixNano()
	}
	rec.data.StartTimeUnixNano = startNano
	rec.tracer = t
	gen := rec.gen.Add(1)

	childCtx := ContextWithSpanContext(ctx, rec.data.Context)
	return childCtx, Span{rec: rec, gen: gen}
}

func (t *Tracer) enqueueSpan(data SpanData) {
	if !t.ring.TryEnqueue(data) {
		return
	}
	if t.ring.Len() >= t.maxBatchSize {
		select {
		case t.notifyCh <- struct{}{}:
		default:
		}
	}
}

// DroppedSpans returns the number of finished spans dropped because the bounded
// ring buffer was full.
func (t *Tracer) DroppedSpans() uint64 {
	if t == nil {
		return 0
	}
	return t.ring.Dropped()
}

// ExportedSpans returns the number of spans successfully handed off to the exporter.
func (t *Tracer) ExportedSpans() uint64 {
	if t == nil {
		return 0
	}
	return t.exportedSpans.Load()
}

// ExportErrors returns the number of batch export calls that returned an error.
func (t *Tracer) ExportErrors() uint64 {
	if t == nil {
		return 0
	}
	return t.exportErrors.Load()
}

// QueueCap returns the capacity of the tracer's bounded span ring buffer.
func (t *Tracer) QueueCap() int {
	if t == nil {
		return 0
	}
	return t.ring.Cap()
}

// Flush synchronously drains and exports all currently queued spans, respecting ctx.
func (t *Tracer) Flush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	req := flushReq{ctx: ctx, done: make(chan error, 1)}
	select {
	case t.flushCh <- req:
	case <-t.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops accepting new spans, flushes all queued spans, shuts down the
// configured exporter, and waits for the background worker to exit.
func (t *Tracer) Shutdown(ctx context.Context) error {
	if t == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	t.shutdownOnce.Do(func() {
		t.stopped.Store(true)
		req := flushReq{ctx: ctx, done: make(chan error, 1)}
		// shutdownCh has capacity 1 and shutdownOnce guarantees at most one send,
		// so the worker is always signaled to exit even if ctx is already canceled.
		t.shutdownCh <- req
		select {
		case t.shutdownErr = <-req.done:
		case <-ctx.Done():
			t.workerCancel()
			t.shutdownErr = ctx.Err()
		}
	})
	return t.shutdownErr
}

func (t *Tracer) workerLoop() {
	defer close(t.doneCh)
	defer t.workerCancel()

	ticker := time.NewTicker(t.flushInterval)
	defer ticker.Stop()

	batch := make([]SpanData, 0, t.maxBatchSize)

	for {
		// Prioritize shutdown so a queued shutdown is never starved by ticker/notify.
		select {
		case req := <-t.shutdownCh:
			t.handleShutdown(req, batch)
			return
		default:
		}

		select {
		case <-ticker.C:
			batch = t.drainAndExport(t.workerCtx, batch, true)
		case <-t.notifyCh:
			batch = t.drainAndExport(t.workerCtx, batch, true)
		case req := <-t.flushCh:
			var err error
			batch, err = t.drainAllAndExport(req.ctx, batch)
			req.done <- err
		case req := <-t.shutdownCh:
			t.handleShutdown(req, batch)
			return
		}
	}
}

func (t *Tracer) handleShutdown(req flushReq, batch []SpanData) {
	var exportErr error
	_, exportErr = t.drainAllAndExport(req.ctx, batch)
	var shutErr error
	if t.exporter != nil {
		shutErr = t.exporter.Shutdown(req.ctx)
	}
	if exportErr != nil {
		req.done <- exportErr
	} else {
		req.done <- shutErr
	}
}

func (t *Tracer) drainAndExport(parentCtx context.Context, batch []SpanData, useTimeout bool) []SpanData {
	maxBatches := (t.ring.Cap() + t.maxBatchSize - 1) / t.maxBatchSize
	if maxBatches < 1 {
		maxBatches = 1
	}
	for i := 0; i < maxBatches; i++ {
		if t.stopped.Load() || parentCtx.Err() != nil {
			break
		}
		batch = t.ring.DrainInto(batch[:0], t.maxBatchSize)
		if len(batch) == 0 {
			break
		}
		_ = t.exportBatch(parentCtx, batch, useTimeout)
		if len(batch) < t.maxBatchSize {
			break
		}
	}
	return batch
}

func (t *Tracer) drainAllAndExport(ctx context.Context, batch []SpanData) ([]SpanData, error) {
	if err := ctx.Err(); err != nil {
		return batch, err
	}
	// Cap total drained spans to ring capacity so continuous concurrent producers
	// cannot starve Flush/Shutdown indefinitely.
	remaining := t.ring.Cap()
	var firstErr error
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			break
		}
		limit := t.maxBatchSize
		if limit > remaining {
			limit = remaining
		}
		batch = t.ring.DrainInto(batch[:0], limit)
		if len(batch) == 0 {
			break
		}
		remaining -= len(batch)
		if err := t.exportBatch(ctx, batch, false); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return batch, firstErr
}

func (t *Tracer) exportBatch(parentCtx context.Context, batch []SpanData, useTimeout bool) error {
	if t.exporter == nil || len(batch) == 0 {
		return nil
	}
	ctx := parentCtx
	var cancel context.CancelFunc
	if useTimeout {
		ctx, cancel = context.WithTimeout(parentCtx, t.exportTimeout)
		defer cancel()
	}
	if err := t.exporter.ExportSpans(ctx, batch); err != nil {
		t.exportErrors.Add(1)
		return err
	}
	t.exportedSpans.Add(uint64(len(batch)))
	return nil
}

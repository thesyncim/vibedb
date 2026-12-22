package query

import (
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// A filePool is an [Exec]'s parked batched-execution goroutines and the
// channels they hand work across: one scanner, one worker per configured
// parallel worker, and the four channels between them. It is built on the first
// batched durable execution and reused by every later one.
//
// It exists for the reason scanPool does, and is built the same way. A batched
// execution used to mint five channels and start its scanner, its workers, and
// a partial-channel closer with `go` on every call. A channel is one or two
// allocations; `go f(a, b)` boxes its arguments into a fresh closure, so a
// goroutine start is one more; and the start itself allocates a whole g
// whenever neither the running processor's free list nor the scheduler's can
// supply one, which happens the more often the shorter the scan, because a fast
// scan cycles goroutines faster than the free lists refill. That scaffolding was
// the entire residual allocation of a warm durable execution: fixed per
// execution rather than per batch or per document. The measured allocation
// record lives in docs/performance.md.
//
// # Reusing channels means draining them
//
// A channel that outlives the execution that used it is only safe if it is
// empty when that execution ends, and empty for a reason rather than by
// observation: a leftover credit lets the next execution's scanner run further
// ahead of its consumer than the batch ring has slots for, and a leftover
// partial is consumed by the next execution as if it were its own batch. Either
// one returns a wrong answer silently. The argument that they are empty is:
//
//   - credits and jobs are written only by the scanner, once per published
//     batch, in that order and with no intervening branch that could publish one
//     without the other. So after the scan there are exactly out.batches credits
//     taken and out.batches batches queued.
//   - partials is written only by the workers, exactly once per batch they take
//     from jobs. Every queued batch is taken, because every worker keeps taking
//     until it sees the end-of-stream sentinel.
//   - the consumer receives exactly one partial and releases exactly one credit
//     per sequence, and it does not stop until nextSequence has reached
//     out.batches — the count the scanner reports, not a guess. So every partial
//     is received and every credit released.
//   - jobs also carries one sentinel per woken worker at the end, and each
//     worker takes exactly one and parks, so those balance too.
//   - scanDone carries exactly one value and the driver receives it.
//
// That covers the abort paths as well, which is the point of deriving it this
// way rather than from the happy path: an execution that stops early — a
// document that fails to index, a spill that fails to write — stops the scanner
// from publishing *more* batches, and never from balancing the ones it already
// published. Cancellation is a flag rather than a closed channel for exactly
// this reason: a closed channel cannot be reopened, and a cancellation that
// abandoned a queued batch would leave the imbalance this argument rules out.
//
// drained re-checks the conclusion after every execution rather than trusting
// it, because the failure it guards is silent.
type filePool struct {
	// job is the execution the woken goroutines serve. It lives here rather
	// than in the arguments of a `go` statement because those arguments are
	// what allocates, and it is cleared when the execution ends because a
	// parked goroutine holding a pointer into the Exec would keep the Exec —
	// and through it the snapshot and the compiled plan — alive forever, and
	// would defeat the cleanup that retires an abandoned pool.
	job fileJob

	jobs     chan fileBatch
	partials chan filePartial
	credits  chan struct{} // docCredits or spanCredits
	scanDone chan fileScanResult

	docCredits, spanCredits chan struct{}

	wake     []chan struct{}
	scanWake chan struct{}

	// done counts the workers this execution woke that have not yet parked.
	done sync.WaitGroup
	// scan is the scanner goroutine's working state.
	scan fileScan
	// dropped is the consumer's drop frontier: every part whose key is below it has
	// been consumed and had its rows released, by a spill or by an unordered
	// LIMIT's trim. Workers read it between batches to decide whether their row
	// arena can be rewound; see fileArena.rewindable. It is published by the
	// consumer after the drop, so the atomic's release/acquire pair is what
	// orders the release of the references before the storage is reused.
	dropped atomic.Uint64
	// stopped asks the scanner to stop publishing. It replaces the closed
	// channel the previous design broadcast on, which no reused pool could
	// offer twice. Nothing depends on the scanner noticing promptly: the
	// consumer drains until the scanner reports how many batches it published,
	// so a scanner that misses the flag for a few rows costs work, never
	// correctness or a deadlock.
	stopped atomic.Bool
}

// A fileJob is one batched execution's inputs, shared by the pool's goroutines.
// Every field is read-only to them except segments, whose element at index i is
// written only by worker i.
type fileJob struct {
	p         *plan
	snapshot  *durable.Snapshot
	overlay   FileOverlay
	masks     []store.Mask
	scanRange *FileRangeSource
	skip      *durable.DataSkippingFilter
	// columns, unless nil, is the scan that workers run over spans of the
	// table, each with its own element of readers.
	columns    *tableaccess.Pushdown
	columnPlan *fileColumns
	readers    []*fileSpanReader
	fastSum    fastColumnSumPlan
	hasFastSum bool
	wholeSpan  bool // the table is one span
	// orderedLimit says that the first rows of the scan are the result.
	orderedLimit bool
	slots        []fileSlot
	spaces       []Workspace
	segments     []*store.Segment
	arenas       []fileArenaSet
	opts         normalizedFileOptions
	budget       *aggregateBudget
	cancel       *CancelFlag
	// active is how many workers this execution woke. The pool's goroutines are
	// a high-water mark, so the scanner must send exactly this many
	// end-of-stream sentinels — one per worker actually woken, not one per
	// worker that exists.
	active int
}

// poolFor returns this workspace's pool, sized for workers and with every
// goroutine it needs started. An inline execution uses only the scan state.
func (w *fileWorkspace) poolFor(workers int, inline, spans bool) *filePool {
	if w.pool == nil {
		w.pool = new(filePool)
		// An Exec is normally released, and Release stops the pool. This covers
		// the one that is not: without it an abandoned Exec would leak a
		// scanner and every worker for the life of the program. The cleanup
		// closes over the pool alone, never the workspace, or it would keep
		// alive the very object whose table is meant to trigger it — which
		// is also why the pool drops its job when an execution ends.
		runtime.AddCleanup(w, (*filePool).stop, w.pool)
	}
	pool := w.pool
	if !inline {
		pool.size(workers, spans)
	}
	return pool
}

// size makes the pool ready to serve an execution of the given width.
//
// The three per-execution channels are rebuilt when the width changes rather
// than kept at a high-water capacity. The credit window is deliberately half
// the worker count (one for a single-worker execution): it still overlaps scan
// and reduction, while keeping the retained raw-batch ring bounded. The ring
// is sized from that capacity, so keeping a wider execution's credit channel
// would let a narrower one run farther ahead than its ring and would spend
// memory beyond the batch budget. A width change is rare; a wrong answer is
// not recoverable.
//
// Workers that read their own spans hold no batch storage, and nothing but the
// consumer's order limits them, so their window is two spans each. Each kind
// of execution keeps its credit channel, so that an Exec can alternate.
func (pool *filePool) size(workers int, spans bool) {
	credits, window := max(1, workers/2), &pool.docCredits
	if spans {
		credits, window = 2*workers, &pool.spanCredits
	}
	if cap(pool.jobs) != workers {
		pool.jobs = make(chan fileBatch, workers)
		pool.partials = make(chan filePartial, workers)
	}
	if cap(*window) != credits {
		*window = make(chan struct{}, credits)
	}
	pool.credits = *window
	if pool.scanDone == nil {
		pool.scanDone = make(chan fileScanResult, 1)
	}
	if pool.scanWake == nil {
		// Buffered by one so the driver never blocks behind the scanner's
		// scheduling latency, which would serialize the very overlap it is
		// starting the scanner for.
		pool.scanWake = make(chan struct{}, 1)
		go pool.serveScan(pool.scanWake)
	}
	for i := len(pool.wake); i < workers; i++ {
		wake := make(chan struct{}, 1)
		pool.wake = append(pool.wake, wake)
		go pool.serveWork(i, wake)
	}
}

// stopPool retires the workspace's parked goroutines, if it has any, without
// dropping the storage the rest of release does. It is for a one-shot execution,
// whose Result outlives the Exec but never points at the pool.
func (w *fileWorkspace) stopPool() {
	if w.pool != nil {
		w.pool.stop()
		w.pool = nil
	}
}

// stop retires every parked goroutine. It is idempotent, because an Exec may be
// released more than once and the cleanup may still be pending when it is.
func (pool *filePool) stop() {
	for _, wake := range pool.wake {
		close(wake)
	}
	pool.wake = nil
	if pool.scanWake != nil {
		close(pool.scanWake)
		pool.scanWake = nil
	}
}

// start wakes exactly the goroutines the pool's job needs.
func (pool *filePool) start() {
	active := pool.job.active
	pool.done.Add(active)
	for i := range active {
		pool.wake[i] <- struct{}{}
	}
	pool.scanWake <- struct{}{}
}

// finish parks the pool after an execution and reports whether the channels
// came back empty. It must be called only once the driver has received the
// scanner's result and consumed every sequence it reported, which is the state
// in which the balance argument on filePool says all four channels are empty.
//
// The check is not an assertion about this package's present shape; it is the
// one place a future change that unbalances the protocol can be caught at all.
// Everything it would otherwise corrupt is a query result that still looks
// well-formed.
func (pool *filePool) finish() bool {
	pool.done.Wait()
	// Dropping the job before anything else is what lets a Workspace nobody
	// released still be collected: the parked goroutines must hold no pointer
	// back into the Exec between executions.
	pool.job = fileJob{}
	drained := len(pool.jobs) == 0 && len(pool.partials) == 0 &&
		len(pool.credits) == 0 && len(pool.scanDone) == 0
	if !drained {
		// Leave the channels empty even so. Reporting the fault and continuing
		// with poisoned channels would turn one wrong answer into every
		// subsequent one.
		pool.drain()
	}
	return drained
}

// drain empties every channel without blocking. It runs only after finish has
// found the protocol unbalanced, when by construction no goroutine is still
// sending.
func (pool *filePool) drain() {
	for {
		select {
		case <-pool.jobs:
		case <-pool.partials:
		case <-pool.credits:
		case <-pool.scanDone:
		default:
			return
		}
	}
}

// serveWork is one parked worker's whole life: wait to be woken, reduce batches
// until the scanner says there are no more, report itself parked. It exits when
// stop closes its channel.
func (pool *filePool) serveWork(at int, wake chan struct{}) {
	for range wake {
		pool.work(at)
		pool.done.Done()
	}
}

// work is one worker's share of one execution. Its locals — the plan, the scan
// workspace, the scan Segment — are dropped when it returns, which is what keeps
// a parked worker from pinning the execution that woke it.
func (pool *filePool) work(at int) {
	job := &pool.job
	p, slots := job.p, job.slots
	w := &job.spaces[at]
	// The worker's scan Segment is minted on the execution that first needs
	// this worker number and reset by every batch after, so a warm Exec
	// allocates none at all.
	if job.segments[at] == nil {
		job.segments[at] = &store.Segment{}
	}
	docs := job.segments[at]
	arenas := &job.arenas[at]
	for {
		batch := <-pool.jobs
		// The end-of-stream sentinel. The scanner sends exactly one per woken
		// worker and each worker takes exactly one, which is what keeps jobs
		// balanced without a close the next execution could not undo.
		if batch.docs == nil && batch.span == nil {
			return
		}
		if err := cancellationError(job.cancel); err != nil {
			pool.stopped.Store(true)
			pool.partials <- filePartial{seq: batch.seq, err: err}
			continue
		}
		if batch.span != nil {
			part := pool.readSpan(at, batch, nil)
			if part.err != nil {
				pool.stopped.Store(true)
			}
			pool.partials <- part
			continue
		}
		// This batch packs into a generation the consumer has finished with if
		// there is one, and into a new one otherwise. The choice is made here,
		// on the owning goroutine and between batches, because no other
		// goroutine may touch a worker's storage.
		part := p.makeFilePartial(
			batch, w, docs, slots,
			arenas.begin(batch.seq<<spanPartBits, pool.dropped.Load()),
			job.budget, filePartialDetached,
		)
		if part.err != nil {
			pool.stopped.Store(true)
		}
		pool.partials <- part
	}
}

// serveScan is the parked scanner's whole life.
func (pool *filePool) serveScan(wake chan struct{}) {
	sink := pool.publish // one func value serves every scan
	for range wake {
		pool.runScan(sink)
	}
}

// fileScan is the scanner's state. The readers keep their buffers between
// executions and nothing else.
type fileScan struct {
	file  *tableaccess.DurableReader
	merge tableaccess.MergeReader
	spans durable.SpanCursor
	key   []byte // where the next span begins
	lower []byte
	seq   uint64
	out   fileScanResult
}

// scanContext tells a reader when the execution was canceled or needs no more
// rows.
type scanContext filePool

func (c *scanContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *scanContext) Done() <-chan struct{}       { return nil }
func (c *scanContext) Value(any) any               { return nil }

func (c *scanContext) Err() error {
	if err := cancellationError(c.job.cancel); err != nil {
		c.stopped.Store(true)
		return err
	}
	if c.stopped.Load() {
		return errFileExecutionStopped
	}
	return nil
}

// runScan reads the snapshot into batches, publishes each under one credit, and
// reports what it did.
//
// The buffers of the batch being filled belong to the reader, and its slot is
// empty meanwhile: publish trades them for those of the next slot.
func (pool *filePool) runScan(sink tableaccess.Sink) {
	st := &pool.scan
	st.seq = 0
	if pool.job.columns != nil {
		pool.scanSpans(nil)
	} else {
		st.reader().Buffer().Take(pool.slotDocs())
		pool.scanRows(sink)
		st.file.Buffer().Take(pool.slotDocs())
	}
	// One end-of-stream sentinel per worker this execution woke. It replaces
	// closing the jobs channel, which a reused channel cannot offer twice, and
	// it balances exactly: the scanner sends job.active of them and each woken
	// worker takes one and parks.
	for range pool.job.active {
		pool.jobs <- fileBatch{}
	}
	pool.scanDone <- st.out
}

func (st *fileScan) reader() *tableaccess.DurableReader {
	if st.file == nil {
		st.file = tableaccess.NewDurableReader(nil)
	}
	return st.file
}

// next numbers batch b and counts it.
func (st *fileScan) next(b *tableaccess.RowBatch) fileBatch {
	batch := fileBatch{seq: st.seq, base: st.out.rows, bytes: int64(b.Bytes())}
	st.out.rows += uint64(b.Len())
	st.out.batches++
	st.out.peakRows = max(st.out.peakRows, b.Len())
	st.out.peakBytes = max(st.out.peakBytes, batch.bytes)
	return batch
}

// scanRows reads the job's rows into sink and leaves the outcome in scan.out.
func (pool *filePool) scanRows(sink tableaccess.Sink) {
	job, st := &pool.job, &pool.scan
	st.seq, st.out = 0, fileScanResult{}
	st.reader().Reset(job.snapshot)
	st.file.Narrow = tableaccess.Narrow{Masks: job.masks, Skip: job.skip}
	maxBytes := int(min(job.opts.batchBytes, math.MaxInt))
	st.file.MaxBytes = maxBytes

	var staged tableaccess.Staged
	if job.overlay != nil {
		staged = job.overlay
	}
	span := pool.span()
	if r := job.scanRange; r != nil {
		if r.keep.filter != nil {
			// It hides rows and stores none, so the span's order stays.
			staged = &r.keep
		}
	}
	var reader tableaccess.Reader = st.file
	if staged != nil {
		st.merge.Reset(reader, staged)
		st.merge.MaxBytes = maxBytes
		reader = &st.merge
	}
	ctx := (*scanContext)(pool)
	err := reader.Scan(ctx, span, nil, job.opts.batchRows, sink)
	if err == nil {
		err = cancellationError(job.cancel)
	}
	st.out.err = err

	st.file.Reset(nil)
	st.file.Narrow = tableaccess.Narrow{}
	st.merge.Reset(nil, nil)
}

// span is the job's key range.
func (pool *filePool) span() (span tableaccess.Span) {
	r := pool.job.scanRange
	if r == nil {
		return span
	}
	if len(r.lower) != 0 {
		span.Lower = r.lower
	}
	if len(r.upper) != 0 {
		span.Upper = r.upper
	}
	if r.lowerExclusive {
		// The next key after r.lower.
		pool.scan.lower = append(append(pool.scan.lower[:0], r.lower...), 0)
		span.Lower = pool.scan.lower
	}
	return span
}

// slotDocs is the batch storage of the sequence being filled. See fileSlot for
// why no one else can be using it.
func (pool *filePool) slotDocs() *tableaccess.RowBatch {
	slots := pool.job.slots
	return &slots[pool.scan.seq%uint64(len(slots))].docs
}

// publish hands one batch to the workers.
func (pool *filePool) publish(b *tableaccess.RowBatch) error {
	if err := (*scanContext)(pool).Err(); err != nil {
		return err
	}
	st := &pool.scan
	batch := st.next(b)
	batch.docs = pool.slotDocs()
	b.Take(batch.docs)
	// The credit and the batch are taken and sent with nothing between them that
	// can fail. That is what makes the two counts equal at the end of the scan,
	// which is what makes reusing both channels safe; see filePool. Both sends
	// can block — on the consumer's progress and on the workers' — and neither
	// can block forever, because the consumer drains until the scanner tells it
	// how many batches there were, and the scanner has not told it yet.
	pool.credits <- struct{}{}
	pool.jobs <- batch
	st.seq++
	b.Take(pool.slotDocs())
	return nil
}

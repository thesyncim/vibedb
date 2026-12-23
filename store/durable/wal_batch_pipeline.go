package durable

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	walPipeDefaultMaxBatch   = 512
	walPipeDefaultMaxDelay   = 150 * time.Microsecond
	walPipeDefaultInitialBuf = 256 << 10
)

var (
	// ErrWALPipelineClosed is returned when submitting to a closed pipeline.
	ErrWALPipelineClosed = errors.New("durable: wal batch pipeline closed")
	// ErrWALPipelineInvalid is returned on malformed pipeline or ticket inputs.
	ErrWALPipelineInvalid = errors.New("durable: wal batch pipeline invalid argument")
)

// WALBatchTicket is a caller-owned, reusable submission handle for
// WALBatchPipeline. Reusing tickets yields 0 B/op, 0 allocs/op on warm commits.
type WALBatchTicket struct {
	Kind    DeltaWALOpKind
	KeyID   uint64
	HasID   bool
	Key     []byte
	Val     []byte
	PrevVal []byte

	// Outputs populated once the containing VDW1 batch is durably synced.
	LSN      uint64
	BatchGen uint64
	Err      error

	done uint32 // guarded by WALBatchPipeline.mu
}

// Reset prepares ticket for reuse without allocating.
func (t *WALBatchTicket) Reset(kind DeltaWALOpKind, keyID uint64, hasID bool, key, val, prevVal []byte) {
	t.Kind = kind
	t.KeyID = keyID
	t.HasID = hasID
	t.Key = key
	t.Val = val
	t.PrevVal = prevVal
	t.LSN = 0
	t.BatchGen = 0
	t.Err = nil
	t.done = 0
}

// WALBatchPipelineOptions configures WALBatchPipeline.
type WALBatchPipelineOptions struct {
	// MaxBatchOps caps how many tickets one leader sweeps per fsync wave.
	MaxBatchOps int
	// AdaptiveMaxDelay bounds the adaptive coalescing pause when recent waves
	// observed concurrent contention (lastBatchSz >= 2). Solo writers never wait.
	AdaptiveMaxDelay time.Duration
	// InitialFrameBytes pre-sizes the reusable VDW1 frame buffer.
	InitialFrameBytes int
	// SyncFunc overrides (*os.File).Sync for custom barriers or fault injection.
	SyncFunc func(*os.File) error
	// OnBatchDurable runs once per durable VDW1 batch (after fsync, outside mu)
	// before waking waiting writers.
	OnBatchDurable func(batchGen uint64, tickets []*WALBatchTicket) error
	// OwnsFile controls whether Close closes the underlying *os.File.
	OwnsFile bool
}

// WALBatchPipelineStats reports point-in-time throughput and compression counters.
type WALBatchPipelineStats struct {
	CommittedOps  uint64
	EmittedOps    uint64
	DedupedOps    uint64
	XOREncodedOps uint64
	Syncs         uint64
	Batches       uint64
	RawBytes      uint64
	BytesWritten  uint64
	MaxBatchSeen  uint64
	DurableGen    uint64
	DurableLSN    uint64
}

// CompressionRatio returns RawBytes / BytesWritten, or 1.0 when empty.
func (s WALBatchPipelineStats) CompressionRatio() float64 {
	if s.BytesWritten == 0 {
		return 1.0
	}
	return float64(s.RawBytes) / float64(s.BytesWritten)
}

// WALBatchPipeline composes 2-phase leader-follower pipelined group commit
// (zero background goroutines) with the canonical inline VDW1 DeltaWALEncoder.
//
// Invariants:
//   - Zero goroutines are spawned: the first arriving writer acts as leader,
//     swaps queued tickets in O(1), encodes one Castagnoli CRC32C-framed VDW1
//     batch (inline dedup, ZigZag varint deltas, key-prefix elision, and XOR
//     update runs), writes, and fsyncs outside mu while generation G+1 queues
//     concurrently.
//   - Every byte appended to file is a valid standalone VDW1 frame recoverable
//     via RecoverWALBatchPipeline / RecoverStreamInto.
//   - Not safe to call Reset on a ticket while Submit is in flight.
type WALBatchPipeline struct {
	file             *os.File
	ownsFile         bool
	maxBatch         int
	adaptiveMaxDelay time.Duration
	syncFn           func(*os.File) error
	onBatchDurable   func(batchGen uint64, tickets []*WALBatchTicket) error

	mu          sync.Mutex
	doneCond    *sync.Cond
	pending     []*WALBatchTicket
	inFlight    []*WALBatchTicket
	opsBuf      []DeltaWALOp
	frameBuf    []byte
	encoder     *DeltaWALEncoder
	flushing    bool
	closed      bool
	poisonErr   error
	nextBatch   uint64
	nextLSN     uint64
	lastBatchSz int

	committedOps  atomic.Uint64
	emittedOps    atomic.Uint64
	dedupedOps    atomic.Uint64
	xorEncodedOps atomic.Uint64
	syncCount     atomic.Uint64
	batchCount    atomic.Uint64
	rawBytes      atomic.Uint64
	bytesWritten  atomic.Uint64
	maxBatchSeen  atomic.Uint64
	durableGen    atomic.Uint64
	durableLSN    atomic.Uint64
}

// NewWALBatchPipeline creates a synchronous, zero-goroutine pipelined VDW1
// group-commit writer appending to file.
func NewWALBatchPipeline(file *os.File, opts WALBatchPipelineOptions) (*WALBatchPipeline, error) {
	if file == nil {
		return nil, ErrWALPipelineInvalid
	}
	maxBatch := opts.MaxBatchOps
	if maxBatch <= 0 {
		maxBatch = walPipeDefaultMaxBatch
	}
	initBuf := opts.InitialFrameBytes
	if initBuf <= 0 {
		initBuf = walPipeDefaultInitialBuf
	}
	if initBuf > deltaWALMaxPayload {
		initBuf = deltaWALMaxPayload
	}
	delay := opts.AdaptiveMaxDelay
	if delay < 0 {
		delay = 0
	}
	syncFn := opts.SyncFunc
	if syncFn == nil {
		syncFn = func(f *os.File) error { return f.Sync() }
	}
	p := &WALBatchPipeline{
		file:             file,
		ownsFile:         opts.OwnsFile,
		maxBatch:         maxBatch,
		adaptiveMaxDelay: delay,
		syncFn:           syncFn,
		onBatchDurable:   opts.OnBatchDurable,
		pending:          make([]*WALBatchTicket, 0, maxBatch),
		inFlight:         make([]*WALBatchTicket, 0, maxBatch),
		opsBuf:           make([]DeltaWALOp, 0, maxBatch),
		frameBuf:         make([]byte, 0, initBuf),
		encoder:          NewDeltaWALEncoder(maxBatch),
	}
	p.doneCond = sync.NewCond(&p.mu)
	return p, nil
}

// Stats returns a point-in-time telemetry snapshot.
func (p *WALBatchPipeline) Stats() WALBatchPipelineStats {
	return WALBatchPipelineStats{
		CommittedOps:  p.committedOps.Load(),
		EmittedOps:    p.emittedOps.Load(),
		DedupedOps:    p.dedupedOps.Load(),
		XOREncodedOps: p.xorEncodedOps.Load(),
		Syncs:         p.syncCount.Load(),
		Batches:       p.batchCount.Load(),
		RawBytes:      p.rawBytes.Load(),
		BytesWritten:  p.bytesWritten.Load(),
		MaxBatchSeen:  p.maxBatchSeen.Load(),
		DurableGen:    p.durableGen.Load(),
		DurableLSN:    p.durableLSN.Load(),
	}
}

// Submit enqueues ticket and blocks until its containing VDW1 batch is durably
// synced (or fails). Concurrent writers share one fsync per wave.
func (p *WALBatchPipeline) Submit(ticket *WALBatchTicket) error {
	if p == nil || ticket == nil || ticket.Kind < DeltaWALPut || ticket.Kind > DeltaWALDelete {
		return ErrWALPipelineInvalid
	}
	ticket.LSN = 0
	ticket.BatchGen = 0
	ticket.Err = nil
	ticket.done = 0

	p.mu.Lock()
	if p.poisonErr != nil {
		err := p.poisonErr
		p.mu.Unlock()
		ticket.Err = err
		return err
	}
	if p.closed {
		p.mu.Unlock()
		ticket.Err = ErrWALPipelineClosed
		return ErrWALPipelineClosed
	}

	for len(p.pending) >= p.maxBatch && p.poisonErr == nil && !p.closed {
		p.doneCond.Wait()
	}
	if p.poisonErr != nil {
		err := p.poisonErr
		p.mu.Unlock()
		ticket.Err = err
		return err
	}
	if p.closed {
		p.mu.Unlock()
		ticket.Err = ErrWALPipelineClosed
		return ErrWALPipelineClosed
	}

	p.pending = append(p.pending, ticket)
	if p.flushing {
		for ticket.done == 0 && p.poisonErr == nil {
			p.doneCond.Wait()
		}
		err := ticket.Err
		if err == nil && ticket.done == 0 {
			err = p.poisonErr
		}
		p.mu.Unlock()
		return err
	}

	p.flushing = true
	p.runLeaderLoopLocked()
	err := ticket.Err
	p.mu.Unlock()
	return err
}

func (p *WALBatchPipeline) runLeaderLoopLocked() {
	for len(p.pending) > 0 && p.poisonErr == nil {
		// Adaptive coalescing: zero pause for solo writers; brief wait when
		// concurrent contention was observed in the prior wave.
		if p.adaptiveMaxDelay > 0 && p.lastBatchSz >= 2 && len(p.pending) < p.maxBatch {
			wait := p.adaptiveMaxDelay
			if p.lastBatchSz < 8 {
				wait /= 2
			}
			p.mu.Unlock()
			time.Sleep(wait)
			p.mu.Lock()
			if p.poisonErr != nil || len(p.pending) == 0 {
				break
			}
		}

		// Phase 1 swap: capture up to maxBatch tickets via O(1) swap when possible.
		var batch []*WALBatchTicket
		if len(p.pending) <= p.maxBatch {
			p.inFlight, p.pending = p.pending, p.inFlight[:0]
			batch = p.inFlight
		} else {
			batch = append(p.inFlight[:0], p.pending[:p.maxBatch]...)
			rem := copy(p.pending, p.pending[p.maxBatch:])
			clear(p.pending[rem:])
			p.pending = p.pending[:rem]
			p.inFlight = batch
		}

		p.nextBatch++
		batchGen := p.nextBatch
		p.lastBatchSz = len(batch)
		batchLSN := p.nextLSN + 1
		var maxLSN uint64
		for _, t := range batch {
			p.nextLSN++
			t.LSN = p.nextLSN
			t.BatchGen = batchGen
			maxLSN = t.LSN
		}
		// Release mu so next-generation writers enqueue concurrently during encode + I/O + fsync.
		p.mu.Unlock()

		// Populate reusable DeltaWALOp slice with zero allocations.
		ops := p.opsBuf[:0]
		for _, t := range batch {
			ops = append(ops, DeltaWALOp{
				Kind:    t.Kind,
				KeyID:   t.KeyID,
				HasID:   t.HasID,
				Key:     t.Key,
				Val:     t.Val,
				PrevVal: t.PrevVal,
				LSN:     t.LSN,
			})
		}
		p.opsBuf = ops

		var encStats DeltaWALStats
		var encErr error
		p.frameBuf, encStats, encErr = p.encoder.EncodeBatchInto(p.frameBuf[:0], batchLSN, ops)

		var flushErr error
		if encErr != nil {
			flushErr = encErr
		} else if err := writeAllBatchBytes(p.file, p.frameBuf); err != nil {
			flushErr = err
		} else if err := p.syncFn(p.file); err != nil {
			flushErr = err
		} else if p.onBatchDurable != nil {
			flushErr = p.onBatchDurable(batchGen, batch)
		}

		// Phase 2 publish: record durability, wake waiters, clear pointers.
		p.mu.Lock()
		if flushErr != nil && p.poisonErr == nil {
			p.poisonErr = flushErr
		}
		for _, t := range batch {
			t.Err = flushErr
			t.done = 1
		}
		clear(batch)
		p.inFlight = batch[:0]
		if flushErr == nil {
			p.committedOps.Add(uint64(len(batch)))
			p.emittedOps.Add(uint64(encStats.EmittedOps))
			p.dedupedOps.Add(uint64(encStats.DedupedOps))
			p.xorEncodedOps.Add(uint64(encStats.XOREncoded))
			p.syncCount.Add(1)
			p.batchCount.Add(1)
			p.rawBytes.Add(uint64(encStats.RawBytes))
			p.bytesWritten.Add(uint64(encStats.EncodedSize))
			p.durableGen.Store(batchGen)
			p.durableLSN.Store(maxLSN)
			for {
				cur := p.maxBatchSeen.Load()
				if uint64(len(batch)) <= cur || p.maxBatchSeen.CompareAndSwap(cur, uint64(len(batch))) {
					break
				}
			}
		} else {
			for _, t := range p.pending {
				t.Err = p.poisonErr
				t.done = 1
			}
			clear(p.pending)
			p.pending = p.pending[:0]
		}
		p.doneCond.Broadcast()
	}
	p.flushing = false
	p.doneCond.Broadcast()
}

// Close drains any in-flight flush, rejects further submissions, and optionally
// closes the underlying file.
func (p *WALBatchPipeline) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	p.closed = true
	p.doneCond.Broadcast()
	for p.flushing {
		p.doneCond.Wait()
	}
	err := p.poisonErr
	owns := p.ownsFile
	f := p.file
	p.mu.Unlock()
	if owns && f != nil {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// RecoverWALBatchPipeline replays a concatenated stream of VDW1 frames produced
// by WALBatchPipeline, stopping cleanly at a truncated trailing crash frame
// while failing closed on any bad magic, CRC32C, or record corruption.
func RecoverWALBatchPipeline(raw []byte, onBatch func(batch *DeltaWALBatch) error, scratch *DeltaWALBatch) (validBatches int, validEnd int, truncated bool, err error) {
	if scratch == nil {
		var local DeltaWALBatch
		scratch = &local
	}
	return RecoverStreamInto(raw, onBatch, scratch)
}

package shardservice

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	muxCoalesceInitialCap     = 4096
	muxCoalesceMaxRetainBytes = 256 << 10
	muxStallWatchInterval     = 2 * time.Millisecond
	muxMaxIdleClearDelay      = 50 * time.Millisecond

	// DefaultReplicatedMuxWriteTimeout bounds each coalesced write flush on a
	// multiplexed connection when no shorter explicit timeout or active caller
	// context deadline applies.
	DefaultReplicatedMuxWriteTimeout = DefaultWriteTimeout

	// DefaultReplicatedMuxMaxPendingWriteBytes caps the coalesced writer's
	// buffered bytes while another flush is in flight, preventing a stalled or
	// zero-window peer from driving unbounded pending buffer growth.
	DefaultReplicatedMuxMaxPendingWriteBytes = 2 * (maxFrameBody + 5)
)

// ErrReplicatedMuxWriteBackpressure is returned when a multiplexed connection's
// coalesced pending write buffer reaches its byte cap while a flush is stalled.
// The connection is closed so blocked flushers and waiting callers unblock
// promptly instead of accumulating unbounded buffered memory.
var ErrReplicatedMuxWriteBackpressure = errors.New("shardservice: replicated mux pending write buffer full")

type muxSliceWriter struct {
	buf   []byte
	limit int
}

func (w *muxSliceWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.limit > 0 && len(p) > w.limit-len(w.buf) {
		return 0, ErrReplicatedMuxWriteBackpressure
	}
	w.buf = append(w.buf, p...)
	return len(p), nil
}

// muxCoalescedWriter batches concurrent framed writes onto a single net.Conn
// using a leader/follower flush protocol: callers append encoded frames into
// pending under mu (~50ns, zero syscalls). If another goroutine is already
// flushing to conn, the caller unlocks mu immediately and returns without
// blocking on syscall.Write; the active flusher drains all newly appended
// frames in a single coalesced conn.Write (one TLS record + one syscall).
// At concurrency 1, the caller itself writes immediately with zero extra
// goroutine handoff latency.
//
// Each flush installs a bounded write deadline (respecting writeTimeout,
// connDeadline, and active caller deadlines) and clears the write deadline
// before going idle so persistent keepalive connections never retain stale
// deadlines. While a flush is in progress, pending growth is hard-capped at
// maxPendingBytes; tripping the cap fails and closes the connection immediately.
type muxCoalescedWriter struct {
	// 64-bit atomics first for 32-bit (GOARCH=386) alignment safety.
	installedDeadlineNano atomic.Int64
	deadlineFromCtxAtomic atomic.Bool

	conn            net.Conn
	writeTimeout    time.Duration
	idleClearDelay  time.Duration
	maxPendingBytes int
	connDeadline    time.Time
	onFail          func(error)

	mu              sync.Mutex
	enc             FrameEncoder
	pending         muxSliceWriter
	pendingDeadline time.Time
	flushBuf        []byte
	flushing        bool
	failed          bool
	failErr         error
	idleTimer       *time.Timer
	idleTimerArmed  bool
	timersStopped   bool
	idleClearFn     func()
	bgWG            sync.WaitGroup

	// Serializes conn.SetWriteDeadline between the sole active flusher, the
	// lazy idle deadline clearer, and the lazy stall-cancel watcher.
	// Lock ordering: w.mu (if held) is always acquired BEFORE w.writeCancelMu.
	writeCancelMu     sync.Mutex
	writingActive     bool
	stopped           bool
	installedDeadline time.Time
	deadlineFromCtx   bool
	activeCtx         context.Context
	activeDeadline    time.Time
	writeSeq          uint64
	stallWatchSeq     uint64
	stallWatcherTimer *time.Timer
	stallWatcherArmed bool
	stallWatchFn      func()
	activeStopCancel  func() bool
	writeCancelDone   chan struct{}
	writeCancelFn     func()
}

func (w *muxCoalescedWriter) init(
	conn net.Conn,
	writeTimeout time.Duration,
	maxPendingBytes int,
	connDeadline time.Time,
	onFail func(error),
) {
	if writeTimeout <= 0 {
		writeTimeout = DefaultReplicatedMuxWriteTimeout
	}
	if maxPendingBytes <= 0 {
		maxPendingBytes = DefaultReplicatedMuxMaxPendingWriteBytes
	}
	idleClearDelay := min(writeTimeout/4, muxMaxIdleClearDelay)
	if idleClearDelay < time.Millisecond {
		idleClearDelay = time.Millisecond
	}
	w.conn = conn
	w.writeTimeout = writeTimeout
	w.idleClearDelay = idleClearDelay
	w.maxPendingBytes = maxPendingBytes
	w.connDeadline = connDeadline
	w.onFail = onFail
	w.pending.buf = make([]byte, 0, muxCoalesceInitialCap)
	w.flushBuf = make([]byte, 0, muxCoalesceInitialCap)
	w.writeCancelDone = make(chan struct{}, 1)
	w.writeCancelFn = w.onFlusherCancel
	w.idleClearFn = w.onIdleClear
	w.stallWatchFn = w.onStallWatch
}

func (w *muxCoalescedWriter) onFlusherCancel() {
	w.writeCancelMu.Lock()
	if w.writingActive {
		_ = w.conn.SetWriteDeadline(time.Now())
		w.installedDeadline = time.Time{}
		w.installedDeadlineNano.Store(0)
		w.deadlineFromCtx = false
		w.deadlineFromCtxAtomic.Store(false)
	}
	w.writeCancelMu.Unlock()
	w.writeCancelDone <- struct{}{}
}

func (w *muxCoalescedWriter) onIdleClear() {
	w.mu.Lock()
	w.idleTimerArmed = false
	if w.flushing || w.failed {
		w.mu.Unlock()
		return
	}
	w.writeCancelMu.Lock()
	if !w.stopped && !w.writingActive && !w.installedDeadline.IsZero() {
		_ = w.conn.SetWriteDeadline(time.Time{})
		w.installedDeadline = time.Time{}
		w.installedDeadlineNano.Store(0)
		w.deadlineFromCtx = false
		w.deadlineFromCtxAtomic.Store(false)
	}
	w.writeCancelMu.Unlock()
	w.mu.Unlock()
}

func (w *muxCoalescedWriter) onStallWatch() {
	w.writeCancelMu.Lock()
	w.stallWatcherArmed = false
	if w.stopped || !w.writingActive || w.activeStopCancel != nil {
		w.writeCancelMu.Unlock()
		return
	}
	if w.writeSeq != w.stallWatchSeq {
		// A newer write is in progress; wait a full watch interval on that
		// write before enforcing per-caller cancellation or deadlines so a
		// short-deadline caller cannot poison a healthy shared connection.
		w.stallWatchSeq = w.writeSeq
		w.stallWatcherArmed = true
		w.stallWatcherTimer.Reset(muxStallWatchInterval)
		w.writeCancelMu.Unlock()
		return
	}
	// The same conn.Write has remained blocked for a full watch interval:
	// enforce caller cancellation and any shorter caller deadline now.
	if w.activeCtx != nil && w.activeCtx.Err() != nil {
		_ = w.conn.SetWriteDeadline(time.Now())
		w.installedDeadline = time.Time{}
		w.installedDeadlineNano.Store(0)
		w.deadlineFromCtx = false
		w.deadlineFromCtxAtomic.Store(false)
		w.writeCancelMu.Unlock()
		return
	}
	if !w.activeDeadline.IsZero() && (w.installedDeadline.IsZero() || w.activeDeadline.Before(w.installedDeadline)) {
		if dlErr := w.conn.SetWriteDeadline(w.activeDeadline); dlErr == nil {
			w.installedDeadline = w.activeDeadline
			w.installedDeadlineNano.Store(w.activeDeadline.UnixNano())
			w.deadlineFromCtx = true
			w.deadlineFromCtxAtomic.Store(true)
		}
	}
	if w.activeCtx != nil && w.activeCtx.Done() != nil {
		// Attach context.AfterFunc once for instantaneous cancellation wakeup.
		w.activeStopCancel = context.AfterFunc(w.activeCtx, w.writeCancelFn)
	}
	w.writeCancelMu.Unlock()
}

func (w *muxCoalescedWriter) stopTimers() {
	w.mu.Lock()
	w.timersStopped = true
	if w.idleTimer != nil {
		w.idleTimer.Stop()
		w.idleTimerArmed = false
	}
	w.writeCancelMu.Lock()
	w.stopped = true
	w.installedDeadline = time.Time{}
	w.installedDeadlineNano.Store(0)
	w.deadlineFromCtx = false
	w.deadlineFromCtxAtomic.Store(false)
	if w.stallWatcherTimer != nil {
		w.stallWatcherTimer.Stop()
		w.stallWatcherArmed = false
	}
	w.writeCancelMu.Unlock()
	w.mu.Unlock()
}

func (w *muxCoalescedWriter) markFailed(err error) {
	w.mu.Lock()
	w.timersStopped = true
	if !w.failed {
		w.failed = true
		w.failErr = err
	}
	if w.idleTimer != nil {
		w.idleTimer.Stop()
		w.idleTimerArmed = false
	}
	if len(w.pending.buf) > 0 {
		clear(w.pending.buf)
		w.pending.buf = nil
	}
	w.pendingDeadline = time.Time{}
	if !w.flushing {
		if len(w.flushBuf) > 0 {
			clear(w.flushBuf)
		}
		w.flushBuf = nil
	}
	w.writeCancelMu.Lock()
	w.stopped = true
	w.installedDeadline = time.Time{}
	w.installedDeadlineNano.Store(0)
	w.deadlineFromCtx = false
	w.deadlineFromCtxAtomic.Store(false)
	if w.stallWatcherTimer != nil {
		w.stallWatcherTimer.Stop()
		w.stallWatcherArmed = false
	}
	w.writeCancelMu.Unlock()
	w.mu.Unlock()
}

func (w *muxCoalescedWriter) waitBackground() {
	w.bgWG.Wait()
}

// failBackpressureLocked records ErrReplicatedMuxWriteBackpressure, drops
// queued pending bytes, unlocks w.mu, and triggers onFail so a stalled flusher
// and all waiting callers wake promptly.
func (w *muxCoalescedWriter) failBackpressureLocked() error {
	err := ErrReplicatedMuxWriteBackpressure
	w.timersStopped = true
	if w.idleTimer != nil {
		w.idleTimer.Stop()
		w.idleTimerArmed = false
	}
	if !w.failed {
		w.failed = true
		w.failErr = err
	} else {
		err = w.failErr
	}
	clear(w.pending.buf)
	w.pending.buf = nil
	w.pendingDeadline = time.Time{}
	w.writeCancelMu.Lock()
	w.stopped = true
	if w.stallWatcherTimer != nil {
		w.stallWatcherTimer.Stop()
		w.stallWatcherArmed = false
	}
	w.writeCancelMu.Unlock()
	onFail := w.onFail
	w.mu.Unlock()
	if onFail != nil {
		onFail(err)
	}
	return err
}

// flushAfterAppendLocked must be called with w.mu held right after appending a
// complete frame to w.pending. It always returns with w.mu unlocked.
// If writeErr != nil, the underlying conn write failed and w is marked failed.
func (w *muxCoalescedWriter) flushAfterAppendLocked(ctx context.Context) error {
	if w.flushing {
		w.mu.Unlock()
		return nil
	}
	w.flushing = true
	return w.flushLoopLocked(ctx)
}

func (w *muxCoalescedWriter) flushRemaining() {
	defer w.bgWG.Done()
	w.mu.Lock()
	if w.failed || len(w.pending.buf) == 0 {
		w.flushing = false
		w.pending.limit = 0
		if w.failed {
			clear(w.pending.buf)
			w.pending.buf = nil
			w.pendingDeadline = time.Time{}
			w.flushBuf = nil
		}
		w.mu.Unlock()
		return
	}
	_ = w.flushLoopLocked(nil)
}

func (w *muxCoalescedWriter) flushLoopLocked(ctx context.Context) error {
	firstBatch := true
	for {
		batch := w.pending.buf
		batchDeadline := w.pendingDeadline
		w.pending.buf = w.flushBuf[:0]
		w.pending.limit = w.maxPendingBytes
		w.pendingDeadline = time.Time{}
		w.mu.Unlock()

		err := w.writeBatch(ctx, batch, batchDeadline, firstBatch)
		firstBatch = false

		w.mu.Lock()
		if err != nil {
			w.flushing = false
			w.pending.limit = 0
			failErr := err
			if !w.failed {
				w.failed = true
				w.failErr = err
			} else {
				failErr = w.failErr
			}
			clear(batch)
			clear(w.pending.buf)
			w.pending.buf = nil
			w.pendingDeadline = time.Time{}
			w.flushBuf = nil
			onFail := w.onFail
			w.mu.Unlock()
			if onFail != nil {
				onFail(failErr)
			}
			return err
		}
		if w.failed {
			w.flushing = false
			w.pending.limit = 0
			failErr := w.failErr
			clear(batch)
			clear(w.pending.buf)
			w.pending.buf = nil
			w.pendingDeadline = time.Time{}
			w.flushBuf = nil
			w.mu.Unlock()
			return failErr
		}
		if cap(batch) <= muxCoalesceMaxRetainBytes {
			w.flushBuf = batch[:0]
		} else {
			clear(batch)
			w.flushBuf = nil
		}
		if len(w.pending.buf) == 0 {
			w.flushing = false
			w.pending.limit = 0
			if cap(w.pending.buf) > muxCoalesceMaxRetainBytes {
				w.pending.buf = nil
			}
			// Lazily clear the write deadline after idleClearDelay so active
			// streams avoid per-RPC SetWriteDeadline timer churn while idle
			// keepalive connections still clear stale deadlines promptly.
			if !w.idleTimerArmed && !w.timersStopped {
				w.idleTimerArmed = true
				if w.idleTimer == nil {
					w.idleTimer = time.AfterFunc(w.idleClearDelay, w.idleClearFn)
				} else {
					w.idleTimer.Reset(w.idleClearDelay)
				}
			}
			w.mu.Unlock()
			return nil
		}
		// More frames arrived while we were flushing (or clearing the deadline).
		// If the flusher's own ctx is already done, hand off the remaining
		// queued frames so this caller returns promptly without aborting other
		// callers' healthy writes.
		if ctx != nil && ctx.Err() != nil {
			w.bgWG.Add(1)
			w.mu.Unlock()
			go w.flushRemaining()
			return nil
		}
	}
}

func (w *muxCoalescedWriter) writeBatch(
	ctx context.Context,
	batch []byte,
	batchDeadline time.Time,
	firstBatch bool,
) error {
	now := time.Now()
	if ctx == nil && batchDeadline.IsZero() && w.connDeadline.IsZero() {
		if installed := w.installedDeadlineNano.Load(); installed != 0 &&
			!w.deadlineFromCtxAtomic.Load() {
			rem := installed - now.UnixNano()
			if rem >= int64(w.writeTimeout/2) && rem <= int64(w.writeTimeout) {
				err := writeFullNetConn(w.conn, batch)
				if err != nil {
					w.writeCancelMu.Lock()
					w.installedDeadline = time.Time{}
					w.installedDeadlineNano.Store(0)
					w.deadlineFromCtx = false
					w.deadlineFromCtxAtomic.Store(false)
					w.writeCancelMu.Unlock()
				}
				return err
			}
		}
	}
	dl := now.Add(w.writeTimeout)
	if !w.connDeadline.IsZero() && w.connDeadline.Before(dl) {
		dl = w.connDeadline
	}
	var callerDL time.Time
	if ctx != nil {
		if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
			callerDL = ctxDL
		}
	}
	if !batchDeadline.IsZero() && batchDeadline.Before(dl) && (callerDL.IsZero() || batchDeadline.Before(callerDL)) {
		if firstBatch || batchDeadline.After(now) {
			callerDL = batchDeadline
		}
	}

	w.writeCancelMu.Lock()
	// Install only the connection-level write deadline before syscall.Write so
	// an already-expired or tight caller deadline cannot spuriously kill a
	// healthy shared mux connection. If this exact write remains blocked past
	// muxStallWatchInterval, onStallWatch enforces activeCtx and callerDL.
	needDeadline := w.installedDeadline.IsZero() ||
		w.deadlineFromCtx ||
		(!dl.Equal(w.installedDeadline) && (dl.Before(w.installedDeadline) ||
			w.installedDeadline.Sub(now) < w.writeTimeout/2))
	if needDeadline {
		if dlErr := w.conn.SetWriteDeadline(dl); dlErr != nil {
			w.writeCancelMu.Unlock()
			return dlErr
		}
		w.installedDeadline = dl
		w.installedDeadlineNano.Store(dl.UnixNano())
		w.deadlineFromCtx = false
		w.deadlineFromCtxAtomic.Store(false)
	}
	w.writingActive = true
	w.writeSeq++
	if ctx != nil && ctx.Err() == nil && ctx.Done() != nil {
		w.activeCtx = ctx
	} else {
		w.activeCtx = nil
	}
	w.activeDeadline = callerDL
	if (w.activeCtx != nil || !w.activeDeadline.IsZero()) && !w.stallWatcherArmed && !w.stopped {
		w.stallWatchSeq = w.writeSeq
		w.stallWatcherArmed = true
		if w.stallWatcherTimer == nil {
			w.stallWatcherTimer = time.AfterFunc(muxStallWatchInterval, w.stallWatchFn)
		} else {
			w.stallWatcherTimer.Reset(muxStallWatchInterval)
		}
	}
	w.writeCancelMu.Unlock()

	err := writeFullNetConn(w.conn, batch)

	w.writeCancelMu.Lock()
	w.writingActive = false
	w.activeCtx = nil
	w.activeDeadline = time.Time{}
	stopCancel := w.activeStopCancel
	w.activeStopCancel = nil
	if err != nil {
		w.installedDeadline = time.Time{}
		w.installedDeadlineNano.Store(0)
		w.deadlineFromCtx = false
		w.deadlineFromCtxAtomic.Store(false)
	}
	w.writeCancelMu.Unlock()
	if stopCancel != nil && !stopCancel() {
		<-w.writeCancelDone
	}
	return err
}

func (w *muxCoalescedWriter) clearWriteDeadline() {
	w.writeCancelMu.Lock()
	_ = w.conn.SetWriteDeadline(time.Time{})
	w.installedDeadline = time.Time{}
	w.installedDeadlineNano.Store(0)
	w.deadlineFromCtx = false
	w.deadlineFromCtxAtomic.Store(false)
	w.writeCancelMu.Unlock()
}

func isMuxWriteTimeoutError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// muxCallerExpiry reports why the caller's context no longer admits the
// write: its cause once done, or context.DeadlineExceeded once its deadline
// instant has passed. The flusher installs the caller's deadline as the conn
// write deadline, so the conn deadline and the context timer name the same
// instant but fire on independent timers; the conn can report
// os.ErrDeadlineExceeded before the context timer has run. Classifying by the
// deadline instant rather than by ctx.Err() makes the result independent of
// which timer the scheduler runs first.
func muxCallerExpiry(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
		return context.DeadlineExceeded
	}
	return nil
}

func writeFullNetConn(conn net.Conn, buf []byte) error {
	for len(buf) > 0 {
		n, err := conn.Write(buf)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}

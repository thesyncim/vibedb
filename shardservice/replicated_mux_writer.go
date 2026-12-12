package shardservice

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

const (
	muxCoalesceInitialCap     = 4096
	muxCoalesceMaxRetainBytes = 256 << 10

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
	conn            net.Conn
	writeTimeout    time.Duration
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
	bgWG            sync.WaitGroup

	// Serializes conn.SetWriteDeadline between the sole active flusher and an
	// asynchronous flusher-context cancellation callback. Never nested with mu.
	writeCancelMu   sync.Mutex
	writingActive   bool
	writeCancelDone chan struct{}
	writeCancelFn   func()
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
	w.conn = conn
	w.writeTimeout = writeTimeout
	w.maxPendingBytes = maxPendingBytes
	w.connDeadline = connDeadline
	w.onFail = onFail
	w.pending.buf = make([]byte, 0, muxCoalesceInitialCap)
	w.flushBuf = make([]byte, 0, muxCoalesceInitialCap)
	w.writeCancelDone = make(chan struct{}, 1)
	w.writeCancelFn = w.onFlusherCancel
}

func (w *muxCoalescedWriter) onFlusherCancel() {
	w.writeCancelMu.Lock()
	if w.writingActive {
		_ = w.conn.SetWriteDeadline(time.Now())
	}
	w.writeCancelMu.Unlock()
	w.writeCancelDone <- struct{}{}
}

func (w *muxCoalescedWriter) markFailed(err error) {
	w.mu.Lock()
	if !w.failed {
		w.failed = true
		w.failErr = err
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
	if !w.failed {
		w.failed = true
		w.failErr = err
	} else {
		err = w.failErr
	}
	clear(w.pending.buf)
	w.pending.buf = nil
	w.pendingDeadline = time.Time{}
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
			// Clear the write deadline while still owning w.flushing so idle
			// keepalive connections never retain a stale write deadline.
			w.mu.Unlock()
			w.clearWriteDeadline()
			w.mu.Lock()
			if w.failed {
				w.flushing = false
				w.pending.limit = 0
				failErr := w.failErr
				clear(w.pending.buf)
				w.pending.buf = nil
				w.pendingDeadline = time.Time{}
				w.flushBuf = nil
				w.mu.Unlock()
				return failErr
			}
			if len(w.pending.buf) == 0 {
				w.flushing = false
				w.pending.limit = 0
				if cap(w.pending.buf) > muxCoalesceMaxRetainBytes {
					w.pending.buf = nil
				}
				w.mu.Unlock()
				return nil
			}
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

func (w *muxCoalescedWriter) computeWriteDeadline(
	now time.Time,
	ctx context.Context,
	batchDeadline time.Time,
	firstBatch bool,
) time.Time {
	dl := now.Add(w.writeTimeout)
	if !w.connDeadline.IsZero() && w.connDeadline.Before(dl) {
		dl = w.connDeadline
	}
	if ctx != nil {
		if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
			dl = ctxDL
		}
	}
	if !batchDeadline.IsZero() && batchDeadline.Before(dl) {
		if firstBatch || batchDeadline.After(now) {
			dl = batchDeadline
		}
	}
	return dl
}

func (w *muxCoalescedWriter) writeBatch(
	ctx context.Context,
	batch []byte,
	batchDeadline time.Time,
	firstBatch bool,
) error {
	now := time.Now()
	dl := w.computeWriteDeadline(now, ctx, batchDeadline, firstBatch)

	w.writeCancelMu.Lock()
	dlErr := w.conn.SetWriteDeadline(dl)
	if dlErr != nil {
		w.writeCancelMu.Unlock()
		return dlErr
	}
	w.writingActive = true
	w.writeCancelMu.Unlock()

	var stopCancel func() bool
	if ctx != nil && ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, w.writeCancelFn)
	}

	err := writeFullNetConn(w.conn, batch)

	w.writeCancelMu.Lock()
	w.writingActive = false
	w.writeCancelMu.Unlock()
	if stopCancel != nil && !stopCancel() {
		<-w.writeCancelDone
	}
	return err
}

func (w *muxCoalescedWriter) clearWriteDeadline() {
	w.writeCancelMu.Lock()
	_ = w.conn.SetWriteDeadline(time.Time{})
	w.writeCancelMu.Unlock()
}

func isMuxWriteTimeoutError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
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

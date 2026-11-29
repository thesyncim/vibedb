package shardservice

import (
	"io"
	"net"
	"sync"
)

const (
	muxCoalesceInitialCap     = 4096
	muxCoalesceMaxRetainBytes = 256 << 10
)

type muxSliceWriter struct {
	buf []byte
}

func (w *muxSliceWriter) Write(p []byte) (int, error) {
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
type muxCoalescedWriter struct {
	conn     net.Conn
	mu       sync.Mutex
	enc      FrameEncoder
	pending  muxSliceWriter
	flushBuf []byte
	flushing bool
	failed   bool
	failErr  error
}

func (w *muxCoalescedWriter) init(conn net.Conn) {
	w.conn = conn
	w.pending.buf = make([]byte, 0, muxCoalesceInitialCap)
	w.flushBuf = make([]byte, 0, muxCoalesceInitialCap)
}

func (w *muxCoalescedWriter) markFailed(err error) {
	w.mu.Lock()
	if !w.failed {
		w.failed = true
		w.failErr = err
	}
	w.mu.Unlock()
}

// flushAfterAppendLocked must be called with w.mu held right after appending a
// complete frame to w.pending. It always returns with w.mu unlocked.
// If writeErr != nil, the underlying conn write failed and w is marked failed.
func (w *muxCoalescedWriter) flushAfterAppendLocked() error {
	if w.flushing {
		w.mu.Unlock()
		return nil
	}
	w.flushing = true
	for {
		batch := w.pending.buf
		w.pending.buf = w.flushBuf[:0]
		w.mu.Unlock()

		err := writeFullNetConn(w.conn, batch)

		w.mu.Lock()
		if err != nil {
			w.flushing = false
			if !w.failed {
				w.failed = true
				w.failErr = err
			}
			clear(batch)
			clear(w.pending.buf)
			w.pending.buf = nil
			w.flushBuf = nil
			w.mu.Unlock()
			return err
		}
		if cap(batch) <= muxCoalesceMaxRetainBytes {
			w.flushBuf = batch[:0]
		} else {
			w.flushBuf = nil
		}
		if len(w.pending.buf) == 0 || w.failed {
			w.flushing = false
			if cap(w.pending.buf) > muxCoalesceMaxRetainBytes {
				w.pending.buf = nil
			}
			w.mu.Unlock()
			return nil
		}
	}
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

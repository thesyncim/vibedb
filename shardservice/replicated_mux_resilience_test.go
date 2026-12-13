package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// deadlineTrackingConn wraps a net.Conn (typically net.Pipe) to observe
// Write entry, SetWriteDeadline calls, and Close calls.
type deadlineTrackingConn struct {
	net.Conn
	writeEntered chan struct{}
	enterOnce    sync.Once
	closed       atomic.Bool
	nonZeroDLs   atomic.Int64
	zeroDLs      atomic.Int64
}

func newDeadlineTrackingConn(c net.Conn) *deadlineTrackingConn {
	return &deadlineTrackingConn{
		Conn:         c,
		writeEntered: make(chan struct{}),
	}
}

func (c *deadlineTrackingConn) Write(p []byte) (int, error) {
	c.enterOnce.Do(func() { close(c.writeEntered) })
	return c.Conn.Write(p)
}

func (c *deadlineTrackingConn) SetWriteDeadline(t time.Time) error {
	if t.IsZero() {
		c.zeroDLs.Add(1)
	} else {
		c.nonZeroDLs.Add(1)
	}
	return c.Conn.SetWriteDeadline(t)
}

func (c *deadlineTrackingConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// leaseTrackingMuxOwner issues a tracked PointReadLease on every ReadPoint so
// tests can verify zero leaked leases under stalled server writes.
type leaseTrackingMuxOwner struct {
	muxTestOwner
	acquired atomic.Int64
	active   atomic.Int64
	released atomic.Int64
	valueLen int
}

type trackedMuxReadLease struct {
	owner    *leaseTrackingMuxOwner
	released atomic.Bool
}

func (l *trackedMuxReadLease) Release() {
	if l.released.CompareAndSwap(false, true) {
		l.owner.active.Add(-1)
		l.owner.released.Add(1)
	}
}

func (o *leaseTrackingMuxOwner) ReadPoint(
	ctx context.Context,
	req raftservice.PointReadRequest,
) (raftservice.PointReadResult, raftservice.PointReadLease, error) {
	o.readCalls.Add(1)
	if o.readHook != nil {
		res, err := o.readHook(ctx, req)
		if err != nil {
			return res, nil, err
		}
		o.acquired.Add(1)
		o.active.Add(1)
		return res, &trackedMuxReadLease{owner: o}, nil
	}
	st := o.currentState()
	val := append([]byte("val:"), req.Key...)
	if o.valueLen > len(val) {
		padded := make([]byte, o.valueLen)
		copy(padded, val)
		val = padded
	}
	o.acquired.Add(1)
	o.active.Add(1)
	return raftservice.PointReadResult{
		State:   st,
		Applied: st.Status.Applied,
		Found:   true,
		Value:   val,
	}, &trackedMuxReadLease{owner: o}, nil
}

// feedThenStallWriteConn feeds pre-encoded request bytes on Read (then either
// returns io.EOF or blocks until Close), while Write blocks on a zero-window
// condition honoring SetWriteDeadline and Close.
type feedThenStallWriteConn struct {
	mu            sync.Mutex
	readBuf       []byte
	eofAfterFeed  bool
	writeDeadline time.Time
	deadlineCh    chan struct{}
	closedCh      chan struct{}
	closed        bool
	writeEntered  chan struct{}
	enterOnce     sync.Once
	writeCount    atomic.Int64
}

func newFeedThenStallWriteConn(feed []byte, eofAfterFeed bool) *feedThenStallWriteConn {
	return &feedThenStallWriteConn{
		readBuf:      append([]byte(nil), feed...),
		eofAfterFeed: eofAfterFeed,
		deadlineCh:   make(chan struct{}),
		closedCh:     make(chan struct{}),
		writeEntered: make(chan struct{}),
	}
}

func (c *feedThenStallWriteConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if len(c.readBuf) > 0 {
		n := copy(p, c.readBuf)
		c.readBuf = c.readBuf[n:]
		c.mu.Unlock()
		return n, nil
	}
	if c.eofAfterFeed {
		c.mu.Unlock()
		return 0, io.EOF
	}
	closed := c.closed
	closedCh := c.closedCh
	c.mu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	<-closedCh
	return 0, net.ErrClosed
}

func (c *feedThenStallWriteConn) Write(p []byte) (int, error) {
	c.writeCount.Add(1)
	c.enterOnce.Do(func() { close(c.writeEntered) })
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		dl := c.writeDeadline
		dlCh := c.deadlineCh
		closedCh := c.closedCh
		c.mu.Unlock()

		var timer *time.Timer
		var timerCh <-chan time.Time
		if !dl.IsZero() {
			rem := time.Until(dl)
			if rem <= 0 {
				return 0, os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(rem)
			timerCh = timer.C
		}
		select {
		case <-closedCh:
			if timer != nil {
				timer.Stop()
			}
			return 0, net.ErrClosed
		case <-timerCh:
			return 0, os.ErrDeadlineExceeded
		case <-dlCh:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

func (c *feedThenStallWriteConn) Close() error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		close(c.closedCh)
	}
	c.mu.Unlock()
	return nil
}

func (c *feedThenStallWriteConn) LocalAddr() net.Addr             { return muxDummyAddr("local") }
func (c *feedThenStallWriteConn) RemoteAddr() net.Addr            { return muxDummyAddr("remote") }
func (c *feedThenStallWriteConn) SetDeadline(t time.Time) error   { return c.SetWriteDeadline(t) }
func (c *feedThenStallWriteConn) SetReadDeadline(time.Time) error { return nil }
func (c *feedThenStallWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return net.ErrClosed
	}
	c.writeDeadline = t
	close(c.deadlineCh)
	c.deadlineCh = make(chan struct{})
	c.mu.Unlock()
	return nil
}

type muxDummyAddr string

func (a muxDummyAddr) Network() string { return "tcp" }
func (a muxDummyAddr) String() string  { return string(a) }

func waitGoroutinesSettle(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= base+4 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - base; leaked > 4 {
		t.Fatalf("potential goroutine leak: base=%d now=%d delta=%d", base, runtime.NumGoroutine(), leaked)
	}
}

func TestReplicatedMuxClientStalledWriteTimeoutAndWakeWaiters(t *testing.T) {
	state := testReplicatedServingState()
	fence := testMuxPointReadRequest(state, []byte("k")).Fence
	cmd := testReplicatedCommand(t, fence)

	t.Run("write_timeout_option", func(t *testing.T) {
		// Unread net.Pipe behaves identically to a zero-window TCP peer: Write
		// blocks until SetWriteDeadline expires or Close is called.
		clientRaw, serverRaw := net.Pipe()
		defer serverRaw.Close()
		tc := newDeadlineTrackingConn(clientRaw)

		mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
			MaxInFlight:  16,
			WriteTimeout: 60 * time.Millisecond,
		})
		if err != nil {
			_ = clientRaw.Close()
			t.Fatal(err)
		}
		defer mux.Close()

		const callers = 6
		errs := make([]error, callers)
		var wg sync.WaitGroup
		wg.Add(callers)

		// Caller 0 becomes flusher and stalls inside Write.
		go func() {
			defer wg.Done()
			_, errs[0] = mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("leader")))
		}()

		select {
		case <-tc.writeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("leader never entered conn.Write")
		}

		// Launch concurrent followers (including a Propose) that queue behind the stalled flusher.
		for i := 1; i < callers; i++ {
			i := i
			go func() {
				defer wg.Done()
				if i == 1 {
					req := &ReplicatedRequest{
						Operation:  ReplicatedPropose,
						Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
						Capability: serviceauthz.CapabilityDataWrite,
						Fence:      fence,
						Command:    cmd,
					}
					_, errs[i] = mux.RoundTrip(context.Background(), req)
					return
				}
				_, errs[i] = mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte(fmt.Sprintf("f-%d", i))))
			}()
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		start := time.Now()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("callers hung against stalled zero-window peer")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("stalled write took too long to fail: %v", elapsed)
		}

		if !mux.Closed() || !tc.closed.Load() {
			t.Fatalf("expected mux and underlying conn closed on write timeout (muxClosed=%t connClosed=%t)", mux.Closed(), tc.closed.Load())
		}
		if tc.nonZeroDLs.Load() == 0 {
			t.Fatal("expected bounded non-zero SetWriteDeadline before flush")
		}
		if got := mux.Stats().InFlight; got != 0 {
			t.Fatalf("in-flight leaked = %d, want 0", got)
		}
		for i, callErr := range errs {
			if callErr == nil {
				t.Fatalf("caller %d got nil error, want timeout", i)
			}
			if !errors.Is(callErr, os.ErrDeadlineExceeded) {
				t.Fatalf("caller %d err = %v, want os.ErrDeadlineExceeded", i, callErr)
			}
		}
		var unknown *raftservice.UnknownOutcomeError
		if !errors.As(errs[1], &unknown) {
			t.Fatalf("propose caller err = %T (%v), want *raftservice.UnknownOutcomeError", errs[1], errs[1])
		}
	})

	t.Run("caller_ctx_deadline_shorter_than_write_timeout", func(t *testing.T) {
		clientRaw, serverRaw := net.Pipe()
		defer serverRaw.Close()
		tc := newDeadlineTrackingConn(clientRaw)

		mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
			MaxInFlight:  8,
			WriteTimeout: 10 * time.Second,
		})
		if err != nil {
			_ = clientRaw.Close()
			t.Fatal(err)
		}
		defer mux.Close()

		ctx0, cancel0 := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel0()

		err0Ch := make(chan error, 1)
		err1Ch := make(chan error, 1)

		go func() {
			_, callErr := mux.RoundTrip(ctx0, testMuxPointReadRequest(state, []byte("short-dl")))
			err0Ch <- callErr
		}()

		select {
		case <-tc.writeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("leader never entered conn.Write")
		}

		// Follower with no deadline must still wake promptly when leader times out and closes conn.
		go func() {
			_, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("follower-bg")))
			err1Ch <- callErr
		}()

		var err0, err1 error
		select {
		case err0 = <-err0Ch:
		case <-time.After(2 * time.Second):
			t.Fatal("leader ignored ctx deadline during stalled write")
		}
		select {
		case err1 = <-err1Ch:
		case <-time.After(2 * time.Second):
			t.Fatal("follower hung after leader timed out")
		}

		if !errors.Is(err0, context.DeadlineExceeded) || !errors.Is(err0, os.ErrDeadlineExceeded) {
			t.Fatalf("leader err = %v, want context.DeadlineExceeded + os.ErrDeadlineExceeded", err0)
		}
		if err1 == nil || !errors.Is(err1, os.ErrDeadlineExceeded) {
			t.Fatalf("follower err = %v, want os.ErrDeadlineExceeded", err1)
		}
		if errors.Is(err1, context.Canceled) || errors.Is(err1, context.DeadlineExceeded) {
			t.Fatalf("follower must receive retryable transport error, not leader ctx error: %v", err1)
		}
		if !mux.Closed() {
			t.Fatal("expected mux closed after write timeout")
		}
	})

	t.Run("caller_deadline_expires_before_ctx_timer_fires", func(t *testing.T) {
		// The conn write deadline is installed from the caller's deadline;
		// the caller's context timer never fires here, which pins the
		// ordering in which the conn reports the timeout first.
		clientRaw, serverRaw := net.Pipe()
		defer serverRaw.Close()
		tc := newDeadlineTrackingConn(clientRaw)

		mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
			MaxInFlight:  8,
			WriteTimeout: 10 * time.Second,
		})
		if err != nil {
			_ = clientRaw.Close()
			t.Fatal(err)
		}
		defer mux.Close()

		ctx := expiredUnfiredCtx{Context: context.Background(), deadline: time.Now().Add(20 * time.Millisecond)}
		errCh := make(chan error, 1)
		go func() {
			_, callErr := mux.RoundTrip(ctx, testMuxPointReadRequest(state, []byte("unfired-dl")))
			errCh <- callErr
		}()
		var callErr error
		select {
		case callErr = <-errCh:
		case <-time.After(2 * time.Second):
			t.Fatal("write deadline from caller deadline never tripped")
		}
		if ctx.Err() != nil {
			t.Fatal("caller ctx timer must not have fired")
		}
		if !errors.Is(callErr, context.DeadlineExceeded) || !errors.Is(callErr, os.ErrDeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded + os.ErrDeadlineExceeded", callErr)
		}
	})

	t.Run("caller_ctx_cancel_while_flushing", func(t *testing.T) {
		clientRaw, serverRaw := net.Pipe()
		defer serverRaw.Close()
		tc := newDeadlineTrackingConn(clientRaw)

		mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
			MaxInFlight:  8,
			WriteTimeout: 10 * time.Second,
		})
		if err != nil {
			_ = clientRaw.Close()
			t.Fatal(err)
		}
		defer mux.Close()

		ctx0, cancel0 := context.WithCancel(context.Background())
		err0Ch := make(chan error, 1)
		err1Ch := make(chan error, 1)

		go func() {
			_, callErr := mux.RoundTrip(ctx0, testMuxPointReadRequest(state, []byte("cancel-flusher")))
			err0Ch <- callErr
		}()

		select {
		case <-tc.writeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("leader never entered conn.Write")
		}

		go func() {
			_, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("follower-wait")))
			err1Ch <- callErr
		}()

		// Wait until follower has queued into pending.buf.
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			mux.writer.mu.Lock()
			n := len(mux.writer.pending.buf)
			mux.writer.mu.Unlock()
			if n > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}

		cancel0()

		var err0, err1 error
		select {
		case err0 = <-err0Ch:
		case <-time.After(2 * time.Second):
			t.Fatal("flusher hung after ctx cancellation during stalled write")
		}
		select {
		case err1 = <-err1Ch:
		case <-time.After(2 * time.Second):
			t.Fatal("follower hung after flusher cancel tore down stalled conn")
		}

		if !errors.Is(err0, context.Canceled) {
			t.Fatalf("flusher err = %v, want context.Canceled", err0)
		}
		if err1 == nil || errors.Is(err1, context.Canceled) {
			t.Fatalf("follower err = %v, want non-canceled transport error", err1)
		}
		if !mux.Closed() || !tc.closed.Load() {
			t.Fatal("expected mux conn closed after interrupted flush")
		}
	})
}

// expiredUnfiredCtx models a caller context whose deadline instant has passed
// but whose timer has not run yet: the window in which a conn write deadline
// installed from the same instant can already report os.ErrDeadlineExceeded.
type expiredUnfiredCtx struct {
	context.Context
	deadline time.Time
}

func (c expiredUnfiredCtx) Deadline() (time.Time, bool) { return c.deadline, true }

func TestMuxCallerExpiryClassifiesByDeadlineInstant(t *testing.T) {
	past := expiredUnfiredCtx{Context: context.Background(), deadline: time.Now().Add(-time.Millisecond)}
	if past.Err() != nil {
		t.Fatal("test context must model an unfired timer")
	}
	if got := muxCallerExpiry(past); !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("expired deadline with unfired timer = %v, want context.DeadlineExceeded", got)
	}
	future := expiredUnfiredCtx{Context: context.Background(), deadline: time.Now().Add(time.Hour)}
	if got := muxCallerExpiry(future); got != nil {
		t.Fatalf("future deadline = %v, want nil (write timeout belongs to the transport)", got)
	}
	if got := muxCallerExpiry(context.Background()); got != nil {
		t.Fatalf("no deadline = %v, want nil", got)
	}
	canceled, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("caller gone")
	cancel(cause)
	if got := muxCallerExpiry(canceled); !errors.Is(got, cause) {
		t.Fatalf("canceled ctx = %v, want its cause", got)
	}
}

func TestReplicatedMuxClientPendingBufferCapTripsAndCloses(t *testing.T) {
	state := testReplicatedServingState()

	t.Run("many_small_frames_hit_cap", func(t *testing.T) {
		clientRaw, serverRaw := net.Pipe()
		defer serverRaw.Close()
		tc := newDeadlineTrackingConn(clientRaw)

		const capBytes = 1024
		mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
			MaxInFlight:          64,
			WriteTimeout:         10 * time.Second,
			MaxPendingWriteBytes: capBytes,
		})
		if err != nil {
			_ = clientRaw.Close()
			t.Fatal(err)
		}
		defer mux.Close()

		const callers = 32
		errs := make([]error, callers)
		var wg sync.WaitGroup
		wg.Add(callers)

		// Caller 0 enters stalled Write first.
		go func() {
			defer wg.Done()
			_, errs[0] = mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("leader")))
		}()

		select {
		case <-tc.writeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("leader never entered Write")
		}

		// Remaining callers push > capBytes into pending while flusher is blocked.
		for i := 1; i < callers; i++ {
			i := i
			go func() {
				defer wg.Done()
				key := bytes.Repeat([]byte{'a' + byte(i%26)}, 128)
				_, errs[i] = mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, key))
			}()
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("callers hung instead of tripping pending buffer cap")
		}

		if !mux.Closed() || !tc.closed.Load() {
			t.Fatalf("expected mux and conn closed on pending cap trip (muxClosed=%t connClosed=%t)", mux.Closed(), tc.closed.Load())
		}
		if mux.Stats().InFlight != 0 {
			t.Fatalf("in-flight = %d, want 0", mux.Stats().InFlight)
		}

		backpressureCount := 0
		for i, callErr := range errs {
			if callErr == nil {
				t.Fatalf("caller %d got nil error, want backpressure failure", i)
			}
			if errors.Is(callErr, ErrReplicatedMuxWriteBackpressure) {
				backpressureCount++
			}
		}
		if backpressureCount == 0 {
			t.Fatalf("expected at least one ErrReplicatedMuxWriteBackpressure, got errs=%v", errs)
		}

		mux.writer.mu.Lock()
		remPending := len(mux.writer.pending.buf)
		mux.writer.mu.Unlock()
		if remPending != 0 {
			t.Fatalf("pending buffer not cleared after cap failure: len=%d", remPending)
		}
	})

	t.Run("large_scatter_frame_rejected_without_growing_pending", func(t *testing.T) {
		clientRaw, serverRaw := net.Pipe()
		defer serverRaw.Close()
		tc := newDeadlineTrackingConn(clientRaw)

		const capBytes = 4096
		mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
			MaxInFlight:          8,
			WriteTimeout:         10 * time.Second,
			MaxPendingWriteBytes: capBytes,
		})
		if err != nil {
			_ = clientRaw.Close()
			t.Fatal(err)
		}
		defer mux.Close()

		err0Ch := make(chan error, 1)
		go func() {
			_, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("leader")))
			err0Ch <- callErr
		}()
		select {
		case <-tc.writeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("leader never entered Write")
		}

		// Encode a frame larger than replicatedBorrowedCoalesceBytes (16 KiB) to
		// exercise net.Buffers.WriteTo against muxSliceWriter's limit.
		fence := testMuxPointReadRequest(state, []byte("k")).Fence
		largeQuery := bytes.Repeat([]byte{'q'}, 24<<10)
		largeReq := &ReplicatedRequest{
			Operation:     ReplicatedQueryLeader,
			Authority:     serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
			Capability:    serviceauthz.CapabilityDataRead,
			Fence:         fence,
			MaxValueBytes: 64 << 10,
			Query:         largeQuery,
		}
		_, err1 := mux.RoundTrip(context.Background(), largeReq)
		if !errors.Is(err1, ErrReplicatedMuxWriteBackpressure) {
			t.Fatalf("large follower err = %v, want ErrReplicatedMuxWriteBackpressure", err1)
		}
		select {
		case err0 := <-err0Ch:
			if err0 == nil {
				t.Fatal("leader got nil error after follower tripped cap")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader hung after follower tripped pending cap")
		}
		if !mux.Closed() {
			t.Fatal("expected mux closed after large frame cap trip")
		}
	})
}

func TestReplicatedMuxServerStalledWriteReleasesResourcesAndDrains(t *testing.T) {
	state := testReplicatedServingState()

	for _, tc := range []struct {
		name         string
		eofAfterFeed bool
	}{
		{"open_stalled_client", false},
		{"eof_then_stalled_client", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseGoroutines := runtime.NumGoroutine()

			owner := &leaseTrackingMuxOwner{
				muxTestOwner: muxTestOwner{state: state},
				valueLen:     4096,
			}
			server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, 80*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}

			var enc FrameEncoder
			var reqBuf bytes.Buffer
			for i := uint32(1); i <= 4; i++ {
				req := testMuxPointReadRequest(state, []byte(fmt.Sprintf("stall-%d", i)))
				if err := enc.EncodeReplicatedMuxRequest(&reqBuf, i, 0, req); err != nil {
					t.Fatal(err)
				}
			}

			conn := newFeedThenStallWriteConn(reqBuf.Bytes(), tc.eofAfterFeed)
			done := make(chan error, 1)
			go func() {
				done <- server.ServeReplicatedConn(context.Background(), conn)
			}()

			select {
			case <-conn.writeEntered:
			case serveErr := <-done:
				t.Fatalf("server exited before attempting write: %v", serveErr)
			case <-time.After(2 * time.Second):
				t.Fatal("server never reached response write")
			}

			var serveErr error
			select {
			case serveErr = <-done:
			case <-time.After(3 * time.Second):
				_ = conn.Close()
				t.Fatal("server hung indefinitely on stalled client write")
			}

			if serveErr == nil || !errors.Is(serveErr, os.ErrDeadlineExceeded) {
				t.Fatalf("ServeReplicatedConn err = %v, want os.ErrDeadlineExceeded", serveErr)
			}
			if owner.acquired.Load() == 0 {
				t.Fatal("expected at least one ReadPoint lease acquired")
			}
			if active := owner.active.Load(); active != 0 {
				t.Fatalf("leaked response.readLease count = %d (acquired=%d released=%d)",
					active, owner.acquired.Load(), owner.released.Load())
			}
			if used := server.frames.used.Load(); used != 0 {
				t.Fatalf("leaked server.frames budget = %d, want 0", used)
			}
			waitGoroutinesSettle(t, baseGoroutines)
		})
	}
}

func TestReplicatedMuxServerPendingBufferCapClosesStalledConn(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	state := testReplicatedServingState()

	owner := &leaseTrackingMuxOwner{
		muxTestOwner: muxTestOwner{state: state},
		valueLen:     4096,
	}
	// Long requestTimeout (10s) so timeout does not fire first; tight frame
	// budget (16 KiB) caps mc.writer.pending.buf at 16 KiB so stalled responses
	// trip backpressure immediately.
	server, err := NewReplicatedServer(owner, 16<<10, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	var enc FrameEncoder
	var reqBuf bytes.Buffer
	for i := uint32(1); i <= 24; i++ {
		req := testMuxPointReadRequest(state, []byte(fmt.Sprintf("cap-%d", i)))
		if err := enc.EncodeReplicatedMuxRequest(&reqBuf, i, 0, req); err != nil {
			t.Fatal(err)
		}
	}

	conn := newFeedThenStallWriteConn(reqBuf.Bytes(), false)
	done := make(chan error, 1)
	go func() {
		done <- server.ServeReplicatedConn(context.Background(), conn)
	}()

	var serveErr error
	select {
	case serveErr = <-done:
	case <-time.After(3 * time.Second):
		_ = conn.Close()
		t.Fatal("server did not fail fast when pending write buffer cap exceeded")
	}

	if !errors.Is(serveErr, ErrReplicatedMuxWriteBackpressure) {
		t.Fatalf("ServeReplicatedConn err = %v, want ErrReplicatedMuxWriteBackpressure", serveErr)
	}
	if owner.acquired.Load() == 0 {
		t.Fatal("expected ReadPoint leases acquired before backpressure trip")
	}
	if active := owner.active.Load(); active != 0 {
		t.Fatalf("leaked response.readLease count = %d (acquired=%d released=%d)",
			active, owner.acquired.Load(), owner.released.Load())
	}
	if used := server.frames.used.Load(); used != 0 {
		t.Fatalf("leaked server.frames budget = %d, want 0", used)
	}
	waitGoroutinesSettle(t, baseGoroutines)
}

func TestReplicatedMuxIdleKeepalivePreservesConnAcrossWriteTimeout(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		_ = server.ServeLoopbackDevelopment(srvCtx, ln, 16)
	}()
	defer func() {
		srvCancel()
		_ = ln.Close()
		<-srvDone
	}()

	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	tc := newDeadlineTrackingConn(raw)
	mux, err := NewReplicatedMuxConn(tc, ReplicatedMuxOptions{
		MaxInFlight:  16,
		WriteTimeout: 40 * time.Millisecond,
	})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	resp1, err := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("before-idle")))
	if err != nil || !bytes.Equal(resp1.Value, []byte("val:before-idle")) {
		t.Fatalf("first RoundTrip failed: resp=%+v err=%v", resp1, err)
	}

	// Remain completely idle for >3x both client WriteTimeout and server requestTimeout.
	time.Sleep(130 * time.Millisecond)

	// Persistent keepalive connection must remain healthy and serve new requests.
	for i := 0; i < 8; i++ {
		key := []byte(fmt.Sprintf("after-idle-%d", i))
		resp, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, key))
		if callErr != nil || !bytes.Equal(resp.Value, append([]byte("val:"), key...)) {
			t.Fatalf("post-idle RoundTrip %d failed: resp=%+v err=%v", i, resp, callErr)
		}
	}
	if tc.nonZeroDLs.Load() == 0 || tc.zeroDLs.Load() == 0 {
		t.Fatalf("expected both bounded and cleared write deadlines (nonZero=%d zero=%d)",
			tc.nonZeroDLs.Load(), tc.zeroDLs.Load())
	}
}

type pauseAfterFirstWriteConn struct {
	net.Conn
	writeNum      atomic.Int32
	afterWrite1   chan struct{}
	releaseReturn chan struct{}
}

func (c *pauseAfterFirstWriteConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil && c.writeNum.Add(1) == 1 {
		close(c.afterWrite1)
		<-c.releaseReturn
	}
	return n, err
}

func TestReplicatedMuxFlusherCancelHandoffPreservesHealthyConn(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	pc := &pauseAfterFirstWriteConn{
		Conn:          raw,
		afterWrite1:   make(chan struct{}),
		releaseReturn: make(chan struct{}),
	}
	mux, err := NewReplicatedMuxConn(pc, ReplicatedMuxOptions{MaxInFlight: 8})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}

	ctxA, cancelA := context.WithCancel(context.Background())
	errACh := make(chan error, 1)
	go func() {
		_, callErr := mux.RoundTrip(ctxA, testMuxPointReadRequest(state, []byte("leader-a")))
		errACh <- callErr
	}()

	select {
	case <-pc.afterWrite1:
	case <-time.After(2 * time.Second):
		t.Fatal("leader A did not complete first Write")
	}

	// Queue follower B behind leader A while Write #1 has written its bytes
	// cleanly to the wire and is about to return.
	respBCh := make(chan *ReplicatedResponse, 1)
	errBCh := make(chan error, 1)
	go func() {
		resp, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("follower-b")))
		if callErr != nil {
			errBCh <- callErr
			return
		}
		respBCh <- resp
	}()

	dl := time.Now().Add(2 * time.Second)
	for time.Now().Before(dl) {
		mux.writer.mu.Lock()
		n := len(mux.writer.pending.buf)
		mux.writer.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Cancel leader A right as Write #1 returns nil; flushLoopLocked must hand
	// off follower B's queued batch to background drain without killing conn.
	cancelA()
	close(pc.releaseReturn)

	select {
	case errA := <-errACh:
		// Leader A may either observe its already-delivered response or ctx.Canceled.
		if errA != nil && !errors.Is(errA, context.Canceled) {
			t.Fatalf("leader A err = %v, want nil or context.Canceled", errA)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader A hung")
	}

	select {
	case respB := <-respBCh:
		if !bytes.Equal(respB.Value, []byte("val:follower-b")) {
			t.Fatalf("follower B value = %q, want val:follower-b", respB.Value)
		}
	case errB := <-errBCh:
		t.Fatalf("follower B failed despite healthy Write #1 handoff: %v", errB)
	case <-time.After(2 * time.Second):
		t.Fatal("follower B hung")
	}

	// Connection must remain healthy for subsequent RPCs after handoff.
	respC, errC := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("after-handoff")))
	if errC != nil || !bytes.Equal(respC.Value, []byte("val:after-handoff")) {
		t.Fatalf("post-handoff RoundTrip failed: resp=%+v err=%v", respC, errC)
	}

	_ = mux.Close()
	waitGoroutinesSettle(t, baseGoroutines)
}

func TestDecodeReplicatedMuxRequestNilRouteTableCompactFrameNoPanic(t *testing.T) {
	state := testReplicatedServingState()
	req := testMuxPointReadRequest(state, []byte("compact-key"))

	// 1. Valid compact 'C' frame with nonzero handle decoded via DecodeReplicatedMuxRequest
	// (which uses a nil *serverRouteTable) must return a clean protocol error without panicking.
	var enc FrameEncoder
	var compactBuf bytes.Buffer
	if err := enc.EncodeReplicatedMuxCompactRequest(&compactBuf, 11, 7, req); err != nil {
		t.Fatalf("EncodeReplicatedMuxCompactRequest: %v", err)
	}
	streamID, gotReq, err := DecodeReplicatedMuxRequest(bytes.NewReader(compactBuf.Bytes()))
	if err == nil {
		t.Fatalf("DecodeReplicatedMuxRequest(compact, nil routes) succeeded: streamID=%d req=%+v", streamID, gotReq)
	}
	if !errors.Is(err, ErrReplicatedUnknownRouteHandle) {
		t.Fatalf("DecodeReplicatedMuxRequest(compact, nil routes) err = %v, want ErrReplicatedUnknownRouteHandle", err)
	}
	if streamID != 0 || gotReq != nil {
		t.Fatalf("expected zero streamID and nil req on error, got streamID=%d req=%+v", streamID, gotReq)
	}

	// 2. Minimal crafted malformed compact 'C' frame with nonzero handle (10-byte header only).
	var raw [5 + muxCompactHeaderBytes]byte
	raw[0] = tagReplicatedMuxCompact
	binary.BigEndian.PutUint32(raw[1:5], uint32(muxCompactHeaderBytes+4))
	raw[5] = replicatedWireVersion
	binary.BigEndian.PutUint32(raw[6:10], 42) // streamID
	binary.BigEndian.PutUint32(raw[10:14], 9) // nonzero routeHandle
	raw[14] = byte(ReplicatedReadLeader)
	streamID, gotReq, err = DecodeReplicatedMuxRequest(bytes.NewReader(raw[:]))
	if !errors.Is(err, ErrReplicatedUnknownRouteHandle) || streamID != 0 || gotReq != nil {
		t.Fatalf("malformed compact frame decode = (%d, %+v, %v), want (0, nil, ErrReplicatedUnknownRouteHandle)",
			streamID, gotReq, err)
	}

	// 3. Direct decodeReplicatedMuxRequestInto with nil route table fails closed cleanly.
	decoded, _, _, _, decErr := decodeReplicatedMuxRequestInto(bytes.NewReader(raw[:]), nil, nil, nil, false)
	if decErr != nil {
		t.Fatalf("decodeReplicatedMuxRequestInto(nil routes) unexpected err: %v", decErr)
	}
	if !decoded.unknownHandle || decoded.streamID != 42 || decoded.routeHandle != 9 || decoded.request != nil {
		t.Fatalf("unexpected decoded result: %+v", decoded)
	}

	// 4. Nil *serverRouteTable methods must never panic.
	var nilRoutes *serverRouteTable
	if _, ok := nilRoutes.lookup(7); ok {
		t.Fatal("nil route table lookup returned ok=true")
	}
	if nilRoutes.register(7, routeKeyFromRequest(req)) {
		t.Fatal("nil route table register returned true")
	}
	nilRoutes.evict(7)
}

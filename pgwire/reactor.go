//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"encoding/binary"
	"io"
	"math"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type reactorEventKind uint8

const (
	reactorEventWake reactorEventKind = iota
	reactorEventRead
	reactorEventWrite
	reactorEventClose
)

const (
	reactorScratchSize     = 64 << 10
	reactorMaxIdleTickMS   = 100
	reactorMinIdleTimeout  = 200 * time.Millisecond
	reactorQueueCap        = 512
	reactorTimeoutWaitStep = 100
)

type reactorTimeoutErr struct{}

func (reactorTimeoutErr) Error() string   { return "i/o timeout" }
func (reactorTimeoutErr) Timeout() bool   { return true }
func (reactorTimeoutErr) Temporary() bool { return true }

func defaultReactorShards() int {
	p := runtime.GOMAXPROCS(0)
	if p >= 4 {
		return 4
	}
	if p <= 0 {
		return 1
	}
	return p
}

func reactorDeadlineToNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	if t.Before(time.Unix(0, 1)) {
		return 1
	}
	if t.Year() > 2260 {
		return math.MaxInt64
	}
	return t.UnixNano()
}

// reactorPool owns N sharded kqueue/epoll event loops driving idle and hot
// read-only PGv3 connections with zero per-connection goroutines and zero
// LockOSThread pinning.
type reactorPool struct {
	mu     sync.RWMutex
	shards []*reactorShard
	wg     sync.WaitGroup
	closed atomic.Bool
}

func newReactorPool(n int) *reactorPool {
	if n <= 0 {
		n = defaultReactorShards()
	}
	p := &reactorPool{
		shards: make([]*reactorShard, 0, n),
	}
	for range n {
		poller, err := newReactorPoller()
		if err != nil {
			p.close()
			return nil
		}
		sh := &reactorShard{
			pool:   p,
			poller: poller,
			addCh:  make(chan *reactorConn, reactorQueueCap),
			conns:  make(map[int]*reactorConn, 64),
		}
		p.shards = append(p.shards, sh)
	}
	for _, sh := range p.shards {
		p.wg.Add(1)
		go sh.run()
	}
	return p
}

func (p *reactorPool) close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed.Swap(true) {
		p.mu.Unlock()
		p.wg.Wait()
		return
	}
	shards := p.shards
	p.mu.Unlock()
	for _, sh := range shards {
		sh.poller.wake()
	}
	p.wg.Wait()
}

// handOff transfers an authenticated, idle plain *net.TCPConn or *net.UnixConn
// out of Go's netpoller onto a sharded kqueue/epoll reactor.
//
// Returns true when ownership of sess, its Server registry slot, and its
// Server.wg reference has transferred to the reactor.
func (p *reactorPool) handOff(sess *session, origConn net.Conn) bool {
	if p == nil || p.closed.Load() || sess == nil || sess.server == nil || origConn == nil {
		return false
	}
	if sess.r == nil || sess.w == nil || sess.r.buffered() != 0 || sess.w.bw.Buffered() != 0 {
		return false
	}
	if sess.notifyListenCount > 0 || sess.terminated || sess.failed || len(sess.directPending) != 0 {
		return false
	}
	if sess.idleSessionTimeout > 0 && sess.idleSessionTimeout < reactorMinIdleTimeout {
		return false
	}
	if sess.server.opts.ReadTimeout > 0 && sess.server.opts.ReadTimeout < reactorMinIdleTimeout {
		return false
	}
	var isTCP bool
	switch origConn.(type) {
	case *net.TCPConn:
		isTCP = true
	case *net.UnixConn:
	default:
		return false
	}
	sc, ok := origConn.(syscall.Conn)
	if !ok {
		return false
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	dupFD := -1
	var dupErr error
	if err := raw.Control(func(fd uintptr) {
		dupFD, dupErr = unix.Dup(int(fd))
	}); err != nil || dupErr != nil || dupFD < 0 {
		if dupFD >= 0 {
			_ = unix.Close(dupFD)
		}
		return false
	}
	unix.CloseOnExec(dupFD)
	if err := unix.SetNonblock(dupFD, true); err != nil {
		_ = unix.Close(dupFD)
		return false
	}
	if isTCP {
		_ = unix.SetsockoptInt(dupFD, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1)
	}
	localAddr := origConn.LocalAddr()
	remoteAddr := origConn.RemoteAddr()

	shard := p.shards[dupFD%len(p.shards)]
	rc := &reactorConn{
		fd:         dupFD,
		shard:      shard,
		sess:       sess,
		localAddr:  localAddr,
		remoteAddr: remoteAddr,
	}
	if sess.idleSessionTimeout > 0 {
		rc.idleDeadlineNS = time.Now().Add(sess.idleSessionTimeout).UnixNano()
	}

	// Acquire p.mu.RLock across closed check + transferConnToReactor + enqueue
	// so p.close() can never exit leaving an orphaned rc in addCh.
	p.mu.RLock()
	if p.closed.Load() {
		p.mu.RUnlock()
		_ = unix.Close(dupFD)
		return false
	}
	if !sess.server.transferConnToReactor(sess, origConn, rc) {
		p.mu.RUnlock()
		_ = unix.Close(dupFD)
		return false
	}

	// Unregister origConn's FD from Go's runtime netpoller immediately.
	_ = origConn.Close()

	// Bind session transport to rc (reusing existing 4 KiB / 8 KiB buffers)
	// and release idle startup scratch to keep per-connection RSS low.
	if len(sess.r.buf) == 0 && cap(sess.r.buf) > 0 {
		sess.r.buf = nil
	}
	if len(sess.w.buf) == 0 && cap(sess.w.buf) > 0 {
		sess.w.buf = nil
	}
	sess.handedOff = true
	sess.conn = rc
	sess.r.br.Reset(rc)
	sess.w.bw.Reset(rc)
	sess.w.beforeWrite = func() {
		if sess.replyWaiter != nil {
			sess.replyWaiter.AwaitReply()
		}
		sess.refreshWriteDeadline(rc, sess.server.opts.WriteTimeout)
	}

	shard.enqueue(rc)
	p.mu.RUnlock()
	return true
}

type reactorShard struct {
	pool   *reactorPool
	poller *reactorPoller
	addCh  chan *reactorConn
	conns  map[int]*reactorConn
	rxBuf  [reactorScratchSize]byte
	txBuf  [reactorScratchSize]byte
}

func (sh *reactorShard) enqueue(rc *reactorConn) {
	sh.addCh <- rc
	sh.poller.wake()
}

func (sh *reactorShard) drainAddCh() {
	for {
		select {
		case rc := <-sh.addCh:
			if rc.closed.Load() || sh.pool.closed.Load() {
				go rc.finalize()
				continue
			}
			sh.conns[rc.fd] = rc
			if rc.txRing != nil && !rc.txRing.IsEmpty() {
				sh.poller.queueWrite(rc.fd)
			} else {
				sh.poller.queueRead(rc.fd)
			}
		default:
			return
		}
	}
}

func (sh *reactorShard) nextTimeoutMS() int {
	if len(sh.conns) == 0 {
		return -1
	}
	nowNS := time.Now().UnixNano()
	var earliest int64
	for _, rc := range sh.conns {
		if dl := rc.idleDeadlineNS; dl != 0 {
			if dl <= nowNS {
				return 0
			}
			if earliest == 0 || dl < earliest {
				earliest = dl
			}
		}
	}
	if earliest == 0 {
		return -1
	}
	remMS := int((earliest - nowNS + 999999) / 1e6)
	if remMS < 1 {
		remMS = 1
	}
	if remMS > reactorMaxIdleTickMS {
		remMS = reactorMaxIdleTickMS
	}
	return remMS
}

func (sh *reactorShard) expireIdle() {
	nowNS := time.Now().UnixNano()
	for fd, rc := range sh.conns {
		if dl := rc.idleDeadlineNS; dl != 0 && nowNS >= dl {
			delete(sh.conns, fd)
			go sh.runWorker(rc, nil, true)
		}
	}
}

func (sh *reactorShard) run() {
	defer sh.pool.wg.Done()
	defer sh.poller.close()
	for {
		sh.drainAddCh()
		if sh.pool.closed.Load() {
			for fd, rc := range sh.conns {
				delete(sh.conns, fd)
				rc.Shutdown()
				go rc.finalize()
			}
			sh.drainAddCh()
			if len(sh.conns) == 0 {
				return
			}
		}
		timeoutMS := sh.nextTimeoutMS()
		n, err := sh.poller.wait(timeoutMS)
		if err != nil {
			for fd, rc := range sh.conns {
				delete(sh.conns, fd)
				rc.Shutdown()
				go rc.finalize()
			}
			return
		}
		for i := range n {
			fd, kind := sh.poller.eventAt(i)
			if kind == reactorEventWake {
				continue
			}
			rc, ok := sh.conns[fd]
			if !ok {
				continue
			}
			if rc.closed.Load() || kind == reactorEventClose {
				delete(sh.conns, fd)
				go rc.finalize()
				continue
			}
			if kind == reactorEventWrite {
				sh.handleWrite(rc)
			} else if kind == reactorEventRead {
				sh.handleRead(rc)
			}
		}
		if timeoutMS == 0 || len(sh.conns) > 0 {
			sh.expireIdle()
		}
	}
}

func (sh *reactorShard) handleWrite(rc *reactorConn) {
	if rc.txRing == nil || rc.txRing.IsEmpty() {
		if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
			delete(sh.conns, rc.fd)
			go sh.runWorker(rc, nil, false)
			return
		}
		sh.poller.queueRead(rc.fd)
		return
	}
	for !rc.txRing.IsEmpty() {
		chunk := rc.txRing.PeekContiguous()
		wn, werr := unix.Write(rc.fd, chunk)
		if wn > 0 {
			rc.txRing.Discard(wn)
		}
		if werr == nil {
			if wn < len(chunk) {
				sh.poller.queueWrite(rc.fd)
				return
			}
			continue
		}
		if werr == unix.EINTR {
			continue
		}
		if werr == unix.EAGAIN || werr == unix.EWOULDBLOCK {
			sh.poller.queueWrite(rc.fd)
			return
		}
		delete(sh.conns, rc.fd)
		go rc.finalize()
		return
	}
	if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
		delete(sh.conns, rc.fd)
		go sh.runWorker(rc, nil, false)
		return
	}
	sh.poller.queueRead(rc.fd)
}

func (sh *reactorShard) handleRead(rc *reactorConn) {
	var data []byte
	if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
		rn, rerr := unix.Read(rc.fd, sh.rxBuf[:])
		if rn > 0 {
			rc.rxRing.Write(sh.rxBuf[:rn])
		} else if rn == 0 || (rerr != nil && rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
			delete(sh.conns, rc.fd)
			go rc.finalize()
			return
		}
		data = rc.rxRing.DrainInto(sh.rxBuf[:0])
	} else {
		rn, rerr := unix.Read(rc.fd, sh.rxBuf[:])
		if rn == 0 {
			delete(sh.conns, rc.fd)
			go rc.finalize()
			return
		}
		if rn < 0 {
			if rerr == unix.EAGAIN || rerr == unix.EWOULDBLOCK || rerr == unix.EINTR {
				sh.poller.queueRead(rc.fd)
				return
			}
			delete(sh.conns, rc.fd)
			go rc.finalize()
			return
		}
		data = sh.rxBuf[:rn]
	}

	if rc.sess.idleSessionTimeout > 0 {
		rc.idleDeadlineNS = time.Now().Add(rc.sess.idleSessionTimeout).UnixNano()
	}

	// Fast inline path: drain single or back-to-back pipelined requests
	// straight into sh.txBuf (supports both VDB1 native binary and PGv3).
	out := sh.txBuf[:0]
	pos := 0
	if rc.sess.binaryMode {
		for pos < len(data) {
			nextOut, used, ok := rc.sess.tryBinaryExecInline(data[pos:], out)
			if !ok {
				break
			}
			out = nextOut
			pos += used
		}
	} else {
		for pos+5 <= len(data) && data[pos] == msgBind {
			msgLen := int(binary.BigEndian.Uint32(data[pos+1 : pos+5]))
			if msgLen < 4 {
				break
			}
			bindEnd := pos + 1 + msgLen
			if bindEnd+fusedExecuteSyncLen > len(data) {
				break
			}
			if !fusedTailMatches(data[bindEnd:]) {
				break
			}
			nextOut, ok := rc.sess.tryFusedBindExecuteSyncInline(data[pos+5:bindEnd], out)
			if !ok {
				break
			}
			out = nextOut
			pos = bindEnd + fusedExecuteSyncLen
		}
	}

	if len(out) > 0 {
		wn, werr := unix.Write(rc.fd, out)
		if wn < 0 {
			wn = 0
		}
		if werr != nil && werr != unix.EAGAIN && werr != unix.EWOULDBLOCK && werr != unix.EINTR {
			delete(sh.conns, rc.fd)
			go rc.finalize()
			return
		}
		if wn < len(out) {
			if rc.txRing == nil {
				rc.txRing = new(reactorRing)
			}
			rc.txRing.Write(out[wn:])
			if pos < len(data) {
				if rc.rxRing == nil {
					rc.rxRing = new(reactorRing)
				}
				rc.rxRing.Write(data[pos:])
			}
			sh.poller.queueWrite(rc.fd)
			return
		}
		if pos == len(data) {
			// Full inline hit with zero remaining bytes: batch EVFILT_READ re-arm
			// into sh.poller.changes for the next Kevent/EpollWait syscall.
			sh.poller.queueRead(rc.fd)
			return
		}
	}

	// Inline miss (write DML, Parse, SimpleQuery, partial/pipelined frame,
	// Terminate, LISTEN, or streaming SELECT): fd is already disarmed by
	// EV_ONESHOT/EPOLLONESHOT. Stage unread bytes directly into rxRing with
	// zero extra allocation and hand off to an unpinned Go worker.
	delete(sh.conns, rc.fd)
	if pos < len(data) {
		if rc.rxRing == nil {
			rc.rxRing = new(reactorRing)
		}
		rc.rxRing.Write(data[pos:])
	}
	go sh.runWorker(rc, nil, false)
}

func (sh *reactorShard) runWorker(rc *reactorConn, initial []byte, expired bool) {
	sess := rc.sess
	if expired {
		err := sess.timeoutError(waitIdleSession)
		sess.die(err)
		rc.finalize()
		return
	}
	if len(initial) > 0 {
		if rc.rxRing == nil {
			rc.rxRing = new(reactorRing)
		}
		rc.rxRing.Write(initial)
	}
	for {
		if rc.closed.Load() || sh.pool.closed.Load() {
			rc.finalize()
			return
		}
		if !sess.runOneReactorTurn() {
			rc.finalize()
			return
		}
		// Return to the reactor pool once clean and idle with empty buffers.
		txStatus := sess.transactionStatus()
		if txStatus == statusIdle &&
			!sess.failed &&
			!sess.terminated &&
			len(sess.directPending) == 0 &&
			sess.w.bw.Buffered() == 0 &&
			sess.r.buffered() == 0 &&
			(rc.rxRing == nil || rc.rxRing.IsEmpty()) &&
			(rc.txRing == nil || rc.txRing.IsEmpty()) &&
			sess.notifyListenCount == 0 &&
			!sess.notifyPending.Load() &&
			!rc.closed.Load() &&
			!sh.pool.closed.Load() {
			if sess.idleSessionTimeout > 0 {
				rc.idleDeadlineNS = time.Now().Add(sess.idleSessionTimeout).UnixNano()
			} else {
				rc.idleDeadlineNS = 0
			}
			sh.enqueue(rc)
			return
		}
		if sess.terminated || rc.closed.Load() || sh.pool.closed.Load() {
			rc.finalize()
			return
		}
		// If still holding unread bytes, active tx, or LISTEN state, continue
		// directly on this unpinned worker goroutine using reactorConn's Poll.
	}
}

// reactorConn adapts a reactor-owned nonblocking FD to net.Conn for unpinned
// worker fallback reads/writes and Server.conns accounting.
type reactorConn struct {
	fd         int
	shard      *reactorShard
	sess       *session
	localAddr  net.Addr
	remoteAddr net.Addr

	rxRing *reactorRing
	txRing *reactorRing

	idleDeadlineNS  int64
	readDeadlineNS  atomic.Int64
	writeDeadlineNS atomic.Int64

	closeMu    sync.Mutex
	fdClosed   bool
	closed     atomic.Bool
	closedOnce sync.Once
}

func (rc *reactorConn) Shutdown() {
	rc.closed.Store(true)
	rc.closeMu.Lock()
	if !rc.fdClosed {
		_ = unix.Shutdown(rc.fd, unix.SHUT_RDWR)
	}
	rc.closeMu.Unlock()
}

func (rc *reactorConn) finalize() {
	rc.closedOnce.Do(func() {
		rc.closed.Store(true)
		rc.closeMu.Lock()
		if !rc.fdClosed {
			_ = unix.Close(rc.fd)
			rc.fdClosed = true
		}
		rc.closeMu.Unlock()
		if rc.sess != nil {
			rc.sess.release()
			if srv := rc.sess.server; srv != nil {
				srv.unregister(rc.sess)
				srv.releaseConnection(rc)
				srv.wg.Done()
			}
		}
	})
}

func (rc *reactorConn) Close() error {
	rc.Shutdown()
	return nil
}

func (rc *reactorConn) waitTimeoutMS(dl int64) (int, bool) {
	if dl == 0 {
		return reactorTimeoutWaitStep, false
	}
	rem := dl - time.Now().UnixNano()
	if rem <= 0 {
		return 0, true
	}
	ms := int((rem + 999999) / 1e6)
	if ms < 1 {
		ms = 1
	}
	if ms > reactorTimeoutWaitStep {
		ms = reactorTimeoutWaitStep
	}
	return ms, false
}

func (rc *reactorConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
		return rc.rxRing.Read(b), nil
	}
	if rc.closed.Load() {
		return 0, net.ErrClosed
	}
	for {
		n, err := unix.Read(rc.fd, b)
		if err == nil {
			if n == 0 {
				return 0, io.EOF
			}
			return n, nil
		}
		if err == unix.EINTR {
			continue
		}
		if err != unix.EAGAIN && err != unix.EWOULDBLOCK {
			if rc.closed.Load() {
				return 0, net.ErrClosed
			}
			return 0, err
		}
		if rc.closed.Load() {
			return 0, net.ErrClosed
		}
		ms, expired := rc.waitTimeoutMS(rc.readDeadlineNS.Load())
		if expired {
			return 0, reactorTimeoutErr{}
		}
		if _, perr := reactorPollFD(rc.fd, reactorPollRead, ms); perr != nil {
			return 0, perr
		}
	}
}

func (rc *reactorConn) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if rc.closed.Load() {
		return 0, net.ErrClosed
	}
	written := 0
	for written < len(b) {
		n, err := unix.Write(rc.fd, b[written:])
		if n > 0 {
			written += n
		}
		if err == nil {
			continue
		}
		if err == unix.EINTR {
			continue
		}
		if err != unix.EAGAIN && err != unix.EWOULDBLOCK {
			if rc.closed.Load() {
				return written, net.ErrClosed
			}
			return written, err
		}
		if rc.closed.Load() {
			return written, net.ErrClosed
		}
		ms, expired := rc.waitTimeoutMS(rc.writeDeadlineNS.Load())
		if expired {
			return written, reactorTimeoutErr{}
		}
		if _, perr := reactorPollFD(rc.fd, reactorPollWrite, ms); perr != nil {
			return written, perr
		}
	}
	return written, nil
}

func (rc *reactorConn) LocalAddr() net.Addr  { return rc.localAddr }
func (rc *reactorConn) RemoteAddr() net.Addr { return rc.remoteAddr }

func (rc *reactorConn) SetDeadline(t time.Time) error {
	ns := reactorDeadlineToNano(t)
	rc.readDeadlineNS.Store(ns)
	rc.writeDeadlineNS.Store(ns)
	return nil
}

func (rc *reactorConn) SetReadDeadline(t time.Time) error {
	rc.readDeadlineNS.Store(reactorDeadlineToNano(t))
	return nil
}

func (rc *reactorConn) SetWriteDeadline(t time.Time) error {
	rc.writeDeadlineNS.Store(reactorDeadlineToNano(t))
	return nil
}

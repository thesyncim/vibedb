//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/reactor"
	"golang.org/x/sys/unix"
)

func (s *session) drainInlineFrames(data, out []byte) ([]byte, int) {
	if s.binaryMode {
		return s.drainBinaryInlineFrames(data, out)
	}
	pos := 0
	for pos+5 <= len(data) {
		tag := data[pos]
		if tag != msgBind && tag != msgQuery && tag != msgParse {
			break
		}
		start, answered := pos, len(out)
		if tag == msgParse {
			parse := s.parseAgain(data[pos:])
			if parse == 0 {
				nextOut, consumed, ok := s.tryInlineSharedParseBindExec(data[pos:], out)
				if !ok {
					return out, start
				}
				out = nextOut
				pos += consumed
				continue
			}
			if pos += parse; pos+5 > len(data) || data[pos] != msgBind {
				return out, start
			}
			tag = msgBind
			out = append(out, frameParseComplete[:]...)
		}
		msgLen := int(binary.BigEndian.Uint32(data[pos+1 : pos+5]))
		if msgLen < 4 {
			return out[:answered], start
		}
		bindEnd := pos + 1 + msgLen
		if bindEnd > len(data) {
			return out[:answered], start
		}
		if tag == msgQuery {
			text := data[pos+5 : bindEnd]
			end := len(text) - 1
			if end < 0 || bytes.IndexByte(text, 0) != end {
				return out[:answered], start
			}
			nextOut, ok := s.appendShaped(byteview.String(text[:end]), out)
			if !ok {
				return out[:answered], start
			}
			out, pos = nextOut, bindEnd
			continue
		}
		tail, describe := fusedSelectTail(data[bindEnd:])
		if tail == 0 {
			return out[:answered], start
		}
		nextOut, ok := s.tryFusedBindExecuteSyncInline(data[pos+5:bindEnd], out, describe)
		if !ok {
			return out[:answered], start
		}
		out = nextOut
		pos = bindEnd + tail
	}
	return out, pos
}

func bufferReactorRing(dst **reactorRing, data []byte) {
	if len(data) == 0 {
		return
	}
	if *dst == nil {
		*dst = new(reactorRing)
	}
	(*dst).Write(data)
}

func (rc *reactorConn) bufferUnread(data []byte)       { bufferReactorRing(&rc.rxRing, data) }
func (rc *reactorConn) bufferPendingWrite(data []byte) { bufferReactorRing(&rc.txRing, data) }

func (rc *reactorConn) resetIdleDeadline() {
	if rc.sess.idleSessionTimeout > 0 {
		rc.idleDeadlineNS = time.Now().Add(rc.sess.idleSessionTimeout).UnixNano()
	} else {
		rc.idleDeadlineNS = 0
	}
}

func (rc *reactorConn) isCleanIdle(sh *reactorShard) bool {
	sess := rc.sess
	return sess.transactionStatus() == statusIdle &&
		!sess.failed &&
		!sess.terminated &&
		len(sess.directPending) == 0 &&
		sess.w.buffered() == 0 &&
		sess.r.buffered() == 0 &&
		(rc.rxRing == nil || rc.rxRing.IsEmpty()) &&
		(rc.txRing == nil || rc.txRing.IsEmpty()) &&
		sess.notifyListenCount == 0 &&
		!sess.notifyPending.Load() &&
		!rc.closed.Load() &&
		!sh.pool.closed.Load()
}

func (sh *reactorShard) processReadData(rc *reactorConn, data []byte) bool {
	if rc.sess.idleSessionTimeout > 0 {
		rc.idleDeadlineNS = time.Now().Add(rc.sess.idleSessionTimeout).UnixNano()
	}

	// Fast inline path: drain single or back-to-back pipelined requests
	// straight into sh.txBuf (supports both VDB1 native binary and PGv3).
	out, pos := rc.sess.drainInlineFrames(data, sh.ensureTxBuf())

	if len(out) > 0 {
		wn, werr := unix.Write(rc.fd, out)
		if wn < 0 {
			wn = 0
		}
		if werr != nil && werr != unix.EAGAIN && werr != unix.EWOULDBLOCK && werr != unix.EINTR {
			sh.saveTxBuf(out)
			sh.detachConn(rc)
			go rc.finalize()
			return false
		}
		if wn < len(out) {
			rc.bufferPendingWrite(out[wn:])
			sh.saveTxBuf(out)
			rc.bufferUnread(data[pos:])
			sh.setConnWrite(rc)
			return false
		}
		if pos == len(data) {
			sh.saveTxBuf(out)
			// Full inline hit with zero remaining bytes: EVFILT_READ/EPOLLIN
			// stays persistently armed with zero kernel filter mutation.
			return true
		}
	}
	sh.saveTxBuf(out)

	// Inline miss (write DML, Parse, SimpleQuery, partial/pipelined frame,
	// Terminate, LISTEN, or streaming SELECT): synchronously disarm the fd
	// from kqueue/epoll before spawning the unpinned Go worker so reactor and
	// worker never touch the same fd concurrently.
	sh.detachConn(rc)
	rc.bufferUnread(data[pos:])
	rc.startWorker()
	return false
}

const (
	reactorStickyProbeCap = 4 << 10
	reactorStickyRecheck  = 32
	// Allow a short read burst between writes. A sustained read-only
	// connection returns to the shard even if it never goes idle.
	reactorStickyReadLimit = 16

	// A worker keeps an idle connection for at least reactorStickyWait. The
	// deadline moves reactorStickySlack at a time, not for every request.
	reactorStickyWait  = 5 * time.Millisecond
	reactorStickySlack = 15 * time.Millisecond
)

// A connection leases both buffers on its first worker read. Only the
// disarmed socket's current worker can borrow them. A handoff copies
// unfinished bytes to the rings and leaves the lease on the connection.
// Finalization returns it after the last socket operation has completed.
type reactorStickyScratch struct {
	rx, tx [reactorStickyProbeCap]byte
}

var reactorStickyPool scratchlease.Pool[reactorStickyScratch]

func (rc *reactorConn) workerBuffers() *reactorStickyScratch {
	if rc.buffers == nil {
		rc.buffers = reactorStickyPool.Get()
		if rc.buffers == nil {
			rc.buffers = new(reactorStickyScratch)
		}
	}
	return rc.buffers
}

type stickyAction uint8

const (
	stickyMiss stickyAction = iota // neither decoder consumed the first frame
	stickyNext
	stickyBuffered // the worker must consume the unread tail
	stickyRearm    // return to the shard for output or continued reads
	stickyClose
)

type stickyBurst struct {
	readFirst bool
	wrote     bool
	reads     int
}

// Try the preceding operation first. Only a miss can pass the bytes to
// the second decoder. A partial hit already committed its prefix.
func (b *stickyBurst) step(rc *reactorConn, data, dst []byte) stickyAction {
	if b.readFirst {
		if action := b.read(rc, data, dst); action != stickyMiss {
			return action
		}
	}
	consumed, ok, alive := rc.sess.tryInlineDML(data, rc)
	if !alive {
		return stickyClose
	}
	if ok {
		if consumed == len(data) {
			b.wrote = true
			b.reads = 0
			b.readFirst = false
			return stickyNext
		}
		rc.bufferUnread(data[consumed:])
		return stickyBuffered
	}
	if !b.readFirst {
		return b.read(rc, data, dst)
	}
	return stickyMiss
}

func (b *stickyBurst) read(rc *reactorConn, data, dst []byte) stickyAction {
	if rc.txRing != nil && !rc.txRing.IsEmpty() {
		return stickyMiss
	}
	out, pos := rc.sess.drainInlineFrames(data, dst[:0])
	if len(out) == 0 {
		return stickyMiss
	}
	wn, err := unix.Write(rc.fd, out)
	if err != nil && err != unix.EAGAIN && err != unix.EWOULDBLOCK && err != unix.EINTR {
		return stickyClose
	}
	if wn < len(out) {
		rc.bufferPendingWrite(out[max(0, wn):])
		rc.bufferUnread(data[pos:])
		return stickyRearm
	}
	if pos < len(data) {
		rc.bufferUnread(data[pos:])
		return stickyBuffered
	}
	b.reads++
	if b.reads >= reactorStickyReadLimit || !rc.isCleanIdle(rc.shard) {
		return stickyRearm
	}
	b.readFirst = true
	return stickyNext
}

func (s *session) tryInlineDML(data []byte, rc *reactorConn) (consumed int, handled bool, alive bool) {
	if s.binaryMode {
		return s.tryBinaryDMLInline(data, rc)
	}
	return s.tryFusedWritesInline(data)
}

// trySimpleQueryDirect executes a single complete simple-protocol 'Q' frame
// directly from the worker's receive buffer, avoiding rxRing writes,
// rxRing->bufio.Reader copies, and runOneReactorTurn bounces.
//
// Returns (stayInline, handled, alive):
//   - handled == false: fall back to rxRing + runOneReactorTurn.
//   - alive == false:   session ended or errored; caller must finalize rc.
//   - stayInline == true:  session remains clean and idle; loop in stickyWaitOrInline.
//   - stayInline == false: continue on this worker via runOneReactorTurn.
func (sh *reactorShard) trySimpleQueryDirect(rc *reactorConn, sess *session, data []byte) (stayInline, handled, alive bool) {
	if sess.binaryMode || !rc.isCleanIdle(sh) {
		return false, false, true
	}
	if len(data) < 6 || data[0] != msgQuery {
		return false, false, true
	}
	msgLen := int(binary.BigEndian.Uint32(data[1:5]))
	if msgLen < 5 || 1+msgLen != len(data) || msgLen-4 > maxMessageBody {
		return false, false, true
	}
	body := data[5:]
	end := len(body) - 1
	if bytes.IndexByte(body, 0) != end {
		return false, false, true
	}
	// Probe the simple-query cache directly in the worker buffer before allocating
	// string(body[:end]). On an exact hit, hit.sql is an owned immutable string
	// equal to body[:end], preserving pg_stat_activity and stmtStats semantics.
	var sql string
	if hit := sess.cachedSimpleBytes(body[:end], false); hit != nil {
		sql = hit.sql
	} else {
		sql = string(body[:end])
	}
	sess.r.addReceived(int64(len(data)))
	sess.endImplicitTransaction()
	sess.stampMessage()
	sess.recordActivityQuery(sql)
	err := sess.simpleQuery(sql)
	sess.endImplicitTransaction()
	if err != nil {
		sess.endErr = sess.endWith(err)
		return false, true, false
	}
	if sess.terminated {
		return false, true, false
	}
	if sess.transactionTimeout > 0 && sess.wasTransactionTimeout() {
		sess.endErr = sess.endTimedOutTransaction()
		return false, true, false
	}
	if rc.isCleanIdle(sh) {
		rc.resetIdleDeadline()
		return true, true, true
	}
	return false, true, true
}

// stickyWaitOrInline retains the worker and socket waiter across writes
// and short runs of reads. Only a complete reply with no pending bytes
// can continue inline. An idle deadline always returns control to the shard.
//
// Returns (toReactor, alive):
//   - (false, false): connection EOF/error/closed; caller must finalize rc.
//   - (true, true):   return rc to the reactor shard and exit the worker.
//   - (false, true):  next request is ready on rc; continue on this worker.
func (sh *reactorShard) stickyWaitOrInline(rc *reactorConn, sess *session, probeInline bool) (toReactor, alive, keepProbe bool) {
	work := rc.workerBuffers()
	rxBuf := work.rx[:]
	burst := stickyBurst{readFirst: probeInline}
	for {
		if rc.closed.Load() || sh.pool.closed.Load() || sess.notifyPending.Load() {
			return true, true, false
		}
		var rn int
		var rerr error
		gotRead := false
		if sh.pool.activeConns.Load() <= reactorSoloMaxConns {
			deadline := time.Now().Add(reactorSoloSpinBudget)
			for spin := 0; ; spin++ {
				if spin&reactorSoloSpinCheckMod == 0 {
					if rc.closed.Load() || sh.pool.closed.Load() || sess.notifyPending.Load() {
						return true, true, false
					}
					if sh.pool.activeConns.Load() > reactorSoloMaxConns || (spin > 0 && !time.Now().Before(deadline)) {
						break
					}
				}
				rn, rerr = unix.Read(rc.fd, rxBuf[:])
				if rn != -1 || (rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
					gotRead = true
					break
				}
			}
		}
		if !gotRead {
			w, err := rc.waiter()
			if err != nil {
				return false, false, false
			}
			now := time.Now()
			until := w.ReadDeadline()
			if until.Sub(now) < reactorStickyWait {
				until = now.Add(reactorStickyWait + reactorStickySlack)
			}
			if rc.idleDeadlineNS != 0 {
				idle := time.Unix(0, rc.idleDeadlineNS)
				if !idle.After(now) {
					return true, true, false
				}
				if idle.Before(until) {
					until = idle
				}
			}
			rn, rerr = w.Read(rxBuf[:], until)
			if rerr == os.ErrDeadlineExceeded || rc.closed.Load() || sh.pool.closed.Load() {
				return true, true, false
			}
			if rerr != nil {
				return false, false, false
			}
		}
		if rn == 0 {
			return false, false, false
		}
		if rn < 0 {
			if rerr == unix.EAGAIN || rerr == unix.EWOULDBLOCK || rerr == unix.EINTR {
				continue
			}
			return false, false, false
		}
		if sess.idleSessionTimeout > 0 {
			rc.idleDeadlineNS = time.Now().Add(sess.idleSessionTimeout).UnixNano()
		}
		data := rxBuf[:rn:rn]
		if rn < len(rxBuf) {
			switch burst.step(rc, data, work.tx[:]) {
			case stickyNext:
				continue
			case stickyBuffered:
				return false, true, false
			case stickyRearm:
				return true, true, false
			case stickyClose:
				return false, false, false
			}
		}
		if len(data) >= 6 && data[0] == msgQuery {
			if stayInline, ok, alive := sh.trySimpleQueryDirect(rc, sess, data); ok {
				if !alive {
					return false, false, false
				}
				if stayInline {
					continue
				}
				return false, true, false
			}
		}
		keep := !burst.wrote && (data[0] == msgParse || data[0] == msgDescribe || data[0] == msgClose)
		rc.bufferUnread(data)
		return false, true, keep
	}
}

func (rc *reactorConn) expire() {
	sess := rc.sess
	sess.endErr = sess.die(sess.timeoutError(waitIdleSession))
	rc.finalize()
}

// Only the owning shard can dispatch a disarmed socket. Bind the entry
// point on its first miss and reuse it across subsequent worker handoffs.
func (rc *reactorConn) startWorker() {
	if rc.worker == nil {
		rc.worker = rc.runWorker
	}
	go rc.worker()
}

func (rc *reactorConn) runWorker() {
	sh, sess := rc.shard, rc.sess
	missStreak := 0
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
		if rc.isCleanIdle(sh) {
			rc.resetIdleDeadline()
			probeInline := missStreak == 0 || missStreak%reactorStickyRecheck == 0
			toReactor, alive, keepProbe := sh.stickyWaitOrInline(rc, sess, probeInline)
			if !alive {
				rc.finalize()
				return
			}
			if !toReactor {
				if keepProbe {
					missStreak = 0
				} else {
					missStreak++
				}
				continue
			}
			sh.requeue(rc)
			return
		}
		missStreak = 0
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

	rxRing  *reactorRing
	txRing  *reactorRing
	wait    *reactor.Waiter
	buffers *reactorStickyScratch

	worker          func()
	armed           reactorArmState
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
			if rc.wait != nil {
				_ = rc.wait.Close()
				rc.wait = nil
			} else {
				_ = unix.Close(rc.fd)
			}
			rc.fdClosed = true
		}
		rc.closeMu.Unlock()
		if rc.buffers != nil {
			reactorStickyPool.Put(rc.buffers)
			rc.buffers = nil
		}
		rc.worker = nil
		rc.rxRing = nil
		rc.txRing = nil
		if rc.sess != nil {
			if rc.shard != nil && rc.shard.pool != nil {
				rc.shard.pool.activeConns.Add(-1)
			}
			rc.sess.release()
			if srv := rc.sess.server; srv != nil {
				srv.unregister(rc.sess)
				srv.releaseConnection(rc.sess.connSlot)
				srv.wg.Done()
				if err := rc.sess.endErr; err != nil && srv.opts.OnError != nil {
					srv.opts.OnError(err)
				}
			}
		}
	})
}

func (rc *reactorConn) Close() error {
	rc.Shutdown()
	return nil
}

// waitUntil is when a worker's wait ends for a look at whether the connection
// was closed, and whether deadline passed.
func (rc *reactorConn) waitUntil(deadline int64) (until time.Time, expired bool) {
	now := time.Now()
	until = now.Add(reactorTimeoutWaitStep)
	if deadline == 0 {
		return until, false
	}
	at := time.Unix(0, deadline)
	if !at.After(now) {
		return at, true
	}
	if at.Before(until) {
		until = at
	}
	return until, false
}

func (rc *reactorConn) waitEAGAIN(deadline int64, b []byte, isWrite bool) (int, error) {
	until, expired := rc.waitUntil(deadline)
	if expired {
		return 0, reactorTimeoutErr{}
	}
	w, waitErr := rc.waiter()
	if waitErr != nil {
		return 0, waitErr
	}
	if isWrite {
		return w.Write(b, until)
	}
	return w.Read(b, until)
}

func (rc *reactorConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
		return rc.rxRing.Read(b), nil
	}
	for {
		if rc.closed.Load() {
			return 0, net.ErrClosed
		}
		n, err := ignoringInterrupts(unix.Read, rc.fd, b)
		if err == unix.EAGAIN {
			if n, err = rc.waitEAGAIN(rc.readDeadlineNS.Load(), b, false); err == os.ErrDeadlineExceeded {
				continue
			}
		}
		if err == nil {
			if n == 0 {
				return 0, io.EOF
			}
			return n, nil
		}
		if rc.closed.Load() {
			return 0, net.ErrClosed
		}
		return 0, err
	}
}

func (rc *reactorConn) Write(b []byte) (int, error) {
	written := 0
	for written < len(b) {
		if rc.closed.Load() {
			return written, net.ErrClosed
		}
		n, err := ignoringInterrupts(unix.Write, rc.fd, b[written:])
		if err == unix.EAGAIN {
			if n, err = rc.waitEAGAIN(rc.writeDeadlineNS.Load(), b[written:], true); err == os.ErrDeadlineExceeded {
				continue
			}
		}
		written += n
		if err != nil {
			if rc.closed.Load() {
				return written, net.ErrClosed
			}
			return written, err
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

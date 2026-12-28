//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cpuwait"
	"github.com/thesyncim/vibedb/internal/runtimeopt"
	"github.com/thesyncim/vibedb/query"
	"golang.org/x/sys/unix"
)

// PendingOLTPPtr exposes the shard's OLTP-activity flag for cooperative
// query.CooperativeYield checks.
func (sh *reactorShard) PendingOLTPPtr() *atomic.Uint32 {
	if sh == nil {
		return nil
	}
	return &sh.pendingOLTP
}

// SubmitContinuation enqueues a resumable OLAP step function onto the shard's
// cooperative continuation queue. It is safe for concurrent use by any
// goroutine and returns false if step is nil, the shard is closed, or the
// inbound continuation queue is full.
func (sh *reactorShard) SubmitContinuation(step func() bool) bool {
	if sh == nil || step == nil || sh.contQueue == nil {
		return false
	}
	if sh.pool != nil {
		sh.pool.mu.RLock()
		if sh.pool.closed.Load() {
			sh.pool.mu.RUnlock()
			return false
		}
		ok := sh.contQueue.TryPush(step)
		if ok && sh.waiting.Load() {
			sh.poller.wake()
		}
		sh.pool.mu.RUnlock()
		return ok
	}
	ok := sh.contQueue.TryPush(step)
	if ok && sh.waiting.Load() && sh.poller != nil {
		sh.poller.wake()
	}
	return ok
}

func (sh *reactorShard) drainContQueue() {
	if sh.contQueue == nil {
		return
	}
	avail := sh.continuations.Cap() - sh.continuations.Len()
	if avail <= 0 {
		return
	}
	sh.contQueue.Drain(avail, func(step func() bool) {
		sh.continuations.Enqueue(step)
	})
}

func (sh *reactorShard) clearContinuations() {
	if sh.contQueue != nil {
		sh.contQueue.Drain(0, nil)
	}
	sh.continuations = query.ContinuationQueue{}
}

func (sh *reactorShard) ensureRxBuf() []byte {
	if sh.rxBuf == nil {
		if sh.rxSlab != nil {
			sh.rxBuf = sh.rxSlab[:reactorInitialScratchSize]
		} else {
			sh.rxBuf = make([]byte, reactorInitialScratchSize)
		}
	}
	return sh.rxBuf
}

func (sh *reactorShard) growRxBufIfFull(rn int) {
	if rn == len(sh.rxBuf) && len(sh.rxBuf) < reactorScratchSize {
		next := min(len(sh.rxBuf)*2, reactorScratchSize)
		if sh.rxSlab != nil && next <= len(sh.rxSlab) {
			sh.rxBuf = sh.rxSlab[:next]
		} else {
			sh.rxBuf = make([]byte, next)
		}
	}
}

func (sh *reactorShard) ensureTxBuf() []byte {
	if sh.txBuf == nil {
		if sh.txSlab != nil {
			sh.txBuf = sh.txSlab[:0]
		} else {
			sh.txBuf = make([]byte, 0, reactorInitialScratchSize)
		}
	}
	return sh.txBuf[:0]
}

func (sh *reactorShard) saveTxBuf(out []byte) {
	if sh.txSlab != nil {
		sh.txBuf = sh.txSlab[:0]
		return
	}
	if cap(out) <= reactorRetainedScratchSize {
		sh.txBuf = out[:0]
	} else {
		sh.txBuf = nil
	}
}

func (sh *reactorShard) setConnWrite(rc *reactorConn) {
	sh.poller.transitionToWrite(rc.fd, rc.armed)
	rc.armed = reactorArmWrite
}

func (sh *reactorShard) setConnRead(rc *reactorConn) {
	sh.poller.transitionToRead(rc.fd, rc.armed)
	rc.armed = reactorArmRead
}

func (sh *reactorShard) enqueue(rc *reactorConn) {
	if !sh.addQueue.TryPush(rc) {
		sh.poller.wake()
		sh.addQueue.PushSpin(rc)
	}
	if sh.waiting.Load() {
		sh.poller.wake()
	}
}

// requeue hands a worker's connection back to the shard. Holding p.mu across
// the closed check keeps it from landing in addQueue after the shard has
// exited, where nothing would finalize it and Server.Close would wait forever.
func (sh *reactorShard) requeue(rc *reactorConn) {
	sh.pool.mu.RLock()
	closed := sh.pool.closed.Load()
	if !closed {
		sh.enqueue(rc)
	}
	sh.pool.mu.RUnlock()
	if closed {
		rc.finalize()
	}
}

func (sh *reactorShard) wakeShard(target *reactorShard) {
	if target == nil || target == sh || sh.pool == nil {
		return
	}
	sh.pool.mu.RLock()
	if !sh.pool.closed.Load() {
		sh.poller.wakeShard(target.poller)
	}
	sh.pool.mu.RUnlock()
}

func (sh *reactorShard) drainAddQueue() bool {
	if sh.addQueue == nil {
		return false
	}
	attached := false
	sh.addQueue.Drain(0, func(rc *reactorConn) {
		if rc.closed.Load() || sh.pool.closed.Load() {
			go rc.finalize()
			return
		}
		sh.attachConn(rc)
		attached = true
		if rc.txRing != nil && !rc.txRing.IsEmpty() {
			sh.poller.queueWrite(rc.fd)
			rc.armed = reactorArmWrite
		} else {
			sh.poller.queueRead(rc.fd)
			rc.armed = reactorArmRead
		}
	})
	return attached
}

func (sh *reactorShard) nextTimeoutMS() int {
	if sh.timedConns == 0 || sh.connCount == 0 {
		return -1
	}
	nowNS := time.Now().UnixNano()
	var earliest int64
	for fd := 0; fd <= sh.maxFD; fd++ {
		rc := sh.connsByFD[fd]
		if rc == nil {
			continue
		}
		if dl := rc.idleDeadlineNS; dl != 0 {
			if dl <= nowNS {
				return 0
			}
			if earliest == 0 || dl < earliest {
				earliest = dl
			}
		}
	}
	expired := false
	sh.extra.forEach(func(_ int, rc *reactorConn) bool {
		if dl := rc.idleDeadlineNS; dl != 0 {
			if dl <= nowNS {
				expired = true
				return false
			}
			if earliest == 0 || dl < earliest {
				earliest = dl
			}
		}
		return true
	})
	if expired {
		return 0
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
	if sh.timedConns == 0 {
		return
	}
	nowNS := time.Now().UnixNano()
	for fd := 0; fd <= sh.maxFD; fd++ {
		rc := sh.connsByFD[fd]
		if rc == nil {
			continue
		}
		if dl := rc.idleDeadlineNS; dl != 0 && nowNS >= dl {
			sh.detachConn(rc)
			go sh.runWorker(rc, nil, true)
		}
	}
	if sh.extra.len() > 0 {
		var expired []*reactorConn
		sh.extra.forEach(func(_ int, rc *reactorConn) bool {
			if dl := rc.idleDeadlineNS; dl != 0 && nowNS >= dl {
				expired = append(expired, rc)
			}
			return true
		})
		for _, rc := range expired {
			sh.detachConn(rc)
			go sh.runWorker(rc, nil, true)
		}
	}
}

func (sh *reactorShard) tryReadConnNonblock(rc *reactorConn, rxBuf []byte) (data []byte, ok bool, closed bool) {
	if rc == nil || rc.armed != reactorArmRead || (rc.rxRing != nil && !rc.rxRing.IsEmpty()) {
		return nil, false, false
	}
	rn, rerr := unix.Read(rc.fd, rxBuf)
	if rn > 0 {
		sh.growRxBufIfFull(rn)
		return rxBuf[:rn], true, false
	}
	if rn == 0 || (rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
		return nil, false, true
	}
	return nil, false, false
}

func (sh *reactorShard) tryFastReadSpin() (rc *reactorConn, data []byte, ok bool, closed bool) {
	n := sh.connCount
	solo := n == 1 && sh.pool.activeConns.Load() <= reactorSoloMaxConns
	budget := reactorPairSpinBudget
	if solo {
		budget = reactorSoloSpinBudget
	}
	rc0 := sh.fastConns[0]
	rc1 := sh.fastConns[1]
	rxBuf := sh.ensureRxBuf()
	deadline := time.Now().Add(budget)
	for spin := 0; ; spin++ {
		if spin&reactorSoloSpinCheckMod == 0 {
			if sh.pool.closed.Load() || !sh.addQueue.Empty() || !sh.contQueue.Empty() ||
				(spin > 0 && !time.Now().Before(deadline)) {
				return nil, nil, false, false
			}
			if rc0 != nil && rc0.closed.Load() {
				return rc0, nil, false, true
			}
			if n == 2 && rc1 != nil && rc1.closed.Load() {
				return rc1, nil, false, true
			}
		}
		if d, got, eof := sh.tryReadConnNonblock(rc0, rxBuf); got || eof {
			return rc0, d, got, eof
		}
		if n == 2 {
			if d, got, eof := sh.tryReadConnNonblock(rc1, rxBuf); got || eof {
				return rc1, d, got, eof
			}
		}
	}
}

func (sh *reactorShard) run() {
	defer sh.pool.wg.Done()
	var unlock func()
	if sh.pool.pinCores {
		unlock, _, _ = runtimeopt.PinCore(sh.shardID)
	} else if sh.pool.useIOUring && ioUringSupportedPlatform() {
		runtime.LockOSThread()
		unlock = sync.OnceFunc(runtime.UnlockOSThread)
	}
	if unlock != nil {
		defer unlock()
	}
	if sh.pool.useIOUring {
		sh.poller.tryEnableIOUring(sh.shardID)
	}
	defer sh.poller.close()
	defer sh.closeSlab()

	var waitBackoff cpuwait.Backoff
	spinReady := false
	for {
		attached := sh.drainAddQueue()
		sh.drainContQueue()
		if sh.pool.closed.Load() {
			spinReady = false
			sh.pendingOLTP.Store(0)
			sh.closeAllConns()
			sh.drainAddQueue()
			sh.clearContinuations()
			if sh.connCount == 0 && sh.addQueue.Empty() {
				return
			}
		}
		if attached {
			sh.pendingOLTP.Store(1)
		}
		if spinReady && sh.connCount > 0 && sh.connCount <= reactorSoloMaxConns &&
			sh.pool.activeConns.Load() <= reactorSoloMaxConns &&
			sh.addQueue.Empty() && sh.contQueue.Empty() && sh.continuations.Empty() {
			rc, data, ok, eof := sh.tryFastReadSpin()
			if eof {
				spinReady = false
				if rc != nil {
					sh.detachConn(rc)
					go rc.finalize()
				}
				continue
			}
			if ok {
				sh.pendingOLTP.Store(1)
				spinReady = sh.processReadData(rc, data)
				sh.pendingOLTP.Store(0)
				continue
			}
			spinReady = false
		}
		timeoutMS := sh.nextTimeoutMS()
		if !sh.continuations.Empty() {
			timeoutMS = 0
		}
		sh.waiting.Store(true)
		if !sh.addQueue.Empty() || !sh.contQueue.Empty() || sh.pool.closed.Load() {
			sh.waiting.Store(false)
			waitBackoff.Spin()
			continue
		}
		waitBackoff.Reset()
		n, err := sh.poller.wait(timeoutMS)
		sh.waiting.Store(false)
		if err != nil {
			sh.pendingOLTP.Store(0)
			sh.closeAllConns()
			return
		}
		spinReady = false
		hadSocketEvent := false
		for i := range n {
			fd, kind := sh.poller.eventAt(i)
			if kind == reactorEventWake {
				continue
			}
			if !hadSocketEvent {
				hadSocketEvent = true
				sh.pendingOLTP.Store(1)
			}
			rc := sh.lookupConn(fd)
			if rc == nil {
				continue
			}
			if rc.closed.Load() || kind == reactorEventClose {
				sh.detachConn(rc)
				go rc.finalize()
				continue
			}
			if kind == reactorEventWrite {
				sh.handleWrite(rc)
			} else if kind == reactorEventRead {
				if sh.handleRead(rc) {
					spinReady = true
				}
			}
		}
		if sh.timedConns > 0 {
			sh.expireIdle()
		}
		if !hadSocketEvent && !sh.continuations.Empty() && sh.addQueue.Empty() && !sh.pool.closed.Load() {
			sh.pendingOLTP.Store(0)
			sh.continuations.RunBudget(&sh.pendingOLTP, 1)
		} else {
			sh.pendingOLTP.Store(0)
		}
	}
}

func (sh *reactorShard) handleWrite(rc *reactorConn) {
	if rc.txRing == nil || rc.txRing.IsEmpty() {
		if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
			sh.detachConn(rc)
			go sh.runWorker(rc, nil, false)
			return
		}
		sh.setConnRead(rc)
		return
	}
	for !rc.txRing.IsEmpty() {
		first, second := rc.txRing.PeekPair()
		var wn int
		var werr error
		var total int
		if len(second) == 0 {
			total = len(first)
			wn, werr = unix.Write(rc.fd, first)
		} else {
			total = len(first) + len(second)
			iovs := [2][]byte{first, second}
			wn, werr = unix.Writev(rc.fd, iovs[:])
		}
		if wn > 0 {
			rc.txRing.Discard(wn)
		}
		if werr == nil {
			if wn < total {
				// Already persistently armed for write.
				return
			}
			continue
		}
		if werr == unix.EINTR {
			continue
		}
		if werr == unix.EAGAIN || werr == unix.EWOULDBLOCK {
			// Already persistently armed for write.
			return
		}
		sh.detachConn(rc)
		go rc.finalize()
		return
	}
	if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
		sh.detachConn(rc)
		go sh.runWorker(rc, nil, false)
		return
	}
	sh.setConnRead(rc)
}

func (sh *reactorShard) handleRead(rc *reactorConn) bool {
	rxBuf := sh.ensureRxBuf()
	var data []byte
	if rc.rxRing != nil && !rc.rxRing.IsEmpty() {
		oldLen := rc.rxRing.Len()
		scratch := rxBuf
		if sh.rxSlab != nil {
			scratch = sh.rxSlab
		}
		if oldLen < len(scratch) {
			rc.rxRing.copyTo(scratch[:oldLen])
			rn, rerr := unix.Read(rc.fd, scratch[oldLen:])
			if rn > 0 {
				rc.rxRing.resetEmpty()
				total := oldLen + rn
				data = scratch[:total]
				if sh.rxSlab != nil && total > len(sh.rxBuf) {
					next := min(max(len(sh.rxBuf)*2, total), len(sh.rxSlab))
					sh.rxBuf = sh.rxSlab[:next]
				}
			} else if rn == 0 || (rerr != nil && rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
				sh.detachConn(rc)
				go rc.finalize()
				return false
			} else {
				rc.rxRing.resetEmpty()
				data = scratch[:oldLen]
			}
		} else {
			rn, rerr := unix.Read(rc.fd, rxBuf)
			if rn > 0 {
				rc.rxRing.Write(rxBuf[:rn])
				sh.growRxBufIfFull(rn)
			} else if rn == 0 || (rerr != nil && rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
				sh.detachConn(rc)
				go rc.finalize()
				return false
			}
			if sh.rxSlab != nil {
				data = rc.rxRing.DrainInto(sh.rxSlab[:0])
			} else {
				data = rc.rxRing.DrainInto(sh.rxBuf[:0])
				if cap(data) <= reactorScratchSize {
					sh.rxBuf = data[:cap(data)]
				}
			}
		}
	} else {
		rn, rerr := unix.Read(rc.fd, rxBuf)
		if rn == 0 {
			sh.detachConn(rc)
			go rc.finalize()
			return false
		}
		if rn < 0 {
			if rerr == unix.EAGAIN || rerr == unix.EWOULDBLOCK || rerr == unix.EINTR {
				// Already persistently armed for read.
				return false
			}
			sh.detachConn(rc)
			go rc.finalize()
			return false
		}
		data = rxBuf[:rn]
		sh.growRxBufIfFull(rn)
	}
	return sh.processReadData(rc, data)
}

//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibejson/x/byteview"
	"golang.org/x/sys/unix"
)

type reactorEventKind uint8

const (
	reactorEventWake reactorEventKind = iota
	reactorEventRead
	reactorEventWrite
	reactorEventClose
)

type reactorArmState uint8

const (
	reactorArmNone reactorArmState = iota
	reactorArmRead
	reactorArmWrite
)

const (
	reactorScratchSize         = 64 << 10
	reactorInitialScratchSize  = 4 << 10
	reactorRetainedScratchSize = 8 << 10
	reactorMaxIdleTickMS       = 100
	reactorMinIdleTimeout      = 200 * time.Millisecond
	reactorQueueCap            = 512
	reactorTimeoutWaitStep     = 100 * time.Millisecond
	reactorMaxFlatFD           = 65536
	reactorInitialFlatFD       = 128
	reactorSoloMaxConns        = 2
	reactorSoloSpinBudget      = 80 * time.Microsecond
	reactorPairSpinBudget      = 40 * time.Microsecond
	reactorSoloSpinCheckMod    = 16
)

type reactorTimeoutErr struct{}

func (reactorTimeoutErr) Error() string   { return "i/o timeout" }
func (reactorTimeoutErr) Timeout() bool   { return true }
func (reactorTimeoutErr) Temporary() bool { return true }

func defaultReactorShards() int {
	p := cores.Count()
	if p >= 8 {
		return 8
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
	mu          sync.RWMutex
	shards      []*reactorShard
	nextShard   atomic.Uint64
	activeConns atomic.Int64
	wg          sync.WaitGroup
	closed      atomic.Bool
	giveBack    func() // the processors of the shards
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
			pool:      p,
			poller:    poller,
			addCh:     make(chan *reactorConn, reactorQueueCap),
			connsByFD: make([]*reactorConn, reactorInitialFlatFD),
			maxFD:     -1,
		}
		p.shards = append(p.shards, sh)
	}
	p.giveBack = cores.Reserve(n)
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
	if p.giveBack != nil {
		p.giveBack()
	}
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
	if sess.r == nil || sess.w == nil || sess.r.buffered() != 0 || sess.w.buffered() != 0 {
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

	shard := p.shards[(p.nextShard.Add(1)-1)%uint64(len(p.shards))]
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
	if len(sess.w.out) == 0 && cap(sess.w.out) > 0 {
		sess.w.out = nil
	}
	sess.handedOff = true
	sess.conn = rc
	p.activeConns.Add(1)
	sess.r.br.Reset(rc)
	sess.w.reset(rc)
	sess.configureBeforeWrite(rc)

	shard.enqueue(rc)
	p.mu.RUnlock()
	return true
}

type reactorShard struct {
	pool       *reactorPool
	poller     *reactorPoller
	addCh      chan *reactorConn
	connsByFD  []*reactorConn
	extra      map[int]*reactorConn
	fastConns  [reactorSoloMaxConns]*reactorConn
	connCount  int
	maxFD      int
	timedConns int
	rxBuf      []byte
	txBuf      []byte
	waiting    atomic.Bool
}

func (sh *reactorShard) ensureRxBuf() []byte {
	if sh.rxBuf == nil {
		sh.rxBuf = make([]byte, reactorInitialScratchSize)
	}
	return sh.rxBuf
}

func (sh *reactorShard) growRxBufIfFull(rn int) {
	if rn == len(sh.rxBuf) && len(sh.rxBuf) < reactorScratchSize {
		next := min(len(sh.rxBuf)*2, reactorScratchSize)
		sh.rxBuf = make([]byte, next)
	}
}

func (sh *reactorShard) ensureTxBuf() []byte {
	if sh.txBuf == nil {
		sh.txBuf = make([]byte, 0, reactorInitialScratchSize)
	}
	return sh.txBuf[:0]
}

func (sh *reactorShard) saveTxBuf(out []byte) {
	if cap(out) <= reactorRetainedScratchSize {
		sh.txBuf = out[:0]
	} else {
		sh.txBuf = nil
	}
}

func (sh *reactorShard) syncFastConns() {
	sh.fastConns = [reactorSoloMaxConns]*reactorConn{}
	if sh.connCount == 0 || sh.connCount > reactorSoloMaxConns {
		return
	}
	idx := 0
	for fd := 0; fd <= sh.maxFD && idx < reactorSoloMaxConns; fd++ {
		if rc := sh.connsByFD[fd]; rc != nil {
			sh.fastConns[idx] = rc
			idx++
		}
	}
	for _, rc := range sh.extra {
		if idx >= reactorSoloMaxConns {
			break
		}
		sh.fastConns[idx] = rc
		idx++
	}
}

func (sh *reactorShard) lookupConn(fd int) *reactorConn {
	if uint(fd) < uint(len(sh.connsByFD)) {
		return sh.connsByFD[fd]
	}
	if sh.extra != nil {
		return sh.extra[fd]
	}
	return nil
}

func (sh *reactorShard) attachConn(rc *reactorConn) {
	fd := rc.fd
	if fd >= 0 && fd < reactorMaxFlatFD {
		if fd >= len(sh.connsByFD) {
			newCap := len(sh.connsByFD)
			if newCap == 0 {
				newCap = reactorInitialFlatFD
			}
			for newCap <= fd {
				newCap <<= 1
			}
			if newCap > reactorMaxFlatFD {
				newCap = reactorMaxFlatFD
			}
			grown := make([]*reactorConn, newCap)
			copy(grown, sh.connsByFD)
			sh.connsByFD = grown
		}
		if sh.connsByFD[fd] == nil {
			sh.connCount++
			if rc.idleDeadlineNS != 0 {
				sh.timedConns++
			}
		}
		sh.connsByFD[fd] = rc
		if fd > sh.maxFD {
			sh.maxFD = fd
		}
		sh.syncFastConns()
		return
	}
	if sh.extra == nil {
		sh.extra = make(map[int]*reactorConn, 8)
	}
	if _, exists := sh.extra[fd]; !exists {
		sh.connCount++
		if rc.idleDeadlineNS != 0 {
			sh.timedConns++
		}
	}
	sh.extra[fd] = rc
	sh.syncFastConns()
}

func (sh *reactorShard) detachConn(rc *reactorConn) {
	fd := rc.fd
	if uint(fd) < uint(len(sh.connsByFD)) {
		if sh.connsByFD[fd] != nil {
			sh.connsByFD[fd] = nil
			sh.connCount--
			if rc.idleDeadlineNS != 0 {
				sh.timedConns--
			}
			if fd == sh.maxFD {
				for sh.maxFD >= 0 && sh.connsByFD[sh.maxFD] == nil {
					sh.maxFD--
				}
			}
		}
	} else if sh.extra != nil {
		if _, exists := sh.extra[fd]; exists {
			delete(sh.extra, fd)
			sh.connCount--
			if rc.idleDeadlineNS != 0 {
				sh.timedConns--
			}
		}
	}
	sh.syncFastConns()
	sh.poller.deleteSync(fd, rc.armed)
	rc.armed = reactorArmNone
}

func (sh *reactorShard) setConnWrite(rc *reactorConn) {
	sh.poller.transitionToWrite(rc.fd, rc.armed)
	rc.armed = reactorArmWrite
}

func (sh *reactorShard) setConnRead(rc *reactorConn) {
	sh.poller.transitionToRead(rc.fd, rc.armed)
	rc.armed = reactorArmRead
}

func (sh *reactorShard) closeAllConns() {
	for fd := 0; fd <= sh.maxFD; fd++ {
		rc := sh.connsByFD[fd]
		if rc == nil {
			continue
		}
		sh.detachConn(rc)
		rc.Shutdown()
		go rc.finalize()
	}
	for _, rc := range sh.extra {
		sh.detachConn(rc)
		rc.Shutdown()
		go rc.finalize()
	}
}

func (sh *reactorShard) enqueue(rc *reactorConn) {
	sh.addCh <- rc
	if sh.waiting.Load() {
		sh.poller.wake()
	}
}

// requeue hands a worker's connection back to the shard. Holding p.mu across
// the closed check keeps it from landing in addCh after the shard has exited,
// where nothing would finalize it and Server.Close would wait forever.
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

func (sh *reactorShard) drainAddCh() {
	for {
		select {
		case rc := <-sh.addCh:
			if rc.closed.Load() || sh.pool.closed.Load() {
				go rc.finalize()
				continue
			}
			sh.attachConn(rc)
			if rc.txRing != nil && !rc.txRing.IsEmpty() {
				sh.poller.queueWrite(rc.fd)
				rc.armed = reactorArmWrite
			} else {
				sh.poller.queueRead(rc.fd)
				rc.armed = reactorArmRead
			}
		default:
			return
		}
	}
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
	for _, rc := range sh.extra {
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
	for _, rc := range sh.extra {
		if dl := rc.idleDeadlineNS; dl != 0 && nowNS >= dl {
			sh.detachConn(rc)
			go sh.runWorker(rc, nil, true)
		}
	}
}

func drainInlineFrames(sess *session, data, out []byte) ([]byte, int) {
	pos := 0
	if sess.binaryMode {
		for pos < len(data) {
			nextOut, used, ok := sess.tryBinaryExecInline(data[pos:], out)
			if !ok {
				break
			}
			out = nextOut
			pos += used
		}
		return out, pos
	}
	for pos+5 <= len(data) && (data[pos] == msgBind || data[pos] == msgQuery || data[pos] == msgParse) {
		start, answered := pos, len(out)
		if data[pos] == msgParse {
			parse := sess.parseAgain(data[pos:])
			if pos += parse; parse == 0 || pos+5 > len(data) || data[pos] != msgBind {
				return out, start
			}
			out = append(out, fusedParseCompleteBytes[:]...)
		}
		msgLen := int(binary.BigEndian.Uint32(data[pos+1 : pos+5]))
		if msgLen < 4 {
			return out[:answered], start
		}
		bindEnd := pos + 1 + msgLen
		if bindEnd > len(data) {
			return out[:answered], start
		}
		if data[pos] == msgQuery {
			text := data[pos+5 : bindEnd]
			end := len(text) - 1
			if end < 0 || bytes.IndexByte(text, 0) != end {
				return out[:answered], start
			}
			nextOut, ok := sess.appendShaped(byteview.String(text[:end]), out)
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
		nextOut, ok := sess.tryFusedBindExecuteSyncInline(data[pos+5:bindEnd], out, describe)
		if !ok {
			return out[:answered], start
		}
		out = nextOut
		pos = bindEnd + tail
	}
	return out, pos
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
			if sh.pool.closed.Load() || len(sh.addCh) > 0 ||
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
		if rc0 != nil && rc0.armed == reactorArmRead && (rc0.rxRing == nil || rc0.rxRing.IsEmpty()) {
			rn, rerr := unix.Read(rc0.fd, rxBuf)
			if rn > 0 {
				sh.growRxBufIfFull(rn)
				return rc0, rxBuf[:rn], true, false
			}
			if rn == 0 || (rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
				return rc0, nil, false, true
			}
		}
		if n == 2 && rc1 != nil && rc1.armed == reactorArmRead && (rc1.rxRing == nil || rc1.rxRing.IsEmpty()) {
			rn, rerr := unix.Read(rc1.fd, rxBuf)
			if rn > 0 {
				sh.growRxBufIfFull(rn)
				return rc1, rxBuf[:rn], true, false
			}
			if rn == 0 || (rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
				return rc1, nil, false, true
			}
		}
	}
}

func (sh *reactorShard) run() {
	defer sh.pool.wg.Done()
	defer sh.poller.close()
	spinReady := false
	for {
		sh.drainAddCh()
		if sh.pool.closed.Load() {
			spinReady = false
			sh.closeAllConns()
			sh.drainAddCh()
			if sh.connCount == 0 {
				return
			}
		}
		if spinReady && sh.connCount > 0 && sh.connCount <= reactorSoloMaxConns &&
			sh.pool.activeConns.Load() <= reactorSoloMaxConns && len(sh.addCh) == 0 {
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
				spinReady = sh.processReadData(rc, data)
				continue
			}
			spinReady = false
		}
		var n int
		var err error
		timeoutMS := sh.nextTimeoutMS()
		sh.waiting.Store(true)
		if len(sh.addCh) > 0 || sh.pool.closed.Load() {
			sh.waiting.Store(false)
			continue
		}
		n, err = sh.poller.wait(timeoutMS)
		sh.waiting.Store(false)
		if err != nil {
			sh.closeAllConns()
			return
		}
		spinReady = false
		for i := range n {
			fd, kind := sh.poller.eventAt(i)
			if kind == reactorEventWake {
				continue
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
		rn, rerr := unix.Read(rc.fd, rxBuf)
		if rn > 0 {
			rc.rxRing.Write(rxBuf[:rn])
			sh.growRxBufIfFull(rn)
		} else if rn == 0 || (rerr != nil && rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK && rerr != unix.EINTR) {
			sh.detachConn(rc)
			go rc.finalize()
			return false
		}
		data = rc.rxRing.DrainInto(sh.rxBuf[:0])
		if cap(data) <= reactorScratchSize {
			sh.rxBuf = data[:cap(data)]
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

func (sh *reactorShard) processReadData(rc *reactorConn, data []byte) bool {
	if rc.sess.idleSessionTimeout > 0 {
		rc.idleDeadlineNS = time.Now().Add(rc.sess.idleSessionTimeout).UnixNano()
	}

	// Fast inline path: drain single or back-to-back pipelined requests
	// straight into sh.txBuf (supports both VDB1 native binary and PGv3).
	out, pos := drainInlineFrames(rc.sess, data, sh.ensureTxBuf())
	defer sh.saveTxBuf(out)

	if len(out) > 0 {
		wn, werr := unix.Write(rc.fd, out)
		if wn < 0 {
			wn = 0
		}
		if werr != nil && werr != unix.EAGAIN && werr != unix.EWOULDBLOCK && werr != unix.EINTR {
			sh.detachConn(rc)
			go rc.finalize()
			return false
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
			sh.setConnWrite(rc)
			return false
		}
		if pos == len(data) {
			// Full inline hit with zero remaining bytes: EVFILT_READ/EPOLLIN
			// stays persistently armed with zero kernel filter mutation.
			return true
		}
	}

	// Inline miss (write DML, Parse, SimpleQuery, partial/pipelined frame,
	// Terminate, LISTEN, or streaming SELECT): synchronously disarm the fd
	// from kqueue/epoll before spawning the unpinned Go worker so reactor and
	// worker never touch the same fd concurrently.
	sh.detachConn(rc)
	if pos < len(data) {
		if rc.rxRing == nil {
			rc.rxRing = new(reactorRing)
		}
		rc.rxRing.Write(data[pos:])
	}
	go sh.runWorker(rc, nil, false)
	return false
}

const (
	reactorStickyProbeCap = 4 << 10
	reactorStickyRecheck  = 32

	// A worker keeps an idle connection for at least reactorStickyWait. The
	// deadline moves reactorStickySlack at a time, not for every request.
	reactorStickyWait  = 5 * time.Millisecond
	reactorStickySlack = 15 * time.Millisecond
)

func tryStickyReadInline(rc *reactorConn, sess *session, data []byte) (toReactor, alive, hit bool) {
	var txBuf [reactorStickyProbeCap]byte
	out, pos := drainInlineFrames(sess, data, txBuf[:0])
	if len(out) == 0 {
		return false, true, false
	}
	wn, werr := unix.Write(rc.fd, out)
	if wn < 0 {
		wn = 0
	}
	if werr != nil && werr != unix.EAGAIN && werr != unix.EWOULDBLOCK && werr != unix.EINTR {
		return false, false, true
	}
	if wn < len(out) {
		if rc.txRing == nil {
			rc.txRing = new(reactorRing)
		}
		rc.txRing.Write(out[wn:])
	}
	if pos < len(data) {
		if rc.rxRing == nil {
			rc.rxRing = new(reactorRing)
		}
		rc.rxRing.Write(data[pos:])
		if rc.txRing == nil || rc.txRing.IsEmpty() {
			return false, true, true
		}
	}
	// Inline read hit: return immediately to the persistent reactor.
	return true, true, true
}

func (s *session) tryInlineDML(data []byte, rc *reactorConn) (consumed int, handled bool, alive bool) {
	if s.binaryMode {
		return s.tryBinaryDMLInline(data, rc)
	}
	return s.tryFusedWritesInline(data)
}

// trySimpleQueryDirect executes a single complete simple-protocol 'Q' frame
// directly from stickyWaitOrInline's stack buffer, avoiding rxRing writes,
// rxRing->bufio.Reader copies, and runOneReactorTurn bounces.
//
// Returns (stayInline, handled, alive):
//   - handled == false: fall back to rxRing + runOneReactorTurn.
//   - alive == false:   session ended or errored; caller must finalize rc.
//   - stayInline == true:  session remains clean and idle; loop in stickyWaitOrInline.
//   - stayInline == false: continue on this worker via runOneReactorTurn.
func (sh *reactorShard) trySimpleQueryDirect(rc *reactorConn, sess *session, data []byte) (stayInline, handled, alive bool) {
	if sess.binaryMode ||
		sess.transactionStatus() != statusIdle ||
		sess.failed ||
		sess.terminated ||
		len(sess.directPending) != 0 ||
		sess.w.buffered() != 0 ||
		sess.r.buffered() != 0 ||
		(rc.rxRing != nil && !rc.rxRing.IsEmpty()) ||
		(rc.txRing != nil && !rc.txRing.IsEmpty()) ||
		sess.notifyListenCount != 0 ||
		sess.notifyPending.Load() {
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
	// Probe the simple-query cache directly on stack rxBuf before allocating
	// string(body[:end]). On an exact hit, hit.sql is an owned immutable string
	// equal to body[:end], preserving pg_stat_activity and stmtStats semantics.
	var sql string
	if hit := sess.cachedSimpleBytes(body[:end], false); hit != nil {
		sql = hit.sql
	} else {
		sql = string(body[:end])
	}
	sess.r.received += int64(len(data))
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
	if sess.transactionStatus() == statusIdle &&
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
		!sh.pool.closed.Load() {
		if sess.idleSessionTimeout > 0 {
			rc.idleDeadlineNS = time.Now().Add(sess.idleSessionTimeout).UnixNano()
		} else {
			rc.idleDeadlineNS = 0
		}
		return true, true, true
	}
	return false, true, true
}

// stickyWaitOrInline keeps write-heavy workers resident across back-to-back
// requests to avoid addCh + poller.wake() + EV_ADD/EV_DELETE + goroutine spawn
// ping-pong. Arriving raw fused DML frames execute directly from the stack
// buffer with zero rxRing/bufio round-trips; read hits return straight to the
// persistent reactor.
//
// Returns (toReactor, alive):
//   - (false, false): connection EOF/error/closed; caller must finalize rc.
//   - (true, true):   return rc to the reactor shard and exit the worker.
//   - (false, true):  next request is ready on rc; continue on this worker.
func (sh *reactorShard) stickyWaitOrInline(rc *reactorConn, sess *session, probeInline bool) (toReactor, alive, keepProbe bool) {
	var rxBuf [reactorStickyProbeCap]byte
	didDML := false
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
				return true, true, false
			}
			now := time.Now()
			until := w.readUntil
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
		data := rxBuf[:rn]
		if rn < len(rxBuf) {
			probedRead := false
			if probeInline && !didDML && (rc.txRing == nil || rc.txRing.IsEmpty()) {
				probedRead = true
				toReactor, alive, hit := tryStickyReadInline(rc, sess, data)
				if hit {
					return toReactor, alive, false
				}
			}
			consumed, ok, alive := sess.tryInlineDML(data, rc)
			if !alive {
				return false, false, false
			}
			if ok {
				if consumed == len(data) {
					didDML = true
					continue
				}
				if rc.rxRing == nil {
					rc.rxRing = new(reactorRing)
				}
				rc.rxRing.Write(data[consumed:])
				return false, true, false
			}
			// If DML declined (e.g. a connection switched from writes back to
			// reads) and we skipped the pre-DML read probe, try the inline
			// read path now so the connection returns immediately to the
			// persistent reactor instead of bouncing through rxRing/dispatch
			// for up to reactorStickyRecheck turns.
			if !probedRead && (rc.txRing == nil || rc.txRing.IsEmpty()) {
				toReactor, alive, hit := tryStickyReadInline(rc, sess, data)
				if hit {
					return toReactor, alive, false
				}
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
		keep := !didDML && (data[0] == msgParse || data[0] == msgDescribe || data[0] == msgClose)
		if rc.rxRing == nil {
			rc.rxRing = new(reactorRing)
		}
		rc.rxRing.Write(data)
		return false, true, keep
	}
}

func (sh *reactorShard) runWorker(rc *reactorConn, initial []byte, expired bool) {
	sess := rc.sess
	if expired {
		sess.endErr = sess.die(sess.timeoutError(waitIdleSession))
		rc.finalize()
		return
	}
	if len(initial) > 0 {
		if rc.rxRing == nil {
			rc.rxRing = new(reactorRing)
		}
		rc.rxRing.Write(initial)
	}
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
		txStatus := sess.transactionStatus()
		if txStatus == statusIdle &&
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
			!sh.pool.closed.Load() {
			if sess.idleSessionTimeout > 0 {
				rc.idleDeadlineNS = time.Now().Add(sess.idleSessionTimeout).UnixNano()
			} else {
				rc.idleDeadlineNS = 0
			}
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
			rc.endWait()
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

	rxRing *reactorRing
	txRing *reactorRing
	wait   *reactorWaiter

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
		rc.endWait()
		rc.closeMu.Lock()
		if !rc.fdClosed {
			_ = unix.Close(rc.fd)
			rc.fdClosed = true
		}
		rc.closeMu.Unlock()
		if rc.sess != nil {
			if rc.shard != nil && rc.shard.pool != nil {
				rc.shard.pool.activeConns.Add(-1)
			}
			rc.sess.release()
			if srv := rc.sess.server; srv != nil {
				srv.unregister(rc.sess)
				srv.releaseConnection(rc)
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
			until, expired := rc.waitUntil(rc.readDeadlineNS.Load())
			if expired {
				return 0, reactorTimeoutErr{}
			}
			w, waitErr := rc.waiter()
			if waitErr != nil {
				return 0, waitErr
			}
			if n, err = w.Read(b, until); err == os.ErrDeadlineExceeded {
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
			until, expired := rc.waitUntil(rc.writeDeadlineNS.Load())
			if expired {
				return written, reactorTimeoutErr{}
			}
			w, waitErr := rc.waiter()
			if waitErr != nil {
				return written, waitErr
			}
			if n, err = w.Write(b[written:], until); err == os.ErrDeadlineExceeded {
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

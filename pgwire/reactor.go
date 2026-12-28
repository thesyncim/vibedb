//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"math"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/coremesh"
	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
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
	reactorQueueCap            = 1024
	reactorContQueueCap        = 64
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

// reactorPool owns N sharded kqueue/epoll/io_uring event loops driving idle
// and hot read-only PGv3 connections with zero per-connection goroutines.
type reactorPool struct {
	mu          sync.RWMutex
	shards      []*reactorShard
	nextShard   atomic.Uint64
	activeConns atomic.Int64
	wg          sync.WaitGroup
	closed      atomic.Bool
	pinCores    bool
	useIOUring  bool
	giveBack    func() // the processors of the shards
}

func newReactorPool(n int, pinCores, useIOUring bool) *reactorPool {
	if n <= 0 {
		n = defaultReactorShards()
	}
	p := &reactorPool{
		shards:     make([]*reactorShard, 0, n),
		pinCores:   pinCores,
		useIOUring: useIOUring,
	}
	for i := range n {
		poller, err := newReactorPoller()
		if err != nil {
			p.cleanupUnstarted()
			return nil
		}
		sh := &reactorShard{
			pool:      p,
			shardID:   i,
			poller:    poller,
			addQueue:  coremesh.NewMPSC[*reactorConn](reactorQueueCap),
			contQueue: coremesh.NewMPSC[func() bool](reactorContQueueCap),
			connsByFD: make([]*reactorConn, reactorInitialFlatFD),
			maxFD:     -1,
		}
		sh.continuations.Init(reactorContQueueCap)
		if err := sh.initSlab(); err != nil {
			_ = poller.close()
			p.cleanupUnstarted()
			return nil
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

func (p *reactorPool) cleanupUnstarted() {
	for _, sh := range p.shards {
		sh.closeSlab()
		if sh.poller != nil {
			_ = sh.poller.close()
		}
	}
	p.shards = nil
}

func (p *reactorPool) shardCount() int {
	if p == nil {
		return 0
	}
	return len(p.shards)
}

func (p *reactorPool) shard(idx int) *reactorShard {
	if p == nil || len(p.shards) == 0 {
		return nil
	}
	n := len(p.shards)
	return p.shards[((idx%n)+n)%n]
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
	if p == nil || len(p.shards) == 0 {
		return false
	}
	idx := int((p.nextShard.Add(1) - 1) % uint64(len(p.shards)))
	return p.handOffToShard(sess, origConn, idx)
}

// handOffToShard transfers an authenticated, idle plain *net.TCPConn or
// *net.UnixConn onto the specified reactor shard (wrapped modulo shard count).
//
// Returns true when ownership of sess, its Server registry slot, and its
// Server.wg reference has transferred to the reactor.
func (p *reactorPool) handOffToShard(sess *session, origConn net.Conn, shardIdx int) bool {
	if p == nil || len(p.shards) == 0 || p.closed.Load() || sess == nil || sess.server == nil || origConn == nil {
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

	n := len(p.shards)
	shard := p.shards[((shardIdx%n)+n)%n]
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

	// Acquire p.mu.RLock across closed check + capacity check +
	// transferConnToReactor + enqueue so p.close() can never exit leaving an
	// orphaned rc in addQueue.
	p.mu.RLock()
	if p.closed.Load() || shard.addQueue.Len() >= shard.addQueue.Cap() {
		p.mu.RUnlock()
		_ = unix.Close(dupFD)
		return false
	}
	if !sess.server.transferConnToReactor(sess, rc) {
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
	sess.r.reset(rc)
	sess.w.reset(rc)
	sess.configureBeforeWrite(rc)

	shard.enqueue(rc)
	p.mu.RUnlock()
	return true
}

type reactorShard struct {
	pool          *reactorPool
	shardID       int
	poller        *reactorPoller
	addQueue      *coremesh.MPSC[*reactorConn]
	contQueue     *coremesh.MPSC[func() bool]
	continuations query.ContinuationQueue
	pendingOLTP   atomic.Uint32
	slab          *memlife.OffHeapSlab
	rxHandle      memlife.SlabHandle
	txHandle      memlife.SlabHandle
	rxSlab        []byte
	txSlab        []byte
	connsByFD     []*reactorConn
	extra         pgIntMap[*reactorConn]
	fastConns     [reactorSoloMaxConns]*reactorConn
	connCount     int
	maxFD         int
	timedConns    int
	rxBuf         []byte
	txBuf         []byte
	waiting       atomic.Bool
}

func (sh *reactorShard) initSlab() error {
	slab, err := memlife.NewOffHeapSlab(memlife.TagScratchLease, reactorScratchSize, 2, false)
	if err != nil {
		return err
	}
	rxH, rxB, ok1 := slab.Alloc()
	txH, txB, ok2 := slab.Alloc()
	if !ok1 || !ok2 {
		_ = slab.Close()
		return memlife.ErrClosed
	}
	sh.slab = slab
	sh.rxHandle = rxH
	sh.txHandle = txH
	sh.rxSlab = rxB
	sh.txSlab = txB
	sh.rxBuf = rxB[:reactorInitialScratchSize]
	sh.txBuf = txB[:0]
	return nil
}

func (sh *reactorShard) closeSlab() {
	if sh.slab == nil {
		return
	}
	if sh.rxHandle != 0 {
		_ = sh.slab.Free(sh.rxHandle)
		sh.rxHandle = 0
	}
	if sh.txHandle != 0 {
		_ = sh.slab.Free(sh.txHandle)
		sh.txHandle = 0
	}
	_ = sh.slab.Close()
	sh.slab = nil
	sh.rxSlab = nil
	sh.txSlab = nil
	sh.rxBuf = nil
	sh.txBuf = nil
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
	sh.extra.forEach(func(_ int, rc *reactorConn) bool {
		if idx >= reactorSoloMaxConns {
			return false
		}
		sh.fastConns[idx] = rc
		idx++
		return true
	})
}

func (sh *reactorShard) lookupConn(fd int) *reactorConn {
	if uint(fd) < uint(len(sh.connsByFD)) {
		return sh.connsByFD[fd]
	}
	rc, _ := sh.extra.get(fd)
	return rc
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
	if sh.extra.set(fd, rc) {
		sh.connCount++
		if rc.idleDeadlineNS != 0 {
			sh.timedConns++
		}
	}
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
	} else if sh.extra.delete(fd) {
		sh.connCount--
		if rc.idleDeadlineNS != 0 {
			sh.timedConns--
		}
	}
	sh.syncFastConns()
	sh.poller.deleteSync(fd, rc.armed)
	rc.armed = reactorArmNone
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
	if n := sh.extra.len(); n > 0 {
		extra := make([]*reactorConn, 0, n)
		sh.extra.forEach(func(_ int, rc *reactorConn) bool {
			extra = append(extra, rc)
			return true
		})
		for _, rc := range extra {
			sh.detachConn(rc)
			rc.Shutdown()
			go rc.finalize()
		}
	}
}

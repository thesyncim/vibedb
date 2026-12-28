package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	defaultShardControlIdleTimeout        = 60 * time.Second
	defaultShardControlMaxIdlePerEndpoint = 4
	maxShardControlRetryBufferBytes       = 64 << 10
)

type gatewayShardControlPoolKey struct {
	node    rafttransport.NodeID
	address string
}

type gatewayIdleShardControlConn struct {
	conn      rafttransport.PeerConnection
	tlsGen    uint64
	idleSince time.Time
}

func (opener *gatewayShardControlOpener) nowTime() time.Time {
	if opener != nil && opener.now != nil {
		return opener.now()
	}
	return time.Now()
}

func (opener *gatewayShardControlOpener) isIdleExpiredLocked(idleSince, now time.Time) bool {
	if opener.idleTimeout <= 0 {
		return false
	}
	return now.Sub(idleSince) >= opener.idleTimeout
}

// Handshakes returns the total number of completed mTLS handshakes performed
// by this opener.
func (opener *gatewayShardControlOpener) Handshakes() uint64 {
	if opener == nil {
		return 0
	}
	return opener.handshakes.Load()
}

// IdleCount returns the number of currently cached idle mTLS connections.
func (opener *gatewayShardControlOpener) IdleCount() int {
	if opener == nil {
		return 0
	}
	opener.mu.RLock()
	defer opener.mu.RUnlock()
	return opener.idleCount
}

// RotateTLS installs a newer mTLS profile and invalidates all pooled idle
// connections. Any currently checked-out connections will be closed rather
// than re-pooled when their callers finish.
func (opener *gatewayShardControlOpener) RotateTLS(tls *rafttransport.PeerTLS) error {
	if opener == nil || tls == nil {
		return errGatewayReplicaControl
	}
	opener.mu.Lock()
	if opener.closed {
		opener.mu.Unlock()
		return net.ErrClosed
	}
	opener.tls = tls
	opener.tlsGeneration++
	toClose := opener.drainAllIdleLocked()
	opener.mu.Unlock()
	closePeerConnections(toClose)
	return nil
}

// Close shuts down the opener, cancels any in-flight transparent redials, and
// closes every pooled idle mTLS connection. Calling Close more than once is
// safe and idempotent.
func (opener *gatewayShardControlOpener) Close() error {
	if opener == nil {
		return nil
	}
	opener.mu.Lock()
	if opener.closed {
		opener.mu.Unlock()
		return nil
	}
	opener.closed = true
	cancel := opener.closeCancel
	toClose := opener.drainAllIdleLocked()
	opener.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return closePeerConnections(toClose)
}

func (opener *gatewayShardControlOpener) findPoolBucketLocked(key gatewayShardControlPoolKey) int {
	for i := range opener.pool {
		if opener.pool[i].key == key {
			return i
		}
	}
	return -1
}

func (opener *gatewayShardControlOpener) deletePoolBucketAtLocked(idx int) {
	last := len(opener.pool) - 1
	opener.pool[idx] = opener.pool[last]
	opener.pool[last] = gatewayShardControlPoolBucket{}
	opener.pool = opener.pool[:last]
}

func (opener *gatewayShardControlOpener) drainAllIdleLocked() []rafttransport.PeerConnection {
	if opener.idleCount == 0 || len(opener.pool) == 0 {
		clear(opener.pool)
		opener.pool = opener.pool[:0]
		opener.idleCount = 0
		return nil
	}
	toClose := make([]rafttransport.PeerConnection, 0, opener.idleCount)
	for i := range opener.pool {
		for _, entry := range opener.pool[i].entries {
			if entry.conn != nil {
				toClose = append(toClose, entry.conn)
			}
		}
	}
	clear(opener.pool)
	opener.pool = opener.pool[:0]
	opener.idleCount = 0
	return toClose
}

func (opener *gatewayShardControlOpener) evictKeyLocked(key gatewayShardControlPoolKey, dst []rafttransport.PeerConnection) []rafttransport.PeerConnection {
	idx := opener.findPoolBucketLocked(key)
	if idx < 0 {
		return dst
	}
	entries := opener.pool[idx].entries
	for _, entry := range entries {
		if entry.conn != nil {
			dst = append(dst, entry.conn)
		}
	}
	opener.idleCount -= len(entries)
	opener.deletePoolBucketAtLocked(idx)
	return dst
}

func (opener *gatewayShardControlOpener) popIdle(
	key gatewayShardControlPoolKey,
) (gatewayIdleShardControlConn, bool, bool) {
	now := opener.nowTime()
	var toClose []rafttransport.PeerConnection

	opener.mu.Lock()
	if opener.closed {
		opener.mu.Unlock()
		return gatewayIdleShardControlConn{}, false, true
	}
	idx := opener.findPoolBucketLocked(key)
	if idx < 0 {
		opener.mu.Unlock()
		return gatewayIdleShardControlConn{}, false, false
	}
	entries := opener.pool[idx].entries
	for len(entries) > 0 {
		last := len(entries) - 1
		entry := entries[last]
		entries[last] = gatewayIdleShardControlConn{}
		entries = entries[:last]
		opener.idleCount--
		if entry.conn == nil {
			continue
		}
		if entry.tlsGen != opener.tlsGeneration || opener.isIdleExpiredLocked(entry.idleSince, now) {
			toClose = append(toClose, entry.conn)
			continue
		}
		if len(entries) == 0 {
			opener.emptyBucket = entries
			opener.deletePoolBucketAtLocked(idx)
		} else {
			opener.pool[idx].entries = entries
		}
		opener.mu.Unlock()
		closePeerConnections(toClose)
		return entry, true, false
	}
	opener.emptyBucket = entries
	opener.deletePoolBucketAtLocked(idx)
	opener.mu.Unlock()
	closePeerConnections(toClose)
	return gatewayIdleShardControlConn{}, false, false
}

func (opener *gatewayShardControlOpener) putIdle(
	key gatewayShardControlPoolKey,
	conn rafttransport.PeerConnection,
	tlsGen uint64,
) {
	if opener == nil || conn == nil {
		return
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return
	}
	now := opener.nowTime()
	var toClose []rafttransport.PeerConnection

	opener.mu.Lock()
	if opener.closed || tlsGen != opener.tlsGeneration || opener.maxIdlePerEndpoint <= 0 {
		opener.mu.Unlock()
		_ = conn.Close()
		return
	}
	// Sweep expired or stale-generation entries from this bucket before inserting.
	idx := opener.findPoolBucketLocked(key)
	var entries []gatewayIdleShardControlConn
	if idx >= 0 {
		entries = opener.pool[idx].entries
	}
	kept := entries[:0]
	for _, entry := range entries {
		if entry.conn == nil {
			opener.idleCount--
			continue
		}
		if entry.tlsGen != opener.tlsGeneration || opener.isIdleExpiredLocked(entry.idleSince, now) {
			toClose = append(toClose, entry.conn)
			opener.idleCount--
			continue
		}
		kept = append(kept, entry)
	}
	for len(kept) >= opener.maxIdlePerEndpoint {
		toClose = append(toClose, kept[0].conn)
		copy(kept, kept[1:])
		kept[len(kept)-1] = gatewayIdleShardControlConn{}
		kept = kept[:len(kept)-1]
		opener.idleCount--
	}
	maxTotal := cap(opener.slots)
	if opener.idleCount >= maxTotal {
		// Evict one oldest idle connection from another bucket to stay bounded.
		oldestIdx := -1
		var oldestTime time.Time
		for i := range opener.pool {
			if i == idx || len(opener.pool[i].entries) == 0 {
				continue
			}
			if oldestIdx < 0 || opener.pool[i].entries[0].idleSince.Before(oldestTime) {
				oldestIdx = i
				oldestTime = opener.pool[i].entries[0].idleSince
			}
		}
		if oldestIdx >= 0 {
			bucket := opener.pool[oldestIdx].entries
			toClose = append(toClose, bucket[0].conn)
			copy(bucket, bucket[1:])
			bucket[len(bucket)-1] = gatewayIdleShardControlConn{}
			bucket = bucket[:len(bucket)-1]
			opener.idleCount--
			if len(bucket) == 0 {
				opener.deletePoolBucketAtLocked(oldestIdx)
				if idx == len(opener.pool) {
					idx = oldestIdx
				}
			} else {
				opener.pool[oldestIdx].entries = bucket
			}
		} else if len(kept) > 0 {
			toClose = append(toClose, kept[0].conn)
			copy(kept, kept[1:])
			kept[len(kept)-1] = gatewayIdleShardControlConn{}
			kept = kept[:len(kept)-1]
			opener.idleCount--
		} else {
			opener.mu.Unlock()
			closePeerConnections(toClose)
			_ = conn.Close()
			return
		}
	}
	if cap(kept) == 0 && opener.emptyBucket != nil {
		kept = opener.emptyBucket
		opener.emptyBucket = nil
	}
	kept = append(kept, gatewayIdleShardControlConn{
		conn:      conn,
		tlsGen:    tlsGen,
		idleSince: now,
	})
	if idx >= 0 {
		opener.pool[idx].entries = kept
	} else {
		opener.pool = append(opener.pool, gatewayShardControlPoolBucket{key: key, entries: kept})
	}
	opener.idleCount++
	opener.mu.Unlock()
	closePeerConnections(toClose)
}

func (opener *gatewayShardControlOpener) dialFresh(
	ctx context.Context,
	node rafttransport.NodeID,
	address string,
) (rafttransport.PeerConnection, uint64, error) {
	opener.mu.RLock()
	if opener.closed {
		opener.mu.RUnlock()
		return nil, 0, net.ErrClosed
	}
	tlsProfile := opener.tls
	tlsGen := opener.tlsGeneration
	dialFn := opener.dial
	deadlineFn := opener.deadline
	opener.mu.RUnlock()

	raw, err := dialFn(ctx, address)
	if err != nil || raw == nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, 0, errors.Join(err, errGatewayReplicaControl)
	}
	connection, err := tlsProfile.Client(
		ctx, raw, node, rafttransport.TrafficShardControl, deadlineFn,
	)
	if err != nil {
		// A failed TLS handshake does not transfer ownership of the raw
		// transport. Leaving it open lets exact control retries accumulate
		// half-open server handshakes until the shard is effectively wedged.
		_ = raw.Close()
		return nil, 0, err
	}
	opener.handshakes.Add(1)

	opener.mu.RLock()
	closed := opener.closed
	opener.mu.RUnlock()
	if closed {
		_ = connection.Close()
		return nil, 0, net.ErrClosed
	}
	return connection, tlsGen, nil
}

func closePeerConnections(connections []rafttransport.PeerConnection) error {
	var err error
	for _, conn := range connections {
		if conn == nil {
			continue
		}
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	return err
}

func isShardControlTransportClosed(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	return errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED)
}

func writeAllConn(conn net.Conn, data []byte) error {
	for offset := 0; offset < len(data); {
		n, err := conn.Write(data[offset:])
		if n > 0 {
			offset += n
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// gatewayPooledPeerConnection wraps an authenticated shard-control connection
// checked out from gatewayShardControlOpener. It transparently redials once on
// broken pipe/EOF for reused idle connections before any response bytes arrive,
// and returns clean completed connections to the idle pool on Close().
type gatewayPooledPeerConnection struct {
	opener  *gatewayShardControlOpener
	key     gatewayShardControlPoolKey
	release func()

	mu            sync.Mutex
	conn          rafttransport.PeerConnection
	tlsGen        uint64
	peerIdentity  rafttransport.PeerIdentity
	peerKeyDigest [sha256.Size]byte
	trafficClass  rafttransport.TrafficClass
	localAddr     net.Addr
	remoteAddr    net.Addr
	reused        bool
	canRetry      bool
	reqBuf        []byte
	wrote         bool
	read          bool
	tainted       bool
	closed        bool
	ioActive      int
	readDeadline  time.Time
	writeDeadline time.Time
	cancelRedial  context.CancelFunc
}

func (opener *gatewayShardControlOpener) newPooledPeerConnection(
	key gatewayShardControlPoolKey,
	conn rafttransport.PeerConnection,
	tlsGen uint64,
	reused bool,
	release func(),
) *gatewayPooledPeerConnection {
	c := new(gatewayPooledPeerConnection)
	c.init(opener, key, conn, tlsGen, reused, release)
	return c
}

func (c *gatewayPooledPeerConnection) init(opener *gatewayShardControlOpener, key gatewayShardControlPoolKey, conn rafttransport.PeerConnection, tlsGen uint64, reused bool, release func()) {
	*c = gatewayPooledPeerConnection{
		opener:        opener,
		key:           key,
		release:       release,
		conn:          conn,
		tlsGen:        tlsGen,
		peerIdentity:  conn.PeerIdentity(),
		peerKeyDigest: conn.PeerKeyDigest(),
		trafficClass:  conn.TrafficClass(),
		localAddr:     conn.LocalAddr(),
		remoteAddr:    conn.RemoteAddr(),
		reused:        reused,
		canRetry:      reused,
	}
}

// A receipt query owns the stream exclusively until it joins all I/O and
// calls Close exactly once. Keep the replay bytes inline for stale-idle
// redial, without pooling connection objects handed to arbitrary callers.
type receiptConnection struct {
	gatewayPooledPeerConnection
	frame [160]byte
}

var receiptConnections = memlife.NewPool(nil, (*receiptConnection).reset)

func (c *receiptConnection) reset() bool {
	// Drop the opener, transport and any request spill beyond the inline frame.
	*c = receiptConnection{}
	return true
}

func (opener *gatewayShardControlOpener) borrowReceiptConnection(key gatewayShardControlPoolKey, idle gatewayIdleShardControlConn) *receiptConnection {
	c := receiptConnections.Get()
	c.init(opener, key, idle.conn, idle.tlsGen, true, nil)
	c.reqBuf = c.frame[:0]
	return c
}

func (c *receiptConnection) Close() error {
	err := c.gatewayPooledPeerConnection.Close()
	<-c.opener.slots
	receiptConnections.Put(c)
	return err
}

func (c *gatewayPooledPeerConnection) PeerIdentity() rafttransport.PeerIdentity {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peerIdentity
}

func (c *gatewayPooledPeerConnection) PeerKeyDigest() [sha256.Size]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peerKeyDigest
}

func (c *gatewayPooledPeerConnection) TrafficClass() rafttransport.TrafficClass {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.trafficClass
}

func (c *gatewayPooledPeerConnection) LocalAddr() net.Addr {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.localAddr
}

func (c *gatewayPooledPeerConnection) RemoteAddr() net.Addr {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.remoteAddr
}

func (c *gatewayPooledPeerConnection) finishIO(conn rafttransport.PeerConnection, tainted bool) {
	c.mu.Lock()
	if tainted {
		c.tainted = true
	}
	c.ioActive--
	closeNow := c.closed && c.ioActive == 0
	c.mu.Unlock()
	if closeNow {
		_ = conn.Close()
	}
}

func (c *gatewayPooledPeerConnection) abortRedial(conn rafttransport.PeerConnection) {
	if conn != nil {
		_ = conn.Close()
	}
	c.mu.Lock()
	c.canRetry = false
	c.reqBuf = nil
	c.tainted = true
	c.ioActive--
	c.mu.Unlock()
}

func (c *gatewayPooledPeerConnection) setDeadline(t time.Time, setRead, setWrite bool) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return net.ErrClosed
	}
	if setRead {
		c.readDeadline = t
	}
	if setWrite {
		c.writeDeadline = t
	}
	conn := c.conn
	c.ioActive++
	c.mu.Unlock()

	var err error
	switch {
	case setRead && setWrite:
		err = conn.SetDeadline(t)
	case setRead:
		err = conn.SetReadDeadline(t)
	default:
		err = conn.SetWriteDeadline(t)
	}
	c.finishIO(conn, err != nil)
	return err
}

func (c *gatewayPooledPeerConnection) SetDeadline(t time.Time) error {
	return c.setDeadline(t, true, true)
}

func (c *gatewayPooledPeerConnection) SetReadDeadline(t time.Time) error {
	return c.setDeadline(t, true, false)
}

func (c *gatewayPooledPeerConnection) SetWriteDeadline(t time.Time) error {
	return c.setDeadline(t, false, true)
}

func (c *gatewayPooledPeerConnection) Write(p []byte) (int, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	conn := c.conn
	c.ioActive++
	if c.read {
		// Starting a new outbound request after an earlier response resets
		// c.read so the stream cannot be re-pooled unless a matching response
		// Read completes cleanly, and disables stale-idle replay because this
		// checkout has already carried an earlier RPC.
		c.read = false
		c.canRetry = false
		c.reqBuf = nil
	}
	canRetry := c.canRetry
	if canRetry {
		if len(c.reqBuf)+len(p) <= maxShardControlRetryBufferBytes {
			c.reqBuf = append(c.reqBuf, p...)
		} else {
			c.canRetry = false
			c.reqBuf = nil
			canRetry = false
		}
	}
	c.mu.Unlock()

	n, err := conn.Write(p)
	if err == nil {
		c.mu.Lock()
		if n < len(p) {
			c.tainted = true
		} else {
			c.wrote = true
		}
		c.ioActive--
		closeNow := c.closed && c.ioActive == 0
		c.mu.Unlock()
		if closeNow {
			_ = conn.Close()
		}
		return n, nil
	}

	if canRetry && isShardControlTransportClosed(err) {
		freshConn, redialErr := c.redialAndReplay(conn, false)
		if redialErr != nil {
			return 0, redialErr
		}
		c.mu.Lock()
		c.ioActive--
		closeNow := c.closed && c.ioActive == 0
		c.mu.Unlock()
		if closeNow {
			_ = freshConn.Close()
			return 0, net.ErrClosed
		}
		return len(p), nil
	}

	c.mu.Lock()
	c.canRetry = false
	c.reqBuf = nil
	c.tainted = true
	c.ioActive--
	closeNow := c.closed && c.ioActive == 0
	c.mu.Unlock()
	if closeNow {
		_ = conn.Close()
	}
	return n, err
}

func (c *gatewayPooledPeerConnection) Read(dst []byte) (int, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	conn := c.conn
	c.ioActive++
	canRetry := c.canRetry && len(c.reqBuf) > 0
	c.mu.Unlock()

	n, err := conn.Read(dst)
	if n > 0 {
		c.mu.Lock()
		c.canRetry = false
		c.reqBuf = nil
		c.read = true
		if err != nil {
			c.tainted = true
		}
		c.ioActive--
		closeNow := c.closed && c.ioActive == 0
		c.mu.Unlock()
		if closeNow {
			_ = conn.Close()
		}
		return n, err
	}

	if err != nil && canRetry && isShardControlTransportClosed(err) {
		freshConn, redialErr := c.redialAndReplay(conn, true)
		if redialErr != nil {
			return 0, redialErr
		}
		c.mu.Lock()
		rd := c.readDeadline
		c.mu.Unlock()
		if !rd.IsZero() {
			if deadlineErr := freshConn.SetReadDeadline(rd); deadlineErr != nil {
				c.finishIO(freshConn, true)
				return 0, deadlineErr
			}
		}
		n, err = freshConn.Read(dst)
		c.mu.Lock()
		if n > 0 {
			c.read = true
		}
		if err != nil {
			c.tainted = true
		}
		c.ioActive--
		closeNow := c.closed && c.ioActive == 0
		c.mu.Unlock()
		if closeNow {
			_ = freshConn.Close()
		}
		return n, err
	}

	c.mu.Lock()
	if err != nil {
		c.canRetry = false
		c.reqBuf = nil
		c.tainted = true
	}
	c.ioActive--
	closeNow := c.closed && c.ioActive == 0
	c.mu.Unlock()
	if closeNow {
		_ = conn.Close()
	}
	return n, err
}

// redialAndReplay replaces a stale pooled connection with a freshly dialed
// authenticated stream and replays the buffered request bytes. Caller MUST
// hold one c.ioActive reference; on error this method decrements c.ioActive.
func (c *gatewayPooledPeerConnection) redialAndReplay(
	deadConn rafttransport.PeerConnection,
	fromRead bool,
) (rafttransport.PeerConnection, error) {
	_ = deadConn.Close()

	c.mu.Lock()
	if c.closed {
		c.canRetry = false
		c.reqBuf = nil
		c.tainted = true
		c.ioActive--
		c.mu.Unlock()
		return nil, net.ErrClosed
	}
	reqBytes := append([]byte(nil), c.reqBuf...)
	ioDeadline := c.writeDeadline
	if fromRead {
		ioDeadline = c.readDeadline
	}
	baseCtx := c.opener.closeCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	redialCtx, cancel := context.WithCancel(baseCtx)
	if !ioDeadline.IsZero() {
		var deadlineCancel context.CancelFunc
		redialCtx, deadlineCancel = context.WithDeadline(redialCtx, ioDeadline)
		prevCancel := cancel
		cancel = func() {
			deadlineCancel()
			prevCancel()
		}
	}
	c.cancelRedial = cancel
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.cancelRedial = nil
		c.mu.Unlock()
	}()

	freshConn, freshTLSGen, err := c.opener.dialFresh(redialCtx, c.key.node, c.key.address)
	if err != nil {
		c.abortRedial(nil)
		return nil, err
	}
	if !ioDeadline.IsZero() {
		if err := freshConn.SetWriteDeadline(ioDeadline); err != nil {
			c.abortRedial(freshConn)
			return nil, err
		}
	}
	if err := writeAllConn(freshConn, reqBytes); err != nil {
		c.abortRedial(freshConn)
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.canRetry = false
		c.reqBuf = nil
		c.tainted = true
		c.ioActive--
		c.mu.Unlock()
		_ = freshConn.Close()
		return nil, net.ErrClosed
	}
	readDeadline := c.readDeadline
	writeDeadline := c.writeDeadline
	c.mu.Unlock()

	if !readDeadline.IsZero() {
		if err := freshConn.SetReadDeadline(readDeadline); err != nil {
			c.abortRedial(freshConn)
			return nil, err
		}
	}
	if fromRead || !writeDeadline.IsZero() {
		if err := freshConn.SetWriteDeadline(writeDeadline); err != nil {
			c.abortRedial(freshConn)
			return nil, err
		}
	}

	c.mu.Lock()
	if c.closed {
		c.canRetry = false
		c.reqBuf = nil
		c.tainted = true
		c.ioActive--
		c.mu.Unlock()
		_ = freshConn.Close()
		return nil, net.ErrClosed
	}
	c.conn = freshConn
	c.tlsGen = freshTLSGen
	c.peerIdentity = freshConn.PeerIdentity()
	c.peerKeyDigest = freshConn.PeerKeyDigest()
	c.trafficClass = freshConn.TrafficClass()
	c.localAddr = freshConn.LocalAddr()
	c.remoteAddr = freshConn.RemoteAddr()
	c.reused = false
	c.canRetry = false
	c.reqBuf = nil
	c.wrote = true
	c.mu.Unlock()
	return freshConn, nil
}

// Taint marks this checked-out connection as unpoolable so Close discards the
// underlying authenticated transport instead of returning it to the idle pool.
func (c *gatewayPooledPeerConnection) Taint() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.tainted = true
	c.canRetry = false
	c.reqBuf = nil
	c.mu.Unlock()
}

func (c *gatewayPooledPeerConnection) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	cancelRedial := c.cancelRedial
	conn := c.conn
	tlsGen := c.tlsGen
	ioActive := c.ioActive
	if ioActive > 0 {
		c.tainted = true
	}
	poolable := c.wrote && c.read && !c.tainted && ioActive == 0
	release := c.release
	c.release = nil
	c.reqBuf = nil
	c.mu.Unlock()

	if cancelRedial != nil {
		cancelRedial()
	}
	var closeErr error
	if poolable {
		c.opener.putIdle(c.key, conn, tlsGen)
	} else if conn != nil {
		closeErr = conn.Close()
	}
	if release != nil {
		release()
	}
	return closeErr
}

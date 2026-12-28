package pgwire

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Asynchronous LISTEN / UNLISTEN / NOTIFY / pg_notify() support.
//
// # Concurrency and delivery invariants
//
// A server owns one notifyHub shared by all sessions. Publishers never write to
// another session's net.Conn or writer: they append to the target session's
// bounded notifyQueue under notifyMu and, if that session is parked idle in
// bufio.Reader.Peek(1), interrupt the read with an expired read deadline. The
// target session's own goroutine wakes up, drains notifyQueue, and writes
// NotificationResponse ('A') frames through its single-owner writer.
//
// This preserves the package's single-writer invariant, requires zero extra
// goroutines per session, prevents a slow or stalled listener from blocking a
// publisher or leaking memory, and delivers notifications both asynchronously
// while idle and immediately before ReadyForQuery.

const (
	// MaxNotifyPayloadBytes matches PostgreSQL's NOTIFY_PAYLOAD_MAX_LENGTH.
	MaxNotifyPayloadBytes = 8000
	// maxNotifyPayloadBytes is the internal alias used by pgwire validation.
	maxNotifyPayloadBytes = MaxNotifyPayloadBytes
	// maxSessionNotifyQueue bounds unread notifications retained per session so
	// a slow or stalled listener cannot cause unbounded memory growth.
	maxSessionNotifyQueue = 1024
	// maxTxPendingNotifies bounds notifications staged inside one open
	// transaction before COMMIT.
	maxTxPendingNotifies = 16384
)

type notification struct {
	pid     int32
	channel string
	payload string
}

type queuedNotify struct {
	channel string
	payload string
}

type txListenKind uint8

const (
	txListenAdd txListenKind = iota
	txListenRemove
	txListenRemoveAll
)

type txListenOp struct {
	kind    txListenKind
	channel string
}

// txNotifySavepoint is one open savepoint of the transaction block: the
// pending notifications and listens it can roll back to, and the access mode
// in force when it was created, which RELEASE and ROLLBACK TO restore as
// PostgreSQL restores XactReadOnly at subtransaction end. A non-empty stack
// means the block is inside a subtransaction.
type txNotifySavepoint struct {
	name        string
	notifyCount int
	listenCount int
	readOnly    bool
	// paramCount is the parameter-change journal's length at the savepoint.
	paramCount int
}

// notifyCommand is a decoded LISTEN, UNLISTEN, or NOTIFY statement.
type notifyCommand struct {
	channel string
	payload string
	all     bool // UNLISTEN *
}

// pgNotifyArg is one argument to SELECT pg_notify(channel, payload).
type pgNotifyArg struct {
	isParam bool
	param   int // 1-based wire parameter index
	isNull  bool
	literal string
}

// pgNotifyCommand is a decoded SELECT [pg_catalog.]pg_notify(ch, payload).
type pgNotifyCommand struct {
	channel pgNotifyArg
	payload pgNotifyArg
	alias   string
}

const notifyLinearLimit = 16

type notifyChannelEntry struct {
	nameOff uint32
	nameLen uint32
	subOff  uint32
	subLen  uint32
}

type notifySnapshot struct {
	entries   []notifyChannelEntry
	nameArena []byte
	allSubs   []*session
	byName    bytemap.Table[uint32] // populated when len(entries) > notifyLinearLimit
}

func (s *notifySnapshot) lookup(channel string) []*session {
	if s == nil {
		return nil
	}
	if s.byName.Len() > 0 {
		idx, ok := s.byName.GetString(channel)
		if !ok {
			return nil
		}
		e := s.entries[idx]
		return s.allSubs[e.subOff : e.subOff+e.subLen]
	}
	for i := range s.entries {
		e := s.entries[i]
		if len(channel) == int(e.nameLen) && string(s.nameArena[e.nameOff:e.nameOff+e.nameLen]) == channel {
			return s.allSubs[e.subOff : e.subOff+e.subLen]
		}
	}
	return nil
}

type notifyChanSubs struct {
	subs pgUint64Map[*session]
}

var nextNotifySessionID atomic.Uint64

func sessionNotifyID(s *session) uint64 {
	if id := s.notifyID.Load(); id != 0 {
		return id
	}
	id := nextNotifySessionID.Add(1)
	if s.notifyID.CompareAndSwap(0, id) {
		return id
	}
	return s.notifyID.Load()
}

// notifyHub routes notifications between sessions on one Server.
type notifyHub struct {
	snap atomic.Pointer[notifySnapshot]

	mu       sync.RWMutex
	channels bytemap.Table[uint32]
	chanSlab []notifyChanSubs
	chanFree []uint32

	bySess   pgUint64Map[uint32]
	sessSlab []bytemap.Set
	sessFree []uint32
}

func (h *notifyHub) queueUsage() float64 {
	if h == nil {
		return 0
	}
	snap := h.snap.Load()
	if snap == nil {
		return 0
	}
	maxQueued := 0
	for _, sub := range snap.allSubs {
		if !sub.notifyPending.Load() {
			continue
		}
		sub.notifyMu.Lock()
		n := len(sub.notifyQueue)
		sub.notifyMu.Unlock()
		if n > maxQueued {
			maxQueued = n
		}
	}
	if maxQueued == 0 {
		return 0
	}
	return float64(maxQueued) / float64(maxSessionNotifyQueue)
}

func newNotifyHub() *notifyHub {
	return &notifyHub{}
}

// rebuildSnapshotLocked publishes a fresh immutable snapshot for wait-free
// publish() calls. Must be called with h.mu held for writing.
func (h *notifyHub) rebuildSnapshotLocked() {
	n := h.channels.Len()
	if n == 0 {
		h.snap.Store(nil)
		return
	}
	totalSubs := 0
	totalNameBytes := 0
	h.channels.Iterate(func(ch []byte, idx uint32) bool {
		totalSubs += h.chanSlab[idx].subs.len()
		totalNameBytes += len(ch)
		return true
	})
	snap := &notifySnapshot{
		entries:   make([]notifyChannelEntry, 0, n),
		nameArena: make([]byte, 0, totalNameBytes),
		allSubs:   make([]*session, 0, totalSubs),
	}
	useIndex := n > notifyLinearLimit
	if useIndex {
		snap.byName.Reserve(n)
	}
	h.channels.Iterate(func(ch []byte, idx uint32) bool {
		nameOff := uint32(len(snap.nameArena))
		snap.nameArena = append(snap.nameArena, ch...)
		subOff := uint32(len(snap.allSubs))
		h.chanSlab[idx].subs.forEach(func(k uint64, v *session) bool {
			if k != 0 {
				snap.allSubs = append(snap.allSubs, v)
			}
			return true
		})
		entryIdx := uint32(len(snap.entries))
		snap.entries = append(snap.entries, notifyChannelEntry{
			nameOff: nameOff,
			nameLen: uint32(len(ch)),
			subOff:  subOff,
			subLen:  uint32(len(snap.allSubs)) - subOff,
		})
		if useIndex {
			snap.byName.Put(ch, entryIdx)
		}
		return true
	})
	h.snap.Store(snap)
}

// subscribe registers s on channel (idempotent) and returns s's active channel count.
func (h *notifyHub) subscribe(s *session, channel string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	chanIdx, ok := h.channels.GetString(channel)
	if !ok {
		if n := len(h.chanFree); n > 0 {
			chanIdx = h.chanFree[n-1]
			h.chanFree = h.chanFree[:n-1]
			h.chanSlab[chanIdx].subs = pgUint64Map[*session]{}
		} else {
			chanIdx = uint32(len(h.chanSlab))
			h.chanSlab = append(h.chanSlab, notifyChanSubs{})
		}
		h.channels.PutString(channel, chanIdx)
	}
	sid := sessionNotifyID(s)
	cs := &h.chanSlab[chanIdx]
	added := cs.subs.set(sid, s)
	sessIdx, hasSess := h.bySess.get(sid)
	if !hasSess {
		if n := len(h.sessFree); n > 0 {
			sessIdx = h.sessFree[n-1]
			h.sessFree = h.sessFree[:n-1]
		} else {
			sessIdx = uint32(len(h.sessSlab))
			h.sessSlab = append(h.sessSlab, bytemap.Set{})
		}
		h.bySess.set(sid, sessIdx)
	}
	chans := &h.sessSlab[sessIdx]
	chans.AddString(channel)
	if added {
		h.rebuildSnapshotLocked()
	}
	return chans.Len()
}

// unsubscribe removes s from channel (idempotent) and returns s's remaining channel count.
func (h *notifyHub) unsubscribe(s *session, channel string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	sid := s.notifyID.Load()
	if sid == 0 {
		return 0
	}
	changed := false
	if chanIdx, ok := h.channels.GetString(channel); ok {
		cs := &h.chanSlab[chanIdx]
		if cs.subs.delete(sid) {
			changed = true
			if cs.subs.len() == 0 {
				h.channels.DeleteString(channel)
				cs.subs = pgUint64Map[*session]{}
				h.chanFree = append(h.chanFree, chanIdx)
			}
		}
	}
	if changed {
		h.rebuildSnapshotLocked()
	}
	sessIdx, hasSess := h.bySess.get(sid)
	if !hasSess {
		return 0
	}
	chans := &h.sessSlab[sessIdx]
	chans.DeleteString(channel)
	if chans.Len() == 0 {
		_ = chans.Close()
		h.sessFree = append(h.sessFree, sessIdx)
		h.bySess.delete(sid)
		return 0
	}
	return chans.Len()
}

// unsubscribeAll removes s from every channel it is listening on.
func (h *notifyHub) unsubscribeAll(s *session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sid := s.notifyID.Load()
	if sid == 0 {
		return
	}
	sessIdx, hasSess := h.bySess.get(sid)
	if !hasSess {
		return
	}
	chans := &h.sessSlab[sessIdx]
	if chans.Len() == 0 {
		_ = chans.Close()
		h.sessFree = append(h.sessFree, sessIdx)
		h.bySess.delete(sid)
		return
	}
	chans.Iterate(func(ch []byte) bool {
		if chanIdx, ok := h.channels.Get(ch); ok {
			cs := &h.chanSlab[chanIdx]
			cs.subs.delete(sid)
			if cs.subs.len() == 0 {
				h.channels.Delete(ch)
				cs.subs = pgUint64Map[*session]{}
				h.chanFree = append(h.chanFree, chanIdx)
			}
		}
		return true
	})
	_ = chans.Close()
	h.sessFree = append(h.sessFree, sessIdx)
	h.bySess.delete(sid)
	h.rebuildSnapshotLocked()
}

// publish delivers (pid, channel, payload) to every session currently listening
// on channel without blocking on slow or stalled listeners. Wait-free on the
// hub lookup path.
func (h *notifyHub) publish(pid int32, channel, payload string) int {
	subs := h.snap.Load().lookup(channel)
	if len(subs) == 0 {
		return 0
	}
	n := notification{pid: pid, channel: channel, payload: payload}
	delivered := 0
	for _, sub := range subs {
		if sub.enqueueNotification(n) {
			delivered++
		}
	}
	return delivered
}

// enqueueNotification appends n to s's bounded queue and wakes s if it is
// parked idle waiting for the next frontend message.
func (s *session) enqueueNotification(n notification) bool {
	s.notifyMu.Lock()
	if s.notifyClosed {
		s.notifyMu.Unlock()
		return false
	}
	if len(s.notifyQueue) >= maxSessionNotifyQueue {
		s.notifyDropped++
		s.notifyMu.Unlock()
		return false
	}
	s.notifyQueue = append(s.notifyQueue, n)
	s.notifyPending.Store(true)
	if s.notifyWaiting && !s.notifyWoken {
		s.notifyWoken = true
		if s.conn != nil {
			_ = s.conn.SetReadDeadline(time.Unix(1, 0))
		}
	}
	s.notifyMu.Unlock()
	return true
}

// writePendingNotifications drains any queued notifications into s.w without
// flushing. Must be called only by the session goroutine when the connection is
// at a clean message boundary outside a transaction.
func (s *session) writePendingNotifications() {
	if !s.notifyPending.Load() {
		return
	}
	s.notifyMu.Lock()
	if len(s.notifyQueue) == 0 {
		s.notifyPending.Store(false)
		s.notifyMu.Unlock()
		return
	}
	s.notifyDrain = append(s.notifyDrain[:0], s.notifyQueue...)
	clear(s.notifyQueue)
	s.notifyQueue = s.notifyQueue[:0]
	s.notifyPending.Store(false)
	s.notifyMu.Unlock()

	for _, n := range s.notifyDrain {
		s.w.notificationResponse(n.pid, n.channel, n.payload)
	}
	clear(s.notifyDrain)
	s.notifyDrain = s.notifyDrain[:0]
}

// flushNotifications drains and flushes any queued notifications to the wire.
func (s *session) flushNotifications() error {
	if !s.notifyPending.Load() {
		return nil
	}
	s.writePendingNotifications()
	return s.flush()
}

func (s *session) unlistenAll() {
	if s.server != nil && s.server.notifyHub != nil {
		s.server.notifyHub.unsubscribeAll(s)
	}
	s.notifyListenCount = 0
}

func (s *session) emitNotification(channel, payload string) error {
	if err := validateNotifyChannel(channel); err != nil {
		return err
	}
	if err := validateNotifyPayload(payload); err != nil {
		return err
	}
	if s.transactionStatus() != statusIdle {
		if len(s.txPendingNotifies) >= maxTxPendingNotifies {
			return newError(sqlstateProgramLimitExceeded,
				"too many notifications queued in a single transaction")
		}
		s.txPendingNotifies = append(s.txPendingNotifies, queuedNotify{
			channel: strings.Clone(channel),
			payload: strings.Clone(payload),
		})
		return nil
	}
	if s.server != nil {
		s.server.publishNotificationCloneIfNeeded(s.operationContext(), s.pid, channel, payload)
	}
	return nil
}

func newNotifyOrigin() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("pgwire: generate notification origin: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

// publishNotification delivers (pid, channel, payload) to local listeners
// immediately and, when a cluster NotificationBroker is configured, broadcasts
// the committed event to remote gateways.
func (s *Server) publishNotification(ctx context.Context, pid int32, channel, payload string) {
	if s == nil || s.notifyHub == nil {
		return
	}
	// Always deliver locally first so same-server listeners (including self)
	// receive the notification synchronously before ReadyForQuery, and single-
	// server / embedded deployments incur zero broker overhead.
	s.notifyHub.publish(pid, channel, payload)
	if s.notifyBroker == nil || s.notifyClosed.Load() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	_ = s.notifyBroker.Publish(ctx, NotificationEvent{
		Origin:  s.notifyOrigin,
		PID:     pid,
		Channel: channel,
		Payload: payload,
	})
}

// publishNotificationCloneIfNeeded avoids cloning channel and payload when
// neither local subscribers nor a cluster broker exist.
func (s *Server) publishNotificationCloneIfNeeded(ctx context.Context, pid int32, channel, payload string) {
	if s == nil || s.notifyHub == nil {
		return
	}
	subs := s.notifyHub.snap.Load().lookup(channel)
	hasBroker := s.notifyBroker != nil && !s.notifyClosed.Load()
	if len(subs) == 0 && !hasBroker {
		return
	}
	ch := strings.Clone(channel)
	pl := strings.Clone(payload)
	if len(subs) > 0 {
		n := notification{pid: pid, channel: ch, payload: pl}
		for _, sub := range subs {
			sub.enqueueNotification(n)
		}
	}
	if !hasBroker {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	_ = s.notifyBroker.Publish(ctx, NotificationEvent{
		Origin:  s.notifyOrigin,
		PID:     pid,
		Channel: ch,
		Payload: pl,
	})
}

// deliverExternalNotification handles one notification received from the
// cluster NotificationBroker, filtering out events originated by this Server
// so local listeners never observe duplicates.
func (s *Server) deliverExternalNotification(ev NotificationEvent) {
	if s == nil || s.notifyHub == nil || s.notifyClosed.Load() {
		return
	}
	if ev.Origin != "" && ev.Origin == s.notifyOrigin {
		return
	}
	if validateNotifyChannel(ev.Channel) != nil || validateNotifyPayload(ev.Payload) != nil {
		return
	}
	subs := s.notifyHub.snap.Load().lookup(ev.Channel)
	if len(subs) == 0 {
		return
	}
	n := notification{pid: ev.PID, channel: strings.Clone(ev.Channel), payload: strings.Clone(ev.Payload)}
	for _, sub := range subs {
		sub.enqueueNotification(n)
	}
}

func (s *Server) unsubscribeNotifications() {
	if s == nil {
		return
	}
	s.notifyUnsubOnce.Do(func() {
		if s.notifyUnsubscribe != nil {
			s.notifyUnsubscribe()
		}
	})
}

// commitTxNotifications applies any LISTEN/UNLISTEN operations queued in the
// transaction and then delivers all notifications queued during the transaction,
// deduplicating identical (channel, payload) pairs while preserving first-seen
// order (matching PostgreSQL).

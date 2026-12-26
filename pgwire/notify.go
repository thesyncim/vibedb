package pgwire

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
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
	subs map[*session]struct{}
}

// notifyHub routes notifications between sessions on one Server.
type notifyHub struct {
	snap atomic.Pointer[notifySnapshot]

	mu       sync.RWMutex
	channels bytemap.Table[uint32]
	chanSlab []notifyChanSubs
	chanFree []uint32

	bySess   map[*session]uint32
	sessSlab []bytemap.Set
	sessFree []uint32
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
		totalSubs += len(h.chanSlab[idx].subs)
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
		for sub := range h.chanSlab[idx].subs {
			snap.allSubs = append(snap.allSubs, sub)
		}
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
			h.chanSlab[chanIdx].subs = make(map[*session]struct{}, 1)
		} else {
			chanIdx = uint32(len(h.chanSlab))
			h.chanSlab = append(h.chanSlab, notifyChanSubs{
				subs: make(map[*session]struct{}, 1),
			})
		}
		h.channels.PutString(channel, chanIdx)
	}
	cs := &h.chanSlab[chanIdx]
	_, existed := cs.subs[s]
	cs.subs[s] = struct{}{}
	if h.bySess == nil {
		h.bySess = make(map[*session]uint32)
	}
	sessIdx, hasSess := h.bySess[s]
	if !hasSess {
		if n := len(h.sessFree); n > 0 {
			sessIdx = h.sessFree[n-1]
			h.sessFree = h.sessFree[:n-1]
		} else {
			sessIdx = uint32(len(h.sessSlab))
			h.sessSlab = append(h.sessSlab, bytemap.Set{})
		}
		h.bySess[s] = sessIdx
	}
	chans := &h.sessSlab[sessIdx]
	chans.AddString(channel)
	if !existed {
		h.rebuildSnapshotLocked()
	}
	return chans.Len()
}

// unsubscribe removes s from channel (idempotent) and returns s's remaining channel count.
func (h *notifyHub) unsubscribe(s *session, channel string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	changed := false
	if chanIdx, ok := h.channels.GetString(channel); ok {
		cs := &h.chanSlab[chanIdx]
		if _, exists := cs.subs[s]; exists {
			delete(cs.subs, s)
			changed = true
			if len(cs.subs) == 0 {
				h.channels.DeleteString(channel)
				cs.subs = nil
				h.chanFree = append(h.chanFree, chanIdx)
			}
		}
	}
	if changed {
		h.rebuildSnapshotLocked()
	}
	sessIdx, hasSess := h.bySess[s]
	if !hasSess {
		return 0
	}
	chans := &h.sessSlab[sessIdx]
	chans.DeleteString(channel)
	if chans.Len() == 0 {
		_ = chans.Close()
		h.sessFree = append(h.sessFree, sessIdx)
		delete(h.bySess, s)
		return 0
	}
	return chans.Len()
}

// unsubscribeAll removes s from every channel it is listening on.
func (h *notifyHub) unsubscribeAll(s *session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sessIdx, hasSess := h.bySess[s]
	if !hasSess {
		return
	}
	chans := &h.sessSlab[sessIdx]
	if chans.Len() == 0 {
		_ = chans.Close()
		h.sessFree = append(h.sessFree, sessIdx)
		delete(h.bySess, s)
		return
	}
	chans.Iterate(func(ch []byte) bool {
		if chanIdx, ok := h.channels.Get(ch); ok {
			cs := &h.chanSlab[chanIdx]
			delete(cs.subs, s)
			if len(cs.subs) == 0 {
				h.channels.Delete(ch)
				cs.subs = nil
				h.chanFree = append(h.chanFree, chanIdx)
			}
		}
		return true
	})
	_ = chans.Close()
	h.sessFree = append(h.sessFree, sessIdx)
	delete(h.bySess, s)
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
func (s *session) commitTxNotifications() {
	if len(s.txPendingListens) == 0 && len(s.txPendingNotifies) == 0 {
		if len(s.txNotifySavepoints) > 0 {
			clear(s.txNotifySavepoints)
			s.txNotifySavepoints = s.txNotifySavepoints[:0]
		}
		return
	}
	var hub *notifyHub
	if s.server != nil {
		hub = s.server.notifyHub
	}
	if len(s.txPendingListens) > 0 {
		if hub != nil {
			for _, op := range s.txPendingListens {
				switch op.kind {
				case txListenAdd:
					s.notifyListenCount = hub.subscribe(s, op.channel)
				case txListenRemove:
					s.notifyListenCount = hub.unsubscribe(s, op.channel)
				case txListenRemoveAll:
					hub.unsubscribeAll(s)
					s.notifyListenCount = 0
				}
			}
		}
		clear(s.txPendingListens)
		s.txPendingListens = s.txPendingListens[:0]
	}

	pending := s.txPendingNotifies
	if len(pending) == 0 {
		if len(s.txNotifySavepoints) > 0 {
			clear(s.txNotifySavepoints)
			s.txNotifySavepoints = s.txNotifySavepoints[:0]
		}
		return
	}
	if s.server != nil && hub != nil {
		ctx := s.operationContext()
		if len(pending) == 1 {
			s.server.publishNotification(ctx, s.pid, pending[0].channel, pending[0].payload)
		} else if len(pending) <= 8 {
			for i, n := range pending {
				dup := false
				for j := 0; j < i; j++ {
					if pending[j] == n {
						dup = true
						break
					}
				}
				if !dup {
					s.server.publishNotification(ctx, s.pid, n.channel, n.payload)
				}
			}
		} else {
			seen := make(map[queuedNotify]struct{}, len(pending))
			for _, n := range pending {
				if _, exists := seen[n]; exists {
					continue
				}
				seen[n] = struct{}{}
				s.server.publishNotification(ctx, s.pid, n.channel, n.payload)
			}
		}
	}
	clear(s.txPendingNotifies)
	s.txPendingNotifies = s.txPendingNotifies[:0]
	clear(s.txNotifySavepoints)
	s.txNotifySavepoints = s.txNotifySavepoints[:0]
}

// discardTxNotifications drops all LISTEN/UNLISTEN operations and notifications
// queued in the current transaction.
func (s *session) discardTxNotifications() {
	if len(s.txPendingListens) > 0 {
		clear(s.txPendingListens)
		s.txPendingListens = s.txPendingListens[:0]
	}
	if len(s.txPendingNotifies) > 0 {
		clear(s.txPendingNotifies)
		s.txPendingNotifies = s.txPendingNotifies[:0]
	}
	if len(s.txNotifySavepoints) > 0 {
		clear(s.txNotifySavepoints)
		s.txNotifySavepoints = s.txNotifySavepoints[:0]
	}
}

func (s *session) recordNotifySavepoint(name string) {
	s.txNotifySavepoints = append(s.txNotifySavepoints, txNotifySavepoint{
		name:        name,
		notifyCount: len(s.txPendingNotifies),
		listenCount: len(s.txPendingListens),
		readOnly:    s.transactionReadOnly,
		paramCount:  len(s.txParamUndo),
	})
}

// releaseNotifySavepoint pops name and every later savepoint, reporting the
// access mode in force when name was created.
func (s *session) releaseNotifySavepoint(name string) (readOnly, found bool) {
	for i := len(s.txNotifySavepoints) - 1; i >= 0; i-- {
		if strings.EqualFold(s.txNotifySavepoints[i].name, name) {
			readOnly = s.txNotifySavepoints[i].readOnly
			clear(s.txNotifySavepoints[i:])
			s.txNotifySavepoints = s.txNotifySavepoints[:i]
			return readOnly, true
		}
	}
	return false, false
}

// rollbackNotifySavepoint discards what followed name, keeping name itself,
// and reports the access mode in force when name was created.
func (s *session) rollbackNotifySavepoint(name string) (readOnly, found bool) {
	for i := len(s.txNotifySavepoints) - 1; i >= 0; i-- {
		if strings.EqualFold(s.txNotifySavepoints[i].name, name) {
			readOnly = s.txNotifySavepoints[i].readOnly
			s.rollbackTxParams(s.txNotifySavepoints[i].paramCount)
			keepNotifies := s.txNotifySavepoints[i].notifyCount
			if keepNotifies < len(s.txPendingNotifies) {
				clear(s.txPendingNotifies[keepNotifies:])
				s.txPendingNotifies = s.txPendingNotifies[:keepNotifies]
			}
			keepListens := s.txNotifySavepoints[i].listenCount
			if keepListens < len(s.txPendingListens) {
				clear(s.txPendingListens[keepListens:])
				s.txPendingListens = s.txPendingListens[:keepListens]
			}
			// PostgreSQL keeps the target savepoint itself active after ROLLBACK TO.
			if i+1 < len(s.txNotifySavepoints) {
				clear(s.txNotifySavepoints[i+1:])
				s.txNotifySavepoints = s.txNotifySavepoints[:i+1]
			}
			return readOnly, true
		}
	}
	return false, false
}

func (s *session) executeListen(cmd *notifyCommand) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if s.transactionStatus() != statusIdle {
		if len(s.txPendingListens) >= maxTxPendingNotifies {
			return newError(sqlstateProgramLimitExceeded,
				"too many LISTEN/UNLISTEN operations queued in a single transaction")
		}
		s.txPendingListens = append(s.txPendingListens, txListenOp{
			kind:    txListenAdd,
			channel: strings.Clone(cmd.channel),
		})
	} else if s.server != nil && s.server.notifyHub != nil {
		s.notifyListenCount = s.server.notifyHub.subscribe(s, cmd.channel)
	}
	_ = s.takeCancel()
	s.w.commandComplete("LISTEN")
	return nil
}

func (s *session) executeUnlisten(cmd *notifyCommand) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if s.transactionStatus() != statusIdle {
		if len(s.txPendingListens) >= maxTxPendingNotifies {
			return newError(sqlstateProgramLimitExceeded,
				"too many LISTEN/UNLISTEN operations queued in a single transaction")
		}
		if cmd.all {
			s.txPendingListens = append(s.txPendingListens, txListenOp{kind: txListenRemoveAll})
		} else {
			s.txPendingListens = append(s.txPendingListens, txListenOp{
				kind:    txListenRemove,
				channel: strings.Clone(cmd.channel),
			})
		}
	} else if s.server != nil && s.server.notifyHub != nil {
		if cmd.all {
			s.server.notifyHub.unsubscribeAll(s)
			s.notifyListenCount = 0
		} else {
			s.notifyListenCount = s.server.notifyHub.unsubscribe(s, cmd.channel)
		}
	}
	_ = s.takeCancel()
	s.w.commandComplete("UNLISTEN")
	return nil
}

func (s *session) executeNotify(cmd *notifyCommand) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if err := s.emitNotification(cmd.channel, cmd.payload); err != nil {
		return err
	}
	_ = s.takeCancel()
	s.w.commandComplete("NOTIFY")
	return nil
}

func (s *session) executePGNotify(p *portal, limit int32) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	stmt := p.stmt
	if p.row == 0 {
		ch, chNull, err := resolvePGNotifyArg(stmt.pgNotify.channel, p.wireArgs)
		if err != nil {
			return err
		}
		if chNull || ch == "" {
			return newError(sqlstateInvalidParameterValue, "channel name cannot be empty")
		}
		payload, payloadNull, err := resolvePGNotifyArg(stmt.pgNotify.payload, p.wireArgs)
		if err != nil {
			return err
		}
		if payloadNull {
			payload = ""
		}
		if err := s.emitNotification(ch, payload); err != nil {
			return err
		}
		empty := ""
		if err := s.w.fixedRow(stmt.cols, []*string{&empty}, p.formats); err != nil {
			return err
		}
		p.row = 1
	}
	_ = s.takeCancel()
	s.w.commandComplete(stmt.tag)
	return nil
}

func resolvePGNotifyArg(arg pgNotifyArg, wireArgs []any) (string, bool, error) {
	if !arg.isParam {
		return arg.literal, arg.isNull, nil
	}
	idx := arg.param - 1
	if idx < 0 || idx >= len(wireArgs) {
		return "", false, newError(sqlstateProtocolViolation,
			fmt.Sprintf("missing bound parameter $%d for pg_notify", arg.param))
	}
	v := wireArgs[idx]
	if v == nil {
		return "", true, nil
	}
	switch x := v.(type) {
	case *string:
		if x == nil {
			return "", true, nil
		}
		return *x, false, nil
	case string:
		return x, false, nil
	case []byte:
		return byteview.String(x), false, nil
	case *[]byte:
		if x == nil {
			return "", true, nil
		}
		return byteview.String(*x), false, nil
	default:
		return fmt.Sprint(x), false, nil
	}
}

func validateNotifyChannel(channel string) error {
	if channel == "" {
		return newError(sqlstateInvalidParameterValue, "channel name cannot be empty")
	}
	if !utf8.ValidString(channel) {
		return newError(sqlstateCharacterNotInRepertoire, "channel name is not valid UTF-8")
	}
	if strings.IndexByte(channel, 0) >= 0 {
		return newError(sqlstateInvalidParameterValue, "channel name must not contain NUL byte")
	}
	return nil
}

func validateNotifyPayload(payload string) error {
	if len(payload) > maxNotifyPayloadBytes {
		return newError(sqlstateInvalidParameterValue, "payload string too long")
	}
	if !utf8.ValidString(payload) {
		return newError(sqlstateCharacterNotInRepertoire, "payload is not valid UTF-8")
	}
	if strings.IndexByte(payload, 0) >= 0 {
		return newError(sqlstateInvalidParameterValue, "payload must not contain NUL byte")
	}
	return nil
}

// parseChannelIdent parses one PostgreSQL channel identifier: unquoted
// identifiers fold ASCII uppercase to lowercase, while double-quoted
// identifiers preserve case and unescape doubled "".
func parseChannelIdent(s *scanner) (string, error) {
	s.skip()
	if s.cancelErr != nil {
		return "", s.cancelErr
	}
	if s.malformed {
		return "", newError(sqlstateSyntaxError, "unterminated block comment")
	}
	if s.pos >= len(s.src) {
		return "", newError(sqlstateSyntaxError, "expected channel name")
	}
	if s.src[s.pos] == '"' {
		var out strings.Builder
		i := s.pos + 1
		for i < len(s.src) {
			if s.canceledAt(i) {
				return "", s.cancelErr
			}
			if s.src[i] != '"' {
				out.WriteByte(s.src[i])
				i++
				continue
			}
			if i+1 < len(s.src) && s.src[i+1] == '"' {
				out.WriteByte('"')
				i += 2
				continue
			}
			s.pos = i + 1
			name := out.String()
			if name == "" {
				return "", newError(sqlstateSyntaxError, "zero-length delimited identifier")
			}
			if strings.IndexByte(name, 0) >= 0 {
				return "", newError(sqlstateInvalidParameterValue, "channel name must not contain NUL byte")
			}
			return name, nil
		}
		return "", newError(sqlstateSyntaxError, "unterminated quoted identifier")
	}
	start := s.pos
	first := s.src[s.pos]
	if !(first == '_' || (first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first >= 0x80) {
		return "", newError(sqlstateSyntaxError, "expected channel identifier")
	}
	s.pos++
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return "", s.cancelErr
		}
		c := s.src[s.pos]
		if isWordByte(c) || c == '$' || c >= 0x80 {
			s.pos++
			continue
		}
		break
	}
	raw := s.src[start:s.pos]
	return foldASCIIIdentifier(raw), nil
}

// foldASCIIIdentifier folds ASCII A-Z to a-z without allocating when already lowercase.
func foldASCIIIdentifier(s string) string {
	hasUpper := false
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return s
	}
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

func parseListenCancelable(src string, check func() error) (cmd *notifyCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "LISTEN") {
		return nil, newError(sqlstateSyntaxError, "expected LISTEN")
	}
	ch, err := parseChannelIdent(&s)
	if err != nil {
		return nil, err
	}
	if !s.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed LISTEN command")
	}
	if err := validateNotifyChannel(ch); err != nil {
		return nil, err
	}
	return &notifyCommand{channel: ch}, nil
}

func parseUnlistenCancelable(src string, check func() error) (cmd *notifyCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "UNLISTEN") {
		return nil, newError(sqlstateSyntaxError, "expected UNLISTEN")
	}
	if s.symbol('*') {
		if !s.atEnd() {
			return nil, newError(sqlstateSyntaxError, "malformed UNLISTEN command")
		}
		return &notifyCommand{all: true}, nil
	}
	ch, err := parseChannelIdent(&s)
	if err != nil {
		return nil, err
	}
	if !s.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed UNLISTEN command")
	}
	if err := validateNotifyChannel(ch); err != nil {
		return nil, err
	}
	return &notifyCommand{channel: ch}, nil
}

func parseNotifyCancelable(src string, check func() error) (cmd *notifyCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "NOTIFY") {
		return nil, newError(sqlstateSyntaxError, "expected NOTIFY")
	}
	ch, err := parseChannelIdent(&s)
	if err != nil {
		return nil, err
	}
	payload := ""
	if s.symbol(',') {
		p, ok := s.quoted()
		if !ok {
			if s.cancelErr != nil {
				return nil, s.cancelErr
			}
			return nil, newError(sqlstateSyntaxError, "NOTIFY payload must be a string literal")
		}
		payload = p
	}
	if !s.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed NOTIFY command")
	}
	if err := validateNotifyPayload(payload); err != nil {
		return nil, err
	}
	return &notifyCommand{channel: ch, payload: payload}, nil
}

// parsePGNotifySelectCancelable recognizes SELECT [pg_catalog.]pg_notify(arg1, arg2) [AS alias].
// Returns (cmd, wireParams, recognized, err).
func parsePGNotifySelectCancelable(
	src string,
	check func() error,
) (cmd *pgNotifyCommand, wireParams int, recognized bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			wireParams = 0
			recognized = false
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "SELECT") {
		return nil, 0, false, nil
	}
	word := s.word()
	if word == "" {
		return nil, 0, false, nil
	}
	if strings.EqualFold(word, "pg_catalog") && s.symbol('.') {
		word = s.word()
	}
	if !strings.EqualFold(word, "pg_notify") {
		return nil, 0, false, nil
	}
	if !s.symbol('(') {
		return nil, 0, false, nil
	}
	nextPositional := 0
	arg1, sawDollar1, sawQ1, err := parsePGNotifyArg(&s, &nextPositional)
	if err != nil {
		return nil, 0, true, err
	}
	if !s.symbol(',') {
		return nil, 0, true, newError(sqlstateSyntaxError, "pg_notify requires two arguments: (channel, payload)")
	}
	arg2, sawDollar2, sawQ2, err := parsePGNotifyArg(&s, &nextPositional)
	if err != nil {
		return nil, 0, true, err
	}
	if !s.symbol(')') {
		return nil, 0, true, newError(sqlstateSyntaxError, "pg_notify requires two arguments: (channel, payload)")
	}
	if (sawDollar1 || sawDollar2) && (sawQ1 || sawQ2) {
		return nil, 0, true, errMixedPlaceholders
	}
	alias := "pg_notify"
	if a, ok := parseAlias(&s); ok {
		alias = a
	}
	if !s.atEnd() {
		return nil, 0, false, nil
	}
	highest := 0
	if arg1.isParam && arg1.param > highest {
		highest = arg1.param
	}
	if arg2.isParam && arg2.param > highest {
		highest = arg2.param
	}
	return &pgNotifyCommand{
		channel: arg1,
		payload: arg2,
		alias:   alias,
	}, highest, true, nil
}

func parsePGNotifyArg(s *scanner, nextPositional *int) (pgNotifyArg, bool, bool, error) {
	s.skip()
	if s.cancelErr != nil {
		return pgNotifyArg{}, false, false, s.cancelErr
	}
	if s.pos >= len(s.src) {
		return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "expected pg_notify argument")
	}
	var arg pgNotifyArg
	var sawDollar, sawQ bool
	switch s.src[s.pos] {
	case '\'':
		lit, ok := s.quoted()
		if !ok {
			if s.cancelErr != nil {
				return pgNotifyArg{}, false, false, s.cancelErr
			}
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "unterminated string literal in pg_notify")
		}
		arg = pgNotifyArg{literal: lit}
	case '$':
		s.pos++
		if s.pos >= len(s.src) || s.src[s.pos] < '0' || s.src[s.pos] > '9' {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "invalid parameter reference in pg_notify")
		}
		num, ok := s.number()
		if !ok {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "invalid parameter reference in pg_notify")
		}
		idx, err := strconv.Atoi(num)
		if err != nil || idx <= 0 || idx > maxParameters {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "parameter number out of range in pg_notify")
		}
		arg = pgNotifyArg{isParam: true, param: idx}
		sawDollar = true
	case '?':
		s.pos++
		*nextPositional++
		arg = pgNotifyArg{isParam: true, param: *nextPositional}
		sawQ = true
	default:
		w := s.word()
		if !strings.EqualFold(w, "NULL") {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError,
				"pg_notify arguments must be string literals, NULL, or parameters ($1, $2)")
		}
		arg = pgNotifyArg{isNull: true}
	}
	if err := skipOptionalPGNotifyCast(s); err != nil {
		return pgNotifyArg{}, false, false, err
	}
	return arg, sawDollar, sawQ, nil
}

// skipOptionalPGNotifyCast accepts optional PostgreSQL string type casts
// such as ::text, ::varchar, ::character varying, ::bpchar, or ::name.
func skipOptionalPGNotifyCast(s *scanner) error {
	s.skip()
	if s.cancelErr != nil {
		return s.cancelErr
	}
	if s.pos+1 >= len(s.src) || s.src[s.pos] != ':' || s.src[s.pos+1] != ':' {
		return nil
	}
	s.pos += 2
	typ := s.word()
	if typ == "" {
		if s.cancelErr != nil {
			return s.cancelErr
		}
		return newError(sqlstateSyntaxError, "expected type name after :: in pg_notify")
	}
	if strings.EqualFold(typ, "pg_catalog") && s.symbol('.') {
		typ = s.word()
	}
	if strings.EqualFold(typ, "character") {
		saved := s.pos
		if strings.EqualFold(s.word(), "varying") {
			typ = "varchar"
		} else {
			s.pos = saved
		}
	}
	switch {
	case strings.EqualFold(typ, "text"),
		strings.EqualFold(typ, "varchar"),
		strings.EqualFold(typ, "bpchar"),
		strings.EqualFold(typ, "name"),
		strings.EqualFold(typ, "character"):
		return nil
	default:
		return newError(sqlstateDatatypeMismatch,
			fmt.Sprintf("pg_notify argument cast ::%s is not a text type", typ))
	}
}

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package pgwire

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

const (
	uringReactorEntries     = 512
	uringWakeUserData       = uint64(1)
	uringRemoveUserData     = uint64(2)
	uringMsgSendUserData    = uint64(3)
	uringTimeoutUserData    = uint64(4)
	uringMsgWakeUserData    = uint64(1)<<62 | 1
	uringPollGenMask        = uint64(1<<28) - 1
	uringMaxActiveTimeouts  = 16
	uringPollEventBatchSize = 64
)

type uringEvent struct {
	fd   int
	kind reactorEventKind
}

type uringRing interface {
	Features() storeio.Features
	FD() int
	PendingCompletions() uint32
	PreparePollAdd(fd int, pollMask uint32, multishot bool, userData uint64) error
	PreparePollRemove(targetUserData uint64, userData uint64) error
	PrepareMsgRing(targetRingFD int, msg uint64, lenField uint32, userData uint64) error
	PrepareTimeout(timeoutNS int64, userData uint64) error
	SubmitAndWait(min uint32) error
	PopBatch(max uint32) ([]storeio.Completion, error)
	Close() error
}

type uringPendingArm struct {
	fd   int
	mask uint32
	arm  reactorArmState
}

type tidUringEntry struct {
	tid int
	u   *ioUringPoller
}

var (
	tidUringMu      sync.Mutex
	tidUringEntries atomic.Pointer[[]tidUringEntry]
	tidUringCount   atomic.Int32
	tidWakeHookOnce sync.Once
)

func wakeCommitterRingByTID(targetRingFD int) error {
	if targetRingFD < 0 || tidUringCount.Load() == 0 {
		return storeio.ErrUnavailable
	}
	entriesPtr := tidUringEntries.Load()
	if entriesPtr == nil {
		return storeio.ErrUnavailable
	}
	tid := unix.Gettid()
	for _, entry := range *entriesPtr {
		if entry.tid == tid {
			return entry.u.sendMsgWakeTag(targetRingFD, storeio.MsgRingWakeUserData)
		}
	}
	return storeio.ErrUnavailable
}

type ioUringPoller struct {
	ring              uringRing
	wakeFD            int
	wakeArmed         bool
	ownerTID          int
	nextGen           uint64
	activePoll        []uint64
	activeArm         []reactorArmState
	extraPoll         map[int]uint64
	extraArm          map[int]reactorArmState
	pendingCancels    []uint64
	pendingArms       []uringPendingArm
	events            [uringPollEventBatchSize]uringEvent
	activeTimeouts    int
	timeoutDeadlineNS int64
	closing           bool
}

func (u *ioUringPoller) registerThreadLocal() {
	tidWakeHookOnce.Do(func() {
		storeio.RegisterWakeByRingFD(wakeCommitterRingByTID)
	})
	tid := unix.Gettid()
	tidUringMu.Lock()
	defer tidUringMu.Unlock()
	if u.ownerTID != 0 {
		return
	}
	var next []tidUringEntry
	if cur := tidUringEntries.Load(); cur != nil {
		next = make([]tidUringEntry, len(*cur)+1)
		copy(next, *cur)
		next[len(*cur)] = tidUringEntry{tid: tid, u: u}
	} else {
		next = []tidUringEntry{{tid: tid, u: u}}
	}
	u.ownerTID = tid
	tidUringEntries.Store(&next)
	tidUringCount.Add(1)
}

func (u *ioUringPoller) unregisterThreadLocal() {
	tidUringMu.Lock()
	defer tidUringMu.Unlock()
	if u.ownerTID == 0 {
		return
	}
	if cur := tidUringEntries.Load(); cur != nil {
		old := *cur
		next := make([]tidUringEntry, 0, len(old)-1)
		for _, entry := range old {
			if entry.u != u {
				next = append(next, entry)
			}
		}
		if len(next) == 0 {
			tidUringEntries.Store(nil)
		} else {
			tidUringEntries.Store(&next)
		}
	}
	u.ownerTID = 0
	tidUringCount.Add(-1)
}

func ioUringSupportedPlatform() bool { return true }

func (p *reactorPoller) tryEnableIOUring(shardID int) bool {
	if p == nil || p.uring != nil {
		return p != nil && p.uring != nil
	}
	ring, err := storeio.OpenReactorRing(storeio.Config{
		Entries:      uringReactorEntries,
		SingleIssuer: true,
		DeferTaskRun: true,
		SQThreadCPU:  -1,
	})
	if err != nil {
		return false
	}
	feats := ring.Features()
	if !feats.PollAdd || !feats.MsgRing {
		_ = ring.Close()
		return false
	}
	if err := ring.PreparePollAdd(p.wakeFD, storeio.PollIn, true, uringWakeUserData); err != nil {
		_ = ring.Close()
		return false
	}
	if err := ring.SubmitAndWait(0); err != nil {
		_ = ring.Close()
		return false
	}
	// Verify the kernel accepted IORING_POLL_ADD_MULTI instead of immediately
	// completing with -EINVAL (pre-5.13 kernels). If a wake was already queued
	// on wakeFD before this thread started, drain it and record wakeArmed if
	// the poll did not stay active.
	wakeArmed := true
	if ring.Available() > 0 {
		comps, popErr := ring.PopBatch(4)
		if popErr != nil {
			_ = ring.Close()
			return false
		}
		for _, c := range comps {
			if c.UserData == uringWakeUserData {
				if c.Result < 0 {
					_ = ring.Close()
					return false
				}
				p.drainWake()
				if c.Flags&storeio.CQEFlagMore == 0 {
					wakeArmed = false
				}
			}
		}
	}
	_ = shardID
	u := &ioUringPoller{
		ring:       ring,
		wakeFD:     p.wakeFD,
		wakeArmed:  wakeArmed,
		nextGen:    1,
		activePoll: make([]uint64, reactorInitialFlatFD),
		activeArm:  make([]reactorArmState, reactorInitialFlatFD),
	}
	u.registerThreadLocal()
	p.uring = u
	p.ringFD.Store(int32(ring.FD()))
	if p.epfd >= 0 {
		_ = unix.Close(p.epfd)
		p.epfd = -1
	}
	return true
}

func (p *reactorPoller) wakeShard(target *reactorPoller) {
	if target == nil {
		return
	}
	if p != nil && p.uring != nil && target != p {
		if targetFD := target.ringFD.Load(); targetFD >= 0 {
			if p.uring.sendMsgWake(int(targetFD)) {
				return
			}
		}
	}
	target.wake()
}

func (u *ioUringPoller) nextPollID(fd int) uint64 {
	gen := u.nextGen & uringPollGenMask
	if gen == 0 {
		gen = 1
	}
	u.nextGen = (gen + 1) & uringPollGenMask
	if u.nextGen == 0 {
		u.nextGen = 1
	}
	return (gen << 32) | uint64(uint32(fd))
}

func (u *ioUringPoller) ensureFlat(fd int) {
	if fd < 0 || fd >= reactorMaxFlatFD || fd < len(u.activePoll) {
		return
	}
	newCap := max(len(u.activePoll), reactorInitialFlatFD)
	for newCap <= fd {
		newCap <<= 1
	}
	if newCap > reactorMaxFlatFD {
		newCap = reactorMaxFlatFD
	}
	nextPoll := make([]uint64, newCap)
	copy(nextPoll, u.activePoll)
	u.activePoll = nextPoll
	nextArm := make([]reactorArmState, newCap)
	copy(nextArm, u.activeArm)
	u.activeArm = nextArm
}

func (u *ioUringPoller) getActive(fd int) (uint64, reactorArmState) {
	if uint(fd) < uint(len(u.activePoll)) {
		return u.activePoll[fd], u.activeArm[fd]
	}
	if u.extraPoll != nil {
		return u.extraPoll[fd], u.extraArm[fd]
	}
	return 0, reactorArmNone
}

func (u *ioUringPoller) setActive(fd int, id uint64, arm reactorArmState) {
	if fd >= 0 && fd < reactorMaxFlatFD {
		u.ensureFlat(fd)
		u.activePoll[fd] = id
		u.activeArm[fd] = arm
		return
	}
	if id == 0 {
		delete(u.extraPoll, fd)
		delete(u.extraArm, fd)
		return
	}
	if u.extraPoll == nil {
		u.extraPoll = make(map[int]uint64, 8)
		u.extraArm = make(map[int]reactorArmState, 8)
	}
	u.extraPoll[fd] = id
	u.extraArm[fd] = arm
}

func (u *ioUringPoller) flushSQ() error {
	return u.ring.SubmitAndWait(0)
}

func (u *ioUringPoller) enqueuePendingCancel(id uint64) {
	if id == 0 || slices.Contains(u.pendingCancels, id) {
		return
	}
	u.pendingCancels = append(u.pendingCancels, id)
}

func (u *ioUringPoller) enqueuePendingArm(fd int, mask uint32, arm reactorArmState) {
	for i := range u.pendingArms {
		if u.pendingArms[i].fd == fd {
			u.pendingArms[i] = uringPendingArm{fd: fd, mask: mask, arm: arm}
			return
		}
	}
	u.pendingArms = append(u.pendingArms, uringPendingArm{fd: fd, mask: mask, arm: arm})
}

func (u *ioUringPoller) removePendingArm(fd int) {
	for i := range u.pendingArms {
		if u.pendingArms[i].fd == fd {
			last := len(u.pendingArms) - 1
			u.pendingArms[i] = u.pendingArms[last]
			u.pendingArms = u.pendingArms[:last]
			return
		}
	}
}

func (u *ioUringPoller) cancelPoll(id uint64) {
	if id == 0 {
		return
	}
	err := u.ring.PreparePollRemove(id, uringRemoveUserData)
	if errors.Is(err, storeio.ErrQueueFull) {
		_ = u.flushSQ()
		err = u.ring.PreparePollRemove(id, uringRemoveUserData)
	}
	if err == nil || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EALREADY) {
		return
	}
	if errors.Is(err, storeio.ErrQueueFull) && !u.closing {
		u.enqueuePendingCancel(id)
	}
}

func (u *ioUringPoller) armPoll(fd int, mask uint32, arm reactorArmState) {
	if u.closing {
		return
	}
	if curID, curArm := u.getActive(fd); curID != 0 {
		if curArm == arm {
			u.removePendingArm(fd)
			return
		}
		u.cancelPoll(curID)
		u.setActive(fd, 0, reactorArmNone)
	}
	id := u.nextPollID(fd)
	err := u.ring.PreparePollAdd(fd, mask, true, id)
	if errors.Is(err, storeio.ErrQueueFull) {
		_ = u.flushSQ()
		err = u.ring.PreparePollAdd(fd, mask, true, id)
	}
	if err != nil {
		if errors.Is(err, storeio.ErrQueueFull) {
			u.enqueuePendingArm(fd, mask, arm)
		}
		return
	}
	u.removePendingArm(fd)
	u.setActive(fd, id, arm)
}

func (u *ioUringPoller) flushPending() {
	if u.closing {
		u.pendingCancels = u.pendingCancels[:0]
		u.pendingArms = u.pendingArms[:0]
		return
	}
	// Drain deferred cancellations first so freed poll slots become available
	// before re-attempting deferred arms.
	if len(u.pendingCancels) > 0 {
		remaining := 0
		for i, id := range u.pendingCancels {
			err := u.ring.PreparePollRemove(id, uringRemoveUserData)
			if errors.Is(err, storeio.ErrQueueFull) {
				_ = u.flushSQ()
				err = u.ring.PreparePollRemove(id, uringRemoveUserData)
			}
			if err == nil || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EALREADY) {
				continue
			}
			if errors.Is(err, storeio.ErrQueueFull) {
				remaining = copy(u.pendingCancels, u.pendingCancels[i:])
				break
			}
		}
		u.pendingCancels = u.pendingCancels[:remaining]
	}
	if len(u.pendingCancels) > 0 || len(u.pendingArms) == 0 {
		return
	}
	remaining := 0
	for i, pa := range u.pendingArms {
		if curID, curArm := u.getActive(pa.fd); curID != 0 {
			if curArm == pa.arm {
				continue
			}
			u.cancelPoll(curID)
			u.setActive(pa.fd, 0, reactorArmNone)
			if len(u.pendingCancels) > 0 {
				remaining = copy(u.pendingArms, u.pendingArms[i:])
				break
			}
		}
		id := u.nextPollID(pa.fd)
		err := u.ring.PreparePollAdd(pa.fd, pa.mask, true, id)
		if errors.Is(err, storeio.ErrQueueFull) {
			_ = u.flushSQ()
			err = u.ring.PreparePollAdd(pa.fd, pa.mask, true, id)
		}
		if err == nil {
			u.setActive(pa.fd, id, pa.arm)
			continue
		}
		if errors.Is(err, storeio.ErrQueueFull) {
			remaining = copy(u.pendingArms, u.pendingArms[i:])
			break
		}
	}
	u.pendingArms = u.pendingArms[:remaining]
}

func (u *ioUringPoller) queueRead(fd int) {
	u.armPoll(fd, storeio.PollIn, reactorArmRead)
}

func (u *ioUringPoller) queueWrite(fd int) {
	u.armPoll(fd, storeio.PollOut, reactorArmWrite)
}

func (u *ioUringPoller) transitionToWrite(fd int, prev reactorArmState) {
	if prev == reactorArmWrite {
		if curID, _ := u.getActive(fd); curID != 0 {
			return
		}
	}
	u.armPoll(fd, storeio.PollOut, reactorArmWrite)
}

func (u *ioUringPoller) transitionToRead(fd int, prev reactorArmState) {
	if prev == reactorArmRead {
		if curID, _ := u.getActive(fd); curID != 0 {
			return
		}
	}
	u.armPoll(fd, storeio.PollIn, reactorArmRead)
}

func (u *ioUringPoller) deleteSync(fd int, _ reactorArmState) {
	u.removePendingArm(fd)
	curID, _ := u.getActive(fd)
	if curID == 0 {
		return
	}
	u.cancelPoll(curID)
	u.setActive(fd, 0, reactorArmNone)
	_ = u.flushSQ()
}

func (u *ioUringPoller) sendMsgWake(targetRingFD int) bool {
	return u.sendMsgWakeTag(targetRingFD, uringMsgWakeUserData) == nil
}

func (u *ioUringPoller) sendMsgWakeTag(targetRingFD int, msg uint64) error {
	if u == nil || u.closing || targetRingFD < 0 {
		return storeio.ErrUnavailable
	}
	err := u.ring.PrepareMsgRing(targetRingFD, msg, 0, uringMsgSendUserData)
	if errors.Is(err, storeio.ErrQueueFull) {
		_ = u.flushSQ()
		err = u.ring.PrepareMsgRing(targetRingFD, msg, 0, uringMsgSendUserData)
	}
	if err != nil {
		return err
	}
	return u.flushSQ()
}

func (u *ioUringPoller) drainWake() {
	var buf [8]byte
	for {
		n, err := unix.Read(u.wakeFD, buf[:])
		if n <= 0 || err != nil {
			return
		}
	}
}

func (u *ioUringPoller) ensureWakePoll() {
	if u.wakeArmed || u.closing {
		return
	}
	err := u.ring.PreparePollAdd(u.wakeFD, storeio.PollIn, true, uringWakeUserData)
	if errors.Is(err, storeio.ErrQueueFull) {
		_ = u.flushSQ()
		err = u.ring.PreparePollAdd(u.wakeFD, storeio.PollIn, true, uringWakeUserData)
	}
	if err == nil {
		u.wakeArmed = true
	}
}

func (u *ioUringPoller) maybeArmTimeout(timeoutMS int) {
	if timeoutMS <= 0 || !u.ring.Features().Timeout {
		return
	}
	if u.activeTimeouts >= uringMaxActiveTimeouts {
		return
	}
	timeoutNS := int64(timeoutMS) * 1e6
	deadlineNS := time.Now().UnixNano() + timeoutNS
	if u.activeTimeouts > 0 && deadlineNS >= u.timeoutDeadlineNS {
		return
	}
	err := u.ring.PrepareTimeout(timeoutNS, uringTimeoutUserData)
	if errors.Is(err, storeio.ErrQueueFull) {
		_ = u.flushSQ()
		err = u.ring.PrepareTimeout(timeoutNS, uringTimeoutUserData)
	}
	if err == nil {
		u.activeTimeouts++
		if u.activeTimeouts == 1 || deadlineNS < u.timeoutDeadlineNS {
			u.timeoutDeadlineNS = deadlineNS
		}
	}
}

func (u *ioUringPoller) wait(timeoutMS int) (int, error) {
	u.flushPending()
	u.ensureWakePoll()
	var minWait uint32
	if u.ring.PendingCompletions() == 0 && timeoutMS != 0 {
		if timeoutMS > 0 {
			u.maybeArmTimeout(timeoutMS)
		}
		minWait = 1
	}
	if err := u.ring.SubmitAndWait(minWait); err != nil {
		if errors.Is(err, syscall.EINTR) {
			return 0, nil
		}
		return 0, err
	}
	comps, err := u.ring.PopBatch(uringPollEventBatchSize)
	if err != nil {
		return 0, err
	}
	out := 0
	for _, c := range comps {
		switch c.UserData {
		case uringRemoveUserData, uringMsgSendUserData:
			continue
		case uringTimeoutUserData:
			if u.activeTimeouts > 0 {
				u.activeTimeouts--
			}
			if u.activeTimeouts == 0 {
				u.timeoutDeadlineNS = 0
			}
			continue
		case uringMsgWakeUserData:
			u.events[out] = uringEvent{fd: 0, kind: reactorEventWake}
			out++
			continue
		case uringWakeUserData:
			u.drainWake()
			if c.Flags&storeio.CQEFlagMore == 0 {
				u.wakeArmed = false
				u.ensureWakePoll()
			}
			u.events[out] = uringEvent{fd: 0, kind: reactorEventWake}
			out++
			continue
		}
		fd := int(uint32(c.UserData))
		curID, curArm := u.getActive(fd)
		if curID == 0 || curID != c.UserData {
			if c.Flags&storeio.CQEFlagMore != 0 && !u.closing {
				u.cancelPoll(c.UserData)
			}
			continue
		}
		more := c.Flags&storeio.CQEFlagMore != 0
		if !more {
			u.setActive(fd, 0, reactorArmNone)
		}
		if c.Result < 0 {
			if c.Result == -int32(unix.ECANCELED) || c.Result == -int32(unix.EALREADY) {
				continue
			}
			u.events[out] = uringEvent{fd: fd, kind: reactorEventClose}
			out++
			continue
		}
		mask := uint32(c.Result)
		var kind reactorEventKind
		switch {
		case mask&(storeio.PollErr|storeio.PollHup) != 0:
			kind = reactorEventClose
		case mask&storeio.PollOut != 0:
			kind = reactorEventWrite
			if !more && !u.closing && curArm == reactorArmWrite {
				u.armPoll(fd, storeio.PollOut, reactorArmWrite)
			}
		case mask&storeio.PollIn != 0:
			kind = reactorEventRead
			if !more && !u.closing && curArm == reactorArmRead {
				u.armPoll(fd, storeio.PollIn, reactorArmRead)
			}
		default:
			kind = reactorEventClose
		}
		u.events[out] = uringEvent{fd: fd, kind: kind}
		out++
	}
	u.flushPending()
	return out, nil
}

func (u *ioUringPoller) eventAt(i int) (int, reactorEventKind) {
	ev := u.events[i]
	return ev.fd, ev.kind
}

func (u *ioUringPoller) close() error {
	if u == nil || u.ring == nil {
		return nil
	}
	u.closing = true
	u.unregisterThreadLocal()
	clear(u.activePoll)
	clear(u.activeArm)
	clear(u.extraPoll)
	clear(u.extraArm)
	u.pendingCancels = nil
	u.pendingArms = nil
	u.wakeArmed = false
	u.activeTimeouts = 0
	u.timeoutDeadlineNS = 0
	return u.ring.Close()
}

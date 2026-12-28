//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package pgwire

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

type fakePollAdd struct {
	fd       int
	mask     uint32
	multi    bool
	userData uint64
}

type fakePollRemove struct {
	target   uint64
	userData uint64
}

type fakeUringRing struct {
	features    storeio.Features
	comps       []storeio.Completion
	adds        []fakePollAdd
	removes     []fakePollRemove
	submits     int
	removeErrFn func(target uint64) error
	addErrFn    func(fd int, mask uint32, id uint64) error
}

func (f *fakeUringRing) Features() storeio.Features { return f.features }
func (f *fakeUringRing) FD() int                    { return -1 }
func (f *fakeUringRing) PendingCompletions() uint32 { return uint32(len(f.comps)) }

func (f *fakeUringRing) PreparePollAdd(fd int, pollMask uint32, multishot bool, userData uint64) error {
	if f.addErrFn != nil {
		if err := f.addErrFn(fd, pollMask, userData); err != nil {
			return err
		}
	}
	f.adds = append(f.adds, fakePollAdd{fd: fd, mask: pollMask, multi: multishot, userData: userData})
	return nil
}

func (f *fakeUringRing) PreparePollRemove(targetUserData uint64, userData uint64) error {
	if f.removeErrFn != nil {
		if err := f.removeErrFn(targetUserData); err != nil {
			return err
		}
	}
	f.removes = append(f.removes, fakePollRemove{target: targetUserData, userData: userData})
	return nil
}

func (f *fakeUringRing) PrepareMsgRing(int, uint64, uint32, uint64) error { return nil }
func (f *fakeUringRing) PrepareTimeout(int64, uint64) error               { return nil }

func (f *fakeUringRing) SubmitAndWait(uint32) error {
	f.submits++
	return nil
}

func (f *fakeUringRing) PopBatch(max uint32) ([]storeio.Completion, error) {
	if len(f.comps) == 0 {
		return nil, nil
	}
	n := min(len(f.comps), int(max))
	out := f.comps[:n]
	f.comps = f.comps[n:]
	return out, nil
}

func (f *fakeUringRing) Close() error { return nil }

func newTestIOUringPoller(ring *fakeUringRing) *ioUringPoller {
	return &ioUringPoller{
		ring:       ring,
		wakeFD:     -1,
		wakeArmed:  true,
		nextGen:    1,
		activePoll: make([]uint64, reactorInitialFlatFD),
		activeArm:  make([]reactorArmState, reactorInitialFlatFD),
	}
}

func TestIOUringPollerStaleMoreCancelAndChurn(t *testing.T) {
	t.Run("stale_cqe_more_untracked", func(t *testing.T) {
		ring := &fakeUringRing{}
		u := newTestIOUringPoller(ring)
		staleMoreID := uint64(5<<32) | 11
		staleDoneID := uint64(6<<32) | 11
		ring.comps = []storeio.Completion{
			{UserData: staleMoreID, Result: int32(storeio.PollIn), Flags: storeio.CQEFlagMore},
			{UserData: staleDoneID, Result: int32(storeio.PollIn), Flags: 0},
		}
		n, err := u.wait(0)
		if err != nil {
			t.Fatalf("wait: %v", err)
		}
		if n != 0 {
			t.Fatalf("events = %d, want 0", n)
		}
		if len(ring.removes) != 1 || ring.removes[0].target != staleMoreID || ring.removes[0].userData != uringRemoveUserData {
			t.Fatalf("removes = %+v, want single remove for staleMoreID=%#x", ring.removes, staleMoreID)
		}
	})

	t.Run("stale_cqe_more_fd_reused", func(t *testing.T) {
		ring := &fakeUringRing{}
		u := newTestIOUringPoller(ring)
		const fd = 12
		oldID := u.nextPollID(fd)
		u.queueRead(fd)
		newID, newArm := u.getActive(fd)
		if newID == 0 || newID == oldID || newArm != reactorArmRead {
			t.Fatalf("active poll = (%#x, %v), want distinct read poll", newID, newArm)
		}
		ring.comps = []storeio.Completion{
			{UserData: oldID, Result: int32(storeio.PollIn), Flags: storeio.CQEFlagMore},
			{UserData: newID, Result: int32(storeio.PollIn), Flags: storeio.CQEFlagMore},
		}
		n, err := u.wait(0)
		if err != nil {
			t.Fatalf("wait: %v", err)
		}
		if n != 1 {
			t.Fatalf("events = %d, want 1", n)
		}
		if gotFD, gotKind := u.eventAt(0); gotFD != fd || gotKind != reactorEventRead {
			t.Fatalf("eventAt(0) = (%d, %v), want (%d, read)", gotFD, gotKind, fd)
		}
		if len(ring.removes) != 1 || ring.removes[0].target != oldID {
			t.Fatalf("removes = %+v, want only oldID=%#x", ring.removes, oldID)
		}
		if curID, curArm := u.getActive(fd); curID != newID || curArm != reactorArmRead {
			t.Fatalf("live poll disturbed: (%#x, %v), want (%#x, read)", curID, curArm, newID)
		}
	})

	t.Run("queue_full_and_ealready_races", func(t *testing.T) {
		ring := &fakeUringRing{}
		u := newTestIOUringPoller(ring)
		const fd1, fd2 = 15, 16

		// Queue full during stale CQEFlagMore cancel defers and deduplicates.
		ring.removeErrFn = func(uint64) error { return storeio.ErrQueueFull }
		staleID := uint64(9<<32) | fd1
		ring.comps = []storeio.Completion{
			{UserData: staleID, Result: int32(storeio.PollIn), Flags: storeio.CQEFlagMore},
			{UserData: staleID, Result: int32(storeio.PollIn), Flags: storeio.CQEFlagMore},
		}
		if _, err := u.wait(0); err != nil {
			t.Fatalf("wait queue full: %v", err)
		}
		if len(u.pendingCancels) != 1 || u.pendingCancels[0] != staleID {
			t.Fatalf("pendingCancels = %v, want [%#x]", u.pendingCancels, staleID)
		}

		// Queue full during armPoll defers latest arm; deleteSync clears fd2.
		ring.addErrFn = func(int, uint32, uint64) error { return storeio.ErrQueueFull }
		u.queueRead(fd1)
		u.queueWrite(fd1)
		u.queueRead(fd2)
		u.deleteSync(fd2, reactorArmRead)
		if len(u.pendingArms) != 1 || u.pendingArms[0].fd != fd1 || u.pendingArms[0].arm != reactorArmWrite {
			t.Fatalf("pendingArms = %+v, want single write arm for fd %d", u.pendingArms, fd1)
		}

		// Once queue space frees up, wait() flushes cancel first then arm.
		ring.removeErrFn = nil
		ring.addErrFn = nil
		if _, err := u.wait(0); err != nil {
			t.Fatalf("wait flush: %v", err)
		}
		if len(u.pendingCancels) != 0 || len(u.pendingArms) != 0 {
			t.Fatalf("pending queues not drained: cancels=%v arms=%+v", u.pendingCancels, u.pendingArms)
		}
		if len(ring.removes) != 1 || ring.removes[0].target != staleID {
			t.Fatalf("flushed removes = %+v, want [%#x]", ring.removes, staleID)
		}
		if curID, curArm := u.getActive(fd1); curID == 0 || curArm != reactorArmWrite {
			t.Fatalf("fd1 active = (%#x, %v), want write poll", curID, curArm)
		}
		if curID, _ := u.getActive(fd2); curID != 0 {
			t.Fatalf("deleted fd2 unexpectedly armed with %#x", curID)
		}

		// ENOENT and EALREADY on remove are treated as complete without queueing.
		ring.removeErrFn = func(uint64) error { return syscall.ENOENT }
		u.cancelPoll(uint64(10<<32) | fd1)
		ring.removeErrFn = func(uint64) error { return syscall.EALREADY }
		u.cancelPoll(uint64(11<<32) | fd1)
		if len(u.pendingCancels) != 0 {
			t.Fatalf("ENOENT/EALREADY leaked into pendingCancels: %v", u.pendingCancels)
		}
		ring.removeErrFn = nil

		// -ECANCELED and -EALREADY on live poll CQEs do not emit close events.
		curID, _ := u.getActive(fd1)
		ring.comps = []storeio.Completion{
			{UserData: curID, Result: -int32(unix.ECANCELED), Flags: 0},
		}
		if n, err := u.wait(0); err != nil || n != 0 {
			t.Fatalf("-ECANCELED wait = (%d, %v), want (0, nil)", n, err)
		}
		u.queueRead(fd1)
		curID, _ = u.getActive(fd1)
		ring.comps = []storeio.Completion{
			{UserData: curID, Result: -int32(unix.EALREADY), Flags: 0},
		}
		if n, err := u.wait(0); err != nil || n != 0 {
			t.Fatalf("-EALREADY wait = (%d, %v), want (0, nil)", n, err)
		}

		// Closing skips stale CQEFlagMore cancellations.
		u.closing = true
		beforeRemoves := len(ring.removes)
		ring.comps = []storeio.Completion{
			{UserData: uint64(12<<32) | fd1, Result: int32(storeio.PollIn), Flags: storeio.CQEFlagMore},
		}
		if _, err := u.wait(0); err != nil {
			t.Fatalf("closing wait: %v", err)
		}
		if len(ring.removes) != beforeRemoves {
			t.Fatalf("wait issued remove while closing: got %d, want %d", len(ring.removes), beforeRemoves)
		}
	})

	t.Run("high_churn_arm_rearm_delete", func(t *testing.T) {
		ring := &fakeUringRing{}
		u := newTestIOUringPoller(ring)
		const (
			cycles = 256
			fdBase = 20
			fdSpan = 32
		)
		var expectedStale []uint64
		for c := range cycles {
			fd := fdBase + (c % fdSpan)
			u.queueRead(fd)
			id1, _ := u.getActive(fd)
			u.transitionToWrite(fd, reactorArmRead)
			id2, _ := u.getActive(fd)
			u.transitionToRead(fd, reactorArmWrite)
			id3, _ := u.getActive(fd)
			if id1 == id2 || id2 == id3 || id1 == id3 {
				t.Fatalf("cycle %d reused poll IDs: %#x %#x %#x", c, id1, id2, id3)
			}
			// Inject a stale CQEFlagMore from the superseded poll before delete.
			ring.comps = append(ring.comps, storeio.Completion{
				UserData: id1,
				Result:   int32(storeio.PollIn),
				Flags:    storeio.CQEFlagMore,
			})
			expectedStale = append(expectedStale, id1)
			if c%8 == 7 || c == cycles-1 {
				if _, err := u.wait(0); err != nil {
					t.Fatalf("cycle %d wait: %v", c, err)
				}
			}
			u.deleteSync(fd, reactorArmRead)
			if curID, curArm := u.getActive(fd); curID != 0 || curArm != reactorArmNone {
				t.Fatalf("cycle %d fd %d leaked active state (%#x, %v)", c, fd, curID, curArm)
			}
		}
		if len(u.pendingCancels) != 0 || len(u.pendingArms) != 0 {
			t.Fatalf("pending leak after churn: cancels=%d arms=%d", len(u.pendingCancels), len(u.pendingArms))
		}
		for fd := fdBase; fd < fdBase+fdSpan; fd++ {
			if curID, _ := u.getActive(fd); curID != 0 {
				t.Fatalf("fd %d still active after churn: %#x", fd, curID)
			}
		}
		removed := make([]uint64, len(ring.removes))
		for i, r := range ring.removes {
			removed[i] = r.target
		}
		for _, id := range expectedStale {
			if !slices.Contains(removed, id) {
				t.Fatalf("stale poll ID %#x was never cancelled", id)
			}
		}
	})
}

func TestIOUringThreadLocalMsgRingDispatchToCommitter(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	poller, err := newReactorPoller()
	if err != nil {
		t.Fatal(err)
	}
	if !poller.tryEnableIOUring(0) {
		_ = poller.close()
		t.Skip("io_uring reactor unavailable on this kernel")
	}
	defer func() {
		if err := poller.close(); err != nil {
			t.Errorf("poller.close: %v", err)
		}
	}()

	file, err := os.OpenFile(filepath.Join(t.TempDir(), "committer.db"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	pageSize := os.Getpagesize()
	c, err := storeio.NewCommitter(file, storeio.DeviceOptions{
		Backend:     storeio.BackendIOUring,
		BufferCount: 8,
		BufferSize:  pageSize,
		QueueDepth:  8,
	}, storeio.CommitterOptions{
		QueueSlots:       4,
		MaxPagesPerBatch: 1,
		GroupLimit:       4,
		WakeByRingFD:     storeio.WakeByRingFD,
	})
	if errors.Is(err, storeio.ErrUnavailable) || errors.Is(err, storeio.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		done := make(chan error, 1)
		go func() { done <- c.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("committer.Close: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("committer.Close hung")
		}
	}()

	targetFD := c.RingFD()
	if targetFD < 0 {
		t.Fatalf("Committer.RingFD() = %d, want >= 0", targetFD)
	}

	// Off-thread callers must never touch this shard's SingleIssuer ring.
	offThreadErr := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		offThreadErr <- storeio.WakeByRingFD(targetFD)
	}()
	if err := <-offThreadErr; !errors.Is(err, storeio.ErrUnavailable) {
		t.Fatalf("off-thread WakeByRingFD err = %v, want %v", err, storeio.ErrUnavailable)
	}

	// On the shard's own pinned OS thread, WakeByRingFD delivers MSG_RING
	// directly to the committer ring without tripping ErrOverflow.
	if err := storeio.WakeByRingFD(targetFD); err != nil {
		t.Fatalf("on-thread WakeByRingFD: %v", err)
	}
	if _, err := poller.uring.wait(100); err != nil {
		t.Fatalf("poller.uring.wait after MSG_RING send: %v", err)
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("committer.Flush after MSG_RING wake: %v", err)
	}
	if err := c.Failure(); err != nil {
		t.Fatalf("committer.Failure after MSG_RING wake: %v", err)
	}
	// Send one more MSG_RING wake right before Close to ensure unsolicited wake
	// completions never break shutdown.
	if err := storeio.WakeByRingFD(targetFD); err != nil {
		t.Fatalf("second on-thread WakeByRingFD: %v", err)
	}
	if _, err := poller.uring.wait(100); err != nil {
		t.Fatalf("second poller.uring.wait after MSG_RING send: %v", err)
	}
}

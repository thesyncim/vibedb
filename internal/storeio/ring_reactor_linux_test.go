//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package storeio

import (
	"errors"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

func TestReactorUAPIConstants(t *testing.T) {
	if PollIn != uint32(unix.POLLIN) ||
		PollOut != uint32(unix.POLLOUT) ||
		PollErr != uint32(unix.POLLERR) ||
		PollHup != uint32(unix.POLLHUP) {
		t.Fatalf("poll constants mismatch unix package: in=%#x out=%#x err=%#x hup=%#x",
			PollIn, PollOut, PollErr, PollHup)
	}
	if got := unsafe.Sizeof(syscall.Timespec{}); got != 16 {
		t.Fatalf("syscall.Timespec size = %d, want 16", got)
	}
}

func TestSetupAttemptsOrderingAndFallbacks(t *testing.T) {
	defaultAttempts := setupAttempts(Config{Entries: 8, SingleIssuer: true})
	for _, a := range defaultAttempts {
		if a.flags&ioUringSetupSQPoll != 0 {
			t.Fatalf("default SingleIssuer config unexpectedly enables SQPOLL: %#x", a.flags)
		}
		if a.flags&ioUringSetupDeferTaskRun != 0 {
			t.Fatalf("default SingleIssuer config unexpectedly enables DEFER_TASKRUN: %#x", a.flags)
		}
	}

	deferNoSingle := setupAttempts(Config{Entries: 8, DeferTaskRun: true})
	for _, a := range deferNoSingle {
		if a.flags&ioUringSetupDeferTaskRun != 0 {
			t.Fatalf("DeferTaskRun without SingleIssuer unexpectedly enabled: %#x", a.flags)
		}
	}

	deferSingle := setupAttempts(Config{Entries: 8, SingleIssuer: true, DeferTaskRun: true})
	if deferSingle[0].flags&(ioUringSetupSingleIssuer|ioUringSetupDeferTaskRun) !=
		(ioUringSetupSingleIssuer | ioUringSetupDeferTaskRun) {
		t.Fatalf("first DeferTaskRun attempt flags = %#x, missing SINGLE_ISSUER|DEFER_TASKRUN",
			deferSingle[0].flags)
	}

	sqAff := setupAttempts(Config{
		Entries: 8, SingleIssuer: true, SQPoll: true, SQThreadCPU: 2, SQThreadIdleMS: 250,
	})
	if sqAff[0].flags&ioUringSetupSQPoll == 0 || sqAff[0].flags&ioUringSetupSQAff == 0 ||
		sqAff[0].cpu != 2 || sqAff[0].idle != 250 {
		t.Fatalf("first SQPoll+SQAff attempt = %+v", sqAff[0])
	}
	for _, a := range sqAff {
		if a.flags&ioUringSetupSQPoll != 0 &&
			a.flags&(ioUringSetupCoopTaskRun|ioUringSetupDeferTaskRun) != 0 {
			t.Fatalf("SQPoll attempt combined with incompatible taskrun flag: %#x", a.flags)
		}
	}

	sqNoAff := setupAttempts(Config{
		Entries: 8, SQPoll: true, SQThreadCPU: -1, SQThreadIdleMS: 100,
	})
	for _, a := range sqNoAff {
		if a.flags&ioUringSetupSQAff != 0 {
			t.Fatalf("SQThreadCPU=-1 unexpectedly set SQ_AFF: %#x", a.flags)
		}
	}
}

func newSyntheticRing(entries uint32, reactor bool) *Ring {
	sqHead := uint32(0)
	sqTail := uint32(0)
	sqMask := entries - 1
	sqEntries := entries
	sqFlags := uint32(0)
	sqDropped := uint32(0)
	cqHead := uint32(0)
	cqTail := uint32(0)
	cqMask := entries*2 - 1
	cqEntries := entries * 2
	cqOverflow := uint32(0)
	r := &Ring{
		fd:           -1,
		reactor:      reactor,
		sqes:         make([]ioUringSQE, entries),
		cqes:         make([]ioUringCQE, entries*2),
		sqHead:       &sqHead,
		sqTail:       &sqTail,
		sqMask:       &sqMask,
		sqEntries:    &sqEntries,
		sqFlags:      &sqFlags,
		sqDropped:    &sqDropped,
		cqHead:       &cqHead,
		cqTail:       &cqTail,
		cqMask:       &cqMask,
		cqEntries:    &cqEntries,
		cqOverflow:   &cqOverflow,
		requests:     make([]requestSlot, entries),
		freeRequests: make([]uint32, entries),
		freeCount:    entries,
		requestCount: uint64(entries),
		requestMask:  uint64(entries - 1),
		requestPow2:  true,
		maxToken:     1<<32 - 1,
		popScratch:   make([]Completion, entries),
	}
	for i := range r.freeRequests {
		r.freeRequests[i] = entries - 1 - uint32(i)
	}
	return r
}

func pushSyntheticCQE(r *Ring, userData uint64, res int32, flags uint32) {
	tail := atomic.LoadUint32(r.cqTail)
	r.cqes[tail&*r.cqMask] = ioUringCQE{UserData: userData, Result: res, Flags: flags}
	atomic.StoreUint32(r.cqTail, tail+1)
}

func TestPopBatchMultishotAccounting(t *testing.T) {
	r := newSyntheticRing(8, false)
	if err := r.PreparePollAdd(7, PollIn, true, 9001); err != nil {
		t.Fatal(err)
	}
	if r.outstanding != 1 || r.activeMultishot != 1 || r.freeCount != 7 {
		t.Fatalf("after PreparePollAdd: outstanding=%d multishot=%d free=%d",
			r.outstanding, r.activeMultishot, r.freeCount)
	}
	token := r.sqes[0].UserData

	// Two intermediate CQEs with CQEFlagMore in a single batch must keep the
	// request slot, outstanding count, and activeMultishot count intact.
	pushSyntheticCQE(r, token, int32(PollIn), CQEFlagMore)
	pushSyntheticCQE(r, token, int32(PollIn), CQEFlagMore)
	got, err := r.PopBatch(8)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2", len(got))
	}
	for i, c := range got {
		if c.UserData != 9001 || c.Result != int32(PollIn) || c.Flags&CQEFlagMore == 0 {
			t.Fatalf("intermediate CQE %d = %+v", i, c)
		}
	}
	if r.outstanding != 1 || r.activeMultishot != 1 || r.freeCount != 7 {
		t.Fatalf("after intermediate CQEs: outstanding=%d multishot=%d free=%d",
			r.outstanding, r.activeMultishot, r.freeCount)
	}

	// One more intermediate followed by the final CQE without CQEFlagMore must
	// deliver both and release the slot exactly once.
	pushSyntheticCQE(r, token, int32(PollIn), CQEFlagMore)
	pushSyntheticCQE(r, token, -int32(syscall.ECANCELED), 0)
	got, err = r.PopBatch(8)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Flags&CQEFlagMore == 0 || got[1].Flags&CQEFlagMore != 0 {
		t.Fatalf("final batch = %+v", got)
	}
	if r.outstanding != 0 || r.activeMultishot != 0 || r.freeCount != 8 {
		t.Fatalf("after final CQE: outstanding=%d multishot=%d free=%d",
			r.outstanding, r.activeMultishot, r.freeCount)
	}
}

func TestPopBatchReactorMsgRingAndStrictOverflow(t *testing.T) {
	// Strict (non-reactor) ring must reject unsolicited CQEs with ErrOverflow.
	strict := newSyntheticRing(8, false)
	pushSyntheticCQE(strict, 0x123456, 7, 0)
	if _, err := strict.PopBatch(4); !errors.Is(err, ErrOverflow) {
		t.Fatalf("strict unsolicited CQE err = %v, want %v", err, ErrOverflow)
	}

	// Reactor ring surfaces incoming msg_ring CQEs directly without touching
	// local request accounting.
	reactor := newSyntheticRing(8, true)
	const msgTag = uint64(1)<<62 | 0xabc
	pushSyntheticCQE(reactor, msgTag, 42, 0)
	if got := reactor.PendingCompletions(); got != 1 {
		t.Fatalf("PendingCompletions() = %d, want 1", got)
	}
	got, err := reactor.PopBatch(4)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].UserData != msgTag || got[0].Result != 42 || got[0].Flags != 0 {
		t.Fatalf("reactor msg_ring CQE = %+v", got)
	}
	if reactor.outstanding != 0 || reactor.freeCount != 8 {
		t.Fatalf("reactor accounting changed: outstanding=%d free=%d",
			reactor.outstanding, reactor.freeCount)
	}
}

func TestPreparePollRemoveMissingAndResolution(t *testing.T) {
	r := newSyntheticRing(8, true)
	if err := r.PreparePollRemove(123, 1); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("missing poll remove err = %v, want ENOENT", err)
	}
	if err := r.PreparePollAdd(5, PollIn, true, 777); err != nil {
		t.Fatal(err)
	}
	pollToken := r.sqes[0].UserData
	if err := r.PreparePollRemove(777, 888); err != nil {
		t.Fatal(err)
	}
	removeSQE := r.sqes[1]
	if removeSQE.Opcode != ioUringOpPollRemove || removeSQE.Address != pollToken {
		t.Fatalf("poll remove SQE = %+v, want op=%d addr=%d",
			removeSQE, ioUringOpPollRemove, pollToken)
	}
}

func TestReactorRingPollSingleAndMultishot(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ring, err := OpenReactorRing(Config{Entries: 16, SingleIssuer: true, DeferTaskRun: true})
	if errors.Is(err, ErrUnavailable) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := ring.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if ring.FD() < 0 {
		t.Fatalf("FD() = %d, want >= 0", ring.FD())
	}
	if !ring.Features().PollAdd {
		t.Skip("kernel does not support IORING_OP_POLL_ADD")
	}

	var fds [2]int
	if err := syscall.Pipe(fds[:]); err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fds[0])
	defer syscall.Close(fds[1])

	// Single-shot poll on read end of pipe.
	if err := ring.PreparePollAdd(fds[0], PollIn, false, 10); err != nil {
		t.Fatal(err)
	}
	if err := ring.SubmitAndWait(0); err != nil {
		t.Fatal(err)
	}
	if _, err := syscall.Write(fds[1], []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := ring.SubmitAndWait(1); err != nil {
		t.Fatal(err)
	}
	c, ok, err := ring.Pop()
	if err != nil || !ok {
		t.Fatalf("single-shot Pop = (%+v, %v, %v)", c, ok, err)
	}
	if c.UserData != 10 || uint32(c.Result)&PollIn == 0 {
		t.Fatalf("single-shot CQE = %+v", c)
	}
	buf := make([]byte, 16)
	if _, err := syscall.Read(fds[0], buf); err != nil {
		t.Fatal(err)
	}

	// Multishot poll across two write/read cycles, then clean cancel.
	if err := ring.PreparePollAdd(fds[0], PollIn, true, 20); err != nil {
		t.Fatal(err)
	}
	if err := ring.SubmitAndWait(0); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := syscall.Write(fds[1], []byte{byte('b' + i)}); err != nil {
			t.Fatal(err)
		}
		if err := ring.SubmitAndWait(1); err != nil {
			t.Fatal(err)
		}
		c, ok, err := ring.Pop()
		if err != nil || !ok {
			t.Fatalf("multishot[%d] Pop = (%+v, %v, %v)", i, c, ok, err)
		}
		if c.UserData != 20 || uint32(c.Result)&PollIn == 0 || c.Flags&CQEFlagMore == 0 {
			t.Fatalf("multishot[%d] CQE = %+v", i, c)
		}
		if _, err := syscall.Read(fds[0], buf); err != nil {
			t.Fatal(err)
		}
	}
	if err := ring.PreparePollRemove(20, 21); err != nil {
		t.Fatal(err)
	}
	if err := ring.SubmitAndWait(2); err != nil {
		t.Fatal(err)
	}
	seenRemove := false
	seenPollEnd := false
	for range 2 {
		c, ok, err := ring.Pop()
		if err != nil || !ok {
			t.Fatalf("cancel Pop = (%+v, %v, %v)", c, ok, err)
		}
		switch c.UserData {
		case 20:
			if c.Flags&CQEFlagMore != 0 {
				t.Fatalf("final multishot CQE retained CQEFlagMore: %+v", c)
			}
			seenPollEnd = true
		case 21:
			seenRemove = true
		default:
			t.Fatalf("unexpected CQE: %+v", c)
		}
	}
	if !seenRemove || !seenPollEnd {
		t.Fatalf("cancel completions: seenRemove=%v seenPollEnd=%v", seenRemove, seenPollEnd)
	}
}

func TestReactorRingMsgRingBetweenRings(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	src, err := OpenReactorRing(Config{Entries: 16, SingleIssuer: true})
	if errors.Is(err, ErrUnavailable) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := src.Close(); err != nil {
			t.Errorf("src.Close: %v", err)
		}
	}()
	if !src.Features().MsgRing {
		t.Skip("kernel does not support IORING_OP_MSG_RING")
	}
	dst, err := OpenReactorRing(Config{Entries: 16, SingleIssuer: true})
	if errors.Is(err, ErrUnavailable) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := dst.Close(); err != nil {
			t.Errorf("dst.Close: %v", err)
		}
	}()

	const msgUserData = uint64(1)<<62 | 0x55aa
	const msgLen = uint32(1234)
	if err := src.PrepareMsgRing(dst.FD(), msgUserData, msgLen, 99); err != nil {
		t.Fatal(err)
	}
	if err := src.SubmitAndWait(1); err != nil {
		t.Fatal(err)
	}
	sc, ok, err := src.Pop()
	if err != nil || !ok {
		t.Fatalf("src Pop = (%+v, %v, %v)", sc, ok, err)
	}
	if sc.UserData != 99 || completionErr(sc) != nil {
		t.Fatalf("src CQE = %+v", sc)
	}
	if got := dst.PendingCompletions(); got != 1 {
		t.Fatalf("dst.PendingCompletions() = %d, want 1", got)
	}
	dc, ok, err := dst.Pop()
	if err != nil || !ok {
		t.Fatalf("dst Pop = (%+v, %v, %v)", dc, ok, err)
	}
	if dc.UserData != msgUserData || dc.Result != int32(msgLen) {
		t.Fatalf("dst CQE = %+v, want userData=%#x result=%d", dc, msgUserData, msgLen)
	}
}

func TestReactorRingTimeout(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ring, err := OpenReactorRing(Config{Entries: 8, SingleIssuer: true})
	if errors.Is(err, ErrUnavailable) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := ring.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if !ring.Features().Timeout {
		t.Skip("kernel does not support IORING_OP_TIMEOUT")
	}
	start := time.Now()
	if err := ring.PrepareTimeout(int64(5*time.Millisecond), 55); err != nil {
		t.Fatal(err)
	}
	if err := ring.SubmitAndWait(1); err != nil {
		t.Fatal(err)
	}
	c, ok, err := ring.Pop()
	if err != nil || !ok {
		t.Fatalf("timeout Pop = (%+v, %v, %v)", c, ok, err)
	}
	if c.UserData != 55 || c.Result != -int32(syscall.ETIME) {
		t.Fatalf("timeout CQE = %+v, want userData=55 result=%d", c, -int32(syscall.ETIME))
	}
	if elapsed := time.Since(start); elapsed < 2*time.Millisecond {
		t.Fatalf("timeout fired too early: %v", elapsed)
	}
	if err := ring.Close(); err != nil {
		t.Fatal(err)
	}
	if ring.FD() != -1 || ring.PendingCompletions() != 0 {
		t.Fatalf("post-Close FD=%d pending=%d", ring.FD(), ring.PendingCompletions())
	}
}

func TestReactorRingCloseWithActiveMultishotPollDoesNotHang(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ring, err := OpenReactorRing(Config{Entries: 16, SingleIssuer: true, DeferTaskRun: true})
	if errors.Is(err, ErrUnavailable) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !ring.Features().PollAdd {
		_ = ring.Close()
		t.Skip("kernel does not support IORING_OP_POLL_ADD")
	}

	var fds [2]int
	if err := syscall.Pipe(fds[:]); err != nil {
		_ = ring.Close()
		t.Fatal(err)
	}
	defer syscall.Close(fds[0])
	defer syscall.Close(fds[1])

	if err := ring.PreparePollAdd(fds[0], PollIn, true, 1); err != nil {
		_ = ring.Close()
		t.Fatal(err)
	}
	if err := ring.SubmitAndWait(0); err != nil {
		_ = ring.Close()
		t.Fatal(err)
	}

	start := time.Now()
	if err := ring.Close(); err != nil {
		t.Fatalf("Close with active multishot poll: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("Close took %v, want < 1s", elapsed)
	}
	if ring.FD() != -1 || ring.PendingCompletions() != 0 {
		t.Fatalf("post-Close FD=%d pending=%d", ring.FD(), ring.PendingCompletions())
	}
	if err := ring.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

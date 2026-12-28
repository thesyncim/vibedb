//go:build darwin || freebsd || netbsd || openbsd

package pgwire

import (
	"golang.org/x/sys/unix"
)

const reactorWakeIdent = uint64(1)

type reactorPoller struct {
	kq      int
	changes []unix.Kevent_t
	events  [64]unix.Kevent_t
}

func newReactorPoller() (*reactorPoller, error) {
	kq, err := unix.Kqueue()
	if err != nil {
		return nil, err
	}
	unix.CloseOnExec(kq)
	p := &reactorPoller{
		kq:      kq,
		changes: make([]unix.Kevent_t, 0, 128),
	}
	initEv := []unix.Kevent_t{{
		Ident:  reactorWakeIdent,
		Filter: unix.EVFILT_USER,
		Flags:  unix.EV_ADD | unix.EV_CLEAR,
	}}
	if _, err := unix.Kevent(kq, initEv, nil, nil); err != nil {
		_ = unix.Close(kq)
		return nil, err
	}
	return p, nil
}

var reactorZeroTimespec unix.Timespec

func (p *reactorPoller) queueRead(fd int) {
	p.changes = append(p.changes, unix.Kevent_t{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_READ,
		Flags:  unix.EV_ADD | unix.EV_ENABLE,
	})
}

func (p *reactorPoller) queueWrite(fd int) {
	p.changes = append(p.changes, unix.Kevent_t{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_WRITE,
		Flags:  unix.EV_ADD | unix.EV_ENABLE,
	})
}

func (p *reactorPoller) queueDeleteRead(fd int) {
	p.changes = append(p.changes, unix.Kevent_t{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_READ,
		Flags:  unix.EV_DELETE,
	})
}

func (p *reactorPoller) queueDeleteWrite(fd int) {
	p.changes = append(p.changes, unix.Kevent_t{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_WRITE,
		Flags:  unix.EV_DELETE,
	})
}

func (p *reactorPoller) dropPending(fd int) bool {
	if len(p.changes) == 0 {
		return false
	}
	target := uint64(fd)
	w := 0
	dropped := false
	for _, ev := range p.changes {
		if ev.Ident == target {
			dropped = true
			continue
		}
		p.changes[w] = ev
		w++
	}
	if dropped {
		p.changes = p.changes[:w]
	}
	return dropped
}

// cancelPendingPair removes the most recent pending (EV_DELETE delFilter,
// EV_ADD addFilter) pair for fd if present, avoiding redundant kernel filter
// flip-flops when an fd bounces back before the next kevent flush.
func (p *reactorPoller) cancelPendingPair(fd int, delFilter, addFilter int16) bool {
	n := len(p.changes)
	if n < 2 {
		return false
	}
	target := uint64(fd)
	addIdx := -1
	for i := n - 1; i >= 0; i-- {
		ev := &p.changes[i]
		if ev.Ident != target {
			continue
		}
		if addIdx < 0 {
			if ev.Filter != addFilter || ev.Flags&(unix.EV_ADD|unix.EV_ENABLE) != (unix.EV_ADD|unix.EV_ENABLE) {
				return false
			}
			addIdx = i
			continue
		}
		if ev.Filter != delFilter || ev.Flags != unix.EV_DELETE {
			return false
		}
		// Remove both delIdx (i) and addIdx in a single shift pass.
		w := i
		for j := i + 1; j < n; j++ {
			if j == addIdx {
				continue
			}
			p.changes[w] = p.changes[j]
			w++
		}
		p.changes = p.changes[:w]
		return true
	}
	return false
}

func (p *reactorPoller) transitionToWrite(fd int, prev reactorArmState) {
	if prev == reactorArmWrite {
		return
	}
	if prev == reactorArmRead && p.cancelPendingPair(fd, unix.EVFILT_WRITE, unix.EVFILT_READ) {
		return
	}
	if prev == reactorArmRead {
		p.queueDeleteRead(fd)
	}
	p.queueWrite(fd)
}

func (p *reactorPoller) transitionToRead(fd int, prev reactorArmState) {
	if prev == reactorArmRead {
		return
	}
	if prev == reactorArmWrite && p.cancelPendingPair(fd, unix.EVFILT_READ, unix.EVFILT_WRITE) {
		return
	}
	if prev == reactorArmWrite {
		p.queueDeleteWrite(fd)
	}
	p.queueRead(fd)
}

func (p *reactorPoller) deleteSync(fd int, armed reactorArmState) {
	if p.dropPending(fd) {
		// An unflushed transition was dropped, so remove whichever filter may
		// currently be registered in kqueue in a single batched syscall
		// (ENOENT per entry is benign).
		dels := [2]unix.Kevent_t{
			{
				Ident:  uint64(fd),
				Filter: unix.EVFILT_READ,
				Flags:  unix.EV_DELETE,
			},
			{
				Ident:  uint64(fd),
				Filter: unix.EVFILT_WRITE,
				Flags:  unix.EV_DELETE,
			},
		}
		_, _ = unix.Kevent(p.kq, dels[:], nil, nil)
		return
	}
	var filter int16
	switch armed {
	case reactorArmRead:
		filter = unix.EVFILT_READ
	case reactorArmWrite:
		filter = unix.EVFILT_WRITE
	default:
		return
	}
	del := [1]unix.Kevent_t{{
		Ident:  uint64(fd),
		Filter: filter,
		Flags:  unix.EV_DELETE,
	}}
	_, _ = unix.Kevent(p.kq, del[:], nil, nil)
}

func (p *reactorPoller) wake() {
	ev := [1]unix.Kevent_t{{
		Ident:  reactorWakeIdent,
		Filter: unix.EVFILT_USER,
		Fflags: unix.NOTE_TRIGGER,
	}}
	_, _ = unix.Kevent(p.kq, ev[:], nil, nil)
}

func (p *reactorPoller) wait(timeoutMS int) (int, error) {
	var ts *unix.Timespec
	if timeoutMS == 0 {
		ts = &reactorZeroTimespec
	} else if timeoutMS > 0 {
		t := unix.NsecToTimespec(int64(timeoutMS) * 1e6)
		ts = &t
	}
	var changes []unix.Kevent_t
	if len(p.changes) > 0 {
		changes = p.changes
	}
	n, err := unix.Kevent(p.kq, changes, p.events[:], ts)
	if len(p.changes) > 0 {
		p.changes = p.changes[:0]
	}
	if err != nil {
		if err == unix.EINTR {
			return 0, nil
		}
		return 0, err
	}
	return n, nil
}

func (p *reactorPoller) eventAt(i int) (fd int, kind reactorEventKind) {
	ev := &p.events[i]
	if ev.Filter == unix.EVFILT_USER {
		return 0, reactorEventWake
	}
	fd = int(ev.Ident)
	if ev.Flags&unix.EV_ERROR != 0 {
		return fd, reactorEventClose
	}
	if ev.Filter == unix.EVFILT_WRITE {
		return fd, reactorEventWrite
	}
	if ev.Filter == unix.EVFILT_READ {
		return fd, reactorEventRead
	}
	return fd, reactorEventClose
}

func ioUringSupportedPlatform() bool { return false }

func (*reactorPoller) tryEnableIOUring(_ int) bool { return false }

func (*reactorPoller) wakeShard(target *reactorPoller) {
	if target != nil {
		target.wake()
	}
}

func (p *reactorPoller) close() error {
	return unix.Close(p.kq)
}

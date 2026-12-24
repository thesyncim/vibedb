//go:build darwin || freebsd || netbsd || openbsd

package pgwire

import (
	"errors"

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

func (p *reactorPoller) queueRead(fd int) {
	p.changes = append(p.changes, unix.Kevent_t{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_READ,
		Flags:  unix.EV_ADD | unix.EV_ENABLE | unix.EV_ONESHOT,
	})
}

func (p *reactorPoller) queueWrite(fd int) {
	p.changes = append(p.changes, unix.Kevent_t{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_WRITE,
		Flags:  unix.EV_ADD | unix.EV_ENABLE | unix.EV_ONESHOT,
	})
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
	if timeoutMS >= 0 {
		t := unix.NsecToTimespec(int64(timeoutMS) * 1e6)
		ts = &t
	}
	n, err := unix.Kevent(p.kq, p.changes, p.events[:], ts)
	p.changes = p.changes[:0]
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

func (p *reactorPoller) close() error {
	return unix.Close(p.kq)
}

func reactorPollFD(fd int, events int16, timeoutMS int) (int, error) {
	fds := [1]unix.PollFd{{Fd: int32(fd), Events: events}}
	n, err := unix.Poll(fds[:], timeoutMS)
	if err != nil {
		if errors.Is(err, unix.EINTR) {
			return 0, nil
		}
		return 0, err
	}
	return n, nil
}

const (
	reactorPollRead  int16 = unix.POLLIN
	reactorPollWrite int16 = unix.POLLOUT
)

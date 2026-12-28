//go:build linux

package pgwire

import (
	"encoding/binary"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

type reactorPoller struct {
	epfd   int
	wakeFD int
	ringFD atomic.Int32
	uring  *ioUringPoller
	events [64]unix.EpollEvent
}

func newReactorPoller() (*reactorPoller, error) {
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	wakeFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		_ = unix.Close(epfd)
		return nil, err
	}
	ev := unix.EpollEvent{Events: unix.EPOLLIN, Fd: int32(wakeFD)}
	if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, wakeFD, &ev); err != nil {
		_ = unix.Close(wakeFD)
		_ = unix.Close(epfd)
		return nil, err
	}
	p := &reactorPoller{epfd: epfd, wakeFD: wakeFD}
	p.ringFD.Store(-1)
	return p, nil
}

func (p *reactorPoller) arm(fd int, events uint32) {
	ev := unix.EpollEvent{Events: events, Fd: int32(fd)}
	if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, fd, &ev); err == unix.ENOENT {
		_ = unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, &ev)
	}
}

func (p *reactorPoller) queueRead(fd int) {
	if p.uring != nil {
		p.uring.queueRead(fd)
		return
	}
	ev := unix.EpollEvent{Events: unix.EPOLLIN, Fd: int32(fd)}
	if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, &ev); err == unix.EEXIST {
		_ = unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, fd, &ev)
	}
}

func (p *reactorPoller) queueWrite(fd int) {
	if p.uring != nil {
		p.uring.queueWrite(fd)
		return
	}
	ev := unix.EpollEvent{Events: unix.EPOLLOUT, Fd: int32(fd)}
	if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, &ev); err == unix.EEXIST {
		_ = unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, fd, &ev)
	}
}

func (p *reactorPoller) transitionToWrite(fd int, prev reactorArmState) {
	if p.uring != nil {
		p.uring.transitionToWrite(fd, prev)
		return
	}
	if prev == reactorArmWrite {
		return
	}
	p.arm(fd, unix.EPOLLOUT)
}

func (p *reactorPoller) transitionToRead(fd int, prev reactorArmState) {
	if p.uring != nil {
		p.uring.transitionToRead(fd, prev)
		return
	}
	if prev == reactorArmRead {
		return
	}
	p.arm(fd, unix.EPOLLIN)
}

func (p *reactorPoller) deleteSync(fd int, armed reactorArmState) {
	if p.uring != nil {
		p.uring.deleteSync(fd, armed)
		return
	}
	if armed == reactorArmNone {
		return
	}
	_ = unix.EpollCtl(p.epfd, unix.EPOLL_CTL_DEL, fd, nil)
}

func (p *reactorPoller) wake() {
	var one [8]byte
	binary.LittleEndian.PutUint64(one[:], 1)
	_, _ = unix.Write(p.wakeFD, one[:])
}

func (p *reactorPoller) drainWake() {
	var buf [8]byte
	for {
		n, err := unix.Read(p.wakeFD, buf[:])
		if n <= 0 || err != nil {
			return
		}
	}
}

func (p *reactorPoller) wait(timeoutMS int) (int, error) {
	if p.uring != nil {
		return p.uring.wait(timeoutMS)
	}
	n, err := unix.EpollWait(p.epfd, p.events[:], timeoutMS)
	if err != nil {
		if err == unix.EINTR {
			return 0, nil
		}
		return 0, err
	}
	return n, nil
}

func (p *reactorPoller) eventAt(i int) (fd int, kind reactorEventKind) {
	if p.uring != nil {
		return p.uring.eventAt(i)
	}
	ev := &p.events[i]
	fd = int(ev.Fd)
	if fd == p.wakeFD {
		p.drainWake()
		return 0, reactorEventWake
	}
	if ev.Events&(unix.EPOLLERR|unix.EPOLLHUP|unix.EPOLLRDHUP) != 0 {
		return fd, reactorEventClose
	}
	if ev.Events&unix.EPOLLOUT != 0 {
		return fd, reactorEventWrite
	}
	if ev.Events&unix.EPOLLIN != 0 {
		return fd, reactorEventRead
	}
	return fd, reactorEventClose
}

func (p *reactorPoller) close() error {
	p.ringFD.Store(-1)
	var errUring error
	if p.uring != nil {
		errUring = p.uring.close()
		p.uring = nil
	}
	var errEp error
	if p.epfd >= 0 {
		errEp = unix.Close(p.epfd)
		p.epfd = -1
	}
	errWake := unix.Close(p.wakeFD)
	if errUring != nil {
		return errUring
	}
	if errWake != nil {
		return errWake
	}
	return errEp
}

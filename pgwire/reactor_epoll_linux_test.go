//go:build linux

package pgwire

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestReactorEpollEventAtHalfCloseOrder(t *testing.T) {
	p := &reactorPoller{wakeFD: 99}
	const clientFD = 7

	cases := []struct {
		name   string
		events uint32
		want   reactorEventKind
	}{
		{"in_and_hup_reads_first", unix.EPOLLIN | unix.EPOLLHUP, reactorEventRead},
		{"in_and_rdhup_reads_first", unix.EPOLLIN | unix.EPOLLRDHUP, reactorEventRead},
		{"err_and_in_closes_first", unix.EPOLLERR | unix.EPOLLIN, reactorEventClose},
		{"hup_only_closes", unix.EPOLLHUP, reactorEventClose},
		{"out_and_hup_closes", unix.EPOLLOUT | unix.EPOLLHUP, reactorEventClose},
		{"out_only_writes", unix.EPOLLOUT, reactorEventWrite},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p.events[0] = unix.EpollEvent{Fd: clientFD, Events: tc.events}
			fd, got := p.eventAt(0)
			if fd != clientFD || got != tc.want {
				t.Fatalf("eventAt(%#x) = (%d, %v), want (%d, %v)", tc.events, fd, got, clientFD, tc.want)
			}
		})
	}
}

//go:build darwin || freebsd || netbsd || openbsd

package pgwire

import "github.com/thesyncim/vibekit/reactor"

type reactorPoller struct {
	*reactor.Poller
}

func newReactorPoller() (*reactorPoller, error) {
	p, err := reactor.NewPoller()
	if err != nil {
		return nil, err
	}
	return &reactorPoller{Poller: p}, nil
}

func (p *reactorPoller) queueRead(fd int)  { p.QueueRead(fd) }
func (p *reactorPoller) queueWrite(fd int) { p.QueueWrite(fd) }
func (p *reactorPoller) transitionToWrite(fd int, prev reactorArmState) {
	p.TransitionToWrite(fd, prev)
}
func (p *reactorPoller) transitionToRead(fd int, prev reactorArmState) {
	p.TransitionToRead(fd, prev)
}
func (p *reactorPoller) deleteSync(fd int, armed reactorArmState) { p.DeleteSync(fd, armed) }
func (p *reactorPoller) wake()                                    { p.Wake() }
func (p *reactorPoller) wait(timeoutMS int) (int, error)          { return p.Wait(timeoutMS) }
func (p *reactorPoller) eventAt(i int) (int, reactorEventKind)    { return p.EventAt(i) }
func (p *reactorPoller) close() error                             { return p.Close() }

func ioUringSupportedPlatform() bool               { return false }
func (*reactorPoller) tryEnableIOUring(_ int) bool { return false }

func (*reactorPoller) wakeShard(target *reactorPoller) {
	if target != nil {
		target.Wake()
	}
}

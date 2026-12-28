//go:build linux && !(amd64 || arm64 || riscv64 || loong64)

package pgwire

type ioUringPoller struct{}

func ioUringSupportedPlatform() bool { return false }

func (p *reactorPoller) tryEnableIOUring(_ int) bool { return false }

func (p *reactorPoller) wakeShard(target *reactorPoller) {
	if target != nil {
		target.wake()
	}
}

func (*ioUringPoller) queueRead(int)                          {}
func (*ioUringPoller) queueWrite(int)                         {}
func (*ioUringPoller) transitionToWrite(int, reactorArmState) {}
func (*ioUringPoller) transitionToRead(int, reactorArmState)  {}
func (*ioUringPoller) deleteSync(int, reactorArmState)        {}
func (*ioUringPoller) wait(int) (int, error)                  { return 0, nil }
func (*ioUringPoller) eventAt(int) (int, reactorEventKind)    { return 0, reactorEventWake }
func (*ioUringPoller) close() error                           { return nil }

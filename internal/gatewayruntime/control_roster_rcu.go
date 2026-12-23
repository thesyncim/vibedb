package gatewayruntime

import "github.com/thesyncim/vibedb/internal/rafttransport"

// controlRosterSnapshot is an immutable RCU snapshot of authorized control
// nodes and their known incarnations. Both the outer map and every inner
// incarnation map are never mutated after publication.
type controlRosterSnapshot struct {
	nodes map[rafttransport.NodeID]map[uint64]struct{}
}

func (runtime *Runtime) setControlRoster(roster map[rafttransport.NodeID]map[uint64]struct{}) {
	runtime.controlRosterMu.Lock()
	if len(roster) == 0 {
		runtime.controlRoster.Store(nil)
	} else {
		runtime.controlRoster.Store(&controlRosterSnapshot{nodes: roster})
	}
	runtime.controlRosterMu.Unlock()
}

func (runtime *Runtime) hasControlRosterNode(node rafttransport.NodeID) bool {
	roster := runtime.controlRoster.Load()
	if roster == nil {
		return false
	}
	_, ok := roster.nodes[node]
	return ok
}

func (runtime *Runtime) controlRosterIncarnations(node rafttransport.NodeID) (map[uint64]struct{}, bool) {
	roster := runtime.controlRoster.Load()
	if roster == nil {
		return nil, false
	}
	inc, ok := roster.nodes[node]
	return inc, ok
}

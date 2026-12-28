package coremesh

import "sync/atomic"

type coreCtrl struct {
	sleeping atomic.Bool
	pending  atomic.Uint32
	wake     atomic.Pointer[func(core int)]
	_        [cacheLineSize - 16]byte
}

// Mesh is an N×N array of lock-free SPSC lanes connecting N cores, with one
// cache-line-padded control slot per target core for pending counts and
// sleep/wake coordination.
type Mesh[T any] struct {
	cores int
	lanes []SPSC[T]
	ctrl  []coreCtrl
}

// NewMesh allocates a cores×cores mesh where each directional lane has capacity
// rounded up to a power of two at least laneCap. If wake is non-nil, it is
// installed as the initial wake callback for every core. It panics if cores <= 0
// or laneCap <= 0.
func NewMesh[T any](cores, laneCap int, wake func(toCore int)) *Mesh[T] {
	if cores <= 0 {
		panic("coremesh: cores must be positive")
	}
	if laneCap <= 0 {
		panic("coremesh: lane capacity must be positive")
	}
	lanes := make([]SPSC[T], cores*cores)
	for i := range lanes {
		initSPSC(&lanes[i], laneCap)
	}
	ctrl := make([]coreCtrl, cores)
	if wake != nil {
		w := wake
		for i := range ctrl {
			ctrl[i].wake.Store(&w)
		}
	}
	return &Mesh[T]{
		cores: cores,
		lanes: lanes,
		ctrl:  ctrl,
	}
}

// Cores returns the number of cores in the mesh.
func (m *Mesh[T]) Cores() int {
	return m.cores
}

// SetWake installs or clears (when fn is nil) the wake callback invoked by
// Send when core is marked sleeping. It is safe to call concurrently with Send.
func (m *Mesh[T]) SetWake(core int, fn func(core int)) {
	if fn == nil {
		m.ctrl[core].wake.Store(nil)
		return
	}
	w := fn
	m.ctrl[core].wake.Store(&w)
}

// Send pushes msg onto the dedicated SPSC lane from fromCore to toCore,
// increments toCore's pending count, and invokes toCore's wake callback when
// toCore is sleeping. It returns false without waking if the lane is full.
//
// Each (fromCore, toCore) pair must have at most one concurrent producer.
func (m *Mesh[T]) Send(fromCore, toCore int, msg T) bool {
	if uint(fromCore) >= uint(m.cores) {
		panic("coremesh: fromCore out of range")
	}
	ctrl := &m.ctrl[toCore]
	// Increment pending before publishing into the lane so a concurrent Drain
	// can never subtract a popped item before its matching increment and
	// underflow pending.
	ctrl.pending.Add(1)
	if !m.lanes[fromCore*m.cores+toCore].TryPush(msg) {
		ctrl.pending.Add(^uint32(0))
		return false
	}
	if ctrl.sleeping.Load() {
		if fn := ctrl.wake.Load(); fn != nil {
			(*fn)(toCore)
		}
	}
	return true
}

// Drain drains all N inbound lanes for core sequentially starting from core,
// invoking fn (when non-nil) for each message with its source core index,
// decrements core's pending count by the exact number drained, and returns that
// count. Each core must have at most one concurrent Drain caller.
func (m *Mesh[T]) Drain(core int, fn func(fromCore int, msg T)) int {
	n := m.cores
	ctrl := &m.ctrl[core]
	// Send increments pending before publishing to a lane, so pending == 0
	// guarantees no inbound lane has a published message.
	if ctrl.pending.Load() == 0 {
		return 0
	}
	total := 0
	for i := range n {
		from := core + i
		if from >= n {
			from -= n
		}
		lane := &m.lanes[from*n+core]
		if fn == nil {
			total += lane.Drain(nil)
			continue
		}
		total += lane.Drain(func(msg T) {
			fn(from, msg)
		})
	}
	if total > 0 {
		ctrl.pending.Add(^uint32(total - 1))
	}
	return total
}

// SetSleeping marks whether core is sleeping. Callers transitioning from awake
// to sleeping should re-check Pending(core) == 0 (or Drain) after calling
// SetSleeping(core, true) to prevent lost wakeups.
func (m *Mesh[T]) SetSleeping(core int, sleeping bool) {
	m.ctrl[core].sleeping.Store(sleeping)
}

// PendingPtr returns a pointer to core's atomic pending counter for low-cost
// cooperative poll checks.
func (m *Mesh[T]) PendingPtr(core int) *atomic.Uint32 {
	return &m.ctrl[core].pending
}

// Pending returns core's current pending message count.
func (m *Mesh[T]) Pending(core int) uint32 {
	return m.ctrl[core].pending.Load()
}

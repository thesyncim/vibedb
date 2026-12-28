// Package migrationbudget bounds the work performed by replica migrations on
// one physical node.  A Budget is deliberately independent of a Raft group:
// callers construct one instance per process/node and pass the same pointer to
// every source and target transfer path owned by that node.
package migrationbudget

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrInvalidConfig indicates that a budget cannot provide a bounded,
	// cancellation-aware schedule.
	ErrInvalidConfig = errors.New("migrationbudget: invalid configuration")
	// ErrClosed indicates that the node budget has been shut down.
	ErrClosed = errors.New("migrationbudget: budget is closed")
	// ErrLeaseReleased indicates that a caller tried to account work after its
	// active permit was released.
	ErrLeaseReleased = errors.New("migrationbudget: lease is released")
)

const (
	// AbsoluteMaxActive prevents a malformed manifest from turning the budget
	// into an unbounded migration worker pool.
	AbsoluteMaxActive = 256
	// AbsoluteMaxRate bounds arithmetic in the pacing path and keeps a single
	// configuration from bypassing the intended resource guard.
	AbsoluteMaxRate = uint64(1 << 40)
	// AbsoluteMaxBurst bounds both the initial burst and the amount retained by
	// a token bucket. Oversized chunks are split into bounded reservations.
	AbsoluteMaxBurst = uint64(1 << 30)
	// AbsoluteMaxBufferBytes bounds the node-scoped transient migration
	// workspace pool. It is separate from active permits so receivers can wait
	// for memory without holding a heavyweight phase slot.
	AbsoluteMaxBufferBytes = uint64(1 << 32)
	// DefaultBufferBytes is the conservative transient workspace ceiling used
	// when an older in-memory caller omits the optional setting.
	DefaultBufferBytes = uint64(16 << 20)

	// pressureScaleMax is the fixed-point representation used by the
	// foreground-pressure controller.  Keeping it integral makes downshift
	// and recovery atomic and avoids a floating-point control path.
	pressureScaleMax = uint32(1_000_000)
	// PressureScaleMax is the full effective-rate multiplier in PressureStatus.
	PressureScaleMax = pressureScaleMax
)

// RateLimit describes one byte-work token bucket. BytesPerSecond is the
// sustained rate and BurstBytes is the largest reservation admitted at once.
// A request larger than BurstBytes is split into multiple paced reservations.
type RateLimit struct {
	BytesPerSecond uint64
	BurstBytes     uint64
}

// Config is a physical-node migration budget. The five classes are kept
// separate so a disk-heavy export cannot accidentally consume the network
// allowance, or a receive can be charged twice to the same bucket.
type Config struct {
	MaxActive int
	// BufferBytes bounds all transient migration chunk workspaces owned by the
	// physical node. Zero selects DefaultBufferBytes for legacy callers.
	BufferBytes uint64

	CPU            RateLimit
	DiskRead       RateLimit
	DiskWrite      RateLimit
	NetworkSend    RateLimit
	NetworkReceive RateLimit

	// Pressure controls the optional foreground-pressure feedback loop. A zero
	// value selects DefaultPressureConfig, which keeps existing in-memory
	// callers compatible while shipped manifests retain one conservative node
	// budget.
	Pressure PressureConfig
}

// PressureConfig describes the hysteresis used by ApplyPressure. Queue and
// wait thresholds are expressed as parts per million. Backpressure events
// always trigger a rate downshift; severe pressure must persist for
// PauseWindows before new heavyweight migration phases pause. Recovery is
// additive and requires RecoveryWindows quiet samples per step.
type PressureConfig struct {
	HighQueuePPM    uint32
	SevereQueuePPM  uint32
	LowQueuePPM     uint32
	HighWaitNanos   uint64
	SevereWaitNanos uint64
	PauseWindows    uint32
	RecoveryWindows uint32
	RecoveryStepPPM uint32
	MinimumScalePPM uint32
	// HighSchedulingNanos and SevereSchedulingNanos classify the p99 Go
	// scheduling latency of the serving process. It measures CPU contention
	// directly, which the node log queue does not: snapshot encode, transfer
	// and apply can starve foreground work on a shared host while the log is
	// idle. This signal only downshifts rates (never pauses), so migration
	// keeps its minimum share even when foreground load alone saturates the
	// CPU. Both zero disables it.
	HighSchedulingNanos   uint64
	SevereSchedulingNanos uint64
	// HighDiskPPM and SevereDiskPPM bound disk utilization before migration
	// downshifts and pauses new heavyweight phases. Both zero disables disk
	// headroom gating.
	HighDiskPPM   uint32
	SevereDiskPPM uint32
	// HighMemoryPPM and SevereMemoryPPM bound memory utilization before
	// migration downshifts and pauses. Both zero disables memory gating.
	HighMemoryPPM   uint32
	SevereMemoryPPM uint32
}

// DefaultPressureConfig keeps migration responsive to a saturated node log
// without treating a single transient queue sample as a failure. The sampler
// uses interval deltas for wait/backpressure counters and never derives
// pressure from cumulative totals directly.
func DefaultPressureConfig() PressureConfig {
	return PressureConfig{
		HighQueuePPM:    750_000,
		SevereQueuePPM:  900_000,
		LowQueuePPM:     250_000,
		HighWaitNanos:   uint64(25 * time.Millisecond),
		SevereWaitNanos: uint64(100 * time.Millisecond),
		PauseWindows:    2,
		RecoveryWindows: 3,
		RecoveryStepPPM: 125_000,
		MinimumScalePPM: 125_000,
		// Idle Go processes schedule runnable goroutines within tens of
		// microseconds; a p99 in the milliseconds means cores are oversubscribed.
		HighSchedulingNanos:   uint64(5 * time.Millisecond),
		SevereSchedulingNanos: uint64(20 * time.Millisecond),
		HighDiskPPM:           800_000,
		SevereDiskPPM:         900_000,
		HighMemoryPPM:         800_000,
		SevereMemoryPPM:       900_000,
	}
}

// DefaultConfig is intentionally conservative for a serving node. It keeps a
// small migration burst while leaving foreground Raft, SQL, and WAL work room
// on ordinary instances. Operators can raise rates after measuring their
// workload; the bounds remain enforceable at every value accepted here.
func DefaultConfig() Config {
	const (
		cpuRate      = uint64(64 << 20)
		diskRate     = uint64(64 << 20)
		netRate      = uint64(32 << 20)
		burst        = uint64(4 << 20)
		networkBurst = uint64(2 << 20)
	)
	return Config{
		MaxActive:      2,
		BufferBytes:    DefaultBufferBytes,
		CPU:            RateLimit{BytesPerSecond: cpuRate, BurstBytes: burst},
		DiskRead:       RateLimit{BytesPerSecond: diskRate, BurstBytes: burst},
		DiskWrite:      RateLimit{BytesPerSecond: diskRate, BurstBytes: burst},
		NetworkSend:    RateLimit{BytesPerSecond: netRate, BurstBytes: networkBurst},
		NetworkReceive: RateLimit{BytesPerSecond: netRate, BurstBytes: networkBurst},
		Pressure:       DefaultPressureConfig(),
	}
}

// Validate checks every bound before any state is allocated.
func (config Config) Validate() error {
	if config.MaxActive <= 0 || config.MaxActive > AbsoluteMaxActive {
		return ErrInvalidConfig
	}
	if config.BufferBytes > AbsoluteMaxBufferBytes {
		return ErrInvalidConfig
	}
	for _, limit := range [...]RateLimit{
		config.CPU, config.DiskRead, config.DiskWrite,
		config.NetworkSend, config.NetworkReceive,
	} {
		if limit.BytesPerSecond == 0 || limit.BytesPerSecond > AbsoluteMaxRate ||
			limit.BurstBytes == 0 || limit.BurstBytes > AbsoluteMaxBurst {
			return ErrInvalidConfig
		}
	}
	if config.Pressure != (PressureConfig{}) {
		if err := config.Pressure.validate(); err != nil {
			return err
		}
	}
	return nil
}

func (config PressureConfig) validate() error {
	if config.HighQueuePPM == 0 || config.HighQueuePPM > pressureScaleMax ||
		config.SevereQueuePPM < config.HighQueuePPM || config.SevereQueuePPM > pressureScaleMax ||
		config.LowQueuePPM >= config.HighQueuePPM ||
		config.HighWaitNanos == 0 || config.SevereWaitNanos < config.HighWaitNanos ||
		config.PauseWindows == 0 || config.RecoveryWindows == 0 ||
		config.RecoveryStepPPM == 0 || config.RecoveryStepPPM > pressureScaleMax ||
		config.MinimumScalePPM == 0 || config.MinimumScalePPM > pressureScaleMax ||
		(config.HighSchedulingNanos == 0) != (config.SevereSchedulingNanos == 0) ||
		config.SevereSchedulingNanos < config.HighSchedulingNanos ||
		(config.HighDiskPPM == 0) != (config.SevereDiskPPM == 0) ||
		config.SevereDiskPPM < config.HighDiskPPM || config.SevereDiskPPM > pressureScaleMax ||
		(config.HighMemoryPPM == 0) != (config.SevereMemoryPPM == 0) ||
		config.SevereMemoryPPM < config.HighMemoryPPM || config.SevereMemoryPPM > pressureScaleMax {
		return ErrInvalidConfig
	}
	return nil
}

// Cost is one bounded unit of byte-work. CPU is a serialized snapshot
// encoding/hash workload; disk fields describe local repository/stage I/O;
// network fields describe bytes crossing the authenticated transfer stream.
type Cost struct {
	CPU            uint64
	DiskRead       uint64
	DiskWrite      uint64
	NetworkSend    uint64
	NetworkReceive uint64
}

// PressureSample is one interval observation from the physical node's
// foreground durability lane. Counters are deltas since the previous sample;
// QueueDepth and QueueCapacity are instantaneous gauges. Sequence is a local
// monotonic sample number and is the freshness authority. Timestamp is kept
// for diagnostics and scheduling visibility only.
type PressureSample struct {
	Sequence                uint64
	Timestamp               time.Time
	QueueDepth              uint64
	QueueCapacity           uint64
	BackpressureSubmissions uint64
	ReadyQueueWaitNanos     uint64
	ReadySubmissions        uint64
	// SchedulingLatencyNanos is the p99 goroutine scheduling latency observed
	// in this sample's interval. Zero means unavailable.
	SchedulingLatencyNanos uint64
	// Optional physical disk and memory gauges for headroom gating. Zero
	// capacity indicates unavailable telemetry and leaves gating inactive.
	DiskUsedBytes       uint64
	DiskCapacityBytes   uint64
	MemoryUsedBytes     uint64
	MemoryCapacityBytes uint64
	Initial             bool
}

// PressureStatus is a detached, constant-size view of foreground feedback.
// ScalePPM is the current multiplier on the configured migration rates. The
// configured rates and bursts remain hard ceilings even when pressure is
// clear. Paused is explicit so operators can distinguish foreground headroom
// from a stalled migration transport.
type PressureStatus struct {
	Sequence                uint64
	Timestamp               time.Time
	QueuePressurePPM        uint32
	WaitPressurePPM         uint32
	SchedulingPressurePPM   uint32
	DiskPressurePPM         uint32
	MemoryPressurePPM       uint32
	BackpressureSubmissions uint64
	BackpressureTotal       uint64
	ScalePPM                uint32
	Paused                  bool
	HighWindows             uint32
	SevereWindows           uint32
	LowWindows              uint32
	Downshifts              uint64
	RecoverySteps           uint64
}

// Resource identifies one token bucket when a caller needs to segment an
// actual I/O operation at the configured burst boundary.
type Resource uint8

const (
	ResourceCPU Resource = iota
	ResourceDiskRead
	ResourceDiskWrite
	ResourceNetworkSend
	ResourceNetworkReceive

	// Short aliases keep call sites readable while the Resource-prefixed names
	// remain unambiguous in larger packages.
	CPU            = ResourceCPU
	DiskRead       = ResourceDiskRead
	DiskWrite      = ResourceDiskWrite
	NetworkSend    = ResourceNetworkSend
	NetworkReceive = ResourceNetworkReceive
)

// BufferClass identifies the direction of a transfer workspace. Send and
// receive credits have separate ceilings so opposite moves cannot each hold
// the last node buffer while waiting for the peer to drain its socket.
type BufferClass uint8

const (
	BufferClassGeneral BufferClass = iota
	BufferClassSend
	BufferClassReceive
)

func (cost Cost) empty() bool {
	return cost == (Cost{})
}

// Timer is the small timer surface required by Clock. It allows deterministic
// test clocks to wake budget waiters without changing production scheduling.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock supplies both monotonic scheduling time and timers. Production uses a
// real monotonic time source. Tests can advance a fake clock and return a
// controlled timer channel to make pacing deterministic.
type Clock interface {
	Now() time.Time
	NewTimer(time.Duration) Timer
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(delay time.Duration) Timer {
	return realTimer{Timer: time.NewTimer(delay)}
}

type realTimer struct{ *time.Timer }

func (timer realTimer) C() <-chan time.Time { return timer.Timer.C }

// Budget is a process-local, node-scoped scheduler. Active permits are held
// only by callers doing a heavyweight local phase. Token consumption is
// independent and may be used for a network receive after its wire read;
// keeping those phases separate avoids a source/target request deadlock.
type Budget struct {
	active          chan struct{}
	closed          chan struct{}
	closedFlag      atomic.Bool
	close           sync.Once
	clock           Clock
	pressure        *pressureController
	pressureScaleMu sync.Mutex

	bufferMu       sync.Mutex
	bufferCapacity uint64
	bufferUsed     uint64
	bufferSendCap  uint64
	bufferRecvCap  uint64
	bufferSendUsed uint64
	bufferRecvUsed uint64
	bufferWaiting  int
	bufferWake     chan struct{}

	cpu            tokenBucket
	diskRead       tokenBucket
	diskWrite      tokenBucket
	networkSend    tokenBucket
	networkReceive tokenBucket

	waiting        atomic.Int64
	peakActive     atomic.Uint64
	acquires       atomic.Uint64
	cancellations  atomic.Uint64
	releases       atomic.Uint64
	consumeCalls   atomic.Uint64
	consumeErrors  atomic.Uint64
	bufferWaiters  atomic.Int64
	bufferAcquires atomic.Uint64
	bufferCancels  atomic.Uint64
	bufferReleases atomic.Uint64
}

// New constructs a production budget using a monotonic wall clock.
func New(config Config) (*Budget, error) {
	return NewWithClock(config, realClock{})
}

// NewWithClock is equivalent to New but accepts a deterministic clock for
// pacing tests and controlled simulations.
func NewWithClock(config Config, clock Clock) (*Budget, error) {
	if err := config.Validate(); err != nil || clock == nil {
		return nil, ErrInvalidConfig
	}
	pressureConfig := config.Pressure
	if pressureConfig == (PressureConfig{}) {
		pressureConfig = DefaultPressureConfig()
	}
	bufferCapacity := config.BufferBytes
	if bufferCapacity == 0 {
		bufferCapacity = DefaultBufferBytes
	}
	bufferSendCap := bufferCapacity / 2
	bufferRecvCap := bufferCapacity - bufferSendCap
	b := &Budget{
		active:         make(chan struct{}, config.MaxActive),
		closed:         make(chan struct{}),
		clock:          clock,
		pressure:       newPressureController(pressureConfig),
		bufferCapacity: bufferCapacity,
		bufferSendCap:  bufferSendCap,
		bufferRecvCap:  bufferRecvCap,
		bufferWake:     make(chan struct{}),
	}
	now := clock.Now()
	b.cpu.init(config.CPU, now)
	b.diskRead.init(config.DiskRead, now)
	b.diskWrite.init(config.DiskWrite, now)
	b.networkSend.init(config.NetworkSend, now)
	b.networkReceive.init(config.NetworkReceive, now)
	return b, nil
}

// BufferLease reserves transient migration workspace bytes from the
// node-scoped pool. It is intentionally separate from Lease: callers may wait
// for a buffer while no heavy local phase permit is held, avoiding a
// buffer/active deadlock between opposite ends of a move.
type BufferLease struct {
	budget   *Budget
	bytes    uint64
	class    BufferClass
	buffer   []byte
	released atomic.Bool
}

// AcquireBuffer waits for bytes in the node-scoped workspace pool. The
// reservation is cancellation-aware and never exceeds BufferBytes.
func (budget *Budget) AcquireBuffer(ctx context.Context, bytes uint64) (*BufferLease, error) {
	return budget.acquireBuffer(ctx, bytes, BufferClassGeneral)
}

// AcquireSendBuffer reserves a node-scoped workspace for bytes which will be
// written to the peer. Its dedicated half of the pool preserves progress when
// the peer is simultaneously sending a move back to this node.
func (budget *Budget) AcquireSendBuffer(ctx context.Context, bytes uint64) (*BufferLease, error) {
	return budget.acquireBuffer(ctx, bytes, BufferClassSend)
}

// AcquireReceiveBuffer reserves a node-scoped workspace for bytes read from a
// peer. Its dedicated half of the pool prevents bidirectional socket waits
// from forming a memory-credit cycle with senders.
func (budget *Budget) AcquireReceiveBuffer(ctx context.Context, bytes uint64) (*BufferLease, error) {
	return budget.acquireBuffer(ctx, bytes, BufferClassReceive)
}

// BufferCapacity returns the current static ceiling for one workspace class.
// General callers use the full pool; directional callers use their dedicated
// half. It is a sizing hint for chunk segmentation, not a reservation.
func (budget *Budget) BufferCapacity(class BufferClass) uint64 {
	if budget == nil {
		return 0
	}
	switch class {
	case BufferClassGeneral:
		return budget.bufferCapacity
	case BufferClassSend:
		return budget.bufferSendCap
	case BufferClassReceive:
		return budget.bufferRecvCap
	default:
		return 0
	}
}

func (budget *Budget) acquireBuffer(ctx context.Context, bytes uint64, class BufferClass) (*BufferLease, error) {
	if budget == nil || ctx == nil || bytes == 0 {
		return nil, ErrInvalidConfig
	}
	classCapacity := budget.BufferCapacity(class)
	if classCapacity == 0 || bytes > classCapacity {
		return nil, ErrInvalidConfig
	}
	for {
		if err := ctx.Err(); err != nil {
			budget.bufferCancels.Add(1)
			return nil, err
		}
		if budget.closedFlag.Load() {
			return nil, ErrClosed
		}
		budget.bufferMu.Lock()
		classAvailable := classCapacity
		switch class {
		case BufferClassSend:
			classAvailable -= min(budget.bufferSendUsed, classCapacity)
		case BufferClassReceive:
			classAvailable -= min(budget.bufferRecvUsed, classCapacity)
		}
		if budget.bufferCapacity-budget.bufferUsed >= bytes && classAvailable >= bytes {
			budget.bufferUsed += bytes
			switch class {
			case BufferClassSend:
				budget.bufferSendUsed += bytes
			case BufferClassReceive:
				budget.bufferRecvUsed += bytes
			}
			budget.bufferAcquires.Add(1)
			budget.bufferMu.Unlock()
			return &BufferLease{budget: budget, bytes: bytes, class: class, buffer: make([]byte, bytes)}, nil
		}
		wake := budget.bufferWake
		budget.bufferWaiting++
		budget.bufferWaiters.Add(1)
		budget.bufferMu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			budget.bufferWaiters.Add(-1)
			budget.bufferCancels.Add(1)
			return nil, ctx.Err()
		case <-budget.closed:
			budget.bufferWaiters.Add(-1)
			return nil, ErrClosed
		}
		budget.bufferWaiters.Add(-1)
	}
}

// Bytes returns the reserved workspace. The returned slice is valid until
// Release and has exactly the requested capacity.
func (lease *BufferLease) Bytes() []byte {
	if lease == nil || lease.released.Load() {
		return nil
	}
	return lease.buffer
}

// Release returns workspace bytes exactly once and wakes all waiters. The
// backing array is cleared before it becomes unreachable so a completed
// migration does not retain snapshot contents through a pool reference.
func (lease *BufferLease) Release() {
	if lease == nil || lease.budget == nil || lease.released.Swap(true) {
		return
	}
	clear(lease.buffer)
	lease.buffer = nil
	budget := lease.budget
	budget.bufferMu.Lock()
	if lease.bytes > budget.bufferUsed {
		budget.bufferUsed = 0
	} else {
		budget.bufferUsed -= lease.bytes
	}
	switch lease.class {
	case BufferClassSend:
		if lease.bytes > budget.bufferSendUsed {
			budget.bufferSendUsed = 0
		} else {
			budget.bufferSendUsed -= lease.bytes
		}
	case BufferClassReceive:
		if lease.bytes > budget.bufferRecvUsed {
			budget.bufferRecvUsed = 0
		} else {
			budget.bufferRecvUsed -= lease.bytes
		}
	}
	if budget.bufferWaiting > 0 {
		budget.bufferWaiting = 0
		close(budget.bufferWake)
		budget.bufferWake = make(chan struct{})
	}
	budget.bufferReleases.Add(1)
	budget.bufferMu.Unlock()
}

// Acquire waits for one active permit. Waiting is cancellation-aware and a
// canceled waiter never consumes capacity.

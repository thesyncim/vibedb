package migrationbudget

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

func (budget *Budget) Acquire(ctx context.Context) (*Lease, error) {
	if budget == nil || ctx == nil {
		return nil, ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		budget.cancellations.Add(1)
		return nil, err
	}
	if err := budget.WaitPressure(ctx); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			budget.cancellations.Add(1)
		}
		return nil, err
	}
	if budget.closedFlag.Load() {
		return nil, ErrClosed
	}
	for {
		budget.waiting.Add(1)
		select {
		case budget.active <- struct{}{}:
			budget.waiting.Add(-1)
			budget.updatePeakActive()
			if err := ctx.Err(); err != nil {
				<-budget.active
				budget.cancellations.Add(1)
				return nil, err
			}
			if budget.closedFlag.Load() {
				<-budget.active
				return nil, ErrClosed
			}
			// A pressure pause may have started while this waiter was queued.
			// Return the permit before waiting for recovery so a paused phase never
			// occupies the last active slot.
			if budget.Pressure().Paused {
				<-budget.active
				if err := budget.WaitPressure(ctx); err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						budget.cancellations.Add(1)
					}
					return nil, err
				}
				continue
			}
			budget.acquires.Add(1)
			return &Lease{budget: budget}, nil
		case <-ctx.Done():
			budget.waiting.Add(-1)
			budget.cancellations.Add(1)
			return nil, ctx.Err()
		case <-budget.closed:
			budget.waiting.Add(-1)
			return nil, ErrClosed
		}
	}
}

func (budget *Budget) updatePeakActive() {
	current := uint64(len(budget.active))
	for {
		prior := budget.peakActive.Load()
		if current <= prior || budget.peakActive.CompareAndSwap(prior, current) {
			return
		}
	}
}

// Consume paces byte-work without taking an active permit. It is useful for a
// phase that must not hold a local operation permit while waiting on a peer.
// All resources are charged exactly once per call; canceled waits never refund
// tokens because the caller may already have crossed an I/O boundary.
func (budget *Budget) Consume(ctx context.Context, cost Cost) error {
	if budget == nil || ctx == nil {
		return ErrInvalidConfig
	}
	if cost.empty() {
		return nil
	}
	if err := budget.consume(ctx, cost); err != nil {
		budget.consumeErrors.Add(1)
		return err
	}
	return nil
}

// ConsumeChunk reserves one bounded part of cost and returns the exact amount
// reserved for each resource. A pressure downshift while the caller waits may
// make a returned field smaller than requested; callers must use the returned
// amount to bound the actual I/O or hash operation. Unlike Consume, this
// method never loops to satisfy the entire request.
func (budget *Budget) ConsumeChunk(ctx context.Context, cost Cost) (Cost, error) {
	if budget == nil || ctx == nil {
		return Cost{}, ErrInvalidConfig
	}
	if cost.empty() {
		return Cost{}, nil
	}
	result, err := budget.consumeChunk(ctx, cost)
	if err != nil {
		budget.consumeErrors.Add(1)
		return result, err
	}
	return result, nil
}

// Burst returns the maximum bytes a single actual operation should issue for
// a resource. It is zero for a nil budget or unknown resource.
func (budget *Budget) Burst(resource Resource) uint64 {
	if budget == nil {
		return 0
	}
	switch resource {
	case ResourceCPU:
		return budget.cpu.currentBurst()
	case ResourceDiskRead:
		return budget.diskRead.currentBurst()
	case ResourceDiskWrite:
		return budget.diskWrite.currentBurst()
	case ResourceNetworkSend:
		return budget.networkSend.currentBurst()
	case ResourceNetworkReceive:
		return budget.networkReceive.currentBurst()
	default:
		return 0
	}
}

// ApplyPressure feeds one fresh physical-node sample into the migration
// controller. It never waits on or takes a host/authority lock. Stale or
// duplicate sequence numbers are ignored, and an Initial sample establishes a
// baseline without interpreting cumulative counters as interval pressure.
func (budget *Budget) ApplyPressure(sample PressureSample) {
	if budget == nil || budget.pressure == nil || sample.Sequence == 0 {
		return
	}
	budget.pressureScaleMu.Lock()
	defer budget.pressureScaleMu.Unlock()
	previousScale, nextScale := budget.pressure.apply(sample)
	if previousScale != nextScale {
		budget.setPressureScale(nextScale)
	}
}

// Pressure returns the detached foreground-pressure state.
func (budget *Budget) Pressure() PressureStatus {
	if budget == nil || budget.pressure == nil {
		return PressureStatus{}
	}
	return budget.pressure.status()
}

// WaitPressure blocks only while the controller has paused new heavyweight
// migration work. Existing bounded I/O can finish and cancellation always
// wakes the caller. The budget close channel is separate so shutdown does not
// require taking the pressure mutex.
func (budget *Budget) WaitPressure(ctx context.Context) error {
	if budget == nil || budget.pressure == nil || ctx == nil {
		return ErrInvalidConfig
	}
	return budget.pressure.wait(ctx, budget.closed, &budget.closedFlag)
}

func (budget *Budget) setPressureScale(scale uint32) {
	if scale == 0 {
		scale = 1
	}
	now := budget.clock.Now()
	budget.cpu.setScale(scale, now)
	budget.diskRead.setScale(scale, now)
	budget.diskWrite.setScale(scale, now)
	budget.networkSend.setScale(scale, now)
	budget.networkReceive.setScale(scale, now)
}

// Close wakes all waiters. Existing leases remain valid until released, so a
// caller can finish a monotonic cleanup path after the budget is stopped.
func (budget *Budget) Close() error {
	if budget == nil {
		return nil
	}
	budget.close.Do(func() {
		budget.closedFlag.Store(true)
		close(budget.closed)
	})
	return nil
}

// Lease holds one active permit. Release is idempotent and safe from a defer.
type Lease struct {
	budget   *Budget
	released atomic.Bool
}

// Consume charges work while retaining the lease. Any failure releases the
// permit automatically, which makes cancellation safe even when a caller
// returns directly from an error path.
func (lease *Lease) Consume(ctx context.Context, cost Cost) error {
	if lease == nil || lease.budget == nil || lease.released.Load() {
		return ErrLeaseReleased
	}
	if err := lease.budget.consumeWithPressure(ctx, cost, false); err != nil {
		lease.Release()
		return err
	}
	return nil
}

// ConsumeChunk is the bounded counterpart to Lease.Consume. The lease is
// released on cancellation or any other pacing error, matching Consume's
// failure semantics.
func (lease *Lease) ConsumeChunk(ctx context.Context, cost Cost) (Cost, error) {
	if lease == nil || lease.budget == nil || lease.released.Load() {
		return Cost{}, ErrLeaseReleased
	}
	result, err := lease.budget.consumeChunkWithPressure(ctx, cost, false)
	if err != nil {
		lease.Release()
	}
	return result, err
}

// Release returns the active permit exactly once. Token reservations are
// intentionally never refunded, including on cancellation or transport
// uncertainty.
func (lease *Lease) Release() {
	if lease == nil || lease.budget == nil || lease.released.Swap(true) {
		return
	}
	lease.budget.releases.Add(1)
	<-lease.budget.active
}

func (budget *Budget) consume(ctx context.Context, cost Cost) error {
	return budget.consumeWithPressure(ctx, cost, true)
}

func (budget *Budget) consumeWithPressure(ctx context.Context, cost Cost, waitPressure bool) error {
	if ctx == nil {
		return ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if waitPressure {
		if err := budget.WaitPressure(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if budget.closedFlag.Load() {
		return ErrClosed
	}
	budget.consumeCalls.Add(1)
	// Keep the order stable. A canceled operation may have consumed an earlier
	// class already; refusing to refund makes retries conservative and avoids
	// duplicated refunds around durable cursor boundaries.
	if err := budget.cpu.take(ctx, cost.CPU, budget, waitPressure); err != nil {
		return err
	}
	if err := budget.diskRead.take(ctx, cost.DiskRead, budget, waitPressure); err != nil {
		return err
	}
	if err := budget.diskWrite.take(ctx, cost.DiskWrite, budget, waitPressure); err != nil {
		return err
	}
	if err := budget.networkSend.take(ctx, cost.NetworkSend, budget, waitPressure); err != nil {
		return err
	}
	return budget.networkReceive.take(ctx, cost.NetworkReceive, budget, waitPressure)
}

// consumeChunk is the single-reservation implementation. It is kept
// separate from consume so the legacy Consume API can retain its exact
// all-bytes semantics while actual I/O paths opt into returned segmentation.
func (budget *Budget) consumeChunk(ctx context.Context, cost Cost) (Cost, error) {
	return budget.consumeChunkWithPressure(ctx, cost, true)
}

func (budget *Budget) consumeChunkWithPressure(ctx context.Context, cost Cost, waitPressure bool) (Cost, error) {
	if ctx == nil {
		return Cost{}, ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return Cost{}, err
	}
	if waitPressure {
		if err := budget.WaitPressure(ctx); err != nil {
			return Cost{}, err
		}
	}
	if budget.closedFlag.Load() {
		return Cost{}, ErrClosed
	}
	budget.consumeCalls.Add(1)
	result := Cost{}
	var err error
	result.CPU, err = budget.cpu.takeChunk(ctx, cost.CPU, budget, waitPressure)
	if err != nil {
		return result, err
	}
	result.DiskRead, err = budget.diskRead.takeChunk(ctx, cost.DiskRead, budget, waitPressure)
	if err != nil {
		return result, err
	}
	result.DiskWrite, err = budget.diskWrite.takeChunk(ctx, cost.DiskWrite, budget, waitPressure)
	if err != nil {
		return result, err
	}
	result.NetworkSend, err = budget.networkSend.takeChunk(ctx, cost.NetworkSend, budget, waitPressure)
	if err != nil {
		return result, err
	}
	result.NetworkReceive, err = budget.networkReceive.takeChunk(ctx, cost.NetworkReceive, budget, waitPressure)
	return result, err
}

// Metrics is a constant-size detached view of the node budget.
type Metrics struct {
	Active                     int
	ActiveCapacity             int
	PeakActive                 int
	Waiting                    int
	Acquires                   uint64
	Cancellations              uint64
	Releases                   uint64
	ConsumeCalls               uint64
	ConsumeErrors              uint64
	BufferUsedBytes            uint64
	BufferCapacityBytes        uint64
	BufferSendUsedBytes        uint64
	BufferSendCapacityBytes    uint64
	BufferReceiveUsedBytes     uint64
	BufferReceiveCapacityBytes uint64
	BufferWaiters              int
	BufferAcquires             uint64
	BufferCancellations        uint64
	BufferReleases             uint64

	CPU            ResourceMetrics
	DiskRead       ResourceMetrics
	DiskWrite      ResourceMetrics
	NetworkSend    ResourceMetrics
	NetworkReceive ResourceMetrics
	Pressure       PressureStatus
}

// ResourceMetrics contains cumulative work and current bucket availability.
// AvailableBytes is a scheduling hint; the configured rate and burst remain
// authoritative bounds.
type ResourceMetrics struct {
	ConsumedBytes               uint64
	ThrottleEvents              uint64
	ThrottledBytes              uint64
	ThrottledNanos              uint64
	AvailableBytes              uint64
	RateBytesPerSecond          uint64
	BurstBytes                  uint64
	EffectiveRateBytesPerSecond uint64
	RateScalePPM                uint32
}

// Metrics returns current gauges and monotonic counters without borrowing
// mutable budget state.
func (budget *Budget) Metrics() Metrics {
	if budget == nil {
		return Metrics{}
	}
	result := Metrics{
		Active: len(budget.active), ActiveCapacity: cap(budget.active),
		PeakActive: int(budget.peakActive.Load()),
		Waiting:    int(maxInt64(budget.waiting.Load())), Acquires: budget.acquires.Load(),
		Cancellations: budget.cancellations.Load(), Releases: budget.releases.Load(),
		ConsumeCalls: budget.consumeCalls.Load(), ConsumeErrors: budget.consumeErrors.Load(),
		BufferWaiters:  int(maxInt64(budget.bufferWaiters.Load())),
		BufferAcquires: budget.bufferAcquires.Load(), BufferCancellations: budget.bufferCancels.Load(),
		BufferReleases: budget.bufferReleases.Load(),
	}
	budget.bufferMu.Lock()
	result.BufferUsedBytes = budget.bufferUsed
	result.BufferCapacityBytes = budget.bufferCapacity
	result.BufferSendUsedBytes = budget.bufferSendUsed
	result.BufferSendCapacityBytes = budget.bufferSendCap
	result.BufferReceiveUsedBytes = budget.bufferRecvUsed
	result.BufferReceiveCapacityBytes = budget.bufferRecvCap
	budget.bufferMu.Unlock()
	result.CPU = budget.cpu.metrics(budget.clock.Now())
	result.DiskRead = budget.diskRead.metrics(budget.clock.Now())
	result.DiskWrite = budget.diskWrite.metrics(budget.clock.Now())
	result.NetworkSend = budget.networkSend.metrics(budget.clock.Now())
	result.NetworkReceive = budget.networkReceive.metrics(budget.clock.Now())
	result.Pressure = budget.Pressure()
	return result
}

// Stats is an intentionally short alias for Metrics for callers that expose a
// generic resource status endpoint.
func (budget *Budget) Stats() Metrics { return budget.Metrics() }

type tokenBucket struct {
	mu        sync.Mutex
	rate      uint64
	burst     uint64
	scale     uint32
	tokens    float64
	last      time.Time
	consumed  uint64
	throttle  uint64
	scaleAtom atomic.Uint32
	throttled atomic.Uint64
	waitNanos atomic.Uint64
}

func (bucket *tokenBucket) init(limit RateLimit, now time.Time) {
	bucket.rate = limit.BytesPerSecond
	bucket.burst = limit.BurstBytes
	bucket.scale = pressureScaleMax
	bucket.tokens = float64(limit.BurstBytes)
	bucket.last = now
	bucket.scaleAtom.Store(pressureScaleMax)
}

func (bucket *tokenBucket) setScale(scale uint32, now time.Time) {
	bucket.mu.Lock()
	if scale == 0 {
		scale = 1
	}
	effectiveRate := scaledRate(bucket.rate, bucket.scale)
	bucket.refillLocked(now, effectiveRate)
	bucket.scale = scale
	bucket.scaleAtom.Store(scale)
	// Downshifting must not leave tokens that can create a catch-up burst.
	// Raising the scale never manufactures tokens; the next normal refill does
	// so at the new effective rate.
	capTokens := float64(scaledBurst(bucket.burst, scale))
	if bucket.tokens > capTokens {
		bucket.tokens = capTokens
	}
	bucket.mu.Unlock()
}

func (bucket *tokenBucket) take(ctx context.Context, amount uint64, budget *Budget, waitPressure bool) error {
	for amount != 0 {
		consumed, err := bucket.takeChunk(ctx, amount, budget, waitPressure)
		if err != nil {
			return err
		}
		amount -= consumed
	}
	return nil
}

func (bucket *tokenBucket) takeChunk(ctx context.Context, amount uint64, budget *Budget, waitPressure bool) (uint64, error) {
	if amount == 0 {
		return 0, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if waitPressure {
			if err := budget.WaitPressure(ctx); err != nil {
				return 0, err
			}
		}
		if budget.closedFlag.Load() {
			return 0, ErrClosed
		}
		now := budget.clock.Now()
		bucket.mu.Lock()
		effectiveRate := scaledRate(bucket.rate, bucket.scale)
		bucket.refillLocked(now, effectiveRate)
		// Re-evaluate the dynamic burst after every wait. If pressure changed
		// while tokens were being accumulated, return only the newly legal
		// segment so a caller cannot emit a stale larger I/O.
		if maximum := scaledBurst(bucket.burst, bucket.scale); amount > maximum {
			amount = maximum
		}
		if bucket.tokens >= float64(amount) {
			bucket.tokens -= float64(amount)
			bucket.consumed += amount
			bucket.mu.Unlock()
			return amount, nil
		}
		missing := float64(amount) - bucket.tokens
		delay := pacingDelay(missing, effectiveRate)
		bucket.throttle++
		bucket.mu.Unlock()
		started := budget.clock.Now()
		timer := budget.clock.NewTimer(delay)
		select {
		case <-timer.C():
			bucket.throttled.Add(amount)
			bucket.waitNanos.Add(durationNanosSince(started, budget.clock.Now()))
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C():
				default:
				}
			}
			return 0, ctx.Err()
		case <-budget.closed:
			if !timer.Stop() {
				select {
				case <-timer.C():
				default:
				}
			}
			return 0, ErrClosed
		}
	}
}

func (bucket *tokenBucket) currentBurst() uint64 {
	return scaledBurst(bucket.burst, bucket.scaleAtom.Load())
}

func (bucket *tokenBucket) refillLocked(now time.Time, rate uint64) {
	if !now.After(bucket.last) {
		return
	}
	elapsed := now.Sub(bucket.last).Seconds()
	bucket.tokens = math.Min(float64(scaledBurst(bucket.burst, bucket.scale)), bucket.tokens+elapsed*float64(rate))
	bucket.last = now
}

func (bucket *tokenBucket) metrics(now time.Time) ResourceMetrics {
	bucket.mu.Lock()
	effectiveRate := scaledRate(bucket.rate, bucket.scale)
	bucket.refillLocked(now, effectiveRate)
	result := ResourceMetrics{
		ConsumedBytes:      bucket.consumed,
		ThrottleEvents:     bucket.throttle,
		ThrottledBytes:     bucket.throttled.Load(),
		ThrottledNanos:     bucket.waitNanos.Load(),
		AvailableBytes:     uint64(maxFloat(bucket.tokens)),
		RateBytesPerSecond: bucket.rate, BurstBytes: bucket.burst,
		EffectiveRateBytesPerSecond: effectiveRate, RateScalePPM: bucket.scale,
	}
	bucket.mu.Unlock()
	return result
}

func scaledRate(rate uint64, scale uint32) uint64 {
	if scale == 0 {
		return 1
	}
	result := (rate*uint64(scale) + uint64(pressureScaleMax) - 1) / uint64(pressureScaleMax)
	if result == 0 {
		return 1
	}
	return result
}

func scaledBurst(burst uint64, scale uint32) uint64 {
	if scale >= pressureScaleMax {
		return burst
	}
	result := (burst * uint64(scale)) / uint64(pressureScaleMax)
	if result == 0 {
		return 1
	}
	return result
}

func pacingDelay(missing float64, rate uint64) time.Duration {
	if missing <= 0 {
		return 0
	}
	seconds := missing / float64(rate)
	if seconds >= float64(math.MaxInt64)/float64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	delay := time.Duration(math.Ceil(seconds * float64(time.Second)))
	if delay <= 0 {
		return time.Nanosecond
	}
	return delay
}

func durationNanosSince(start, end time.Time) uint64 {
	if !end.After(start) {
		return 0
	}
	return uint64(end.Sub(start))
}

func maxFloat(value float64) float64 {
	if value <= 0 {
		return 0
	}
	if value >= float64(math.MaxUint64) {
		return float64(math.MaxUint64)
	}
	return value
}

func maxInt64(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}

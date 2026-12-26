// Package controllerlease provides CAS-fenced, monotonic-epoch leader election
// for distributed gateway controllers (split, replica move, and recovery).
//
// Safety model:
//   - Every acquisition or handoff strictly increments Epoch via atomic
//     CompareAndSwap against the backing Store.
//   - A leader's local authority is bounded by ExpiresAtUnixNano: Lease()
//     returns false immediately once the local clock reaches or passes the
//     committed deadline, even if a renewal RPC is stalled or partitioned.
//   - Downstream control-plane mutations carry the leader's Epoch as a fencing
//     token so a paused former leader cannot overwrite work performed under a
//     higher epoch.
//   - Release() clears Holder while preserving Epoch so a standby frontend can
//     acquire Epoch+1 on its very next tick without waiting out LeaseTTL.
package controllerlease

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	// DefaultLeaseTTL is the default lease duration when Config.LeaseTTL <= 0.
	DefaultLeaseTTL = 10 * time.Second
	// maxHolderBytes bounds Holder length in wire encodings.
	maxHolderBytes = 256
	// binaryMagicVersion identifies version 1 of the canonical binary lease record.
	binaryMagicVersion uint8 = 1
)

var (
	// ErrInvalidConfig is returned when Elector configuration is invalid.
	ErrInvalidConfig = errors.New("controllerlease: invalid configuration")
	// ErrInvalidRecord is returned when decoding or validating a malformed LeaseRecord.
	ErrInvalidRecord = errors.New("controllerlease: invalid lease record")
	// ErrStaleEpoch is returned when a fencing check rejects a stale epoch.
	ErrStaleEpoch = errors.New("controllerlease: stale lease epoch")
	// ErrRetired is returned by Step and Run once Retire has withdrawn the
	// Elector from the election.
	ErrRetired = errors.New("controllerlease: elector retired")
)

// LeaseRecord is the durable CAS state for one controller lease key.
//
// An actively held lease has Holder != "" and ExpiresAtUnixNano > 0.
// A gracefully released lease has Holder == "" and ExpiresAtUnixNano == 0 while
// retaining its monotonic Epoch so the next acquirer always advances to Epoch+1.
type LeaseRecord struct {
	Holder            string `json:"holder"`
	Epoch             uint64 `json:"epoch"`
	ExpiresAtUnixNano int64  `json:"expires_at_unix_nano"`
}

// Valid reports whether r is a well-formed lease record.
func (r LeaseRecord) Valid() bool {
	if r.Epoch == 0 {
		return false
	}
	if len(r.Holder) > maxHolderBytes {
		return false
	}
	if r.Holder == "" {
		return r.ExpiresAtUnixNano == 0
	}
	return r.ExpiresAtUnixNano > 0
}

// IsExpired reports whether r has no active holder or has reached/passed now.
func (r LeaseRecord) IsExpired(now time.Time) bool {
	return r.Holder == "" || now.UnixNano() >= r.ExpiresAtUnixNano
}

// AppendBinary appends the canonical binary lease frame to dst, allocating
// nothing when dst has sufficient capacity.
func (r LeaseRecord) AppendBinary(dst []byte) ([]byte, error) {
	if !r.Valid() {
		return dst, ErrInvalidRecord
	}
	n := 1 + 8 + 8 + 2 + len(r.Holder)
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	buf := dst[start:]
	buf[0] = binaryMagicVersion
	binary.LittleEndian.PutUint64(buf[1:9], r.Epoch)
	binary.LittleEndian.PutUint64(buf[9:17], uint64(r.ExpiresAtUnixNano))
	binary.LittleEndian.PutUint16(buf[17:19], uint16(len(r.Holder)))
	copy(buf[19:], r.Holder)
	return dst, nil
}

// MarshalBinary encodes r into a canonical, self-delimiting binary frame:
//
//	[version:1][epoch:8 LE][expiresAtUnixNano:8 LE][holderLen:2 LE][holder:holderLen]
func (r LeaseRecord) MarshalBinary() ([]byte, error) {
	return r.AppendBinary(nil)
}

// UnmarshalBinary decodes a canonical binary LeaseRecord frame.
func UnmarshalBinary(data []byte) (LeaseRecord, error) {
	if len(data) < 19 {
		return LeaseRecord{}, fmt.Errorf("%w: short frame (%d bytes)", ErrInvalidRecord, len(data))
	}
	if data[0] != binaryMagicVersion {
		return LeaseRecord{}, fmt.Errorf("%w: unsupported version %d", ErrInvalidRecord, data[0])
	}
	holderLen := int(binary.LittleEndian.Uint16(data[17:19]))
	if holderLen > maxHolderBytes || len(data) != 19+holderLen {
		return LeaseRecord{}, fmt.Errorf("%w: length mismatch", ErrInvalidRecord)
	}
	rec := LeaseRecord{
		Epoch:             binary.LittleEndian.Uint64(data[1:9]),
		ExpiresAtUnixNano: int64(binary.LittleEndian.Uint64(data[9:17])),
		Holder:            string(data[19:]),
	}
	if !rec.Valid() {
		return LeaseRecord{}, ErrInvalidRecord
	}
	return rec, nil
}

// Store provides linearizable Read and CompareAndSwap operations for lease
// records (for example backed by the replicated catalog/control Raft group).
type Store interface {
	// Read returns the current LeaseRecord for key, or (zero, false, nil) if
	// no lease record exists yet.
	Read(ctx context.Context, key string) (LeaseRecord, bool, error)

	// CompareAndSwap atomically replaces key with next if and only if:
	//   - expected == nil and key does not currently exist, OR
	//   - expected != nil and key exists and equals *expected exactly.
	//
	// Returns (true, next, nil) on success, or (false, current, nil) when the
	// precondition did not match.
	CompareAndSwap(ctx context.Context, key string, expected *LeaseRecord, next LeaseRecord) (bool, LeaseRecord, error)
}

const (
	leaseFlagActive uint8 = 1 << iota
	leaseFlagReleased
)

type leaseEntry struct {
	record LeaseRecord
	flags  uint8
}

func leaseFlagsFor(rec LeaseRecord) uint8 {
	if rec.Holder == "" {
		return leaseFlagReleased
	}
	return leaseFlagActive
}

type memoryStoreSnap struct {
	index   *bytemap.Table[uint32]
	entries []leaseEntry
}

// MemoryStore is a race-free in-memory Store for deterministic tests and
// single-process multi-frontend topologies. Reads are wait-free via an RCU
// snapshot pointer backed by a pointer-free bytemap index and contiguous entry
// slice; writes copy-on-write under mu.
type MemoryStore struct {
	mu   sync.Mutex
	snap atomic.Pointer[memoryStoreSnap]
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	s := &MemoryStore{}
	s.snap.Store(&memoryStoreSnap{})
	return s
}

// Read implements Store without locking.
func (s *MemoryStore) Read(ctx context.Context, key string) (LeaseRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return LeaseRecord{}, false, err
	}
	snap := s.snap.Load()
	if snap == nil || snap.index == nil {
		return LeaseRecord{}, false, nil
	}
	slot, ok := snap.index.GetString(key)
	if !ok {
		return LeaseRecord{}, false, nil
	}
	return snap.entries[slot].record, true, nil
}

// ReadInto writes the current LeaseRecord for key into dst without locking or
// allocating. Returns (false, nil) if key is absent.
func (s *MemoryStore) ReadInto(ctx context.Context, key string, dst *LeaseRecord) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	snap := s.snap.Load()
	if snap == nil || snap.index == nil {
		return false, nil
	}
	slot, ok := snap.index.GetString(key)
	if !ok {
		return false, nil
	}
	if dst != nil {
		*dst = snap.entries[slot].record
	}
	return true, nil
}

// ReadBinaryInto appends the canonical binary lease frame for key to dst
// without locking, allocating nothing when dst has sufficient capacity.
func (s *MemoryStore) ReadBinaryInto(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	var rec LeaseRecord
	ok, err := s.ReadInto(ctx, key, &rec)
	if err != nil || !ok {
		return dst, ok, err
	}
	out, err := rec.AppendBinary(dst)
	return out, true, err
}

// AppendRecords appends a snapshot of all stored LeaseRecords to dst.
func (s *MemoryStore) AppendRecords(dst []LeaseRecord) []LeaseRecord {
	snap := s.snap.Load()
	if snap == nil || len(snap.entries) == 0 {
		return dst
	}
	dst = slices.Grow(dst, len(snap.entries))
	for i := range snap.entries {
		dst = append(dst, snap.entries[i].record)
	}
	return dst
}

// CompareAndSwap implements Store.
func (s *MemoryStore) CompareAndSwap(
	ctx context.Context,
	key string,
	expected *LeaseRecord,
	next LeaseRecord,
) (bool, LeaseRecord, error) {
	if err := ctx.Err(); err != nil {
		return false, LeaseRecord{}, err
	}
	if !next.Valid() {
		return false, LeaseRecord{}, ErrInvalidRecord
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.snap.Load()
	var (
		slot    uint32
		exists  bool
		current LeaseRecord
	)
	if cur != nil && cur.index != nil {
		if slot, exists = cur.index.GetString(key); exists {
			current = cur.entries[slot].record
		}
	}
	if expected == nil {
		if exists {
			return false, current, nil
		}
		var n int
		if cur != nil {
			n = len(cur.entries)
		}
		entries := make([]leaseEntry, n+1)
		if n > 0 {
			copy(entries, cur.entries)
		}
		entries[n] = leaseEntry{record: next, flags: leaseFlagsFor(next)}
		index := bytemap.NewTable[uint32](n + 1)
		if cur != nil && cur.index != nil {
			cur.index.Iterate(func(k []byte, v uint32) bool {
				index.Put(k, v)
				return true
			})
		}
		index.PutString(key, uint32(n))
		s.snap.Store(&memoryStoreSnap{index: index, entries: entries})
		return true, next, nil
	}
	if !exists || current != *expected {
		return false, current, nil
	}
	// Enforce monotonic epoch invariant at the store boundary as defense-in-depth.
	if next.Epoch < current.Epoch {
		return false, current, ErrStaleEpoch
	}
	entries := make([]leaseEntry, len(cur.entries))
	copy(entries, cur.entries)
	entries[slot] = leaseEntry{record: next, flags: leaseFlagsFor(next)}
	// Reuse the immutable key index since the key-to-slot mapping did not change.
	s.snap.Store(&memoryStoreSnap{index: cur.index, entries: entries})
	return true, next, nil
}

// Config configures one controller lease Elector.
type Config struct {
	// Key uniquely names the controller lease (e.g. "vibedb/controller/split").
	Key string
	// Holder uniquely identifies this frontend instance (e.g. nodeID/incarnation).
	Holder string
	// LeaseTTL is the validity duration of each lease acquisition or renewal.
	// Defaults to DefaultLeaseTTL when <= 0.
	LeaseTTL time.Duration
	// RenewInterval is how often the leader renews its lease.
	// Defaults to LeaseTTL / 3 when <= 0. Must be strictly less than LeaseTTL.
	RenewInterval time.Duration
	// RetryInterval is how often a standby polls/attempts acquisition.
	// Defaults to LeaseTTL / 5 when <= 0.
	RetryInterval time.Duration
	// Clock supplies the current time. Defaults to time.Now when nil.
	Clock func() time.Time
	// OnAcquire is invoked asynchronously whenever this Elector acquires
	// leadership. leaderCtx is cancelled when the Elector steps down: on
	// Release, Run cancellation, a lost renewal, or the first Step or renewal
	// to observe that the lease deadline passed. It is not cancelled at the
	// deadline itself, so work that must stop at expiry gates on Lease or
	// VerifyEpoch.
	OnAcquire func(leaderCtx context.Context, epoch uint64)
	// OnLose is invoked when this Elector steps down from leadership.
	OnLose func(epoch uint64)
}

func (c *Config) normalize() error {
	if c.Key == "" || c.Holder == "" || len(c.Holder) > maxHolderBytes {
		return fmt.Errorf("%w: non-empty key and holder (<= %d bytes) required", ErrInvalidConfig, maxHolderBytes)
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.RenewInterval <= 0 {
		c.RenewInterval = max(c.LeaseTTL/3, time.Millisecond)
	}
	if c.RenewInterval >= c.LeaseTTL {
		return fmt.Errorf("%w: renew interval (%s) must be less than lease TTL (%s)", ErrInvalidConfig, c.RenewInterval, c.LeaseTTL)
	}
	if c.RetryInterval <= 0 {
		c.RetryInterval = max(c.LeaseTTL/5, time.Millisecond)
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return nil
}

// Status is a point-in-time snapshot of an Elector's leadership state.
type Status struct {
	Holder            string
	Epoch             uint64
	Leader            bool
	ExpiresAtUnixNano int64
	// Retired reports that Retire withdrew this Elector from the election; it
	// is no longer a candidate for the life of the process.
	Retired bool
}

type electorSnap struct {
	retired           bool
	holding           bool
	epoch             uint64
	expiresAtUnixNano int64
	localDeadline     time.Time
	leaderContext     context.Context
}

func (s *electorSnap) localExpired(now time.Time) bool {
	if s == nil || s.retired || !s.holding || s.expiresAtUnixNano <= 0 || now.UnixNano() >= s.expiresAtUnixNano {
		return true
	}
	if !s.localDeadline.IsZero() && now.Sub(s.localDeadline) >= 0 {
		return true
	}
	return false
}

// Elector manages CAS-fenced leadership acquisition, renewal, deadline-bounded
// step-down, and graceful Release handoff for one controller frontend.
// Hot read checks (Lease, VerifyEpoch, Status, BindEpoch) are wait-free via an
// immutable RCU snapshot pointer.
type Elector struct {
	store Store
	cfg   Config

	snap atomic.Pointer[electorSnap]
	_    [120]byte

	// opMu serializes Step and Release so a renewal in flight cannot rewrite
	// the store record after Release has decided which record to clear.
	opMu sync.Mutex

	mu            sync.Mutex
	retired       bool
	holding       bool
	record        LeaseRecord
	localDeadline time.Time
	leaderCancel  context.CancelFunc
	leaderContext context.Context
	leaderDone    chan struct{}
}

// NewElector validates cfg and constructs an Elector bound to store.
func NewElector(store Store, cfg Config) (*Elector, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: nil store", ErrInvalidConfig)
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	e := &Elector{
		store: store,
		cfg:   cfg,
	}
	e.snap.Store(&electorSnap{})
	return e, nil
}

func (e *Elector) publishSnapLocked() {
	e.snap.Store(&electorSnap{
		retired:           e.retired,
		holding:           e.holding && e.record.Holder != "",
		epoch:             e.record.Epoch,
		expiresAtUnixNano: e.record.ExpiresAtUnixNano,
		localDeadline:     e.localDeadline,
		leaderContext:     e.leaderContext,
	})
}

func (e *Elector) localExpiredLocked(now time.Time) bool {
	if e.retired || !e.holding || e.record.IsExpired(now) {
		return true
	}
	// When Clock is time.Now (production), localDeadline carries Go's monotonic
	// clock reading so now.Sub(localDeadline) >= 0 expires after LeaseTTL even
	// if NTP steps the wall clock backward. Deterministic test clocks without a
	// monotonic reading fall back cleanly to wall-time subtraction.
	if !e.localDeadline.IsZero() && now.Sub(e.localDeadline) >= 0 {
		return true
	}
	return false
}

// Lease reports whether this Elector currently holds a valid, unexpired lease
// and returns its monotonic fencing epoch. It fails closed as soon as either
// the wall-clock deadline or the monotonic local deadline elapses.
func (e *Elector) Lease() (uint64, bool) {
	s := e.snap.Load()
	if s.localExpired(e.cfg.Clock()) {
		return 0, false
	}
	return s.epoch, true
}

// BindEpoch interrupts a long control operation on step-down, preserving
// caller cancellation and credentials. VerifyEpoch is still required at
// irreversible boundaries because a local deadline can expire before Step.
func (e *Elector) BindEpoch(ctx context.Context, epoch uint64) (context.Context, context.CancelFunc, error) {
	if ctx == nil || e == nil || epoch == 0 {
		return nil, nil, ErrStaleEpoch
	}
	s := e.snap.Load()
	if s == nil || s.leaderContext == nil || s.epoch != epoch || s.localExpired(e.cfg.Clock()) {
		return nil, nil, ErrStaleEpoch
	}
	leader := s.leaderContext
	if leader.Err() != nil {
		return nil, nil, ErrStaleEpoch
	}
	child, cancel := context.WithCancel(WithEpoch(ctx, epoch))
	stop := context.AfterFunc(leader, cancel)
	return child, func() { stop(); cancel() }, nil
}

// VerifyEpoch reports whether this Elector still holds a valid, unexpired
// lease at exactly expectedEpoch.
func (e *Elector) VerifyEpoch(expectedEpoch uint64) error {
	if e == nil {
		return fmt.Errorf("%w: nil elector", ErrStaleEpoch)
	}
	if expectedEpoch == 0 {
		return fmt.Errorf("%w: zero epoch", ErrStaleEpoch)
	}
	current, ok := e.Lease()
	if !ok {
		return fmt.Errorf("%w: lease not held or expired (expected epoch %d)", ErrStaleEpoch, expectedEpoch)
	}
	if current != expectedEpoch {
		return fmt.Errorf("%w: active epoch %d != expected %d", ErrStaleEpoch, current, expectedEpoch)
	}
	return nil
}

// Status returns a snapshot of the Elector's current leadership state suitable
// for observability (/metrics) and control-plane diagnostics.
func (e *Elector) Status() Status {
	s := e.snap.Load()
	if s == nil {
		return Status{Holder: e.cfg.Holder}
	}
	now := e.cfg.Clock()
	return Status{
		Holder:            e.cfg.Holder,
		Epoch:             s.epoch,
		Leader:            !s.localExpired(now),
		ExpiresAtUnixNano: s.expiresAtUnixNano,
		Retired:           s.retired,
	}
}

// Step performs one acquisition or renewal attempt against the backing Store.
// Exported for deterministic step-by-step testing as well as Run().
func (e *Elector) Step(ctx context.Context) (bool, uint64, error) {
	e.opMu.Lock()
	defer e.opMu.Unlock()
	if err := ctx.Err(); err != nil {
		e.stepDown()
		return false, 0, err
	}
	e.mu.Lock()
	retired := e.retired
	e.mu.Unlock()
	if retired {
		e.stepDown()
		return false, 0, ErrRetired
	}

	now := e.cfg.Clock()

	e.mu.Lock()
	holding := e.holding
	current := e.record
	expired := e.localExpiredLocked(now)
	e.mu.Unlock()

	// If we think we are leader but our local deadline already elapsed, step
	// down immediately before touching the store so we never act past TTL.
	if holding && expired {
		e.stepDown()
		holding = false
	}

	if holding {
		localDeadline := now.Add(e.cfg.LeaseTTL)
		next := LeaseRecord{
			Holder:            e.cfg.Holder,
			Epoch:             current.Epoch,
			ExpiresAtUnixNano: localDeadline.UnixNano(),
		}
		swapped, _, err := e.store.CompareAndSwap(ctx, e.cfg.Key, &current, next)
		if err != nil {
			// If our local deadline elapsed while the RPC was in flight, step down.
			e.mu.Lock()
			expiredNow := e.localExpiredLocked(e.cfg.Clock())
			e.mu.Unlock()
			if expiredNow {
				e.stepDown()
			}
			epoch, ok := e.Lease()
			return ok, epoch, err
		}
		if !swapped {
			// Another node took over or our record changed: step down immediately.
			e.stepDown()
			return false, 0, nil
		}
		// Check deadline again after RPC returns (in case renewal took longer than TTL).
		after := e.cfg.Clock()
		if next.IsExpired(after) || after.Sub(localDeadline) >= 0 {
			e.stepDown()
			return false, 0, nil
		}
		e.mu.Lock()
		if e.holding && e.record == current {
			e.record = next
			if e.retired {
				// Retire began while the renewal was in flight. Keep the
				// committed record so Retire's release clears it.
				e.mu.Unlock()
				e.stepDown()
				return false, 0, ErrRetired
			}
			e.localDeadline = localDeadline
			e.publishSnapLocked()
			epoch := next.Epoch
			e.mu.Unlock()
			return true, epoch, nil
		}
		e.mu.Unlock()
		return false, 0, nil
	}

	// Standby path: read current lease and attempt CAS if absent or expired/released.
	existing, exists, err := e.store.Read(ctx, e.cfg.Key)
	if err != nil {
		return false, 0, err
	}
	now = e.cfg.Clock()
	if exists && !existing.IsExpired(now) {
		// If we somehow already own an unexpired record (e.g., after a brief restart
		// with the same Holder), do NOT silently reuse its epoch; wait for expiry
		// or let only a fresh epoch advance.
		return false, existing.Epoch, nil
	}

	nextEpoch := uint64(1)
	var expected *LeaseRecord
	if exists {
		nextEpoch = existing.Epoch + 1
		expected = &existing
	}
	localDeadline := now.Add(e.cfg.LeaseTTL)
	next := LeaseRecord{
		Holder:            e.cfg.Holder,
		Epoch:             nextEpoch,
		ExpiresAtUnixNano: localDeadline.UnixNano(),
	}
	swapped, observed, err := e.store.CompareAndSwap(ctx, e.cfg.Key, expected, next)
	if err != nil {
		return false, 0, err
	}
	if !swapped {
		return false, observed.Epoch, nil
	}
	after := e.cfg.Clock()
	if next.IsExpired(after) || after.Sub(localDeadline) >= 0 {
		return false, 0, nil
	}
	e.mu.Lock()
	if e.retired {
		// Retire began while the acquisition was in flight. Record what was
		// committed, without holding it, so Retire's release clears it.
		e.record = next
		e.mu.Unlock()
		return false, 0, ErrRetired
	}
	e.mu.Unlock()
	e.becomeLeader(ctx, next, localDeadline)
	return true, next.Epoch, nil
}

func (e *Elector) becomeLeader(parent context.Context, rec LeaseRecord, localDeadline time.Time) {
	e.mu.Lock()
	if e.leaderCancel != nil {
		e.leaderCancel()
	}
	leaderCtx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	e.holding = true
	e.record = rec
	e.localDeadline = localDeadline
	e.leaderCancel = cancel
	e.leaderContext = leaderCtx
	e.leaderDone = done
	e.publishSnapLocked()
	onAcquire := e.cfg.OnAcquire
	e.mu.Unlock()

	if onAcquire != nil {
		go func() {
			defer close(done)
			onAcquire(leaderCtx, rec.Epoch)
		}()
	} else {
		close(done)
	}
}

func (e *Elector) stepDown() {
	e.mu.Lock()
	if !e.holding {
		e.mu.Unlock()
		return
	}
	lostEpoch := e.record.Epoch
	cancel := e.leaderCancel
	done := e.leaderDone
	e.holding = false
	e.localDeadline = time.Time{}
	e.leaderCancel = nil
	e.leaderContext = nil
	e.leaderDone = nil
	e.publishSnapLocked()
	onLose := e.cfg.OnLose
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	if onLose != nil {
		onLose(lostEpoch)
	}
}

// Release gracefully steps down from leadership and clears Holder in the Store
// (preserving Epoch) so a standby frontend can acquire Epoch+1 immediately
// without waiting out LeaseTTL. Safe to call when not currently leader.
//
// Release clears the last record this Elector committed even when it has
// already stepped down locally (for example because Step observed a cancelled
// context first). The CompareAndSwap matches only that exact record, so a lease
// another frontend has since acquired is never disturbed.
func (e *Elector) Release(ctx context.Context) error {
	e.opMu.Lock()
	defer e.opMu.Unlock()
	e.mu.Lock()
	current := e.record
	e.mu.Unlock()

	e.stepDown()
	if current.Holder != e.cfg.Holder || current.Epoch == 0 {
		return nil
	}

	released := LeaseRecord{
		Holder:            "",
		Epoch:             current.Epoch,
		ExpiresAtUnixNano: 0,
	}
	swapped, _, err := e.store.CompareAndSwap(ctx, e.cfg.Key, &current, released)
	if err == nil && swapped {
		e.mu.Lock()
		if !e.holding && e.record == current {
			e.record = released
		}
		e.mu.Unlock()
	}
	return err
}

// Retire permanently withdraws this Elector from the election, for example
// when its frontend begins draining. Lease and VerifyEpoch fail closed from
// the moment Retire is called, even while a Step is still in flight; Retire
// then waits for that Step, steps down, and releases the last committed record
// as Release does. Every later Step returns ErrRetired without touching the
// Store, so Run returns. Retire is idempotent and cannot be undone.
func (e *Elector) Retire(ctx context.Context) error {
	e.mu.Lock()
	e.retired = true
	e.publishSnapLocked()
	e.mu.Unlock()
	return e.Release(ctx)
}

// Run drives the election and renewal loop until ctx is cancelled. On exit it
// steps down and attempts a best-effort graceful Release so standby frontends
// fail over immediately.
func (e *Elector) Run(ctx context.Context) error {
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), min(e.cfg.LeaseTTL, 2*time.Second))
		defer cancel()
		_ = e.Release(releaseCtx)
	}()

	for {
		leader, _, err := e.Step(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrRetired) {
			return err
		}

		wait := e.cfg.RetryInterval
		if leader {
			wait = e.cfg.RenewInterval
			e.mu.Lock()
			rem := time.Until(time.Unix(0, e.record.ExpiresAtUnixNano))
			if e.cfg.Clock != nil {
				rem = time.Unix(0, e.record.ExpiresAtUnixNano).Sub(e.cfg.Clock())
			}
			e.mu.Unlock()
			if rem > 0 && rem < wait {
				wait = rem
			}
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Guard verifies that candidateEpoch is not behind minEpoch. Downstream
// control-plane handlers can use Guard to reject fenced stale leaders.
func Guard(candidateEpoch, minEpoch uint64) error {
	if candidateEpoch == 0 || candidateEpoch < minEpoch {
		return fmt.Errorf("%w: epoch %d < required %d", ErrStaleEpoch, candidateEpoch, minEpoch)
	}
	return nil
}

type leaseEpochContextKey struct{}

// WithEpoch attaches the leader's monotonic fencing epoch to ctx so downstream
// control-plane passes and handlers can inspect or enforce lease fencing.
func WithEpoch(ctx context.Context, epoch uint64) context.Context {
	if ctx == nil || epoch == 0 {
		return ctx
	}
	return context.WithValue(ctx, leaseEpochContextKey{}, epoch)
}

// EpochFromContext returns the monotonic controller lease epoch carried by ctx.
func EpochFromContext(ctx context.Context) (uint64, bool) {
	if ctx == nil {
		return 0, false
	}
	epoch, ok := ctx.Value(leaseEpochContextKey{}).(uint64)
	return epoch, ok && epoch != 0
}

package corpus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibegraph/graph"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// closingFlag occupies the sign bit of Snapshot.state.
	// Lower 63 bits hold the active reader pin count [0, maxActivePins].
	//
	// State transitions (lock-free CAS):
	//   open, k pins          : state = k                (state >= 0)
	//   retiring, k > 0 pins  : state = closingFlag | k  (state < 0, != closingFlag)
	//   retired & releasing   : state = closingFlag      (state == math.MinInt64)
	closingFlag   int64 = math.MinInt64
	maxActivePins int64 = (int64(1) << 62) - 1
)

const (
	ownerStandalone uint32 = iota
	ownerEngine
	ownerStandaloneClosing
)

type pinResult uint8

const (
	pinOK pinResult = iota
	pinClosed
	pinSaturated
)

var (
	nextTextSourceID     atomic.Uint64
	nextFilterSpaceToken atomic.Uint64
	nilEmptyGraph        graph.Analyzer = graph.EmptyReader{}
)

// Snapshot is an immutable corpus generation handle pinning all retrieval
// sidecars and an optional graph.Reader under a single generation boundary.
//
// Snapshot lifetime is governed exclusively by lock-free CAS reference counting
// (zero GC finalizers, zero runtime.KeepAlive reliance). When a Snapshot is
// retired (via Engine.Publish, Engine.Close, or standalone Snapshot.Close),
// teardown hooks execute exactly once: immediately if active pins == 0, or on
// the final Release call when active pins reach 0.
//
// Every read method on Snapshot self-pins internally for its execution duration
// so unpinned standalone calls cannot race teardown, while callers sharing a
// Snapshot across multiple operations or reading Graph() should hold an explicit
// pin via Engine.Acquire or Snapshot.Pin.
type Snapshot struct {
	state      atomic.Int64
	ownerState atomic.Uint32

	generation       uint64
	textSourceID     uint64
	filterSpaceToken uint64
	engine           hybrid.Engine
	rangeIdx         *rangeidx.RangeIndex
	graph            graph.Reader
	graphAnalyzer    graph.Analyzer // graph as an Analyzer, converted once
	emptyGraph       graph.Analyzer

	closers        []io.Closer
	onRelease      []func() error
	sidecarClosers []io.Closer

	// owner and lease are written once before publication into an Engine and
	// read only during single-execution runCleanup.
	owner *Engine
	lease storeio.GenerationLease

	done       chan struct{}
	cleanupErr error
}

// NewSnapshot constructs a lightweight standalone Snapshot without retrieval
// sidecars (for example, carrying only a graph.Reader and/or cleanup hooks).
// Ownership of opts.Graph and opts.Closers transfers to the returned Snapshot.
func NewSnapshot(opts SnapshotOptions) *Snapshot {
	return newSnapshot(opts.Generation, hybrid.Engine{}, nil, opts.Graph, opts.Closers, opts.OnRelease, nil)
}

func newSnapshot(
	generation uint64,
	eng hybrid.Engine,
	rng *rangeidx.RangeIndex,
	gr graph.Reader,
	closers []io.Closer,
	onRelease []func() error,
	sidecarClosers []io.Closer,
) *Snapshot {
	var closersCopy []io.Closer
	if len(closers) > 0 {
		closersCopy = make([]io.Closer, len(closers))
		copy(closersCopy, closers)
	}
	var hooksCopy []func() error
	if len(onRelease) > 0 {
		hooksCopy = make([]func() error, len(onRelease))
		copy(hooksCopy, onRelease)
	}
	var sidecarsCopy []io.Closer
	if len(sidecarClosers) > 0 {
		sidecarsCopy = make([]io.Closer, len(sidecarClosers))
		copy(sidecarsCopy, sidecarClosers)
	}
	if eng.Ordinals == nil {
		eng = hybrid.NewEngine(eng.Dense, eng.Sparse, eng.Text, eng.ColBERT)
	}
	var textSourceID uint64
	if eng.Text != nil {
		textSourceID = nextTextSourceID.Add(1)
	}
	spaceToken := nextFilterSpaceToken.Add(1)
	for spaceToken == 0 || spaceToken == invalidSpaceToken {
		spaceToken = nextFilterSpaceToken.Add(1)
	}
	return &Snapshot{
		generation:       generation,
		textSourceID:     textSourceID,
		filterSpaceToken: spaceToken,
		engine:           eng,
		rangeIdx:         rng,
		graph:            gr,
		graphAnalyzer:    gr,
		emptyGraph:       graph.EmptyReader{Gen: generation},
		closers:          closersCopy,
		onRelease:        hooksCopy,
		sidecarClosers:   sidecarsCopy,
		done:             make(chan struct{}),
	}
}

// OrdinalCount returns the number of dense ordinals in s's canonical ordinal
// space (0 if s is nil, released, or has incompatible sidecar ordinal spaces).
func (s *Snapshot) OrdinalCount() uint32 {
	if !s.enter() {
		return 0
	}
	defer s.Release()
	return s.engine.Ordinals.Count()
}

// OrdinalOf resolves an external uint64 docID to its live canonical dense
// uint32 ordinal in O(1) with 0 allocs/op. Returns (0, false) if s is closed,
// docID is absent/tombstoned, or s's sidecars have incompatible ordinal spaces.
func (s *Snapshot) OrdinalOf(docID uint64) (uint32, bool) {
	if !s.enter() {
		return 0, false
	}
	defer s.Release()
	return s.engine.Ordinals.ResolveOrdinal(docID)
}

// NewFilterSet allocates an empty FilterSet bound to s's canonical ordinal
// space covering [0, s.OrdinalCount()). Passing the returned FilterSet to a
// different Snapshot fails closed with ErrFilterSetMismatch.
//
// Returns ErrInvalidConfig if s's attached sidecars have incompatible ordinal spaces.
func (s *Snapshot) NewFilterSet() (*FilterSet, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()
	if err := s.engine.Ordinals.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	f := &FilterSet{spaceToken: s.filterSpaceToken}
	f.fs.Reset(s.engine.Ordinals.Count())
	return f, nil
}

// NewFilterSetForDocIDs allocates a Snapshot-bound FilterSet populated with the
// canonical ordinals of all live documents in docIDs (unknown or tombstoned IDs
// are omitted). Works transparently for arbitrary sparse or non-identity DocIDs.
//
// Returns ErrInvalidConfig if s's attached sidecars have incompatible ordinal spaces.
func (s *Snapshot) NewFilterSetForDocIDs(docIDs []uint64) (*FilterSet, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()
	if err := s.engine.Ordinals.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	f := &FilterSet{spaceToken: s.filterSpaceToken}
	f.fs.Reset(s.engine.Ordinals.Count())
	for _, id := range docIDs {
		if ord, ok := s.engine.Ordinals.ResolveOrdinal(id); ok {
			f.fs.Set(ord)
		}
	}
	return f, nil
}

// SetFilterSetDocIDs resets and re-binds dst to s's canonical ordinal space and
// populates it with the live canonical ordinals of docIDs (0 allocs/op on warm
// dst capacity).
func (s *Snapshot) SetFilterSetDocIDs(dst *FilterSet, docIDs []uint64) error {
	if dst == nil {
		return ErrInvalidQuery
	}
	if !s.enter() {
		return ErrSnapshotClosed
	}
	defer s.Release()
	if err := s.engine.Ordinals.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	dst.fs.Reset(s.engine.Ordinals.Count())
	dst.spaceToken = s.filterSpaceToken
	for _, id := range docIDs {
		if ord, ok := s.engine.Ordinals.ResolveOrdinal(id); ok {
			dst.fs.Set(ord)
		}
	}
	return nil
}

func (s *Snapshot) validateFilterSet(f *FilterSet) error {
	if f == nil {
		return nil
	}
	if err := s.engine.Ordinals.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if f.spaceToken != 0 && f.spaceToken != s.filterSpaceToken {
		return ErrFilterSetMismatch
	}
	return nil
}

// Generation returns the immutable generation number of s.
func (s *Snapshot) Generation() uint64 {
	if s == nil {
		return 0
	}
	return s.generation
}

// Graph returns a read-only graph.Analyzer (point lookups, edge iteration, and
// the graph algorithms) for s's generation. It intentionally omits Close so
// borrowed readers cannot tear down a shared graph underneath other active pins.
// Callers must hold an active pin (via Engine.Acquire or Snapshot.Pin) while
// querying the returned Analyzer, and must give each goroutine its own
// algorithm scratch.
//
// If s is nil, already released, or has no attached graph, Graph returns a
// non-nil graph.EmptyReader carrying s.Generation().
func (s *Snapshot) Graph() graph.Analyzer {
	if s == nil {
		return nilEmptyGraph
	}
	if s.graph == nil || s.state.Load() == closingFlag {
		if s.emptyGraph != nil {
			return s.emptyGraph
		}
		return nilEmptyGraph
	}
	return s.graphAnalyzer
}

// Pin attempts to acquire one active reader pin on s using a lock-free CAS loop.
// It returns true iff s was not closing and below the active pin limit. Every
// call that returns true must be paired with exactly one call to Release.
func (s *Snapshot) Pin() bool {
	if s == nil {
		return false
	}
	return s.tryPin() == pinOK
}

func (s *Snapshot) tryPin() pinResult {
	for {
		cur := s.state.Load()
		if cur < 0 {
			return pinClosed
		}
		if cur >= maxActivePins {
			return pinSaturated
		}
		if s.state.CompareAndSwap(cur, cur+1) {
			return pinOK
		}
	}
}

// enter acquires a short-lived internal pin for the duration of one read method.
// Unlike tryPin, enter succeeds while s is retiring with >= 1 active pin so an
// already-pinned caller (or an unpinned standalone reader before Close wins the
// CAS) never races runCleanup. Every enter() == true must be paired with Release().
func (s *Snapshot) enter() bool {
	if s == nil {
		return false
	}
	for {
		cur := s.state.Load()
		if cur == closingFlag || (cur&^closingFlag) >= maxActivePins {
			return false
		}
		if s.state.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release drops one active reader pin acquired via Engine.Acquire, Pin, or an
// internal read self-pin. If s has been retired and this Release drops the
// active pin count to 0, Release runs teardown hooks and closes owned resources
// exactly once.
//
// Calling Release when the active pin count is already 0 panics to surface
// double-release bugs immediately rather than corrupting reference state.
func (s *Snapshot) Release() {
	if s == nil {
		return
	}
	for {
		cur := s.state.Load()
		count := cur &^ closingFlag
		if count == 0 {
			panic("corpus: snapshot released more times than acquired")
		}
		next := (cur & closingFlag) | (count - 1)
		if s.state.CompareAndSwap(cur, next) {
			if next == closingFlag {
				_ = s.runCleanup()
			}
			return
		}
	}
}

// Close retires a standalone Snapshot. Subsequent Pin calls fail immediately.
// If no reader pins are active, teardown runs synchronously and Close returns
// its error. If reader pins remain active, teardown is deferred to the final
// Release call and Close returns nil (inspect CleanupErr after <-Done()).
//
// Close is idempotent on standalone snapshots (subsequent calls return nil).
// Calling Close directly on a Snapshot owned by an Engine returns ErrManagedSnapshot.
func (s *Snapshot) Close() error {
	if s == nil {
		return nil
	}
	for {
		switch s.ownerState.Load() {
		case ownerEngine:
			return ErrManagedSnapshot
		case ownerStandaloneClosing:
			return nil
		case ownerStandalone:
			if s.ownerState.CompareAndSwap(ownerStandalone, ownerStandaloneClosing) {
				return s.retire()
			}
		}
	}
}

// retire sets closingFlag via lock-free CAS. It is idempotent: only the single
// transition that sets closingFlag with count==0 (or the final Release reaching
// closingFlag) can invoke runCleanup.
func (s *Snapshot) retire() error {
	for {
		cur := s.state.Load()
		if cur < 0 {
			return nil
		}
		next := cur | closingFlag
		if s.state.CompareAndSwap(cur, next) {
			if cur == 0 {
				return s.runCleanup()
			}
			return nil
		}
	}
}

func (s *Snapshot) runCleanup() error {
	// Outer defer guarantees Engine drain accounting completes even if a
	// user-supplied OnReleaseError callback panics, and always runs strictly
	// AFTER close(s.done) so WaitDrained never returns while Done() is open.
	if s.owner != nil {
		defer s.owner.onSnapshotCleaned()
	}

	var err error
	defer func() {
		s.cleanupErr = err
		s.lease.Release()
		close(s.done)
		if err != nil && s.owner != nil && s.owner.onReleaseErr != nil {
			s.owner.onReleaseErr(s.generation, err)
		}
	}()

	var errs []error
	for _, c := range s.closers {
		if c != nil {
			if cerr := c.Close(); cerr != nil {
				errs = append(errs, cerr)
			}
		}
	}
	if s.graph != nil {
		if gerr := s.graph.Close(); gerr != nil {
			errs = append(errs, gerr)
		}
	}
	for _, fn := range s.onRelease {
		if fn != nil {
			if rerr := fn(); rerr != nil {
				errs = append(errs, rerr)
			}
		}
	}
	// Close underlying sidecar resources last so caller hooks and graph
	// teardown complete before any sidecar handles or mappings are released.
	for _, sc := range s.sidecarClosers {
		if sc != nil {
			if serr := sc.Close(); serr != nil {
				errs = append(errs, serr)
			}
		}
	}
	err = errors.Join(errs...)
	return err
}

// ActivePins returns the current active reader pin count on s.
func (s *Snapshot) ActivePins() int64 {
	if s == nil {
		return 0
	}
	return s.state.Load() &^ closingFlag
}

// Closing reports whether s has been retired from future Pin calls.
func (s *Snapshot) Closing() bool {
	if s == nil {
		return true
	}
	return s.state.Load() < 0
}

// Released reports whether s has completed teardown and released all owned resources.
func (s *Snapshot) Released() bool {
	if s == nil {
		return true
	}
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Done returns a channel that closes once s has been retired, all active pins
// have been released, and teardown (including generation-lease release) has completed.
func (s *Snapshot) Done() <-chan struct{} {
	if s == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return s.done
}

// CleanupErr returns the joined teardown error after Done() is closed, or nil
// while teardown has not yet completed.
func (s *Snapshot) CleanupErr() error {
	if s == nil {
		return nil
	}
	select {
	case <-s.done:
		return s.cleanupErr
	default:
		return nil
	}
}

// Stats returns a point-in-time summary of s and its attached sub-indexes.
func (s *Snapshot) Stats() Stats {
	if !s.enter() {
		if s == nil {
			return Stats{Closing: true, Released: true}
		}
		return Stats{
			Generation: s.generation,
			Closing:    true,
			Released:   s.Released(),
		}
	}
	defer s.Release()

	raw := s.state.Load()
	pins := (raw &^ closingFlag) - 1 // exclude this method's temporary self-pin
	if pins < 0 {
		pins = 0
	}
	st := Stats{
		Generation: s.generation,
		ActivePins: pins,
		Closing:    raw < 0,
		Released:   false,
	}
	if s.engine.Dense != nil {
		st.HasDense = true
		st.DenseDocs = s.engine.Dense.Len()
	}
	if s.engine.Sparse != nil {
		st.HasSparse = true
		st.SparseDocs = s.engine.Sparse.Len()
	}
	if s.engine.Text != nil {
		st.HasText = true
		st.TextDocs = s.engine.Text.Docs()
	}
	if s.engine.ColBERT != nil {
		st.HasColBERT = true
		st.ColBERTDocs = s.engine.ColBERT.Len()
	}
	if s.rangeIdx != nil {
		st.HasRange = true
		st.RangeDocs = s.rangeIdx.Len()
	}
	if s.graph != nil {
		st.HasGraph = true
		st.GraphNodes = s.graph.NodeCount()
		st.GraphEdges = s.graph.EdgeCount()
	}
	return st
}

// Engine manages atomic publication and lock-free reader pinning of immutable
// corpus Snapshot generations.
type Engine struct {
	current       atomic.Pointer[Snapshot]
	closed        atomic.Bool
	liveSnapshots atomic.Int64
	lastGen       atomic.Uint64

	pubMu        sync.Mutex
	hasPublished bool
	publishedGen uint64
	leases       *storeio.GenerationLeases
	onReleaseErr func(generation uint64, err error)
	drained      chan struct{}
	drainOnce    sync.Once
}

// NewEngine creates an Engine optionally initialized with initial (which may be nil).
// If initial is non-nil and NewEngine succeeds, Engine assumes ownership of
// initial's lifecycle. If NewEngine returns an error, initial remains caller-owned.
func NewEngine(initial *Snapshot, opts EngineOptions) (*Engine, error) {
	var leases *storeio.GenerationLeases
	if opts.EnableGenerationLeases {
		if opts.MaxGenerationLeases < 0 || opts.MaxGenerationLeases == 1 {
			return nil, fmt.Errorf("%w: MaxGenerationLeases must be 0 (default) or >= 2, got %d",
				ErrInvalidConfig, opts.MaxGenerationLeases)
		}
		var err error
		leases, err = storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{
			MaxLeases: opts.MaxGenerationLeases,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}
	e := &Engine{
		leases:       leases,
		onReleaseErr: opts.OnReleaseError,
		drained:      make(chan struct{}),
	}
	if initial != nil {
		if err := e.Publish(initial); err != nil {
			if leases != nil {
				_ = leases.Close()
			}
			return nil, err
		}
	}
	return e, nil
}

// Acquire atomically loads and pins the current immutable Snapshot.
// Every successful Acquire must be paired with exactly one call to snap.Release().
//
// Acquire is lock-free and executes with 0 B/op, 0 allocs/op on the hot path.
func (e *Engine) Acquire() (*Snapshot, error) {
	if e == nil || e.closed.Load() {
		return nil, ErrClosed
	}
	for {
		if e.closed.Load() {
			return nil, ErrClosed
		}
		snap := e.current.Load()
		if snap == nil {
			if e.closed.Load() {
				return nil, ErrClosed
			}
			return nil, ErrNoSnapshot
		}
		switch snap.tryPin() {
		case pinOK:
			return snap, nil
		case pinSaturated:
			return nil, ErrPinLimitExceeded
		case pinClosed:
			// Raced with Publish or Close retiring snap; reload.
		}
	}
}

// Publish atomically swaps next in as the current Snapshot and retires the
// previous Snapshot. Active readers pinned to the previous generation continue
// reading unaffected until they call Release, at which point the previous
// generation's resources close automatically.
//
// Every subsequent Publish after the first must strictly advance next.Generation()
// past the currently published generation (otherwise ErrStaleGeneration is returned).
// When next carries a graph.Reader, its Generation() must equal next.Generation().
//
// Publish is atomic with respect to ownership: a non-nil error guarantees next
// was not published and remains caller-owned. Any error from tearing down the
// retired previous Snapshot is recorded on old.CleanupErr() and reported to
// EngineOptions.OnReleaseError rather than failing the already-committed swap.
func (e *Engine) Publish(next *Snapshot) error {
	if e == nil {
		return ErrClosed
	}
	if next == nil {
		return ErrInvalidSnapshot
	}

	e.pubMu.Lock()
	if e.closed.Load() {
		e.pubMu.Unlock()
		return ErrClosed
	}
	switch next.ownerState.Load() {
	case ownerEngine:
		e.pubMu.Unlock()
		return ErrSnapshotAlreadyOwned
	case ownerStandaloneClosing:
		e.pubMu.Unlock()
		return ErrSnapshotClosed
	}
	if next.state.Load() < 0 {
		e.pubMu.Unlock()
		return ErrSnapshotClosed
	}
	if e.hasPublished && next.generation <= e.publishedGen {
		curGen := e.publishedGen
		e.pubMu.Unlock()
		return fmt.Errorf("%w: next generation %d <= current %d",
			ErrStaleGeneration, next.generation, curGen)
	}
	if next.graph != nil && next.graph.Generation() != next.generation {
		e.pubMu.Unlock()
		return fmt.Errorf("%w: graph generation %d != snapshot generation %d",
			ErrInvalidSnapshot, next.graph.Generation(), next.generation)
	}

	// Acquire the generation lease BEFORE flipping next.ownerState so a lease
	// capacity error never exposes a spurious ErrManagedSnapshot to a concurrent Close.
	var lease storeio.GenerationLease
	if e.leases != nil {
		var err error
		lease, err = e.leases.Acquire(next.generation)
		if err != nil {
			e.pubMu.Unlock()
			if errors.Is(err, storeio.ErrLeaseCapacity) {
				return fmt.Errorf("%w: %w", ErrLeaseCapacity, err)
			}
			if errors.Is(err, storeio.ErrGenerationLeasesClosed) {
				return ErrClosed
			}
			return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}

	if !next.ownerState.CompareAndSwap(ownerStandalone, ownerEngine) {
		closed := next.ownerState.Load() == ownerStandaloneClosing
		lease.Release()
		e.pubMu.Unlock()
		if closed {
			return ErrSnapshotClosed
		}
		return ErrSnapshotAlreadyOwned
	}

	next.owner = e
	next.lease = lease
	e.liveSnapshots.Add(1)
	e.hasPublished = true
	e.publishedGen = next.generation
	e.lastGen.Store(next.generation)

	// Store next BEFORE retiring old so Acquire never observes a retired
	// pointer still installed in e.current. Release pubMu before retiring old
	// so cleanup I/O or callbacks never run under the publication lock.
	old := e.current.Swap(next)
	e.pubMu.Unlock()

	if old != nil {
		_ = old.retire()
	}
	return nil
}

// Generation returns the generation number of the currently published Snapshot,
// or (0, false) if no snapshot is published or the Engine is closed.
func (e *Engine) Generation() (uint64, bool) {
	if e == nil || e.closed.Load() {
		return 0, false
	}
	snap := e.current.Load()
	if snap == nil {
		return 0, false
	}
	return snap.generation, true
}

// LeaseStats reports bounded generation-lease tracking metrics for e.
func (e *Engine) LeaseStats() LeaseStats {
	if e == nil || e.leases == nil {
		return LeaseStats{}
	}
	st := e.leases.Stats(e.lastGen.Load())
	return LeaseStats{
		Enabled:           true,
		Capacity:          st.Capacity,
		Active:            st.Active,
		MinimumGeneration: st.MinimumGeneration,
	}
}

// Close prevents future Acquire and Publish calls and retires the current
// Snapshot. Active readers pinned to any generation finish cleanly and trigger
// deferred teardown upon their final Release. Close is idempotent.
func (e *Engine) Close() error {
	if e == nil {
		return nil
	}
	e.pubMu.Lock()
	if e.closed.Swap(true) {
		e.pubMu.Unlock()
		return nil
	}
	if e.leases != nil {
		e.leases.BeginClose()
	}
	old := e.current.Swap(nil)
	e.pubMu.Unlock()

	var err error
	if old != nil {
		err = old.retire()
	}
	e.tryFinishDrain()
	return err
}

// WaitDrained blocks until e has been closed and every retired Snapshot has
// finished releasing all resources (including closing its Done() channel),
// or until ctx is canceled.
func (e *Engine) WaitDrained(ctx context.Context) error {
	if e == nil {
		return nil
	}
	select {
	case <-e.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) onSnapshotCleaned() {
	if e.liveSnapshots.Add(-1) == 0 {
		e.tryFinishDrain()
	}
}

func (e *Engine) tryFinishDrain() {
	if e.closed.Load() && e.liveSnapshots.Load() == 0 {
		e.drainOnce.Do(func() {
			if e.leases != nil {
				_ = e.leases.Close()
			}
			close(e.drained)
		})
	}
}

// maybePtrCloser nil-checks concrete pointer p BEFORE boxing into io.Closer,
// preventing typed-nil interface traps on types that implement Close().
func maybePtrCloser[T any](p *T) io.Closer {
	if p == nil {
		return nil
	}
	c, _ := any(p).(io.Closer)
	return c
}

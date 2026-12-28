package durable

import (
	"errors"
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

const (
	// primaryConcurrentStripeCount keeps the lock directory bounded while
	// providing one hash domain as wide as a tablet's complete local-leaf ID
	// space. False collisions are harmless; unlike a tablet token, they do not
	// deliberately serialize all 4,096 leaves in one tablet.
	primaryConcurrentStripeCount = 4096
	// The scratch pool is a bounded admission queue, not a goroutine-local cache.
	// Thirty-two contexts cover the first qualification target without letting a
	// very large QueueSlots setting multiply retained JSON workspaces without
	// bound. Smaller queues retain their existing configured/default ceiling.
	primaryConcurrentContextLimit = 32
	primaryConcurrentCacheLine    = 64
	primaryConcurrentStripePad    = primaryConcurrentCacheLine - int(unsafe.Sizeof(sync.Mutex{}))
	primaryConcurrentPoolClosed   = uint64(1) << 63
	primaryConcurrentContextMask  = uint64(1)<<primaryConcurrentContextLimit - 1
)

// Hooks are package-private deterministic test seams. Production leaves them
// nil, so the hot path pays one predictable nil branch at each boundary.
var (
	errConcurrentPrimaryPressure = errors.New("vibedb: concurrent primary overlay pressure")

	concurrentPrimaryReplaceStagedHook   func(storeio.BucketID)
	concurrentPrimaryReplacePublishHook  func(storeio.BucketID, uint64)
	concurrentPrimaryStripeContendedHook func(storeio.BucketID)
	concurrentPrimaryExclusiveWaitHook   func(string)
	// concurrentPrimaryPutCanonicalizeHook brackets only the writer-private
	// canonicalization phase. Tests use it to prove an exclusive writer can
	// pass while that phase is in flight; production leaves it nil.
	concurrentPrimaryPutCanonicalizeHook func(done bool)
)

// primaryConcurrentStripe keeps adjacent bucket locks on different cache
// lines. sync.Mutex is eight bytes on the supported Go targets; deriving the
// remainder from unsafe.Sizeof keeps the declaration honest if that changes.
type primaryConcurrentStripe struct {
	mu sync.Mutex
	_  [primaryConcurrentStripePad]byte
}

func primaryConcurrentStripeIndex(bucket storeio.BucketID) uint32 {
	return primaryUnifiedOverlayBucketHash(bucket) &
		(primaryConcurrentStripeCount - 1)
}

// primaryConcurrentContext owns every mutable byte touched while one caller
// validates and canonicalizes a candidate replacement. The table's
// historical scratch remains exclusive-writer-owned for every fallback lane.
type primaryConcurrentContext struct {
	index      []vibejson.IndexEntry
	patchSpans []storeio.UnifiedTokenSpan
	canonical  []byte
	value      []byte
	workspace  storeio.CanonicalWorkspace
	publish    primaryConcurrentPublishRequest
	poolSlot   uint8
}

func (c *primaryConcurrentContext) canonicalize(
	src []byte, options document.IndexOptions,
) (
	canonical []byte,
	spanned storeio.CanonicalSpanIndex,
	eligible bool,
	err error,
) {
	if options == (document.IndexOptions{MaxDepth: options.MaxDepth}) {
		if out, canonicalIndex, ok := storeio.AppendFastCanonicalASCIISpans(
			c.canonical[:0], src, c.patchSpans[:0], options.MaxDepth,
		); ok {
			c.canonical = out
			return out, canonicalIndex, true, nil
		}
	}
	index, err := vibejson.BuildIndexOptions(
		src, c.index[:cap(c.index)], options,
	)
	if errors.Is(err, document.ErrIndexFull) {
		return nil, storeio.CanonicalSpanIndex{}, false, nil
	}
	if err != nil {
		return nil, storeio.CanonicalSpanIndex{}, false, err
	}
	c.index = index.Entries
	if canonicalIndex, ok := storeio.CanonicalSpanIndexOf(
		index, &c.workspace, c.patchSpans[:0],
	); ok {
		return src, canonicalIndex, true, nil
	}
	out, canonicalIndex, err := storeio.AppendCanonicalIndexedSpans(
		c.canonical[:0], index, &c.workspace, c.patchSpans[:0],
	)
	if errors.Is(err, document.ErrIndexFull) {
		return nil, storeio.CanonicalSpanIndex{}, false, nil
	}
	if err != nil {
		return nil, storeio.CanonicalSpanIndex{}, false, err
	}
	if cap(out) > cap(c.canonical) {
		// The 2x source admission bound should make this unreachable. Do not
		// retain an unexpectedly grown buffer if the canonical encoder evolves.
		return nil, storeio.CanonicalSpanIndex{}, false, nil
	}
	c.canonical = out
	return out, canonicalIndex, true, nil
}

// primaryConcurrentContextPool is fixed at table construction. Every
// context receives its maximum admitted tape, span, canonical, and workspace
// capacity up front and is then reused; unlike sync.Pool, GC cannot silently
// discard and recreate it.
type primaryConcurrentContextPool struct {
	contexts []primaryConcurrentContext
	// contextOnce defers the sizeable per-caller JSON/canonical workspaces
	// until an eligible mutation first claims the lane. initialized publishes
	// those immutable slice/channel headers to lock-free Stats readers.
	contextOnce  sync.Once
	initialized  atomic.Bool
	indexEntries int
	// free contains one bit per context. The ordinary path claims a bit with a
	// bounded CAS attempt and never enters a channel or mutex. A caller that
	// observes exhaustion joins wait below; later fast callers also join that
	// lane so an already-blocked caller cannot be starved by barging.
	// free packs the context bits with one sticky close bit. Close invalidates
	// every in-flight CAS expected word, so acquisition needs no separate
	// pre/post close loads around its one claim CAS.
	free     atomic.Uint64
	allFree  uint64
	waiters  atomic.Uint32
	waitMu   sync.Mutex
	wait     sync.Cond
	rawLimit int
}

func newPrimaryConcurrentContextPool(
	options normalizedFileStoreOptions,
) *primaryConcurrentContextPool {
	if options.OpaqueValues ||
		options.Durability != DurabilityBufferedVisible ||
		options.RecoveryJournal ||
		options.Table.Schema != nil ||
		len(options.indexes) != 0 ||
		options.primaryUnifiedOverlayBytes == 0 {
		return nil
	}
	count := min(
		fileVisibilitySlots(options.QueueSlots),
		primaryConcurrentContextLimit,
	)
	// Each context retains buffers for one row of this size. A longer or an
	// exceptionally token-dense row takes the exclusive path.
	rawLimit := min(options.InlineValueBytes, ordinaryValueBytes)
	indexEntries := rawLimit + 2
	pool := &primaryConcurrentContextPool{
		contexts: make([]primaryConcurrentContext, count),
		rawLimit: rawLimit, indexEntries: indexEntries,
	}
	pool.wait.L = &pool.waitMu
	free := primaryConcurrentContextMask
	if count < primaryConcurrentContextLimit {
		free = uint64(1)<<uint(count) - 1
	}
	pool.free.Store(free)
	pool.allFree = free
	for i := range pool.contexts {
		pool.contexts[i].poolSlot = uint8(i)
	}
	return pool
}

func (p *primaryConcurrentContextPool) ensureContexts() bool {
	if p == nil {
		return false
	}
	p.contextOnce.Do(func() {
		if p.free.Load()&primaryConcurrentPoolClosed != 0 {
			return
		}
		for i := range p.contexts {
			context := &p.contexts[i]
			context.index = make(
				[]vibejson.IndexEntry, 0, p.indexEntries,
			)
			context.patchSpans = make(
				[]storeio.UnifiedTokenSpan, 0, 2*p.indexEntries,
			)
			context.canonical = make([]byte, 0, 2*p.rawLimit)
			context.value = make([]byte, 0, p.rawLimit)
			context.workspace = storeio.NewCanonicalWorkspace(
				p.indexEntries, p.rawLimit,
			)
			context.publish.signal = make(
				chan primaryConcurrentPublishSignal, 1,
			)
		}
		p.initialized.Store(true)
	})
	return p.initialized.Load()
}

func (p *primaryConcurrentContextPool) capacityBytes() uint64 {
	if p == nil {
		return 0
	}
	bytes := uint64(cap(p.contexts)) *
		uint64(unsafe.Sizeof(primaryConcurrentContext{}))
	if !p.initialized.Load() {
		return bytes
	}
	for i := range p.contexts {
		context := &p.contexts[i]
		bytes += uint64(cap(context.index)) *
			uint64(unsafe.Sizeof(vibejson.IndexEntry{}))
		bytes += uint64(cap(context.patchSpans)) *
			uint64(unsafe.Sizeof(storeio.UnifiedTokenSpan{}))
		bytes += uint64(cap(context.canonical))
		bytes += uint64(cap(context.value))
		bytes += context.workspace.CapacityBytes()
	}
	return bytes
}

func (p *primaryConcurrentContextPool) acquire() *primaryConcurrentContext {
	if !p.ensureContexts() {
		return nil
	}
	// At most one claim can win per context. Retrying once per fixed slot absorbs
	// every claimant already in flight without an unbounded CAS spin; genuine
	// exhaustion or a sustained collision then enters the sleeping lane.
	for attempt := 0; attempt < primaryConcurrentContextLimit &&
		p.waiters.Load() == 0; attempt++ {
		available := p.free.Load()
		if available&primaryConcurrentPoolClosed != 0 {
			return nil
		}
		if available&p.allFree == 0 {
			break
		}
		slot := uint32(bits.TrailingZeros64(available))
		bit := uint64(1) << slot
		if p.free.CompareAndSwap(available, available&^bit) {
			return &p.contexts[slot]
		}
	}

	p.waitMu.Lock()
	p.waiters.Add(1)
	for {
		available := p.free.Load()
		if available&primaryConcurrentPoolClosed != 0 {
			p.waiters.Add(^uint32(0))
			p.waitMu.Unlock()
			return nil
		}
		if available&p.allFree != 0 {
			slot := uint32(bits.TrailingZeros64(available))
			bit := uint64(1) << slot
			if p.free.CompareAndSwap(available, available&^bit) {
				p.waiters.Add(^uint32(0))
				p.waitMu.Unlock()
				return &p.contexts[slot]
			}
			// A fast claimant that passed the waiter check before we published
			// it made progress. Re-read the predicate under waitMu; once those
			// bounded in-flight claims finish, fast callers must join this lane.
			continue
		}
		p.wait.Wait()
	}
}

// close rejects future claims and wakes every exhausted-pool waiter. Existing
// holders drain naturally; waitDrained is called without writer held before
// any table-owned resources are released.
func (p *primaryConcurrentContextPool) close() {
	if p == nil {
		return
	}
	if old := p.free.Or(primaryConcurrentPoolClosed); old&primaryConcurrentPoolClosed != 0 {
		return
	}
	p.waitMu.Lock()
	p.wait.Broadcast()
	p.waitMu.Unlock()
}

func (p *primaryConcurrentContextPool) waitDrained() {
	if p == nil {
		return
	}
	p.waitMu.Lock()
	for p.free.Load()&p.allFree != p.allFree {
		p.wait.Wait()
	}
	p.waitMu.Unlock()
}

func (p *primaryConcurrentContextPool) release(context *primaryConcurrentContext) {
	if p == nil || context == nil {
		return
	}
	slot := uint32(context.poolSlot)
	if slot >= uint32(len(p.contexts)) || &p.contexts[slot] != context {
		panic("vibedb: foreign concurrent primary context release")
	}
	bit := uint64(1) << slot
	if old := p.free.Or(bit); old&bit != 0 {
		panic("vibedb: duplicate concurrent primary context release")
	}
	if p.waiters.Load() != 0 ||
		p.free.Load()&primaryConcurrentPoolClosed != 0 {
		// Locking around Signal/Broadcast closes the check/sleep race: a waiter
		// either observes the returned bit while holding waitMu or is already
		// queued. Signal wakes exactly one waiter for the single returned slot;
		// Broadcast is reserved for close().
		p.waitMu.Lock()
		if p.free.Load()&primaryConcurrentPoolClosed != 0 {
			p.wait.Broadcast()
		} else {
			p.wait.Signal()
		}
		p.waitMu.Unlock()
	}
}

type primaryConcurrentPublishSignal struct {
	leader  bool
	handled bool
	err     error
}

type primaryConcurrentPublishRequest struct {
	key               []byte
	canonical         []byte
	route             storeio.ResidentPrimaryRoute
	scalarPatch       storeio.CommonPrimaryUnifiedScalarPatch
	rawDelta          int
	countDelta        int
	kind              uint8
	stableSlot        uint8
	fixedExtent       bool
	fillsEmpty        bool
	previousWide      bool
	previousWideKnown bool
	signal            chan primaryConcurrentPublishSignal
}

// primaryConcurrentPublisher is a bounded flat-combining handoff. Every
// request already owns one of the fixed contexts, so at most that many request
// pointers can exist and this fixed queue cannot overflow. Exactly one caller
// is the leader; it drains the requests that reached publication together and
// hands leadership to one later arrival rather than staying trapped in a
// sustained producer stream.
type primaryConcurrentPublisher struct {
	mu    sync.Mutex
	queue [primaryConcurrentContextLimit]*primaryConcurrentPublishRequest
	// batch is owned by the sole running publisher. Retaining it here keeps the
	// flat-combiner drain allocation-free even when every call forms a group of
	// one; arrivals use queue while publication is in progress.
	batch   [primaryConcurrentContextLimit]*primaryConcurrentPublishRequest
	count   int
	running bool
}

func (p *primaryConcurrentPublisher) submit(
	collection *Table,
	request *primaryConcurrentPublishRequest,
) (bool, error) {
	p.mu.Lock()
	if !p.running && p.count == 0 {
		p.running = true
		p.mu.Unlock()

		var result primaryConcurrentPublishSignal
		collection.publishSingleConcurrentPrimaryMutation(request, &result)

		p.mu.Lock()
		var next *primaryConcurrentPublishRequest
		if p.count == 0 {
			p.running = false
		} else {
			next = p.queue[0]
		}
		p.mu.Unlock()
		if next != nil {
			next.signal <- primaryConcurrentPublishSignal{leader: true}
		}
		return result.handled, result.err
	}
	if p.count == len(p.queue) {
		p.mu.Unlock()
		return false, nil
	}
	p.queue[p.count] = request
	p.count++
	leader := !p.running
	if leader {
		p.running = true
	}
	p.mu.Unlock()

	if leader {
		p.runOne(collection)
	}
	for {
		signal := <-request.signal
		if signal.leader {
			p.runOne(collection)
			continue
		}
		return signal.handled, signal.err
	}
}

func (c *Table) publishSingleConcurrentPrimaryMutation(
	request *primaryConcurrentPublishRequest,
	result *primaryConcurrentPublishSignal,
) {
	single := [1]*primaryConcurrentPublishRequest{request}
	res := [1]primaryConcurrentPublishSignal{}
	c.publishConcurrentPrimaryMutationsInto(single[:], res[:])
	*result = res[0]
}

func (p *primaryConcurrentPublisher) runOne(collection *Table) {
	p.mu.Lock()
	count := p.count
	copy(p.batch[:count], p.queue[:count])
	clear(p.queue[:count])
	p.count = 0
	p.mu.Unlock()

	collection.publishConcurrentPrimaryMutations(p.batch[:count])
	clear(p.batch[:count])

	p.mu.Lock()
	var next *primaryConcurrentPublishRequest
	if p.count == 0 {
		p.running = false
	} else {
		next = p.queue[0]
	}
	p.mu.Unlock()
	if next != nil {
		next.signal <- primaryConcurrentPublishSignal{leader: true}
	}
}

func (c *Table) publishConcurrentPrimaryMutations(
	requests []*primaryConcurrentPublishRequest,
) {
	if len(requests) == 0 {
		return
	}
	var results [primaryConcurrentContextLimit]primaryConcurrentPublishSignal
	c.publishConcurrentPrimaryMutationsInto(requests, results[:len(requests)])
	for index, request := range requests {
		request.signal <- results[index]
	}
}

func (c *Table) publishConcurrentPrimaryMutationsInto(
	requests []*primaryConcurrentPublishRequest,
	results []primaryConcurrentPublishSignal,
) {
	latestView, logicalOK := c.writerLogicalView()
	latest := latestView.state
	router := c.primaryRouter.Load()
	if !logicalOK || latest == nil || router == nil ||
		router.Generation() != latestView.generation {
		for index := range requests {
			results[index].err = storeio.ErrSegmentedTabletRouterCorrupt
		}
		return
	}

	published := 0
	c.primaryUnifiedSeen = true
	journalCovered := c.journalDeltaGeneration.Load()
	reuseCandidate := false
	if journalCovered != 0 {
		for _, request := range requests {
			if request.kind == primaryUnifiedOverlayPut &&
				request.countDelta == 0 && request.rawDelta == 0 &&
				c.overlay().canReuseSameSizeArena(
					request.route.Bucket, request.route.Hash,
					request.key, request.canonical, request.stableSlot,
					journalCovered,
				) {
				reuseCandidate = true
				break
			}
		}
	}
	// Overwriting a journal-covered arena value is safe only after excluding
	// every reader of the older visible generation. Snapshot leases are frozen
	// by snapshotGate and new direct epochs are diverted by the fence. Keep both
	// through state publication so no reader can observe the overwritten old
	// bytes under the old generation.
	reuseFence := false
	if reuseCandidate {
		c.snapshotGate.Lock()
		c.beginReaderFence()
		if !c.anyActiveReaders() {
			reuseFence = true
		} else {
			c.endReaderFence()
			c.snapshotGate.Unlock()
		}
	}
	// The signed delta remains relative to the unchanged physical state across
	// every allocation-free publication in this fold window.
	documentDelta := latestView.delta
	replacements := uint64(0)
	// While a buffered window is pending, its fold also renders every overlay
	// bucket. The publisher holds writer shared and is the only goroutine that
	// runs this check, so the writer-owned window is stable here.
	foldFits := c.primaryOverlayFoldFitsLocked(len(requests))
	for index, request := range requests {
		if !foldFits {
			for pending := index; pending < len(requests); pending++ {
				results[pending].err = errConcurrentPrimaryPressure
			}
			break
		}
		// A group can begin below the on-disk generation ceiling but reach it
		// before every member is assigned. Stop at the largest representable
		// prefix and let the untouched suffix take the established path, which
		// owns the table's normal generation-exhaustion result.
		if latestView.generation+uint64(published) >=
			fileLogicalCutGenerationMask {
			break
		}
		generation := latestView.generation + uint64(published) + 1
		nextDocumentDelta := documentDelta + request.countDelta
		if nextDocumentDelta < fileLogicalCutMinDelta ||
			nextDocumentDelta > fileLogicalCutMaxDelta {
			// The packed count is an exact signed value, never a saturating one.
			// Leave this request and its suffix untouched; the caller enters the
			// exclusive path, folds this cut, and retries against delta zero.
			break
		}
		if _, valid := fileLogicalDocumentCount(
			latest.root.DocumentCount, nextDocumentDelta,
		); !valid {
			for invalid := index; invalid < len(requests); invalid++ {
				results[invalid].err = storeio.ErrInvalidWrite
			}
			break
		}
		if concurrentPrimaryReplacePublishHook != nil {
			concurrentPrimaryReplacePublishHook(
				request.route.Bucket, generation,
			)
		}
		var prepared primaryUnifiedOverlayPrepared
		reused := false
		leafBytes := c.overlay().maxLeafBytes
		if request.fixedExtent {
			leafBytes = request.route.Ref.Length
		}
		if reuseFence && request.kind == primaryUnifiedOverlayPut &&
			request.countDelta == 0 && request.rawDelta == 0 {
			prepared, reused =
				c.overlay().prepareSameSizeArenaReuse(
					request.route.Bucket, request.route.Hash, generation,
					request.key, request.canonical, request.stableSlot,
					journalCovered, leafBytes, request.scalarPatch,
				)
		}
		var err error
		if !reused {
			prepared, err = c.overlay().prepareWithLeafReservationKnownWide(
				request.route.Bucket, request.route.Hash, generation,
				request.key, request.canonical, request.rawDelta,
				request.countDelta, request.kind, request.stableSlot,
				request.route.Ref.Length, !request.fixedExtent,
				request.scalarPatch,
				request.previousWideKnown, request.previousWide,
			)
		}
		if err != nil {
			// Record/arena pressure is global. Nothing later in this drained
			// group can create capacity, so leave this request and the suffix for
			// one coordinated exclusive fold/retry path. Invariant and validation
			// errors are not capacity signals: preserve them so callers fail closed
			// instead of performing an unrelated fold and hiding the original cause.
			publishErr := err
			if errors.Is(err, storeio.ErrPageCachePinned) {
				publishErr = errConcurrentPrimaryPressure
			}
			for pending := index; pending < len(requests); pending++ {
				results[pending].err = publishErr
			}
			break
		}
		// Link the fully initialized future-generation record before publishing
		// the group's final state. Existing readers carry an older generation and
		// filter it; no new reader can select the future generation yet.
		c.logRowChange(request.kind == primaryUnifiedOverlayDelete, generation, request.key, request.canonical)
		c.overlay().publish(prepared)
		results[index].handled = true
		documentDelta = nextDocumentDelta
		if request.kind == primaryUnifiedOverlayPut &&
			request.countDelta == 0 {
			replacements++
		}
		published++
	}
	if published != 0 {
		finalGeneration := latestView.generation + uint64(published)
		finalCut, ok := packFileLogicalCut(finalGeneration, documentDelta)
		if !ok {
			panic("vibedb: invalid prepared packed logical cut")
		}
		// The group is one visibility cut. Overlay records retain consecutive
		// generations for journal-delta replay. The router is initialized first;
		// the single packed Store below is the commit point. Append-only records do
		// not need the snapshot gate: an old-cut point reader sees the router ahead
		// and retries, while current scans filter immutable chains by their pinned
		// generation. Destructive arena reuse still holds its reader fence.
		router.AdvanceGeneration(finalGeneration)
		for _, request := range requests[:published] {
			if request.fillsEmpty && router.ClearEmpty(request.route) {
				c.removePrimaryEmptyLeaf()
			}
		}
		c.pageValidator.advanceGeneration(finalGeneration)
		c.writerCut.Store(finalCut)
		c.logicalCut.Store(finalCut)
		if reuseFence {
			c.endReaderFence()
			c.snapshotGate.Unlock()
			reuseFence = false
		}
		if replacements != 0 {
			c.concurrentPrimaryReplaces.Add(replacements)
		}
		groupSize := uint64(published)
		c.concurrentPrimaryPublishGroups.Add(1)
		c.concurrentPrimaryPublishGroupSize.observe(groupSize)
		for largest := c.concurrentPrimaryLargestPublishGroup.Load(); groupSize > largest &&
			!c.concurrentPrimaryLargestPublishGroup.CompareAndSwap(largest, groupSize); largest = c.concurrentPrimaryLargestPublishGroup.Load() {
		}
	}
	if reuseFence {
		c.endReaderFence()
		c.snapshotGate.Unlock()
	}
}

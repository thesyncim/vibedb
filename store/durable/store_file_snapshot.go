package durable

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

// Snapshot pins one immutable reader-visible rooted generation after any
// bounded foreground fold needed to seal it. Close must be called; copy-out
// methods remain valid independently of page eviction.
//
// A snapshot is cheap to take and expensive to keep. Holding one open blocks
// reuse of every extent the writer retires after it was taken, so a snapshot
// held across a sustained write loop fills Options.MaxRetiredExtents — roughly
// twenty thousand replacements at the default bound and geometry — and writes
// then fail with ErrRetiredExtentCapacity until it is closed. Prefer one
// snapshot per query over one per request handler or per connection. See
// Options.MaxRetiredExtents for the arithmetic and the recovery behaviour.
type Snapshot struct {
	collection *Table
	state      *fileStoreState
	// primaryRouter is the router pointer captured with state. Its physical
	// leaf handles may advance after this snapshot is published, but its fences
	// and bucket identities are immutable. Mask scans use only those immutable
	// coordinates to route through this snapshot's rooted primary graph.
	primaryRouter *storeio.ResidentPrimaryRouter
	// indexes and indexNameIDs pin the immutable logical/physical catalog
	// published with epoch. Online CREATE INDEX replaces both under
	// snapshotGate, so an older snapshot keeps resolving names against the
	// same physical catalog generation as its postings.
	indexes          []*store.ExactIndex
	indexNameIDs     *bytemap.Table[uint32]
	indexDefinitions []store.IndexDefinition
	// epoch is the index epoch captured at Snapshot creation under
	// snapshotGate: one pointer pins the fold base and the overlay chains for
	// this reader's whole lifetime, and the snapshot's generation filters the
	// records — records linked later carry strictly newer generations, so
	// this view resolves exactly its generation's postings even as the writer
	// keeps appending.
	epoch *primaryExactEpoch
	lease storeio.GenerationLease
	// live is set when the snapshot reads rows that still wait in memory over
	// an older root; see SnapshotLiveInto. state then points into it.
	live      *liveSnapshotCut
	once      sync.Once
	tinClosed atomic.Bool
	// tinPin holds the one full-text build this snapshot exposed, from its
	// first resolution until Close; tinClosed refuses a pin after Close.
	tinPin       atomic.Pointer[tinSnapshotPin]
	exclusiveTin *tinReadScratch
	// overflowScanValue reassembles each out-of-line value a range or mask scan
	// encounters into one reused buffer. A Snapshot is single-consumer, so the
	// buffer needs no synchronization; keeping it on the Snapshot rather than a
	// captured local keeps the scan callbacks free of a boxed-capture allocation.
	overflowScanValue []byte
	// scanSpliceScratch is the ordered full-scan cursor's document-reconstruction
	// buffer, retained here across scans. The cursor is a fresh stack local per
	// rangePrimaryGraph call and would otherwise grow a splice buffer from nil on
	// the first template/compact row of every scan — one allocation per scan,
	// which a snapshot reused across executions (a warm join's inner side) repeats
	// forever. The mask scan already threads its reconstruction buffer through
	// caller-owned scratch; this gives the full scan the same retention.
	scanSpliceScratch []byte
	// scanAccumulate, when set for one scan, receives inline rows appended
	// to its tail instead of the splice scratch.
	scanAccumulate *[]byte
	// rangeLowerScratch holds the immediate lexical successor of an exclusive
	// lower bound. Retaining it avoids a wrapper callback and boxed captures
	// while preserving allocation-free warmed bounded scans.
	rangeLowerScratch []byte
	// maskGroups retains the bucket-to-floor routing plan for exact-index mask
	// scans. Reuse keeps warmed sparse probes allocation-free while sorting by
	// lexical floor preserves the same callback order as RangeRaw even after a
	// structural split assigns a non-contiguous bucket identity.
	maskGroups []primarySnapshotMaskGroup
	// maskWaiting lists the rows of one leaf that wait in the overlay while
	// they join its projected columns.
	maskWaiting []storeio.MaskWaitingRow
}

// IndexWorkspace is the expert, low-level scratch for callers that invoke a
// Snapshot's AppendIndex*Into methods directly. Normal query execution uses
// [IndexSession], which owns this workspace privately and exposes only detached
// metrics. IndexWorkspace retains the transient routing entries, copied
// certificates, ordered probe decisions, and document bytes and tape used by
// one durable exact-index probe. Its zero value is ready to use. The
// certificate arena exists because a leaf representative borrows an evictable
// page frame: the traversal copies it out rather than letting a slice escape
// its lease. Reusing one workspace with AppendIndexMasksInto makes a warmed
// probe allocation-free when caller dst and the observed candidate and
// document high-water marks fit retained capacity.
//
// A workspace is single-consumer and must not be used concurrently. Release
// drops retained storage when a rare broad probe should not pin its high-water
// capacity.
type IndexWorkspace struct {
	// estimating makes a prefix probe that covers many terms put their number
	// in terms instead of returning masks.
	estimating bool
	terms      int
	estimate   []store.Mask

	lastProbe IndexProbeStats
	// overlayTiles and baseTiles are the mid-window probe's merge scratch:
	// the needle term's overlay contributions (newest record ≤ G per tile)
	// and its decoded base postings, merged as two sorted arrays. Retained
	// here so a warmed merged probe is allocation-free; the overlay side is
	// one term's churn in a fold window and the base side is one term's
	// postings, so the high-water marks stay small.
	overlayTiles []primaryExactProbeTile
	baseTiles    []primaryExactProbeTile
	// needle is the canonicalized probe term's scratch, retained so a warmed
	// probe neither heap-allocates nor re-zeroes a maximum-size stack array.
	needle []byte
	// Range probes union many exact term postings without exposing intermediate
	// masks to query. Three alternating buffers keep every merge ordered and
	// allocation-free after the observed tile high-water mark; endpoint terms
	// retain their canonical ordered-key bytes independently.
	rangeProbe []store.Mask
	rangeAcc   []store.Mask
	rangeMerge []store.Mask
	rangeLower []byte
	rangeUpper []byte
	rangeLast  []byte
}

// primaryExactProbeTile is one resolved overlay contribution for a probe:
// the tile and its absolute record bits at the snapshot's generation.
type primaryExactProbeTile struct {
	tileID uint32
	bits   uint64
}

// IndexProbeStats reports the physical work of the most recent exact or
// candidate-only probe performed with an IndexWorkspace. CandidateRows is
// the number of stable-slot bits read from posting pages. CertificateRows were
// decided from a collision-free scalar or compound-tuple representative
// without opening the documents; DocumentRecheckRows required exact
// comparison against stored JSON. PostingPages counts the index-directory
// leaf pages the probe admitted, which is its physical read work now that the
// masks live in those leaves. MatchedRows is populated only by an exact
// probe.
type IndexProbeStats struct {
	CandidateRows       uint64
	CertificateRows     uint64
	DocumentRecheckRows uint64
	MatchedRows         uint64
	CandidateChunks     int
	PostingPages        int
}

// LastProbeStats returns value-only counters for the most recent probe.
func (w *IndexWorkspace) LastProbeStats() IndexProbeStats {
	if w == nil {
		return IndexProbeStats{}
	}
	return w.lastProbe
}

// Release drops all storage retained by the workspace.
func (w *IndexWorkspace) Release() {
	if w == nil {
		return
	}
	w.lastProbe = IndexProbeStats{}
	w.overlayTiles = nil
	w.baseTiles = nil
	w.needle = nil
	w.rangeProbe = nil
	w.rangeAcc = nil
	w.rangeMerge = nil
	w.rangeLower = nil
	w.rangeUpper = nil
	w.rangeLast = nil
}

// Snapshot acquires an explicit generation lease.
// ErrSnapshotLagExceeded reports that the oldest active snapshot lags behind
// the current published generation by more than Options.MaxSnapshotGenerationLag.
var ErrSnapshotLagExceeded = errors.New("vibedb: oldest active snapshot exceeds MaxSnapshotGenerationLag")

// SnapshotLagExceeded reports whether an active snapshot currently exceeds
// Options.MaxSnapshotGenerationLag. Returns false when the guardrail is unset.
func (c *Table) SnapshotLagExceeded() bool {
	if c == nil || c.options.MaxSnapshotGenerationLag == 0 {
		return false
	}
	generation := c.Generation()
	if generation == 0 {
		return false
	}
	leases := c.leases.Stats(generation)
	if leases.Active == 0 || generation <= leases.MinimumGeneration {
		return false
	}
	return generation-leases.MinimumGeneration > c.options.MaxSnapshotGenerationLag
}

func (c *Table) Snapshot() (*Snapshot, error) {
	snapshot := new(Snapshot)
	if err := c.SnapshotInto(snapshot); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// SnapshotIntoExclusive lends the first full-text handle from reusable storage.
// The caller must finish every search and discard all TinBuild pointers before
// Close or rebind. Use SnapshotInto when handles can escape or race with Close.
func (c *Table) SnapshotIntoExclusive(dst *Snapshot) error {
	if dst == nil {
		return c.SnapshotInto(nil)
	}
	scratch := dst.exclusiveTin
	if err := c.SnapshotInto(dst); err != nil {
		return err
	}
	if scratch == nil && len(dst.indexDefinitions) > 0 && dst.indexDefinitions[len(dst.indexDefinitions)-1].Kind == store.IndexTin {
		scratch = new(tinReadScratch)
	}
	dst.exclusiveTin = scratch
	return nil
}

// SnapshotInto is Snapshot using caller-owned reusable snapshot storage. It
// closes any generation currently bound to dst before acquiring the next one,
// while retaining dst's scan reconstruction and routing buffers. A warmed
// take/query/close loop therefore allocates no snapshot object and regrows no
// per-snapshot scratch. dst is single-consumer and must not be copied.
func (c *Table) SnapshotInto(dst *Snapshot) error {
	if dst == nil {
		return fmt.Errorf("vibedb: SnapshotInto requires non-nil destination")
	}
	if err := dst.Close(); err != nil {
		return err
	}
	dst.exclusiveTin = nil
	// Rebinding has move-like ownership semantics: the old generation is no
	// longer retained even when the source table cannot provide a new
	// generation. Check the source only after releasing dst's prior lease.
	if c == nil {
		return ErrClosed
	}
	if c.SnapshotLagExceeded() {
		return ErrSnapshotLagExceeded
	}
	// Close's sync.Once is per binding. Reset it only after the prior binding is
	// completely released and before this single consumer publishes a new one.
	dst.once = sync.Once{}
	// The prior binding's full-text pin was released by the Close above;
	// handles it gave out stay refused, and this binding pins afresh.
	dst.tinClosed.Store(false)
	if handled, err := c.trySnapshotIntoRCU(dst); handled {
		return err
	}
	// Any deferred canonical lane's primary router may be newer than its
	// sealed parent graph — buffered and journal-backed synchronous alike.
	// A snapshot's point reads and ordered scans must agree, so the pending
	// parents are materialized and the state captured under one writer hold:
	// releasing the lock between the two hands a concurrent publication a
	// window to advance the router past the root the snapshot walks — and
	// that stray volatile publication handed the snapshot a root whose
	// DocumentCount counted a row its still-unsealed rooted graph did not, so
	// a scan came up one row short of Len. This stages the cut but does not
	// make it durable; Flush/Close keep that boundary.
	if c.deferredCanonicalLane() && c.primaryRouter.Load() != nil {
		if concurrentPrimaryExclusiveWaitHook != nil {
			concurrentPrimaryExclusiveWaitHook("snapshot")
		}
		c.writer.Lock()
		if c.closed {
			c.writer.Unlock()
			return ErrClosed
		}
		if len(c.primaryPendingParents) != 0 ||
			c.overlay().hasPending() {
			if err := c.materializePrimaryParentsLocked(primaryMaterializationSnapshot); err != nil {
				c.writer.Unlock()
				return err
			}
		}
		err := c.pinSnapshotIntoLocked(dst)
		c.writer.Unlock()
		return err
	}
	return c.pinSnapshotInto(dst)
}

// pinSnapshot captures the reader state and acquires its lease under the
// snapshot gate alone; deferred canonical lanes use pinSnapshotLocked under
// the writer instead. Snapshots hold a long-lived generation lease, not an
// epoch slot, so the reader-fence protocol does not enter here.
func (c *Table) pinSnapshot() (*Snapshot, error) {
	snapshot := new(Snapshot)
	if err := c.pinSnapshotInto(snapshot); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// snapshotIndexDefinitions borrows the immutable catalog under snapshotGate.
func (c *Table) snapshotIndexDefinitions() []store.IndexDefinition {
	return c.options.snapshotDefinitions
}

func (c *Table) pinSnapshotInto(snapshot *Snapshot) error {
	c.snapshotGate.RLock()
	// Bind the entire cut before opening the gate, exactly as for one
	// member of a multi-table snapshot. The generation lease protects it
	// from this point until Close detaches the last borrowed reference.
	err := c.snapshotGateHeldFreshInto(snapshot)
	c.snapshotGate.RUnlock()
	return err
}

// pinSnapshotLocked is pinSnapshot for callers already holding the writer
// lock, which no gate writer can be inside.
func (c *Table) pinSnapshotLocked() (*Snapshot, error) {
	return c.pinSnapshot()
}

func (c *Table) pinSnapshotIntoLocked(snapshot *Snapshot) error {
	return c.pinSnapshotInto(snapshot)
}

// Close releases the snapshot generation. It is idempotent.
func (s *Snapshot) Close() error {
	if s == nil {
		return nil
	}
	s.once.Do(func() {
		s.releaseTinPin()
		if x := s.exclusiveTin; x != nil {
			x.handle = TinBuild{}
			x.pin.build = nil
		}
		s.collection = nil
		s.state = nil
		live := s.live
		s.live = nil
		s.epoch = nil
		s.primaryRouter = nil
		s.indexes = nil
		s.indexNameIDs = nil
		s.indexDefinitions = nil
		clear(s.maskGroups)
		s.maskGroups = s.maskGroups[:0]
		clear(s.maskWaiting[:cap(s.maskWaiting)])
		s.maskWaiting = s.maskWaiting[:0]
		s.lease.Release()
		if live != nil {
			live.release()
		}
	})
	return nil
}

// Len returns the number of keys visible to the snapshot.
func (s *Snapshot) Len() uint64 {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.root.DocumentCount
}

// Generation returns the pinned physical publication generation.
func (s *Snapshot) Generation() uint64 {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.root.Generation
}

// AppendRaw appends key's canonical JSON document or exact opaque value into
// dst. It never returns a borrowed page slice. key is borrowed for the call
// only; it is not retained.
func (s *Snapshot) AppendRaw(dst []byte, key []byte) ([]byte, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	return s.appendRaw(dst, key)
}

func (s *Snapshot) appendRaw(dst, key []byte) ([]byte, bool, error) {
	if s.live != nil {
		return s.appendLive(dst, key)
	}
	return s.collection.appendRawAtState(dst, key, s.state)
}

// AppendDocument is AppendRaw for readers of JSON: a binary row is appended in
// its JSON form. It does not allocate once dst is large enough.
func (s *Snapshot) AppendDocument(dst []byte, key []byte) ([]byte, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	out, found, err := s.appendRaw(dst, key)
	return s.collection.decodeAppended(out, len(dst), found, err)
}

// ContainsKey reports whether key exists in this pinned snapshot without
// copying or resolving its document payload. It follows the same validated
// primary route as AppendRaw and is allocation-free on warmed cache paths.
func (s *Snapshot) ContainsKey(key []byte) (bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return false, ErrClosed
	}
	if s.live != nil {
		return s.containsLive(key)
	}
	return s.collection.containsPrimaryGraph(s.state, key)
}

func (c *Table) appendRawAtState(
	dst []byte, key []byte, state *fileStoreState,
) ([]byte, bool, error) {
	return c.resolvePrimaryGraph(dst, state, key)
}

// PrefetchKeys resolves keys through the pinned directories and submits their
// document extents to the bounded asynchronous read queue in physical order.
// It returns the number submitted; missing keys are ignored and queue pressure
// is visible through Stats.PrefetchDropped.
func (s *Snapshot) PrefetchKeys(keys [][]byte) (int, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return 0, ErrClosed
	}
	var refs [64]storeio.PageRef
	count := 0
	queued := 0
	flush := func() error {
		if count == 0 {
			return nil
		}
		batch := refs[:count]
		slices.SortFunc(batch, func(a, b storeio.PageRef) int {
			if a.Offset < b.Offset {
				return -1
			}
			if a.Offset > b.Offset {
				return 1
			}
			return 0
		})
		unique := batch[:0]
		for _, ref := range batch {
			if len(unique) == 0 || unique[len(unique)-1].Offset != ref.Offset {
				unique = append(unique, ref)
			}
		}
		n, err := s.collection.cache.Prefetch(unique)
		queued += n
		count = 0
		return err
	}
	// Prefetch is a pure read-ahead accelerator, so a snapshot whose ordered
	// graph predates the resident router queues nothing rather than page-walking
	// the rooted oracle. Correctness never depends on a prefetch.
	router := s.collection.primaryRouter.Load()
	if router == nil || router.Generation() != s.state.root.Generation {
		return 0, nil
	}
	for _, key := range keys {
		route, ok := router.Route(key)
		if !ok || route.Ref == (storeio.PageRef{}) || route.Ref.Generation > s.state.root.Generation {
			continue
		}
		refs[count] = route.Ref
		count++
		if count == len(refs) {
			if flushErr := flush(); flushErr != nil {
				return queued, flushErr
			}
		}
	}
	return queued, flush()
}

// Analyze scans this pinned durable snapshot with bounded statistics state.
// The caller owns the snapshot lifetime and the surrounding maintenance budget.
func (s *Snapshot) Analyze(ctx context.Context, catalogGeneration uint64, table, partition string, paths []string, groups [][]string, options planner.AnalyzeOptions) (*planner.PartitionAnalysis, error) {
	documents := func(yield func([]byte, error) bool) {
		stopped := errors.New("statistics consumer stopped")
		err := s.RangeRaw(func(_, value []byte) error {
			if !yield(value, nil) {
				return stopped
			}
			return nil
		})
		if err != nil && !errors.Is(err, stopped) {
			yield(nil, err)
		}
	}
	return planner.AnalyzeDocuments(ctx, catalogGeneration, table, partition, paths, groups, documents, options)
}

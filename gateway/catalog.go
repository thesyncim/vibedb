package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/maphash"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/manifestwire"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	queryplanner "github.com/thesyncim/vibedb/planner"
	vibejson "github.com/thesyncim/vibejson"
)

// The minimal authoritative catalog: one immutable snapshot generation of the
// routing configuration plus endpoint membership, a lock-free holder mirroring
// distribution.ManifestHolder, and durable JSON persistence using the same
// temp-file/sync/rename/directory-fsync recipe the SQL catalog uses.

// catalogVersion is the on-disk format version. A decoder rejects an unknown
// version rather than guessing an older or newer layout.
const catalogVersion = 1

// maxCatalogBytes bounds both an untrusted catalog read and a prospective
// rewrite, so a corrupt or hostile file cannot force an unbounded allocation.
const maxCatalogBytes = 16 << 20

// ErrCatalogTooLarge reports a catalog file or encoding beyond the size bound.
var ErrCatalogTooLarge = errors.New("gateway: catalog snapshot exceeds the maximum size")

// ErrInvalidCatalog is the sentinel every catalog snapshot malformation matches
// under errors.Is.
var ErrInvalidCatalog = errors.New("gateway: invalid catalog snapshot")

// ErrCatalogWriterLocked reports that another process or goroutine is
// publishing the same durable catalog. Callers may retry; the active publisher
// retains the only authority to compare and replace the on-disk generation.
var ErrCatalogWriterLocked = errors.New("gateway: catalog snapshot has an active writer")

// ErrCatalogGenerationNotNewer reports an attempted durable publication whose
// generation is not strictly newer than the snapshot already on disk.
var ErrCatalogGenerationNotNewer = errors.New("gateway: catalog generation is not newer than the durable generation")

// ErrCatalogGenerationMismatch reports an exact-generation publication whose
// observed authority differs from the generation the controller planned from.
// It is the topology compare-and-swap fence: callers must reload and replan
// rather than applying a valid transition over unrelated concurrent changes.
var ErrCatalogGenerationMismatch = errors.New("gateway: catalog generation differs from the expected generation")

// ErrCatalogPublishOutcomeUnknown reports that the catalog rename completed
// but a post-publication close, unlock, or pinned parent-directory durability
// fence failed. The generation may be visible, but retry safety and crash
// survival cannot be asserted from the returned error alone.
var ErrCatalogPublishOutcomeUnknown = errors.New("gateway: catalog publication outcome is unknown")

// ErrCatalogDurabilityUnsupported reports a platform where the runtime cannot
// prove an atomic same-directory replacement plus directory durability. Loading
// remains supported; authoritative publication fails closed.
var ErrCatalogDurabilityUnsupported = errors.New("gateway: durable catalog publication is unsupported on this platform")

// CatalogError reports why a catalog snapshot was rejected. It wraps
// ErrInvalidCatalog.
type CatalogError struct {
	Reason string
}

func (e *CatalogError) Error() string { return "gateway: invalid catalog snapshot: " + e.Reason }

func (e *CatalogError) Unwrap() error { return ErrInvalidCatalog }

// Snapshot is one immutable, atomically published generation of authoritative
// cluster metadata. It embeds the routing configuration — distributions, table
// placements, and the manifests whose shards carry the per-shard ownership
// epochs — alongside the endpoint membership that resolves each opaque endpoint
// to a network address, and a monotonic publication generation.
//
// It has no exported mutable storage, and NewSnapshot defensively copies its
// inputs, so a published snapshot is safe to share across goroutines. Scalar
// catalog records are exposed by value; placement columns are copied; manifests
// are themselves immutable.
type Snapshot struct {
	config                         distribution.ClusterConfig
	endpoints                      map[distribution.EndpointID]string
	generation                     uint64
	planner                        []plannerTable
	plannerIndexes                 []plannerIndex
	plannerIndexPaths              []plannerStringRef
	plannerIndexRelations          []uint32
	plannerGlobalIndexPrograms     []plannerGlobalIndexProgram
	plannerGlobalIndexPointers     []vibejson.CompiledPointer
	plannerGlobalPointerExtraBytes uint64
	plannerIndexSpans              []plannerIndexSpan
	plannerIndexStrings            string
	statistics                     *queryplanner.StatisticsCatalog
	replicatedShards               []replicatedCatalogShard
	replicatedReplicas             []ReplicatedEndpoint
	replicatedTables               []replicatedCatalogTable
	replicatedTableDeclarations    []replicatedTableDeclaration
	tableRetirement                *replicatedTableRetirement
	durableRequestLedgerTopology   *DurableRequestLedgerTopology
	indexLineage                   []plannerIndexLineageRef
	shardLineage                   []plannerShardLineageRef
	indexIDHighWater               uint64
	// shardGenerationHighWaters is aligned with Distributions. One scalar per
	// logical keyspace fences every removed shard identity without retaining a
	// tombstone per split, merge, or move.
	shardGenerationHighWaters []distribution.ShardAllocationGeneration
	catalogLineagePresent     bool
	planSeed                  maphash.Seed
	planCache                 atomic.Pointer[preparedPlanCache]
	graphPlans                atomic.Pointer[cachedPropertyGraphPlans]
	// liveStatistics and liveStatsEpoch optionally point to the owning
	// CatalogHolder's lock-free ANALYZE overlay. They are never serialized by
	// AppendSnapshotDocument so canonical catalog generation digests stay exact.
	liveStatistics *atomic.Pointer[queryplanner.StatisticsCatalog]
	liveStatsEpoch *atomic.Uint64
	// extensions is the enabled-extension set this generation records. A
	// decoded catalog document always carries one (possibly empty); nil
	// means the snapshot was assembled from parts and inherits its
	// predecessor's set on publication.
	extensions *catalogExtensions
	// rbac names the role catalog generation this generation publishes. A
	// decoded catalog document always carries one (possibly empty); nil
	// means the snapshot was assembled from parts and inherits its
	// predecessor's on publication.
	rbac *catalogRBACRef
	// propertyGraphs is the persistent property graph set this generation
	// records, using the same nil-means-inherit rule as extensions.
	propertyGraphs *catalogPropertyGraphs
	// objects lists the views and ANALYZE statistics this generation
	// publishes. A decoded catalog document always carries a list (possibly
	// empty); nil means the snapshot was assembled from parts and inherits
	// its predecessor's on publication.
	objects *catalogObjects
}

// plannerTable is the compact, cache-friendly table directory used only by the
// distributed planner. Strings and catalog records stay in ClusterConfig; this
// entry stores only 32-bit indices, avoiding both a retained hash map and a
// duplicate string header per table on the route hot path.
type plannerTable struct {
	placement uint32
	spec      uint32
	manifest  uint32
}

// PlannerMetadataBytes reports the retained bytes in the compact table
// directory itself. Table, column, distribution, and manifest strings are
// shared with ClusterConfig and therefore are not counted twice.
func (s *Snapshot) PlannerMetadataBytes() uint64 {
	return uint64(cap(s.planner)) * uint64(unsafe.Sizeof(plannerTable{}))
}

// CatalogTransitionMetadataBytes reports the compact active-record directories
// and lifetime high-waters retained solely to validate a later catalog
// generation. It excludes the routing/index records the planner already owns.
func (s *Snapshot) CatalogTransitionMetadataBytes() uint64 {
	if s == nil {
		return 0
	}
	return uint64(cap(s.indexLineage))*uint64(unsafe.Sizeof(plannerIndexLineageRef(0))) +
		uint64(cap(s.shardLineage))*uint64(unsafe.Sizeof(plannerShardLineageRef{})) +
		uint64(cap(s.shardGenerationHighWaters))*uint64(unsafe.Sizeof(distribution.ShardAllocationGeneration(0))) +
		uint64(unsafe.Sizeof(s.indexIDHighWater))
}

func retainedReplicatedMetadataBytes(
	shards []replicatedCatalogShard,
	replicas []ReplicatedEndpoint,
	tables []replicatedCatalogTable,
) uint64 {
	retained := uint64(cap(shards))*uint64(unsafe.Sizeof(replicatedCatalogShard{})) +
		uint64(cap(replicas))*uint64(unsafe.Sizeof(ReplicatedEndpoint{}))
	retained += replicatedTableMetadataBytes(tables)
	for _, shard := range shards {
		if shard.splitOrigin != nil {
			retained += uint64(unsafe.Sizeof(ReplicatedSplitOrigin{}))
			if path := shard.splitOrigin.receipts; path != nil {
				retained += uint64(unsafe.Sizeof(*path)) + uint64(cap(path.raw))
			}
		}
	}
	return retained
}

// CatalogHolder publishes immutable Snapshot generations for lock-free
// metadata reads and tracks the generations pinned by executor operations. A
// reader always observes one whole generation — the old or the new — never a
// mixed or partially published state. Publication and operational pinning share
// one short lock so, after a generation is published, no new operation can pin
// an older write plan. Per-row planning and execution remain lock-free.
const catalogLeaseStripes = 32

type catalogLeaseStripe struct {
	active atomic.Int64
	_      [128 - unsafe.Sizeof(atomic.Int64{})]byte
}

type catalogGenerationSlot struct {
	snapshot   *Snapshot
	generation uint64
	stripes    [catalogLeaseStripes]catalogLeaseStripe
}

func (s *catalogGenerationSlot) activeTotal() int64 {
	var total int64
	for i := range s.stripes {
		total += s.stripes[i].active.Load()
	}
	return total
}

type CatalogHolder struct {
	ptr         atomic.Pointer[Snapshot]
	currentSlot atomic.Pointer[catalogGenerationSlot]

	leaseMu          sync.Mutex
	leaseSlots       []*catalogGenerationSlot
	leaseChanged     chan struct{}
	leaseWaiters     uint64
	leaseWaiterCount atomic.Uint64
	// refresh coalesces authenticated on-demand repairs for both the SQL
	// executor and native replicated reader. Keeping the gate beside the
	// publication holder means callers sharing one holder cannot stampede the
	// authority with duplicate reads.
	refresh catalogRefreshCoordinator
	// published is closed by the next installation of a generation. It exists
	// only while a route-convergence barrier waits, so publication allocates
	// nothing when no request is waiting.
	published chan struct{}

	// liveStats overlays ANALYZE-collected statistics across catalog
	// generations without disturbing authoritative topology generation numbers.
	liveStatsMu sync.Mutex
	liveStats   atomic.Pointer[queryplanner.StatisticsCatalog]
	statsEpoch  atomic.Uint64
}

// publication returns a channel closed by the next published generation.
// Read Current after obtaining it: a generation installed in between closes
// it, so no publication is missed.
func (h *CatalogHolder) publication() <-chan struct{} {
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	if h.published == nil {
		h.published = make(chan struct{})
	}
	return h.published
}

// NewCatalogHolder returns a holder seeded with initial, which may be nil.
func NewCatalogHolder(initial *Snapshot) *CatalogHolder {
	h := &CatalogHolder{
		leaseChanged: make(chan struct{}),
	}
	if initial != nil {
		snapshot, err := initialCatalogState(initial)
		if err == nil {
			h.installSnapshotLocked(snapshot)
		}
	}
	return h
}

func (h *CatalogHolder) installSnapshotLocked(s *Snapshot) {
	installed := snapshotWithLiveStatistics(s, &h.liveStats, &h.statsEpoch)
	slot := &catalogGenerationSlot{
		snapshot:   installed,
		generation: installed.Generation(),
	}
	h.leaseSlots = append(h.leaseSlots, slot)
	h.ptr.Store(installed)
	h.currentSlot.Store(slot)
	if h.published != nil {
		close(h.published)
		h.published = nil
	}
}

// snapshotWithLiveStatistics returns a shallow Snapshot copy bound to one
// CatalogHolder's live statistics overlay without mutating the caller's copy.
func snapshotWithLiveStatistics(
	snapshot *Snapshot,
	liveStats *atomic.Pointer[queryplanner.StatisticsCatalog],
	statsEpoch *atomic.Uint64,
) *Snapshot {
	if snapshot == nil {
		return nil
	}
	out := &Snapshot{
		config:                         snapshot.config,
		endpoints:                      snapshot.endpoints,
		generation:                     snapshot.generation,
		planner:                        snapshot.planner,
		plannerIndexes:                 snapshot.plannerIndexes,
		plannerIndexPaths:              snapshot.plannerIndexPaths,
		plannerIndexRelations:          snapshot.plannerIndexRelations,
		plannerGlobalIndexPrograms:     snapshot.plannerGlobalIndexPrograms,
		plannerGlobalIndexPointers:     snapshot.plannerGlobalIndexPointers,
		plannerGlobalPointerExtraBytes: snapshot.plannerGlobalPointerExtraBytes,
		plannerIndexSpans:              snapshot.plannerIndexSpans,
		plannerIndexStrings:            snapshot.plannerIndexStrings,
		statistics:                     snapshot.statistics,
		replicatedShards:               snapshot.replicatedShards,
		replicatedReplicas:             snapshot.replicatedReplicas,
		replicatedTables:               snapshot.replicatedTables,
		replicatedTableDeclarations:    snapshot.replicatedTableDeclarations,
		tableRetirement:                snapshot.tableRetirement,
		durableRequestLedgerTopology:   snapshot.durableRequestLedgerTopology,
		indexLineage:                   snapshot.indexLineage,
		shardLineage:                   snapshot.shardLineage,
		indexIDHighWater:               snapshot.indexIDHighWater,
		shardGenerationHighWaters:      snapshot.shardGenerationHighWaters,
		catalogLineagePresent:          snapshot.catalogLineagePresent,
		planSeed:                       snapshot.planSeed,
		liveStatistics:                 liveStats,
		liveStatsEpoch:                 statsEpoch,
		extensions:                     snapshot.extensions,
		rbac:                           snapshot.rbac,
		propertyGraphs:                 snapshot.propertyGraphs,
		objects:                        snapshot.objects,
	}
	out.planCache.Store(snapshot.planCache.Load())
	out.graphPlans.Store(snapshot.graphPlans.Load())
	return out
}

// Publish atomically installs s only when its generation is strictly newer
// than the current generation, and reports whether it did. Catalog authority
// never moves backward; stale or equal publishers are refused.
func (h *CatalogHolder) Publish(s *Snapshot) bool { return h.PublishNewer(s) }

// PublishNewer installs s only if it is a strictly newer generation than the
// current one (or none is published), and reports whether it did. It is the
// strongly ordered publication primitive: concurrent publishers converge on the
// highest generation and a stale republish is refused, while a reader still
// observes one whole generation.
func (h *CatalogHolder) PublishNewer(s *Snapshot) bool {
	return h.publishNewerChecked(s) == nil
}

// PublishAfter atomically installs s only when the currently published
// generation exactly equals expectedGeneration. A nil holder state is
// generation zero. This is the in-memory half of a topology cutover CAS; it
// prevents a controller from publishing a transition planned from stale
// metadata even when its proposed generation is numerically newer.
func (h *CatalogHolder) PublishAfter(expectedGeneration uint64, s *Snapshot) error {
	if s == nil {
		return &CatalogError{Reason: "next catalog snapshot is nil"}
	}
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	h.initLeaseTrackerLocked()
	cur := h.ptr.Load()
	currentGeneration := uint64(0)
	if cur != nil {
		currentGeneration = cur.generation
	}
	if currentGeneration != expectedGeneration {
		return fmt.Errorf(
			"%w: expected=%d current=%d",
			ErrCatalogGenerationMismatch, expectedGeneration, currentGeneration,
		)
	}
	if s.generation <= currentGeneration {
		return fmt.Errorf(
			"%w: proposed=%d current=%d",
			ErrCatalogGenerationNotNewer, s.generation, currentGeneration,
		)
	}
	next, err := advanceCatalogState(cur, s)
	if err != nil {
		return err
	}
	h.installSnapshotLocked(next)
	h.signalLeaseChangeLocked()
	return nil
}

func (h *CatalogHolder) publishReplicaReplacementAfter(
	expectedGeneration uint64,
	s *Snapshot,
	grant membershipgrant.Grant,
) error {
	if s == nil || !grant.Valid() {
		return &CatalogError{Reason: "invalid certified replica replacement"}
	}
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	h.initLeaseTrackerLocked()
	current := h.ptr.Load()
	currentGeneration := uint64(0)
	if current != nil {
		currentGeneration = current.generation
	}
	if currentGeneration != expectedGeneration {
		return fmt.Errorf(
			"%w: expected=%d current=%d",
			ErrCatalogGenerationMismatch, expectedGeneration, currentGeneration,
		)
	}
	next, err := advanceCatalogStateReplicaReplacement(current, s, grant)
	if err != nil {
		return err
	}
	h.installSnapshotLocked(next)
	h.signalLeaseChangeLocked()
	return nil
}

func (h *CatalogHolder) publishReplicaReplacementPostRemoveAfter(
	expectedGeneration uint64,
	s *Snapshot,
	grant membershipgrant.Grant,
	observedReplicaSetVersion uint64,
) error {
	if s == nil || !grant.Valid() || observedReplicaSetVersion == 0 {
		return &CatalogError{Reason: "invalid certified post-remove fence"}
	}
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	h.initLeaseTrackerLocked()
	current := h.ptr.Load()
	currentGeneration := uint64(0)
	if current != nil {
		currentGeneration = current.generation
	}
	if currentGeneration != expectedGeneration {
		return fmt.Errorf(
			"%w: expected=%d current=%d",
			ErrCatalogGenerationMismatch, expectedGeneration, currentGeneration,
		)
	}
	if err := validateReplicaReplacementPostRemoveTransition(
		current, s, grant, observedReplicaSetVersion,
	); err != nil {
		return err
	}
	h.installSnapshotLocked(s)
	h.signalLeaseChangeLocked()
	return nil
}

// publishNewerChecked is the diagnostic publication path used by catalog
// refresh. The bool API remains convenient for optimistic callers, while a
// topology loader must distinguish an ordinary stale generation from a newer
// standalone snapshot whose cross-generation lineage is invalid.
func (h *CatalogHolder) publishNewerChecked(s *Snapshot) error {
	if s == nil {
		return &CatalogError{Reason: "next catalog snapshot is nil"}
	}
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	h.initLeaseTrackerLocked()
	cur := h.ptr.Load()
	if cur != nil && s.generation <= cur.generation {
		return fmt.Errorf(
			"%w: proposed=%d current=%d",
			ErrCatalogGenerationNotNewer, s.generation, cur.generation,
		)
	}
	next, err := advanceCatalogState(cur, s)
	if err != nil {
		return err
	}
	h.installSnapshotLocked(next)
	h.signalLeaseChangeLocked()
	return nil
}

// Current returns the most recently published Snapshot, or nil if none has been
// published. It is a lock-free metadata-inspection API. Code that dispatches
// shard work must acquire an operational lease through Executor so schema
// generation drains can observe it.
func (h *CatalogHolder) Current() *Snapshot {
	return h.ptr.Load()
}

// catalogLease pins one immutable generation for an executor operation. A
// stale-generation retry may hold more than one lease until the operation
// returns; this deliberately makes a schema barrier wait for the whole old
// operation, not merely its last network attempt.
type catalogLease struct {
	holder     *CatalogHolder
	snapshot   *Snapshot
	slot       *catalogGenerationSlot
	generation uint64
	stripe     uint8
	released   bool
}

// catalogLeaseSet keeps the ordinary initial attempt plus the default retry
// budget inline. Only an explicitly oversized retry policy allocates overflow
// storage. Query and Exec retain prior-attempt leases until return so a schema
// drain fences the complete logical operation without allocating per attempt.
type catalogLeaseSet struct {
	inline   [4]catalogLease
	overflow []catalogLease
	count    int
}

func (s *catalogLeaseSet) add(lease catalogLease) {
	if lease.holder == nil {
		return
	}
	if s.count < len(s.inline) {
		s.inline[s.count] = lease
	} else {
		s.overflow = append(s.overflow, lease)
	}
	s.count++
}

// releaseLast drops a lease that was acquired only for pre-dispatch planning.
// Catalog misses use this before refreshing so a stale generation does not
// remain pinned while the authority publishes its replacement.
func (s *catalogLeaseSet) releaseLast() {
	if s == nil || s.count == 0 {
		return
	}
	s.count--
	if s.count < len(s.inline) {
		s.inline[s.count].release()
		var zero catalogLease
		s.inline[s.count] = zero
		return
	}
	last := len(s.overflow) - 1
	s.overflow[last].release()
	s.overflow[last] = catalogLease{}
	s.overflow = s.overflow[:last]
}

func (s *catalogLeaseSet) release() {
	if s == nil {
		return
	}
	for i := range s.overflow {
		s.overflow[len(s.overflow)-1-i].release()
	}
	inlineCount := min(s.count, len(s.inline))
	for i := 0; i < inlineCount; i++ {
		s.inline[inlineCount-1-i].release()
	}
}

// pinCurrent atomically observes and leases the current generation with
// respect to publication. Once generation G is published, no later call can
// acquire a lease below G.
func (h *CatalogHolder) pinCurrent() catalogLease {
	if h == nil {
		return catalogLease{}
	}
	var stripeToken byte
	stripe := uint8((uintptr(unsafe.Pointer(&stripeToken)) >> 12) & (catalogLeaseStripes - 1))
	for {
		slot := h.currentSlot.Load()
		snapshot := h.ptr.Load()
		if snapshot == nil {
			return catalogLease{}
		}
		if slot == nil || slot.snapshot != snapshot {
			h.leaseMu.Lock()
			h.initLeaseTrackerLocked()
			snapshot = h.ptr.Load()
			if snapshot == nil {
				h.leaseMu.Unlock()
				return catalogLease{}
			}
			slot = h.currentSlot.Load()
			if slot == nil || slot.snapshot != snapshot {
				h.installSnapshotLocked(snapshot)
				slot = h.currentSlot.Load()
			}
			h.leaseMu.Unlock()
		}
		slot.stripes[stripe].active.Add(1)
		if h.currentSlot.Load() == slot && h.ptr.Load() == slot.snapshot {
			return catalogLease{holder: h, snapshot: slot.snapshot, slot: slot, generation: slot.generation, stripe: stripe}
		}
		if slot.stripes[stripe].active.Add(-1) == 0 && h.leaseWaiterCount.Load() > 0 && slot.activeTotal() == 0 {
			h.notifyLeaseWaiters()
		}
	}
}

func (l *catalogLease) release() {
	if l == nil || l.holder == nil || l.released {
		return
	}
	l.released = true
	if l.slot != nil && l.slot.stripes[l.stripe].active.Add(-1) == 0 && l.holder.leaseWaiterCount.Load() > 0 && l.slot.activeTotal() == 0 {
		l.holder.notifyLeaseWaiters()
	}
}

func (h *CatalogHolder) notifyLeaseWaiters() {
	h.leaseMu.Lock()
	h.signalLeaseChangeLocked()
	h.leaseMu.Unlock()
}

func (h *CatalogHolder) initLeaseTrackerLocked() {
	if h.leaseChanged == nil {
		h.leaseChanged = make(chan struct{})
	}
}

func (h *CatalogHolder) signalLeaseChangeLocked() {
	h.initLeaseTrackerLocked()
	if h.leaseWaiters == 0 {
		return
	}
	close(h.leaseChanged)
	h.leaseChanged = make(chan struct{})
}

// CatalogDrainStatus is the local serving process's catalog-generation fence
// state. A cluster schema controller gathers one drained acknowledgement from
// every serving gateway before starting a historical index scan.
type CatalogDrainStatus struct {
	CurrentGeneration      uint64
	OldestActiveGeneration uint64
	ActiveOlderOperations  uint64
}

// DurableCatalogPublication is an opaque receipt returned only after the
// exact-generation catalog CAS has reached durable storage.
type DurableCatalogPublication struct {
	published   *Snapshot
	imageDigest [sha256.Size]byte
	snapshot    *Snapshot
	generation  uint64
}

// MatchImage returns the immutable catalog state actually serialized by
// this publication, including inherited lineage, only for its exact bytes.
// A match does not establish that this generation is still current.
func (r DurableCatalogPublication) MatchImage(raw []byte) (*Snapshot, bool) {
	if r.published == nil || sha256.Sum256(raw) != r.imageDigest {
		return nil, false
	}
	return r.published, true
}

// RetainedPruneAuthority is the sealed capability returned only after durable
// catalog publication and old-generation lease drain. Its private marker makes
// it impossible for another package to implement or fabricate.
type RetainedPruneAuthority interface {
	Manifest() *distribution.Manifest
	Generation() uint64
	Operation() [sha256.Size]byte
	Certificate() [sha256.Size]byte
	retainedPruneAuthoritySeal()
}

type retainedPruneAuthority struct {
	manifest    *distribution.Manifest
	generation  uint64
	operation   [sha256.Size]byte
	certificate [sha256.Size]byte
}

func (a retainedPruneAuthority) Manifest() *distribution.Manifest { return a.manifest }
func (a retainedPruneAuthority) Generation() uint64               { return a.generation }
func (a retainedPruneAuthority) Operation() [sha256.Size]byte     { return a.operation }
func (a retainedPruneAuthority) Certificate() [sha256.Size]byte   { return a.certificate }
func (retainedPruneAuthority) retainedPruneAuthoritySeal()        {}

// AuthorizeRetainedPrune succeeds only while the exact durably published
// snapshot is current and every older local serving lease is drained.
func (h *CatalogHolder) AuthorizeRetainedPrune(
	receipt DurableCatalogPublication,
	distributionName distribution.DistributionName,
	operation [sha256.Size]byte,
	certificate [sha256.Size]byte,
) (RetainedPruneAuthority, error) {
	if h == nil || receipt.snapshot == nil || operation == ([sha256.Size]byte{}) ||
		certificate == ([sha256.Size]byte{}) {
		return nil, ErrStaleGeneration
	}
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	h.initLeaseTrackerLocked()
	current := h.ptr.Load()
	status := h.drainStatusLocked(receipt.generation)
	if current == nil || current.Generation() != receipt.generation ||
		status.CurrentGeneration != receipt.generation || status.ActiveOlderOperations != 0 {
		return nil, ErrStaleGeneration
	}
	manifest, ok := current.Manifest(distributionName)
	durableManifest, durableOK := receipt.snapshot.Manifest(distributionName)
	if !ok || !durableOK || !manifest.Equal(durableManifest) {
		return nil, ErrStaleGeneration
	}
	return retainedPruneAuthority{
		manifest: manifest, generation: receipt.generation,
		operation: operation, certificate: certificate,
	}, nil
}

// DrainStatus reports active operations older than generation without waiting.
// OldestActiveGeneration is zero when there is no such operation.
func (h *CatalogHolder) DrainStatus(generation uint64) CatalogDrainStatus {
	if h == nil {
		return CatalogDrainStatus{}
	}
	h.leaseMu.Lock()
	defer h.leaseMu.Unlock()
	return h.drainStatusLocked(generation)
}

func (h *CatalogHolder) drainStatusLocked(generation uint64) CatalogDrainStatus {
	status := CatalogDrainStatus{}
	currentSlot := h.currentSlot.Load()
	if current := h.ptr.Load(); current != nil {
		status.CurrentGeneration = current.Generation()
	}
	kept := h.leaseSlots[:0]
	for _, slot := range h.leaseSlots {
		active := slot.activeTotal()
		if active <= 0 && slot != currentSlot {
			continue
		}
		kept = append(kept, slot)
		if slot.generation >= generation || active <= 0 {
			continue
		}
		status.ActiveOlderOperations += uint64(active)
		if status.OldestActiveGeneration == 0 || slot.generation < status.OldestActiveGeneration {
			status.OldestActiveGeneration = slot.generation
		}
	}
	clear(h.leaseSlots[len(kept):])
	h.leaseSlots = kept
	return status
}

// WaitOlderDrained waits until this serving process has published at least
// generation and every operation pinned below it has returned. Publication and
// pin acquisition use the same lock, so a successful return is a stable local
// fence: a late operation cannot subsequently acquire an older plan.
func (h *CatalogHolder) WaitOlderDrained(ctx context.Context, generation uint64) (CatalogDrainStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if h == nil || generation == 0 {
		return CatalogDrainStatus{}, ErrStaleGeneration
	}
	for {
		h.leaseMu.Lock()
		h.initLeaseTrackerLocked()
		status := h.drainStatusLocked(generation)
		if status.CurrentGeneration >= generation && status.ActiveOlderOperations == 0 {
			h.leaseMu.Unlock()
			return status, nil
		}
		changed := h.leaseChanged
		h.leaseWaiters++
		h.leaseWaiterCount.Store(h.leaseWaiters)
		h.leaseMu.Unlock()
		var err error
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-changed:
		}
		h.leaseMu.Lock()
		h.leaseWaiters--
		h.leaseWaiterCount.Store(h.leaseWaiters)
		h.leaseMu.Unlock()
		if err != nil {
			return status, err
		}
	}
}

// The on-disk catalog format. It is a versioned JSON document; keyspace points
// are big-endian hex so the file is inspectable and platform-independent, and
// the ordering of every collection is deterministic so equal snapshots persist
// to identical bytes.

type persistedCatalog struct {
	Version          int                                    `json:"version"`
	Generation       uint64                                 `json:"generation"`
	Distributions    []persistedDistribution                `json:"distributions"`
	Placements       []persistedPlacement                   `json:"placements,omitempty"`
	Indexes          []persistedIndex                       `json:"indexes,omitempty"`
	Statistics       []queryplanner.TableStatistics         `json:"statistics,omitempty"`
	Manifests        []persistedManifest                    `json:"manifests"`
	Endpoints        []persistedEndpoint                    `json:"endpoints"`
	ReplicatedShards []persistedReplicatedShard             `json:"replicated_shards,omitempty"`
	ReplicatedTables []persistedReplicatedTable             `json:"replicated_tables,omitempty"`
	TableRetirement  *persistedReplicatedTableRetirement    `json:"table_retirement,omitempty"`
	RequestLedger    *persistedDurableRequestLedgerTopology `json:"request_ledger,omitempty"`
	Lineage          *persistedCatalogLineage               `json:"lineage,omitempty"`
	Extensions       []persistedCatalogExtension            `json:"extensions,omitempty"`
	RBAC             *persistedCatalogRBAC                  `json:"rbac,omitempty"`
	PropertyGraphs   []persistedCatalogPropertyGraph        `json:"property_graphs,omitempty"`
	Objects          []persistedCatalogObject               `json:"objects,omitempty"`
}

//go:generate go run ../internal/manifestwire/manifestgen catalog

func marshalPersistedCatalog(pc *persistedCatalog) ([]byte, error) {
	// Provisioning produces generation one once per cluster or table. Later
	// catalog changes reuse the normal compiled plan, including statistics.
	if pc.Generation != 1 || len(pc.Statistics) != 0 {
		return vibejson.Marshal(pc)
	}
	return marshalBootstrapCatalog(pc)
}

func marshalBootstrapCatalog(pc *persistedCatalog) ([]byte, error) {
	// Size the initial buffer from catalog structure so common single-replica
	// and RF3 bootstrap catalogs fit without regrowth while huge catalogs grow
	// normally.
	shardCap := 0
	for i := range min(len(pc.ReplicatedShards), 8) {
		shardCap += 256 + len(pc.ReplicatedShards[i].Replicas)*256
	}
	est := 1024 + shardCap + len(pc.Distributions)*96 + len(pc.Placements)*96 +
		len(pc.Indexes)*160 + len(pc.ReplicatedTables)*128 + len(pc.Manifests)*256
	w := manifestwire.NewWriter(min(est, 25600))
	appendWirePersistedCatalog(&w, pc)
	return w.Bytes()
}

// persistedCatalogRBAC is the head's reference to the role catalog document.
type persistedCatalogRBAC struct {
	Generation uint64 `json:"generation"`
	Bytes      uint64 `json:"bytes"`
	Digest     string `json:"digest"`
}

// persistedCatalogObject lists one view or table's statistics document.
type persistedCatalogObject struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Bytes  uint64 `json:"bytes"`
	Digest string `json:"digest"`
}

// persistedCatalogExtension is one enabled extension in the catalog document.
type persistedCatalogExtension struct {
	Name   string `json:"name"`
	Schema string `json:"schema"`
}

// persistedCatalogPropertyGraph is one persistent property graph in the catalog document.
type persistedCatalogPropertyGraph struct {
	Name      string `json:"name"`
	Vertices  string `json:"vertices"`
	Edges     string `json:"edges"`
	VertexKey string `json:"vertex_key,omitempty"`
	EdgeKey   string `json:"edge_key,omitempty"`
	Source    string `json:"source"`
	Target    string `json:"target"`
	EdgeAlias string `json:"edge_alias,omitempty"`
	EdgeWhere string `json:"edge_where,omitempty"`
}

type persistedDistribution struct {
	Name          string `json:"name"`
	Arity         int    `json:"arity"`
	MapperVersion uint32 `json:"mapper_version"`
	BucketBits    uint8  `json:"bucket_bits,omitempty"`
}

type persistedPlacement struct {
	Table         string   `json:"table"`
	Distribution  string   `json:"distribution"`
	Columns       []string `json:"columns"`
	Colocated     bool     `json:"colocated,omitempty"`
	TenantPath    string   `json:"tenant_path,omitempty"`
	AffinityGroup string   `json:"affinity_group,omitempty"`
}

type persistedIndex struct {
	IndexID      uint64         `json:"index_id"`
	Incarnation  uint64         `json:"incarnation"`
	Table        string         `json:"table"`
	Name         string         `json:"name"`
	Relation     string         `json:"relation,omitempty"`
	Paths        []string       `json:"paths"`
	LocatorPaths []string       `json:"locator_paths,omitempty"`
	PrimaryPaths []string       `json:"primary_paths,omitempty"`
	Flags        IndexFlags     `json:"flags"`
	Lifecycle    IndexLifecycle `json:"lifecycle"`
}

type persistedManifest struct {
	Distribution string           `json:"distribution"`
	Version      uint64           `json:"version"`
	Shards       []persistedShard `json:"shards"`
}

type persistedShard struct {
	ID         string   `json:"id"`
	Generation uint64   `json:"generation"`
	Start      string   `json:"start"`
	End        string   `json:"end,omitempty"`
	EndMax     bool     `json:"end_max,omitempty"`
	Leaders    []string `json:"leaders"`
	Epoch      uint64   `json:"epoch,omitempty"`
}

type persistedEndpoint struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

// persistedCatalogLineage stays compact under unbounded index churn and shard
// split/merge cycles. ShardGenerationHighWaters is aligned with Distributions,
// avoiding repeated logical names in both memory and JSON.
type persistedCatalogLineage struct {
	IndexIDHighWater          uint64   `json:"index_id_high_water"`
	ShardGenerationHighWaters []uint64 `json:"shard_generation_high_waters"`
}

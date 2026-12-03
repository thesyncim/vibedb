package gateway

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

var (
	// ErrReplicatedDataRead reports a malformed public native read. The request
	// is rejected before catalog resolution or network I/O.
	ErrReplicatedDataRead = errors.New("gateway: invalid replicated data read")
	// ErrReplicatedTableRoute reports that the pinned catalog generation cannot
	// map the exact table/key pair to a serving RF3 base relation. There is no
	// legacy SQL or single-copy fallback at this boundary.
	ErrReplicatedTableRoute = errors.New("gateway: replicated table route is unavailable")
	// ErrReplicatedReadPositionMismatch reports that an applied-index floor was
	// issued by a different exact route lineage. Applied indexes are local to a
	// Raft group incarnation and must never be compared across RouteIDs.
	ErrReplicatedReadPositionMismatch = errors.New("gateway: replicated read position does not match route")
	// ErrReplicatedReadAdmission reports that the configured native-read byte
	// budget cannot hold a read: its fixed bookkeeping when it starts, or its
	// actual response once that arrives. Nothing is returned; the read can be
	// retried later.
	ErrReplicatedReadAdmission = errors.New("gateway: replicated read admission bound exceeded")
)

// replicatedReadFixedBytes is the per-read bookkeeping a native read holds
// before its response arrives; the response is then charged by its length.
const replicatedReadFixedBytes = 64

const (
	DefaultReplicatedReadConcurrency        = 256
	DefaultReplicatedReadInFlight           = 256 << 20
	DefaultReplicatedScatterConcurrency     = 16
	AbsoluteMaxReplicatedReadConcurrency    = 1 << 16
	AbsoluteMaxReplicatedScatterConcurrency = 1 << 10
	AbsoluteMaxReplicatedReadInFlight       = 64 << 30
)

// ReplicatedDataReadConsistency is an explicit public point-read contract.
// The zero value is invalid so a caller cannot accidentally select stale data.
type ReplicatedDataReadConsistency uint8

const (
	ReplicatedDataReadLinearizable ReplicatedDataReadConsistency = iota + 1
	ReplicatedDataReadAtLeastApplied
)

// ReplicatedReadPosition is a portable monotonic-read witness. Applied is only
// meaningful together with the exact RouteID returned by a previous read or
// write. A split, move, schema rollout, or group replacement changes RouteID
// and causes a definite position-mismatch refusal before shard I/O.
type ReplicatedReadPosition struct {
	RouteID replication.Digest
	Applied uint64
}

// ReplicatedTableReadRequest contains byte-native public routing inputs. Table
// and Key are borrowed for the duration of Read; no string or JSON conversion
// occurs on this path.
type ReplicatedTableReadRequest struct {
	Table       []byte
	Key         []byte
	Consistency ReplicatedDataReadConsistency
	Position    ReplicatedReadPosition
}

// ReplicatedTableReadResult returns the exact route lineage and applied index
// that fenced Value. Value is the bounded native response payload.
type ReplicatedTableReadResult struct {
	Position ReplicatedReadPosition
	Found    bool
	Value    []byte
	Retries  int

	reservationOwner *ReplicatedDataReader
	reservationBytes uint64
	reservationSlot  uint32
	reservationEpoch uint64
}

// ReplicatedTableBatchPoint is one positional table/key lookup. A batch may
// cross tables only when every point resolves to the same live Raft group.
type ReplicatedTableBatchPoint struct {
	Table []byte
	Key   []byte
}

type ReplicatedTableBatchReadRequest struct {
	Points         []ReplicatedTableBatchPoint
	MaxResultBytes uint32
}

// ReplicatedTableBatchReadResult owns one packed bitmap/length/value response.
// All positions share Position because one leader ReadIndex and one coherent
// all-relation snapshot served the complete batch.
type ReplicatedTableBatchReadResult struct {
	Position ReplicatedReadPosition
	Packed   []byte
	Retries  int
	view     replicatedstate.PointReadBatchValue

	reservationOwner *ReplicatedDataReader
	reservationBytes uint64
	reservationSlot  uint32
	reservationEpoch uint64
}

func (result ReplicatedTableBatchReadResult) Count() int { return result.view.Count() }

func (result ReplicatedTableBatchReadResult) Lookup(index int) ([]byte, bool, bool) {
	return result.view.Lookup(index)
}

func (result ReplicatedTableBatchReadResult) Cursor() ReplicatedBatchPointCursor {
	return ReplicatedBatchPointCursor{cursor: result.view.Cursor()}
}

func (result *ReplicatedTableBatchReadResult) Release() {
	if result == nil || result.reservationOwner == nil || result.reservationBytes == 0 ||
		result.reservationEpoch == 0 {
		return
	}
	owner, bytes := result.reservationOwner, result.reservationBytes
	slot, epoch := result.reservationSlot, result.reservationEpoch
	result.reservationOwner, result.reservationBytes, result.Packed = nil, 0, nil
	result.reservationSlot, result.reservationEpoch = 0, 0
	result.view = replicatedstate.PointReadBatchValue{}
	owner.releaseRead(slot, epoch, bytes)
}

// Release returns the schema-bounded response reservation after the caller has
// finished emitting or copying Value. A successful result must be released
// exactly once. Release clears Value and is idempotent for the same result
// variable; callers must not copy a live result.
func (result *ReplicatedTableReadResult) Release() {
	if result == nil || result.reservationOwner == nil || result.reservationBytes == 0 ||
		result.reservationEpoch == 0 {
		return
	}
	owner, bytes := result.reservationOwner, result.reservationBytes
	slot, epoch := result.reservationSlot, result.reservationEpoch
	result.reservationOwner, result.reservationBytes, result.Value = nil, 0, nil
	result.reservationSlot, result.reservationEpoch = 0, 0
	owner.releaseRead(slot, epoch, bytes)
}

// ReplicatedDataReader binds public table/key reads to one atomically pinned
// catalog generation and the SQL-free RF3 executor.
type ReplicatedDataReader struct {
	catalog            *CatalogHolder
	executor           *ReplicatedExecutor
	refresh            RefreshFunc
	readSlots          chan uint32
	reservations       []replicatedReadReservation
	maxReadBytes       uint64
	readBytes          atomic.Uint64
	nextEpoch          atomic.Uint64
	scatterSlots       chan struct{}
	scatterConcurrency int
	pressure           PressureObserver
}

// InstallPressureObserver binds the startup-only bounded pressure intake used
// by native RF3 reads. The reader is not yet reachable by request handlers when
// the gateway composes this seam, so request execution never synchronizes on
// observer replacement.
func (reader *ReplicatedDataReader) InstallPressureObserver(observer PressureObserver) bool {
	if reader == nil || observer == nil || reader.pressure != nil {
		return false
	}
	reader.pressure = observer
	return true
}

type replicatedReadReservation struct {
	epoch atomic.Uint64
}

type ReplicatedDataReaderOptions struct {
	Catalog  *CatalogHolder
	Executor *ReplicatedExecutor
	// Refresh obtains and authenticates a catalog generation strictly newer
	// than the generation rejected by a serving fence or proven absent-table
	// route. Only those definite metadata failures invoke it.
	Refresh RefreshFunc
	// MaxConcurrentReads bounds requests admitted to native RF3 point I/O.
	// Zero selects DefaultReplicatedReadConcurrency.
	MaxConcurrentReads int
	// MaxInFlightReadBytes bounds all admitted native-read response and scatter
	// working sets. Point reads reserve the schema-authenticated document bound;
	// scatter reads additionally reserve their fixed worker windows. Zero
	// selects DefaultReplicatedReadInFlight.
	MaxInFlightReadBytes uint64
	// MaxScatterConcurrency bounds active shard-group ReadIndex calls across
	// every admitted scatter read. It never caps the number of groups in one
	// request; excess groups drain through the fixed worker lanes.
	MaxScatterConcurrency int
}

func NewReplicatedDataReader(
	catalog *CatalogHolder,
	executor *ReplicatedExecutor,
) (*ReplicatedDataReader, error) {
	return NewReplicatedDataReaderWithOptions(ReplicatedDataReaderOptions{
		Catalog: catalog, Executor: executor,
	})
}

func NewReplicatedDataReaderWithOptions(
	options ReplicatedDataReaderOptions,
) (*ReplicatedDataReader, error) {
	concurrency := options.MaxConcurrentReads
	if concurrency == 0 {
		concurrency = DefaultReplicatedReadConcurrency
	}
	maximumBytes := options.MaxInFlightReadBytes
	if maximumBytes == 0 {
		maximumBytes = DefaultReplicatedReadInFlight
	}
	scatterConcurrency := options.MaxScatterConcurrency
	if scatterConcurrency == 0 {
		scatterConcurrency = DefaultReplicatedScatterConcurrency
	}
	if options.Catalog == nil || options.Catalog.Current() == nil ||
		options.Executor == nil || options.Executor.client == nil ||
		concurrency <= 0 || concurrency > AbsoluteMaxReplicatedReadConcurrency ||
		scatterConcurrency <= 0 || scatterConcurrency > AbsoluteMaxReplicatedScatterConcurrency ||
		maximumBytes == 0 || maximumBytes > AbsoluteMaxReplicatedReadInFlight {
		return nil, ErrReplicatedDataRead
	}
	reader := &ReplicatedDataReader{
		catalog: options.Catalog, executor: options.Executor, refresh: options.Refresh,
		readSlots: make(chan uint32, concurrency), reservations: make([]replicatedReadReservation, concurrency),
		maxReadBytes: maximumBytes, scatterSlots: make(chan struct{}, scatterConcurrency),
		scatterConcurrency: scatterConcurrency,
	}
	for slot := range reader.reservations {
		reader.readSlots <- uint32(slot)
	}
	return reader, nil
}

// Read executes one RF3 base-relation point read. Linearizable uses the
// leader's ReadIndex contract and accepts no caller position. AtLeastApplied
// prefers a follower but first proves that the supplied RouteID belongs to the
// exact currently pinned route and then enforces its applied-index floor.
func (reader *ReplicatedDataReader) Read(
	ctx context.Context,
	request ReplicatedTableReadRequest,
) (ReplicatedTableReadResult, error) {
	if reader == nil || reader.catalog == nil || reader.executor == nil || ctx == nil ||
		len(request.Table) == 0 || len(request.Table) > replication.MaxIdentityBytes ||
		len(request.Key) == 0 || len(request.Key) > replication.MaxMutationKeyBytes {
		return ReplicatedTableReadResult{}, ErrReplicatedDataRead
	}
	minimumApplied := uint64(1)
	linearizable := false
	switch request.Consistency {
	case ReplicatedDataReadLinearizable:
		if request.Position != (ReplicatedReadPosition{}) {
			return ReplicatedTableReadResult{}, ErrReplicatedDataRead
		}
		linearizable = true
	case ReplicatedDataReadAtLeastApplied:
		if request.Position.RouteID == (replication.Digest{}) || request.Position.Applied == 0 {
			return ReplicatedTableReadResult{}, ErrReplicatedDataRead
		}
		minimumApplied = request.Position.Applied
	default:
		return ReplicatedTableReadResult{}, ErrReplicatedDataRead
	}

	result, generation, err := reader.readPinned(ctx, request, minimumApplied, linearizable)
	if err == nil {
		return result, nil
	}
	if errors.Is(err, errReplicatedTableCatalogMiss) {
		// Route resolution was definite and no data admission or I/O happened.
		// Refresh once, then reacquire and resolve the original request against
		// one immutable newer generation.
		if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
			return ReplicatedTableReadResult{}, preserveCatalogMiss(err, refreshErr)
		}
		result, _, err = reader.readPinned(ctx, request, minimumApplied, linearizable)
		return result, err
	}
	for provesCatalogBehind(err) {
		// The replica applied a route this catalog does not publish yet; the
		// read executed nowhere. Wait for the covering publication, re-resolve.
		if _, waitErr := awaitReplicatedRouteConvergence(ctx, reader.catalog, reader.refresh, err); waitErr != nil {
			return ReplicatedTableReadResult{}, waitErr
		}
		result, generation, err = reader.readPinned(ctx, request, minimumApplied, linearizable)
		if err == nil {
			return result, nil
		}
	}
	if !errors.Is(err, raftservice.ErrServingFence) {
		return result, err
	}
	// A serving-fence refusal is definite: the read did not execute against the
	// rejected route. Coalesce one authenticated catalog refresh, re-resolve the
	// original byte-native request, and retry exactly once. Transport ambiguity
	// and every other failure return without refresh or replay.
	if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
		return ReplicatedTableReadResult{}, errors.Join(err, refreshErr)
	}
	result, _, err = reader.readPinned(ctx, request, minimumApplied, linearizable)
	return result, err
}

// ReadBatch executes a same-group, multi-table linearizable read through one
// leader ReadIndex. Cross-group inputs fail before network I/O because they do
// not share a globally meaningful applied index or snapshot timestamp.
func (reader *ReplicatedDataReader) ReadBatch(
	ctx context.Context,
	request ReplicatedTableBatchReadRequest,
) (ReplicatedTableBatchReadResult, error) {
	if err := validateReplicatedTableBatchReadRequest(reader, ctx, request); err != nil {
		return ReplicatedTableBatchReadResult{}, err
	}
	result, generation, err := reader.readBatchPinned(ctx, request)
	if err == nil {
		return result, nil
	}
	if errors.Is(err, errReplicatedTableCatalogMiss) {
		if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
			return ReplicatedTableBatchReadResult{}, preserveCatalogMiss(err, refreshErr)
		}
		result, _, err = reader.readBatchPinned(ctx, request)
		return result, err
	}
	for provesCatalogBehind(err) {
		// The replica applied a route this catalog does not publish yet; the
		// read executed nowhere. Wait for the covering publication, re-resolve.
		if _, waitErr := awaitReplicatedRouteConvergence(ctx, reader.catalog, reader.refresh, err); waitErr != nil {
			return ReplicatedTableBatchReadResult{}, waitErr
		}
		result, generation, err = reader.readBatchPinned(ctx, request)
		if err == nil {
			return result, nil
		}
	}
	if !errors.Is(err, raftservice.ErrServingFence) {
		return result, err
	}
	if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
		return ReplicatedTableBatchReadResult{}, errors.Join(err, refreshErr)
	}
	result, _, err = reader.readBatchPinned(ctx, request)
	return result, err
}

func validateReplicatedTableBatchReadRequest(
	reader *ReplicatedDataReader,
	ctx context.Context,
	request ReplicatedTableBatchReadRequest,
) error {
	if reader == nil || reader.catalog == nil || reader.executor == nil || ctx == nil ||
		len(request.Points) == 0 || request.MaxResultBytes == 0 ||
		request.MaxResultBytes > replicatedstate.MaxPointReadBatchBytes {
		return ErrReplicatedDataRead
	}
	count := uint64(len(request.Points))
	if count > uint64(^uint32(0)) || 4+(count+7)/8+count*4 > uint64(request.MaxResultBytes) {
		return ErrReplicatedReadAdmission
	}
	requestBytes := uint64(4)
	for index := range request.Points {
		if len(request.Points[index].Table) == 0 ||
			len(request.Points[index].Table) > replication.MaxIdentityBytes ||
			len(request.Points[index].Key) == 0 ||
			len(request.Points[index].Key) > replication.MaxMutationKeyBytes {
			return ErrReplicatedDataRead
		}
		requestBytes += 5 + uint64(len(request.Points[index].Key))
		if requestBytes > replicatedstate.MaxPointReadBatchBytes {
			return ErrReplicatedReadAdmission
		}
	}
	return nil
}

// replicatedTableBatchRouteError maps one point's resolve failure to the
// refreshable catalog-miss error when the batch is eligible, and to
// ErrReplicatedTableRoute otherwise. Cold path: runs only after a miss.
func replicatedTableBatchRouteError(
	snapshot *Snapshot,
	request ReplicatedTableBatchReadRequest,
	index int,
) error {
	routeErr := replicatedTableRouteError(
		snapshot, request.Points[index].Table, request.Points[index].Key,
	)
	if errors.Is(routeErr, errReplicatedTableCatalogMiss) &&
		!replicatedTableBatchCatalogMissEligible(snapshot, request.Points, true) {
		routeErr = ErrReplicatedTableRoute
	}
	return routeErr
}

func (reader *ReplicatedDataReader) readBatchPinned(
	ctx context.Context,
	request ReplicatedTableBatchReadRequest,
) (ReplicatedTableBatchReadResult, uint64, error) {
	lease := reader.catalog.pinCurrent()
	if lease.snapshot == nil {
		return ReplicatedTableBatchReadResult{}, 0, ErrNoCatalog
	}
	defer lease.release()

	var route ReplicatedRoute
	var routeID replication.Digest
	var routeAuthority replication.RouteAuthority
	maximum := uint64(request.MaxResultBytes)
	if maximum > reader.maxReadBytes {
		return ReplicatedTableBatchReadResult{}, lease.generation, ErrReplicatedReadAdmission
	}
	// The read is admitted with its fixed bookkeeping and pressure points;
	// the packed result is charged by its actual length once it arrives.
	working := uint64(replicatedReadFixedBytes)
	var pressurePoints []distribution.KeyspacePoint
	if reader.pressure != nil {
		pressureBytes := uint64(len(request.Points)) * distribution.KeyspaceWidth
		if pressureBytes > reader.maxReadBytes-maximum {
			return ReplicatedTableBatchReadResult{}, lease.generation, ErrReplicatedReadAdmission
		}
		working += pressureBytes
		pressurePoints = make([]distribution.KeyspacePoint, len(request.Points))
	}
	points := make([]ReplicatedBatchPointRead, len(request.Points))
	// The leading point resolves with dedicated scratch; its route is the
	// only one retained (it addresses the RPC). Every later point shares a
	// second pair whose routes feed only value comparisons and the reuse
	// cache — never the RPC — so the compiler keeps the shared pair on the
	// stack. Do not merge the head block back into the loop: sharing one
	// result variable would merge the backings and heap-allocate both pairs.
	// Per-table resolve prep is cached across points, and the shard lookup
	// is skipped while the cached route already covers the key's shard; the
	// route is a pure function of the pinned snapshot plus spec and shard,
	// so the skipped lookup would rebuild an identical value. Later points
	// additionally skip the SHA256 route digest and gate on a direct
	// authority comparison instead.
	var firstReplicas [ServingReplicaCount]ReplicatedEndpoint
	var firstScalar [replication.MaxMutationKeyBytes + 16]byte
	var routeReplicas [ServingReplicaCount]ReplicatedEndpoint
	var routeScalar [replication.MaxMutationKeyBytes + 16]byte
	var prep replicatedTableResolvePrep
	var reuseRoute ReplicatedRoute
	haveReuse := false
	head, ok := lease.snapshot.replicatedTableResolvePrepFor(request.Points[0].Table)
	if !ok {
		return ReplicatedTableBatchReadResult{}, lease.generation,
			replicatedTableBatchRouteError(lease.snapshot, request, 0)
	}
	prep = head
	headResolved, ok := lease.snapshot.resolveReplicatedTableKeyPrepared(
		&prep, request.Points[0].Key, firstScalar[:0], firstReplicas[:0],
		true, ReplicatedRoute{}, false,
	)
	if !ok {
		return ReplicatedTableBatchReadResult{}, lease.generation,
			replicatedTableBatchRouteError(lease.snapshot, request, 0)
	}
	route, routeID = headResolved.Route, headResolved.RouteID
	routeAuthority = replicatedRouteAuthority(route)
	// Seed the shard-lookup skip: same prep and shard rebuilds this route.
	reuseRoute, haveReuse = headResolved.Route, true
	points[0] = ReplicatedBatchPointRead{
		Relation: headResolved.Profile.Relation, Key: request.Points[0].Key,
	}
	if pressurePoints != nil {
		pressurePoints[0] = headResolved.Point
	}
	for index := 1; index < len(request.Points); index++ {
		table := request.Points[index].Table
		if !bytes.Equal(prep.table, table) {
			fresh, ok := lease.snapshot.replicatedTableResolvePrepFor(table)
			if !ok {
				return ReplicatedTableBatchReadResult{}, lease.generation,
					replicatedTableBatchRouteError(lease.snapshot, request, index)
			}
			prep, haveReuse = fresh, false
		}
		var reuse ReplicatedRoute
		if haveReuse {
			reuse = reuseRoute
		}
		resolved, ok := lease.snapshot.resolveReplicatedTableKeyPrepared(
			&prep, request.Points[index].Key, routeScalar[:0], routeReplicas[:0],
			false, reuse, haveReuse,
		)
		if !ok {
			return ReplicatedTableBatchReadResult{}, lease.generation,
				replicatedTableBatchRouteError(lease.snapshot, request, index)
		}
		if replicatedRouteAuthority(resolved.Route) != routeAuthority {
			return ReplicatedTableBatchReadResult{}, lease.generation, ErrReplicatedTableRoute
		}
		// Cache the accepted route for the next point's shard lookup skip.
		// Only value fields are ever read back (shard, generations,
		// authority); the backing never reaches the RPC.
		reuseRoute, haveReuse = resolved.Route, true
		points[index] = ReplicatedBatchPointRead{
			Relation: resolved.Profile.Relation, Key: request.Points[index].Key,
		}
		if pressurePoints != nil {
			pressurePoints[index] = resolved.Point
		}
	}
	reservationSlot, reservationEpoch, err := reader.admitRead(ctx, working)
	if err != nil {
		return ReplicatedTableBatchReadResult{}, lease.generation, err
	}
	reader.observeReplicatedPressure(
		replicatedDataPressureSource(lease.snapshot, route), pressurePoints,
	)
	result, err := reader.executor.ReadPointBatch(ctx, route, ReplicatedBatchRead{
		Points: points, MinimumApplied: 1, MaxResultBytes: uint32(maximum),
	})
	if err != nil {
		reader.releaseRead(reservationSlot, reservationEpoch, working)
		return ReplicatedTableBatchReadResult{}, lease.generation, err
	}
	view, err := replicatedstate.OpenPointReadBatchValue(result.Packed)
	if err != nil || view.Count() != len(points) {
		reader.releaseRead(reservationSlot, reservationEpoch, working)
		return ReplicatedTableBatchReadResult{}, lease.generation, ErrReplicatedDataRead
	}
	// The pressure points are done; the caller keeps the packed result.
	retained := uint64(replicatedReadFixedBytes) + uint64(len(result.Packed))
	if !reader.resizeRead(reservationSlot, reservationEpoch, working, retained) {
		reader.releaseRead(reservationSlot, reservationEpoch, working)
		return ReplicatedTableBatchReadResult{}, lease.generation, ErrReplicatedReadAdmission
	}
	return ReplicatedTableBatchReadResult{
		Position: ReplicatedReadPosition{RouteID: routeID, Applied: result.Applied},
		Packed:   result.Packed, Retries: result.Retries, view: view,
		reservationOwner: reader, reservationBytes: retained,
		reservationSlot: reservationSlot, reservationEpoch: reservationEpoch,
	}, lease.generation, nil
}

func (reader *ReplicatedDataReader) readPinned(
	ctx context.Context,
	request ReplicatedTableReadRequest,
	minimumApplied uint64,
	linearizable bool,
) (ReplicatedTableReadResult, uint64, error) {
	lease := reader.catalog.pinCurrent()
	if lease.snapshot == nil {
		return ReplicatedTableReadResult{}, 0, ErrNoCatalog
	}
	defer lease.release()

	var replicas [ServingReplicaCount]ReplicatedEndpoint
	var scalarScratch [replication.MaxMutationKeyBytes + 16]byte
	resolved, ok := lease.snapshot.ResolveReplicatedTableKey(
		request.Table, request.Key, scalarScratch[:0], replicas[:0],
	)
	if !ok {
		routeErr := replicatedTableRouteError(lease.snapshot, request.Table, request.Key)
		return ReplicatedTableReadResult{}, lease.generation,
			routeErr
	}
	if !linearizable && request.Position.RouteID != resolved.RouteID {
		return ReplicatedTableReadResult{}, lease.generation, ErrReplicatedReadPositionMismatch
	}
	// The read is admitted with its fixed bookkeeping; the value is charged
	// by its actual length once it arrives, never by the document bound.
	readBytes := uint64(replicatedReadFixedBytes)
	reservationSlot, reservationEpoch, err := reader.admitRead(ctx, readBytes)
	if err != nil {
		return ReplicatedTableReadResult{}, lease.generation, err
	}
	reader.observeReplicatedPressure(
		replicatedDataPressureSource(lease.snapshot, resolved.Route), []distribution.KeyspacePoint{resolved.Point},
	)

	result, err := reader.executor.ReadPoint(ctx, resolved.Route, ReplicatedPointRead{
		Relation: resolved.Profile.Relation, Key: request.Key,
		MinimumApplied: minimumApplied, MaxValueBytes: resolved.Profile.MaxDocumentBytes,
		Linearizable: linearizable,
	})
	if err != nil {
		reader.releaseRead(reservationSlot, reservationEpoch, readBytes)
		return ReplicatedTableReadResult{}, lease.generation, err
	}
	retained := readBytes + uint64(len(result.Value))
	if !reader.resizeRead(reservationSlot, reservationEpoch, readBytes, retained) {
		reader.releaseRead(reservationSlot, reservationEpoch, readBytes)
		return ReplicatedTableReadResult{}, lease.generation, ErrReplicatedReadAdmission
	}
	readBytes = retained
	return ReplicatedTableReadResult{
		Position: ReplicatedReadPosition{RouteID: resolved.RouteID, Applied: result.Applied},
		Found:    result.Found, Value: result.Value, Retries: result.Retries,
		reservationOwner: reader, reservationBytes: readBytes,
		reservationSlot: reservationSlot, reservationEpoch: reservationEpoch,
	}, lease.generation, nil
}

func (reader *ReplicatedDataReader) observeReplicatedPressure(
	source autosplit.SourceIdentity, points []distribution.KeyspacePoint,
) {
	if reader == nil || reader.pressure == nil || source == (autosplit.SourceIdentity{}) {
		return
	}
	for _, point := range points {
		reader.pressure.ObservePressure(PressureObservation{Source: source, Point: point, HasPoint: true})
	}
}

func replicatedDataPressureSource(snapshot *Snapshot, route ReplicatedRoute) autosplit.SourceIdentity {
	if snapshot == nil || route.Distribution == "" || route.Shard == "" ||
		route.AllocationGeneration == 0 {
		return autosplit.SourceIdentity{}
	}
	// A command fence keeps the routing version of its own shard's last
	// ownership transition, while the manifest version advances on every
	// transition in the distribution. A shard that took no part in the newest
	// one therefore trails the manifest; only a route ahead of this snapshot's
	// manifest belongs to another catalog. The shard metadata match below pins
	// the exact allocation and ownership epoch.
	manifest, ok := snapshot.Manifest(route.Distribution)
	if !ok || route.Command.RoutingVersion > uint64(manifest.Version()) {
		return autosplit.SourceIdentity{}
	}
	var bucketBits uint8
	for ordinal := 0; ordinal < snapshot.DistributionCount(); ordinal++ {
		spec, found := snapshot.DistributionAt(ordinal)
		if found && spec.Name == route.Distribution {
			bucketBits = spec.EffectiveBucketBits()
			break
		}
	}
	if bucketBits == 0 {
		return autosplit.SourceIdentity{}
	}
	for ordinal := 0; ordinal < manifest.ShardCount(); ordinal++ {
		metadata, found := manifest.ShardMetadataAt(ordinal)
		if found && metadata.ID == route.Shard &&
			uint64(metadata.AllocationGeneration) == route.AllocationGeneration &&
			uint64(metadata.Epoch) == route.Command.OwnershipEpoch {
			return autosplit.SourceIdentity{Distribution: route.Distribution, Shard: route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration), Range: metadata.Range,
				BucketBits: bucketBits, RoutingVersion: manifest.Version(),
				OwnershipEpoch: metadata.Epoch}
		}
	}
	return autosplit.SourceIdentity{}
}

func (reader *ReplicatedDataReader) admitRead(
	ctx context.Context,
	bytes uint64,
) (uint32, uint64, error) {
	if reader == nil || ctx == nil || bytes == 0 || bytes > reader.maxReadBytes ||
		reader.readSlots == nil || len(reader.reservations) == 0 {
		return 0, 0, ErrReplicatedReadAdmission
	}
	var slot uint32
	select {
	case slot = <-reader.readSlots:
	case <-ctx.Done():
		return 0, 0, context.Cause(ctx)
	}
	for {
		used := reader.readBytes.Load()
		if used > reader.maxReadBytes || bytes > reader.maxReadBytes-used {
			reader.readSlots <- slot
			return 0, 0, ErrReplicatedReadAdmission
		}
		if reader.readBytes.CompareAndSwap(used, used+bytes) {
			break
		}
	}
	epoch := reader.nextEpoch.Add(1)
	if epoch == 0 {
		epoch = reader.nextEpoch.Add(1)
	}
	reader.reservations[slot].epoch.Store(epoch)
	return slot, epoch, nil
}

func (reader *ReplicatedDataReader) releaseRead(slot uint32, epoch, bytes uint64) {
	if reader == nil || bytes == 0 || epoch == 0 || reader.readSlots == nil ||
		uint64(slot) >= uint64(len(reader.reservations)) ||
		!reader.reservations[slot].epoch.CompareAndSwap(epoch, 0) {
		return
	}
	reader.readBytes.Add(^(bytes - 1))
	reader.readSlots <- slot
}

// resizeRead moves a held reservation from one byte count to another without
// waiting. Growth that the read budget cannot hold reports false and changes
// nothing; the caller still holds from.
func (reader *ReplicatedDataReader) resizeRead(slot uint32, epoch, from, to uint64) bool {
	if reader == nil || epoch == 0 || to == 0 ||
		uint64(slot) >= uint64(len(reader.reservations)) ||
		reader.reservations[slot].epoch.Load() != epoch {
		return false
	}
	if to <= from {
		if from != to {
			reader.readBytes.Add(^(from - to - 1))
		}
		return true
	}
	grow := to - from
	for {
		used := reader.readBytes.Load()
		if used > reader.maxReadBytes || grow > reader.maxReadBytes-used {
			return false
		}
		if reader.readBytes.CompareAndSwap(used, used+grow) {
			return true
		}
	}
}

func (reader *ReplicatedDataReader) refreshAfterFence(
	ctx context.Context,
	staleGeneration uint64,
) error {
	if reader == nil || reader.catalog == nil || ctx == nil || staleGeneration == 0 {
		return ErrReplicatedDataRead
	}
	return reader.catalog.refreshAfter(ctx, staleGeneration, reader.refresh)
}

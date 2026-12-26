package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// replicatedGroupObservationReservation is a conservative retained-memory
// charge for one caller-owned observation, including its slice share. The
// actual fixed-width value is smaller; the headroom keeps admission portable
// across architecture padding changes without unsafe.Sizeof in production.
const replicatedGroupObservationReservation = uint64(192)

// ReplicatedGroupReadObservation is one honest linearizable group cut. Applied
// is meaningful only with this exact RouteID and Group. A scatter result is a
// vector of these observations, never a synthetic global timestamp.
type ReplicatedGroupReadObservation struct {
	Group   raftmember.GroupKey
	RouteID replication.Digest
	Applied uint64
	Retries int
}

// ReplicatedTableScatterReadResult owns one deterministic original-position
// merge. Observations are sorted by RouteID and describe every independent
// group cut that contributed. No result is returned unless every group wins.
type ReplicatedTableScatterReadResult struct {
	Observations []ReplicatedGroupReadObservation
	Packed       []byte
	view         replicatedstate.PointReadBatchValue

	reservationOwner *ReplicatedDataReader
	reservationBytes uint64
	reservationSlot  uint32
	reservationEpoch uint64
}

func (result ReplicatedTableScatterReadResult) Count() int { return result.view.Count() }

func (result ReplicatedTableScatterReadResult) Lookup(index int) ([]byte, bool, bool) {
	return result.view.Lookup(index)
}

func (result ReplicatedTableScatterReadResult) Cursor() ReplicatedBatchPointCursor {
	return ReplicatedBatchPointCursor{cursor: result.view.Cursor()}
}

func (result *ReplicatedTableScatterReadResult) Release() {
	if result == nil || result.reservationOwner == nil || result.reservationBytes == 0 ||
		result.reservationEpoch == 0 {
		return
	}
	owner, reserved := result.reservationOwner, result.reservationBytes
	slot, epoch := result.reservationSlot, result.reservationEpoch
	result.reservationOwner, result.reservationBytes = nil, 0
	result.reservationSlot, result.reservationEpoch = 0, 0
	result.Packed, result.Observations = nil, nil
	result.view = replicatedstate.PointReadBatchValue{}
	owner.releaseRead(slot, epoch, reserved)
}

type replicatedScatterGroup struct {
	route          ReplicatedRoute
	routeID        replication.Digest
	authority      replication.RouteAuthority
	source         autosplit.SourceIdentity
	points         []ReplicatedBatchPointRead
	pressurePoints []distribution.KeyspacePoint
	ordinals       []uint32
	result         ReplicatedBatchPointResult
	err            error
	fixed          uint64
}

type replicatedScatterValue struct {
	raw   []byte
	found bool
}

// ReadScatterBatch partitions byte-native table points by exact live RouteID,
// runs one leader ReadIndex per group with fixed worker and memory bounds, and
// merges only after every group succeeds. One definite stale fence triggers at
// most one authenticated catalog refresh and one complete replay.
func (reader *ReplicatedDataReader) ReadScatterBatch(
	ctx context.Context,
	request ReplicatedTableBatchReadRequest,
) (ReplicatedTableScatterReadResult, error) {
	if err := validateReplicatedTableBatchReadRequest(reader, ctx, request); err != nil {
		return ReplicatedTableScatterReadResult{}, err
	}
	result, generation, err := reader.readScatterBatchPinned(ctx, request)
	if err == nil {
		return result, nil
	}
	if errors.Is(err, errReplicatedTableCatalogMiss) {
		if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
			return ReplicatedTableScatterReadResult{}, preserveCatalogMiss(err, refreshErr)
		}
		result, _, err = reader.readScatterBatchPinned(ctx, request)
		return result, err
	}
	for provesCatalogBehind(err) {
		// The replica applied a route this catalog does not publish yet; the
		// read executed nowhere. Wait for the covering publication, re-resolve.
		if _, waitErr := reader.awaitRouteConvergence(ctx, err); waitErr != nil {
			return ReplicatedTableScatterReadResult{}, waitErr
		}
		result, generation, err = reader.readScatterBatchPinned(ctx, request)
		if err == nil {
			return result, nil
		}
	}
	if !errors.Is(err, raftservice.ErrServingFence) {
		return result, err
	}
	if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
		return ReplicatedTableScatterReadResult{}, errors.Join(err, refreshErr)
	}
	result, _, err = reader.readScatterBatchPinned(ctx, request)
	return result, err
}

func (reader *ReplicatedDataReader) readScatterBatchPinned(
	ctx context.Context,
	request ReplicatedTableBatchReadRequest,
) (ReplicatedTableScatterReadResult, uint64, error) {
	lease := reader.catalog.pinCurrent()
	if lease.snapshot == nil {
		return ReplicatedTableScatterReadResult{}, 0, ErrNoCatalog
	}
	defer lease.release()
	return reader.readScatterBatchSnapshot(ctx, request, lease.snapshot, lease.generation)
}

// readScatterBatchSnapshot keeps SQL lowering and native route resolution on
// the exact same immutable catalog generation. The caller owns the snapshot's
// lease for the complete call; stale-fence replay must reacquire and lower the
// original request against a newer generation rather than reusing old keys.
type scatterReadWorkspace struct {
	groups         []replicatedScatterGroup
	replicaBacking []ReplicatedEndpoint
	values         []replicatedScatterValue
}

func (ws *scatterReadWorkspace) reset() {
	clear(ws.values)
	if cap(ws.values) > 1024 {
		ws.values = nil
	} else {
		ws.values = ws.values[:0]
	}
	for i := range ws.groups {
		clear(ws.groups[i].points)
		ws.groups[i].points = ws.groups[i].points[:0]
		clear(ws.groups[i].pressurePoints)
		ws.groups[i].pressurePoints = ws.groups[i].pressurePoints[:0]
		ws.groups[i].ordinals = ws.groups[i].ordinals[:0]
		ws.groups[i].route = ReplicatedRoute{}
		ws.groups[i].routeID = replication.Digest{}
		ws.groups[i].authority = replication.RouteAuthority{}
		ws.groups[i].source = autosplit.SourceIdentity{}
		ws.groups[i].fixed = 0
		ws.groups[i].result = ReplicatedBatchPointResult{}
		ws.groups[i].err = nil
	}
	if cap(ws.groups) > 128 {
		ws.groups = nil
	} else {
		ws.groups = ws.groups[:0]
	}
	clear(ws.replicaBacking)
	if cap(ws.replicaBacking) > 128*ServingReplicaCount {
		ws.replicaBacking = nil
	} else {
		ws.replicaBacking = ws.replicaBacking[:0]
	}
}

var scatterReadWorkspacePool = sync.Pool{
	New: func() any {
		return &scatterReadWorkspace{}
	},
}

type scatterBatchTask struct {
	reader          *ReplicatedDataReader
	scatterCtx      context.Context
	cancel          context.CancelCauseFunc
	groups          []replicatedScatterGroup
	maxResultBytes  uint32
	payloadBound    uint64
	next            atomic.Uint64
	retainedMu      sync.Mutex
	retainedPayload uint64
	workers         sync.WaitGroup
}

func (t *scatterBatchTask) run() {
	defer t.workers.Done()
	for {
		groupIndex := int(t.next.Add(1) - 1)
		if groupIndex >= len(t.groups) {
			return
		}
		group := &t.groups[groupIndex]
		select {
		case t.reader.scatterSlots <- struct{}{}:
		case <-t.scatterCtx.Done():
			group.err = context.Cause(t.scatterCtx)
			continue
		}
		t.reader.observeReplicatedPressure(group.source, group.pressurePoints)
		result, readErr := t.reader.executor.ReadPointBatch(
			t.scatterCtx, group.route, ReplicatedBatchRead{
				Points: group.points, MinimumApplied: 1,
				MaxResultBytes: t.maxResultBytes,
			},
		)
		<-t.reader.scatterSlots
		if readErr == nil {
			payloadBytes := uint64(len(result.Packed)) - group.fixed
			t.retainedMu.Lock()
			if payloadBytes > t.payloadBound-t.retainedPayload {
				readErr = ErrReplicatedReadAdmission
			} else {
				t.retainedPayload += payloadBytes
				group.result = result
			}
			t.retainedMu.Unlock()
		}
		if readErr != nil {
			group.err = readErr
			t.cancel(readErr)
		}
	}
}

type scatterWork interface{ run() }

type scatterWorkerPool struct {
	tasks chan scatterWork
}

var globalScatterWorkerPool = scatterWorkerPool{
	tasks: make(chan scatterWork),
}

func (p *scatterWorkerPool) workerLoop(initial scatterWork) {
	initial.run()
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case task := <-p.tasks:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			task.run()
			timer.Reset(250 * time.Millisecond)
		case <-timer.C:
			return
		}
	}
}

func (p *scatterWorkerPool) submit(task scatterWork) {
	select {
	case p.tasks <- task:
	default:
		go p.workerLoop(task)
	}
}

func (reader *ReplicatedDataReader) readScatterBatchSnapshot(
	ctx context.Context,
	request ReplicatedTableBatchReadRequest,
	snapshot *Snapshot,
	generation uint64,
) (ReplicatedTableScatterReadResult, uint64, error) {
	if snapshot == nil || generation == 0 {
		return ReplicatedTableScatterReadResult{}, generation, ErrNoCatalog
	}
	ws := scatterReadWorkspacePool.Get().(*scatterReadWorkspace)
	defer func() {
		ws.reset()
		scatterReadWorkspacePool.Put(ws)
	}()
	neededGroups := min(len(request.Points), 64)
	if cap(ws.groups) < neededGroups {
		ws.groups = make([]replicatedScatterGroup, 0, neededGroups)
	}
	groups := ws.groups[:0]
	neededReplicas := neededGroups * ServingReplicaCount
	if cap(ws.replicaBacking) < neededReplicas {
		ws.replicaBacking = make([]ReplicatedEndpoint, 0, neededReplicas)
	}
	replicaBacking := ws.replicaBacking[:0]
	requestBytes := uint64(4)
	// One shared scratch pair serves every point: only a new group's route
	// retains storage, via a private replica backing. Per-table prep and the
	// last route are cached across points; the SHA256 digest is computed once
	// per group instead of once per point, and grouping scans the cached
	// authorities instead of a map. The digest is a pure function of the
	// authority, so the scan rejects exactly the same mismatches.
	routeError := func(table, key []byte) error {
		routeErr := replicatedTableRouteError(snapshot, table, key)
		if errors.Is(routeErr, errReplicatedTableCatalogMiss) &&
			!replicatedTableBatchCatalogMissEligible(snapshot, request.Points, false) {
			routeErr = ErrReplicatedTableRoute
		}
		return routeErr
	}
	var routeReplicas [ServingReplicaCount]ReplicatedEndpoint
	var routeScalar [replication.MaxMutationKeyBytes + 16]byte
	var prep replicatedTableResolvePrep
	havePrep := false
	var reuseRoute ReplicatedRoute
	haveReuse := false
	for ordinal := range request.Points {
		point := request.Points[ordinal]
		if !havePrep || !bytes.Equal(prep.table, point.Table) {
			fresh, ok := snapshot.replicatedTableResolvePrepFor(point.Table)
			if !ok {
				return ReplicatedTableScatterReadResult{}, generation,
					routeError(point.Table, point.Key)
			}
			prep, havePrep, haveReuse = fresh, true, false
		}
		var reuse ReplicatedRoute
		if haveReuse {
			reuse = reuseRoute
		}
		resolved, ok := snapshot.resolveReplicatedTableKeyPrepared(
			&prep, point.Key, routeScalar[:0], routeReplicas[:0],
			false, reuse, haveReuse,
		)
		if !ok {
			return ReplicatedTableScatterReadResult{}, generation,
				routeError(point.Table, point.Key)
		}
		authority := replicatedRouteAuthority(resolved.Route)
		groupIndex := -1
		for index := range groups {
			if groups[index].authority == authority {
				groupIndex = index
				break
			}
		}
		if groupIndex < 0 {
			replicas := resolved.Route.Replicas
			if len(replicas) != ServingReplicaCount {
				// Unreachable: a reused route always matches an existing
				// group's authority, so a miss implies a full resolve with
				// intact backing. Re-resolve rather than retain a broken
				// route.
				full, ok := snapshot.resolveReplicatedTableKeyPrepared(
					&prep, point.Key, routeScalar[:0], routeReplicas[:0],
					false, ReplicatedRoute{}, false,
				)
				if !ok {
					return ReplicatedTableScatterReadResult{}, generation,
						routeError(point.Table, point.Key)
				}
				resolved = full
				replicas = resolved.Route.Replicas
			}
			var retained []ReplicatedEndpoint
			if len(replicaBacking)+len(replicas) <= cap(replicaBacking) {
				start := len(replicaBacking)
				replicaBacking = append(replicaBacking, replicas...)
				retained = replicaBacking[start:len(replicaBacking):len(replicaBacking)]
			} else {
				retained = make([]ReplicatedEndpoint, len(replicas))
				copy(retained, replicas)
			}
			route := resolved.Route
			route.Replicas = retained
			groupIndex = len(groups)
			if groupIndex < cap(groups) {
				groups = groups[:groupIndex+1]
				g := &groups[groupIndex]
				g.route = route
				g.routeID = replicatedRouteAuthorityDigest(route)
				g.authority = authority
				g.source = replicatedDataPressureSource(snapshot, route)
				g.points = g.points[:0]
				g.pressurePoints = g.pressurePoints[:0]
				g.ordinals = g.ordinals[:0]
			} else {
				groups = append(groups, replicatedScatterGroup{
					route: route, routeID: replicatedRouteAuthorityDigest(route),
					authority: authority,
					source:    replicatedDataPressureSource(snapshot, route),
				})
			}
		}
		group := &groups[groupIndex]
		group.points = append(group.points, ReplicatedBatchPointRead{
			Relation: resolved.Profile.Relation, Key: point.Key,
		})
		if reader.pressure != nil {
			group.pressurePoints = append(group.pressurePoints, resolved.Point)
		}
		group.ordinals = append(group.ordinals, uint32(ordinal))
		requestBytes += 5 + uint64(len(point.Key))
		// Cache the accepted route for the next point's shard lookup skip.
		// Replicas is nilled: it may alias recycled scratch, and reuse only
		// ever reads value fields (shard, generations, authority).
		reuseRoute, haveReuse = resolved.Route, true
		reuseRoute.Replicas = nil
	}
	ws.groups = groups
	ws.replicaBacking = replicaBacking
	slices.SortFunc(groups, func(left, right replicatedScatterGroup) int {
		return bytes.Compare(left.routeID[:], right.routeID[:])
	})

	count := uint64(len(request.Points))
	finalFixed := uint64(4) + (count+7)/8 + count*4
	resultBound := uint64(request.MaxResultBytes)
	observationBound := uint64(len(groups)) * replicatedGroupObservationReservation
	if observationBound > reader.maxReadBytes || resultBound > reader.maxReadBytes-observationBound {
		return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
	}
	finalReservation := resultBound + observationBound
	payloadBound := resultBound - finalFixed
	groupFixedBytes := uint64(0)
	for index := range groups {
		groupCount := uint64(len(groups[index].points))
		groups[index].fixed = 4 + (groupCount+7)/8 + groupCount*4
		groupFixedBytes += groups[index].fixed
	}
	// Point/ordinal partitions are the only cardinality-shaped working state.
	// Charge their conservative headers plus the exact packed request bytes.
	metadataBytes := count*40 + uint64(len(groups))*512 + requestBytes + groupFixedBytes
	for index := range groups {
		metadataBytes += uint64(cap(groups[index].pressurePoints)) * distribution.KeyspaceWidth
	}
	if metadataBytes > reader.maxReadBytes || resultBound > reader.maxReadBytes-metadataBytes {
		return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
	}
	availableResponses := (reader.maxReadBytes - metadataBytes) / resultBound
	// One response-bound is retained by completed groups/final merge; the rest
	// are active workers. This derives concurrency from bytes without limiting
	// the number of groups that the workers can drain.
	if availableResponses < 2 {
		return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
	}
	workerCount := min(len(groups), reader.scatterConcurrency)
	if uint64(workerCount) > availableResponses-1 {
		workerCount = int(availableResponses - 1)
	}
	if workerCount <= 0 {
		return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
	}
	workingBytes := metadataBytes + uint64(workerCount+1)*resultBound
	reservationSlot, reservationEpoch, err := reader.admitRead(ctx, workingBytes)
	if err != nil {
		return ReplicatedTableScatterReadResult{}, generation, err
	}
	releaseReservation := true
	defer func() {
		if releaseReservation {
			reader.releaseRead(reservationSlot, reservationEpoch, workingBytes)
		}
	}()

	retainedPayload := uint64(0)
	if len(groups) == 1 {
		group := &groups[0]
		select {
		case reader.scatterSlots <- struct{}{}:
		case <-ctx.Done():
			return ReplicatedTableScatterReadResult{}, generation, context.Cause(ctx)
		}
		reader.observeReplicatedPressure(group.source, group.pressurePoints)
		result, readErr := reader.executor.ReadPointBatch(
			ctx, group.route, ReplicatedBatchRead{
				Points: group.points, MinimumApplied: 1,
				MaxResultBytes: request.MaxResultBytes,
			},
		)
		<-reader.scatterSlots
		if readErr != nil {
			return ReplicatedTableScatterReadResult{}, generation, readErr
		}
		payloadBytes := uint64(len(result.Packed)) - group.fixed
		if payloadBytes > payloadBound {
			return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
		}
		retainedPayload = payloadBytes
		group.result = result
	} else {
		scatterCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		task := scatterBatchTask{
			reader:         reader,
			scatterCtx:     scatterCtx,
			cancel:         cancel,
			groups:         groups,
			maxResultBytes: request.MaxResultBytes,
			payloadBound:   payloadBound,
		}
		task.workers.Add(workerCount)
		// Run workerCount-1 tasks on the shared idle-timeout worker pool and
		// execute the final worker inline on the caller goroutine.
		for range workerCount - 1 {
			globalScatterWorkerPool.submit(&task)
		}
		task.run()
		task.workers.Wait()
		retainedPayload = task.retainedPayload
		if err := firstReplicatedScatterError(groups, ctx); err != nil {
			return ReplicatedTableScatterReadResult{}, generation, err
		}
	}

	// Fast path: a single group whose points are already in original request
	// order can expose its validated packed buffer directly without repacking.
	if len(groups) == 1 {
		group := &groups[0]
		inOrder := len(group.ordinals) == len(request.Points)
		if inOrder {
			for local, ordinal := range group.ordinals {
				if ordinal != uint32(local) {
					inOrder = false
					break
				}
			}
		}
		if inOrder && uint64(len(group.result.Packed)) <= resultBound {
			view, err := replicatedstate.OpenPointReadBatchValue(group.result.Packed)
			if err == nil && view.Count() == len(request.Points) {
				if !reader.resizeRead(reservationSlot, reservationEpoch, workingBytes, finalReservation) {
					return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
				}
				releaseReservation = false
				return ReplicatedTableScatterReadResult{
					Observations: []ReplicatedGroupReadObservation{{
						Group: group.route.Group, RouteID: group.routeID,
						Applied: group.result.Applied, Retries: group.result.Retries,
					}},
					Packed: group.result.Packed, view: view,
					reservationOwner: reader, reservationBytes: finalReservation,
					reservationSlot: reservationSlot, reservationEpoch: reservationEpoch,
				}, generation, nil
			}
		}
	}

	var inlineValues [16]replicatedScatterValue
	var values []replicatedScatterValue
	if len(request.Points) <= len(inlineValues) {
		values = inlineValues[:len(request.Points)]
	} else {
		if cap(ws.values) < len(request.Points) {
			ws.values = make([]replicatedScatterValue, len(request.Points))
		} else {
			ws.values = ws.values[:len(request.Points)]
		}
		values = ws.values
	}
	observations := make([]ReplicatedGroupReadObservation, len(groups))
	for groupIndex := range groups {
		group := &groups[groupIndex]
		cursor := group.result.Cursor()
		for local, ordinal := range group.ordinals {
			raw, found, ok := cursor.Next()
			if !ok || local >= len(group.points) {
				return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedDataRead
			}
			values[ordinal] = replicatedScatterValue{raw: raw, found: found}
		}
		if _, _, ok := cursor.Next(); ok {
			return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedDataRead
		}
		observations[groupIndex] = ReplicatedGroupReadObservation{
			Group: group.route.Group, RouteID: group.routeID,
			Applied: group.result.Applied, Retries: group.result.Retries,
		}
	}
	packedBytes := finalFixed + retainedPayload
	packed := make([]byte, int(finalFixed), int(packedBytes))
	binary.LittleEndian.PutUint32(packed, uint32(len(values)))
	bitmapStart := 4
	lengthStart := bitmapStart + (len(values)+7)/8
	for ordinal := range values {
		value := values[ordinal]
		if value.found {
			packed[bitmapStart+ordinal/8] |= 1 << uint(ordinal&7)
		}
		binary.LittleEndian.PutUint32(packed[lengthStart+ordinal*4:], uint32(len(value.raw)))
		packed = append(packed, value.raw...)
	}
	view, err := replicatedstate.OpenPointReadBatchValue(packed)
	if err != nil || view.Count() != len(request.Points) || len(packed) > int(resultBound) {
		return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedDataRead
	}
	// Only the final caller-owned result remains live after merge.
	if !reader.resizeRead(reservationSlot, reservationEpoch, workingBytes, finalReservation) {
		return ReplicatedTableScatterReadResult{}, generation, ErrReplicatedReadAdmission
	}
	releaseReservation = false
	return ReplicatedTableScatterReadResult{
		Observations: observations, Packed: packed, view: view,
		reservationOwner: reader, reservationBytes: finalReservation,
		reservationSlot: reservationSlot, reservationEpoch: reservationEpoch,
	}, generation, nil
}

func firstReplicatedScatterError(groups []replicatedScatterGroup, parent context.Context) error {
	for index := range groups {
		if groups[index].err != nil &&
			!errors.Is(groups[index].err, context.Canceled) &&
			!errors.Is(groups[index].err, context.DeadlineExceeded) {
			return groups[index].err
		}
	}
	if cause := context.Cause(parent); cause != nil {
		return cause
	}
	for index := range groups {
		if groups[index].err != nil {
			return groups[index].err
		}
	}
	return nil
}

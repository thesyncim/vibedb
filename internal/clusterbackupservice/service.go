// Package clusterbackupservice adapts the target-free backup wire to the RF3
// owner. Keeping it separate prevents the artifact grammar/repository from
// depending on the serving runtime.
package clusterbackupservice

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const AbsoluteMaxWorkspaceBytes = 64 << 20

type Owner interface {
	Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)
	ReadLinearizableSnapshot(context.Context, raftservice.LinearizableSnapshotRequest) (*raftservice.LinearizableSnapshotCut, error)
}

// AsOfSnapshotRequest requests one immutable target-free backup snapshot cut
// consistent at SnapshotTimestamp.
type AsOfSnapshotRequest struct {
	Fence             raftservice.ServingFence
	Capability        serviceauthz.Capability
	SnapshotTimestamp hlc.Timestamp
}

// AsOfSnapshotCut owns a pinned ReadSnapshot captured at or after
// SnapshotTimestamp together with its verified CutTimestamp (>=
// SnapshotTimestamp). When the snapshot holds changes above
// SnapshotTimestamp, AsOf pins the before-images that rewind every user
// relation to it; the export then contains no change committed after
// SnapshotTimestamp. CloseFunc releases both.
type AsOfSnapshotCut struct {
	Snapshot     *replicatedstate.ReadSnapshot
	AsOf         *replicatedstate.AsOfReadCut
	CutTimestamp hlc.Timestamp
	CloseFunc    func() error
}

// Close releases resources owned by cut. It is safe to call on a nil receiver.
func (cut *AsOfSnapshotCut) Close() error {
	if cut == nil || cut.CloseFunc == nil {
		return nil
	}
	return cut.CloseFunc()
}

// AsOfSnapshotOwner is an optional extension of Owner for capturing an exact
// historical snapshot at a coordinated HLC SnapshotTimestamp. Implementations
// must fail closed when history at SnapshotTimestamp is unavailable/pruned or
// not yet closed, and must never silently fall back to latest state.
type AsOfSnapshotOwner interface {
	ReadSnapshotAsOf(context.Context, AsOfSnapshotRequest) (*AsOfSnapshotCut, error)
}

// ClockOwner is an optional extension of Owner for reporting a group's
// replicated HLC clock and AS OF history floor during clock probes.
type ClockOwner interface {
	ReadBackupClock(context.Context, raftmember.GroupKey, raftservice.ServingState) (clusterbackup.ClockProbeResult, error)
}

type AuthorizeFunc func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool

type Options struct {
	Owner Owner
	// ReadSnapshotAsOf optionally supplies the historical snapshot reader for
	// v2 consistent backup requests with a non-zero SnapshotTimestamp. When
	// nil, Service checks whether Owner implements AsOfSnapshotOwner. If
	// neither is available, non-zero SnapshotTimestamp requests fail closed
	// with clusterbackup.ErrConsistentHistoryUnavailable.
	ReadSnapshotAsOf func(context.Context, AsOfSnapshotRequest) (*AsOfSnapshotCut, error)
	// ReadClock optionally supplies the HLC clock reader for VBBACKCK clock
	// probes and v2 CutTimestamp reporting. When nil, Service checks whether
	// Owner implements ClockOwner and otherwise reads CommitClock and
	// ClosedTimestamp from Owner.Probe.
	ReadClock                   func(context.Context, raftmember.GroupKey, raftservice.ServingState) (clusterbackup.ClockProbeResult, error)
	Authorize                   AuthorizeFunc
	ReadDeadline, WriteDeadline rafttransport.DeadlineFunc
	ChunkBytes                  int
	MaxConcurrent               int
	// BytesPerSecond and BurstBytes optionally cap aggregate backup streaming
	// bandwidth emitted by this shard service.
	BytesPerSecond int64
	BurstBytes     int64
}

type Metrics struct {
	Requests, Faults, LogicalArtifactBytes, SnapshotScanBytes uint64
}

type linearizableSnapshotCut interface {
	Snapshot() *replicatedstate.ReadSnapshot
	Close() error
}

type Service struct {
	options              Options
	readLinearizableHook func(context.Context, raftservice.LinearizableSnapshotRequest) (linearizableSnapshotCut, error)
	tokens               chan struct{}
	limiter              *clusterbackup.RateLimiter
	pool                 sync.Pool
	request              atomic.Uint64
	faults               atomic.Uint64
	logical              atomic.Uint64
	scanned              atomic.Uint64
}

func (service *Service) readLinearizableSnapshot(
	ctx context.Context,
	request raftservice.LinearizableSnapshotRequest,
) (linearizableSnapshotCut, error) {
	if service.readLinearizableHook != nil {
		return service.readLinearizableHook(ctx, request)
	}
	return service.options.Owner.ReadLinearizableSnapshot(ctx, request)
}

func New(options Options) (*Service, error) {
	if options.Owner == nil || options.Authorize == nil || options.ReadDeadline == nil ||
		options.WriteDeadline == nil || options.MaxConcurrent <= 0 || options.MaxConcurrent > 64 ||
		options.ChunkBytes <= 0 || options.ChunkBytes > AbsoluteMaxWorkspaceBytes/options.MaxConcurrent {
		return nil, clusterbackup.ErrLiveBackup
	}
	if err := replicatedstate.ValidateSnapshotArtifactOptions(replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: options.ChunkBytes, PayloadBuffer: make([]byte, 0, options.ChunkBytes)}); err != nil {
		return nil, errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	return &Service{
		options: options,
		tokens:  make(chan struct{}, options.MaxConcurrent),
		limiter: clusterbackup.NewRateLimiter(options.BytesPerSecond, options.BurstBytes),
	}, nil
}

func (service *Service) Metrics() Metrics {
	if service == nil {
		return Metrics{}
	}
	return Metrics{Requests: service.request.Load(), Faults: service.faults.Load(),
		LogicalArtifactBytes: service.logical.Load(), SnapshotScanBytes: service.scanned.Load()}
}

func (service *Service) Serve(ctx context.Context, connection rafttransport.PeerConnection) (resultErr error) {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl {
		if connection != nil {
			_ = connection.Close()
		}
		return clusterbackup.ErrLiveBackup
	}
	service.request.Add(1)
	defer func() {
		if resultErr != nil {
			service.faults.Add(1)
		}
	}()
	defer connection.Close()
	stopCancel := context.AfterFunc(ctx, func() {
		_ = connection.SetDeadline(time.Now())
		_ = connection.Close()
	})
	defer stopCancel()
	if err := connection.SetReadDeadline(service.options.ReadDeadline()); err != nil {
		return err
	}
	var discriminator [8]byte
	if _, err := io.ReadFull(connection, discriminator[:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	switch discriminator {
	case clusterbackup.LiveRequestDiscriminator():
		return service.serveLiveV1(ctx, connection, discriminator)
	case clusterbackup.ConsistentLiveRequestDiscriminator():
		return service.serveConsistentV2(ctx, connection, discriminator)
	case clusterbackup.ClockProbeRequestDiscriminator():
		return service.serveClockProbe(ctx, connection, discriminator)
	default:
		return clusterbackup.ErrLiveBackup
	}
}

func (service *Service) serveLiveV1(
	ctx context.Context,
	connection rafttransport.PeerConnection,
	discriminator [8]byte,
) error {
	var raw [clusterbackup.LiveRequestBytes]byte
	copy(raw[:8], discriminator[:])
	if _, err := io.ReadFull(connection, raw[8:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	request, err := clusterbackup.OpenLiveRequest(raw[:])
	if err != nil || !service.options.Authorize(connection.PeerIdentity(), request) {
		return clusterbackup.ErrLiveBackup
	}
	writer := deadlineWriter{ctx: ctx, connection: connection, deadline: service.options.WriteDeadline}
	if !service.admitStream(&writer, request.Operation) {
		return clusterbackup.ErrSourceBusy
	}
	defer service.releaseStream()
	pooled, workspace := service.acquireWorkspace()
	defer service.releaseWorkspace(pooled)
	state, err := service.options.Owner.Probe(ctx, request.Group)
	if err != nil || state.Identity.MemberID != request.SourceMember {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	cut, err := service.readLinearizableSnapshot(ctx, raftservice.LinearizableSnapshotRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityBackup})
	if err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	defer cut.Close()
	groupCut, _, err := clusterbackup.ExportLinearizableGroupCut(io.Discard, cut.Snapshot(), request.Group,
		request.SourceMember, service.options.ChunkBytes, workspace)
	if err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	response := clusterbackup.AppendLiveResponse(request.Operation, groupCut)
	if _, err = writer.Write(response[:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	streamDst := clusterbackup.ThrottleWriter(ctx, &writer, service.limiter)
	replayed, _, err := clusterbackup.ExportLinearizableGroupCut(streamDst, cut.Snapshot(), request.Group,
		request.SourceMember, service.options.ChunkBytes, workspace)
	if err != nil || replayed != groupCut {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	service.logical.Add(groupCut.ArtifactBytes)
	service.scanned.Add(groupCut.ArtifactBytes * 2)
	return nil
}

func (service *Service) serveClockProbe(
	ctx context.Context,
	connection rafttransport.PeerConnection,
	discriminator [8]byte,
) error {
	var raw [clusterbackup.ClockProbeRequestBytes]byte
	copy(raw[:8], discriminator[:])
	if _, err := io.ReadFull(connection, raw[8:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	request, err := clusterbackup.OpenClockProbeRequest(raw[:])
	if err != nil || !service.options.Authorize(connection.PeerIdentity(), request) {
		return clusterbackup.ErrLiveBackup
	}
	writer := deadlineWriter{ctx: ctx, connection: connection, deadline: service.options.WriteDeadline}
	if !service.admitStream(&writer, request.Operation) {
		return clusterbackup.ErrSourceBusy
	}
	defer service.releaseStream()
	state, err := service.options.Owner.Probe(ctx, request.Group)
	if err != nil || state.Identity.MemberID != request.SourceMember {
		service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	result, err := service.readClock(ctx, request.Group, state)
	if err != nil || !result.Valid() {
		service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
		return errors.Join(clusterbackup.ErrConsistentTimestamp, err)
	}
	response, err := clusterbackup.AppendClockProbeResponse(request.Operation, result)
	if err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	if _, err = writer.Write(response[:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	return nil
}

func (service *Service) serveConsistentV2(
	ctx context.Context,
	connection rafttransport.PeerConnection,
	discriminator [8]byte,
) error {
	var raw [clusterbackup.ConsistentLiveRequestBytes]byte
	copy(raw[:8], discriminator[:])
	if _, err := io.ReadFull(connection, raw[8:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	request, err := clusterbackup.OpenConsistentLiveRequest(raw[:])
	if err != nil || !service.options.Authorize(connection.PeerIdentity(), request.LiveRequest) {
		return clusterbackup.ErrLiveBackup
	}
	writer := deadlineWriter{ctx: ctx, connection: connection, deadline: service.options.WriteDeadline}
	if !service.admitStream(&writer, request.Operation) {
		return clusterbackup.ErrSourceBusy
	}
	defer service.releaseStream()
	pooled, workspace := service.acquireWorkspace()
	defer service.releaseWorkspace(pooled)
	state, err := service.options.Owner.Probe(ctx, request.Group)
	if err != nil || state.Identity.MemberID != request.SourceMember {
		service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}

	var snapshot *replicatedstate.ReadSnapshot
	var asOf *replicatedstate.AsOfReadCut
	var cutTimestamp hlc.Timestamp
	var closeCut func() error

	if request.SnapshotTimestamp.IsEmpty() {
		cut, snapErr := service.readLinearizableSnapshot(ctx, raftservice.LinearizableSnapshotRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityBackup})
		if snapErr != nil {
			service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
			return errors.Join(clusterbackup.ErrLiveBackup, snapErr)
		}
		snapshot = cut.Snapshot()
		closeCut = cut.Close
		cutTimestamp = snapshot.Publication().CommitClock
		if cutTimestamp.IsEmpty() {
			cutTimestamp = state.Status.CommitClock
		}
		if cutTimestamp.IsEmpty() {
			if clockResult, clockErr := service.readClock(ctx, request.Group, state); clockErr == nil && clockResult.Valid() {
				cutTimestamp = clockResult.CommitClock
			}
		}
		if cutTimestamp.IsEmpty() {
			_ = closeCut()
			service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
			return clusterbackup.ErrConsistentTimestamp
		}
	} else {
		asOfReader := service.resolveAsOfReader()
		if asOfReader == nil {
			service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorHistoryUnavailable, hlc.Timestamp{})
			return clusterbackup.ErrConsistentHistoryUnavailable
		}
		asOfCut, asOfErr := asOfReader(ctx, AsOfSnapshotRequest{
			Fence:             state.Fence(),
			Capability:        serviceauthz.CapabilityBackup,
			SnapshotTimestamp: request.SnapshotTimestamp,
		})
		if asOfErr != nil {
			code, floor := classifyConsistentError(asOfErr)
			service.writeConsistentRefusal(&writer, request.Operation, code, floor)
			return errors.Join(clusterbackup.ErrConsistentTimestamp, asOfErr)
		}
		if asOfCut == nil || asOfCut.Snapshot == nil || asOfCut.CutTimestamp.IsEmpty() ||
			asOfCut.CutTimestamp.Less(request.SnapshotTimestamp) {
			if asOfCut != nil {
				_ = asOfCut.Close()
			}
			service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorTimestampNotClosed, hlc.Timestamp{})
			return clusterbackup.ErrConsistentTimestamp
		}
		snapshot = asOfCut.Snapshot
		asOf = asOfCut.AsOf
		cutTimestamp = asOfCut.CutTimestamp
		closeCut = asOfCut.Close
	}
	defer func() {
		if closeCut != nil {
			_ = closeCut()
		}
	}()

	groupCut, _, err := clusterbackup.ExportGroupCutAsOf(io.Discard, snapshot, asOf, request.Group,
		request.SourceMember, service.options.ChunkBytes, workspace)
	if err != nil {
		service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	consistentCut := clusterbackup.ConsistentGroupCut{
		Cut:               groupCut,
		SnapshotTimestamp: request.SnapshotTimestamp,
		CutTimestamp:      cutTimestamp,
	}
	response, err := clusterbackup.AppendConsistentLiveResponse(request.Operation, consistentCut)
	if err != nil {
		service.writeConsistentRefusal(&writer, request.Operation, clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{})
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	if _, err = writer.Write(response[:]); err != nil {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	streamDst := clusterbackup.ThrottleWriter(ctx, &writer, service.limiter)
	replayed, _, err := clusterbackup.ExportGroupCutAsOf(streamDst, snapshot, asOf, request.Group,
		request.SourceMember, service.options.ChunkBytes, workspace)
	if err != nil || replayed != groupCut {
		return errors.Join(clusterbackup.ErrLiveBackup, err)
	}
	service.logical.Add(groupCut.ArtifactBytes)
	service.scanned.Add(groupCut.ArtifactBytes * 2)
	return nil
}

// admitStream takes one of the process's backup stream slots. When all are
// in use it answers with a typed busy refusal, before any artifact byte, so
// the coordinator waits and retries the same request instead of failing.
func (service *Service) admitStream(writer *deadlineWriter, operation [sha256.Size]byte) bool {
	select {
	case service.tokens <- struct{}{}:
		return true
	default:
		service.writeConsistentRefusal(writer, operation, clusterbackup.ConsistentErrorSourceBusy, hlc.Timestamp{})
		return false
	}
}

func (service *Service) releaseStream() { <-service.tokens }

func (service *Service) acquireWorkspace() (*[]byte, []byte) {
	// The pool holds *[]byte so retrieved headers never box on Put: the
	// pointer cycles pool-to-pool while only the header bytes copy.
	pooled, _ := service.pool.Get().(*[]byte)
	if pooled == nil {
		pooled = new([]byte)
	}
	workspace := *pooled
	if cap(workspace) < service.options.ChunkBytes {
		workspace = make([]byte, 0, service.options.ChunkBytes)
	}
	workspace = workspace[:0]
	*pooled = workspace
	return pooled, workspace
}

func (service *Service) releaseWorkspace(pooled *[]byte) {
	// Prevent retaining oversized workspaces in the pool indefinitely.
	if cap(*pooled) > service.options.ChunkBytes*2 {
		*pooled = nil
	}
	service.pool.Put(pooled)
}

func (service *Service) resolveAsOfReader() func(context.Context, AsOfSnapshotRequest) (*AsOfSnapshotCut, error) {
	if service.options.ReadSnapshotAsOf != nil {
		return service.options.ReadSnapshotAsOf
	}
	if owner, ok := service.options.Owner.(AsOfSnapshotOwner); ok {
		return owner.ReadSnapshotAsOf
	}
	return nil
}

func (service *Service) readClock(
	ctx context.Context,
	group raftmember.GroupKey,
	state raftservice.ServingState,
) (clusterbackup.ClockProbeResult, error) {
	if service.options.ReadClock != nil {
		return service.options.ReadClock(ctx, group, state)
	}
	if owner, ok := service.options.Owner.(ClockOwner); ok {
		return owner.ReadBackupClock(ctx, group, state)
	}
	return clusterbackup.ClockProbeResult{
		CommitClock:     state.Status.CommitClock,
		ClosedTimestamp: state.Status.ClosedTimestamp,
	}, nil
}

func (service *Service) writeConsistentRefusal(
	writer *deadlineWriter,
	operation [sha256.Size]byte,
	code clusterbackup.ConsistentErrorCode,
	floor hlc.Timestamp,
) {
	frame, err := clusterbackup.AppendConsistentLiveErrorResponse(operation, code, floor)
	if err != nil {
		return
	}
	_, _ = writer.Write(frame[:])
}

func classifyConsistentError(err error) (clusterbackup.ConsistentErrorCode, hlc.Timestamp) {
	var unavail *replicatedstate.AsOfHistoryUnavailableError
	if errors.As(err, &unavail) {
		return clusterbackup.ConsistentErrorHistoryUnavailable, unavail.Floor
	}
	if errors.Is(err, replicatedstate.ErrAsOfHistoryUnavailable) ||
		errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) {
		return clusterbackup.ConsistentErrorHistoryUnavailable, hlc.Timestamp{}
	}
	if errors.Is(err, replicatedstate.ErrAsOfNotClosed) ||
		errors.Is(err, raftservice.ErrReadCutNotClosed) ||
		errors.Is(err, clusterbackup.ErrConsistentTimestampNotClosed) {
		return clusterbackup.ConsistentErrorTimestampNotClosed, hlc.Timestamp{}
	}
	return clusterbackup.ConsistentErrorSnapshotUnavailable, hlc.Timestamp{}
}

type deadlineWriter struct {
	ctx        context.Context
	connection rafttransport.PeerConnection
	deadline   rafttransport.DeadlineFunc
}

func (writer *deadlineWriter) Write(raw []byte) (int, error) {
	if writer.ctx != nil {
		if cause := context.Cause(writer.ctx); cause != nil {
			return 0, cause
		}
	}
	if err := writer.connection.SetWriteDeadline(writer.deadline()); err != nil {
		return 0, err
	}
	for offset := 0; offset < len(raw); {
		if writer.ctx != nil {
			if cause := context.Cause(writer.ctx); cause != nil {
				return offset, cause
			}
		}
		n, err := writer.connection.Write(raw[offset:])
		if n > 0 {
			offset += n
		}
		if err != nil {
			return offset, err
		}
		if n == 0 {
			return offset, io.ErrNoProgress
		}
	}
	return len(raw), nil
}

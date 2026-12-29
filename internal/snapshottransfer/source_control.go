package snapshottransfer

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

var (
	ErrSourceControl        = errors.New("snapshottransfer: invalid source export control request")
	ErrSourceUnauthorized   = errors.New("snapshottransfer: source export control is not authorized")
	ErrSourceMissing        = errors.New("snapshottransfer: source export operation is missing")
	ErrSourceConflict       = errors.New("snapshottransfer: source export operation conflicts")
	ErrSourceOutcomeUnknown = errors.New("snapshottransfer: source export outcome is unknown")
	// ErrSourceNotCaughtUp is a transient refusal: the donor replica has not
	// yet applied the membership named by the request.
	ErrSourceNotCaughtUp = errors.New("snapshottransfer: source replica has not applied the requested membership")
)

// SourceControlRequestDiscriminator identifies this fixed grammar on the
// shared authenticated shard-control listener.
func SourceControlRequestDiscriminator() [8]byte { return sourceRequestMagic }

const (
	SourceControlRequestBytes    = 216
	SourceControlResponseBytes   = 336
	AbsoluteMaxSourceConcurrency = 256
)

var (
	sourceRequestMagic  = [8]byte{'V', 'B', 'S', 'R', 'E', 'Q', 0, 0}
	sourceResponseMagic = [8]byte{'V', 'B', 'S', 'R', 'E', 'S', 0, 0}
)

type SourceControlState uint8

const (
	SourceControlRunning SourceControlState = iota + 1
	SourceControlComplete
	SourceControlReleased
)

type sourceControlCommand uint8

const (
	_ sourceControlCommand = iota
	sourceControlRelease
	sourceControlAbandon
)

// SourceControlRequest is the immutable identity of one journaled replica-move
// snapshot action. ReplicaSetVersion selects the exact learner-bearing Raft
// publication; an exporter must never substitute a later publication.
type SourceControlRequest struct {
	Operation         [32]byte
	Step              [32]byte
	Group             raftmember.GroupKey
	SourceMember      uint64
	TargetMember      uint64
	TargetStore       [16]byte
	TargetIncarnation uint64
	ReplicaSetVersion uint64
	SourceNode        rafttransport.NodeID
}

type SourceControlRecord struct {
	Request    SourceControlRequest
	Revision   uint64
	State      SourceControlState
	Descriptor Descriptor
}

// SourceControlJournal must durably publish before returning nil. A failed
// publication may have committed; the service resolves that uncertainty with
// an exact read before returning.
type SourceControlJournal interface {
	ReadSourceExport(context.Context, [32]byte) (SourceControlRecord, error)
	PublishSourceExport(context.Context, uint64, SourceControlRecord) error
}

// SourceControlExporter is the narrow adapter around ExportPinnedSnapshot and
// its durable Repository. Observe must find an artifact previously exported
// for the exact request, including after process restart. Export must use an
// exact learner-bearing snapshot fence and the repository's resumable cursor.
type SourceControlExporter interface {
	ObserveReplicaMoveSnapshot(context.Context, SourceControlRequest) (Descriptor, bool, error)
	ExportReplicaMoveSnapshot(context.Context, SourceControlRequest) (Descriptor, error)
	ReleaseReplicaMoveSnapshot(context.Context, SourceControlRequest, Descriptor) error
}

type SourceControlAbandoner interface {
	AbandonReplicaMoveSnapshot(context.Context, SourceControlRequest, ArtifactAbandonmentWitness) error
}

// SourceExportPlanProvider owns source-specific Raft ReadIndex fencing,
// immutable-cut retention, and durable artifact discovery. Release returns
// temporary plan resources; Finalize ends the provider's pin only after
// publication or records a terminal permanent error.
type SourceExportPlanProvider interface {
	ObserveSourceExport(context.Context, SourceControlRequest) (Descriptor, bool, error)
	PinSourceExport(context.Context, SourceControlRequest) (SourceExportPlan, error)
	ReleaseSourceExport(context.Context, SourceControlRequest, Descriptor) error
}

// PinnedSourceControlExporter is the concrete bounded adapter to
// ExportPinnedSnapshot. It prevents command handlers from growing a second
// snapshot encoding/export implementation.
type PinnedSourceControlExporter struct{ Provider SourceExportPlanProvider }

func (exporter PinnedSourceControlExporter) ObserveReplicaMoveSnapshot(
	ctx context.Context,
	request SourceControlRequest,
) (Descriptor, bool, error) {
	if exporter.Provider == nil {
		return Descriptor{}, false, ErrSourceControl
	}
	return exporter.Provider.ObserveSourceExport(ctx, request)
}

func (exporter PinnedSourceControlExporter) ExportReplicaMoveSnapshot(
	ctx context.Context,
	request SourceControlRequest,
) (Descriptor, error) {
	if exporter.Provider == nil || ctx == nil || !validSourceControlRequest(request) {
		return Descriptor{}, ErrSourceControl
	}
	plan, err := exporter.Provider.PinSourceExport(ctx, request)
	if err != nil {
		return Descriptor{}, err
	}
	defer func() {
		if plan.Release != nil {
			plan.Release()
		}
	}()
	if plan.Snapshot == nil {
		return Descriptor{}, ErrSourceControl
	}
	if plan.Group != request.Group || plan.SourceMember != request.SourceMember ||
		plan.TargetMember != request.TargetMember || plan.TargetStore != request.TargetStore ||
		plan.TargetIncarnation != request.TargetIncarnation ||
		plan.ExpectedFence.ReplicaSetVersion != request.ReplicaSetVersion {
		err = ErrSourceConflict
		if plan.Finalize != nil {
			err = errors.Join(err, plan.Finalize(err))
		}
		return Descriptor{}, err
	}
	descriptor, _, err := ExportPinnedSnapshot(plan)
	if err != nil {
		// Cancellation or an IO error can arrive after the repository has
		// durably published the artifact. Settle that exact descriptor before
		// deciding whether the provider still owns a resumable cut.
		if descriptor.Valid() {
			_, complete, settleErr := plan.Repository.Offset(descriptor)
			if settleErr == nil && complete {
				if plan.Finalize != nil {
					if completeErr := plan.Finalize(nil); completeErr != nil {
						return descriptor, errors.Join(err, completeErr)
					}
				}
				if cause := context.Cause(ctx); cause != nil {
					return descriptor, cause
				}
				return descriptor, nil
			}
		}
		if plan.Finalize != nil {
			err = errors.Join(err, plan.Finalize(err))
		}
		return descriptor, err
	}
	if plan.Finalize != nil {
		if err = plan.Finalize(nil); err != nil {
			return Descriptor{}, err
		}
	}
	if cause := context.Cause(ctx); cause != nil {
		// The repository may already be complete. Returning the cancellation is
		// intentionally outcome-unknown to the service, which observes it.
		return Descriptor{}, cause
	}
	return descriptor, nil
}

func (exporter PinnedSourceControlExporter) ReleaseReplicaMoveSnapshot(
	ctx context.Context,
	request SourceControlRequest,
	descriptor Descriptor,
) error {
	if exporter.Provider == nil || ctx == nil || !validSourceControlRequest(request) ||
		!descriptorMatchesSourceRequest(descriptor, request) {
		return ErrSourceControl
	}
	return exporter.Provider.ReleaseSourceExport(ctx, request, descriptor)
}

func (exporter PinnedSourceControlExporter) AbandonReplicaMoveSnapshot(
	ctx context.Context, request SourceControlRequest, witness ArtifactAbandonmentWitness,
) error {
	provider, ok := exporter.Provider.(interface {
		AbandonSourceExport(context.Context, SourceControlRequest, ArtifactAbandonmentWitness) error
	})
	if !ok {
		return ErrAbandonment
	}
	return provider.AbandonSourceExport(ctx, request, witness)
}

type SourceControlAuthorizeFunc func(rafttransport.PeerIdentity, SourceControlRequest) bool

type SourceControlOptions struct {
	Journal       SourceControlJournal
	Exporter      SourceControlExporter
	Authorize     SourceControlAuthorizeFunc
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
	MaxConcurrent int
}

// SourceControlService serves one command per authenticated shard-control
// stream. Fixed stripes serialize retries for the same operation and the
// semaphore bounds snapshot scans and repository IO across operations.
type SourceControlService struct {
	core      controlCore[SourceControlRequest, SourceControlRecord]
	exporter  SourceControlExporter
	authorize SourceControlAuthorizeFunc
}

func NewSourceControlService(options SourceControlOptions) (*SourceControlService, error) {
	if options.Journal == nil || options.Exporter == nil || options.Authorize == nil ||
		options.ReadDeadline == nil || options.WriteDeadline == nil ||
		options.MaxConcurrent <= 0 || options.MaxConcurrent > AbsoluteMaxSourceConcurrency {
		return nil, ErrSourceControl
	}
	return &SourceControlService{
		core: newControlCore(options.MaxConcurrent, options.ReadDeadline, options.WriteDeadline,
			controlCoreConfig[SourceControlRequest, SourceControlRecord]{
				invalidErr: ErrSourceControl, missingErr: ErrSourceMissing,
				conflictErr: ErrSourceConflict, outcomeErr: ErrSourceOutcomeUnknown,
				operationOf: func(r SourceControlRequest) [32]byte { return r.Operation },
				recordOp:    func(r SourceControlRecord) [32]byte { return r.Request.Operation },
				recordReq:   func(r SourceControlRecord) SourceControlRequest { return r.Request },
				validReq:    validSourceControlRequest,
				validRec:    validSourceControlRecord,
				newRunning: func(r SourceControlRequest) SourceControlRecord {
					return SourceControlRecord{Request: r, Revision: 1, State: SourceControlRunning}
				},
				readRec:    options.Journal.ReadSourceExport,
				publishRec: options.Journal.PublishSourceExport,
			}),
		exporter: options.Exporter, authorize: options.Authorize,
	}, nil
}

func (service *SourceControlService) Serve(ctx context.Context, connection rafttransport.PeerConnection) error {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl {
		return ErrSourceUnauthorized
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if err := setStreamDeadline(connection.SetReadDeadline, service.core.readDeadline, ErrSourceControl); err != nil {
		return err
	}
	command, request, err := readSourceControlCommand(connection)
	if err != nil {
		return err
	}
	if command == sourceControlAbandon {
		witness, witnessErr := readAbandonmentWitness(connection)
		if witnessErr != nil {
			return witnessErr
		}
		return service.serveAbandonCommand(ctx, connection, request, witness)
	}
	return service.serveCommand(ctx, connection, command, request)
}

func (service *SourceControlService) authorizeControlPeer(
	connection rafttransport.PeerConnection, request SourceControlRequest,
) bool {
	peer := connection.PeerIdentity()
	wantDomain := rafttransport.TrustDomain{
		ClusterID: request.Group.ClusterID, ClusterIncarnation: request.Group.ClusterIncarnation,
	}
	return peer.TrustDomain == wantDomain && service.authorize(peer, request)
}

func (service *SourceControlService) writeControlResponse(
	connection rafttransport.PeerConnection, record SourceControlRecord,
) error {
	return service.core.writeResponse(connection, func(w io.Writer) error {
		return WriteSourceControlResponse(w, record)
	})
}

func (service *SourceControlService) serveAuthorized(
	ctx context.Context, connection rafttransport.PeerConnection,
	request SourceControlRequest, validExtra bool, run func() (SourceControlRecord, error),
) error {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl ||
		!validExtra || !validSourceControlRequest(request) ||
		!service.authorizeControlPeer(connection, request) {
		return ErrSourceUnauthorized
	}
	record, err := run()
	if err != nil {
		return err
	}
	return service.writeControlResponse(connection, record)
}

func (service *SourceControlService) serveCommand(
	ctx context.Context, connection rafttransport.PeerConnection,
	command sourceControlCommand, request SourceControlRequest,
) error {
	return service.serveAuthorized(ctx, connection, request, command <= sourceControlRelease, func() (SourceControlRecord, error) {
		if command == sourceControlRelease {
			return service.Release(ctx, request)
		}
		return service.Execute(ctx, request)
	})
}

func (service *SourceControlService) serveAbandonCommand(
	ctx context.Context, connection rafttransport.PeerConnection, request SourceControlRequest,
	witness ArtifactAbandonmentWitness,
) error {
	return service.serveAuthorized(ctx, connection, request, witness.Valid(), func() (SourceControlRecord, error) {
		return service.Abandon(ctx, request, witness)
	})
}

// Execute records immutable intent before invoking the exporter. Unknown
// exporter outcomes are settled through Observe, and unknown journal outcomes
// are settled through an exact record read.
func (service *SourceControlService) Execute(ctx context.Context, request SourceControlRequest) (SourceControlRecord, error) {
	if service == nil {
		return SourceControlRecord{}, ErrSourceControl
	}
	return service.core.execute(ctx, request,
		func(r SourceControlRecord) bool {
			return r.State == SourceControlComplete || r.State == SourceControlReleased
		},
		func(record SourceControlRecord) (SourceControlRecord, uint64, error) {
			descriptor, found, err := service.exporter.ObserveReplicaMoveSnapshot(ctx, request)
			if err != nil {
				return SourceControlRecord{}, 0, err
			}
			if !found {
				if descriptor, err = service.exporter.ExportReplicaMoveSnapshot(ctx, request); err != nil {
					observed, ok, obsErr := service.exporter.ObserveReplicaMoveSnapshot(ctx, request)
					if obsErr != nil || !ok {
						return SourceControlRecord{}, 0, errors.Join(err, obsErr)
					}
					descriptor = observed
				}
			}
			if !descriptorMatchesSourceRequest(descriptor, request) {
				return SourceControlRecord{}, 0, ErrSourceConflict
			}
			return SourceControlRecord{Request: request, Revision: record.Revision + 1, State: SourceControlComplete, Descriptor: descriptor}, record.Revision, nil
		},
		nil,
	)
}

func (service *SourceControlService) retireRecord(
	ctx context.Context, request SourceControlRequest,
	precheck func(SourceControlRecord) (Descriptor, bool, error),
	action func(Descriptor) error,
	readErrWrap error,
) (SourceControlRecord, error) {
	stripe, err := service.core.acquire(request.Operation)
	if err != nil {
		return SourceControlRecord{}, err
	}
	defer service.core.release(stripe)
	record, err := service.core.cfg.readRec(ctx, request.Operation)
	if err != nil || !validSourceControlRecord(record) || record.Request != request {
		if readErrWrap != nil {
			return SourceControlRecord{}, errors.Join(err, readErrWrap)
		}
		if err != nil {
			return SourceControlRecord{}, err
		}
		return SourceControlRecord{}, ErrSourceConflict
	}
	desc, already, err := precheck(record)
	if err != nil || already {
		return record, err
	}
	if err = action(desc); err != nil {
		return SourceControlRecord{}, err
	}
	retired := SourceControlRecord{Request: request, Revision: record.Revision + 1, State: SourceControlReleased, Descriptor: desc}
	if err = service.core.publishExact(ctx, record.Revision, retired); err != nil {
		return SourceControlRecord{}, err
	}
	return retired, nil
}

// Release durably retires the exact completed export before updating the journal.
func (service *SourceControlService) Release(ctx context.Context, request SourceControlRequest) (SourceControlRecord, error) {
	if service == nil || ctx == nil || !validSourceControlRequest(request) {
		return SourceControlRecord{}, ErrSourceControl
	}
	if cause := context.Cause(ctx); cause != nil {
		return SourceControlRecord{}, cause
	}
	return service.retireRecord(ctx, request,
		func(r SourceControlRecord) (Descriptor, bool, error) {
			if r.State == SourceControlReleased {
				return r.Descriptor, true, nil
			}
			if r.State != SourceControlComplete {
				return Descriptor{}, false, ErrSourceConflict
			}
			return r.Descriptor, false, nil
		},
		func(d Descriptor) error { return service.exporter.ReleaseReplicaMoveSnapshot(ctx, request, d) },
		nil,
	)
}

// Abandon accepts no local timeout; only an exact replicated witness authorizes deletion.
func (service *SourceControlService) Abandon(ctx context.Context, request SourceControlRequest, witness ArtifactAbandonmentWitness) (SourceControlRecord, error) {
	if service == nil || ctx == nil || !validSourceControlRequest(request) || !witness.matchesRequest(request) {
		return SourceControlRecord{}, ErrAbandonment
	}
	abandoner, ok := service.exporter.(SourceControlAbandoner)
	if !ok {
		return SourceControlRecord{}, ErrAbandonment
	}
	return service.retireRecord(ctx, request,
		func(r SourceControlRecord) (Descriptor, bool, error) {
			if r.State == SourceControlReleased {
				if r.Descriptor != witness.Descriptor {
					return Descriptor{}, false, ErrSourceConflict
				}
				return r.Descriptor, true, nil
			}
			return witness.Descriptor, false, nil
		},
		func(Descriptor) error { return abandoner.AbandonReplicaMoveSnapshot(ctx, request, witness) },
		ErrSourceConflict,
	)
}

func (service *SourceControlService) Observe(ctx context.Context, operation [32]byte) (SourceControlRecord, error) {
	if service == nil {
		return SourceControlRecord{}, ErrSourceControl
	}
	return service.core.observe(ctx, operation)
}

func validSourceControlRequest(request SourceControlRequest) bool {
	return request.Operation != ([32]byte{}) && request.Step != ([32]byte{}) &&
		validGroupKey(request.Group) && request.SourceMember != 0 &&
		request.TargetMember != 0 && request.SourceMember != request.TargetMember &&
		request.TargetStore != ([16]byte{}) && request.TargetIncarnation != 0 &&
		request.ReplicaSetVersion != 0 && request.SourceNode != (rafttransport.NodeID{})
}

func validSourceControlRecord(record SourceControlRecord) bool {
	if !validSourceControlRequest(record.Request) || record.Revision == 0 ||
		record.State < SourceControlRunning || record.State > SourceControlReleased {
		return false
	}
	if record.State == SourceControlRunning {
		return record.Descriptor == (Descriptor{})
	}
	return descriptorMatchesSourceRequest(record.Descriptor, record.Request)
}

func descriptorMatchesSourceRequest(descriptor Descriptor, request SourceControlRequest) bool {
	return descriptor.Valid() && descriptor.Group == request.Group &&
		descriptor.SourceMember == request.SourceMember && descriptor.TargetMember == request.TargetMember &&
		descriptor.TargetStore == request.TargetStore &&
		descriptor.TargetIncarnation == request.TargetIncarnation &&
		descriptor.ReplicaSetVersion == request.ReplicaSetVersion
}

func AppendSourceControlRequest(dst []byte, request SourceControlRequest) ([]byte, error) {
	if !validSourceControlRequest(request) || len(dst) > math.MaxInt-SourceControlRequestBytes {
		return dst, ErrSourceControl
	}
	start := len(dst)
	dst = append(dst, make([]byte, SourceControlRequestBytes)...)
	b := dst[start:]
	appendControlRequestPrefix(b, sourceRequestMagic, request.Operation, request.Step)
	appendGroupKey(b[72:144], request.Group)
	binary.BigEndian.PutUint64(b[144:152], request.SourceMember)
	binary.BigEndian.PutUint64(b[152:160], request.TargetMember)
	copy(b[160:176], request.TargetStore[:])
	binary.BigEndian.PutUint64(b[176:184], request.TargetIncarnation)
	binary.BigEndian.PutUint64(b[184:192], request.ReplicaSetVersion)
	copy(b[192:208], request.SourceNode[:])
	// 208:216 is the required zero canonical tail.
	return dst, nil
}

func OpenSourceControlRequest(raw []byte) (SourceControlRequest, error) {
	if len(raw) != SourceControlRequestBytes || binary.BigEndian.Uint64(raw[208:216]) != 0 {
		return SourceControlRequest{}, ErrSourceControl
	}
	op, step, err := openControlRequestPrefix(raw, sourceRequestMagic, ErrSourceControl)
	if err != nil {
		return SourceControlRequest{}, err
	}
	request := SourceControlRequest{
		Operation: op, Step: step, Group: openGroupKey(raw[72:144]),
		SourceMember:      binary.BigEndian.Uint64(raw[144:152]),
		TargetMember:      binary.BigEndian.Uint64(raw[152:160]),
		TargetIncarnation: binary.BigEndian.Uint64(raw[176:184]),
		ReplicaSetVersion: binary.BigEndian.Uint64(raw[184:192]),
	}
	copy(request.TargetStore[:], raw[160:176])
	copy(request.SourceNode[:], raw[192:208])
	if !validSourceControlRequest(request) {
		return SourceControlRequest{}, ErrSourceControl
	}
	return request, nil
}

func appendSourceControlReleaseRequest(dst []byte, request SourceControlRequest) ([]byte, error) {
	dst, err := AppendSourceControlRequest(dst, request)
	if err != nil {
		return dst, err
	}
	dst[len(dst)-8] = byte(sourceControlRelease)
	return dst, nil
}

func appendSourceControlAbandonRequest(
	dst []byte, request SourceControlRequest, witness ArtifactAbandonmentWitness,
) ([]byte, error) {
	if !witness.matchesRequest(request) {
		return dst, ErrAbandonment
	}
	start := len(dst)
	dst, err := AppendSourceControlRequest(dst, request)
	if err != nil {
		return dst[:start], err
	}
	dst[len(dst)-8] = byte(sourceControlAbandon)
	dst, err = AppendAbandonmentWitness(dst, witness)
	if err != nil {
		return dst[:start], err
	}
	return dst, nil
}

func readAbandonmentWitness(reader io.Reader) (ArtifactAbandonmentWitness, error) {
	var raw [AbandonmentWitnessBytes]byte
	return readFixed(reader, raw[:], OpenAbandonmentWitness)
}

func readSourceControlCommand(reader io.Reader) (sourceControlCommand, SourceControlRequest, error) {
	var raw [SourceControlRequestBytes]byte
	if _, err := io.ReadFull(reader, raw[:]); err != nil {
		return 0, SourceControlRequest{}, err
	}
	return openSourceControlCommand(raw)
}

func openSourceControlCommand(raw [SourceControlRequestBytes]byte) (sourceControlCommand, SourceControlRequest, error) {
	command := sourceControlCommand(raw[208])
	if command > sourceControlAbandon || !allZero(raw[209:216]) {
		return 0, SourceControlRequest{}, ErrSourceControl
	}
	raw[208] = 0
	request, err := OpenSourceControlRequest(raw[:])
	return command, request, err
}

func ReadSourceControlRequest(reader io.Reader) (SourceControlRequest, error) {
	var raw [SourceControlRequestBytes]byte
	return readFixed(reader, raw[:], OpenSourceControlRequest)
}

func AppendSourceControlResponse(dst []byte, record SourceControlRecord) ([]byte, error) {
	if !validSourceControlRecord(record) ||
		(record.State != SourceControlComplete && record.State != SourceControlReleased) ||
		len(dst) > math.MaxInt-SourceControlResponseBytes {
		return dst, ErrSourceControl
	}
	start := len(dst)
	dst = append(dst, make([]byte, SourceControlResponseBytes)...)
	b := dst[start:]
	if err := appendControlResponsePrefix(b, sourceResponseMagic, byte(record.State),
		record.Revision, record.Request.Operation, record.Request.Step, record.Descriptor, ErrSourceControl); err != nil {
		return dst[:start], err
	}
	copy(b[controlResponsePrefixBytes:SourceControlResponseBytes], record.Request.SourceNode[:])
	return dst, nil
}

func OpenSourceControlResponse(raw []byte) (SourceControlRecord, error) {
	if len(raw) != SourceControlResponseBytes {
		return SourceControlRecord{}, ErrSourceControl
	}
	state, revision, operation, step, descriptor, err := openControlResponsePrefix(
		raw, sourceResponseMagic, func(s byte) bool {
			return s == byte(SourceControlComplete) || s == byte(SourceControlReleased)
		}, ErrSourceControl,
	)
	if err != nil {
		return SourceControlRecord{}, err
	}
	record := SourceControlRecord{
		State: SourceControlState(state), Revision: revision, Descriptor: descriptor,
		Request: SourceControlRequest{
			Operation: operation, Step: step, Group: descriptor.Group,
			SourceMember: descriptor.SourceMember, TargetMember: descriptor.TargetMember,
			TargetStore: descriptor.TargetStore, TargetIncarnation: descriptor.TargetIncarnation,
			ReplicaSetVersion: descriptor.ReplicaSetVersion,
		},
	}
	copy(record.Request.SourceNode[:], raw[controlResponsePrefixBytes:SourceControlResponseBytes])
	if !validSourceControlRecord(record) {
		return SourceControlRecord{}, ErrSourceControl
	}
	return record, nil
}

func ReadSourceControlResponse(reader io.Reader) (SourceControlRecord, error) {
	var raw [SourceControlResponseBytes]byte
	return readFixed(reader, raw[:], OpenSourceControlResponse)
}

func WriteSourceControlResponse(writer io.Writer, record SourceControlRecord) error {
	var raw [SourceControlResponseBytes]byte
	return writeEncoded(writer, raw[:], record, AppendSourceControlResponse)
}

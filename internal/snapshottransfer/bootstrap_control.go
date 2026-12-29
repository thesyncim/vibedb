package snapshottransfer

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
)

var (
	ErrBootstrapControl        = errors.New("snapshottransfer: invalid bootstrap control request")
	ErrBootstrapUnauthorized   = errors.New("snapshottransfer: bootstrap control is not authorized")
	ErrBootstrapMissing        = errors.New("snapshottransfer: bootstrap operation is missing")
	ErrBootstrapConflict       = errors.New("snapshottransfer: bootstrap operation conflicts")
	ErrBootstrapOutcomeUnknown = errors.New("snapshottransfer: bootstrap outcome is unknown")
)

const (
	BootstrapRequestBytes           = 8 + 32 + 32 + DescriptorBytes
	bootstrapResponseBase           = 468
	MaxBootstrapResponseBytes       = bootstrapResponseBase + 2*replication.MaxIdentityBytes
	AbsoluteMaxBootstrapConcurrency = 256
)

var (
	bootstrapRequestMagic  = [8]byte{'V', 'B', 'B', 'O', 'O', 'T', 0, 0}
	bootstrapResponseMagic = [8]byte{'V', 'B', 'B', 'R', 'E', 'S', 0, 0}
)

// BootstrapRequestDiscriminator identifies this fixed grammar when the cold
// learner shares its authenticated control listener with grant installation.
func BootstrapRequestDiscriminator() [8]byte { return bootstrapRequestMagic }

type BootstrapState uint8

const (
	BootstrapRunning BootstrapState = iota + 1
	BootstrapComplete
)

// BootstrapRequest is one immutable controller command. Operation identifies
// the durable move and Step identifies its exact reconciled action.
type BootstrapRequest struct {
	Operation  [32]byte
	Step       [32]byte
	Descriptor Descriptor
}

type BootstrapRecord struct {
	Request  BootstrapRequest
	Revision uint64
	State    BootstrapState
	Identity raftmember.RuntimeIdentity
}

// BootstrapJournal must make Publish durable before returning nil. A CAS
// mismatch returns ErrBootstrapConflict; an absent Read returns
// ErrBootstrapMissing. Implementations may return an outcome-unknown error:
// the service always re-reads and accepts only the exact desired record.
type BootstrapJournal interface {
	ReadBootstrap(context.Context, [32]byte) (BootstrapRecord, error)
	PublishBootstrap(context.Context, uint64, BootstrapRecord) error
}

type BootstrapReceiver interface {
	Receive(context.Context, rafttransport.NodeID, Descriptor) error
}

// BootstrapInstaller wraps InstallPublishedLearner and its post-crash
// observation. ObserveInstalled is mandatory so a crash after Host.Add but
// before terminal journal publication cannot cause a second unsafe install.
type BootstrapInstaller interface {
	ObserveInstalled(context.Context, Descriptor) (raftmember.RuntimeIdentity, bool, error)
	InstallPublishedLearner(context.Context, Descriptor) (raftmember.RuntimeIdentity, error)
}

type BootstrapArtifactReleaser interface {
	ReleaseInstalledArtifact(context.Context, BootstrapRequest, raftmember.RuntimeIdentity) error
}

type BootstrapArtifactReleaseFunc func(context.Context, BootstrapRequest, raftmember.RuntimeIdentity) error

func (f BootstrapArtifactReleaseFunc) ReleaseInstalledArtifact(
	ctx context.Context, request BootstrapRequest, identity raftmember.RuntimeIdentity,
) error {
	return f(ctx, request, identity)
}

type BootstrapAuthorizeFunc func(rafttransport.PeerIdentity, BootstrapRequest) bool
type BootstrapSourceNodeFunc func(Descriptor) (rafttransport.NodeID, bool)

type BootstrapControlOptions struct {
	Journal       BootstrapJournal
	Receiver      BootstrapReceiver
	Installer     BootstrapInstaller
	Releaser      BootstrapArtifactReleaser
	Authorize     BootstrapAuthorizeFunc
	SourceNode    BootstrapSourceNodeFunc
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
	MaxConcurrent int
}

// BootstrapControlService is a pre-Raft capability: it owns no Host and grants
// no serving authority. Fixed stripes serialize exact-operation retries while
// a bounded semaphore limits independent bootstrap work.
type BootstrapControlService struct {
	core          controlCore[BootstrapRequest, BootstrapRecord]
	receiver      BootstrapReceiver
	installer     BootstrapInstaller
	releaser      BootstrapArtifactReleaser
	authorize     BootstrapAuthorizeFunc
	sourceNode    BootstrapSourceNodeFunc
	receiverStats *Receiver
	requests      atomic.Uint64
	completions   atomic.Uint64
	faults        atomic.Uint64
	inflight      atomic.Uint64
}

// BootstrapMetrics is one detached, constant-size target-side bootstrap
// snapshot. Counters are monotonic; ResidentBytes and Inflight are gauges at
// the instant each field is loaded. It contains no borrowed mutable state.
type BootstrapMetrics struct {
	Requests      uint64
	Chunks        uint64
	Bytes         uint64
	Completions   uint64
	Faults        uint64
	ResidentBytes uint64
	Inflight      uint64
}

// Metrics returns the online bootstrap stages owned by this target. A custom
// BootstrapReceiver cannot expose chunk authority, so those transfer fields
// remain zero unless the service owns the package Receiver implementation.
func (service *BootstrapControlService) Metrics() BootstrapMetrics {
	if service == nil {
		return BootstrapMetrics{}
	}
	result := BootstrapMetrics{
		Requests: service.requests.Load(), Completions: service.completions.Load(),
		Faults: service.faults.Load(), Inflight: service.inflight.Load(),
	}
	if receiver := service.receiverStats; receiver != nil {
		result.Chunks = receiver.chunks.Load()
		result.Bytes = receiver.bytes.Load()
		result.ResidentBytes = uint64(cap(receiver.Workspace))
	}
	return result
}

func NewBootstrapControlService(options BootstrapControlOptions) (*BootstrapControlService, error) {
	if options.Journal == nil || options.Receiver == nil || options.Installer == nil || options.Releaser == nil ||
		options.Authorize == nil || options.SourceNode == nil || options.ReadDeadline == nil ||
		options.WriteDeadline == nil || options.MaxConcurrent <= 0 ||
		options.MaxConcurrent > AbsoluteMaxBootstrapConcurrency {
		return nil, ErrBootstrapControl
	}
	service := &BootstrapControlService{
		core: newControlCore(options.MaxConcurrent, options.ReadDeadline, options.WriteDeadline,
			controlCoreConfig[BootstrapRequest, BootstrapRecord]{
				invalidErr: ErrBootstrapControl, missingErr: ErrBootstrapMissing,
				conflictErr: ErrBootstrapConflict, outcomeErr: ErrBootstrapOutcomeUnknown,
				operationOf: func(r BootstrapRequest) [32]byte { return r.Operation },
				recordOp:    func(r BootstrapRecord) [32]byte { return r.Request.Operation },
				recordReq:   func(r BootstrapRecord) BootstrapRequest { return r.Request },
				validReq:    validBootstrapRequest,
				validRec:    validBootstrapRecord,
				newRunning: func(r BootstrapRequest) BootstrapRecord {
					return BootstrapRecord{Request: r, Revision: 1, State: BootstrapRunning}
				},
				readRec:    options.Journal.ReadBootstrap,
				publishRec: options.Journal.PublishBootstrap,
			}),
		receiver: options.Receiver, installer: options.Installer, releaser: options.Releaser,
		authorize: options.Authorize, sourceNode: options.SourceNode,
	}
	service.receiverStats, _ = options.Receiver.(*Receiver)
	return service, nil
}

// Serve handles exactly one fixed-width command on one already-authenticated
// shard-control stream and returns one bounded terminal observation.
func (service *BootstrapControlService) Serve(
	ctx context.Context,
	connection rafttransport.PeerConnection,
) (resultErr error) {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl {
		return ErrBootstrapUnauthorized
	}
	defer connection.Close()
	service.requests.Add(1)
	service.inflight.Add(1)
	defer func() {
		service.inflight.Add(^uint64(0))
		if resultErr != nil {
			service.faults.Add(1)
		} else {
			service.completions.Add(1)
		}
	}()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if err := setStreamDeadline(connection.SetReadDeadline, service.core.readDeadline, ErrBootstrapControl); err != nil {
		return err
	}
	request, err := ReadBootstrapRequest(connection)
	if err != nil {
		return err
	}
	return service.serveRequest(ctx, connection, request)
}

func (service *BootstrapControlService) serveRequest(
	ctx context.Context, connection rafttransport.PeerConnection, request BootstrapRequest,
) error {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl ||
		!validBootstrapRequest(request) || !service.authorize(connection.PeerIdentity(), request) {
		return ErrBootstrapUnauthorized
	}
	record, err := service.Execute(ctx, request)
	if err != nil {
		return err
	}
	return service.core.writeResponse(connection, func(w io.Writer) error {
		return WriteBootstrapResponse(w, record)
	})
}

// Execute durably records exact intent before network or install work. Every
// retry either resumes the same descriptor or returns the already-settled
// terminal identity.
func (service *BootstrapControlService) Execute(ctx context.Context, request BootstrapRequest) (BootstrapRecord, error) {
	if service == nil {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	return service.core.execute(ctx, request,
		func(r BootstrapRecord) bool { return r.State == BootstrapComplete },
		func(record BootstrapRecord) (BootstrapRecord, uint64, error) {
			installed, found, err := service.installer.ObserveInstalled(ctx, request.Descriptor)
			if err != nil {
				return BootstrapRecord{}, 0, err
			}
			if !found {
				source, ok := service.sourceNode(request.Descriptor)
				if !ok || source == (rafttransport.NodeID{}) {
					return BootstrapRecord{}, 0, ErrBootstrapUnauthorized
				}
				if err = service.receiver.Receive(ctx, source, request.Descriptor); err != nil {
					return BootstrapRecord{}, 0, err
				}
				if installed, err = service.installer.InstallPublishedLearner(ctx, request.Descriptor); err != nil {
					observed, ok, obsErr := service.installer.ObserveInstalled(ctx, request.Descriptor)
					if obsErr != nil || !ok {
						return BootstrapRecord{}, 0, errors.Join(err, obsErr)
					}
					installed = observed
				}
			}
			if !runtimeMatchesDescriptor(installed, request.Descriptor) {
				return BootstrapRecord{}, 0, ErrBootstrapConflict
			}
			return BootstrapRecord{Request: request, Revision: record.Revision + 1, State: BootstrapComplete, Identity: installed}, record.Revision, nil
		},
		func(r BootstrapRecord) error {
			return service.releaser.ReleaseInstalledArtifact(ctx, request, r.Identity)
		},
	)
}

func (service *BootstrapControlService) Observe(
	ctx context.Context,
	operation [32]byte,
) (BootstrapRecord, error) {
	if service == nil {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	return service.core.observe(ctx, operation)
}

func validBootstrapRequest(request BootstrapRequest) bool {
	return request.Operation != ([32]byte{}) && request.Step != ([32]byte{}) &&
		request.Descriptor.Valid()
}

func validBootstrapRecord(record BootstrapRecord) bool {
	if !validBootstrapRequest(record.Request) || record.Revision == 0 ||
		record.State < BootstrapRunning || record.State > BootstrapComplete {
		return false
	}
	if record.State == BootstrapRunning {
		return record.Identity == (raftmember.RuntimeIdentity{})
	}
	return runtimeMatchesDescriptor(record.Identity, record.Request.Descriptor)
}

func runtimeMatchesDescriptor(identity raftmember.RuntimeIdentity, descriptor Descriptor) bool {
	return runtimeIdentityValid(identity) && identity.Group == descriptor.Group &&
		identity.MemberID == descriptor.TargetMember && identity.StoreID == descriptor.TargetStore &&
		identity.NodeIncarnation == descriptor.TargetIncarnation
}

// AppendBootstrapRequest appends the sole canonical request grammar.
func AppendBootstrapRequest(dst []byte, request BootstrapRequest) ([]byte, error) {
	if !validBootstrapRequest(request) || len(dst) > math.MaxInt-BootstrapRequestBytes {
		return dst, ErrBootstrapControl
	}
	start := len(dst)
	dst = append(dst, make([]byte, BootstrapRequestBytes)...)
	appendControlRequestPrefix(dst[start:], bootstrapRequestMagic, request.Operation, request.Step)
	encoded, err := AppendDescriptor(dst[start+72:start+72], request.Descriptor)
	if err != nil || len(encoded) != DescriptorBytes {
		return dst[:start], errors.Join(ErrBootstrapControl, err)
	}
	return dst, nil
}

func OpenBootstrapRequest(raw []byte) (BootstrapRequest, error) {
	if len(raw) != BootstrapRequestBytes {
		return BootstrapRequest{}, ErrBootstrapControl
	}
	op, step, err := openControlRequestPrefix(raw, bootstrapRequestMagic, ErrBootstrapControl)
	if err != nil {
		return BootstrapRequest{}, err
	}
	descriptor, err := OpenDescriptor(raw[72:])
	request := BootstrapRequest{Operation: op, Step: step, Descriptor: descriptor}
	if err != nil || !validBootstrapRequest(request) {
		return BootstrapRequest{}, errors.Join(ErrBootstrapControl, err)
	}
	return request, nil
}

func ReadBootstrapRequest(reader io.Reader) (BootstrapRequest, error) {
	var raw [BootstrapRequestBytes]byte
	return readFixed(reader, raw[:], OpenBootstrapRequest)
}

func WriteBootstrapRequest(writer io.Writer, request BootstrapRequest) error {
	var raw [BootstrapRequestBytes]byte
	return writeEncoded(writer, raw[:], request, AppendBootstrapRequest)
}

func AppendBootstrapResponse(dst []byte, record BootstrapRecord) ([]byte, error) {
	if !validBootstrapRecord(record) || record.State != BootstrapComplete {
		return dst, ErrBootstrapControl
	}
	identity := record.Identity
	length := bootstrapResponseBase + len(identity.Distribution) + len(identity.Shard)
	if len(dst) > math.MaxInt-length {
		return dst, ErrBound
	}
	start := len(dst)
	dst = append(dst, make([]byte, length)...)
	b := dst[start:]
	if err := appendControlResponsePrefix(b, bootstrapResponseMagic, byte(record.State),
		record.Revision, record.Request.Operation, record.Request.Step, record.Request.Descriptor, ErrBootstrapControl); err != nil {
		return dst[:start], err
	}
	appendLenPrefixedRuntimeIdentity(b[controlResponsePrefixBytes:], identity)
	return dst, nil
}

func OpenBootstrapResponse(raw []byte) (BootstrapRecord, error) {
	if len(raw) < bootstrapResponseBase || len(raw) > MaxBootstrapResponseBytes {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	_, revision, operation, step, descriptor, err := openControlResponsePrefix(
		raw, bootstrapResponseMagic, func(s byte) bool { return s == byte(BootstrapComplete) }, ErrBootstrapControl,
	)
	if err != nil {
		return BootstrapRecord{}, err
	}
	identity, err := openLenPrefixedRuntimeIdentity(raw[controlResponsePrefixBytes:], ErrBootstrapControl)
	if err != nil {
		return BootstrapRecord{}, err
	}
	record := BootstrapRecord{
		Request:  BootstrapRequest{Operation: operation, Step: step, Descriptor: descriptor},
		Revision: revision, State: BootstrapComplete, Identity: identity,
	}
	if !validBootstrapRecord(record) {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	return record, nil
}

func ReadBootstrapResponse(reader io.Reader) (BootstrapRecord, error) {
	var prefix [bootstrapResponseBase]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return BootstrapRecord{}, err
	}
	distributionBytes := int(binary.BigEndian.Uint16(prefix[464:466]))
	shardBytes := int(binary.BigEndian.Uint16(prefix[466:468]))
	if distributionBytes > replication.MaxIdentityBytes || shardBytes > replication.MaxIdentityBytes {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	raw := make([]byte, bootstrapResponseBase+distributionBytes+shardBytes)
	copy(raw, prefix[:])
	if _, err := io.ReadFull(reader, raw[bootstrapResponseBase:]); err != nil {
		return BootstrapRecord{}, err
	}
	return OpenBootstrapResponse(raw)
}

func WriteBootstrapResponse(writer io.Writer, record BootstrapRecord) error {
	var raw [MaxBootstrapResponseBytes]byte
	return writeEncoded(writer, raw[:], record, AppendBootstrapResponse)
}

func appendLenPrefixedRuntimeIdentity(dst []byte, identity raftmember.RuntimeIdentity) {
	appendGroupKey(dst[0:72], identity.Group)
	binary.BigEndian.PutUint64(dst[72:80], identity.AllocationGeneration)
	binary.BigEndian.PutUint64(dst[80:88], identity.MemberID)
	copy(dst[88:104], identity.StoreID[:])
	binary.BigEndian.PutUint64(dst[104:112], identity.NodeIncarnation)
	copy(dst[112:144], identity.RelationManifestDigest[:])
	binary.BigEndian.PutUint16(dst[144:146], uint16(len(identity.Distribution)))
	binary.BigEndian.PutUint16(dst[146:148], uint16(len(identity.Shard)))
	cursor := 148
	cursor += copy(dst[cursor:], identity.Distribution)
	copy(dst[cursor:], identity.Shard)
}

func openLenPrefixedRuntimeIdentity(src []byte, invalidErr error) (raftmember.RuntimeIdentity, error) {
	if len(src) < 148 {
		return raftmember.RuntimeIdentity{}, invalidErr
	}
	distributionBytes := int(binary.BigEndian.Uint16(src[144:146]))
	shardBytes := int(binary.BigEndian.Uint16(src[146:148]))
	if distributionBytes == 0 || shardBytes == 0 ||
		distributionBytes > replication.MaxIdentityBytes || shardBytes > replication.MaxIdentityBytes ||
		len(src) != 148+distributionBytes+shardBytes {
		return raftmember.RuntimeIdentity{}, invalidErr
	}
	identity := raftmember.RuntimeIdentity{
		Group:                openGroupKey(src[0:72]),
		AllocationGeneration: binary.BigEndian.Uint64(src[72:80]),
		MemberID:             binary.BigEndian.Uint64(src[80:88]),
		NodeIncarnation:      binary.BigEndian.Uint64(src[104:112]),
		Distribution:         string(src[148 : 148+distributionBytes]),
		Shard:                string(src[148+distributionBytes:]),
	}
	copy(identity.StoreID[:], src[88:104])
	copy(identity.RelationManifestDigest[:], src[112:144])
	return identity, nil
}

func runtimeIdentityValid(identity raftmember.RuntimeIdentity) bool {
	return identity.Group != (raftmember.GroupKey{}) && identity.AllocationGeneration != 0 &&
		identity.MemberID != 0 && identity.StoreID != ([16]byte{}) && identity.NodeIncarnation != 0 &&
		identity.RelationManifestDigest != ([32]byte{}) && identity.Distribution != "" && identity.Shard != "" &&
		len(identity.Distribution) <= replication.MaxIdentityBytes && len(identity.Shard) <= replication.MaxIdentityBytes &&
		utf8.ValidString(identity.Distribution) && utf8.ValidString(identity.Shard) &&
		!strings.ContainsRune(identity.Distribution, 0) && !strings.ContainsRune(identity.Shard, 0)
}

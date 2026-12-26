// Package replicaaction exposes the two mutating shard-control operations used
// after replica catch-up: ownership transition and retired-source closure.
// Every request is fixed-grammar, authenticated, bounded, and durably journaled
// before it can reach the serialized raftservice Owner.
package replicaaction

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

var (
	ErrControl        = errors.New("replicaaction: invalid control request")
	ErrUnauthorized   = errors.New("replicaaction: control request is not authorized")
	ErrConflict       = errors.New("replicaaction: durable request identity conflicts")
	ErrMissing        = errors.New("replicaaction: durable request is missing")
	ErrOutcomeUnknown = errors.New("replicaaction: control outcome is unknown")
	ErrBound          = errors.New("replicaaction: control bound exceeded")
)

const (
	requestHeaderBytes    = 320
	ResponseBytes         = 96
	MaxRequestBytes       = requestHeaderBytes + max(replicatedstate.MaxOwnershipTransitionBytes, MaxRetirementLocatorBytes)
	AbsoluteMaxConcurrent = 256
)

var requestMagic = [8]byte{'V', 'B', 'R', 'A', 'C', 'T', 0, 0}
var responseMagic = [8]byte{'V', 'B', 'R', 'D', 'O', 'N', 'E', 0}

// RequestDiscriminator identifies this fixed grammar on the shared
// authenticated shard-control listener.
func RequestDiscriminator() [8]byte { return requestMagic }

type Kind uint8

const (
	OwnershipTransition Kind = iota + 1
	SourceRetirement
)

type State uint8

const (
	Running State = iota + 1
	Complete
	// RetirementAuthorized is a durable local tombstone admitted only after
	// independent committed-removal proof and serialized local validation.
	RetirementAuthorized
)

// Request names one action by its durable operation identity only. Fence
// carries the group, allocation, command fence, member, and store the action
// is bound to. Fence.NodeIncarnation is always zero, and Fence.Term is zero
// for an ownership transition: the replica's runtime incarnation and the
// leader's term are observations of the local runtime, which the service binds
// fresh from its Owner at execution and the Owner validates in its serialized
// lane. A retirement's Fence.Term is the controller-journaled removal term and
// is identity. Retirement discovery locators in Command are refreshed routing
// hints, not identity. A retry of one operation therefore matches its journal
// record exactly however the local runtime changed in between.
type Request struct {
	Operation    [32]byte
	Step         [32]byte
	Kind         Kind
	Fence        raftservice.ServingFence
	SourceMember uint64
	TargetMember uint64
	Command      []byte
}

type Record struct {
	Request  Request
	Revision uint64
	State    State
}

// Journal durably publishes before returning nil. Publish may have committed
// when it returns an error; the service always resolves with an exact read.
type Journal interface {
	ReadReplicaAction(context.Context, [32]byte, Kind) (Record, error)
	PublishReplicaAction(context.Context, uint64, Record) error
}

type Owner interface {
	ProposeOwnershipTransition(context.Context, raftservice.ServingFence, []byte) error
	ObserveReplica(context.Context, raftmember.GroupKey, uint64) (raftservice.ReplicaObservation, error)
	RetireReplicaSource(context.Context, raftservice.ReplicaRetirementRequest) error
}

type AuthorizeFunc func(rafttransport.PeerIdentity, Request) bool

type Options struct {
	Journal         Journal
	Owner           Owner
	Authorize       AuthorizeFunc
	ReadDeadline    rafttransport.DeadlineFunc
	WriteDeadline   rafttransport.DeadlineFunc
	MaxConcurrent   int
	RetirementProof func(context.Context, Request) (raftservice.ReplicaRetirementProof, error)
	Retired         func(context.Context, Request) error
}

type Service struct {
	journal                       Journal
	owner                         Owner
	authorize                     AuthorizeFunc
	readDeadline, writeDeadline   rafttransport.DeadlineFunc
	slots                         chan struct{}
	stripes                       []sync.Mutex
	requests, completions, faults atomic.Uint64
	retirementProof               func(context.Context, Request) (raftservice.ReplicaRetirementProof, error)
	retired                       func(context.Context, Request) error
}

type Metrics struct{ Requests, Completions, Faults uint64 }

func (service *Service) Metrics() Metrics {
	if service == nil {
		return Metrics{}
	}
	return Metrics{Requests: service.requests.Load(), Completions: service.completions.Load(), Faults: service.faults.Load()}
}

func NewService(options Options) (*Service, error) {
	if options.Journal == nil || options.Owner == nil || options.Authorize == nil ||
		options.ReadDeadline == nil || options.WriteDeadline == nil ||
		options.MaxConcurrent <= 0 || options.MaxConcurrent > AbsoluteMaxConcurrent {
		return nil, ErrControl
	}
	return &Service{journal: options.Journal, owner: options.Owner, authorize: options.Authorize,
		retirementProof: options.RetirementProof, retired: options.Retired,
		readDeadline: options.ReadDeadline, writeDeadline: options.WriteDeadline,
		slots: make(chan struct{}, options.MaxConcurrent), stripes: make([]sync.Mutex, options.MaxConcurrent)}, nil
}

func (service *Service) Serve(ctx context.Context, connection rafttransport.PeerConnection) (resultErr error) {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl {
		if connection != nil {
			_ = connection.Close()
		}
		return ErrUnauthorized
	}
	defer connection.Close()
	service.requests.Add(1)
	defer func() {
		if resultErr != nil {
			service.faults.Add(1)
		} else {
			service.completions.Add(1)
		}
	}()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if deadline := service.readDeadline(); deadline.IsZero() {
		return ErrControl
	} else if err := connection.SetReadDeadline(deadline); err != nil {
		return err
	}
	request, err := ReadRequest(connection)
	if err != nil {
		return err
	}
	peer := connection.PeerIdentity()
	domain := rafttransport.TrustDomain{ClusterID: request.Fence.Group.ClusterID,
		ClusterIncarnation: request.Fence.Group.ClusterIncarnation}
	if peer.TrustDomain != domain || !service.authorize(peer, request) {
		return ErrUnauthorized
	}
	record, err := service.Execute(ctx, request)
	if err != nil {
		return err
	}
	if deadline := service.writeDeadline(); deadline.IsZero() {
		return ErrControl
	} else if err = connection.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return WriteResponse(connection, record)
}

func (service *Service) Execute(ctx context.Context, request Request) (Record, error) {
	if service == nil || ctx == nil || !validRequest(request) {
		return Record{}, ErrControl
	}
	if cause := context.Cause(ctx); cause != nil {
		return Record{}, cause
	}
	select {
	case service.slots <- struct{}{}:
		defer func() { <-service.slots }()
	default:
		return Record{}, ErrBound
	}
	stripe := &service.stripes[binary.LittleEndian.Uint64(request.Operation[:8])%uint64(len(service.stripes))]
	stripe.Lock()
	defer stripe.Unlock()
	record, err := service.loadOrCreate(ctx, request)
	if err != nil || record.State == Complete {
		return record, err
	}
	switch request.Kind {
	case OwnershipTransition:
		cut, settled, settleErr := service.ownershipSettled(ctx, request)
		if settleErr != nil {
			return Record{}, settleErr
		}
		if !settled {
			// Propose under the local runtime's live incarnation and term. The
			// Owner refuses unless this runtime still leads in that term, and
			// the command applies only from its exact From binding and
			// replica-set version.
			fence, fenceErr := bindRuntimeFence(request.Fence, cut, true)
			if fenceErr != nil {
				return Record{}, fenceErr
			}
			if err = service.owner.ProposeOwnershipTransition(ctx, fence, request.Command); err != nil &&
				!errors.Is(err, raftservice.ErrOutcomeUnknown) {
				return Record{}, err
			}
			_, settled, settleErr = service.ownershipSettled(ctx, request)
			if settleErr != nil {
				return Record{}, settleErr
			}
			if !settled {
				return Record{}, errors.Join(ErrOutcomeUnknown, err)
			}
		}
	case SourceRetirement:
		// Bind the source's live runtime incarnation before the proof is
		// fetched: the Owner requires the proof's fence to equal the fence it
		// validates. A durably authorized source that is no longer hosted (it
		// was closed, or its process restarted without adopting it again)
		// keeps the identity-only fence; the Owner then reports the group
		// absent, which only that tombstone settles below.
		fence := request.Fence
		cut, observeErr := service.owner.ObserveReplica(ctx, fence.Group, request.TargetMember)
		switch {
		case observeErr == nil:
			if fence, err = bindRuntimeFence(fence, cut, false); err != nil {
				return Record{}, err
			}
		case record.State == RetirementAuthorized && errors.Is(observeErr, multiraft.ErrGroupNotFound):
		default:
			return Record{}, observeErr
		}
		request.Fence = fence
		retirement := raftservice.ReplicaRetirementRequest{
			Operation: request.Operation, Step: request.Step, Fence: request.Fence,
			SourceMember: request.SourceMember, TargetMember: request.TargetMember,
			Authorized: record.State == RetirementAuthorized}
		if !retirement.Authorized {
			validator, ok := service.owner.(interface {
				ValidateReplicaRetirement(context.Context, raftservice.ReplicaRetirementRequest) error
			})
			if !ok {
				return Record{}, ErrControl
			}
			if len(request.Command) != 0 {
				if service.retirementProof == nil {
					return Record{}, ErrControl
				}
				proof, proofErr := service.retirementProof(ctx, request)
				if proofErr != nil {
					return Record{}, proofErr
				}
				retirement.Proof = &proof
			}
			if err = validator.ValidateReplicaRetirement(ctx, retirement); err != nil {
				return Record{}, err
			}
			authorized := record
			authorized.Revision++
			authorized.State = RetirementAuthorized
			if err = service.publishExact(ctx, record.Revision, authorized); err != nil {
				return Record{}, err
			}
			record = authorized
			retirement.Authorized = true
		}
		err = service.owner.RetireReplicaSource(ctx, retirement)
		// Only the validated durable tombstone proves an absent source is safe.
		// A Running record alone can precede rejection of an invalid request.
		if err != nil && !(retirement.Authorized && errors.Is(err, multiraft.ErrGroupNotFound)) {
			return Record{}, err
		}
		if service.retired != nil {
			if err = service.retired(ctx, request); err != nil {
				return Record{}, err
			}
		}
	default:
		return Record{}, ErrControl
	}
	terminal := record
	terminal.Revision++
	terminal.State = Complete
	if err = service.publishExact(ctx, record.Revision, terminal); err != nil {
		return Record{}, err
	}
	return terminal, nil
}

func (service *Service) loadOrCreate(ctx context.Context, request Request) (Record, error) {
	record, err := service.journal.ReadReplicaAction(ctx, request.Operation, request.Kind)
	if err == nil {
		if !validRecord(record) {
			return Record{}, fmt.Errorf("%w: journaled record is invalid", ErrConflict)
		}
		if field := requestIdentityDifference(record.Request, request); field != "" {
			return Record{}, fmt.Errorf("%w: request %s differs from the journaled %s at revision %d state %d",
				ErrConflict, field, field, record.Revision, record.State)
		}
		return record, nil
	}
	if !errors.Is(err, ErrMissing) {
		return Record{}, err
	}
	running := Record{Request: cloneRequest(request), Revision: 1, State: Running}
	if err = service.publishExact(ctx, 0, running); err != nil {
		return Record{}, err
	}
	return running, nil
}

func (service *Service) publishExact(ctx context.Context, expected uint64, next Record) error {
	err := service.journal.PublishReplicaAction(ctx, expected, next)
	if err == nil {
		return nil
	}
	observed, readErr := service.journal.ReadReplicaAction(ctx, next.Request.Operation, next.Request.Kind)
	if readErr == nil && validRecord(observed) && equalRecord(observed, next) {
		return nil
	}
	return errors.Join(err, readErr, ErrOutcomeUnknown)
}

func (service *Service) ownershipSettled(
	ctx context.Context, request Request,
) (raftservice.ReplicaObservation, bool, error) {
	transition, err := replicatedstate.OpenOwnershipTransition(request.Command)
	if err != nil {
		return raftservice.ReplicaObservation{}, false, err
	}
	cut, err := service.owner.ObserveReplica(ctx, request.Fence.Group, request.TargetMember)
	if err != nil {
		return raftservice.ReplicaObservation{}, false, err
	}
	b := cut.State.Binding
	if !bindingIdentityMatchesTransition(b, transition) {
		return cut, false, fmt.Errorf("%w: applied binding identity differs from the ownership transition", ErrConflict)
	}
	if b.OwnershipEpoch == transition.ToOwnershipEpoch &&
		b.RoutingVersion == transition.ToRoutingVersion &&
		b.RouteGeneration == transition.ToRouteGeneration &&
		cut.State.ReplicaSetVersion == transition.ExpectedReplicaSetVersion {
		return cut, true, nil
	}
	if b.OwnershipEpoch != transition.OwnershipEpoch || b.RoutingVersion != transition.RoutingVersion ||
		b.RouteGeneration != transition.RouteGeneration ||
		cut.State.ReplicaSetVersion != transition.ExpectedReplicaSetVersion {
		return cut, false, fmt.Errorf("%w: applied ownership=%d routing=%d route=%d replica-set=%d is neither the "+
			"transition's source %d/%d/%d nor its target %d/%d/%d at replica-set %d", ErrConflict,
			b.OwnershipEpoch, b.RoutingVersion, b.RouteGeneration, cut.State.ReplicaSetVersion,
			transition.OwnershipEpoch, transition.RoutingVersion, transition.RouteGeneration,
			transition.ToOwnershipEpoch, transition.ToRoutingVersion, transition.ToRouteGeneration,
			transition.ExpectedReplicaSetVersion)
	}
	return cut, false, nil
}

// bindRuntimeFence completes an identity-only fence with the local runtime's
// live incarnation and, for a leader-proposed command, its live Raft term. The
// observed runtime must be the exact replica the request names; any other
// local runtime is a definite stale-fence refusal, never a rebinding.
func bindRuntimeFence(
	fence raftservice.ServingFence, cut raftservice.ReplicaObservation, leaderTerm bool,
) (raftservice.ServingFence, error) {
	identity := cut.Identity
	if identity.Group != fence.Group || identity.AllocationGeneration != fence.AllocationGeneration ||
		identity.MemberID != fence.MemberID || identity.StoreID != fence.StoreID ||
		identity.NodeIncarnation == 0 || leaderTerm && cut.Status.Term == 0 {
		return raftservice.ServingFence{}, raftservice.ErrServingFence
	}
	fence.NodeIncarnation = identity.NodeIncarnation
	if leaderTerm {
		fence.Term = cut.Status.Term
	}
	return fence, nil
}

func bindingIdentityMatchesTransition(
	b replicatedstate.Binding,
	transition replicatedstate.OwnershipTransitionView,
) bool {
	return b.ClusterID == transition.ClusterID &&
		b.ClusterIncarnation == transition.ClusterIncarnation &&
		b.TopologyRecoveryEpoch == transition.TopologyRecoveryEpoch &&
		b.Distribution == string(transition.Distribution) && b.Shard == string(transition.Shard) &&
		b.AllocationGeneration == transition.AllocationGeneration &&
		b.ShardIncarnation == transition.ShardIncarnation && b.GroupID == transition.GroupID &&
		b.ActivePolicyGeneration == transition.ActivePolicyGeneration &&
		b.ProtectionEpoch == transition.ProtectionEpoch &&
		b.SchemaGeneration == transition.SchemaGeneration
}

func validRequest(request Request) bool {
	if request.Operation == ([32]byte{}) || request.Step == ([32]byte{}) ||
		request.SourceMember == 0 || request.TargetMember == 0 ||
		request.SourceMember == request.TargetMember || !request.Fence.Command.Valid() ||
		!validGroup(request.Fence.Group) || request.Fence.AllocationGeneration == 0 ||
		request.Fence.MemberID == 0 || request.Fence.StoreID == ([16]byte{}) ||
		request.Fence.NodeIncarnation != 0 {
		return false
	}
	switch request.Kind {
	case OwnershipTransition:
		transition, err := replicatedstate.OpenOwnershipTransition(request.Command)
		return err == nil && request.Fence.Term == 0 && transition.SourceMember == request.SourceMember &&
			transition.TargetMember == request.TargetMember &&
			transitionMatchesFence(transition, request.Fence)
	case SourceRetirement:
		_, err := OpenRetirementLocators(request.Command)
		return (len(request.Command) == 0 || err == nil) && request.Fence.Term != 0 &&
			request.Fence.MemberID == request.SourceMember
	default:
		return false
	}
}

func validGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) && group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) &&
		group.GroupID != ([16]byte{})
}

func transitionMatchesFence(
	transition replicatedstate.OwnershipTransitionView,
	fence raftservice.ServingFence,
) bool {
	return transition.ClusterID == fence.Group.ClusterID &&
		transition.ClusterIncarnation == fence.Group.ClusterIncarnation &&
		transition.TopologyRecoveryEpoch == fence.Group.TopologyRecoveryEpoch &&
		transition.ShardIncarnation == fence.Group.ShardIncarnation &&
		transition.GroupID == fence.Group.GroupID &&
		transition.AllocationGeneration == fence.AllocationGeneration &&
		transition.ExpectedReplicaSetVersion == fence.Command.ReplicaSetVersion &&
		transition.ActivePolicyGeneration == fence.Command.ActivePolicyGeneration &&
		transition.ProtectionEpoch == fence.Command.ProtectionEpoch &&
		transition.OwnershipEpoch == fence.Command.OwnershipEpoch &&
		transition.SchemaGeneration == fence.Command.SchemaGeneration &&
		transition.RoutingVersion == fence.Command.RoutingVersion &&
		transition.RouteGeneration == fence.Command.RouteGeneration
}

func validRecord(record Record) bool {
	return record.Revision != 0 && (record.State == Running || record.State == Complete ||
		record.State == RetirementAuthorized && record.Request.Kind == SourceRetirement && record.Revision >= 2) && validRequest(record.Request)
}
func cloneRequest(request Request) Request {
	request.Command = append([]byte(nil), request.Command...)
	return request
}

// equalRequest compares durable operation identity: every request field except
// retirement locators, which are refreshed routing hints.
func equalRequest(a, b Request) bool {
	return requestIdentityDifference(a, b) == ""
}

// requestIdentityDifference names the first identity field in which b differs
// from a, or returns "" when they are the same operation. A conflict is
// diagnosable only if it says which field moved.
func requestIdentityDifference(a, b Request) string {
	switch {
	case a.Operation != b.Operation:
		return "operation"
	case a.Kind != b.Kind:
		return "kind"
	case a.Step != b.Step:
		return "step"
	case a.Fence.Group != b.Fence.Group:
		return "group"
	case a.Fence.AllocationGeneration != b.Fence.AllocationGeneration:
		return "allocation"
	case a.Fence.Command != b.Fence.Command:
		return "command fence"
	case a.Fence.MemberID != b.Fence.MemberID:
		return "member"
	case a.Fence.StoreID != b.Fence.StoreID:
		return "store"
	case a.Fence.NodeIncarnation != b.Fence.NodeIncarnation:
		return "incarnation"
	case a.Fence.Term != b.Fence.Term:
		return "term"
	case a.SourceMember != b.SourceMember:
		return "source member"
	case a.TargetMember != b.TargetMember:
		return "target member"
	case a.Kind != SourceRetirement && !bytes.Equal(a.Command, b.Command):
		return "command"
	}
	return ""
}
func equalRecord(a, b Record) bool {
	return a.Revision == b.Revision && a.State == b.State && equalRequest(a.Request, b.Request)
}

func AppendRequest(dst []byte, request Request) ([]byte, error) {
	if !validRequest(request) || len(dst) > math.MaxInt-requestHeaderBytes-len(request.Command) {
		return dst, ErrControl
	}
	start := len(dst)
	dst = append(dst, make([]byte, requestHeaderBytes+len(request.Command))...)
	out := dst[start:]
	copy(out[:8], requestMagic[:])
	out[8] = byte(request.Kind)
	copy(out[16:48], request.Operation[:])
	copy(out[48:80], request.Step[:])
	appendGroup(out[80:168], request.Fence.Group)
	binary.LittleEndian.PutUint64(out[168:176], request.Fence.AllocationGeneration)
	values := [...]uint64{request.Fence.Command.ReplicaSetVersion, request.Fence.Command.ActivePolicyGeneration,
		request.Fence.Command.ProtectionEpoch, request.Fence.Command.OwnershipEpoch,
		request.Fence.Command.SchemaGeneration, request.Fence.Command.RoutingVersion,
		request.Fence.Command.RouteGeneration}
	for i, value := range values {
		binary.LittleEndian.PutUint64(out[176+i*8:184+i*8], value)
	}
	copy(out[232:264], request.Fence.Command.RelationManifestDigest[:])
	binary.LittleEndian.PutUint64(out[264:272], request.Fence.MemberID)
	copy(out[272:288], request.Fence.StoreID[:])
	binary.LittleEndian.PutUint64(out[288:296], request.Fence.Term)
	binary.LittleEndian.PutUint64(out[296:304], request.SourceMember)
	binary.LittleEndian.PutUint64(out[304:312], request.TargetMember)
	binary.LittleEndian.PutUint32(out[312:316], uint32(len(request.Command)))
	copy(out[requestHeaderBytes:], request.Command)
	return dst, nil
}

func OpenRequest(raw []byte) (Request, error) {
	if len(raw) < requestHeaderBytes || len(raw) > MaxRequestBytes || !bytes.Equal(raw[:8], requestMagic[:]) ||
		!zero(raw[9:16]) || !zero(raw[152:168]) || !zero(raw[316:320]) || int(binary.LittleEndian.Uint32(raw[312:316])) != len(raw)-requestHeaderBytes {
		return Request{}, ErrControl
	}
	var request Request
	request.Kind = Kind(raw[8])
	copy(request.Operation[:], raw[16:48])
	copy(request.Step[:], raw[48:80])
	request.Fence.Group = openGroup(raw[80:168])
	request.Fence.AllocationGeneration = binary.LittleEndian.Uint64(raw[168:176])
	values := []*uint64{&request.Fence.Command.ReplicaSetVersion, &request.Fence.Command.ActivePolicyGeneration,
		&request.Fence.Command.ProtectionEpoch, &request.Fence.Command.OwnershipEpoch,
		&request.Fence.Command.SchemaGeneration, &request.Fence.Command.RoutingVersion,
		&request.Fence.Command.RouteGeneration}
	for i := range values {
		*values[i] = binary.LittleEndian.Uint64(raw[176+i*8 : 184+i*8])
	}
	copy(request.Fence.Command.RelationManifestDigest[:], raw[232:264])
	request.Fence.MemberID = binary.LittleEndian.Uint64(raw[264:272])
	copy(request.Fence.StoreID[:], raw[272:288])
	request.Fence.Term = binary.LittleEndian.Uint64(raw[288:296])
	request.SourceMember = binary.LittleEndian.Uint64(raw[296:304])
	request.TargetMember = binary.LittleEndian.Uint64(raw[304:312])
	request.Command = raw[requestHeaderBytes:len(raw):len(raw)]
	if !validRequest(request) {
		return Request{}, ErrControl
	}
	return request, nil
}

func ReadRequest(reader io.Reader) (Request, error) {
	var header [requestHeaderBytes]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return Request{}, err
	}
	size := int(binary.LittleEndian.Uint32(header[312:316]))
	if size < 0 || size > MaxRequestBytes-requestHeaderBytes {
		return Request{}, ErrBound
	}
	raw := make([]byte, requestHeaderBytes+size)
	copy(raw, header[:])
	if _, err := io.ReadFull(reader, raw[requestHeaderBytes:]); err != nil {
		return Request{}, err
	}
	return OpenRequest(raw)
}
func WriteRequest(writer io.Writer, request Request) error {
	raw, err := AppendRequest(nil, request)
	if err != nil {
		return err
	}
	return writeFull(writer, raw)
}

func AppendResponse(dst []byte, record Record) ([]byte, error) {
	if !validRecord(record) || record.State != Complete || len(dst) > math.MaxInt-ResponseBytes {
		return dst, ErrControl
	}
	start := len(dst)
	dst = append(dst, make([]byte, ResponseBytes)...)
	out := dst[start:]
	copy(out[:8], responseMagic[:])
	copy(out[8:40], record.Request.Operation[:])
	copy(out[40:72], record.Request.Step[:])
	out[72] = byte(record.Request.Kind)
	out[73] = byte(record.State)
	binary.LittleEndian.PutUint64(out[80:88], record.Revision)
	return dst, nil
}
func OpenResponse(raw []byte) (Record, error) {
	if len(raw) != ResponseBytes || !bytes.Equal(raw[:8], responseMagic[:]) || !zero(raw[74:80]) || !zero(raw[88:]) {
		return Record{}, ErrControl
	}
	var record Record
	copy(record.Request.Operation[:], raw[8:40])
	copy(record.Request.Step[:], raw[40:72])
	record.Request.Kind = Kind(raw[72])
	record.State = State(raw[73])
	record.Revision = binary.LittleEndian.Uint64(raw[80:88])
	if record.Request.Operation == ([32]byte{}) || record.Request.Step == ([32]byte{}) || record.Request.Kind < OwnershipTransition || record.Request.Kind > SourceRetirement || record.State != Complete || record.Revision < 2 {
		return Record{}, ErrControl
	}
	return record, nil
}
func ReadResponse(reader io.Reader) (Record, error) {
	var raw [ResponseBytes]byte
	if _, err := io.ReadFull(reader, raw[:]); err != nil {
		return Record{}, err
	}
	return OpenResponse(raw[:])
}
func WriteResponse(writer io.Writer, record Record) error {
	var raw [ResponseBytes]byte
	encoded, err := AppendResponse(raw[:0], record)
	if err != nil {
		return err
	}
	return writeFull(writer, encoded)
}

func appendGroup(dst []byte, group raftmember.GroupKey) {
	copy(dst[0:16], group.ClusterID[:])
	copy(dst[16:32], group.ClusterIncarnation[:])
	binary.LittleEndian.PutUint64(dst[32:40], group.TopologyRecoveryEpoch)
	copy(dst[40:56], group.ShardIncarnation[:])
	copy(dst[56:72], group.GroupID[:])
}
func openGroup(src []byte) raftmember.GroupKey {
	var group raftmember.GroupKey
	copy(group.ClusterID[:], src[0:16])
	copy(group.ClusterIncarnation[:], src[16:32])
	group.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(src[32:40])
	copy(group.ShardIncarnation[:], src[40:56])
	copy(group.GroupID[:], src[56:72])
	return group
}
func zero(raw []byte) bool {
	for _, b := range raw {
		if b != 0 {
			return false
		}
	}
	return true
}
func writeFull(writer io.Writer, raw []byte) error {
	for len(raw) != 0 {
		n, err := writer.Write(raw)
		if n > 0 {
			raw = raw[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// Each move can run both actions on the same physical node. Keep their durable
// records separate while preserving the full original operation in the record.
func replicaActionJournalKey(operation [32]byte, kind Kind) [32]byte {
	var input [33]byte
	copy(input[:32], operation[:])
	input[32] = byte(kind)
	return sha256.Sum256(input[:])
}

// RetirementTombstoneAnswers reports whether a durably authorized or completed
// source retirement is the authority for request: the record must be that
// tombstone and name the same durable identity. Only such a record may answer
// for a source that is no longer hosted.
func RetirementTombstoneAnswers(record Record, request Request) bool {
	return validRecord(record) && validRequest(request) && record.Request.Kind == SourceRetirement &&
		(record.State == RetirementAuthorized || record.State == Complete) &&
		equalRequest(record.Request, request)
}

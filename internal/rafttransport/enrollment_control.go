package rafttransport

// This file contains the small authenticated control grammar used to publish
// one exact member-to-node enrollment on every current voter.  It deliberately
// does not import gateway or nodecontrol: those packages supply the committed
// intent verifier and the service-directory authorizer at their boundary.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

var (
	ErrEnrollmentControl             = errors.New("rafttransport: enrollment control failed")
	ErrEnrollmentControlUnauthorized = errors.New("rafttransport: enrollment control unauthorized")
	ErrEnrollmentControlOutcome      = errors.New("rafttransport: enrollment control outcome unknown")
)

const (
	enrollmentControlVersion byte = 1

	// enrollmentResponseKindAck is a committed receipt (the historical, only
	// response shape). enrollmentResponseKindConflict is a best-effort hint
	// written when Serve rejects an intent for a stale DirectoryRevision: it
	// carries the registry's actual current revision instead of a receipt, so
	// EnrollMember can retry once with a corrected value. DirectoryRevision is
	// a single monotonic counter per registry instance shared by every group
	// and peer it enrolls, so any voter that has committed more than one
	// enrollment in its lifetime - the ordinary case once a cluster has more
	// than one group - needs this to enroll a second time.
	enrollmentResponseKindAck      byte = 0
	enrollmentResponseKindConflict byte = 1

	// The discriminator is consumed by shardcontrol.Mux and replayed to the
	// handler.  It is separate from nodecontrol, membership grants, and
	// snapshot bootstrap so a listener never guesses a request grammar.
	// enrollmentGrantBytes is the canonical fixed encoding of one
	// membershipgrant.Grant. A zero grant keeps low-level physical-only and
	// legacy in-memory callers source compatible; RF3 group enrollment callers
	// populate it so the serving callback can persist the exact authority before
	// returning its ACK.
	enrollmentGrantBytes = 232
	// requestHeaderBytes includes the discriminator, version/flags, endpoint
	// length, and every fixed intent coordinate. The endpoint bytes follow it.
	enrollmentRequestHeaderBytes = 8 + 1 + 1 + 2 + 2 +
		32 + 32 + 16 + 8 + 8 + 32 + 1 + 72 + 8 + 8 + 16 + 1 + 32 + 8 + enrollmentGrantBytes
	enrollmentAckBytes = 8 + 1 + 1 + 2 + 32 + 72 + 8 + 8 + 16 + 32 + 32

	// EnrollmentControlMaxRequestBytes includes the bounded endpoint. It is
	// intentionally independent of any queue or process capacity setting.
	EnrollmentControlMaxRequestBytes = enrollmentRequestHeaderBytes + MaxPeerEndpointBytes
)

var (
	enrollmentRequestMagic = [8]byte{'V', 'B', 'E', 'N', 'R', 'O', 'L', 0}
	enrollmentAckMagic     = [8]byte{'V', 'B', 'E', 'N', 'A', 'C', 'K', 0}
)

// EnrollmentRequestDiscriminator identifies the fixed enrollment grammar for
// shardcontrol.Mux.
func EnrollmentRequestDiscriminator() [8]byte { return enrollmentRequestMagic }

// EnrollmentAck is the detached receipt returned after the registry has
// published the exact enrollment. A receipt is useful to a controller's
// durable fanout journal; an ACK is never itself a Raft authority grant.
type EnrollmentAck struct {
	IntentDigest        [32]byte
	Group               raftmember.GroupKey
	MemberID            uint64
	Node                NodeID
	DirectoryRevision   uint64
	PeerDirectoryDigest [32]byte
	RosterDigest        [32]byte
}

func (ack EnrollmentAck) valid() bool {
	return ack.IntentDigest != ([32]byte{}) &&
		ack.Group != (raftmember.GroupKey{}) && ack.MemberID != 0 &&
		ack.Node != (NodeID{}) && ack.DirectoryRevision != 0 &&
		ack.PeerDirectoryDigest != ([32]byte{}) && ack.RosterDigest != ([32]byte{})
}

// EnrollmentControlAuthorizer is supplied by the service owner. It must
// check the authenticated connection, including PeerKeyDigest, against the
// committed service directory and require that the caller is an authorized
// current voter for intent.Group. The callback runs before registry locks.
type EnrollmentControlAuthorizer func(
	context.Context,
	PeerConnection,
	EnrollmentIntent,
) error

// EnrollmentControlServiceOptions configures one fixed control endpoint.
// Verifier is the local committed-intent reader/certifier. Authorize is the
// service-directory and current-voter gate; neither endpoint strings nor a
// caller's claimed capacity are authority.
type EnrollmentControlServiceOptions struct {
	Registry *StaticRegistry
	// Transport shares the registry used by ordinary frame admission. Enrollment
	// commits identity and its dependent receipts atomically; queues are created
	// lazily by authorized sends. Registry is retained for detached ACKs and
	// must be the transport's registry when both are supplied.
	Transport *OrdinaryTransport
	Verifier  EnrollmentVerifier
	Authorize EnrollmentControlAuthorizer
	// OnEnrolled updates dependent physical-identity admission such as the
	// snapshot TLS listener before
	// the registry publishes its new directory cut or the service sends ACK.
	OnEnrolled    func(EnrollmentIntent) error
	ReadDeadline  DeadlineFunc
	WriteDeadline DeadlineFunc
}

// EnrollmentControlService handles one request per authenticated stream.
// It does not retain connections or start goroutines.
type EnrollmentControlService struct {
	registry      *StaticRegistry
	transport     atomic.Pointer[OrdinaryTransport]
	verifier      EnrollmentVerifier
	authorize     EnrollmentControlAuthorizer
	onEnrolled    func(EnrollmentIntent) error
	readDeadline  DeadlineFunc
	writeDeadline DeadlineFunc
}

func NewEnrollmentControlService(
	options EnrollmentControlServiceOptions,
) (*EnrollmentControlService, error) {
	registry := options.Registry
	if registry == nil && options.Transport != nil {
		registry = options.Transport.registry
	}
	if registry == nil || options.Verifier == nil || options.Authorize == nil ||
		options.ReadDeadline == nil || options.WriteDeadline == nil {
		return nil, ErrEnrollmentControl
	}
	if options.Transport != nil && options.Transport.registry != registry {
		return nil, ErrEnrollmentControl
	}
	service := &EnrollmentControlService{
		registry: registry, verifier: options.Verifier,
		authorize: options.Authorize, onEnrolled: options.OnEnrolled, readDeadline: options.ReadDeadline,
		writeDeadline: options.WriteDeadline,
	}
	if options.Transport != nil {
		service.transport.Store(options.Transport)
	}
	return service, nil
}

// AttachTransport binds the preferred commit owner once it exists. A serving
// process builds its control routes - including this service - before it can
// construct the peer's own OrdinaryTransport, so construction alone cannot
// supply it. Every enrollment handled before this call still commits (the
// registry directory cut still lands), but skips installing that peer's
// queue on this transport, permanently stranding the previously-approved
// caller's later ordinary traffic to it behind ErrNodeNotFound. The control
// listener must not start accepting connections until this has run.
func (service *EnrollmentControlService) AttachTransport(transport *OrdinaryTransport) error {
	if service == nil || transport == nil || transport.registry != service.registry {
		return ErrEnrollmentControl
	}
	service.transport.Store(transport)
	return nil
}

// Serve reads and commits exactly one enrollment request. Remote authorization
// and catalog verification happen before StaticRegistry takes dynamicMu.
func (service *EnrollmentControlService) Serve(
	ctx context.Context,
	connection PeerConnection,
) error {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != TrafficShardControl {
		if connection != nil {
			_ = connection.Close()
		}
		return ErrEnrollmentControlUnauthorized
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if deadline := enrollmentControlDeadline(ctx, service.readDeadline()); deadline.IsZero() {
		return ErrEnrollmentControl
	} else if err := connection.SetReadDeadline(deadline); err != nil {
		return err
	}
	intent, err := OpenEnrollmentRequest(connection)
	if err != nil {
		return err
	}
	if err = service.authorize(ctx, connection, intent); err != nil {
		return errors.Join(ErrEnrollmentControlUnauthorized, err)
	}
	var onEnrolledErr error
	commit := func() error {
		if service.onEnrolled == nil {
			return nil
		}
		onEnrolledErr = service.onEnrolled(intent)
		return onEnrolledErr
	}
	if transport := service.transport.Load(); transport != nil {
		err = transport.EnrollMemberContextWithCommit(ctx, intent, service.verifier, commit)
	} else {
		err = service.registry.EnrollMemberContextWithCommit(ctx, intent, service.verifier, commit)
	}
	if err != nil {
		if onEnrolledErr != nil {
			return errors.Join(ErrEnrollmentControlOutcome, onEnrolledErr)
		}
		if errors.Is(err, ErrPeerConflict) {
			// Best-effort: a corrected retry is only possible if this frame
			// makes it out before the deadline. Either way the original
			// commit error below is what the caller ultimately observes.
			if deadline := enrollmentControlDeadline(ctx, service.writeDeadline()); !deadline.IsZero() {
				if setErr := connection.SetWriteDeadline(deadline); setErr == nil {
					_ = writeEnrollmentConflict(connection, service.registry.PeerDirectoryRevision())
				}
			}
		}
		return err
	}
	ack, err := service.registry.EnrollmentAck(intent)
	if err != nil {
		return err
	}
	if deadline := enrollmentControlDeadline(ctx, service.writeDeadline()); deadline.IsZero() {
		return ErrEnrollmentControlOutcome
	} else if err = connection.SetWriteDeadline(deadline); err != nil {
		return errors.Join(ErrEnrollmentControlOutcome, err)
	}
	if err = WriteEnrollmentAck(connection, ack); err != nil {
		return errors.Join(ErrEnrollmentControlOutcome, err)
	}
	return nil
}

// EnrollmentControlStreamOpener opens an authenticated shard-control stream.
// Implementations must derive the address from their current committed
// physical directory and authenticate the returned PeerConnection.
type EnrollmentControlStreamOpener interface {
	OpenShardControl(context.Context, NodeID) (PeerConnection, error)
}

// EnrollmentControlClient sends one intent to one voter and validates the
// exact ACK. It performs no retries for a failed or lost attempt - callers
// use the idempotent fanout replay path so that retry policy stays tied to
// the durable intent. The one exception is transparent to callers: a target
// voter that rejects the caller's DirectoryRevision guess reports its actual
// current value on that same rejection, and EnrollMember retries once with
// the corrected value before giving up. That correction changes nothing
// about which intent is being enrolled, so it stays internal rather than
// becoming another case callers must handle.
type EnrollmentControlClient struct {
	opener        EnrollmentControlStreamOpener
	registry      *StaticRegistry
	readDeadline  DeadlineFunc
	writeDeadline DeadlineFunc
}

type EnrollmentControlClientOptions struct {
	Opener        EnrollmentControlStreamOpener
	Registry      *StaticRegistry
	ReadDeadline  DeadlineFunc
	WriteDeadline DeadlineFunc
}

func NewEnrollmentControlClient(
	options EnrollmentControlClientOptions,
) (*EnrollmentControlClient, error) {
	if options.Opener == nil || options.ReadDeadline == nil || options.WriteDeadline == nil {
		return nil, ErrEnrollmentControl
	}
	return &EnrollmentControlClient{
		opener: options.Opener, registry: options.Registry,
		readDeadline: options.ReadDeadline, writeDeadline: options.WriteDeadline,
	}, nil
}

// EnrollMember sends one exact committed intent to target. The target's
// handler verifies the committed intent before atomically publishing identity.
//
// DirectoryRevision fences every enrollment a registry ever commits behind
// one monotonic counter shared across all its groups and peers, not just the
// caller's own group. A caller only ever knows the right value for the very
// first enrollment a registry commits; any later one - the ordinary case
// once a cluster has more than one group - needs the registry's own current
// value. Rather than requiring every caller to discover that value out of
// band, a rejected attempt gets one corrected retry using the current
// revision the target reports back on that same rejection.
func (client *EnrollmentControlClient) EnrollMember(
	ctx context.Context,
	target NodeID,
	intent EnrollmentIntent,
) (EnrollmentAck, error) {
	ack, conflictRevision, err := client.enrollMemberOnce(ctx, target, intent)
	if err == nil || conflictRevision == 0 || conflictRevision == intent.DirectoryRevision {
		return ack, err
	}
	retryIntent := intent
	retryIntent.DirectoryRevision = conflictRevision
	ack, _, err = client.enrollMemberOnce(ctx, target, retryIntent)
	return ack, err
}

func (client *EnrollmentControlClient) enrollMemberOnce(
	ctx context.Context,
	target NodeID,
	intent EnrollmentIntent,
) (EnrollmentAck, uint64, error) {
	if client == nil || ctx == nil || target == (NodeID{}) {
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	}
	canonical, err := canonicalEnrollmentIntent(intent)
	if err != nil {
		return EnrollmentAck{}, 0, err
	}
	intent = canonical
	if err := context.Cause(ctx); err != nil {
		return EnrollmentAck{}, 0, err
	}
	connection, err := client.opener.OpenShardControl(ctx, target)
	if err != nil {
		if connection != nil {
			_ = connection.Close()
		}
		return EnrollmentAck{}, 0, err
	}
	if connection == nil {
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	identity := connection.PeerIdentity()
	if connection.TrafficClass() != TrafficShardControl || identity.Node != target ||
		identity.TrustDomain != intent.Domain {
		return EnrollmentAck{}, 0, ErrEnrollmentControlUnauthorized
	}
	if client.registry != nil {
		if err := client.registry.VerifyPeerConnectionBinding(connection); err != nil {
			return EnrollmentAck{}, 0, errors.Join(ErrEnrollmentControlUnauthorized, err)
		}
	}
	if deadline := enrollmentControlDeadline(ctx, client.writeDeadline()); deadline.IsZero() {
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	} else if err = connection.SetWriteDeadline(deadline); err != nil {
		return EnrollmentAck{}, 0, err
	}
	if err = WriteEnrollmentRequest(connection, intent); err != nil {
		return EnrollmentAck{}, 0, errors.Join(ErrEnrollmentControlOutcome, err)
	}
	if deadline := enrollmentControlDeadline(ctx, client.readDeadline()); deadline.IsZero() {
		return EnrollmentAck{}, 0, ErrEnrollmentControlOutcome
	} else if err = connection.SetReadDeadline(deadline); err != nil {
		return EnrollmentAck{}, 0, errors.Join(ErrEnrollmentControlOutcome, err)
	}
	ack, conflictRevision, err := openEnrollmentConflict(connection)
	if err != nil {
		return EnrollmentAck{}, 0, errors.Join(ErrEnrollmentControlOutcome, err)
	}
	if conflictRevision != 0 {
		return EnrollmentAck{}, conflictRevision, ErrPeerConflict
	}
	if !ack.valid() || ack.IntentDigest != intent.Digest || ack.Group != intent.Group ||
		ack.MemberID != intent.Member.MemberID || ack.Node != intent.Peer.NodeID ||
		ack.DirectoryRevision < intent.DirectoryRevision {
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	}
	return ack, 0, nil
}

// EnrollmentAck returns a receipt for a locally applied intent. It lets a
// fanout include the local voter using the same ACK and replay semantics as a
// network client.
func (registry *StaticRegistry) EnrollmentAck(intent EnrollmentIntent) (EnrollmentAck, error) {
	if registry == nil {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	canonical, err := canonicalEnrollmentIntent(intent)
	if err != nil || canonical.Domain != registry.TrustDomain() {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	intent = canonical
	// All receipt coordinates must describe the same committed cut. Keeping
	// this short read under the publication lock prevents a concurrent
	// enrollment or retirement from mixing its revision with an older digest.
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	member, err := registry.Member(intent.Group, intent.Peer.NodeID)
	if err != nil || member != intent.Member.MemberID {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	record, ok := registry.memberRecord(
		intent.Group, intent.Member.MemberID, registry.dynamic.Load(),
	)
	if !ok || record.node != intent.Peer.NodeID || record.enrollmentDigest != intent.Digest {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	peer, err := registry.PhysicalPeer(intent.Peer.NodeID)
	if err != nil || peer.State != PeerEnrolled {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	roster, ok := registry.rosterDigest(intent.Group)
	if !ok {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	ack := EnrollmentAck{
		IntentDigest: intent.Digest, Group: intent.Group,
		MemberID: intent.Member.MemberID, Node: intent.Peer.NodeID,
		DirectoryRevision:   registry.PeerDirectoryRevision(),
		PeerDirectoryDigest: registry.PeerDirectoryDigest(), RosterDigest: roster,
	}
	if !ack.valid() {
		return EnrollmentAck{}, ErrEnrollmentControl
	}
	return ack, nil
}

// WriteEnrollmentRequest writes the complete fixed grammar. The caller owns
// the authenticated stream and must set its deadline first.
func WriteEnrollmentRequest(writer io.Writer, intent EnrollmentIntent) error {
	raw, err := AppendEnrollmentRequest(nil, intent)
	if err != nil {
		return err
	}
	return writeFull(writer, raw)
}

type wireCursor struct {
	buf []byte
	off int
}

func (c *wireCursor) put(src []byte) {
	copy(c.buf[c.off:], src)
	c.off += len(src)
}

func (c *wireCursor) putByte(v byte) {
	c.buf[c.off] = v
	c.off++
}

func (c *wireCursor) putU64(v uint64) {
	binary.BigEndian.PutUint64(c.buf[c.off:], v)
	c.off += 8
}

func (c *wireCursor) putGroup(g raftmember.GroupKey) {
	appendGroupKey(c.buf[c.off:c.off+72], g)
	c.off += 72
}

func (c *wireCursor) take(dst []byte) {
	copy(dst, c.buf[c.off:])
	c.off += len(dst)
}

func (c *wireCursor) u8() byte {
	v := c.buf[c.off]
	c.off++
	return v
}

func (c *wireCursor) u64() uint64 {
	v := binary.BigEndian.Uint64(c.buf[c.off:])
	c.off += 8
	return v
}

func (c *wireCursor) group() raftmember.GroupKey {
	g := openGroupKey(c.buf[c.off : c.off+72])
	c.off += 72
	return g
}

func AppendEnrollmentRequest(dst []byte, intent EnrollmentIntent) ([]byte, error) {
	canonical, err := canonicalEnrollmentIntent(intent)
	if err != nil || len(canonical.Peer.Endpoint) > MaxPeerEndpointBytes {
		return dst, ErrEnrollmentControl
	}
	intent = canonical
	endpoint := intent.Peer.Endpoint
	if len(dst) > math.MaxInt-enrollmentRequestHeaderBytes-len(endpoint) {
		return dst, ErrEnrollmentControl
	}
	start := len(dst)
	dst = slices.Grow(dst, enrollmentRequestHeaderBytes+len(endpoint))
	dst = dst[:start+enrollmentRequestHeaderBytes+len(endpoint)]
	b := dst[start:]
	copy(b[0:8], enrollmentRequestMagic[:])
	b[8] = enrollmentControlVersion
	// b[9] is flags; b[10:12] are reserved and must remain zero.
	binary.BigEndian.PutUint16(b[12:14], uint16(len(endpoint)))
	c := wireCursor{buf: b, off: 14}
	c.put(intent.Digest[:])
	c.put(intent.Domain.ClusterID[:])
	c.put(intent.Domain.ClusterIncarnation[:])
	c.put(intent.Peer.NodeID[:])
	c.putU64(intent.Peer.Incarnation)
	c.putU64(intent.Peer.Revision)
	c.put(intent.Peer.ServiceKeyDigest[:])
	c.putByte(byte(intent.Peer.State))
	c.putGroup(intent.Group)
	c.putU64(intent.Member.ReplicaSetVersion)
	c.putU64(intent.Member.MemberID)
	c.put(intent.Member.Node[:])
	c.putByte(byte(intent.Member.Role))
	c.put(intent.ExpectedRosterDigest[:])
	c.putU64(intent.DirectoryRevision)
	appendEnrollmentGrant(b[c.off:c.off+enrollmentGrantBytes], intent.Grant)
	copy(b[c.off+enrollmentGrantBytes:], endpoint)
	return dst, nil
}

// appendEnrollmentGrant writes the canonical fixed grant representation. The
// zero value is deliberately encodable for low-level callers that use the
// registry without the RF3 catalog authority; serving callbacks require a
// valid grant before they persist an RF3 receipt.
func appendEnrollmentGrant(dst []byte, grant membershipgrant.Grant) {
	if len(dst) < enrollmentGrantBytes {
		return
	}
	clear(dst[:enrollmentGrantBytes])
	if grant == (membershipgrant.Grant{}) {
		return
	}
	c := wireCursor{buf: dst}
	c.putGroup(grant.Group)
	c.put(grant.TransitionID[:])
	c.putU64(grant.MetadataEpoch)
	c.putU64(grant.CatalogGeneration)
	c.putU64(grant.InitialReplicaSetVersion)
	for _, voter := range grant.InitialVoters {
		c.putU64(voter)
	}
	c.put(grant.InitialRosterDigest[:])
	c.put(grant.InitialDescriptorDigest[:])
	c.putU64(grant.SourceMember)
	c.putU64(grant.TargetMember)
	c.put(grant.TargetNode[:])
}

func openEnrollmentGrant(src []byte) membershipgrant.Grant {
	if len(src) != enrollmentGrantBytes {
		return membershipgrant.Grant{}
	}
	var grant membershipgrant.Grant
	c := wireCursor{buf: src}
	grant.Group = c.group()
	c.take(grant.TransitionID[:])
	grant.MetadataEpoch = c.u64()
	grant.CatalogGeneration = c.u64()
	grant.InitialReplicaSetVersion = c.u64()
	for index := range grant.InitialVoters {
		grant.InitialVoters[index] = c.u64()
	}
	c.take(grant.InitialRosterDigest[:])
	c.take(grant.InitialDescriptorDigest[:])
	grant.SourceMember = c.u64()
	grant.TargetMember = c.u64()
	c.take(grant.TargetNode[:])
	return grant
}

// OpenEnrollmentRequest reads a complete bounded request from a connection or
// any io.Reader. The endpoint is discovery data; the target verifier remains
// the only authority for accepting it.
func OpenEnrollmentRequest(reader io.Reader) (EnrollmentIntent, error) {
	if reader == nil {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	header := make([]byte, enrollmentRequestHeaderBytes)
	if _, err := io.ReadFull(reader, header); err != nil {
		return EnrollmentIntent{}, errors.Join(ErrEnrollmentControl, err)
	}
	if !bytes.Equal(header[:8], enrollmentRequestMagic[:]) || header[8] != enrollmentControlVersion ||
		header[9] != 0 || binary.BigEndian.Uint16(header[10:12]) != 0 {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	endpointBytes := int(binary.BigEndian.Uint16(header[12:14]))
	if endpointBytes == 0 || endpointBytes > MaxPeerEndpointBytes {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	endpoint := make([]byte, endpointBytes)
	if _, err := io.ReadFull(reader, endpoint); err != nil {
		return EnrollmentIntent{}, errors.Join(ErrEnrollmentControl, err)
	}
	var intent EnrollmentIntent
	c := wireCursor{buf: header, off: 14}
	c.take(intent.Digest[:])
	c.take(intent.Domain.ClusterID[:])
	c.take(intent.Domain.ClusterIncarnation[:])
	c.take(intent.Peer.NodeID[:])
	intent.Peer.Node = intent.Peer.NodeID
	intent.Peer.Incarnation = c.u64()
	intent.Peer.Revision = c.u64()
	c.take(intent.Peer.ServiceKeyDigest[:])
	intent.Peer.State = PeerState(c.u8())
	intent.Group = c.group()
	intent.Member = Member{Group: intent.Group}
	intent.Member.ReplicaSetVersion = c.u64()
	intent.Member.MemberID = c.u64()
	c.take(intent.Member.Node[:])
	intent.Member.Role = MemberRole(c.u8())
	c.take(intent.ExpectedRosterDigest[:])
	intent.DirectoryRevision = c.u64()
	intent.Grant = openEnrollmentGrant(header[c.off : c.off+enrollmentGrantBytes])
	intent.Peer.TrustDomain = intent.Domain
	intent.Peer.Endpoint = string(endpoint)
	intent.Peer.Address = intent.Peer.Endpoint
	intent.Peer.EnrollmentDigest = intent.Digest
	if _, err := canonicalEnrollmentIntent(intent); err != nil {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	return intent, nil
}

// WriteEnrollmentAck writes a complete fixed receipt.
func WriteEnrollmentAck(writer io.Writer, ack EnrollmentAck) error {
	if !ack.valid() {
		return ErrEnrollmentControl
	}
	return writeEnrollmentResponseFrame(writer, enrollmentResponseKindAck, ack)
}

// writeEnrollmentConflict writes the current-revision hint in place of a
// receipt. currentRevision is the registry's own PeerDirectoryRevision after
// the rejection, i.e. the value a corrected retry must supply.
func writeEnrollmentConflict(writer io.Writer, currentRevision uint64) error {
	if currentRevision == 0 {
		return ErrEnrollmentControl
	}
	return writeEnrollmentResponseFrame(writer, enrollmentResponseKindConflict,
		EnrollmentAck{DirectoryRevision: currentRevision})
}

func writeEnrollmentResponseFrame(writer io.Writer, kind byte, ack EnrollmentAck) error {
	if writer == nil {
		return ErrEnrollmentControl
	}
	raw := make([]byte, enrollmentAckBytes)
	copy(raw[:8], enrollmentAckMagic[:])
	raw[8] = enrollmentControlVersion
	raw[9] = kind
	c := wireCursor{buf: raw, off: 12}
	c.put(ack.IntentDigest[:])
	c.putGroup(ack.Group)
	c.putU64(ack.MemberID)
	c.putU64(ack.DirectoryRevision)
	c.put(ack.Node[:])
	c.put(ack.PeerDirectoryDigest[:])
	c.put(ack.RosterDigest[:])
	return writeFull(writer, raw)
}

// openEnrollmentConflict reads either a committed receipt or a current-
// revision hint. Exactly one of the two results is meaningful: a nonzero
// conflictRevision means the target rejected the intent and ack is zero;
// otherwise ack is the valid, committed receipt.
func openEnrollmentConflict(reader io.Reader) (ack EnrollmentAck, conflictRevision uint64, err error) {
	ack, kind, err := openEnrollmentResponseFrame(reader)
	if err != nil {
		return EnrollmentAck{}, 0, err
	}
	switch kind {
	case enrollmentResponseKindAck:
		if !ack.valid() {
			return EnrollmentAck{}, 0, ErrEnrollmentControl
		}
		return ack, 0, nil
	case enrollmentResponseKindConflict:
		if ack.DirectoryRevision == 0 {
			return EnrollmentAck{}, 0, ErrEnrollmentControl
		}
		return EnrollmentAck{}, ack.DirectoryRevision, nil
	default:
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	}
}

func openEnrollmentResponseFrame(reader io.Reader) (EnrollmentAck, byte, error) {
	if reader == nil {
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	}
	raw := make([]byte, enrollmentAckBytes)
	if _, err := io.ReadFull(reader, raw); err != nil {
		return EnrollmentAck{}, 0, errors.Join(ErrEnrollmentControl, err)
	}
	if !bytes.Equal(raw[:8], enrollmentAckMagic[:]) || raw[8] != enrollmentControlVersion ||
		raw[10] != 0 || raw[11] != 0 {
		return EnrollmentAck{}, 0, ErrEnrollmentControl
	}
	kind := raw[9]
	var ack EnrollmentAck
	c := wireCursor{buf: raw, off: 12}
	c.take(ack.IntentDigest[:])
	ack.Group = c.group()
	ack.MemberID = c.u64()
	ack.DirectoryRevision = c.u64()
	c.take(ack.Node[:])
	c.take(ack.PeerDirectoryDigest[:])
	c.take(ack.RosterDigest[:])
	return ack, kind, nil
}

func canonicalEnrollmentIntent(intent EnrollmentIntent) (EnrollmentIntent, error) {
	if intent.Digest == ([32]byte{}) || !validTrustDomain(intent.Domain) ||
		intent.DirectoryRevision == 0 || intent.Group == (raftmember.GroupKey{}) ||
		intent.ExpectedRosterDigest == ([32]byte{}) {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	peer, err := intent.Peer.normalized(intent.Domain)
	if err != nil || peer.NodeID == (NodeID{}) || peer.ServiceKeyDigest == ([32]byte{}) ||
		peer.State != PeerEnrolled || peer.Endpoint == "" || peer.Address != peer.Endpoint {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	if intent.Member.Group != intent.Group || intent.Member.Node != peer.NodeID ||
		intent.Member.Role != MemberEnrolled {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	if err := validateMember(intent.Member); err != nil {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	if intent.Grant != (membershipgrant.Grant{}) &&
		(!intent.Grant.Valid() || intent.Grant.Group != intent.Group ||
			intent.Grant.Digest() != intent.Digest ||
			intent.Grant.InitialReplicaSetVersion != intent.Member.ReplicaSetVersion ||
			intent.Grant.TargetMember != intent.Member.MemberID ||
			[16]byte(intent.Grant.TargetNode) != intent.Peer.NodeID) {
		return EnrollmentIntent{}, ErrEnrollmentControl
	}
	peer.EnrollmentDigest = intent.Digest
	intent.Peer = peer
	return intent, nil
}

func enrollmentControlDeadline(ctx context.Context, requested time.Time) time.Time {
	if requested.IsZero() {
		return time.Time{}
	}
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(requested) {
		return deadline
	}
	return requested
}

package nodecontrol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
)

// Digest returns a stable hash over the exact wire request, including its
// payload. It is persisted before callbacks so a different manifest cannot be
// retried under the same intent ID.
func (request Request) Digest() [32]byte {
	raw, err := AppendRequest(nil, request)
	if err != nil {
		return [32]byte{}
	}
	return sha256.Sum256(raw)
}

func (request Request) valid() bool {
	return request.metadataValid() && len(request.Payload) > 0 && len(request.Payload) <= MaxPayloadBytes
}

func validGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) && group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) && group.GroupID != ([16]byte{})
}

// RequestDiscriminator identifies the grammar for internal/shardcontrol.Mux.
func RequestDiscriminator() [8]byte { return requestMagic }

func AppendRequest(dst []byte, request Request) ([]byte, error) {
	if !request.valid() || len(dst) > math.MaxInt-requestHeaderBytes-len(request.Payload) {
		return dst, ErrControl
	}
	start := len(dst)
	total := requestHeaderBytes + len(request.Payload)
	dst = slices.Grow(dst, total)[:start+total]
	b := dst[start:]
	clear(b[:requestHeaderBytes])
	copy(b[:8], requestMagic[:])
	b[8], b[9] = requestVersion, byte(request.Phase)
	copy(b[12:44], request.IntentID[:])
	copy(b[44:76], request.IntentDigest[:])
	appendGroup(b[76:148], request.Group)
	binary.BigEndian.PutUint64(b[148:156], request.TargetMember)
	copy(b[156:172], request.TargetNode[:])
	binary.BigEndian.PutUint64(b[172:180], request.TargetNodeIncarnation)
	copy(b[180:196], request.TargetStoreID[:])
	binary.BigEndian.PutUint64(b[196:204], request.TargetNodeRevision)
	binary.BigEndian.PutUint32(b[204:208], uint32(len(request.Payload)))
	copy(b[requestHeaderBytes:], request.Payload)
	return dst, nil
}

func openRequestHeader(raw []byte) (Request, int, error) {
	if len(raw) < requestHeaderBytes || !bytes.Equal(raw[:8], requestMagic[:]) || raw[8] != requestVersion ||
		raw[10] != 0 || raw[11] != 0 || binary.BigEndian.Uint32(raw[208:212]) != 0 {
		return Request{}, 0, ErrControl
	}
	payloadBytes := int(binary.BigEndian.Uint32(raw[204:208]))
	if payloadBytes == 0 || payloadBytes > MaxPayloadBytes {
		return Request{}, 0, ErrControl
	}
	var request Request
	request.Phase = Phase(raw[9])
	copy(request.IntentID[:], raw[12:44])
	copy(request.IntentDigest[:], raw[44:76])
	request.Group = openGroup(raw[76:148])
	request.TargetMember = binary.BigEndian.Uint64(raw[148:156])
	copy(request.TargetNode[:], raw[156:172])
	request.TargetNodeIncarnation = binary.BigEndian.Uint64(raw[172:180])
	copy(request.TargetStoreID[:], raw[180:196])
	request.TargetNodeRevision = binary.BigEndian.Uint64(raw[196:204])
	if !request.metadataValid() {
		return Request{}, 0, ErrControl
	}
	return request, payloadBytes, nil
}

func (request Request) metadataValid() bool {
	return request.Phase.valid() && request.IntentID != ([32]byte{}) && request.IntentDigest != (replication.Digest{}) &&
		validGroup(request.Group) && request.TargetMember != 0 && request.TargetNode != (rafttransport.NodeID{}) &&
		request.TargetNodeIncarnation != 0 && request.TargetStoreID != ([16]byte{}) && request.TargetNodeRevision != 0
}

func OpenRequest(raw []byte) (Request, error) {
	request, payloadBytes, err := openRequestHeader(raw)
	if err != nil || len(raw) != requestHeaderBytes+payloadBytes {
		return Request{}, ErrControl
	}
	request.Payload = bytes.Clone(raw[requestHeaderBytes:])
	if !request.valid() {
		return Request{}, ErrControl
	}
	return request, nil
}

// readRequestHeader reads and validates only the fixed portion. Service.Serve
// uses this before allocating the request payload so the authenticated
// endpoint's concurrency bound covers hostile large frames as well.
func readRequestHeader(reader io.Reader) (Request, int, error) {
	var header [requestHeaderBytes]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return Request{}, 0, err
	}
	return openRequestHeader(header[:])
}

func WriteRequest(writer io.Writer, request Request) error {
	raw, err := AppendRequest(nil, request)
	if err != nil {
		return err
	}
	return writeFull(writer, raw)
}

func AppendResponse(dst []byte, record Record) ([]byte, error) {
	if !record.valid() || (record.State != StatePrepared && record.State != StateAdopted) {
		return dst, ErrControl
	}
	proof, err := vibejson.Marshal(&record.Proof)
	if err != nil || len(proof) == 0 || len(proof) > MaxProofBytes || len(dst) > math.MaxInt-responseHeaderBytes-len(proof) {
		return dst, errors.Join(ErrControl, err)
	}
	start := len(dst)
	total := responseHeaderBytes + len(proof)
	dst = slices.Grow(dst, total)[:start+total]
	b := dst[start:]
	clear(b[:responseHeaderBytes])
	copy(b[:8], responseMagic[:])
	b[8], b[9] = responseVersion, byte(record.State)
	binary.BigEndian.PutUint64(b[12:20], record.Revision)
	copy(b[20:52], record.IntentID[:])
	copy(b[52:84], record.PreparationDigest[:])
	copy(b[84:116], record.AdoptionDigest[:])
	binary.BigEndian.PutUint32(b[116:120], uint32(len(proof)))
	// b[120:124] is reserved and remains zero.
	copy(b[responseHeaderBytes:], proof)
	return dst, nil
}

func OpenResponse(raw []byte) (Record, error) {
	if len(raw) < responseHeaderBytes || !bytes.Equal(raw[:8], responseMagic[:]) || raw[8] != responseVersion ||
		raw[10] != 0 || raw[11] != 0 {
		return Record{}, ErrControl
	}
	if !allZero(raw[120:124]) {
		return Record{}, ErrControl
	}
	proofBytes := int(binary.BigEndian.Uint32(raw[116:120]))
	if proofBytes == 0 || proofBytes > MaxProofBytes || len(raw) != responseHeaderBytes+proofBytes {
		return Record{}, ErrControl
	}
	var record Record
	record.State = State(raw[9])
	record.Revision = binary.BigEndian.Uint64(raw[12:20])
	copy(record.IntentID[:], raw[20:52])
	copy(record.PreparationDigest[:], raw[52:84])
	copy(record.AdoptionDigest[:], raw[84:116])
	if err := vibejson.Unmarshal(raw[responseHeaderBytes:], &record.Proof); err != nil {
		return Record{}, errors.Join(ErrControl, err)
	}
	canonical, err := vibejson.Marshal(&record.Proof)
	if err != nil || !bytes.Equal(canonical, raw[responseHeaderBytes:]) {
		return Record{}, errors.Join(ErrControl, err)
	}
	if !record.valid() || (record.State != StatePrepared && record.State != StateAdopted) || record.Proof.IntentID != record.IntentID {
		return Record{}, ErrControl
	}
	return record, nil
}

func ReadResponse(reader io.Reader) (Record, error) {
	var header [responseHeaderBytes]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return Record{}, err
	}
	if bytes.Equal(header[:8], responseErrorMagic[:]) {
		size := int(binary.BigEndian.Uint32(header[116:120]))
		if header[8] != responseVersion || !allZero(header[9:116]) || !allZero(header[120:]) || size == 0 || size > maxPreparationSourceErrorBytes {
			return Record{}, ErrBound
		}
		detail := make([]byte, size)
		if _, err := io.ReadFull(reader, detail); err != nil {
			return Record{}, err
		}
		return Record{}, fmt.Errorf("%w: remote node: %s", ErrControl, detail)
	}
	proofBytes := int(binary.BigEndian.Uint32(header[116:120]))
	if proofBytes == 0 || proofBytes > MaxProofBytes {
		return Record{}, ErrControl
	}
	raw := make([]byte, responseHeaderBytes+proofBytes)
	copy(raw, header[:])
	if _, err := io.ReadFull(reader, raw[responseHeaderBytes:]); err != nil {
		return Record{}, err
	}
	return OpenResponse(raw)
}

func WriteResponse(writer io.Writer, record Record) error {
	raw, err := AppendResponse(nil, record)
	if err != nil {
		return err
	}
	return writeFull(writer, raw)
}

func allZero(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}

func appendGroup(dst []byte, group raftmember.GroupKey) {
	copy(dst[0:16], group.ClusterID[:])
	copy(dst[16:32], group.ClusterIncarnation[:])
	binary.BigEndian.PutUint64(dst[32:40], group.TopologyRecoveryEpoch)
	copy(dst[40:56], group.ShardIncarnation[:])
	copy(dst[56:72], group.GroupID[:])
}

func openGroup(src []byte) (group raftmember.GroupKey) {
	copy(group.ClusterID[:], src[0:16])
	copy(group.ClusterIncarnation[:], src[16:32])
	group.TopologyRecoveryEpoch = binary.BigEndian.Uint64(src[32:40])
	copy(group.ShardIncarnation[:], src[40:56])
	copy(group.GroupID[:], src[56:72])
	return group
}

func writeFull(writer io.Writer, data []byte) error {
	for len(data) != 0 {
		written, err := writer.Write(data)
		if written > 0 {
			data = data[written:]
		}
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// Client performs one bounded authenticated request. It deliberately leaves
// retries to the caller, because a transport failure after the write is an
// unknown outcome that must be resolved by the durable journal.
type StreamOpener interface {
	OpenShardControl(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error)
}

type ClientOptions struct {
	Opener        StreamOpener
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
}

type Client struct {
	opener        StreamOpener
	readDeadline  rafttransport.DeadlineFunc
	writeDeadline rafttransport.DeadlineFunc
}

func NewClient(options ClientOptions) (*Client, error) {
	if options.Opener == nil || options.ReadDeadline == nil || options.WriteDeadline == nil {
		return nil, ErrControl
	}
	return &Client{opener: options.Opener, readDeadline: options.ReadDeadline, writeDeadline: options.WriteDeadline}, nil
}

func (client *Client) Execute(ctx context.Context, target rafttransport.NodeID, request Request) (Record, error) {
	if client == nil || ctx == nil || target == (rafttransport.NodeID{}) || !request.valid() || request.TargetNode != target {
		return Record{}, ErrControl
	}
	connection, err := client.opener.OpenShardControl(ctx, target)
	if err != nil {
		if connection != nil {
			_ = connection.Close()
		}
		return Record{}, err
	}
	if connection == nil {
		return Record{}, ErrControl
	}
	defer connection.Close()
	peer := connection.PeerIdentity()
	wantDomain := rafttransport.TrustDomain{ClusterID: request.Group.ClusterID, ClusterIncarnation: request.Group.ClusterIncarnation}
	if connection.TrafficClass() != rafttransport.TrafficShardControl || peer.TrustDomain != wantDomain || peer.Node != target {
		return Record{}, ErrUnauthorized
	}
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if deadline := nodeInfoBoundedDeadline(ctx, client.writeDeadline()); deadline.IsZero() {
		return Record{}, ErrControl
	} else if err = connection.SetWriteDeadline(deadline); err != nil {
		return Record{}, err
	}
	if err = WriteRequest(connection, request); err != nil {
		return Record{}, errors.Join(ErrOutcomeUnknown, err)
	}
	if deadline := nodeInfoBoundedDeadline(ctx, client.readDeadline()); deadline.IsZero() {
		return Record{}, ErrOutcomeUnknown
	} else if err = connection.SetReadDeadline(deadline); err != nil {
		return Record{}, errors.Join(ErrOutcomeUnknown, err)
	}
	record, err := ReadResponse(connection)
	if err != nil {
		return Record{}, errors.Join(ErrOutcomeUnknown, err)
	}
	if record.IntentID != request.IntentID || !proofMatchesRequest(record.Proof, request) ||
		record.PreparationDigest != request.PrepareVariant().Digest() ||
		(request.Phase == PhasePrepare && record.State != StatePrepared && record.State != StateAdopted) ||
		(request.Phase == PhaseAdopt && (record.State != StateAdopted || record.AdoptionDigest != request.Digest())) {
		return Record{}, ErrConflict
	}
	return record, nil
}

func proofMatchesRequest(proof gateway.PreparedReplicaProof, request Request) bool {
	return proof.Valid() && proof.IntentID == request.IntentID && proof.Group == request.Group &&
		proof.TargetMember == request.TargetMember && proof.TargetNode == request.TargetNode &&
		proof.TargetNodeIncarnation == request.TargetNodeIncarnation && proof.TargetStoreID == request.TargetStoreID
}

// Error replies are diagnostic only: callers retain the unknown-outcome fence
// and must retry the durable intent before inferring whether a write occurred.
func writeResponseError(writer io.Writer, failure error) error {
	detail := strings.NewReplacer("\x00", "", "\r", " ", "\n", " ").Replace(failure.Error())
	if len(detail) > maxPreparationSourceErrorBytes {
		detail = detail[:maxPreparationSourceErrorBytes]
	}
	if detail == "" {
		detail = ErrControl.Error()
	}
	var header [responseHeaderBytes]byte
	copy(header[:8], responseErrorMagic[:])
	header[8] = responseVersion
	binary.BigEndian.PutUint32(header[116:120], uint32(len(detail)))
	if err := writeFull(writer, header[:]); err != nil {
		return err
	}
	return writeFull(writer, []byte(detail))
}

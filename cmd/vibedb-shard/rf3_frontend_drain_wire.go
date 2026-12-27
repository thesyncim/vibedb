package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// readFromConnection is kept separate from the servicetls dial so the exact
// wire and post-handshake identity fence can be exercised with a bounded
// in-memory PeerConnection in focused tests. Production callers reach it only
// after Client.Dial has completed the GatewayControl TLS handshake.
func (reader *rf3FrontendDrainPreparedAckCutReader) readFromConnection(
	ctx context.Context, connection rafttransport.PeerConnection,
	seed nodecontrol.BootstrapGatewaySeed,
	request frontenddrain.PreparedAckRequest,
) (frontenddrain.PreparedAckCut, error) {
	return reader.readFromConnectionClass(ctx, connection, seed, request,
		rafttransport.TrafficGatewayControl, false)
}

func (reader *rf3FrontendDrainPreparedAckCutReader) readFromConnectionClass(
	ctx context.Context, connection rafttransport.PeerConnection,
	seed nodecontrol.BootstrapGatewaySeed,
	request frontenddrain.PreparedAckRequest,
	trafficClass rafttransport.TrafficClass,
	physicalSource bool,
) (frontenddrain.PreparedAckCut, error) {
	if reader == nil || ctx == nil || connection == nil || !seed.Valid() || !request.Valid() {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	}
	if request.SourcePrincipal != seed.NodeID || request.SourcePrincipalKeyDigest != [sha256.Size]byte(seed.SPKIPinDigest) {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderAuth
	}
	query := frontenddrain.PreparedAckCutReadRequest{
		Operation: frontenddrain.CutOperationInstallExact, RequirePrepared: request.RequirePrepared,
		Nonce: request.Nonce, DrainID: request.DrainID, GrantDigest: request.GrantDigest,
		ReceiverNode: request.ReceiverNode, ReceiverIncarnation: request.ReceiverIncarnation,
		ReceiverServiceKeyDigest: request.ReceiverServiceKeyDigest,
		ReceiverNodeRevision:     request.ReceiverNodeRevision, SourceFloor: request.SourceCut.ReadFloor(),
		SourceCutDigest: request.SourceCutDigest(),
	}
	return reader.readQueryFromConnectionClass(ctx, connection, seed, query, trafficClass, physicalSource)
}

func (reader *rf3FrontendDrainPreparedAckCutReader) readQueryFromConnectionClass(
	ctx context.Context, connection rafttransport.PeerConnection,
	seed nodecontrol.BootstrapGatewaySeed,
	query frontenddrain.PreparedAckCutReadRequest,
	trafficClass rafttransport.TrafficClass,
	physicalSource bool,
) (frontenddrain.PreparedAckCut, error) {
	if reader == nil || ctx == nil || connection == nil || !seed.Valid() || !query.Valid() {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	}
	peer := connection.PeerIdentity()
	if connection.TrafficClass() != trafficClass ||
		peer.TrustDomain != reader.trust || peer.Node != seed.NodeID ||
		connection.PeerKeyDigest() != [sha256.Size]byte(seed.SPKIPinDigest) {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderAuth
	}
	if query.Operation == frontenddrain.CutOperationInstallExact &&
		(query.SourceCutDigest == ([32]byte{}) || query.SourceFloor == (frontenddrain.PreparedAckCutReadFloor{})) {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	}
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	encoded := query.Marshal()
	if len(encoded) != frontenddrain.PreparedAckCutReadRequestBytes {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	}
	if deadline := rf3FrontendDrainPreparedAckBoundedDeadline(ctx, reader.writeDeadline()); deadline.IsZero() {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	} else if err := connection.SetWriteDeadline(deadline); err != nil {
		return frontenddrain.PreparedAckCut{}, err
	}
	if err := writeRF3FrontendDrainPreparedAckFrame(connection, encoded); err != nil {
		return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
	}
	if deadline := rf3FrontendDrainPreparedAckBoundedDeadline(ctx, reader.readDeadline()); deadline.IsZero() {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	} else if err := connection.SetReadDeadline(deadline); err != nil {
		return frontenddrain.PreparedAckCut{}, err
	}
	discriminator := make([]byte, len(frontenddrain.PreparedAckCutReadResponseDiscriminator))
	if _, err := io.ReadFull(connection, discriminator); err != nil {
		return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
	}
	if bytes.Equal(discriminator, frontenddrain.PreparedAckCutReadMovedResponseDiscriminator[:]) {
		raw := make([]byte, frontenddrain.PreparedAckCutReadMovedResponseBytes)
		copy(raw, discriminator)
		if _, err := io.ReadFull(connection, raw[len(discriminator):]); err != nil {
			return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
		}
		if _, err := frontenddrain.OpenPreparedAckCutReadMovedResponse(raw, query); err != nil {
			return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
		}
		return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderState, frontenddrain.ErrPreparedAckCutMoved)
	}
	if !bytes.Equal(discriminator, frontenddrain.PreparedAckCutReadResponseDiscriminator[:]) {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	}
	header := make([]byte, frontenddrain.PreparedAckCutReadResponseHeaderBytes)
	copy(header, discriminator)
	if _, err := io.ReadFull(connection, header[len(discriminator):]); err != nil {
		return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
	}
	cutBytes := binary.LittleEndian.Uint32(header[frontenddrain.PreparedAckCutReadResponseCutBytesOffset : frontenddrain.PreparedAckCutReadResponseCutBytesOffset+4])
	if cutBytes == 0 || uint64(cutBytes) > frontenddrain.MaxPreparedAckCutBytes {
		return frontenddrain.PreparedAckCut{}, errRF3FrontendDrainPreparedAckReaderWire
	}
	raw := make([]byte, len(header)+int(cutBytes)+sha256.Size)
	copy(raw, header)
	if _, err := io.ReadFull(connection, raw[len(header):]); err != nil {
		return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
	}
	response, err := frontenddrain.OpenPreparedAckCutReadResponse(raw, query)
	if err != nil || !response.Valid(query) {
		return frontenddrain.PreparedAckCut{}, errors.Join(errRF3FrontendDrainPreparedAckReaderWire, err)
	}
	if query.Operation == frontenddrain.CutOperationInstallExact && response.Cut.Digest() != query.SourceCutDigest {
		return frontenddrain.PreparedAckCut{}, fmt.Errorf("exact source cut digest: %w", errRF3FrontendDrainPreparedAckReaderState)
	}
	if physicalSource {
		if !rf3FrontendDrainPreparedAckPhysicalSourceCutMatchesQuery(response.Cut, query, seed) {
			return frontenddrain.PreparedAckCut{}, fmt.Errorf("physical source identity or drain subject: %w", errRF3FrontendDrainPreparedAckReaderState)
		}
	} else if !rf3FrontendDrainPreparedAckSourceCutMatchesQuery(response.Cut, query, seed) {
		return frontenddrain.PreparedAckCut{}, fmt.Errorf("gateway source identity or drain subject: %w", errRF3FrontendDrainPreparedAckReaderState)
	}
	return response.Cut, nil
}

func rf3FrontendDrainPreparedAckBoundedDeadline(ctx context.Context, configured time.Time) time.Time {
	if ctx == nil || configured.IsZero() {
		return time.Time{}
	}
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(configured) {
		return deadline
	}
	return configured
}

func writeRF3FrontendDrainPreparedAckFrame(writer io.Writer, frame []byte) error {
	for len(frame) != 0 {
		written, err := writer.Write(frame)
		if written > 0 {
			frame = frame[written:]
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

func rf3FrontendDrainPreparedAckSourceCutMatchesQuery(
	cut frontenddrain.PreparedAckCut,
	query frontenddrain.PreparedAckCutReadRequest,
	seed nodecontrol.BootstrapGatewaySeed,
) bool {
	if !cut.Valid() || !query.Valid() || !seed.Valid() ||
		query.ReceiverNode == (rafttransport.NodeID{}) {
		return false
	}
	foundSource := false
	for _, binding := range cut.ServiceDirectory.Bindings {
		if binding.Principal != seed.NodeID {
			continue
		}
		if foundSource || !binding.Valid() || binding.Roles&serviceauthz.ServiceRoleGateway == 0 ||
			binding.KeyDigest != [sha256.Size]byte(seed.SPKIPinDigest) ||
			binding.GatewayIncarnation != seed.Incarnation ||
			(binding.Lifecycle != serviceauthz.ServiceActive && binding.Lifecycle != serviceauthz.ServiceDraining) {
			return false
		}
		foundSource = true
	}
	if !foundSource {
		return false
	}
	return rf3FrontendDrainPreparedAckSubjectMatchesQuery(cut, query)
}

// The source publishes the current durable cut. A drain's continuation grant
// retains its creator identity; that identity is not the controller responsible
// for publishing lifecycle changes after recovery.
func rf3FrontendDrainPreparedAckSubjectMatchesQuery(
	cut frontenddrain.PreparedAckCut, query frontenddrain.PreparedAckCutReadRequest,
) bool {
	if query.DrainID == ([32]byte{}) {
		return query.GrantDigest == ([32]byte{})
	}
	if query.GrantDigest == ([32]byte{}) {
		foundSubject := false
		for _, subject := range cut.Subjects {
			if subject.DrainID != query.DrainID {
				continue
			}
			if foundSubject || !subject.Valid() || subject.GrantDigest != ([32]byte{}) ||
				(query.RequirePrepared && subject.Lifecycle != uint8(gateway.FrontendDrainPrepared)) {
				return false
			}
			foundSubject = true
		}
		return foundSubject
	}
	foundGrant := false
	for _, grant := range cut.ServiceDirectory.ContinuationGrants {
		if grant.GrantDigest != query.GrantDigest {
			continue
		}
		if !grant.Valid() || (query.RequirePrepared && grant.State != serviceauthz.ContinuationGrantPrepared) ||
			grant.DrainID != query.DrainID {
			return false
		}
		if foundGrant {
			return false
		}
		foundGrant = true
	}
	return foundGrant
}

// rf3FrontendDrainPreparedAckPhysicalSourceCutMatchesQuery verifies the
// source identity carried by a TrafficShardControl reply. Physical sources
// publish the canonical cut from storage and therefore do not carry a gateway
// binding for the source itself. Both no-subject source operations are valid:
// ReadLatest obtains a current cut, while InstallExact rechecks the exact
// digest for a publication that has no frontend drain subject.
func rf3FrontendDrainPreparedAckPhysicalSourceCutMatchesQuery(
	cut frontenddrain.PreparedAckCut,
	query frontenddrain.PreparedAckCutReadRequest,
	seed nodecontrol.BootstrapGatewaySeed,
) bool {
	if !cut.Valid() || !query.Valid() || !seed.Valid() ||
		(query.Operation != frontenddrain.CutOperationReadLatest && query.Operation != frontenddrain.CutOperationInstallExact) ||
		query.Operation == frontenddrain.CutOperationReadLatest &&
			(query.DrainID != ([32]byte{}) || query.GrantDigest != ([32]byte{})) {
		return false
	}
	foundSource := false
	for _, binding := range cut.ServiceDirectory.Bindings {
		if binding.Principal != seed.NodeID {
			continue
		}
		if foundSource || !binding.Valid() || binding.PhysicalNode != seed.NodeID ||
			binding.PhysicalIncarnation != seed.Incarnation ||
			binding.KeyDigest != [32]byte(seed.SPKIPinDigest) ||
			binding.Roles&serviceauthz.ServiceRoleStorage == 0 ||
			(binding.Lifecycle != serviceauthz.ServiceActive && binding.Lifecycle != serviceauthz.ServiceDraining) {
			return false
		}
		foundSource = true
	}
	if !foundSource {
		return false
	}
	rosterMatch := false
	for _, source := range cut.SourceRoster {
		if source.Valid() && source.NodeID == seed.NodeID && source.Incarnation == seed.Incarnation &&
			source.ControlAddress != "" && source.SPKIPinDigest == [32]byte(seed.SPKIPinDigest) {
			rosterMatch = true
			break
		}
	}
	if !rosterMatch {
		return false
	}
	return rf3FrontendDrainPreparedAckSubjectMatchesQuery(cut, query)
}

func rf3FrontendDrainPreparedAckCutPublishedBy(
	cut frontenddrain.PreparedAckCut, principal rafttransport.NodeID, key [32]byte,
) bool {
	if !cut.Valid() || principal == (rafttransport.NodeID{}) || key == ([32]byte{}) {
		return false
	}
	for _, binding := range cut.ServiceDirectory.Bindings {
		if binding.Principal == principal && binding.KeyDigest == key &&
			binding.Roles&serviceauthz.ServiceRoleGateway != 0 &&
			(binding.Lifecycle == serviceauthz.ServiceActive || binding.Lifecycle == serviceauthz.ServiceDraining) {
			return true
		}
	}
	return false
}

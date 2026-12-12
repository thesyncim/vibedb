package frontenddrain

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func benchPreparedAckCut(b *testing.B) (PreparedAckCut, [32]byte) {
	b.Helper()
	trust := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	storage := rafttransport.NodeID{3}
	gateway := rafttransport.NodeID{4}
	group := raftmember.GroupKey{ClusterID: [16]byte{5}, ClusterIncarnation: [16]byte{6}, ShardIncarnation: [16]byte{7}, GroupID: [16]byte{8}}
	drainID := [32]byte{9}
	scope := serviceauthz.FrontendContinuationScopeRecord{
		Protocol: serviceauthz.FrontendScopeNative, Action: serviceauthz.FrontendActionForwardedData,
		Capability: serviceauthz.CapabilityDataRead, Operation: serviceauthz.ServiceOperationForwardedRead,
		Group: group,
	}
	grant, err := serviceauthz.NewCommittedFrontendContinuationGrant(serviceauthz.CommittedFrontendContinuationGrant{
		TrustDomain: trust, PhysicalNode: storage, PhysicalIncarnation: 2,
		PeerKeyDigest: [32]byte{11}, GatewayServiceID: gateway,
		GatewaySessionID: [16]byte{12}, GatewaySessionRevision: 13, DrainID: drainID,
		AdmissionEpoch: 14, AcceptedConnectionTokens: []serviceauthz.FrontendConnToken{{15}},
		AcceptedConnectionProtocols: []serviceauthz.FrontendContinuationScope{serviceauthz.FrontendScopeNative},
		AdmissionClosedProofDigest:  [32]byte{16}, Revision: 17,
		State: serviceauthz.ContinuationGrantPrepared,
	})
	if err != nil {
		b.Fatal(err)
	}
	bindings := []serviceauthz.ServiceBinding{
		{Principal: storage, PhysicalNode: storage, PhysicalIncarnation: 2, KeyDigest: [32]byte{10},
			Roles: serviceauthz.ServiceRoleStorage, Lifecycle: serviceauthz.ServiceActive},
		{Principal: gateway, PhysicalNode: storage, PhysicalIncarnation: 2, KeyDigest: [32]byte{11},
			Roles: serviceauthz.ServiceRoleGateway, Lifecycle: serviceauthz.ServiceActive,
			GatewayIncarnation: 3, SessionID: [16]byte{12}, SessionRevision: 13, ParticipantDigest: [32]byte{18}},
	}
	cut := PreparedAckCut{
		DirectoryRevision: 19, DirectoryDigest: [32]byte{20}, CatalogGeneration: 21,
		CatalogHeadDigest: [32]byte{22}, ServiceDirectoryRevision: 23,
		ServiceDirectory: serviceauthz.ServiceDirectoryCut{
			CatalogGeneration: 21, Revision: 23, TrustDomain: trust, PolicyGeneration: 24,
			Bindings: bindings, ForwardedScopes: []serviceauthz.FrontendContinuationScopeRecord{scope},
			ContinuationGrants: []serviceauthz.CommittedFrontendContinuationGrant{grant},
		},
	}
	var grantDigest [32]byte
	copy(grantDigest[:], grant.GrantDigest[:])
	return cut, grantDigest
}

func BenchmarkPreparedAckRequestMarshal(b *testing.B) {
	cut, grantDigest := benchPreparedAckCut(b)
	req := PreparedAckRequest{
		Nonce: [16]byte{25}, DrainID: [32]byte{9}, GrantDigest: grantDigest,
		SourcePrincipal: rafttransport.NodeID{26}, SourcePrincipalKeyDigest: [32]byte{27},
		ReceiverNode: rafttransport.NodeID{3}, ReceiverIncarnation: 2,
		ReceiverServiceKeyDigest: [32]byte{10}, ReceiverNodeRevision: 28, SourceCut: cut,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		raw, err := req.Marshal()
		if err != nil || len(raw) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenPreparedAckRequest(b *testing.B) {
	cut, grantDigest := benchPreparedAckCut(b)
	req := PreparedAckRequest{
		Nonce: [16]byte{25}, DrainID: [32]byte{9}, GrantDigest: grantDigest,
		SourcePrincipal: rafttransport.NodeID{26}, SourcePrincipalKeyDigest: [32]byte{27},
		ReceiverNode: rafttransport.NodeID{3}, ReceiverIncarnation: 2,
		ReceiverServiceKeyDigest: [32]byte{10}, ReceiverNodeRevision: 28, SourceCut: cut,
	}
	raw, err := req.Marshal()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := OpenPreparedAckRequest(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPreparedAckCutReadResponseMarshal(b *testing.B) {
	cut, grantDigest := benchPreparedAckCut(b)
	resp := PreparedAckCutReadResponse{
		Operation: CutOperationInstallExact,
		Nonce:     [16]byte{31}, DrainID: [32]byte{9}, GrantDigest: grantDigest,
		ReceiverNode: rafttransport.NodeID{3}, ReceiverIncarnation: 2,
		ReceiverServiceKeyDigest: [32]byte{10}, ReceiverNodeRevision: 28,
		DirectoryRevision: cut.DirectoryRevision, DirectoryDigest: cut.DirectoryDigest,
		CatalogGeneration: cut.CatalogGeneration, CatalogHeadDigest: cut.CatalogHeadDigest,
		ServiceDirectoryRevision: cut.ServiceDirectoryRevision,
		ServiceDirectoryDigest:   cut.ServiceDirectoryDigestValue(),
		SourceCutDigest:          cut.Digest(),
		Cut:                      cut,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		raw, err := resp.Marshal()
		if err != nil || len(raw) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenPreparedAckCutReadResponse(b *testing.B) {
	cut, grantDigest := benchPreparedAckCut(b)
	req := PreparedAckCutReadRequest{
		Operation: CutOperationInstallExact, Nonce: [16]byte{31}, DrainID: [32]byte{9}, GrantDigest: grantDigest,
		ReceiverNode: rafttransport.NodeID{3}, ReceiverIncarnation: 2,
		ReceiverServiceKeyDigest: [32]byte{10}, ReceiverNodeRevision: 28,
		SourceFloor: cut.ReadFloor(), SourceCutDigest: cut.Digest(),
	}
	resp := PreparedAckCutReadResponse{
		Operation: req.Operation, Nonce: req.Nonce, DrainID: req.DrainID, GrantDigest: req.GrantDigest,
		ReceiverNode: req.ReceiverNode, ReceiverIncarnation: req.ReceiverIncarnation,
		ReceiverServiceKeyDigest: req.ReceiverServiceKeyDigest, ReceiverNodeRevision: req.ReceiverNodeRevision,
		DirectoryRevision: cut.DirectoryRevision, DirectoryDigest: cut.DirectoryDigest,
		CatalogGeneration: cut.CatalogGeneration, CatalogHeadDigest: cut.CatalogHeadDigest,
		ServiceDirectoryRevision: cut.ServiceDirectoryRevision,
		ServiceDirectoryDigest:   cut.ServiceDirectoryDigestValue(), SourceCutDigest: req.SourceCutDigest,
		Cut: cut,
	}
	raw, err := resp.Marshal()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := OpenPreparedAckCutReadResponse(raw, req); err != nil {
			b.Fatal(err)
		}
	}
}

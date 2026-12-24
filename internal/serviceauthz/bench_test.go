//go:build !norepl

package serviceauthz

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func makeBenchDirectoryGate(tb testing.TB, numBindings, numFences, numGrants, tokensPerGrant int) (
	*ServiceDirectoryGate, AuthenticatedPeer, ServiceRequest, FrontendContinuationEnvelope, FrontendContinuationScopeRecord,
) {
	tb.Helper()
	trust := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	group := raftmember.GroupKey{ClusterID: [16]byte{5}, ClusterIncarnation: [16]byte{6}, ShardIncarnation: [16]byte{7}, GroupID: [16]byte{8}}

	bindings := make([]ServiceBinding, numBindings)
	for i := range bindings {
		var node rafttransport.NodeID
		binary.BigEndian.PutUint64(node[8:], uint64(i+1))
		var keyDigest [32]byte
		binary.BigEndian.PutUint64(keyDigest[24:], uint64(i+1000))
		var sessID [16]byte
		binary.BigEndian.PutUint64(sessID[8:], uint64(i+2000))
		var partDigest [32]byte
		binary.BigEndian.PutUint64(partDigest[24:], uint64(i+3000))
		fences := make([]ServiceFence, numFences)
		for j := range fences {
			var rel [16]byte
			binary.BigEndian.PutUint64(rel[8:], uint64(j+1))
			fences[j] = ServiceFence{
				Action:          ServiceActionGatewayCatalogRead,
				Operation:       ServiceOperationCatalogRead,
				Group:           group,
				Relation:        rel,
				SessionID:       sessID,
				SessionRevision: 1,
				IntentID:        [32]byte{1},
				FenceDigest:     [32]byte{2},
			}
		}
		bindings[i] = ServiceBinding{
			Principal:           node,
			PhysicalNode:        node,
			PhysicalIncarnation: 1,
			KeyDigest:           keyDigest,
			Roles:               ServiceRoleGateway,
			Lifecycle:           ServiceActive,
			GatewayIncarnation:  1,
			SessionID:           sessID,
			SessionRevision:     1,
			ParticipantDigest:   partDigest,
			InternalFences:      fences,
		}
	}

	targetBinding := bindings[len(bindings)/2]
	peer := AuthenticatedPeer{
		Identity:  rafttransport.PeerIdentity{TrustDomain: trust, Node: targetBinding.Principal},
		KeyDigest: targetBinding.KeyDigest,
	}
	targetFence := targetBinding.InternalFences[len(targetBinding.InternalFences)-1]
	req := ServiceRequest{
		Action:          targetFence.Action,
		Capability:      CapabilityTopology,
		Operation:       targetFence.Operation,
		Group:           targetFence.Group,
		Relation:        targetFence.Relation,
		SessionID:       targetFence.SessionID,
		SessionRevision: targetFence.SessionRevision,
		IntentID:        targetFence.IntentID,
		FenceDigest:     targetFence.FenceDigest,
	}

	grants := make([]CommittedFrontendContinuationGrant, numGrants)
	for g := range grants {
		b := bindings[g%len(bindings)]
		tokens := make([]FrontendConnToken, tokensPerGrant)
		protos := make([]FrontendContinuationScope, tokensPerGrant)
		for t := range tokens {
			binary.BigEndian.PutUint64(tokens[t][16:], uint64(g+1))
			binary.BigEndian.PutUint64(tokens[t][24:], uint64(t+1))
			protos[t] = FrontendScopeNative
		}
		slices.SortFunc(tokens, func(a, b FrontendConnToken) int { return bytes.Compare(a[:], b[:]) })
		var drainID [32]byte
		binary.BigEndian.PutUint64(drainID[24:], uint64(g+1))
		gr, err := NewCommittedFrontendContinuationGrant(CommittedFrontendContinuationGrant{
			TrustDomain:                 trust,
			PhysicalNode:                b.PhysicalNode,
			PhysicalIncarnation:         b.PhysicalIncarnation,
			PeerKeyDigest:               b.KeyDigest,
			GatewayServiceID:            b.Principal,
			GatewaySessionID:            b.SessionID,
			GatewaySessionRevision:      b.SessionRevision,
			DrainID:                     drainID,
			AdmissionEpoch:              1,
			AcceptedConnectionTokens:    tokens,
			AcceptedConnectionProtocols: protos,
			AdmissionClosedProofDigest:  [32]byte{9},
			Revision:                    1,
			State:                       ContinuationGrantPrepared,
		})
		if err != nil {
			tb.Fatal(err)
		}
		grants[g] = gr
	}

	scope := FrontendContinuationScopeRecord{
		Protocol:   FrontendScopeNative,
		Action:     FrontendActionForwardedData,
		Capability: CapabilityDataRead,
		Operation:  ServiceOperationForwardedRead,
		Group:      group,
	}
	cut := ServiceDirectoryCut{
		CatalogGeneration:  1,
		Revision:           1,
		TrustDomain:        trust,
		PolicyGeneration:   1,
		Bindings:           bindings,
		ForwardedScopes:    []FrontendContinuationScopeRecord{scope},
		ContinuationGrants: grants,
	}
	gate, err := NewServiceDirectoryGate(cut)
	if err != nil {
		tb.Fatal(err)
	}
	targetGrant := grants[0]
	targetPeer := AuthenticatedPeer{
		Identity:  rafttransport.PeerIdentity{TrustDomain: trust, Node: targetGrant.GatewayServiceID},
		KeyDigest: targetGrant.PeerKeyDigest,
	}
	env := FrontendContinuationEnvelope{
		GrantDigest: targetGrant.GrantDigest,
		ConnToken:   targetGrant.AcceptedConnectionTokens[len(targetGrant.AcceptedConnectionTokens)/2],
		Scope:       scope,
	}
	_ = targetPeer
	return gate, peer, req, env, scope
}

func BenchmarkServiceDirectoryCheckDelegate(b *testing.B) {
	gate, peer, _, _, _ := makeBenchDirectoryGate(b, 64, 4, 8, 16)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := gate.CheckDelegate(peer, 1, ServiceFence{}); got != DecisionAllow {
			b.Fatalf("got %v", got)
		}
	}
}

func BenchmarkServiceDirectoryCheckInternal64Fences(b *testing.B) {
	gate, peer, req, _, _ := makeBenchDirectoryGate(b, 64, 64, 1, 1)
	auth := Authority{Node: peer.Identity.Node, Generation: 1}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := gate.CheckInternal(peer, auth, req); got != DecisionAllow {
			b.Fatalf("got %v", got)
		}
	}
}

func BenchmarkServiceDirectoryCheckFrontendContinuation(b *testing.B) {
	gate, _, _, env, scope := makeBenchDirectoryGate(b, 16, 4, 16, 64)
	trust := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	cut, _ := gate.Cut()
	peer := AuthenticatedPeer{
		Identity:  rafttransport.PeerIdentity{TrustDomain: trust, Node: cut.Bindings[0].Principal},
		KeyDigest: cut.Bindings[0].KeyDigest,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := gate.CheckFrontendContinuation(peer, 1, env, scope); got != DecisionAllow {
			b.Fatalf("got %v", got)
		}
	}
}

func BenchmarkNewServiceDirectoryGate64(b *testing.B) {
	gate, _, _, _, _ := makeBenchDirectoryGate(b, 64, 16, 16, 32)
	cut, _ := gate.Cut()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g, err := NewServiceDirectoryGate(cut)
		if err != nil || g == nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkContinuationGrantDigest(b *testing.B) {
	for _, tc := range []struct {
		name   string
		tokens int
	}{
		{name: "tokens=1", tokens: 1},
		{name: "tokens=16", tokens: 16},
		{name: "tokens=256", tokens: 256},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tokens := make([]FrontendConnToken, tc.tokens)
			protos := make([]FrontendContinuationScope, tc.tokens)
			for i := range tokens {
				binary.BigEndian.PutUint64(tokens[i][24:], uint64(i+1))
				protos[i] = FrontendScopeNative
			}
			grant := CommittedFrontendContinuationGrant{
				TrustDomain:                 rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}},
				PhysicalNode:                rafttransport.NodeID{3},
				PhysicalIncarnation:         1,
				PeerKeyDigest:               [32]byte{4},
				GatewayServiceID:            rafttransport.NodeID{5},
				GatewaySessionID:            [16]byte{6},
				GatewaySessionRevision:      7,
				DrainID:                     [32]byte{8},
				AdmissionEpoch:              9,
				AcceptedConnectionTokens:    tokens,
				AcceptedConnectionProtocols: protos,
				AdmissionClosedProofDigest:  [32]byte{10},
				Revision:                    11,
				State:                       ContinuationGrantPrepared,
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink [32]byte
			for i := 0; i < b.N; i++ {
				sink = grant.Digest()
			}
			if sink == ([32]byte{}) {
				b.Fatal("zero digest")
			}
		})
	}
}

func BenchmarkParseCapabilityName(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if got := ParseCapabilityName("transaction_recovery"); got != CapabilityTransactionRecovery {
			b.Fatalf("got %v", got)
		}
	}
}

func BenchmarkSQLCapability(b *testing.B) {
	const q = "SELECT id, name FROM users WHERE id = 42"
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if got := SQLCapability(q); got != CapabilityDataRead {
			b.Fatalf("got %v", got)
		}
	}
}

func TestServiceAuthzZeroAllocsAndDigestParity(t *testing.T) {
	gate, peer, req, env, scope := makeBenchDirectoryGate(t, 64, 64, 16, 64)
	auth := Authority{Node: peer.Identity.Node, Generation: 1}
	trust := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	cut, _ := gate.Cut()
	envPeer := AuthenticatedPeer{
		Identity:  rafttransport.PeerIdentity{TrustDomain: trust, Node: cut.Bindings[0].Principal},
		KeyDigest: cut.Bindings[0].KeyDigest,
	}

	if allocs := testing.AllocsPerRun(500, func() {
		if gate.CheckDelegate(peer, 1, ServiceFence{}) != DecisionAllow {
			panic("unexpected deny")
		}
	}); allocs != 0 {
		t.Fatalf("CheckDelegate allocs = %g, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if gate.CheckInternal(peer, auth, req) != DecisionAllow {
			panic("unexpected deny")
		}
	}); allocs != 0 {
		t.Fatalf("CheckInternal allocs = %g, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if gate.CheckFrontendContinuation(envPeer, 1, env, scope) != DecisionAllow {
			panic("unexpected deny")
		}
	}); allocs != 0 {
		t.Fatalf("CheckFrontendContinuation allocs = %g, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if ParseCapabilityName("transaction_recovery") != CapabilityTransactionRecovery {
			panic("unexpected cap")
		}
	}); allocs != 0 {
		t.Fatalf("ParseCapabilityName allocs = %g, want 0", allocs)
	}
	// Warm up both stack (<= 8 tokens) and pooled (> 8 tokens) Digest paths.
	for _, nTok := range []int{1, 8, 9, 256} {
		tokens := make([]FrontendConnToken, nTok)
		protos := make([]FrontendContinuationScope, nTok)
		for i := range tokens {
			binary.BigEndian.PutUint64(tokens[i][24:], uint64(i+1))
			protos[i] = FrontendScopeNative
		}
		grant := CommittedFrontendContinuationGrant{
			TrustDomain:                 trust,
			PhysicalNode:                rafttransport.NodeID{3},
			PhysicalIncarnation:         1,
			PeerKeyDigest:               [32]byte{4},
			GatewayServiceID:            rafttransport.NodeID{5},
			GatewaySessionID:            [16]byte{6},
			GatewaySessionRevision:      7,
			DrainID:                     [32]byte{8},
			AdmissionEpoch:              9,
			AcceptedConnectionTokens:    tokens,
			AcceptedConnectionProtocols: protos,
			AdmissionClosedProofDigest:  [32]byte{10},
			Revision:                    11,
			State:                       ContinuationGrantPrepared,
		}
		want := grant.Digest()
		if allocs := testing.AllocsPerRun(200, func() {
			if got := grant.Digest(); got != want {
				panic("digest mismatch")
			}
		}); allocs != 0 {
			t.Fatalf("Digest(tokens=%d) allocs = %g, want 0", nTok, allocs)
		}
	}
}

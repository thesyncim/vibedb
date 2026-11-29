package rafttransport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// issueForKey certifies an existing key, which is exactly what
// `vibedb cluster rotate-cert --reuse-key` does.
func (authority *peerTLSTestAuthority) issueForKey(
	t testing.TB, identity PeerIdentity, key *ecdsa.PrivateKey, notBefore, notAfter time.Time,
) tls.Certificate {
	t.Helper()
	extension, err := PeerIdentityExtension(peerTLSTestIdentityOID, identity)
	if err != nil {
		t.Fatal(err)
	}
	authority.serial++
	template := &x509.Certificate{
		SerialNumber: big.NewInt(authority.serial),
		Subject:      pkix.Name{CommonName: "renewed"},
		NotBefore:    notBefore, NotAfter: notAfter,
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{extension},
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, authority.certificate, &key.PublicKey, authority.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{encoded, authority.certificate.Raw}, PrivateKey: key}
}

func newPeerTLSRenewalProfile(
	t testing.TB, authority *peerTLSTestAuthority, identity PeerIdentity, key *ecdsa.PrivateKey,
	notAfter time.Time, now func() time.Time,
) *PeerTLS {
	t.Helper()
	profile, err := NewPeerTLS(PeerTLSOptions{
		IdentityOID: peerTLSTestIdentityOID, Identity: identity,
		Certificate: authority.issueForKey(t, identity, key, peerTLSTestNow.Add(-time.Hour), notAfter),
		Roots:       authority.roots, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return profile
}

func presentedSerial(t *testing.T, connection PeerConnection) *big.Int {
	t.Helper()
	authenticated, ok := connection.(*authenticatedPeerConnection)
	if !ok {
		t.Fatalf("connection type %T", connection)
	}
	state := authenticated.Conn.(*tls.Conn).ConnectionState()
	return state.PeerCertificates[0].SerialNumber
}

func peerTLSTestEcho(t *testing.T, client, server PeerConnection, payload byte) {
	t.Helper()
	go func() { _, _ = client.Write([]byte{payload}) }()
	var received [1]byte
	if _, err := io.ReadFull(server, received[:]); err != nil || received[0] != payload {
		t.Fatalf("established stream read %v, %v", received, err)
	}
}

func TestPeerTLSRenewPublishesToDerivedProfilesWithoutRevokingStreams(t *testing.T) {
	authority := newPeerTLSTestAuthority(t, 240)
	now := func() time.Time { return peerTLSTestNow }
	serverIdentity, clientIdentity := peerTLSTestIdentity(240, 21), peerTLSTestIdentity(240, 41)
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	server := newPeerTLSRenewalProfile(t, authority, serverIdentity, serverKey, peerTLSTestNow.Add(time.Hour), now)
	derived := server.WithLocalServiceConnections()
	client := newPeerTLSTestProfile(t, authority, clientIdentity)

	establishedClient, establishedServer, clientErr, serverErr := peerTLSTestHandshake(
		t, client, derived, serverIdentity.Node, TrafficOrdinary, TrafficOrdinary)
	if clientErr != nil || serverErr != nil {
		t.Fatalf("initial handshake: %v / %v", clientErr, serverErr)
	}
	defer establishedClient.Close()
	defer establishedServer.Close()
	oldSerial := presentedSerial(t, establishedClient)

	renewed := newPeerTLSRenewalProfile(t, authority, serverIdentity, serverKey, peerTLSTestNow.Add(2*time.Hour), now)
	if err := server.Renew(renewed); err != nil {
		t.Fatalf("Renew same key: %v", err)
	}
	if leaf, chain := derived.CertificateNotAfter(); !leaf.Equal(peerTLSTestNow.Add(2*time.Hour)) ||
		!chain.Equal(peerTLSTestNow.Add(2*time.Hour)) {
		t.Fatalf("derived NotAfter leaf=%v chain=%v", leaf, chain)
	}
	if derived.LocalServiceKeyDigest() != server.LocalServiceKeyDigest() {
		t.Fatal("renewal changed the derived key digest")
	}
	freshClient, freshServer, clientErr, serverErr := peerTLSTestHandshake(
		t, client, derived, serverIdentity.Node, TrafficOrdinary, TrafficOrdinary)
	if clientErr != nil || serverErr != nil {
		t.Fatalf("post-renewal handshake: %v / %v", clientErr, serverErr)
	}
	newSerial := presentedSerial(t, freshClient)
	_ = freshClient.Close()
	_ = freshServer.Close()
	if newSerial.Cmp(oldSerial) == 0 {
		t.Fatal("derived profile still presents the pre-renewal leaf")
	}
	peerTLSTestEcho(t, establishedClient, establishedServer, 7)

	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rekeyed := newPeerTLSRenewalProfile(t, authority, serverIdentity, otherKey, peerTLSTestNow.Add(3*time.Hour), now)
	if err := server.Renew(rekeyed); !errors.Is(err, ErrPeerCredentialKeyChanged) {
		t.Fatalf("Renew changed key error = %v, want ErrPeerCredentialKeyChanged", err)
	}
	impostor := newPeerTLSRenewalProfile(t, authority, clientIdentity, serverKey, peerTLSTestNow.Add(3*time.Hour), now)
	if err := server.Renew(impostor); !errors.Is(err, ErrPeerCredentialRenewal) {
		t.Fatalf("Renew changed identity error = %v, want ErrPeerCredentialRenewal", err)
	}
	if leaf, _ := server.CertificateNotAfter(); !leaf.Equal(peerTLSTestNow.Add(2 * time.Hour)) {
		t.Fatalf("refused renewal changed the published leaf: %v", leaf)
	}
	peerTLSTestEcho(t, establishedClient, establishedServer, 8)
}

func TestPeerProfileAuthorizationFollowsInPlaceRenewal(t *testing.T) {
	authority := newPeerTLSTestAuthority(t, 241)
	current := peerTLSTestNow
	now := func() time.Time { return current }
	peerIdentity := peerTLSTestIdentity(241, 41)
	peerKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	local := newPeerTLSRenewalProfile(t, authority, peerTLSTestIdentity(241, 21), mustP256(t), peerTLSTestNow.Add(20*time.Hour), now)
	peer := newPeerTLSRenewalProfile(t, authority, peerIdentity, peerKey, peerTLSTestNow.Add(time.Hour), now)
	proof, err := local.AuthorizePeerProfile(peer)
	if err != nil || !proof.Valid() {
		t.Fatalf("proof=%v err=%v", proof, err)
	}
	if err := peer.Renew(newPeerTLSRenewalProfile(t, authority, peerIdentity, peerKey, peerTLSTestNow.Add(10*time.Hour), now)); err != nil {
		t.Fatal(err)
	}
	current = peerTLSTestNow.Add(2 * time.Hour)
	if !proof.Valid() {
		t.Fatal("retained proof expired at the pre-renewal NotAfter")
	}
	if allocations := testing.AllocsPerRun(100, func() {
		if !proof.Valid() {
			panic("refreshed proof expired")
		}
	}); allocations != 0 {
		t.Fatalf("refreshed validity check allocated %g times", allocations)
	}
	current = peerTLSTestNow.Add(11 * time.Hour)
	if proof.Valid() {
		t.Fatal("renewed credential accepted after its own NotAfter")
	}
}

func mustP256(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func BenchmarkPeerProfileAuthorizationValid(b *testing.B) {
	authority := newPeerTLSTestAuthority(b, 242)
	local := newPeerTLSTestProfile(b, authority, peerTLSTestIdentity(242, 21))
	peer := newPeerTLSTestProfile(b, authority, peerTLSTestIdentity(242, 41))
	proof, err := local.AuthorizePeerProfile(peer)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if !proof.Valid() {
			b.Fatal("proof expired")
		}
	}
}

// TestPhysicalPeerKeyChangeAtSameIncarnationIsRefused establishes what a
// new-key rotation (rotate-cert without --reuse-key) does to an enrolled
// peer: every new authenticated stream presenting the new key is refused by
// the binding check, the same-incarnation directory update that would publish
// the new key is refused, and only retiring the incarnation (which requires
// the node to hold no group membership) and enrolling a newer incarnation
// with the new key restores admission.
func TestPhysicalPeerKeyChangeAtSameIncarnationIsRefused(t *testing.T) {
	group := testGroup(243)
	domain := TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	local, remote, member := testNode(1), testNode(2), testNode(3)
	registry, err := NewStaticRegistryWithDirectory(
		local,
		[]Member{
			{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
			{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: member, Role: MemberVoter},
		},
		[]PhysicalPeer{
			{NodeID: local, TrustDomain: domain, Incarnation: 1, Revision: 1,
				ServiceKeyDigest: sha256.Sum256([]byte("local")), State: PeerEnrolled},
			{NodeID: member, TrustDomain: domain, Incarnation: 1, Revision: 1,
				ServiceKeyDigest: sha256.Sum256([]byte("member-old")), Endpoint: "127.0.0.1:25003", State: PeerEnrolled},
		},
		1,
		Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	oldKey, newKey := sha256.Sum256([]byte("remote-old")), sha256.Sum256([]byte("remote-new"))
	enroll := EnrollmentIntent{
		Digest: sha256.Sum256([]byte("enroll-1")), Domain: domain, DirectoryRevision: registry.PeerDirectoryRevision(),
		Peer: PhysicalPeer{NodeID: remote, TrustDomain: domain, Incarnation: 1, Revision: 1,
			ServiceKeyDigest: oldKey, Endpoint: "127.0.0.1:25002", State: PeerEnrolled},
	}
	if err := registry.EnrollPeer(enroll, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatal(err)
	}
	identity := PeerIdentity{TrustDomain: domain, Node: remote}
	if err := registry.VerifyPeerBinding(identity, oldKey); err != nil {
		t.Fatalf("enrolled key rejected: %v", err)
	}
	if err := registry.VerifyPeerBinding(identity, newKey); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("new key at same incarnation error = %v, want ErrPeerKeyMismatch", err)
	}
	for name, revision := range map[string]uint64{"same revision": 1, "newer revision": 2} {
		rekey := enroll
		rekey.Digest = sha256.Sum256([]byte("rekey/" + name))
		rekey.DirectoryRevision = registry.PeerDirectoryRevision()
		rekey.Peer.ServiceKeyDigest, rekey.Peer.Revision = newKey, revision
		if err := registry.EnrollPeer(rekey, EnrollmentVerifierFunc(allowEnrollment)); !errors.Is(err, ErrPeerConflict) {
			t.Fatalf("%s same-incarnation key publication error = %v, want ErrPeerConflict", name, err)
		}
	}
	if peer, err := registry.PhysicalPeer(remote); err != nil || peer.ServiceKeyDigest != oldKey {
		t.Fatalf("refused rekey changed record: %+v, %v", peer, err)
	}

	// A node that still holds group membership cannot be retired, so it cannot
	// adopt a new key without first leaving every group.
	memberRecord, err := registry.PhysicalPeer(member)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.RetirePhysicalPeer(PeerRetirementProof{
		NodeID: member, Incarnation: memberRecord.Incarnation, Revision: memberRecord.Revision,
		DirectoryRevision: registry.PeerDirectoryRevision(),
	}); !errors.Is(err, ErrPeerInUse) {
		t.Fatalf("retire group member error = %v, want ErrPeerInUse", err)
	}

	if err := registry.RetirePhysicalPeer(PeerRetirementProof{
		NodeID: remote, Incarnation: 1, Revision: 1, DirectoryRevision: registry.PeerDirectoryRevision(),
	}); err != nil {
		t.Fatalf("retire old incarnation: %v", err)
	}
	if err := registry.VerifyPeerBinding(identity, oldKey); !errors.Is(err, ErrPeerUnauthorized) {
		t.Fatalf("retired incarnation still admitted: %v", err)
	}
	fresh := enroll
	fresh.Digest = sha256.Sum256([]byte("enroll-2"))
	fresh.DirectoryRevision = registry.PeerDirectoryRevision()
	fresh.Peer.Incarnation, fresh.Peer.Revision, fresh.Peer.ServiceKeyDigest = 2, 2, newKey
	if err := registry.EnrollPeer(fresh, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("enroll newer incarnation with new key: %v", err)
	}
	if err := registry.VerifyPeerBinding(identity, newKey); err != nil {
		t.Fatalf("new incarnation key rejected: %v", err)
	}
	if err := registry.VerifyPeerBinding(identity, oldKey); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("old key after re-enrollment error = %v, want ErrPeerKeyMismatch", err)
	}
}

// TestLocalPeerBindingRefusesNewKeyAtSameIncarnation covers the restarted
// node's own side: a process restarted on a new-key leaf cannot bind the
// certified local directory record that names its old key.
func TestLocalPeerBindingRefusesNewKeyAtSameIncarnation(t *testing.T) {
	authority := newPeerTLSTestAuthority(t, 244)
	identity := peerTLSTestIdentity(244, 41)
	now := func() time.Time { return peerTLSTestNow }
	original := newPeerTLSRenewalProfile(t, authority, identity, mustP256(t), peerTLSTestNow.Add(time.Hour), now)
	rekeyed := newPeerTLSRenewalProfile(t, authority, identity, mustP256(t), peerTLSTestNow.Add(time.Hour), now)
	registry, err := NewEmptyRegistry(identity.Node, identity.TrustDomain, Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
	if err != nil {
		t.Fatal(err)
	}
	intent := EnrollmentIntent{Domain: identity.TrustDomain, Digest: [32]byte{9}, DirectoryRevision: registry.PeerDirectoryRevision(),
		Peer: PhysicalPeer{NodeID: identity.Node, TrustDomain: identity.TrustDomain, Incarnation: 3, Revision: 4,
			ServiceKeyDigest: original.LocalServiceKeyDigest(), Endpoint: "127.0.0.1:1234", State: PeerEnrolled}}
	if err := registry.BindLocalPeerContext(t.Context(), intent, rekeyed, 3, EnrollmentVerifierFunc(allowEnrollment)); !errors.Is(err, ErrPeerUnauthorized) {
		t.Fatalf("new-key local bind error = %v, want ErrPeerUnauthorized", err)
	}
	if err := registry.BindLocalPeerContext(t.Context(), intent, original, 3, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("original-key local bind: %v", err)
	}
}

func TestPeerTLSCertificateNotAfterIsAllocationFree(t *testing.T) {
	profile := newPeerTLSTestProfile(t, newPeerTLSTestAuthority(t, 245), peerTLSTestIdentity(245, 21))
	if allocations := testing.AllocsPerRun(100, func() {
		if leaf, chain := profile.CertificateNotAfter(); leaf.IsZero() || chain.After(leaf) {
			panic("missing expiry")
		}
	}); allocations != 0 {
		t.Fatalf("CertificateNotAfter allocated %g times", allocations)
	}
	if leaf, chain := (*PeerTLS)(nil).CertificateNotAfter(); !leaf.IsZero() || !chain.IsZero() {
		t.Fatal("nil profile reported an expiry")
	}
}

// TestPeerTLSRenewRacesHandshakesAndProofs runs renewal concurrently with
// handshakes and retained-proof checks so -race covers every reader of the
// published credential.
func TestPeerTLSRenewRacesHandshakesAndProofs(t *testing.T) {
	authority := newPeerTLSTestAuthority(t, 246)
	now := func() time.Time { return peerTLSTestNow }
	serverIdentity, clientIdentity := peerTLSTestIdentity(246, 21), peerTLSTestIdentity(246, 41)
	serverKey := mustP256(t)
	server := newPeerTLSRenewalProfile(t, authority, serverIdentity, serverKey, peerTLSTestNow.Add(time.Hour), now)
	client := newPeerTLSTestProfile(t, authority, clientIdentity)
	renewals := make([]*PeerTLS, 4)
	for index := range renewals {
		renewals[index] = newPeerTLSRenewalProfile(t, authority, serverIdentity, serverKey,
			peerTLSTestNow.Add(time.Duration(index+2)*time.Hour), now)
	}
	proof, err := client.AuthorizePeerProfile(server)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var failures atomic.Int64
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		for index := 0; ; index++ {
			select {
			case <-stop:
				return
			default:
			}
			if server.Renew(renewals[index%len(renewals)]) != nil {
				failures.Add(1)
			}
		}
	}()
	go func() {
		defer workers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if !proof.Valid() {
				failures.Add(1)
			}
			_, _ = server.WithLocalServiceConnections().CertificateNotAfter()
		}
	}()
	for range 8 {
		clientConnection, serverConnection, clientErr, serverErr := peerTLSTestHandshake(
			t, client, server, serverIdentity.Node, TrafficOrdinary, TrafficOrdinary)
		if clientErr != nil || serverErr != nil {
			t.Errorf("handshake during renewal: %v / %v", clientErr, serverErr)
			continue
		}
		_ = clientConnection.Close()
		_ = serverConnection.Close()
	}
	close(stop)
	workers.Wait()
	if failures.Load() != 0 {
		t.Fatalf("%d renewal or proof failures under concurrency", failures.Load())
	}
}

// TestPeerProfileAuthorizationFailsClosedWhenRenewalDropsTrust proves a
// retained in-process proof is re-verified against the renewed roots.
func TestPeerProfileAuthorizationFailsClosedWhenRenewalDropsTrust(t *testing.T) {
	original, successor := newPeerTLSTestAuthority(t, 247), newPeerTLSTestAuthority(t, 248)
	now := func() time.Time { return peerTLSTestNow }
	localIdentity := peerTLSTestIdentity(247, 21)
	localKey := mustP256(t)
	local := newPeerTLSRenewalProfile(t, original, localIdentity, localKey, peerTLSTestNow.Add(time.Hour), now)
	peer := newPeerTLSRenewalProfile(t, original, peerTLSTestIdentity(247, 41), mustP256(t), peerTLSTestNow.Add(time.Hour), now)
	proof, err := local.AuthorizePeerProfile(peer)
	if err != nil || !proof.Valid() {
		t.Fatalf("proof=%v err=%v", proof, err)
	}
	// Same key and identity, now certified by and trusting only the successor CA.
	if err := local.Renew(newPeerTLSRenewalProfile(t, successor, localIdentity, localKey, peerTLSTestNow.Add(time.Hour), now)); err != nil {
		t.Fatal(err)
	}
	if proof.Valid() || proof.Valid() {
		t.Fatal("proof survived a renewal whose roots no longer trust the peer")
	}
}

// TestPhysicalPeerPlaceholderAcquiresFirstKeyOnce scopes the key-change fact:
// a static placeholder with no pinned digest binds its first certified key at
// the same incarnation, after which the key is pinned like any other record.
func TestPhysicalPeerPlaceholderAcquiresFirstKeyOnce(t *testing.T) {
	group := testGroup(249)
	domain := TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	local, remote := testNode(1), testNode(2)
	registry, err := NewStaticRegistry(local, []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: remote, Role: MemberVoter},
	}, Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
	if err != nil {
		t.Fatal(err)
	}
	placeholder, err := registry.PhysicalPeer(remote)
	if err != nil || placeholder.ServiceKeyDigest != ([sha256.Size]byte{}) {
		t.Fatalf("static roster placeholder = %+v, %v", placeholder, err)
	}
	identity := PeerIdentity{TrustDomain: domain, Node: remote}
	firstKey, secondKey := sha256.Sum256([]byte("first")), sha256.Sum256([]byte("second"))
	// A placeholder admits no real TLS stream: every handshake has a key digest.
	if err := registry.VerifyPeerBinding(identity, firstKey); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("placeholder binding error = %v, want ErrPeerKeyMismatch", err)
	}
	bind := EnrollmentIntent{
		Digest: sha256.Sum256([]byte("bind")), Domain: domain, DirectoryRevision: registry.PeerDirectoryRevision(),
		Peer: PhysicalPeer{NodeID: remote, TrustDomain: domain, Incarnation: placeholder.Incarnation, Revision: placeholder.Revision,
			ServiceKeyDigest: firstKey, Endpoint: "127.0.0.1:25002", State: PeerEnrolled},
	}
	if err := registry.EnrollPeer(bind, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("placeholder first key binding: %v", err)
	}
	if err := registry.VerifyPeerBinding(identity, firstKey); err != nil {
		t.Fatalf("first key rejected: %v", err)
	}
	rekey := bind
	rekey.Digest = sha256.Sum256([]byte("rekey"))
	rekey.DirectoryRevision = registry.PeerDirectoryRevision()
	rekey.Peer.ServiceKeyDigest, rekey.Peer.Revision = secondKey, placeholder.Revision+1
	if err := registry.EnrollPeer(rekey, EnrollmentVerifierFunc(allowEnrollment)); !errors.Is(err, ErrPeerConflict) {
		t.Fatalf("second key at same incarnation error = %v, want ErrPeerConflict", err)
	}
	if err := registry.VerifyPeerBinding(identity, secondKey); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("second key binding error = %v, want ErrPeerKeyMismatch", err)
	}
}

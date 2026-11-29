package servicetls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// PEN 32473 is reserved for examples and documentation.
const reloadTestOID = "1.3.6.1.4.1.32473.1.1"

var reloadTestSerial atomic.Int64

type reloadTestCA struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
}

func newReloadTestCA(t *testing.T, name string) reloadTestCA {
	t.Helper()
	key := newReloadTestKey(t)
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(reloadTestSerial.Add(1)), Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(48 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return reloadTestCA{certificate: certificate, key: key}
}

func (ca reloadTestCA) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.certificate.Raw})
}

func newReloadTestKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func reloadTestIdentity(node byte) rafttransport.PeerIdentity {
	var identity rafttransport.PeerIdentity
	identity.TrustDomain.ClusterID[0], identity.TrustDomain.ClusterIncarnation[0] = 7, 9
	identity.Node[0] = node
	return identity
}

// reloadTestNode is one operator-owned credential set on disk.
type reloadTestNode struct {
	identity rafttransport.PeerIdentity
	key      *ecdsa.PrivateKey
	files    ProfileFiles
	serial   *big.Int
}

func newReloadTestNode(t *testing.T, dir string, name string, node byte, ca reloadTestCA, notAfter time.Duration) *reloadTestNode {
	t.Helper()
	result := &reloadTestNode{identity: reloadTestIdentity(node), key: newReloadTestKey(t)}
	result.files = ProfileFiles{
		Certificate: filepath.Join(dir, name+"-cert.pem"), Key: filepath.Join(dir, name+"-key.pem"),
		Roots: filepath.Join(dir, name+"-roots.pem"), IdentityOID: reloadTestOID,
	}
	result.writeKey(t)
	result.issue(t, ca, notAfter)
	writeReloadTestFile(t, result.files.Roots, ca.pem())
	return result
}

func (node *reloadTestNode) writeKey(t *testing.T) {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(node.key)
	if err != nil {
		t.Fatal(err)
	}
	writeReloadTestFile(t, node.files.Key, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}))
}

// issue writes a leaf for the node's current key, as rotate-cert --reuse-key.
func (node *reloadTestNode) issue(t *testing.T, ca reloadTestCA, notAfter time.Duration) {
	t.Helper()
	oid, err := parseOID(reloadTestOID)
	if err != nil {
		t.Fatal(err)
	}
	extension, err := rafttransport.PeerIdentityExtension(oid, node.identity)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	node.serial = big.NewInt(reloadTestSerial.Add(1))
	template := &x509.Certificate{
		SerialNumber: node.serial, Subject: pkix.Name{CommonName: "reload"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(notAfter),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{extension},
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, ca.certificate, &node.key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	writeReloadTestFile(t, node.files.Certificate, append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encoded}), ca.pem()...))
}

func (node *reloadTestNode) load(t *testing.T) *rafttransport.PeerTLS {
	t.Helper()
	profile, err := LoadProfile(node.files.Certificate, node.files.Key, node.files.Roots, node.files.IdentityOID, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	return profile
}

func writeReloadTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	// Rename publishes the whole file at once, exactly as rotate-cert does.
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(temporary, path); err != nil {
		t.Fatal(err)
	}
}

// probeServerSerial completes a plain TLS 1.3 handshake as the given client
// and reports the serial the server presented.
func probeServerSerial(t *testing.T, address string, certificate tls.Certificate, alpn string) *big.Int {
	t.Helper()
	connection, err := tls.Dial("tcp", address, &tls.Config{
		Certificates: []tls.Certificate{certificate}, InsecureSkipVerify: true,
		MinVersion: tls.VersionTLS13, NextProtos: []string{alpn},
	})
	if err != nil {
		t.Fatalf("probe handshake: %v", err)
	}
	defer connection.Close()
	return connection.ConnectionState().PeerCertificates[0].SerialNumber
}

// probeClientSerial accepts one handshake as server and reports the serial
// the dialing client presented.
func probeClientSerial(t *testing.T, server *reloadTestNode, alpn string, dial func(address string)) *big.Int {
	t.Helper()
	certificate, err := tls.LoadX509KeyPair(server.files.Certificate, server.files.Key)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{certificate}, ClientAuth: tls.RequireAnyClientCert,
		MinVersion: tls.VersionTLS13, NextProtos: []string{alpn},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serials := make(chan *big.Int, 1)
	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			serials <- nil
			return
		}
		defer connection.Close()
		tlsConnection := connection.(*tls.Conn)
		if tlsConnection.Handshake() != nil {
			serials <- nil
			return
		}
		serials <- tlsConnection.ConnectionState().PeerCertificates[0].SerialNumber
	}()
	dial(listener.Addr().String())
	serial := <-serials
	if serial == nil {
		t.Fatal("client probe handshake failed")
	}
	return serial
}

func echo(t *testing.T, connection net.Conn, payload string) {
	t.Helper()
	if _, err := connection.Write([]byte(payload)); err != nil {
		t.Fatalf("established stream write: %v", err)
	}
	received := make([]byte, len(payload))
	if _, err := io.ReadFull(connection, received); err != nil || string(received) != payload {
		t.Fatalf("established stream echo %q, %v", received, err)
	}
}

const gatewayClientALPN = "vibedb-gateway-client"

func TestCredentialReloaderRenewsLiveEndpointsAllOrNothing(t *testing.T) {
	dir := t.TempDir()
	ca := newReloadTestCA(t, "reload-ca")
	serverNode := newReloadTestNode(t, dir, "server", 1, ca, time.Hour)
	clientNode := newReloadTestNode(t, dir, "client", 2, ca, time.Hour)
	serverProfile, clientProfile := serverNode.load(t), clientNode.load(t)

	authorizer, err := NewNodeAuthorizer([]rafttransport.NodeID{clientNode.identity.Node})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(serverProfile, rafttransport.TrafficGatewayClient, authorizer)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- server.Serve(ctx, listener, Limits{MaxConnections: 8, MaxHandshakes: 4, HandshakeDeadline: FixedDeadline(5 * time.Second)},
			func(_ context.Context, connection rafttransport.PeerConnection) {
				_, _ = io.Copy(connection, connection)
			})
	}()
	defer func() {
		cancel()
		<-served
	}()
	address := listener.Addr().String()
	var dialer net.Dialer
	client, err := NewClient(ClientOptions{
		TLS: clientProfile, Class: rafttransport.TrafficGatewayClient,
		Endpoints: []Endpoint{{Address: address, Node: serverNode.identity.Node}},
		Dial: func(ctx context.Context, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp", address)
		},
		HandshakeDeadline: FixedDeadline(5 * time.Second), MaxConnections: 8, MaxHandshakes: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	established, err := client.Dial(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	defer established.Close()
	echo(t, established, "before")
	probeCertificate, err := tls.LoadX509KeyPair(clientNode.files.Certificate, clientNode.files.Key)
	if err != nil {
		t.Fatal(err)
	}
	if serial := probeServerSerial(t, address, probeCertificate, gatewayClientALPN); serial.Cmp(serverNode.serial) != 0 {
		t.Fatalf("initial server serial %v, want %v", serial, serverNode.serial)
	}

	profiles := []ReloadableProfile{
		{Name: "server", Files: serverNode.files, Profile: serverProfile},
		{Name: "client", Files: clientNode.files, Profile: clientProfile},
	}
	reloader, err := NewCredentialReloader(profiles, nil, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	beforeLeaf, _ := serverProfile.CertificateNotAfter()
	beforeDigest := serverProfile.LocalServiceKeyDigest()
	serverNode.issue(t, ca, 2*time.Hour)
	clientNode.issue(t, ca, 2*time.Hour)
	if err := reloader.Reload(); err != nil {
		t.Fatalf("same-key reload: %v", err)
	}
	renewedServerSerial, renewedClientSerial := serverNode.serial, clientNode.serial
	if afterLeaf, _ := serverProfile.CertificateNotAfter(); !afterLeaf.After(beforeLeaf) ||
		serverProfile.LocalServiceKeyDigest() != beforeDigest {
		t.Fatalf("reload NotAfter %v -> %v or key digest changed", beforeLeaf, afterLeaf)
	}
	if serial := probeServerSerial(t, address, probeCertificate, gatewayClientALPN); serial.Cmp(renewedServerSerial) != 0 {
		t.Fatalf("post-reload server serial %v, want %v", serial, renewedServerSerial)
	}
	clientSerial := probeClientSerial(t, serverNode, gatewayClientALPN, func(probeAddress string) {
		dialed, err := NewClient(ClientOptions{
			TLS: clientProfile, Class: rafttransport.TrafficGatewayClient,
			Endpoints: []Endpoint{{Address: probeAddress, Node: serverNode.identity.Node}},
			Dial: func(ctx context.Context, address string) (net.Conn, error) {
				return dialer.DialContext(ctx, "tcp", address)
			},
			HandshakeDeadline: FixedDeadline(5 * time.Second), MaxConnections: 1, MaxHandshakes: 1,
		})
		if err != nil {
			t.Error(err)
			return
		}
		defer dialed.Close()
		if connection, err := dialed.Dial(ctx, probeAddress); err == nil {
			_ = connection.Close()
		}
	})
	if clientSerial.Cmp(renewedClientSerial) != 0 {
		t.Fatalf("post-reload client serial %v, want %v", clientSerial, renewedClientSerial)
	}
	echo(t, established, "after-renewal")
	if stats := server.Stats(); stats.Generation != 1 || stats.Active < 1 {
		t.Fatalf("renewal revoked server streams: %+v", stats)
	}
	if stats := client.Stats(); stats.Generation != 1 || stats.Active != 1 {
		t.Fatalf("renewal revoked client streams: %+v", stats)
	}
	fresh, err := client.Dial(ctx, address)
	if err != nil {
		t.Fatalf("new dial after reload: %v", err)
	}
	echo(t, fresh, "fresh")
	_ = fresh.Close()

	serverLeaf, _ := serverProfile.CertificateNotAfter()
	clientLeaf, _ := clientProfile.CertificateNotAfter()
	assertUnchanged := func(t *testing.T, label string) {
		t.Helper()
		if leaf, _ := serverProfile.CertificateNotAfter(); !leaf.Equal(serverLeaf) {
			t.Fatalf("%s: server credential changed: %v -> %v", label, serverLeaf, leaf)
		}
		if leaf, _ := clientProfile.CertificateNotAfter(); !leaf.Equal(clientLeaf) {
			t.Fatalf("%s: client credential changed (partial apply): %v -> %v", label, clientLeaf, leaf)
		}
		if serial := probeServerSerial(t, address, probeCertificate, gatewayClientALPN); serial.Cmp(renewedServerSerial) != 0 {
			t.Fatalf("%s: server presents %v, want retained %v", label, serial, renewedServerSerial)
		}
		echo(t, established, label)
	}

	t.Run("mismatched key", func(t *testing.T) {
		clientNode.issue(t, ca, 3*time.Hour) // valid on its own; must not apply alone
		goodKey := serverNode.key
		serverNode.key = newReloadTestKey(t)
		serverNode.writeKey(t)
		serverNode.issue(t, ca, 3*time.Hour)
		err := reloader.Reload()
		if !errors.Is(err, ErrReloadKeyChanged) || !strings.Contains(err.Error(), "--reuse-key") {
			t.Fatalf("mismatched key reload error = %v", err)
		}
		assertUnchanged(t, "mismatched key")
		serverNode.key = goodKey
		serverNode.writeKey(t)
		serverNode.issue(t, ca, 2*time.Hour)
	})
	t.Run("corrupt certificate", func(t *testing.T) {
		writeReloadTestFile(t, clientNode.files.Certificate, []byte("-----BEGIN CERTIFICATE-----\nnot base64\n"))
		if err := reloader.Reload(); err == nil || !strings.Contains(err.Error(), clientNode.files.Certificate) {
			t.Fatalf("corrupt certificate reload error = %v", err)
		}
		assertUnchanged(t, "corrupt certificate")
		clientNode.issue(t, ca, 2*time.Hour)
	})
	t.Run("missing roots", func(t *testing.T) {
		roots, err := os.ReadFile(serverNode.files.Roots)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(serverNode.files.Roots); err != nil {
			t.Fatal(err)
		}
		if err := reloader.Reload(); !errors.Is(err, ErrInvalidProfile) {
			t.Fatalf("missing roots reload error = %v", err)
		}
		assertUnchanged(t, "missing roots")
		writeReloadTestFile(t, serverNode.files.Roots, roots)
	})
	t.Run("cross validation", func(t *testing.T) {
		refusing, err := NewCredentialReloader(profiles, func(candidates []*rafttransport.PeerTLS) error {
			if len(candidates) != 2 {
				t.Errorf("validator saw %d candidates", len(candidates))
			}
			return errors.New("embedded principal no longer trusted")
		}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if err := refusing.Reload(); err == nil || !strings.Contains(err.Error(), "no longer trusted") {
			t.Fatalf("cross-validated reload error = %v", err)
		}
		assertUnchanged(t, "cross validation")
	})
}

func TestCredentialReloaderAdoptsDualRootOverlap(t *testing.T) {
	dir := t.TempDir()
	oldCA, newCA := newReloadTestCA(t, "old-ca"), newReloadTestCA(t, "new-ca")
	first := newReloadTestNode(t, dir, "first", 1, oldCA, time.Hour)
	second := newReloadTestNode(t, dir, "second", 2, oldCA, time.Hour)
	firstProfile, secondProfile := first.load(t), second.load(t)
	untouched := first.load(t) // a peer that never reloads keeps old-CA-only trust
	reloaders := map[string]*CredentialReloader{}
	for name, entry := range map[string]struct {
		node    *reloadTestNode
		profile *rafttransport.PeerTLS
	}{"first": {first, firstProfile}, "second": {second, secondProfile}} {
		reloader, err := NewCredentialReloader([]ReloadableProfile{{Name: name, Files: entry.node.files, Profile: entry.profile}}, nil, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		reloaders[name] = reloader
	}
	bundle := append(oldCA.pem(), newCA.pem()...)
	for _, node := range []*reloadTestNode{first, second} {
		writeReloadTestFile(t, node.files.Roots, bundle)
	}
	for _, name := range []string{"first", "second"} {
		if err := reloaders[name].Reload(); err != nil {
			t.Fatalf("%s: adopt overlap bundle: %v", name, err)
		}
	}
	second.issue(t, newCA, 2*time.Hour)
	if err := reloaders["second"].Reload(); err != nil {
		t.Fatalf("second: adopt new-CA leaf: %v", err)
	}
	if err := firstProfile.ValidatePeerProfile(secondProfile); err != nil {
		t.Fatalf("overlap trust rejects new-CA peer: %v", err)
	}
	if err := secondProfile.ValidatePeerProfile(firstProfile); err != nil {
		t.Fatalf("overlap trust rejects old-CA peer: %v", err)
	}
	if err := untouched.ValidatePeerProfile(secondProfile); err == nil {
		t.Fatal("old-CA-only trust accepted a new-CA leaf")
	}
	first.issue(t, newCA, 2*time.Hour)
	if err := reloaders["first"].Reload(); err != nil {
		t.Fatalf("first: adopt new-CA leaf: %v", err)
	}
	for _, node := range []*reloadTestNode{first, second} {
		writeReloadTestFile(t, node.files.Roots, newCA.pem())
	}
	for _, name := range []string{"first", "second"} {
		if err := reloaders[name].Reload(); err != nil {
			t.Fatalf("%s: retire old CA: %v", name, err)
		}
	}
	if err := firstProfile.ValidatePeerProfile(secondProfile); err != nil {
		t.Fatalf("new-CA-only trust: %v", err)
	}
	if err := firstProfile.ValidatePeerProfile(untouched); err == nil {
		t.Fatal("retired old CA still trusted")
	}
}

func TestCredentialReloaderSignalLoopReloadsAndStops(t *testing.T) {
	dir := t.TempDir()
	ca := newReloadTestCA(t, "signal-ca")
	node := newReloadTestNode(t, dir, "node", 1, ca, time.Hour)
	profile := node.load(t)
	reloader, err := NewCredentialReloader([]ReloadableProfile{{Name: "node", Files: node.files, Profile: profile}}, nil, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	signals := make(chan os.Signal, 1)
	logs := make(chan string, 4)
	unregistered := false
	stop := reloader.serve(context.Background(), signals, func(format string, args ...any) {
		logs <- format
	}, func() { unregistered = true })
	node.issue(t, ca, 2*time.Hour)
	signals <- syscall.SIGHUP
	if line := <-logs; !strings.HasPrefix(line, "TLS credentials reloaded") {
		t.Fatalf("reload log = %q", line)
	}
	writeReloadTestFile(t, node.files.Certificate, []byte("corrupt"))
	signals <- syscall.SIGHUP
	if line := <-logs; !strings.HasPrefix(line, "TLS credential reload refused") {
		t.Fatalf("refusal log = %q", line)
	}
	stop()
	stop()
	if !unregistered {
		t.Fatal("stop did not unregister the signal")
	}
	if leaf, _ := profile.CertificateNotAfter(); time.Until(leaf) < 90*time.Minute {
		t.Fatalf("signal reload did not publish renewed leaf: %v", leaf)
	}
}

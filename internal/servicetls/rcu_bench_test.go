package servicetls

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func benchTestTLSProfiles(tb testing.TB) (*rafttransport.PeerTLS, *rafttransport.PeerTLS) {
	tb.Helper()
	now := time.Now()
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	root := &x509.Certificate{SerialNumber: big.NewInt(1),
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, root, root, public, key)
	if err != nil {
		tb.Fatal(err)
	}
	root, err = x509.ParseCertificate(der)
	if err != nil {
		tb.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	profile := func(node byte) *rafttransport.PeerTLS {
		leafPublic, leafKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			tb.Fatal(err)
		}
		identity := rafttransport.PeerIdentity{Node: rafttransport.NodeID{node},
			TrustDomain: rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{1}}}
		extension, err := rafttransport.PeerIdentityExtension(oid, identity)
		if err != nil {
			tb.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(node) + 1),
			NotBefore: root.NotBefore, NotAfter: root.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
			ExtraExtensions: []pkix.Extension{extension}}
		der, err := x509.CreateCertificate(rand.Reader, leaf, root, leafPublic, key)
		if err != nil {
			tb.Fatal(err)
		}
		result, err := rafttransport.NewPeerTLS(rafttransport.PeerTLSOptions{
			IdentityOID: oid, Identity: identity, Roots: roots,
			Certificate: tls.Certificate{Certificate: [][]byte{der, root.Raw}, PrivateKey: leafKey},
			Now:         func() time.Time { return now },
		})
		if err != nil {
			tb.Fatal(err)
		}
		return result
	}
	return profile(1), profile(2)
}

func BenchmarkServerSnapshotParallel(b *testing.B) {
	serverTLS, clientTLS := benchTestTLSProfiles(b)
	authorizer, err := NewNodeAuthorizer([]rafttransport.NodeID{clientTLS.LocalIdentity().Node})
	if err != nil {
		b.Fatal(err)
	}
	server, err := NewServer(serverTLS, rafttransport.TrafficGatewayClient, authorizer)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p, a, gen, err := server.snapshot()
			if err != nil || p == nil || a == nil || gen == 0 {
				b.Fatal("bad snapshot")
			}
		}
	})
}

func BenchmarkServerAdmitStaleParallel(b *testing.B) {
	serverTLS, clientTLS := benchTestTLSProfiles(b)
	authorizer, err := NewNodeAuthorizer([]rafttransport.NodeID{clientTLS.LocalIdentity().Node})
	if err != nil {
		b.Fatal(err)
	}
	server, err := NewServer(serverTLS, rafttransport.TrafficGatewayClient, authorizer)
	if err != nil {
		b.Fatal(err)
	}
	if err := server.BindPeerAuthorizer(func(rafttransport.PeerConnection) bool { return false }); err != nil {
		b.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	errCh := make(chan error, 1)
	go func() {
		raw, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			errCh <- err
			return
		}
		c, err := clientTLS.Client(context.Background(), raw, serverTLS.LocalIdentity().Node,
			rafttransport.TrafficGatewayClient, FixedDeadline(5*time.Second))
		if err == nil {
			defer c.Close()
		}
		errCh <- err
	}()
	serverConn, err := ln.Accept()
	if err != nil {
		b.Fatal(err)
	}
	peerConn, err := serverTLS.Server(context.Background(), serverConn, rafttransport.TrafficGatewayClient, FixedDeadline(5*time.Second))
	if err != nil {
		serverConn.Close()
		b.Fatal(err)
	}
	if err := <-errCh; err != nil {
		peerConn.Close()
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := server.admit(peerConn, authorizer, 1); err != ErrUnauthorized {
				b.Fatalf("expected ErrUnauthorized, got %v", err)
			}
		}
	})
	b.StopTimer()
	_ = peerConn.Close()
}

func BenchmarkClientDialUnauthorizedParallel(b *testing.B) {
	serverTLS, clientTLS := benchTestTLSProfiles(b)
	client, err := NewClient(ClientOptions{
		TLS:               clientTLS,
		Class:             rafttransport.TrafficGatewayClient,
		Endpoints:         []Endpoint{{Address: "node-1:9000", Node: serverTLS.LocalIdentity().Node}},
		Dial:              func(context.Context, string) (net.Conn, error) { return nil, ErrUnauthorized },
		HandshakeDeadline: FixedDeadline(time.Second),
		MaxConnections:    4,
		MaxHandshakes:     4,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := client.Dial(ctx, "unknown:9000"); err != ErrUnauthorized {
				b.Fatalf("expected ErrUnauthorized, got %v", err)
			}
		}
	})
}

func BenchmarkParseNodeID(b *testing.B) {
	const raw = "0102030405060708090a0b0c0d0e0f10"
	b.ReportAllocs()
	for b.Loop() {
		id, err := ParseNodeID(raw)
		if err != nil || id[0] != 1 {
			b.Fatal(err)
		}
	}
}

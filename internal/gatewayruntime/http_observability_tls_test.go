package gatewayruntime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

type tlsMetricsTestCA struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	roots       *x509.CertPool
}

var tlsMetricsTestOID = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}

func newTLSMetricsTestCA(t *testing.T, notAfter time.Time) tlsMetricsTestCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "metrics-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: notAfter,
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
	roots := x509.NewCertPool()
	roots.AddCert(certificate)
	return tlsMetricsTestCA{certificate: certificate, key: key, roots: roots}
}

func (ca tlsMetricsTestCA) profile(t *testing.T, node byte, key *ecdsa.PrivateKey, serial int64, notAfter time.Time) *rafttransport.PeerTLS {
	t.Helper()
	var identity rafttransport.PeerIdentity
	identity.TrustDomain.ClusterID[0], identity.TrustDomain.ClusterIncarnation[0], identity.Node[0] = 3, 4, node
	extension, err := rafttransport.PeerIdentityExtension(tlsMetricsTestOID, identity)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "metrics-leaf"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: notAfter,
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{extension},
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, ca.certificate, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	profile, err := rafttransport.NewPeerTLS(rafttransport.PeerTLSOptions{
		IdentityOID: tlsMetricsTestOID, Identity: identity, Roots: ca.roots, Now: time.Now,
		Certificate: tls.Certificate{Certificate: [][]byte{encoded, ca.certificate.Raw}, PrivateKey: key},
	})
	if err != nil {
		t.Fatal(err)
	}
	return profile
}

func scrapeTLSMetrics(t *testing.T, handler http.Handler) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("/metrics = %d", recorder.Code)
	}
	return recorder.Body.String()
}

func TestObservabilityTLSCertificateExpiryFollowsRenewal(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	caNotAfter := now.Add(30 * time.Hour)
	ca := newTLSMetricsTestCA(t, caNotAfter)
	gatewayKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nodeKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	gatewayLeaf, nodeLeaf := now.Add(2*time.Hour), now.Add(40*time.Hour)
	gatewayProfile := ca.profile(t, 1, gatewayKey, 10, gatewayLeaf)
	nodeProfile := ca.profile(t, 2, nodeKey, 11, nodeLeaf)
	handler := NewObservabilityHandler(ObservabilitySource{TLS: []ObservedTLSProfile{
		{Name: "gateway", Profile: gatewayProfile}, {Name: "node", Profile: nodeProfile},
	}})

	body := scrapeTLSMetrics(t, handler)
	for _, want := range []string{
		"# TYPE vibedb_tls_cert_not_after_seconds gauge\n",
		fmt.Sprintf("vibedb_tls_cert_not_after_seconds{profile=\"gateway\",certificate=\"leaf\"} %d\n", gatewayLeaf.Unix()),
		fmt.Sprintf("vibedb_tls_cert_not_after_seconds{profile=\"gateway\",certificate=\"chain\"} %d\n", gatewayLeaf.Unix()),
		// The node leaf outlives its CA: the chain series exposes the earlier CA expiry.
		fmt.Sprintf("vibedb_tls_cert_not_after_seconds{profile=\"node\",certificate=\"leaf\"} %d\n", nodeLeaf.Unix()),
		fmt.Sprintf("vibedb_tls_cert_not_after_seconds{profile=\"node\",certificate=\"chain\"} %d\n", caNotAfter.Unix()),
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}

	// The not_before series pair with the not_after series: the node chain
	// series names the CA, whose deadline comes first.
	gatewayBefore, _ := gatewayProfile.CertificateNotBefore()
	nodeBefore, nodeChainBefore := nodeProfile.CertificateNotBefore()
	if gatewayBefore.IsZero() || nodeBefore.IsZero() || nodeChainBefore.IsZero() {
		t.Fatalf("not_before = gateway %v node %v chain %v", gatewayBefore, nodeBefore, nodeChainBefore)
	}
	for _, want := range []string{
		"# TYPE vibedb_tls_cert_not_before_seconds gauge\n",
		fmt.Sprintf("vibedb_tls_cert_not_before_seconds{profile=\"gateway\",certificate=\"leaf\"} %d\n", gatewayBefore.Unix()),
		fmt.Sprintf("vibedb_tls_cert_not_before_seconds{profile=\"node\",certificate=\"leaf\"} %d\n", nodeBefore.Unix()),
		fmt.Sprintf("vibedb_tls_cert_not_before_seconds{profile=\"node\",certificate=\"chain\"} %d\n", nodeChainBefore.Unix()),
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}

	renewedLeaf := now.Add(20 * time.Hour)
	if err := gatewayProfile.Renew(ca.profile(t, 1, gatewayKey, 12, renewedLeaf)); err != nil {
		t.Fatal(err)
	}
	body = scrapeTLSMetrics(t, handler)
	if want := fmt.Sprintf("vibedb_tls_cert_not_after_seconds{profile=\"gateway\",certificate=\"leaf\"} %d\n", renewedLeaf.Unix()); !strings.Contains(body, want) {
		t.Fatalf("/metrics after renewal missing %q:\n%s", want, body)
	}

	if body := scrapeTLSMetrics(t, NewObservabilityHandler(ObservabilitySource{})); strings.Contains(body, "vibedb_tls_cert_not_after_seconds") {
		t.Fatal("plaintext runtime exported TLS expiry")
	}
}

func TestGatewayCredentialReloaderRenewsOpenedProfileFromItsFiles(t *testing.T) {
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	node := rafttransport.NodeID{3}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	credentials, roots, err := rf3testfixture.WriteCredentials(t.TempDir(), oid, domain, []rafttransport.NodeID{node})
	if err != nil {
		t.Fatal(err)
	}
	config := Config{TLSCertificate: credentials[0].Certificate, TLSKey: credentials[0].Key, TLSRoots: roots, TLSIdentityOID: oid.String()}
	profile, err := servicetls.LoadProfile(config.TLSCertificate, config.TLSKey, config.TLSRoots, config.TLSIdentityOID, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	reloader, err := newGatewayCredentialReloader(config, profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := reloader.Reload(); err != nil {
		t.Fatalf("unchanged-file reload: %v", err)
	}
	// A fresh issue for the same node carries a new key and must be refused.
	rekeyed, rekeyedRoots, err := rf3testfixture.WriteCredentials(t.TempDir(), oid, domain, []rafttransport.NodeID{node})
	if err != nil {
		t.Fatal(err)
	}
	for source, target := range map[string]string{
		rekeyed[0].Certificate: config.TLSCertificate, rekeyed[0].Key: config.TLSKey, rekeyedRoots: config.TLSRoots,
	} {
		raw, err := os.ReadFile(source)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := reloader.Reload(); !errors.Is(err, servicetls.ErrReloadKeyChanged) || !strings.Contains(err.Error(), "--reuse-key") {
		t.Fatalf("new-key reload error = %v", err)
	}

	runtime, err := Open(context.Background(), Config{CatalogPath: runtimeLifecycleCatalog(t),
		DevStaticCatalog: true, DevPlaintext: true, Listener: newBlockingRuntimeListener(), Logf: func(string, ...any) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	if runtime.TLSReloader() != nil {
		t.Fatal("plaintext runtime owns a TLS reloader")
	}
}

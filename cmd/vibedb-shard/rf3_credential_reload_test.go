package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

// reissueRF3TestLeaf certifies the existing key file under ca, exactly as
// `vibedb cluster rotate-cert --reuse-key` would, and returns the new NotAfter.
func reissueRF3TestLeaf(
	t *testing.T, certificatePath, keyPath string, identity rafttransport.PeerIdentity,
	ca *x509.Certificate, caKey *ecdsa.PrivateKey, validity time.Duration,
) time.Time {
	t.Helper()
	raw, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	extension, err := rafttransport.PeerIdentityExtension(rf3CommandIdentityOID, identity)
	if err != nil {
		t.Fatal(err)
	}
	notAfter := time.Now().Add(validity).Truncate(time.Second)
	encoded, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "renewed"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: notAfter,
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{extension},
	}, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	chain := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encoded}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})...)
	if err := os.WriteFile(certificatePath, chain, 0o600); err != nil {
		t.Fatal(err)
	}
	return notAfter
}

func TestRF3CredentialReloaderRenewsNodeAndEmbeddedGatewayTogether(t *testing.T) {
	root := t.TempDir()
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	storageNode, frontendNode := rafttransport.NodeID{0xa1}, rafttransport.NodeID{0xf1}
	credentials, roots, err := rf3testfixture.WriteCredentials(root, rf3CommandIdentityOID, domain, []rafttransport.NodeID{storageNode, frontendNode})
	if err != nil {
		t.Fatal(err)
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(99), Subject: pkix.Name{CommonName: "successor-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	successor, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	originalRoots, err := os.ReadFile(roots)
	if err != nil {
		t.Fatal(err)
	}
	bundle := append(append([]byte(nil), originalRoots...), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})...)
	gatewayRoots := filepath.Join(root, "gateway-roots.pem")
	if err := os.WriteFile(gatewayRoots, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
	oid := rf3CommandIdentityOID.String()
	manifest := rf3Manifest{
		TLS: rf3ManifestTLS{Certificate: credentials[0].Certificate, Key: credentials[0].Key, Roots: roots, IdentityOID: oid},
		Gateway: &rf3ManifestGateway{TLS: rf3ManifestTLS{
			Certificate: credentials[1].Certificate, Key: credentials[1].Key, Roots: gatewayRoots, IdentityOID: oid,
		}},
	}
	node, err := servicetls.LoadProfile(credentials[0].Certificate, credentials[0].Key, roots, oid, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	node = node.WithLocalServiceConnections()
	gateway, err := servicetls.LoadProfile(credentials[1].Certificate, credentials[1].Key, gatewayRoots, oid, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	reloader, err := newRF3CredentialReloader(manifest, node, gateway)
	if err != nil {
		t.Fatal(err)
	}
	nodeBefore, _ := node.CertificateNotAfter()
	gatewayBefore, _ := gateway.CertificateNotAfter()

	// The gateway self-verifies under its overlap bundle, but the node still
	// trusts only the original CA: the pair is refused and neither changes.
	renewed := reissueRF3TestLeaf(t, credentials[1].Certificate, credentials[1].Key,
		rafttransport.PeerIdentity{TrustDomain: domain, Node: frontendNode}, successor, caKey, 30*time.Hour)
	if err := reloader.Reload(); err == nil || !strings.Contains(err.Error(), "storage does not trust embedded gateway") {
		t.Fatalf("untrusted gateway renewal error = %v", err)
	}
	if leaf, _ := node.CertificateNotAfter(); !leaf.Equal(nodeBefore) {
		t.Fatal("refused reload changed the node credential")
	}
	if leaf, _ := gateway.CertificateNotAfter(); !leaf.Equal(gatewayBefore) {
		t.Fatal("refused reload changed the gateway credential")
	}

	if err := os.WriteFile(roots, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := reloader.Reload(); err != nil {
		t.Fatalf("overlap reload: %v", err)
	}
	if leaf, _ := gateway.CertificateNotAfter(); !leaf.Equal(renewed) {
		t.Fatalf("gateway NotAfter %v, want %v", leaf, renewed)
	}
	if err := node.ValidatePeerProfile(gateway); err != nil {
		t.Fatalf("renewed node no longer trusts renewed gateway: %v", err)
	}
	if !strings.Contains(reloader.Summary(), "gateway_not_after=") || !strings.Contains(reloader.Summary(), "node_not_after=") {
		t.Fatalf("summary = %q", reloader.Summary())
	}
}

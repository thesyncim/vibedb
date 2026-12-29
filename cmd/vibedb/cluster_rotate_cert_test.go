//go:build !norepl

package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

type rotateCertFixture struct {
	caCert, caKey, cert, key, descriptor string
}

func newRotateCertFixture(t *testing.T) rotateCertFixture {
	t.Helper()
	dir := t.TempDir()
	caCert, caKey := writeTestScaleCA(t, dir)
	serverNode := "2122232425262728292a2b2c2d2e2f30"
	policyPath := writeTestPolicyFile(t, dir, serverNode)
	outDir := filepath.Join(dir, "node-inputs")
	if code := run([]string{
		"vibedb", "cluster", "init-node",
		"--ca-cert", caCert, "--ca-key", caKey,
		"--cluster-id", "0102030405060708090a0b0c0d0e0f10",
		"--cluster-incarnation", "1112131415161718191a1b1c1d1e1f20",
		"--root", filepath.Join(dir, "node-data"), "--out-dir", outDir,
		"--policy", policyPath, "--update-policy", "--failure-domain", "rack-1",
		"--peer", "127.0.0.1:28101", "--native", "127.0.0.1:28102",
		"--snapshot", "127.0.0.1:28103", "--control", "127.0.0.1:28104",
		"--grant-node", serverNode,
	}); code != 0 {
		t.Fatalf("init-node exited with %d", code)
	}
	return rotateCertFixture{
		caCert: caCert, caKey: caKey,
		cert:       filepath.Join(outDir, "node-cert.pem"),
		key:        filepath.Join(outDir, "node-key.pem"),
		descriptor: filepath.Join(outDir, "node-descriptor.vibejson"),
	}
}

func (fixture rotateCertFixture) rotate(t *testing.T, extra ...string) int {
	t.Helper()
	args := append([]string{
		"vibedb", "cluster", "rotate-cert",
		"--ca-cert", fixture.caCert, "--ca-key", fixture.caKey,
		"--cert", fixture.cert, "--key", fixture.key,
		"--node-descriptor", fixture.descriptor,
	}, extra...)
	return run(args)
}

func readTestLeaf(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		t.Fatalf("%s has no PEM block", path)
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return leaf
}

func readTestFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// assertLeafChainsToCA proves the renewed leaf verifies under exactly the
// cluster CA for both TLS directions. The identity extension is critical, so
// it is marked handled exactly as rafttransport does before Verify.
func assertLeafChainsToCA(t *testing.T, caPath string, leaf *x509.Certificate) {
	t.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(readTestFile(t, caPath)) {
		t.Fatal("CA PEM did not parse")
	}
	handled := *leaf
	handled.UnhandledCriticalExtensions = nil
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
		if _, err := handled.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
			t.Fatalf("renewed leaf does not chain to CA for usage %v: %v", usage, err)
		}
	}
}

func TestClusterRotateCertReuseKeyPreservesServiceKeyDigest(t *testing.T) {
	fixture := newRotateCertFixture(t)
	beforeDescriptor, err := clustercontrol.LoadNodeDescriptor(fixture.descriptor)
	if err != nil {
		t.Fatal(err)
	}
	beforeLeaf, beforeKey := readTestLeaf(t, fixture.cert), readTestFile(t, fixture.key)
	beforeProfile, err := servicetls.LoadProfile(fixture.cert, fixture.key, fixture.caCert, devClusterOID, time.Now)
	if err != nil {
		t.Fatal(err)
	}

	if code := fixture.rotate(t, "--reuse-key", "--valid-for", "48h"); code != 0 {
		t.Fatalf("rotate-cert --reuse-key exited with %d", code)
	}

	afterLeaf := readTestLeaf(t, fixture.cert)
	if !bytes.Equal(beforeKey, readTestFile(t, fixture.key)) {
		t.Fatal("--reuse-key rewrote the private key file")
	}
	if !bytes.Equal(beforeLeaf.RawSubjectPublicKeyInfo, afterLeaf.RawSubjectPublicKeyInfo) {
		t.Fatal("--reuse-key changed the leaf SubjectPublicKeyInfo")
	}
	if beforeLeaf.SerialNumber.Cmp(afterLeaf.SerialNumber) == 0 {
		t.Fatal("--reuse-key reused the serial number")
	}
	if afterLeaf.NotAfter.Equal(beforeLeaf.NotAfter) {
		t.Fatal("--reuse-key did not issue a new validity interval")
	}
	if beforeLeaf.Subject.String() != afterLeaf.Subject.String() ||
		!reflect.DeepEqual(beforeLeaf.DNSNames, afterLeaf.DNSNames) ||
		!reflect.DeepEqual(beforeLeaf.IPAddresses, afterLeaf.IPAddresses) {
		t.Fatalf("--reuse-key changed subject or SANs: %v %v %v -> %v %v %v",
			beforeLeaf.Subject, beforeLeaf.DNSNames, beforeLeaf.IPAddresses,
			afterLeaf.Subject, afterLeaf.DNSNames, afterLeaf.IPAddresses)
	}
	assertLeafChainsToCA(t, fixture.caCert, afterLeaf)

	afterProfile, err := servicetls.LoadProfile(fixture.cert, fixture.key, fixture.caCert, devClusterOID, time.Now)
	if err != nil {
		t.Fatalf("LoadProfile(renewed): %v", err)
	}
	if afterProfile.LocalIdentity() != beforeProfile.LocalIdentity() {
		t.Fatalf("identity changed: %+v -> %+v", beforeProfile.LocalIdentity(), afterProfile.LocalIdentity())
	}
	if afterProfile.LocalServiceKeyDigest() != beforeProfile.LocalServiceKeyDigest() {
		t.Fatal("--reuse-key changed the loaded service-key digest")
	}
	if err := beforeProfile.ValidateRenewal(afterProfile); err != nil {
		t.Fatalf("renewed profile is not an in-place renewal: %v", err)
	}
	afterDescriptor, err := clustercontrol.LoadNodeDescriptor(fixture.descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if afterDescriptor.ServiceKeyDigest != beforeDescriptor.ServiceKeyDigest {
		t.Fatalf("descriptor ServiceKeyDigest changed under --reuse-key: %s -> %s",
			beforeDescriptor.ServiceKeyDigest, afterDescriptor.ServiceKeyDigest)
	}
}

func TestClusterRotateCertDefaultChangesServiceKeyDigest(t *testing.T) {
	fixture := newRotateCertFixture(t)
	beforeDescriptor, err := clustercontrol.LoadNodeDescriptor(fixture.descriptor)
	if err != nil {
		t.Fatal(err)
	}
	beforeLeaf, beforeKey := readTestLeaf(t, fixture.cert), readTestFile(t, fixture.key)
	beforeProfile, err := servicetls.LoadProfile(fixture.cert, fixture.key, fixture.caCert, devClusterOID, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if code := fixture.rotate(t, "--valid-for", "48h"); code != 0 {
		t.Fatalf("rotate-cert exited with %d", code)
	}
	afterLeaf := readTestLeaf(t, fixture.cert)
	if bytes.Equal(beforeKey, readTestFile(t, fixture.key)) {
		t.Fatal("default rotation kept the private key")
	}
	if bytes.Equal(beforeLeaf.RawSubjectPublicKeyInfo, afterLeaf.RawSubjectPublicKeyInfo) {
		t.Fatal("default rotation kept the SubjectPublicKeyInfo")
	}
	assertLeafChainsToCA(t, fixture.caCert, afterLeaf)
	afterProfile, err := servicetls.LoadProfile(fixture.cert, fixture.key, fixture.caCert, devClusterOID, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if afterProfile.LocalIdentity() != beforeProfile.LocalIdentity() ||
		afterProfile.LocalServiceKeyDigest() == beforeProfile.LocalServiceKeyDigest() {
		t.Fatal("default rotation must keep identity and change the service-key digest")
	}
	afterDescriptor, err := clustercontrol.LoadNodeDescriptor(fixture.descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if afterDescriptor.ServiceKeyDigest == beforeDescriptor.ServiceKeyDigest {
		t.Fatal("default rotation did not update descriptor ServiceKeyDigest")
	}
}

func TestClusterRotateCertReuseKeyRefusesUnusableKey(t *testing.T) {
	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherSEC1, err := x509.MarshalECPrivateKey(otherKey)
	if err != nil {
		t.Fatal(err)
	}
	p384, err := ecdsa.GenerateKey(elliptic.P384(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p384SEC1, err := x509.MarshalECPrivateKey(p384)
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(t *testing.T, fixture rotateCertFixture){
		"missing": func(t *testing.T, fixture rotateCertFixture) {
			if err := os.Remove(fixture.key); err != nil {
				t.Fatal(err)
			}
		},
		"corrupt": func(t *testing.T, fixture rotateCertFixture) {
			if err := os.WriteFile(fixture.key, []byte("not a key\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"pkcs8": func(t *testing.T, fixture rotateCertFixture) {
			block, _ := pem.Decode(readTestFile(t, fixture.key))
			key, err := x509.ParseECPrivateKey(block.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			der, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(fixture.key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"p384": func(t *testing.T, fixture rotateCertFixture) {
			if err := os.WriteFile(fixture.key, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: p384SEC1}), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"mismatched": func(t *testing.T, fixture rotateCertFixture) {
			if err := os.WriteFile(fixture.key, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: otherSEC1}), 0o600); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newRotateCertFixture(t)
			beforeCert, beforeDescriptor := readTestFile(t, fixture.cert), readTestFile(t, fixture.descriptor)
			mutate(t, fixture)
			if code := fixture.rotate(t, "--reuse-key"); code != 1 {
				t.Fatalf("rotate-cert --reuse-key with %s key exited with %d, want 1", name, code)
			}
			if !bytes.Equal(beforeCert, readTestFile(t, fixture.cert)) ||
				!bytes.Equal(beforeDescriptor, readTestFile(t, fixture.descriptor)) {
				t.Fatalf("refused --reuse-key with %s key mutated the certificate or descriptor", name)
			}
		})
	}
}

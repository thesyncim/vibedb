package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibejson"
)

func runClusterRotateCert(args []string) int {
	flags := flag.NewFlagSet("cluster rotate-cert", flag.ContinueOnError)
	var (
		caCertPath     string
		caKeyPath      string
		certPath       string
		keyPath        string
		identityOID    string
		validFor       time.Duration
		descriptorPath string
		reuseKey       bool
	)
	flags.StringVar(&caCertPath, "ca-cert", "", "path to cluster CA certificate PEM")
	flags.StringVar(&caKeyPath, "ca-key", "", "path to cluster CA private key PEM")
	flags.StringVar(&certPath, "cert", "", "path to existing leaf certificate PEM to rotate in place")
	flags.StringVar(&keyPath, "key", "", "path to existing leaf private key PEM to rotate in place")
	flags.StringVar(&identityOID, "identity-oid", devClusterOID, "VibeDB peer identity OID")
	flags.DurationVar(&validFor, "valid-for", 365*24*time.Hour, "validity duration for the rotated certificate")
	flags.StringVar(&descriptorPath, "node-descriptor", "", "optional public node-descriptor.vibejson to update with the leaf SPKI SHA-256 digest")
	flags.BoolVar(&reuseKey, "reuse-key", false, "renew the leaf for the existing P-256 key: the SPKI (service-key) digest is unchanged, so a running process can adopt the renewed leaf on SIGHUP. "+
		"Without this flag a new key is generated, which changes the service-key digest and requires publishing a fresh physical peer record; until then peers refuse the node")
	if !parseCommandFlags(os.Stderr, flags, "cluster rotate-cert", args) {
		return 2
	}
	if caCertPath == "" || caKeyPath == "" || certPath == "" || keyPath == "" {
		return usageError(os.Stderr, "cluster rotate-cert", "--ca-cert, --ca-key, --cert and --key are required")
	}
	if validFor <= 0 {
		return usageError(os.Stderr, "cluster rotate-cert", "--valid-for must be positive")
	}
	oid, err := parseScaleOID(identityOID)
	if err != nil {
		return usageError(os.Stderr, "cluster rotate-cert", "--identity-oid: %v", err)
	}
	spkiDigest, identity, err := rotateLeafCertificate(caCertPath, caKeyPath, certPath, keyPath, oid, validFor, reuseKey)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster rotate-cert: %v\n", err)
		return 1
	}
	if descriptorPath != "" {
		if err := updateNodeDescriptorSPKI(descriptorPath, spkiDigest); err != nil {
			fmt.Fprintf(os.Stderr, "cluster rotate-cert: update node descriptor: %v\n", err)
			return 1
		}
	}
	fmt.Fprintf(os.Stdout, "node_id=%s spki_sha256=%s cert=%s key=%s\n",
		hex.EncodeToString(identity.Node[:]),
		hex.EncodeToString(spkiDigest[:]),
		certPath, keyPath)
	return 0
}

// rotateLeafCertificate re-issues the leaf with the same subject, SANs, and
// identity extension. With reuseKey the existing key is certified again, so
// the SPKI digest (the published ServiceKeyDigest) is byte-identical and only
// the certificate file is rewritten; otherwise a fresh P-256 key is written.
func rotateLeafCertificate(
	caCertPath, caKeyPath, certPath, keyPath string,
	oid []int,
	validity time.Duration,
	reuseKey bool,
) (replication.Digest, rafttransport.PeerIdentity, error) {
	oldCertPEM, err := os.ReadFile(certPath)
	if err != nil || len(oldCertPEM) == 0 || len(oldCertPEM) > 1<<20 {
		return replication.Digest{}, rafttransport.PeerIdentity{}, fmt.Errorf("read existing cert: %w", err)
	}
	oldBlock, _ := pem.Decode(oldCertPEM)
	if oldBlock == nil || oldBlock.Type != "CERTIFICATE" {
		return replication.Digest{}, rafttransport.PeerIdentity{}, errors.New("existing cert does not begin with a PEM CERTIFICATE block")
	}
	oldCert, err := x509.ParseCertificate(oldBlock.Bytes)
	if err != nil {
		return replication.Digest{}, rafttransport.PeerIdentity{}, fmt.Errorf("parse existing cert: %w", err)
	}
	identity, err := rafttransport.ParsePeerIdentity(oid, oldCert)
	if err != nil {
		return replication.Digest{}, rafttransport.PeerIdentity{}, fmt.Errorf("extract VibeDB identity from existing cert: %w", err)
	}

	caCert, caBlockDER, caKey, err := loadClusterCA(caCertPath, caKeyPath)
	if err != nil {
		return replication.Digest{}, rafttransport.PeerIdentity{}, err
	}

	var leafKey *ecdsa.PrivateKey
	if reuseKey {
		leafKey, err = loadReusableLeafKey(keyPath, oldCert)
	} else {
		leafKey, err = ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	}
	if err != nil {
		return replication.Digest{}, rafttransport.PeerIdentity{}, err
	}
	leafPEM, keyPEM, spki, err := signClusterLeafCert(caCert, caBlockDER, caKey, leafKey, leafCertSpec{
		subject:    oldCert.Subject,
		dnsNames:   append([]string(nil), oldCert.DNSNames...),
		ipAddrs:    append([]net.IP(nil), oldCert.IPAddresses...),
		oid:        oid,
		identity:   identity,
		validity:   validity,
		verifyCAID: true,
	})
	if err != nil {
		return replication.Digest{}, rafttransport.PeerIdentity{}, err
	}

	// A reused key is never rewritten: the certificate file is the only
	// mutation, so a concurrent reload cannot observe a key/leaf mismatch.
	if !reuseKey {
		if err := writeAtomicSynced(keyPath, keyPEM, 0o600); err != nil {
			return replication.Digest{}, rafttransport.PeerIdentity{}, fmt.Errorf("write rotated key: %w", err)
		}
	}
	if err := writeAtomicSynced(certPath, leafPEM, 0o600); err != nil {
		return replication.Digest{}, rafttransport.PeerIdentity{}, fmt.Errorf("write rotated cert: %w", err)
	}
	return spki, identity, nil
}

type leafCertSpec struct {
	subject    pkix.Name
	dnsNames   []string
	ipAddrs    []net.IP
	oid        []int
	identity   rafttransport.PeerIdentity
	validity   time.Duration
	verifyCAID bool
}

func loadClusterCA(caCertPath, caKeyPath string) (*x509.Certificate, []byte, *ecdsa.PrivateKey, error) {
	caCertPEM, err := os.ReadFile(caCertPath)
	if err != nil || len(caCertPEM) == 0 || len(caCertPEM) > 1<<20 {
		return nil, nil, nil, fmt.Errorf("read ca-cert: %w", err)
	}
	caBlock, rest := pem.Decode(caCertPEM)
	if caBlock == nil || caBlock.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, nil, nil, errors.New("ca-cert must contain exactly one PEM CERTIFICATE block")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil || !caCert.IsCA || !caCert.BasicConstraintsValid {
		return nil, nil, nil, errors.New("ca-cert is not a valid CA certificate")
	}
	caKeyPEM, err := os.ReadFile(caKeyPath)
	if err != nil || len(caKeyPEM) == 0 || len(caKeyPEM) > 1<<20 {
		return nil, nil, nil, fmt.Errorf("read ca-key: %w", err)
	}
	keyBlock, keyRest := pem.Decode(caKeyPEM)
	if keyBlock == nil || len(bytes.TrimSpace(keyRest)) != 0 {
		return nil, nil, nil, errors.New("ca-key must contain exactly one PEM key block")
	}
	caKey, err := x509.ParseECPrivateKey(keyBlock.Bytes)
	if err != nil {
		parsed, parseErr := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
		if parseErr != nil {
			return nil, nil, nil, fmt.Errorf("parse ca-key: %w", parseErr)
		}
		var ok bool
		caKey, ok = parsed.(*ecdsa.PrivateKey)
		if !ok {
			return nil, nil, nil, errors.New("ca-key must be an ECDSA private key")
		}
	}
	caPub, ok := caCert.PublicKey.(*ecdsa.PublicKey)
	if !ok || !caKey.PublicKey.Equal(caPub) {
		return nil, nil, nil, errors.New("ca-key does not match ca-cert public key")
	}
	return caCert, caBlock.Bytes, caKey, nil
}

func signClusterLeafCert(
	caCert *x509.Certificate, caBlockDER []byte, caKey, leafKey *ecdsa.PrivateKey, spec leafCertSpec,
) (leafPEM, keyPEM []byte, spki replication.Digest, err error) {
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 120)
	serial, err := cryptorand.Int(cryptorand.Reader, serialLimit)
	if err != nil {
		return nil, nil, spki, err
	}
	serial.Add(serial, big.NewInt(2))
	ext, err := rafttransport.PeerIdentityExtension(spec.oid, spec.identity)
	if err != nil {
		return nil, nil, spki, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber:    serial,
		Subject:         spec.subject,
		DNSNames:        spec.dnsNames,
		IPAddresses:     spec.ipAddrs,
		NotBefore:       now.Add(-time.Minute),
		NotAfter:        now.Add(spec.validity),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{ext},
	}
	leafDER, err := x509.CreateCertificate(cryptorand.Reader, tmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, spki, err
	}
	if spec.verifyCAID {
		newCert, parseErr := x509.ParseCertificate(leafDER)
		if parseErr != nil {
			return nil, nil, spki, parseErr
		}
		if err = newCert.CheckSignatureFrom(caCert); err != nil {
			return nil, nil, spki, fmt.Errorf("verify rotated cert signature: %w", err)
		}
		gotID, idErr := rafttransport.ParsePeerIdentity(spec.oid, newCert)
		if idErr != nil || gotID != spec.identity {
			return nil, nil, spki, errors.New("rotated cert identity verification failed")
		}
	}
	leafPEM = append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caBlockDER})...,
	)
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		return nil, nil, spki, err
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})
	pubDER, err := x509.MarshalPKIXPublicKey(&leafKey.PublicKey)
	if err != nil {
		return nil, nil, spki, err
	}
	return leafPEM, keyPEM, replication.Digest(sha256.Sum256(pubDER)), nil
}

// loadReusableLeafKey accepts only the key form this tool issues: one SEC1
// "EC PRIVATE KEY" PEM block holding a P-256 key whose public half is the
// existing leaf's. Anything else is refused rather than converted.
func loadReusableLeafKey(keyPath string, leaf *x509.Certificate) (*ecdsa.PrivateKey, error) {
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, fmt.Errorf("--reuse-key: read existing key: %w", err)
	}
	if len(keyPEM) == 0 || len(keyPEM) > 1<<20 {
		return nil, errors.New("--reuse-key: existing key file is empty or exceeds 1 MiB")
	}
	block, rest := pem.Decode(keyPEM)
	if block == nil || block.Type != "EC PRIVATE KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("--reuse-key: existing key must contain exactly one PEM EC PRIVATE KEY block")
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("--reuse-key: parse existing key: %w", err)
	}
	if key.Curve != elliptic.P256() {
		return nil, errors.New("--reuse-key: existing key is not a P-256 key")
	}
	leafPublic, ok := leaf.PublicKey.(*ecdsa.PublicKey)
	if !ok || !key.PublicKey.Equal(leafPublic) {
		return nil, errors.New("--reuse-key: existing key does not match the existing certificate")
	}
	return key, nil
}

func updateNodeDescriptorSPKI(descriptorPath string, spki replication.Digest) error {
	desc, err := clustercontrol.LoadNodeDescriptor(descriptorPath)
	if err != nil {
		return err
	}
	desc.ServiceKeyDigest = hex.EncodeToString(spki[:])
	encoded, err := vibejson.Marshal(&desc)
	if err != nil {
		return err
	}
	if err := writeAtomicSynced(descriptorPath, encoded, 0o644); err != nil {
		return err
	}
	_, err = clustercontrol.LoadNodeDescriptor(descriptorPath)
	return err
}

func writeAtomicSynced(path string, data []byte, perm os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".vibedb-atomic-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	committed = true
	return dbimage.SyncDir(filepath.Dir(path))
}

func runClusterPolicy(args []string) int {
	if len(args) == 0 {
		return usageError(os.Stderr, "cluster policy", "missing policy action")
	}
	switch args[0] {
	case "show":
		return runClusterPolicyShow(args[1:])
	case "grant":
		return runClusterPolicyGrant(args[1:])
	case "revoke":
		return runClusterPolicyRevoke(args[1:])
	default:
		return usageError(os.Stderr, "cluster policy", "unknown policy action %q", args[0])
	}
}

func clusterPolicyUsage(w io.Writer) {
	fmt.Fprintln(w, "usage:")
	fmt.Fprintln(w, "  vibedb cluster policy show --policy <path>")
	fmt.Fprintln(w, "  vibedb cluster policy grant --policy <path> --node-id <hex> --capabilities <csv>")
	fmt.Fprintln(w, "  vibedb cluster policy revoke --policy <path> --node-id <hex> (--capabilities <csv> | --all)")
}

func runClusterPolicyShow(args []string) int {
	flags := flag.NewFlagSet("cluster policy show", flag.ContinueOnError)
	var policyPath string
	flags.StringVar(&policyPath, "policy", "", "path to authorization-policy.vibejson")
	if !parseCommandFlags(os.Stderr, flags, "cluster policy show", args) {
		return 2
	}
	if policyPath == "" {
		return usageError(os.Stderr, "cluster policy show", "--policy is required")
	}
	raw, err := os.ReadFile(policyPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster policy show: %v\n", err)
		return 1
	}
	if _, err := serviceauthz.Load(raw); err != nil {
		fmt.Fprintf(os.Stderr, "cluster policy show: invalid policy: %v\n", err)
		return 1
	}
	var policy devPolicy
	if err := vibejson.Unmarshal(raw, &policy); err != nil {
		fmt.Fprintf(os.Stderr, "cluster policy show: %v\n", err)
		return 1
	}
	fmt.Fprintf(os.Stdout, "generation=%d principals=%d\n", policy.Generation, len(policy.Principals))
	for _, p := range policy.Principals {
		caps := append([]string(nil), p.Capabilities...)
		sort.Strings(caps)
		fmt.Fprintf(os.Stdout, "%s %s\n", p.Node, strings.Join(caps, ","))
	}
	return 0
}

func runClusterPolicyGrant(args []string) int {
	flags := flag.NewFlagSet("cluster policy grant", flag.ContinueOnError)
	var (
		policyPath string
		nodeIDHex  string
		capsList   scaleInitStringList
	)
	flags.StringVar(&policyPath, "policy", "", "path to authorization-policy.vibejson")
	flags.StringVar(&nodeIDHex, "node-id", "", "64-hex node_id principal")
	flags.Var(&capsList, "capabilities", "comma-separated capability names to grant")
	if !parseCommandFlags(os.Stderr, flags, "cluster policy grant", args) {
		return 2
	}
	if policyPath == "" || nodeIDHex == "" || len(capsList) == 0 {
		return usageError(os.Stderr, "cluster policy grant", "--policy, --node-id and --capabilities are required")
	}
	node, err := parseScaleNodeID(nodeIDHex)
	if err != nil {
		return usageError(os.Stderr, "cluster policy grant", "--node-id: %v", err)
	}
	gen, err := mutatePolicyPrincipal(policyPath, node, capsList, nil, false)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster policy grant: %v\n", err)
		return 1
	}
	fmt.Fprintf(os.Stdout, "generation=%d node_id=%s\n", gen, hex.EncodeToString(node[:]))
	return 0
}

func runClusterPolicyRevoke(args []string) int {
	flags := flag.NewFlagSet("cluster policy revoke", flag.ContinueOnError)
	var (
		policyPath string
		nodeIDHex  string
		capsList   scaleInitStringList
		revokeAll  bool
	)
	flags.StringVar(&policyPath, "policy", "", "path to authorization-policy.vibejson")
	flags.StringVar(&nodeIDHex, "node-id", "", "64-hex node_id principal")
	flags.Var(&capsList, "capabilities", "comma-separated capability names to revoke")
	flags.BoolVar(&revokeAll, "all", false, "remove the principal entirely from the policy")
	if !parseCommandFlags(os.Stderr, flags, "cluster policy revoke", args) {
		return 2
	}
	if policyPath == "" || nodeIDHex == "" || !revokeAll && len(capsList) == 0 {
		return usageError(os.Stderr, "cluster policy revoke", "--policy, --node-id and one of --capabilities or --all are required")
	}
	node, err := parseScaleNodeID(nodeIDHex)
	if err != nil {
		return usageError(os.Stderr, "cluster policy revoke", "--node-id: %v", err)
	}
	gen, err := mutatePolicyPrincipal(policyPath, node, nil, capsList, revokeAll)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster policy revoke: %v\n", err)
		return 1
	}
	fmt.Fprintf(os.Stdout, "generation=%d node_id=%s\n", gen, hex.EncodeToString(node[:]))
	return 0
}

// sortPolicyCapabilities puts capability names in the order a policy file
// requires: ascending capability value, not alphabetical.
func sortPolicyCapabilities(names []string) error {
	for _, name := range names {
		if serviceauthz.ParseCapabilityName(name) == 0 {
			return fmt.Errorf("unknown capability %q", name)
		}
	}
	sort.Slice(names, func(i, j int) bool {
		return serviceauthz.ParseCapabilityName(names[i]) < serviceauthz.ParseCapabilityName(names[j])
	})
	return nil
}

func mutatePolicyPrincipal(
	policyPath string,
	node rafttransport.NodeID,
	grant []string,
	revoke []string,
	revokeAll bool,
) (uint64, error) {
	raw, err := os.ReadFile(policyPath)
	if err != nil {
		return 0, err
	}
	if _, err := serviceauthz.Load(raw); err != nil {
		return 0, fmt.Errorf("existing policy invalid: %w", err)
	}
	var policy devPolicy
	if err := vibejson.Unmarshal(raw, &policy); err != nil {
		return 0, err
	}
	nodeHex := hex.EncodeToString(node[:])
	idx := -1
	for i, existing := range policy.Principals {
		if existing.Node == nodeHex {
			idx = i
			break
		}
	}
	if revokeAll {
		if idx < 0 {
			return 0, fmt.Errorf("principal %s not found in %s", nodeHex, policyPath)
		}
		policy.Principals = append(policy.Principals[:idx], policy.Principals[idx+1:]...)
	} else if len(revoke) > 0 {
		if idx < 0 {
			return 0, fmt.Errorf("principal %s not found in %s", nodeHex, policyPath)
		}
		var drop bytemap.Set
		drop.Reserve(len(revoke))
		for _, c := range revoke {
			drop.AddString(c)
		}
		var kept []string
		for _, c := range policy.Principals[idx].Capabilities {
			if !drop.HasString(c) {
				kept = append(kept, c)
			}
		}
		if len(kept) == 0 {
			policy.Principals = append(policy.Principals[:idx], policy.Principals[idx+1:]...)
		} else {
			if err := sortPolicyCapabilities(kept); err != nil {
				return 0, err
			}
			policy.Principals[idx].Capabilities = kept
		}
	} else if len(grant) > 0 {
		var capSet bytemap.Set
		capHint := len(grant)
		if idx >= 0 {
			capHint += len(policy.Principals[idx].Capabilities)
		}
		capSet.Reserve(capHint)
		merged := make([]string, 0, capHint)
		if idx >= 0 {
			for _, c := range policy.Principals[idx].Capabilities {
				if capSet.AddString(c) {
					merged = append(merged, c)
				}
			}
		}
		for _, c := range grant {
			if capSet.AddString(c) {
				merged = append(merged, c)
			}
		}
		if err := sortPolicyCapabilities(merged); err != nil {
			return 0, err
		}
		if idx >= 0 {
			policy.Principals[idx].Capabilities = merged
		} else {
			policy.Principals = append(policy.Principals, devPrincipal{
				Node:         nodeHex,
				Capabilities: merged,
			})
		}
	}
	sort.Slice(policy.Principals, func(i, j int) bool {
		return policy.Principals[i].Node < policy.Principals[j].Node
	})
	policy.Generation++
	updated, err := vibejson.Marshal(&policy)
	if err != nil {
		return 0, err
	}
	if _, err := serviceauthz.Load(updated); err != nil {
		return 0, fmt.Errorf("updated policy rejected by serviceauthz: %w", err)
	}
	if err := writeAtomicSynced(policyPath, updated, 0o600); err != nil {
		return 0, err
	}
	return policy.Generation, nil
}

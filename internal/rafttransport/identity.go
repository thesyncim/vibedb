package rafttransport

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
)

var (
	ErrInvalidPeerIdentity = errors.New("rafttransport: invalid peer certificate identity")
	ErrPeerAuthentication  = errors.New("rafttransport: peer authentication failed")
	ErrWrongTrustDomain    = errors.New("rafttransport: peer trust domain differs")
	ErrWrongPeer           = errors.New("rafttransport: authenticated peer differs")
	ErrWrongTrafficClass   = errors.New("rafttransport: peer traffic class differs")
	ErrPeerBuild           = errors.New("rafttransport: peer build is incompatible")
	// ErrPeerCredentialRenewal rejects an in-place renewal that would change a
	// fixed profile binding (OID, identity, or build) or publish no credential.
	ErrPeerCredentialRenewal = errors.New("rafttransport: credential renewal changes profile binding")
	// ErrPeerCredentialKeyChanged rejects an in-place renewal whose leaf has a
	// different SubjectPublicKeyInfo. The key digest is the published physical
	// peer binding; a new key requires a fresh physical record, not a renewal.
	ErrPeerCredentialKeyChanged = errors.New("rafttransport: renewed leaf changes the service key")
)

const peerIdentityExtensionBytes = 48

const (
	// AbsoluteMaxPeerCertificateChain bounds one presented leaf and its chain.
	AbsoluteMaxPeerCertificateChain = 8
	// AbsoluteMaxPeerCertificateDERBytes bounds the complete presented chain.
	AbsoluteMaxPeerCertificateDERBytes = 1 << 20
)

var privateEnterpriseOIDPrefix = [...]int{1, 3, 6, 1, 4, 1}

const (
	peerIdentityOIDVibeDBArc = 1
	peerIdentityOIDTypeArc   = 1
)

// TrustDomain identifies one cluster certificate domain. It is intentionally
// two fixed binary coordinates rather than a DNS name or a certificate subject.
type TrustDomain struct {
	ClusterID          [16]byte
	ClusterIncarnation [16]byte
}

// PeerIdentity is the sole transport principal accepted from a peer leaf
// certificate.
type PeerIdentity struct {
	TrustDomain TrustDomain
	Node        NodeID
}

// TrafficClass keeps ordinary Raft messages and snapshot transfer on separate
// authenticated streams. The ordinary transport in this package never opens or
// consumes snapshot streams.
type TrafficClass uint8

const (
	TrafficOrdinary TrafficClass = 1
	TrafficSnapshot TrafficClass = 2
	// TrafficShardNative is the mutually authenticated gateway-to-RF3 shard
	// capability. It is deliberately distinct from Raft and snapshot streams.
	TrafficShardNative TrafficClass = 3
	// TrafficGatewayClient authenticates application clients at the shipped
	// gateway query endpoint. It cannot be replayed against an internal shard
	// or consensus listener because every class has a distinct TLS ALPN.
	TrafficGatewayClient TrafficClass = 4
	// TrafficShardSQL authenticates the gateway-to-shard SQL protocol used by
	// the static serving command. RF3 native traffic retains a separate class.
	TrafficShardSQL TrafficClass = 5
	// TrafficShardControl authenticates topology-controller requests. It is
	// isolated from data, native proposal, and Raft streams so a certificate
	// capability cannot be replayed across protocol boundaries.
	TrafficShardControl TrafficClass = 6
	// TrafficGatewayControl authenticates gateway-to-gateway topology fences.
	// It is separate from public client and shard-control capabilities so a
	// certificate admitted on either plane cannot manufacture catalog-drain
	// evidence for a gateway incarnation.
	TrafficGatewayControl TrafficClass = 7
)

const (
	ordinaryALPN       = "vibedb-raft-ordinary"
	snapshotALPN       = "vibedb-raft-snapshot"
	shardNativeALPN    = "vibedb-shard-native"
	gatewayClientALPN  = "vibedb-gateway-client"
	shardSQLALPN       = "vibedb-shard-sql"
	shardControlALPN   = "vibedb-shard-control"
	gatewayControlALPN = "vibedb-gateway-control"
)

func (class TrafficClass) alpn() (string, error) {
	switch class {
	case TrafficOrdinary:
		return ordinaryALPN, nil
	case TrafficSnapshot:
		return snapshotALPN, nil
	case TrafficShardNative:
		return shardNativeALPN, nil
	case TrafficGatewayClient:
		return gatewayClientALPN, nil
	case TrafficShardSQL:
		return shardSQLALPN, nil
	case TrafficShardControl:
		return shardControlALPN, nil
	case TrafficGatewayControl:
		return gatewayControlALPN, nil
	default:
		return "", ErrWrongTrafficClass
	}
}

func validPeerIdentity(identity PeerIdentity) bool {
	return identity.TrustDomain.ClusterID != ([16]byte{}) &&
		identity.TrustDomain.ClusterIncarnation != ([16]byte{}) &&
		identity.Node != (NodeID{})
}

// validPeerIdentityOID accepts exactly the VibeDB peer-identity leaf beneath
// one operator-owned IANA Private Enterprise Number. The operator is
// responsible for assigning the fixed .1.1 sub-arcs within that PEN.
func validPeerIdentityOID(oid asn1.ObjectIdentifier) bool {
	if len(oid) != len(privateEnterpriseOIDPrefix)+3 {
		return false
	}
	for index := range privateEnterpriseOIDPrefix {
		if oid[index] != privateEnterpriseOIDPrefix[index] {
			return false
		}
	}
	pen := int64(oid[len(privateEnterpriseOIDPrefix)])
	return pen > 0 && pen < math.MaxUint32 &&
		oid[len(privateEnterpriseOIDPrefix)+1] == peerIdentityOIDVibeDBArc &&
		oid[len(privateEnterpriseOIDPrefix)+2] == peerIdentityOIDTypeArc
}

// PeerIdentityExtension returns the canonical critical X.509 extension for an
// enrolled peer identity. oid must be the fixed .1.1 identity leaf beneath an
// operator-owned IANA Private Enterprise Number. Certificate issuance is
// outside the hot path.
func PeerIdentityExtension(
	oid asn1.ObjectIdentifier,
	identity PeerIdentity,
) (pkix.Extension, error) {
	if !validPeerIdentityOID(oid) || !validPeerIdentity(identity) {
		return pkix.Extension{}, ErrInvalidPeerIdentity
	}
	value := make([]byte, peerIdentityExtensionBytes)
	copy(value[:16], identity.TrustDomain.ClusterID[:])
	copy(value[16:32], identity.TrustDomain.ClusterIncarnation[:])
	copy(value[32:], identity.Node[:])
	return pkix.Extension{
		Id:       slices.Clone(oid),
		Critical: true,
		Value:    value,
	}, nil
}

// ParsePeerIdentity derives the exact transport principal from one leaf
// certificate. It does not consult Subject, CommonName, DNS names, IP names, or
// URI names. The leaf must contain exactly one canonical VibeDB extension.
func ParsePeerIdentity(
	oid asn1.ObjectIdentifier,
	certificate *x509.Certificate,
) (PeerIdentity, error) {
	if !validPeerIdentityOID(oid) || certificate == nil {
		return PeerIdentity{}, ErrInvalidPeerIdentity
	}
	var value []byte
	count := 0
	for _, extension := range certificate.Extensions {
		if !extension.Id.Equal(oid) {
			continue
		}
		count++
		if !extension.Critical || len(extension.Value) != peerIdentityExtensionBytes {
			return PeerIdentity{}, ErrInvalidPeerIdentity
		}
		value = extension.Value
	}
	if count != 1 {
		return PeerIdentity{}, ErrInvalidPeerIdentity
	}
	var identity PeerIdentity
	copy(identity.TrustDomain.ClusterID[:], value[:16])
	copy(identity.TrustDomain.ClusterIncarnation[:], value[16:32])
	copy(identity.Node[:], value[32:])
	if !validPeerIdentity(identity) {
		return PeerIdentity{}, ErrInvalidPeerIdentity
	}
	return identity, nil
}

// PeerTLSOptions owns the trust and local credential inputs for one peer TLS
// foundation. Roots and certificate DER are copied by NewPeerTLS. PrivateKey
// must be a crypto.Signer whose public key matches the leaf, and it must remain
// immutable for the returned object's lifetime. IdentityOID must belong to the
// operator. Now is required so certificate-time verification is explicit even
// though DNS-name verification is deliberately disabled.
type PeerTLSOptions struct {
	IdentityOID asn1.ObjectIdentifier
	Identity    PeerIdentity
	Certificate tls.Certificate
	Roots       *x509.CertPool
	Now         func() time.Time
}

// PeerTLS constructs mutually authenticated TLS configurations and derives the
// complete peer identity after a completed handshake. Identity OID, identity,
// leaf key digest, clock, and build are immutable. The configured chain and
// trust roots are one renewable credential shared with every With* copy:
// Renew replaces it for new handshakes without touching established streams.
type PeerTLS struct {
	identityOID         asn1.ObjectIdentifier
	identity            PeerIdentity
	localKeyDigest      [sha256.Size]byte
	credentials         *peerCredentialCell
	now                 func() time.Time
	build               buildgate.Profile
	localServices       bool
	localGatewayControl bool
}

// peerCredential is one immutable published leaf chain and root set. Each
// handshake or verification loads exactly one value, so a renewal can never
// pair a certificate from one publication with roots from another.
type peerCredential struct {
	certificate tls.Certificate
	omitRoot    bool
	roots       *x509.CertPool
	// leafNotAfter and chainNotAfter are derived once at construction so
	// observability reads never parse DER. leafNotBefore and chainNotBefore
	// are the NotBefore of the certificates those deadlines come from.
	leafNotAfter, chainNotAfter   time.Time
	leafNotBefore, chainNotBefore time.Time
}

type peerCredentialCell struct {
	current atomic.Pointer[peerCredential]
}

func (peerTLS *PeerTLS) credential() *peerCredential {
	if peerTLS == nil || peerTLS.credentials == nil {
		return nil
	}
	return peerTLS.credentials.current.Load()
}

// CertificateNotAfter reports the currently published leaf NotAfter and the
// earliest NotAfter across the configured chain, including any omitted root.
// The read is lock-free and allocation-free. Zero values mean no credential is published.
func (peerTLS *PeerTLS) CertificateNotAfter() (leaf, chain time.Time) {
	credential := peerTLS.credential()
	if credential == nil {
		return time.Time{}, time.Time{}
	}
	return credential.leafNotAfter, credential.chainNotAfter
}

// CertificateNotBefore reports the NotBefore of the certificates whose
// deadlines CertificateNotAfter returns: the leaf, and the chain certificate
// that expires first. Together they give each credential's lifetime. The
// read is lock-free and allocation-free.
func (peerTLS *PeerTLS) CertificateNotBefore() (leaf, chain time.Time) {
	credential := peerTLS.credential()
	if credential == nil {
		return time.Time{}, time.Time{}
	}
	return credential.leafNotBefore, credential.chainNotBefore
}

// ValidateRenewal proves candidate can replace this profile's published
// credential in place: the identity OID, exact identity, build, and leaf
// SubjectPublicKeyInfo digest must all be unchanged. NewPeerTLS already proved
// the candidate's chain against its own roots. A changed key returns
// ErrPeerCredentialKeyChanged because peers pin the published key digest.
func (peerTLS *PeerTLS) ValidateRenewal(candidate *PeerTLS) error {
	if peerTLS == nil || candidate == nil || peerTLS.credentials == nil ||
		candidate.credential() == nil {
		return ErrPeerCredentialRenewal
	}
	if !peerTLS.identityOID.Equal(candidate.identityOID) || peerTLS.identity != candidate.identity ||
		peerTLS.build != candidate.build {
		return ErrPeerCredentialRenewal
	}
	if peerTLS.localKeyDigest != candidate.localKeyDigest {
		return ErrPeerCredentialKeyChanged
	}
	return nil
}

// Renew publishes candidate's leaf chain and roots to this profile and every
// profile derived from it. New handshakes and lazily refreshed
// PeerProfileAuthorization values use the renewed credential; established
// connections are unaffected because TLS state is fixed at handshake.
func (peerTLS *PeerTLS) Renew(candidate *PeerTLS) error {
	if err := peerTLS.ValidateRenewal(candidate); err != nil {
		return err
	}
	// Validation reads only immutable bindings, so publication is one store.
	peerTLS.credentials.current.Store(candidate.credential())
	return nil
}

// WithLocalServiceConnections returns a profile copy, sharing the renewable
// credential, permitting
// authenticated RPCs to services hosted by this same node. Split controllers
// and colocated child groups need native, artifact, and control calls to their
// own listeners. This never permits an ordinary Raft stream to loop back, and
// does not bypass certificate, exact peer, build, or service authorization.
// The original profile continues to reject every self connection.
func (peerTLS *PeerTLS) WithLocalServiceConnections() *PeerTLS {
	if peerTLS == nil {
		return nil
	}
	clone := *peerTLS
	clone.localServices = true
	return &clone
}

// WithLocalGatewayControlConnections permits the gateway to collect its own
// authenticated catalog-drain acknowledgement through the same listener and
// authorization checks as every other roster member. The detached profile
// permits only gateway-control self connections, not public SQL, native shard
// services, or ordinary Raft streams. Certificate and exact-peer checks remain
// mandatory on both ends. The copy shares the renewable credential.
func (peerTLS *PeerTLS) WithLocalGatewayControlConnections() *PeerTLS {
	if peerTLS == nil {
		return nil
	}
	clone := *peerTLS
	clone.localGatewayControl = true
	return &clone
}

// LocalIdentity returns the exact certificate-bound identity authenticated by
// this profile. The value contains no credential material and is safe to use
// when composing TLS with a static transport registry.
func (peerTLS *PeerTLS) LocalIdentity() PeerIdentity {
	if peerTLS == nil {
		return PeerIdentity{}
	}
	return peerTLS.identity
}

// LocalPeerKeyDigest is the SHA-256 digest of the local leaf's
// SubjectPublicKeyInfo.  It is the credential binding published in a
// PhysicalPeer directory record; the certificate identity extension alone is
// deliberately insufficient to identify a physical incarnation.
func (peerTLS *PeerTLS) LocalPeerKeyDigest() [sha256.Size]byte {
	if peerTLS == nil {
		return [sha256.Size]byte{}
	}
	return peerTLS.localKeyDigest
}

// LocalServiceKeyDigest is an explicit service-directory spelling for
// LocalPeerKeyDigest.  Both names return the same immutable leaf binding.
func (peerTLS *PeerTLS) LocalServiceKeyDigest() [sha256.Size]byte {
	return peerTLS.LocalPeerKeyDigest()
}

// ValidatePeerProfile proves that candidate is a credential this profile
// would accept on a mutually authenticated service connection. It validates
// the candidate's complete detached certificate chain against this profile's
// roots in both TLS directions, checks the exact private identity extension
// and trust domain, and checks the same build compatibility exchanged by the
// service handshake. No certificate or private-key material is returned.
//
// Callers that retain this result across credential rotation must bind it to
// their own generation and fail closed when either profile is replaced.
func (peerTLS *PeerTLS) ValidatePeerProfile(candidate *PeerTLS) error {
	_, err := peerTLS.AuthorizePeerProfile(candidate)
	return err
}

// PeerProfileAuthorization retains the validity interval of verified chains.
// Only AuthorizePeerProfile can create one. It is scoped to its two profiles:
// replacing either profile object requires a new authorization, while an
// in-place Renew of either credential is re-verified once on the next Valid.
type PeerProfileAuthorization struct {
	now                 func() time.Time
	verifier, candidate *PeerTLS
	proof               atomic.Pointer[peerProfileProof]
}

// peerProfileProof binds one verified interval to the exact credential pair it
// was computed from. A failed re-verification is retained as ok=false so a
// distrusted renewal fails closed without re-verifying on every call.
type peerProfileProof struct {
	verifier, candidate *peerCredential
	notBefore, notAfter time.Time
	ok                  bool
}

// Valid checks both expiry and a clock moving before the verified interval.
// The unchanged-credential path is three atomic loads and allocation-free.
func (authorization *PeerProfileAuthorization) Valid() bool {
	if authorization == nil || authorization.now == nil {
		return false
	}
	proof := authorization.proof.Load()
	verifier, candidate := authorization.verifier.credential(), authorization.candidate.credential()
	if proof == nil || proof.verifier != verifier || proof.candidate != candidate {
		proof = authorization.verifier.refreshPeerProof(verifier, authorization.candidate, candidate)
		authorization.proof.Store(proof)
	}
	if !proof.ok {
		return false
	}
	now := authorization.now()
	return !now.IsZero() && !now.Before(proof.notBefore) && !now.After(proof.notAfter)
}

// AuthorizePeerProfile verifies a detached peer credential and retains the
// complete chain validity interval for repeated in-process service calls.
// Callers must separately verify the reciprocal trust direction.
func (peerTLS *PeerTLS) AuthorizePeerProfile(candidate *PeerTLS) (*PeerProfileAuthorization, error) {
	if peerTLS == nil || candidate == nil {
		return nil, ErrPeerAuthentication
	}
	if !buildgate.Compatible(peerTLS.build, candidate.build) {
		return nil, ErrPeerBuild
	}
	if peerTLS.identity.TrustDomain != candidate.identity.TrustDomain {
		return nil, ErrWrongTrustDomain
	}
	proof, err := peerTLS.verifyPeerCredentials(peerTLS.credential(), candidate, candidate.credential())
	if err != nil {
		return nil, err
	}
	authorization := &PeerProfileAuthorization{now: peerTLS.now, verifier: peerTLS, candidate: candidate}
	authorization.proof.Store(proof)
	return authorization, nil
}

// refreshPeerProof re-verifies after an in-place renewal. Build and trust
// domain are immutable across Renew, so only the chains need re-verification;
// any failure is bound to the credential pair and fails closed.
func (peerTLS *PeerTLS) refreshPeerProof(
	verifier *peerCredential, candidate *PeerTLS, candidateCredential *peerCredential,
) *peerProfileProof {
	proof, err := peerTLS.verifyPeerCredentials(verifier, candidate, candidateCredential)
	if err != nil {
		return &peerProfileProof{verifier: verifier, candidate: candidateCredential}
	}
	return proof
}

func (peerTLS *PeerTLS) verifyPeerCredentials(
	verifier *peerCredential, candidate *PeerTLS, candidateCredential *peerCredential,
) (*peerProfileProof, error) {
	if verifier == nil || candidateCredential == nil {
		return nil, ErrPeerAuthentication
	}
	chain, err := parseCertificateChain(candidateCredential.certificate.Certificate)
	if err != nil {
		return nil, errors.Join(ErrPeerAuthentication, err)
	}
	proof := &peerProfileProof{verifier: verifier, candidate: candidateCredential, ok: true}
	identity, err := peerTLS.verifyCertificateChainValidity(verifier, chain, x509.ExtKeyUsageClientAuth, proof)
	if err != nil {
		return nil, err
	}
	if identity != candidate.identity {
		return nil, ErrPeerAuthentication
	}
	if _, err := peerTLS.verifyCertificateChainValidity(verifier, chain, x509.ExtKeyUsageServerAuth, proof); err != nil {
		return nil, err
	}
	return proof, nil
}

// NewPeerTLS validates and detaches the local current-format TLS profile.
func NewPeerTLS(options PeerTLSOptions) (*PeerTLS, error) {
	if !validPeerIdentityOID(options.IdentityOID) || !validPeerIdentity(options.Identity) ||
		options.Roots == nil || options.Now == nil ||
		!validEncodedCertificateChainBounds(options.Certificate.Certificate) ||
		options.Certificate.PrivateKey == nil {
		return nil, ErrInvalidPeerIdentity
	}
	certificate := cloneTLSCertificate(options.Certificate)
	chain, err := parseCertificateChain(certificate.Certificate)
	if err != nil {
		return nil, err
	}
	identity, err := ParsePeerIdentity(options.IdentityOID, chain[0])
	if err != nil || identity != options.Identity {
		return nil, errors.Join(ErrInvalidPeerIdentity, err)
	}
	if !validPeerLeaf(chain[0]) {
		return nil, fmt.Errorf("%w: local leaf profile", ErrInvalidPeerIdentity)
	}
	if err := validatePeerTLS13Signer(certificate, chain[0]); err != nil {
		return nil, err
	}
	// The internal TLS config can share this parsed leaf and its owned DER.
	// Detached public configs continue to clear Leaf when copying the chain.
	certificate.Leaf = chain[0]
	credential := &peerCredential{
		certificate: certificate, roots: options.Roots.Clone(),
		leafNotAfter: chain[0].NotAfter, chainNotAfter: chain[0].NotAfter,
		leafNotBefore: chain[0].NotBefore, chainNotBefore: chain[0].NotBefore,
	}
	// A self-signed CA at the end of the chain is redundant on the
	// wire (RFC 8446 section 4.4.2). Keep cross-signed intermediates,
	// including rollover certificates with identical subject/issuer names.
	if last := chain[len(chain)-1]; len(chain) > 1 && last.IsCA &&
		bytes.Equal(last.RawSubject, last.RawIssuer) && last.CheckSignatureFrom(last) == nil {
		credential.omitRoot = true
	}
	for _, issuer := range chain[1:] {
		if issuer.NotAfter.Before(credential.chainNotAfter) {
			credential.chainNotAfter, credential.chainNotBefore = issuer.NotAfter, issuer.NotBefore
		}
	}
	peerTLS := &PeerTLS{
		identityOID: slices.Clone(options.IdentityOID),
		identity:    options.Identity, credentials: &peerCredentialCell{},
		localKeyDigest: sha256.Sum256(chain[0].RawSubjectPublicKeyInfo),
		now:            options.Now, build: buildgate.CurrentProfile(),
	}
	peerTLS.credentials.current.Store(credential)
	for _, usage := range []x509.ExtKeyUsage{
		x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth,
	} {
		if _, err := peerTLS.verifyCertificateChain(credential, chain, usage); err != nil {
			return nil, fmt.Errorf("%w: local certificate: %w", ErrPeerAuthentication, err)
		}
	}
	return peerTLS, nil
}

var peerTLS13SignatureSchemes = []tls.SignatureScheme{
	tls.Ed25519,
	tls.ECDSAWithP256AndSHA256,
	tls.ECDSAWithP384AndSHA384,
	tls.ECDSAWithP521AndSHA512,
	tls.PSSWithSHA256,
	tls.PSSWithSHA384,
	tls.PSSWithSHA512,
}

// validatePeerTLS13Signer rejects an unusable local credential before any
// listener or dialer can publish it. The public-key comparison is independent
// of the concrete private-key type, so hardware-backed crypto.Signer values
// remain supported.
func validatePeerTLS13Signer(certificate tls.Certificate, leaf *x509.Certificate) error {
	signer, ok := certificate.PrivateKey.(crypto.Signer)
	if !ok || signer.Public() == nil || leaf == nil {
		return fmt.Errorf("%w: local private key is not a signer", ErrInvalidPeerIdentity)
	}
	publicDER, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil || !bytes.Equal(publicDER, leaf.RawSubjectPublicKeyInfo) {
		return fmt.Errorf("%w: local private key differs from leaf", ErrInvalidPeerIdentity)
	}
	candidate := certificate
	candidate.Leaf = leaf
	hello := tls.ClientHelloInfo{
		SupportedVersions: []uint16{tls.VersionTLS13},
		SignatureSchemes:  peerTLS13SignatureSchemes,
	}
	if err := hello.SupportsCertificate(&candidate); err != nil {
		return fmt.Errorf("%w: local private key cannot sign TLS 1.3: %v", ErrInvalidPeerIdentity, err)
	}
	return nil
}

func cloneTLSCertificate(source tls.Certificate) tls.Certificate {
	result := source
	result.SupportedSignatureAlgorithms = slices.Clone(source.SupportedSignatureAlgorithms)
	result.Certificate = make([][]byte, len(source.Certificate))
	for index := range source.Certificate {
		result.Certificate[index] = slices.Clone(source.Certificate[index])
	}
	result.OCSPStaple = slices.Clone(source.OCSPStaple)
	result.SignedCertificateTimestamps = make([][]byte, len(source.SignedCertificateTimestamps))
	for index := range source.SignedCertificateTimestamps {
		result.SignedCertificateTimestamps[index] = slices.Clone(source.SignedCertificateTimestamps[index])
	}
	result.Leaf = nil
	return result
}

func parseCertificateChain(encoded [][]byte) ([]*x509.Certificate, error) {
	if !validEncodedCertificateChainBounds(encoded) {
		return nil, ErrInvalidPeerIdentity
	}
	result := make([]*x509.Certificate, len(encoded))
	for index := range encoded {
		certificate, err := x509.ParseCertificate(encoded[index])
		if err != nil {
			return nil, fmt.Errorf("%w: parse certificate %d: %w", ErrInvalidPeerIdentity, index, err)
		}
		result[index] = certificate
	}
	return result, nil
}

func validEncodedCertificateChainBounds(encoded [][]byte) bool {
	if len(encoded) == 0 || len(encoded) > AbsoluteMaxPeerCertificateChain {
		return false
	}
	total := 0
	for _, certificate := range encoded {
		if len(certificate) == 0 ||
			len(certificate) > AbsoluteMaxPeerCertificateDERBytes-total {
			return false
		}
		total += len(certificate)
	}
	return true
}

func hasExplicitExtendedKeyUsage(certificate *x509.Certificate, usage x509.ExtKeyUsage) bool {
	for _, candidate := range certificate.ExtKeyUsage {
		if candidate == usage {
			return true
		}
	}
	return false
}

func validPeerLeaf(certificate *x509.Certificate) bool {
	return certificate != nil && !certificate.IsCA &&
		certificate.KeyUsage&x509.KeyUsageDigitalSignature != 0 &&
		hasExplicitExtendedKeyUsage(certificate, x509.ExtKeyUsageClientAuth) &&
		hasExplicitExtendedKeyUsage(certificate, x509.ExtKeyUsageServerAuth)
}

func handledPeerIdentityLeaf(
	source *x509.Certificate,
	oid asn1.ObjectIdentifier,
) *x509.Certificate {
	leaf := *source
	leaf.UnhandledCriticalExtensions = slices.DeleteFunc(
		slices.Clone(source.UnhandledCriticalExtensions),
		func(candidate asn1.ObjectIdentifier) bool { return candidate.Equal(oid) },
	)
	return &leaf
}

func (peerTLS *PeerTLS) verifyCertificateChain(
	credential *peerCredential,
	chain []*x509.Certificate,
	usage x509.ExtKeyUsage,
) (PeerIdentity, error) {
	return peerTLS.verifyCertificateChainValidity(credential, chain, usage, nil)
}

func (peerTLS *PeerTLS) verifyCertificateChainValidity(
	credential *peerCredential,
	chain []*x509.Certificate,
	usage x509.ExtKeyUsage,
	validity *peerProfileProof,
) (PeerIdentity, error) {
	if peerTLS == nil || credential == nil || credential.roots == nil || len(chain) == 0 ||
		len(chain) > AbsoluteMaxPeerCertificateChain {
		return PeerIdentity{}, ErrPeerAuthentication
	}
	total := 0
	for _, certificate := range chain {
		if certificate == nil || len(certificate.Raw) == 0 ||
			len(certificate.Raw) > AbsoluteMaxPeerCertificateDERBytes-total {
			return PeerIdentity{}, ErrPeerAuthentication
		}
		total += len(certificate.Raw)
	}
	identity, err := ParsePeerIdentity(peerTLS.identityOID, chain[0])
	if err != nil {
		return PeerIdentity{}, errors.Join(ErrPeerAuthentication, err)
	}
	if !validPeerLeaf(chain[0]) {
		return PeerIdentity{}, fmt.Errorf("%w: peer leaf profile", ErrPeerAuthentication)
	}
	var intermediates *x509.CertPool
	if len(chain) > 1 {
		intermediates = x509.NewCertPool()
		for _, certificate := range chain[1:] {
			intermediates.AddCert(certificate)
		}
	}
	verifyOptions := x509.VerifyOptions{
		Roots: credential.roots, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{usage},
	}
	now := peerTLS.now()
	if now.IsZero() {
		return PeerIdentity{}, fmt.Errorf("%w: zero certificate time", ErrPeerAuthentication)
	}
	verifyOptions.CurrentTime = now
	verified, err := handledPeerIdentityLeaf(chain[0], peerTLS.identityOID).Verify(verifyOptions)
	if err != nil {
		return PeerIdentity{}, errors.Join(ErrPeerAuthentication, err)
	}
	if validity != nil {
		// A complete accepted chain includes its trust anchor. Expiry of any
		// certificate, including a root omitted by the peer, ends this proof.
		for _, certificate := range verified[0] {
			if certificate.NotBefore.After(validity.notBefore) {
				validity.notBefore = certificate.NotBefore
			}
			if validity.notAfter.IsZero() || certificate.NotAfter.Before(validity.notAfter) {
				validity.notAfter = certificate.NotAfter
			}
		}
	}
	if identity.TrustDomain != peerTLS.identity.TrustDomain {
		return PeerIdentity{}, ErrWrongTrustDomain
	}
	return identity, nil
}

func (peerTLS *PeerTLS) verifyConnection(
	credential *peerCredential,
	state tls.ConnectionState,
	usage x509.ExtKeyUsage,
	expected NodeID,
	class TrafficClass,
) error {
	protocol, err := class.alpn()
	if err != nil || state.Version < tls.VersionTLS13 ||
		state.NegotiatedProtocol != protocol {
		return errors.Join(ErrWrongTrafficClass, err)
	}
	identity, err := peerTLS.verifyCertificateChain(credential, state.PeerCertificates, usage)
	if err != nil {
		return err
	}
	localService := peerTLS.localServices &&
		(class == TrafficShardNative || class == TrafficSnapshot || class == TrafficShardControl)
	localService = localService || peerTLS.localGatewayControl && class == TrafficGatewayControl
	if identity.Node == peerTLS.identity.Node && !localService {
		return ErrWrongPeer
	}
	if expected != (NodeID{}) && identity.Node != expected {
		return ErrWrongPeer
	}
	return nil
}

// ClientConfig returns a detached TLS 1.3 configuration that verifies the
// normal server certificate chain without DNS identity and then requires the
// exact trust domain, NodeID, private extension, and traffic class. The
// configuration captures the credential published when it is built.
func (peerTLS *PeerTLS) ClientConfig(expected NodeID, class TrafficClass) (*tls.Config, error) {
	return peerTLS.connectionConfig(expected, class, x509.ExtKeyUsageServerAuth, true)
}

// ServerConfig returns a detached TLS 1.3 configuration that requires and
// verifies one client certificate under the exact trust domain and traffic
// class. StaticRegistry frame admission later binds that complete identity to
// each source member and frame group. The configuration captures the
// credential published when it is built.
func (peerTLS *PeerTLS) ServerConfig(class TrafficClass) (*tls.Config, error) {
	return peerTLS.connectionConfig(NodeID{}, class, x509.ExtKeyUsageClientAuth, true)
}

// Only the private, one-handshake path may reference the immutable credential.
// A returned config is mutable and must never expose the shared certificate.
func (peerTLS *PeerTLS) connectionConfig(expected NodeID, class TrafficClass, usage x509.ExtKeyUsage, detached bool) (*tls.Config, error) {
	protocol, err := class.alpn()
	credential := peerTLS.credential()
	if credential == nil || err != nil || usage == x509.ExtKeyUsageServerAuth && expected == (NodeID{}) {
		return nil, errors.Join(ErrInvalidPeerIdentity, err)
	}
	cert := credential.certificate
	if detached {
		cert = cloneTLSCertificate(cert)
	} else if credential.omitRoot {
		cert.Certificate = cert.Certificate[:len(cert.Certificate)-1]
	}
	config := &tls.Config{
		Certificates:           []tls.Certificate{cert},
		MinVersion:             tls.VersionTLS13,
		NextProtos:             []string{protocol},
		SessionTicketsDisabled: true,
		Time:                   peerTLS.now,
	}
	if usage == x509.ExtKeyUsageServerAuth {
		// verifyConnection checks the binary peer identity instead of DNS.
		config.InsecureSkipVerify = true
	} else {
		config.ClientAuth = tls.RequireAnyClientCert
	}
	config.VerifyConnection = func(state tls.ConnectionState) error {
		return peerTLS.verifyConnection(credential, state, usage, expected, class)
	}
	return config, nil
}

// DeadlineFunc returns an absolute I/O deadline. The transport rejects nil or
// zero results instead of installing an unbounded hidden timeout.
type DeadlineFunc func() time.Time

// PeerConnection is a completed mutually authenticated stream. Production
// implementations returned by PeerTLS derive both fields from TLS state.
// Tests can implement this interface with bounded in-memory connections.
type PeerConnection interface {
	net.Conn
	PeerIdentity() PeerIdentity
	// PeerKeyDigest is the verified leaf SPKI digest from this authenticated
	// stream.  Implementations must return the same immutable value for the
	// connection lifetime; callers should still recheck it against their
	// current directory before every pooled request.
	PeerKeyDigest() [sha256.Size]byte
	TrafficClass() TrafficClass
}

// PeerBinding is the complete certificate binding carried by an authenticated
// stream. Identity and key digest are separate fields so a new certificate
// incarnation cannot silently reuse a logical NodeID.
type PeerBinding struct {
	Identity         PeerIdentity
	ServiceKeyDigest [sha256.Size]byte
}

// Binding returns the immutable binding presented by this connection. It is a
// small adapter for service gates that need to carry both values together.
func Binding(connection PeerConnection) PeerBinding {
	if connection == nil {
		return PeerBinding{}
	}
	return PeerBinding{
		Identity:         connection.PeerIdentity(),
		ServiceKeyDigest: connection.PeerKeyDigest(),
	}
}

type authenticatedPeerConnection struct {
	net.Conn
	identity     PeerIdentity
	keyDigest    [sha256.Size]byte
	class        TrafficClass
	capabilities buildgate.CapabilitySet
}

func (connection *authenticatedPeerConnection) PeerIdentity() PeerIdentity {
	if connection == nil {
		return PeerIdentity{}
	}
	return connection.identity
}

func (connection *authenticatedPeerConnection) PeerKeyDigest() [sha256.Size]byte {
	if connection == nil {
		return [sha256.Size]byte{}
	}
	return connection.keyDigest
}

func (connection *authenticatedPeerConnection) TrafficClass() TrafficClass {
	if connection == nil {
		return 0
	}
	return connection.class
}

// BuildCapabilities returns the capabilities proved by the authenticated
// compatibility exchange. Non-Raft traffic has an empty set because it does
// not consume the internal Raft preface.
func (connection *authenticatedPeerConnection) BuildCapabilities() buildgate.CapabilitySet {
	if connection == nil {
		return buildgate.CapabilitySet{}
	}
	return connection.capabilities
}

// Client authenticates an owned raw connection as expected. The method closes
// raw on every error and returns a TLS-derived PeerConnection on success.
func (peerTLS *PeerTLS) Client(
	ctx context.Context,
	raw net.Conn,
	expected NodeID,
	class TrafficClass,
	handshakeDeadline DeadlineFunc,
) (PeerConnection, error) {
	if ctx == nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, ErrPeerAuthentication
	}
	config, err := peerTLS.connectionConfig(expected, class, x509.ExtKeyUsageServerAuth, false)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	return peerTLS.handshake(
		ctx, raw, tls.Client, config, expected, class, handshakeDeadline, buildPrefaceClient,
	)
}

// Server authenticates an owned raw connection as one peer in the local trust
// domain. Static frame admission decides whether that identity can send a given
// group member's traffic.
func (peerTLS *PeerTLS) Server(
	ctx context.Context,
	raw net.Conn,
	class TrafficClass,
	handshakeDeadline DeadlineFunc,
) (PeerConnection, error) {
	if ctx == nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, ErrPeerAuthentication
	}
	config, err := peerTLS.connectionConfig(NodeID{}, class, x509.ExtKeyUsageClientAuth, false)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	return peerTLS.handshake(
		ctx, raw, tls.Server, config, NodeID{}, class, handshakeDeadline, buildPrefaceServer,
	)
}

type tlsConstructor func(net.Conn, *tls.Config) *tls.Conn

type buildPrefaceRole uint8

const (
	buildPrefaceClient buildPrefaceRole = iota + 1
	buildPrefaceServer
)

func (peerTLS *PeerTLS) handshake(
	ctx context.Context,
	raw net.Conn,
	constructor tlsConstructor,
	config *tls.Config,
	expected NodeID,
	class TrafficClass,
	handshakeDeadline DeadlineFunc,
	role buildPrefaceRole,
) (PeerConnection, error) {
	if raw == nil || handshakeDeadline == nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, ErrPeerAuthentication
	}
	deadline := handshakeDeadline()
	if deadline.IsZero() {
		_ = raw.Close()
		return nil, ErrPeerAuthentication
	}
	if err := raw.SetDeadline(deadline); err != nil {
		_ = raw.Close()
		return nil, errors.Join(ErrPeerAuthentication, err)
	}
	// TLS cancellation alone does not cover the application build preface.
	// Keep the owned socket cancelable through the complete admission exchange.
	stopCancellation := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stopCancellation()
	connection := constructor(raw, config)
	if err := connection.HandshakeContext(ctx); err != nil {
		_ = connection.Close()
		return nil, errors.Join(ErrPeerAuthentication, context.Cause(ctx), err)
	}
	state := connection.ConnectionState()
	if len(state.PeerCertificates) == 0 {
		_ = connection.Close()
		return nil, ErrPeerAuthentication
	}
	identity, err := ParsePeerIdentity(peerTLS.identityOID, state.PeerCertificates[0])
	if err != nil || identity.TrustDomain != peerTLS.identity.TrustDomain ||
		(expected != (NodeID{}) && identity.Node != expected) {
		_ = connection.Close()
		return nil, errors.Join(ErrPeerAuthentication, err)
	}
	keyDigest := sha256.Sum256(state.PeerCertificates[0].RawSubjectPublicKeyInfo)
	if keyDigest == ([sha256.Size]byte{}) {
		_ = connection.Close()
		return nil, ErrPeerAuthentication
	}
	capabilities := buildgate.CapabilitySet{}
	if internalBuildPrefaceRequired(class) {
		capabilities, err = exchangeBuildPreface(connection, role, peerTLS.build)
		if err != nil {
			_ = connection.Close()
			// Keep the cancellation cause before the socket-close error so
			// errors.As(net.Error) preserves deadline timeout classification.
			return nil, errors.Join(ErrPeerBuild, context.Cause(ctx), err)
		}
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		_ = connection.Close()
		return nil, errors.Join(ErrPeerAuthentication, context.Cause(ctx), err)
	}
	// A running cancellation callback may already be closing the connection.
	// Stop it before transferring ownership and reject a canceled admission,
	// including cancellation racing the final deadline reset.
	stopped := stopCancellation()
	if cause := context.Cause(ctx); !stopped || cause != nil {
		_ = connection.Close()
		return nil, errors.Join(ErrPeerAuthentication, cause)
	}
	return &authenticatedPeerConnection{
		Conn: connection, identity: identity, keyDigest: keyDigest,
		class: class, capabilities: capabilities,
	}, nil
}

func internalBuildPrefaceRequired(class TrafficClass) bool {
	switch class {
	case TrafficOrdinary, TrafficSnapshot,
		TrafficShardNative, TrafficShardSQL, TrafficShardControl, TrafficGatewayControl:
		return true
	default:
		return false
	}
}

func exchangeBuildPreface(
	connection net.Conn,
	role buildPrefaceRole,
	local buildgate.Profile,
) (buildgate.CapabilitySet, error) {
	if connection == nil || !local.Valid() {
		return buildgate.CapabilitySet{}, buildgate.ErrInvalidProfile
	}
	var localBytes [buildgate.PrefaceBytes]byte
	encoded, err := buildgate.AppendPreface(localBytes[:0], local)
	if err != nil {
		return buildgate.CapabilitySet{}, err
	}
	var remoteBytes [buildgate.PrefaceBytes]byte
	switch role {
	case buildPrefaceClient:
		if err := writeFull(connection, encoded); err != nil {
			return buildgate.CapabilitySet{}, err
		}
		if _, err := io.ReadFull(connection, remoteBytes[:]); err != nil {
			return buildgate.CapabilitySet{}, err
		}
	case buildPrefaceServer:
		if _, err := io.ReadFull(connection, remoteBytes[:]); err != nil {
			return buildgate.CapabilitySet{}, err
		}
	default:
		return buildgate.CapabilitySet{}, buildgate.ErrInvalidPreface
	}
	remote, err := buildgate.OpenPreface(remoteBytes[:])
	if err != nil {
		return buildgate.CapabilitySet{}, err
	}
	capabilities, err := buildgate.CheckCompatibility(local, remote)
	if err != nil {
		return buildgate.CapabilitySet{}, err
	}
	if role == buildPrefaceServer {
		if err := writeFull(connection, encoded); err != nil {
			return buildgate.CapabilitySet{}, err
		}
	}
	return capabilities, nil
}

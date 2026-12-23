package gateway

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func legacyIssuerGrantAuthenticator(secret replication.Digest, grant GatewayIssuerLaneGrant) replication.Digest {
	mac := hmac.New(sha256.New, secret[:])
	_, _ = mac.Write([]byte("vibedb/gateway/issuer-lane-grant\x00"))
	_, _ = mac.Write(grant.Installation[:])
	var framed [16]byte
	binary.LittleEndian.PutUint64(framed[:8], grant.Epoch)
	framed[8] = byte(grant.Scope)
	_, _ = mac.Write(framed[:])
	_, _ = mac.Write(grant.Lane[:])
	_, _ = mac.Write(grant.TenantDigest[:])
	_, _ = mac.Write(grant.Principal[:])
	var digest replication.Digest
	copy(digest[:], mac.Sum(nil))
	return digest
}

func TestGatewayIssuerGrantZeroAllocsAndParity(t *testing.T) {
	store, err := OpenGatewayIssuerStore(GatewayIssuerStoreOptions{
		Path: filepath.Join(t.TempDir(), "issuer"), Lanes: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	tenant := requestledger.Digest{0x31, 0x32}
	principal := requestledger.PrincipalID{0x41, 0x42}
	reqID := requestledger.RequestID{0x51, 0x52}

	grant, err := store.GrantLane(requestledger.ScopeAuthenticated, tenant, principal, 2)
	if err != nil {
		t.Fatal(err)
	}
	wantAuth := legacyIssuerGrantAuthenticator(store.secret, grant)
	if grant.Authenticator != wantAuth {
		t.Fatalf("authenticator mismatch: got %x want %x", grant.Authenticator, wantAuth)
	}

	t.Run("grant_lane", func(t *testing.T) {
		allocs := testing.AllocsPerRun(500, func() {
			if _, err := store.GrantLane(requestledger.ScopeAuthenticated, tenant, principal, 2); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("GrantLane allocs = %.2f, want 0", allocs)
		}
	})
	t.Run("request_key", func(t *testing.T) {
		allocs := testing.AllocsPerRun(500, func() {
			if _, err := store.RequestKey(grant, reqID, 70); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("RequestKey allocs = %.2f, want 0", allocs)
		}
	})
}

func BenchmarkGatewayIssuerRequestKeyParallel(b *testing.B) {
	store, err := OpenGatewayIssuerStore(GatewayIssuerStoreOptions{
		Path: filepath.Join(b.TempDir(), "issuer"), Lanes: 4,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })

	tenant := requestledger.Digest{0x31, 0x32}
	principal := requestledger.PrincipalID{0x41, 0x42}
	reqID := requestledger.RequestID{0x51, 0x52}
	grant, err := store.GrantLane(requestledger.ScopeAuthenticated, tenant, principal, 2)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := store.RequestKey(grant, reqID, 70); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGatewayIssuerGrantLaneParallel(b *testing.B) {
	store, err := OpenGatewayIssuerStore(GatewayIssuerStoreOptions{
		Path: filepath.Join(b.TempDir(), "issuer"), Lanes: 4,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })

	tenant := requestledger.Digest{0x31, 0x32}
	principal := requestledger.PrincipalID{0x41, 0x42}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := store.GrantLane(requestledger.ScopeAuthenticated, tenant, principal, 2); err != nil {
				b.Fatal(err)
			}
		}
	})
}

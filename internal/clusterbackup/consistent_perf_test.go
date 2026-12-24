package clusterbackup

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func legacyConsistentDigest(certDigest [sha256.Size]byte, snapTS hlc.Timestamp, groupTS []hlc.Timestamp) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(consistentCertMagic[:])
	_, _ = h.Write(certDigest[:])
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(snapTS.WallTime))
	binary.BigEndian.PutUint32(buf[8:12], uint32(snapTS.Logical))
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(groupTS)))
	_, _ = h.Write(buf[:])
	for _, ts := range groupTS {
		binary.BigEndian.PutUint64(buf[0:8], uint64(ts.WallTime))
		binary.BigEndian.PutUint32(buf[8:12], uint32(ts.Logical))
		_, _ = h.Write(buf[:12])
	}
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func TestConsistentDigestAndNameParityAndZeroAlloc(t *testing.T) {
	var certDigest [sha256.Size]byte
	for i := range certDigest {
		certDigest[i] = byte(i + 1)
	}
	snapTS := hlc.Timestamp{WallTime: 1234567890, Logical: 7}
	for _, n := range []int{1, 4, 16, 17, 64, 128} {
		groupTS := make([]hlc.Timestamp, n)
		for i := range groupTS {
			groupTS[i] = hlc.Timestamp{WallTime: snapTS.WallTime + int64(i), Logical: int32(i)}
		}
		got := computeConsistentCertificateDigest(certDigest, snapTS, groupTS)
		want := legacyConsistentDigest(certDigest, snapTS, groupTS)
		if got != want {
			t.Fatalf("n=%d digest mismatch: got %x want %x", n, got, want)
		}
	}
	wantName := "consistent-" + hex.EncodeToString(certDigest[:]) + ".cert"
	if got := consistentSidecarName(certDigest); got != wantName {
		t.Fatalf("consistentSidecarName mismatch: got %q want %q", got, wantName)
	}

	group8 := make([]hlc.Timestamp, 8)
	for i := range group8 {
		group8[i] = hlc.Timestamp{WallTime: snapTS.WallTime + int64(i), Logical: int32(i)}
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_ = computeConsistentCertificateDigest(certDigest, snapTS, group8)
	}); allocs != 0 {
		t.Fatalf("consistent digest (8 groups) allocs = %v, want 0", allocs)
	}
	group64 := make([]hlc.Timestamp, 64)
	for i := range group64 {
		group64[i] = hlc.Timestamp{WallTime: snapTS.WallTime + int64(i), Logical: int32(i)}
	}
	// Warm pool.
	_ = computeConsistentCertificateDigest(certDigest, snapTS, group64)
	if allocs := testing.AllocsPerRun(50, func() {
		_ = computeConsistentCertificateDigest(certDigest, snapTS, group64)
	}); allocs != 0 {
		t.Fatalf("consistent digest (64 groups) allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_ = consistentSidecarName(certDigest)
	}); allocs != 1 {
		t.Fatalf("consistentSidecarName allocs = %v, want 1", allocs)
	}
}

func BenchmarkConsistentCertificateDigest(b *testing.B) {
	var certDigest [sha256.Size]byte
	for i := range certDigest {
		certDigest[i] = byte(i + 1)
	}
	snapTS := hlc.Timestamp{WallTime: 1234567890, Logical: 7}
	for _, n := range []int{8, 64} {
		groupTS := make([]hlc.Timestamp, n)
		for i := range groupTS {
			groupTS[i] = hlc.Timestamp{WallTime: snapTS.WallTime + int64(i), Logical: int32(i)}
		}
		b.Run("groups="+string(rune('0'+n/10))+string(rune('0'+n%10)), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_ = computeConsistentCertificateDigest(certDigest, snapTS, groupTS)
			}
		})
	}
}

func BenchmarkConsistentSidecarName(b *testing.B) {
	var certDigest [sha256.Size]byte
	for i := range certDigest {
		certDigest[i] = byte(i + 1)
	}
	b.ReportAllocs()
	for range b.N {
		_ = consistentSidecarName(certDigest)
	}
}
